"""Original Source20 -> versioned native-cash/price publication owner.

Publication is a separate original transaction protocol, not a writable bit on
Plan3 DATA. Native cash is posted once; an original net trade retains its actual
subtracted B operand. The independent price contribution is therefore P+B.
All source/R1 decoding and arithmetic precede State/SQL reservations.
"""
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import sqlite3
import sys
import threading
from _thread import LockType
from types import ModuleType

from trading.futrend_cash_batch_plan import canonical, digest, hash_text

SCHEMA_VERSION = 23
PAGE_SIZE = 500
PUBLICATIONS = 'futrend_cash_publications_v4'
MEMBERS = 'futrend_cash_publication_members_v4'
PAGES = 'futrend_cash_publication_pages_v4'
SUMMARIES = 'futrend_cash_publication_summaries_v4'
TRADES = 'futrend_cash_publication_trade_bindings_v4'
NATIVE_DAY = 'futrend_cash_publication_native_days_v4'
PRICE_DAY = 'futrend_cash_publication_price_days_v4'
COMPLETIONS = 'futrend_cash_publication_completions_v4'
EPOCHS = 'futrend_cash_publication_epochs_v4'
CLAIM_EPOCHS = 'futrend_cash_publication_claim_epochs_v4'
FENCES = 'futrend_cash_publication_fences_v4'
WALS = 'futrend_cash_publication_wal_intents_v4'
POLICY = 'native_cash_allocation_r1_v4'
PRODUCER = 'original_net_minus_actual_B_v1'
LEGACY_SEEK_INDEX = 'idx_futrend_cash_event_scope_pid_record_v4'
LEGACY_SEEK_DDL = ('CREATE INDEX idx_futrend_cash_event_scope_pid_record_v4 ON '
    'futrend_position_cash_events_v1(scope_sha256,venue,position_id,committed_record_id)')


class PublicationPending(ValueError):
    """Actual evidence is incomplete; no absence, zero or ACK is implied."""


def _validate_constants():
    if (SCHEMA_VERSION!=23 or PAGE_SIZE!=500 or POLICY!='native_cash_allocation_r1_v4'
            or PRODUCER!='original_net_minus_actual_B_v1'
            or (PUBLICATIONS,MEMBERS,PAGES,SUMMARIES,TRADES,NATIVE_DAY,PRICE_DAY,COMPLETIONS,EPOCHS,CLAIM_EPOCHS,FENCES)!=
            ('futrend_cash_publications_v4','futrend_cash_publication_members_v4','futrend_cash_publication_pages_v4',
             'futrend_cash_publication_summaries_v4','futrend_cash_publication_trade_bindings_v4',
             'futrend_cash_publication_native_days_v4','futrend_cash_publication_price_days_v4',
             'futrend_cash_publication_completions_v4','futrend_cash_publication_epochs_v4',
             'futrend_cash_publication_claim_epochs_v4','futrend_cash_publication_fences_v4')
            or WALS!='futrend_cash_publication_wal_intents_v4'
            or WAL_COLUMNS!=('wal_sha256','publication_sha256','consumer_id','prepared_revision','payload_sha256',
                'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','claim_epoch','prefix_epoch',
                'publication_epoch','head_epoch','schema_cookie','ready_body')
            or LEGACY_SEEK_INDEX!='idx_futrend_cash_event_scope_pid_record_v4'
            or LEGACY_SEEK_DDL!='CREATE INDEX idx_futrend_cash_event_scope_pid_record_v4 ON '
                'futrend_position_cash_events_v1(scope_sha256,venue,position_id,committed_record_id)'):
        raise ValueError('closed original publication schema/owner constants differ')
    if COMPLETION_COLUMNS!=('publication_sha256','completion_root','checkpoint_sha256','held_carrier_sha256',
            'retired_carrier_sha256','claim_sha256','claim_epoch','head_epoch','prefix_epoch','publication_epoch',
            'schema_cookie','checkpoint_body'):
        raise ValueError('closed original completion metadata columns differ')
    from core import futrend_cash_day_v4 as day
    if ((day.PUBLICATIONS,day.MEMBERS,day.TRADES,day.NATIVE_DAY,day.PRICE_DAY)!=(PUBLICATIONS,MEMBERS,TRADES,NATIVE_DAY,PRICE_DAY)
            or day.NATIVE_COLUMNS!=('cash_record_id','publication_sha256','native_index','entry_id','scope_sha256',
                'position_id','economic_day','exact_num','exact_den','sql_operand_hex','remainder_num','remainder_den','projection_body')
            or day.PRICE_COLUMNS!=('trade_id','entry_id','scope_sha256','position_id','economic_day','actual_B_hex','projection_body')):
        raise ValueError('closed original DAY fact schema/column identities differ')


def _claim_base_sql(alias):
    if alias not in ('OLD','NEW'):
        raise ValueError('closed original claim trigger alias required')
    value=alias+'.symbol'
    slash="(CASE WHEN instr("+value+",'/')>0 THEN substr("+value+",1,instr("+value+",'/')-1) ELSE "+value+' END)'
    colon="(CASE WHEN instr("+slash+",':')>0 THEN substr("+slash+",1,instr("+slash+",':')-1) ELSE "+slash+' END)'
    return 'UPPER(TRIM('+colon+'))'


def _claim_epoch_bump_sql(alias):
    key=_claim_base_sql(alias)
    return ('UPDATE '+CLAIM_EPOCHS+' SET revision=revision+1 WHERE base_symbol='+key+'; '
        'INSERT INTO '+CLAIM_EPOCHS+'(base_symbol,revision) SELECT '+key+',1 WHERE NOT EXISTS('
        'SELECT 1 FROM '+CLAIM_EPOCHS+' WHERE base_symbol='+key+'); ')


def _schema():
    """Version23 owns exactly these additive objects; no namespace exemption."""
    _validate_constants()
    statements = [
        'CREATE TABLE '+PUBLICATIONS+''' (
            publication_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(publication_sha256)=64),
            admission_id INTEGER NOT NULL REFERENCES futrend_allocation_source_completion_v4(admission_id),
            source_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
            scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
            physical_revision INTEGER NOT NULL CHECK(physical_revision>0),
            base_carrier_revision INTEGER NOT NULL CHECK(base_carrier_revision>=physical_revision),
            source_operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_summaries_v1(operation_id),
            uid_receipt_id INTEGER NOT NULL REFERENCES futrend_settlement_uid_read_receipts_v2(receipt_id),
            native_sequence_root TEXT NOT NULL REFERENCES futrend_prefix_sequence_event_index_seals_v2(sequence_root),
            native_index_version INTEGER NOT NULL CHECK(native_index_version=2),
            native_count INTEGER NOT NULL CHECK(typeof(native_count)='integer' AND native_count>=0),
            head_epoch INTEGER NOT NULL CHECK(head_epoch>=0),
            prefix_epoch INTEGER NOT NULL CHECK(prefix_epoch>=0),
            schema_cookie INTEGER NOT NULL CHECK(schema_cookie>=0),
            header_body BLOB NOT NULL CHECK(typeof(header_body)='blob' AND length(header_body)<=262144),
            account_scope TEXT NOT NULL CHECK(typeof(account_scope)='text' AND length(account_scope)=64))''',
        'CREATE INDEX idx_futrend_cash_publication_subject_v4 ON '+PUBLICATIONS+
            '(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,admission_id)',
        'CREATE TABLE '+MEMBERS+''' (
            publication_sha256 TEXT NOT NULL REFERENCES '''+PUBLICATIONS+'''(publication_sha256),
            native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0),
            native_index_version INTEGER NOT NULL CHECK(native_index_version=2),
            native_event_id TEXT NOT NULL,source_operation_id INTEGER NOT NULL,
            source_input_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            cash_record_id INTEGER NOT NULL REFERENCES futrend_native_settlement_cash_v2(record_id),
            cash_receipt_id INTEGER NOT NULL REFERENCES futrend_settlement_cash_receipts_v2(receipt_id),
            scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,head_revision INTEGER,
            result_root TEXT REFERENCES futrend_replay_node_seals_v1(node_sha256),
            allocation_receipt_id INTEGER REFERENCES futrend_settlement_allocation_read_receipts_v2(receipt_id),
            legacy_event_record_id INTEGER REFERENCES futrend_position_cash_events_v1(committed_record_id),
            member_body BLOB NOT NULL CHECK(typeof(member_body)='blob' AND length(member_body)<=32768),
            member_sha256 TEXT NOT NULL CHECK(length(member_sha256)=64),
            PRIMARY KEY(publication_sha256,native_index),
            UNIQUE(publication_sha256,native_event_id),
            FOREIGN KEY(source_operation_id,native_event_id)
                REFERENCES futrend_funding_source_payments_v1(operation_id,event_id),
            FOREIGN KEY(scope_sha256,position_id,native_event_id,head_revision)
                REFERENCES futrend_allocation_original_result_seals_v2(scope_sha256,position_id,native_event_id,head_revision),
            CHECK((legacy_event_record_id IS NULL AND head_revision IS NOT NULL AND result_root IS NOT NULL
                AND allocation_receipt_id IS NOT NULL) OR
                (legacy_event_record_id IS NOT NULL AND head_revision IS NULL AND result_root IS NULL
                AND allocation_receipt_id IS NULL)))''',
        'CREATE TABLE '+PAGES+''' (
            publication_sha256 TEXT NOT NULL REFERENCES '''+PUBLICATIONS+'''(publication_sha256),
            page_index INTEGER NOT NULL CHECK(typeof(page_index)='integer' AND page_index>=0),
            previous_page_index INTEGER,scan_from INTEGER NOT NULL CHECK(scan_from>=0),
            scan_to INTEGER NOT NULL CHECK(scan_to>scan_from AND scan_to-scan_from<=500),
            page_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            totals_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            post_prefix_epoch INTEGER NOT NULL CHECK(post_prefix_epoch>=0),
            post_publication_epoch INTEGER NOT NULL CHECK(post_publication_epoch>=0),
            PRIMARY KEY(publication_sha256,page_index),
            FOREIGN KEY(publication_sha256,previous_page_index) REFERENCES '''+PAGES+'''(publication_sha256,page_index),
            CHECK(scan_from=page_index*500 AND ((page_index=0 AND previous_page_index IS NULL)
                OR (page_index>0 AND previous_page_index=page_index-1))))''',
        'CREATE TABLE '+SUMMARIES+''' (
            publication_sha256 TEXT PRIMARY KEY NOT NULL REFERENCES '''+PUBLICATIONS+'''(publication_sha256),
            publication_root TEXT NOT NULL UNIQUE REFERENCES futrend_replay_node_seals_v1(node_sha256),
            page_count INTEGER NOT NULL CHECK(page_count>=0),native_count INTEGER NOT NULL CHECK(native_count>=0),
            descriptor_body BLOB NOT NULL CHECK(typeof(descriptor_body)='blob' AND length(descriptor_body)<=8192),
            descriptor_sha256 TEXT NOT NULL UNIQUE CHECK(length(descriptor_sha256)=64),
            summary_body BLOB NOT NULL CHECK(typeof(summary_body)='blob' AND length(summary_body)<=262144),
            head_epoch INTEGER NOT NULL CHECK(head_epoch>=0),prefix_epoch INTEGER NOT NULL CHECK(prefix_epoch>=0),
            publication_epoch INTEGER NOT NULL CHECK(publication_epoch>=0),schema_cookie INTEGER NOT NULL CHECK(schema_cookie>=0),
            CHECK(page_count=(native_count+499)/500))''',
        'CREATE TABLE '+TRADES+''' (
            trade_id INTEGER PRIMARY KEY REFERENCES trades(id),
            publication_sha256 TEXT NOT NULL REFERENCES '''+SUMMARIES+'''(publication_sha256),
            consumer_id TEXT NOT NULL,entry_id TEXT NOT NULL,scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,
            producer_semantics TEXT NOT NULL CHECK(producer_semantics='original_net_minus_actual_B_v1'),
            allocation_num TEXT NOT NULL,allocation_den TEXT NOT NULL,
            actual_B_hex TEXT NOT NULL,actual_B_num TEXT NOT NULL,actual_B_den TEXT NOT NULL,
            payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64),
            binding_sha256 TEXT NOT NULL CHECK(length(binding_sha256)=64),
            binding_body BLOB NOT NULL CHECK(typeof(binding_body)='blob' AND length(binding_body)<=32768),
            UNIQUE(publication_sha256,consumer_id),UNIQUE(entry_id,consumer_id))''',
        'CREATE INDEX idx_futrend_cash_publication_trade_entry_v4 ON '+TRADES+'(entry_id,trade_id)',
        'CREATE INDEX idx_futrend_cash_publication_trade_scope_v4 ON '+TRADES+'(scope_sha256,trade_id)',
        'CREATE TABLE '+COMPLETIONS+''' (
            publication_sha256 TEXT PRIMARY KEY NOT NULL REFERENCES '''+SUMMARIES+'''(publication_sha256),
            completion_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            checkpoint_sha256 TEXT NOT NULL CHECK(length(checkpoint_sha256)=64),
            held_carrier_sha256 TEXT NOT NULL CHECK(length(held_carrier_sha256)=64),
            retired_carrier_sha256 TEXT NOT NULL CHECK(length(retired_carrier_sha256)=64),
            claim_sha256 TEXT NOT NULL CHECK(length(claim_sha256)=64),
            claim_epoch INTEGER NOT NULL CHECK(claim_epoch>=0),
            head_epoch INTEGER NOT NULL,prefix_epoch INTEGER NOT NULL,publication_epoch INTEGER NOT NULL,
            schema_cookie INTEGER NOT NULL,
            checkpoint_body BLOB NOT NULL CHECK(typeof(checkpoint_body)='blob' AND length(checkpoint_body)<=4096))''',
        'CREATE TABLE '+EPOCHS+''' (
            entry_id TEXT PRIMARY KEY NOT NULL,scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,
            revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0))''',
        'CREATE TABLE '+CLAIM_EPOCHS+''' (
            base_symbol TEXT PRIMARY KEY NOT NULL,
            revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=1))''',
        'CREATE TABLE '+FENCES+''' (
            fence_id INTEGER PRIMARY KEY AUTOINCREMENT,
            publication_sha256 TEXT NOT NULL REFERENCES '''+PUBLICATIONS+'''(publication_sha256),
            consumer_id TEXT NOT NULL,wal_sha256 TEXT NOT NULL CHECK(length(wal_sha256)=64),
            scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),entry_id TEXT NOT NULL,
            source_plan_sha256 TEXT NOT NULL CHECK(length(source_plan_sha256)=64),
            payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64),
            fence_key BLOB NOT NULL CHECK(typeof(fence_key)='blob' AND length(fence_key)<=4096),
            fence_body BLOB NOT NULL CHECK(typeof(fence_body)='blob' AND length(fence_body)<=32768),
            UNIQUE(publication_sha256,consumer_id,wal_sha256))''',
        'CREATE TABLE '+WALS+''' (
            wal_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(wal_sha256)=64),
            publication_sha256 TEXT NOT NULL REFERENCES '''+SUMMARIES+'''(publication_sha256),
            consumer_id TEXT NOT NULL,prepared_revision INTEGER NOT NULL CHECK(prepared_revision>0),
            payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64),
            claim_sha256 TEXT NOT NULL CHECK(length(claim_sha256)=64),
            carrier_sha256 TEXT NOT NULL CHECK(length(carrier_sha256)=64),
            bookings_sha256 TEXT NOT NULL CHECK(length(bookings_sha256)=64),
            events_sha256 TEXT NOT NULL CHECK(length(events_sha256)=64),
            claim_epoch INTEGER NOT NULL CHECK(claim_epoch>=0),prefix_epoch INTEGER NOT NULL CHECK(prefix_epoch>=0),
            publication_epoch INTEGER NOT NULL CHECK(publication_epoch>=0),head_epoch INTEGER NOT NULL CHECK(head_epoch>=0),
            schema_cookie INTEGER NOT NULL CHECK(schema_cookie>=0),
            ready_body BLOB NOT NULL CHECK(typeof(ready_body)='blob' AND length(ready_body)<=16384),
            UNIQUE(publication_sha256,consumer_id,prepared_revision))''',
    ]
    from core.futrend_cash_day_v4 import schema_statements_v4 as day_schema_statements
    statements.extend(day_schema_statements())
    immutable=(PUBLICATIONS,MEMBERS,PAGES,SUMMARIES,TRADES,COMPLETIONS,FENCES,WALS)
    keys={PUBLICATIONS:('publication_sha256',),MEMBERS:('publication_sha256','native_index'),
        PAGES:('publication_sha256','page_index'),SUMMARIES:('publication_sha256',),TRADES:('trade_id',),
        NATIVE_DAY:('cash_record_id',),PRICE_DAY:('trade_id',),COMPLETIONS:('publication_sha256',),
        FENCES:('publication_sha256','consumer_id','wal_sha256'),WALS:('wal_sha256',)}
    for table in immutable:
        for op in ('UPDATE','DELETE'):
            statements.append('CREATE TRIGGER '+table+'_no_'+op.lower()+' BEFORE '+op+' ON '+table+
                " BEGIN SELECT RAISE(ABORT,'immutable original cash publication'); END")
        conflicts=[' AND '.join('old.'+key+'=NEW.'+key for key in keys[table])]
        if table==MEMBERS:conflicts.append('old.publication_sha256=NEW.publication_sha256 AND old.native_event_id=NEW.native_event_id')
        if table==SUMMARIES:conflicts.extend(('old.publication_root=NEW.publication_root','old.descriptor_sha256=NEW.descriptor_sha256'))
        if table==TRADES:conflicts.extend(('old.publication_sha256=NEW.publication_sha256 AND old.consumer_id=NEW.consumer_id',
            'old.entry_id=NEW.entry_id AND old.consumer_id=NEW.consumer_id'))
        if table==FENCES:conflicts.append('old.fence_id=NEW.fence_id')
        if table==WALS:conflicts.append('old.publication_sha256=NEW.publication_sha256 AND old.consumer_id=NEW.consumer_id AND old.prepared_revision=NEW.prepared_revision')
        statements.append('CREATE TRIGGER '+table+'_no_replace BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+table+' old WHERE '+ ' OR '.join('('+value+')' for value in conflicts)+
            ") BEGIN SELECT RAISE(ABORT,'original publication replacement prohibited'); END")
    for table in (TRADES,NATIVE_DAY,PRICE_DAY):
        statements.append('CREATE TRIGGER '+table+'_epoch AFTER INSERT ON '+table+' BEGIN UPDATE '+EPOCHS+
            ' SET revision=revision+1 WHERE entry_id=NEW.entry_id AND scope_sha256=NEW.scope_sha256 '
            'AND position_id=NEW.position_id; UPDATE futrend_allocation_prefix_epochs_v1 SET revision=revision+1 '
            "WHERE entry_id=NEW.entry_id AND scope_sha256=NEW.scope_sha256 AND venue='mexc' "
            'AND position_id=NEW.position_id; END')
    statements.extend((
        'CREATE TRIGGER '+EPOCHS+'_initial BEFORE INSERT ON '+EPOCHS+
            " WHEN NEW.revision!=0 BEGIN SELECT RAISE(ABORT,'publication epoch starts at zero'); END",
        'CREATE TRIGGER '+EPOCHS+'_no_replace BEFORE INSERT ON '+EPOCHS+
            ' WHEN EXISTS(SELECT 1 FROM '+EPOCHS+' WHERE entry_id=NEW.entry_id) '
            "BEGIN SELECT RAISE(ABORT,'publication epoch cannot be replaced'); END",
        'CREATE TRIGGER '+EPOCHS+'_monotone BEFORE UPDATE ON '+EPOCHS+
            ' WHEN NEW.entry_id!=OLD.entry_id OR NEW.scope_sha256!=OLD.scope_sha256 '
            'OR NEW.position_id!=OLD.position_id OR typeof(NEW.revision)!=\'integer\' OR NEW.revision!=OLD.revision+1 '
            "BEGIN SELECT RAISE(ABORT,'publication epoch must advance'); END",
        'CREATE TRIGGER '+EPOCHS+'_no_delete BEFORE DELETE ON '+EPOCHS+
            " BEGIN SELECT RAISE(ABORT,'publication epoch cannot be deleted'); END",
        'CREATE TRIGGER '+CLAIM_EPOCHS+'_initial BEFORE INSERT ON '+CLAIM_EPOCHS+
            " WHEN NEW.revision!=1 BEGIN SELECT RAISE(ABORT,'claim epoch starts at one'); END",
        'CREATE TRIGGER '+CLAIM_EPOCHS+'_no_replace BEFORE INSERT ON '+CLAIM_EPOCHS+
            ' WHEN EXISTS(SELECT 1 FROM '+CLAIM_EPOCHS+' WHERE base_symbol=NEW.base_symbol) '
            "BEGIN SELECT RAISE(ABORT,'claim epoch cannot be replaced'); END",
        'CREATE TRIGGER '+CLAIM_EPOCHS+'_monotone BEFORE UPDATE ON '+CLAIM_EPOCHS+
            " WHEN NEW.base_symbol!=OLD.base_symbol OR typeof(NEW.revision)!='integer' OR NEW.revision!=OLD.revision+1 "
            "BEGIN SELECT RAISE(ABORT,'claim epoch must advance'); END",
        'CREATE TRIGGER '+CLAIM_EPOCHS+'_no_delete BEFORE DELETE ON '+CLAIM_EPOCHS+
            " BEGIN SELECT RAISE(ABORT,'claim epoch cannot be deleted'); END",
        'CREATE TRIGGER '+PAGES+'_contiguous BEFORE INSERT ON '+PAGES+
            ' WHEN NOT EXISTS(SELECT 1 FROM '+PUBLICATIONS+' h WHERE h.publication_sha256=NEW.publication_sha256 '
            'AND NEW.scan_to=MIN(h.native_count,NEW.scan_from+500)) '
            'OR (NEW.page_index>0 AND NOT EXISTS(SELECT 1 FROM '+PAGES+' p WHERE '
            'p.publication_sha256=NEW.publication_sha256 AND p.page_index=NEW.previous_page_index '
            'AND p.scan_to=NEW.scan_from)) OR (SELECT COUNT(*) FROM '+MEMBERS+' m WHERE '
            'm.publication_sha256=NEW.publication_sha256 AND m.native_index>=NEW.scan_from '
            'AND m.native_index<NEW.scan_to)!=NEW.scan_to-NEW.scan_from '
            "BEGIN SELECT RAISE(ABORT,'complete contiguous native publication page required'); END",
        'CREATE TRIGGER '+SUMMARIES+'_complete BEFORE INSERT ON '+SUMMARIES+
            ' WHEN NOT EXISTS(SELECT 1 FROM '+PUBLICATIONS+' h WHERE h.publication_sha256=NEW.publication_sha256 '
            'AND h.native_count=NEW.native_count) OR (NEW.native_count>0 AND NOT EXISTS(SELECT 1 FROM '+PAGES+
            ' p WHERE p.publication_sha256=NEW.publication_sha256 AND p.page_index=NEW.page_count-1 '
            'AND p.scan_to=NEW.native_count)) '
            "BEGIN SELECT RAISE(ABORT,'complete original N publication required'); END",
    ))
    for operation,aliases in (('INSERT',('NEW',)),('UPDATE',('OLD','NEW')),('DELETE',('OLD',))):
        statements.append('CREATE TRIGGER futrend_publication_claim_'+operation.lower()+'_v4 AFTER '+operation+
            ' ON bot_open_positions BEGIN '+''.join(_claim_epoch_bump_sql(alias) for alias in aliases)+'END')
    from core.native_cash_price_receipt_v4 import schema_statements_v4
    statements.append(LEGACY_SEEK_DDL)
    statements.extend(schema_statements_v4())
    from core.futrend_native_terminal_v1 import schema_statements_v1 as terminal_schema
    from core.futrend_funding_source_stage_v1 import native_anchor_schema_statements_v1
    statements.extend(terminal_schema())
    statements.extend(native_anchor_schema_statements_v1())
    return tuple(statements)


def _schema_objects(conn):
    names=(PUBLICATIONS,MEMBERS,PAGES,SUMMARIES,TRADES,NATIVE_DAY,PRICE_DAY,COMPLETIONS,EPOCHS,CLAIM_EPOCHS,FENCES,WALS,
        'futrend_native_price_receipt_facts_v4','futrend_native_price_receipt_witnesses_v4',LEGACY_SEEK_INDEX,
        'futrend_publication_claim_insert_v4','futrend_publication_claim_update_v4','futrend_publication_claim_delete_v4',
        'futrend_native_terminal_prefix_snapshots_v1','futrend_native_terminal_anchors_v1',
        'futrend_funding_source_native_anchors_v1','idx_futrend_cash_selection_subject_plan_terminal_v1',
        'idx_futrend_native_anchor_trade_order_v1')
    # Bounds derive from the actual complete original DDL, including implicit
    # PK/UNIQUE indexes. Unknown extra objects are rejected, never exempted.
    from core import futrend_cash_day_v4 as day
    from trading.native_training_qualification import _origin
    day_functions=tuple((name,*_origin('core.futrend_cash_day_v4',name)) for name in
        ('verified_day_schema_extensions_db','day_coverage_schema_records_v1'))
    if any(getattr(day,name,None) is not fn or not proof.matches(fn) for name,fn,proof in day_functions):
        raise ValueError('actual DAY publication extension owner differs')
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
        conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    first=day_functions[0][1](conn,PUBLICATIONS)
    day_tables=(PUBLICATIONS,SUMMARIES,COMPLETIONS,TRADES,NATIVE_DAY,PRICE_DAY,
        'futrend_native_price_receipt_facts_v4','futrend_native_price_receipt_witnesses_v4')
    extensions=() if not first else tuple(row for row in day_functions[1][1]() if row[2] in day_tables)
    expected={('trigger','futrend_day_dirty_'+table+'_'+operation+'_v1',table)
        for table in day_tables for operation in ('insert','update','delete')}
    expected.add(('index','idx_futrend_day_publication_scope_v1',PUBLICATIONS))
    if (type(first) is not tuple or extensions and
            (len(extensions)!=25 or {row[:3] for row in extensions}!=expected
             or any(type(row) is not tuple or len(row)!=4 or type(row[3]) is not str for row in extensions)
             or tuple(row for row in extensions if row[2]==PUBLICATIONS)!=first)):
        raise ValueError('actual exact DAY publication sideobjects differ')
    exclusion='' if not extensions else ' AND NOT ('+' OR '.join(
        '(type=? AND name=? AND tbl_name=? AND sql=?)' for row in extensions)+')'
    extension_params=tuple(value for row in extensions for value in row)
    statements=_schema();maximum_objects=len(statements)+3*len(names)
    maximum_bytes=max(len(statement.encode('utf-8')) for statement in statements)
    marks=','.join('?' for _ in names)
    rows=conn.execute('SELECT '
        'CASE WHEN length(CAST(type AS BLOB))<=? THEN type END,'
        'CASE WHEN length(CAST(name AS BLOB))<=? THEN name END,'
        'CASE WHEN length(CAST(tbl_name AS BLOB))<=? THEN tbl_name END,'
        'CASE WHEN sql IS NULL OR length(CAST(sql AS BLOB))<=? THEN sql END,length(CAST(sql AS BLOB)) '
        'FROM main.sqlite_master WHERE (tbl_name IN ('+marks+') OR name IN ('+marks+'))'+exclusion+' LIMIT ?',
        (maximum_bytes,)*4+names+names+extension_params+(maximum_objects+1,)).fetchall()
    if len(rows)>maximum_objects:
        raise ValueError('actual publication schema object count exceeds complete owner declarations')
    result=[]
    for row in rows:
        kind,name,table,sql,size=tuple(row)
        if (any(type(value) is not str for value in (kind,name,table))
                or size is not None and (type(sql) is not str or size>maximum_bytes)):
            raise ValueError('actual publication schema definition exceeds original bounded DDL')
        result.append((kind,name,table,sql))
    if (cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
            or any(getattr(day,name,None) is not fn or not proof.matches(fn) for name,fn,proof in day_functions)):
        raise ValueError('actual DAY publication sideowner changed')
    return tuple(sorted(result,key=lambda item:(item[0],item[1])))


def migrate_schema23(conn):
    """Only original startup's explicit administrative transaction creates v23."""
    from core import database
    from trading.native_training_qualification import _origin
    parent,proof=_origin('core.database','_run_migrations')
    frame=sys._getframe(1)
    if (parent is not database._run_migrations or not proof.matches(parent)
            or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
            or frame.f_locals.get('conn') is not conn or type(conn) is not sqlite3.Connection
            or not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('original administrative schema23 owner required')
    if conn.execute('SELECT COUNT(*) FROM main.schema_versions WHERE version=22').fetchone()[0]!=1:
        raise ValueError('original schema22 prerequisite required')
    from core.futrend_trade_receipt_sql_v1 import _require_schema
    _require_schema(conn)
    _verify_claim_unique_profile_db(conn)
    for statement in _schema():
        conn.execute(statement)
    conn.execute("INSERT INTO main.schema_versions(version,applied_at) VALUES(23,datetime('now'))")


def _verify_temporary_sql_profile_db(conn):
    """PRE only: reject TEMP redirection of any actual Main object or trigger."""
    if type(conn) is not sqlite3.Connection:
        raise ValueError('actual native SQLite connection required')
    cookie=conn.execute('PRAGMA temp.schema_version').fetchone()[0]
    collision=conn.execute("SELECT 1 FROM temp.sqlite_master AS t WHERE t.type='trigger' OR EXISTS "
        "(SELECT 1 FROM main.sqlite_master AS m WHERE m.name=t.name COLLATE NOCASE) LIMIT 1").fetchone()
    if collision is not None or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=cookie:
        raise ValueError('temporary SQL object redirects an original publication dependency')
    return _integer(cookie)


def verify_schema23(conn):
    """Read exact separate owner metadata; no migration and no name exemption."""
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('original schema23 verification snapshot required')
    temporary_cookie=_verify_temporary_sql_profile_db(conn)
    if (conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1
            or conn.execute('SELECT COUNT(*) FROM main.schema_versions WHERE version=23').fetchone()[0]!=1):
        raise ValueError('explicit enforced schema23 required')
    from trading.native_training_qualification import _origin
    specs=tuple((__name__,name) for name in ('_schema','_schema_objects','_validate_constants','_verify_claim_unique_profile_db','_verify_temporary_sql_profile_db'))+(
        ('core.futrend_trade_receipt_sql_v1','_require_schema'),
        ('core.futrend_cash_day_v4','schema_statements_v4'),
        ('core.native_cash_price_receipt_v4','schema_statements_v4'),
        ('core.native_cash_price_receipt_v4','_validate_constants'),
        ('core.futrend_native_terminal_v1','schema_statements_v1'),
        ('core.futrend_funding_source_stage_v1','native_anchor_schema_statements_v1'),
        ('trading.futrend_cash_event_schema','create_cash_event_schema'))
    schema_sources=tuple((module,name,*_origin(module,name)) for module,name in specs)
    for module,name,function,proof in schema_sources:
        if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual separate publication schema owner changed before verification')
    from core.futrend_trade_receipt_sql_v1 import _require_schema
    _require_schema(conn)
    _verify_claim_unique_profile_db(conn)
    # SQLite owns normalization of CREATE text. This separate reference has no
    # product rows and never grants source or financial permission.
    from sqlite_safety import open_sqlite_schema_reference
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        from trading.futrend_cash_event_schema import create_cash_event_schema
        create_cash_event_schema(reference)
        # Original claim-table DDL, without data, supplies the actual trigger
        # owner to SQLite's DDL reference; no account/runtime table is migrated.
        claim_ddl=conn.execute("SELECT CASE WHEN length(CAST(sql AS BLOB))<=65536 THEN sql END FROM main.sqlite_master WHERE type='table' AND name='bot_open_positions'").fetchone()
        if claim_ddl is None or type(claim_ddl[0]) is not str or len(claim_ddl[0].encode('utf8'))>65536:
            raise ValueError('bounded actual original claim owner DDL required')
        reference.execute(claim_ddl[0])
        # Exact existing original table declarations supply only index targets;
        # their data and legacy schema ownership are never recreated or repaired.
        for table in ('trades','futrend_cash_batch_selection_v1'):
            declaration=conn.execute("SELECT CASE WHEN length(CAST(sql AS BLOB))<=65536 THEN sql END "
                "FROM main.sqlite_master WHERE type='table' AND name=?",(table,)).fetchone()
            if declaration is None or type(declaration[0]) is not str:
                raise ValueError('bounded actual terminal index owner declaration required')
            reference.execute(declaration[0])
        for statement in _schema():
            reference.execute(statement)
        if _schema_objects(conn)!=_schema_objects(reference):
            raise ValueError('exact original schema23 inventory differs')
    finally:
        reference.close()
    for module,name,function,proof in schema_sources:
        if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual separate publication schema owner changed during verification')
    if _verify_temporary_sql_profile_db(conn)!=temporary_cookie:
        raise ValueError('temporary SQL schema changed during full publication verification')
    return True


def verified_legacy_publication_schema_extension_db(conn):
    """Only this exact fully verified v23 index extends the original cash table."""
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual original cash schema extension snapshot required')
    rows=conn.execute('SELECT type,name,tbl_name,sql FROM main.sqlite_master WHERE name=? LIMIT 2',
        (LEGACY_SEEK_INDEX,)).fetchall()
    if not rows:return ()
    verify_schema23(conn)
    expected=('index',LEGACY_SEEK_INDEX,'futrend_position_cash_events_v1',LEGACY_SEEK_DDL)
    if len(rows)!=1 or tuple(rows[0])!=expected:
        raise ValueError('exact original publication legacy seek index differs')
    return (expected,)


def _verify_claim_unique_profile_db(conn):
    """REPLACE can only evict the same actual (bot,symbol) claim subject."""
    indexes=conn.execute("SELECT name,origin,partial FROM pragma_index_list('bot_open_positions','main') WHERE [unique]=1 LIMIT 2").fetchall()
    if len(indexes)!=1 or indexes[0][1:]!=('pk',0):
        raise ValueError('actual original claim unique conflict profile differs')
    rows=conn.execute('SELECT seqno,cid,name,desc,coll FROM pragma_index_xinfo(?,?) WHERE key=1 ORDER BY seqno LIMIT 3',
        (indexes[0][0],'main')).fetchall()
    if (len(rows)!=2 or tuple((r[0],r[2],r[3],r[4]) for r in rows)!=
            ((0,'bot_name',0,'BINARY'),(1,'symbol',0,'BINARY'))):
        raise ValueError('actual original claim PK subject differs')


def _read_claim_epoch_db(conn,symbol):
    # The original claim selector already requires a base symbol. No JSON or
    # row payload is read, and no hash derived from a prior claim is trusted.
    row=conn.execute('SELECT revision FROM main.'+CLAIM_EPOCHS+' WHERE base_symbol=?',(symbol,)).fetchone()
    return 0 if row is None else _integer(row[0],1)


def _integer(value,minimum=0):
    if type(value) is not int or not minimum<=value<2**63:
        raise ValueError('bounded original publication integer required')
    return value


def _worker(host,symbol,row,extra,scope,snapshot):
    """Bind the genuine maintenance frame; arbitrary receipt DATA cannot call in."""
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from bot_utils.trade_state import TradeState
    owner,proof=_origin('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')
    frame=sys._getframe(2)
    expected=dict(host=host,symbol=symbol,row=row,extra=extra,scope=scope,snapshot=snapshot)
    if (frame.f_code is not owner.__code__ or frame.f_globals is not owner.__globals__
            or not proof.matches(owner) or type(host.state) is not TradeState
            or any(frame.f_locals.get(key) is not value for key,value in expected.items())
            or threading.current_thread() is not host._reconcile_thread):
        raise ValueError('actual original publication worker subject required')
    _require_worker_context(host,scope)
    return owner,proof


HEAD_COLUMNS=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision',
    'previous_v20_revision','previous_resolution_sha256','legacy_input_event_id','new_input_event_id',
    'plan_sha256','event_record_sha256','claim_sha256','resolution_status','resolution_sha256',
    'semantic_sha256','unresolved_num','unresolved_den','admission_id')
COMPONENT_COLUMNS=('scope_sha256','position_id','native_event_id','revision','consumer_id',
    'consumer_kind','exact_cost_num','exact_cost_den','component_body')


def _blob(raw,maximum):
    if type(raw) is not bytes or len(raw)>maximum:
        raise ValueError('actual bounded publication BLOB required')
    value=json.loads(raw)
    if canonical(value,maximum)!=raw:
        raise ValueError('actual canonical publication BLOB differs')
    return value


def _read_transaction(conn,read):
    """Never borrow a caller writer or retain a snapshot while decoding R1."""
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('publication read requires idle actual SQLite connection')
    conn.execute('BEGIN')
    try:
        result=read()
        conn.commit()
        return result
    except BaseException as primary:
        try:conn.rollback()
        except BaseException as cleanup:
            _add_native_cleanup_note(primary,'Native publication rollback failure: '+type(cleanup).__name__)
            try:
                from core import database as db
                if db._retire_failed_native_publication_connection_db(conn,primary) is not True:
                    _add_native_cleanup_note(primary,'Native publication SQLite handle remains retired')
            except BaseException as close_error:
                _add_native_cleanup_note(primary,'Native publication retirement failure: '+type(close_error).__name__)
        raise


def _completed_funding_data(conn,basis):
    """One full original Stage verification per publication phase/restart."""
    from core.futrend_funding_source_stage_v1 import validate_actual_funding_sequence_db
    from core import funding_settlement_cash_sql_v2 as money
    source=basis['source_plan']['source_facts'];scope=basis['source_plan']['header']['scope']
    funding=source['funding'];identity=source['entry_identity']
    if (funding.get('schema_version')!=3 or funding.get('status')!='complete'
            or funding['native_sequence']['schema']!=2):
        raise PublicationPending('actual completed indexed native sequence required')
    operation=_integer(funding['source_operation_id'],1)
    operation_row=_read_transaction(conn,lambda:conn.execute('SELECT window_json FROM '
        'main.futrend_funding_source_operations_v1 WHERE operation_id=?',(operation,)).fetchone())
    if operation_row is None:
        raise PublicationPending('actual original funding operation missing')
    window=json.loads(operation_row[0])
    if window['since_ms']!=funding['since_ms'] or window['until_ms']!=funding['until_ms']:
        raise ValueError('actual funding window differs')
    validate_actual_funding_sequence_db(conn,funding,scope=scope,identity=identity,window=window)
    def read():
        summary=conn.execute('SELECT native_root,native_count,final_uid_id,facts_sha256 '
            'FROM main.futrend_funding_source_summaries_v1 WHERE operation_id=?',(operation,)).fetchone()
        receipt=conn.execute('SELECT receipt_id,source_operation_id,uid_record_id,native_uid_sha256,'
            'scope_sha256,credential_scope_sha256,kind,available_lower_ms,available_by_ms,receipt_body,receipt_sha256 '
            'FROM main.'+money.UID_RECEIPT+' WHERE source_operation_id=?',(operation,)).fetchone()
        coverage=conn.execute('SELECT event_number FROM main.'+money.COVERAGE+' WHERE source_operation_id=? '
            'ORDER BY event_number DESC LIMIT 1',(operation,)).fetchone()
        return summary,receipt,coverage
    summary,receipt,coverage=_read_transaction(conn,read)
    sequence=funding['native_sequence'];count=sequence['event_count']
    if summary is None or receipt is None:
        raise PublicationPending('actual final native UID availability receipt missing')
    if (tuple(summary)!=(sequence['sequence_root'],count,receipt[2],funding['facts_sha256'])
            or (0 if coverage is None else coverage[0])!=count
            or tuple(receipt[3:6])!=(funding['native_account_uid_sha256'],digest(scope),scope['account_scope'])):
        raise ValueError('actual funding summary/complete payment coverage/UID differs')
    body=_blob(receipt[9],16384)
    fields=('source_operation_id','uid_record_id','native_uid_sha256','scope_sha256',
        'credential_scope_sha256','kind','available_lower_ms','available_by_ms')
    if (tuple(body.get(key) for key in fields)!=tuple(receipt[1:9])
            or body.get('schema')!=2 or body.get('kind')!='existing_read_ack_v2'
            or body.get('original_commit_ack_verified') is not False
            or body.get('summary_facts_sha256')!=summary[3]
            or hashlib.sha256(receipt[9]).hexdigest()!=receipt[10]
            or body['clock_before'][0]!=receipt[7] or body['clock_after'][1]!=receipt[8]):
        raise ValueError('actual final UID receipt body differs')
    money._owner()._clock_pair(tuple(body['clock_before']),tuple(body['clock_after']))
    return dict(funding=funding,summary=tuple(summary),uid_receipt=tuple(receipt),
        coverage=count,available_by_ms=receipt[8])


def _event_rows_data(conn,*,scope_sha256,position_id,native_uid,operation,event_id):
    """Only indexed identity seeks; no account/history scan or max-ACK inference."""
    from core import funding_settlement_cash_sql_v2 as money
    identity=(scope_sha256,position_id,event_id)
    def read():
        payment=conn.execute('SELECT event_number,record_root,page_num,purpose '
            'FROM main.futrend_funding_source_payments_v1 WHERE operation_id=? AND event_id=?',
            (operation,event_id)).fetchone()
        cash=conn.execute('SELECT record_id,event_body,event_sha256,economic_time_ms,legacy_event_record_id,economic_owner '
            'FROM main.'+money.CASH+' WHERE native_account_uid_sha256=? AND venue=? AND position_id=? AND event_id=?',
            (native_uid,'mexc',position_id,event_id)).fetchone()
        admission=conn.execute('SELECT admission_id,cash_record_id,source_input_root,wire_page_root,uid_evidence_root '
            'FROM main.'+money.ADMISSION+' WHERE source_operation_id=? AND native_event_id=?',
            (operation,event_id)).fetchone()
        receipts=() if admission is None else tuple(conn.execute('SELECT receipt_id,cash_record_id,admission_id,kind,'
            'available_lower_ms,available_by_ms,receipt_body,receipt_sha256 FROM main.'+money.RECEIPT+
            ' WHERE admission_id=? ORDER BY kind LIMIT 3',(admission[0],)).fetchall())
        head=conn.execute('SELECT '+','.join(HEAD_COLUMNS)+' FROM main.futrend_allocation_revisions_v4 '
            'WHERE scope_sha256=? AND position_id=? AND native_event_id=? ORDER BY revision DESC LIMIT 1',identity).fetchone()
        components=allocation_receipt=None
        if head is not None:
            components=tuple(conn.execute('SELECT '+','.join(COMPONENT_COLUMNS)+
                ' FROM main.futrend_allocation_components_v4 WHERE scope_sha256=? AND position_id=? '
                'AND native_event_id=? AND revision=? ORDER BY consumer_id LIMIT 130',(*identity,head[3])).fetchall())
            allocation_receipt=conn.execute('SELECT receipt_id,source_admission_id,kind,available_lower_ms,available_by_ms,'
                'vector_sha256,original_result_sha256,original_result_root,receipt_body,receipt_sha256 '
                'FROM main.'+money.ALLOCATION_RECEIPT+' WHERE scope_sha256=? AND position_id=? AND native_event_id=? '
                'AND revision=? AND kind=?',(*identity,head[3],'existing_read_ack_v2')).fetchone()
        return dict(payment=None if payment is None else tuple(payment),cash=None if cash is None else tuple(cash),
            admission=None if admission is None else tuple(admission),receipts=receipts,
            head=None if head is None else tuple(head),components=components,
            allocation_receipt=None if allocation_receipt is None else tuple(allocation_receipt))
    return _read_transaction(conn,read)


def _cash_receipt_data(rows,*,operation,native_uid,position_id,native):
    from trading.funding_settlement_cash_v2 import validate_settlement_event_body
    from trading.funding_allocation_v3_r1 import rational
    from core import funding_settlement_cash_sql_v2 as money
    cash,admission,payment=rows['cash'],rows['admission'],rows['payment']
    if cash is None or admission is None or payment is None or not rows['receipts']:
        raise PublicationPending('actual native payment cash admission/receipt missing')
    body=validate_settlement_event_body(_blob(cash[1],16384))
    if (hashlib.sha256(cash[1]).hexdigest()!=cash[2] or body['settle_time_ms']!=cash[3]
            or (body['native_account_uid_sha256'],body['venue'],body['position_id'],body['event_id'])
                !=(native_uid,'mexc',position_id,native['event_id'])
            or rational(body['signed_cost_exact'])!=Fraction(Decimal(native['cost_usdt']))
            or body['settle_time_ms']!=native['settle_time_ms']
            or admission[1]!=cash[0] or admission[2]!=payment[1] or len(rows['receipts'])>2):
        raise ValueError('actual native source/cash immutable identity differs')
    qualified=[]
    for receipt in rows['receipts']:
        value=_blob(receipt[6],16384)
        if (tuple(receipt[1:3])!=(cash[0],admission[0])
                or receipt[3] not in ('original_commit_ack_v2','existing_read_ack_v2')
                or tuple(value.get(k) for k in ('cash_record_id','admission_id','kind','available_lower_ms','available_by_ms'))
                    !=tuple(receipt[1:6])
                or value.get('source_operation_id')!=operation or value.get('event_sha256')!=cash[2]
                or value.get('original_commit_ack_verified') is not (receipt[3]=='original_commit_ack_v2')
                or value['clock_before'][0]!=receipt[4] or value['clock_after'][1]!=receipt[5]
                or hashlib.sha256(receipt[6]).hexdigest()!=receipt[7]):
            raise ValueError('actual native economic availability receipt differs')
        money._owner()._clock_pair(tuple(value['clock_before']),tuple(value['clock_after']))
        qualified.append(receipt)
    selected=min(qualified,key=lambda item:(item[5],item[0]))
    return body,selected


def _full_result_data(conn,rows,*,cash):
    """Read the immutable complete original R1, then compare every SQL component."""
    from core import futrend_allocation_native_batches_v2 as native
    from core import funding_settlement_cash_sql_v2 as money
    from core.futrend_allocation_sql_v3 import _typed_sql_row
    from trading.funding_allocation_v3_r1 import rational
    if rows['head'] is None or rows['allocation_receipt'] is None:
        raise PublicationPending('complete original R1 result/availability receipt missing')
    head=dict(zip(HEAD_COLUMNS,rows['head']))
    sealed=native._read_original_result_seal_data(conn,head)
    if sealed is None:
        raise PublicationPending('original complete R1 result seal missing')
    components=rows['components']
    if len(components)>129:
        raise ValueError('actual coupled R1 consumer inventory exceeds original bound')
    native._validate_original_result_components_data(sealed['result'],
        tuple(_typed_sql_row(tuple(component)) for component in components),head=head)
    # Reuse the original receipt-vector encoder, not a new sums-only authority.
    original_head=(None,head['scope_sha256'],head['revision'],head['plan_sha256'],head['event_record_sha256'],
        head['claim_sha256'],head['resolution_status'],head['resolution_sha256'],head['semantic_sha256'],
        head['unresolved_num'],head['unresolved_den'])
    projected=tuple(tuple(component[4:]) for component in components)
    vector=money._allocation_vector(20,original_head,projected)
    receipt=rows['allocation_receipt'];body=_blob(receipt[8],4194304)
    if (receipt[1]!=head['admission_id'] or receipt[2]!='existing_read_ack_v2'
            or receipt[5]!=digest(vector) or body.get('vector')!=vector
            or receipt[6]!=head['resolution_sha256'] or receipt[6]!=sealed['row'][4]
            or receipt[7]!=sealed['row'][8]
            or tuple(body.get(k) for k in ('source_admission_id','kind','available_lower_ms','available_by_ms'))
                !=tuple(receipt[1:5])
            or body.get('original_result_sha256')!=receipt[6] or body.get('original_result_root')!=receipt[7]
            or tuple(body.get(k) for k in ('scope_sha256','position_id','native_event_id','revision'))
                !=tuple(rows['head'][:4])
            or body.get('original_commit_ack_verified') is not False
            or body['clock_before'][0]!=receipt[3] or body['clock_after'][1]!=receipt[4]
            or hashlib.sha256(receipt[8]).hexdigest()!=receipt[9]):
        raise ValueError('actual full R1 receipt/result lineage differs')
    money._owner()._clock_pair(tuple(body['clock_before']),tuple(body['clock_after']))
    # The amount comparison uses the original R1 native cash component; an
    # OPEN/unresolved value is retained as such, never assigned to a fragment.
    result=sealed['result']
    if (rational(result['native_cash']['exact_signed_cost'])!=rational(cash['signed_cost_exact'])
            or any(result['native_cash'][key]!=cash[key] for key in ('event_id','position_id','symbol','settle_time_ms'))
            or digest(result['scope'])!=head['scope_sha256']):
        raise ValueError('original R1 native cost and genuine settlement differ')
    return sealed,receipt


HEADER_FIELDS=frozenset(('schema','kind','scope','scope_sha256','symbol','entry_id','position_id','physical_revision',
    'base_carrier_revision','physical_set_sha256','admission_id','source_plan_sha256','source_operation_id',
    'uid_receipt_id','native_account_uid_sha256','native_sequence_root','native_index_version','native_count',
    'head_epoch','prefix_epoch','schema_cookie','claim_sha256','carrier_sha256','bookings_sha256','events_sha256',
    'producer_row','source_windows','source_digests','source_manifest','source_completion_sha256',
    'uid_receipt_sha256','source_available_by_ms'))
SUMMARY_FIELDS=frozenset(('schema','kind','publication_sha256','publication_root','totals_root',
    'descriptor_sha256','native_count','page_count','source_available_by_ms'))
BINDING_FIELDS=frozenset(('schema','kind','scope','scope_sha256','entry_id','position_id','consumer_id',
    'publication_sha256','batch_sha256','payload_sha256','wal_sha256','producer_semantics',
    'allocation_exact','actual_subtracted_B','operand_remainder','source_available_by_ms'))


def _publication_totals_abi_data(header):
    """Two immutable header forms; an old header never implies the new count."""
    legacy=frozenset(('schema','kind','scope','scope_sha256','symbol','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','admission_id','source_plan_sha256','source_operation_id',
        'uid_receipt_id','native_account_uid_sha256','native_sequence_root','native_index_version','native_count',
        'head_epoch','prefix_epoch','schema_cookie','claim_sha256','carrier_sha256','bookings_sha256','events_sha256',
        'producer_row','source_windows','source_digests','source_manifest','source_completion_sha256',
        'uid_receipt_sha256','source_available_by_ms'))
    if (HEADER_FIELDS!=legacy or type(header) is not dict or type(header.get('schema')) is not int
            or header['schema']!=4 or header.get('kind')!='actual_native_cash_publication_header_v4'):
        raise ValueError('actual publication header ABI differs')
    if set(header)==legacy:return 1
    if (set(header)==legacy|{'totals_abi_version'} and type(header['totals_abi_version']) is int
            and header['totals_abi_version']==2):return 2
    raise ValueError('actual publication header totals ABI differs')


def _validate_publication_totals_data(header,totals):
    """Validate the actual cumulative page ABI without inventing old counters."""
    from trading.funding_allocation_v3_r1 import rational
    from trading.futures_physical_close_pending import FIELD
    abi=_publication_totals_abi_data(header)
    fields={'schema','kind','examined_count','source_available_by_ms','native_cost_exact',
        'unprojected_native_cash_exact','legacy_retained_count','consumers','open_exact_cost',
        'open_unknown_event_count','unresolved_exact','unresolved_event_count'}
    if abi==2:fields.add('open_nonzero_event_count')
    if (type(totals) is not dict or set(totals)!=fields or type(totals['schema']) is not int
            or (totals['schema'],totals['kind'])!=(
                (5,'actual_coupled_native_publication_totals_v5') if abi==2 else
                (4,'actual_coupled_native_publication_totals_v4'))):
        raise ValueError('actual coupled publication totals ABI differs')
    count=totals['examined_count']
    if type(count) is not int or not 0<=count<=header['native_count']:
        raise ValueError('actual publication examined count differs')
    counters=('legacy_retained_count','open_unknown_event_count','unresolved_event_count')
    if abi==2:counters+=('open_nonzero_event_count',)
    if any(type(totals[name]) is not int or not 0<=totals[name]<=count for name in counters):
        raise ValueError('actual publication event counter differs')
    if (type(totals['source_available_by_ms']) is not int
            or totals['source_available_by_ms']<header['source_available_by_ms']):
        raise ValueError('actual publication source availability differs')
    for name in ('native_cost_exact','unprojected_native_cash_exact','open_exact_cost','unresolved_exact'):
        rational(totals[name])
    consumers=totals['consumers'];fragments=header['producer_row'][FIELD]['fragments']
    if type(consumers) is not dict or set(consumers)!={fragment['consumer_id'] for fragment in fragments}:
        raise ValueError('actual publication consumer inventory differs')
    for consumer in consumers.values():
        if (type(consumer) is not dict or set(consumer)!={'exact_cost','unknown_event_count'}
                or type(consumer['unknown_event_count']) is not int
                or not 0<=consumer['unknown_event_count']<=count):
            raise ValueError('actual publication consumer counter differs')
        rational(consumer['exact_cost'])
    if abi==2 and (totals['open_nonzero_event_count']+totals['open_unknown_event_count']>count
            or (totals['open_nonzero_event_count']==0 and rational(totals['open_exact_cost'])!=0)):
        raise ValueError('actual publication per-event OPEN count differs')
    return abi


def _read_header_summary_db(conn,key):
    """Fixed-size immutable rows; this function never scans membership or R1."""
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual publication snapshot required')
    hash_text(key)
    header_size=conn.execute('SELECT typeof(header_body),length(header_body) FROM main.'+PUBLICATIONS+
        ' WHERE publication_sha256=?',(key,)).fetchone()
    summary_sizes=conn.execute('SELECT typeof(descriptor_body),length(descriptor_body),'
        'typeof(summary_body),length(summary_body) FROM main.'+SUMMARIES+' WHERE publication_sha256=?',(key,)).fetchone()
    if header_size is None or summary_sizes is None:
        raise PublicationPending('actual immutable complete publication missing')
    if (header_size[0]!='blob' or not 0<header_size[1]<=262144
            or summary_sizes[0]!='blob' or not 0<summary_sizes[1]<=8192
            or summary_sizes[2]!='blob' or not 0<summary_sizes[3]<=262144):
        raise ValueError('actual publication body exceeds original allocation cap')
    header_row=conn.execute('SELECT publication_sha256,admission_id,source_plan_sha256,scope_sha256,entry_id,'
        'position_id,physical_revision,base_carrier_revision,source_operation_id,uid_receipt_id,native_sequence_root,'
        'native_index_version,native_count,head_epoch,prefix_epoch,schema_cookie,header_body,account_scope '
        'FROM main.'+PUBLICATIONS+' WHERE publication_sha256=?',(key,)).fetchone()
    summary_row=conn.execute('SELECT publication_root,page_count,native_count,descriptor_body,descriptor_sha256,'
        'summary_body,head_epoch,prefix_epoch,publication_epoch,schema_cookie FROM main.'+SUMMARIES+
        ' WHERE publication_sha256=?',(key,)).fetchone()
    if header_row is None or summary_row is None:
        raise PublicationPending('actual immutable complete publication missing')
    header=_blob(header_row[16],262144);summary=_blob(summary_row[5],262144)
    descriptor=_blob(summary_row[3],8192)
    _publication_totals_abi_data(header)
    if (digest(header)!=key
            or header['scope_sha256']!=digest(header['scope']) or header_row[17]!=header['scope']['account_scope']
            or set(summary)!=SUMMARY_FIELDS or summary['schema']!=4
            or summary['kind']!='actual_native_cash_publication_summary_v4'
            or summary['publication_sha256']!=key):
        raise ValueError('actual publication header/summary form differs')
    projection=(key,header['admission_id'],header['source_plan_sha256'],digest(header['scope']),header['entry_id'],
        header['position_id'],header['physical_revision'],header['base_carrier_revision'],header['source_operation_id'],
        header['uid_receipt_id'],header['native_sequence_root'],2,header['native_count'],header['head_epoch'],
        header['prefix_epoch'],header['schema_cookie'])
    if tuple(header_row[:16])!=projection:
        raise ValueError('actual publication SQL header projection differs')
    if (tuple(summary_row[:3])!=(summary['publication_root'],summary['page_count'],summary['native_count'])
            or summary_row[4]!=summary['descriptor_sha256'] or summary_row[6]!=header['head_epoch']
            or summary['native_count']!=header['native_count']
            or summary['page_count']!=(header['native_count']+PAGE_SIZE-1)//PAGE_SIZE
            or type(descriptor) is not dict or descriptor.get('schema')!=2
            or descriptor.get('policy_id')!=POLICY or descriptor.get('commit_ready') is not None
            or descriptor.get('batch_sha256')!=summary_row[4]
            or digest({k:v for k,v in descriptor.items() if k not in ('batch_sha256','commit_ready')})!=summary_row[4]):
        raise ValueError('actual complete descriptor2/summary projection differs')
    ref=descriptor.get('durable_ref')
    from trading.native_cash_price_evidence_v4 import validate_publication_reference
    validate_publication_reference(ref)
    if (ref['publication_sha256']!=key or ref['publication_root']!=summary['publication_root']
            or any(ref[k]!=header[k] for k in ('source_plan_sha256','admission_id','source_operation_id',
                'uid_receipt_id','native_count','native_index_version'))
            or ref['allocation_head_epoch']!=header['head_epoch'] or ref['page_count']!=summary['page_count']):
        raise ValueError('actual descriptor2 durable source reference differs')
    return dict(header=header,summary=summary,descriptor=descriptor,
        header_row=tuple(header_row),summary_row=tuple(summary_row))


def _current_metadata_db(conn,header):
    from core.futrend_allocation_native_batches_v2 import _read_native_head_epoch_db
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual publication metadata transaction required')
    scope_sha=header['scope_sha256']
    cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
    head=_read_native_head_epoch_db(conn,scope_sha,header['position_id'])
    prefix=_read_actual_prefix_epoch_db(conn,header['entry_id'],scope_sha,'mexc',header['position_id'])
    own=conn.execute('SELECT scope_sha256,position_id,revision FROM main.'+EPOCHS+' WHERE entry_id=?',
        (header['entry_id'],)).fetchone()
    if own is None or tuple(own[:2])!=(scope_sha,header['position_id']):
        raise ValueError('actual publication financial epoch missing/conflicting')
    return dict(current_head_epoch=_integer(head),prefix_epoch=_integer(prefix),
        publication_epoch=_integer(own[2]),schema_cookie=_integer(cookie))


class _RecoveryPublicationBinding:
    """Turn-local read provenance, without registration, handles or authority bits."""
    __slots__=('connection','thread','carrier','scope','symbol','abort_fence','key','pin','fence_pin',
        'scope_sha256','entry_id','position_id','result','schema_cookie','temporary_schema_cookie','source_identities')


def _read_recovery_publication_pin_db(conn,key):
    return conn.execute('SELECT h.source_plan_sha256,h.scope_sha256,h.entry_id,h.position_id,'
        'h.physical_revision,h.base_carrier_revision,h.source_operation_id,h.uid_receipt_id,h.native_count,h.head_epoch,'
        's.publication_root,s.descriptor_sha256,p.physical_set_sha256,'
        'u.source_operation_id,u.scope_sha256,h.admission_id,s.native_count '
        'FROM main.'+PUBLICATIONS+' h JOIN main.'+SUMMARIES+' s ON s.publication_sha256=h.publication_sha256 '
        'JOIN main.futrend_allocation_plans_v4 p ON p.plan_sha256=h.source_plan_sha256 '
        'JOIN main.futrend_settlement_uid_read_receipts_v2 u ON u.receipt_id=h.uid_receipt_id '
        'WHERE h.publication_sha256=?',(key,)).fetchone()


def _prepare_recovery_function_identity_data(function):
    """PRE only: closed flat callable profile for the final metadata CAS."""
    from types import CodeType,FunctionType
    if type(function) is not FunctionType:
        raise ValueError('actual recovery function required')
    module=sys.modules.get(function.__module__);name=function.__name__
    if module is None or vars(module).get(name) is not function:
        raise ValueError('actual recovery defining module changed')
    def small(value):
        kind=type(value)
        if kind in (type(None),bool,int,CodeType):return kind,value
        # Flat literal DAY phase defaults are bounded native text, never SQL,
        # nested DATA or a callable/str-subclass dispatch.
        if kind is str and len(value)<=64 and len(value.encode('utf8'))<=64:return kind,value
        if kind is FunctionType and value.__defaults__ is None and value.__kwdefaults__ is None and value.__closure__ is None:
            return kind,value,value.__code__,value.__globals__
        raise ValueError('unsupported publication recovery small-value profile')
    defaults,keywords,closure=function.__defaults__,function.__kwdefaults__,function.__closure__
    if defaults is not None and (type(defaults) is not tuple or len(defaults)>8):
        raise ValueError('unsupported publication recovery positional defaults')
    if keywords is not None and (type(keywords) is not dict or len(keywords)>8
            or any(type(key) is not str or len(key)>64 for key in keywords)):
        raise ValueError('unsupported publication recovery keyword defaults')
    if closure is not None and (type(closure) is not tuple or len(closure)>8):
        raise ValueError('unsupported publication recovery closure')
    return (function,function.__code__,function.__globals__,defaults,keywords,closure,
        () if defaults is None else tuple(small(value) for value in defaults),
        () if keywords is None else tuple((key,small(value)) for key,value in keywords.items()),
        () if closure is None else tuple((cell,small(cell.cell_contents)) for cell in closure),module,name)


def _same_recovery_small_value(value,pin):
    from types import CodeType,FunctionType
    if type(value) is not pin[0]:return False
    if pin[0] in (type(None),bool,int):return value==pin[1]
    if pin[0] is str:
        return (type(pin[1]) is str and len(value)<=64 and len(pin[1])<=64
            and len(value.encode('utf8'))<=64 and len(pin[1].encode('utf8'))<=64
            and value==pin[1])
    if pin[0] is CodeType:return value is pin[1]
    return (pin[0] is FunctionType and value is pin[1] and value.__code__ is pin[2]
        and value.__globals__ is pin[3] and value.__defaults__ is None
        and value.__kwdefaults__ is None and value.__closure__ is None)


def prepare_retained_native_publication_snapshot_binding_db(conn,carrier,runtime_scope,symbol,*,abort_fence=None):
    """Validate full immutable bodies/schema before any State reservation."""
    from core import futrend_publication_recovery_snapshot_v2 as recovery
    frame=sys._getframe(1)
    caller=getattr(recovery,'read_publication_recovery_snapshot_db',None)
    if (caller is None or frame.f_code is not caller.__code__ or frame.f_globals is not vars(recovery)
            or frame.f_locals.get('conn') is not conn or frame.f_locals.get('carrier') is not carrier
            or frame.f_locals.get('runtime_scope') is not runtime_scope or frame.f_locals.get('symbol') is not symbol
            or frame.f_locals.get('publication_preparer') is not prepare_retained_native_publication_snapshot_binding_db
            or not frame.f_locals['publication_preparer_proof'].matches(prepare_retained_native_publication_snapshot_binding_db)
            or frame.f_locals.get('reader_owner') is not caller or not frame.f_locals['reader_owner_proof'].matches(caller)
            or type(conn) is not sqlite3.Connection or conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual original publication recovery read frame required')
    host=frame.f_locals.get('host')
    if (host is None or symbol in host.state._allocation_write_owners
            or symbol in host.state._allocation_write_inflight):
        raise ValueError('full publication preparation must precede actual State reservation')
    source_batch=carrier['batch']
    if source_batch is None:
        if type(abort_fence) is not dict or abort_fence.get('schema')!=2:
            raise ValueError('actual terminal publication abort marker required')
        def read_key():
            verify_schema23(conn)
            found=conn.execute('SELECT publication_sha256 FROM main.'+FENCES+' WHERE fence_id=?',
                (_integer(abort_fence['fence_id'],1),)).fetchone()
            if found is None:raise ValueError('actual publication abort fence missing')
            return found[0]
        publication_key=_read_transaction(conn,read_key)
    else:
        if type(source_batch) is not dict or source_batch.get('schema')!=2:
            raise ValueError('actual native publication descriptor2 required')
        publication_key=source_batch['durable_ref']['publication_sha256']
    totals_prepared=_prepare_certified_totals_db(conn,publication_key)
    def read():
        verify_schema23(conn)
        batch=carrier['batch'];fence_pin=None
        if batch is None:
            if (type(abort_fence) is not dict or abort_fence.get('schema')!=2
                    or frame.f_locals['expected_row'].get('futrend_cash_abort_fence_v1')!=abort_fence):
                raise ValueError('actual publication abort2 marker required')
            fence=conn.execute('SELECT publication_sha256,consumer_id,fence_key FROM main.'+FENCES+
                ' WHERE fence_id=?',(_integer(abort_fence['fence_id'],1),)).fetchone()
            if fence is None:
                raise ValueError('actual retained publication abort fence missing')
            if (fence[2]!=canonical(_native_fence_core_data(abort_fence),4096) or fence[0]!=abort_fence['publication_sha256']
                    or fence[1]!=abort_fence['consumer_id']
                    or abort_fence['scope_sha256']!=digest(runtime_scope) or abort_fence['entry_id']!=carrier['entry_id']):
                raise ValueError('actual publication abort2 row differs')
            key=fence[0]
            fence_pin=tuple(conn.execute('SELECT fence_id,publication_sha256,consumer_id,wal_sha256 '
                'FROM main.'+FENCES+' WHERE fence_id=?',(abort_fence['fence_id'],)).fetchone())
        else:
            if abort_fence is not None or type(batch) is not dict or batch.get('schema')!=2 or batch.get('policy_id')!=POLICY:
                raise ValueError('actual retained publication descriptor2 required')
            key=batch['durable_ref']['publication_sha256']
        data=totals_prepared.data
        _certified_totals_db(conn,data,prepared=totals_prepared)
        stored=_read_recovery_publication_pin_db(conn,key)
        if stored is None:
            raise PublicationPending('actual retained complete publication metadata missing')
        (source_plan,scope_sha,entry_id,position_id,physical_revision,base_revision,source_operation,uid_receipt,
            native_count,head_epoch,publication_root,descriptor_sha,physical_set_sha,
            uid_operation,uid_scope,admission_id,summary_count)=tuple(stored)
        physical_symbol=symbol if '/' in symbol else symbol+'/USDT:USDT'
        if (scope_sha!=digest(runtime_scope) or entry_id!=carrier['entry_id']
                or carrier['symbol']!=physical_symbol or physical_revision>carrier['physical_revision']
                or uid_operation!=source_operation or uid_scope!=scope_sha or summary_count!=native_count):
            raise ValueError('actual publication and physical recovery metadata differ')
        if batch is not None:
            ref=batch['durable_ref']
            if (canonical(dict(batch,commit_ready=None),8192)!=data['summary_row'][3]
                    or batch['batch_sha256']!=descriptor_sha or batch['physical_revision']!=physical_revision
                    or batch['physical_set_sha256']!=physical_set_sha
                    or tuple(ref[k] for k in ('source_plan_sha256','admission_id','source_operation_id',
                        'uid_receipt_id','native_count','publication_root','allocation_head_epoch'))
                        !=(source_plan,admission_id,source_operation,uid_receipt,native_count,publication_root,head_epoch)):
                raise ValueError('actual retained descriptor2 metadata differs')
        metadata_header=dict(scope=runtime_scope,scope_sha256=scope_sha,entry_id=entry_id,position_id=position_id)
        result=dict(publication_sha256=key,
            source_plan_sha256=source_plan,publication_root=publication_root,
            source_operation_id=source_operation,uid_receipt_id=uid_receipt,native_count=native_count,
            physical_revision=physical_revision,base_carrier_revision=base_revision,expected_head_epoch=head_epoch,
            descriptor_sha256=descriptor_sha,**_current_metadata_db(conn,metadata_header))
        result['claim_epoch']=_read_claim_epoch_db(conn,symbol)
        prepared=_RecoveryPublicationBinding()
        prepared.connection=conn;prepared.thread=threading.current_thread();prepared.carrier=carrier
        prepared.scope=runtime_scope;prepared.symbol=symbol;prepared.abort_fence=abort_fence
        prepared.key=key;prepared.pin=tuple(stored);prepared.fence_pin=fence_pin
        prepared.scope_sha256=scope_sha;prepared.entry_id=entry_id;prepared.position_id=position_id
        prepared.result=result;prepared.schema_cookie=result['schema_cookie']
        prepared.temporary_schema_cookie=conn.execute('PRAGMA temp.schema_version').fetchone()[0]
        from core.futrend_allocation_native_batches_v2 import _read_native_head_epoch_db
        from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
        prepared.source_identities=tuple(_prepare_recovery_function_identity_data(function) for function in
            (caller,read_retained_native_publication_snapshot_binding_db,_read_recovery_publication_pin_db,
             _read_claim_epoch_db,_integer,_validate_constants,_same_recovery_small_value,
             _read_native_head_epoch_db,_read_actual_prefix_epoch_db))
        return prepared
    return _read_transaction(conn,read)


def read_retained_native_publication_snapshot_binding_db(conn,carrier,runtime_scope,symbol,*,
        abort_fence=None,prepared_binding):
    """Final actual metadata CAS: no bodies, decoding, hashing or file I/O."""
    from core import futrend_publication_recovery_snapshot_v2 as recovery
    from core.futrend_allocation_native_batches_v2 import _read_native_head_epoch_db
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    frame=sys._getframe(1);caller=recovery.read_publication_recovery_snapshot_db
    prepared=prepared_binding
    if (frame.f_code is not caller.__code__ or frame.f_globals is not vars(recovery)
            or frame.f_locals.get('conn') is not conn or frame.f_locals.get('publication_prepared') is not prepared
            or type(prepared) is not _RecoveryPublicationBinding or prepared.connection is not conn
            or prepared.thread is not threading.current_thread() or prepared.carrier is not carrier
            or prepared.scope is not runtime_scope or prepared.symbol!=symbol or prepared.abort_fence is not abort_fence
            or type(conn) is not sqlite3.Connection or not conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual prepared publication metadata reader frame required')
    actual_functions=(caller,read_retained_native_publication_snapshot_binding_db,
        _read_recovery_publication_pin_db,_read_claim_epoch_db,_integer,_validate_constants,
        _same_recovery_small_value,_read_native_head_epoch_db,_read_actual_prefix_epoch_db)
    if (frame.f_locals.get('publication_reader') is not actual_functions[1]
            or frame.f_locals.get('reader_owner') is not caller
            or len(actual_functions)!=len(prepared.source_identities)):
        raise ValueError('actual prepared publication code identity changed')
    # First bind every callable, including the small-value comparator, before
    # invoking any of them. No FrozenFunction.matches/code digest under State.
    for actual,pin in zip(actual_functions,prepared.source_identities):
        function,code,namespace,defaults,keywords,closure,positional,keyword,cells,module,name=pin
        if (actual is not function or function.__code__ is not code or function.__globals__ is not namespace
                or function.__defaults__ is not defaults or function.__kwdefaults__ is not keywords
                or function.__closure__ is not closure or sys.modules.get(function.__module__) is not module
                or vars(module).get(name) is not function):
            raise ValueError('actual prepared publication callable identity changed')
    for pin in prepared.source_identities:
        function,code,namespace,defaults,keywords,closure,positional,keyword,cells,module,name=pin
        if defaults is not None and (len(defaults)!=len(positional)
                or any(not _same_recovery_small_value(value,saved) for value,saved in zip(defaults,positional))):
            raise ValueError('actual publication positional default value changed')
        if keywords is not None and (len(keywords)!=len(keyword)
                or any(key not in keywords or not _same_recovery_small_value(keywords[key],saved) for key,saved in keyword)):
            raise ValueError('actual publication keyword keyset/value changed')
        if closure is not None and (len(closure)!=len(cells)
                or any(cell is not saved_cell or not _same_recovery_small_value(cell.cell_contents,saved)
                    for cell,(saved_cell,saved) in zip(closure,cells))):
            raise ValueError('actual publication closure cell/value changed')
    _validate_constants()
    if conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=prepared.temporary_schema_cookie:
        raise ValueError('actual recovery temporary schema changed after PRE')
    pin=_read_recovery_publication_pin_db(conn,prepared.key)
    cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
    if pin is None or tuple(pin)!=prepared.pin or cookie!=prepared.schema_cookie:
        raise ValueError('actual immutable publication/schema pin changed')
    if prepared.fence_pin is not None:
        fence=conn.execute('SELECT fence_id,publication_sha256,consumer_id,wal_sha256 FROM main.'+FENCES+
            ' WHERE fence_id=?',(prepared.fence_pin[0],)).fetchone()
        if fence is None or tuple(fence)!=prepared.fence_pin:
            raise ValueError('actual retained publication abort pin changed')
    own=conn.execute('SELECT scope_sha256,position_id,revision FROM main.'+EPOCHS+' WHERE entry_id=?',
        (prepared.entry_id,)).fetchone()
    if own is None or tuple(own[:2])!=(prepared.scope_sha256,prepared.position_id):
        raise ValueError('actual publication epoch identity changed')
    result=dict(prepared.result)
    result.update(current_head_epoch=_read_native_head_epoch_db(conn,prepared.scope_sha256,prepared.position_id),
        prefix_epoch=_read_actual_prefix_epoch_db(conn,prepared.entry_id,prepared.scope_sha256,'mexc',prepared.position_id),
        publication_epoch=own[2],schema_cookie=cookie,claim_epoch=_read_claim_epoch_db(conn,symbol))
    return result


def _prepare_header_data(conn,basis,*,row,symbol,scope,snapshot):
    from core.futrend_allocation_native_batches_v2 import _effective_native_head_epoch
    from trading.futrend_cash_batch_plan import physical_set_sha256
    plan=basis['source_plan'];original=plan['header'];carrier=snapshot['carrier']
    funding=_completed_funding_data(conn,basis)
    native=basis['native_batch'];count=original['payment_count']
    if (original['schema']!=20 or original.get('header_abi_version')!=2
            or original['scope']!=scope or digest(plan)!=basis['plan_row']['plan_sha256']
            or original['entry_id']!=carrier['entry_id'] or carrier['batch'] is not None
            or original['physical_revision']!=carrier['physical_revision']
            or original['base_carrier_revision']!=carrier['revision']
            or original['physical_set_sha256']!=physical_set_sha256(carrier)
            or funding['coverage']!=count or native is None
            or native['sequence'][2]!=count or native['sequence'][1]!=funding['summary'][0]
            or native['batch'][3]!=count or native['seal'] is None
            or native['seal'][1]!=native['batch'][1]
            or _effective_native_head_epoch(native)!=basis['head_epoch']
            or any(basis['completion'][k]!=snapshot[k] for k in
                ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))):
        raise ValueError('actual completed Source20/physical generation differs')
    header=dict(schema=4,kind='actual_native_cash_publication_header_v4',scope=deepcopy(scope),scope_sha256=digest(scope),symbol=symbol,
        entry_id=carrier['entry_id'],position_id=snapshot['entry_identity']['position_id'],
        physical_revision=carrier['physical_revision'],base_carrier_revision=carrier['revision'],
        physical_set_sha256=physical_set_sha256(carrier),admission_id=basis['admission']['admission_id'],
        source_plan_sha256=basis['plan_row']['plan_sha256'],source_operation_id=funding['funding']['source_operation_id'],
        uid_receipt_id=funding['uid_receipt'][0],native_account_uid_sha256=funding['funding']['native_account_uid_sha256'],
        native_sequence_root=funding['summary'][0],native_index_version=2,native_count=count,
        head_epoch=basis['head_epoch'],prefix_epoch=basis['prefix_epoch'],schema_cookie=basis['schema_cookie'],
        claim_sha256=snapshot['claim_sha256'],carrier_sha256=snapshot['carrier_sha256'],
        bookings_sha256=snapshot['bookings_sha256'],events_sha256=snapshot['events_sha256'],producer_row=deepcopy(row),
        source_windows=deepcopy(original['source_windows']),source_digests=dict(
            entry_identity_sha256=original['entry_identity_sha256'],activity_facts_sha256=original['activity_facts_sha256'],
            funding_facts_sha256=original['funding_facts_sha256'],bookings_read_sha256=original['initial_bookings_sha256'],
            cash_events_read_sha256=original['initial_events_sha256'],source_policy_sha256=original['source_policy_sha256']),
        source_manifest=json.loads(basis['plan_row']['manifest_body']),
        source_completion_sha256=digest(basis['completion']),uid_receipt_sha256=funding['uid_receipt'][10],
        source_available_by_ms=funding['available_by_ms'],totals_abi_version=2)
    if _publication_totals_abi_data(header)!=2:
        raise ValueError('closed publication header construction differs')
    raw=canonical(header,262144)
    return header,raw,hashlib.sha256(raw).hexdigest()


def _initial_totals_data(header):
    """An empty sum is valid only alongside the real complete N=0 source."""
    from trading.funding_allocation_v3_r1 import pack
    from trading.futures_physical_close_pending import FIELD
    consumers=header['producer_row'][FIELD]['fragments']
    abi=_publication_totals_abi_data(header)
    totals=dict(schema=4,kind='actual_coupled_native_publication_totals_v4',examined_count=0,
        source_available_by_ms=header['source_available_by_ms'],native_cost_exact=pack(Fraction(0)),
        unprojected_native_cash_exact=pack(Fraction(0)),legacy_retained_count=0,
        consumers={fragment['consumer_id']:dict(exact_cost=pack(Fraction(0)),unknown_event_count=0)
            for fragment in consumers},open_exact_cost=pack(Fraction(0)),open_unknown_event_count=0,
        unresolved_exact=pack(Fraction(0)),unresolved_event_count=0)
    if abi==2:
        totals.update(schema=5,kind='actual_coupled_native_publication_totals_v5',open_nonzero_event_count=0)
    return totals


def _accumulate_result_data(totals,result,cash,*,legacy=False):
    from trading.funding_allocation_v3_r1 import pack,rational
    from trading.funding_allocation_v3_r1 import OPEN
    if OPEN!='@open':raise ValueError('actual original R1 OPEN identity differs')
    counted=(totals.get('schema'),totals.get('kind'))==(5,'actual_coupled_native_publication_totals_v5')
    if counted:
        if type(totals.get('open_nonzero_event_count')) is not int or totals['open_nonzero_event_count']<0:
            raise ValueError('actual per-event OPEN counter missing')
    elif ((totals.get('schema'),totals.get('kind'))!=(4,'actual_coupled_native_publication_totals_v4')
            or 'open_nonzero_event_count' in totals):
        raise ValueError('actual cumulative OPEN ABI differs')
    totals['examined_count']+=1
    totals['native_cost_exact']=pack(rational(totals['native_cost_exact'])+rational(cash['signed_cost_exact']))
    if legacy:
        # An unchanged legacy event has no original R1 result. Retain that
        # distinction; it cannot become an invented exact-zero component.
        totals['legacy_retained_count']+=1
        for consumer in totals['consumers'].values():
            consumer['unknown_event_count']+=1
        totals['open_unknown_event_count']+=1
        totals['unresolved_event_count']+=1
        return
    totals['unprojected_native_cash_exact']=pack(rational(totals['unprojected_native_cash_exact'])-
        rational(cash['signed_cost_exact']))
    components={component['consumer_id']:component for component in result['components']}
    if len(components)!=len(result['components']) or set(components)!=set(totals['consumers'])|{OPEN}:
        raise ValueError('complete original R1 physical/OPEN inventory differs')
    for consumer_id,target in totals['consumers'].items():
        exact=components[consumer_id]['exact_cost']
        if exact is None:target['unknown_event_count']+=1
        else:target['exact_cost']=pack(rational(target['exact_cost'])+rational(exact))
    open_cost=components[OPEN]['exact_cost']
    if open_cost is None:totals['open_unknown_event_count']+=1
    else:
        event_open=rational(open_cost)
        totals['open_exact_cost']=pack(rational(totals['open_exact_cost'])+event_open)
        if counted and event_open!=0:totals['open_nonzero_event_count']+=1
    totals['unresolved_exact']=pack(rational(totals['unresolved_exact'])+rational(result['unresolved']['exact_cost']))
    if result['unresolved']['members'] or result['budget']['exhaustive'] is not True:
        totals['unresolved_event_count']+=1


def _validate_booked_components_data(conn,*,header,event_id,result):
    """Compare previous true per-event R1 components, never a trade's B sum."""
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    from trading.allocation_replay_basis_v1 import NodeReader
    actual={value['consumer_id']:value for value in result['components']}
    def read():
        booked=conn.execute('SELECT publication_sha256,consumer_id,binding_body FROM main.'+TRADES+
            ' WHERE entry_id=? ORDER BY trade_id LIMIT 129',(header['entry_id'],)).fetchall()
        if len(booked)>128:
            raise ValueError('actual physical booked consumer count exceeds source bound')
        previous=[]
        for publication,consumer,raw in booked:
            body=_blob(raw,32768)
            if (body['entry_id']!=header['entry_id'] or body['scope']!=header['scope']
                    or body['position_id']!=header['position_id'] or body['consumer_id']!=consumer
                    or body['publication_sha256']!=publication):
                raise ValueError('actual prior booked publication consumer differs')
            row=conn.execute('SELECT result_root,legacy_event_record_id FROM main.'+MEMBERS+
                ' WHERE publication_sha256=? AND native_event_id=?',(publication,event_id)).fetchone()
            if row is not None:previous.append((consumer,tuple(row)))
        return previous
    previous=_read_transaction(conn,read)
    reader=NodeReader(_ActualReplayNodeLookup(conn))
    for consumer,(root,legacy_id) in previous:
        if root is None or legacy_id is not None:
            raise PublicationPending('old true booked event has no comparable original R1 component')
        old=reader.value(dict(ref=root))
        matches=[value for value in old['components'] if value['consumer_id']==consumer]
        if (len(matches)!=1 or matches[0]['exact_cost'] is None or consumer not in actual
                or actual[consumer]['exact_cost'] is None
                or actual[consumer]['exact_cost']!=matches[0]['exact_cost']):
            raise PublicationPending('actual booked original per-event allocation conflicts with current R1')


def _prepare_publication_page_data(conn,header,publication_sha256,*,scan_from,totals,previous_page_root):
    from core.futrend_allocation_native_batches_v2 import _actual_native_handle_db
    from trading.allocation_replay_basis_v1 import NodeWriter
    if (type(scan_from) is not int or scan_from<0 or scan_from%PAGE_SIZE
            or scan_from>=header['native_count'] or totals['examined_count']!=scan_from):
        raise ValueError('actual contiguous native publication page cursor required')
    _validate_publication_totals_data(header,totals)
    end=min(scan_from+PAGE_SIZE,header['native_count']);aggregate=deepcopy(totals);members=[];sqlrows=[]
    for native_index in range(scan_from,end):
        handle,native=_actual_native_handle_db(conn,header['source_manifest'],native_index)
        rows=_event_rows_data(conn,scope_sha256=digest(header['scope']),position_id=header['position_id'],
            native_uid=header['native_account_uid_sha256'],operation=header['source_operation_id'],event_id=native['event_id'])
        cash,receipt=_cash_receipt_data(rows,operation=header['source_operation_id'],
            native_uid=header['native_account_uid_sha256'],position_id=header['position_id'],native=native)
        if handle!={'ref':rows['payment'][1]}:
            raise ValueError('native global ordinal/index/source payment root differs')
        legacy_id=rows['cash'][4]
        if (legacy_id is not None)!=(rows['cash'][5]=='retained_legacy_reference'):
            raise ValueError('actual retained legacy economic suppression differs')
        sealed=allocation_receipt=None
        if legacy_id is None:
            sealed,allocation_receipt=_full_result_data(conn,rows,cash=cash)
            if sealed['result']['entry_id']!=header['entry_id']:
                raise ValueError('original full R1 entry generation differs')
            _validate_booked_components_data(conn,header=header,event_id=native['event_id'],result=sealed['result'])
        _accumulate_result_data(aggregate,None if sealed is None else sealed['result'],cash,legacy=legacy_id is not None)
        available=max(receipt[5],header['source_available_by_ms'],0 if allocation_receipt is None else allocation_receipt[4])
        aggregate['source_available_by_ms']=max(aggregate['source_available_by_ms'],available)
        member=dict(schema=4,kind='actual_native_publication_member_v4',publication_sha256=publication_sha256,
            native_index_version=2,native_index=native_index,native_event_id=native['event_id'],
            source_operation_id=header['source_operation_id'],source_input_root=handle['ref'],cash_record_id=rows['cash'][0],
            cash_receipt_id=receipt[0],cash_sha256=rows['cash'][2],cash_receipt_sha256=receipt[7],
            scope_sha256=digest(header['scope']),position_id=header['position_id'],
            head_revision=None if sealed is None else sealed['row'][3],
            result_root=None if sealed is None else sealed['row'][8],
            result_sha256=None if sealed is None else sealed['row'][4],
            allocation_receipt_id=None if allocation_receipt is None else allocation_receipt[0],
            allocation_receipt_sha256=None if allocation_receipt is None else allocation_receipt[9],
            legacy_event_record_id=legacy_id,source_available_by_ms=available)
        raw=canonical(member,32768);members.append(member)
        sqlrows.append((publication_sha256,native_index,2,native['event_id'],header['source_operation_id'],
            handle['ref'],rows['cash'][0],receipt[0],digest(header['scope']),header['position_id'],member['head_revision'],
            member['result_root'],member['allocation_receipt_id'],legacy_id,raw,hashlib.sha256(raw).hexdigest()))
    if (scan_from==0)!=(previous_page_root is None):
        raise ValueError('actual publication page chain predecessor differs')
    if previous_page_root is not None:hash_text(previous_page_root)
    _validate_publication_totals_data(header,aggregate)
    writer=NodeWriter();totals_root=writer.encode(aggregate)['ref']
    page_root=writer.encode(dict(schema=4,kind='actual_native_publication_page_v4',
        publication_sha256=publication_sha256,native_index_version=2,scan_from=scan_from,scan_to=end,
        previous_page_root=previous_page_root,totals_root=totals_root,members=members))['ref']
    canonical(aggregate,262144)
    return dict(scan_from=scan_from,scan_to=end,page_index=scan_from//PAGE_SIZE,
        members=tuple(sqlrows),page_root=page_root,totals_root=totals_root,totals=aggregate,nodes=writer.nodes)


class _CertifiedPublicationRead:
    __slots__=('connection','thread','data','pins','totals','trade_id','scope','metadata_guard','metadata_proofs')
    def __init__(self,conn,data,pins,totals):
        caller=sys._getframe(1)
        if caller.f_code is not _prepare_certified_totals_db.__code__ or caller.f_globals is not globals():
            raise ValueError('original publication idle PRE constructor required')
        self.connection=conn;self.thread=threading.current_thread();self.data=data;self.pins=pins;self.totals=totals
        self.trade_id=None;self.scope=None;self.metadata_guard=None;self.metadata_proofs=()


def _read_certified_totals_pins_db(conn,data):
    """Fixed immutable SQL subjects only; no body materialization or DAG walk."""
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual publication root-pin snapshot required')
    header,summary=data['header'],data['summary'];key=summary['publication_sha256']
    h=conn.execute('SELECT publication_sha256,admission_id,source_plan_sha256,scope_sha256,entry_id,position_id,'
        'physical_revision,base_carrier_revision,source_operation_id,uid_receipt_id,native_sequence_root,'
        'native_index_version,native_count,head_epoch,prefix_epoch,schema_cookie,account_scope '
        'FROM main.'+PUBLICATIONS+' WHERE publication_sha256=?',(key,)).fetchone()
    expected_h=(key,header['admission_id'],header['source_plan_sha256'],header['scope_sha256'],header['entry_id'],
        header['position_id'],header['physical_revision'],header['base_carrier_revision'],header['source_operation_id'],
        header['uid_receipt_id'],header['native_sequence_root'],2,header['native_count'],header['head_epoch'],
        header['prefix_epoch'],header['schema_cookie'],header['scope']['account_scope'])
    r=conn.execute('SELECT publication_root,page_count,native_count,descriptor_sha256,head_epoch,prefix_epoch,'
        'publication_epoch,schema_cookie FROM main.'+SUMMARIES+' WHERE publication_sha256=?',(key,)).fetchone()
    expected_r=tuple(data['summary_row'][index] for index in (0,1,2,4,6,7,8,9))
    if h is None or tuple(h)!=expected_h or r is None or tuple(r)!=expected_r:
        raise ValueError('actual immutable publication header/summary pins differ')
    last=conn.execute('SELECT page_index,scan_to,page_root,totals_root FROM main.'+PAGES+
        ' WHERE publication_sha256=? ORDER BY page_index DESC LIMIT 1',(key,)).fetchone()
    uid=conn.execute('SELECT available_by_ms,receipt_sha256,source_operation_id FROM '
        'main.futrend_settlement_uid_read_receipts_v2 WHERE receipt_id=?',(header['uid_receipt_id'],)).fetchone()
    if uid is None or tuple(uid)!=(header['source_available_by_ms'],header['uid_receipt_sha256'],header['source_operation_id']):
        raise ValueError('actual publication UID receipt pin differs')
    return (tuple(h),tuple(r),None if last is None else tuple(last),tuple(uid),
        conn.execute('PRAGMA main.schema_version').fetchone()[0],conn.execute('PRAGMA temp.schema_version').fetchone()[0])


def _prepare_certified_totals_db(conn,key):
    """Short SQL PRE -> original idle DAG reads -> short immutable-pin CAS."""
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('actual publication totals PRE requires idle SQLite')
    from core import database as db
    from trading.native_training_qualification import _origin
    specs=((__name__,'_prepare_certified_totals_db'),(__name__,'_read_header_summary_db'),
        (__name__,'_read_certified_totals_pins_db'),(__name__,'verify_schema23'),
        ('core.futrend_allocation_dag_sql_v1','_read_actual_replay_values_db'),
        ('core.futrend_allocation_dag_sql_v1','_ActualReplayNodeLookup.__init__'),
        ('core.futrend_allocation_dag_sql_v1','_ActualReplayNodeLookup.__call__'),
        ('core.futrend_allocation_dag_sql_v1','_read_replay_node_page_db'),
        ('core.futrend_allocation_dag_sql_v1','_decode_actual_replay_closure_data'),
        ('trading.allocation_replay_basis_v1','NodeReader.__init__'),
        ('trading.allocation_replay_basis_v1','NodeReader.node'),
        ('trading.allocation_replay_basis_v1','NodeReader.value'),
        ('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init'),
        (__name__,'_CertifiedPublicationRead.__init__'),(__name__,'_certified_totals_db'),
        (__name__,'_publication_totals_abi_data'),(__name__,'_validate_publication_totals_data'),
        (__name__,'_initial_totals_data'))
    bindings=tuple(_origin(module,name) for module,name in specs)
    values_reader=bindings[4][0]
    retirement_owners=tuple((name,function,function.__code__,function.__globals__) for (module,name),(function,proof)
        in zip(specs,bindings) if module=='core.database')
    if any(function.__defaults__ is not None or function.__kwdefaults__ is not None or function.__closure__ is not None
            for name,function,code,namespace in retirement_owners):
        raise ValueError('actual idle DAG retirement owner profile differs')
    def first():
        verify_schema23(conn)
        data=_read_header_summary_db(conn,key)
        return data,_read_certified_totals_pins_db(conn,data)
    try:
        data,pins=_read_transaction(conn,first)
        header,summary=data['header'],data['summary'];last=pins[2]
        publication,totals=values_reader(conn,(summary['publication_root'],summary['totals_root']))
        expected=dict(schema=4,kind='actual_complete_native_publication_v4',publication_sha256=key,
            native_sequence_root=header['native_sequence_root'],native_count=header['native_count'],
            page_count=summary['page_count'],last_page_root=None if last is None else last[2],
            totals_root=summary['totals_root'],uid_receipt_sha256=header['uid_receipt_sha256'])
        if publication!=expected:raise ValueError('actual sealed publication source/coverage root differs')
        if header['native_count']==0:
            if last is not None:raise ValueError('actual empty native sequence contains publication pages')
        elif (last is None or last[:2]!=(summary['page_count']-1,header['native_count']) or last[3]!=summary['totals_root']):
            raise ValueError('actual complete contiguous publication page coverage missing')
        canonical(totals,262144)
        _validate_publication_totals_data(header,totals)
        if (totals['examined_count']!=header['native_count']
                or totals['source_available_by_ms']!=summary['source_available_by_ms']
                or totals['source_available_by_ms']<header['source_available_by_ms']):
            raise ValueError('actual final coupled aggregate/source availability differs')
        if header['native_count']==0 and totals!=_initial_totals_data(header):
            raise ValueError('actual native empty aggregate differs from proved empty source')
        fresh=_read_transaction(conn,lambda:_read_certified_totals_pins_db(conn,data))
        if fresh!=pins:raise ValueError('actual publication pins changed across idle DAG decoding')
    except BaseException as primary:
        # The genuine idle child owns its own read TX. If its original rollback
        # failed, this known-idle PRE owns the leaked child cleanup as well.
        if getattr(db._conn_local,'conn',None) is conn and conn.in_transaction:
            try:conn.rollback()
            except BaseException as cleanup:
                _add_native_cleanup_note(primary,'Native idle DAG rollback failure: '+type(cleanup).__name__)
                try:
                    if any(getattr(db,name,None) is not function or function.__code__ is not code
                            or function.__globals__ is not namespace or function.__defaults__ is not None
                            or function.__kwdefaults__ is not None or function.__closure__ is not None
                            for name,function,code,namespace in retirement_owners):
                        raise ValueError('actual idle DAG retirement owner changed')
                    retirement=next(function for name,function,code,namespace in retirement_owners
                        if name=='_retire_failed_native_publication_connection_db')
                    if retirement(conn,primary) is not True:
                        _add_native_cleanup_note(primary,'Native idle DAG cleanup remains unconfirmed')
                except BaseException as close_error:
                    _add_native_cleanup_note(primary,'Native idle DAG retirement failure: '+type(close_error).__name__)
        raise
    if not _native_source_post_cleanup_clear(conn):
        raise RuntimeError('Native idle DAG cleanup unconfirmed; source POST skipped')
    for function,proof in bindings:
        if not proof.matches(function):raise ValueError('actual original publication idle DAG source changed')
    prepared=_CertifiedPublicationRead(conn,data,pins,totals)
    factory,factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if factory is not _prepare_financial_metadata_source_guard_data or not factory_proof.matches(factory):
        raise ValueError('actual idle publication metadata factory differs')
    prepared.metadata_guard,prepared.metadata_proofs=factory()
    if not factory_proof.matches(factory):raise ValueError('actual idle publication metadata factory changed')
    return prepared


def _certified_totals_db(conn,data,*,prepared):
    """Consume original idle PRE only after current immutable scalar CAS."""
    if (type(prepared) is not _CertifiedPublicationRead or prepared.connection is not conn
            or prepared.thread is not threading.current_thread() or prepared.data is not data
            or type(conn) is not sqlite3.Connection or not conn.in_transaction):
        raise ValueError('actual original prepared publication totals snapshot required')
    prepared.metadata_guard()
    if _read_certified_totals_pins_db(conn,data)!=prepared.pins:
        raise ValueError('actual publication source/UID/page/schema pins changed after idle PRE')
    prepared.metadata_guard()
    return prepared.totals


def prepare_retained_native_price_binding_db(conn,trade_id,runtime_scope):
    """Prepare actual retained price roots before a caller opens its read TX."""
    from core import database as db
    if type(conn) is not sqlite3.Connection or conn.in_transaction or db.get_connection() is not conn:
        raise ValueError('actual idle original retained-price connection required')
    _integer(trade_id,1);scope_sha=digest(runtime_scope)
    def read():
        verify_schema23(conn)
        row=conn.execute('SELECT publication_sha256,scope_sha256 FROM main.'+TRADES+' WHERE trade_id=?',(trade_id,)).fetchone()
        if row is None or row[1]!=scope_sha:raise ValueError('actual retained native price scope/binding absent')
        return row[0]
    key=_read_transaction(conn,read);prepared=_prepare_certified_totals_db(conn,key)
    if prepared.data['header']['scope']!=runtime_scope:
        raise ValueError('actual native price publication belongs to another runtime scope')
    prepared.trade_id=trade_id;prepared.scope=deepcopy(runtime_scope)
    return prepared


def _actual_B_decimal_data(value):
    from trading.futrend_cash_batch_plan import decimal_text
    text=format(Decimal.from_float(value),'f')
    if '.' in text:text=text.rstrip('0').rstrip('.')
    if not value:text='0'
    decimal_text(text)
    if Fraction(Decimal(text))!=Fraction(*value.as_integer_ratio()):
        raise ValueError('actual B cannot be represented in original decimal limits')
    return text


def _read_retained_trade_data_db(conn,trade_id,runtime_scope,*,publication_prepared):
    """Constant publication rows plus bounded physical consumers, no N walk."""
    from core import database as db
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    from trading.futrend_cash_trade_operands import build_futrend_fragment_trade_arguments
    from trading.native_cash_price_evidence_v4 import validate_operand_data
    from trading.funding_evidence import decode_funding_evidence
    _integer(trade_id,1)
    # Probe SQLite byte lengths before materializing untrusted cells. The
    # original canonical 37-field producer cap remains 16384, with id separate.
    sizes=conn.execute('SELECT '+','.join('typeof('+key+'),length(CAST('+key+' AS BLOB))'
        for key in TRADE_FIELDS)+' FROM main.trades WHERE id=?',(trade_id,)).fetchone()
    binding_size=conn.execute('SELECT typeof(binding_body),length(binding_body) FROM main.'+TRADES+
        ' WHERE trade_id=?',(trade_id,)).fetchone()
    if sizes is None or binding_size is None:
        raise PublicationPending('actual committed native price trade/binding absent')
    if (any(sizes[index] not in ('integer','real','text','null') for index in range(0,len(sizes),2))
            or sum(0 if sizes[index] is None else sizes[index] for index in range(1,len(sizes),2))>16384
            or binding_size[0]!='blob' or not 0<binding_size[1]<=32768):
        raise ValueError('actual retained original trade/binding exceeds allocation cap')
    row=conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM main.trades WHERE id=?',(trade_id,)).fetchone()
    retained=conn.execute('SELECT trade_id,publication_sha256,consumer_id,entry_id,scope_sha256,position_id,'
        'producer_semantics,allocation_num,allocation_den,actual_B_hex,actual_B_num,actual_B_den,'
        'payload_sha256,binding_sha256,binding_body FROM main.'+TRADES+' WHERE trade_id=?',(trade_id,)).fetchone()
    if row is None or retained is None:
        raise PublicationPending('actual committed native price trade/binding absent')
    payload=dict(zip(TRADE_FIELDS,row));binding=_blob(retained[14],32768)
    if (set(binding)!=BINDING_FIELDS or binding['schema']!=4
            or binding['kind']!='actual_native_cash_price_binding_v4_id_free_v1'
            or binding['scope']!=runtime_scope or binding['scope_sha256']!=digest(runtime_scope)
            or binding['producer_semantics']!=PRODUCER
            or db.validate_futrend_normalized_trade_payload(payload)!=payload
            or binding['payload_sha256']!=digest(payload)
            or retained[13]!=hashlib.sha256(retained[14]).hexdigest()):
        raise ValueError('actual original normalized trade/binding differs')
    hash_text(binding['wal_sha256'])
    operand=validate_operand_data(binding)
    if type(payload['funding_paid']) is not float or payload['funding_paid'].hex()!=operand.hex():
        raise ValueError('actual trade does not contain its bound original B operand')
    actual_B=binding['actual_subtracted_B'];allocation=binding['allocation_exact']
    projected=(trade_id,binding['publication_sha256'],binding['consumer_id'],binding['entry_id'],binding['scope_sha256'],
        binding['position_id'],PRODUCER,allocation['num'],allocation['den'],actual_B['hex'],
        actual_B['exact']['num'],actual_B['exact']['den'],binding['payload_sha256'])
    if tuple(retained[:13])!=projected:
        raise ValueError('actual indexed native price binding projection differs')
    if type(publication_prepared) is not _CertifiedPublicationRead:
        raise ValueError('actual retained native price idle publication PRE required')
    data=publication_prepared.data;header=data['header']
    if data['summary']['publication_sha256']!=binding['publication_sha256']:
        raise ValueError('actual retained price points to another prepared publication')
    totals=_certified_totals_db(conn,data,prepared=publication_prepared)
    if (header['scope']!=runtime_scope or header['entry_id']!=binding['entry_id']
            or header['position_id']!=binding['position_id']
            or data['descriptor']['batch_sha256']!=binding['batch_sha256']
            or binding['source_available_by_ms']!=totals['source_available_by_ms']):
        raise ValueError('actual retained price binding publication/source upper differs')
    consumer=totals['consumers'].get(binding['consumer_id'])
    if consumer is None or consumer['unknown_event_count']!=0 or consumer['exact_cost']!=allocation:
        raise ValueError('actual original N-coupled consumer allocation differs')
    original=build_futrend_fragment_trade_arguments(header['producer_row'],consumer_id=binding['consumer_id'],
        funding_cost_decimal=_actual_B_decimal_data(operand),bot_name='FUTREND',mode_is_sim=False,
        symbol=header['symbol'],runtime_scope=runtime_scope)
    normalized=db.normalize_futrend_trade_arguments(original)
    if canonical(normalized)!=canonical({key:payload[key] for key in normalized}):
        raise ValueError('actual original 36 price/margin/fee/quantity/P operands differ')
    evidence=decode_funding_evidence(payload['funding_evidence_json'])
    if (evidence.get('schema_version')!=4 or evidence.get('kind')!='native_cash_price_funding_evidence_v4'
            or any(evidence[key]!=binding[key] for key in ('scope','entry_id','position_id','consumer_id',
                'publication_sha256','batch_sha256','producer_semantics','allocation_exact','actual_subtracted_B','operand_remainder'))
            or evidence['source_plan_sha256']!=header['source_plan_sha256']
            or evidence['admission_id']!=header['admission_id']
            or evidence['native_count']!=header['native_count'] or evidence['native_index_version']!=2
            or evidence['publication_root']!=data['summary']['publication_root']):
        raise ValueError('actual original evidence4 publication/operand lineage differs')
    return dict(payload=payload,binding=binding,publication=data['summary'],descriptor=data['descriptor'],trade_id=trade_id)


def read_retained_native_price_binding_db(conn,trade_id,runtime_scope,*,publication_prepared):
    """Supported true receipt-recovery/PIT read. It does not manufacture an ACK."""
    from core import native_cash_price_receipt_v4 as receipts
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual retained price binding requires active SQLite read snapshot')
    frame=sys._getframe(1);allowed=False
    terminal=sys.modules.get('core.futrend_native_terminal_v1')
    for module,name,scope_name,fn_name,proof_name in (
            (receipts,'recover_one_actual_v4_receipt','scope','fn','proof'),
            (receipts,'read_actual_native_v4_receipt','runtime_scope','reader','reader_proof'),
            (terminal,'finalize_actual_native_terminal_anchor_db','runtime_scope','binding_reader','binding_reader_proof')):
        caller=None if module is None else getattr(module,name,None)
        if (caller is not None and frame.f_code is caller.__code__ and frame.f_globals is vars(module)
                and frame.f_locals.get('conn') is conn and frame.f_locals.get('trade_id')==trade_id
                and frame.f_locals.get(scope_name) is runtime_scope
                and frame.f_locals.get(fn_name) is read_retained_native_price_binding_db
                and frame.f_locals.get('publication_prepared') is publication_prepared
                and frame.f_locals[proof_name].matches(read_retained_native_price_binding_db)):
            allowed=True
    if not allowed or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:
        raise ValueError('actual original v4 receipt recovery/PIT frame required')
    if (type(publication_prepared) is not _CertifiedPublicationRead or publication_prepared.trade_id!=trade_id
            or publication_prepared.scope!=runtime_scope):
        raise ValueError('actual retained price PRE subject differs')
    return _read_retained_trade_data_db(conn,trade_id,runtime_scope,publication_prepared=publication_prepared)


def _publication_fast_data_db(conn,header,key):
    """The complete finite publication CAS surface, with no payload reads."""
    from core.futrend_allocation_native_batches_v2 import _read_native_head_epoch_db
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    scope_sha=header['scope_sha256'];slot=(scope_sha,header['entry_id'],header['position_id'],
        header['physical_revision'],header['base_carrier_revision'])
    selection=conn.execute('SELECT selection_revision,plan_sha256 FROM main.futrend_allocation_selections_v4 '
        'WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=? '
        'ORDER BY selection_revision DESC LIMIT 1',slot).fetchone()
    completion=conn.execute('SELECT plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,'
        'claim_sha256,carrier_sha256,bookings_sha256,events_sha256,initial_headset_sha256,actual_headset_sha256,'
        'native_index_root,admission_id FROM main.futrend_allocation_source_completion_v4 WHERE admission_id=?',
        (header['admission_id'],)).fetchone()
    own=conn.execute('SELECT scope_sha256,position_id,revision FROM main.'+EPOCHS+' WHERE entry_id=?',
        (header['entry_id'],)).fetchone()
    stored=conn.execute('SELECT publication_sha256,admission_id,source_plan_sha256,scope_sha256,entry_id,'
        'position_id,physical_revision,base_carrier_revision,source_operation_id,uid_receipt_id,native_sequence_root,'
        'native_index_version,native_count,head_epoch,prefix_epoch,schema_cookie FROM main.'+PUBLICATIONS+
        ' WHERE publication_sha256=?',(key,)).fetchone()
    last=conn.execute('SELECT page_index,scan_from,scan_to,page_root,totals_root,post_prefix_epoch,post_publication_epoch '
        'FROM main.'+PAGES+' WHERE publication_sha256=? ORDER BY page_index DESC LIMIT 1',(key,)).fetchone()
    summary=conn.execute('SELECT publication_root,descriptor_sha256,native_count,page_count,head_epoch,prefix_epoch,'
        'publication_epoch,schema_cookie FROM main.'+SUMMARIES+' WHERE publication_sha256=?',(key,)).fetchone()
    return dict(selection=None if selection is None else tuple(selection),completion=None if completion is None else tuple(completion),
        own=None if own is None else tuple(own),header=None if stored is None else tuple(stored),
        page=None if last is None else tuple(last),summary=None if summary is None else tuple(summary),
        head_epoch=_read_native_head_epoch_db(conn,scope_sha,header['position_id']),
        prefix_epoch=_read_actual_prefix_epoch_db(conn,header['entry_id'],scope_sha,'mexc',header['position_id']),
        claim_epoch=_read_claim_epoch_db(conn,header['symbol']),
        schema_cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0],
        temporary_schema_cookie=conn.execute('PRAGMA temp.schema_version').fetchone()[0])


def _publication_preflight_data(conn,header,key,*,row,extra,scope,symbol,snapshot):
    from core import database as db
    def read():
        fast=_publication_fast_data_db(conn,header,key)
        claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        return fast,claims
    fast,claims=_read_transaction(conn,read)
    if len(claims)!=1:
        raise ValueError('actual original publication owned claim absent/conflicting')
    actual=db._validate_futrend_actual_cash_claim_raw_db(claims[0],runtime_scope=scope,symbol=symbol,
        expected_row=row,expected_claim_extra=extra)
    if (actual['claim_sha256']!=snapshot['claim_sha256'] or digest(actual['carrier'])!=snapshot['carrier_sha256']
            or header['claim_sha256']!=snapshot['claim_sha256'] or header['carrier_sha256']!=snapshot['carrier_sha256']
            or header['bookings_sha256']!=snapshot['bookings_sha256'] or header['events_sha256']!=snapshot['events_sha256']
            or fast['schema_cookie']!=header['schema_cookie'] or fast['head_epoch']!=header['head_epoch']
            or fast['selection'] is None or fast['selection'][1]!=header['source_plan_sha256']
            or fast['completion'] is None or fast['completion'][-1]!=header['admission_id']):
        raise ValueError('actual source completion/claim/Head/physical publication preimage changed')
    columns=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256',
        'actual_headset_sha256','native_index_root','admission_id')
    if digest(dict(zip(columns,fast['completion'])))!=header['source_completion_sha256']:
        raise ValueError('actual original completion immutable identity differs')
    expected_prefix=header['prefix_epoch'] if fast['page'] is None else fast['page'][5]
    if fast['prefix_epoch']!=expected_prefix:
        raise ValueError('actual publication prefix changed outside its retained pages')
    if fast['own'] is not None and fast['own'][:2]!=(digest(scope),header['position_id']):
        raise ValueError('actual publication epoch subject conflicts')
    if fast['page'] is not None and (fast['own'] is None or fast['own'][2]!=fast['page'][6]):
        raise ValueError('actual publication ledger changed outside its retained pages')
    return fast


def _stage_actual_publication_nodes(conn,nodes):
    """Original content-addressed DATA stager; this is not cash authority."""
    from core.futrend_allocation_dag_sql_v1 import _iter_prepared_replay_sql_pages,_stage_replay_node_page_db
    for page in _iter_prepared_replay_sql_pages(nodes):
        # Encoding/hashing/edge derivation is complete before this short TX.
        if conn.in_transaction:
            raise ValueError('original publication DATA stage refuses borrowed transaction')
        conn.execute('BEGIN IMMEDIATE')
        try:
            _stage_replay_node_page_db(conn,page)
            conn.commit()
        except BaseException as primary:
            try:conn.rollback()
            except BaseException as cleanup:
                _add_native_cleanup_note(primary,'Native publication rollback failure: '+type(cleanup).__name__)
                try:
                    from core import database as db
                    if db._retire_failed_native_publication_connection_db(conn,primary) is not True:
                        _add_native_cleanup_note(primary,'Native publication SQLite handle remains retired')
                except BaseException as close_error:
                    _add_native_cleanup_note(primary,'Native publication retirement failure: '+type(close_error).__name__)
            raise


def _prepare_native_day_rows_data(conn,header,key,page,*,day_turn_owner,calendar_tokens):
    from core.futrend_cash_day_v4 import prepare_native_day_data,NATIVE_COLUMNS
    from core import funding_settlement_cash_sql_v2 as money
    prepared=[]
    for member in page['members']:
        cash_id=member[6]
        if member[13] is not None:continue
        def read():
            cash=conn.execute('SELECT event_body,event_sha256,economic_owner FROM main.'+money.CASH+' WHERE record_id=?',(cash_id,)).fetchone()
            prior=conn.execute('SELECT '+','.join(NATIVE_COLUMNS)+' FROM main.'+NATIVE_DAY+' WHERE cash_record_id=?',(cash_id,)).fetchone()
            return cash,prior
        cash,prior=_read_transaction(conn,read)
        if cash is None:
            raise ValueError('actual native DAY cash record disappeared')
        body=_blob(cash[0],16384)
        if hashlib.sha256(cash[0]).hexdigest()!=cash[1]:
            raise ValueError('actual native DAY cash body hash differs')
        data=prepare_native_day_data(runtime_scope=header['scope'],entry_id=header['entry_id'],
            publication_sha256=key,native_index=member[1],native_event_body=body,economic_owner=cash[2],
            day_turn_owner=day_turn_owner)
        calendar_tokens.append(data['calendar_prepared'])
        values=dict(data['row_without_id'],cash_record_id=cash_id)
        expected=tuple(values[name] for name in NATIVE_COLUMNS)
        if prior is not None:
            old=_blob(prior[-1],16384);current=data['projection']
            if (old.get('schema')!=4 or old.get('kind')!='native_account_day_candidate_v4'
                    or old['native_event_sha256']!=current['native_event_sha256']
                    or old['economic_day']!=current['economic_day'] or old['sql_conversion']!=current['sql_conversion']
                    or old['projection']['pnl_exact']!=current['projection']['pnl_exact']
                    or tuple(prior[5:12])!=tuple(expected[5:12])):
                raise ValueError('actual previously posted account cash DAY differs')
        prepared.append(dict(cash_record_id=cash_id,cash_sha256=cash[1],
            expected_row=expected,prior_metadata=None if prior is None else tuple(prior[:-1]),
            calendar_prepared=data['calendar_prepared']))
    return tuple(prepared)


def _commit_actual_publication_page_db(context):
    """Actual generation/Claim/Head CAS commits one native K<=500 page."""
    from core import database as db
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    from trading.native_training_qualification import _origin
    from core.futrend_cash_day_v4 import NATIVE_COLUMNS,matches_prepared_day_calendar
    parent,proof=_origin(__name__,'advance_actual_native_publication_db')
    parent_code=parent.__code__;parent_globals=parent.__globals__;parent_defaults=parent.__defaults__;parent_kwdefaults=parent.__kwdefaults__
    frame=sys._getframe(1)
    if (frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
            or frame.f_locals.get('context') is not context or not proof.matches(parent)):
        raise ValueError('actual publication page actor frame required')
    host=context['host'];symbol=context['symbol'];row=context['row'];header=context['header'];key=context['key']
    before=context['before'];page=context['page'];raw=context['raw'];days=context['days'];summary=context['summary']
    metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual publication metadata source factory changed')
    metadata_guard,metadata_proofs=metadata_factory()
    metadata_proofs=((metadata_factory,metadata_factory_proof),)+metadata_proofs
    metadata_guard()
    retirement_owner,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    if retirement_owner is not db._retire_failed_native_publication_connection_db or not retirement_proof.matches(retirement_owner):
        raise ValueError('actual original failed-transaction retirement owner changed')
    retirement_code=retirement_owner.__code__;retirement_globals=retirement_owner.__globals__;primary=None
    conn=db.get_connection();bindings=_bind_actual_allocation_state_guard()
    guard=bindings[2](host.state,symbol,expected_row=row);guards=dict(symbol=symbol)
    reserved=False;started=False
    try:
        reservation_owner,reservation_row,reservation_revision=next(guard);reserved=True
        _assert_actual_allocation_reservation(host,guards,bindings,reservation_owner,reservation_row,reservation_revision)
        if conn.in_transaction or threading.current_thread() is not host._reconcile_thread:
            raise ValueError('actual idle original publication worker required')
        conn.execute('BEGIN IMMEDIATE');started=True
        if (conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1
                or _publication_fast_data_db(conn,header,key)!=before or parent.__code__ is not parent_code
                or parent.__globals__ is not parent_globals or parent.__defaults__ is not parent_defaults
                or parent.__kwdefaults__ is not parent_kwdefaults):
            raise ValueError('actual publication metadata/Claim/Head CAS failed')
        if before['header'] is None:
            conn.execute('INSERT INTO main.'+PUBLICATIONS+' VALUES ('+','.join('?' for _ in range(18))+')',
                (key,header['admission_id'],header['source_plan_sha256'],header['scope_sha256'],header['entry_id'],
                header['position_id'],header['physical_revision'],header['base_carrier_revision'],header['source_operation_id'],
                header['uid_receipt_id'],header['native_sequence_root'],2,header['native_count'],header['head_epoch'],
                header['prefix_epoch'],header['schema_cookie'],raw,header['scope']['account_scope']))
        if before['own'] is None:
            conn.execute('INSERT INTO main.'+EPOCHS+' VALUES (?,?,?,0)',(header['entry_id'],header['scope_sha256'],header['position_id']))
        if page is not None:
            if not 1<=len(page['members'])<=PAGE_SIZE or len(page['members'])!=page['scan_to']-page['scan_from']:
                raise ValueError('actual publication page bound differs')
            conn.executemany('INSERT INTO main.'+MEMBERS+' VALUES ('+','.join('?' for _ in range(16))+')',page['members'])
            for day in days:
                if matches_prepared_day_calendar(day['calendar_prepared'],day['expected_row'][-1]) is not True:
                    raise ValueError('actual native DAY calendar/turn changed')
                cash=conn.execute('SELECT event_sha256 FROM main.futrend_native_settlement_cash_v2 WHERE record_id=?',
                    (day['cash_record_id'],)).fetchone()
                prior=conn.execute('SELECT '+','.join(NATIVE_COLUMNS[:-1])+' FROM main.'+NATIVE_DAY+' WHERE cash_record_id=?',
                    (day['cash_record_id'],)).fetchone()
                if (cash is None or cash[0]!=day['cash_sha256']
                        or (None if prior is None else tuple(prior))!=day['prior_metadata']):
                    raise ValueError('actual native account DAY/Cash CAS changed')
                if prior is None:
                    conn.execute('INSERT INTO main.'+NATIVE_DAY+'('+','.join(NATIVE_COLUMNS)+') VALUES ('+
                        ','.join('?' for _ in NATIVE_COLUMNS)+')',day['expected_row'])
                # This is account-cash DATA. No observing-bot daily_pnl is
                # credited without the separate complete bot/DAY coverage.
            prefix=_read_actual_prefix_epoch_db(conn,header['entry_id'],header['scope_sha256'],'mexc',header['position_id'])
            epoch=conn.execute('SELECT revision FROM main.'+EPOCHS+' WHERE entry_id=?',(header['entry_id'],)).fetchone()[0]
            conn.execute('INSERT INTO main.'+PAGES+' VALUES (?,?,?,?,?,?,?,?,?)',
                (key,page['page_index'],None if page['page_index']==0 else page['page_index']-1,
                 page['scan_from'],page['scan_to'],page['page_root'],page['totals_root'],prefix,epoch))
        if summary is not None:
            if page is not None or before['summary'] is not None:
                raise ValueError('original complete publication summary slot differs')
            prefix=_read_actual_prefix_epoch_db(conn,header['entry_id'],header['scope_sha256'],'mexc',header['position_id'])
            epoch=conn.execute('SELECT revision FROM main.'+EPOCHS+' WHERE entry_id=?',(header['entry_id'],)).fetchone()[0]
            conn.execute('INSERT INTO main.'+SUMMARIES+' VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                (key,summary['publication_root'],summary['page_count'],header['native_count'],
                 summary['descriptor_raw'],summary['descriptor']['batch_sha256'],summary['summary_raw'],
                 header['head_epoch'],prefix,epoch,header['schema_cookie']))
        _assert_actual_allocation_reservation(host,guards,bindings,reservation_owner,reservation_row,reservation_revision)
        if (parent.__code__ is not parent_code or parent.__globals__ is not parent_globals
                or parent.__defaults__ is not parent_defaults or parent.__kwdefaults__ is not parent_kwdefaults):
            raise ValueError('original publication page actor changed')
        metadata_guard();conn.commit();started=False
    except BaseException as error:
        primary=error
        raise
    finally:
        cleanup_errors=[];rollback_failed=False;cleanup_confirmed=True;guard_closed=True
        if started:
            try:conn.rollback();started=False
            except BaseException as cleanup:
                rollback_failed=True;cleanup_confirmed=False;cleanup_errors.append(cleanup)
        if guard is not None:
            try:guard.close()
            except BaseException as cleanup:
                cleanup_confirmed=False;guard_closed=False;cleanup_errors.append(cleanup)
        if rollback_failed:
            try:
                if (retirement_owner is not db._retire_failed_native_publication_connection_db
                        or retirement_owner.__code__ is not retirement_code
                        or retirement_owner.__globals__ is not retirement_globals):
                    raise ValueError('actual failed-transaction retirement owner changed during cleanup')
                if retirement_owner(conn,primary if primary is not None else cleanup_errors[0]) is not True:
                    raise RuntimeError('actual failed SQLite handle remains retired until close succeeds')
                started=False;cleanup_confirmed=True
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        cleanup_confirmed=cleanup_confirmed and guard_closed
        if getattr(db._retired_conn_local,'conn',None) is not None:
            cleanup_confirmed=False
        if getattr(db._conn_local,'conn',None) is conn:
            try:
                if conn.in_transaction:cleanup_confirmed=False
            except BaseException:cleanup_confirmed=False
        if not cleanup_confirmed:
            cleanup_errors.append(RuntimeError('Native publication cleanup remains unconfirmed; source POST skipped'))
        for source_function,source_proof in (metadata_proofs+((retirement_owner,retirement_proof),) if cleanup_confirmed else ()):
            try:
                if not source_proof.matches(source_function):
                    raise ValueError('actual financial metadata source changed after reservation cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_errors:
            failure=primary if primary is not None else cleanup_errors[0]
            for cleanup in cleanup_errors:
                if cleanup is not failure:_add_native_cleanup_note(failure,'Native publication cleanup failure: '+type(cleanup).__name__)
            if primary is None:raise failure


def _prepare_publication_summary_data(header,key,totals,last_page):
    from trading.futures_physical_close_pending import FIELD
    from trading.allocation_replay_basis_v1 import NodeWriter
    _validate_publication_totals_data(header,totals)
    count=header['native_count'];pages=(count+PAGE_SIZE-1)//PAGE_SIZE
    if totals['examined_count']!=count or (count==0)!=(last_page is None):
        raise ValueError('actual full native coverage required before descriptor2')
    writer=NodeWriter()
    totals_root=writer.encode(totals)['ref']
    if last_page is not None and (last_page[0]!=pages-1 or last_page[2]!=count or last_page[4]!=totals_root):
        raise ValueError('actual final page/coupled aggregate differs')
    publication=dict(schema=4,kind='actual_complete_native_publication_v4',publication_sha256=key,
        native_sequence_root=header['native_sequence_root'],native_count=count,page_count=pages,
        last_page_root=None if last_page is None else last_page[3],totals_root=totals_root,
        uid_receipt_sha256=header['uid_receipt_sha256'])
    root=writer.encode(publication)['ref']
    fragments=header['producer_row'][FIELD]['fragments']
    descriptor=dict(schema=2,policy_id=POLICY,physical_revision=header['physical_revision'],
        physical_set_sha256=header['physical_set_sha256'],source_windows=deepcopy(header['source_windows']),
        source_digests=deepcopy(header['source_digests']),allocation_digest=digest(publication),
        allocation_count=len(fragments),durable_ref=dict(schema=2,publication_sha256=key,
            source_plan_sha256=header['source_plan_sha256'],admission_id=header['admission_id'],
            native_index_version=2,native_count=count,fragment_count=len(fragments),page_count=pages,
            publication_root=root,source_operation_id=header['source_operation_id'],uid_receipt_id=header['uid_receipt_id'],
            allocation_head_epoch=header['head_epoch']))
    descriptor['batch_sha256']=digest(descriptor);descriptor['commit_ready']=None
    summary=dict(schema=4,kind='actual_native_cash_publication_summary_v4',publication_sha256=key,
        publication_root=root,totals_root=totals_root,descriptor_sha256=descriptor['batch_sha256'],
        native_count=count,page_count=pages,source_available_by_ms=totals['source_available_by_ms'])
    return dict(publication_root=root,page_count=pages,descriptor=descriptor,
        descriptor_raw=canonical(descriptor,8192),summary_raw=canonical(summary,262144),nodes=writer.nodes)


def _existing_publication_header_data(conn,*,scope,snapshot):
    carrier=snapshot['carrier'];batch=carrier['batch'];identity=snapshot['entry_identity']
    def read():
        if batch is not None:
            if batch.get('schema')!=2 or batch.get('policy_id')!=POLICY:return None
            key=batch['durable_ref']['publication_sha256']
            return conn.execute('SELECT publication_sha256,header_body FROM main.'+PUBLICATIONS+
                ' WHERE publication_sha256=?',(key,)).fetchone()
        return conn.execute('SELECT publication_sha256,header_body FROM main.'+PUBLICATIONS+
            ' WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=? '
            'ORDER BY admission_id DESC LIMIT 1',(digest(scope),carrier['entry_id'],identity['position_id'],
                carrier['physical_revision'],carrier['revision'])).fetchone()
    stored=_read_transaction(conn,read)
    if stored is None:return None
    header=_blob(stored[1],262144)
    _publication_totals_abi_data(header)
    if (digest(header)!=stored[0]
            or header['scope_sha256']!=digest(scope)
            or header['scope']!=scope or header['entry_id']!=carrier['entry_id']
            or header['position_id']!=identity['position_id']):
        raise ValueError('actual retained publication header identity differs')
    return header,stored[1],stored[0]


def advance_actual_native_publication_db(host,symbol,row,extra,scope,snapshot,*,basis=None):
    """One genuine complete-source page or one original ready2 lifecycle step."""
    from core import database as db
    from core.futrend_cash_day_v4 import release_prepared_day_calendar
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup,_verify_actual_native_schema_db
    from trading.allocation_replay_basis_v1 import NodeReader
    day_turn_owner=object();calendar_tokens=[]
    worker,worker_proof=_worker(host,symbol,row,extra,scope,snapshot)
    conn=db.get_connection()
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('actual idle publication SQLite owner required')
    from trading.native_training_qualification import _origin
    retirement_sources=tuple((name,*_origin('core.database',name)) for name in
        ('_retire_failed_native_publication_connection_db','_close_failed_connection_init'))
    retirement_owners=tuple((name,function,function.__code__,function.__globals__)
        for name,function,proof in retirement_sources)
    if any(getattr(db,name,None) is not function or not proof.matches(function)
            or function.__defaults__ is not None or function.__kwdefaults__ is not None or function.__closure__ is not None
            for name,function,proof in retirement_sources):
        raise ValueError('actual publication retirement owner profile differs')
    calendar_primary=None
    try:
        def verify():
            verify_schema23(conn)
            _verify_actual_native_schema_db(conn)
        _read_transaction(conn,verify)
        retained=_existing_publication_header_data(conn,scope=scope,snapshot=snapshot)
        if basis is not None:
            if snapshot['carrier']['batch'] is not None:
                raise ValueError('new publication cannot replace a retained batch')
            candidate=_prepare_header_data(conn,basis,row=row,symbol=symbol,scope=scope,snapshot=snapshot)
            # A genuinely newer selected completed Source20 may supersede only
            # an unadopted old publication, never a held descriptor or WAL.
            if retained is None or candidate[0]['admission_id']>retained[0]['admission_id']:
                retained=candidate
            elif candidate[2]!=retained[2]:
                # Old source admissions keep their exact immutable publication
                # identity. The new totals ABI is not a rewrite/backfill grant.
                old_form=dict(candidate[0]);old_form.pop('totals_abi_version')
                if (_publication_totals_abi_data(retained[0])!=1 or old_form!=retained[0]):
                    raise ValueError('same selected source has conflicting publication header')
        if retained is None:return None
        header,raw,key=retained
        if snapshot['carrier']['batch'] is None and basis is None:
            fast=_read_transaction(conn,lambda:_publication_fast_data_db(conn,header,key))
            last=fast['page'];expected_prefix=header['prefix_epoch'] if last is None else last[5]
            if (header['carrier_sha256']!=snapshot['carrier_sha256']
                    or header['bookings_sha256']!=snapshot['bookings_sha256']
                    or header['events_sha256']!=snapshot['events_sha256']
                    or fast['head_epoch']!=header['head_epoch'] or fast['prefix_epoch']!=expected_prefix):
                return dict(status='native_publication_recollect_required')
        complete=_read_transaction(conn,lambda:conn.execute('SELECT publication_sha256 FROM main.'+SUMMARIES+
            ' WHERE publication_sha256=?',(key,)).fetchone())
        if complete is not None:
            return _advance_ready_publication_db(host,symbol,row,extra,scope,snapshot,key)
        before=_publication_preflight_data(conn,header,key,row=row,extra=extra,scope=scope,symbol=symbol,snapshot=snapshot)
        last=before['page']
        totals=(_initial_totals_data(header) if last is None else
            NodeReader(_ActualReplayNodeLookup(conn)).value(dict(ref=last[4])))
        _validate_publication_totals_data(header,totals)
        scan_from=0 if last is None else last[2]
        if scan_from>header['native_count'] or totals['examined_count']!=scan_from:
            raise ValueError('actual publication cursor/coupled aggregate differs')
        page=summary=None;days=()
        if scan_from<header['native_count']:
            page=_prepare_publication_page_data(conn,header,key,scan_from=scan_from,totals=totals,
                previous_page_root=None if last is None else last[3])
            days=_prepare_native_day_rows_data(conn,header,key,page,
                day_turn_owner=day_turn_owner,calendar_tokens=calendar_tokens)
            nodes=page['nodes']
        else:
            summary=_prepare_publication_summary_data(header,key,totals,last)
            nodes=summary['nodes']
        _stage_actual_publication_nodes(conn,nodes)
        if not worker_proof.matches(worker):
            raise ValueError('actual original maintenance publication caller changed')
        context=dict(host=host,symbol=symbol,row=row,header=header,key=key,before=before,page=page,
            raw=raw,days=days,summary=summary,day_turn_owner=day_turn_owner)
        _commit_actual_publication_page_db(context)
        return dict(status='native_publication_complete' if summary is not None else 'native_publication_page_retained',
            native_count=header['native_count'],examined_count=scan_from if page is None else page['scan_to'])
    except BaseException as error:
        calendar_primary=error
        # Every child started from our idle original connection. A failed child
        # rollback must retire that connection before another worker turn.
        try:
            if getattr(db._conn_local,'conn',None) is conn and conn.in_transaction:
                try:conn.rollback()
                except BaseException as rollback_error:
                    _add_native_cleanup_note(error,'Native publication child rollback failure: '+type(rollback_error).__name__)
                    if any(getattr(db,name,None) is not function or function.__code__ is not code
                            or function.__globals__ is not namespace or function.__defaults__ is not None
                            or function.__kwdefaults__ is not None or function.__closure__ is not None
                            for name,function,code,namespace in retirement_owners):
                        raise ValueError('actual publication retirement source changed')
                    retirement=retirement_owners[0][1]
                    if retirement(conn,error) is not True:
                        _add_native_cleanup_note(error,'Native publication child cleanup remains unconfirmed')
        except BaseException as cleanup:
            _add_native_cleanup_note(error,'Native publication child cleanup failure: '+type(cleanup).__name__)
        raise
    finally:
        calendar_failures=[]
        for token in calendar_tokens:
            try:release_prepared_day_calendar(token)
            except BaseException as cleanup:calendar_failures.append(cleanup)
        if calendar_failures:
            failure=calendar_primary if calendar_primary is not None else calendar_failures[0]
            for cleanup in calendar_failures:
                if cleanup is not failure:_add_native_cleanup_note(failure,'Native DAY cleanup failure: '+type(cleanup).__name__)
            if calendar_primary is None:raise failure


def _financial_metadata_db(conn,data,*,symbol,consumer_id=None):
    """Current finite ledger/Claim epoch pins, including all <=128 consumers."""
    header,summary=data['header'],data['summary']
    current=_current_metadata_db(conn,header)
    booked=tuple(tuple(value) for value in conn.execute('SELECT consumer_id,trade_id,payload_sha256 FROM main.'+TRADES+
        ' WHERE publication_sha256=? ORDER BY consumer_id LIMIT 129',(summary['publication_sha256'],)))
    if len(booked)>128:
        raise ValueError('actual publication physical consumer bound exceeded')
    current['booked']=booked;current['claim_epoch']=_read_claim_epoch_db(conn,symbol)
    current['temporary_schema_cookie']=_integer(conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    current['descriptor_sha256']=summary['descriptor_sha256']
    current['publication_root']=summary['publication_root']
    current['fence']=None if consumer_id is None else conn.execute('SELECT fence_id,wal_sha256 FROM main.'+FENCES+
        ' WHERE publication_sha256=? AND consumer_id=? ORDER BY fence_id DESC LIMIT 1',
        (summary['publication_sha256'],consumer_id)).fetchone()
    if current['fence'] is not None:current['fence']=tuple(current['fence'])
    return current


def _financial_preflight_data(conn,data,*,row,extra,scope,symbol,snapshot,consumer_id):
    """Bind full actual Claim and its monotone epoch in one read snapshot."""
    from core import database as db
    def read():
        metadata=_financial_metadata_db(conn,data,symbol=symbol,consumer_id=consumer_id)
        claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        return metadata,claims
    metadata,claims=_read_transaction(conn,read)
    if len(claims)!=1:
        raise ValueError('actual financial preparation Claim absent/conflicting')
    actual=db._validate_futrend_actual_cash_claim_raw_db(claims[0],runtime_scope=scope,symbol=symbol,
        expected_row=row,expected_claim_extra=extra)
    if (actual['claim_sha256']!=snapshot['claim_sha256'] or digest(actual['carrier'])!=snapshot['carrier_sha256']
            or actual['carrier']!=snapshot['carrier']):
        raise ValueError('actual financial Claim preflight differs from original snapshot')
    # Snapshot4 carries a freshly verified Publication/Claim epoch. Initial
    # OPENv2 snapshots carry the genuine prefix/head/schema fence instead.
    if snapshot.get('schema')==4:
        pin=snapshot['publication_binding']
        if any(metadata[key]!=pin[key] for key in ('current_head_epoch','prefix_epoch',
                'publication_epoch','schema_cookie','claim_epoch','descriptor_sha256','publication_root')):
            raise ValueError('actual financial snapshot metadata changed before intent')
    else:
        if (snapshot.get('prefix_epoch')!=metadata['prefix_epoch']
                or snapshot.get('schema_cookie')!=metadata['schema_cookie']):
            raise ValueError('actual initial financial prefix/schema snapshot changed')
    return metadata


def _check_new_financial_slot_data(data,metadata):
    count=len(metadata['booked']);stored=data['summary_row']
    if (metadata['current_head_epoch']!=data['header']['head_epoch']
            or metadata['schema_cookie']!=stored[9]
            or metadata['publication_epoch']!=stored[8]+2*count
            or metadata['prefix_epoch']!=stored[7]+3*count):
        raise PublicationPending('actual publication allocation/prefix/ledger changed before new price write')


def _ready_data(data,totals,*,row,scope,symbol,snapshot,consumer_id):
    from core import database as db
    from trading.futrend_cash_trade_operands import build_futrend_fragment_trade_arguments
    from trading.funding_money_bridge_v3 import binary64_candidate_data
    from trading.funding_allocation_v3_r1 import authority_flags
    from trading.funding_evidence import serialize_funding_evidence
    from trading.native_cash_price_evidence_v4 import validate_operand_data
    carrier=snapshot['carrier'];descriptor=data['descriptor'];header=data['header'];ref=descriptor['durable_ref']
    allocation=totals['consumers'].get(consumer_id)
    if allocation is None or allocation['unknown_event_count']!=0:
        raise PublicationPending('actual coupled consumer allocation remains unresolved')
    conversion=binary64_candidate_data(allocation['exact_cost'])
    if conversion['status']!='candidate_data' or conversion['candidate'] is None:
        raise PublicationPending('actual coupled allocation has no representable original B operand')
    operand_data=dict(producer_semantics=PRODUCER,allocation_exact=deepcopy(allocation['exact_cost']),
        actual_subtracted_B=dict(hex=conversion['candidate']['hex'],exact=deepcopy(conversion['candidate']['ratio'])),
        operand_remainder=deepcopy(conversion['exact_remainder']))
    operand=validate_operand_data(operand_data);cost=_actual_B_decimal_data(operand)
    arguments=build_futrend_fragment_trade_arguments(row,consumer_id=consumer_id,funding_cost_decimal=cost,
        bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
    normalized=db.normalize_futrend_trade_arguments(arguments)
    historical_arguments=build_futrend_fragment_trade_arguments(header['producer_row'],consumer_id=consumer_id,
        funding_cost_decimal=cost,bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
    if canonical(db.normalize_futrend_trade_arguments(historical_arguments))!=canonical(normalized):
        raise ValueError('actual physical producer changed after original publication')
    evidence=dict(schema_version=4,kind='native_cash_price_funding_evidence_v4',scope=deepcopy(scope),
        entry_id=carrier['entry_id'],position_id=header['position_id'],
        entry_identity_sha256=snapshot['entry_identity']['identity_sha256'],symbol=normalized['symbol'],
        buy_time=normalized['buy_time'],sell_time=normalized['sell_time'],is_partial=bool(normalized['is_partial']),
        exchange_order_id=normalized['exchange_order_id'],consumer_id=consumer_id,
        publication_sha256=ref['publication_sha256'],batch_sha256=descriptor['batch_sha256'],
        source_plan_sha256=ref['source_plan_sha256'],admission_id=ref['admission_id'],native_index_version=2,
        native_count=ref['native_count'],publication_root=ref['publication_root'],
        bookings_read_sha256=snapshot['bookings_sha256'],cash_events_read_sha256=snapshot['events_sha256'],
        authority_flags=authority_flags(),**operand_data)
    payload=dict(normalized,funding_evidence_json=serialize_funding_evidence(evidence,
        bot_name='FUTREND',mode_is_sim=False,symbol=normalized['symbol'],entry_id=normalized['entry_id'],
        buy_time=normalized['buy_time'],sell_time=normalized['sell_time'],is_futures=True,
        is_partial=bool(normalized['is_partial']),exchange_order_id=normalized['exchange_order_id'],
        funding_paid=normalized['funding_paid']))
    db.validate_futrend_normalized_trade_payload(payload)
    ready=dict(schema=2,kind='trade',consumer_id=consumer_id,prepared_revision=carrier['revision']+1,
        physical_revision=descriptor['physical_revision'],physical_set_sha256=descriptor['physical_set_sha256'],
        batch_sha256=descriptor['batch_sha256'],bookings_sha256=snapshot['bookings_sha256'],
        events_sha256=snapshot['events_sha256'],known_cost_decimal=cost,payload=payload,payload_sha256=digest(payload),
        **operand_data)
    canonical(ready,16384)
    return ready


_PREPARATION_LOCAL=threading.local()
WAL_COLUMNS=('wal_sha256','publication_sha256','consumer_id','prepared_revision','payload_sha256',
    'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','claim_epoch','prefix_epoch',
    'publication_epoch','head_epoch','schema_cookie','ready_body')


def _commit_actual_wal_intent_db(context):
    from core import database as db
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation
    from trading.native_training_qualification import _origin
    parent,proof=_origin(__name__,'_advance_ready_publication_db');frame=sys._getframe(1)
    if frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__ or frame.f_locals.get('context') is not context:
        raise ValueError('actual publication ready actor required')
    host=context['host'];symbol=context['symbol'];row=context['row'];data=context['data'];ready=context['ready']
    from trading.native_training_qualification import _origin
    metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual financial metadata factory changed before final source binding')
    metadata_guard,metadata_proofs=metadata_factory()
    metadata_proofs=((metadata_factory,metadata_factory_proof),)+metadata_proofs
    metadata_guard()
    retirement_owner,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    if retirement_owner is not db._retire_failed_native_publication_connection_db or not retirement_proof.matches(retirement_owner):
        raise ValueError('actual original failed-transaction retirement owner changed')
    retirement_code=retirement_owner.__code__;retirement_globals=retirement_owner.__globals__;primary=None
    conn=db.get_connection();bindings=_bind_actual_allocation_state_guard();guards=dict(symbol=symbol)
    code=parent.__code__;namespace=parent.__globals__;guard=bindings[2](host.state,symbol,expected_row=row);started=False
    try:
        owner,actual_row,revision=next(guard)
        _assert_actual_allocation_reservation(host,guards,bindings,owner,actual_row,revision)
        conn.execute('BEGIN IMMEDIATE');started=True
        fresh=_financial_metadata_db(conn,data,symbol=symbol,consumer_id=ready['consumer_id'])
        if (fresh!=context['metadata'] or parent.__code__ is not code or parent.__globals__ is not namespace
                or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
            raise ValueError('actual new WAL preparation Claim/ledger CAS changed')
        retained=conn.execute('SELECT '+','.join(WAL_COLUMNS[:-1])+' FROM main.'+WALS+' WHERE wal_sha256=?',
            (context['wal_sha256'],)).fetchone()
        if retained is None:
            conn.execute('INSERT INTO main.'+WALS+'('+','.join(WAL_COLUMNS)+') VALUES ('+
                ','.join('?' for _ in WAL_COLUMNS)+')',context['wal_row'])
        elif tuple(retained)!=context['wal_row'][:-1]:
            raise ValueError('actual durable WAL intent metadata conflicts')
        _assert_actual_allocation_reservation(host,guards,bindings,owner,actual_row,revision)
        metadata_guard();conn.commit();started=False
    except BaseException as error:
        primary=error
        raise
    finally:
        cleanup_errors=[];rollback_failed=False;cleanup_confirmed=True;guard_closed=True
        if started:
            try:conn.rollback();started=False
            except BaseException as cleanup:
                rollback_failed=True;cleanup_confirmed=False;cleanup_errors.append(cleanup)
        if guard is not None:
            try:guard.close()
            except BaseException as cleanup:
                cleanup_confirmed=False;guard_closed=False;cleanup_errors.append(cleanup)
        if rollback_failed:
            try:
                if (retirement_owner is not db._retire_failed_native_publication_connection_db
                        or retirement_owner.__code__ is not retirement_code
                        or retirement_owner.__globals__ is not retirement_globals):
                    raise ValueError('actual failed-transaction retirement owner changed during cleanup')
                if retirement_owner(conn,primary if primary is not None else cleanup_errors[0]) is not True:
                    raise RuntimeError('actual failed SQLite handle remains retired until close succeeds')
                started=False;cleanup_confirmed=True
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        cleanup_confirmed=cleanup_confirmed and guard_closed
        if getattr(db._retired_conn_local,'conn',None) is not None:
            cleanup_confirmed=False
        if getattr(db._conn_local,'conn',None) is conn:
            try:
                if conn.in_transaction:cleanup_confirmed=False
            except BaseException:cleanup_confirmed=False
        if not cleanup_confirmed:
            cleanup_errors.append(RuntimeError('Native publication cleanup remains unconfirmed; source POST skipped'))
        for source_function,source_proof in (metadata_proofs+((retirement_owner,retirement_proof),) if cleanup_confirmed else ()):
            try:
                if not source_proof.matches(source_function):
                    raise ValueError('actual financial metadata source changed after reservation cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_errors:
            failure=primary if primary is not None else cleanup_errors[0]
            for cleanup in cleanup_errors:
                if cleanup is not failure:_add_native_cleanup_note(failure,'Native publication cleanup failure: '+type(cleanup).__name__)
            if primary is None:raise failure
    if not proof.matches(parent):
        raise ValueError('actual publication preparation actor changed after transaction')


def _advance_ready_publication_db(host,symbol,row,extra,scope,snapshot,key):
    from core import database as db
    from trading.futures_physical_close_pending import FIELD
    from trading.native_cash_price_evidence_v4 import prepare_cash_commit_v2
    from trading.futrend_cash_commit_recovery import resolve_futrend_held_cash_commit
    from trading.native_training_qualification import _origin
    worker,worker_proof=_origin(__name__,'advance_actual_native_publication_db');frame=sys._getframe(1)
    if frame.f_code is not worker.__code__ or frame.f_globals is not worker.__globals__ or frame.f_locals.get('host') is not host:
        raise ValueError('actual complete-publication worker frame required')
    conn=db.get_connection()
    publication_prepared=_prepare_certified_totals_db(conn,key)
    data,totals=publication_prepared.data,publication_prepared.totals;carrier=snapshot['carrier']
    if (carrier['physical_revision']!=data['header']['physical_revision']
            or carrier['entry_id']!=data['header']['entry_id'] or scope!=data['header']['scope']):
        raise ValueError('actual publication physical generation changed before preparation')
    if carrier['batch'] is not None and carrier['batch']!=data['descriptor']:
        raise ValueError('actual retained publication descriptor changed')
    candidates=[fragment['consumer_id'] for fragment in carrier['fragments']
        if fragment['cash_state']=='UNKNOWN' and totals['consumers'][fragment['consumer_id']]['unknown_event_count']==0]
    if not candidates:
        if all(fragment['cash_state']=='BOOKED' for fragment in carrier['fragments']):
            return _advance_publication_completion_db(host,symbol,row,extra,scope,snapshot,data,totals)
        return dict(status='native_publication_allocation_unresolved',native_count=data['header']['native_count'])
    consumer_id=candidates[0]
    ready=_ready_data(data,totals,row=row,scope=scope,symbol=symbol,snapshot=snapshot,consumer_id=consumer_id)
    metadata=_financial_preflight_data(conn,data,row=row,extra=extra,scope=scope,symbol=symbol,
        snapshot=snapshot,consumer_id=consumer_id)
    _check_new_financial_slot_data(data,metadata)
    if metadata['fence'] is not None or any(value[0]==consumer_id for value in metadata['booked']):
        raise ValueError('actual new WAL consumer already retained or fenced')
    ready_raw=canonical(ready,16384);wal_sha=hashlib.sha256(ready_raw).hexdigest()
    patch=prepare_cash_commit_v2(row,expected_revision=carrier['revision'],batch_descriptor=data['descriptor'],
        commit_ready=ready,bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
    wal_row=(wal_sha,key,consumer_id,ready['prepared_revision'],ready['payload_sha256'],
        snapshot['claim_sha256'],snapshot['carrier_sha256'],snapshot['bookings_sha256'],snapshot['events_sha256'],
        metadata['claim_epoch'],metadata['prefix_epoch'],metadata['publication_epoch'],metadata['current_head_epoch'],
        metadata['schema_cookie'],ready_raw)
    context=dict(host=host,symbol=symbol,row=row,extra=extra,scope=scope,snapshot=snapshot,data=data,totals=totals,
        ready=ready,wal_sha256=wal_sha,wal_row=wal_row,metadata=metadata,candidate_carrier=patch[FIELD],thread=threading.current_thread())
    _commit_actual_wal_intent_db(context)
    if getattr(_PREPARATION_LOCAL,'context',None) is not None:
        raise ValueError('actual publication preparation cannot be nested')
    _PREPARATION_LOCAL.context=context
    try:
        changed=host.state.prepare_futrend_cash_commit(symbol,expected_row=row,expected_carrier_revision=carrier['revision'],
            batch_descriptor=data['descriptor'],commit_ready=ready,runtime_scope=scope)
    finally:
        if getattr(_PREPARATION_LOCAL,'context',None) is context:
            del _PREPARATION_LOCAL.context
    if not worker_proof.matches(worker):
        raise ValueError('actual publication worker source changed after State preparation')
    if changed is not True:return dict(status='native_publication_state_preparation_pending')
    return resolve_futrend_held_cash_commit(host,symbol)


def read_new_native_cash_preparation_db(previous,candidate,*,runtime_scope,symbol):
    """Original lifecycle read: only the actual precomputed intent may enter JSON."""
    from core import database as db
    from core import futrend_cash_orphan_sql as original
    from trading.futures_physical_close_pending import FIELD
    frame=sys._getframe(1);caller=original.read_futrend_new_cash_preparation_db
    context=getattr(_PREPARATION_LOCAL,'context',None)
    if (frame.f_code is not caller.__code__ or frame.f_globals is not vars(original)
            or type(context) is not dict or context['thread'] is not threading.current_thread()
            or context['symbol']!=symbol or context['scope']!=runtime_scope
            or candidate.get(FIELD)!=context['candidate_carrier'] or previous.get(FIELD)!=context['row'][FIELD]):
        raise ValueError('actual original State preparation intent frame required')
    conn=db.get_connection()
    def read():
        retained=conn.execute('SELECT '+','.join(WAL_COLUMNS[:-1])+' FROM main.'+WALS+' WHERE wal_sha256=?',
            (context['wal_sha256'],)).fetchone()
        fresh=_financial_metadata_db(conn,context['data'],symbol=symbol,consumer_id=context['ready']['consumer_id'])
        if retained is None or tuple(retained)!=context['wal_row'][:-1] or fresh!=context['metadata']:
            raise ValueError('actual publication/Claim/ledger preparation CAS changed')
        return deepcopy(context['data']['descriptor'])
    return _read_transaction(conn,read)


def _held_financial_actor_data(runtime_scope,symbol,expected_row,expected_claim_extra,*,role):
    """Bind the genuine existing Recovery -> DB wrapper -> versioned owner."""
    from core import database as db
    from trading import futrend_cash_commit_recovery as recovery
    from trading.futrend_cash_worker import _require_worker_context
    from trading.native_training_qualification import _origin
    wrapper_name={'write':'commit_futrend_cash_record_db','read':'read_futrend_committed_cash_record_db',
        'fence':'insert_futrend_cash_abort_fence_db'}[role]
    wrapper,wrapper_proof=_origin('core.database',wrapper_name)
    actor,actor_proof=_origin('trading.futrend_cash_commit_recovery','resolve_futrend_held_cash_commit')
    owner_frame=sys._getframe(1);wrapper_frame=owner_frame.f_back;actor_frame=wrapper_frame.f_back
    if (wrapper_frame.f_code is not wrapper.__code__ or wrapper_frame.f_globals is not vars(db)
            or actor_frame is None or actor_frame.f_code is not actor.__code__ or actor_frame.f_globals is not vars(recovery)
            or actor_frame.f_locals.get('row') is not expected_row
            or actor_frame.f_locals.get('extra') is not expected_claim_extra
            or actor_frame.f_locals.get('scope') is not runtime_scope
            or actor_frame.f_locals.get('symbol')!=symbol):
        raise ValueError('actual original held-WAL recovery/DB dispatch frames required')
    host=actor_frame.f_locals.get('host');snapshot=actor_frame.f_locals.get('snapshot')
    if (host is None or type(snapshot) is not dict or snapshot.get('schema')!=4
            or snapshot.get('kind')!='original_futrend_publication_recovery_snapshot_v4'
            or snapshot.get('row')!=expected_row or snapshot.get('scope')!=runtime_scope):
        raise ValueError('actual original publication recovery snapshot4 required')
    _require_worker_context(host,runtime_scope)
    if (symbol in host.state._allocation_write_owners or symbol in host.state._allocation_write_inflight
            or not wrapper_proof.matches(wrapper) or not actor_proof.matches(actor)):
        raise ValueError('actual held finance PRE must precede State reservation')
    return host,snapshot,(wrapper,wrapper_proof),(actor,actor_proof)


def _held_financial_preflight_data(conn,*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256,
        expected_wal_sha256,snapshot):
    from core import database as db
    from trading.native_cash_price_evidence_v4 import validate_ready_v2,validate_operand_data
    from trading.futrend_cash_trade_operands import build_futrend_fragment_trade_arguments
    from trading.funding_evidence import decode_funding_evidence
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    carrier=snapshot['carrier'];batch=carrier['batch']
    if (type(batch) is not dict or batch.get('schema')!=2 or type(batch.get('commit_ready')) is not dict
            or batch['commit_ready'].get('schema')!=2):
        raise ValueError('actual native publication held ready2 required')
    ready=batch['commit_ready'];key=batch['durable_ref']['publication_sha256']
    for value in (expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,
            expected_events_sha256,expected_wal_sha256):hash_text(value)
    ready_raw=canonical(ready,16384)
    if (snapshot['claim_sha256']!=expected_claim_sha256 or snapshot['carrier_sha256']!=expected_carrier_sha256
            or snapshot['bookings_sha256']!=expected_bookings_sha256 or snapshot['events_sha256']!=expected_events_sha256
            or hashlib.sha256(ready_raw).hexdigest()!=expected_wal_sha256):
        raise ValueError('actual original held-WAL arguments differ from genuine snapshot')
    publication_prepared=_prepare_certified_totals_db(conn,key)
    def read():
        verify_schema23(conn)
        claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        data=publication_prepared.data;totals=_certified_totals_db(conn,data,prepared=publication_prepared)
        metadata=_financial_metadata_db(conn,data,symbol=symbol,consumer_id=ready['consumer_id'])
        size=conn.execute('SELECT typeof(ready_body),length(ready_body) FROM main.'+WALS+' WHERE wal_sha256=?',
            (expected_wal_sha256,)).fetchone()
        if size is None or size[0]!='blob' or not 0<size[1]<=16384:
            raise ValueError('actual original retained WAL intent absent/oversized')
        intent=conn.execute('SELECT '+','.join(WAL_COLUMNS)+' FROM main.'+WALS+' WHERE wal_sha256=?',
            (expected_wal_sha256,)).fetchone()
        ids=conn.execute('SELECT trade_id FROM main.'+TRADES+' WHERE entry_id=? AND consumer_id=? LIMIT 2',
            (carrier['entry_id'],ready['consumer_id'])).fetchall()
        if len(ids)>1:raise ValueError('actual original consumer has conflicting retained prices')
        retained=None if not ids else _read_retained_trade_data_db(conn,ids[0][0],runtime_scope,publication_prepared=publication_prepared)
        fence=None
        if metadata['fence'] is not None:
            fence_row=conn.execute('SELECT fence_key FROM main.'+FENCES+' WHERE fence_id=?',(metadata['fence'][0],)).fetchone()
            if fence_row is None:raise ValueError('actual native WAL fence disappeared')
            fence=_read_native_fence_reference_data_db(conn,metadata['fence'][0])
        return claims,data,totals,metadata,tuple(intent),retained,fence
    claims,data,totals,metadata,intent,retained,fence=_read_transaction(conn,read)
    if len(claims)!=1:raise ValueError('actual held-WAL SQL Claim absent/conflicting')
    actual=db._validate_futrend_actual_cash_claim_raw_db(claims[0],runtime_scope=runtime_scope,symbol=symbol,
        expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    pin=snapshot['publication_binding']
    if (actual['claim_sha256']!=expected_claim_sha256 or actual['carrier']!=carrier
            or digest(carrier)!=expected_carrier_sha256
            or any(metadata[k]!=pin[k] for k in ('current_head_epoch','prefix_epoch','publication_epoch',
                'schema_cookie','claim_epoch','descriptor_sha256','publication_root'))
            or canonical(dict(batch,commit_ready=None),8192)!=data['summary_row'][3]
            or intent[:5]!=(expected_wal_sha256,key,ready['consumer_id'],ready['prepared_revision'],ready['payload_sha256'])
            or intent[7:9]!=(ready['bookings_sha256'],ready['events_sha256']) or intent[14]!=ready_raw):
        raise ValueError('actual held-WAL Claim/Publication/intent/preimage CAS differs')
    validate_ready_v2(ready,batch,carrier,actual['row'])
    payload=db.validate_futrend_normalized_trade_payload(ready['payload'])
    allocation=totals['consumers'].get(ready['consumer_id'])
    if (allocation is None or allocation['unknown_event_count']!=0
            or allocation['exact_cost']!=ready['allocation_exact']):
        raise ValueError('actual held-WAL full coupled R1 allocation differs')
    operand=validate_operand_data(ready,known_cost_decimal=ready['known_cost_decimal'])
    for producer_row in (actual['row'],data['header']['producer_row']):
        original=build_futrend_fragment_trade_arguments(producer_row,consumer_id=ready['consumer_id'],
            funding_cost_decimal=_actual_B_decimal_data(operand),bot_name='FUTREND',mode_is_sim=False,
            symbol=symbol,runtime_scope=runtime_scope)
        normalized=db.normalize_futrend_trade_arguments(original)
        if canonical(normalized)!=canonical({name:payload[name] for name in normalized}):
            raise ValueError('actual original 36 producer operands differ from held-WAL payload')
    evidence=decode_funding_evidence(payload['funding_evidence_json'])
    if (data['header']['scope']!=runtime_scope or data['header']['entry_id']!=carrier['entry_id']
            or evidence['publication_sha256']!=key or evidence['publication_root']!=data['summary']['publication_root']):
        raise ValueError('actual held-WAL complete publication lineage differs')
    binding=dict(schema=4,kind='actual_native_cash_price_binding_v4_id_free_v1',scope=deepcopy(runtime_scope),
        scope_sha256=data['header']['scope_sha256'],entry_id=carrier['entry_id'],position_id=data['header']['position_id'],
        consumer_id=ready['consumer_id'],publication_sha256=key,batch_sha256=batch['batch_sha256'],
        payload_sha256=ready['payload_sha256'],wal_sha256=expected_wal_sha256,producer_semantics=PRODUCER,
        allocation_exact=deepcopy(ready['allocation_exact']),actual_subtracted_B=deepcopy(ready['actual_subtracted_B']),
        operand_remainder=deepcopy(ready['operand_remainder']),source_available_by_ms=totals['source_available_by_ms'])
    if set(binding)!=BINDING_FIELDS:raise ValueError('actual native price binding fieldset changed')
    binding_raw=canonical(binding,32768)
    if retained is not None and (retained['binding']!=binding or retained['payload']!=payload):
        raise ValueError('actual retained native price differs from this original held WAL')
    if retained is not None and fence is not None:raise ValueError('actual retained price and immutable abort fence conflict')
    return dict(actual=actual,carrier=carrier,ready=ready,descriptor=data['descriptor'],publication=data,
        totals=totals,metadata=metadata,intent=intent,retained=retained,fence=fence,payload=payload,
        payload_row=tuple(payload[name] for name in TRADE_FIELDS),binding=binding,binding_raw=binding_raw,
        binding_sha256=hashlib.sha256(binding_raw).hexdigest(),wal_sha256=expected_wal_sha256,
        prefixes=dict(bookings=deepcopy(snapshot['bookings']),bookings_sha256=expected_bookings_sha256,
            events_sha256=expected_events_sha256),snapshot=snapshot)


def _held_write_slot_data(context):
    from core import database as db
    from trading.futrend_cash_batch_plan import physical_set_sha256
    data=context['publication'];carrier=context['carrier'];ready=context['ready']
    if context['retained'] is not None:
        raise ValueError('actual retained trade cannot produce a new original commit ACK')
    if context['fence'] is not None:raise db.CashRecordFenced(context['fence'])
    try:_check_new_financial_slot_data(data,context['metadata'])
    except PublicationPending as error:
        raise db.CashWriteSlotStale('actual native Head/prefix slot changed before uncommitted WAL write') from error
    if (carrier['physical_revision']!=data['header']['physical_revision']
            or physical_set_sha256(carrier)!=data['header']['physical_set_sha256']
            or ready['prepared_revision']!=data['header']['base_carrier_revision']+2*len(context['metadata']['booked'])+1
            or carrier['revision']!=ready['prepared_revision']
            or ready['bookings_sha256']!=context['prefixes']['bookings_sha256']
            or ready['events_sha256']!=context['prefixes']['events_sha256']):
        raise db.CashWriteSlotStale('actual native publication no longer occupies its original physical/ledger slot')
    if any(row['exchange_order_id']==context['payload']['exchange_order_id'] for row in context['prefixes']['bookings']):
        raise ValueError('actual original price row already exists outside this native binding')


def _binding_sql_without_id_data(binding,binding_raw):
    allocation=binding['allocation_exact'];actual_B=binding['actual_subtracted_B']
    return (binding['publication_sha256'],binding['consumer_id'],binding['entry_id'],binding['scope_sha256'],
        binding['position_id'],PRODUCER,allocation['num'],allocation['den'],actual_B['hex'],
        actual_B['exact']['num'],actual_B['exact']['den'],binding['payload_sha256'],
        hashlib.sha256(binding_raw).hexdigest(),binding_raw)


def _held_financial_final_cas_db(conn,context,*,symbol):
    current=_financial_metadata_db(conn,context['publication'],symbol=symbol,consumer_id=context['ready']['consumer_id'])
    retained=conn.execute('SELECT '+','.join(WAL_COLUMNS[:-1])+' FROM main.'+WALS+' WHERE wal_sha256=?',
        (context['wal_sha256'],)).fetchone()
    if (current!=context['metadata'] or retained is None or tuple(retained)!=context['intent'][:-1]
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual held financial Claim/Head/Prefix/intent metadata changed')


def commit_native_cash_trade_db(*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256,
        expected_wal_sha256):
    """Original ready2 producer -> atomic real Trade/Binding/PriceDAY commit."""
    from core import database as db
    from core import native_cash_price_receipt_v4 as receipts
    from core.futrend_cash_day_v4 import (prepare_price_day_data,PRICE_COLUMNS,
        matches_prepared_day_calendar,release_prepared_day_calendar)
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    day_turn_owner=object();day_prepared=None;receipt_prepared=None;guard=None;started=False
    conn=db.get_connection();scope=runtime_scope;primary=None
    if conn.in_transaction:raise ValueError('actual native writer refuses borrowed transaction')
    host,snapshot,wrapper_binding,actor_binding=_held_financial_actor_data(scope,symbol,expected_row,expected_claim_extra,role='write')
    try:
        context=_held_financial_preflight_data(conn,runtime_scope=scope,symbol=symbol,expected_row=expected_row,
            expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
            expected_events_sha256=expected_events_sha256,expected_wal_sha256=expected_wal_sha256,snapshot=snapshot)
        _held_write_slot_data(context)
        payload=context['payload'];binding=context['binding'];binding_raw=context['binding_raw']
        binding_sql=_binding_sql_without_id_data(binding,binding_raw)
        day_prepared=prepare_price_day_data(runtime_scope=scope,position_id=binding['position_id'],
            original_payload=payload,actual_B_hex=binding['actual_subtracted_B']['hex'],day_turn_owner=day_turn_owner)
        day_row=day_prepared['row_without_id'];day_values=tuple(day_row[name] for name in PRICE_COLUMNS[1:])
        calendar_token=day_prepared['calendar_prepared'];trade_date=day_row['economic_day']
        receipt_prepared=receipts.prepare_actual_v4_observation(context,scope,role='write')
        from trading.native_training_qualification import _origin
        metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
        if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
            raise ValueError('actual financial metadata factory changed before final source binding')
        metadata_guard,metadata_proofs=metadata_factory()
        metadata_proofs=((metadata_factory,metadata_factory_proof),)+metadata_proofs
        metadata_guard()
        retirement_owner,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
        if retirement_owner is not db._retire_failed_native_publication_connection_db or not retirement_proof.matches(retirement_owner):
            raise ValueError('actual original failed-transaction retirement owner changed')
        retirement_code=retirement_owner.__code__;retirement_globals=retirement_owner.__globals__
        state_bindings=_bind_actual_allocation_state_guard();guards=dict(symbol=symbol)
        guard=state_bindings[2](host.state,symbol,expected_row=expected_row)
        owner,actual_row,revision=next(guard)
        _assert_actual_allocation_reservation(host,guards,state_bindings,owner,actual_row,revision)
        conn.execute('BEGIN IMMEDIATE');started=True
        _held_financial_final_cas_db(conn,context,symbol=symbol)
        cursor=conn.execute('INSERT INTO main.trades ('+','.join(TRADE_FIELDS)+') VALUES ('+
            ','.join('?' for name in TRADE_FIELDS)+')',context['payload_row'])
        trade_id=cursor.lastrowid;cursor.close()
        if type(trade_id) is not int or trade_id<=0:raise ValueError('actual native trade INSERT returned no SQLite identity')
        conn.execute('INSERT INTO main.'+TRADES+'(trade_id,publication_sha256,consumer_id,entry_id,scope_sha256,position_id,'
            'producer_semantics,allocation_num,allocation_den,actual_B_hex,actual_B_num,actual_B_den,payload_sha256,binding_sha256,binding_body) '
            'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(trade_id,)+binding_sql)
        conn.execute('INSERT INTO main.'+PRICE_DAY+'('+','.join(PRICE_COLUMNS)+') VALUES ('+
            ','.join('?' for name in PRICE_COLUMNS)+')',(trade_id,)+day_values)
        # Original net P and one count remain unchanged. The separate PriceDAY
        # fact stores P+B; native cash DATA is never posted to this observing bot.
        conn.execute('INSERT INTO main.daily_pnl(bot_name,trade_date,total_profit,trade_count) VALUES (?,?,?,1) '
            'ON CONFLICT(bot_name,trade_date) DO UPDATE SET total_profit=total_profit+excluded.total_profit,'
            'trade_count=trade_count+1',('FUTREND',trade_date,payload['profit_usdt']))
        if matches_prepared_day_calendar(calendar_token,day_row['projection_body']) is not True:
            raise ValueError('actual original price DAY calendar changed before commit')
        stored=conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM main.trades WHERE id=?',(trade_id,)).fetchone()
        stored_binding=conn.execute('SELECT publication_sha256,consumer_id,entry_id,scope_sha256,position_id,'
            'producer_semantics,allocation_num,allocation_den,actual_B_hex,actual_B_num,actual_B_den,payload_sha256,binding_sha256,binding_body '
            'FROM main.'+TRADES+' WHERE trade_id=?',(trade_id,)).fetchone()
        if stored is None or tuple(stored)!=context['payload_row'] or stored_binding is None or tuple(stored_binding)!=binding_sql:
            raise ValueError('actual native price INSERT readback differs from original prepared bytes')
        after=_financial_metadata_db(conn,context['publication'],symbol=symbol,consumer_id=context['ready']['consumer_id'])
        expected_after=dict(context['metadata'],publication_epoch=context['metadata']['publication_epoch']+2,
            prefix_epoch=context['metadata']['prefix_epoch']+3,
            booked=tuple(sorted(context['metadata']['booked']+((binding['consumer_id'],trade_id,binding['payload_sha256']),))))
        if after!=expected_after:raise ValueError('actual price/Binding/DAY finite postimage differs')
        _assert_actual_allocation_reservation(host,guards,state_bindings,owner,actual_row,revision)
        receipt_intent=receipts.prepare_actual_v4_commit(conn,trade_id,scope)
        metadata_guard();conn.commit();started=False
        guard.close();guard=None
        for function,proof in (wrapper_binding,actor_binding):
            if not proof.matches(function):raise ValueError('actual original financial caller changed after commit')
        try:receipts.acknowledge_actual_v4_commit(receipt_intent)
        except Exception:pass
        return dict(status='committed',trade_id=trade_id,trade_key=dict(trade_id=trade_id,payload_sha256=binding['payload_sha256']),
            event_records=[],receipt_record_ids=[],receipt_status='lookup_required')
    except BaseException as error:
        primary=error
        raise
    finally:
        cleanup_errors=[];rollback_failed=False;cleanup_confirmed=True;guard_closed=True
        if started:
            try:
                conn.rollback();started=False
            except BaseException as cleanup:
                rollback_failed=True;cleanup_confirmed=False;cleanup_errors.append(cleanup)
        if guard is not None:
            try:guard.close()
            except BaseException as cleanup:
                cleanup_confirmed=False;guard_closed=False;cleanup_errors.append(cleanup)
        if rollback_failed:
            try:
                if (retirement_owner is not db._retire_failed_native_publication_connection_db
                        or retirement_owner.__code__ is not retirement_code
                        or retirement_owner.__globals__ is not retirement_globals):
                    raise ValueError('actual failed-transaction retirement owner changed during cleanup')
                if retirement_owner(conn,primary if primary is not None else cleanup_errors[0]) is not True:
                    raise RuntimeError('actual failed SQLite handle remains retired until close succeeds')
                started=False;cleanup_confirmed=True
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if receipt_prepared is not None:
            try:receipts.release_actual_v4_observation(receipt_prepared)
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if day_prepared is not None:
            try:release_prepared_day_calendar(day_prepared['calendar_prepared'])
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        cleanup_confirmed=cleanup_confirmed and guard_closed
        if getattr(db._retired_conn_local,'conn',None) is not None:
            cleanup_confirmed=False
        if getattr(db._conn_local,'conn',None) is conn:
            try:
                if conn.in_transaction:cleanup_confirmed=False
            except BaseException:cleanup_confirmed=False
        if not cleanup_confirmed:
            cleanup_errors.append(RuntimeError('Native publication cleanup remains unconfirmed; source POST skipped'))
        for source_function,source_proof in (locals().get('metadata_proofs',()) if cleanup_confirmed else ()):
            try:
                if not source_proof.matches(source_function):
                    raise ValueError('actual financial metadata source changed after call cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_confirmed and 'retirement_proof' in locals():
            try:
                if not retirement_proof.matches(retirement_owner):
                    raise ValueError('actual failed-transaction retirement source changed after cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_errors:
            failure=primary if primary is not None else cleanup_errors[0]
            for cleanup in cleanup_errors:
                if cleanup is not failure:
                    _add_native_cleanup_note(failure,'Native publication cleanup failure: '+type(cleanup).__name__)
            if primary is None:raise failure


def read_native_cash_trade_record_db(*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256,
        expected_wal_sha256):
    """Confirm true retained rows in a fresh snapshot; never reconstruct ACK."""
    from core import database as db
    from core import native_cash_price_receipt_v4 as receipts
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    conn=db.get_connection();scope=runtime_scope;started=False;receipt_prepared=None;primary=None
    if conn.in_transaction:raise ValueError('actual native reader refuses borrowed transaction')
    host,snapshot,wrapper_binding,actor_binding=_held_financial_actor_data(scope,symbol,expected_row,expected_claim_extra,role='read')
    try:
        context=_held_financial_preflight_data(conn,runtime_scope=scope,symbol=symbol,expected_row=expected_row,
            expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
            expected_events_sha256=expected_events_sha256,expected_wal_sha256=expected_wal_sha256,snapshot=snapshot)
        binding=context['binding'];payload=context['payload'];retained=context['retained']
        binding_sql=_binding_sql_without_id_data(binding,context['binding_raw'])
        if retained is not None:
            trade_id=retained['trade_id']
            receipt_prepared=receipts.prepare_actual_v4_observation(context,scope,role='read')
        from trading.native_training_qualification import _origin
        metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
        if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
            raise ValueError('actual financial metadata factory changed before final source binding')
        metadata_guard,metadata_proofs=metadata_factory()
        metadata_proofs=((metadata_factory,metadata_factory_proof),)+metadata_proofs
        metadata_guard()
        retirement_owner,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
        if retirement_owner is not db._retire_failed_native_publication_connection_db or not retirement_proof.matches(retirement_owner):
            raise ValueError('actual original failed-transaction retirement owner changed')
        retirement_code=retirement_owner.__code__;retirement_globals=retirement_owner.__globals__
        conn.execute('BEGIN');started=True
        _held_financial_final_cas_db(conn,context,symbol=symbol)
        ids=conn.execute('SELECT trade_id FROM main.'+TRADES+' WHERE entry_id=? AND consumer_id=? LIMIT 2',
            (binding['entry_id'],binding['consumer_id'])).fetchall()
        if retained is None:
            if ids:raise ValueError('actual retained native price changed during observation')
            metadata_guard();conn.commit();started=False
            if context['fence'] is not None:raise db.CashRecordFenced(context['fence'])
            raise db.CashRecordAbsent('actual complete native publication/Claim/WAL read found no original trade')
        if len(ids)!=1 or ids[0][0]!=trade_id:raise ValueError('actual native price identity changed during observation')
        row=conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM main.trades WHERE id=?',(trade_id,)).fetchone()
        stored=conn.execute('SELECT publication_sha256,consumer_id,entry_id,scope_sha256,position_id,'
            'producer_semantics,allocation_num,allocation_den,actual_B_hex,actual_B_num,actual_B_den,payload_sha256,binding_sha256,binding_body '
            'FROM main.'+TRADES+' WHERE trade_id=?',(trade_id,)).fetchone()
        if row is None or tuple(row)!=context['payload_row'] or stored is None or tuple(stored)!=binding_sql:
            raise ValueError('actual original trade/binding read differs from validated preimage')
        read_receipt_intent=receipts.prepare_actual_v4_read(conn,trade_id,scope)
        metadata_guard();conn.commit();started=False
        for function,proof in (wrapper_binding,actor_binding):
            if not proof.matches(function):raise ValueError('actual original recovery source changed after read')
        try:receipts.acknowledge_actual_v4_read(read_receipt_intent)
        except Exception:pass
        return dict(status='retained_record_confirmed',receipt_status='lookup_required',receipt_record_ids=[],
            trade=dict(id=trade_id,**payload),event=None,associated_events=[],
            trade_key=dict(trade_id=trade_id,payload_sha256=binding['payload_sha256']),event_key=None,
            wal_sha256=context['wal_sha256'],**context['prefixes'])
    except BaseException as error:
        primary=error
        raise
    finally:
        cleanup_errors=[];rollback_failed=False;cleanup_confirmed=True;guard_closed=True
        if started:
            try:
                conn.rollback();started=False
            except BaseException as cleanup:
                rollback_failed=True;cleanup_confirmed=False;guard_closed=False;cleanup_errors.append(cleanup)
        if rollback_failed:
            try:
                if (retirement_owner is not db._retire_failed_native_publication_connection_db
                        or retirement_owner.__code__ is not retirement_code
                        or retirement_owner.__globals__ is not retirement_globals):
                    raise ValueError('actual failed-transaction retirement owner changed during cleanup')
                if retirement_owner(conn,primary if primary is not None else cleanup_errors[0]) is not True:
                    raise RuntimeError('actual failed SQLite handle remains retired until close succeeds')
                started=False;cleanup_confirmed=True
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if receipt_prepared is not None:
            try:receipts.release_actual_v4_observation(receipt_prepared)
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        cleanup_confirmed=cleanup_confirmed and guard_closed
        if getattr(db._retired_conn_local,'conn',None) is not None:
            cleanup_confirmed=False
        if getattr(db._conn_local,'conn',None) is conn:
            try:
                if conn.in_transaction:cleanup_confirmed=False
            except BaseException:cleanup_confirmed=False
        if not cleanup_confirmed:
            cleanup_errors.append(RuntimeError('Native publication cleanup remains unconfirmed; source POST skipped'))
        for source_function,source_proof in (locals().get('metadata_proofs',()) if cleanup_confirmed else ()):
            try:
                if not source_proof.matches(source_function):
                    raise ValueError('actual financial metadata source changed after call cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_confirmed and 'retirement_proof' in locals():
            try:
                if not retirement_proof.matches(retirement_owner):
                    raise ValueError('actual failed-transaction retirement source changed after cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_errors:
            failure=primary if primary is not None else cleanup_errors[0]
            for cleanup in cleanup_errors:
                if cleanup is not failure:
                    _add_native_cleanup_note(failure,'Native publication cleanup failure: '+type(cleanup).__name__)
            if primary is None:raise failure


class _NativeClaimWalMirror:
    """Short-lived actual registry PRE; never serialized as a financial grant."""
    __slots__=('state','symbol','scope','connection','thread','frame','function','code','namespace',
        'normalized','carrier','identity','entry_id','scalars','previous_carrier','previous_identity',
        'data','metadata','intent','wal_sha256','closed','kind','record_pin','incoming_row','previous_row','metadata_guard','metadata_proofs')


def prepare_actual_native_claim_wal_mirror(state,symbol,normalized):
    # This predicate is only a conservative pending boundary, not authority.
    # It precedes every source/file operation, including _origin itself.
    native_state = state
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
        raise PublicationPending('native WAL registry PRE requires the original unlocked State Lock')
    from core.symbol_locks import is_symbol_lock_active
    if is_symbol_lock_active(symbol) is not False:
        raise PublicationPending('native WAL registry PRE requires no held symbol/State lock')
    from bot_utils.trade_state import TradeState
    from core import database as db
    from trading.native_training_qualification import _origin
    from trading.futures_physical_close_pending import FIELD
    from trading.native_cash_price_evidence_v4 import validate_ready_v2,prepare_cash_commit_v2
    native_constructor, native_constructor_proof = _origin('bot_utils.trade_state', 'TradeState.__init__')
    if (native_state_class.__init__ is not native_constructor
            or native_constructor.__globals__ is not vars(native_state_module)
            or not native_constructor_proof.matches(native_constructor)):
        raise ValueError('native WAL original State constructor changed')
    frame=sys._getframe(1);function,proof=_origin('bot_utils.trade_state','TradeState._registry_upsert')
    if (type(state) is not TradeState or frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
            or frame.f_locals.get('self') is not state or frame.f_locals.get('sym')!=symbol
            or frame.f_locals.get('normalized') is not normalized or not state._registry_lock._is_owned()
            or state._bot_name!='FUTREND' or state._is_futures is not True
            or state._carrier_context_mode_is_sim is not False):
        raise ValueError('actual original serialized native WAL registry frame required')
    scope=state._carrier_runtime_scope;carrier=normalized[FIELD];batch=carrier['batch']
    if batch is None:
        marker_sources=tuple(_origin(module,name) for module,name in (
            (__name__,'_prepare_actual_native_marker_mirror_data'),
            (__name__,'_read_header_summary_db'),(__name__,'_read_native_fence_reference_data_db'),
            (__name__,'_read_transaction'),(__name__,'verify_schema23'),
            ('core.database','_select_futrend_owned_claim_rows_db'),
            ('core.database','_validate_futrend_actual_cash_claim_raw_db'),
            ('core.logger','_read_logger_state_json'),
            ('trading.native_cash_price_evidence_v4','retire_completed_cash_batch_v2'),
            ('trading.native_cash_price_evidence_v4','discard_uncommitted_cash_commit_v2')))
        marker_helper=marker_sources[0][0]
        if marker_helper is not _prepare_actual_native_marker_mirror_data:
            raise ValueError('actual original native marker PRE helper changed')
        prepared=marker_helper(state,symbol,normalized,frame,function,proof)
        for marker_function,marker_proof in marker_sources:
            if not marker_proof.matches(marker_function):
                if prepared is not None:close_actual_native_claim_wal_mirror(prepared)
                raise ValueError('actual original native marker PRE source changed')
        if prepared is not None:prepared.metadata_proofs=marker_sources+prepared.metadata_proofs
        return prepared
    ready=batch['commit_ready']
    if batch.get('schema')!=2 or type(ready) is not dict or ready.get('schema')!=2:
        raise ValueError('actual native ready2 registry mirror required')
    validate_ready_v2(ready,batch,carrier,normalized)
    loader,loader_proof=_origin('core.logger','_read_logger_state_json')
    saved_state=loader(state._db_file)
    if not loader_proof.matches(loader) or type(saved_state) is not dict:
        raise ValueError('actual original bounded JSON loader changed')
    saved=saved_state.get(symbol)
    if (type(saved) is not dict or canonical(saved.get(FIELD),131072)!=canonical(carrier,131072)
            or saved.get('entry_id')!=normalized.get('entry_id')
            or saved.get('entry_position_identity_v1')!=normalized.get('entry_position_identity_v1')):
        raise ValueError('actual persisted native WAL/physical generation differs from registry PRE')
    keys=('buy_time','amount','invested_usdt','leverage','position_type')
    if (any(saved.get(key)!=normalized.get(key) for key in keys)
            or (saved.get('buy_price') if saved.get('buy_price') is not None else saved.get('buy'))
                !=(normalized.get('buy_price') if normalized.get('buy_price') is not None else normalized.get('buy'))):
        raise ValueError('actual persisted native WAL economic scalars differ')
    ready_raw=canonical(ready,16384);wal_sha=hashlib.sha256(ready_raw).hexdigest()
    conn=db.get_connection()
    metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual native metadata PRE factory changed')
    metadata_guard,metadata_proofs=metadata_factory()
    if not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual native metadata PRE factory changed during preparation')
    def read():
        verify_schema23(conn)
        claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        data=_read_header_summary_db(conn,batch['durable_ref']['publication_sha256'])
        metadata=_financial_metadata_db(conn,data,symbol=symbol,consumer_id=ready['consumer_id'])
        size=conn.execute('SELECT typeof(ready_body),length(ready_body) FROM main.'+WALS+' WHERE wal_sha256=?',(wal_sha,)).fetchone()
        if size is None or size[0]!='blob' or not 0<size[1]<=16384:
            raise ValueError('actual native WAL publication intent absent/oversized')
        intent=conn.execute('SELECT '+','.join(WAL_COLUMNS)+' FROM main.'+WALS+' WHERE wal_sha256=?',(wal_sha,)).fetchone()
        return claims,data,metadata,tuple(intent)
    claims,data,metadata,intent=_read_transaction(conn,read)
    if len(claims)!=1:raise ValueError('actual native WAL prior SQL Claim absent/conflicting')
    actual=db._validate_futrend_actual_cash_claim_raw_db(claims[0],runtime_scope=scope,symbol=symbol)
    prior=actual['carrier'];prior_batch=prior['batch']
    if (intent[14]!=ready_raw or intent[:5]!=(wal_sha,batch['durable_ref']['publication_sha256'],
            ready['consumer_id'],ready['prepared_revision'],ready['payload_sha256'])
            or canonical(dict(batch,commit_ready=None),8192)!=data['summary_row'][3]):
        raise ValueError('actual native WAL immutable intent/descriptor differs')
    if prior_batch is None or prior_batch['commit_ready'] is None:
        if (actual['claim_sha256']!=intent[5] or digest(prior)!=intent[6]
                or tuple(metadata[key] for key in ('claim_epoch','prefix_epoch','publication_epoch','current_head_epoch','schema_cookie'))
                    !=intent[9:14]):
            raise ValueError('actual new registry WAL edge no longer matches its retained preparation slot')
        expected=prepare_cash_commit_v2(actual['row'],expected_revision=prior['revision'],batch_descriptor=data['descriptor'],
            commit_ready=ready,bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
        if expected[FIELD]!=carrier:
            raise ValueError('actual new persisted WAL is not the original physical preparation transition')
    elif canonical(prior_batch['commit_ready'],16384)!=ready_raw:
        raise ValueError('actual retained SQL WAL differs from original persisted generation')
    if not proof.matches(function):raise ValueError('actual original registry owner changed during native PRE')
    prepared=_NativeClaimWalMirror();prepared.state=state;prepared.symbol=symbol;prepared.scope=deepcopy(scope)
    prepared.connection=conn;prepared.thread=threading.current_thread();prepared.frame=frame
    prepared.function=function;prepared.code=function.__code__;prepared.namespace=function.__globals__
    prepared.normalized=normalized;prepared.carrier=deepcopy(carrier);prepared.identity=deepcopy(normalized.get('entry_position_identity_v1'))
    prepared.entry_id=normalized.get('entry_id');prepared.scalars=tuple(normalized.get(key) for key in keys)
    prepared.previous_carrier=deepcopy(prior);prepared.previous_identity=deepcopy(actual['row'].get('entry_position_identity_v1'))
    prepared.data=data;prepared.metadata=metadata;prepared.intent=intent;prepared.wal_sha256=wal_sha;prepared.closed=False
    prepared.kind='ready2';prepared.record_pin=None;prepared.incoming_row=None;prepared.previous_row=None
    prepared.metadata_guard=metadata_guard;prepared.metadata_proofs=metadata_proofs
    return prepared


def close_actual_native_claim_wal_mirror(prepared):
    if type(prepared) is not _NativeClaimWalMirror:raise ValueError('actual native registry PRE handle required')
    if prepared.closed:return
    prepared.closed=True
    proofs=prepared.metadata_proofs;connection=prepared.connection
    prepared.metadata_guard=None;prepared.metadata_proofs=None
    prepared.frame=None;prepared.state=None;prepared.normalized=None;prepared.connection=None
    prepared.carrier=None;prepared.identity=None;prepared.previous_carrier=None;prepared.previous_identity=None
    prepared.data=None;prepared.metadata=None;prepared.intent=None;prepared.record_pin=None
    prepared.incoming_row=None;prepared.previous_row=None
    if not _native_source_post_cleanup_clear(connection):
        raise RuntimeError('Native registry cleanup unconfirmed; source POST skipped')
    for function,proof in proofs:
        if not proof.matches(function):raise ValueError('actual financial metadata source changed after registry mirror')


def assert_new_native_claim_wal_db(conn,previous,candidate,*,runtime_scope,symbol):
    """Original Claim-TX edge: only consume its live registry PRE metadata."""
    from core import futrend_cash_orphan_sql as orphan
    from bot_utils.trade_state import TradeState
    from trading.futures_physical_close_pending import FIELD
    caller=sys._getframe(1);function=orphan.assert_new_claim_wal_db
    if (caller.f_code is not function.__code__ or caller.f_globals is not vars(orphan)
            or caller.f_locals.get('conn') is not conn or caller.f_locals.get('previous') is not previous
            or caller.f_locals.get('candidate') is not candidate or not conn.in_transaction):
        raise ValueError('actual original SQL Claim transition caller required')
    frame=caller.f_back;registry=None
    while frame is not None:
        if frame.f_code is TradeState._registry_upsert.__code__ and frame.f_globals is TradeState._registry_upsert.__globals__:
            registry=frame;break
        frame=frame.f_back
    prepared=None if registry is None else registry.f_locals.get('native_wal_mirror')
    if (type(prepared) is not _NativeClaimWalMirror or prepared.closed or prepared.kind!='ready2' or prepared.frame is not registry
            or prepared.connection is not conn or prepared.thread is not threading.current_thread()
            or registry.f_locals.get('self') is not prepared.state or registry.f_locals.get('sym')!=symbol
            or registry.f_locals.get('normalized') is not prepared.normalized
            or prepared.symbol!=symbol or prepared.scope!=runtime_scope
            or TradeState._registry_upsert is not prepared.function or prepared.function.__code__ is not prepared.code
            or prepared.function.__globals__ is not prepared.namespace or not prepared.state._registry_lock._is_owned()):
        raise PublicationPending('actual new native SQL WAL edge lacks its live original registry PRE')
    # Both operands already passed the original Claim/Physical normalizer in
    # this TX. Only bounded object equality and scalar SQL metadata remain.
    if (candidate.get(FIELD)!=prepared.carrier or previous.get(FIELD)!=prepared.previous_carrier
            or candidate.get('entry_position_identity_v1')!=prepared.identity
            or previous.get('entry_position_identity_v1')!=prepared.previous_identity
            or candidate.get('entry_id')!=prepared.entry_id
            or tuple(candidate.get(key) for key in ('buy_time','amount','invested_usdt','leverage','position_type'))!=prepared.scalars):
        raise ValueError('actual native Claim/physical candidate differs from live registry PRE')
    prepared.metadata_guard()
    metadata=_financial_metadata_db(conn,prepared.data,symbol=symbol,consumer_id=prepared.carrier['batch']['commit_ready']['consumer_id'])
    intent=conn.execute('SELECT '+','.join(WAL_COLUMNS[:-1])+' FROM main.'+WALS+' WHERE wal_sha256=?',(prepared.wal_sha256,)).fetchone()
    if (metadata!=prepared.metadata or intent is None or tuple(intent)!=prepared.intent[:-1]
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual native registry Publication/Claim/intent metadata CAS changed')
    prepared.metadata_guard()


COMPLETION_COLUMNS=('publication_sha256','completion_root','checkpoint_sha256','held_carrier_sha256',
    'retired_carrier_sha256','claim_sha256','claim_epoch','head_epoch','prefix_epoch','publication_epoch',
    'schema_cookie','checkpoint_body')
_LIFECYCLE_LOCAL=threading.local()


def _advance_publication_completion_db(host,symbol,row,extra,scope,snapshot,data,totals):
    """Retire only actual BOOKED price consumers; keep full OPEN/R1 facts."""
    from core import database as db
    from trading.futures_physical_close_pending import FIELD
    from trading.native_cash_price_evidence_v4 import retire_completed_cash_batch_v2
    from trading.allocation_replay_basis_v1 import NodeWriter
    from trading.native_training_qualification import _origin
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation
    controller,controller_proof=_origin(__name__,'_advance_ready_publication_db');frame=sys._getframe(1)
    if (frame.f_code is not controller.__code__ or frame.f_globals is not controller.__globals__
            or frame.f_locals.get('host') is not host or frame.f_locals.get('data') is not data):
        raise ValueError('actual complete publication retirement controller required')
    carrier=snapshot['carrier'];batch=carrier['batch'];conn=db.get_connection()
    if batch!=data['descriptor'] or batch['commit_ready'] is not None:
        raise ValueError('actual completion requires adopted ready-free descriptor2')
    if any(fragment['cash_state']!='BOOKED' for fragment in carrier['fragments']):
        raise PublicationPending('actual publication still has unbooked physical consumers')
    metadata=_financial_preflight_data(conn,data,row=row,extra=extra,scope=scope,symbol=symbol,
        snapshot=snapshot,consumer_id=None)
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    physical_keys=[];trades={value['id']:value for value in snapshot['bookings']}
    if len(trades)!=len(snapshot['bookings']):raise ValueError('actual completion has duplicate SQL trade identities')
    for fragment in carrier['fragments']:
        key=fragment['trade_key'];trade=trades.get(key['trade_id'])
        if (trade is None or key['payload_sha256']!=digest({name:trade[name] for name in TRADE_FIELDS})
                or trade['exchange_order_id']!=fragment['order_id'] or trade['entry_id']!=carrier['entry_id']):
            raise ValueError('actual completion BOOKED key does not match original SQL trade')
        physical_keys.append(dict(consumer_id=fragment['consumer_id'],trade_key=deepcopy(key)))
    checkpoint=dict(schema=2,scope=deepcopy(scope),entry_id=carrier['entry_id'],batch_sha256=batch['batch_sha256'],
        plan_sha256=batch['durable_ref']['source_plan_sha256'],publication_sha256=batch['durable_ref']['publication_sha256'],
        prior_carrier_revision=carrier['revision'],actual_bookings_sha256=snapshot['bookings_sha256'],
        actual_events_sha256=snapshot['events_sha256'],held_carrier_sha256=snapshot['carrier_sha256'])
    checkpoint_raw=canonical(checkpoint,4096);checkpoint_sha=hashlib.sha256(checkpoint_raw).hexdigest()
    patch=retire_completed_cash_batch_v2(row,expected_revision=carrier['revision'],completion_checkpoint=checkpoint,
        bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
    writer=NodeWriter();completion_root=writer.encode(dict(schema=4,kind='actual_physical_price_completion_v4',
        publication_sha256=checkpoint['publication_sha256'],publication_root=data['summary']['publication_root'],
        totals_root=data['summary']['totals_root'],physical_trade_keys=physical_keys,
        checkpoint_sha256=checkpoint_sha))['ref']
    # Publication root/totals retain full OPEN/unresolved. This checkpoint does
    # not certify whole-PID allocation, native cash ownership or a clean day.
    _stage_actual_publication_nodes(conn,writer.nodes)
    sqlrow=(checkpoint['publication_sha256'],completion_root,checkpoint_sha,snapshot['carrier_sha256'],
        digest(patch[FIELD]),snapshot['claim_sha256'],metadata['claim_epoch'],metadata['current_head_epoch'],
        metadata['prefix_epoch'],metadata['publication_epoch'],metadata['schema_cookie'],checkpoint_raw)
    def read_retained_completion():
        size=conn.execute('SELECT typeof(checkpoint_body),length(checkpoint_body) FROM main.'+COMPLETIONS+
            ' WHERE publication_sha256=?',(checkpoint['publication_sha256'],)).fetchone()
        if size is None:return None
        if size[0]!='blob' or not 0<size[1]<=4096:
            raise ValueError('actual retained completion body is absent/oversized')
        retained=tuple(conn.execute('SELECT '+','.join(COMPLETION_COLUMNS)+' FROM main.'+COMPLETIONS+
            ' WHERE publication_sha256=?',(checkpoint['publication_sha256'],)).fetchone())
        # All economic/physical/checkpoint identity must be the same. The old
        # claim/epoch columns describe its original commit and remain untouched.
        if (retained[:5]!=sqlrow[:5] or retained[-1]!=checkpoint_raw
                or hashlib.sha256(retained[-1]).hexdigest()!=retained[2]):
            raise ValueError('actual retained completion has another physical/checkpoint identity')
        hash_text(retained[5])
        for value in retained[6:11]:_integer(value,0)
        return retained
    retained_completion=_read_transaction(conn,read_retained_completion)
    if retained_completion is not None:sqlrow=retained_completion
    from trading.native_training_qualification import _origin
    metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual financial metadata factory changed before final source binding')
    metadata_guard,metadata_proofs=metadata_factory()
    metadata_proofs=((metadata_factory,metadata_factory_proof),)+metadata_proofs
    metadata_guard()
    retirement_owner,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    if retirement_owner is not db._retire_failed_native_publication_connection_db or not retirement_proof.matches(retirement_owner):
        raise ValueError('actual original failed-transaction retirement owner changed')
    retirement_code=retirement_owner.__code__;retirement_globals=retirement_owner.__globals__;primary=None
    state_bindings=_bind_actual_allocation_state_guard();guards=dict(symbol=symbol)
    guard=state_bindings[2](host.state,symbol,expected_row=row);started=False
    try:
        owner,actual_row,revision=next(guard)
        _assert_actual_allocation_reservation(host,guards,state_bindings,owner,actual_row,revision)
        conn.execute('BEGIN IMMEDIATE');started=True
        if _financial_metadata_db(conn,data,symbol=symbol,consumer_id=None)!=metadata:
            raise ValueError('actual completion Claim/Head/Prefix changed before commit')
        existing=conn.execute('SELECT '+','.join(COMPLETION_COLUMNS[:-1])+' FROM main.'+COMPLETIONS+
            ' WHERE publication_sha256=?',(checkpoint['publication_sha256'],)).fetchone()
        if existing is None:
            conn.execute('INSERT INTO main.'+COMPLETIONS+'('+','.join(COMPLETION_COLUMNS)+') VALUES ('+
                ','.join('?' for name in COMPLETION_COLUMNS)+')',sqlrow)
        elif tuple(existing)!=sqlrow[:-1]:
            raise ValueError('actual immutable physical completion differs')
        _assert_actual_allocation_reservation(host,guards,state_bindings,owner,actual_row,revision)
        metadata_guard();conn.commit();started=False
    except BaseException as error:
        primary=error
        raise
    finally:
        cleanup_errors=[];rollback_failed=False;cleanup_confirmed=True;guard_closed=True
        if started:
            try:conn.rollback();started=False
            except BaseException as cleanup:
                rollback_failed=True;cleanup_confirmed=False;cleanup_errors.append(cleanup)
        if guard is not None:
            try:guard.close()
            except BaseException as cleanup:
                cleanup_confirmed=False;guard_closed=False;cleanup_errors.append(cleanup)
        if rollback_failed:
            try:
                if (retirement_owner is not db._retire_failed_native_publication_connection_db
                        or retirement_owner.__code__ is not retirement_code
                        or retirement_owner.__globals__ is not retirement_globals):
                    raise ValueError('actual failed-transaction retirement owner changed during cleanup')
                if retirement_owner(conn,primary if primary is not None else cleanup_errors[0]) is not True:
                    raise RuntimeError('actual failed SQLite handle remains retired until close succeeds')
                started=False;cleanup_confirmed=True
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        cleanup_confirmed=cleanup_confirmed and guard_closed
        if getattr(db._retired_conn_local,'conn',None) is not None:
            cleanup_confirmed=False
        if getattr(db._conn_local,'conn',None) is conn:
            try:
                if conn.in_transaction:cleanup_confirmed=False
            except BaseException:cleanup_confirmed=False
        if not cleanup_confirmed:
            cleanup_errors.append(RuntimeError('Native publication cleanup remains unconfirmed; source POST skipped'))
        for source_function,source_proof in (metadata_proofs+((retirement_owner,retirement_proof),) if cleanup_confirmed else ()):
            try:
                if not source_proof.matches(source_function):
                    raise ValueError('actual financial metadata source changed after reservation cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_errors:
            failure=primary if primary is not None else cleanup_errors[0]
            for cleanup in cleanup_errors:
                if cleanup is not failure:_add_native_cleanup_note(failure,'Native publication cleanup failure: '+type(cleanup).__name__)
            if primary is None:raise failure
    if getattr(_LIFECYCLE_LOCAL,'completion',None) is not None:
        raise ValueError('actual native retirement controller cannot nest')
    context=dict(thread=threading.current_thread(),connection=conn,host=host,symbol=symbol,scope=scope,row=row,
        data=data,metadata=metadata,metadata_guard=metadata_guard,checkpoint=checkpoint,checkpoint_raw=checkpoint_raw,sqlrow=sqlrow,patch=patch)
    _LIFECYCLE_LOCAL.completion=context
    try:
        changed=host.state.retire_futrend_completed_cash_batch(symbol,expected_row=row,
            expected_carrier_revision=carrier['revision'],runtime_scope=scope)
    finally:
        if getattr(_LIFECYCLE_LOCAL,'completion',None) is context:del _LIFECYCLE_LOCAL.completion
    if not controller_proof.matches(controller):raise ValueError('actual completion controller changed')
    return dict(status='native_publication_retirement_mirror_confirmed' if changed is True
        else 'native_publication_retirement_pending',publication_sha256=checkpoint['publication_sha256'])


def read_native_completed_batch_db(*,runtime_scope,symbol,expected_row,expected_claim_extra):
    """Use actual controller PRE: final State reader performs only scalar CAS."""
    from core import database as db
    from bot_utils.trade_state import TradeState
    caller=sys._getframe(1);wrapper=db.read_futrend_completed_batch_db
    context=getattr(_LIFECYCLE_LOCAL,'completion',None)
    if (caller.f_code is not wrapper.__code__ or caller.f_globals is not vars(db)
            or type(context) is not dict or context['thread'] is not threading.current_thread()
            or context['scope']!=runtime_scope or context['symbol']!=symbol or context['row']!=expected_row
            or not context['host'].state._registry_lock._is_owned()):
        raise ValueError('actual original prepared publication retirement frame required')
    frame=caller.f_back;state_frame=None
    while frame is not None:
        if frame.f_code is TradeState.retire_futrend_completed_cash_batch.__code__ and frame.f_globals is TradeState.retire_futrend_completed_cash_batch.__globals__:
            state_frame=frame;break
        frame=frame.f_back
    if state_frame is None or state_frame.f_locals.get('self') is not context['host'].state:
        raise ValueError('actual original TradeState retirement caller required')
    conn=db.get_connection()
    if conn is not context['connection'] or conn.in_transaction:
        raise ValueError('actual idle retirement SQLite owner required')
    def read():
        context['metadata_guard']()
        existing=conn.execute('SELECT '+','.join(COMPLETION_COLUMNS[:-1])+' FROM main.'+COMPLETIONS+
            ' WHERE publication_sha256=?',(context['checkpoint']['publication_sha256'],)).fetchone()
        if (existing is None or tuple(existing)!=context['sqlrow'][:-1]
                or _financial_metadata_db(conn,context['data'],symbol=symbol,consumer_id=None)!=context['metadata']):
            raise ValueError('actual retained physical completion/Claim metadata changed')
        context['metadata_guard']()
        return deepcopy(context['checkpoint'])
    return _read_transaction(conn,read)


def _native_fence_core_data(reference):
    names=('schema','scope_sha256','entry_id','plan_sha256','publication_sha256','consumer_id','payload_sha256')
    return {name:reference[name] for name in names}


def _read_native_fence_reference_data_db(conn,fence_id):
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual retained native fence read transaction required')
    size=conn.execute('SELECT typeof(fence_key),length(fence_key),typeof(fence_body),length(fence_body) '
        'FROM main.'+FENCES+' WHERE fence_id=?',(_integer(fence_id,1),)).fetchone()
    if size is None or size[0]!='blob' or not 0<size[1]<=4096 or size[2]!='blob' or not 0<size[3]<=32768:
        raise ValueError('actual native fence absent/oversized')
    row=conn.execute('SELECT publication_sha256,consumer_id,wal_sha256,fence_key,fence_body FROM main.'+FENCES+
        ' WHERE fence_id=?',(fence_id,)).fetchone()
    core=_blob(row[3],4096);body=_blob(row[4],32768)
    if (set(core)!=set(('schema','scope_sha256','entry_id','plan_sha256','publication_sha256','consumer_id','payload_sha256'))
            or core['schema']!=2 or body.get('schema')!=4 or body.get('kind')!='actual_native_wal_absence_fence_v4'
            or core!=body.get('identity_core') or (core['publication_sha256'],core['consumer_id'],body.get('wal_sha256'))!=tuple(row[:3])):
        raise ValueError('actual retained native fence identity differs')
    data=_read_header_summary_db(conn,core['publication_sha256']);header=data['header']
    if (core['entry_id']!=header['entry_id'] or core['scope_sha256']!=header['scope_sha256']
            or core['plan_sha256']!=header['source_plan_sha256']):
        raise ValueError('actual native fence publication generation differs')
    scalar=conn.execute('SELECT scope_sha256,entry_id,source_plan_sha256,payload_sha256 FROM main.'+FENCES+
        ' WHERE fence_id=?',(fence_id,)).fetchone()
    if scalar is None or tuple(scalar)!=tuple(core[key] for key in ('scope_sha256','entry_id','plan_sha256','payload_sha256')):
        raise ValueError('actual native fence indexed identity differs from retained core')
    result=dict(core,fence_id=fence_id);result['fence_record_sha256']=digest(result)
    return result


def insert_native_cash_abort_fence_db(*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256,
        expected_wal_sha256):
    from core import database as db
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation
    from trading.futrend_cash_batch_plan import physical_set_sha256
    conn=db.get_connection();scope=runtime_scope;started=False;guard=None
    if conn.in_transaction:raise ValueError('actual native fence writer refuses borrowed transaction')
    host,snapshot,wrapper_binding,actor_binding=_held_financial_actor_data(scope,symbol,expected_row,expected_claim_extra,role='fence')
    context=_held_financial_preflight_data(conn,runtime_scope=scope,symbol=symbol,expected_row=expected_row,
        expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
        expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
        expected_events_sha256=expected_events_sha256,expected_wal_sha256=expected_wal_sha256,snapshot=snapshot)
    if context['retained'] is not None:raise ValueError('actual retained native price cannot be fenced absent')
    if context['fence'] is not None:return deepcopy(context['fence'])
    data=context['publication'];carrier=context['carrier'];ready=context['ready'];binding=context['binding']
    generation_changed=(carrier['physical_revision']!=data['header']['physical_revision']
        or physical_set_sha256(carrier)!=data['header']['physical_set_sha256'])
    revision_changed=(ready['prepared_revision']!=data['header']['base_carrier_revision']+2*len(context['metadata']['booked'])+1
        or carrier['revision']!=ready['prepared_revision'])
    allocation_changed=False
    try:_check_new_financial_slot_data(data,context['metadata'])
    except PublicationPending:allocation_changed=True
    if not generation_changed and not revision_changed and not allocation_changed:
        raise ValueError('actual current native write slot cannot be fenced for convenience')
    core=dict(schema=2,scope_sha256=binding['scope_sha256'],entry_id=binding['entry_id'],
        plan_sha256=data['header']['source_plan_sha256'],publication_sha256=binding['publication_sha256'],
        consumer_id=ready['consumer_id'],payload_sha256=ready['payload_sha256'])
    key_raw=canonical(core,4096)
    body=canonical(dict(schema=4,kind='actual_native_wal_absence_fence_v4',identity_core=core,
        wal_sha256=context['wal_sha256'],actual_claim_sha256=expected_claim_sha256,
        actual_carrier_sha256=expected_carrier_sha256,actual_bookings_sha256=expected_bookings_sha256,
        actual_events_sha256=expected_events_sha256,metadata=context['metadata']),32768)
    values=(binding['publication_sha256'],ready['consumer_id'],context['wal_sha256'],binding['scope_sha256'],
        binding['entry_id'],data['header']['source_plan_sha256'],ready['payload_sha256'],key_raw,body)
    from trading.native_training_qualification import _origin
    metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual financial metadata factory changed before final source binding')
    metadata_guard,metadata_proofs=metadata_factory()
    metadata_proofs=((metadata_factory,metadata_factory_proof),)+metadata_proofs
    metadata_guard()
    retirement_owner,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    if retirement_owner is not db._retire_failed_native_publication_connection_db or not retirement_proof.matches(retirement_owner):
        raise ValueError('actual original failed-transaction retirement owner changed')
    retirement_code=retirement_owner.__code__;retirement_globals=retirement_owner.__globals__;primary=None
    bindings=_bind_actual_allocation_state_guard();guards=dict(symbol=symbol)
    guard=bindings[2](host.state,symbol,expected_row=expected_row)
    try:
        owner,actual_row,revision=next(guard)
        _assert_actual_allocation_reservation(host,guards,bindings,owner,actual_row,revision)
        conn.execute('BEGIN IMMEDIATE');started=True
        _held_financial_final_cas_db(conn,context,symbol=symbol)
        if conn.execute('SELECT trade_id FROM main.'+TRADES+' WHERE entry_id=? AND consumer_id=?',
                (binding['entry_id'],ready['consumer_id'])).fetchone() is not None:
            raise ValueError('actual native price committed before absence fence')
        cursor=conn.execute('INSERT INTO main.'+FENCES+'(publication_sha256,consumer_id,wal_sha256,scope_sha256,entry_id,'
            'source_plan_sha256,payload_sha256,fence_key,fence_body) VALUES (?,?,?,?,?,?,?,?,?)',values)
        fence_id=cursor.lastrowid;cursor.close()
        if type(fence_id) is not int or fence_id<=0:raise ValueError('actual SQLite fence identity absent')
        stored=conn.execute('SELECT publication_sha256,consumer_id,wal_sha256,scope_sha256,entry_id,'
            'source_plan_sha256,payload_sha256,fence_key,fence_body FROM main.'+FENCES+
            ' WHERE fence_id=?',(fence_id,)).fetchone()
        if stored is None or tuple(stored)!=values:raise ValueError('actual native immutable fence readback differs')
        _assert_actual_allocation_reservation(host,guards,bindings,owner,actual_row,revision)
        metadata_guard();conn.commit();started=False
    except BaseException as error:
        primary=error
        raise
    finally:
        cleanup_errors=[];rollback_failed=False;cleanup_confirmed=True;guard_closed=True
        if started:
            try:conn.rollback();started=False
            except BaseException as cleanup:
                rollback_failed=True;cleanup_confirmed=False;cleanup_errors.append(cleanup)
        if guard is not None:
            try:guard.close()
            except BaseException as cleanup:
                cleanup_confirmed=False;guard_closed=False;cleanup_errors.append(cleanup)
        if rollback_failed:
            try:
                if (retirement_owner is not db._retire_failed_native_publication_connection_db
                        or retirement_owner.__code__ is not retirement_code
                        or retirement_owner.__globals__ is not retirement_globals):
                    raise ValueError('actual failed-transaction retirement owner changed during cleanup')
                if retirement_owner(conn,primary if primary is not None else cleanup_errors[0]) is not True:
                    raise RuntimeError('actual failed SQLite handle remains retired until close succeeds')
                started=False;cleanup_confirmed=True
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        cleanup_confirmed=cleanup_confirmed and guard_closed
        if getattr(db._retired_conn_local,'conn',None) is not None:
            cleanup_confirmed=False
        if getattr(db._conn_local,'conn',None) is conn:
            try:
                if conn.in_transaction:cleanup_confirmed=False
            except BaseException:cleanup_confirmed=False
        if not cleanup_confirmed:
            cleanup_errors.append(RuntimeError('Native publication cleanup remains unconfirmed; source POST skipped'))
        for source_function,source_proof in (metadata_proofs+((retirement_owner,retirement_proof),) if cleanup_confirmed else ()):
            try:
                if not source_proof.matches(source_function):
                    raise ValueError('actual financial metadata source changed after reservation cleanup')
            except BaseException as cleanup:cleanup_errors.append(cleanup)
        if cleanup_errors:
            failure=primary if primary is not None else cleanup_errors[0]
            for cleanup in cleanup_errors:
                if cleanup is not failure:_add_native_cleanup_note(failure,'Native publication cleanup failure: '+type(cleanup).__name__)
            if primary is None:raise failure
    for function,proof in (wrapper_binding,actor_binding):
        if not proof.matches(function):raise ValueError('actual original native fence actor changed')
    # This is a genuine later read of the actual assigned identity, not an ACK.
    return _read_transaction(conn,lambda:_read_native_fence_reference_data_db(conn,fence_id))


def _prepare_actual_native_marker_mirror_data(state,symbol,normalized,frame,function,proof):
    """Original registry PRE for persisted completion2/fence2, including retry."""
    from core import database as db
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
    from trading.native_training_qualification import _origin
    from trading.futures_physical_close_pending import FIELD,RETIRED_FIELD,ABORT_FIELD
    from trading.native_cash_price_evidence_v4 import retire_completed_cash_batch_v2,discard_uncommitted_cash_commit_v2
    scope=state._carrier_runtime_scope;carrier=normalized[FIELD]
    retired=normalized.get(RETIRED_FIELD);fence=normalized.get(ABORT_FIELD)
    if not any(type(value) is dict and value.get('schema')==2 for value in (retired,fence)):
        raise ValueError('actual native registry marker2 required')
    loader,loader_proof=_origin('core.logger','_read_logger_state_json');saved_state=loader(state._db_file)
    saved=saved_state.get(symbol) if type(saved_state) is dict else None
    if (not loader_proof.matches(loader) or type(saved) is not dict
            or canonical(saved.get(FIELD),131072)!=canonical(carrier,131072)
            or saved.get(RETIRED_FIELD)!=retired or saved.get(ABORT_FIELD)!=fence
            or saved.get('entry_id')!=normalized.get('entry_id')):
        raise ValueError('actual persisted native marker generation differs')
    conn=db.get_connection()
    metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual native metadata PRE factory changed')
    metadata_guard,metadata_proofs=metadata_factory()
    if not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual native metadata PRE factory changed during preparation')
    def read():
        verify_schema23(conn)
        claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        if len(claims)!=1:raise ValueError('actual native marker prior SQL Claim absent/conflicting')
        actual=db._validate_futrend_actual_cash_claim_raw_db(claims[0],runtime_scope=scope,symbol=symbol)
        transitions=[(kind,field,value) for kind,field,value in
            (('completion2',RETIRED_FIELD,retired),('fence2',ABORT_FIELD,fence))
            if type(value) is dict and value.get('schema')==2 and value!=actual['row'].get(field)]
        if not transitions:
            # A fresh read of an already mirrored marker is not a new WAL or
            # marker edge. Return no grant; the original Claim writer still
            # performs its own complete previous-row/transition CAS.
            if (actual['carrier']!=carrier or actual['row'].get(RETIRED_FIELD)!=retired
                    or actual['row'].get(ABORT_FIELD)!=fence
                    or actual['row'].get('entry_id')!=normalized.get('entry_id')
                    or actual['row'].get('entry_position_identity_v1')!=normalized.get('entry_position_identity_v1')):
                raise ValueError('actual retained marker/physical generation differs')
            return None
        if len(transitions)!=1:
            raise ValueError('actual native marker PRE requires exactly one new original marker edge')
        kind,field,reference=transitions[0]
        data=_read_header_summary_db(conn,reference['publication_sha256'])
        metadata=_financial_metadata_db(conn,data,symbol=symbol,
            consumer_id=None if kind=='completion2' else reference['consumer_id'])
        if kind=='completion2':
            size=conn.execute('SELECT typeof(checkpoint_body),length(checkpoint_body) FROM main.'+COMPLETIONS+
                ' WHERE publication_sha256=?',(reference['publication_sha256'],)).fetchone()
            if size is None or size[0]!='blob' or not 0<size[1]<=4096:
                raise ValueError('actual native completion marker is absent/oversized')
            stored=conn.execute('SELECT '+','.join(COMPLETION_COLUMNS)+' FROM main.'+COMPLETIONS+
                ' WHERE publication_sha256=?',(reference['publication_sha256'],)).fetchone()
            if stored[-1]!=canonical(reference,4096) or stored[2]!=digest(reference):
                raise ValueError('actual persisted completion marker differs from immutable SQL')
            record_pin=tuple(stored[:-1])
        else:
            actual_ref=_read_native_fence_reference_data_db(conn,reference['fence_id'])
            if actual_ref!=reference:raise ValueError('actual persisted fence marker differs from immutable SQL')
            record_pin=tuple(conn.execute('SELECT fence_id,publication_sha256,consumer_id,wal_sha256 FROM main.'+FENCES+
                ' WHERE fence_id=?',(reference['fence_id'],)).fetchone())
        return actual,data,metadata,record_pin,kind,field,reference
    result=_read_transaction(conn,read)
    if result is None:
        for source_function,source_proof in metadata_proofs:
            if not source_proof.matches(source_function):
                raise ValueError('actual retained marker source changed after no-edge read')
        if not proof.matches(function):raise ValueError('actual registry marker PRE source changed')
        return None
    actual,data,metadata,record_pin,kind,field,reference=result
    previous=actual['row'];prior=actual['carrier']
    if kind=='completion2':
        patch=retire_completed_cash_batch_v2(previous,expected_revision=prior['revision'],completion_checkpoint=reference,
            bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
        if record_pin[3]!=digest(prior) or record_pin[4]!=digest(patch[FIELD]):
            raise ValueError('actual completion immutable physical pre/postimage differs')
    else:
        patch=discard_uncommitted_cash_commit_v2(previous,expected_revision=prior['revision'],abort_fence_record_key=reference,
            bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
        if prior['batch'] is None or digest(prior['batch']['commit_ready'])!=record_pin[3]:
            raise ValueError('actual absent-WAL fence differs from original prior held intent')
        if conn.in_transaction:raise ValueError('actual marker PRE leaked read transaction')
        absent=_read_transaction(conn,lambda:conn.execute('SELECT trade_id FROM main.'+TRADES+' WHERE entry_id=? AND consumer_id=?',
            (reference['entry_id'],reference['consumer_id'])).fetchone())
        if absent is not None:raise ValueError('actual fenced native consumer already has a committed trade')
    if any(normalized.get(key)!=value for key,value in patch.items()):
        raise ValueError('actual persisted marker is not the original pure physical postimage')
    # Reproduce the exact incoming Claim projection from actual registry operands,
    # then retain it for identity-free equality in the original Claim writer.
    buy=normalized.get('buy_price') if normalized.get('buy_price') is not None else normalized.get('buy')
    incoming={key:deepcopy(normalized[key]) for key in _CLAIM_EXTRA_FIELDS if key in normalized}
    incoming.update(buy=float(buy),buy_price=float(buy),buy_time=normalized.get('buy_time') or '',
        amount=float(normalized['amount']),invested_usdt=float(normalized['invested_usdt']),
        leverage=float(normalized['leverage']),position_type=normalized['position_type'])
    excluded=set(patch)|{'highest','last_price'}
    if canonical({key:value for key,value in incoming.items() if key not in excluded},131072)!=canonical(
            {key:value for key,value in previous.items() if key not in excluded},131072):
        raise ValueError('actual native marker mirror changed another original Claim operand')
    if not proof.matches(function):raise ValueError('actual registry marker PRE source changed')
    prepared=_NativeClaimWalMirror();prepared.state=state;prepared.symbol=symbol;prepared.scope=deepcopy(scope)
    prepared.connection=conn;prepared.thread=threading.current_thread();prepared.frame=frame
    prepared.function=function;prepared.code=function.__code__;prepared.namespace=function.__globals__
    prepared.normalized=normalized;prepared.carrier=deepcopy(carrier);prepared.identity=deepcopy(normalized.get('entry_position_identity_v1'))
    prepared.entry_id=normalized.get('entry_id');prepared.scalars=()
    prepared.previous_carrier=deepcopy(prior);prepared.previous_identity=deepcopy(previous.get('entry_position_identity_v1'))
    prepared.data=data;prepared.metadata=metadata;prepared.intent=None;prepared.wal_sha256=None;prepared.closed=False
    prepared.kind=kind;prepared.record_pin=record_pin;prepared.incoming_row=incoming;prepared.previous_row=deepcopy(previous)
    prepared.metadata_guard=metadata_guard;prepared.metadata_proofs=metadata_proofs
    return prepared


def is_native_marker_mirror_db(conn,previous,incoming,*,runtime_scope,symbol,kind):
    """Actual Claim-TX transition consumes only its live original registry PRE."""
    from core import database as db
    from bot_utils.trade_state import TradeState
    caller=sys._getframe(1)
    owner=db._is_futrend_completed_batch_mirror_db if kind=='completion2' else db._is_futrend_fenced_reset_mirror_db
    if (kind not in ('completion2','fence2') or caller.f_code is not owner.__code__
            or caller.f_globals is not vars(db) or caller.f_locals.get('conn') is not conn
            or not conn.in_transaction):raise ValueError('actual original marker Claim-TX owner required')
    frame=caller.f_back;registry=None
    while frame is not None:
        if frame.f_code is TradeState._registry_upsert.__code__ and frame.f_globals is TradeState._registry_upsert.__globals__:
            registry=frame;break
        frame=frame.f_back
    prepared=None if registry is None else registry.f_locals.get('native_wal_mirror')
    if (type(prepared) is not _NativeClaimWalMirror or prepared.closed or prepared.kind!=kind
            or prepared.connection is not conn or prepared.thread is not threading.current_thread()
            or prepared.frame is not registry or registry.f_locals.get('self') is not prepared.state
            or registry.f_locals.get('normalized') is not prepared.normalized
            or prepared.function is not TradeState._registry_upsert or prepared.function.__code__ is not prepared.code
            or prepared.function.__globals__ is not prepared.namespace or prepared.symbol!=symbol or prepared.scope!=runtime_scope
            or previous!=prepared.previous_row or incoming!=prepared.incoming_row):
        raise PublicationPending('actual native marker transition lacks its exact persisted registry PRE')
    prepared.metadata_guard()
    if kind=='completion2':
        record=conn.execute('SELECT '+','.join(COMPLETION_COLUMNS[:-1])+' FROM main.'+COMPLETIONS+
            ' WHERE publication_sha256=?',(prepared.record_pin[0],)).fetchone();consumer=None
    else:
        record=conn.execute('SELECT fence_id,publication_sha256,consumer_id,wal_sha256 FROM main.'+FENCES+
            ' WHERE fence_id=?',(prepared.record_pin[0],)).fetchone();consumer=prepared.record_pin[2]
        if conn.execute('SELECT trade_id FROM main.'+TRADES+' WHERE entry_id=? AND consumer_id=?',
                (prepared.entry_id,consumer)).fetchone() is not None:
            raise ValueError('actual native fenced consumer became committed')
    if (record is None or tuple(record)!=prepared.record_pin
            or _financial_metadata_db(conn,prepared.data,symbol=symbol,consumer_id=consumer)!=prepared.metadata
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual native marker/Claim/ledger metadata CAS changed')
    prepared.metadata_guard()
    return True


def _prepare_financial_metadata_source_guard_data():
    """Original finite metadata graph: full source PRE, identity-only final."""
    from trading.native_training_qualification import _origin
    own=('_financial_metadata_db','_current_metadata_db','_read_claim_epoch_db','_integer','_validate_constants',
        '_held_financial_final_cas_db','_same_recovery_small_value','_publication_fast_data_db','_read_transaction',
        '_verify_temporary_sql_profile_db','_native_source_post_cleanup_clear','_add_native_cleanup_note',
        '_assert_native_owned_restore_sources_data','_read_certified_totals_pins_db','_certified_totals_db',
        '_prepare_certified_totals_db','_read_retained_trade_data_db','read_retained_native_price_binding_db',
        '_publication_totals_abi_data','_validate_publication_totals_data')
    specs=tuple((__name__,name) for name in own)+(
        ('core.futrend_allocation_native_batches_v2','_read_native_head_epoch_db'),
        ('core.futrend_allocation_native_batches_v2','_validate_native_batch_constants'),
        ('core.futrend_allocation_prefix_epoch_v1','_read_actual_prefix_epoch_db'),
        ('core.futrend_allocation_prefix_epoch_v1','_validate_prefix_subject'),
        ('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init'))
    preparer,preparer_proof=_origin(__name__,'_prepare_recovery_function_identity_data')
    if preparer is not _prepare_recovery_function_identity_data or not preparer_proof.matches(preparer):
        raise ValueError('actual original metadata identity preparer changed')
    proofs=[(preparer,preparer_proof)];identities=[]
    for module,name in specs:
        function,proof=_origin(module,name)
        identities.append(preparer(function));proofs.append((function,proof))
    identities=tuple(identities);proofs=tuple(proofs)
    for function,proof in proofs:
        if not proof.matches(function):raise ValueError('actual original financial metadata source changed in PRE')
    from core import database as db
    connection=db.get_connection()
    temporary_cookie=_verify_temporary_sql_profile_db(connection)
    def check():
        for pin in identities:
            function,code,namespace,defaults,keywords,closure,positional,keyword,cells,module,name=pin
            if (sys.modules.get(function.__module__) is not module or vars(module).get(name) is not function
                    or function.__code__ is not code or function.__globals__ is not namespace
                    or function.__defaults__ is not defaults or function.__kwdefaults__ is not keywords
                    or function.__closure__ is not closure):
                raise ValueError('actual original financial metadata callable changed')
        for pin in identities:
            function,code,namespace,defaults,keywords,closure,positional,keyword,cells,module,name=pin
            if defaults is not None and (len(defaults)!=len(positional)
                    or any(not _same_recovery_small_value(value,saved) for value,saved in zip(defaults,positional))):
                raise ValueError('actual financial metadata positional default changed')
            if keywords is not None and (len(keywords)!=len(keyword)
                    or any(key not in keywords or not _same_recovery_small_value(keywords[key],saved) for key,saved in keyword)):
                raise ValueError('actual financial metadata keyword keyset/value changed')
            if closure is not None and (len(closure)!=len(cells)
                    or any(cell is not original or not _same_recovery_small_value(cell.cell_contents,saved)
                        for cell,(original,saved) in zip(closure,cells))):
                raise ValueError('actual financial metadata closure changed')
        _validate_constants()
        if connection.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie:
            raise ValueError('actual temporary schema changed after financial source PRE')
    check()
    return check,proofs


def verify_native_cash_abort_reference_db(conn,reference,*,runtime_scope,entry_id):
    """Original Claim path: fixed genuine SQL identity, no body/hash decoding."""
    from core import database as db
    frame=sys._getframe(1);owner=db._verify_futrend_cash_abort_fence_reference_db
    fields=('schema','scope_sha256','entry_id','plan_sha256','publication_sha256','consumer_id',
        'payload_sha256','fence_id','fence_record_sha256')
    if (frame.f_code is not owner.__code__ or frame.f_globals is not vars(db)
            or frame.f_locals.get('conn') is not conn or type(reference) is not dict
            or set(reference)!=set(fields) or reference.get('schema')!=2 or reference.get('entry_id')!=entry_id
            or type(conn) is not sqlite3.Connection or not conn.in_transaction):
        raise ValueError('actual original native fence identity owner required')
    row=conn.execute('SELECT f.fence_id,f.scope_sha256,f.entry_id,f.source_plan_sha256,f.publication_sha256,'
        'f.consumer_id,f.payload_sha256,h.scope_sha256,h.entry_id,h.source_plan_sha256,h.account_scope FROM main.'+FENCES+' f JOIN main.'+PUBLICATIONS+
        ' h ON h.publication_sha256=f.publication_sha256 WHERE f.fence_id=?',(reference['fence_id'],)).fetchone()
    if (row is None or tuple(row[:7])!=tuple(reference[key] for key in
            ('fence_id','scope_sha256','entry_id','plan_sha256','publication_sha256','consumer_id','payload_sha256'))
            or tuple(row[7:10])!=tuple(reference[key] for key in ('scope_sha256','entry_id','plan_sha256'))
            or type(runtime_scope) is not dict or set(runtime_scope)!={'bot','mode','venue','account_scope'}
            or tuple(runtime_scope.get(key) for key in ('bot','mode','venue','account_scope'))!=('FUTREND','LIVE','mexc',row[10])):
        raise ValueError('actual retained native fence/Publication identity differs')
    return deepcopy(reference)


def prepare_native_fence_state_read(host,symbol,row,runtime_scope,carrier,reference):
    """Actual original recovery prepares full fence/Claim before State locks."""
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
        raise ValueError('native fence PRE requires the original unlocked State Lock')
    from core import database as db
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS,TradeState
    from trading.native_training_qualification import _origin
    from trading.native_cash_price_evidence_v4 import discard_uncommitted_cash_commit_v2
    native_constructor, native_constructor_proof = _origin('bot_utils.trade_state', 'TradeState.__init__')
    if (native_state_class.__init__ is not native_constructor
            or native_constructor.__globals__ is not vars(native_state_module)
            or not native_constructor_proof.matches(native_constructor)):
        raise ValueError('native fence original State constructor changed')
    owner,proof=_origin('trading.futrend_cash_commit_recovery','_reset_fenced_wal');frame=sys._getframe(1)
    if (frame.f_code is not owner.__code__ or frame.f_globals is not owner.__globals__
            or frame.f_locals.get('host') is not host or frame.f_locals.get('row') is not row
            or frame.f_locals.get('carrier') is not carrier or frame.f_locals.get('fence') is not reference
            or frame.f_locals.get('scope') is not runtime_scope or frame.f_locals.get('symbol')!=symbol
            or type(host.state) is not TradeState):
        raise ValueError('actual original native fence reset PRE frame required')
    from trading.futrend_cash_commit_recovery import _require_worker_context
    _require_worker_context(host,runtime_scope)
    if getattr(_LIFECYCLE_LOCAL,'fence',None) is not None:raise ValueError('actual native fence reset cannot nest')
    conn=db.get_connection();extra={key:row[key] for key in _CLAIM_EXTRA_FIELDS if key in row}
    metadata_factory,factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not factory_proof.matches(metadata_factory):
        raise ValueError('actual native reset metadata factory changed')
    metadata_guard,metadata_proofs=metadata_factory()
    state_owner,state_proof=_origin('bot_utils.trade_state','TradeState.discard_futrend_cash_commit')
    def read():
        verify_schema23(conn)
        claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        actual_ref=_read_native_fence_reference_data_db(conn,reference['fence_id'])
        data=_read_header_summary_db(conn,actual_ref['publication_sha256'])
        metadata=_financial_metadata_db(conn,data,symbol=symbol,consumer_id=actual_ref['consumer_id'])
        pin=conn.execute('SELECT fence_id,publication_sha256,consumer_id,wal_sha256 FROM main.'+FENCES+
            ' WHERE fence_id=?',(reference['fence_id'],)).fetchone()
        absent=conn.execute('SELECT trade_id FROM main.'+TRADES+' WHERE entry_id=? AND consumer_id=?',
            (reference['entry_id'],reference['consumer_id'])).fetchone()
        return claims,actual_ref,data,metadata,tuple(pin),absent
    claims,actual_ref,data,metadata,pin,absent=_read_transaction(conn,read)
    if len(claims)!=1 or absent is not None:raise ValueError('actual native reset Claim/absence changed')
    actual=db._validate_futrend_actual_cash_claim_raw_db(claims[0],runtime_scope=runtime_scope,symbol=symbol,
        expected_row=row,expected_claim_extra=extra)
    if (actual_ref!=reference or actual['carrier']!=carrier or carrier['batch'] is None
            or digest(carrier['batch']['commit_ready'])!=pin[3]):
        raise ValueError('actual immutable native fence does not match held original SQL WAL')
    patch=discard_uncommitted_cash_commit_v2(row,expected_revision=carrier['revision'],abort_fence_record_key=reference,
        bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=runtime_scope)
    if not proof.matches(owner) or not state_proof.matches(state_owner):
        raise ValueError('actual native reset State/recovery source changed before preparation')
    prepared=dict(thread=threading.current_thread(),host=host,symbol=symbol,row=row,scope=runtime_scope,
        connection=conn,reference=deepcopy(reference),pin=pin,data=data,metadata=metadata,metadata_guard=metadata_guard,
        proofs=((owner,proof),(state_owner,state_proof),(metadata_factory,factory_proof))+metadata_proofs,
        state_owner=state_owner,state_code=state_owner.__code__,state_globals=state_owner.__globals__,patch=patch,closed=False)
    _LIFECYCLE_LOCAL.fence=prepared
    return prepared


def close_native_fence_state_read(prepared):
    if (type(prepared) is not dict or prepared.get('thread') is not threading.current_thread()
            or getattr(_LIFECYCLE_LOCAL,'fence',None) is not prepared):
        raise ValueError('actual native fence reset PRE owner required')
    proofs=prepared['proofs'];connection=prepared['connection'];del _LIFECYCLE_LOCAL.fence;prepared.clear()
    if not _native_source_post_cleanup_clear(connection):
        raise RuntimeError('Native fence cleanup unconfirmed; source POST skipped')
    for function,proof in proofs:
        if not proof.matches(function):raise ValueError('actual native fence reset source changed after State transition')


def read_native_cash_abort_fence_db(reference,*,runtime_scope,symbol,expected_row,expected_claim_extra):
    """Original State reader consumes the actual earlier PRE via scalar seeks."""
    from core import database as db
    from bot_utils.trade_state import TradeState
    caller=sys._getframe(1);owner=db.read_futrend_cash_abort_fence_db
    prepared=getattr(_LIFECYCLE_LOCAL,'fence',None)
    if (caller.f_code is not owner.__code__ or caller.f_globals is not vars(db)
            or type(prepared) is not dict or prepared.get('closed') is not False
            or prepared['thread'] is not threading.current_thread() or prepared['symbol']!=symbol
            or prepared['scope']!=runtime_scope or prepared['row']!=expected_row or prepared['reference']!=reference
            or not prepared['host'].state._registry_lock._is_owned()
            or TradeState.discard_futrend_cash_commit is not prepared['state_owner']
            or prepared['state_owner'].__code__ is not prepared['state_code']
            or prepared['state_owner'].__globals__ is not prepared['state_globals']):
        raise ValueError('actual original prepared native fence State reader required')
    frame=caller.f_back;found=False
    while frame is not None:
        if frame.f_code is prepared['state_code'] and frame.f_globals is prepared['state_globals'] and frame.f_locals.get('self') is prepared['host'].state:
            found=True;break
        frame=frame.f_back
    if not found:raise ValueError('actual native fence State reset frame absent')
    conn=db.get_connection()
    if conn is not prepared['connection'] or conn.in_transaction:
        raise ValueError('actual idle native fence reset read owner required')
    def read():
        prepared['metadata_guard']()
        pin=conn.execute('SELECT fence_id,publication_sha256,consumer_id,wal_sha256 FROM main.'+FENCES+
            ' WHERE fence_id=?',(reference['fence_id'],)).fetchone()
        absent=conn.execute('SELECT trade_id FROM main.'+TRADES+' WHERE entry_id=? AND consumer_id=?',
            (reference['entry_id'],reference['consumer_id'])).fetchone()
        if (pin is None or tuple(pin)!=prepared['pin'] or absent is not None
                or _financial_metadata_db(conn,prepared['data'],symbol=symbol,consumer_id=reference['consumer_id'])!=prepared['metadata']):
            raise ValueError('actual original fence/Claim/ledger changed before State reset')
        prepared['metadata_guard']()
        return deepcopy(prepared['reference'])
    return _read_transaction(conn,read)



def prepare_native_owned_claim_restore(state,symbol,incoming,expected_claim,runtime_scope):
    """Native held-WAL PRE in the genuine restore frame, before reservation."""
    from core import database as db
    from trading import futrend_cash_state_lifecycle as lifecycle
    from trading.futures_physical_close_pending import FIELD
    # Dispatch is DATA only. Actual SQL Claim, intent and producer are checked
    # below; legacy/economic restoration does not acquire a schema23 dependency.
    subject=incoming if type(incoming) is dict else None
    if type(expected_claim) is dict:
        extra=expected_claim.get('extra_json')
        if type(extra) is str:
            if len(extra)>131072 or len(extra.encode('utf8'))>131072:
                raise ValueError('bounded original owned Claim metadata required')
            extra=db._strict_claim_extra_object(extra)
        if type(extra) is dict:subject=extra
    carrier=None if subject is None else subject.get(FIELD)
    batch=carrier.get('batch') if type(carrier) is dict else None
    ready=batch.get('commit_ready') if type(batch) is dict else None
    if not (type(batch) is dict and batch.get('schema')==2 and type(ready) is dict and ready.get('schema')==2):
        return None
    native_state = state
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
        raise PublicationPending('native owned restore PRE requires the original unlocked State Lock')
    from core.symbol_locks import is_symbol_lock_active
    existing_connection=getattr(db._conn_local,'conn',None)
    if (existing_connection is not None and (type(existing_connection) is not sqlite3.Connection or existing_connection.in_transaction)
            or is_symbol_lock_active(symbol) is not False
            or symbol in state._fenced_cash_reset_inflight):
        raise PublicationPending('native owned restoration PRE requires no State/Close/Writer lock or reservation')
    from trading.native_training_qualification import _origin
    from trading.native_cash_price_evidence_v4 import validate_ready_v2,validate_operand_data
    from trading.futrend_cash_trade_operands import build_futrend_fragment_trade_arguments
    from bot_utils.trade_state import TradeState
    native_constructor, native_constructor_proof = _origin('bot_utils.trade_state', 'TradeState.__init__')
    if (native_state_class.__init__ is not native_constructor
            or native_constructor.__globals__ is not vars(native_state_module)
            or not native_constructor_proof.matches(native_constructor)):
        raise ValueError('native owned restore original State constructor changed')
    frame=sys._getframe(1);owner,owner_proof=_origin('trading.futrend_cash_state_lifecycle','restore')
    if (type(state) is not TradeState or frame.f_code is not owner.__code__ or frame.f_globals is not owner.__globals__
            or frame.f_locals.get('state') is not state or frame.f_locals.get('sym')!=symbol
            or frame.f_locals.get('incoming') is not incoming or frame.f_locals.get('expected_claim') is not expected_claim
            or state._carrier_runtime_scope!=runtime_scope or state._bot_name!='FUTREND'
            or state._carrier_context_mode_is_sim is not False):
        raise ValueError('actual original native owned restoration PRE frame required')
    if getattr(_LIFECYCLE_LOCAL,'restore',None) is not None:
        raise ValueError('actual native owned restoration PRE cannot nest')
    specs=(('core.futrend_cash_orphan_sql','read_futrend_owned_claim_restore_db'),
        ('core.futrend_cash_orphan_sql','_assert_restore_candidate'),
        ('core.futrend_cash_orphan_sql','_read_economic_restore_context_db'),
        ('trading.futrend_cash_state_lifecycle','_publish_reserved'),
        (__name__,'read_prepared_native_owned_claim_restore_db'),
        (__name__,'assert_native_owned_restore_claim_cas_db'),
        ('core.database','_read_futrend_actual_cash_claim_db'),
        ('core.database','validate_futrend_normalized_trade_payload'),
        ('core.database','normalize_futrend_trade_arguments'),
        ('trading.futrend_cash_trade_operands','build_futrend_fragment_trade_arguments'),
        ('trading.native_cash_price_evidence_v4','validate_ready_v2'),
        ('trading.native_cash_price_evidence_v4','validate_operand_data'),
        (__name__,'verify_schema23'),(__name__,'_read_header_summary_db'),(__name__,'_certified_totals_db'),
        (__name__,'read_retained_native_owned_wal_db'))
    source_bindings=tuple((module,name,*_origin(module,name)) for module,name in specs)
    metadata_factory,metadata_factory_proof=_origin(__name__,'_prepare_financial_metadata_source_guard_data')
    if metadata_factory is not _prepare_financial_metadata_source_guard_data or not metadata_factory_proof.matches(metadata_factory):
        raise ValueError('actual native restore metadata factory changed')
    metadata_guard,metadata_proofs=metadata_factory()
    metadata_proofs=((metadata_factory,metadata_factory_proof),)+metadata_proofs
    conn=db.get_connection();key=batch['durable_ref']['publication_sha256']
    ready_raw=canonical(ready,16384);wal_sha=hashlib.sha256(ready_raw).hexdigest()
    publication_prepared=_prepare_certified_totals_db(conn,key)
    def read():
        verify_schema23(conn)
        actual=db._read_futrend_actual_cash_claim_db(conn,runtime_scope=runtime_scope,symbol=symbol)
        from core import futrend_cash_orphan_sql as orphan
        if incoming is not None:orphan._assert_restore_candidate(actual,incoming)
        if expected_claim is not None:
            if type(expected_claim) is not dict or set(expected_claim)!=set(actual['claim']):
                raise ValueError('actual complete expected native restore Claim shape differs')
            expected=deepcopy(expected_claim)
            if type(expected['extra_json']) is str:expected['extra_json']=db._strict_claim_extra_object(expected['extra_json'])
            if canonical(expected,131072)!=canonical(actual['claim'],131072):
                raise ValueError('actual complete native restore Claim preimage differs')
        actual['restore_kind']='held_cash_wal'
        actual['economic_restore']=orphan._read_economic_restore_context_db(conn,actual,runtime_scope=runtime_scope,symbol=symbol)
        data=publication_prepared.data;totals=_certified_totals_db(conn,data,prepared=publication_prepared)
        size=conn.execute('SELECT typeof(ready_body),length(ready_body) FROM main.'+WALS+' WHERE wal_sha256=?',(wal_sha,)).fetchone()
        if size is None or size[0]!='blob' or not 0<size[1]<=16384:
            raise ValueError('actual original owned WAL publication intent absent/oversized')
        intent=tuple(conn.execute('SELECT '+','.join(WAL_COLUMNS)+' FROM main.'+WALS+' WHERE wal_sha256=?',(wal_sha,)).fetchone())
        metadata=_financial_metadata_db(conn,data,symbol=symbol,consumer_id=ready['consumer_id'])
        return actual,data,totals,intent,metadata
    actual,data,totals,intent,metadata=_read_transaction(conn,read)
    if (actual['carrier']!=carrier or canonical(dict(batch,commit_ready=None),8192)!=data['summary_row'][3]
            or intent[:5]!=(wal_sha,key,ready['consumer_id'],ready['prepared_revision'],ready['payload_sha256'])
            or intent[7:9]!=(ready['bookings_sha256'],ready['events_sha256']) or intent[14]!=ready_raw
            or data['header']['scope']!=runtime_scope or data['header']['entry_id']!=carrier['entry_id']):
        raise ValueError('actual restored native Claim/Publication/WAL binding differs')
    validate_ready_v2(ready,batch,carrier,actual['row'])
    payload=db.validate_futrend_normalized_trade_payload(ready['payload'])
    allocation=totals['consumers'].get(ready['consumer_id'])
    if allocation is None or allocation['unknown_event_count']!=0 or allocation['exact_cost']!=ready['allocation_exact']:
        raise ValueError('actual owned WAL full original R1 allocation differs')
    operand=validate_operand_data(ready,known_cost_decimal=ready['known_cost_decimal'])
    for producer_row in (actual['row'],data['header']['producer_row']):
        original=build_futrend_fragment_trade_arguments(producer_row,consumer_id=ready['consumer_id'],
            funding_cost_decimal=_actual_B_decimal_data(operand),bot_name='FUTREND',mode_is_sim=False,
            symbol=symbol,runtime_scope=runtime_scope)
        normalized=db.normalize_futrend_trade_arguments(original)
        if canonical(normalized)!=canonical({name:payload[name] for name in normalized}):
            raise ValueError('actual restored native WAL original 36 producer operands differ')
    for module,name,function,proof in source_bindings:
        if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual owned native restoration source changed during PRE')
    if not owner_proof.matches(owner):raise ValueError('actual original restoration owner changed during PRE')
    prepared=dict(thread=threading.current_thread(),connection=conn,state=state,symbol=symbol,scope=deepcopy(runtime_scope),
        frame=frame,owner=owner,owner_code=owner.__code__,owner_globals=owner.__globals__,actual=actual,
        data=data,intent=intent,metadata=metadata,metadata_guard=metadata_guard,wal_sha256=wal_sha,
        source_bindings=source_bindings,proofs=((owner,owner_proof),)+metadata_proofs,
        identities=tuple(_prepare_recovery_function_identity_data(function) for module,name,function,proof in source_bindings))
    prepared['incoming']=incoming;prepared['expected_claim']=expected_claim
    prepared['restore_marker']=dict(schema=2,restore_kind='held_cash_wal',scope_sha256=digest(runtime_scope),
        entry_id=actual['row']['entry_id'],symbol=symbol,claim_sha256=actual['claim_sha256'],row_sha256=digest(actual['row']))
    _LIFECYCLE_LOCAL.restore=prepared
    return prepared


def read_retained_native_owned_wal_db(conn,actual,*,runtime_scope,symbol):
    """Consume live original restore PRE in the actual Claim read snapshot."""
    from core import futrend_cash_orphan_sql as orphan
    from trading import futrend_cash_state_lifecycle as lifecycle
    frame=sys._getframe(1);prepared=getattr(_LIFECYCLE_LOCAL,'restore',None)
    if (type(prepared) is not dict or prepared['thread'] is not threading.current_thread()
            or prepared['connection'] is not conn or not conn.in_transaction
            or frame.f_code is not orphan.read_futrend_owned_claim_restore_db.__code__ or frame.f_globals is not vars(orphan)
            or frame.f_locals.get('conn') is not conn or frame.f_locals.get('actual') is not actual
            or prepared['scope']!=runtime_scope or prepared['symbol']!=symbol
            or lifecycle.restore is not prepared['owner'] or lifecycle.restore.__code__ is not prepared['owner_code']
            or lifecycle.restore.__globals__ is not prepared['owner_globals']
            or not prepared['state']._registry_lock._is_owned()
            or symbol not in prepared['state']._fenced_cash_reset_inflight):
        raise ValueError('actual prepared original native owned Claim read required')
    cursor=frame.f_back
    while cursor is not None and cursor is not prepared['frame']:cursor=cursor.f_back
    if cursor is None:raise ValueError('actual native owned restore PRE frame is no longer active')
    # Loaded functions were verified before reservation. Inside it, only exact
    # callable identities and the already normalized original Claim are read.
    prepared['metadata_guard']()
    _assert_native_owned_restore_sources_data(prepared)
    prepared['metadata_guard']()
    if actual['claim_sha256']!=prepared['actual']['claim_sha256'] or actual['carrier']!=prepared['actual']['carrier']:
        raise ValueError('actual native owned SQL Claim changed after PRE')
    intent=conn.execute('SELECT '+','.join(WAL_COLUMNS[:-1])+' FROM main.'+WALS+' WHERE wal_sha256=?',(prepared['wal_sha256'],)).fetchone()
    metadata=_financial_metadata_db(conn,prepared['data'],symbol=symbol,
        consumer_id=prepared['actual']['carrier']['batch']['commit_ready']['consumer_id'])
    if intent is None or tuple(intent)!=prepared['intent'][:-1] or metadata!=prepared['metadata']:
        raise ValueError('actual retained native owned intent/publication metadata changed')
    prepared['metadata_guard']()
    return deepcopy(prepared['data']['descriptor'])


def close_native_owned_claim_restore(prepared):
    if (type(prepared) is not dict or prepared.get('thread') is not threading.current_thread()
            or getattr(_LIFECYCLE_LOCAL,'restore',None) is not prepared):
        raise ValueError('actual original native owned restoration PRE owner required')
    proofs=prepared['proofs']+tuple((function,proof) for module,name,function,proof in prepared['source_bindings'])
    connection=prepared['connection'];del _LIFECYCLE_LOCAL.restore;prepared.clear()
    if not _native_source_post_cleanup_clear(connection):
        raise RuntimeError('Native restore cleanup unconfirmed; source POST skipped')
    failures=[]
    for function,proof in proofs:
        try:
            if not proof.matches(function):raise ValueError('actual native owned restoration source changed after publication')
        except BaseException as error:failures.append(error)
    if failures:
        for error in failures[1:]:_add_native_cleanup_note(failures[0],'Native restore POST failure: '+type(error).__name__)
        raise failures[0]


def _add_native_cleanup_note(primary,message):
    try:BaseException.add_note(primary,message)
    except BaseException:pass


def _native_source_post_cleanup_clear(conn):
    """Read only the genuine connection owner; this creates no cleanup grant."""
    from core import database as db
    if type(conn) is not sqlite3.Connection:return False
    if getattr(db._retired_conn_local,'conn',None) is not None:return False
    if getattr(db._conn_local,'conn',None) is conn:
        try:return not conn.in_transaction
        except BaseException:return False
    return True



def read_prepared_native_owned_claim_restore_db(candidate=None,*,expected_claim=None,runtime_scope,symbol):
    """Original owned-reader dispatch: current finite CAS, no repeated bodies."""
    from core import database as db
    from core import futrend_cash_orphan_sql as orphan
    from trading import futrend_cash_state_lifecycle as lifecycle
    frame=sys._getframe(1);prepared=getattr(_LIFECYCLE_LOCAL,'restore',None)
    if (type(prepared) is not dict or prepared['thread'] is not threading.current_thread()
            or frame.f_code is not orphan.read_futrend_owned_claim_restore_db.__code__ or frame.f_globals is not vars(orphan)
            or prepared['incoming'] is not candidate or prepared['expected_claim'] is not expected_claim
            or prepared['scope']!=runtime_scope or prepared['symbol']!=symbol
            or lifecycle.restore is not prepared['owner'] or lifecycle.restore.__code__ is not prepared['owner_code']
            or lifecycle.restore.__globals__ is not prepared['owner_globals']
            or not prepared['state']._registry_lock._is_owned()
            or symbol not in prepared['state']._fenced_cash_reset_inflight):
        raise ValueError('actual live prepared native owned restore reader required')
    cursor=frame.f_back
    while cursor is not None and cursor is not prepared['frame']:cursor=cursor.f_back
    if cursor is None:raise ValueError('actual native restore PRE frame expired')
    conn=db.get_connection()
    if conn is not prepared['connection'] or conn.in_transaction:
        raise ValueError('actual idle owned restore SQLite owner required')
    def read():
        prepared['metadata_guard']()
        _assert_native_owned_restore_sources_data(prepared)
        metadata=_financial_metadata_db(conn,prepared['data'],symbol=symbol,
            consumer_id=prepared['actual']['carrier']['batch']['commit_ready']['consumer_id'])
        intent=conn.execute('SELECT '+','.join(WAL_COLUMNS[:-1])+' FROM main.'+WALS+
            ' WHERE wal_sha256=?',(prepared['wal_sha256'],)).fetchone()
        if metadata!=prepared['metadata'] or intent is None or tuple(intent)!=prepared['intent'][:-1]:
            raise ValueError('actual native owned restore Claim/publication changed after PRE')
        prepared['metadata_guard']()
        _assert_native_owned_restore_sources_data(prepared)
        return deepcopy(prepared['actual'])
    return _read_transaction(conn,read)


def assert_native_owned_restore_claim_cas_db(conn,candidate,*,runtime_scope,symbol):
    """Original Claim writer consumes a fresh native restore PRE, never JSON IO."""
    from core import database as db
    from core import futrend_cash_orphan_sql as orphan
    from bot_utils.trade_state import TradeState
    from trading import futrend_cash_state_lifecycle as lifecycle
    from trading.futures_physical_close_pending import FIELD
    caller=sys._getframe(1);physical=caller.f_back
    if (caller.f_code is not orphan.assert_retained_restore_claim_cas_db.__code__ or caller.f_globals is not vars(orphan)
            or physical is None or physical.f_code is not db._assert_physical_claim_upsert_db.__code__
            or physical.f_globals is not vars(db) or physical.f_locals.get('conn') is not conn
            or physical.f_locals.get('incoming_row') is not candidate or not conn.in_transaction):
        raise ValueError('actual original native restore Claim-CAS caller required')
    frame=physical.f_back;registry=None
    while frame is not None:
        if frame.f_code is TradeState._registry_upsert.__code__ and frame.f_globals is TradeState._registry_upsert.__globals__:
            registry=frame;break
        frame=frame.f_back
    if registry is None:raise ValueError('actual native registry Claim-CAS frame required')
    normalized=registry.f_locals.get('normalized')
    if type(normalized) is not dict:raise ValueError('actual normalized native registry subject required')
    marker=normalized.get(lifecycle.RESTORE_FIELD)
    if marker is None:return
    prepared=getattr(_LIFECYCLE_LOCAL,'restore',None)
    if (type(prepared) is not dict or prepared['thread'] is not threading.current_thread()
            or prepared['connection'] is not conn or prepared['scope']!=runtime_scope or prepared['symbol']!=symbol
            or registry.f_locals.get('self') is not prepared['state'] or not prepared['state']._registry_lock._is_owned()
            or symbol not in prepared['state']._fenced_cash_reset_inflight
            or marker!=prepared['restore_marker'] or normalized.get(FIELD)!=prepared['actual']['carrier']
            or candidate.get(FIELD)!=prepared['actual']['carrier']
            or physical.f_locals.get('previous')!=prepared['actual']['row']):
        raise PublicationPending('actual native restore mirror lacks its exact live Claim PRE')
    frame=registry.f_back
    while frame is not None and frame is not prepared['frame']:frame=frame.f_back
    if (frame is None or frame.f_locals.get('native_restore_prepared') is not prepared
            or frame.f_locals.get('restored',{}).get('claim_sha256')!=prepared['actual']['claim_sha256']):
        raise ValueError('actual native restore reader/publication frame differs')
    prepared['metadata_guard']()
    _assert_native_owned_restore_sources_data(prepared)
    metadata=_financial_metadata_db(conn,prepared['data'],symbol=symbol,
        consumer_id=prepared['actual']['carrier']['batch']['commit_ready']['consumer_id'])
    intent=conn.execute('SELECT '+','.join(WAL_COLUMNS[:-1])+' FROM main.'+WALS+
        ' WHERE wal_sha256=?',(prepared['wal_sha256'],)).fetchone()
    if metadata!=prepared['metadata'] or intent is None or tuple(intent)!=prepared['intent'][:-1]:
        raise ValueError('actual original native restore Claim/publication CAS changed')
    prepared['metadata_guard']()
    _assert_native_owned_restore_sources_data(prepared)


def _assert_native_owned_restore_sources_data(prepared):
    for pin in prepared['identities']:
        function,code,namespace,defaults,keywords,closure,positional,keyword,cells,module,name=pin
        if (vars(module).get(name) is not function or function.__code__ is not code or function.__globals__ is not namespace
                or function.__defaults__ is not defaults or function.__kwdefaults__ is not keywords
                or function.__closure__ is not closure):
            raise ValueError('actual native owned restore callable changed after PRE')
    for pin in prepared['identities']:
        function,code,namespace,defaults,keywords,closure,positional,keyword,cells,module,name=pin
        if defaults is not None and (len(defaults)!=len(positional) or any(
                not _same_recovery_small_value(value,saved) for value,saved in zip(defaults,positional))):
            raise ValueError('actual native restore positional defaults changed')
        if keywords is not None and (len(keywords)!=len(keyword) or any(
                key not in keywords or not _same_recovery_small_value(keywords[key],saved) for key,saved in keyword)):
            raise ValueError('actual native restore keyword defaults changed')
        if closure is not None and (len(closure)!=len(cells) or any(
                cell is not original or not _same_recovery_small_value(cell.cell_contents,saved)
                for cell,(original,saved) in zip(closure,cells))):
            raise ValueError('actual native restore closure values changed')
