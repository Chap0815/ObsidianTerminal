"""Original entry finance sealing: administrative DDL and actual PIT owners.

A seal is meaningful only with its original coverage and postcommit witness.
"""

DAY_ENTRY_RUNS = 'futrend_day_entry_runs_v1'
DAY_ENTRY_EVENTS = 'futrend_day_entry_events_v1'
DAY_ENTRY_SEALS = 'futrend_day_entry_seals_v1'
DAY_ENTRY_WITNESSES = 'futrend_day_entry_witnesses_v1'


def schema_records_v1():
    result=[]
    def trigger(name,owner,body):
        result.append(('trigger',name,owner,'CREATE TRIGGER '+name+' '+body))
    entry_tables=(
        (DAY_ENTRY_RUNS,'''(run_sha256 TEXT PRIMARY KEY CHECK(length(run_sha256)=64),
            scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
            entry_projection_sha256 TEXT NOT NULL,event_revision INTEGER NOT NULL CHECK(event_revision>=0),
            source_epoch INTEGER NOT NULL CHECK(source_epoch>=0),header_sha256 TEXT NOT NULL,
            header_body BLOB NOT NULL CHECK(typeof(header_body)='blob' AND length(header_body)<=262144))''',
            ('run_sha256',)),
        (DAY_ENTRY_EVENTS,'''(run_sha256 TEXT NOT NULL REFERENCES futrend_day_entry_runs_v1(run_sha256),
            event_number INTEGER NOT NULL CHECK(event_number>0),event_id TEXT NOT NULL,
            available_by_ms INTEGER NOT NULL CHECK(available_by_ms>0),
            event_sha256 TEXT NOT NULL,event_body BLOB NOT NULL CHECK(typeof(event_body)='blob' AND length(event_body)<=262144),
            previous_sha256 TEXT NOT NULL,chain_sha256 TEXT NOT NULL,
            PRIMARY KEY(run_sha256,event_number),UNIQUE(run_sha256,event_id))''',('run_sha256','event_number')),
        (DAY_ENTRY_SEALS,'''(run_sha256 TEXT PRIMARY KEY REFERENCES futrend_day_entry_runs_v1(run_sha256),
            event_count INTEGER NOT NULL CHECK(event_count>=0),event_chain_sha256 TEXT NOT NULL,
            source_available_by_ms INTEGER NOT NULL CHECK(source_available_by_ms>0),
            seal_sha256 TEXT NOT NULL,seal_body BLOB NOT NULL CHECK(typeof(seal_body)='blob' AND length(seal_body)<=262144))''',
            ('run_sha256',)),
        (DAY_ENTRY_WITNESSES,'''(run_sha256 TEXT PRIMARY KEY REFERENCES futrend_day_entry_seals_v1(run_sha256),
            scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,seal_sha256 TEXT NOT NULL,
            available_by_ms INTEGER NOT NULL CHECK(available_by_ms>0),
            witness_sha256 TEXT NOT NULL,witness_body BLOB NOT NULL CHECK(typeof(witness_body)='blob' AND length(witness_body)<=4096))''',
            ('run_sha256',)))
    for owner,body,keys in entry_tables:
        result.append(('table',owner,owner,'CREATE TABLE '+owner+' '+body))
        for operation in ('UPDATE','DELETE'):
            trigger(owner+'_no_'+operation.lower(),owner,'BEFORE '+operation+' ON '+owner+
                " BEGIN SELECT RAISE(ABORT,'immutable actual entry PIT evidence'); END")
        trigger(owner+'_no_replace',owner,'BEFORE INSERT ON '+owner+' WHEN EXISTS(SELECT 1 FROM '+owner+
            ' WHERE '+' AND '.join(key+'=NEW.'+key for key in keys)+
            ") BEGIN SELECT RAISE(ABORT,'entry PIT replacement'); END")
    trigger(DAY_ENTRY_EVENTS+'_contiguous',DAY_ENTRY_EVENTS,'BEFORE INSERT ON '+DAY_ENTRY_EVENTS+
        ' WHEN (NEW.event_number=1 AND NEW.previous_sha256<>NEW.run_sha256) OR '
        '(NEW.event_number>1 AND NOT EXISTS(SELECT 1 FROM '+DAY_ENTRY_EVENTS+
        ' WHERE run_sha256=NEW.run_sha256 AND event_number=NEW.event_number-1 AND chain_sha256=NEW.previous_sha256)) '
        'OR EXISTS(SELECT 1 FROM '+DAY_ENTRY_SEALS+' WHERE run_sha256=NEW.run_sha256) '
        "BEGIN SELECT RAISE(ABORT,'actual append-only entry event prefix required'); END")
    trigger(DAY_ENTRY_SEALS+'_complete',DAY_ENTRY_SEALS,'BEFORE INSERT ON '+DAY_ENTRY_SEALS+
        ' WHEN (NEW.event_count=0 AND (NEW.event_chain_sha256<>NEW.run_sha256 OR EXISTS(SELECT 1 FROM '+DAY_ENTRY_EVENTS+
        ' WHERE run_sha256=NEW.run_sha256 LIMIT 1))) OR (NEW.event_count>0 AND NOT EXISTS(SELECT 1 FROM '+DAY_ENTRY_EVENTS+
        ' WHERE run_sha256=NEW.run_sha256 AND event_number=NEW.event_count AND chain_sha256=NEW.event_chain_sha256)) '
        'OR EXISTS(SELECT 1 FROM '+DAY_ENTRY_EVENTS+' WHERE run_sha256=NEW.run_sha256 AND event_number>NEW.event_count LIMIT 1) '
        "BEGIN SELECT RAISE(ABORT,'actual complete entry event prefix required'); END")
    result.append(('index','idx_futrend_day_entry_pit_v1',DAY_ENTRY_WITNESSES,
        'CREATE INDEX idx_futrend_day_entry_pit_v1 ON '+DAY_ENTRY_WITNESSES+
        '(scope_sha256,entry_id,available_by_ms,run_sha256)'))
    return tuple(result)


def schema_statements_v1():
    """Exact objects for the one combined administrative schema26 owner."""
    return tuple(row[3] for row in schema_records_v1())


def verify_schema_v1(conn):
    """Check the full original entry namespace; never create or repair it."""
    import sqlite3
    from trading.native_training_qualification import _origin
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual entry finance schema snapshot required')
    owner, proof = _origin(__name__, 'schema_records_v1')
    if owner is not schema_records_v1 or not proof.matches(owner):
        raise ValueError('actual entry finance schema owner differs')
    records=owner(); names=tuple(row[1] for row in records)
    tables=(DAY_ENTRY_RUNS,DAY_ENTRY_EVENTS,DAY_ENTRY_SEALS,DAY_ENTRY_WITNESSES)
    if tables!=('futrend_day_entry_runs_v1','futrend_day_entry_events_v1',
            'futrend_day_entry_seals_v1','futrend_day_entry_witnesses_v1'):
        raise ValueError('actual entry finance SQL owner names differ')
    own=tuple(tuple(row) for row in conn.execute(
        'SELECT type,name,tbl_name,sql FROM main.sqlite_master WHERE tbl_name IN ('+
        ','.join('?' for _ in tables)+') AND sql IS NOT NULL ORDER BY name',tables).fetchall())
    if sorted(own)!=sorted(records):
        raise ValueError('actual entry finance object inventory differs')
    if conn.execute('SELECT 1 FROM temp.sqlite_master WHERE lower(name) IN ('+
            ','.join('lower(?)' for _ in names)+') OR (type=? AND lower(tbl_name) IN ('+
            ','.join('lower(?)' for _ in tables)+')) LIMIT 1',
            names+('trigger',)+tables).fetchone() is not None:
        raise ValueError('actual entry finance temporary shadow or trigger differs')
    if not proof.matches(owner):
        raise ValueError('actual entry finance schema owner changed')
    return True


def _entry_event_chain_data(run_sha256, event_number, event_sha256, previous_sha256):
    """Deterministic DATA hash for one actually retained prefix member."""
    from trading.futrend_cash_batch_plan import digest,hash_text
    for value in (run_sha256,event_sha256,previous_sha256):hash_text(value)
    if type(event_number) is not int or event_number<=0:
        raise ValueError('actual entry event ordinal required')
    return digest(dict(schema=1,kind='actual_entry_finance_event_chain_v1',run_sha256=run_sha256,
        event_number=event_number,event_sha256=event_sha256,previous_sha256=previous_sha256))


def read_actual_entry_finance_header_db(conn, *, runtime_scope, entry_id, as_of_ms):
    """Read an already witnessed entry seal at a genuine caller-owned snapshot.

    A missing seal is unknown. This does not issue an ACK or qualify tape scope.
    The caller must page and verify every event before deriving a label.
    """
    import sqlite3,json,hashlib
    from trading.futrend_cash_batch_plan import canonical,digest,hash_text
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or type(runtime_scope) is not dict or set(runtime_scope)!={'bot','mode','venue','account_scope'}
            or runtime_scope.get('bot')!='FUTREND' or runtime_scope.get('mode')!='LIVE'
            or type(entry_id) is not str or not entry_id or type(as_of_ms) is not int or as_of_ms<=0):
        raise ValueError('actual entry finance read subject required')
    if verify_schema_v1(conn) is not True:raise ValueError('actual entry finance schema required')
    scope_sha=digest(runtime_scope)
    row=conn.execute('SELECT r.run_sha256,r.scope_sha256,r.entry_id,r.position_id,r.entry_projection_sha256,'
        'r.event_revision,r.source_epoch,r.header_sha256,r.header_body,'
        's.event_count,s.event_chain_sha256,s.source_available_by_ms,s.seal_sha256,s.seal_body,'
        'w.scope_sha256,w.entry_id,w.seal_sha256,w.available_by_ms,w.witness_sha256,w.witness_body '
        'FROM main.futrend_day_entry_witnesses_v1 w INDEXED BY idx_futrend_day_entry_pit_v1 '
        'JOIN main.futrend_day_entry_seals_v1 s ON s.run_sha256=w.run_sha256 '
        'JOIN main.futrend_day_entry_runs_v1 r ON r.run_sha256=s.run_sha256 '
        'WHERE w.scope_sha256=? AND w.entry_id=? AND w.available_by_ms<=? '
        'ORDER BY w.available_by_ms DESC,w.run_sha256 DESC LIMIT 1',
        (scope_sha,entry_id,as_of_ms)).fetchone()
    if row is None:return None
    row=tuple(row)
    for value in (row[0],row[4],row[7],row[10],row[12],row[18]):hash_text(value)
    for raw,sha,cap in ((row[8],row[7],262144),(row[13],row[12],262144),(row[19],row[18],4096)):
        if type(raw) is not bytes or not 0<len(raw)<=cap or hashlib.sha256(raw).hexdigest()!=sha:
            raise ValueError('actual entry finance retained body differs')
    header,seal,witness=(json.loads(row[i]) for i in (8,13,19))
    from core.futrend_day_inventory_sql_v1 import validate_inventory_clock_data
    before=validate_inventory_clock_data(witness.get('clock_before'))
    after=validate_inventory_clock_data(witness.get('clock_after'))
    if any(type(value) is not dict or canonical(value,cap)!=row[index]
            for value,cap,index in ((header,262144,8),(seal,262144,13),(witness,4096,19))):
        raise ValueError('actual entry finance canonical body differs')
    if (row[1]!=scope_sha or row[2]!=entry_id or row[14:17]!=(scope_sha,entry_id,row[12])
            or type(row[9]) is not int or row[9]<0 or type(row[11]) is not int or row[11]<=0
            or type(row[17]) is not int or row[17]<row[11] or row[17]>as_of_ms
            or type(header.get('schema')) is not int or header.get('schema')!=1
            or header.get('kind')!='actual_entry_finance_header_v1'
            or header.get('scope')!=runtime_scope or header.get('entry_id')!=entry_id
            or header.get('position_id')!=row[3] or header.get('entry_projection_sha256')!=row[4]
            or header.get('event_revision')!=row[5] or header.get('source_epoch')!=row[6]
            or row[0]!=row[7]
            or seal!=dict(schema=1,kind='actual_entry_finance_seal_v1',run_sha256=row[0],
                event_count=row[9],event_chain_sha256=row[10],source_available_by_ms=row[11])
            or after[0]<before[0] or after[1]<before[1] or row[17]!=max(row[11],after[1])
            or witness!=dict(schema=1,kind='actual_entry_finance_witness_v1',run_sha256=row[0],
                scope_sha256=scope_sha,entry_id=entry_id,seal_sha256=row[12],available_by_ms=row[17],
                clock_before=list(before),clock_after=list(after))):
        raise ValueError('actual entry finance witnessed subject differs')
    return dict(schema=1,kind='actual_entry_finance_header_read_v1',run_sha256=row[0],
        header=header,seal=seal,witness=witness,available_by_ms=row[17],financial_authority=False)


def read_actual_entry_finance_event_page_db(conn, *, run_sha256, after_number,
        previous_sha256, limit=128):
    """Read one strictly contiguous bounded prefix page in a caller snapshot."""
    import sqlite3,json,hashlib
    from trading.futrend_cash_batch_plan import canonical,hash_text
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(after_number) is not int
            or after_number<0 or type(limit) is not int or not 1<=limit<=128):
        raise ValueError('actual entry finance bounded event cursor required')
    hash_text(run_sha256);hash_text(previous_sha256)
    if after_number==0 and previous_sha256!=run_sha256:
        raise ValueError('actual entry finance first cursor differs')
    rows=conn.execute('SELECT event_number,event_id,available_by_ms,event_sha256,event_body,previous_sha256,chain_sha256 '
        'FROM main.futrend_day_entry_events_v1 WHERE run_sha256=? AND event_number>? '
        'ORDER BY event_number LIMIT ?', (run_sha256,after_number,limit)).fetchall()
    output=[]; previous=previous_sha256
    for row in rows:
        number,event_id,available,sha,raw,prior,chain=tuple(row)
        if (type(number) is not int or number!=after_number+len(output)+1 or type(event_id) is not str
                or not event_id or type(available) is not int or available<=0 or prior!=previous
                or type(raw) is not bytes or not 0<len(raw)<=262144 or hashlib.sha256(raw).hexdigest()!=sha):
            raise ValueError('actual entry finance event sequence differs')
        body=json.loads(raw)
        if (type(body) is not dict or canonical(body,262144)!=raw or body.get('event_id')!=event_id
                or body.get('available_by_ms')!=available
                or chain!=_entry_event_chain_data(run_sha256,number,sha,prior)):
            raise ValueError('actual entry finance event body or chain differs')
        output.append(body);previous=chain
    return dict(events=output,next_number=after_number+len(output),chain_sha256=previous,
        financial_authority=False)


def _entry_write_transaction_db(conn, operation, holds):
    """Actual short write with the existing worker's rollback/retirement owner."""
    import sqlite3
    from core import futrend_day_inventory_sql_v1 as inventory
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('actual idle entry finance writer connection required')
    try:
        conn.execute('BEGIN IMMEDIATE')
        result=operation()
        conn.commit()
        return result
    except BaseException as primary:
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            inventory._note(primary,'Entry finance rollback: ',failure)
            try:
                if not inventory._retire_inventory_connection_db(conn,primary,holds):
                    inventory._note(primary,'Entry finance retirement unconfirmed: ',failure)
            except BaseException as cleanup:
                inventory._note(primary,'Entry finance retirement: ',cleanup)
        raise


def _advance_actual_entry_finance_seal_v1_db(host):
    """One genuine worker step: bounded source page, seal, or read witness."""
    import hashlib,sys
    from core import futrend_day_inventory_sql_v1 as inventory, futrend_cash_day_v4 as day
    from core import futrend_cash_publication_sql_v1 as publication
    from core import futrend_native_terminal_v1 as terminal, futrend_allocation_dag_sql_v1 as dag
    from core import clock as original_clock
    from trading.futrend_cash_batch_plan import canonical,digest
    from trading.native_training_qualification import _origin
    conn,wrapper=inventory._actor(host)
    holds,witness,class_witness=inventory._bindings()
    runtime_scope,scope_sha=inventory._scope(host)
    specs=((day,'read_next_actual_entry_audit_job_db'),(day,'prepare_actual_entry_audit_pit_db'),
        (day,'entry_audit_prepared_data'),(day,'assert_actual_entry_audit_pit_db'),
        (day,'read_actual_entry_audit_event_page_db'),(day,'clear_actual_entry_audit_job_db'),
        (sys.modules[__name__],'schema_records_v1'),(sys.modules[__name__],'verify_schema_v1'),
        (sys.modules[__name__],'_entry_event_chain_data'),(sys.modules[__name__],'_entry_write_transaction_db'),
        (sys.modules[__name__],'advance_actual_entry_finance_seal_db'),
        (terminal,'read_actual_native_terminal_anchor_db'),
        (publication,'_prepare_certified_totals_db'),(publication,'_certified_totals_db'),
        (dag,'_read_actual_replay_values_db'),(original_clock,'availability_time_interval_ms'))
    proofs=[];primary=None
    try:
        for module,name in specs:
            fn,proof=_origin(module.__name__,name)
            if getattr(module,name) is not fn or not proof.matches(fn):
                raise ValueError('actual entry finance source owner differs')
            proofs.append((module,name,fn,proof))
        job=inventory._clean_read(conn,lambda:day.read_next_actual_entry_audit_job_db(conn,runtime_scope=runtime_scope),holds)
        if job is None:return dict(status='entry_seal_idle',has_more=False,financial_authority=False)
        clock=inventory.validate_inventory_clock_data(original_clock.availability_time_interval_ms())
        clock_before_read=clock
        prepared=day.prepare_actual_entry_audit_pit_db(conn,runtime_scope=runtime_scope,
            entry_id=job['entry_id'],as_of_ms=clock[1])
        data=day.entry_audit_prepared_data(prepared)
        if not data['audit_complete']:
            return dict(status='entry_seal_source_pending',has_more=False,
                pending_reasons=data['pending_reasons'],financial_authority=False)
        entry=data['entry_projection'];position=data['position_projection'];coverage=data['coverage']
        if (type(entry) is not dict or entry.get('price_quantity_complete') is not True
                or type(position) is not dict or type(coverage) is not dict
                or entry.get('scope')!=runtime_scope or entry.get('entry_id')!=job['entry_id']
                or entry.get('position_id')!=data['position_id']):
            raise ValueError('actual entry finance audit projection differs')
        members=entry.get('members')
        if type(members) is not list or not 1<=len(members)<=128:
            raise ValueError('actual entry native physical trade members required')
        first_trade=members[0].get('trade_id')
        if type(first_trade) is not int or first_trade<=0:
            raise ValueError('actual entry first SQL trade required')
        def read_anchor():
            day.assert_actual_entry_audit_pit_db(conn,prepared=prepared)
            symbol_row=conn.execute('SELECT symbol FROM main.trades WHERE id=?',(first_trade,)).fetchone()
            if symbol_row is None or type(symbol_row[0]) is not str:return None
            anchor=terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,
                symbol=symbol_row[0],entry_id=job['entry_id'])
            if anchor is None:return None
            raw=conn.execute('SELECT anchor_payload_sha256,anchor_body FROM main.futrend_native_terminal_anchors_v1 '
                'WHERE anchor_id=?',(anchor['anchor_id'],)).fetchone()
            if raw is None:return None
            day.assert_actual_entry_audit_pit_db(conn,prepared=prepared)
            return anchor,tuple(raw),symbol_row[0]
        found=inventory._clean_read(conn,read_anchor,holds)
        if found is None:return dict(status='entry_seal_terminal_anchor_pending',has_more=False,financial_authority=False)
        anchor,anchor_pin,symbol=found
        if (anchor['position_id']!=data['position_id'] or anchor['entry_id']!=job['entry_id']
                or anchor['final_native_fill_ms']!=entry['terminal_fill_ms']
                or anchor['funding_until_ms']<anchor['final_native_fill_ms']
                or anchor_pin[0]!=anchor['anchor_payload_sha256']):
            raise ValueError('actual native terminal anchor/entry window differs')
        publication_prepared=publication._prepare_certified_totals_db(conn,anchor['publication_sha256'])
        publication_data=publication_prepared.data
        if (publication_data['header']['scope']!=runtime_scope
                or publication_data['header']['entry_id']!=job['entry_id']
                or publication_data['header']['position_id']!=data['position_id']
                or publication_data['header']['native_account_uid_sha256']!=coverage['native_uid_sha256']
                or publication_data['header']['source_windows']['funding_until_ms']!=anchor['funding_until_ms']
                or publication_data['summary']['totals_root']!=anchor['totals_root']):
            raise ValueError('actual entry terminal publication subject differs')
        def read_completion():
            publication._certified_totals_db(conn,publication_data,prepared=publication_prepared)
            row=conn.execute('SELECT completion_root,checkpoint_sha256 FROM main.futrend_cash_publication_completions_v4 '
                'WHERE publication_sha256=?',(anchor['publication_sha256'],)).fetchone()
            day.assert_actual_entry_audit_pit_db(conn,prepared=prepared)
            return None if row is None else tuple(row)
        completion_pin=inventory._clean_read(conn,read_completion,holds)
        if completion_pin!=(anchor['completion_root'],anchor['checkpoint_sha256']):
            raise ValueError('actual entry terminal completion SQL differs')
        completion=dag._read_actual_replay_values_db(conn,(anchor['completion_root'],))[0]
        if (type(completion) is not dict or set(completion)!={'schema','kind','publication_sha256','publication_root',
                'totals_root','physical_trade_keys','checkpoint_sha256'} or type(completion['schema']) is not int
                or completion['schema']!=4 or completion['kind']!='actual_physical_price_completion_v4'
                or completion['publication_sha256']!=anchor['publication_sha256']
                or completion['publication_root']!=publication_data['summary']['publication_root']
                or completion['totals_root']!=anchor['totals_root']
                or completion['checkpoint_sha256']!=anchor['checkpoint_sha256']):
            raise ValueError('actual native terminal completion node differs')
        expected_members=[(row['consumer_id'],row['trade_id'],row['original_payload_sha256']) for row in members]
        physical=completion['physical_trade_keys']
        if type(physical) is not list or len(physical)!=len(members) or len(set(expected_members))!=len(members):
            raise ValueError('actual terminal completed trade membership differs')
        actual_members=[]
        for row in physical:
            if (type(row) is not dict or set(row)!={'consumer_id','trade_key'} or type(row['trade_key']) is not dict
                    or set(row['trade_key'])!={'trade_id','payload_sha256'}):
                raise ValueError('actual terminal completed trade key differs')
            actual_members.append((row['consumer_id'],row['trade_key']['trade_id'],row['trade_key']['payload_sha256']))
        if actual_members!=expected_members:raise ValueError('actual complete price/physical trade binding differs')
        if inventory._clean_read(conn,read_anchor,holds)!=found or inventory._clean_read(conn,read_completion,holds)!=completion_pin:
            raise ValueError('actual terminal anchor changed after completion decode')
        anchor_ref=dict(anchor_id=anchor['anchor_id'],anchor_payload_sha256=anchor['anchor_payload_sha256'],
            symbol=symbol,publication_sha256=anchor['publication_sha256'],completion_root=anchor['completion_root'],
            checkpoint_sha256=anchor['checkpoint_sha256'],totals_root=anchor['totals_root'],
            funding_until_ms=anchor['funding_until_ms'],final_native_fill_ms=anchor['final_native_fill_ms'],
            source_available_by_ms=anchor['source_available_by_ms'])
        # Retain the complete bounded price/quantity operands, not unrelated
        # potentially large audit reference lists: every trade is re-read from
        # its real original receipt by the historical consumer.
        entry_snapshot={key:entry[key] for key in ('schema','kind','entry_id','position_id','scope',
            'source_epoch','price_quantity_complete','entry_open_ms','terminal_fill_ms','members',
            'available_by_ms','priced_close_quantity_exact')}
        coverage_snapshot={key:coverage[key] for key in ('operation_id','native_uid_sha256',
            'covered_from_ms','covered_until_ms','available_by_ms','qualified')}
        header=dict(schema=1,kind='actual_entry_finance_header_v1',scope=runtime_scope,
            entry_id=job['entry_id'],position_id=data['position_id'],
            entry_projection_sha256=data['entry_projection_sha256'],event_revision=data['event_revision'],
            source_epoch=data['source_epoch'],entry_projection=entry_snapshot,coverage=coverage_snapshot,
            event_inventory=data['event_inventory'],economic_window=data['economic_window'],anchor=anchor_ref)
        header_raw=canonical(header,262144);run_sha=hashlib.sha256(header_raw).hexdigest()
        expected=(run_sha,scope_sha,job['entry_id'],data['position_id'],data['entry_projection_sha256'],
            data['event_revision'],data['source_epoch'],run_sha,header_raw)
        def assert_job():
            actual_anchor=conn.execute('SELECT anchor_payload_sha256,anchor_body FROM main.futrend_native_terminal_anchors_v1 '
                'WHERE anchor_id=?',(anchor['anchor_id'],)).fetchone()
            actual_completion=conn.execute('SELECT completion_root,checkpoint_sha256 FROM main.futrend_cash_publication_completions_v4 '
                'WHERE publication_sha256=?',(anchor['publication_sha256'],)).fetchone()
            if (actual_anchor is None or tuple(actual_anchor)!=anchor_pin
                    or actual_completion is None or tuple(actual_completion)!=completion_pin):
                raise ValueError('actual entry terminal anchor/price completion changed')
            value=conn.execute('SELECT cause_epoch,body_sha256 FROM main.futrend_day_audit_work_v1 '
                "WHERE scope_sha256=? AND fact_kind='seal' AND fact_key=?",(scope_sha,job['entry_id'])).fetchone()
            if value is None or tuple(value)!=(job['cause_epoch'],job['job_sha256']):
                raise ValueError('actual entry finance audit job changed')
        def read_progress():
            day.assert_actual_entry_audit_pit_db(conn,prepared=prepared);assert_job()
            run=conn.execute('SELECT run_sha256,scope_sha256,entry_id,position_id,entry_projection_sha256,'
                'event_revision,source_epoch,header_sha256,header_body FROM main.futrend_day_entry_runs_v1 '
                'WHERE run_sha256=?',(run_sha,)).fetchone()
            tail=conn.execute('SELECT event_number,event_id,chain_sha256 FROM main.futrend_day_entry_events_v1 '
                'WHERE run_sha256=? ORDER BY event_number DESC LIMIT 1',(run_sha,)).fetchone()
            seal=conn.execute('SELECT event_count,event_chain_sha256,source_available_by_ms,seal_sha256,seal_body '
                'FROM main.futrend_day_entry_seals_v1 WHERE run_sha256=?',(run_sha,)).fetchone()
            current=conn.execute('SELECT scope_sha256,entry_id,seal_sha256,available_by_ms,witness_sha256,witness_body '
                'FROM main.futrend_day_entry_witnesses_v1 WHERE run_sha256=?',(run_sha,)).fetchone()
            return tuple(None if row is None else tuple(row) for row in (run,tail,seal,current))
        before=inventory._clean_read(conn,read_progress,holds)
        run,tail,seal,current=before
        if run is None:
            def insert_run():
                day.assert_actual_entry_audit_pit_db(conn,prepared=prepared);assert_job()
                if conn.execute('SELECT 1 FROM main.futrend_day_entry_runs_v1 WHERE run_sha256=?',(run_sha,)).fetchone() is not None:
                    raise ValueError('actual entry finance run concurrently changed')
                conn.execute('INSERT INTO main.futrend_day_entry_runs_v1 VALUES(?,?,?,?,?,?,?,?,?)',expected)
                day.assert_actual_entry_audit_pit_db(conn,prepared=prepared)
            _entry_write_transaction_db(conn,insert_run,holds)
            return dict(status='entry_seal_run_retained',has_more=True,financial_authority=False)
        if run!=expected:raise ValueError('actual entry finance immutable run differs')
        number=0 if tail is None else tail[0];after=None if tail is None else tail[1]
        chain=run_sha if tail is None else tail[2]
        total=data['event_inventory']['event_count'];high=data['event_inventory']['pass_highwater']
        if type(total) is not int or total<0 or number>total:
            raise ValueError('actual entry finance event count differs')
        if seal is None:
            page=inventory._clean_read(conn,lambda:day.read_actual_entry_audit_event_page_db(
                conn,prepared=prepared,after_event_id=after,limit=16),holds)
            rows=page['rows']
            if (page['expected_event_count']!=total or page['pass_highwater']!=high
                    or page['entry_id']!=job['entry_id'] or page['position_id']!=data['position_id']
                    or number+len(rows)>total):
                raise ValueError('actual entry finance page subject differs')
            if rows:
                inserts=[];prev=chain
                for offset,value in enumerate(rows,1):
                    event=value['event'];event_id=value['event_id']
                    if type(event) is not dict or type(event_id) is not str:
                        raise ValueError('actual entry finance event DATA required')
                    first=value['inventory_first_available_by_ms'];observed=value['available_by_ms']
                    if type(first) is not int or first<=0 or (observed is not None and (type(observed) is not int or observed<=0)):
                        raise ValueError('actual entry finance event availability differs')
                    available=max(first,observed or first)
                    if available>position['event_available_by_ms']:
                        raise ValueError('actual event availability exceeds PID audit read witness')
                    body=dict(schema=1,kind='actual_entry_finance_event_v1',event_id=event_id,
                        available_by_ms=available,inventory_first_available_by_ms=first,
                        first_inventory_operation_id=value['first_inventory_operation_id'],
                        evidence_kind=value['evidence_kind'],cache_sha256=value['cache_sha256'],
                        cache_revision=value['cache_revision'],event={key:event.get(key) for key in (
                            'kind','scope','position_id','entry_id','economic_time_ms','native_uid_sha256',
                            'cash_record_id','source_operation_id','original_result_seal','allocation_receipt_id',
                            'allocation_receipt_sha256','closed_anchor_id','closed_generation','closed_result_id',
                            'original_result_root','closed_result_sha256','applied_projection_sha256',
                            'applied_source_available_by_ms','retained_legacy_record_id')})
                    raw=canonical(body,262144);sha=hashlib.sha256(raw).hexdigest();ordinal=number+offset
                    next_chain=_entry_event_chain_data(run_sha,ordinal,sha,prev)
                    inserts.append((run_sha,ordinal,event_id,available,sha,raw,prev,next_chain));prev=next_chain
                def insert_page():
                    day.assert_actual_entry_audit_pit_db(conn,prepared=prepared);assert_job()
                    current_tail=conn.execute('SELECT event_number,event_id,chain_sha256 FROM main.futrend_day_entry_events_v1 '
                        'WHERE run_sha256=? ORDER BY event_number DESC LIMIT 1',(run_sha,)).fetchone()
                    if (None if current_tail is None else tuple(current_tail))!=tail:
                        raise ValueError('actual entry finance prefix changed')
                    for values in inserts:
                        conn.execute('INSERT INTO main.futrend_day_entry_events_v1 VALUES(?,?,?,?,?,?,?,?)',values)
                    day.assert_actual_entry_audit_pit_db(conn,prepared=prepared)
                _entry_write_transaction_db(conn,insert_page,holds)
                return dict(status='entry_seal_event_page_retained',has_more=True,financial_authority=False)
            if number!=total or (number and after!=high) or page['has_more']:
                raise ValueError('actual entry finance complete PID event prefix missing')
            source_available=max(data['data_read_available_by_ms'],entry['available_by_ms'],coverage['available_by_ms'],
                position['event_available_by_ms'],anchor['source_available_by_ms'])
            seal_body=dict(schema=1,kind='actual_entry_finance_seal_v1',run_sha256=run_sha,event_count=number,
                event_chain_sha256=chain,source_available_by_ms=source_available)
            seal_raw=canonical(seal_body,262144);seal_sha=hashlib.sha256(seal_raw).hexdigest()
            def insert_seal():
                day.assert_actual_entry_audit_pit_db(conn,prepared=prepared);assert_job()
                current_tail=conn.execute('SELECT event_number,event_id,chain_sha256 FROM main.futrend_day_entry_events_v1 '
                    'WHERE run_sha256=? ORDER BY event_number DESC LIMIT 1',(run_sha,)).fetchone()
                if (None if current_tail is None else tuple(current_tail))!=tail:
                    raise ValueError('actual entry finance final prefix changed')
                conn.execute('INSERT INTO main.futrend_day_entry_seals_v1 VALUES(?,?,?,?,?,?)',
                    (run_sha,number,chain,source_available,seal_sha,seal_raw))
                day.assert_actual_entry_audit_pit_db(conn,prepared=prepared)
            _entry_write_transaction_db(conn,insert_seal,holds)
            return dict(status='entry_seal_committed',has_more=True,financial_authority=False)
        if (seal[0]!=number or seal[1]!=chain or type(seal[2]) is not int or seal[2]<=0
                or type(seal[4]) is not bytes or hashlib.sha256(seal[4]).hexdigest()!=seal[3]):
            raise ValueError('actual entry finance committed seal differs')
        seal_body=dict(schema=1,kind='actual_entry_finance_seal_v1',run_sha256=run_sha,event_count=number,
            event_chain_sha256=chain,source_available_by_ms=seal[2])
        if canonical(seal_body,262144)!=seal[4]:raise ValueError('actual entry finance seal body differs')
        if current is None:
            clock=inventory.validate_inventory_clock_data(original_clock.availability_time_interval_ms())
            if clock[0]<clock_before_read[0] or clock[1]<clock_before_read[1]:
                return dict(status='entry_seal_clock_pending',has_more=False,financial_authority=False)
            available=max(seal[2],clock[1])
            body=dict(schema=1,kind='actual_entry_finance_witness_v1',run_sha256=run_sha,
                scope_sha256=scope_sha,entry_id=job['entry_id'],seal_sha256=seal[3],available_by_ms=available,
                clock_before=list(clock_before_read),clock_after=list(clock))
            raw=canonical(body,4096);sha=hashlib.sha256(raw).hexdigest()
            def insert_witness():
                day.assert_actual_entry_audit_pit_db(conn,prepared=prepared);assert_job()
                fresh=conn.execute('SELECT event_count,event_chain_sha256,source_available_by_ms,seal_sha256,seal_body '
                    'FROM main.futrend_day_entry_seals_v1 WHERE run_sha256=?',(run_sha,)).fetchone()
                if fresh is None or tuple(fresh)!=seal:raise ValueError('actual entry finance read witness seal changed')
                conn.execute('INSERT INTO main.futrend_day_entry_witnesses_v1 VALUES(?,?,?,?,?,?,?)',
                    (run_sha,scope_sha,job['entry_id'],seal[3],available,sha,raw))
                day.clear_actual_entry_audit_job_db(conn,prepared=prepared,job_sha256=job['job_sha256'])
                day.assert_actual_entry_audit_pit_db(conn,prepared=prepared)
            _entry_write_transaction_db(conn,insert_witness,holds)
            return dict(status='entry_seal_read_witness_retained',has_more=True,financial_authority=False)
        import json
        if type(current[5]) is not bytes or hashlib.sha256(current[5]).hexdigest()!=current[4]:
            raise ValueError('actual retained entry finance witness bytes differ')
        saved_witness=json.loads(current[5])
        before_clock=inventory.validate_inventory_clock_data(saved_witness.get('clock_before'))
        after_clock=inventory.validate_inventory_clock_data(saved_witness.get('clock_after'))
        if (current[:3]!=(scope_sha,job['entry_id'],seal[3]) or type(current[3]) is not int
                or after_clock[0]<before_clock[0] or after_clock[1]<before_clock[1]
                or current[3]!=max(seal[2],after_clock[1])
                or canonical(dict(schema=1,kind='actual_entry_finance_witness_v1',run_sha256=run_sha,
                    scope_sha256=scope_sha,entry_id=job['entry_id'],seal_sha256=seal[3],
                    available_by_ms=current[3],clock_before=list(before_clock),clock_after=list(after_clock)),4096)!=current[5]):
            raise ValueError('actual retained entry finance witness differs')
        def clear_existing():
            day.assert_actual_entry_audit_pit_db(conn,prepared=prepared);assert_job()
            fresh=conn.execute('SELECT scope_sha256,entry_id,seal_sha256,available_by_ms,witness_sha256,witness_body '
                'FROM main.futrend_day_entry_witnesses_v1 WHERE run_sha256=?',(run_sha,)).fetchone()
            if fresh is None or tuple(fresh)!=current:raise ValueError('actual entry finance witness changed')
            day.clear_actual_entry_audit_job_db(conn,prepared=prepared,job_sha256=job['job_sha256'])
        _entry_write_transaction_db(conn,clear_existing,holds)
        return dict(status='entry_seal_existing_witness',has_more=True,financial_authority=False)
    except BaseException as error:
        primary=error;raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('entry finance cleanup unconfirmed; source POST skipped')
            for module,name,fn,proof in proofs:
                if getattr(module,name) is not fn or not proof.matches(fn):
                    raise ValueError('actual entry finance source changed')
            if inventory._scope(host)[0]!=runtime_scope:
                raise ValueError('actual entry finance worker scope changed')
            inventory._identity(holds,class_witness)
            inventory._post_sources(conn,holds,witness)
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'Entry finance source POST: ',failure)


def schema_records_v2():
    """One current binding table. Immutable computation nodes are existing DAG DATA."""
    owner='futrend_entry_finance_bindings_v2'
    records=[('table',owner,owner,'CREATE TABLE '+owner+" (\n        binding_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(binding_sha256)=64),\n        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),\n        entry_id TEXT NOT NULL,position_id TEXT NOT NULL,\n        source_epoch INTEGER NOT NULL CHECK(source_epoch>=0),\n        computation_root TEXT NOT NULL CHECK(length(computation_root)=64),\n        header_sha256 TEXT NOT NULL CHECK(length(header_sha256)=64),\n        header_body BLOB NOT NULL CHECK(typeof(header_body)='blob' AND length(header_body) BETWEEN 1 AND 262144),\n        read_witness_sha256 TEXT NOT NULL CHECK(length(read_witness_sha256)=64),\n        read_witness_body BLOB NOT NULL CHECK(typeof(read_witness_body)='blob' AND length(read_witness_body) BETWEEN 1 AND 4096),\n        available_by_ms INTEGER NOT NULL CHECK(available_by_ms>0))")]
    records.append(('index','idx_futrend_entry_binding_pit_v2',owner,
        'CREATE INDEX idx_futrend_entry_binding_pit_v2 ON '+owner+
        '(scope_sha256,entry_id,available_by_ms,binding_sha256)'))
    for action in ('UPDATE','DELETE'):
        name=owner+'_no_'+action.lower()
        records.append(('trigger',name,owner,'CREATE TRIGGER '+name+' BEFORE '+action+
            ' ON '+owner+" BEGIN SELECT RAISE(ABORT,'immutable actual entry binding'); END"))
    name=owner+'_no_replace'
    records.append(('trigger',name,owner,'CREATE TRIGGER '+name+' BEFORE INSERT ON '+owner+
        ' WHEN EXISTS(SELECT 1 FROM '+owner+' WHERE binding_sha256=NEW.binding_sha256) '+
        "BEGIN SELECT RAISE(ABORT,'actual entry binding replacement'); END"))
    return tuple(records)


def verify_schema_v2(conn):
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual entry binding schema read transaction required')
    records=schema_records_v2();names=tuple(row[1] for row in records)
    actual=tuple(tuple(row) for row in conn.execute(
        'SELECT type,name,tbl_name,sql FROM main.sqlite_master WHERE name IN ('+
        ','.join('?' for _ in names)+') ORDER BY name',names))
    owned=tuple(tuple(row) for row in conn.execute(
        'SELECT type,name,tbl_name,sql FROM main.sqlite_master WHERE tbl_name=? AND sql IS NOT NULL ORDER BY name',
        ('futrend_entry_finance_bindings_v2',)))
    if sorted(actual)!=sorted(records) or sorted(owned)!=sorted(records):
        raise ValueError('actual complete entry binding schema differs')
    if conn.execute('SELECT 1 FROM temp.sqlite_master WHERE lower(name) IN ('+
            ','.join('lower(?)' for _ in names)+') OR lower(tbl_name)=lower(?) LIMIT 1',
            names+('futrend_entry_finance_bindings_v2',)).fetchone() is not None:
        raise ValueError('actual entry binding temporary shadow differs')
    return True


def _validate_binding_header_v2_data(header, *, scope_sha, entry_id, position_id, source_epoch, computation_root):
    # Local imports as required by spec
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_cash_day_v4 as day
    from trading.futrend_cash_batch_plan import digest, hash_text
    # Validate scope_sha
    if type(scope_sha) is not str:
        raise ValueError('invalid scope_sha')
    else:
        hash_text(scope_sha)

    # Validate entry_id
    if type(entry_id) is not str:
        raise ValueError('invalid entry_id')
    if not (1 <= len(entry_id.encode('utf-8')) <= 256):
        raise ValueError('invalid entry_id length')

    # Validate position_id
    if type(position_id) is not str:
        raise ValueError('invalid position_id')
    if not (1 <= len(position_id.encode('utf-8')) <= 256):
        raise ValueError('invalid position_id length')

    # Validate source_epoch
    if type(source_epoch) is not int:
        raise ValueError('invalid source_epoch')
    if source_epoch < 0:
        raise ValueError('invalid source_epoch')

    # Validate computation_root
    if type(computation_root) is not str:
        raise ValueError('invalid computation_root')
    else:
        hash_text(computation_root)
    # Basic type and key checks
    if type(header) is not dict:
        raise ValueError()
    required_keys = [
        "schema", "kind", "component_source_binding", "request", "request_root", "scope", "entry_id", "position_id",
        "source_epoch", "computation_root", "chain_root", "event_count",
        "event_inventory", "entry_projection", "entry_projection_sha256", "entry_pin",
        "pid_pin", "coverage", "economic_window", "anchor", "source_profile",
        "source_available_by_ms", "prepared_clock_before", "prepared_clock_after",
        "financial_authority", "original_commit_ack_verified"
    ]
    if set(header.keys()) != set(required_keys):
        raise ValueError()
    # schema
    if type(header["schema"]) is not int or header["schema"] != 2:
        raise ValueError()
    # kind
    if type(header["kind"]) is not str or header["kind"] != "actual_entry_finance_header_v2":
        raise ValueError()
    # financial_authority and original_commit_ack_verified must be False
    if header["financial_authority"] is not False or header["original_commit_ack_verified"] is not False:
        raise ValueError()
    # scope verification
    if type(header["scope"]) is not dict:
        raise ValueError()
    if day._scope_data(header["scope"]) != scope_sha:
        raise ValueError()
    # entry_id and position_id exactstr length 1..256 and match arguments
    for key, arg in (("entry_id", entry_id), ("position_id", position_id)):
        val = header[key]
        if type(val) is not str or not (1 <= len(val.encode('utf8')) <= 256) or val != arg:
            raise ValueError()
    # source_epoch exactint >=0 and matches argument
    se = header["source_epoch"]
    if type(se) is not int or se < 0 or se != source_epoch:
        raise ValueError()
    # request_root, computation_root, chain_root, entry_projection_sha256, source_profile hash checks
    for key in ("request_root", "computation_root", "chain_root", "entry_projection_sha256", "source_profile"):
        val = header[key]
        if type(val) is not str:
            raise ValueError()
        hash_text(val)  # will raise if not proper hash
    # computation_root must equal argument and be a hash
    if header["computation_root"] != computation_root:
        raise ValueError()
    # event_count exactint >=0
    ec = header["event_count"]
    if type(ec) is not int or ec < 0:
        raise ValueError()
    # source_available_by_ms exactint >0
    sab = header["source_available_by_ms"]
    if type(sab) is not int or sab <= 0:
        raise ValueError()
    # dict fields exactdict
    for key in ("entry_projection", "coverage", "economic_window", "anchor", "event_inventory"):
        if type(header[key]) is not dict:
            raise ValueError()
    # entry_pin and pid_pin exactlist len2, first int>=0, second hash str
    for key in ("entry_pin", "pid_pin"):
        val = header[key]
        if type(val) is not list or len(val) != 2:
            raise ValueError()
        if type(val[0]) is not int or val[0] < 0:
            raise ValueError()
        if type(val[1]) is not str:
            raise ValueError()
        hash_text(val[1])
    # event_inventory content validation
    ev_inv = header["event_inventory"]
    if set(ev_inv.keys()) != {"order", "event_count", "pass_highwater", "event_revision"}:
        raise ValueError()
    if type(ev_inv["order"]) is not str or ev_inv["order"] != "native_event_id_lexicographic_v1":
        raise ValueError()
    if type(ev_inv["event_count"]) is not int or ev_inv["event_count"] < 0 or ev_inv["event_count"] != ec:
        raise ValueError()
    if type(ev_inv["event_revision"]) is not int or ev_inv["event_revision"] < 0:
        raise ValueError()
    ph = ev_inv["pass_highwater"]
    if ec == 0:
        if ph is not None:
            raise ValueError()
    else:
        if type(ph) is not str or not (1 <= len(ph.encode('utf8')) <= 256):
            raise ValueError()
    # Verify projection digest matches sha256
    if digest(header["entry_projection"]) != header["entry_projection_sha256"]:
        raise ValueError()
    # Clock validation
    before = inventory.validate_inventory_clock_data(header["prepared_clock_before"])
    after = inventory.validate_inventory_clock_data(header["prepared_clock_after"])
    if after[0] < before[0] or after[1] < before[1]:
        raise ValueError()
    if sab < after[1]:
        raise ValueError()
    # Retain the immutable request PREIMAGE after its mutable Work retires.
    # Requestroot is identity DATA; it is not an authority/ACK constructor.
    request=header['request']
    request_fields={'schema','kind','scope_sha256','entry_id','position_id','computation_root',
        'chain_root','calculation_profile_sha256','selected_entry_pin','selected_pid_pin',
        'target_epoch','coverage_operation_id','issue_state_revision'}
    if (type(request) is not dict or set(request)!=request_fields
            or type(request['schema']) is not int or request['schema']!=2
            or type(request['kind']) is not str or request['kind']!='entry_binding_request_v2'
            or type(request['issue_state_revision']) is not int or request['issue_state_revision']<0
            or type(request['target_epoch']) is not int or request['target_epoch']!=source_epoch):
        raise ValueError('actual closed binding request required')
    for key in ('scope_sha256','computation_root','chain_root','calculation_profile_sha256','coverage_operation_id'):
        hash_text(request[key])
    for key in ('entry_id','position_id'):
        if type(request[key]) is not str or not 0<len(request[key].encode('utf8'))<=256:
            raise ValueError('actual binding request subject required')
    for key in ('selected_entry_pin','selected_pid_pin'):
        pin=request[key]
        if type(pin) is not list or len(pin)!=2 or type(pin[0]) is not int or pin[0]<0:
            raise ValueError('actual binding request pin required')
        hash_text(pin[1])
    if (digest(request)!=header['request_root'] or request['scope_sha256']!=scope_sha
            or request['entry_id']!=entry_id or request['position_id']!=position_id
            or request['computation_root']!=computation_root or request['chain_root']!=header['chain_root']
            or request['calculation_profile_sha256']!=header['source_profile']
            or request['selected_entry_pin']!=header['entry_pin'] or request['selected_pid_pin']!=header['pid_pin']
            or request['coverage_operation_id']!=header['coverage'].get('operation_id')):
        raise ValueError('actual request/header preimage binding differs')
    return header

def _validate_binding_witness_v2_data(witness, *, header, scope_sha, entry_id, position_id, source_epoch, computation_root, header_sha256, available_by_ms):
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import digest, hash_text
    # Validate header via existing strict validator
    header = _validate_binding_header_v2_data(
        header,
        scope_sha=scope_sha,
        entry_id=entry_id,
        position_id=position_id,
        source_epoch=source_epoch,
        computation_root=computation_root,
    )
    # Validate row header_sha256 format and consistency with header digest
    if type(header_sha256) is not str or hash_text(header_sha256) is None:
        raise ValueError('header_sha256 must be a lowercase SHA256 hex string')
    if digest(header) != header_sha256:
        raise ValueError('header_sha256 does not match digest of header')
    # Validate row available_by_ms
    if type(available_by_ms) is not int or available_by_ms <= 0:
        raise ValueError('available_by_ms must be a positive int')
    # Witness must be an exact dict with exact keys
    if type(witness) is not dict:
        raise ValueError('witness must be a dict')
    expected_keys = {
        'schema', 'kind', 'request_root', 'header_sha256', 'computation_root', 'chain_root',
        'source_epoch', 'scope_sha256', 'entry_id', 'position_id', 'clock_before',
        'clock_after', 'available_by_ms', 'final_step_number',
        'financial_authority', 'original_commit_ack_verified'
    }
    if set(witness.keys()) != expected_keys:
        raise ValueError('witness contains unexpected or missing keys')
    # schema must be exactint2
    if type(witness['schema']) is not int or witness['schema'] != 2:
        raise ValueError('schema must be int 2')
    # kind must be exact string
    if type(witness['kind']) is not str or witness['kind'] != 'actual_entry_finance_existing_header_read_v2':
        raise ValueError('kind must be exact string "actual_entry_finance_existing_header_read_v2"')
    # Validate SHA256 fields and cross‑references
    for f in ('request_root', 'header_sha256', 'computation_root', 'chain_root', 'scope_sha256'):
        val = witness[f]
        if type(val) is not str or hash_text(val) is None:
            raise ValueError(f'{f} must be a lower‑case SHA256 hex string')
    if witness['request_root'] != header['request_root']:
        raise ValueError('request_root does not match header')
    if witness['header_sha256'] != header_sha256:
        raise ValueError('header_sha256 does not match row header_sha256')
    if witness['computation_root'] != computation_root:
        raise ValueError('computation_root does not match row computation_root')
    if witness['chain_root'] != header['chain_root']:
        raise ValueError('chain_root does not match header')
    if witness['scope_sha256'] != scope_sha:
        raise ValueError('scope_sha256 does not match row scope_sha')
    # entry_id and position_id length checks and equality
    for key, arg in (('entry_id', entry_id), ('position_id', position_id)):
        val = witness[key]
        if type(val) is not str:
            raise ValueError(f'{key} must be a string')
        length = len(val.encode('utf-8'))
        if length < 1 or length > 256:
            raise ValueError(f'{key} UTF‑8 byte length must be 1..256')
        if val != arg:
            raise ValueError(f'{key} does not match row argument')
    # source_epoch equality and non‑negative
    if type(witness['source_epoch']) is not int or witness['source_epoch'] < 0 or witness['source_epoch'] != source_epoch:
        raise ValueError('source_epoch must be non‑negative int matching row')
    # final_step_number must be positive int
    if type(witness['final_step_number']) is not int or witness['final_step_number'] <= 0:
        raise ValueError('final_step_number must be a positive int')
    # authority flags must be explicit False
    if witness['financial_authority'] is not False:
        raise ValueError('financial_authority flag must be False')
    if witness['original_commit_ack_verified'] is not False:
        raise ValueError('original_commit_ack_verified flag must be False')
    # Validate clocks via inventory helper
    clock_before = inventory.validate_inventory_clock_data(witness['clock_before'])
    clock_after = inventory.validate_inventory_clock_data(witness['clock_after'])
    # after must be >= before on both bounds
    if clock_after[0] < clock_before[0] or clock_after[1] < clock_before[1]:
        raise ValueError('clock_after must not be earlier than clock_before')
    # before must be >= header's prepared_clock_after
    prepared = header['prepared_clock_after']
    if clock_before[0] < prepared[0] or clock_before[1] < prepared[1]:
        raise ValueError('clock_before must be on/after header prepared_clock_after')
    # available_by_ms consistency
    if (type(witness['available_by_ms']) is not int or witness['available_by_ms']<=0
            or witness['available_by_ms'] != available_by_ms):
        raise ValueError('available_by_ms must match row value')
    max_source = header['source_available_by_ms']
    if clock_after[1] > max_source:
        max_source = clock_after[1]
    if witness['available_by_ms'] != max_source:
        raise ValueError('available_by_ms does not equal max(source_available_by_ms, clock_after upper)')
    return witness


def _read_latest_binding_v2_db(conn,scope_sha,entry_id,*,as_of_ms=None):
    """Latest actual binding PK; malformed newest records never fall back."""
    import sqlite3
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import hash_text,digest
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual binding caller transaction required')
    hash_text(scope_sha)
    if type(entry_id) is not str or not 0<len(entry_id.encode('utf8'))<=256:
        raise ValueError('actual binding entry identity required')
    if as_of_ms is not None and (type(as_of_ms) is not int or as_of_ms<=0):
        raise ValueError('actual binding cutoff required')
    verify_schema_v2(conn)
    sql=('SELECT binding_sha256,scope_sha256,entry_id,'+
        "CASE WHEN typeof(position_id)='text' AND length(CAST(position_id AS BLOB)) BETWEEN 1 AND 256 THEN position_id END,"+
        'source_epoch,computation_root,header_sha256,'+
        "CASE WHEN typeof(header_body)='blob' AND length(header_body) BETWEEN 1 AND 262144 THEN header_body END,"+
        'read_witness_sha256,'+
        "CASE WHEN typeof(read_witness_body)='blob' AND length(read_witness_body) BETWEEN 1 AND 4096 THEN read_witness_body END,"+
        'available_by_ms FROM main.futrend_entry_finance_bindings_v2 '+
        'INDEXED BY idx_futrend_entry_binding_pit_v2 WHERE scope_sha256=? AND entry_id=?')
    params=(scope_sha,entry_id)
    if as_of_ms is not None:sql+=' AND available_by_ms<=?';params+=(as_of_ms,)
    row=conn.execute(sql+' ORDER BY available_by_ms DESC,binding_sha256 DESC LIMIT 1',params).fetchone()
    if row is None:return None
    (binding_sha,saved_scope,saved_entry,pid,epoch,calculation,header_sha,header_raw,
        witness_sha,witness_raw,available)=tuple(row)
    for value in (binding_sha,saved_scope,calculation,header_sha,witness_sha):hash_text(value)
    if type(saved_entry) is not str or saved_scope!=scope_sha or saved_entry!=entry_id:
        raise ValueError('actual binding SQL subject differs')
    header=inventory._unpack(header_raw,header_sha,262144)
    witness=inventory._unpack(witness_raw,witness_sha,4096)
    _validate_binding_witness_v2_data(witness,header=header,scope_sha=scope_sha,
        entry_id=entry_id,position_id=pid,source_epoch=epoch,computation_root=calculation,
        header_sha256=header_sha,available_by_ms=available)
    identity=dict(schema=2,kind='actual_entry_finance_binding_identity_v2',
        request_root=header['request_root'],header_sha256=header_sha,witness_sha256=witness_sha)
    if digest(identity)!=binding_sha:raise ValueError('actual binding identity differs')
    return dict(binding_sha256=binding_sha,scope_sha256=saved_scope,entry_id=saved_entry,
        position_id=pid,source_epoch=epoch,computation_root=calculation,header_sha256=header_sha,
        header=header,read_witness_sha256=witness_sha,witness=witness,available_by_ms=available,
        financial_authority=False,original_commit_ack_verified=False)


def _prepare_calculation_anchor_v2_data(conn,prepared,data,holds,runtime_scope,job):
    from core import futrend_cash_day_v4 as day, futrend_cash_publication_sql_v1 as publication
    from core import futrend_day_inventory_sql_v1 as inventory, futrend_native_terminal_v1 as terminal
    from core import futrend_allocation_dag_sql_v1 as dag
    entry=data['entry_projection'];coverage=data['coverage']
    members=entry.get('members')
    if type(members) is not list or not 1<=len(members)<=128:
        raise ValueError('actual entry native physical trade members required')
    first_trade=members[0].get('trade_id')
    if type(first_trade) is not int or first_trade<=0:
        raise ValueError('actual entry first SQL trade required')
    def read_anchor():
        day.assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared)
        symbol_row=conn.execute('SELECT symbol FROM main.trades WHERE id=?',(first_trade,)).fetchone()
        if symbol_row is None or type(symbol_row[0]) is not str:return None
        anchor=terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,
            symbol=symbol_row[0],entry_id=job['entry_id'])
        if anchor is None:return None
        raw=conn.execute('SELECT anchor_payload_sha256,anchor_body FROM main.futrend_native_terminal_anchors_v1 '
            'WHERE anchor_id=?',(anchor['anchor_id'],)).fetchone()
        if raw is None:return None
        day.assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared)
        return anchor,tuple(raw),symbol_row[0]
    found=inventory._clean_read(conn,read_anchor,holds)
    if found is None:return None
    anchor,anchor_pin,symbol=found
    if (anchor['position_id']!=data['position_id'] or anchor['entry_id']!=job['entry_id']
            or anchor['final_native_fill_ms']!=entry['terminal_fill_ms']
            or anchor['funding_until_ms']<anchor['final_native_fill_ms']
            or anchor_pin[0]!=anchor['anchor_payload_sha256']):
        raise ValueError('actual native terminal anchor/entry window differs')
    publication_prepared=publication._prepare_certified_totals_db(conn,anchor['publication_sha256'])
    publication_data=publication_prepared.data
    if (publication_data['header']['scope']!=runtime_scope
            or publication_data['header']['entry_id']!=job['entry_id']
            or publication_data['header']['position_id']!=data['position_id']
            or publication_data['header']['native_account_uid_sha256']!=coverage['native_uid_sha256']
            or publication_data['header']['source_windows']['funding_until_ms']!=anchor['funding_until_ms']
            or publication_data['summary']['totals_root']!=anchor['totals_root']):
        raise ValueError('actual entry terminal publication subject differs')
    def read_completion():
        publication._certified_totals_db(conn,publication_data,prepared=publication_prepared)
        row=conn.execute('SELECT completion_root,checkpoint_sha256 FROM main.futrend_cash_publication_completions_v4 '
            'WHERE publication_sha256=?',(anchor['publication_sha256'],)).fetchone()
        day.assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared)
        return None if row is None else tuple(row)
    completion_pin=inventory._clean_read(conn,read_completion,holds)
    if completion_pin!=(anchor['completion_root'],anchor['checkpoint_sha256']):
        raise ValueError('actual entry terminal completion SQL differs')
    completion=dag._read_actual_replay_values_db(conn,(anchor['completion_root'],))[0]
    if (type(completion) is not dict or set(completion)!={'schema','kind','publication_sha256','publication_root',
            'totals_root','physical_trade_keys','checkpoint_sha256'} or type(completion['schema']) is not int
            or completion['schema']!=4 or completion['kind']!='actual_physical_price_completion_v4'
            or completion['publication_sha256']!=anchor['publication_sha256']
            or completion['publication_root']!=publication_data['summary']['publication_root']
            or completion['totals_root']!=anchor['totals_root']
            or completion['checkpoint_sha256']!=anchor['checkpoint_sha256']):
        raise ValueError('actual native terminal completion node differs')
    expected_members=[(row['consumer_id'],row['trade_id'],row['original_payload_sha256']) for row in members]
    physical=completion['physical_trade_keys']
    if type(physical) is not list or len(physical)!=len(members) or len(set(expected_members))!=len(members):
        raise ValueError('actual terminal completed trade membership differs')
    actual_members=[]
    for row in physical:
        if (type(row) is not dict or set(row)!={'consumer_id','trade_key'} or type(row['trade_key']) is not dict
                or set(row['trade_key'])!={'trade_id','payload_sha256'}):
            raise ValueError('actual terminal completed trade key differs')
        actual_members.append((row['consumer_id'],row['trade_key']['trade_id'],row['trade_key']['payload_sha256']))
    if actual_members!=expected_members:raise ValueError('actual complete price/physical trade binding differs')
    if inventory._clean_read(conn,read_anchor,holds)!=found or inventory._clean_read(conn,read_completion,holds)!=completion_pin:
        raise ValueError('actual terminal anchor changed after completion decode')
    anchor_ref=dict(anchor_id=anchor['anchor_id'],anchor_payload_sha256=anchor['anchor_payload_sha256'],
        symbol=symbol,publication_sha256=anchor['publication_sha256'],completion_root=anchor['completion_root'],
        checkpoint_sha256=anchor['checkpoint_sha256'],totals_root=anchor['totals_root'],
        funding_until_ms=anchor['funding_until_ms'],final_native_fill_ms=anchor['final_native_fill_ms'],
        source_available_by_ms=anchor['source_available_by_ms'])
    return anchor_ref


def advance_actual_entry_finance_seal_db(host):
    """Original actor: finite calculation pages and two fresh binding turns."""
    import sys
    from core import futrend_day_inventory_sql_v1 as inventory, futrend_cash_day_v4 as day
    from core import futrend_cash_publication_sql_v1 as publication, futrend_allocation_dag_sql_v1 as dag
    from core import futrend_native_terminal_v1 as terminal, clock
    from trading.native_training_qualification import _origin
    conn,wrapper=inventory._actor(host)
    holds,witness,class_witness=inventory._bindings()
    scope,scope_sha=inventory._scope(host)
    if not inventory._clean_read(conn,lambda:day._actual_day_schema27_db(conn),holds):
        return _advance_actual_entry_finance_seal_v1_db(host)
    names=('_advance_entry_v2_db','_abort_stale_binding_v2_db','_entry_binding_inventory_boundary_v2_db','_prepare_calculation_anchor_v2_data',
        '_read_latest_binding_v2_db','_validate_binding_header_v2_data',
        '_validate_binding_witness_v2_data','_entry_write_transaction_db','verify_schema_v2')
    specs=[(sys.modules[__name__],name) for name in names]
    specs += [(day,name) for name in ('prepare_actual_entry_audit_pit_v2_db','entry_audit_prepared_v2_data',
        'assert_actual_entry_audit_pit_v2_db','read_actual_entry_audit_event_page_v2_db',
        '_read_binding_work_v2_db','_binding_work_v2_data','_prepare_day_json_node_v2',
        '_read_day_json_node_v2_db','_read_day_audit_fact_db','_day_cached_projection_data',
        '_prepare_day_audit_sources_data','_assert_day_audit_sources_data','_prepare_component_source_binding_v2_data')]
    specs += [(terminal,'read_actual_native_terminal_anchor_db'),
        (publication,'_prepare_certified_totals_db'),(publication,'_certified_totals_db'),
        (dag,'_read_actual_replay_values_db'),(dag,'_stage_replay_node_page_db'),
        (clock,'availability_time_interval_ms')]
    proofs=[];primary=None
    try:
        for module,name in specs:
            fn,proof=_origin(module.__name__,name)
            if getattr(module,name) is not fn or not proof.matches(fn):
                raise ValueError('actual entry V2 source differs')
            proofs.append((module,name,fn,proof))
        return _advance_entry_v2_db(host,conn,scope,scope_sha,holds)
    except BaseException as error:
        primary=error;raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('actual entry V2 cleanup unconfirmed')
            for module,name,fn,proof in proofs:
                if getattr(module,name) is not fn or not proof.matches(fn):
                    raise ValueError('actual entry V2 source changed')
            if inventory._scope(host)[0]!=scope:raise ValueError('actual entry V2 scope changed')
            inventory._identity(holds,class_witness);inventory._post_sources(conn,holds,witness)
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'Entry V2 source POST: ',failure)


def _advance_entry_v2_db(host,conn,scope,scope_sha,holds):
    import sys
    from core import futrend_cash_day_v4 as day, futrend_day_inventory_sql_v1 as inventory
    from core import futrend_allocation_dag_sql_v1 as dag, clock
    from trading.futrend_cash_batch_plan import digest
    frame=sys._getframe(1)
    try:
        if (frame.f_code is not advance_actual_entry_finance_seal_db.__code__
                or frame.f_globals is not globals() or frame.f_locals.get('host') is not host
                or frame.f_locals.get('conn') is not conn):
            raise ValueError('actual original entry V2 controller required')
    finally:del frame
    def read_job():
        state_row,state=day._read_day_audit_state_db(conn,scope_sha)
        if state is None or state.get('schema')!=2:return None
        active=state['binding_refresh']['active_entry_id']
        if active is not None:
            row,body=day._read_binding_work_v2_db(conn,scope_sha,active)
            return None if row is None else ('binding',active,row,body)
        selected=state['calc_selected_entry']
        if selected is None:return None
        row=conn.execute('SELECT fact_key,cause_epoch,operation_id,body_sha256,body FROM main.'+
            day.DAY_AUDIT_WORK+" WHERE scope_sha256=? AND fact_kind='seal' AND fact_key=?",
            (scope_sha,selected)).fetchone()
        if row is None:return None
        return 'seal',row[0],tuple(row[1:]),inventory._unpack(row[4],row[3],16384)
    job=inventory._clean_read(conn,read_job,holds)
    if job is None:return dict(status='entry_v2_idle',has_more=False,financial_authority=False)
    kind,entry_id,old,body=job
    if kind=='seal' and body.get('phase')=='COMPLETED':
        return dict(status='entry_v2_handoff_wait_poll',has_more=False,financial_authority=False)
    if kind=='binding':
        if body['step']['phase']=='ABORTED':
            return dict(status='entry_binding_retire_wait_poll',has_more=False,financial_authority=False)
        if body['step']['phase']=='HEADER_PREPARED' and _abort_stale_binding_v2_db(
                host,conn,scope,scope_sha,entry_id,old,body,holds):
            return dict(status='entry_binding_aborted',has_more=False,financial_authority=False)
        if body['step']['phase'] in ('SELECTED','DEFERRED') and inventory._clean_read(conn,
                lambda:_entry_binding_inventory_boundary_v2_db(conn,scope_sha),holds):
            return dict(status='entry_binding_inventory_boundary_wait_poll',has_more=False,financial_authority=False)
    before=inventory.validate_inventory_clock_data(clock.availability_time_interval_ms())
    prepared=day.prepare_actual_entry_audit_pit_v2_db(conn,runtime_scope=scope,entry_id=entry_id,as_of_ms=before[1])
    data=day.entry_audit_prepared_v2_data(prepared)
    if not data['audit_complete']:
        return dict(status='entry_v2_source_pending',has_more=False,
            pending_reasons=data['pending_reasons'],financial_authority=False)
    def assert_job():
        day.assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared)
        actual=conn.execute('SELECT cause_epoch,operation_id,body_sha256,body FROM main.'+
            day.DAY_AUDIT_WORK+' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',
            (scope_sha,kind,entry_id)).fetchone()
        if actual is None or tuple(actual)!=old:raise ValueError('actual entry V2 step preimage changed')
    def commit(new,*,pages=(),binding=None,delete=False):
        raw,sha=inventory._pack(new,16384) if not delete else (None,None)
        def write():
            assert_job()
            for page in pages:dag._stage_replay_node_page_db(conn,page)
            if binding is not None:
                conn.execute('INSERT INTO main.futrend_entry_finance_bindings_v2 VALUES(?,?,?,?,?,?,?,?,?,?,?)',binding)
            if delete:
                conn.execute('DELETE FROM main.'+day.DAY_AUDIT_WORK+
                    ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=? AND cause_epoch=? AND operation_id IS ? '
                    'AND body_sha256=? AND body=?',(scope_sha,kind,entry_id)+old)
            else:
                conn.execute('UPDATE main.'+day.DAY_AUDIT_WORK+' SET body_sha256=?,body=? '+
                    'WHERE scope_sha256=? AND fact_kind=? AND fact_key=? AND cause_epoch=? AND operation_id IS ? '
                    'AND body_sha256=? AND body=?',(sha,raw,scope_sha,kind,entry_id)+old)
            if conn.execute('SELECT changes()').fetchone()[0]!=1:
                raise ValueError('actual entry V2 full Work CAS failed')
            day.assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared)
        _entry_write_transaction_db(conn,write,holds)
    if kind=='binding':
        request=body['request'];step=body['step'];root=body['request_root']
        pins=data['pins']
        def abort(reason):
            new=day._binding_work_v2_data(request,root,phase='ABORTED',number=step['number']+1,abort_reason=reason)
            commit(new)
            return dict(status='entry_binding_aborted',has_more=False,financial_authority=False)
        if (data['source_epoch']!=request['target_epoch'] or data['position_id']!=request['position_id']
                or pins['entry_pin']!=request['selected_entry_pin'] or pins['pid_pin']!=request['selected_pid_pin']
                or data['coverage']['operation_id']!=request['coverage_operation_id']):
            return abort('CURRENT_BINDING_CHANGED')
        def completion_read():
            assert_job()
            _,entry=day._read_day_audit_fact_db(conn,scope_sha,'entry',entry_id)
            completed=entry['_day_component_v2']['completed_entry']
            if (completed is None or completed['completion_root']!=request['computation_root']
                    or completed['chain_root']!=request['chain_root']
                    or completed['source_profile']!=request['calculation_profile_sha256']):
                raise ValueError('actual entry completed calculation changed')
            return day._read_day_json_node_v2_db(conn,completed['completion_root'])
        completion=inventory._clean_read(conn,completion_read,holds)
        if step['phase'] in ('SELECTED','DEFERRED'):
            anchor=_prepare_calculation_anchor_v2_data(conn,prepared,data,holds,scope,dict(entry_id=entry_id))
            if anchor is None:return dict(status='entry_binding_anchor_pending',has_more=False,financial_authority=False)
            if anchor!=completion['anchor']:return abort('CURRENT_TERMINAL_CHANGED')
            after=inventory.validate_inventory_clock_data(clock.availability_time_interval_ms())
            header=dict(schema=2,kind='actual_entry_finance_header_v2',component_source_binding=data['component_source_binding'],request=request,request_root=root,scope=scope,
                entry_id=entry_id,position_id=data['position_id'],source_epoch=data['source_epoch'],
                computation_root=request['computation_root'],chain_root=request['chain_root'],
                event_count=pins['event_count'],event_inventory=completion['event_inventory'],
                entry_projection=data['entry_projection'],entry_projection_sha256=digest(data['entry_projection']),
                entry_pin=pins['entry_pin'],pid_pin=pins['pid_pin'],coverage=data['coverage'],
                economic_window=dict(entry_open_ms=data['entry_projection']['entry_open_ms'],
                    terminal_fill_ms=data['entry_projection']['terminal_fill_ms']),anchor=anchor,
                source_profile=request['calculation_profile_sha256'],
                source_available_by_ms=max(data['data_read_available_by_ms'],after[1],
                    completion['source_available_by_ms']),prepared_clock_before=list(before),prepared_clock_after=list(after),
                financial_authority=False,original_commit_ack_verified=False)
            _validate_binding_header_v2_data(header,scope_sha=scope_sha,entry_id=entry_id,
                position_id=data['position_id'],source_epoch=data['source_epoch'],computation_root=request['computation_root'])
            header_root,page=day._prepare_day_json_node_v2(header)
            new=day._binding_work_v2_data(request,root,phase='HEADER_PREPARED',number=step['number']+1,header_root=header_root)
            commit(new,pages=(page,))
            return dict(status='entry_binding_header_prepared',has_more=True,financial_authority=False)
        if step['phase']=='ABORTED':return dict(status='entry_binding_retire_wait_poll',has_more=False,financial_authority=False)
        if step['phase']!='HEADER_PREPARED':raise ValueError('actual binding phase differs')
        header=inventory._clean_read(conn,lambda:day._read_day_json_node_v2_db(conn,step['header_root']),holds)
        header_raw,header_sha=inventory._pack(header,262144)
        after=inventory.validate_inventory_clock_data(clock.availability_time_interval_ms())
        available=max(header['source_available_by_ms'],after[1])
        witness=dict(schema=2,kind='actual_entry_finance_existing_header_read_v2',request_root=root,
            header_sha256=header_sha,computation_root=request['computation_root'],chain_root=request['chain_root'],
            source_epoch=data['source_epoch'],scope_sha256=scope_sha,entry_id=entry_id,position_id=data['position_id'],
            clock_before=list(before),clock_after=list(after),available_by_ms=available,
            final_step_number=step['number']+1,financial_authority=False,original_commit_ack_verified=False)
        _validate_binding_witness_v2_data(witness,header=header,scope_sha=scope_sha,entry_id=entry_id,
            position_id=data['position_id'],source_epoch=data['source_epoch'],computation_root=request['computation_root'],
            header_sha256=header_sha,available_by_ms=available)
        witness_raw,witness_sha=inventory._pack(witness,4096)
        identity=digest(dict(schema=2,kind='actual_entry_finance_binding_identity_v2',request_root=root,
            header_sha256=header_sha,witness_sha256=witness_sha))
        values=(identity,scope_sha,entry_id,data['position_id'],data['source_epoch'],request['computation_root'],
            header_sha,header_raw,witness_sha,witness_raw,available)
        commit(body,binding=values,delete=True)
        return dict(status='entry_binding_real_read_witness_retained',has_more=False,financial_authority=False)
    # Persistent calculation is independent of inventory-only epoch turnover.
    # Every individual page still binds the fresh original PIT/E/source CAS.
    def subject_read():
        assert_job()
        _,entry=day._read_day_audit_fact_db(conn,scope_sha,'entry',entry_id)
        _,position=day._read_day_audit_fact_db(conn,scope_sha,'position',data['position_id'])
        return dict(entry_calc_root=entry['_day_component_v2']['calc_root'],
            pid_calc_root=position['_day_component_v2']['calc_root'],ledger_generation=entry['_day_component_v2']['ledger_generation'],
            source_profile=entry['_day_component_v2']['source_profile'],event_revision=data['pins']['event_revision'],
            event_count=data['pins']['event_count'],event_highwater=data['pins']['event_highwater'])
    subject=inventory._clean_read(conn,subject_read,holds)
    if body.get('schema')!=2 or body.get('subject')!=subject:
        body=dict(schema=2,kind='actual_entry_calculation_work_v2',entry_id=entry_id,subject=subject,
            phase='CALCULATING',number=0,after_event_id=None,chain_root=None,source_available_by_ms=0)
    page=inventory._clean_read(conn,lambda:day.read_actual_entry_audit_event_page_v2_db(
        conn,prepared=prepared,after_event_id=body['after_event_id'],limit=16),holds)
    rows=page['rows'];new=dict(body)
    if rows:
        selected=[]
        fields=('kind','scope','position_id','entry_id','economic_time_ms','native_uid_sha256','cash_record_id',
            'source_operation_id','original_result_seal','allocation_receipt_id','allocation_receipt_sha256',
            'closed_anchor_id','closed_generation','closed_result_id','original_result_root','closed_result_sha256',
            'applied_projection_sha256','applied_source_available_by_ms','retained_legacy_record_id')
        for value in rows:
            selected.append(dict(event_id=value['event_id'],event={key:value['event'].get(key) for key in fields},
                cache_revision=value['cache_revision'],cache_sha256=value['cache_sha256'],
                available_by_ms=value['available_by_ms'],inventory_first_available_by_ms=value['inventory_first_available_by_ms'],
                first_inventory_operation_id=value['first_inventory_operation_id'],evidence_kind=value['evidence_kind']))
        root,nodes=day._prepare_day_json_node_v2(dict(schema=2,kind='actual_entry_calculation_event_page_v2',
            subject=subject,previous_root=body['chain_root'],first_number=body['number']+1,events=selected))
        new.update(number=body['number']+len(rows),after_event_id=rows[-1]['event_id'],chain_root=root,
            source_available_by_ms=max([body['source_available_by_ms']]+[
                max(row['inventory_first_available_by_ms'],row['available_by_ms'] or 0) for row in rows]))
        if new['number']>subject['event_count']:raise ValueError('actual calculation event prefix exceeds PID')
        commit(new,pages=(nodes,))
        return dict(status='entry_calculation_event_page_retained',has_more=True,financial_authority=False)
    if (body['number']!=subject['event_count'] or body['after_event_id']!=subject['event_highwater'] or page['has_more']):
        raise ValueError('actual calculation complete PID prefix differs')
    anchor=_prepare_calculation_anchor_v2_data(conn,prepared,data,holds,scope,dict(entry_id=entry_id))
    if anchor is None:return dict(status='entry_calculation_anchor_pending',has_more=False,financial_authority=False)
    inventory_data=dict(order='native_event_id_lexicographic_v1',event_count=subject['event_count'],
        pass_highwater=subject['event_highwater'],event_revision=subject['event_revision'])
    completion=dict(schema=2,kind='actual_entry_finance_calculation_v2',scope=scope,entry_id=entry_id,
        position_id=data['position_id'],subject=subject,event_inventory=inventory_data,anchor=anchor,
        entry_projection=data['entry_projection'],chain_root=body['chain_root'],
        source_available_by_ms=max(body['source_available_by_ms'],anchor['source_available_by_ms'],data['data_read_available_by_ms']),
        financial_authority=False,original_commit_ack_verified=False)
    # The empty prefix has an explicit DATA root, never a fabricated event.
    pages=[]
    if completion['chain_root'] is None:
        empty,nodes=day._prepare_day_json_node_v2(dict(schema=2,kind='actual_entry_empty_calculation_prefix_v2',subject=subject))
        completion['chain_root']=empty;pages.append(nodes)
    root,nodes=day._prepare_day_json_node_v2(completion);pages.append(nodes)
    new.update(phase='COMPLETED',completion_root=root,chain_root=completion['chain_root'],
        source_profile=subject['source_profile'])
    commit(new,pages=pages)
    return dict(status='entry_calculation_completed_handoff',has_more=True,financial_authority=False)


def read_actual_entry_finance_header_v2_db(conn,*,runtime_scope,entry_id,as_of_ms):
    """Read the new current binding; never downgrade malformed V2 to V1."""
    import sys
    from core import futrend_cash_day_v4 as day, futrend_day_inventory_sql_v1 as inventory
    from core import futrend_allocation_dag_sql_v1 as dag, futrend_day_schema26 as schema
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.native_training_qualification import _origin
    factory,pin=_origin(day.__name__,'_day_source_owners_data')
    if factory is not day._day_source_owners_data or not pin.matches(factory):
        raise ValueError('actual entry read direct owner differs')
    owners=factory((sys.modules[__name__],day,inventory,dag,schema))
    try:
        schema.verify_futrend_day_schema27_db(conn)
        scope_sha=day._scope_data(runtime_scope)
        result=_read_latest_binding_v2_db(conn,scope_sha,entry_id,as_of_ms=as_of_ms)
        if result is None:return None
        header=result['header'];epoch=day.read_day_source_epoch_db(conn)
        if result['source_epoch']!=epoch:return None
        state_row,state=day._read_day_audit_state_db(conn,scope_sha)
        entry_row,entry=day._read_day_audit_fact_db(conn,scope_sha,'entry',entry_id)
        pid_row,pid=day._read_day_audit_fact_db(conn,scope_sha,'position',result['position_id'])
        if (state is None or state.get('schema')!=2 or entry is None or pid is None
                or day._entry_pending_financial_work_v2_db(conn,scope_sha)
                or state['change_cursor']!=epoch or not state['fact_backfill_complete']
                or state['component_schema_cookies']!=list(inventory._cookies(conn))):return None
        meta=entry.get('_day_component_v2');position_meta=pid.get('_day_component_v2')
        if (meta is None or position_meta is None or meta['ledger_generation']!=state['ledger_generation']
                or position_meta['ledger_generation']!=state['ledger_generation']
                or header['entry_pin']!=[entry_row[0],entry_row[-2]]
                or header['pid_pin']!=[pid_row[0],pid_row[-2]]):return None
        current_binding=day._prepare_component_source_binding_v2_data()
        if (not day._component_source_binding_matches_v2_data(header['component_source_binding'],current_binding)
                or state['component_profile']!=current_binding['controller_profile']
                or state['dependency_profile']!=current_binding['dependencies']
                or not all(day._component_profile_matches_v2_data(item,current_binding) for item in (meta,position_meta))):return None
        completed=meta['completed_entry']
        if completed is None or completed['completion_root']!=result['computation_root']:return None
        value=day._read_day_json_node_v2_db(conn,result['computation_root'])
        fields={'schema','kind','scope','entry_id','position_id','subject','event_inventory','anchor',
            'entry_projection','chain_root','source_available_by_ms','financial_authority','original_commit_ack_verified'}
        if (type(value) is not dict or set(value)!=fields or type(value['schema']) is not int or value['schema']!=2
                or value['kind']!='actual_entry_finance_calculation_v2' or value['scope']!=runtime_scope
                or value['entry_id']!=entry_id or value['position_id']!=result['position_id']
                or value['financial_authority'] is not False or value['original_commit_ack_verified'] is not False
                or value['chain_root']!=header['chain_root'] or value['event_inventory']!=header['event_inventory']
                or value['anchor']!=header['anchor'] or header['source_available_by_ms']<value['source_available_by_ms']):
            raise ValueError('actual entry calculation/header closure differs')
        subject=value['subject']
        if (subject['entry_calc_root']!=meta['calc_root'] or subject['pid_calc_root']!=position_meta['calc_root']
                or subject['ledger_generation']!=state['ledger_generation']
                or subject['event_revision']!=pid['event_revision'] or subject['event_count']!=pid['event_count']):return None
        matched=inventory.read_actual_inventory_match_v2_db(conn,runtime_scope=runtime_scope,
            operation_id=header['coverage']['operation_id'],as_of_ms=as_of_ms)
        if (matched is None or not matched['matched'] or header['coverage']['qualified'] is not True
                or matched['window']['completion']['native_uid_sha256']!=header['coverage']['native_uid_sha256']):return None
        return dict(result,schema=2,kind='actual_entry_finance_header_read_v2',
            run_sha256=result['computation_root'],calculation=value,
            seal=dict(schema=2,kind='actual_entry_calculation_completion_read_v2',
                event_count=subject['event_count'],event_chain_sha256=value['chain_root'],
                source_available_by_ms=header['source_available_by_ms']),financial_authority=False)
    finally:
        domain._check_direct_owners(owners,fresh=True)
        if factory is not day._day_source_owners_data or not pin.matches(factory):
            raise ValueError('actual entry read source changed')


def read_actual_entry_finance_event_page_v2_db(conn,*,computation_root,cursor_root=None,expected_end_number=None):
    """One bounded reverse-linked page. Consumers prove every contiguous page."""
    import sys
    from core import futrend_cash_day_v4 as day, futrend_allocation_dag_sql_v1 as dag
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.futrend_cash_batch_plan import hash_text
    from trading.native_training_qualification import _origin
    factory,pin=_origin(day.__name__,'_day_source_owners_data')
    if factory is not day._day_source_owners_data or not pin.matches(factory):raise ValueError('actual event page owner differs')
    owners=factory((sys.modules[__name__],day,dag))
    try:
        hash_text(computation_root)
        completion=day._read_day_json_node_v2_db(conn,computation_root)
        if completion.get('schema')!=2 or completion.get('kind')!='actual_entry_finance_calculation_v2':
            raise ValueError('actual entry calculation root required')
        total=completion['event_inventory']['event_count']
        if type(total) is not int or total<0:raise ValueError('actual entry event count required')
        end=total if expected_end_number is None else expected_end_number
        if type(end) is not int or not 0<=end<=total:raise ValueError('actual entry page end required')
        root=completion['chain_root'] if cursor_root is None else cursor_root;hash_text(root)
        if cursor_root is None and end!=total:raise ValueError('actual initial reverse page differs')
        page=day._read_day_json_node_v2_db(conn,root)
        if total==0:
            if page!=dict(schema=2,kind='actual_entry_empty_calculation_prefix_v2',subject=completion['subject']):
                raise ValueError('actual empty event prefix differs')
            return dict(events=[],next_cursor_root=None,next_end_number=0,financial_authority=False)
        if (type(page) is not dict or set(page)!={'schema','kind','subject','previous_root','first_number','events'}
                or type(page['schema']) is not int or page['schema']!=2
                or page['kind']!='actual_entry_calculation_event_page_v2' or page['subject']!=completion['subject']
                or type(page['events']) is not list or not 1<=len(page['events'])<=16
                or type(page['first_number']) is not int or page['first_number']<=0
                or page['first_number']+len(page['events'])-1!=end):
            raise ValueError('actual contiguous calculation page differs')
        next_end=page['first_number']-1
        if next_end==0:
            if page['previous_root'] is not None:raise ValueError('actual first calculation page has predecessor')
        else:hash_text(page['previous_root'])
        previous=None
        for value in page['events']:
            if type(value) is not dict or type(value.get('event_id')) is not str or not 0<len(value['event_id'].encode('utf8'))<=256:
                raise ValueError('actual native event page identity required')
            if previous is not None and value['event_id']<=previous:raise ValueError('actual event page order differs')
            previous=value['event_id']
        return dict(events=page['events'],next_cursor_root=page['previous_root'],next_end_number=next_end,financial_authority=False)
    finally:
        domain._check_direct_owners(owners,fresh=True)
        if factory is not day._day_source_owners_data or not pin.matches(factory):raise ValueError('actual event page source changed')


def _entry_binding_inventory_boundary_v2_db(conn,scope_sha):
    """Actual original producer boundary, before any new positive header."""
    from core import futrend_day_inventory_sql_v1 as inventory
    row=conn.execute('SELECT operation_id FROM main.'+inventory.OPERATIONS+
        ' WHERE scope_sha256=? ORDER BY sequence DESC LIMIT 1',(scope_sha,)).fetchone()
    if row is None:return False
    progress=inventory._progress(conn,row[0])
    if progress is None:return False
    state=inventory._unpack(progress[4],progress[3],16384)
    if state.get('phase')!=progress[1]:raise ValueError('actual inventory boundary progress differs')
    return (progress[1]=='uid_end' or progress[1]=='complete' and conn.execute(
        'SELECT 1 FROM main.'+inventory.WITNESSES+' WHERE operation_id=?',(row[0],)).fetchone() is None)


def _abort_stale_binding_v2_db(host,conn,scope,scope_sha,entry_id,old,body,holds):
    """Abort own stale prepared Work without manufacturing a positive PIT."""
    import sys
    from core import futrend_cash_day_v4 as day, futrend_day_inventory_sql_v1 as inventory
    from trading import allocation_domain_equivalence_v1 as domain
    frame=sys._getframe(1)
    try:
        if (frame.f_code is not _advance_entry_v2_db.__code__ or frame.f_globals is not globals()
                or frame.f_locals.get('host') is not host or frame.f_locals.get('conn') is not conn):
            raise ValueError('actual original binding abort caller required')
    finally:del frame
    sources=day._prepare_day_audit_sources_data()
    current_binding=day._prepare_component_source_binding_v2_data()
    def snapshot():
        epoch=day.read_day_source_epoch_db(conn);cookies=inventory._cookies(conn)
        row,state=day._read_day_audit_state_db(conn,scope_sha)
        if (state is None or state.get('scope')!=scope
                or state['binding_refresh']['active_entry_id']!=entry_id
                or state['binding_refresh']['active_request_root']!=body['request_root']):
            raise ValueError('actual binding request is not owned by current DAY state')
        request=body['request']
        pins=[]
        for kind,key in (('entry',entry_id),('position',request['position_id'])):
            value=conn.execute('SELECT revision,body_sha256 FROM main.'+day.DAY_AUDIT_FACTS+
                ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(scope_sha,kind,key)).fetchone()
            pins.append(None if value is None else list(value))
        stale=(request['target_epoch']!=epoch or pins!=[request['selected_entry_pin'],request['selected_pid_pin']]
            or state.get('coverage') is None or state['coverage']['operation_id']!=request['coverage_operation_id']
            or state['component_profile']!=current_binding['controller_profile']
            or state['dependency_profile']!=current_binding['dependencies'])
        return epoch,cookies,tuple(row),pins,stale
    try:
        before=inventory._clean_read(conn,snapshot,holds)
        if not before[-1]:return False
        new=day._binding_work_v2_data(body['request'],body['request_root'],phase='ABORTED',
            number=body['step']['number']+1,abort_reason='CURRENT_BINDING_CHANGED')
        raw,sha=inventory._pack(new,16384)
        def write():
            day._assert_day_audit_sources_data(sources)
            domain._check_direct_owners(sources[3])
            if snapshot()!=before or inventory._scope(host)[0]!=scope:
                raise ValueError('actual binding abort source/STATE CAS changed')
            row=conn.execute('SELECT cause_epoch,operation_id,body_sha256,body FROM main.'+day.DAY_AUDIT_WORK+
                " WHERE scope_sha256=? AND fact_kind='binding' AND fact_key=?",(scope_sha,entry_id)).fetchone()
            if row is None or tuple(row)!=old:raise ValueError('actual binding abort Work preimage changed')
            conn.execute('UPDATE main.'+day.DAY_AUDIT_WORK+' SET body_sha256=?,body=? WHERE scope_sha256=? '+
                "AND fact_kind='binding' AND fact_key=? AND cause_epoch=? AND operation_id IS ? AND body_sha256=? AND body=?",
                (sha,raw,scope_sha,entry_id)+old)
            if conn.execute('SELECT changes()').fetchone()[0]!=1:raise ValueError('actual binding abort full Work CAS failed')
            if snapshot()!=before or inventory._scope(host)[0]!=scope:
                raise ValueError('actual binding abort postimage source changed')
            day._assert_day_audit_sources_data(sources);domain._check_direct_owners(sources[3])
        _entry_write_transaction_db(conn,write,holds)
        return True
    finally:
        day._assert_day_audit_sources_data(sources);domain._check_direct_owners(sources[3],fresh=True)

