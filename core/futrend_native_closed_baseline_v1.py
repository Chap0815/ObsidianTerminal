"""Actual initial publication baseline for one native closed funding event."""


APPLIED_REVISIONS='futrend_native_closed_applied_revisions_v1'
APPLIED_HEADS='futrend_native_closed_applied_heads_v1'
APPLIED_WITNESSES='futrend_native_closed_applied_witnesses_v1'
APPLIED_TABLES=(APPLIED_REVISIONS,APPLIED_HEADS,APPLIED_WITNESSES)


def schema_statements_v1():
    """Uncomposed DDL draft; owner/schema migration and writer remain pending.

    An applied head is never itself an availability receipt.
    """
    return (
        '''CREATE TABLE futrend_native_closed_applied_revisions_v1 (
            anchor_id INTEGER NOT NULL REFERENCES futrend_native_terminal_anchors_v1(anchor_id),
            native_event_id TEXT NOT NULL CHECK(typeof(native_event_id)='text' AND length(CAST(native_event_id AS BLOB)) BETWEEN 1 AND 20),
            applied_generation INTEGER NOT NULL
                CHECK(typeof(applied_generation)='integer' AND applied_generation>0),
            scope_sha256 TEXT NOT NULL CHECK(typeof(scope_sha256)='text' AND length(scope_sha256)=64),
            position_id TEXT NOT NULL CHECK(typeof(position_id)='text' AND length(CAST(position_id AS BLOB)) BETWEEN 1 AND 20),
            closed_r1_revision INTEGER NOT NULL CHECK(typeof(closed_r1_revision)='integer' AND closed_r1_revision>0),
            closed_result_id INTEGER NOT NULL REFERENCES futrend_native_closed_allocation_results_v1(result_id),
            original_result_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            closed_result_sha256 TEXT NOT NULL CHECK(length(closed_result_sha256)=64),
            closed_allocation_receipt_id INTEGER NOT NULL CHECK(typeof(closed_allocation_receipt_id)='integer' AND closed_allocation_receipt_id>0),
            closed_allocation_receipt_sha256 TEXT NOT NULL CHECK(length(closed_allocation_receipt_sha256)=64),
            source_available_by_ms INTEGER NOT NULL CHECK(typeof(source_available_by_ms)='integer' AND source_available_by_ms>0),
            baseline_sha256 TEXT NOT NULL CHECK(length(baseline_sha256)=64),
            previous_projection_sha256 TEXT,projection_sha256 TEXT NOT NULL CHECK(length(projection_sha256)=64),
            projection_body BLOB NOT NULL CHECK(typeof(projection_body)='blob' AND length(projection_body)<=8388608),
            PRIMARY KEY(anchor_id,native_event_id,applied_generation),
            UNIQUE(anchor_id,native_event_id,closed_r1_revision),
            FOREIGN KEY(closed_result_id,anchor_id,native_event_id,closed_r1_revision)
                REFERENCES futrend_native_closed_allocation_results_v1(result_id,anchor_id,native_event_id,head_revision),
            FOREIGN KEY(closed_allocation_receipt_id,closed_result_id)
                REFERENCES futrend_native_closed_allocation_read_receipts_v1(receipt_id,result_id))''',
        '''CREATE TABLE futrend_native_closed_applied_heads_v1 (
            anchor_id INTEGER NOT NULL,native_event_id TEXT NOT NULL,applied_generation INTEGER NOT NULL,
            PRIMARY KEY(anchor_id,native_event_id),
            FOREIGN KEY(anchor_id,native_event_id,applied_generation)
                REFERENCES futrend_native_closed_applied_revisions_v1(anchor_id,native_event_id,applied_generation))''',
        '''CREATE TABLE futrend_native_closed_applied_witnesses_v1 (
            anchor_id INTEGER NOT NULL,native_event_id TEXT NOT NULL,applied_generation INTEGER NOT NULL,
            projection_sha256 TEXT NOT NULL CHECK(length(projection_sha256)=64),
            available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>0),
            PRIMARY KEY(anchor_id,native_event_id,applied_generation),
            FOREIGN KEY(anchor_id,native_event_id,applied_generation)
                REFERENCES futrend_native_closed_applied_revisions_v1(anchor_id,native_event_id,applied_generation))''',
        '''CREATE TRIGGER futrend_native_closed_applied_revisions_v1_actual BEFORE INSERT
            ON futrend_native_closed_applied_revisions_v1 WHEN NOT EXISTS(
            SELECT 1 FROM futrend_native_closed_allocation_results_v1 r
            JOIN futrend_native_closed_source_admissions_v1 a ON a.admission_id=r.admission_id
            JOIN futrend_native_closed_allocation_read_receipts_v1 q ON q.receipt_id=NEW.closed_allocation_receipt_id
            WHERE r.result_id=NEW.closed_result_id AND r.anchor_id=NEW.anchor_id AND r.native_event_id=NEW.native_event_id
                AND r.head_revision=NEW.closed_r1_revision AND r.result_root=NEW.original_result_root
                AND r.result_sha256=NEW.closed_result_sha256 AND a.scope_sha256=NEW.scope_sha256
                AND a.position_id=NEW.position_id AND q.result_id=r.result_id
                AND q.receipt_sha256=NEW.closed_allocation_receipt_sha256 AND NEW.source_available_by_ms>=q.available_by_ms)
            BEGIN SELECT RAISE(ABORT,'actual closed allocation result and read receipt required'); END''',
        "CREATE TRIGGER futrend_native_closed_applied_revisions_v1_no_update BEFORE UPDATE ON futrend_native_closed_applied_revisions_v1 BEGIN SELECT RAISE(ABORT,'immutable closed allocation revision'); END",
        "CREATE TRIGGER futrend_native_closed_applied_revisions_v1_no_delete BEFORE DELETE ON futrend_native_closed_applied_revisions_v1 BEGIN SELECT RAISE(ABORT,'immutable closed allocation revision'); END",
        '''CREATE TRIGGER futrend_native_closed_applied_revisions_v1_no_replace BEFORE INSERT ON futrend_native_closed_applied_revisions_v1
            WHEN EXISTS(SELECT 1 FROM futrend_native_closed_applied_revisions_v1 p WHERE p.anchor_id=NEW.anchor_id
                AND p.native_event_id=NEW.native_event_id AND (p.applied_generation=NEW.applied_generation OR p.closed_r1_revision=NEW.closed_r1_revision))
            BEGIN SELECT RAISE(ABORT,'closed allocation revision replacement prohibited'); END''',
        "CREATE TRIGGER futrend_native_closed_applied_heads_v1_no_delete BEFORE DELETE ON futrend_native_closed_applied_heads_v1 BEGIN SELECT RAISE(ABORT,'closed allocation head deletion prohibited'); END",
        '''CREATE TRIGGER futrend_native_closed_applied_heads_v1_step BEFORE UPDATE ON futrend_native_closed_applied_heads_v1
            WHEN NEW.anchor_id!=OLD.anchor_id OR NEW.native_event_id!=OLD.native_event_id
                OR NEW.applied_generation!=OLD.applied_generation+1
            BEGIN SELECT RAISE(ABORT,'closed allocation head must advance exactly one generation'); END''',
        '''CREATE TRIGGER futrend_native_closed_applied_heads_v1_first BEFORE INSERT ON futrend_native_closed_applied_heads_v1
            WHEN NEW.applied_generation!=1
            BEGIN SELECT RAISE(ABORT,'closed allocation head must start at generation one'); END''',
        '''CREATE TRIGGER futrend_native_closed_applied_heads_v1_no_replace BEFORE INSERT ON futrend_native_closed_applied_heads_v1
            WHEN EXISTS(SELECT 1 FROM futrend_native_closed_applied_heads_v1 p WHERE p.anchor_id=NEW.anchor_id AND p.native_event_id=NEW.native_event_id)
            BEGIN SELECT RAISE(ABORT,'closed allocation head replacement prohibited'); END''',
        "CREATE TRIGGER futrend_native_closed_applied_witnesses_v1_no_update BEFORE UPDATE ON futrend_native_closed_applied_witnesses_v1 BEGIN SELECT RAISE(ABORT,'immutable closed allocation read witness'); END",
        "CREATE TRIGGER futrend_native_closed_applied_witnesses_v1_no_delete BEFORE DELETE ON futrend_native_closed_applied_witnesses_v1 BEGIN SELECT RAISE(ABORT,'immutable closed allocation read witness'); END",
        '''CREATE TRIGGER futrend_native_closed_applied_witnesses_v1_actual BEFORE INSERT ON futrend_native_closed_applied_witnesses_v1
            WHEN NOT EXISTS(SELECT 1 FROM futrend_native_closed_applied_revisions_v1 r WHERE r.anchor_id=NEW.anchor_id
                AND r.native_event_id=NEW.native_event_id AND r.applied_generation=NEW.applied_generation
                AND r.projection_sha256=NEW.projection_sha256 AND NEW.available_by_ms>=r.source_available_by_ms)
            BEGIN SELECT RAISE(ABORT,'actual committed closed allocation projection required'); END''',
        '''CREATE TRIGGER futrend_native_closed_applied_witnesses_v1_ordered BEFORE INSERT ON futrend_native_closed_applied_witnesses_v1
            WHEN NEW.applied_generation>1 AND NOT EXISTS(SELECT 1 FROM futrend_native_closed_applied_witnesses_v1 p
                WHERE p.anchor_id=NEW.anchor_id AND p.native_event_id=NEW.native_event_id
                    AND p.applied_generation=NEW.applied_generation-1 AND p.available_by_ms<=NEW.available_by_ms)
            BEGIN SELECT RAISE(ABORT,'prior closed allocation witness required'); END''',
        '''CREATE TRIGGER futrend_native_closed_applied_witnesses_v1_no_replace BEFORE INSERT ON futrend_native_closed_applied_witnesses_v1
            WHEN EXISTS(SELECT 1 FROM futrend_native_closed_applied_witnesses_v1 p WHERE p.anchor_id=NEW.anchor_id
                AND p.native_event_id=NEW.native_event_id AND p.applied_generation=NEW.applied_generation)
            BEGIN SELECT RAISE(ABORT,'closed allocation witness replacement prohibited'); END''',
    )


def _schema_inventory_db(conn):
    rows=conn.execute('SELECT type,name,tbl_name,CASE WHEN sql IS NULL OR length(CAST(sql AS BLOB))<=32768 THEN sql END '
        'FROM main.sqlite_master WHERE tbl_name IN (?,?,?) ORDER BY type,name LIMIT 65',APPLIED_TABLES).fetchall()
    if len(rows)>64:raise ValueError('actual native closed Applied schema exceeds object bound')
    result=tuple(tuple(row) for row in rows)
    if any(any(type(value) is not str for value in row[:3]) or row[3] is None and row[0]!='index' for row in result):
        raise ValueError('actual bounded native closed Applied DDL required')
    return result


def verify_applied_schema_db(conn):
    """Check the exact separately administered Applied owner; never create it."""
    import sqlite3
    from trading.native_training_qualification import _origin
    from core import futrend_cash_day_v4 as day
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1
            or APPLIED_TABLES!=('futrend_native_closed_applied_revisions_v1',
                'futrend_native_closed_applied_heads_v1','futrend_native_closed_applied_witnesses_v1')):
        raise ValueError('actual native closed Applied schema snapshot required')
    schema,proof=_origin(__name__,'schema_statements_v1')
    inventory,inventory_proof=_origin(__name__,'_schema_inventory_db')
    extension,extension_proof=_origin(day.__name__,'verified_closed_applied_extensions_db')
    if (schema is not schema_statements_v1 or not proof.matches(schema)
            or inventory is not _schema_inventory_db or not inventory_proof.matches(inventory)
            or extension is not day.verified_closed_applied_extensions_db or not extension_proof.matches(extension)):
        raise ValueError('actual native closed Applied schema owner differs')
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    extensions=extension(conn)
    if type(extensions) is not tuple or len(extensions) not in (0,6):
        raise ValueError('actual closed Applied DAY extension inventory differs')
    from sqlite_safety import open_sqlite_schema_reference
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        for statement in schema():reference.execute(statement)
        expected=tuple(sorted((*_schema_inventory_db(reference),*extensions)))
        if _schema_inventory_db(conn)!=expected:raise ValueError('actual complete native closed Applied DDL differs')
    finally:reference.close()
    if (cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],conn.execute('PRAGMA temp.schema_version').fetchone()[0])
            or day.verified_closed_applied_extensions_db is not extension or not extension_proof.matches(extension)
            or not proof.matches(schema) or not inventory_proof.matches(inventory)):
        raise ValueError('actual native closed Applied schema changed')
    return True


def read_actual_native_closed_applied_head_db(conn, *, anchor_id, native_event_id):
    """Return one actual applied-head preimage; this is not an availability ACK."""
    import sqlite3
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(anchor_id) is not int or anchor_id<=0
            or type(native_event_id) is not str or not 1<=len(native_event_id.encode('utf8'))<=20):
        raise ValueError('actual native closed applied-head snapshot required')
    row=conn.execute('SELECT h.anchor_id,h.native_event_id,h.applied_generation,r.scope_sha256,r.position_id,r.closed_r1_revision,'
        'r.closed_result_id,r.original_result_root,r.closed_result_sha256,r.closed_allocation_receipt_id,r.closed_allocation_receipt_sha256,r.source_available_by_ms,r.baseline_sha256,'
        'r.previous_projection_sha256,r.projection_sha256,typeof(r.projection_body),length(r.projection_body) '
        'FROM main.futrend_native_closed_applied_heads_v1 h JOIN main.futrend_native_closed_applied_revisions_v1 r '
        'ON r.anchor_id=h.anchor_id AND r.native_event_id=h.native_event_id AND r.applied_generation=h.applied_generation '
        'WHERE h.anchor_id=? AND h.native_event_id=?',(anchor_id,native_event_id)).fetchone()
    if row is None:return None
    if row[15]!='blob' or type(row[16]) is not int or not 0<row[16]<=8388608:
        raise ValueError('actual native closed applied projection size differs')
    body=conn.execute('SELECT projection_body FROM main.futrend_native_closed_applied_revisions_v1 '
        'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',tuple(row[:3])).fetchone()
    if body is None or type(body[0]) is not bytes or len(body[0])!=row[16]:
        raise ValueError('actual native closed applied projection changed')
    return tuple(row[:15])+(body[0],)


def read_next_native_closed_applied_revision_db(conn, *, anchor_id, native_event_id, after_generation):
    """One indexed revision and optional real witness; never equate missing with zero."""
    import sqlite3
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(anchor_id) is not int or anchor_id<=0
            or type(native_event_id) is not str or not 1<=len(native_event_id.encode('utf8'))<=20
            or type(after_generation) is not int or after_generation<0):
        raise ValueError('actual native closed revision seek operands required')
    row=conn.execute('SELECT r.applied_generation,r.projection_sha256,r.source_available_by_ms,'
        'w.projection_sha256,w.available_by_ms,typeof(r.projection_body),length(r.projection_body) '
        'FROM main.futrend_native_closed_applied_revisions_v1 r LEFT JOIN main.futrend_native_closed_applied_witnesses_v1 w '
        'ON w.anchor_id=r.anchor_id AND w.native_event_id=r.native_event_id AND w.applied_generation=r.applied_generation '
        'WHERE r.anchor_id=? AND r.native_event_id=? AND r.applied_generation>? ORDER BY r.applied_generation LIMIT 1',
        (anchor_id,native_event_id,after_generation)).fetchone()
    if row is None:return None
    if (type(row[0]) is not int or row[0]!=after_generation+1 or row[5]!='blob'
            or type(row[6]) is not int or not 0<row[6]<=8388608):
        raise ValueError('actual native closed revision sequence/size differs')
    if row[3] is not None and (row[3]!=row[1] or type(row[4]) is not int or row[4]<row[2]):
        raise ValueError('actual native closed revision witness differs')
    body=conn.execute('SELECT projection_body FROM main.futrend_native_closed_applied_revisions_v1 '
        'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',(anchor_id,native_event_id,row[0])).fetchone()
    if body is None or type(body[0]) is not bytes or len(body[0])!=row[6]:
        raise ValueError('actual native closed revision preimage differs')
    return dict(generation=row[0],projection_sha256=row[1],source_available_by_ms=row[2],
        witness_available_by_ms=row[4],projection_body=body[0])


def validate_native_closed_applied_head_data(raw, *, baseline):
    """Decode one bounded applied preimage outside SQL/State transactions.

    This validates the stored DATA relationship only. The enclosing caller
    must still validate the actual Closed4 result/receipt owner and fresh CAS.
    """
    import hashlib,json
    from trading.futrend_cash_batch_plan import canonical,digest,hash_text
    if type(raw) is not tuple or len(raw)!=16 or type(baseline) is not dict:
        raise ValueError('actual closed applied preimage required')
    (anchor_id,event_id,generation,scope_sha,position_id,revision,result_id,result_root,result_sha,
        receipt_id,receipt_sha,available,baseline_sha,previous_sha,projection_sha,body)=raw
    anchor=baseline['anchor']
    if (type(anchor_id) is not int or anchor_id!=anchor['anchor_id'] or event_id!=baseline['native_event_id']
            or type(generation) is not int or generation<=0 or scope_sha!=anchor['scope_sha256']
            or position_id!=anchor['position_id'] or type(revision) is not int or revision<=0
            or type(result_id) is not int or result_id<=0
            or type(receipt_id) is not int or receipt_id<=0 or type(available) is not int
            or available<baseline['source_available_by_ms']
            or baseline_sha!=digest(baseline) or type(body) is not bytes or len(body)>8388608):
        raise ValueError('actual closed applied subject/baseline differs')
    for value in (result_root,result_sha,receipt_sha,baseline_sha,projection_sha):hash_text(value)
    if previous_sha is not None:hash_text(previous_sha)
    if (generation==1)!=(previous_sha is None):raise ValueError('actual closed applied predecessor differs')
    projection=json.loads(body)
    if (canonical(projection,8388608)!=body or hashlib.sha256(body).hexdigest()!=projection_sha
            or type(projection) is not dict or projection.get('schema')!=1
            or projection.get('kind')!='native_closed_settlement_projection_data_v1'
            or projection.get('status')!='unpublished_data' or projection.get('authority') is not False
            or projection.get('entry_id')!=anchor['entry_id'] or projection.get('event_id')!=event_id
            or projection.get('current_result_sha256')!=result_sha
            or projection.get('source_available_by_ms')!=available):
        raise ValueError('actual closed applied projection DATA differs')
    original_member=baseline['original_member']
    if original_member is not None and original_member.get('legacy_event_record_id') is not None:
        raise ValueError('retained legacy event cannot become a second native correction')
    if generation==1:
        original=baseline['original_result']
        expected_previous=None if original is None else digest(original)
        if projection.get('previous_result_sha256')!=expected_previous:
            raise ValueError('actual first closed revision does not use original baseline')
    return dict(anchor_id=anchor_id,native_event_id=event_id,generation=generation,
        scope_sha256=scope_sha,position_id=position_id,closed_r1_revision=revision,
        result_id=result_id,result_root=result_root,result_sha256=result_sha,closed_receipt_id=receipt_id,
        closed_receipt_sha256=receipt_sha,source_available_by_ms=available,
        baseline_sha256=baseline_sha,previous_projection_sha256=previous_sha,
        projection_sha256=projection_sha,projection=projection)


def read_actual_native_closed_baseline(host, *, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, native_event_id):
    """Read immutable original membership and its real R1/receipt lineage.

    No newer head is applied here. Every SQL read owns its real connection and
    each DAG lookup runs idle; the caller must later CAS the actual anchor,
    current closed subject and last-applied revision in its own writer.
    """
    import hashlib
    from core import database as db, futrend_cash_publication_sql_v1 as publication
    from core import futrend_native_terminal_v1 as terminal
    from core import futrend_allocation_native_batches_v2 as native_owner
    from core import futrend_allocation_dag_sql_v1 as dag
    from core import futrend_allocation_sql_v3 as allocation
    from core import futrend_allocation_prefix_epoch_v1 as prefix_owner
    from core import funding_settlement_cash_sql_v2 as money
    from trading import funding_allocation_v3_r1 as r1
    from trading import futrend_cash_batch_plan as plan
    from trading import futrend_cash_commit_recovery as recovery
    from trading import futures_physical_close_pending as physical
    from trading.futrend_cash_batch_plan import digest, hash_text
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.native_training_qualification import _origin
    if type(native_event_id) is not str or not 1<=len(native_event_id.encode('utf8'))<=20:
        raise ValueError('actual bounded native event ID required')
    specs=((db,'get_connection'),(db,'_retire_failed_native_publication_connection_db'),
        (db,'_rollback_transaction_preserving'),(terminal,'read_actual_native_terminal_anchor_db'),
        (publication,'verify_schema23'),(publication,'_prepare_certified_totals_db'),
        (publication,'_certified_totals_db'),(publication,'_event_rows_data'),
        (publication,'_cash_receipt_data'),(publication,'_full_result_data'),
        (publication,'_blob'),(publication,'_native_source_post_cleanup_clear'),
        (native_owner,'_actual_native_handle_db'),(native_owner,'_read_original_result_seal_data'),
        (native_owner,'_validate_original_result_components_data'),(allocation,'_typed_sql_row'),
        (allocation,'_resolution_semantics'),(money,'_allocation_vector'),(money,'_owner'),
        (r1,'rational'),(plan,'digest'),(plan,'hash_text'),(plan,'canonical'),
        (plan,'physical_set_sha256'),(physical,'validate_physical_pending'),
        (recovery,'_require_worker_context'),(dag,'read_prefix_sequence_event_handle_db'),
        (prefix_owner,'_registration_index'))
    functions=[]
    for module,name in specs:
        function,proof=_origin(module.__name__,name)
        if getattr(module,name) is not function or not proof.matches(function):
            raise ValueError('actual native baseline owner differs')
        functions.append((function,proof))
    if digest is not plan.digest or hash_text is not plan.hash_text or _require_worker_context is not recovery._require_worker_context:
        raise ValueError('actual native baseline local source owners differ')
    hash_text(expected_anchor_sha256);_require_worker_context(host,runtime_scope)
    conn=db.get_connection()
    if conn.in_transaction:raise ValueError('actual idle native baseline connection required')
    cleanup_confirmed=True
    def anchor_read():
        value=terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,symbol=symbol,entry_id=entry_id)
        if value is None or value['anchor_payload_sha256']!=expected_anchor_sha256:
            raise ValueError('actual native baseline anchor differs')
        return value
    def close_read():
        if publication.verify_schema23(conn) is not True:raise ValueError('actual native baseline schema differs')
        index=prefix_owner._registration_index(conn,publication.MEMBERS,
            ('publication_sha256','native_event_id'),unique=True)
        return anchor_read(),index
    try:
        anchor,member_index=publication._read_transaction(conn,close_read)
        prepared=publication._prepare_certified_totals_db(conn,anchor['publication_sha256'])
        data=prepared.data;header=data['header'];summary=data['summary']
        if (header['scope']!=runtime_scope or header['entry_id']!=entry_id or header['symbol']!=symbol
                or header['position_id']!=anchor['position_id'] or header['physical_set_sha256']!=anchor['physical_set_sha256']
                or summary['publication_sha256']!=anchor['publication_sha256']
                or summary['publication_root']!=prepared.pins[1][0] or summary['totals_root']!=anchor['totals_root']
                or header['native_sequence_root']!=anchor['native_sequence_root'] or header['native_count']!=anchor['native_count']):
            raise ValueError('actual full original native baseline publication differs')
        if physical.FIELD!='futures_physical_close_pending_v1':
            raise ValueError('actual original physical field identity differs')
        producer=header['producer_row']
        carrier=physical.validate_physical_pending(producer[physical.FIELD],row=producer,bot_name='FUTREND',
            mode_is_sim=False,symbol=symbol,runtime_scope=runtime_scope)
        if (carrier['entry_id']!=entry_id or carrier['physical_revision']!=anchor['terminal_physical_revision']
                or plan.physical_set_sha256(carrier)!=anchor['physical_set_sha256'] or not carrier['fragments']):
            raise ValueError('actual baseline publication physical producer differs')
        consumer_ids=[fragment['consumer_id'] for fragment in carrier['fragments']]
        if len(consumer_ids)>128 or len(set(consumer_ids))!=len(consumer_ids):
            raise ValueError('actual baseline complete physical consumers differ')
        columns=('publication_sha256','native_index','native_index_version','native_event_id','source_operation_id',
            'source_input_root','cash_record_id','cash_receipt_id','scope_sha256','position_id','head_revision',
            'result_root','allocation_receipt_id','legacy_event_record_id','member_body','member_sha256')
        def snapshot():
            if anchor_read()!=anchor:raise ValueError('actual native baseline anchor changed')
            publication._certified_totals_db(conn,data,prepared=prepared)
            row=conn.execute('SELECT '+','.join(columns)+' FROM main.'+publication.MEMBERS+
                ' INDEXED BY "'+member_index.replace('"','""')+'" '+
                ' WHERE publication_sha256=? AND native_event_id=?',(anchor['publication_sha256'],native_event_id)).fetchone()
            return None if row is None else tuple(row)
        member_row=publication._read_transaction(conn,snapshot)
        # This actual sealed NativeIndex2 is independently checked even when
        # the member table contains no matching ID; no MAX/empty-page inference.
        index_handle=dag.read_prefix_sequence_event_handle_db(conn,header['native_sequence_root'],
            header['native_count'],native_event_id)
        if member_row is None:
            if index_handle is not None:raise ValueError('actual complete publication omitted native member')
            if publication._read_transaction(conn,snapshot) is not None:
                raise ValueError('actual native baseline membership changed')
            result=dict(schema=1,kind='actual_native_closed_baseline_v1',status='original_event_absent',
                anchor=anchor,native_event_id=native_event_id,publication_sha256=anchor['publication_sha256'],
                native_count=header['native_count'],native_sequence_root=header['native_sequence_root'],
                physical_consumer_ids=consumer_ids,original_member=None,original_result=None,
                source_available_by_ms=summary['source_available_by_ms'])
        else:
            raw=member_row[14];member=publication._blob(raw,32768)
            names=('publication_sha256','native_index','native_index_version','native_event_id','source_operation_id',
                'source_input_root','cash_record_id','cash_receipt_id','scope_sha256','position_id','head_revision',
                'result_root','allocation_receipt_id','legacy_event_record_id')
            if (hashlib.sha256(raw).hexdigest()!=member_row[15] or member.get('schema')!=4
                    or member.get('kind')!='actual_native_publication_member_v4'
                    or tuple(member.get(name) for name in names)!=member_row[:14]
                    or member['scope_sha256']!=digest(runtime_scope) or member['position_id']!=anchor['position_id']
                    or member['source_operation_id']!=header['source_operation_id']
                    or type(member['native_index']) is not int or not 0<=member['native_index']<header['native_count']
                    or index_handle!={'ref':member['source_input_root']}):
                raise ValueError('actual original publication member projection differs')
            handle,native=native_owner._actual_native_handle_db(conn,header['source_manifest'],member['native_index'],native_event_id)
            if handle!=index_handle:raise ValueError('actual original ordinal/native membership differs')
            rows=publication._event_rows_data(conn,scope_sha256=member['scope_sha256'],position_id=member['position_id'],
                native_uid=header['native_account_uid_sha256'],operation=header['source_operation_id'],event_id=native_event_id)
            cash,cash_receipt=publication._cash_receipt_data(rows,operation=header['source_operation_id'],
                native_uid=header['native_account_uid_sha256'],position_id=member['position_id'],native=native)
            if (rows['cash'][0]!=member['cash_record_id'] or rows['cash'][2]!=member['cash_sha256']
                    or cash_receipt[0]!=member['cash_receipt_id'] or cash_receipt[7]!=member['cash_receipt_sha256']):
                raise ValueError('actual original member cash/receipt differs')
            previous_result=None;allocation_available=0
            if member['legacy_event_record_id'] is not None:
                if rows['cash'][4]!=member['legacy_event_record_id'] or rows['cash'][5]!='retained_legacy_reference':
                    raise ValueError('actual original retained legacy economic owner differs')
            else:
                if rows['cash'][4] is not None or rows['cash'][5]!='native_cash_v2':
                    raise ValueError('actual original native economic owner differs')
                identity=(member['scope_sha256'],member['position_id'],native_event_id,member['head_revision'])
                def old_head():
                    head=conn.execute('SELECT '+','.join(publication.HEAD_COLUMNS)+' FROM main.futrend_allocation_revisions_v4 '
                        'WHERE scope_sha256=? AND position_id=? AND native_event_id=? AND revision=?',identity).fetchone()
                    components=tuple(conn.execute('SELECT '+','.join(publication.COMPONENT_COLUMNS)+
                        ' FROM main.futrend_allocation_components_v4 WHERE scope_sha256=? AND position_id=? '
                        'AND native_event_id=? AND revision=? ORDER BY consumer_id LIMIT 130',identity).fetchall())
                    receipt=conn.execute('SELECT receipt_id,source_admission_id,kind,available_lower_ms,available_by_ms,'
                        'vector_sha256,original_result_sha256,original_result_root,receipt_body,receipt_sha256 '
                        'FROM main.'+money.ALLOCATION_RECEIPT+' WHERE receipt_id=?',(member['allocation_receipt_id'],)).fetchone()
                    return head,components,receipt
                head,components,receipt=publication._read_transaction(conn,old_head)
                if head is None or receipt is None:raise ValueError('actual original R1 head/receipt missing')
                rows=dict(rows,head=tuple(head),components=tuple(tuple(x) for x in components),allocation_receipt=tuple(receipt))
                sealed,actual_receipt=publication._full_result_data(conn,rows,cash=cash)
                if (sealed['row'][8]!=member['result_root'] or sealed['row'][4]!=member['result_sha256']
                        or actual_receipt[0]!=member['allocation_receipt_id']
                        or actual_receipt[9]!=member['allocation_receipt_sha256']):
                    raise ValueError('actual original full R1 seal/receipt differs from member')
                previous_result=sealed['result'];allocation_available=actual_receipt[4]
            if member['source_available_by_ms']!=max(cash_receipt[5],header['source_available_by_ms'],allocation_available):
                raise ValueError('actual original member availability differs')
            if publication._read_transaction(conn,snapshot)!=member_row:
                raise ValueError('actual original member changed during baseline read')
            result=dict(schema=1,kind='actual_native_closed_baseline_v1',status='original_event_retained',
                anchor=anchor,native_event_id=native_event_id,publication_sha256=anchor['publication_sha256'],
                native_count=header['native_count'],native_sequence_root=header['native_sequence_root'],
                physical_consumer_ids=consumer_ids,original_member=member,original_result=previous_result,
                source_available_by_ms=member['source_available_by_ms'])
        _require_worker_context(host,runtime_scope)
        if not publication._native_source_post_cleanup_clear(conn):
            raise RuntimeError('actual native baseline cleanup unconfirmed')
        if physical.FIELD!='futures_physical_close_pending_v1' or any(not proof.matches(function) for function,proof in functions):
            raise ValueError('actual native baseline source changed')
        return result
    except BaseException as error:
        needs_retire=False
        try:
            if conn.in_transaction:
                needs_retire=db._rollback_transaction_preserving(conn,error,'native closed baseline') is not True
        except BaseException as cleanup:
            needs_retire=True
            try:BaseException.add_note(error,'Native closed baseline rollback: '+type(cleanup).__name__)
            except BaseException:pass
        if needs_retire:
            try:
                if db._retire_failed_native_publication_connection_db(conn,error) is not True:cleanup_confirmed=False
            except BaseException as cleanup:
                cleanup_confirmed=False
                try:BaseException.add_note(error,'Native closed baseline retirement: '+type(cleanup).__name__)
                except BaseException:pass
        if not cleanup_confirmed:
            try:BaseException.add_note(error,'Native closed baseline cleanup unconfirmed; source POST skipped')
            except BaseException:pass
        raise


def prepare_actual_native_closed_application(host, *, current_read, _actor_frame=None):
    """Prepare DATA from the active original actor; this is no write grant."""
    import sys
    from core import database as db, futrend_cash_publication_sql_v1 as publication
    from core import futrend_native_closed_allocation_v1 as closed
    from core import futrend_cash_day_v4 as day, futrend_day_inventory_sql_v1 as inventory
    from core import futrend_day_schema26 as day_schema, futrend_entry_finance_seal_v1 as entry_seal
    from trading import futrend_native_closed_settlement_v1 as settlement
    from trading.futrend_cash_batch_plan import canonical,digest
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.native_training_qualification import _origin
    from trading import futrend_cash_batch_plan as plan, futrend_cash_commit_recovery as recovery
    specifications=((db,'get_connection'),(publication,'_read_transaction'),
        (publication,'_native_source_post_cleanup_clear'),(publication,'_verify_temporary_sql_profile_db'),
        (closed,'verify_schema25_db'),
        (closed,'_closed_phase_check'),(closed,'_closed_subject_snapshot_db'),
        (closed,'prepare_historical_native_closed_result_read_db'),
        (settlement,'project_native_closed_settlement_data'),(plan,'canonical'),(plan,'digest'),
        (recovery,'_require_worker_context'),
        (sys.modules[__name__],'read_actual_native_closed_baseline'),
        (sys.modules[__name__],'read_actual_native_closed_applied_head_db'),
        (sys.modules[__name__],'validate_native_closed_applied_head_data'),
        (sys.modules[__name__],'verify_applied_schema_db'),
        (sys.modules[__name__],'schema_statements_v1'),(sys.modules[__name__],'_schema_inventory_db'))
    day_specs=((day,'verified_closed_applied_extensions_db'),(day,'_verified_closed_day_extensions_db'),
        (day,'_verified_day_extensions_for_tables_db'),(day,'day_coverage_schema_records_v1'),
        (day,'verify_day_coverage_schema_db'),(day,'read_day_source_epoch_db'),
        (inventory,'_constants'),(inventory,'schema_records_v1'),(inventory,'verify_inventory_schema_db'),
        (day_schema,'verify_futrend_day_schema26_db'),
        (entry_seal,'schema_records_v1'),(entry_seal,'verify_schema_v1'))
    specifications=specifications+day_specs
    bound=[]
    for module,name in specifications:
        function,proof=_origin(module.__name__,name)
        if function is not getattr(module,name) or not proof.matches(function):
            raise ValueError('actual native closed application source differs')
        bound.append((module,name,function,proof))
    if canonical is not plan.canonical or digest is not plan.digest or _require_worker_context is not recovery._require_worker_context:
        raise ValueError('actual native closed application local source differs')
    day_identity=tuple((module.__name__,module,name,function,function.__code__,function.__globals__,proof)
        for module,name,function,proof in bound if (module,name) in day_specs)
    if (len(day_identity)!=len(day_specs) or any(function.__defaults__ is not None
            or function.__kwdefaults__ is not None or function.__closure__ is not None
            for _,_,_,function,_,_,_ in day_identity)):
        raise ValueError('actual DAY Applied PRE identity profile differs')
    day_constants=tuple((module,name,getattr(module,name)) for module,names in (
        (day,('NATIVE_DAY','PRICE_DAY','DAY_EPOCH','DAY_CASH_EVENT_INDEX','DAY_CASH_ADMISSION_INDEX',
            'DAY_SNAPSHOTS','DAY_SNAPSHOT_WITNESSES','DAY_CHANGES','DAY_AUDIT_STATE','DAY_AUDIT_FACTS',
            'DAY_AUDIT_WORK','DAY_AUDIT_TOTALS','PUBLICATIONS','MEMBERS','TRADES','NATIVE_COLUMNS','PRICE_COLUMNS')),
        (inventory,('OPERATIONS','PROGRESS','OBSERVATIONS','MEMBERS','COMPLETIONS','WITNESSES',
            'ORDER_JOBS','ORDER_SUBJECTS','TABLES','PHASES','MAX_BODY')),
        (entry_seal,('DAY_ENTRY_RUNS','DAY_ENTRY_EVENTS','DAY_ENTRY_SEALS','DAY_ENTRY_WITNESSES')))
        for name in names)
    actor,actor_proof=_origin(closed.__name__,'advance_actual_native_closed_allocation_db')
    caller=sys._getframe(1)
    frame=caller if _actor_frame is None else _actor_frame
    if (_actor_frame is not None and (caller.f_code is not apply_actual_native_closed_result.__code__
            or caller.f_globals is not apply_actual_native_closed_result.__globals__
            or caller.f_back is not frame)):
        raise ValueError('actual immediate closed application writer required')
    local=frame.f_locals
    if (type(current_read) is not dict or actor is not closed.advance_actual_native_closed_allocation_db or not actor_proof.matches(actor)
            or frame.f_code is not actor.__code__ or frame.f_globals is not actor.__globals__
            or local.get('host') is not host or local.get('current_read') is not current_read
            or local.get('result_id')!=current_read.get('result_id')
            or local.get('admission_id')!=current_read.get('admission_id')
            or local.get('selected_event') is None or local.get('phase') is None):
        raise ValueError('actual active native closed actor and CurrentRead required')
    scope=local['runtime_scope'];symbol=local['symbol'];expected=local['expected_anchor'];conn=local['conn']
    if (type(current_read) is not dict or current_read.get('schema')!=1
            or current_read.get('kind')!='actual_native_closed_result_read_data_v1'
            or type(expected) is not dict or current_read.get('anchor')!=expected
            or conn is not db.get_connection() or conn.in_transaction):
        raise ValueError('actual idle closed CurrentRead subject differs')
    _require_worker_context(host,scope)
    phase=local['phase'];selected_event=local['selected_event']
    closed._closed_phase_check(phase,host,symbol,expected)
    if (type(selected_event) is not dict
            or selected_event.get('result_root')!=current_read['result_root']
            or canonical(selected_event.get('result'),8388608)!=canonical(current_read['result'],8388608)
            or canonical(selected_event.get('native'))!=canonical(current_read['native_payment'])):
        raise ValueError('actual generator selected event differs from current receipt')
    baseline=read_actual_native_closed_baseline(host,runtime_scope=scope,symbol=symbol,
        entry_id=expected['entry_id'],expected_anchor_sha256=expected['anchor_payload_sha256'],
        native_event_id=current_read['native_payment']['event_id'])
    if (baseline['anchor']!=expected or digest(baseline)!=current_read['baseline_sha256']
            or canonical(baseline)!=canonical(current_read['baseline_data'])):
        raise ValueError('actual original native baseline and admitted baseline differ')
    def snapshot():
        publication._verify_temporary_sql_profile_db(conn)
        if closed.verify_schema25_db(conn) is not True or verify_applied_schema_db(conn) is not True:
            raise ValueError('actual native closed Applied schema differs')
        cookie=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
        raw=read_actual_native_closed_applied_head_db(conn,anchor_id=expected['anchor_id'],
            native_event_id=baseline['native_event_id'])
        head=conn.execute('SELECT head_revision,result_id FROM main.futrend_native_closed_allocation_heads_v1 '
            'WHERE anchor_id=? AND native_event_id=?',(expected['anchor_id'],baseline['native_event_id'])).fetchone()
        receipt=conn.execute('SELECT result_id,receipt_sha256,available_by_ms FROM main.futrend_native_closed_allocation_read_receipts_v1 '
            'WHERE receipt_id=?',(current_read['allocation_receipt_id'],)).fetchone()
        anchor_row=conn.execute('SELECT anchor_id,scope_sha256,entry_id,position_id,symbol,anchor_payload_sha256 '
            'FROM main.futrend_native_terminal_anchors_v1 WHERE anchor_id=?',(expected['anchor_id'],)).fetchone()
        old_receipt=None if raw is None else conn.execute(
            'SELECT result_id,receipt_sha256 FROM main.futrend_native_closed_allocation_read_receipts_v1 WHERE receipt_id=?',
            (raw[9],)).fetchone()
        if (head is None or tuple(head)!=(current_read['result_revision'],current_read['result_id'])
                or receipt is None or receipt[0]!=current_read['result_id'] or anchor_row is None
                or tuple(anchor_row)!=(expected['anchor_id'],expected['scope_sha256'],expected['entry_id'],
                    expected['position_id'],expected['symbol'],expected['anchor_payload_sha256'])
                or raw is not None and (old_receipt is None or tuple(old_receipt)!=(raw[6],raw[10]))):
            raise ValueError('actual current closed head or receipt changed')
        return cookie,raw,tuple(head),tuple(receipt),tuple(anchor_row),closed._closed_subject_snapshot_db(conn,phase)
    cookie,raw,head,receipt,anchor_row,subject=publication._read_transaction(conn,snapshot)
    prior=None if raw is None else validate_native_closed_applied_head_data(raw,baseline=baseline)
    if prior is None:
        previous=baseline['original_result'];previous_available=baseline['source_available_by_ms']
    else:
        historic=closed.prepare_historical_native_closed_result_read_db(conn,prior['result_id'],
            runtime_scope=scope,receipt_id=prior['closed_receipt_id'])
        if (historic is None or historic.get('kind')!='actual_historical_native_closed_result_read_data_v1'
                or historic['result_sha256']!=prior['result_sha256'] or historic['result_root']!=prior['result_root']
                or historic['allocation_receipt_id']!=prior['closed_receipt_id']
                or historic['baseline_sha256']!=current_read['baseline_sha256']
                or canonical(historic['baseline_data'])!=canonical(baseline)):
            raise ValueError('actual historical applied result or receipt differs')
        previous=historic['result'];previous_available=historic['available_by_ms']
        if prior['closed_r1_revision']>current_read['result_revision']:
            raise ValueError('actual closed applied revision is ahead of current head')
    available=max(current_read['available_by_ms'],baseline['source_available_by_ms'],previous_available)
    projection=settlement.project_native_closed_settlement_data(anchor=expected,
        native=current_read['native_payment'],current_result=current_read['result'],previous_result=previous,
        original_member=baseline['original_member'],actual_consumer_ids=tuple(baseline['physical_consumer_ids']),
        source_available_by_ms=available)
    if prior is not None and prior['result_id']!=current_read['result_id'] and prior['closed_r1_revision']>=current_read['result_revision']:
        raise ValueError('actual closed result does not advance the applied head')
    if (local.get('current_read') is not current_read or local.get('conn') is not conn
            or local.get('phase') is not phase or local.get('selected_event') is not selected_event
            or not actor_proof.matches(actor) or not publication._native_source_post_cleanup_clear(conn)
            or any(getattr(module,name) is not function or not proof.matches(function)
                for module,name,function,proof in bound)):
        raise ValueError('actual native closed actor or cleanup changed')
    if projection['status']!='unpublished_data':return None
    if prior is not None and prior['result_id']==current_read['result_id']:
        return dict(status='existing_applied',head=prior,baseline=baseline,prior_raw=raw,
            cookies=cookie,closed_head=head,closed_receipt=receipt,anchor_row=anchor_row,subject=subject,
            day_identity=day_identity,day_constants=day_constants)
    return dict(status='prepared_data',baseline=baseline,prior=prior,prior_raw=raw,current=current_read,
        projection=projection,source_available_by_ms=available,cookies=cookie,closed_head=head,
        closed_receipt=receipt,anchor_row=anchor_row,subject=subject,day_identity=day_identity,day_constants=day_constants)


def apply_actual_native_closed_result(host, *, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, result_id, current_read):
    """Apply a current original actor result and retain an actual later read."""
    import sys
    from core import database as db, futrend_cash_publication_sql_v1 as publication
    from core import futrend_native_closed_allocation_v1 as closed
    from trading.futrend_cash_batch_plan import canonical,digest
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading import futrend_cash_batch_plan as plan, futrend_cash_commit_recovery as recovery
    from trading import futrend_cash_worker as worker
    from trading import original_persistence_receipts as receipts
    from core import clock as original_clock
    from trading.native_training_qualification import _origin
    frame=sys._getframe(1);actor,actor_proof=_origin(closed.__name__,'advance_actual_native_closed_allocation_db')
    if (frame.f_code is not actor.__code__ or frame.f_globals is not actor.__globals__
            or frame.f_locals.get('host') is not host or frame.f_locals.get('current_read') is not current_read):
        raise ValueError('actual native closed application actor required')
    local=frame.f_locals;phase=local['phase'];selected=local['selected_event'];conn=local['conn']
    scope=local['runtime_scope'];actor_symbol=local['symbol'];anchor=local['expected_anchor']
    if (runtime_scope is not scope or result_id!=current_read['result_id'] or entry_id!=anchor['entry_id']
            or expected_anchor_sha256!=anchor['anchor_payload_sha256'] or symbol!=actor_symbol):
        raise ValueError('actual closed application arguments differ')
    functions=[]
    for module,name in ((db,'_rollback_transaction_preserving'),(db,'_retire_failed_native_publication_connection_db'),
            (db,'get_connection'),(publication,'_read_transaction'),(publication,'_native_source_post_cleanup_clear'),
            (closed,'_closed_phase_check'),(closed,'_closed_subject_snapshot_db'),
            (receipts,'runtime_clock_sample'),(original_clock,'availability_upper_bound_ms'),
            (plan,'canonical'),(plan,'digest'),(recovery,'_require_worker_context'),(worker,'_worker_wrapper'),
            (sys.modules[__name__],'prepare_actual_native_closed_application'),
            (sys.modules[__name__],'read_actual_native_closed_applied_head_db')):
        function,proof=_origin(module.__name__,name)
        if function is not getattr(module,name) or not proof.matches(function):
            raise ValueError('actual closed application writer source differs')
        functions.append((module,name,function,proof))
    if canonical is not plan.canonical or digest is not plan.digest or _require_worker_context is not recovery._require_worker_context:
        raise ValueError('actual closed application local source differs')
    sample_type=receipts.ClockSample
    sample_check,sample_proof=_origin(receipts.__name__,'ClockSample.__post_init__')
    if sample_check is not sample_type.__dict__.get('__post_init__') or not sample_proof.matches(sample_check):
        raise ValueError('actual original availability sample differs')
    wrapper_check=worker._worker_wrapper
    wrapper=wrapper_check(host);wrapper_namespace=vars(wrapper)
    base=wrapper_namespace.get('_base');base_namespace=vars(base)
    venue=base_namespace.get('id');api_key=base_namespace.get('apiKey')
    if type(venue) is not str or type(api_key) is not str:
        raise ValueError('actual closed worker exchange scope unavailable')
    subject_reader=closed._closed_subject_snapshot_db
    head_reader=read_actual_native_closed_applied_head_db
    def actor_same():
        return (frame.f_code is actor.__code__ and frame.f_globals is actor.__globals__
            and local.get('phase') is phase and local.get('selected_event') is selected
            and local.get('current_read') is current_read and local.get('conn') is conn
            and local.get('expected_anchor') is anchor and local.get('runtime_scope') is scope
            and local.get('result_id')==current_read['result_id'])
    def finish(value):
        if (not actor_same() or not actor_proof.matches(actor) or not publication._native_source_post_cleanup_clear(conn)
                or receipts.ClockSample is not sample_type or not sample_proof.matches(sample_check)
                or any(vars(module).get(name) is not function or not proof.matches(function)
                    for _,module,name,function,_,_,proof in prepared['day_identity'])
                or any(vars(module).get(name) is not value for module,name,value in prepared['day_constants'])
                or any(getattr(module,name) is not function or not proof.matches(function)
                    for module,name,function,proof in functions)):
            raise ValueError('actual closed application source or cleanup changed')
        _require_worker_context(host,scope);closed._closed_phase_check(phase,host,symbol,anchor)
        return value
    def transaction(body):
        try:
            if conn.in_transaction or db.get_connection() is not conn:
                raise ValueError('actual idle closed application writer required')
            conn.execute('BEGIN IMMEDIATE')
            result=body();conn.commit()
            if conn.in_transaction:raise RuntimeError('actual closed application commit remains active')
            return result
        except BaseException as error:
            retire=False
            try:
                if conn.in_transaction:
                    retire=db._rollback_transaction_preserving(conn,error,'native closed application') is not True
            except BaseException as cleanup:
                retire=True
                try:BaseException.add_note(error,'Closed application rollback: '+type(cleanup).__name__)
                except BaseException:pass
            if retire:
                try:
                    if db._retire_failed_native_publication_connection_db(conn,error) is not True:
                        try:BaseException.add_note(error,'Closed application cleanup unconfirmed; source POST skipped')
                        except BaseException:pass
                except BaseException as cleanup:
                    try:BaseException.add_note(error,'Closed application retirement unconfirmed: '+type(cleanup).__name__)
                    except BaseException:pass
            raise
    prepared=prepare_actual_native_closed_application(host,current_read=current_read,_actor_frame=frame)
    if prepared is None:return None
    event=prepared['baseline']['native_event_id'];anchor_id=anchor['anchor_id'];subject=prepared['subject']
    cookies=prepared['cookies'];prior_raw=prepared['prior_raw']
    def fence():
        if (not actor_same() or any(sys.modules.get(module_name) is not module
                    or vars(module).get(name) is not function or function.__code__ is not code
                    or function.__globals__ is not namespace or function.__defaults__ is not None
                    or function.__kwdefaults__ is not None or function.__closure__ is not None
                    for module_name,module,name,function,code,namespace,_ in prepared['day_identity'])
                or any(vars(module).get(name) is not value for module,name,value in prepared['day_constants'])
                or worker._worker_wrapper is not wrapper_check or wrapper_check(host) is not wrapper
                or vars(wrapper) is not wrapper_namespace or wrapper_namespace.get('_base') is not base
                or vars(base) is not base_namespace or base_namespace.get('id') is not venue
                or base_namespace.get('apiKey') is not api_key
                or closed._closed_subject_snapshot_db is not subject_reader
                or read_actual_native_closed_applied_head_db is not head_reader
                or subject_reader(conn,phase)!=subject
                or (conn.execute('PRAGMA main.schema_version').fetchone()[0],
                    conn.execute('PRAGMA temp.schema_version').fetchone()[0])!=cookies):
            raise ValueError('actual closed application source/actor CAS changed')
        h=conn.execute('SELECT head_revision,result_id FROM main.futrend_native_closed_allocation_heads_v1 '
            'WHERE anchor_id=? AND native_event_id=?',(anchor_id,event)).fetchone()
        r=conn.execute('SELECT result_id,receipt_sha256,available_by_ms FROM main.futrend_native_closed_allocation_read_receipts_v1 '
            'WHERE receipt_id=?',(current_read['allocation_receipt_id'],)).fetchone()
        if h is None or tuple(h)!=prepared['closed_head'] or r is None or tuple(r)!=prepared['closed_receipt']:
            raise ValueError('actual closed result head/receipt CAS changed')
    def witness(raw):
        generation=raw[2];projection_sha=raw[14]
        def read():
            fence()
            if head_reader(conn,anchor_id=anchor_id,native_event_id=event)!=raw:
                raise ValueError('actual applied revision changed before read witness')
            row=conn.execute('SELECT projection_sha256,available_by_ms FROM main.futrend_native_closed_applied_witnesses_v1 '
                'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',(anchor_id,event,generation)).fetchone()
            previous=None if generation==1 else conn.execute('SELECT available_by_ms FROM main.futrend_native_closed_applied_witnesses_v1 '
                'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',(anchor_id,event,generation-1)).fetchone()
            return (None if row is None else tuple(row)),(None if previous is None else previous[0])
        existing,previous=publication._read_transaction(conn,read)
        if existing is not None:
            if existing[0]!=projection_sha or existing[1]<raw[11]:raise ValueError('actual applied read witness differs')
            return True
        if generation>1 and previous is None:return False
        sample=receipts.runtime_clock_sample()
        if type(sample) is not sample_type:raise ValueError('actual closed availability clock differs')
        upper=sample.upper_ms
        if type(upper) is not int or upper<raw[11] or previous is not None and upper<previous:return False
        def insert():
            fence()
            if head_reader(conn,anchor_id=anchor_id,native_event_id=event)!=raw:
                raise ValueError('actual applied read-witness CAS changed')
            current=conn.execute('SELECT projection_sha256,available_by_ms FROM main.futrend_native_closed_applied_witnesses_v1 '
                'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',(anchor_id,event,generation)).fetchone()
            if current is not None:
                if current[0]!=projection_sha or current[1]<raw[11]:raise ValueError('actual applied witness collision')
                return
            conn.execute('INSERT INTO main.futrend_native_closed_applied_witnesses_v1 '
                '(anchor_id,native_event_id,applied_generation,projection_sha256,available_by_ms) VALUES(?,?,?,?,?)',
                (anchor_id,event,generation,projection_sha,upper))
        transaction(insert);return True
    if prior_raw is not None and not witness(prior_raw):return finish(dict(status='witness_pending'))
    if prepared['status']=='existing_applied':return finish(dict(status='applied',generation=prior_raw[2]))
    projection=prepared['projection'];body=canonical(projection,8388608);projection_sha=digest(projection)
    generation=1 if prior_raw is None else prior_raw[2]+1
    row=(anchor_id,event,generation,anchor['scope_sha256'],anchor['position_id'],current_read['result_revision'],
        current_read['result_id'],current_read['result_root'],current_read['result_sha256'],
        current_read['allocation_receipt_id'],prepared['closed_receipt'][1],prepared['source_available_by_ms'],
        current_read['baseline_sha256'],None if prior_raw is None else prior_raw[14],projection_sha,body)
    closed._closed_phase_check(phase,host,symbol,anchor);_require_worker_context(host,scope)
    def insert_revision():
        fence()
        if head_reader(conn,anchor_id=anchor_id,native_event_id=event)!=prior_raw:
            raise ValueError('actual applied predecessor CAS changed')
        conn.execute('INSERT INTO main.futrend_native_closed_applied_revisions_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',row)
        if prior_raw is None:
            conn.execute('INSERT INTO main.futrend_native_closed_applied_heads_v1 VALUES(?,?,?)',(anchor_id,event,generation))
        else:
            cur=conn.execute('UPDATE main.futrend_native_closed_applied_heads_v1 SET applied_generation=? '
                'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',(generation,anchor_id,event,prior_raw[2]))
            if cur.rowcount!=1:raise ValueError('actual applied head CAS lost')
    transaction(insert_revision)
    new_raw=tuple(row)
    if not witness(new_raw):return finish(dict(status='witness_pending',generation=generation))
    return finish(dict(status='applied',generation=generation))
