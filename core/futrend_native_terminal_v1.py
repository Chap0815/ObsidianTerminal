"""Native terminal snapshots, closed anchors and bounded late-source replay."""


def schema_statements_v1():
    """Explicit additive terminal prefix DATA objects; administrative owner composes them."""
    table='futrend_native_terminal_prefix_snapshots_v1'
    return (
        'CREATE TABLE '+table+""" (
            scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
            physical_revision INTEGER NOT NULL,carrier_revision INTEGER NOT NULL,claim_sha256 TEXT NOT NULL,
            prefix_epoch INTEGER NOT NULL,schema_cookie INTEGER NOT NULL,bookings_sha256 TEXT NOT NULL,
            events_root TEXT NOT NULL REFERENCES futrend_prefix_sequence_event_index_seals_v2(sequence_root),
            events_count INTEGER NOT NULL CHECK(typeof(events_count)='integer' AND events_count>=0),
            events_sha256 TEXT NOT NULL,raw_v1_node_sha256 TEXT NOT NULL,
            PRIMARY KEY(scope_sha256,entry_id,position_id,physical_revision,carrier_revision,claim_sha256,prefix_epoch,schema_cookie))""",
        'CREATE TRIGGER '+table+"""_actual BEFORE INSERT ON """+table+"""
            WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_prefix_epochs_v1 p
            JOIN futrend_prefix_sequence_event_index_seals_v2 s ON s.sequence_root=NEW.events_root
            WHERE p.entry_id=NEW.entry_id AND p.scope_sha256=NEW.scope_sha256 AND p.position_id=NEW.position_id
                AND p.revision=NEW.prefix_epoch AND s.event_count=NEW.events_count)
            BEGIN SELECT RAISE(ABORT,'actual complete terminal prefix snapshot required'); END""",
        'CREATE TRIGGER '+table+'_no_update BEFORE UPDATE ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable terminal prefix'); END",
        'CREATE TRIGGER '+table+'_no_delete BEFORE DELETE ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable terminal prefix'); END",
        'CREATE TRIGGER '+table+'_no_replace BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+table+' p WHERE p.scope_sha256=NEW.scope_sha256 AND p.entry_id=NEW.entry_id '
            'AND p.position_id=NEW.position_id AND p.physical_revision=NEW.physical_revision '
            'AND p.carrier_revision=NEW.carrier_revision AND p.claim_sha256=NEW.claim_sha256 '
            'AND p.prefix_epoch=NEW.prefix_epoch AND p.schema_cookie=NEW.schema_cookie) '
            "BEGIN SELECT RAISE(ABORT,'terminal prefix replacement prohibited'); END",
        '''CREATE TABLE futrend_native_terminal_anchors_v1 (
            anchor_id INTEGER PRIMARY KEY AUTOINCREMENT,
            scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
            entry_id TEXT NOT NULL CHECK(typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 256),
            position_id TEXT NOT NULL CHECK(typeof(position_id)='text' AND length(CAST(position_id AS BLOB)) BETWEEN 1 AND 512),
            symbol TEXT NOT NULL CHECK(typeof(symbol)='text' AND length(CAST(symbol AS BLOB)) BETWEEN 1 AND 96),
            publication_sha256 TEXT NOT NULL REFERENCES futrend_cash_publication_completions_v4(publication_sha256),
            anchor_payload_sha256 TEXT NOT NULL UNIQUE CHECK(length(anchor_payload_sha256)=64),
            anchor_body BLOB NOT NULL CHECK(typeof(anchor_body)='blob' AND length(anchor_body)<=32768),
            UNIQUE(scope_sha256,entry_id))''',
        'CREATE INDEX idx_futrend_native_terminal_anchor_scope_v1 ON futrend_native_terminal_anchors_v1(scope_sha256,anchor_id)',
        'CREATE INDEX idx_futrend_native_terminal_anchor_entry_v1 ON futrend_native_terminal_anchors_v1(entry_id,anchor_id)',
        'CREATE INDEX idx_futrend_native_terminal_anchor_symbol_v1 ON futrend_native_terminal_anchors_v1(symbol,anchor_id)',
        'CREATE INDEX idx_futrend_cash_selection_subject_plan_terminal_v1 ON futrend_cash_batch_selection_v1(scope_sha256,entry_id,position_id,plan_sha256)',
        'CREATE INDEX idx_futrend_native_anchor_trade_order_v1 ON trades(exchange_order_id,bot_name,COALESCE(is_sim,0),COALESCE(is_futures,0),entry_id,id)',
        "CREATE TRIGGER futrend_native_terminal_anchors_v1_no_update BEFORE UPDATE ON futrend_native_terminal_anchors_v1 BEGIN SELECT RAISE(ABORT,'immutable native terminal anchor'); END",
        "CREATE TRIGGER futrend_native_terminal_anchors_v1_no_delete BEFORE DELETE ON futrend_native_terminal_anchors_v1 BEGIN SELECT RAISE(ABORT,'immutable native terminal anchor'); END",
        '''CREATE TRIGGER futrend_native_terminal_anchors_v1_no_replace BEFORE INSERT ON futrend_native_terminal_anchors_v1
            WHEN EXISTS(SELECT 1 FROM futrend_native_terminal_anchors_v1 p WHERE p.anchor_id=NEW.anchor_id
                OR p.anchor_payload_sha256=NEW.anchor_payload_sha256
                OR (p.scope_sha256=NEW.scope_sha256 AND p.entry_id=NEW.entry_id))
            BEGIN SELECT RAISE(ABORT,'native terminal anchor replacement prohibited'); END''',
    )



def verified_legacy_schema_extensions_db(conn):
    """Return exact terminal legacy indexes only after complete owner DDL verification."""
    import sqlite3
    from trading.native_training_qualification import _origin
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual terminal schema-extension snapshot required')
    expected=(
        ('index','idx_futrend_cash_selection_subject_plan_terminal_v1','futrend_cash_batch_selection_v1',
            'CREATE INDEX idx_futrend_cash_selection_subject_plan_terminal_v1 ON futrend_cash_batch_selection_v1(scope_sha256,entry_id,position_id,plan_sha256)'),
        ('index','idx_futrend_native_anchor_trade_order_v1','trades',
            'CREATE INDEX idx_futrend_native_anchor_trade_order_v1 ON trades(exchange_order_id,bot_name,COALESCE(is_sim,0),COALESCE(is_futures,0),entry_id,id)'),
    )
    names=tuple(item[1] for item in expected)
    actual_indexes=conn.execute('SELECT type,name,tbl_name,CASE WHEN length(CAST(sql AS BLOB))<=4096 THEN sql END '
        'FROM main.sqlite_master WHERE name IN (?,?) ORDER BY name LIMIT 3',names).fetchall()
    if not actual_indexes:return ()
    if tuple(tuple(row) for row in actual_indexes)!=expected:
        raise ValueError('actual exact terminal selection/trade seek extensions differ')
    schema,proof=_origin('core.futrend_native_terminal_v1','schema_statements_v1')
    if schema is not schema_statements_v1 or not proof.matches(schema):
        raise ValueError('actual terminal schema owner differs')
    statements=schema();cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
    temp_cookie=conn.execute('PRAGMA temp.schema_version').fetchone()[0]
    owners=conn.execute("SELECT name,CASE WHEN length(CAST(sql AS BLOB))<=65536 THEN sql END "
        "FROM main.sqlite_master WHERE type='table' AND name IN ('futrend_cash_batch_selection_v1','trades') ORDER BY name LIMIT 3").fetchall()
    if (len(owners)!=2 or tuple(row[0] for row in owners)!=('futrend_cash_batch_selection_v1','trades')
            or any(type(row[1]) is not str for row in owners)):
        raise ValueError('actual bounded original selection/trade table DDL required')
    subjects=('futrend_native_terminal_prefix_snapshots_v1','futrend_native_terminal_anchors_v1')
    maximum=len(statements)+8;maximum_sql=max(65536,max(len(item.encode('utf8')) for item in statements))
    def inventory(connection):
        rows=connection.execute('SELECT CASE WHEN length(CAST(type AS BLOB))<=128 THEN type END,'
            'CASE WHEN length(CAST(name AS BLOB))<=512 THEN name END,'
            'CASE WHEN length(CAST(tbl_name AS BLOB))<=512 THEN tbl_name END,'
            'CASE WHEN sql IS NULL OR length(CAST(sql AS BLOB))<=? THEN sql END,length(CAST(sql AS BLOB)) '
            'FROM main.sqlite_master WHERE tbl_name IN (?,?) OR name IN (?,?) LIMIT ?',
            (maximum_sql,*subjects,*names,maximum+1)).fetchall()
        if len(rows)>maximum:raise ValueError('actual terminal schema object inventory exceeds bound')
        result=[]
        for kind,name,table,sql,size in rows:
            if (any(type(x) is not str for x in (kind,name,table))
                    or size is not None and (type(sql) is not str or size>maximum_sql)):
                raise ValueError('actual terminal schema object metadata differs')
            result.append((kind,name,table,sql))
        return tuple(sorted(result,key=lambda x:(x[0],x[1])))
    from sqlite_safety import open_sqlite_schema_reference
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        for _name,ddl in owners:reference.execute(ddl)
        for statement in statements:reference.execute(statement)
        if inventory(conn)!=inventory(reference):
            raise ValueError('actual complete terminal owner DDL differs')
    finally:reference.close()
    if (conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie
            or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie
            or not proof.matches(schema)):
        raise ValueError('actual terminal schema changed during legacy extension verification')
    return expected


def read_retained_terminal_prefix_snapshot_binding_db(conn, *, runtime_scope, symbol, snapshot,
        claim_preimage, scope_sha256, temporary_cookie):
    """Read one immutable terminal prefix binding; caller owns all PRE authority."""
    import inspect
    import sqlite3
    import sys
    from core import database as db
    from core.futrend_allocation_sql_v3 import _typed_sql_row, _same_raw_snapshot
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    module=sys.modules.get('core.futrend_allocation_sql_v3')
    caller=getattr(module,'_selected_terminal_prefix_snapshot_proof_data',None)
    frame=inspect.currentframe().f_back
    try:
        if (caller is None or frame is None or frame.f_code is not caller.__code__
                or frame.f_globals is not caller.__globals__ or frame.f_locals.get('conn') is not conn
                or frame.f_locals.get('runtime_scope') is not runtime_scope
                or frame.f_locals.get('snapshot') is not snapshot
                or frame.f_locals.get('claim_preimage') is not claim_preimage
                or frame.f_locals.get('scope_sha256') != scope_sha256
                or frame.f_locals.get('temporary_cookie') != temporary_cookie
                or frame.f_locals.get('symbol') != symbol):
            raise ValueError('actual selected terminal prefix reader required')
    finally:del frame
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(snapshot) is not dict
            or snapshot.get('schema')!=3 or snapshot.get('kind')!='original_futrend_terminal_cash_sql_snapshot_v3'
            or snapshot.get('scope')!=runtime_scope or type(scope_sha256) is not str or len(scope_sha256)!=64
            or type(temporary_cookie) is not int):
        raise ValueError('actual terminal prefix read snapshot required')
    carrier=snapshot['carrier']; identity=snapshot['entry_identity']; sequence=snapshot['event_sequence']
    physical_symbol=symbol if '/' in symbol else symbol+'/USDT:USDT'
    if (carrier['batch'] is not None or carrier['remaining_contracts']!=0 or carrier['symbol']!=physical_symbol
            or carrier['entry_id']!=identity['entry_id']):
        raise ValueError('actual terminal physical subject differs')
    main_cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
    if (main_cookie!=snapshot['schema_cookie']
            or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie):
        raise ValueError('actual terminal schema changed before prefix read')
    cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
    actual_claim=tuple(_typed_sql_row(tuple(row[key] for key in cols)) for row in claims)
    if len(actual_claim)!=1 or not _same_raw_snapshot(claim_preimage,actual_claim):
        raise ValueError('actual terminal Claim preimage changed')
    key=(scope_sha256,carrier['entry_id'],identity['position_id'],carrier['physical_revision'],
        carrier['revision'],snapshot['claim_sha256'],snapshot['prefix_epoch'],main_cookie)
    epoch=_read_actual_prefix_epoch_db(conn,carrier['entry_id'],scope_sha256,runtime_scope['venue'],identity['position_id'])
    if epoch!=snapshot['prefix_epoch']:
        raise ValueError('actual terminal prefix epoch changed')
    row=conn.execute('SELECT scope_sha256,entry_id,position_id,physical_revision,carrier_revision,claim_sha256,'
        'prefix_epoch,schema_cookie,bookings_sha256,events_root,events_count,events_sha256,raw_v1_node_sha256 '
        'FROM main.futrend_native_terminal_prefix_snapshots_v1 WHERE scope_sha256=? AND entry_id=? AND position_id=? '
        'AND physical_revision=? AND carrier_revision=? AND claim_sha256=? AND prefix_epoch=? AND schema_cookie=?',key).fetchone()
    expected=key+(snapshot['bookings_sha256'],sequence['events_root'],sequence['events_count'],
        sequence['events_sha256'],sequence['raw_v1_node_sha256'])
    if row is None or tuple(row)!=expected or snapshot['events_sha256']!=sequence['events_sha256']:
        raise ValueError('actual retained terminal prefix differs')
    seal=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
        (sequence['events_root'],)).fetchone()
    if (seal is None or tuple(seal)!=(sequence['events_count'],)
            or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=main_cookie
            or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie):
        raise ValueError('actual terminal prefix seal/schema changed')
    return tuple(row)


def _prepare_terminal_registration_bindings():
    from core import futrend_allocation_prefix_epoch_v1 as owner
    from trading.allocation_domain_equivalence_v1 import _direct_owner_witness
    from trading.native_training_qualification import _origin
    names=('prepare_actual_prefix_registration_page_db','_register_prefix_subject_db','_read_actual_prefix_epoch_db','_validate_prefix_subject',
        '_registration_sha','_registration_index','_registration_indexes','_registration_index_sql',
        '_registration_epoch','_registration_event_pages','_registration_merge','_registration_scalar_rows','_registration_cookies',
        '_validate_prefix_epoch_constants')
    pins=[]
    for name in names:
        function,proof=_origin(owner.__name__,name)
        if getattr(owner,name) is not function or not proof.matches(function):
            raise ValueError('actual terminal registration source differs')
        pins.append((name,function,function.__code__,function.__globals__,function.__defaults__,function.__kwdefaults__,
            None if function.__kwdefaults__ is None else tuple(function.__kwdefaults__.items()),function.__closure__,proof))
    witness_reader,witness_proof=_origin('trading.allocation_domain_equivalence_v1','_direct_owner_witness')
    if witness_reader is not _direct_owner_witness or not witness_proof.matches(witness_reader):
        raise ValueError('actual terminal registration compiled witness differs')
    witness=witness_reader(owner)
    classes=[item for item in witness[5] if item[0]=='_PreparedPrefixRegistrationPage']
    if len(classes)!=1 or classes[0][4]:raise ValueError('actual compiled terminal registration class required')
    return owner,classes[0],tuple(pins),witness,witness_reader,witness_proof


def _assert_terminal_registration_bindings(bindings):
    owner,profile,pins,witness,witness_reader,witness_proof=bindings
    _,prepared_type,bases,keys,methods,slots,descriptors,metadata=profile
    if (vars(owner).get('_PreparedPrefixRegistrationPage') is not prepared_type or type(prepared_type) is not type
            or prepared_type.__bases__!=bases or bases!=(object,) or tuple(vars(prepared_type))!=keys
            or type(vars(prepared_type).get('__slots__')) is not tuple or vars(prepared_type)['__slots__']!=slots
            or prepared_type.__new__ is not object.__new__ or prepared_type.__init__ is not object.__init__
            or (prepared_type.__module__,prepared_type.__name__,prepared_type.__qualname__)!=metadata
            or any(vars(prepared_type).get(name) is not descriptor for name,descriptor in descriptors)):
        raise ValueError('actual terminal registration PRE type changed')
    for name,function,code,namespace,defaults,keywords,keyword_items,closure,proof in pins:
        if (getattr(owner,name,None) is not function or function.__code__ is not code
                or function.__globals__ is not namespace or function.__defaults__ is not defaults
                or function.__kwdefaults__ is not keywords or function.__closure__ is not closure
                or (keywords is not None and tuple(keywords.items())!=keyword_items)):
            raise ValueError('actual terminal registration callable changed')


def _post_terminal_registration_bindings(bindings):
    owner,profile,pins,witness,witness_reader,witness_proof=bindings
    _assert_terminal_registration_bindings(bindings)
    if any(not pin[-1].matches(pin[1]) for pin in pins) or not witness_proof.matches(witness_reader):
        raise ValueError('actual terminal registration source changed')
    fresh=witness_reader(owner)
    _assert_terminal_registration_bindings(bindings)
    if fresh[1:3]!=witness[1:3]:raise ValueError('actual compiled terminal registration source changed')


def _stage_actual_terminal_event_sequence_data(event_page,writer,*,scope,venue,pid,entry,symbol):
    """Stream genuine bounded pages into original immutable sequence nodes."""
    from hashlib import sha256
    from core.futrend_allocation_sql_v3 import _actual_prefix_v1_node_digest_data
    from core.futrend_allocation_dag_sql_v1 import _prepare_replay_node_page, _ActualPrefixSequenceNodeLookup
    from trading.futrend_cash_batch_plan import canonical, hash_text
    from trading.futrend_cash_event_schema import validate_event_record
    from trading.allocation_replay_basis_v1 import NodeWriter, PrefixSequenceWriter, iter_prefix_sequence_handles_data, NodeReader
    conn=event_page.connection
    # Count in bounded independent actual keyset reads. Each page checks
    # the same source/Claim/epoch; no OR walk or full-history SQL cut.
    count=0;count_cursor=0
    while True:
        count_page=event_page(count_cursor)
        if not count_page:break
        next_cursor=count_page[-1][1]
        if type(next_cursor) is not int or next_cursor<=count_cursor:
            raise ValueError('actual terminal count cursor did not advance')
        count+=len(count_page);count_cursor=next_cursor
        if count>=2**63:raise ValueError('actual terminal event inventory exceeds SQLite identity range')
        if len(count_page)<128:break
    columns=('committed_record_id','scope_sha256','venue','position_id','event_id','entry_id','symbol','position_type',
        'settle_time_ms','signed_cost_decimal','native_payment_sha256','canonical_payload_sha256','policy_id','disposition',
        'allocation_consumer_id','trade_id','batch_sha256','source_facts_sha256','activity_facts_sha256','observation_lower_ms','observation_upper_ms')
    canonical_sha=sha256();canonical_sha.update(b'[')
    typed_sha=sha256(b'futrend-actual-prefix-node-v1\x00');typed_sha.update(b't'+count.to_bytes(8,'big'))
    frontier=[];leaf=[];observed=0;cursor=0
    def put(tag,children,total,height):
        node_writer=PrefixSequenceWriter();handle=node_writer.put_node(tag,[dict(ref=child) for child in children],total,height)
        prepared,_=_prepare_replay_node_page([dict(sha256=handle['ref'],body=node_writer.nodes[handle['ref']])]);writer(prepared)
        return handle['ref'],total,height
    def carry(item):
        height=item[2]
        while True:
            while len(frontier)<=height:frontier.append([])
            frontier[height].append(item)
            if len(frontier[height])<16:return
            group=frontier[height];frontier[height]=[]
            item=put('array_branch',tuple(child[0] for child in group),sum(child[1] for child in group),height+1);height+=1
    while True:
        rows=event_page(cursor)
        for raw in rows:
            event=dict(zip(columns,raw[1::2]));validate_event_record(event)
            if (event['committed_record_id']<=cursor or event['scope_sha256']!=scope or event['venue']!=venue
                    or event['position_id']!=pid or event['entry_id']!=entry or event['symbol']!=symbol or event['position_type']!='LONG'):
                raise ValueError('actual complete OPEN event identity/order differs')
            encoded=canonical(event,4096)
            if observed:canonical_sha.update(b',')
            canonical_sha.update(encoded);typed_sha.update(_actual_prefix_v1_node_digest_data(raw));observed+=1
            node_writer=NodeWriter();handle=node_writer.encode(event)
            prepared,_=_prepare_replay_node_page([dict(sha256=handle['ref'],body=node_writer.nodes[handle['ref']])]);writer(prepared)
            leaf.append(handle['ref']);cursor=event['committed_record_id']
            if len(leaf)==16:carry(put('array_leaf',tuple(leaf),16,0));leaf=[]
        if len(rows)<128:break
    if leaf or not observed:carry(put('array_leaf',tuple(leaf),len(leaf),0))
    while sum(len(group) for group in frontier)>1:
        height=next(i for i,group in enumerate(frontier) if group);group=frontier[height];frontier[height]=[]
        carry(put('array_branch',tuple(child[0] for child in group),sum(child[1] for child in group),height+1))
    sequence=next(item for group in frontier for item in group);canonical_sha.update(b']')
    if observed!=count or sequence[1]!=count:raise ValueError('actual complete OPEN event inventory shortened')
    lookup=_ActualPrefixSequenceNodeLookup(conn);index_rows=[];ordinal=0;last=0
    for handle in iter_prefix_sequence_handles_data(sequence[0],count,lookup):
        event=NodeReader(lookup).value(handle);validate_event_record(event)
        if event['committed_record_id']<=last:raise ValueError('actual terminal index ordering differs')
        last=event['committed_record_id'];index_rows.append((ordinal,event['event_id'],hash_text(handle['ref']),event['batch_sha256']));ordinal+=1
        if len(index_rows)==128:writer(index_rows=tuple(index_rows),sequence_root=sequence[0]);index_rows=[]
    if ordinal!=count:raise ValueError('actual complete OPEN index shortened')
    return sequence,count,canonical_sha.hexdigest(),typed_sha.hexdigest(),tuple(index_rows)


def read_actual_terminal_cash_snapshot_db(*,host,runtime_scope,symbol,expected_row,expected_claim_extra):
    """Actual batchless terminal snapshot with short State/SQL prefix pages."""
    import inspect
    from hashlib import sha256
    from core import database as db
    from core.futrend_allocation_sql_v3 import (_bind_actual_source20_owners,_source20_owners_unchanged,
        _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation,_typed_sql_row,_same_raw_snapshot,
        _actual_prefix_v1_node_digest_data)
    from core.futrend_allocation_prefix_epoch_v1 import (_read_actual_prefix_epoch_db,_register_prefix_subject_db,
        _verify_actual_prefix_epoch_schema_db,prepare_actual_prefix_registration_page_db)
    from core.futrend_allocation_dag_sql_v1 import _prepare_replay_node_page,_stage_replay_node_page_db
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.futrend_cash_batch_plan import canonical,digest,TRADE_FIELDS,hash_text
    from trading.futrend_cash_event_schema import validate_event_record
    from trading.allocation_replay_basis_v1 import NodeWriter,PrefixSequenceWriter,iter_prefix_sequence_handles_data,NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from core import futrend_publication_recovery_seeks_v4 as seeks
    seek_check,seek_check_proof=_origin('core.futrend_publication_recovery_seeks_v4','require_actual_seek_indexes_db')
    seek_page,seek_page_proof=_origin('core.futrend_publication_recovery_seeks_v4','read_actual_seek_page_db')
    merge_pages,merge_pages_proof=_origin('core.futrend_publication_recovery_seeks_v4','merge_actual_event_seek_pages_data')
    if (seek_check is not seeks.require_actual_seek_indexes_db or seek_page is not seeks.read_actual_seek_page_db
            or merge_pages is not seeks.merge_actual_event_seek_pages_data
            or any(not proof.matches(fn) for fn,proof in ((seek_check,seek_check_proof),(seek_page,seek_page_proof),(merge_pages,merge_pages_proof)))):
        raise ValueError('actual original terminal keyset seek owners differ')
    parent,parent_proof=_origin('trading.futrend_cash_maintenance','_actual_source20_cash_snapshot')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not parent_proof.matches(parent) or frame.f_locals.get('host') is not host
                or frame.f_locals.get('symbol')!=symbol or frame.f_locals.get('row') is not expected_row
                or frame.f_locals.get('extra') is not expected_claim_extra
                or frame.f_locals.get('scope') is not runtime_scope):
            raise ValueError('actual original terminal snapshot worker boundary required')
    finally:del frame
    _require_worker_context(host,runtime_scope);owners=_bind_actual_source20_owners()
    from trading.futrend_cash_worker import _worker_wrapper
    import threading
    exchange=_worker_wrapper(host);wrapper_namespace=vars(exchange);base=wrapper_namespace.get('_base')
    if base is None:raise ValueError('actual terminal worker base missing')
    base_namespace=vars(base);venue_ref=base_namespace.get('id');key_ref=base_namespace.get('apiKey')
    if (type(venue_ref) is not str or venue_ref!=runtime_scope['venue']
            or type(key_ref) is not str or not key_ref):
        raise ValueError('actual terminal worker scope metadata differs')
    thread=threading.current_thread();shutdown=host._shutdown_event
    get,get_proof=_origin('core.database','get_connection')
    rollback,rollback_proof=_origin('core.database','_rollback_transaction_preserving')
    retire,retire_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    from core import futrend_cash_publication_sql_v1 as publication
    verify,verify_proof=_origin('core.futrend_cash_publication_sql_v1','verify_schema23')
    temp_verifier,temp_proof=_origin('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db')
    if (temp_verifier is not publication._verify_temporary_sql_profile_db or not temp_proof.matches(temp_verifier)
            or get is not db.get_connection or rollback is not db._rollback_transaction_preserving
            or retire is not db._retire_failed_native_publication_connection_db or verify is not publication.verify_schema23
            or any(not proof.matches(fn) for fn,proof in ((get,get_proof),(rollback,rollback_proof),(retire,retire_proof),(verify,verify_proof)))):
        raise ValueError('actual terminal database/schema owners differ')
    conn=get();begun=False;epoch=None;cookie=None;cleanup_confirmed=True;rollback_handled=False;primary=None
    if conn.in_transaction:raise ValueError('actual terminal snapshot requires idle connection')
    def rollback_or_retire(error):
        nonlocal cleanup_confirmed,rollback_handled
        rollback_handled=True
        try:
            if not conn.in_transaction:return
            if rollback(conn,error,'actual terminal snapshot') is True:return
        except BaseException as cleanup:
            try:BaseException.add_note(error,'Terminal snapshot rollback: '+type(cleanup).__name__)
            except BaseException:pass
        try:
            if retire(conn,error) is True:return
        except BaseException as cleanup:
            try:BaseException.add_note(error,'Terminal snapshot retirement: '+type(cleanup).__name__)
            except BaseException:pass
        cleanup_confirmed=False
        try:BaseException.add_note(error,'Terminal snapshot rollback and handle close remain unconfirmed')
        except BaseException:pass

    claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    def claim_raw():
        rows=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        if len(rows)!=1:raise ValueError('actual terminal source Claim absent or conflicted')
        return tuple(_typed_sql_row(tuple(row[key] for key in claimcols)) for row in rows)
    try:
        conn.execute('BEGIN');begun=True
        if verify(conn) is not True:raise ValueError('actual composed terminal schema unavailable')
        seek_check(conn)
        temporary_cookie=temp_verifier(conn)
        before=claim_raw();cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
        _verify_actual_prefix_epoch_schema_db(conn);conn.commit();begun=False
        actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(claimcols,before[0][1::2])),
            runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,expected_claim_extra=expected_claim_extra)
        carrier=actual['carrier'];row=actual['row']
        if (carrier['batch'] is not None or carrier['remaining_contracts']!=0
                or row.get('verified_flat_pending_accounting') is not True or not carrier['fragments']
                or any(row.get(key) is not None for key in ('futrend_exit_reporting_v1',
                    'partial_exit_client_order_id','full_exit_client_order_id'))
                or row.get('accounting_pending_partials')):
            raise ValueError('actual terminal batchless/flat physical generation required')
        identity=normalize_entry_position_identity(row.get('entry_position_identity_v1'),entry_id=carrier['entry_id'],
            symbol=carrier['symbol'],contract_size=carrier['contract_size'])
        scope=digest(runtime_scope);entry=carrier['entry_id'];pid=identity['position_id'];venue=runtime_scope['venue']
        header=dict(scope=runtime_scope,entry_id=entry,symbol=symbol,position_id=pid,buy_time=carrier['buy_time'])
        conn.execute('BEGIN');begun=True
        current_epoch=_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)
        cache_key=(scope,entry,pid,carrier['physical_revision'],carrier['revision'],actual['claim_sha256'],current_epoch,cookie)
        cached=conn.execute('SELECT bookings_sha256,events_root,events_count,events_sha256,raw_v1_node_sha256 '
            'FROM futrend_native_terminal_prefix_snapshots_v1 WHERE scope_sha256=? AND entry_id=? AND position_id=? AND '
            'physical_revision=? AND carrier_revision=? AND claim_sha256=? AND prefix_epoch=? AND schema_cookie=?',cache_key).fetchone()
        if cached is not None:
            if not _same_raw_snapshot(before,claim_raw()):raise ValueError('actual cached OPEN Claim changed')
            rows=seek_page(conn,'bookings',entry_id=entry)
            reference=row.get('futrend_cash_abort_fence_v1')
            if reference is not None:db._verify_futrend_cash_abort_fence_reference_db(conn,reference,runtime_scope=runtime_scope,entry_id=entry)
        conn.commit();begun=False
        if cached is not None:
            verified=db._validate_futrend_batch_prefix_pages_data(header,[raw[1::2] for raw in rows],())
            if verified['bookings_sha256']!=cached[0]:raise ValueError('actual cached OPEN booking prefix differs')
            for value in (cached[1],cached[3],cached[4]):hash_text(value)
            return dict(schema=3,kind='original_futrend_terminal_cash_sql_snapshot_v3',scope=runtime_scope,entry_identity=identity,
                claim=actual['claim'],row=row,carrier=carrier,claim_sha256=actual['claim_sha256'],carrier_sha256=digest(carrier),
                bookings=verified['bookings'],bookings_sha256=verified['bookings_sha256'],events_sha256=cached[3],
                event_sequence=dict(events_root=cached[1],events_count=cached[2],events_sha256=cached[3],raw_v1_node_sha256=cached[4]),
                prefix_epoch=current_epoch,schema_cookie=cookie)
        # A new cookie is never accepted as a cache grant. Compare the actual
        # complete original DDL, including immutable DAG/index/epoch owners,
        # outside every State reservation before any prefix requalification.
        from core.futrend_allocation_dag_sql_v1 import _verify_actual_native_schema_db
        conn.execute('BEGIN');begun=True
        _verify_actual_native_schema_db(conn)
        previous_cookie=conn.execute('SELECT schema_cookie FROM futrend_native_terminal_prefix_snapshots_v1 WHERE '
            'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND carrier_revision=? '
            'AND claim_sha256=? AND prefix_epoch=? ORDER BY schema_cookie DESC LIMIT 1',cache_key[:7]).fetchone()
        if previous_cookie is None:
            # A Legacy20 -> Native21 structural upgrade preserves old admissions
            # but naturally has no new OPEN-v2 cache yet. Its real stored cookie
            # still requires fresh qualification before a retained phase resumes.
            previous_cookie=conn.execute('SELECT a.schema_cookie FROM futrend_allocation_selections_v4 s '
                'JOIN futrend_allocation_admissions_v1 a ON a.scope_sha256=s.scope_sha256 AND a.entry_id=s.entry_id '
                'AND a.position_id=s.position_id AND a.physical_revision=s.physical_revision '
                'AND a.base_carrier_revision=s.base_carrier_revision AND a.selection_revision=s.selection_revision '
                'WHERE s.scope_sha256=? AND s.entry_id=? AND s.position_id=? AND s.physical_revision=? '
                'AND s.base_carrier_revision=? AND a.claim_sha256=? ORDER BY s.selection_revision DESC LIMIT 1',
                (scope,entry,pid,carrier['physical_revision'],carrier['revision'],actual['claim_sha256'])).fetchone()
        advance_schema_epoch=previous_cookie is not None and previous_cookie[0]!=cookie
        conn.commit();begun=False
        registration_bindings=_prepare_terminal_registration_bindings()
        registration_sources={pin[0]:pin[1] for pin in registration_bindings[2]}
        if (registration_sources['_register_prefix_subject_db'] is not _register_prefix_subject_db
                or registration_sources['_read_actual_prefix_epoch_db'] is not _read_actual_prefix_epoch_db
                or registration_sources['prepare_actual_prefix_registration_page_db'] is not prepare_actual_prefix_registration_page_db):
            raise ValueError('actual terminal registration locals differ')
        bindings=_bind_actual_allocation_state_guard();guard_args=dict(symbol=symbol)
        def fence():
            _assert_terminal_registration_bindings(registration_bindings)
            if (not _same_raw_snapshot(before,claim_raw()) or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie
                    or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie):
                raise ValueError('actual terminal snapshot Claim/Schema changed')
            if epoch is not None and _read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=epoch:
                raise ValueError('actual complete OPEN prefix changed')
            _source20_owners_unchanged(owners)
            if (threading.current_thread() is not thread or host._reconcile_thread is not thread
                    or host._shutdown_event is not shutdown or shutdown.is_set() is not False
                    or host.ex is not exchange or vars(exchange) is not wrapper_namespace
                    or wrapper_namespace.get('_base') is not base or vars(base) is not base_namespace
                    or base_namespace.get('id') is not venue_ref or base_namespace.get('apiKey') is not key_ref):
                raise ValueError('actual terminal worker identity changed')
        registration_preparer,registration_preparer_proof=_origin('core.futrend_allocation_prefix_epoch_v1',
            'prepare_actual_prefix_registration_page_db')
        if (registration_preparer is not prepare_actual_prefix_registration_page_db
                or not registration_preparer_proof.matches(registration_preparer)):
            raise ValueError('actual bounded prefix registration PRE owner differs')
        def writer(prepared=(),index_rows=(),sequence_root=None,event_count=None,registration_after=None,
                registration_prepared=None,snapshot_row=None,bump_schema_epoch=False):
            nonlocal cleanup_confirmed
            reservation=bindings[2](host.state,symbol,expected_row=expected_row);primary=None;started=False
            try:
                owner,state_row,generation=next(reservation)
                _assert_actual_allocation_reservation(host,guard_args,bindings,owner,state_row,generation)
                conn.execute('BEGIN IMMEDIATE');started=True;fence()
                result=None
                if bump_schema_epoch:
                    changed=conn.execute('UPDATE futrend_allocation_prefix_epochs_v1 SET revision=revision+1 '
                        'WHERE entry_id=? AND revision=?',(entry,current_epoch))
                    if changed.rowcount!=1:raise ValueError('actual prefix schema epoch bump CAS differs')
                if registration_after is not None:
                    result=_register_prefix_subject_db(conn,entry,scope,venue,pid,carrier['physical_revision'],carrier['revision'],
                        after_record_id=registration_after,prepared=registration_prepared)
                if prepared:_stage_replay_node_page_db(conn,prepared)
                for ordinal,event_id,record_root,batch_sha in index_rows:
                    old=conn.execute('SELECT ordinal,record_root FROM futrend_prefix_sequence_event_index_v2 '
                        'WHERE sequence_root=? AND event_id=?',(sequence_root,event_id)).fetchone()
                    if old is None:conn.execute('INSERT INTO futrend_prefix_sequence_event_index_v2 VALUES (?,?,?,?)',
                        (sequence_root,event_id,ordinal,record_root))
                    elif tuple(old)!=(ordinal,record_root):raise ValueError('actual terminal event index differs')
                    member=conn.execute('SELECT batch_sha256 FROM futrend_prefix_sequence_batch_memberships_v2 '
                        'WHERE sequence_root=? AND event_id=?',(sequence_root,event_id)).fetchone()
                    if member is None:conn.execute('INSERT INTO futrend_prefix_sequence_batch_memberships_v2 VALUES (?,?,?)',
                        (sequence_root,batch_sha,event_id))
                    elif tuple(member)!=(batch_sha,):raise ValueError('actual terminal event batch differs')
                if event_count is not None:
                    old=conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
                        (sequence_root,)).fetchone()
                    if old is None:conn.execute('INSERT INTO futrend_prefix_sequence_event_index_seals_v2 VALUES (?,?)',
                        (sequence_root,event_count))
                    elif tuple(old)!=(event_count,):raise ValueError('actual terminal complete index seal differs')
                if snapshot_row is not None:
                    conn.execute('INSERT INTO futrend_native_terminal_prefix_snapshots_v1 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',snapshot_row)
                fence();_assert_actual_allocation_reservation(host,guard_args,bindings,owner,state_row,generation)
                conn.commit();started=False;return result
            except BaseException as error:
                primary=error
                rollback_or_retire(error)
                raise
            finally:
                try:reservation.close()
                except BaseException as cleanup:
                    cleanup_confirmed=False
                    if primary is None:raise
                    try:BaseException.add_note(primary,'Terminal reservation cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
        if advance_schema_epoch and current_epoch>0:
            writer(bump_schema_epoch=True)
        cursor=0
        while True:
            registration_prepared=registration_preparer(conn,entry_id=entry,scope_sha256=scope,venue=venue,
                position_id=pid,physical_revision=carrier['physical_revision'],base_carrier_revision=carrier['revision'],
                after_record_id=cursor)
            page_epoch,next_cursor,finished=writer(registration_after=cursor,registration_prepared=registration_prepared)
            if epoch is None:epoch=page_epoch
            if page_epoch!=epoch:raise ValueError('actual terminal dependency registration epoch changed')
            if finished:break
            if next_cursor<=cursor:raise ValueError('actual terminal dependency cursor did not advance')
            cursor=next_cursor
        if not registration_preparer_proof.matches(registration_preparer):
            raise ValueError('actual bounded prefix registration PRE owner changed')
        _post_terminal_registration_bindings(registration_bindings)
        conn.execute('BEGIN');begun=True;fence()
        bookings=seek_page(conn,'bookings',entry_id=entry)
        reference=row.get('futrend_cash_abort_fence_v1')
        if reference is not None:db._verify_futrend_cash_abort_fence_reference_db(conn,reference,runtime_scope=runtime_scope,entry_id=entry)
        conn.commit();begun=False
        prefixes=db._validate_futrend_batch_prefix_pages_data(header,[r[1::2] for r in bookings],())
        def event_page(cursor):
            nonlocal begun
            conn.execute('BEGIN');begun=True;fence()
            after=None if cursor==0 else cursor
            left=seek_page(conn,'entry_events',entry_id=entry,after_record_id=after)
            right=seek_page(conn,'scope_events',scope_sha256=scope,venue=venue,position_id=pid,after_record_id=after)
            merged=merge_pages(left,right)
            conn.commit();begun=False
            return merged
        sequence_builder,sequence_builder_proof=_origin(__name__,'_stage_actual_terminal_event_sequence_data')
        if sequence_builder is not _stage_actual_terminal_event_sequence_data or not sequence_builder_proof.matches(sequence_builder):
            raise ValueError('actual terminal sequence builder differs')
        event_page.connection=conn
        sequence,count,events_sha,raw_node_sha,index_rows=sequence_builder(
            event_page,writer,scope=scope,venue=venue,pid=pid,entry=entry,symbol=symbol)
        if not sequence_builder_proof.matches(sequence_builder):
            raise ValueError('actual terminal sequence builder changed')
        writer(index_rows=tuple(index_rows),sequence_root=sequence[0],event_count=count,
            snapshot_row=(scope,entry,pid,carrier['physical_revision'],carrier['revision'],actual['claim_sha256'],epoch,cookie,
                prefixes['bookings_sha256'],sequence[0],count,events_sha,raw_node_sha))
        return dict(schema=3,kind='original_futrend_terminal_cash_sql_snapshot_v3',scope=runtime_scope,entry_identity=identity,
            claim=actual['claim'],row=row,carrier=carrier,claim_sha256=actual['claim_sha256'],carrier_sha256=digest(carrier),
            bookings=prefixes['bookings'],bookings_sha256=prefixes['bookings_sha256'],events_sha256=events_sha,
            event_sequence=dict(events_root=sequence[0],events_count=count,events_sha256=events_sha,
                raw_v1_node_sha256=raw_node_sha),prefix_epoch=epoch,schema_cookie=cookie)
    except BaseException as error:
        primary=error
        if not rollback_handled:rollback_or_retire(error)
        raise
    finally:
        if not cleanup_confirmed or not publication._native_source_post_cleanup_clear(conn):
            if primary is None:raise RuntimeError('Terminal snapshot cleanup unconfirmed; source POST skipped')
            try:BaseException.add_note(primary,'Terminal snapshot cleanup unconfirmed; source POST skipped')
            except BaseException:pass
        else:
            try:
                if primary is None and conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie:
                    raise ValueError('actual terminal temporary schema changed after snapshot')
                _source20_owners_unchanged(owners,revalidate=True)
                if not parent_proof.matches(parent):raise ValueError('actual terminal worker source changed')
                if any(not proof.matches(fn) for fn,proof in ((get,get_proof),(rollback,rollback_proof),(retire,retire_proof),(verify,verify_proof),(temp_verifier,temp_proof),
                        (seek_check,seek_check_proof),(seek_page,seek_page_proof),(merge_pages,merge_pages_proof))):
                    raise ValueError('actual terminal database/schema source changed')
            except BaseException as post_error:
                if primary is None:raise
                try:BaseException.add_note(primary,'Terminal snapshot source POST: '+type(post_error).__name__)
                except BaseException:pass


_ANCHOR_FIELDS=frozenset(('schema','kind','scope_sha256','venue','entry_id','position_id','symbol','position_type',
    'entry_identity','entry_identity_sha256','physical_set_sha256','terminal_physical_revision',
    'final_close_time','final_native_fill_ms','final_observation_interval_ms','bookings_sha256',
    'events_sha256','carrier_sha256','publication_sha256','completion_root','checkpoint_sha256',
    'descriptor_sha256','totals_root','native_sequence_root','native_count','terminal_prefix','funding_until_ms',
    'source_available_by_ms','anchor_payload_sha256'))


def validate_native_terminal_anchor_data(value):
    """Validate closed immutable anchor DATA; not a Claim, receipt or flatness grant."""
    from copy import deepcopy
    from trading.futrend_cash_batch_plan import canonical,digest,hash_text,integer,shape,stamp,token
    from trading.original_position_identity import normalize_entry_position_identity
    shape(value,_ANCHOR_FIELDS);canonical(value,32768)
    if type(value['schema']) is not int or value['schema']!=1 or value['kind']!='actual_native_terminal_anchor_v1':
        raise ValueError('explicit native terminal anchor DATA required')
    if value['venue']!='mexc' or value['position_type']!='LONG':
        raise ValueError('original native terminal venue/position required')
    token(value['entry_id'],64);token(value['position_id'],128);token(value['symbol'],24)
    if '/' in value['symbol'] or ':' in value['symbol'] or value['symbol']!=value['symbol'].upper():
        raise ValueError('canonical native terminal base symbol required')
    for name in ('scope_sha256','entry_identity_sha256','physical_set_sha256','bookings_sha256',
            'events_sha256','carrier_sha256','publication_sha256','completion_root',
            'checkpoint_sha256','descriptor_sha256','totals_root','native_sequence_root','anchor_payload_sha256'):
        hash_text(value[name])
    integer(value['terminal_physical_revision'],1);integer(value['final_native_fill_ms'],1);integer(value['native_count'],0)
    prefix=value['terminal_prefix']
    shape(prefix,('claim_sha256','carrier_revision','prefix_epoch','schema_cookie','events_root','events_count','events_sha256','raw_v1_node_sha256'))
    for name in ('claim_sha256','events_root','events_sha256','raw_v1_node_sha256'):hash_text(prefix[name])
    integer(prefix['carrier_revision'],1);integer(prefix['prefix_epoch'],0);integer(prefix['schema_cookie'],0);integer(prefix['events_count'],0)
    if prefix['events_sha256']!=value['events_sha256']:
        raise ValueError('terminal anchored event prefix digest differs')
    integer(value['funding_until_ms'],value['final_native_fill_ms']);integer(value['source_available_by_ms'],1)
    stamp(value['final_close_time'])
    interval=value['final_observation_interval_ms']
    if type(interval) is not list or len(interval)!=2:
        raise ValueError('original terminal execution observation interval required')
    integer(interval[0],1);integer(interval[1],interval[0])
    if value['final_native_fill_ms']>interval[1]:
        raise ValueError('native terminal fill exceeds original observation')
    identity=value['entry_identity']
    if type(identity) is not dict:raise ValueError('original terminal private entry identity required')
    normalized=normalize_entry_position_identity(identity,entry_id=value['entry_id'],
        symbol=value['symbol']+'/USDT:USDT',contract_size=identity.get('contract_size'))
    if (canonical(normalized)!=canonical(identity) or identity['identity_sha256']!=value['entry_identity_sha256']
            or identity['position_id']!=value['position_id']):
        raise ValueError('native terminal private entry identity differs')
    if digest({key:item for key,item in value.items() if key!='anchor_payload_sha256'})!=value['anchor_payload_sha256']:
        raise ValueError('native terminal anchor DATA digest differs')
    return deepcopy(value)


def read_actual_native_terminal_anchor_db(conn, *, runtime_scope, symbol, entry_id):
    """Read one real immutable native anchor on the caller's current SQL snapshot."""
    import json,sqlite3
    from trading.futrend_cash_batch_plan import canonical,digest,integer
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual terminal anchor read snapshot required')
    if (type(runtime_scope) is not dict or set(runtime_scope)!={'bot','mode','venue','account_scope'}
            or (runtime_scope['bot'],runtime_scope['mode'],runtime_scope['venue'])!=('FUTREND','LIVE','mexc')):
        raise ValueError('actual native terminal runtime scope required')
    scope_sha=digest(runtime_scope)
    values=conn.execute('SELECT anchor_id,scope_sha256,'
        "CASE WHEN typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB))<=256 THEN entry_id END,"
        "CASE WHEN typeof(position_id)='text' AND length(CAST(position_id AS BLOB))<=512 THEN position_id END,"
        "CASE WHEN typeof(symbol)='text' AND length(CAST(symbol AS BLOB))<=96 THEN symbol END,"
        "CASE WHEN typeof(publication_sha256)='text' AND length(CAST(publication_sha256 AS BLOB))=64 THEN publication_sha256 END,"
        "CASE WHEN typeof(anchor_payload_sha256)='text' AND length(CAST(anchor_payload_sha256 AS BLOB))=64 THEN anchor_payload_sha256 END,"
        'CASE WHEN typeof(anchor_body)=\'blob\' AND length(anchor_body)<=32768 '
        'THEN anchor_body END FROM main.futrend_native_terminal_anchors_v1 '
        'WHERE scope_sha256=? AND entry_id=? LIMIT 2',(scope_sha,entry_id)).fetchall()
    if not values:return None
    if len(values)!=1:raise ValueError('ambiguous native terminal anchor generation')
    row=tuple(values[0]);integer(row[0],1);raw=row[7]
    if type(raw) is not bytes:raise ValueError('bounded native terminal anchor bytes required')
    body=validate_native_terminal_anchor_data(json.loads(raw))
    if (canonical(body,32768)!=raw or tuple(body[name] for name in
            ('scope_sha256','entry_id','position_id','symbol','publication_sha256','anchor_payload_sha256'))!=row[1:7]
            or body['scope_sha256']!=scope_sha or body['symbol']!=symbol):
        raise ValueError('actual native terminal anchor SQL projection differs')
    return dict(body,anchor_id=row[0])



def read_next_actual_native_terminal_anchor_db(conn, *, runtime_scope, after_anchor_id):
    """One indexed native-anchor seek in this original read snapshot."""
    import sqlite3
    from trading.futrend_cash_batch_plan import digest,integer
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual native terminal seek snapshot required')
    integer(after_anchor_id,0)
    if (type(runtime_scope) is not dict or set(runtime_scope)!={'bot','mode','venue','account_scope'}
            or (runtime_scope['bot'],runtime_scope['mode'],runtime_scope['venue'])!=('FUTREND','LIVE','mexc')):
        raise ValueError('actual native terminal seek scope required')
    query=('SELECT anchor_id,'
        "CASE WHEN typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB))<=256 THEN entry_id END,"
        "CASE WHEN typeof(symbol)='text' AND length(CAST(symbol AS BLOB))<=96 THEN symbol END "
        'FROM main.futrend_native_terminal_anchors_v1 '
        'INDEXED BY idx_futrend_native_terminal_anchor_scope_v1 '
        'WHERE scope_sha256=? AND anchor_id>? ORDER BY anchor_id LIMIT 1')
    lower=after_anchor_id
    row=conn.execute(query,(digest(runtime_scope),lower)).fetchone()
    if row is None and lower:
        lower=0
        row=conn.execute(query,(digest(runtime_scope),lower)).fetchone()
    if row is None:return None
    if type(row[1]) is not str or type(row[2]) is not str:
        raise ValueError('actual indexed native terminal anchor fields exceed bounds')
    anchor=read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,symbol=row[2],entry_id=row[1])
    if anchor is None or anchor['anchor_id']!=row[0] or row[0]<=lower:
        raise ValueError('actual indexed native terminal anchor identity changed')
    return anchor



def prepare_native_terminal_anchor_data(*,runtime_scope,symbol,snapshot,publication,totals,completion_row,completion_node):
    """Prepare bounded anchor DATA from caller-validated facts; this grants no write."""
    from copy import deepcopy
    from trading.futrend_cash_batch_plan import TRADE_FIELDS,canonical,digest,physical_set_sha256
    from trading.futures_physical_close_pending import FIELD,RETIRED_FIELD,validate_physical_pending
    from trading.native_cash_price_evidence_v4 import validate_retired_checkpoint_v2
    if (type(snapshot) is not dict or snapshot.get('schema')!=3
            or snapshot.get('kind')!='original_futrend_terminal_cash_sql_snapshot_v3'
            or snapshot.get('scope')!=runtime_scope or type(publication) is not dict
            or type(totals) is not dict or type(completion_row) is not tuple or len(completion_row)!=12
            or type(completion_node) is not dict):
        raise ValueError('actual terminal source/complete publication DATA required')
    row=snapshot['row'];carrier=validate_physical_pending(snapshot['carrier'],row=row,bot_name='FUTREND',
        mode_is_sim=False,symbol=symbol,runtime_scope=runtime_scope)
    marker=validate_retired_checkpoint_v2(row.get(RETIRED_FIELD),row=row,runtime_scope=runtime_scope)
    if (row.get(FIELD)!=carrier or carrier['batch'] is not None or carrier['remaining_contracts']!=0
            or not carrier['fragments'] or any(fragment['cash_state']!='BOOKED' for fragment in carrier['fragments'])
            or row.get('verified_flat_pending_accounting') is not True
            or digest(carrier)!=snapshot['carrier_sha256']
            or marker['actual_bookings_sha256']!=snapshot['bookings_sha256']
            or marker['actual_events_sha256']!=snapshot['events_sha256']):
        raise ValueError('actual current terminal physical/retired prefix differs')
    header=publication['header'];summary=publication['summary'];descriptor=publication['descriptor']
    if (header['scope']!=runtime_scope or header['symbol']!=symbol or header['entry_id']!=carrier['entry_id']
            or header['position_id']!=snapshot['entry_identity']['position_id']
            or header['physical_revision']!=carrier['physical_revision']
            or header['physical_set_sha256']!=physical_set_sha256(carrier)
            or summary['publication_sha256']!=marker['publication_sha256']
            or header['source_plan_sha256']!=marker['plan_sha256']
            or descriptor['batch_sha256']!=marker['batch_sha256']
            or completion_row[0]!=marker['publication_sha256'] or completion_row[2]!=digest(marker)
            or completion_row[3]!=marker['held_carrier_sha256'] or completion_row[4]!=digest(carrier)
            or completion_row[11]!=canonical(marker,4096)
            or totals['examined_count']!=header['native_count']
            or totals['source_available_by_ms']!=summary['source_available_by_ms']):
        raise ValueError('actual terminal completion/publication generation differs')
    if (set(completion_node)!={'schema','kind','publication_sha256','publication_root','totals_root',
            'physical_trade_keys','checkpoint_sha256'} or completion_node['schema']!=4
            or completion_node['kind']!='actual_physical_price_completion_v4'
            or completion_node['publication_sha256']!=marker['publication_sha256']
            or completion_node['publication_root']!=summary['publication_root']
            or completion_node['totals_root']!=summary['totals_root']
            or completion_node['checkpoint_sha256']!=completion_row[2]):
        raise ValueError('actual terminal sealed completion DATA differs')
    trades={item['id']:item for item in snapshot['bookings']}
    if len(trades)!=len(snapshot['bookings']) or len(trades)!=len(carrier['fragments']):
        raise ValueError('actual terminal full physical trade inventory differs')
    keys=[]
    for fragment in carrier['fragments']:
        key=fragment['trade_key'];trade=trades.get(key['trade_id'])
        if (trade is None or trade['entry_id']!=carrier['entry_id'] or trade['exchange_order_id']!=fragment['order_id']
                or key['payload_sha256']!=digest({name:trade[name] for name in TRADE_FIELDS})):
            raise ValueError('actual terminal BOOKED trade/physical fragment differs')
        keys.append(dict(consumer_id=fragment['consumer_id'],trade_key=deepcopy(key)))
    if keys!=completion_node['physical_trade_keys']:
        raise ValueError('actual sealed complete physical trade keys differ')
    last=carrier['fragments'][-1];identity=deepcopy(snapshot['entry_identity'])
    anchor=dict(schema=1,kind='actual_native_terminal_anchor_v1',scope_sha256=digest(runtime_scope),
        venue=runtime_scope['venue'],entry_id=carrier['entry_id'],position_id=identity['position_id'],symbol=symbol,
        position_type=carrier['position_type'],entry_identity=identity,entry_identity_sha256=identity['identity_sha256'],
        physical_set_sha256=physical_set_sha256(carrier),terminal_physical_revision=carrier['physical_revision'],
        final_close_time=last['observed_close_time'],final_native_fill_ms=last['native_fill_ms'],
        final_observation_interval_ms=deepcopy(last['execution_observed_interval_ms']),
        bookings_sha256=snapshot['bookings_sha256'],events_sha256=snapshot['events_sha256'],
        carrier_sha256=snapshot['carrier_sha256'],publication_sha256=marker['publication_sha256'],
        completion_root=completion_row[1],checkpoint_sha256=completion_row[2],descriptor_sha256=descriptor['batch_sha256'],
        totals_root=summary['totals_root'],native_sequence_root=header['native_sequence_root'],native_count=header['native_count'],
        terminal_prefix=dict(claim_sha256=snapshot['claim_sha256'],carrier_revision=carrier['revision'],
            prefix_epoch=snapshot['prefix_epoch'],schema_cookie=snapshot['schema_cookie'],**deepcopy(snapshot['event_sequence'])),
        funding_until_ms=header['source_windows']['funding_until_ms'],source_available_by_ms=totals['source_available_by_ms'])
    anchor['anchor_payload_sha256']=digest(anchor)
    return validate_native_terminal_anchor_data(anchor)



def finalize_actual_native_terminal_anchor_db(*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):
    """Genuine completed terminal publication: atomically anchor and release its Claim.

    Full immutable completion and source DATA are read before the short State
    reservation. A missing current eligible completion returns None so the
    original worker can collect another terminal Source20 generation.
    """
    import sys,threading
    from core import database as db,futrend_cash_publication_sql_v1 as publication
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation
    from trading.futrend_cash_batch_plan import canonical,digest,hash_text
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.native_training_qualification import _origin
    from trading.futures_physical_close_pending import FIELD,RETIRED_FIELD
    wrapper,wrapper_proof=_origin('core.database','finalize_futrend_native_terminal_anchor_db')
    worker,worker_proof=_origin('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')
    frame=sys._getframe(1);parent=frame.f_back
    if (frame.f_code is not wrapper.__code__ or frame.f_globals is not wrapper.__globals__
            or parent is None or parent.f_code is not worker.__code__ or parent.f_globals is not worker.__globals__
            or frame.f_locals.get('runtime_scope') is not runtime_scope
            or frame.f_locals.get('expected_row') is not expected_row
            or frame.f_locals.get('expected_claim_extra') is not expected_claim_extra
            or parent.f_locals.get('row') is not expected_row or parent.f_locals.get('extra') is not expected_claim_extra
            or parent.f_locals.get('scope') is not runtime_scope or parent.f_locals.get('symbol')!=symbol
            or not wrapper_proof.matches(wrapper) or not worker_proof.matches(worker)):
        raise ValueError('actual native terminal finalizer worker/DB dispatch required')
    host=parent.f_locals.get('host');snapshot=parent.f_locals.get('snapshot')
    if host is None or type(snapshot) is not dict or parent.f_locals.get('snapshot') is not snapshot:
        raise ValueError('actual native terminal worker snapshot missing')
    _require_worker_context(host,runtime_scope)
    exchange=host.ex;wrapper_namespace=vars(exchange);base=wrapper_namespace.get('_base')
    if base is None:raise ValueError('actual terminal worker base absent')
    base_namespace=vars(base);venue_ref=base_namespace.get('id');key_ref=base_namespace.get('apiKey')
    thread=threading.current_thread();shutdown=host._shutdown_event
    if (type(venue_ref) is not str or venue_ref!=runtime_scope['venue'] or type(key_ref) is not str or not key_ref):
        raise ValueError('actual terminal worker scope metadata differs')
    def worker_identity():
        if (threading.current_thread() is not thread or host._reconcile_thread is not thread
                or host._shutdown_event is not shutdown or shutdown.is_set() is not False
                or host.ex is not exchange or vars(exchange) is not wrapper_namespace
                or wrapper_namespace.get('_base') is not base or vars(base) is not base_namespace
                or base_namespace.get('id') is not venue_ref or base_namespace.get('apiKey') is not key_ref):
            raise ValueError('actual terminal worker identity changed')
    for expected in (expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):
        hash_text(expected)
    if (snapshot.get('schema')!=3 or snapshot.get('kind')!='original_futrend_terminal_cash_sql_snapshot_v3'
            or tuple(snapshot.get(key) for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))
                !=(expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256)):
        raise ValueError('actual native terminal snapshot arguments differ')
    marker=expected_row.get(RETIRED_FIELD);carrier=snapshot['carrier']
    if (type(marker) is not dict or marker.get('schema')!=2 or carrier.get('batch') is not None
            or carrier.get('remaining_contracts')!=0 or not carrier.get('fragments')
            or any(fragment['cash_state']!='BOOKED' for fragment in carrier['fragments'])):
        return None
    # Existing completion can predate later physical work; never treat it as a
    # terminal grant. The worker must collect a later original publication.
    conn=db.get_connection()
    if conn.in_transaction:raise ValueError('actual native terminal PRE requires idle connection')
    verify,verify_proof=_origin('core.futrend_cash_publication_sql_v1','verify_schema23')
    temp_verifier,temp_proof=_origin('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db')
    read_values,values_proof=_origin('core.futrend_allocation_dag_sql_v1','_read_actual_replay_values_db')
    native_schema,native_schema_proof=_origin('core.futrend_allocation_dag_sql_v1','_verify_actual_native_schema_db')
    release,release_proof=_origin('core.database','_release_active_reservation_for_claim_db')
    retirement,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    rollback,rollback_proof=_origin('core.database','_rollback_transaction_preserving')
    select,select_proof=_origin('core.database','_select_futrend_owned_claim_rows_db')
    metadata_factory,metadata_factory_proof=_origin('core.futrend_cash_publication_sql_v1','_prepare_financial_metadata_source_guard_data')
    header_reader,header_proof=_origin('core.futrend_cash_publication_sql_v1','_read_header_summary_db')
    initial_totals,initial_totals_proof=_origin('core.futrend_cash_publication_sql_v1','_initial_totals_data')
    from trading import funding_allocation_v3_r1 as r1
    rational,rational_proof=_origin('trading.funding_allocation_v3_r1','rational')
    anchor_preparer,anchor_proof=_origin('core.futrend_native_terminal_v1','prepare_native_terminal_anchor_data')
    anchor_validator,validator_proof=_origin('core.futrend_native_terminal_v1','validate_native_terminal_anchor_data')
    price_preparer,price_preparer_proof=_origin('core.futrend_cash_publication_sql_v1','prepare_retained_native_price_binding_db')
    binding_reader,binding_reader_proof=_origin('core.futrend_cash_publication_sql_v1','read_retained_native_price_binding_db')
    evidence_decoder,evidence_proof=_origin('trading.funding_evidence','decode_funding_evidence')
    from trading import position_cash_batch_evidence as legacy_evidence
    from core import futrend_allocation_dag_sql_v1 as dag
    legacy_prepare,legacy_prepare_proof=_origin('trading.position_cash_batch_evidence','prepare_position_cash_prefix_stream_data')
    legacy_bind,legacy_bind_proof=_origin('trading.position_cash_batch_evidence','bind_position_cash_batch_evidence_stream_data')
    descriptor_read,descriptor_read_proof=_origin('core.database','_read_futrend_cash_descriptor_raw_db')
    descriptor_validate,descriptor_validate_proof=_origin('core.database','_validate_futrend_cash_descriptor_raw_db')
    lookup_init,lookup_init_proof=_origin('core.futrend_allocation_dag_sql_v1','_ActualPrefixSequenceNodeLookup.__init__')
    lookup_call,lookup_call_proof=_origin('core.futrend_allocation_dag_sql_v1','_ActualPrefixSequenceNodeLookup.__call__')
    functions=((verify,verify_proof),(temp_verifier,temp_proof),(read_values,values_proof),(native_schema,native_schema_proof),
        (release,release_proof),(retirement,retirement_proof),
        (rollback,rollback_proof),(select,select_proof),(metadata_factory,metadata_factory_proof),
        (header_reader,header_proof),(initial_totals,initial_totals_proof),(rational,rational_proof),
        (anchor_preparer,anchor_proof),(anchor_validator,validator_proof),
        (price_preparer,price_preparer_proof),(binding_reader,binding_reader_proof),(evidence_decoder,evidence_proof),
        (legacy_prepare,legacy_prepare_proof),(legacy_bind,legacy_bind_proof),
        (descriptor_read,descriptor_read_proof),(descriptor_validate,descriptor_validate_proof),
        (lookup_init,lookup_init_proof),(lookup_call,lookup_call_proof))
    if (verify is not publication.verify_schema23 or temp_verifier is not publication._verify_temporary_sql_profile_db
            or release is not db._release_active_reservation_for_claim_db
            or retirement is not db._retire_failed_native_publication_connection_db or rollback is not db._rollback_transaction_preserving
            or select is not db._select_futrend_owned_claim_rows_db
            or metadata_factory is not publication._prepare_financial_metadata_source_guard_data
            or header_reader is not publication._read_header_summary_db or initial_totals is not publication._initial_totals_data
            or rational is not r1.rational
            or anchor_preparer is not prepare_native_terminal_anchor_data or anchor_validator is not validate_native_terminal_anchor_data
            or price_preparer is not publication.prepare_retained_native_price_binding_db
            or binding_reader is not publication.read_retained_native_price_binding_db
            or legacy_prepare is not legacy_evidence.prepare_position_cash_prefix_stream_data
            or legacy_bind is not legacy_evidence.bind_position_cash_batch_evidence_stream_data
            or descriptor_read is not db._read_futrend_cash_descriptor_raw_db
            or descriptor_validate is not db._validate_futrend_cash_descriptor_raw_db
            or lookup_init is not dag._ActualPrefixSequenceNodeLookup.__init__
            or lookup_call is not dag._ActualPrefixSequenceNodeLookup.__call__
            or any(not proof.matches(fn) for fn,proof in functions)):
        raise ValueError('actual terminal finalizer source owners differ')
    retirement_code,retirement_globals=retirement.__code__,retirement.__globals__
    columns=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    def raw_claim():
        rows=select(conn,symbol=symbol)
        if len(rows)!=1:raise ValueError('actual terminal SQL Claim absent or ambiguous')
        result=[]
        for name in columns:
            value=rows[0][name]
            if type(value) not in (type(None),int,float,str,bytes):raise ValueError('unexpected terminal SQL scalar')
            result.append((type(value),float.hex(value) if type(value) is float else value))
        return tuple(result),dict(rows[0])
    started=False;primary=None;cleanup_confirmed=True;guard=None
    try:
        conn.execute('BEGIN');started=True
        if verify(conn) is not True:raise ValueError('actual terminal schema is not qualified')
        native_schema(conn)
        temp_cookie=temp_verifier(conn)
        before,raw=raw_claim()
        data=header_reader(conn,marker['publication_sha256'])
        metadata=publication._financial_metadata_db(conn,data,symbol=symbol,consumer_id=None)
        completion_size=conn.execute('SELECT typeof(checkpoint_body),length(checkpoint_body) FROM main.'+publication.COMPLETIONS+
            ' WHERE publication_sha256=?',(marker['publication_sha256'],)).fetchone()
        if completion_size is not None and (completion_size[0]!='blob' or type(completion_size[1]) is not int
                or not 0<completion_size[1]<=4096):
            raise ValueError('actual terminal completion body exceeds original bound')
        completion=None if completion_size is None else conn.execute('SELECT '+','.join(publication.COMPLETION_COLUMNS)+' FROM main.'+publication.COMPLETIONS+
            ' WHERE publication_sha256=?',(marker['publication_sha256'],)).fetchone()
        last=conn.execute('SELECT page_index,scan_to,page_root,totals_root FROM main.'+publication.PAGES+
            ' WHERE publication_sha256=? ORDER BY page_index DESC LIMIT 1',(marker['publication_sha256'],)).fetchone()
        uid=conn.execute('SELECT available_by_ms,receipt_sha256,source_operation_id FROM '
            'main.futrend_settlement_uid_read_receipts_v2 WHERE receipt_id=?',(data['header']['uid_receipt_id'],)).fetchone()
        conn.commit();started=False
        actual=db._validate_futrend_actual_cash_claim_raw_db(raw,runtime_scope=runtime_scope,symbol=symbol,
            expected_row=expected_row,expected_claim_extra=expected_claim_extra)
        if (actual['claim_sha256']!=expected_claim_sha256 or digest(actual['carrier'])!=expected_carrier_sha256
                or metadata['prefix_epoch']!=snapshot['prefix_epoch'] or metadata['schema_cookie']!=snapshot['schema_cookie']
                or metadata['temporary_schema_cookie']!=temp_cookie):
            raise ValueError('actual terminal Claim/Prefix/Schema PRE differs')
        if completion is None:return None
        completion=tuple(completion);header=data['header'];summary=data['summary']
        # Historical totals remain readable, but do not prove per-event OPEN.
        if type(header.get('totals_abi_version')) is not int or header['totals_abi_version']!=2:
            return None
        if (header['physical_revision']!=carrier['physical_revision']
                or completion[4]!=expected_carrier_sha256
                or metadata['current_head_epoch']!=completion[7]
                or metadata['current_head_epoch']!=header['head_epoch']
                or metadata['prefix_epoch']!=completion[8]
                or metadata['publication_epoch']!=completion[9]
                or metadata['schema_cookie']!=completion[10]
                or header['source_windows']['funding_until_ms']<carrier['fragments'][-1]['native_fill_ms']):
            return None
        publication_node,totals,completion_node=read_values(conn,
            (summary['publication_root'],summary['totals_root'],completion[1]))
        expected_publication=dict(schema=4,kind='actual_complete_native_publication_v4',
            publication_sha256=summary['publication_sha256'],native_sequence_root=header['native_sequence_root'],
            native_count=header['native_count'],page_count=summary['page_count'],
            last_page_root=None if last is None else last[2],totals_root=summary['totals_root'],
            uid_receipt_sha256=header['uid_receipt_sha256'])
        if (publication_node!=expected_publication
                or header['native_count']==0 and last is not None
                or header['native_count']>0 and (last is None or tuple(last[:2])!=(summary['page_count']-1,header['native_count']) or last[3]!=summary['totals_root'])
                or uid is None or tuple(uid)!=(header['source_available_by_ms'],header['uid_receipt_sha256'],header['source_operation_id'])
                or totals.get('schema')!=5 or totals.get('kind')!='actual_coupled_native_publication_totals_v5'
                or totals.get('examined_count')!=header['native_count']
                or totals.get('source_available_by_ms')!=summary['source_available_by_ms']
                or totals['source_available_by_ms']<header['source_available_by_ms']
                or header['native_count']==0 and totals!=initial_totals(header)):
            raise ValueError('actual terminal complete source/totals/UID sealed roots differ')
        if (type(totals.get('open_unknown_event_count')) is not int
                or type(totals.get('open_nonzero_event_count')) is not int
                or type(totals.get('unresolved_event_count')) is not int
                or totals['open_unknown_event_count']!=0 or totals['open_nonzero_event_count']!=0
                or totals['unresolved_event_count']!=0
                or rational(totals['open_exact_cost'])!=0 or rational(totals['unresolved_exact'])!=0):
            return None
        anchor=anchor_preparer(runtime_scope=runtime_scope,symbol=symbol,snapshot=snapshot,
            publication=data,totals=totals,completion_row=completion,completion_node=completion_node)
        # Each native trade is independently read through the original
        # ID-bound publication PRE and original 37-field/P+B receiver. The
        # bounded physical set is at most 128; this is before State/Writer.
        from trading.futrend_cash_batch_plan import TRADE_FIELDS
        trades={item['id']:item for item in snapshot['bookings']};legacy_prefix=None;legacy_cache={}
        for fragment in carrier['fragments']:
            trade_id=fragment['trade_key']['trade_id'];trade=trades[trade_id]
            evidence=evidence_decoder(trade['funding_evidence_json'])
            if type(evidence) is not dict or type(evidence.get('schema_version')) is not int:
                raise ValueError('actual original trade funding evidence missing')
            if evidence['schema_version']==3:
                if legacy_prefix is None:
                    conn.execute('BEGIN');started=True
                    seal=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 '
                        'WHERE sequence_root=?',(snapshot['event_sequence']['events_root'],)).fetchone()
                    if seal is None or tuple(seal)!=(snapshot['event_sequence']['events_count'],):
                        raise ValueError('actual terminal legacy-prefix sequence seal differs')
                    conn.commit();started=False
                    lookup=dag._ActualPrefixSequenceNodeLookup(conn)
                    legacy_prefix=legacy_prepare(actual_bookings=snapshot['bookings'],
                        event_sequence=snapshot['event_sequence'],lookup=lookup)
                    if legacy_prefix['bookings_sha256']!=snapshot['bookings_sha256']:
                        raise ValueError('actual terminal streamed legacy booking inventory differs')
                batch_sha=evidence['batch']['batch_sha256']
                if batch_sha not in legacy_cache:
                    conn.execute('BEGIN');started=True
                    raw_descriptor=descriptor_read(conn,batch_sha,budget=dict(bytes=0,maximum=16777216))
                    conn.commit();started=False
                    legacy_cache[batch_sha]=descriptor_validate(batch_sha,raw_descriptor)
                descriptor,legacy_plan=legacy_cache[batch_sha];header_legacy=legacy_plan['header']
                if (header_legacy['scope']!=runtime_scope or header_legacy['entry_id']!=carrier['entry_id']
                        or header_legacy['position_id']!=snapshot['entry_identity']['position_id']
                        or header_legacy['entry_identity_sha256']!=snapshot['entry_identity']['identity_sha256']
                        or header_legacy['symbol']!=symbol or header_legacy['position_type']!=carrier['position_type']
                        or header_legacy['buy_time']!=carrier['buy_time']):
                    raise ValueError('actual historical legacy plan generation differs')
                bound=legacy_bind(evidence,plan=legacy_plan,batch_sha256=descriptor['batch_sha256'],prefix_data=legacy_prefix)
                matches=[item for item in legacy_plan['fragments'] if item['consumer_id']==fragment['consumer_id']]
                if (len(matches)!=1 or bound['evidence']['batch']['consumer_id']!=fragment['consumer_id']
                        or matches[0]['order_id']!=fragment['order_id']
                        or canonical({key:trade[key] for key in matches[0]['trade_operands']})!=canonical(matches[0]['trade_operands'])):
                    raise ValueError('actual original legacy price/B/physical readback differs')
            elif evidence['schema_version']==4:
                publication_prepared=price_preparer(conn,trade_id,runtime_scope)
                conn.execute('BEGIN');started=True
                retained=binding_reader(conn,trade_id,runtime_scope,publication_prepared=publication_prepared)
                conn.commit();started=False
                if (type(retained) is not dict or set(retained)!={'payload','binding','publication','descriptor','trade_id'}
                        or retained['trade_id']!=trade_id or retained['binding']['consumer_id']!=fragment['consumer_id']
                        or retained['binding']['entry_id']!=carrier['entry_id'] or retained['binding']['scope']!=runtime_scope
                        or canonical(retained['payload'])!=canonical({name:trade[name] for name in TRADE_FIELDS})):
                    raise ValueError('actual original native price/B/physical readback differs')
            else:
                raise ValueError('actual retained trade has unsupported funding evidence version')
        raw_anchor=canonical(anchor,32768)
        # Every source proof and encoded preimage is prepared before State/SQL.
        if any(not proof.matches(fn) for fn,proof in functions) or not wrapper_proof.matches(wrapper) or not worker_proof.matches(worker):
            raise ValueError('actual terminal finalizer source changed during PRE')
        metadata_guard,metadata_proofs=metadata_factory()
        metadata_guard()
        select_code,select_globals=select.__code__,select.__globals__
        release_code,release_globals=release.__code__,release.__globals__
        if any(fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                for fn in (select,release,retirement)):
            raise ValueError('actual terminal SQL owner callable profile differs')
        bindings=_bind_actual_allocation_state_guard();guards=dict(symbol=symbol)
        guard=bindings[2](host.state,symbol,expected_row=expected_row)
        owner,state_row,generation=next(guard)
        _assert_actual_allocation_reservation(host,guards,bindings,owner,state_row,generation)
        conn.execute('BEGIN IMMEDIATE');started=True
        worker_identity()
        current,_=raw_claim()
        retained_completion=conn.execute('SELECT '+','.join(publication.COMPLETION_COLUMNS[:-1])+' FROM main.'+publication.COMPLETIONS+
            ' WHERE publication_sha256=?',(marker['publication_sha256'],)).fetchone()
        metadata_guard()
        if (current!=before or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=snapshot['schema_cookie']
                or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie
                or retained_completion is None or tuple(retained_completion)!=completion[:-1]
                or select is not db._select_futrend_owned_claim_rows_db or select.__code__ is not select_code
                or select.__globals__ is not select_globals or release is not db._release_active_reservation_for_claim_db
                or release.__code__ is not release_code or release.__globals__ is not release_globals
                or any(fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None for fn in (select,release))
                or publication._financial_metadata_db(conn,data,symbol=symbol,consumer_id=None)!=metadata):
            raise ValueError('actual terminal Claim/completion/financial metadata CAS changed')
        existing=conn.execute('SELECT 1 FROM main.futrend_native_terminal_anchors_v1 '
            'WHERE scope_sha256=? AND entry_id=?',(anchor['scope_sha256'],anchor['entry_id'])).fetchone()
        legacy_existing=conn.execute('SELECT 1 FROM main.futrend_closed_cash_anchors_v1 '
            'WHERE scope_sha256=? AND entry_id=? LIMIT 1',(anchor['scope_sha256'],anchor['entry_id'])).fetchone()
        if existing is not None or legacy_existing is not None:
            raise ValueError('actual native/legacy closed anchor conflicts with active generation')
        cursor=conn.execute('INSERT INTO main.futrend_native_terminal_anchors_v1 '
            '(scope_sha256,entry_id,position_id,symbol,publication_sha256,anchor_payload_sha256,anchor_body) '
            'VALUES (?,?,?,?,?,?,?)',(anchor['scope_sha256'],anchor['entry_id'],anchor['position_id'],symbol,
                anchor['publication_sha256'],anchor['anchor_payload_sha256'],raw_anchor))
        anchor_id=cursor.lastrowid;cursor.close()
        if type(anchor_id) is not int or anchor_id<=0:raise ValueError('actual native terminal anchor identity absent')
        stored=conn.execute('SELECT scope_sha256,entry_id,position_id,symbol,publication_sha256,anchor_payload_sha256,anchor_body '
            'FROM main.futrend_native_terminal_anchors_v1 WHERE anchor_id=?',(anchor_id,)).fetchone()
        if stored is None or tuple(stored)!=(anchor['scope_sha256'],anchor['entry_id'],anchor['position_id'],symbol,
                anchor['publication_sha256'],anchor['anchor_payload_sha256'],raw_anchor):
            raise ValueError('actual native terminal anchor INSERT readback differs')
        if release(conn,bot_name='FUTREND',symbol=symbol,entry_id=carrier['entry_id']) is not True:
            raise ValueError('original terminal reservation release failed')
        removed=conn.execute("DELETE FROM main.bot_open_positions WHERE bot_name='FUTREND' AND symbol=? AND state='OPEN'",(symbol,))
        if removed.rowcount!=1:raise ValueError('actual exact terminal Claim deletion failed')
        if publication._read_claim_epoch_db(conn,symbol)!=metadata['claim_epoch']+1:
            raise ValueError('actual terminal Claim deletion epoch differs')
        _assert_actual_allocation_reservation(host,guards,bindings,owner,state_row,generation)
        metadata_guard();worker_identity()
        if conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie:
            raise ValueError('actual terminal TEMP schema changed before commit')
        conn.commit();started=False
        return dict(anchor,anchor_id=anchor_id)
    except BaseException as error:
        primary=error
        try:
            transaction_open=conn.in_transaction
        except BaseException:
            transaction_open=True
        if started or transaction_open:
            needs_retirement=False
            try:
                needs_retirement=rollback(conn,error,'native terminal finalizer') is not True
            except BaseException as cleanup:
                needs_retirement=True
                try:BaseException.add_note(error,'Native terminal transaction cleanup: '+type(cleanup).__name__)
                except BaseException:pass
            if needs_retirement:
                try:
                    if ('retirement_code' not in locals() or retirement is not db._retire_failed_native_publication_connection_db
                            or retirement.__code__ is not retirement_code or retirement.__globals__ is not retirement_globals
                            or retirement(conn,error) is not True):cleanup_confirmed=False
                except BaseException as cleanup:
                    cleanup_confirmed=False
                    try:BaseException.add_note(error,'Native terminal retirement: '+type(cleanup).__name__)
                    except BaseException:pass
            if not cleanup_confirmed:
                try:BaseException.add_note(error,'Native terminal rollback and handle close remain unconfirmed')
                except BaseException:pass
        raise
    finally:
        try:
            if guard is not None:guard.close()
        except BaseException as cleanup:
            cleanup_confirmed=False
            if primary is None:raise
            try:BaseException.add_note(primary,'Native terminal state cleanup: '+type(cleanup).__name__)
            except BaseException:pass
        if not cleanup_confirmed or not publication._native_source_post_cleanup_clear(conn):
            if primary is None:raise RuntimeError('Native terminal cleanup unconfirmed; source POST skipped')
            try:BaseException.add_note(primary,'Native terminal cleanup unconfirmed; source POST skipped')
            except BaseException:pass
        else:
            try:
                if (any(not proof.matches(fn) for fn,proof in functions) or not wrapper_proof.matches(wrapper)
                        or not worker_proof.matches(worker)
                        or any(not proof.matches(fn) for fn,proof in locals().get('metadata_proofs',()))):
                    raise ValueError('actual terminal finalizer source changed')
            except BaseException as cleanup:
                if primary is None:raise
                try:BaseException.add_note(primary,'Native terminal source POST: '+type(cleanup).__name__)
                except BaseException:pass



def _rebuild_native_closed_prefix_db(conn,*,runtime_scope,symbol,anchor,epoch,cookie,temp_cookie):
    """Rebuild the genuine current closed prefix under the immutable anchor CAS."""
    from core import futrend_allocation_prefix_epoch_v1 as owner
    from core import futrend_publication_recovery_seeks_v4 as seeks
    from core.futrend_allocation_sql_v3 import _bind_actual_source20_owners,_source20_owners_unchanged
    from core.futrend_allocation_dag_sql_v1 import _stage_replay_node_page_db
    from trading.native_training_qualification import _origin
    registration_bindings=_prepare_terminal_registration_bindings()
    source_owners=_bind_actual_source20_owners()
    specs=((owner,'prepare_actual_prefix_registration_page_db'),(owner,'_register_prefix_subject_db'),
        (owner,'_read_actual_prefix_epoch_db'),(seeks,'read_actual_seek_page_db'),
        (seeks,'merge_actual_event_seek_pages_data'))
    bound=[]
    for module,name in specs:
        function,proof=_origin(module.__name__,name)
        if getattr(module,name) is not function or not proof.matches(function):
            raise ValueError('actual native closed prefix owner differs')
        bound.append((function,proof))
    prepare,register,read_epoch,page,merge=(pair[0] for pair in bound)
    builder,builder_proof=_origin(__name__,'_stage_actual_terminal_event_sequence_data')
    if builder is not _stage_actual_terminal_event_sequence_data or not builder_proof.matches(builder):
        raise ValueError('actual native closed sequence builder differs')
    entry=anchor['entry_id'];scope=anchor['scope_sha256'];pid=anchor['position_id'];venue=runtime_scope['venue']
    prefix=anchor['terminal_prefix'];physical=anchor['terminal_physical_revision'];revision=prefix['carrier_revision']
    expected_anchor=(anchor['anchor_id'],scope,entry,pid,symbol,anchor['publication_sha256'],anchor['anchor_payload_sha256'])
    def fence():
        _assert_terminal_registration_bindings(registration_bindings)
        _source20_owners_unchanged(source_owners)
        raw=conn.execute('SELECT anchor_id,scope_sha256,entry_id,position_id,symbol,publication_sha256,anchor_payload_sha256 '
            'FROM main.futrend_native_terminal_anchors_v1 WHERE anchor_id=?',(anchor['anchor_id'],)).fetchone()
        if (raw is None or tuple(raw)!=expected_anchor or read_epoch(conn,entry,scope,venue,pid)!=epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie
                or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie):
            raise ValueError('actual native closed anchor/prefix/schema changed')
    def writer(prepared=(),index_rows=(),sequence_root=None,event_count=None,registration_after=None,
            registration_prepared=None,snapshot_row=None):
        conn.execute('BEGIN IMMEDIATE')
        fence();result=None
        if registration_after is not None:
            result=register(conn,entry,scope,venue,pid,physical,revision,
                after_record_id=registration_after,prepared=registration_prepared)
            if result[0]!=epoch:raise ValueError('actual native closed registration epoch changed')
        if prepared:_stage_replay_node_page_db(conn,prepared)
        for ordinal,event_id,record_root,batch_sha in index_rows:
            old=conn.execute('SELECT ordinal,record_root FROM main.futrend_prefix_sequence_event_index_v2 '
                'WHERE sequence_root=? AND event_id=?',(sequence_root,event_id)).fetchone()
            if old is None:conn.execute('INSERT INTO main.futrend_prefix_sequence_event_index_v2 VALUES (?,?,?,?)',
                (sequence_root,event_id,ordinal,record_root))
            elif tuple(old)!=(ordinal,record_root):raise ValueError('actual native closed event index differs')
            member=conn.execute('SELECT batch_sha256 FROM main.futrend_prefix_sequence_batch_memberships_v2 '
                'WHERE sequence_root=? AND event_id=?',(sequence_root,event_id)).fetchone()
            if member is None:conn.execute('INSERT INTO main.futrend_prefix_sequence_batch_memberships_v2 VALUES (?,?,?)',
                (sequence_root,batch_sha,event_id))
            elif tuple(member)!=(batch_sha,):raise ValueError('actual native closed event membership differs')
        if event_count is not None:
            old=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
                (sequence_root,)).fetchone()
            if old is None:conn.execute('INSERT INTO main.futrend_prefix_sequence_event_index_seals_v2 VALUES (?,?)',
                (sequence_root,event_count))
            elif tuple(old)!=(event_count,):raise ValueError('actual native closed index seal differs')
        if snapshot_row is not None:
            existing=conn.execute('SELECT scope_sha256,entry_id,position_id,physical_revision,carrier_revision,claim_sha256,'
                'prefix_epoch,schema_cookie,bookings_sha256,events_root,events_count,events_sha256,raw_v1_node_sha256 '
                'FROM main.futrend_native_terminal_prefix_snapshots_v1 WHERE scope_sha256=? AND entry_id=? '
                'AND position_id=? AND physical_revision=? AND carrier_revision=? AND claim_sha256=? '
                'AND prefix_epoch=? AND schema_cookie=?',snapshot_row[:8]).fetchone()
            if existing is None:conn.execute('INSERT INTO main.futrend_native_terminal_prefix_snapshots_v1 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',snapshot_row)
            elif tuple(existing)!=snapshot_row:raise ValueError('actual native closed prefix collision')
        fence();conn.commit();return result
    cursor=0
    while True:
        registration_prepared=prepare(conn,entry_id=entry,scope_sha256=scope,venue=venue,position_id=pid,
            physical_revision=physical,base_carrier_revision=revision,after_record_id=cursor)
        result=writer(registration_after=cursor,registration_prepared=registration_prepared)
        if result[2]:break
        if result[1]<=cursor:raise ValueError('actual native closed registration cursor did not advance')
        cursor=result[1]
    def event_page(cursor):
        conn.execute('BEGIN');fence();after=None if cursor==0 else cursor
        left=page(conn,'entry_events',entry_id=entry,after_record_id=after)
        right=page(conn,'scope_events',scope_sha256=scope,venue=venue,position_id=pid,after_record_id=after)
        result=merge(left,right);fence();conn.commit();return result
    event_page.connection=conn
    sequence,count,events_sha,raw_sha,index_rows=builder(event_page,writer,scope=scope,venue=venue,
        pid=pid,entry=entry,symbol=symbol)
    snapshot_row=(scope,entry,pid,physical,revision,prefix['claim_sha256'],epoch,cookie,
        anchor['bookings_sha256'],sequence[0],count,events_sha,raw_sha)
    writer(index_rows=index_rows,sequence_root=sequence[0],event_count=count,snapshot_row=snapshot_row)
    if not builder_proof.matches(builder) or any(not proof.matches(function) for function,proof in bound):
        raise ValueError('actual native closed prefix owners changed')
    _post_terminal_registration_bindings(registration_bindings)
    _source20_owners_unchanged(source_owners,revalidate=True)
    return dict(events_root=sequence[0],events_count=count,events_sha256=events_sha,raw_v1_node_sha256=raw_sha)


def read_actual_native_closed_cash_source_snapshot_db(*,runtime_scope,symbol,entry_id,expected_anchor_sha256):
    """Actual immutable native anchor + bounded retained source snapshot.

    A changed legacy-prefix epoch requires real prefix rebuilding; the
    anchored sequence is never presented as an up-to-date empty history.
    """
    import sys
    from core import database as db,futrend_cash_publication_sql_v1 as publication
    from core import futrend_publication_recovery_seeks_v4 as seeks
    from core import futrend_allocation_prefix_epoch_v1 as prefix_owner
    from trading.futrend_cash_batch_plan import digest,hash_text
    from trading.native_training_qualification import _origin
    wrapper,wrapper_proof=_origin('core.database','read_futrend_native_closed_cash_source_snapshot_db')
    frame=sys._getframe(1)
    if (frame.f_code is not wrapper.__code__ or frame.f_globals is not wrapper.__globals__
            or frame.f_locals.get('runtime_scope') is not runtime_scope
            or frame.f_locals.get('symbol')!=symbol or frame.f_locals.get('entry_id')!=entry_id
            or frame.f_locals.get('expected_anchor_sha256')!=expected_anchor_sha256
            or not wrapper_proof.matches(wrapper)):
        raise ValueError('actual native closed source DB dispatch required')
    hash_text(expected_anchor_sha256)
    verify,verify_proof=_origin('core.futrend_cash_publication_sql_v1','verify_schema23')
    indexes,index_proof=_origin('core.futrend_publication_recovery_seeks_v4','require_actual_seek_indexes_db')
    page,page_proof=_origin('core.futrend_publication_recovery_seeks_v4','read_actual_seek_page_db')
    reader,reader_proof=_origin('core.futrend_cash_publication_sql_v1','_read_header_summary_db')
    prefix_read,prefix_proof=_origin('core.futrend_allocation_prefix_epoch_v1','_read_actual_prefix_epoch_db')
    native_schema,native_schema_proof=_origin('core.futrend_allocation_dag_sql_v1','_verify_actual_native_schema_db')
    temp_verifier,temp_proof=_origin('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db')
    rollback,rollback_proof=_origin('core.database','_rollback_transaction_preserving')
    retirement,retirement_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    functions=((verify,verify_proof),(indexes,index_proof),(page,page_proof),(reader,reader_proof),
        (prefix_read,prefix_proof),(native_schema,native_schema_proof),(temp_verifier,temp_proof),
        (rollback,rollback_proof),(retirement,retirement_proof))
    if (verify is not publication.verify_schema23 or indexes is not seeks.require_actual_seek_indexes_db
            or page is not seeks.read_actual_seek_page_db or reader is not publication._read_header_summary_db
            or prefix_read is not prefix_owner._read_actual_prefix_epoch_db
            or temp_verifier is not publication._verify_temporary_sql_profile_db
            or rollback is not db._rollback_transaction_preserving or retirement is not db._retire_failed_native_publication_connection_db
            or any(not proof.matches(fn) for fn,proof in functions)):
        raise ValueError('actual native closed source owners differ')
    conn=db.get_connection()
    if conn.in_transaction:raise ValueError('actual native closed source requires idle connection')
    primary=None;cleanup_confirmed=True
    try:
        conn.execute('BEGIN')
        if verify(conn) is not True:raise ValueError('actual native closed source schema differs')
        native_schema(conn);indexes(conn);temp_cookie=temp_verifier(conn)
        anchor=read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,symbol=symbol,entry_id=entry_id)
        if anchor is None or anchor['anchor_payload_sha256']!=expected_anchor_sha256:
            raise ValueError('actual immutable native terminal anchor differs')
        publication_data=reader(conn,anchor['publication_sha256']);header=publication_data['header']
        if (header['scope']!=runtime_scope or header['entry_id']!=entry_id or header['symbol']!=symbol
                or header['position_id']!=anchor['position_id']
                or header['physical_revision']!=anchor['terminal_physical_revision']
                or header['physical_set_sha256']!=anchor['physical_set_sha256']):
            raise ValueError('actual native closed publication/physical anchor differs')
        epoch=prefix_read(conn,entry_id,digest(runtime_scope),runtime_scope['venue'],anchor['position_id'])
        prefix=anchor['terminal_prefix']
        retained_prefix=conn.execute('SELECT bookings_sha256,events_root,events_count,events_sha256,raw_v1_node_sha256 '
            'FROM main.futrend_native_terminal_prefix_snapshots_v1 WHERE scope_sha256=? AND entry_id=? AND position_id=? '
            'AND physical_revision=? AND carrier_revision=? AND claim_sha256=? AND prefix_epoch=? AND schema_cookie=?',
            (anchor['scope_sha256'],entry_id,anchor['position_id'],anchor['terminal_physical_revision'],
             prefix['carrier_revision'],prefix['claim_sha256'],prefix['prefix_epoch'],prefix['schema_cookie'])).fetchone()
        if (retained_prefix is None or tuple(retained_prefix)!=(anchor['bookings_sha256'],prefix['events_root'],
                prefix['events_count'],prefix['events_sha256'],prefix['raw_v1_node_sha256'])):
            raise ValueError('actual immutable terminal prefix snapshot differs from native anchor')
        seal=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
            (prefix['events_root'],)).fetchone()
        if seal is None or tuple(seal)!=(prefix['events_count'],):
            raise ValueError('actual native closed prefix index seal differs')
        typed=page(conn,'bookings',entry_id=entry_id)
        original_header=dict(scope=runtime_scope,entry_id=entry_id,symbol=symbol,position_id=anchor['position_id'],
            buy_time=header['producer_row']['buy_time'])
        prefixes=db._validate_futrend_batch_prefix_pages_data(original_header,[row[1::2] for row in typed],())
        if prefixes['bookings_sha256']!=anchor['bookings_sha256']:
            raise ValueError('actual native closed booking inventory differs')
        cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
        current_sequence={key:prefix[key] for key in ('events_root','events_count','events_sha256','raw_v1_node_sha256')}
        if epoch!=prefix['prefix_epoch'] or cookie!=prefix['schema_cookie']:
            cached=conn.execute('SELECT bookings_sha256,events_root,events_count,events_sha256,raw_v1_node_sha256 '
                'FROM main.futrend_native_terminal_prefix_snapshots_v1 WHERE scope_sha256=? AND entry_id=? AND position_id=? '
                'AND physical_revision=? AND carrier_revision=? AND claim_sha256=? AND prefix_epoch=? AND schema_cookie=?',
                (anchor['scope_sha256'],entry_id,anchor['position_id'],anchor['terminal_physical_revision'],
                 prefix['carrier_revision'],prefix['claim_sha256'],epoch,cookie)).fetchone()
            if cached is not None:
                if cached[0]!=anchor['bookings_sha256']:
                    raise ValueError('actual current native closed booking prefix differs')
                current_sequence=dict(zip(('events_root','events_count','events_sha256','raw_v1_node_sha256'),cached[1:]))
                current_seal=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
                    (current_sequence['events_root'],)).fetchone()
                if current_seal is None or tuple(current_seal)!=(current_sequence['events_count'],):
                    raise ValueError('actual current native closed prefix seal differs')
            else:
                conn.commit()
                rebuilder,rebuilder_proof=_origin(__name__,'_rebuild_native_closed_prefix_db')
                if rebuilder is not _rebuild_native_closed_prefix_db or not rebuilder_proof.matches(rebuilder):
                    raise ValueError('actual native closed prefix rebuild owner differs')
                current_sequence=rebuilder(conn,runtime_scope=runtime_scope,symbol=symbol,anchor=anchor,
                    epoch=epoch,cookie=cookie,temp_cookie=temp_cookie)
                if not rebuilder_proof.matches(rebuilder):raise ValueError('actual native closed prefix rebuild owner changed')
                conn.execute('BEGIN')
                refreshed=read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,symbol=symbol,entry_id=entry_id)
                if (refreshed!=anchor or prefix_read(conn,entry_id,digest(runtime_scope),runtime_scope['venue'],anchor['position_id'])!=epoch
                        or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie):
                    raise ValueError('actual native closed anchor/prefix changed after rebuild')
        result=dict(schema=4,kind='actual_futrend_native_closed_cash_source_snapshot_v1',scope=runtime_scope,
            anchor=anchor,entry_identity=anchor['entry_identity'],producer_row=header['producer_row'],
            bookings=prefixes['bookings'],bookings_sha256=prefixes['bookings_sha256'],events_sha256=current_sequence['events_sha256'],
            event_sequence=current_sequence,
            prefix_epoch=epoch,schema_cookie=cookie)
        if conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie:
            raise ValueError('actual native closed source TEMP schema changed')
        conn.commit()
        return result
    except BaseException as error:
        primary=error
        needs_retirement=False
        try:
            if conn.in_transaction:
                needs_retirement=rollback(conn,error,'native closed source read') is not True
        except BaseException as cleanup:
            needs_retirement=True
            try:BaseException.add_note(error,'Native closed source cleanup: '+type(cleanup).__name__)
            except BaseException:pass
        if needs_retirement:
            try:
                if retirement(conn,error) is not True:cleanup_confirmed=False
            except BaseException as cleanup:
                cleanup_confirmed=False
                try:BaseException.add_note(error,'Native closed source retirement: '+type(cleanup).__name__)
                except BaseException:pass
        raise
    finally:
        if not cleanup_confirmed or not publication._native_source_post_cleanup_clear(conn):
            if primary is None:raise RuntimeError('Native closed source cleanup unconfirmed; source POST skipped')
            try:BaseException.add_note(primary,'Native closed source cleanup unconfirmed; source POST skipped')
            except BaseException:pass
        else:
            try:
                if not wrapper_proof.matches(wrapper) or any(not proof.matches(fn) for fn,proof in functions):
                    raise ValueError('actual native closed source owner changed')
            except BaseException as cleanup:
                if primary is None:raise
                try:BaseException.add_note(primary,'Native closed source POST: '+type(cleanup).__name__)
                except BaseException:pass
