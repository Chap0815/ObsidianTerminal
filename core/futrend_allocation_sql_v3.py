"""Original-connection Plan3/Exact-input SQL owner, schema19 candidate.

Append-only inputs and coupled accounting revisions have NO cash projection,
trade INSERT, physical WAL, receipt, ACK or day-PnL effect. First publication
requires the separately reviewed WAL3/DAY/operand/Closed/Source3 adapters.
Legacy trades, events, BOOKED members and held WALs are never updated here.
Exact numbers describe normalized CCXT-decoded operands, not original wire lexemes.
"""
from copy import deepcopy
from fractions import Fraction
import inspect
from core.futrend_allocation_native_batches_v2 import _actual_native_handle_db,_read_native_batch_db

MAX_SQL_PAYLOAD_BYTES = 16 * 1024 * 1024

TABLES = ('futrend_allocation_plans_v3','futrend_allocation_selections_v3',
    'futrend_native_payment_inputs_v3','futrend_native_legacy_suppressions_v3','futrend_allocation_revisions_v3',
    'futrend_allocation_components_v3')


def _db():
    from core import database
    return database


def _codec():
    from trading import futrend_cash_batch_plan
    return futrend_cash_batch_plan


def _create_schema(conn):
    if not conn.in_transaction:
        raise ValueError('schema19 requires the original migration transaction')
    conn.execute("""CREATE TABLE futrend_allocation_plans_v3 (
        plan_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(plan_sha256)=64),
        semantic_sha256 TEXT NOT NULL CHECK(length(semantic_sha256)=64),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 64),
        position_id TEXT NOT NULL CHECK(length(position_id) BETWEEN 1 AND 20),
        physical_revision INTEGER NOT NULL CHECK(typeof(physical_revision)='integer' AND physical_revision>0),
        base_carrier_revision INTEGER NOT NULL CHECK(typeof(base_carrier_revision)='integer' AND base_carrier_revision>=physical_revision),
        physical_set_sha256 TEXT NOT NULL CHECK(length(physical_set_sha256)=64),
        claim_sha256 TEXT NOT NULL CHECK(length(claim_sha256)=64),
        bookings_sha256 TEXT NOT NULL CHECK(length(bookings_sha256)=64),
        events_sha256 TEXT NOT NULL CHECK(length(events_sha256)=64),
        plan_json TEXT NOT NULL CHECK(typeof(plan_json)='text' AND length(CAST(plan_json AS BLOB))<=8388608))""")
    conn.execute("""CREATE TABLE futrend_allocation_selections_v3 (
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 64),
        position_id TEXT NOT NULL CHECK(length(position_id) BETWEEN 1 AND 20),
        physical_revision INTEGER NOT NULL CHECK(typeof(physical_revision)='integer' AND physical_revision>0),
        base_carrier_revision INTEGER NOT NULL CHECK(typeof(base_carrier_revision)='integer' AND base_carrier_revision>=physical_revision),
        selection_revision INTEGER NOT NULL CHECK(typeof(selection_revision)='integer' AND selection_revision>0),
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v3(plan_sha256),
        legacy_plan_sha256 TEXT REFERENCES futrend_cash_batch_plans_v1(plan_sha256),
        previous_plan_sha256 TEXT REFERENCES futrend_allocation_plans_v3(plan_sha256),
        CHECK((selection_revision=1 AND previous_plan_sha256 IS NULL) OR
              (selection_revision>1 AND length(previous_plan_sha256)=64)),
        PRIMARY KEY(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision))""")
    conn.execute("""CREATE TABLE futrend_native_payment_inputs_v3 (
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        position_id TEXT NOT NULL CHECK(length(position_id) BETWEEN 1 AND 20),
        native_event_id TEXT NOT NULL CHECK(length(native_event_id) BETWEEN 1 AND 20),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 64),
        settle_time_ms INTEGER NOT NULL CHECK(typeof(settle_time_ms)='integer' AND settle_time_ms>0),
        settlement_economic_day TEXT NOT NULL CHECK(length(settlement_economic_day)=10),
        signed_cost_num TEXT NOT NULL CHECK(typeof(signed_cost_num)='text' AND length(signed_cost_num) BETWEEN 1 AND 1024),
        signed_cost_den TEXT NOT NULL CHECK(typeof(signed_cost_den)='text' AND length(signed_cost_den) BETWEEN 1 AND 1024),
        native_payment_sha256 TEXT NOT NULL CHECK(length(native_payment_sha256)=64),
        first_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v3(plan_sha256),
        legacy_event_record_id INTEGER REFERENCES futrend_position_cash_events_v1(committed_record_id),
        input_state TEXT NOT NULL CHECK(input_state IN ('exact_unprojected','legacy_suppressed')),
        scalar_basis TEXT NOT NULL CHECK(scalar_basis='ccxt_decoded_normalized_no_wire_witness'),
        source_witness_state TEXT NOT NULL CHECK(source_witness_state='absent'),
        CHECK((input_state='exact_unprojected' AND legacy_event_record_id IS NULL) OR
              (input_state='legacy_suppressed' AND typeof(legacy_event_record_id)='integer' AND legacy_event_record_id>0)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id))""")
    conn.execute("""CREATE TABLE futrend_native_legacy_suppressions_v3 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        legacy_event_record_id INTEGER NOT NULL REFERENCES futrend_position_cash_events_v1(committed_record_id),
        legacy_payload_sha256 TEXT NOT NULL CHECK(length(legacy_payload_sha256)=64),
        first_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v3(plan_sha256),
        PRIMARY KEY(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(scope_sha256,position_id,native_event_id)
            REFERENCES futrend_native_payment_inputs_v3(scope_sha256,position_id,native_event_id))""")
    conn.execute("""CREATE TABLE futrend_allocation_revisions_v3 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
        previous_resolution_sha256 TEXT CHECK(previous_resolution_sha256 IS NULL OR length(previous_resolution_sha256)=64),
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v3(plan_sha256),
        claim_sha256 TEXT NOT NULL CHECK(length(claim_sha256)=64),
        resolution_status TEXT NOT NULL CHECK(resolution_status IN
            ('computed_unique','ambiguous','policy_missing','legacy_conflict','evidence_inconsistent','budget_exhausted')),
        resolution_sha256 TEXT NOT NULL CHECK(length(resolution_sha256)=64),
        semantic_sha256 TEXT NOT NULL CHECK(length(semantic_sha256)=64),
        unresolved_num TEXT NOT NULL CHECK(typeof(unresolved_num)='text' AND length(unresolved_num) BETWEEN 1 AND 1024),
        unresolved_den TEXT NOT NULL CHECK(typeof(unresolved_den)='text' AND length(unresolved_den) BETWEEN 1 AND 1024),
        resolution_json TEXT NOT NULL CHECK(typeof(resolution_json)='text' AND length(CAST(resolution_json AS BLOB))<=16384),
        CHECK((revision=1 AND previous_resolution_sha256 IS NULL) OR (revision>1 AND previous_resolution_sha256 IS NOT NULL)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id)
            REFERENCES futrend_native_payment_inputs_v3(scope_sha256,position_id,native_event_id))""")
    conn.execute("""CREATE TABLE futrend_allocation_components_v3 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        revision INTEGER NOT NULL,consumer_id TEXT NOT NULL CHECK(length(CAST(consumer_id AS BLOB)) BETWEEN 1 AND 256),
        consumer_kind TEXT NOT NULL CHECK(consumer_kind IN ('trade','open')),
        exact_cost_num TEXT,exact_cost_den TEXT,
        component_json TEXT NOT NULL CHECK(typeof(component_json)='text' AND length(CAST(component_json AS BLOB))<=16384),
        CHECK((exact_cost_num IS NULL AND exact_cost_den IS NULL) OR
              (typeof(exact_cost_num)='text' AND typeof(exact_cost_den)='text' AND
               length(exact_cost_num) BETWEEN 1 AND 1024 AND length(exact_cost_den) BETWEEN 1 AND 1024)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id,revision,consumer_id),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,revision)
            REFERENCES futrend_allocation_revisions_v3(scope_sha256,position_id,native_event_id,revision))""")
    for table in TABLES:
        for operation in ('UPDATE','DELETE'):
            conn.execute(f"""CREATE TRIGGER {table}_no_{operation.lower()} BEFORE {operation} ON {table}
                BEGIN SELECT RAISE(ABORT,'immutable schema19 exact input'); END""")


def migrate_futrend_allocation_schema19(conn):
    """Actual init_db hook; exact predecessor18 and exact own DDL, no repair."""
    from sqlite_safety import open_sqlite_schema_reference
    from trading.native_training_qualification import _origin
    from core.futrend_cash_orphan_sql import migrate_futrend_cash_orphan_schema18
    db=_db()
    owner,binding=_origin('core.database','_run_migrations')
    frame=inspect.currentframe().f_back
    try:
        if (frame.f_code is not owner.__code__ or frame.f_globals is not owner.__globals__
                or frame.f_locals.get('conn') is not conn or not binding.matches(owner)
                or not conn.in_transaction):
            raise ValueError('actual original migration frame/transaction required')
    finally:
        del frame
    predecessor,pre_binding=_origin('core.futrend_cash_orphan_sql','migrate_futrend_cash_orphan_schema18')
    if predecessor is not migrate_futrend_cash_orphan_schema18 or not pre_binding.matches(predecessor):
        raise ValueError('actual complete schema18 owner changed')
    predecessor(conn)
    if not pre_binding.matches(predecessor) or not binding.matches(owner):
        raise ValueError('migration owner changed during schema19 validation')
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        # Version20 adds only its exact old-writer fence triggers.  The
        # original schema19 table/trigger definitions stay byte-identical.
        recorded20=conn.execute('SELECT version FROM schema_versions WHERE version=20 LIMIT 2').fetchall()
        if len(recorded20)>1:raise ValueError('ambiguous schema20 version')
        recorded21=tuple(tuple(row) for row in conn.execute('SELECT version FROM schema_versions WHERE version=21 LIMIT 2'))
        if recorded21 not in ((),((21,),)):raise ValueError('ambiguous schema21 version')
        if recorded21 and not recorded20:raise ValueError('native schema21 requires its original schema20 marker')
        if recorded20:
            from core.futrend_allocation_prefix_epoch_v1 import (_read_actual_prefix_owner_table_ddl,
                _create_reference_trade_unique_index,_verify_actual_prefix_unique_indexes)
            prefix_owners=[]
            for name,actual in (('_read_actual_prefix_owner_table_ddl',_read_actual_prefix_owner_table_ddl),
                    ('_create_reference_trade_unique_index',_create_reference_trade_unique_index),
                    ('_verify_actual_prefix_unique_indexes',_verify_actual_prefix_unique_indexes)):
                genuine,proof=_origin('core.futrend_allocation_prefix_epoch_v1',name)
                if genuine is not actual or not proof.matches(genuine):raise ValueError('actual original prefix reference owner differs')
                prefix_owners.append((genuine,proof))
            for _name,ddl in _read_actual_prefix_owner_table_ddl(conn):reference.execute(ddl)
            _create_reference_trade_unique_index(reference);_verify_actual_prefix_unique_indexes(conn,reference)
            if any(not proof.matches(genuine) for genuine,proof in prefix_owners):
                raise ValueError('actual original prefix reference owner changed')
        _create_schema(reference)
        if recorded20:
            from core.futrend_allocation_dag_sql_v1 import (_create_schema20,_create_schema21,_create_v19_fences,
                _create_node_schema,_create_growth_schema)
            creator=_create_schema21 if recorded21 else _create_schema20
            creator_name='_create_schema21' if recorded21 else '_create_schema20'
            schema20_owners=[]
            for name,actual in ((creator_name,creator),('_create_v19_fences',_create_v19_fences),
                    ('_create_node_schema',_create_node_schema),('_create_growth_schema',_create_growth_schema)):
                genuine,proof=_origin('core.futrend_allocation_dag_sql_v1',name)
                if genuine is not actual or not proof.matches(genuine):
                    raise ValueError('actual version20 reference schema owner differs')
                schema20_owners.append((genuine,proof))
            creator(reference)
            _create_v19_fences(reference)
            if any(not proof.matches(genuine) for genuine,proof in schema20_owners):
                raise ValueError('version20 reference schema owner changed')
        definition=None
        if recorded21:
            from core.futrend_allocation_schema21 import _schema_reference_definition_db,_schema_objects_for_definition_db
            metadata_owners=[]
            for name,actual in (('_schema_reference_definition_db',_schema_reference_definition_db),
                    ('_schema_objects_for_definition_db',_schema_objects_for_definition_db)):
                genuine,proof=_origin('core.futrend_allocation_schema21',name)
                if genuine is not actual or not proof.matches(genuine):raise ValueError('actual native schema metadata owner differs')
                metadata_owners.append((genuine,proof))
            definition=_schema_reference_definition_db(reference,TABLES);expected=definition['objects']
            present=_schema_objects_for_definition_db(conn,definition)
        else:
            expected=db._futrend_cash_schema_objects_db(reference,TABLES)
            caps=dict(max_objects=len(expected),max_sql_bytes=max(len(r[3].encode('utf8')) for r in expected if r[3] is not None))
            present=db._futrend_cash_schema_objects_db(conn,TABLES,**caps)
        recorded=conn.execute('SELECT version FROM schema_versions WHERE version=19 LIMIT 2').fetchall()
        if (recorded and present!=expected) or present and present!=expected:
            raise ValueError('incompatible/incomplete schema19; no implicit repair')
        if not present:
            _create_schema(conn)
        actual=_schema_objects_for_definition_db(conn,definition) if definition is not None else db._futrend_cash_schema_objects_db(conn,TABLES,**caps)
        if actual!=expected:
            raise ValueError('exact schema19 readback differs')
        if recorded21 and any(not proof.matches(genuine) for genuine,proof in metadata_owners):
            raise ValueError('actual native schema metadata owner changed')
        conn.execute('INSERT OR IGNORE INTO schema_versions(version,applied_at) VALUES (?,?)',(19,db._utcnow_str()))
    finally:
        reference.close()


def _slot(h):
    return (_codec().digest(h['scope']),h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'])


def _resolution_semantics(result):
    from trading.futrend_cash_allocation_plan_v3 import allocation_resolution_semantics
    return allocation_resolution_semantics(result)


def _plan_semantics(plan):
    h=plan['header']
    return dict(subject={k:deepcopy(h[k]) for k in ('scope','entry_id','position_id','symbol','buy_time',
        'physical_revision','base_carrier_revision','physical_set_sha256','initial_bookings_sha256',
        'initial_events_sha256','allocation_contract_sha256','source_policy_sha256')},
        inventory=plan['inventory'],fragments=plan['fragments'],legacy_prefix=plan['legacy_prefix'],
        payments=[dict(native=x['native'],legacy=x['legacy_locked_event'],
            resolution=None if x['resolution'] is None else x['resolution']['semantic_sha256']) for x in plan['payments']])


def _bounded_raw_snapshot_rows(conn, *, table, columns, predicate, params, ordering, limit, row_cap, budget, head_only=False):
    """Internal SQL projection only; exact SQLite types and bytes, never authority."""
    if not conn.in_transaction:
        raise ValueError('actual source snapshot transaction required')
    if (type(table) is not str or not table.isidentifier() or type(columns) is not tuple
            or not columns or any(type(x) is not str or not x.isidentifier() for x in columns)
            or type(ordering) is not tuple or not ordering
            or any(type(x) is not str or not x.lstrip('-').isidentifier() or x.lstrip('-') not in columns for x in ordering)
            or type(head_only) is not bool or type(limit) is not int or not 0 < limit <= 501
            or type(row_cap) is not int or not 0 < row_cap <= 8392704
            or type(budget) is not dict or set(budget) != {'bytes','maximum'}
            or type(budget['bytes']) is not int or type(budget['maximum']) is not int
            or not 0 <= budget['bytes'] <= budget['maximum'] <= MAX_SQL_PAYLOAD_BYTES):
        raise ValueError('closed bounded SQL projection required')
    # predicate and params are created only by fixed internal callsites; no public SQL API.
    lengths = '+'.join(f'COALESCE(length(CAST("{x}" AS BLOB)),0)' for x in columns)
    order = ','.join(f'"{x.lstrip(chr(45))}"'+(' DESC' if x.startswith('-') else '') for x in ordering)
    where = f' FROM "{table}" WHERE {predicate} ORDER BY {order} LIMIT {limit if head_only else limit + 1}'
    count,total,largest = tuple(conn.execute(
        f'SELECT COUNT(*),COALESCE(SUM(n),0),COALESCE(MAX(n),0) FROM '
        f'(SELECT ({lengths}) AS n' + where + ')',params).fetchone())
    if (count > limit or largest > row_cap or total > budget['maximum']-budget['bytes']):
        raise ValueError('actual SQL snapshot exceeds bounded row or aggregate budget')
    select = ','.join(f'typeof("{x}"),"{x}"' for x in columns)
    rows = conn.execute('SELECT '+select+where,params).fetchall()
    if len(rows) != count:
        raise ValueError('actual SQL snapshot row count changed')
    budget['bytes'] += total
    return tuple(tuple(row) for row in rows)


def _capture_schema19_scoped_rows(conn, header, native_event_ids, candidate_plan_key, budget):
    """Actual scoped SQL rows only; full validation and replay happen separately."""
    if not conn.in_transaction:
        raise ValueError('actual scoped SQL snapshot required')
    if (type(native_event_ids) is not tuple or len(native_event_ids)>500
            or any(type(x) is not str or not 1<=len(x)<=20 for x in native_event_ids)
            or len(set(native_event_ids))!=len(native_event_ids)):
        raise ValueError('closed unique bounded event keys required')
    p=_codec();scope=p.digest(header['scope']);pid=header['position_id'];slot=_slot(header)
    def read(table,columns,where,params,order,limit,row_cap,head_only=False):
        return _bounded_raw_snapshot_rows(conn,table=table,columns=columns,predicate=where,
            params=params,ordering=order,limit=limit,row_cap=row_cap,budget=budget,head_only=head_only)
    def values(row):return row[1::2]
    selection_cols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_plan_sha256')
    selection=read('futrend_allocation_selections_v3',selection_cols,
        'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?',
        slot,('-selection_revision',),2,4096,head_only=True)
    revision_cols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256',
        'plan_sha256','claim_sha256','resolution_status','resolution_sha256','semantic_sha256',
        'unresolved_num','unresolved_den','resolution_json')
    component_cols=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind',
        'exact_cost_num','exact_cost_den','component_json')
    input_cols=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms','settlement_economic_day',
        'signed_cost_num','signed_cost_den','native_payment_sha256','first_plan_sha256',
        'legacy_event_record_id','input_state','scalar_basis','source_witness_state')
    suppression_cols=('scope_sha256','position_id','native_event_id','legacy_event_record_id',
        'legacy_payload_sha256','first_plan_sha256')
    where='scope_sha256=? AND position_id=? AND native_event_id=?'
    events={};plan_keys={p.hash_text(candidate_plan_key)};lineage_keys=set()
    for row in selection:
        item=dict(zip(selection_cols,values(row)))
        if item['plan_sha256'] is not None:plan_keys.add(item['plan_sha256'])
    for event in native_event_ids:
        subject=(scope,pid,event)
        revisions=read('futrend_allocation_revisions_v3',revision_cols,where,subject,('-revision',),2,32768,head_only=True)
        inputs=read('futrend_native_payment_inputs_v3',input_cols,where,subject,('native_event_id',),1,8192)
        suppressions=read('futrend_native_legacy_suppressions_v3',suppression_cols,where,subject,('native_event_id',),1,8192)
        orphan_components=read('futrend_allocation_components_v3',component_cols,where+
            ' AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r WHERE '
            'r.scope_sha256=futrend_allocation_components_v3.scope_sha256 AND '
            'r.position_id=futrend_allocation_components_v3.position_id AND '
            'r.native_event_id=futrend_allocation_components_v3.native_event_id AND '
            'r.revision=futrend_allocation_components_v3.revision)',
            subject,('revision','consumer_id'),1,32768,head_only=True)
        components=()
        if revisions:
            first=dict(zip(revision_cols,values(revisions[0])))
            components=read('futrend_allocation_components_v3',component_cols,where+' AND revision=?',
                (*subject,first['revision']),('consumer_id',),129,32768)
        if revisions:
            item=dict(zip(revision_cols,values(revisions[0])));plan_keys.add(item['plan_sha256'])
        for row in inputs:
            item=dict(zip(input_cols,values(row)));lineage_keys.add(item['first_plan_sha256'])
        events[event]=dict(revisions=revisions,components=components,orphan_components=orphan_components,inputs=inputs,suppressions=suppressions)
    plan_cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
    plans={}
    for key in sorted(plan_keys):
        p.hash_text(key)
        plans[key]=read('futrend_allocation_plans_v3',plan_cols,'plan_sha256=?',(key,),('plan_sha256',),1,8392704)
    lineage={}
    for key in sorted(lineage_keys):
        p.hash_text(key)
        lineage[key]=read('futrend_allocation_plans_v3',('plan_sha256',),'plan_sha256=?',(key,),('plan_sha256',),1,256)
    return dict(selection=selection,events=events,plans=plans,lineage=lineage)



def _capture_one_original_allocation_head_raw(conn, *, symbol, scope_sha256, position_id, event_id, subject_only=False, _budget_max=MAX_SQL_PAYLOAD_BYTES):
    """Actual bounded one-head preimage for later original-plan backfill.

    This is raw DATA only: no source authority and no record may be inserted
    without the separately source-bound validator and fresh actual SQL CAS.
    """
    import sqlite3
    db,p=_db(),_codec();p.hash_text(scope_sha256)
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or type(position_id) is not str or not 1<=len(position_id)<=20
            or type(subject_only) is not bool
            or (event_id is not None if subject_only else type(event_id) is not str or not 1<=len(event_id)<=20)):
        raise ValueError('actual bounded single-head SQL snapshot required')
    if type(_budget_max) is not int or not 131072<=_budget_max<=MAX_SQL_PAYLOAD_BYTES:
        raise ValueError('actual bounded original-head budget required')
    budget=dict(bytes=131072,maximum=_budget_max)
    claim_cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt',
        'position_type','leverage','state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed',
        'extra_json','opened_at')
    rows=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
    if len(rows)!=1:raise ValueError('actual cash claim absent/conflicting')
    claim=tuple(_typed_sql_row(tuple(row[k] for k in claim_cols)) for row in rows)
    def read(table,columns,where,params,order,limit,row_cap,head_only=False):
        return _bounded_raw_snapshot_rows(conn,table=table,columns=columns,predicate=where,
            params=params,ordering=order,limit=limit,row_cap=row_cap,budget=budget,head_only=head_only)
    identity=(scope_sha256,position_id,event_id)
    where='scope_sha256=? AND position_id=? AND native_event_id=?'
    rev_cols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256',
        'plan_sha256','claim_sha256','resolution_status','resolution_sha256','semantic_sha256',
        'unresolved_num','unresolved_den','resolution_json')
    component_cols=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind',
        'exact_cost_num','exact_cost_den','component_json')
    input_cols=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256',
        'first_plan_sha256','legacy_event_record_id','input_state','scalar_basis','source_witness_state')
    suppression_cols=('scope_sha256','position_id','native_event_id','legacy_event_record_id',
        'legacy_payload_sha256','first_plan_sha256')
    inputs=read('futrend_native_payment_inputs_v3',input_cols,where,identity,('native_event_id',),1,32768)
    suppressions=read('futrend_native_legacy_suppressions_v3',suppression_cols,where,identity,('native_event_id',),1,32768)
    input_backfill=input_original_metadata=input_normalized_plan=input_normalized_event=()
    if inputs:
        input_backfill_cols=('scope_sha256','position_id','native_event_id','entry_id','old_plan_sha256',
            'source_plan_sha256','event_record_sha256')
        input_backfill=read('futrend_allocation_v19_input_backfills_v1',input_backfill_cols,where,identity,
            ('native_event_id',),1,32768)
        if input_backfill:
            linked_input=dict(zip(input_backfill_cols,input_backfill[0][1::2]))
            if linked_input['old_plan_sha256']!=inputs[0][19]:
                raise ValueError('actual V19 input backfill no longer binds its original first plan')
            input_meta_cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id',
                'physical_revision','base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256')
            norm_cols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
                'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
                'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root',
                'native_index_root','legacy_prefix_root','source_facts_root','publication_root','replay_policy_root','manifest_body')
            event_cols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
                'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
                'context_root','source_funding_root','native_index_root','event_body')
            input_original_metadata=read('futrend_allocation_plans_v3',input_meta_cols,'plan_sha256=?',
                (linked_input['old_plan_sha256'],),('plan_sha256',),1,32768)
            input_normalized_plan=read('futrend_allocation_plans_v4',norm_cols,'plan_sha256=?',
                (linked_input['source_plan_sha256'],),('plan_sha256',),1,266240)
            input_normalized_event=read('futrend_replay_events_v1',event_cols,'event_record_sha256=?',
                (linked_input['event_record_sha256'],),('event_record_sha256',),1,266240)
            if any(len(x)!=1 for x in (input_original_metadata,input_normalized_plan,input_normalized_event)):
                raise ValueError('actual V19 input backfill source rows absent')
    revisions=read('futrend_allocation_revisions_v3',rev_cols,where,identity,('-revision',),2,32768,head_only=True)
    orphans=read('futrend_allocation_components_v3',component_cols,where+
        ' AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r WHERE '
        'r.scope_sha256=futrend_allocation_components_v3.scope_sha256 AND '
        'r.position_id=futrend_allocation_components_v3.position_id AND '
        'r.native_event_id=futrend_allocation_components_v3.native_event_id AND '
        'r.revision=futrend_allocation_components_v3.revision)',identity,('revision','consumer_id'),1,32768,head_only=True)
    if orphans:raise ValueError('actual component without matching original revision exists')
    if not revisions:return dict(claim=claim,inputs=inputs,suppressions=suppressions,revisions=(),components=(),
        orphan_components=orphans,plan=(),backfill=(),original_metadata=(),normalized_plan=(),normalized_event=(),
        input_backfill=input_backfill,input_original_metadata=input_original_metadata,
        input_normalized_plan=input_normalized_plan,input_normalized_event=input_normalized_event,
        transferred_bytes=budget['bytes'])
    head=dict(zip(rev_cols,revisions[0][1::2]));p.integer(head['revision'],1);p.hash_text(head['plan_sha256'])
    components=read('futrend_allocation_components_v3',component_cols,where+' AND revision=?',
        (*identity,head['revision']),('consumer_id',),129,32768)
    backfill_cols=('scope_sha256','position_id','native_event_id','revision','entry_id','old_plan_sha256',
        'result_sha256','source_plan_sha256','event_record_sha256')
    backfill=read('futrend_allocation_v19_backfills_v1',backfill_cols,where+' AND revision=?',
        (*identity,head['revision']),('revision',),1,32768)
    plan_cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
    normalized_plan=normalized_event=original_metadata=()
    if backfill:
        linked=dict(zip(backfill_cols,backfill[0][1::2]))
        if linked['old_plan_sha256']!=head['plan_sha256'] or linked['result_sha256']!=head['resolution_sha256']:
            raise ValueError('actual V19 backfill no longer binds its original head')
        original_metadata=read('futrend_allocation_plans_v3',plan_cols[:-1],'plan_sha256=?',
            (head['plan_sha256'],),('plan_sha256',),1,32768)
        normcols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
            'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
            'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root',
            'native_index_root','legacy_prefix_root','source_facts_root','publication_root','replay_policy_root','manifest_body')
        eventcols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
            'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
            'context_root','source_funding_root','native_index_root','event_body')
        normalized_plan=read('futrend_allocation_plans_v4',normcols,'plan_sha256=?',
            (linked['source_plan_sha256'],),('plan_sha256',),1,266240)
        normalized_event=read('futrend_replay_events_v1',eventcols,'event_record_sha256=?',
            (linked['event_record_sha256'],),('event_record_sha256',),1,266240)
        if len(original_metadata)!=1 or len(normalized_plan)!=1 or len(normalized_event)!=1:
            raise ValueError('actual V19 backfill original/source rows absent')
        plan=()
    else:
        plan=read('futrend_allocation_plans_v3',plan_cols,'plan_sha256=?',(head['plan_sha256'],),('plan_sha256',),1,8392704)
        if len(plan)!=1:raise ValueError('actual original head plan absent/ambiguous')
    return dict(claim=claim,inputs=inputs,suppressions=suppressions,revisions=revisions,components=components,
        orphan_components=orphans,plan=plan,backfill=backfill,original_metadata=original_metadata,
        normalized_plan=normalized_plan,normalized_event=normalized_event,input_backfill=input_backfill,
        input_original_metadata=input_original_metadata,input_normalized_plan=input_normalized_plan,
        input_normalized_event=input_normalized_event,transferred_bytes=budget['bytes'])


def _read_actual_historical_event_raw(conn, *, symbol, scope_sha256, entry_id, position_id,
        event_id, physical_revision, base_carrier_revision):
    """Read one actual historical head and typed lineage in a short SQL snapshot."""
    import sqlite3
    db=_db()
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated historical-head read required')
    started=False
    try:
        conn.execute('BEGIN');started=True
        old=_capture_one_original_allocation_head_raw(conn,symbol=symbol,scope_sha256=scope_sha256,
            position_id=position_id,event_id=event_id)
        new=_capture_one_replay_allocation_head_raw(conn,scope_sha256=scope_sha256,entry_id=entry_id,
            position_id=position_id,event_id=event_id,physical_revision=physical_revision,
            base_carrier_revision=base_carrier_revision,include_selection=False)
        conn.commit();started=False
        return dict(original_head=old,replay_head=new)
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual historical allocation head read')
        raise


def _prepare_actual_historical_operand_data(raw, expected_head, *, conn, event_id):
    """Original request/context/compact head from actual SQL without an R1 replay.

    SQL rows are immutable DATA, not source/financial authority. V19 requires
    its actual previously-qualified selected-event adapter; V20 requires its
    actual source/root FK. The later full actual-inventory CAS is mandatory.
    """
    from trading import futrend_cash_allocation_plan_v3 as owner
    from trading.allocation_replay_basis_v1 import NodeReader,_inventory_template
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    p,db=_codec(),_db();version=expected_head['version'];subject=expected_head['row'];old=raw['original_head'];new=raw['replay_head']
    oldcols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256','plan_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den','resolution_json')
    newcols=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision','previous_v20_revision',
        'previous_resolution_sha256','legacy_input_event_id','new_input_event_id','plan_sha256','event_record_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den','admission_id')
    plancols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
        'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root','native_index_root',
        'legacy_prefix_root','source_facts_root','publication_root','replay_policy_root','manifest_body')
    eventcols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
        'context_root','source_funding_root','native_index_root','event_body')
    def one(columns,rows):
        if len(rows)!=1 or len(rows[0])!=2*len(columns):raise ValueError('actual typed historical row required')
        return dict(zip(columns,rows[0][1::2]))
    def blob(value,limit):
        if type(value) is not bytes:raise ValueError('actual bounded historical BLOB required')
        return db._batch_plan_json_db(value.decode('utf8'),limit)
    if version==3:
        if not old['backfill']:raise ValueError('actual original head requires its one-time V19 backfill')
        head=one(oldcols,old['revisions'][:1]);plan=one(plancols,old['normalized_plan']);event=one(eventcols,old['normalized_event'])
        linkcols=('scope_sha256','position_id','native_event_id','revision','entry_id','old_plan_sha256',
            'result_sha256','source_plan_sha256','event_record_sha256')
        link=one(linkcols,old['backfill'])
        if (link['old_plan_sha256']!=head['plan_sha256'] or link['result_sha256']!=head['resolution_sha256']
                or link['revision']!=head['revision'] or link['source_plan_sha256']!=head['plan_sha256']
                or link['event_record_sha256']!=event['event_record_sha256'] or plan['source_plan_version']!=3
                or plan['legacy_original_plan_sha256']!=head['plan_sha256']):
            raise ValueError('actual historical V19 head provenance edge differs')
        components=old['components'];componentcols=('scope_sha256','position_id','native_event_id','revision','consumer_id',
            'consumer_kind','exact_cost_num','exact_cost_den','component_json')
    elif version==20:
        head=one(newcols,new['revisions'][:1]);plan_key=p.hash_text(head['plan_sha256']);event_key=p.hash_text(head['event_record_sha256'])
        plan=one(plancols,new['plans'].get(plan_key,()));event=one(eventcols,new['records'].get(event_key,()))
        if plan['source_plan_version']!=20 or plan['plan_sha256']!=plan_key or event['event_record_sha256']!=event_key:
            raise ValueError('actual historical Source20 head provenance differs')
        delta_cols=('plan_sha256','native_index','scope_sha256','position_id','native_event_id','native_root',
            'completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id')
        delta=one(delta_cols,new['head_delta'])
        admission=_validate_historical_source20_admission_data(new['head_admission'],new['head_selection'],
            admission_id=head['admission_id'],source_plan_sha256=plan_key,scope_sha256=head['scope_sha256'],
            position_id=head['position_id'],entry_id=event['entry_id'])
        if (admission['claim_sha256']!=head['claim_sha256'] or delta['admission_id']!=head['admission_id']
                or delta['plan_sha256']!=plan_key or delta['scope_sha256']!=head['scope_sha256']
                or delta['position_id']!=head['position_id'] or delta['native_event_id']!=event_id
                or delta['completed_v20_revision']!=head['revision'] or delta['completed_v19_revision'] is not None
                or delta['legacy_cash_record_id'] is not None or delta['disposition']!='new_head_data_only'
                or delta['native_root']!=event['native_root'] or delta['native_index']!=event['native_index']):
            raise ValueError('actual historical Source20 head delta differs')
        components=new['components'];componentcols=('scope_sha256','position_id','native_event_id','revision','consumer_id',
            'consumer_kind','exact_cost_num','exact_cost_den','component_body')
    else:raise ValueError('actual historical allocation head version differs')
    if (head['native_event_id']!=event_id or head['revision']!=subject['revision']
            or head['resolution_sha256']!=subject['resolution_sha256'] or head['semantic_sha256']!=subject['semantic_sha256']
            or head['scope_sha256']!=subject['scope_sha256'] or head['position_id']!=subject['position_id']):
        raise ValueError('actual historical head differs from fresh bounded inventory')
    manifest=blob(plan['manifest_body'],262144);record=blob(event['event_body'],262144)
    if (manifest.get('source_plan_sha256')!=head['plan_sha256'] or p.digest(record)!=event['event_record_sha256']
            or (plan['scope_sha256'],plan['entry_id'],plan['position_id'])!=
                (record['scope_sha256'],record['entry_id'],record['position_id'])
            or (event['scope_sha256'],event['entry_id'],event['position_id'],event['native_event_id'])!=
                (record['scope_sha256'],record['entry_id'],record['position_id'],event_id)
            or (record['scope_sha256'],record['position_id'],record['event_id']) !=
                (head['scope_sha256'],head['position_id'],event_id)):
        raise ValueError('actual historical source/event identity differs')
    for field in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                  'source_facts_root','publication_root','replay_policy_root'):
        if plan[field]!=manifest.get(field):raise ValueError('actual historical plan root differs')
    for field in ('basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
                  'context_root','source_funding_root','native_index_root','native_index'):
        if event[field]!=record.get(field):raise ValueError('actual historical event root differs')
    lookup=_ActualReplayNodeLookup(conn);reader=NodeReader(lookup)
    header=reader.value(dict(ref=manifest['header_root']))
    if (p.digest(header['scope'])!=plan['scope_sha256'] or header['entry_id']!=plan['entry_id']
            or header['position_id']!=plan['position_id'] or header['physical_revision']!=plan['physical_revision']
            or header['base_carrier_revision']!=plan['base_carrier_revision']
            or header['physical_set_sha256']!=plan['physical_set_sha256']
            or header['initial_bookings_sha256']!=plan['bookings_sha256']
            or header['initial_events_sha256']!=plan['events_sha256']):
        raise ValueError('actual historical original source header differs')
    basis=reader.value(dict(ref=record['basis_root']));native=reader.value(dict(ref=record['native_root']))
    context=reader.value(dict(ref=record['context_root']));descriptor=reader.value(dict(ref=record['request_root']))
    compact=reader.value(dict(ref=record['resolution_root']))
    owner._validate_ref(compact)
    if (native['event_id']!=event_id or _actual_native_handle_db(conn,manifest,record['native_index'],record['event_id'])[0]!=dict(ref=record['native_root'])):
        raise ValueError('actual historical native inventory membership differs')
    pairs=(('activity',reader.object_field(record['basis_root'],'activity')),
        ('entry_identity',reader.object_field(record['basis_root'],'entry_identity')),
        ('source_policy',reader.object_field(record['basis_root'],'source_policy')),
        ('funding',dict(ref=manifest['funding_root'])))
    if any(reader.object_field(manifest['source_facts_root'],key)!=handle for key,handle in pairs):
        raise ValueError('actual historical original source membership differs')
    payment=reader.value(dict(ref=record['payment_root']))
    if (p.canonical(payment['native'])!=p.canonical(native) or p.canonical(payment['resolution'])!=p.canonical(compact)
            or payment['legacy_locked_event'] is not None or record['legacy_root'] is not None):
        raise ValueError('actual historical original payment/ref differs')
    inventory=_inventory_template(basis['inventory_template'],basis['activity']['facts_sha256'],restore=True)
    function,binding,profile=owner._resolver_snapshot(owner._context_profile(context))
    owner._validate_replay_context(context,p.digest(inventory),manifest['source_context_sha256'],profile)
    owner._resolver_postimage(function,binding,profile)
    funding_hash=reader.value(reader.object_field(manifest['funding_root'],'facts_sha256'))
    request=owner._request(basis['scope'],inventory,native,funding_hash,basis['entry_identity']['identity_sha256'],descriptor['budget'])
    if (p.digest(request)!=compact['input_sha256'] or p.digest(context)!=compact['context_sha256']
            or record['provenance']['original_request_sha256']!=compact['input_sha256']
            or record['provenance']['original_context_sha256']!=compact['context_sha256']
            or record['provenance']['original_result_sha256']!=compact['result_sha256']
            or head['resolution_sha256']!=compact['result_sha256'] or head['semantic_sha256']!=compact['semantic_sha256']
            or head['resolution_status']!=compact['status']
            or dict(num=head['unresolved_num'],den=head['unresolved_den'])!=compact['unresolved_exact_cost']):
        raise ValueError('actual historical request/context/result reference differs')
    if version==3 and p.canonical(db._batch_plan_json_db(head['resolution_json'],16384))!=p.canonical(compact):
        raise ValueError('actual original V19 compact result changed')
    actual_components=[];seen=set()
    for raw_component in components:
        c=dict(zip(componentcols,raw_component[1::2]));content=c['component_json'] if version==3 else c['component_body']
        if version==20:
            if type(content) is not bytes:raise ValueError('actual replay component BLOB required')
            content=content.decode('utf8')
        component=db._batch_plan_json_db(content,16384);key=c['consumer_id'];cost=component['exact_cost']
        if (key in seen or component['consumer_id']!=key or component['kind']!=c['consumer_kind']
                or (c['scope_sha256'],c['position_id'],c['native_event_id'],c['revision'])!=
                    (head['scope_sha256'],head['position_id'],event_id,head['revision'])
                or (c['exact_cost_num'],c['exact_cost_den'])!=
                    (None if cost is None else cost['num'],None if cost is None else cost['den'])):
            raise ValueError('actual historical component projection differs')
        seen.add(key);actual_components.append(component)
    return dict(request=request,context=context,compact=compact,components=actual_components,native=native,
        head_version=version,head_revision=head['revision'],head_sha256=head['resolution_sha256'],
        source_authority=False,original_ack=False,financial_authority=False)


def _read_actual_single_v19_input_plan_raw(conn, plan_sha256):
    """Actual immutable original input lineage, one short bounded read page."""
    import sqlite3
    p,db=_codec(),_db();p.hash_text(plan_sha256)
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated original-plan read required')
    cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
    started=False
    try:
        conn.execute('BEGIN');started=True
        rows=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_plans_v3',columns=cols,
            predicate='plan_sha256=?',params=(plan_sha256,),ordering=('plan_sha256',),
            limit=1,row_cap=8392704,budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES))
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'original input plan read')
        raise
    if len(rows)!=1:raise ValueError('actual original input plan absent')
    return rows


def _validate_actual_replay_head_data(raw, original_head, *, conn, scope_sha256, position_id, event_id,
        original_result_capture=None):
    """Replay one actually retained SQL20 head outside any SQL/State lock."""
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    from trading.allocation_replay_basis_v1 import expand_event_replay_record_data,NodeReader
    p,db=_codec(),_db()
    rev_cols=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision',
        'previous_v20_revision','previous_resolution_sha256','legacy_input_event_id','new_input_event_id',
        'plan_sha256','event_record_sha256','claim_sha256','resolution_status','resolution_sha256',
        'semantic_sha256','unresolved_num','unresolved_den','admission_id')
    plan_cols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','header_root','basis_root',
        'funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root',
        'replay_policy_root','manifest_body')
    event_cols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
        'context_root','source_funding_root','native_index_root','event_body')
    component_cols=('scope_sha256','position_id','native_event_id','revision','consumer_id',
        'consumer_kind','exact_cost_num','exact_cost_den','component_body')
    def decode(cols, row):
        if type(row) is not tuple or len(row)!=len(cols)*2:
            raise ValueError('actual typed replay SQL row required')
        return dict(zip(cols,row[1::2]))
    def json_blob(value):
        if type(value) is not bytes:
            raise ValueError('actual bounded SQL BLOB required')
        return db._batch_plan_json_db(value.decode('utf8'),262144)
    if raw['orphan_components']:
        raise ValueError('actual orphan replay components')
    if not raw['revisions']:
        if raw['components']:
            raise ValueError('actual replay components without head')
        return None
    head=decode(rev_cols,raw['revisions'][0]);rev=head['revision']
    if ((head['scope_sha256'],head['position_id'],head['native_event_id']) != (scope_sha256,position_id,event_id)
            or type(rev) is not int or rev<=0):
        raise ValueError('actual replay head generation differs')
    plan_key=p.hash_text(head['plan_sha256']);event_key=p.hash_text(head['event_record_sha256'])
    plan_rows=raw['plans'].get(plan_key,());event_rows=raw['records'].get(event_key,())
    if len(plan_rows)!=1 or len(event_rows)!=1:
        raise ValueError('actual replay head source rows absent')
    plan=decode(plan_cols,plan_rows[0]);record_row=decode(event_cols,event_rows[0])
    admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    selcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    if len(raw['head_admission'])!=1 or len(raw['head_selection'])!=1:
        raise ValueError('actual immutable head admission roots absent')
    admission=decode(admcols,raw['head_admission'][0]);selection=decode(selcols,raw['head_selection'][0])
    common=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision')
    if (admission['admission_id']!=head['admission_id'] or admission['plan_sha256']!=plan_key
            or admission['claim_sha256']!=head['claim_sha256']
            or not _same_raw_snapshot(tuple(admission[k] for k in common),tuple(plan[k] for k in common))
            or not _same_raw_snapshot(tuple(admission[k] for k in common),tuple(selection[k] for k in common))
            or any(type(admission[k]) is not int or type(selection[k]) is not int
                for k in ('physical_revision','base_carrier_revision','selection_revision'))
            or admission['selection_revision']!=selection['selection_revision'] or selection['plan_sha256']!=plan_key):
        raise ValueError('actual immutable head admission/selection differs')
    manifest=json_blob(plan['manifest_body']);record=json_blob(record_row['event_body'])
    if (plan['plan_sha256']!=plan_key or plan['source_plan_version']!=20
            or plan['legacy_original_plan_sha256'] is not None
            or manifest.get('source_plan_sha256')!=plan_key or p.digest(record)!=event_key
            or (record_row['scope_sha256'],record_row['position_id'],record_row['native_event_id'])
                != (scope_sha256,position_id,event_id)
            or (plan['scope_sha256'],plan['entry_id'],plan['position_id'])
                != (record_row['scope_sha256'],record_row['entry_id'],record_row['position_id'])):
        raise ValueError('actual immutable source20/head identity differs')
    for field in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                  'source_facts_root','publication_root','replay_policy_root'):
        if plan[field]!=manifest.get(field):raise ValueError('actual retained source20 root differs')
    for field in ('basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
                  'context_root','source_funding_root','native_index_root','native_index'):
        if record_row[field]!=record.get(field):raise ValueError('actual retained event root differs')
    lookup=_ActualReplayNodeLookup(conn)
    header=NodeReader(lookup).value(dict(ref=manifest['header_root']))
    if (p.digest(header['scope'])!=plan['scope_sha256'] or header['entry_id']!=plan['entry_id']
            or header['position_id']!=plan['position_id']
            or header['physical_revision']!=plan['physical_revision']
            or header['base_carrier_revision']!=plan['base_carrier_revision']
            or header['physical_set_sha256']!=plan['physical_set_sha256']
            or header['initial_bookings_sha256']!=plan['bookings_sha256']
            or header['initial_events_sha256']!=plan['events_sha256']):
        raise ValueError('actual retained source20 header/SQL projection differs')
    from core.futrend_allocation_native_batches_v2 import (_read_original_result_seal_data,
        _prepare_original_result_seal_data)
    sealed=_read_original_result_seal_data(conn,head,record=record)
    if sealed is None:
        replay=expand_event_replay_record_data(manifest,record,lookup)
        if replay['legacy_unchanged']:raise ValueError('actual replay Head cannot be legacy suppressed')
        result=replay['result']
    else:result=sealed['result']
    if (type(result) is not dict or p.digest(result)!=head['resolution_sha256']
            or p.digest(_resolution_semantics(result))!=head['semantic_sha256']
            or result['status']!=head['resolution_status']
            or result['unresolved']['exact_cost']!=dict(num=head['unresolved_num'],den=head['unresolved_den'])):
        raise ValueError('actual replay head/result differs')
    prev19,prev20,prevsha=head['previous_v19_revision'],head['previous_v20_revision'],head['previous_resolution_sha256']
    if rev==1:
        if prev19 is not None or prev20 is not None or prevsha is not None:
            raise ValueError('actual first replay revision predecessor differs')
    elif prev20 is not None:
        if len(raw['revisions'])<2:
            raise ValueError('actual replay predecessor absent')
        prior=decode(rev_cols,raw['revisions'][1])
        if (prior['revision'],prior['resolution_sha256'])!=(rev-1,prevsha) or prev20!=rev-1 or prev19 is not None:
            raise ValueError('actual replay predecessor changed')
    elif prev19 is not None:
        old_cols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256',
            'plan_sha256','claim_sha256','resolution_status','resolution_sha256','semantic_sha256',
            'unresolved_num','unresolved_den','resolution_json')
        if not original_head['revisions']:
            raise ValueError('actual original predecessor absent')
        prior=decode(old_cols,original_head['revisions'][0])
        if (prior['revision'],prior['resolution_sha256'])!=(rev-1,prevsha) or prev19!=rev-1:
            raise ValueError('actual original predecessor changed')
    else:
        raise ValueError('actual replay predecessor type absent')
    expected={x['consumer_id']:x for x in result['components']}
    if len(expected)!=len(result['components']) or len(raw['components'])!=len(expected):
        raise ValueError('actual replay component count differs')
    for raw_component in raw['components']:
        component=decode(component_cols,raw_component)
        body=json_blob(component['component_body'])
        actual=expected.pop(component['consumer_id'],None)
        if actual is None or p.canonical(actual)!=p.canonical(body):
            raise ValueError('actual replay component body differs')
        cost=actual['exact_cost']
        if (component['scope_sha256'],component['position_id'],component['native_event_id'],component['revision'],
                component['consumer_kind'],component['exact_cost_num'],component['exact_cost_den']) != (
                scope_sha256,position_id,event_id,rev,actual['kind'],
                None if cost is None else cost['num'],None if cost is None else cost['den']):
            raise ValueError('actual replay component projection differs')
    if expected:raise ValueError('actual replay component missing')
    if original_result_capture is not None:
        if type(original_result_capture) is not dict or original_result_capture:
            raise ValueError('empty original-result capture required')
        original_result_capture.update(sealed if sealed is not None else
            _prepare_original_result_seal_data(result,record,rev,historical=True))
    return dict(version=20,revision=rev,resolution_sha256=head['resolution_sha256'],semantic_sha256=head['semantic_sha256'])


def _validate_actual_replay_head_domain_data(raw, original_head, fast, *, conn, basis, input_row, input_version):
    """Verify a sealed historical Head/Domain chain without repeating R1."""
    from fractions import Fraction
    from trading.funding_allocation_v3_r1 import rational
    from trading.allocation_replay_basis_v1 import NodeReader
    from trading.allocation_domain_equivalence_v1 import compare_historical_domain_record_data
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    p,db=_codec(),_db()
    revcols=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision','previous_v20_revision',
        'previous_resolution_sha256','legacy_input_event_id','new_input_event_id','plan_sha256','event_record_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den','admission_id')
    plancols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256','scope_sha256',
        'entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256','claim_sha256',
        'bookings_sha256','events_sha256','header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
        'source_facts_root','publication_root','replay_policy_root','manifest_body')
    eventcols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root','context_root',
        'source_funding_root','native_index_root','event_body')
    domaincols=('scope_sha256','position_id','native_event_id','head_version','head_revision','v19_revision',
        'v20_revision','input_version','v19_input_event_id','v20_input_event_id','resolution_sha256',
        'domain_sha256','domain_root','common_domain_root','event_domain_root')
    componentcols=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind',
        'exact_cost_num','exact_cost_den','component_body')
    if (type(input_version) is not int or input_version not in (3,20)
            or type(input_row) is not tuple or len(input_row)<9 or len(raw['revisions'])<1
            or len(fast['head_domain'])!=1 or raw['orphan_components']):
        raise ValueError('actual sealed historical Head/Domain required')
    head=dict(zip(revcols,raw['revisions'][0][1::2]));scope,pid,event=input_row[:3]
    if ((head['scope_sha256'],head['position_id'],head['native_event_id'])!=(scope,pid,event)
            or type(head['revision']) is not int or head['revision']<=0):
        raise ValueError('actual historical Head identity differs')
    planrows=raw['plans'].get(head['plan_sha256'],());eventrows=raw['records'].get(head['event_record_sha256'],())
    if len(planrows)!=1 or len(eventrows)!=1:raise ValueError('actual historical Source/Event absent')
    plan=dict(zip(plancols,planrows[0][1::2]));eventrow=dict(zip(eventcols,eventrows[0][1::2]))
    if type(plan['manifest_body']) is not bytes or type(eventrow['event_body']) is not bytes:
        raise ValueError('actual historical bounded Source/Event bodies required')
    manifest=db._batch_plan_json_db(plan['manifest_body'].decode('utf8'),262144)
    record=db._batch_plan_json_db(eventrow['event_body'].decode('utf8'),262144)
    admission=_validate_historical_source20_admission_data(raw['head_admission'],raw['head_selection'],
        admission_id=head['admission_id'],source_plan_sha256=head['plan_sha256'],scope_sha256=scope,
        position_id=pid,entry_id=input_row[3])
    if (plan['plan_sha256']!=head['plan_sha256'] or eventrow['event_record_sha256']!=head['event_record_sha256']
            or plan['source_plan_version']!=20 or plan['legacy_original_plan_sha256'] is not None
            or manifest.get('source_plan_sha256')!=head['plan_sha256'] or p.digest(record)!=head['event_record_sha256']
            or admission['claim_sha256']!=head['claim_sha256']
            or any(admission[k]!=plan[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))
            or (plan['scope_sha256'],plan['entry_id'],plan['position_id'])!=(scope,input_row[3],pid)
            or (eventrow['scope_sha256'],eventrow['entry_id'],eventrow['position_id'],eventrow['native_event_id'])!=(scope,input_row[3],pid,event)
            or (record['scope_sha256'],record['entry_id'],record['position_id'],record['event_id'])!=(scope,input_row[3],pid,event)
            or record['basis_root']!=manifest['basis_root'] or record['source_funding_root']!=manifest['funding_root']
            or record['native_index_root']!=manifest['native_index_root']):
        raise ValueError('actual historical sealed Source/Event subject differs')
    if (head['legacy_input_event_id'],head['new_input_event_id']) != (
            event if input_version==3 else None,event if input_version==20 else None):
        raise ValueError('actual historical Head input version differs')
    for key in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root','replay_policy_root'):
        if plan[key]!=manifest.get(key):raise ValueError('actual historical sealed Source root differs')
    for key in ('basis_root','native_root','payment_root','request_root','resolution_root','legacy_root','context_root','source_funding_root','native_index_root','native_index'):
        if eventrow[key]!=record.get(key):raise ValueError('actual historical sealed Event root differs')
    reader=NodeReader(_ActualReplayNodeLookup(conn))
    header=reader.value(dict(ref=manifest['header_root']))
    if (p.digest(header['scope'])!=scope or header['entry_id']!=input_row[3] or header['position_id']!=pid
            or header['physical_revision']!=plan['physical_revision']
            or header['base_carrier_revision']!=plan['base_carrier_revision']
            or header['physical_set_sha256']!=plan['physical_set_sha256']
            or header['initial_bookings_sha256']!=plan['bookings_sha256']
            or header['initial_events_sha256']!=plan['events_sha256']):
        raise ValueError('actual historical original Source header differs')
    if (_actual_native_handle_db(conn,manifest,record['native_index'],record['event_id'])[0]!=dict(ref=record['native_root'])):
        raise ValueError('actual historical native membership differs')
    native=reader.value(dict(ref=record['native_root']));compact=reader.value(dict(ref=record['resolution_root']))
    context=reader.value(dict(ref=record['context_root']));payment=reader.value(dict(ref=record['payment_root']))
    provenance=record['provenance']
    if (provenance['source_plan_sha256']!=head['plan_sha256']
            or provenance['original_request_sha256']!=compact['input_sha256']
            or provenance['original_context_sha256']!=compact['context_sha256']
            or p.digest(context)!=compact['context_sha256']
            or provenance['original_result_sha256']!=compact['result_sha256']):
        raise ValueError('actual historical original request/context provenance differs')
    if (p.canonical(payment['native'])!=p.canonical(native) or p.canonical(payment['resolution'])!=p.canonical(compact)
            or payment['legacy_locked_event'] is not None):
        raise ValueError('actual historical original payment/native reference differs')
    deltacols=('plan_sha256','native_index','scope_sha256','position_id','native_event_id','native_root',
        'completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id')
    if len(raw['head_delta'])!=1:raise ValueError('actual historical head delta required')
    delta=dict(zip(deltacols,raw['head_delta'][0][1::2]))
    if (delta['admission_id']!=head['admission_id'] or delta['plan_sha256']!=head['plan_sha256']
            or (delta['scope_sha256'],delta['position_id'],delta['native_event_id'])!=(scope,pid,event)
            or delta['completed_v19_revision'] is not None or delta['completed_v20_revision']!=head['revision']
            or delta['legacy_cash_record_id'] is not None or delta['disposition']!='new_head_data_only'
            or delta['native_index']!=record['native_index'] or delta['native_root']!=record['native_root']):
        raise ValueError('actual historical Source20 head/delta differs')
    if (native['event_id']!=event or native['settle_time_ms']!=input_row[4]
            or native['native_row_sha256']!=input_row[8] or record['legacy_root'] is not None):
        raise ValueError('actual historical native/legacy identity differs')
    dom=dict(zip(domaincols,fast['head_domain'][0][1::2]));domain_record=_read_actual_source20_head_domain_data(conn,dom,reader=reader)
    full_head=dict(version=20,revision=head['revision'],resolution_sha256=head['resolution_sha256'],
        semantic_sha256=head['semantic_sha256'],resolution_status=head['resolution_status'],
        unresolved_exact_cost=dict(num=head['unresolved_num'],den=head['unresolved_den']))
    inputkeys=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256')
    if ((dom['scope_sha256'],dom['position_id'],dom['native_event_id'],dom['head_version'],dom['head_revision'],dom['resolution_sha256'])
            !=(scope,pid,event,20,head['revision'],head['resolution_sha256'])
            or dom['input_version']!=input_version
            or (dom['v19_input_event_id'],dom['v20_input_event_id'])!=(event if input_version==3 else None,event if input_version==20 else None)
            or p.canonical(domain_record.get('original_ref'))!=p.canonical(compact)
            or p.canonical(domain_record.get('original_context'))!=p.canonical(context)):
        raise ValueError('actual retained historical Domain/head reference differs')
    compare_historical_domain_record_data(basis,domain_record,actual_old_head=full_head,
        actual_input=dict(zip(inputkeys,input_row[:9])))
    rev=head['revision'];prev19=head['previous_v19_revision'];prev20=head['previous_v20_revision'];prior_sha=head['previous_resolution_sha256']
    if rev==1:
        if prev19 is not None or prev20 is not None or prior_sha is not None:raise ValueError('actual first Head predecessor differs')
    elif prev20 is not None:
        if (len(raw['revisions'])<2 or prev19 is not None or prev20!=rev-1
                or raw['revisions'][1][7]!=rev-1 or raw['revisions'][1][27]!=prior_sha):
            raise ValueError('actual historical replay predecessor differs')
    elif (prev19!=rev-1 or not original_head['revisions'] or original_head['revisions'][0][7]!=rev-1
            or original_head['revisions'][0][17]!=prior_sha):
        raise ValueError('actual historical original predecessor differs')
    total=Fraction(0);seen=set()
    for typed in raw['components']:
        component=dict(zip(componentcols,typed[1::2]));body=component['component_body']
        if type(body) is not bytes:raise ValueError('actual historical component body required')
        value=db._batch_plan_json_db(body.decode('utf8'),16384);cost=value['exact_cost'];key=component['consumer_id']
        if (key in seen or value['consumer_id']!=key or value['kind']!=component['consumer_kind']
                or (component['scope_sha256'],component['position_id'],component['native_event_id'],component['revision'])!=(scope,pid,event,rev)
                or (component['exact_cost_num'],component['exact_cost_den'])!=(None if cost is None else cost['num'],None if cost is None else cost['den'])):
            raise ValueError('actual historical component projection differs')
        seen.add(key)
        if cost is not None:total+=rational(cost)
    if total+rational(full_head['unresolved_exact_cost'])!=rational(dict(num=input_row[6],den=input_row[7])):
        raise ValueError('actual historical components do not conserve native funding')
    from core.futrend_allocation_native_batches_v2 import (_read_original_result_seal_data,
        _validate_original_result_components_data)
    sealed=_read_original_result_seal_data(conn,head,record=record)
    if sealed is None:raise ValueError('actual historical full original R1 vector seal absent')
    _validate_original_result_components_data(sealed['result'],raw['components'],head=head)
    return {key:full_head[key] for key in ('version','revision','resolution_sha256','semantic_sha256')}


def _prepare_source20_selection_data(raw, source_plan, *, conn, current_preimage, prefix_proof=None):
    """Determine append/resume from actual selected slot and exact original roots.

    This is preparation only, not an authorization or a durable selection.
    The original worker and fresh claim/state/SQL CAS are mandatory afterwards.
    """
    from trading.allocation_replay_basis_v1 import NodeReader,reconstruct_source_plan_v20_data
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    p,db=_codec(),_db()
    if type(current_preimage) is not tuple or len(current_preimage)!=4:
        raise ValueError('closed current actual Claim/Carrier/prefix preimage required')
    for value in current_preimage:p.hash_text(value)
    current_claim_sha256=current_preimage[0]
    h=source_plan['header'];slot=_slot(h);candidate=p.digest(source_plan)
    if prefix_proof is None:
        legacy=_actual_legacy_orphan_key(raw['shared'],source_plan)
    else:
        from trading.native_training_qualification import _origin
        parent,binding=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
        frame=inspect.currentframe().f_back
        try:
            resume,resume_binding=_origin('core.futrend_allocation_sql_v3','_create_actual_source20_resume_phase')
            valid_parent=frame is not None and ((frame.f_code is parent.__code__ and frame.f_globals is parent.__globals__ and binding.matches(parent))
                or (frame.f_code is resume.__code__ and frame.f_globals is resume.__globals__ and resume_binding.matches(resume)))
            if (not valid_parent or frame.f_locals.get('prefix_proof') is not prefix_proof
                    or frame.f_locals.get('raw') is not raw or frame.f_locals.get('source') is not source_plan):
                raise ValueError('actual original streamed-prefix selection parent required')
        finally:del frame
        if (type(prefix_proof) is not tuple or len(prefix_proof)!=4 or type(prefix_proof[0]) is not int or prefix_proof[0]<=0):
            raise ValueError('actual verified Source20 prefix proof required')
        p.hash_text(prefix_proof[1]);p.hash_text(prefix_proof[2])
        if prefix_proof[3] is not None:p.hash_text(prefix_proof[3])
        legacy=prefix_proof[3]
    replay=raw['replay_head'];oldrows=replay['original_selections'];rows=replay['selections']
    oldcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_plan_sha256')
    cols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    old=dict(zip(oldcols,oldrows[0][1::2])) if oldrows else None
    head=dict(zip(cols,rows[0][1::2])) if rows else None
    for item in (old,head):
        if item is not None and (tuple(item[k] for k in cols[:5])!=slot
                or type(item['selection_revision']) is not int or item['selection_revision']<=0
                or item['legacy_plan_sha256']!=legacy):
            raise ValueError('actual selection scope, generation or legacy orphan differs')
    if old is not None:
        p.hash_text(old['plan_sha256'])
        if old['selection_revision']==1:
            if old['previous_plan_sha256'] is not None:
                raise ValueError('actual original first selection predecessor differs')
        else:
            if len(oldrows)<2:raise ValueError('actual original selection predecessor absent')
            previous=dict(zip(oldcols,oldrows[1][1::2]))
            if (previous['selection_revision']!=old['selection_revision']-1
                    or previous['plan_sha256']!=old['previous_plan_sha256']):
                raise ValueError('actual original selection predecessor differs')
    if head is not None:
        rev=head['selection_revision'];prev19=head['previous_v19_revision'];prev20=head['previous_v20_revision']
        if rev==1:
            if prev19 is not None or prev20 is not None or old is not None:
                raise ValueError('actual first source20 selection predecessor differs')
        elif prev19 is not None:
            if prev20 is not None or old is None or prev19!=rev-1 or old['selection_revision']!=prev19:
                raise ValueError('actual original-to-source20 selection predecessor differs')
        elif prev20 is not None:
            if len(rows)<2 or prev20!=rev-1:
                raise ValueError('actual source20 selection predecessor absent')
            previous=dict(zip(cols,rows[1][1::2]))
            if previous['selection_revision']!=prev20:
                raise ValueError('actual source20 selection predecessor differs')
        else:
            raise ValueError('actual source20 selection predecessor type absent')
    if old is not None and head is None:
        from trading.futrend_cash_allocation_plan_v3 import (validate_allocation_plan_v3,
            validate_allocation_plan_event_data)
        actual_rows=replay['original_selected_plan']
        if len(actual_rows)!=1:raise ValueError('actual original selection source absent')
        old_plan_cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id',
            'physical_revision','base_carrier_revision','physical_set_sha256','claim_sha256',
            'bookings_sha256','events_sha256','plan_json')
        old_row=dict(zip(old_plan_cols,actual_rows[0][1::2]))
        old_plan=db._batch_plan_json_db(old_row['plan_json'],8388608)
        old_payments=old_plan.get('payments') if type(old_plan) is dict else None
        if type(old_payments) is not list:raise ValueError('actual original plan payments absent')
        if old_payments:
            old_plan=validate_allocation_plan_event_data(old_plan,old_payments[0]['native']['event_id'])['plan']
        else:
            old_plan=validate_allocation_plan_v3(old_plan)
        oh=old_plan['header']
        if (p.digest(old_plan)!=old['plan_sha256'] or old_row['plan_sha256']!=old['plan_sha256']
                or p.digest(_plan_semantics(old_plan))!=old_row['semantic_sha256']
                or _slot(oh)!=slot or old_row['physical_set_sha256']!=oh['physical_set_sha256']
                or old_row['bookings_sha256']!=oh['initial_bookings_sha256']
                or old_row['events_sha256']!=oh['initial_events_sha256']):
            raise ValueError('actual original selected plan/slot differs')
    if head is not None:
        plan_key=p.hash_text(head['plan_sha256']);actual_rows=replay['plans'].get(plan_key,())
        if len(actual_rows)!=1:raise ValueError('actual selected source20 manifest absent')
        plan_cols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
            'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
            'physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','header_root','basis_root',
            'funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root',
            'replay_policy_root','manifest_body')
        row=dict(zip(plan_cols,actual_rows[0][1::2]));body=row['manifest_body']
        if type(body) is not bytes:raise ValueError('actual selected manifest BLOB required')
        manifest=db._batch_plan_json_db(body.decode('utf8'),262144)
        if (row['source_plan_version']!=20 or row['legacy_original_plan_sha256'] is not None
                or manifest.get('source_plan_sha256')!=plan_key or manifest.get('source_plan_version')!=20
                or tuple(row[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=slot):
            raise ValueError('actual selected source20 generation differs')
        for key in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                    'source_facts_root','publication_root','replay_policy_root'):
            if row[key]!=manifest.get(key):raise ValueError('actual selected source20 root differs')
        lookup=_ActualReplayNodeLookup(conn)
        header=NodeReader(lookup).value(dict(ref=manifest['header_root']))
        if (p.digest(header['scope'])!=row['scope_sha256'] or header['entry_id']!=row['entry_id']
                or header['position_id']!=row['position_id'] or header['physical_revision']!=row['physical_revision']
                or header['base_carrier_revision']!=row['base_carrier_revision']
                or header['physical_set_sha256']!=row['physical_set_sha256']
                or header['initial_bookings_sha256']!=row['bookings_sha256']
                or header['initial_events_sha256']!=row['events_sha256']):
            raise ValueError('actual selected source header/generation differs')
        count=header['payment_count']
        if type(count) is not int or count<0 or (header.get('header_abi_version')!=2 and count>500):
            raise ValueError('actual selected source20 event count differs')
        progress=replay['progress_meta'];complete=replay['completion']
        workrows=replay['workplan'];itemrows=replay['workitems']; admissions=replay['admission'];aborts=replay['abort']
        if type(progress) is not tuple or len(progress)!=4 or progress[0]>count or len(complete)>1 or len(aborts)>1 or len(admissions)!=1 or len(workrows)!=1 or (complete and aborts):
            raise ValueError('actual selected source20 workplan/delta/completion differs')
        workcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
            'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','native_index_root','work_count','admission_id')
        admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
            'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
            'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
        admission=dict(zip(admcols,admissions[0][1::2]))
        if type(admission['prefix_fingerprint_version']) is not int or admission['prefix_fingerprint_version'] not in (1,2):
            raise ValueError('actual selected Source20 prefix version differs')
        if admission['prefix_fingerprint_version']==1:
            if admission['prefix_stage_operation_id'] is not None:
                raise ValueError('actual original V1 prefix must not acquire a fabricated V2 stage')
        else:
            _validate_actual_v2_admission_stage_db(admission)
        p.hash_text(admission['prefix_fingerprint_sha256'])
        work=dict(zip(workcols,workrows[0][1::2]));itemcols=('plan_sha256','scope_sha256','entry_id','position_id',
            'native_event_id','native_index','native_root','expected_head_version','expected_head_revision','expected_result_sha256','reason_mask','work_ordinal','admission_id')
        items=[dict(zip(itemcols,x[1::2])) for x in itemrows]
        if (work['plan_sha256']!=plan_key or tuple(work[k] for k in ('scope_sha256','entry_id','position_id',
                'physical_revision','base_carrier_revision'))!=slot or work['admission_id']!=admission['admission_id'] or admission['plan_sha256']!=plan_key
                or tuple(admission[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=slot
                or admission['selection_revision']!=head['selection_revision']
                or any(work[k]!=admission[k] for k in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256'))
                or work['bookings_sha256']!=row['bookings_sha256'] or work['events_sha256']!=row['events_sha256']
                or work['native_index_root']!=row['native_index_root'] or type(work['work_count']) is not int
                or not 0<=work['work_count']<=min(count,500)
                or (replay.get('native_batch') is None and replay['workstats'][0]!=work['work_count'])
                or (replay.get('native_batch') is not None and (replay['native_batch']['sequence'][2]!=count
                    or replay['native_batch']['sequence'][1]!=row['native_index_root']
                    or replay['native_batch']['initial_batch_count']!=work['work_count']
                    or replay['native_batch']['sequence'][5]!=work['initial_headset_sha256']
                    or replay['native_batch']['batch'][4]!=replay['workstats'][0]))
                or len(items)!=(1 if replay['workstats'][1]>0 else 0)):
            raise ValueError('actual source20 workplan source/scope/count differs')
        p.hash_text(work['carrier_sha256']);p.hash_text(work['initial_headset_sha256'])
        if (len({x['native_index'] for x in items})!=len(items) or len({x['native_event_id'] for x in items})!=len(items)
                or any((x['plan_sha256'],x['scope_sha256'],x['entry_id'],x['position_id'],x['admission_id'])!=
                    (plan_key,slot[0],slot[1],slot[2],admission['admission_id']) for x in items)):
            raise ValueError('actual source20 workitem scope/identity differs')
        if complete and replay['workstats'][1]!=0:
            raise ValueError('actual completed source20 workplan has unfinished deltas')
        if complete:
            completion_cols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
                'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','actual_headset_sha256','native_index_root','admission_id')
            done=dict(zip(completion_cols,complete[0][1::2]))
            if (tuple(done[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=slot
                    or done['plan_sha256']!=plan_key or done['admission_id']!=admission['admission_id'] or done['claim_sha256']!=work['claim_sha256']
                    or done['bookings_sha256']!=row['bookings_sha256'] or done['events_sha256']!=row['events_sha256']
                    or done['native_index_root']!=row['native_index_root']
                    or done['initial_headset_sha256']!=work['initial_headset_sha256']):
                raise ValueError('actual source20 completion/root projection differs')
            p.hash_text(done['carrier_sha256']);p.hash_text(done['initial_headset_sha256']);p.hash_text(done['actual_headset_sha256'])
        if aborts:
            from core.futrend_allocation_native_batches_v2 import _validated_native_abort_data
            acols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
                'selection_revision','old_claim_sha256','current_claim_sha256','current_carrier_sha256',
                'current_bookings_sha256','current_events_sha256','actual_headset_sha256','prefix_epoch',
                'schema_cookie','last_delta_index','prefix_fingerprint_version','prefix_fingerprint_sha256','admission_id')
            aborted=dict(zip(acols,aborts[0][1::2]))
            if (aborted['admission_id']!=admission['admission_id'] or aborted['plan_sha256']!=plan_key
                    or tuple(aborted[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=slot
                    or aborted['selection_revision']!=head['selection_revision'] or aborted['old_claim_sha256']!=work['claim_sha256']
                    or (aborted['prefix_fingerprint_version']!=admission['prefix_fingerprint_version'] or
                        (aborted['prefix_fingerprint_sha256']==admission['prefix_fingerprint_sha256']
                            and all(aborted['current_'+key]==work[key] for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))
                            and not _validated_native_abort_data(conn,aborted)))):
                raise ValueError('actual immutable source20 abort projection differs')
        prior_preimage=tuple(work[k] for k in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))
        if prefix_proof is None:
            current_prefix_sha256=_actual_source20_prefix_fingerprint_data(raw['shared'])
        elif admission['prefix_fingerprint_version']==1:
            current_prefix_sha256=prefix_proof[2]
        elif admission['prefix_fingerprint_version']==2:
            current_prefix_sha256=prefix_proof[1]
        else:raise ValueError('actual Source20 prefix version is unsupported')
        if (not complete and not aborts and (not _same_raw_snapshot(prior_preimage,current_preimage)
                or current_prefix_sha256!=admission['prefix_fingerprint_sha256'])):
            return dict(mode='supersede_required',plan_sha256=plan_key,selection=None,manifest=manifest,
                workplan=work,admission=admission,head=head,pending_item=items[0] if items else None)
        same_completed_admission=bool(complete and plan_key==candidate and _same_raw_snapshot(prior_preimage,current_preimage)
            and current_prefix_sha256==admission['prefix_fingerprint_sha256'])
        # A real complete inventory is read only at admission/completion. A
        # changed Head/Input inventory needs a new admission even when the
        # Source content and current Claim are byte-identical.
        if same_completed_admission and raw.get('inventory') is not None:
            same_completed_admission=(done['actual_headset_sha256']==_source20_actual_inventory_digest(raw['inventory']))
        if same_completed_admission or (not complete and not aborts):
            actual_source=reconstruct_source_plan_v20_data(manifest,lookup)
            if head['plan_sha256']==candidate and p.canonical(actual_source)!=p.canonical(source_plan):
                raise ValueError('actual selected source20 DATA differs')
            return dict(mode='resume' if plan_key==candidate else 'resume_retained',
                plan_sha256=plan_key,completed=bool(complete),selection=None,manifest=manifest,source_plan=actual_source,
                workplan=work,admission=admission,head=head,pending_item=items[0] if items else None)
    revision=1 if head is None and old is None else (head or old)['selection_revision']+1
    selection=(*slot,revision,candidate,legacy,
        old['selection_revision'] if head is None and old is not None else None,
        head['selection_revision'] if head is not None else None)
    return dict(mode='new',plan_sha256=candidate,completed=False,selection=selection,manifest=None,
        workplan=None,pending_item=None)


def _prepare_source20_plan_row_data(source, manifest, *, actual_claim_sha256):
    """Materialize one fully validated Source20 plan row; never a SQL grant."""
    p=_codec();p.hash_text(actual_claim_sha256)
    if (type(source) is not dict or type(manifest) is not dict
            or manifest.get('source_plan_version')!=20 or manifest.get('legacy_original_plan_sha256') is not None
            or manifest.get('source_plan_sha256')!=p.digest(source)):
        raise ValueError('complete actual source20 plan and manifest required')
    h=source['header'];scope=p.digest(h['scope'])
    semantic=p.digest(dict(subject={key:h[key] for key in ('scope','entry_id','position_id',
        'symbol','buy_time','physical_revision','base_carrier_revision','physical_set_sha256',
        'initial_bookings_sha256','initial_events_sha256','allocation_contract_sha256','source_policy_sha256')},
        inventory=source['inventory'],fragments=source['fragments'],legacy_prefix=source['legacy_prefix'],
        funding=source['source_facts']['funding'],replay_policy=source['replay_policy']))
    return (manifest['source_plan_sha256'],20,None,semantic,scope,h['entry_id'],h['position_id'],
        h['physical_revision'],h['base_carrier_revision'],h['physical_set_sha256'],actual_claim_sha256,
        h['initial_bookings_sha256'],h['initial_events_sha256'],manifest['header_root'],manifest['basis_root'],
        manifest['funding_root'],manifest['native_index_root'],manifest['legacy_prefix_root'],
        manifest['source_facts_root'],manifest['publication_root'],manifest['replay_policy_root'],p.canonical(manifest,262144))


def _prepare_source20_event_rows(source_plan, package, *, actual_claim_sha256):
    """Materialize typed Source20/selected-event DATA outside transaction locks.

    No inserts, authority, cash or receipts: the genuine worker and current
    State/SQL reservation must independently admit and CAS these exact rows.
    """
    from core.futrend_allocation_dag_sql_v1 import _prepare_complete_source20_data
    p, db = _codec(), _db()
    p.hash_text(actual_claim_sha256)
    if package.get('kind')=='selected_sealed_source20_event_package_v1':
        from trading.allocation_replay_basis_v1 import NodeReader
        from trading.funding_allocation_v3_r1 import authority_flags
        from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
        source=source_plan;manifest=package['manifest'];record=package['event_record']
        flags=package.get('authority_flags');provenance=record['provenance']
        if (manifest['source_plan_sha256']!=p.digest(source)
                or package.get('existing_source_roots_required') is not True
                or package.get('other_events_replayed') is not False
                or type(flags) is not dict or set(flags)!=set(authority_flags())
                or any(flag is not False for flag in flags.values())):
            raise ValueError('actual selected sealed source package differs')
        # These actual SQL nodes were staged from the genuine selected return.
        # Compare their exact selected closure without reloading Common/Prefix or
        # manufacturing another resolver result.
        sql_reader=NodeReader(_ActualReplayNodeLookup(db.get_connection()))
        returned_reader=NodeReader(package['new_nodes'])
        for name in ('request_root','resolution_root','context_root','legacy_root','payment_root'):
            root=record[name]
            if root is not None and p.canonical(sql_reader.value(dict(ref=root)))!=p.canonical(returned_reader.value(dict(ref=root))):
                raise ValueError('actual staged selected event closure differs')
        request=package['selected_request'];result=package['selected_result'];legacy=record['legacy_root'] is not None
        if ((request is None) is not legacy or (result is None) is not legacy
                or provenance['original_request_sha256']!=(None if legacy else p.digest(request))
                or provenance['original_result_sha256']!=(None if legacy else p.digest(result))
                or provenance['source_plan_sha256']!=manifest['source_plan_sha256']):
            raise ValueError('actual original selected request/result provenance differs')
        if not legacy:
            compact=sql_reader.value(dict(ref=record['resolution_root']))
            if compact['input_sha256']!=provenance['original_request_sha256'] or compact['result_sha256']!=provenance['original_result_sha256']:
                raise ValueError('actual staged original selected result reference differs')
        replay=dict(result=result,legacy_unchanged=legacy,other_events_replayed=False,authority_flags=flags)
        complete=dict(source_plan=source,source_plan_sha256=manifest['source_plan_sha256'],
            event_record_sha256=p.digest(record),replay=replay)
    else:
        complete=_prepare_complete_source20_data(source_plan,package)
        source=complete['source_plan']
    manifest, record = package['manifest'], package['event_record']
    h = source['header']; scope = p.digest(h['scope'])
    from core.futrend_allocation_native_batches_v2 import _source_native_at_data,_source_legacy_record_map
    from trading.allocation_replay_basis_v1 import native_funding_count_data
    index = record['native_index']; count=native_funding_count_data(source['source_facts']['funding'])
    if (type(index) is not int or not 0 <= index < count
            or _source_native_at_data(source,index,_db().get_connection())['event_id'] != record['event_id']
            or record['scope_sha256'] != scope or record['entry_id'] != h['entry_id']
            or record['position_id'] != h['position_id']):
        raise ValueError('complete actual source20 event membership differs')
    native = _source_native_at_data(source,index,_db().get_connection()); event_id = native['event_id']
    legacy=_source_legacy_record_map(source,_db().get_connection()).get(event_id)
    if (complete['replay']['legacy_unchanged'] is not (legacy is not None)):
        raise ValueError('selected legacy/result state differs from actual prefix')
    return _materialize_source20_event_rows_data(h,manifest,record,native,legacy,complete['replay'],
        _prepare_source20_plan_row_data(source,manifest,actual_claim_sha256=actual_claim_sha256))


def _materialize_source20_event_rows_data(header, manifest, record, native, legacy, replay, plan_row):
    """One original DATA materializer shared by full-source and selected phases."""
    from datetime import datetime, timezone
    from trading.funding_allocation_v3_r1 import decimal_fraction, pack
    p,db=_codec(),_db();h=header;scope=p.digest(h['scope']);index=record['native_index'];event_id=native['event_id']
    plan_key=manifest['source_plan_sha256'];event_key=p.digest(record)
    if (type(plan_row) is not tuple or plan_row[0]!=plan_key or record['event_id']!=event_id
            or record['scope_sha256']!=scope or record['entry_id']!=h['entry_id'] or record['position_id']!=h['position_id']
            or type(index) is not int or index<0 or replay['legacy_unchanged'] is not (legacy is not None)):
        raise ValueError('actual source20 materialization subject differs')
    event_raw=p.canonical(record,262144)
    event_row=(event_key,scope,h['entry_id'],h['position_id'],event_id,index,record['basis_root'],
        record['native_root'],record['payment_root'],record['request_root'],record['resolution_root'],
        record['legacy_root'],record['context_root'],record['source_funding_root'],record['native_index_root'],event_raw)
    membership_row=(plan_key,scope,h['entry_id'],h['position_id'],event_id,event_key,index,record['native_root'])
    native_membership_row=(plan_key,scope,h['entry_id'],h['position_id'],event_id,index,record['native_root'])
    exact=pack(decimal_fraction(native['cost_usdt']))
    stamp=datetime.fromtimestamp(native['settle_time_ms']//1000,timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    day=db.utc_to_local_date_str(stamp)
    if type(day) is not str or len(day)!=10:raise ValueError('actual original settlement calendar unavailable')
    legacy_id=None if legacy is None else legacy['committed_record_id']
    input_row=(scope,h['position_id'],event_id,h['entry_id'],native['settle_time_ms'],day,
        exact['num'],exact['den'],native['native_row_sha256'],plan_key,legacy_id,
        'exact_unprojected' if legacy is None else 'legacy_suppressed',
        'ccxt_decoded_normalized_no_wire_witness','absent')
    if h.get('header_abi_version')==2:
        event_row+=(2,);membership_row+=(2,);native_membership_row+=(2,)
    return dict(plan_row=plan_row,event_row=event_row,membership_row=membership_row,
        native_membership_row=native_membership_row,input_row=input_row,legacy=legacy,replay=replay,
        source_plan_sha256=plan_key,event_record_sha256=event_key,
        authority=False,original_ack=False,financial_authority=False)

def _prepare_source20_phase_event_rows_data(conn, *, phase, basis, token, packet, actual_plan_row):
    """Materialize only the genuine selected generator event, outside SQL locks.

    A private DATA step, not Admission: the caller must hold its own actual
    sealed-source phase and later perform fresh State/Claim/Head/Epoch CAS.
    """
    import sqlite3, threading, types
    from trading.native_training_qualification import _origin
    parent,proof=_origin('core.futrend_allocation_sql_v3','_retain_actual_source20_phase_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or frame.f_locals.get('phase') is not phase
                or frame.f_locals.get('basis') is not basis or frame.f_locals.get('token') is not token
                or frame.f_locals.get('packet') is not packet or frame.f_locals.get('actual_plan_row') is not actual_plan_row):
            raise ValueError('actual private phase event actor frame required')
    finally:del frame
    from trading import allocation_replay_basis_v1 as replay
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.funding_allocation_v3_r1 import authority_flags
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or type(phase) is not types.GeneratorType
            or phase.gi_code is not replay.selected_source20_request_phase_data.__code__ or phase.gi_frame is None
            or phase.gi_frame.f_globals is not vars(replay)):
        raise ValueError('actual original suspended source20 phase required')
    local=phase.gi_frame.f_locals
    if (local.get('basis') is not basis or local.get('token') is not token or local.get('packet') is not packet
            or local.get('thread') is not threading.current_thread()):
        raise ValueError('actual controller-owned phase/basis/thread differs')
    if type(basis) is not replay.SealedSource20BasisData:
        raise ValueError('actual sealed source20 phase basis required')
    basis.check();p=_codec();data=basis[0];manifest=domain._mutable(data['manifest']);header=domain._mutable(data['header'])
    if (type(packet) is not dict or set(packet)!={'schema','kind','manifest','event_record','new_nodes',
            'selected_request_sha256','selected_result','context','domain_package','existing_source_roots_required',
            'other_events_replayed','authority_flags'} or packet['schema']!=3
            or packet['kind']!='selected_source20_private_phase_domain_event_package_v3'
            or packet['existing_source_roots_required'] is not True or packet['other_events_replayed'] is not False
            or type(packet['authority_flags']) is not dict or set(packet['authority_flags'])!=set(authority_flags())
            or any(value is not False for value in packet['authority_flags'].values())
            or p.canonical(packet['manifest'])!=p.canonical(manifest)):
        raise ValueError('actual original selected phase packet differs')
    columns=_SOURCE20_INSERT_SPECS['futrend_allocation_plans_v4'][0]
    if type(actual_plan_row) is not tuple or len(actual_plan_row)!=len(columns):
        raise ValueError('actual stored Source plan row required')
    stored=dict(zip(columns,actual_plan_row));record=packet['event_record']
    if (stored['source_plan_version']!=20 or stored['plan_sha256']!=manifest['source_plan_sha256']
            or (stored['scope_sha256'],stored['entry_id'],stored['position_id'])!=
                (p.digest(header['scope']),header['entry_id'],header['position_id'])
            or stored['physical_revision']!=header['physical_revision']
            or stored['base_carrier_revision']!=header['base_carrier_revision']
            or type(stored['manifest_body']) is not bytes or stored['manifest_body']!=p.canonical(manifest,262144)
            or any(stored[k]!=manifest[k] for k in ('header_root','basis_root','funding_root','native_index_root',
                'legacy_prefix_root','source_facts_root','publication_root','replay_policy_root'))):
        raise ValueError('actual selected stored Source plan differs')
    if (type(record) is not dict or record.get('basis_root')!=manifest['basis_root']
            or record.get('source_funding_root')!=manifest['funding_root']
            or record.get('native_index_root')!=manifest['native_index_root']):
        raise ValueError('actual selected event/source roots differ')
    lookup=_ActualReplayNodeLookup(conn);reader=replay.NodeReader(lookup);returned=replay.NodeReader(packet['new_nodes'])
    if (_actual_native_handle_db(conn,manifest,record['native_index'],record['event_id'])[0]!=dict(ref=record['native_root'])):
        raise ValueError('actual selected sealed native membership differs')
    native=reader.value(dict(ref=record['native_root']))
    for key in ('request_root','resolution_root','context_root','legacy_root','payment_root'):
        root=record[key]
        if root is not None and p.canonical(reader.value(dict(ref=root)))!=p.canonical(returned.value(dict(ref=root))):
            raise ValueError('actual selected event node DATA differs')
    legacy=None if record['legacy_root'] is None else reader.value(dict(ref=record['legacy_root']))
    result=packet['selected_result'];provenance=record['provenance']
    if (provenance['source_plan_sha256']!=stored['plan_sha256']
            or provenance['original_request_sha256']!=packet['selected_request_sha256']
            or provenance['original_context_sha256']!=p.digest(packet['context'])
            or (result is None)!=(legacy is not None)):
        raise ValueError('actual selected event provenance differs')
    if (packet['domain_package'] is None)!=(legacy is not None):
        raise ValueError('actual original phase Domain/legacy state differs')
    if result is not None:
        compact=reader.value(dict(ref=record['resolution_root']))
        if (compact['input_sha256']!=packet['selected_request_sha256']
                or compact['result_sha256']!=p.digest(result) or provenance['original_result_sha256']!=compact['result_sha256']):
            raise ValueError('actual selected original R1 result differs')
    proof=dict(result=result,legacy_unchanged=legacy is not None,other_events_replayed=False,authority_flags=packet['authority_flags'])
    answer=_materialize_source20_event_rows_data(header,manifest,record,native,legacy,proof,actual_plan_row)
    basis.check()
    if (phase.gi_frame is None or phase.gi_frame.f_locals.get('packet') is not packet
            or phase.gi_frame.f_locals.get('basis') is not basis):
        raise ValueError('actual original source20 phase changed')
    return answer


def _prepare_current_native_input_data(source_plan, index, *, source_plan_sha256, legacy_by_event):
    """Current native-input comparison operands; never allocate or replay R1."""
    from datetime import datetime,timezone
    from trading.funding_allocation_v3_r1 import decimal_fraction,pack
    p,db=_codec(),_db();p.hash_text(source_plan_sha256);h=source_plan['header']
    from trading.allocation_replay_basis_v1 import native_funding_count_data
    from core.futrend_allocation_native_batches_v2 import _source_native_at_data
    count=native_funding_count_data(source_plan['source_facts']['funding'])
    if type(index) is not int or not 0<=index<count or not hasattr(legacy_by_event,'get'):
        raise ValueError('one genuine current native event index required')
    native=_source_native_at_data(source_plan,index,db.get_connection());event_id=native['event_id'];legacy=legacy_by_event.get(event_id)
    exact=pack(decimal_fraction(native['cost_usdt']))
    stamp=datetime.fromtimestamp(native['settle_time_ms']//1000,timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    day=db.utc_to_local_date_str(stamp)
    if type(day) is not str or len(day)!=10:raise ValueError('actual original settlement calendar unavailable')
    input_row=(p.digest(h['scope']),h['position_id'],event_id,h['entry_id'],native['settle_time_ms'],day,
        exact['num'],exact['den'],native['native_row_sha256'],source_plan_sha256,
        None if legacy is None else legacy['committed_record_id'],
        'exact_unprojected' if legacy is None else 'legacy_suppressed',
        'ccxt_decoded_normalized_no_wire_witness','absent')
    return dict(input_row=input_row,legacy=legacy)


def _validate_actual_backfilled_v19_input(old, input_row, *, conn):
    """One actual input-to-original-plan-to-selected-event durable DATA edge."""
    from trading.funding_allocation_v3_r1 import decimal_fraction,pack
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    p,db=_codec(),_db()
    linkcols=('scope_sha256','position_id','native_event_id','entry_id','old_plan_sha256','source_plan_sha256','event_record_sha256')
    metacols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256')
    normcols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
        'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root',
        'native_index_root','legacy_prefix_root','source_facts_root','publication_root','replay_policy_root','manifest_body')
    eventcols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
        'context_root','source_funding_root','native_index_root','event_body')
    def row(cols,values):
        if len(values)!=1 or len(values[0])!=len(cols)*2:raise ValueError('actual typed V19 input lineage row required')
        return dict(zip(cols,values[0][1::2]))
    linked=row(linkcols,old['input_backfill']);meta=row(metacols,old['input_original_metadata'])
    norm=row(normcols,old['input_normalized_plan']);event=row(eventcols,old['input_normalized_event'])
    if type(norm['manifest_body']) is not bytes or type(event['event_body']) is not bytes:
        raise ValueError('actual original V19 input DAG BLOBs required')
    manifest=db._batch_plan_json_db(norm['manifest_body'].decode('utf8'),262144)
    record=db._batch_plan_json_db(event['event_body'].decode('utf8'),262144)
    key=p.hash_text(input_row['first_plan_sha256'])
    if ((linked['scope_sha256'],linked['entry_id'],linked['position_id'],linked['native_event_id']) !=
            (input_row['scope_sha256'],input_row['entry_id'],input_row['position_id'],input_row['native_event_id'])
            or linked['old_plan_sha256']!=key or linked['source_plan_sha256']!=key
            or norm['plan_sha256']!=key or norm['source_plan_version']!=3 or norm['legacy_original_plan_sha256']!=key
            or manifest.get('source_plan_sha256')!=key or manifest.get('legacy_original_plan_sha256')!=key
            or event['event_record_sha256']!=linked['event_record_sha256'] or p.digest(record)!=event['event_record_sha256']):
        raise ValueError('actual original V19 input lineage differs')
    for field in metacols:
        if not _same_raw_snapshot(norm[field],meta[field]):raise ValueError('actual V19 input plan metadata differs')
    for field in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                  'source_facts_root','publication_root','replay_policy_root'):
        if norm[field]!=manifest.get(field):raise ValueError('actual V19 input source root differs')
    for field in ('basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
                  'context_root','source_funding_root','native_index_root','native_index'):
        if event[field]!=record.get(field):raise ValueError('actual V19 input event root differs')
    if ((event['scope_sha256'],event['entry_id'],event['position_id'],event['native_event_id'])!=
            (input_row['scope_sha256'],input_row['entry_id'],input_row['position_id'],input_row['native_event_id'])):
        raise ValueError('actual normalized V19 input event subject differs')
    reader=NodeReader(_ActualReplayNodeLookup(conn))
    if (_actual_native_handle_db(conn,manifest,record['native_index'],record['event_id'])[0]!=dict(ref=record['native_root'])):
        raise ValueError('actual original V19 native membership path differs')
    native=reader.value(dict(ref=record['native_root']))
    if (native['event_id']!=input_row['native_event_id'] or native['settle_time_ms']!=input_row['settle_time_ms']
            or native['native_row_sha256']!=input_row['native_payment_sha256']
            or pack(decimal_fraction(native['cost_usdt']))!=dict(num=input_row['signed_cost_num'],den=input_row['signed_cost_den'])):
        raise ValueError('actual original V19 input signed native amount differs')
    return True


def _validate_actual_v2_admission_stage_db(admission):
    """Verify the original sealed stage linked to a historical V2 admission."""
    import sqlite3
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    db,p=_db(),_codec();conn=db.get_connection()
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('actual isolated historical prefix stage read required')
    aid=admission['prefix_stage_operation_id'];p.hash_text(admission['prefix_fingerprint_sha256'])
    if type(aid) is not int or aid<=0:raise ValueError('actual V2 historical prefix stage identity required')
    opcols=('operation_id','scope_sha256','entry_id','position_id','venue','physical_revision','base_carrier_revision',
        'source_sha256','claim_sha256','state_generation','prefix_epoch','schema_cookie')
    donecols=('operation_id','prefix_root','base_root','plan_sequence_root','descriptor_sequence_root',
        'plan_count','descriptor_count','legacy_v1_sha256','legacy_orphan_plan_sha256')
    started=False
    try:
        conn.execute('BEGIN');started=True;budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES)
        op=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_stage_ops_v2',columns=opcols,
            predicate='operation_id=?',params=(aid,),ordering=('operation_id',),limit=1,row_cap=32768,budget=budget)
        done=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_stage_completions_v2',columns=donecols,
            predicate='operation_id=?',params=(aid,),ordering=('operation_id',),limit=1,row_cap=32768,budget=budget)
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual historical Source20 prefix stage')
        raise
    if len(op)!=1 or len(done)!=1:raise ValueError('actual historical V2 prefix stage absent')
    operation=dict(zip(opcols,op[0][1::2]));completion=dict(zip(donecols,done[0][1::2]))
    if (operation['operation_id']!=aid or completion['operation_id']!=aid or completion['prefix_root']!=admission['prefix_fingerprint_sha256']
            or any(operation[key]!=admission[key] for key in ('scope_sha256','entry_id','position_id','physical_revision',
                'base_carrier_revision','claim_sha256','prefix_epoch','schema_cookie'))
            or operation['source_sha256']!=admission['plan_sha256'] or operation['venue']!='mexc'):
        raise ValueError('actual historical V2 prefix stage/admission differs')
    reader=NodeReader(_ActualReplayNodeLookup(conn));root=p.hash_text(completion['prefix_root'])
    if (reader.object_field(root,'base')!=dict(ref=completion['base_root'])
            or reader.object_field(root,'plans')!=dict(ref=completion['plan_sequence_root'])
            or reader.object_field(root,'descriptors')!=dict(ref=completion['descriptor_sequence_root'])
            or reader.value(reader.object_field(root,'schema'))!=2
            or reader.value(reader.object_field(root,'kind'))!='actual_futrend_prefix_manifest_v2'):
        raise ValueError('actual historical V2 prefix root differs')
    return completion


def _validate_historical_source20_admission_data(admission_rows, selection_rows, *, admission_id,
        source_plan_sha256, scope_sha256, position_id, entry_id=None):
    """Actual retained SQL Selection/Admission DATA; never a current grant."""
    p=_codec();admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    selcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    if (type(admission_id) is not int or admission_id<=0 or len(admission_rows)!=1 or len(selection_rows)!=1
            or len(admission_rows[0])!=2*len(admcols) or len(selection_rows[0])!=2*len(selcols)):
        raise ValueError('actual historical admission lineage absent')
    adm=dict(zip(admcols,admission_rows[0][1::2]));sel=dict(zip(selcols,selection_rows[0][1::2]))
    common=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision')
    if (adm['admission_id']!=admission_id or adm['plan_sha256']!=source_plan_sha256
            or (adm['scope_sha256'],adm['position_id'])!=(scope_sha256,position_id)
            or entry_id is not None and adm['entry_id']!=entry_id
            or not _same_raw_snapshot(tuple(adm[k] for k in common),tuple(sel[k] for k in common))
            or any(type(adm[k]) is not int or type(sel[k]) is not int for k in ('physical_revision','base_carrier_revision','selection_revision'))
            or adm['selection_revision']!=sel['selection_revision'] or sel['plan_sha256']!=source_plan_sha256
            or type(adm['prefix_epoch']) is not int or adm['prefix_epoch']<=0
            or type(adm['schema_cookie']) is not int or adm['schema_cookie']<0
            or type(adm['prefix_fingerprint_version']) is not int or adm['prefix_fingerprint_version'] not in (1,2)
            or (adm['prefix_fingerprint_version']==1 and adm['prefix_stage_operation_id'] is not None)
            or (adm['prefix_fingerprint_version']==2 and (type(adm['prefix_stage_operation_id']) is not int or adm['prefix_stage_operation_id']<=0))):
        raise ValueError('actual historical admission/selection subject differs')
    for key in ('plan_sha256','scope_sha256','claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','prefix_fingerprint_sha256'):
        p.hash_text(adm[key])
    if adm['prefix_fingerprint_version']==2:_validate_actual_v2_admission_stage_db(adm)
    return adm


def _validate_actual_source20_input_data(snapshot, prepared, *, conn, actual_old_head=None):
    """Prove actual original input version, signed amount and source lineage.

    This performs original source decoding and selected-event replay only after
    SQL reads end. A final actual State/claim/selection/head CAS is still needed.
    """
    from trading.funding_allocation_v3_r1 import decimal_fraction,pack
    from trading.allocation_replay_basis_v1 import NodeReader,expand_event_replay_record_data
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    p,db=_codec(),_db();old=snapshot['original_head'];new=snapshot['replay_head']
    oldrows,newrows=old['inputs'],new['inputs'];expected=prepared['input_row'];legacy=prepared['legacy']
    if len(oldrows)>1 or len(newrows)>1 or oldrows and newrows:
        raise ValueError('actual original/replay native input versions conflict')
    suppressions=old['suppressions']+new['suppressions']
    if len(suppressions)>1:raise ValueError('actual original/replay suppressions conflict')
    if not oldrows and not newrows:
        if suppressions:raise ValueError('actual suppression has no original input')
        return dict(input_version=20,insert_input=True,insert_suppression=legacy is not None,input_backfill_rows=None)
    columns=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256',
        'first_plan_sha256','legacy_event_record_id','input_state','scalar_basis','source_witness_state')
    if newrows:columns=columns+('admission_id',)
    raw=(oldrows or newrows)[0]
    if len(raw)!=2*len(columns):raise ValueError('actual typed native input required')
    row=dict(zip(columns,raw[1::2]));version=3 if oldrows else 20
    if (not _same_raw_snapshot(_typed_sql_row(tuple(row[k] for k in columns[:9])),_typed_sql_row(expected[:9]))
            or (row['scalar_basis'],row['source_witness_state']) !=
                ('ccxt_decoded_normalized_no_wire_witness','absent')
            or type(row['input_state']) is not str
            or row['input_state'] not in ('exact_unprojected','legacy_suppressed')
            or row['legacy_event_record_id'] is not None and type(row['legacy_event_record_id']) is not int):
        raise ValueError('actual immutable input amount, time, subject or basis changed')
    if (legacy is None and (row['legacy_event_record_id'] is not None or row['input_state']!='exact_unprojected')
            or legacy is not None and row['legacy_event_record_id'] not in (None,legacy['committed_record_id'])):
        raise ValueError('actual legacy input disposition changed')
    if row['input_state']=='legacy_suppressed' and (type(row['legacy_event_record_id']) is not int
            or row['legacy_event_record_id']<=0):
        raise ValueError('actual suppressed input lacks original record')
    first=p.hash_text(row['first_plan_sha256']);event=row['native_event_id'];input_backfill_rows=None
    if version==20:
        _validate_historical_source20_admission_data(new['input_admission'],new['input_selection'],
            admission_id=row['admission_id'],source_plan_sha256=first,scope_sha256=row['scope_sha256'],
            position_id=row['position_id'],entry_id=row['entry_id'])
    if new['suppressions']:
        sr=new['suppressions'][0][1::2]
        suppression_admission=_validate_historical_source20_admission_data(new['suppression_admission'],new['suppression_selection'],
            admission_id=sr[-1],source_plan_sha256=sr[5],scope_sha256=sr[0],position_id=sr[1],entry_id=row['entry_id'])
        suppression_plan_rows=new['plans'].get(sr[5],())
        plan_cols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
            'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
            'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root','native_index_root',
            'legacy_prefix_root','source_facts_root','publication_root','replay_policy_root','manifest_body')
        if len(suppression_plan_rows)!=1 or len(suppression_plan_rows[0])!=2*len(plan_cols):
            raise ValueError('actual suppression Source plan absent')
        suppression_plan=dict(zip(plan_cols,suppression_plan_rows[0][1::2]))
        subject=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision')
        if (suppression_plan['source_plan_version']!=20 or suppression_plan['plan_sha256']!=sr[5]
                or not _same_raw_snapshot(tuple(suppression_plan[k] for k in subject),
                    tuple(suppression_admission[k] for k in subject))):
            raise ValueError('actual suppression Source/admission subject differs')
        members=new['suppression_membership']
        membercols=('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root')
        if len(members)!=1 or len(members[0])!=2*len(membercols) or type(suppression_plan['manifest_body']) is not bytes:
            raise ValueError('actual suppression Source/native membership malformed')
        member=dict(zip(membercols,members[0][1::2]))
        manifest=db._batch_plan_json_db(suppression_plan['manifest_body'].decode('utf8'),262144)
        roots=('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
            'source_facts_root','publication_root','replay_policy_root')
        if (manifest.get('source_plan_sha256')!=sr[5] or manifest.get('source_plan_version')!=20
                or any(suppression_plan[k]!=manifest.get(k) for k in roots)
                or (member['plan_sha256'],member['scope_sha256'],member['entry_id'],member['position_id'],member['native_event_id'])!=
                    (sr[5],row['scope_sha256'],row['entry_id'],row['position_id'],event)):
            raise ValueError('actual suppression Source/native root binding differs')
        suppression_reader=NodeReader(_ActualReplayNodeLookup(conn))
        if _actual_native_handle_db(conn,manifest,member['native_index'],event)[0]!=dict(ref=member['native_root']):
            raise ValueError('actual suppression native membership path differs')
        native=suppression_reader.value(dict(ref=member['native_root']))
        if (native['event_id']!=event or native['settle_time_ms']!=row['settle_time_ms']
                or native['native_row_sha256']!=row['native_payment_sha256']
                or pack(decimal_fraction(native['cost_usdt']))!=dict(num=row['signed_cost_num'],den=row['signed_cost_den'])):
            raise ValueError('actual suppression signed native facts differ')
    if version==3 and old['input_backfill']:
        _validate_actual_backfilled_v19_input(old,row,conn=conn)
    elif (version==3 and type(actual_old_head) is dict and actual_old_head.get('already_backfilled') is True
            and actual_old_head['manifest']['source_plan_sha256']==first):
        record=actual_old_head['record'];lookup=_ActualReplayNodeLookup(conn)
        if (record['event_id']!=event or record['scope_sha256']!=row['scope_sha256']
                or record['entry_id']!=row['entry_id'] or record['position_id']!=row['position_id']):
            raise ValueError('actual original normalized input subject differs')
        native=NodeReader(lookup).value(dict(ref=record['native_root']))
        if (native['event_id']!=event or native['settle_time_ms']!=row['settle_time_ms']
                or native['native_row_sha256']!=row['native_payment_sha256']
                or pack(decimal_fraction(native['cost_usdt']))!=dict(num=row['signed_cost_num'],den=row['signed_cost_den'])):
            raise ValueError('actual original normalized input signed amount differs')
        if len(old['normalized_plan'])!=1 or len(old['normalized_event'])!=1:
            raise ValueError('actual original head adapter rows absent')
        norm=tuple(old['normalized_plan'][0][1::2]);evt=tuple(old['normalized_event'][0][1::2])
        membership=(first,row['scope_sha256'],row['entry_id'],row['position_id'],event,evt[0],evt[5],evt[7])
        input_backfill_rows=dict(plan_row=norm,event_row=evt,membership_row=membership,
            input_backfill_row=(row['scope_sha256'],row['position_id'],event,row['entry_id'],first,first,evt[0]),
            package=None,actual=None)
    elif version==3:
        source_row=_read_actual_single_v19_input_plan_raw(conn,first)[0]
        cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
            'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
        source=dict(zip(cols,source_row[1::2]))
        original_plan=db._batch_plan_json_db(source['plan_json'],8388608)
        from trading.allocation_replay_basis_v1 import prepare_original_event_basis_data
        input_basis=prepare_original_event_basis_data(original_plan,(event,))
        source_plan=input_basis.plan;h=source_plan['header']
        payments=[x['native'] for x in source_plan['payments'] if x['native']['event_id']==event]
        if (source['plan_sha256']!=first or p.digest(source_plan)!=first
                or p.digest(_plan_semantics(source_plan))!=source['semantic_sha256']
                or (source['scope_sha256'],source['entry_id'],source['position_id'])!=
                    (row['scope_sha256'],row['entry_id'],row['position_id'])
                or _slot(h)!=tuple(source[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))
                or len(payments)!=1 or payments[0]['settle_time_ms']!=row['settle_time_ms']
                or payments[0]['native_row_sha256']!=row['native_payment_sha256']
                or pack(decimal_fraction(payments[0]['cost_usdt']))!=dict(num=row['signed_cost_num'],den=row['signed_cost_den'])):
            raise ValueError('actual original input first-plan source differs')
        input_backfill_rows=_prepare_actual_v19_input_backfill_rows(original_plan,input_basis,source_row,event)
    else:
        plan_rows=new['plans'].get(first,());members=new['input_membership']
        if len(plan_rows)!=1 or len(members)!=1:raise ValueError('actual replay input first-plan membership absent')
        plan_cols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
            'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
            'physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','header_root','basis_root',
            'funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root',
            'replay_policy_root','manifest_body')
        source=dict(zip(plan_cols,plan_rows[0][1::2]));member=members[0][1::2]
        if type(source['manifest_body']) is not bytes:raise ValueError('actual replay input source manifest absent')
        manifest=db._batch_plan_json_db(source['manifest_body'].decode('utf8'),262144)
        if (source['plan_sha256']!=first or source['source_plan_version']!=20
                or source['legacy_original_plan_sha256'] is not None
                or manifest.get('source_plan_sha256')!=first or manifest.get('source_plan_version')!=20
                or (source['scope_sha256'],source['entry_id'],source['position_id'])!=
                    (row['scope_sha256'],row['entry_id'],row['position_id'])
                or tuple(member[1:5])!=(row['scope_sha256'],row['entry_id'],row['position_id'],event)
                or type(member[5]) is not int or member[5]<0):
            raise ValueError('actual replay input source identity differs')
        for field in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                      'source_facts_root','publication_root','replay_policy_root'):
            if source[field]!=manifest.get(field):raise ValueError('actual first source plan root differs')
        lookup=_ActualReplayNodeLookup(conn);reader=NodeReader(lookup)
        header=reader.value(dict(ref=manifest['header_root']))
        if (p.digest(header['scope'])!=source['scope_sha256'] or header['entry_id']!=source['entry_id']
                or header['position_id']!=source['position_id'] or header['physical_revision']!=source['physical_revision']
                or header['base_carrier_revision']!=source['base_carrier_revision']
                or header['physical_set_sha256']!=source['physical_set_sha256']
                or header['initial_bookings_sha256']!=source['bookings_sha256']
                or header['initial_events_sha256']!=source['events_sha256']):
            raise ValueError('actual replay input first-source header differs')
        handle,_=_actual_native_handle_db(conn,manifest,member[5],event)
        if handle!=dict(ref=member[6]):raise ValueError('actual first source native membership differs')
        native=reader.value(handle)
        if (native['event_id']!=event or native['settle_time_ms']!=row['settle_time_ms']
                or native['native_row_sha256']!=row['native_payment_sha256']
                or pack(decimal_fraction(native['cost_usdt']))!=dict(num=row['signed_cost_num'],den=row['signed_cost_den'])):
            raise ValueError('actual replay input native identity changed')
    if suppressions:
        suppression=suppressions[0][1::2]
        if (legacy is None or suppression[3]!=legacy['committed_record_id']
                or suppression[4]!=legacy['canonical_payload_sha256']):
            raise ValueError('actual original suppression no longer matches committed cash')
    return dict(input_version=version,insert_input=False,
        insert_suppression=legacy is not None and not suppressions,input_backfill_rows=input_backfill_rows)


def _prepare_unbackfilled_v19_domain_operands(actual_backfill, event_id):
    """Actual old Plan3 operands from its one-time genuine selected replay."""
    from trading import futrend_cash_allocation_plan_v3 as owner
    p=_codec();plan=actual_backfill['plan'];h=plan['header'];facts=plan['source_facts']
    payments=[x for x in plan['payments'] if x['native']['event_id']==event_id]
    inputs=[x for x in plan['resolution_inputs'] if x['event_id']==event_id]
    if len(payments)!=1 or len(inputs)!=1 or payments[0]['resolution'] is None:
        raise ValueError('actual original V19 head request absent')
    native=payments[0]['native'];ref=payments[0]['resolution'];context=plan['resolution_context']
    request=owner._request(h['scope'],plan['inventory'],native,facts['funding']['facts_sha256'],
        facts['entry_identity']['identity_sha256'],inputs[0]['budget'])
    if p.digest(request)!=inputs[0]['request_sha256'] or p.digest(request)!=ref['input_sha256']:
        raise ValueError('actual original V19 selected request differs')
    if p.digest(context)!=ref['context_sha256'] or ref['result_sha256']!=actual_backfill['head']['resolution_sha256']:
        raise ValueError('actual original V19 context/result differs')
    return dict(request=request,context=context,compact=ref,native=native)


def _prepare_actual_v19_input_backfill_rows(actual_plan, basis, typed_plan_row, event_id):
    """Normalize exactly the genuine first-plan event of one V19 native input."""
    from trading.allocation_replay_basis_v1 import derive_event_replay_package
    p=_codec();package=derive_event_replay_package(actual_plan,event_id,_context=basis)
    manifest,record=package['manifest'],package['event_record'];validated=basis.plan;h=validated['header']
    old_key=p.digest(validated);event_key=p.digest(record);scope=p.digest(h['scope'])
    cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
    if type(typed_plan_row) is not tuple or len(typed_plan_row)!=2*len(cols):
        raise ValueError('actual typed original input plan required')
    oldrow=dict(zip(cols,typed_plan_row[1::2]))
    if (oldrow['plan_sha256']!=old_key or manifest['source_plan_version']!=3
            or manifest['source_plan_sha256']!=old_key or manifest['legacy_original_plan_sha256']!=old_key
            or record['event_id']!=event_id):
        raise ValueError('actual original input first-plan adapter differs')
    plan_row=(old_key,3,old_key,oldrow['semantic_sha256'],scope,h['entry_id'],h['position_id'],
        h['physical_revision'],h['base_carrier_revision'],h['physical_set_sha256'],oldrow['claim_sha256'],
        h['initial_bookings_sha256'],h['initial_events_sha256'],manifest['header_root'],manifest['basis_root'],
        manifest['funding_root'],manifest['native_index_root'],manifest['legacy_prefix_root'],
        manifest['source_facts_root'],manifest['publication_root'],None,p.canonical(manifest,262144))
    event_row=(event_key,scope,h['entry_id'],h['position_id'],event_id,record['native_index'],record['basis_root'],
        record['native_root'],record['payment_root'],record['request_root'],record['resolution_root'],
        record['legacy_root'],record['context_root'],record['source_funding_root'],record['native_index_root'],p.canonical(record,262144))
    membership=(old_key,scope,h['entry_id'],h['position_id'],event_id,event_key,record['native_index'],record['native_root'])
    backfill=(scope,h['position_id'],event_id,h['entry_id'],old_key,old_key,event_key)
    return dict(plan_row=plan_row,event_row=event_row,membership_row=membership,
        input_backfill_row=backfill,package=package,actual=dict(plan=actual_plan,basis=basis),
        actual_original_plan_row=typed_plan_row,authority=False,original_ack=False,financial_authority=False)


def _prepare_actual_v19_backfill_rows(actual_backfill, original_snapshot, event_id):
    """Adapt exactly one validated actual immutable V19 head, never retag it."""
    from trading.allocation_replay_basis_v1 import derive_event_replay_package
    p=_codec();oldplan=actual_backfill['plan'];basis=actual_backfill['basis'];head=actual_backfill['head']
    package=derive_event_replay_package(oldplan,event_id,_context=basis)
    manifest,record=package['manifest'],package['event_record'];h=oldplan['header']
    old_key=p.digest(oldplan);event_key=p.digest(record);scope=p.digest(h['scope'])
    if (manifest['source_plan_version']!=3 or manifest['source_plan_sha256']!=old_key
            or manifest['legacy_original_plan_sha256']!=old_key or manifest['replay_policy_root'] is not None
            or record['event_id']!=event_id or package['selected_result'] is None
            or p.digest(package['selected_result'])!=head['resolution_sha256']):
        raise ValueError('actual selected V19 source/head backfill differs')
    old_cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
    oldrow=dict(zip(old_cols,original_snapshot['plan'][0][1::2]))
    if oldrow['plan_sha256']!=old_key:
        raise ValueError('actual original V19 plan identity changed')
    plan_row=(old_key,3,old_key,oldrow['semantic_sha256'],scope,h['entry_id'],h['position_id'],
        h['physical_revision'],h['base_carrier_revision'],h['physical_set_sha256'],oldrow['claim_sha256'],
        h['initial_bookings_sha256'],h['initial_events_sha256'],manifest['header_root'],manifest['basis_root'],
        manifest['funding_root'],manifest['native_index_root'],manifest['legacy_prefix_root'],
        manifest['source_facts_root'],manifest['publication_root'],None,p.canonical(manifest,262144))
    event_row=(event_key,scope,h['entry_id'],h['position_id'],event_id,record['native_index'],record['basis_root'],
        record['native_root'],record['payment_root'],record['request_root'],record['resolution_root'],
        record['legacy_root'],record['context_root'],record['source_funding_root'],record['native_index_root'],
        p.canonical(record,262144))
    membership=(old_key,scope,h['entry_id'],h['position_id'],event_id,event_key,record['native_index'],record['native_root'])
    backfill=(scope,h['position_id'],event_id,head['revision'],h['entry_id'],old_key,
        head['resolution_sha256'],old_key,event_key)
    return dict(plan_row=plan_row,event_row=event_row,membership_row=membership,
        backfill_row=backfill,package=package,authority=False,original_ack=False,financial_authority=False)


def _prepare_source20_revision_rows(prepared, *, validated_actual_head, input_version,
        actual_claim_sha256, force_replay_revision=False):
    """Pure row materialization; caller must prove both actual inputs and head."""
    from fractions import Fraction
    from trading.funding_allocation_v3_r1 import rational
    p = _codec(); p.hash_text(actual_claim_sha256)
    if (type(prepared) is not dict or input_version not in (3, 20) or type(input_version) is not int
            or type(force_replay_revision) is not bool):
        raise ValueError('validated original input version required')
    subject = prepared['input_row'][:3]
    plan_key, event_key = prepared['source_plan_sha256'], prepared['event_record_sha256']
    legacy = prepared['legacy']; head = validated_actual_head
    if head is not None and (type(head) is not dict or set(head) !=
            {'version','revision','resolution_sha256','semantic_sha256'}
            or type(head['version']) is not int or head['version'] not in (3,20)
            or type(head['revision']) is not int or head['revision'] <= 0):
        raise ValueError('validated actual revision head required')
    if head is not None:
        p.hash_text(head['resolution_sha256']); p.hash_text(head['semantic_sha256'])
    if legacy is not None:
        suppression = (*subject,legacy['committed_record_id'],legacy['canonical_payload_sha256'],plan_key,
            subject[2] if input_version == 3 else None,subject[2] if input_version == 20 else None)
        return dict(suppression=suppression,revision=None,components=(),matched_head=head)
    result = prepared['replay']['result']
    if type(result) is not dict:
        raise ValueError('actual selected original result required')
    semantic = p.digest(_resolution_semantics(result)); result_sha = p.digest(result)
    if head is not None and head['semantic_sha256'] == semantic and not force_replay_revision:
        return dict(suppression=None,revision=None,components=(),matched_head=head)
    total = sum((rational(x['exact_cost']) for x in result['components'] if x['exact_cost'] is not None), Fraction(0))
    remainder = rational(result['unresolved']['exact_cost'])
    if total + remainder != rational(result['native_cash']['exact_signed_cost']):
        raise ValueError('original exact allocation does not conserve native funding')
    revision = 1 if head is None else head['revision'] + 1
    unresolved = result['unresolved']['exact_cost']
    row = (*subject,revision,
        head['revision'] if head is not None and head['version']==3 else None,
        head['revision'] if head is not None and head['version']==20 else None,
        None if head is None else head['resolution_sha256'],
        subject[2] if input_version==3 else None,subject[2] if input_version==20 else None,
        plan_key,event_key,actual_claim_sha256,result['status'],result_sha,semantic,
        unresolved['num'],unresolved['den'])
    components=[]
    for component in result['components']:
        cost=component['exact_cost']
        components.append((*subject,revision,component['consumer_id'],component['kind'],
            None if cost is None else cost['num'],None if cost is None else cost['den'],
            p.canonical(component,16384)))
    return dict(suppression=None,revision=row,components=tuple(components),matched_head=head)


_SOURCE20_INSERT_SPECS = {
    'futrend_allocation_prefix_rebindings_v1': (('admission_id','prefix_epoch','schema_cookie',
        'prefix_fingerprint_sha256'),('admission_id','prefix_epoch'),32768),
    'futrend_allocation_plans_v4': (('plan_sha256','source_plan_version','legacy_original_plan_sha256',
        'semantic_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','header_root','basis_root',
        'funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root',
        'replay_policy_root','manifest_body'),('plan_sha256',),266240),
    'futrend_replay_events_v1': (('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id',
        'native_index','basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
        'context_root','source_funding_root','native_index_root','event_body'),('event_record_sha256',),266240),
    'futrend_allocation_plan_events_v4': (('plan_sha256','scope_sha256','entry_id','position_id','native_event_id',
        'event_record_sha256','native_index','native_root'),('plan_sha256','native_event_id'),32768),
    'futrend_native_payment_inputs_v4': (('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256','first_plan_sha256',
        'legacy_event_record_id','input_state','scalar_basis','source_witness_state','admission_id'),
        ('scope_sha256','position_id','native_event_id'),32768),
    'futrend_native_legacy_suppressions_v4': (('scope_sha256','position_id','native_event_id','legacy_event_record_id',
        'legacy_payload_sha256','first_plan_sha256','legacy_input_event_id','new_input_event_id','admission_id'),
        ('scope_sha256','position_id','native_event_id'),32768),
    'futrend_allocation_revisions_v4': (('scope_sha256','position_id','native_event_id','revision',
        'previous_v19_revision','previous_v20_revision','previous_resolution_sha256','legacy_input_event_id',
        'new_input_event_id','plan_sha256','event_record_sha256','claim_sha256','resolution_status',
        'resolution_sha256','semantic_sha256','unresolved_num','unresolved_den','admission_id'),
        ('scope_sha256','position_id','native_event_id','revision'),32768),
    'futrend_allocation_components_v4': (('scope_sha256','position_id','native_event_id','revision','consumer_id',
        'consumer_kind','exact_cost_num','exact_cost_den','component_body'),
        ('scope_sha256','position_id','native_event_id','revision','consumer_id'),32768),
    'futrend_allocation_native_memberships_v4': (('plan_sha256','scope_sha256','entry_id','position_id',
        'native_event_id','native_index','native_root'),('plan_sha256','native_event_id'),32768),
    'futrend_allocation_selections_v4': (('scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','plan_sha256','legacy_plan_sha256',
        'previous_v19_revision','previous_v20_revision'),
        ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','selection_revision'),32768),
    'futrend_allocation_v19_input_backfills_v1': (('scope_sha256','position_id','native_event_id','entry_id',
        'old_plan_sha256','source_plan_sha256','event_record_sha256'),
        ('scope_sha256','position_id','native_event_id'),32768),
    'futrend_allocation_v19_backfills_v1': (('scope_sha256','position_id','native_event_id','revision','entry_id',
        'old_plan_sha256','result_sha256','source_plan_sha256','event_record_sha256'),
        ('scope_sha256','position_id','native_event_id','revision'),32768),
    'futrend_allocation_head_domains_v1': (('scope_sha256','position_id','native_event_id','head_version',
        'head_revision','v19_revision','v20_revision','input_version','v19_input_event_id','v20_input_event_id',
        'resolution_sha256','domain_sha256','domain_root','common_domain_root','event_domain_root'),
        ('scope_sha256','position_id','native_event_id','head_version','head_revision'),32768),
    'futrend_allocation_source_workplans_v4': (('plan_sha256','scope_sha256','entry_id','position_id',
        'physical_revision','base_carrier_revision','claim_sha256','carrier_sha256','bookings_sha256','events_sha256',
        'initial_headset_sha256','native_index_root','work_count','admission_id'),('admission_id',),32768),
    'futrend_allocation_source_workitems_v4': (('plan_sha256','scope_sha256','entry_id','position_id',
        'native_event_id','native_index','native_root','expected_head_version','expected_head_revision',
        'expected_result_sha256','reason_mask','work_ordinal','admission_id'),('admission_id','native_index'),32768),
    'futrend_allocation_source_completion_v4': (('plan_sha256','scope_sha256','entry_id','position_id',
        'physical_revision','base_carrier_revision','claim_sha256','carrier_sha256','bookings_sha256','events_sha256',
        'initial_headset_sha256','actual_headset_sha256','native_index_root','admission_id'),('admission_id',),32768),
    'futrend_allocation_source_delta_v4': (('plan_sha256','native_index','scope_sha256','position_id','native_event_id',
        'native_root','completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id'),
        ('admission_id','native_index'),32768),
    'futrend_allocation_source_aborts_v1': (('plan_sha256','scope_sha256','entry_id','position_id',
        'physical_revision','base_carrier_revision','selection_revision','old_claim_sha256','current_claim_sha256',
        'current_carrier_sha256','current_bookings_sha256','current_events_sha256','actual_headset_sha256',
        'prefix_epoch','schema_cookie','last_delta_index','prefix_fingerprint_version','prefix_fingerprint_sha256','admission_id'),('admission_id',),32768),
}


def _insert_actual_source20_admission_db(conn, selection, *, claim_sha256, carrier_sha256,
        bookings_sha256, events_sha256, initial_headset_sha256, prefix_epoch, schema_cookie, prefix_fingerprint_sha256,
        prefix_fingerprint_version=1, prefix_stage_operation_id=None):
    """Insert only for the actual selected slot in the reserved writer txn.

    Inputs are the original actor's validated fresh preimages, not authority
    conferred by their hashes. The integer identity is allocated by SQLite.
    """
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual source20 admission writer transaction required')
    if type(selection) is not tuple or len(selection)!=10:
        raise ValueError('actual complete source20 selection required')
    scope,entry,pid,physical,carrier,revision,plan,*_=selection
    values=(plan,scope,entry,pid,physical,carrier,revision,claim_sha256,carrier_sha256,
        bookings_sha256,events_sha256,initial_headset_sha256,prefix_epoch,schema_cookie,prefix_fingerprint_version,
        prefix_fingerprint_sha256,prefix_stage_operation_id)
    columns=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','claim_sha256','carrier_sha256','bookings_sha256','events_sha256',
        'initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    if (any(type(x) is not str or len(x)!=64 or any(c not in '0123456789abcdef' for c in x)
            for x in (plan,scope,claim_sha256,carrier_sha256,bookings_sha256,events_sha256,initial_headset_sha256,prefix_fingerprint_sha256))
            or type(prefix_epoch) is not int or prefix_epoch<=0 or type(schema_cookie) is not int or schema_cookie<0
            or type(prefix_fingerprint_version) is not int or prefix_fingerprint_version not in (1,2)
            or (prefix_fingerprint_version==1 and prefix_stage_operation_id is not None)
            or (prefix_fingerprint_version==2 and (type(prefix_stage_operation_id) is not int or prefix_stage_operation_id<=0))):
        raise ValueError('closed actual admission DATA required')
    cursor=conn.execute('INSERT INTO futrend_allocation_admissions_v1 ('+','.join(columns)+') VALUES ('+
        ','.join('?' for _ in columns)+')',values)
    admission_id=cursor.lastrowid
    if type(admission_id) is not int or admission_id<=0:raise ValueError('actual SQL admission identity required')
    actual=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_admissions_v1',columns=('admission_id',)+columns,
        predicate='admission_id=?',params=(admission_id,),ordering=('admission_id',),limit=1,row_cap=32768,
        budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES))
    if len(actual)!=1 or not _same_raw_snapshot(actual[0],_typed_sql_row((admission_id,)+values)):
        raise ValueError('actual SQL admission postimage differs')
    return admission_id


def _retain_source20_content_row_db(conn, row):
    """Retain identical Source content; its first Claim remains historical DATA.

    The actual admission and fresh State/Claim/Head CAS are separate. This
    helper must only run inside that original worker's reserved transaction.
    """
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual source20 writer transaction required')
    columns,keys,cap=_SOURCE20_INSERT_SPECS['futrend_allocation_plans_v4']
    if type(row) is not tuple or len(row)!=len(columns):raise ValueError('exact source content row required')
    actual=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_plans_v4',columns=columns,
        predicate='plan_sha256=?',params=(row[0],),ordering=keys,limit=1,row_cap=cap,
        budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES))
    if not actual:
        _insert_source20_exact_row_db(conn,'futrend_allocation_plans_v4',row)
        return row
    previous=actual[0][1::2];claim_index=columns.index('claim_sha256')
    if (type(previous[claim_index]) is not str or len(previous[claim_index])!=64
            or any(c not in '0123456789abcdef' for c in previous[claim_index])
            or not _same_raw_snapshot(tuple(previous[:claim_index])+tuple(previous[claim_index+1:]),
                row[:claim_index]+row[claim_index+1:])):
        raise ValueError('actual immutable source content differs')
    return tuple(previous)


def _insert_source20_exact_row_db(conn, table, row):
    """Insert prevalidated fixed-schema DATA or compare exact actual replay.

    Private to the final original-worker transaction: caller owns State
    reservation, genuine source admission, complete fresh preimage CAS and
    rollback. This helper itself grants no source, financial or ACK authority.
    """
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual source20 writer transaction required')
    if type(table) is not str or table not in _SOURCE20_INSERT_SPECS:
        raise ValueError('closed source20 table required')
    columns,keys,cap=_SOURCE20_INSERT_SPECS[table]
    extras={'futrend_allocation_native_memberships_v4':('native_index_version',),
        'futrend_allocation_plan_events_v4':('native_index_version',),'futrend_replay_events_v1':('native_index_version',),
        'futrend_allocation_source_workitems_v4':('native_index_version','native_batch_index'),
        'futrend_allocation_source_aborts_v1':('native_index_version',)}
    if type(row) is tuple and table in extras and len(row)==len(columns)+len(extras[table]):columns+=extras[table]
    if type(row) is not tuple or len(row)!=len(columns):
        raise ValueError('exact prepared source20 row required')
    mapping=dict(zip(columns,row));params=tuple(mapping[key] for key in keys)
    where=' AND '.join('"'+key+'"=?' for key in keys)
    def actual():
        return _bounded_raw_snapshot_rows(conn,table=table,columns=columns,predicate=where,
            params=params,ordering=keys,limit=1,row_cap=cap,
            budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES))
    before=actual()
    if before:
        if not _same_raw_snapshot(before[0],_typed_sql_row(row)):
            raise ValueError('actual immutable source20 row conflicts')
        return False
    fields=','.join('"'+key+'"' for key in columns);marks=','.join('?' for _ in columns)
    conn.execute('INSERT INTO "'+table+'" ('+fields+') VALUES ('+marks+')',row)
    after=actual()
    if len(after)!=1 or not _same_raw_snapshot(after[0],_typed_sql_row(row)):
        raise ValueError('actual source20 insert postimage differs')
    return True


def _assert_source20_postimage(before, after, *, selection_row, input_row, suppression_row,
        revision_row, component_rows, progress_row, backfill_rows, input_backfill_rows, workplan_data, head_domain_row, retained_source_row, native_membership_row):
    """Exact actual insert/readback postimage; no resolver or source I/O."""
    if (not _same_raw_snapshot(before['shared'],after['shared'])
            or before['prefix_epoch']!=after['prefix_epoch'] or before['schema_cookie']!=after['schema_cookie']):
        raise ValueError('actual original claim, prefixes or prefix epoch changed during writer')
    old_before=before['original_head'];old_after=after['original_head']
    for key in ('claim','inputs','suppressions','revisions','components','orphan_components'):
        if not _same_raw_snapshot(old_before[key],old_after[key]):
            raise ValueError('actual original V19 head or components changed')
    if backfill_rows is None:
        for key in ('plan','backfill','original_metadata','normalized_plan','normalized_event'):
            if not _same_raw_snapshot(old_before[key],old_after[key]):
                raise ValueError('actual original V19 head lineage changed')
    else:
        if (old_before['backfill'] or len(old_before['plan'])!=1 or old_after['plan']
                or len(old_after['original_metadata'])!=1
                or not _same_raw_snapshot(old_before['plan'][0][:-2],old_after['original_metadata'][0])
                or not _same_raw_snapshot(old_after['backfill'],(_typed_sql_row(backfill_rows['backfill_row']),))
                or not _same_raw_snapshot(old_after['normalized_plan'],(_typed_sql_row(backfill_rows['plan_row']),))
                or not _same_raw_snapshot(old_after['normalized_event'],(_typed_sql_row(backfill_rows['event_row']),))):
            raise ValueError('actual original V19 backfill postimage differs')
    input_keys=('input_backfill','input_original_metadata','input_normalized_plan','input_normalized_event')
    if input_backfill_rows is None:
        if any(not _same_raw_snapshot(old_before[key],old_after[key]) for key in input_keys):
            raise ValueError('actual original V19 input lineage changed')
    else:
        norm=input_backfill_rows['plan_row']
        original_meta=(norm[0],norm[3],norm[4],norm[5],norm[6],norm[7],norm[8],norm[9],norm[10],norm[11],norm[12])
        if (old_before['input_backfill']
                or not _same_raw_snapshot(old_after['input_backfill'],(_typed_sql_row(input_backfill_rows['input_backfill_row']),))
                or not _same_raw_snapshot(old_after['input_original_metadata'],(_typed_sql_row(original_meta),))
                or not _same_raw_snapshot(old_after['input_normalized_plan'],(_typed_sql_row(norm),))
                or not _same_raw_snapshot(old_after['input_normalized_event'],(_typed_sql_row(input_backfill_rows['event_row']),))):
            raise ValueError('actual original V19 input backfill postimage differs')
    old_inventory=before['inventory'];new_inventory=after['inventory']
    if (old_inventory is None)!=(new_inventory is None):
        raise ValueError('actual source20 inventory capture mode changed')
    if old_inventory is not None:
        def event_key(typed):return typed[5]
        def updated(old, inserted):
            if inserted is None:return old
            item=_typed_sql_row(inserted);key=event_key(item)
            return tuple(sorted([row for row in old if event_key(row)!=key]+[item],key=event_key))
        if not _same_raw_snapshot(old_inventory['inputs3'],new_inventory['inputs3']) or not _same_raw_snapshot(
                old_inventory['suppressions3'],new_inventory['suppressions3']) or not _same_raw_snapshot(
                old_inventory['heads3'],new_inventory['heads3']):
            raise ValueError('actual original V19 inventory changed')
        if not _same_raw_snapshot(updated(old_inventory['inputs20'],input_row),new_inventory['inputs20']):
            raise ValueError('actual source20 input inventory postimage differs')
        if not _same_raw_snapshot(updated(old_inventory['suppressions20'],suppression_row),new_inventory['suppressions20']):
            raise ValueError('actual source20 suppression inventory postimage differs')
        head_row=None if revision_row is None else revision_row[:7]+revision_row[9:]
        if not _same_raw_snapshot(updated(old_inventory['heads20'],head_row),new_inventory['heads20']):
            raise ValueError('actual source20 head inventory postimage differs')
        old_adapter=None if backfill_rows is None else backfill_rows['backfill_row']
        input_adapter=None if input_backfill_rows is None else input_backfill_rows['input_backfill_row']
        if not _same_raw_snapshot(updated(old_inventory['head_backfills'],old_adapter),new_inventory['head_backfills']):
            raise ValueError('actual original head adapter inventory postimage differs')
        if not _same_raw_snapshot(updated(old_inventory['input_backfills'],input_adapter),new_inventory['input_backfills']):
            raise ValueError('actual original input adapter inventory postimage differs')
        if not _same_raw_snapshot(updated(old_inventory['head_domains'],head_domain_row),new_inventory['head_domains']):
            raise ValueError('actual original head-domain inventory postimage differs')
        # The captured FK-off closure may lose an unused former head admission
        # or gain exactly this actual new admission, never an unrelated row.
        ids={row[-1] for name in ('inputs20','suppressions20','heads20') for row in new_inventory[name]}
        old_adm={row[1]:row for row in old_inventory['admissions']}
        old_sel={row[1]:sel for row,sel in zip(old_inventory['admissions'],old_inventory['admission_selections'])}
        new_adm={row[1]:row for row in new_inventory['admissions']}
        new_sel={row[1]:sel for row,sel in zip(new_inventory['admissions'],new_inventory['admission_selections'])}
        current_id=progress_row[-1]
        if (set(new_adm)!=ids or set(new_sel)!=ids or len(new_adm)!=len(new_inventory['admissions'])
                or len(new_sel)!=len(new_inventory['admission_selections'])):
            raise ValueError('actual source20 admission inventory closure differs')
        for aid in ids:
            if aid==current_id:
                if (not _same_raw_snapshot((new_adm[aid],),after['replay_head']['admission'])
                        or not after['replay_head']['selections']
                        or not _same_raw_snapshot(new_sel[aid],after['replay_head']['selections'][0])):
                    raise ValueError('actual current admission inventory differs')
            elif aid not in old_adm or not _same_raw_snapshot(new_adm[aid],old_adm[aid]) or not _same_raw_snapshot(new_sel[aid],old_sel[aid]):
                raise ValueError('actual historical admission unexpectedly changed')
        old_plans={row[1]:row for row in old_inventory['admission_plans']}
        new_plans={row[1]:row for row in new_inventory['admission_plans']}
        needed_plans={row[3] for row in new_inventory['admissions']}
        if set(new_plans)!=needed_plans or len(new_plans)!=len(new_inventory['admission_plans']):
            raise ValueError('actual Source plan inventory closure differs')
        current_source=_typed_sql_row(tuple(retained_source_row[i] for i in (0,1,4,5,6,7,8)))
        for key,row in new_plans.items():
            expected=current_source if key==retained_source_row[0] else old_plans.get(key)
            if expected is None or not _same_raw_snapshot(row,expected):
                raise ValueError('actual historical Source plan unexpectedly changed')
    if head_domain_row is None:
        if not _same_raw_snapshot(before['event_domain'],after['event_domain']):
            raise ValueError('actual source20 event domain unexpectedly changed')
    elif not _same_raw_snapshot(after['event_domain'],(_typed_sql_row(head_domain_row),)):
        raise ValueError('actual source20 head domain postimage differs')
    a=before['replay_head'];b=after['replay_head']
    if not _same_raw_snapshot(a['original_selections'],b['original_selections']):
        raise ValueError('actual original selection changed during source20 writer')
    if workplan_data is not None:
        if (selection_row is None or not _same_raw_snapshot(b['workplan'],(_typed_sql_row(workplan_data['workplan']),))
                or b['workstats']!=(len(workplan_data['workitems']),1 if len(workplan_data['workitems'])>1 else 0,0)):
            raise ValueError('actual source20 initial workplan postimage differs')
    else:
        if (not _same_raw_snapshot(a['workplan'],b['workplan']) or len(a['workstats'])!=3 or len(b['workstats'])!=3
                or a['workstats'][1]!=1 or b['workstats'][0]!=a['workstats'][0]
                or b['workstats'][1] not in (0,1) or b['workstats'][2]!=0):
            raise ValueError('actual source20 resumed workplan postimage differs')
    def expected_single(old, inserted):
        return old if inserted is None else (_typed_sql_row(inserted),)
    if selection_row is None:
        if not _same_raw_snapshot(a['selections'],b['selections']):
            raise ValueError('actual source20 selection unexpectedly changed')
    else:
        expected=(_typed_sql_row(selection_row),)+a['selections'][:1]
        if not _same_raw_snapshot(expected,b['selections']):
            raise ValueError('actual source20 selection postimage differs')
    if progress_row is None or type(progress_row[-1]) is not int or progress_row[-1]<=0:
        raise ValueError('actual source20 postimage admission required')
    aid=progress_row[-1]
    if (len(b['admission'])!=1 or b['admission'][0][1]!=aid
            or len(b['workplan'])!=1 or b['workplan'][0][-1]!=aid):
        raise ValueError('actual selection/work/SQL admission postimage differs')
    if selection_row is None and not _same_raw_snapshot(a['admission'],b['admission']):
        raise ValueError('actual selected admission unexpectedly changed')
    if revision_row is None:
        if not _same_raw_snapshot(a['head_admission'],b['head_admission']) or not _same_raw_snapshot(a['head_selection'],b['head_selection']):
            raise ValueError('actual historical head admission unexpectedly changed')
    elif (not _same_raw_snapshot(b['head_admission'],b['admission'])
            or not b['selections'] or not _same_raw_snapshot(b['head_selection'],(b['selections'][0],))):
        raise ValueError('actual new head is not bound to current admission')
    if not _same_raw_snapshot(expected_single(a['inputs'],input_row),b['inputs']):
        raise ValueError('actual source20 input postimage differs')
    if not _same_raw_snapshot(expected_single(a['suppressions'],suppression_row),b['suppressions']):
        raise ValueError('actual source20 suppression postimage differs')
    if suppression_row is None:
        if not _same_raw_snapshot(a['suppression_membership'],b['suppression_membership']):
            raise ValueError('actual historical suppression membership unexpectedly changed')
    elif not _same_raw_snapshot(b['suppression_membership'],(_typed_sql_row(native_membership_row),)):
        raise ValueError('actual new suppression Source/native membership differs')
    if revision_row is None:
        if not _same_raw_snapshot(a['revisions'],b['revisions']) or not _same_raw_snapshot(a['components'],b['components']):
            raise ValueError('actual source20 head unexpectedly changed')
    else:
        expected=(_typed_sql_row(revision_row),)+a['revisions'][:1]
        if not _same_raw_snapshot(expected,b['revisions']):
            raise ValueError('actual source20 revision postimage differs')
        ordered=tuple(_typed_sql_row(row) for row in sorted(component_rows,key=lambda row:row[4]))
        if not _same_raw_snapshot(ordered,b['components']):
            raise ValueError('actual source20 complete component postimage differs')
    if b['orphan_components']:
        raise ValueError('actual source20 orphan components exist')
    if revision_row is None:
        if not _same_raw_snapshot(a['head_delta'],b['head_delta']):
            raise ValueError('actual historical source20 head delta changed')
    elif not _same_raw_snapshot(b['head_delta'],(_typed_sql_row(progress_row),)):
        raise ValueError('actual new source20 head is not bound to its atomic delta')
    if progress_row is not None:
        previous=() if selection_row is not None else a['delta_rows']
        index=progress_row[1]
        if any(row[3]==index for row in previous):raise ValueError('source20 delta already processed')
        expected=tuple(sorted((*previous,_typed_sql_row(progress_row)),key=lambda row:row[3]))
        if not _same_raw_snapshot(expected,b['delta_rows']):
            raise ValueError('actual source20 delta postimage differs')
    for key,rows in a['plans'].items():
        if key not in b['plans'] or not _same_raw_snapshot(rows,b['plans'][key]):
            # A different head can legitimately retire an old plan from this
            # one-head projection. Immutable old rows are never modified.
            if selection_row is None and revision_row is None:
                raise ValueError('actual retained source plan disappeared')
    return True


def _capture_one_replay_allocation_head_raw(conn, *, scope_sha256, entry_id,
        position_id, event_id, physical_revision, base_carrier_revision, include_selection=True, subject_only=False, _budget_max=MAX_SQL_PAYLOAD_BYTES):
    """Actual scoped SQL20 page and negative rows, never a source grant.

    Called in the SAME original transaction as the claim and prefix raw capture.
    Preparation and genuine selected-event replay must occur outside the lock.
    """
    import sqlite3
    p = _codec()
    p.hash_text(scope_sha256)
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or type(entry_id) is not str or not 1 <= len(entry_id.encode('utf8')) <= 64
            or type(position_id) is not str or not 1 <= len(position_id) <= 20
            or type(subject_only) is not bool
            or (event_id is not None if subject_only else type(event_id) is not str or not 1 <= len(event_id) <= 20)
            or type(physical_revision) is not int or physical_revision <= 0
            or type(base_carrier_revision) is not int or base_carrier_revision < physical_revision
            or type(include_selection) is not bool):
        raise ValueError('actual scoped one-event replay snapshot required')
    if type(_budget_max) is not int or not 0<=_budget_max<=MAX_SQL_PAYLOAD_BYTES:
        raise ValueError('actual bounded replay-head budget required')
    budget = dict(bytes=0, maximum=_budget_max)
    def read(table, columns, where, params, order, limit, cap, head=False):
        return _bounded_raw_snapshot_rows(conn, table=table, columns=columns,
            predicate=where, params=params, ordering=order, limit=limit,
            row_cap=cap, budget=budget, head_only=head)
    slot = (scope_sha256, entry_id, position_id, physical_revision, base_carrier_revision)
    identity = (scope_sha256, position_id, event_id)
    slot_where = ('scope_sha256=? AND entry_id=? AND position_id=? AND '
                  'physical_revision=? AND base_carrier_revision=?')
    event_where = 'scope_sha256=? AND position_id=? AND native_event_id=?'
    original_selections=selections=()
    if include_selection:
        original_selections = read('futrend_allocation_selections_v3',
            ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
             'selection_revision','plan_sha256','legacy_plan_sha256','previous_plan_sha256'),
            slot_where, slot, ('-selection_revision',), 2, 32768, True)
        selections = read('futrend_allocation_selections_v4',
            ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
             'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision'),
            slot_where, slot, ('-selection_revision',), 2, 32768, True)
    inputs = read('futrend_native_payment_inputs_v4',
        ('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
         'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256',
         'first_plan_sha256','legacy_event_record_id','input_state','scalar_basis','source_witness_state','admission_id'),
        event_where, identity, ('native_event_id',), 1, 32768)
    suppressions = read('futrend_native_legacy_suppressions_v4',
        ('scope_sha256','position_id','native_event_id','legacy_event_record_id',
         'legacy_payload_sha256','first_plan_sha256','legacy_input_event_id','new_input_event_id','admission_id'),
        event_where, identity, ('native_event_id',), 1, 32768)
    revisions = read('futrend_allocation_revisions_v4',
        ('scope_sha256','position_id','native_event_id','revision','previous_v19_revision',
         'previous_v20_revision','previous_resolution_sha256','legacy_input_event_id','new_input_event_id',
         'plan_sha256','event_record_sha256','claim_sha256','resolution_status','resolution_sha256',
         'semantic_sha256','unresolved_num','unresolved_den','admission_id'),
        event_where, identity, ('-revision',), 2, 32768, True)
    component_cols = ('scope_sha256','position_id','native_event_id','revision','consumer_id',
                      'consumer_kind','exact_cost_num','exact_cost_den','component_body')
    orphans = read('futrend_allocation_components_v4', component_cols, event_where +
        ' AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r WHERE '
        'r.scope_sha256=futrend_allocation_components_v4.scope_sha256 AND '
        'r.position_id=futrend_allocation_components_v4.position_id AND '
        'r.native_event_id=futrend_allocation_components_v4.native_event_id AND '
        'r.revision=futrend_allocation_components_v4.revision)',
        identity, ('revision','consumer_id'), 1, 32768, True)
    if orphans:
        raise ValueError('actual replay component without revision exists')
    components = ()
    if revisions:
        revision = revisions[0][7]
        if type(revision) is not int or revision <= 0:
            raise ValueError('actual replay head revision corrupt')
        components = read('futrend_allocation_components_v4', component_cols,
            event_where + ' AND revision=?', (*identity, revision), ('consumer_id',), 129, 32768)
    plan_cols = ('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','header_root','basis_root',
        'funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root',
        'replay_policy_root','manifest_body')
    event_cols = ('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
        'context_root','source_funding_root','native_index_root','event_body')
    original_selected_plan = ()
    if original_selections and not selections:
        old_key = p.hash_text(original_selections[0][13])
        old_cols = ('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id',
            'physical_revision','base_carrier_revision','physical_set_sha256','claim_sha256',
            'bookings_sha256','events_sha256','plan_json')
        original_selected_plan = read('futrend_allocation_plans_v3', old_cols, 'plan_sha256=?',
            (old_key,), ('plan_sha256',), 1, 8392704)
        if len(original_selected_plan) != 1:
            raise ValueError('actual original selection plan is absent')
    plan_keys = set(); record_keys = set(); progress = (); delta_rows = (); progress_meta = (); completion = (); workplan = (); workitems = (); workstats = (); admission = (); abort = (); native_batch=None
    if selections:
        selected_key = p.hash_text(selections[0][13]); plan_keys.add(selected_key)
        admissioncols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
            'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
            'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
        admission=read('futrend_allocation_admissions_v1',admissioncols,slot_where+' AND selection_revision=?',
            (*slot,selections[0][11]),('admission_id',),1,32768)
        if len(admission)!=1 or type(admission[0][1]) is not int or admission[0][1]<=0:
            raise ValueError('actual selected source20 admission absent')
        aid=admission[0][1];native_batch=_read_native_batch_db(conn,aid)
        abortcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
            'base_carrier_revision','selection_revision','old_claim_sha256','current_claim_sha256',
            'current_carrier_sha256','current_bookings_sha256','current_events_sha256',
            'actual_headset_sha256','prefix_epoch','schema_cookie','last_delta_index','prefix_fingerprint_version','prefix_fingerprint_sha256','admission_id')
        abort=read('futrend_allocation_source_aborts_v1',abortcols,'admission_id=?',(aid,),
            ('admission_id',),1,32768)
        workplan=read('futrend_allocation_source_workplans_v4',
            ('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
             'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','native_index_root','work_count','admission_id'),
            'admission_id=?',(aid,),('plan_sha256',),1,32768)
        itemcols=('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root',
             'expected_head_version','expected_head_revision','expected_result_sha256','reason_mask','work_ordinal','admission_id')
        last_rows=conn.execute('SELECT native_index FROM futrend_allocation_source_delta_v4 '
            'WHERE admission_id=? ORDER BY native_index DESC LIMIT 1',(aid,)).fetchall()
        if len(last_rows)>1 or (last_rows and (type(last_rows[0][0]) is not int or not 0<=last_rows[0][0]<=(499 if native_batch is None else native_batch['sequence'][2]-1))):
            raise ValueError('actual indexed source20 last delta differs')
        last_index=-1 if not last_rows else last_rows[0][0]
        predicate='admission_id=? AND native_index>?';params=(aid,last_index)
        if native_batch is not None:
            predicate+=' AND native_batch_index=?';params+=(native_batch['batch'][1],)
        workitems=read('futrend_allocation_source_workitems_v4',itemcols,predicate,params,('native_index',),1,32768,True)
        if len(workplan)!=1:raise ValueError('actual selected source20 workplan absent')
        actual_count=workplan[0][-3] if native_batch is None else native_batch['batch'][4]
        if type(actual_count) is not int or not 0<=actual_count<=500:
            raise ValueError('actual bounded source20 admitted work count differs')
        workstats=(actual_count,1 if workitems else 0,0)
        completion = read('futrend_allocation_source_completion_v4',
            ('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
             'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','actual_headset_sha256','native_index_root','admission_id'),
            'admission_id=?', (aid,), ('plan_sha256',), 1, 32768)
        delta_cols=('plan_sha256','native_index','scope_sha256','position_id','native_event_id',
            'native_root','completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id')
        delta_rows=read('futrend_allocation_source_delta_v4',delta_cols,'admission_id=? AND native_event_id=?',
            (aid,event_id),('native_index',),1,32768)
        progress=delta_rows
        progress_meta=(last_index+1,0,None,None)
        if progress:p.hash_text(progress[0][11])
    if suppressions:
        # Suppression may originate in another real admission/source than the
        # first input or current head, even for the same native event.
        plan_keys.add(p.hash_text(suppressions[0][11]))
    suppression_membership=()
    if suppressions:
        suppression_plan=p.hash_text(suppressions[0][11])
        suppression_membership=read('futrend_allocation_native_memberships_v4',
            ('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root'),
            'plan_sha256=? AND native_event_id=?',(suppression_plan,event_id),('plan_sha256','native_event_id'),1,32768)
        if len(suppression_membership)!=1:raise ValueError('actual suppression Source membership absent')
    input_membership=()
    if inputs:
        input_plan=p.hash_text(inputs[0][19]);plan_keys.add(input_plan)
        input_membership=read('futrend_allocation_native_memberships_v4',
            ('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root'),
            'plan_sha256=? AND native_event_id=?',(input_plan,event_id),('plan_sha256','native_event_id'),1,32768)
        if len(input_membership)!=1:raise ValueError('actual first replay input membership is absent')
        p.hash_text(input_membership[0][13])
    head_delta=()
    if revisions:
        head_plan=p.hash_text(revisions[0][19]);plan_keys.add(head_plan)
        record_keys.add(p.hash_text(revisions[0][21]))
        head_delta=read('futrend_allocation_source_delta_v4',
            ('plan_sha256','native_index','scope_sha256','position_id','native_event_id','native_root',
             'completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id'),
            'admission_id=? AND native_event_id=?',(revisions[0][-1],event_id),('plan_sha256','native_index'),1,32768)
        if len(head_delta)!=1:raise ValueError('actual retained source20 head has no atomic delta')
    plans = {key: read('futrend_allocation_plans_v4', plan_cols, 'plan_sha256=?', (key,),
        ('plan_sha256',), 1, 266240) for key in sorted(plan_keys)}
    records = {key: read('futrend_replay_events_v1', event_cols, 'event_record_sha256=?', (key,),
        ('event_record_sha256',), 1, 266240) for key in sorted(record_keys)}
    if any(len(rows) != 1 for rows in (*plans.values(), *records.values())):
        raise ValueError('actual replay selected plan or head record absent')
    def actual_admission_lineage(aid):
        if type(aid) is not int or aid<=0:raise ValueError('actual historical admission identity malformed')
        headcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
            'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
            'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
        actual=read('futrend_allocation_admissions_v1',headcols,'admission_id=?',(aid,),('admission_id',),1,32768)
        if len(actual)!=1:raise ValueError('actual historical admission missing')
        subject=dict(zip(headcols,actual[0][1::2]))
        selectcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
            'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
        selected=read('futrend_allocation_selections_v4',selectcols,
            slot_where+' AND selection_revision=?',tuple(subject[k] for k in ('scope_sha256','entry_id','position_id',
                'physical_revision','base_carrier_revision','selection_revision')),('selection_revision',),1,32768)
        if len(selected)!=1:raise ValueError('actual historical admission selection missing')
        return actual,selected
    head_admission,head_selection=actual_admission_lineage(revisions[0][-1]) if revisions else ((),())
    input_admission,input_selection=actual_admission_lineage(inputs[0][-1]) if inputs else ((),())
    suppression_admission,suppression_selection=actual_admission_lineage(suppressions[0][-1]) if suppressions else ((),())
    return dict(head_admission=head_admission,head_selection=head_selection,input_admission=input_admission,
        input_selection=input_selection,suppression_admission=suppression_admission,suppression_selection=suppression_selection,admission=admission, abort=abort, original_selections=original_selections, original_selected_plan=original_selected_plan,
        selections=selections, inputs=inputs, suppressions=suppressions, revisions=revisions,
        components=components, orphan_components=orphans, plans=plans, records=records,
        input_membership=input_membership,suppression_membership=suppression_membership,head_delta=head_delta, progress=progress,delta_rows=delta_rows,completion=completion,
        workplan=workplan,workitems=workitems,workstats=workstats,native_batch=native_batch,
        progress_meta=progress_meta, transferred_bytes=budget['bytes'])


def _capture_source20_inventory_raw(conn, *, scope_sha256, position_id, _budget=None, native_event_id=None):
    """Actual bounded input/latest-head/provenance inventory in one SQL snapshot.

    No original plans, solver, source validation or Authority is fabricated here.
    Every old V19 head/input lacking a durable adapter remains explicit work.
    """
    import sqlite3
    p=_codec();p.hash_text(scope_sha256)
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(position_id) is not str
            or not 1<=len(position_id)<=20):
        raise ValueError('actual scoped source20 inventory snapshot required')
    budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES) if _budget is None else _budget
    if (type(budget) is not dict or set(budget)!={'bytes','maximum'} or type(budget['bytes']) is not int
            or type(budget['maximum']) is not int or not 0<=budget['bytes']<=budget['maximum']<=MAX_SQL_PAYLOAD_BYTES):
        raise ValueError('actual bounded shared SQL inventory budget required')
    initial_bytes=budget['bytes'];identity=(scope_sha256,position_id)
    if native_event_id is not None:
        if type(native_event_id) is not str or not 1<=len(native_event_id)<=20:raise ValueError('actual scoped native EventID required')
        identity+=(native_event_id,)
    def read(table,columns,where,order,limit=500,head_only=False):
        return _bounded_raw_snapshot_rows(conn,table=table,columns=columns,predicate=where,params=identity,
            ordering=order,limit=limit,row_cap=32768,budget=budget,head_only=head_only)
    subject='scope_sha256=? AND position_id=?'+(' AND native_event_id=?' if native_event_id is not None else '')
    inputcols=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms','settlement_economic_day',
        'signed_cost_num','signed_cost_den','native_payment_sha256','first_plan_sha256','legacy_event_record_id',
        'input_state','scalar_basis','source_witness_state')
    oldrev=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256','plan_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den')
    newrev=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision','previous_v20_revision',
        'previous_resolution_sha256','plan_sha256','event_record_sha256','claim_sha256','resolution_status',
        'resolution_sha256','semantic_sha256','unresolved_num','unresolved_den')
    inp3=read('futrend_native_payment_inputs_v3',inputcols,subject,('native_event_id',))
    inp20=read('futrend_native_payment_inputs_v4',inputcols+('admission_id',),subject,('native_event_id',))
    suppresscols=('scope_sha256','position_id','native_event_id','legacy_event_record_id','legacy_payload_sha256','first_plan_sha256')
    suppress20cols=suppresscols+('legacy_input_event_id','new_input_event_id','admission_id')
    suppress3=read('futrend_native_legacy_suppressions_v3',suppresscols,subject,('native_event_id',))
    suppress20=read('futrend_native_legacy_suppressions_v4',suppress20cols,subject,('native_event_id',))
    def latest(table,columns):
        where=(subject+' AND NOT EXISTS (SELECT 1 FROM '+table+' newer WHERE newer.scope_sha256='+table+
            '.scope_sha256 AND newer.position_id='+table+'.position_id AND newer.native_event_id='+table+
            '.native_event_id AND newer.revision>'+table+'.revision)')
        return read(table,columns,where,('native_event_id',))
    heads3=latest('futrend_allocation_revisions_v3',oldrev)
    heads20=latest('futrend_allocation_revisions_v4',newrev+('admission_id',))
    backcols=('scope_sha256','position_id','native_event_id','revision','entry_id','old_plan_sha256',
        'result_sha256','source_plan_sha256','event_record_sha256')
    inputbackcols=('scope_sha256','position_id','native_event_id','entry_id','old_plan_sha256',
        'source_plan_sha256','event_record_sha256')
    backfill_where=(subject+' AND EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r WHERE '
        'r.scope_sha256=futrend_allocation_v19_backfills_v1.scope_sha256 AND '
        'r.position_id=futrend_allocation_v19_backfills_v1.position_id AND '
        'r.native_event_id=futrend_allocation_v19_backfills_v1.native_event_id AND '
        'r.revision=futrend_allocation_v19_backfills_v1.revision AND NOT EXISTS '
        '(SELECT 1 FROM futrend_allocation_revisions_v3 newer WHERE newer.scope_sha256=r.scope_sha256 '
        'AND newer.position_id=r.position_id AND newer.native_event_id=r.native_event_id AND newer.revision>r.revision))')
    backfills=read('futrend_allocation_v19_backfills_v1',backcols,backfill_where,('native_event_id','-revision'))
    input_backfills=read('futrend_allocation_v19_input_backfills_v1',inputbackcols,subject,('native_event_id',))
    domaincols=('scope_sha256','position_id','native_event_id','head_version','head_revision','v19_revision',
        'v20_revision','input_version','v19_input_event_id','v20_input_event_id',
        'resolution_sha256','domain_sha256','domain_root','common_domain_root','event_domain_root')
    domain_where=(subject+' AND ((head_version=20 AND EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r '
        'WHERE r.scope_sha256=futrend_allocation_head_domains_v1.scope_sha256 AND r.position_id=futrend_allocation_head_domains_v1.position_id '
        'AND r.native_event_id=futrend_allocation_head_domains_v1.native_event_id AND r.revision=futrend_allocation_head_domains_v1.head_revision '
        'AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 n WHERE n.scope_sha256=r.scope_sha256 '
        'AND n.position_id=r.position_id AND n.native_event_id=r.native_event_id AND n.revision>r.revision))) '
        'OR (head_version=3 AND EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r '
        'WHERE r.scope_sha256=futrend_allocation_head_domains_v1.scope_sha256 AND r.position_id=futrend_allocation_head_domains_v1.position_id '
        'AND r.native_event_id=futrend_allocation_head_domains_v1.native_event_id AND r.revision=futrend_allocation_head_domains_v1.head_revision '
        'AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 n WHERE n.scope_sha256=r.scope_sha256 '
        'AND n.position_id=r.position_id AND n.native_event_id=r.native_event_id AND n.revision>r.revision)) '
        'AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 n WHERE n.scope_sha256=futrend_allocation_head_domains_v1.scope_sha256 '
        'AND n.position_id=futrend_allocation_head_domains_v1.position_id AND n.native_event_id=futrend_allocation_head_domains_v1.native_event_id)))')
    domains=read('futrend_allocation_head_domains_v1',domaincols,domain_where,('native_event_id',))
    for component,revision in (('futrend_allocation_components_v3','futrend_allocation_revisions_v3'),
                               ('futrend_allocation_components_v4','futrend_allocation_revisions_v4')):
        cols=('scope_sha256','position_id','native_event_id','revision','consumer_id')
        where=(subject+' AND NOT EXISTS (SELECT 1 FROM '+revision+' r WHERE r.scope_sha256='+component+
            '.scope_sha256 AND r.position_id='+component+'.position_id AND r.native_event_id='+component+
            '.native_event_id AND r.revision='+component+'.revision)')
        if read(component,cols,where,('native_event_id','revision','consumer_id'),1,True):
            raise ValueError('actual scoped component without a revision exists')
    # Prove every referenced V20 admission against its actual immutable SQL
    # selection even if the database was previously used with FK checks off.
    ids=set()
    for row in (*inp20,*suppress20,*heads20):
        aid=row[-1]
        if type(aid) is not int or aid<=0:raise ValueError('actual historical admission ID malformed')
        ids.add(aid)
    admissioncols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    selectioncols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    admissions=[];admission_selections=[];ordered=tuple(sorted(ids))
    for offset in range(0,len(ordered),128):
        page=ordered[offset:offset+128];marks=','.join('?' for _ in page)
        page_rows=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_admissions_v1',columns=admissioncols,
            predicate='admission_id IN ('+marks+')',params=page,ordering=('admission_id',),limit=len(page),
            row_cap=32768,budget=budget)
        if len(page_rows)!=len(page):raise ValueError('actual historical admission missing')
        slotcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','selection_revision')
        subjects=[]
        for row in page_rows:
            adm=dict(zip(admissioncols,row[1::2]));aid=adm['admission_id']
            if type(aid) is not int or aid not in page:raise ValueError('actual historical admission identity differs')
            subjects.append(tuple(adm[k] for k in slotcols))
        marks=','.join('(?,?,?,?,?,?)' for _ in subjects)
        selected=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_selections_v4',columns=selectioncols,
            predicate='('+','.join(slotcols)+') IN ('+marks+')',
            params=tuple(value for subject in subjects for value in subject),ordering=slotcols,limit=len(subjects),
            row_cap=32768,budget=budget)
        by_subject={tuple(row[1:12:2]):row for row in selected}
        if len(by_subject)!=len(subjects) or set(by_subject)!=set(subjects):
            raise ValueError('actual historical admission selection missing or ambiguous')
        for row,subject in zip(page_rows,subjects):
            admissions.append(row);admission_selections.append(by_subject[subject])
    plankeys=tuple(sorted({row[3] for row in admissions}))
    if any(type(key) is not str or len(key)!=64 for key in plankeys):
        raise ValueError('actual historical admission source key malformed')
    plancols=('plan_sha256','source_plan_version','scope_sha256','entry_id','position_id',
        'physical_revision','base_carrier_revision')
    admission_plans=[]
    for offset in range(0,len(plankeys),128):
        page=plankeys[offset:offset+128];marks=','.join('?' for _ in page)
        found=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_plans_v4',columns=plancols,
            predicate='plan_sha256 IN ('+marks+')',params=page,ordering=('plan_sha256',),limit=len(page),
            row_cap=32768,budget=budget)
        if len(found)!=len(page):raise ValueError('actual historical source plan missing')
        admission_plans.extend(found)
    return dict(inputs3=inp3,inputs20=inp20,suppressions3=suppress3,suppressions20=suppress20,
        heads3=heads3,heads20=heads20,head_backfills=backfills,input_backfills=input_backfills,
        head_domains=domains,admissions=tuple(admissions),admission_selections=tuple(admission_selections),
        admission_plans=tuple(admission_plans),
        transferred_bytes=budget['bytes']-initial_bytes)


def _prepare_source20_inventory_data(source_plan, raw_inventory):
    """Compare complete actual native input inventory without replay or grant.

    A retained head is only historical here. Original domain/Policy comparison,
    actual bound Node lookups and fresh writer CAS are separate requirements.
    """
    from datetime import datetime,timezone
    from trading.funding_allocation_v3_r1 import decimal_fraction,pack
    p,db=_codec(),_db();h=source_plan['header'];scope=p.digest(h['scope']);pid=h['position_id']
    from core.futrend_allocation_native_batches_v2 import _source_native_record_map,_source_legacy_record_map
    native_map=_source_native_record_map(source_plan,db.get_connection())
    legacy=_source_legacy_record_map(source_plan,db.get_connection())
    cols=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms','settlement_economic_day',
        'signed_cost_num','signed_cost_den','native_payment_sha256','first_plan_sha256','legacy_event_record_id',
        'input_state','scalar_basis','source_witness_state')
    def decode(columns,values):
        answer={}
        for raw in values:
            if type(raw) is not tuple or len(raw)!=len(columns)*2:
                raise ValueError('actual typed source20 inventory row required')
            row=dict(zip(columns,raw[1::2]));event=row['native_event_id']
            if event in answer:raise ValueError('duplicate actual native event inventory')
            answer[event]=row
        return answer
    old=decode(cols,raw_inventory['inputs3']);new=decode(cols+('admission_id',),raw_inventory['inputs20'])
    if set(old)&set(new):raise ValueError('actual V19/V20 native input versions overlap')
    if any(type(row['admission_id']) is not int or row['admission_id']<=0 for row in new.values()):
        raise ValueError('actual Source20 input admission identity required')
    all_inputs={**old,**new}
    if any(event not in native_map for event in all_inputs):raise ValueError('actual source lost a previously recorded native input')
    suppresscols=('scope_sha256','position_id','native_event_id','legacy_event_record_id','legacy_payload_sha256','first_plan_sha256')
    suppress20cols=suppresscols+('legacy_input_event_id','new_input_event_id','admission_id')
    sup3=decode(suppresscols,raw_inventory['suppressions3']);sup20=decode(suppress20cols,raw_inventory['suppressions20'])
    if set(sup3)&set(sup20) or not (set(sup3)|set(sup20))<=set(all_inputs):
        raise ValueError('actual legacy suppression is duplicated or lacks input')
    if any(type(row['admission_id']) is not int or row['admission_id']<=0 for row in sup20.values()):
        raise ValueError('actual Source20 suppression admission identity required')
    suppressions={**sup3,**sup20}
    for event,row in all_inputs.items():
        n=native_map[event];cost=pack(decimal_fraction(n['cost_usdt']))
        stamp=datetime.fromtimestamp(n['settle_time_ms']//1000,timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
        day=db.utc_to_local_date_str(stamp)
        expected=(scope,pid,event,h['entry_id'],n['settle_time_ms'],day,cost['num'],cost['den'],n['native_row_sha256'])
        if (not _same_raw_snapshot(_typed_sql_row(tuple(row[key] for key in cols[:9])),_typed_sql_row(expected))
                or row['scalar_basis']!='ccxt_decoded_normalized_no_wire_witness'
                or row['source_witness_state']!='absent' or row['input_state'] not in ('exact_unprojected','legacy_suppressed')):
            raise ValueError('actual native input scope/time/signed-F/hash differs')
        p.hash_text(row['first_plan_sha256']);booked=legacy.get(event);suppressed=suppressions.get(event)
        if booked is None:
            if suppressed is not None or row['input_state']!='exact_unprojected' or row['legacy_event_record_id'] is not None:
                raise ValueError('actual legacy suppression lacks current original cash event')
        else:
            if row['legacy_event_record_id'] is not None and (type(row['legacy_event_record_id']) is not int
                    or row['legacy_event_record_id']!=booked['committed_record_id']):
                raise ValueError('actual original input points at another cash event')
            if suppressed is not None and (suppressed['legacy_event_record_id']!=booked['committed_record_id']
                    or suppressed['legacy_payload_sha256']!=booked['canonical_payload_sha256']):
                raise ValueError('actual original suppression differs from cash event')
    oldcols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256','plan_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den')
    newcols=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision','previous_v20_revision',
        'previous_resolution_sha256','plan_sha256','event_record_sha256','claim_sha256','resolution_status',
        'resolution_sha256','semantic_sha256','unresolved_num','unresolved_den')
    heads3=decode(oldcols,raw_inventory['heads3']);heads20=decode(newcols+('admission_id',),raw_inventory['heads20'])
    if not (set(heads3)|set(heads20))<=set(all_inputs):raise ValueError('actual head lacks native input')
    if any(type(row['admission_id']) is not int or row['admission_id']<=0 for row in heads20.values()):
        raise ValueError('actual Source20 head admission identity required')
    heads={}
    for event in set(heads3)|set(heads20):
        a=heads3.get(event);b=heads20.get(event)
        if a is not None and b is not None and (type(a['revision']) is not int or type(b['revision']) is not int
                or b['revision']<=a['revision']):raise ValueError('actual original/replay revision generations conflict')
        chosen=b if b is not None else a
        if type(chosen['revision']) is not int or chosen['revision']<=0:
            raise ValueError('actual native head revision invalid')
        p.hash_text(chosen['plan_sha256']);p.hash_text(chosen['resolution_sha256']);p.hash_text(chosen['semantic_sha256'])
        heads[event]=dict(version=20 if b is not None else 3,row=chosen)
    # An integer ID alone is not historical admission evidence: compare the
    # actual SQL admission, Selection and Source plan subject for every V20 row.
    admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    selcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    plancols=('plan_sha256','source_plan_version','scope_sha256','entry_id','position_id',
        'physical_revision','base_carrier_revision')
    admrows=raw_inventory['admissions'];selrows=raw_inventory['admission_selections'];planrows=raw_inventory['admission_plans']
    if type(admrows) is not tuple or type(selrows) is not tuple or len(admrows)!=len(selrows) or type(planrows) is not tuple:
        raise ValueError('actual historical admission closure malformed')
    plans={}
    for raw in planrows:
        if type(raw) is not tuple or len(raw)!=2*len(plancols):raise ValueError('actual historical source row malformed')
        row=dict(zip(plancols,raw[1::2]));key=row['plan_sha256'];p.hash_text(key)
        if key in plans or row['source_plan_version']!=20:raise ValueError('actual historical source key conflicts')
        plans[key]=row
    admissions={}
    for ar,sr in zip(admrows,selrows):
        if type(ar) is not tuple or len(ar)!=2*len(admcols) or type(sr) is not tuple or len(sr)!=2*len(selcols):
            raise ValueError('actual historical admission or selection malformed')
        adm=dict(zip(admcols,ar[1::2]));selection=dict(zip(selcols,sr[1::2]));aid=adm['admission_id']
        if type(aid) is not int or aid<=0 or aid in admissions:raise ValueError('actual historical admission duplicate')
        for field in ('plan_sha256','scope_sha256','claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256'):
            p.hash_text(adm[field])
        plan=plans.get(adm['plan_sha256'])
        common=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision')
        if (plan is None or not _same_raw_snapshot(tuple(adm[k] for k in common),tuple(plan[k] for k in common))
                or not _same_raw_snapshot(tuple(adm[k] for k in common),tuple(selection[k] for k in common))
                or any(type(adm[k]) is not int or type(selection[k]) is not int
                    for k in ('physical_revision','base_carrier_revision','selection_revision'))
                or (adm['scope_sha256'],adm['entry_id'],adm['position_id'])!=(scope,h['entry_id'],pid)
                or selection['selection_revision']!=adm['selection_revision'] or selection['plan_sha256']!=adm['plan_sha256']
                or type(adm['prefix_epoch']) is not int or adm['prefix_epoch']<=0
                or type(adm['schema_cookie']) is not int or adm['schema_cookie']<0):
            raise ValueError('actual historical selection/admission/source subject differs')
        admissions[aid]=adm
    needed={row['admission_id'] for row in (*new.values(),*sup20.values(),*heads20.values())}
    if set(admissions)!=needed or set(plans)!={row['plan_sha256'] for row in admissions.values()}:
        raise ValueError('actual historical admission closure is incomplete')
    for row in (*new.values(),*sup20.values()):
        adm=admissions[row['admission_id']]
        if (row['scope_sha256'],row['position_id'],row['first_plan_sha256'])!=(adm['scope_sha256'],adm['position_id'],adm['plan_sha256']):
            raise ValueError('actual historical input admission differs')
    for row in heads20.values():
        adm=admissions[row['admission_id']]
        if (row['scope_sha256'],row['position_id'],row['plan_sha256'],row['claim_sha256'])!=(
                adm['scope_sha256'],adm['position_id'],adm['plan_sha256'],adm['claim_sha256']):
            raise ValueError('actual historical head admission differs')
    inputbackcols=('scope_sha256','position_id','native_event_id','entry_id','old_plan_sha256','source_plan_sha256','event_record_sha256')
    headbackcols=('scope_sha256','position_id','native_event_id','revision','entry_id','old_plan_sha256',
        'result_sha256','source_plan_sha256','event_record_sha256')
    inputbacks=decode(inputbackcols,raw_inventory['input_backfills']);headbacks=decode(headbackcols,raw_inventory['head_backfills'])
    domaincols=('scope_sha256','position_id','native_event_id','head_version','head_revision','v19_revision',
        'v20_revision','input_version','v19_input_event_id','v20_input_event_id',
        'resolution_sha256','domain_sha256','domain_root','common_domain_root','event_domain_root')
    domains=decode(domaincols,raw_inventory['head_domains'])
    if not set(domains)<=set(heads):raise ValueError('actual domain record lacks a current head')
    for event,domain in domains.items():
        current=heads[event]
        actual_input_version=3 if event in old else 20
        if (domain['head_version']!=current['version'] or domain['head_revision']!=current['row']['revision']
                or domain['resolution_sha256']!=current['row']['resolution_sha256']
                or domain['input_version']!=actual_input_version
                or domain['v19_input_event_id']!=(event if actual_input_version==3 else None)
                or domain['v20_input_event_id']!=(event if actual_input_version==20 else None)):
            raise ValueError('actual domain record references another original head/input')
        p.hash_text(domain['domain_sha256']);p.hash_text(domain['domain_root']);p.hash_text(domain['common_domain_root']);p.hash_text(domain['event_domain_root'])
    if not set(inputbacks)<=set(old) or not set(headbacks)<=set(heads3):
        raise ValueError('actual original adapter lacks its original input/head')
    for event,edge in inputbacks.items():
        row=old[event]
        if (edge['entry_id']!=row['entry_id'] or edge['old_plan_sha256']!=row['first_plan_sha256']
                or edge['source_plan_sha256']!=row['first_plan_sha256']):
            raise ValueError('actual original input adapter points at another source')
    for event,edge in headbacks.items():
        row=heads3[event]
        if (edge['revision']!=row['revision'] or edge['old_plan_sha256']!=row['plan_sha256']
                or edge['source_plan_sha256']!=row['plan_sha256'] or edge['result_sha256']!=row['resolution_sha256']):
            raise ValueError('actual original head adapter points at another revision')
    for event,row in all_inputs.items():
        if event not in heads and event not in legacy:
            raise ValueError('actual unbooked native input has no retained head')
    return dict(native=native_map,legacy=legacy,inputs=all_inputs,input_versions={key:(3 if key in old else 20) for key in all_inputs},
        heads=heads,original_heads=heads3,suppressions=suppressions,input_backfills=inputbacks,head_backfills=headbacks,
        head_domains=domains,
        source_authority=False,original_ack=False,financial_authority=False)


def _prepare_source20_head_domain_nodes(domain_package, head, *, scope_sha256, position_id, event_id, input_version):
    """Stage genuine thin record plus separately shared Common/Event nodes."""
    from trading.allocation_replay_basis_v1 import NodeWriter
    p=_codec();p.hash_text(scope_sha256)
    old_fields={'schema','kind','record','common_domain','event_domain','nodes','initial_comparison','authority_flags'}
    phase_fields={'schema','kind','record','event_domain','nodes','common_domain_root','source_plan_sha256',
        'common_nodes_included','authority_flags'}
    if type(domain_package) is not dict:raise ValueError('actual closed head-domain DATA package required')
    old=(type(domain_package.get('schema')) is int and domain_package['schema']==1
        and domain_package.get('kind')=='historical_r1_domain_derivation_package_v1' and set(domain_package)==old_fields)
    phase=(type(domain_package.get('schema')) is int and domain_package['schema']==2
        and domain_package.get('kind')=='original_phase_r1_head_domain_package_v2' and set(domain_package)==phase_fields
        and domain_package.get('common_nodes_included') is False)
    if (not (old or phase) or type(domain_package['record']) is not dict or type(domain_package['nodes']) is not dict
            or type(head) is not dict or set(head)!={'version','revision','resolution_sha256','semantic_sha256'}
            or type(head['version']) is not int or head['version'] not in (3,20)
            or type(head['revision']) is not int or head['revision']<=0
            or type(input_version) is not int or input_version not in (3,20)):
        raise ValueError('one actual closed original head-domain DATA package required')
    from trading.funding_allocation_v3_r1 import authority_flags
    flags=domain_package['authority_flags'];record=domain_package['record'];record_flags=record.get('authority_flags')
    if (type(flags) is not dict or set(flags)!=set(authority_flags()) or any(x is not False for x in flags.values())
            or type(record_flags) is not dict or set(record_flags)!=set(authority_flags())
            or any(x is not False for x in record_flags.values())):
        raise ValueError('historical domain DATA cannot acquire authority')
    original=record.get('original_head');actual_input=record.get('actual_original_input')
    if (type(original) is not dict or type(actual_input) is not dict
            or p.canonical({key:original.get(key) for key in ('version','revision','resolution_sha256','semantic_sha256')})!=p.canonical(head)
            or (actual_input.get('scope_sha256'),actual_input.get('position_id'),actual_input.get('native_event_id')) !=
                (scope_sha256,position_id,event_id)):
        raise ValueError('actual historical domain head/input subject differs')
    common=p.hash_text(record['common_domain_sha256']);event=p.hash_text(record['event_domain_sha256'])
    p.hash_text(head['resolution_sha256']);p.hash_text(head['semantic_sha256'])
    if (event not in domain_package['nodes'] or old and common not in domain_package['nodes']
            or phase and (domain_package['common_domain_root']!=common
                or type(domain_package['source_plan_sha256']) is not str)):
        raise ValueError('actual shared domain DAG roots absent or mismatched')
    if phase:p.hash_text(domain_package['source_plan_sha256'])
    writer=NodeWriter();root=writer.encode(record)
    if type(root) is not dict or set(root)!={'ref'}:raise ValueError('actual thin domain object root required')
    nodes=dict(domain_package['nodes'])
    for key,body in writer.nodes.items():
        if key in nodes and p.canonical(nodes[key])!=p.canonical(body):
            raise ValueError('actual shared node content collision')
        nodes.setdefault(key,body)
    row=(scope_sha256,position_id,event_id,head['version'],head['revision'],
        head['revision'] if head['version']==3 else None,head['revision'] if head['version']==20 else None,
        input_version,event_id if input_version==3 else None,event_id if input_version==20 else None,
        head['resolution_sha256'],p.digest(record),root['ref'],common,event)
    return dict(row=row,nodes=nodes,domain=record,
        common_domain=domain_package['common_domain'] if old else None,event_domain=domain_package['event_domain'],
        source_authority=False,original_ack=False,financial_authority=False)


def _read_actual_source20_head_domain_data(conn, actual_domain, *, reader=None):
    """Read actual thin Head/Common/Event roots; never create authority."""
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    p=_codec()
    if type(actual_domain) is not dict:raise ValueError('actual typed head domain row required')
    if reader is None:reader=NodeReader(_ActualReplayNodeLookup(conn))
    if type(reader) is not NodeReader or type(reader.lookup) is not _ActualReplayNodeLookup or reader.lookup.conn is not conn:
        raise ValueError('actual shared original SQL node reader required')
    for key in ('domain_sha256','domain_root','common_domain_root','event_domain_root'):
        p.hash_text(actual_domain[key])
    value=reader.value(dict(ref=actual_domain['domain_root']))
    if (type(value) is not dict or p.digest(value)!=actual_domain['domain_sha256']
            or value.get('common_domain_sha256')!=actual_domain['common_domain_root']
            or value.get('event_domain_sha256')!=actual_domain['event_domain_root']):
        raise ValueError('actual immutable head-domain DATA differs from SQL roots')
    # Both roots and their real sealed children are FK-protected. Touch actual
    # root bodies; common decoded values are shared/cached across this scan.
    reader.node(actual_domain['common_domain_root']);reader.node(actual_domain['event_domain_root'])
    return value


def _prepare_source20_head_domain_package(source_plan, package, prepared, outcome, head, old,
        raw, current_basis, *, conn, input_version):
    """Create one true head domain only when an actual head needs one."""
    from trading import futrend_cash_allocation_plan_v3 as owner
    from trading.allocation_replay_basis_v1 import NodeReader
    from trading.allocation_domain_equivalence_v1 import prepare_historical_domain_data
    p=_codec();event=prepared['input_row'][2];scope=prepared['input_row'][0];pid=prepared['input_row'][1]
    if prepared['legacy'] is not None:return None
    input_keys=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256')
    actual_input=dict(zip(input_keys,prepared['input_row'][:9]));revision=outcome['revision']
    if revision is not None:
        original_head=dict(version=20,revision=revision[3],resolution_sha256=revision[13],
            semantic_sha256=revision[14],resolution_status=revision[12],
            unresolved_exact_cost=dict(num=revision[15],den=revision[16]))
        record=package['event_record'];reader=NodeReader(package.get('new_nodes',package.get('nodes')))
        context=reader.value(dict(ref=record['context_root']))
        descriptor=reader.value(dict(ref=record['request_root']))
        compact=reader.value(dict(ref=record['resolution_root']))
        native=source_plan['source_facts']['funding']['payments'][record['native_index']]
        facts=source_plan['source_facts']
        request=owner._request(source_plan['header']['scope'],source_plan['inventory'],native,
            facts['funding']['facts_sha256'],facts['entry_identity']['identity_sha256'],descriptor['budget'])
    else:
        if head is None:raise ValueError('actual historical head required for domain backfill')
        if raw['event_domain']:
            return None
        if head['version']==3:
            cols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256','plan_sha256',
                'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den','resolution_json')
            rows=raw['original_head']['revisions']
        else:
            cols=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision','previous_v20_revision',
                'previous_resolution_sha256','legacy_input_event_id','new_input_event_id','plan_sha256','event_record_sha256',
                'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den')
            rows=raw['replay_head']['revisions']
        if not rows:raise ValueError('actual historical domain head absent')
        row=dict(zip(cols,rows[0][1::2]));actual=dict(version=head['version'],row=row)
        if row['revision']!=head['revision'] or row['resolution_sha256']!=head['resolution_sha256']:
            raise ValueError('actual historical domain head differs from original SQL')
        original_head=dict(version=actual['version'],revision=row['revision'],
            resolution_sha256=row['resolution_sha256'],semantic_sha256=row['semantic_sha256'],
            resolution_status=row['resolution_status'],unresolved_exact_cost=dict(num=row['unresolved_num'],den=row['unresolved_den']))
        if head['version']==3 and old is not None and not old['already_backfilled']:
            operands=_prepare_unbackfilled_v19_domain_operands(old,event)
        else:
            operands=_prepare_actual_historical_operand_data(raw,actual,conn=conn,event_id=event)
        request,context,compact=operands['request'],operands['context'],operands['compact']
    derived=prepare_historical_domain_data(current_basis,old_request=request,old_context=context,old_ref=compact,
        old_head=original_head,actual_input=actual_input)
    short_head={key:original_head[key] for key in ('version','revision','resolution_sha256','semantic_sha256')}
    return _prepare_source20_head_domain_nodes(derived,short_head,scope_sha256=scope,
        position_id=pid,event_id=event,input_version=input_version)


def _source20_actual_inventory_digest(raw_inventory):
    """Bounded streaming typed-row DATA digest, never a source/ACK grant."""
    from hashlib import sha256
    p=_codec();fields=('inputs3','inputs20','suppressions3','suppressions20',
        'heads3','heads20','head_backfills','input_backfills','head_domains','admissions','admission_selections','admission_plans')
    if type(raw_inventory) is not dict or set(raw_inventory)!=set(fields)|{'transferred_bytes'}:
        raise ValueError('closed actual source20 inventory DATA required')
    digest=sha256(b'futrend-source20-actual-inventory-v1\x00')
    for field in fields:
        rows=raw_inventory[field]
        if type(rows) is not tuple or len(rows)>(1500 if field in ('admissions','admission_selections','admission_plans') else 500):
            raise ValueError('bounded actual typed rows required')
        tag=field.encode('ascii');digest.update(len(tag).to_bytes(2,'big'));digest.update(tag)
        digest.update(len(rows).to_bytes(4,'big'))
        for row in rows:
            if type(row) is not tuple:raise ValueError('actual typed inventory row required')
            encoded=p.canonical(list(row),32768)
            digest.update(len(encoded).to_bytes(4,'big'));digest.update(encoded)
    return digest.hexdigest()


def _actual_source20_prefix_fingerprint_data(shared):
    """Hash exactly the validated actual SQL prefix and its original dependencies.

    This is DATA, not a claim or authority grant. Call only after the original
    raw-prefix, descriptor and plan validators succeed on the same snapshot.
    Shared original plan objects are hashed once, even when many descriptors
    refer to the same snapshot-local object.
    """
    from hashlib import sha256
    fields=('trades','events','descriptors','legacy_selection','legacy_plan',
        'legacy_replacement','legacy_replacement_plan')
    if type(shared) is not dict or any(key not in shared for key in fields):
        raise ValueError('actual closed Source20 prefix fields required')
    memo={}
    root=sha256(b'futrend-actual-sql-prefix-v1\x00')
    for name in fields:
        root.update(name.encode('ascii')+b'\x00');root.update(_actual_prefix_v1_node_digest_data(shared[name],memo=memo))
    return root.hexdigest()


def _actual_prefix_v1_node_digest_data(value, *, memo=None, depth=0):
    """Exact V1 typed-node digest; DATA only, with no authority implication."""
    from hashlib import sha256
    import math,struct
    if memo is None:memo={}
    if type(memo) is not dict or type(depth) is not int or depth>64:
        raise ValueError('actual Source20 prefix nesting malformed')
    kind=type(value);digest=sha256(b'futrend-actual-prefix-node-v1\x00')
    if value is None:digest.update(b'n')
    elif kind is bool:digest.update(b't' if value else b'f')
    elif kind is int:
        raw=str(value).encode('ascii');digest.update(b'i'+len(raw).to_bytes(8,'big')+raw)
    elif kind is float:
        if not math.isfinite(value):raise ValueError('actual Source20 prefix numeric value malformed')
        digest.update(b'r'+struct.pack('>d',value))
    elif kind is str or kind is bytes:
        raw=value.encode('utf8') if kind is str else value
        digest.update((b's' if kind is str else b'b')+len(raw).to_bytes(8,'big')+raw)
    elif kind is tuple or kind is list or kind is dict:
        identity=id(value)
        if identity in memo:return memo[identity]
        if kind is dict:
            if any(type(key) is not str for key in value):raise ValueError('actual prefix mapping key malformed')
            keys=sorted(value);digest.update(b'd'+len(keys).to_bytes(8,'big'))
            for key in keys:
                digest.update(_actual_prefix_v1_node_digest_data(key,memo=memo,depth=depth+1))
                digest.update(_actual_prefix_v1_node_digest_data(value[key],memo=memo,depth=depth+1))
        else:
            digest.update((b't' if kind is tuple else b'l')+len(value).to_bytes(8,'big'))
            for item in value:digest.update(_actual_prefix_v1_node_digest_data(item,memo=memo,depth=depth+1))
        memo[identity]=digest.digest();return memo[identity]
    else:raise ValueError('actual Source20 prefix value type malformed')
    return digest.digest()


class ActualLegacySequenceNodeHashData:
    """Streaming original V1 typed-row digest; DATA, with no authority grant."""
    def __init__(self,events_count,raw_v1_node_sha256):
        from hashlib import sha256
        if type(events_count) is not int or not 0<=events_count<=9223372036854775807:
            raise ValueError('complete original legacy event count required')
        _codec().hash_text(raw_v1_node_sha256)
        self.expected_count=events_count;self.expected_sha=raw_v1_node_sha256;self.count=0;self.previous=0;self.finished=False
        self.digest=sha256(b'futrend-actual-prefix-node-v1\x00');self.digest.update(b't'+events_count.to_bytes(8,'big'))
    def update(self,event):
        from trading.futrend_cash_event_schema import validate_event_record
        if self.finished:raise ValueError('completed original legacy digest cannot grow')
        validate_event_record(event)
        columns=('committed_record_id','scope_sha256','venue','position_id','event_id','entry_id','symbol','position_type',
            'settle_time_ms','signed_cost_decimal','native_payment_sha256','canonical_payload_sha256','policy_id','disposition',
            'allocation_consumer_id','trade_id','batch_sha256','source_facts_sha256','activity_facts_sha256','observation_lower_ms','observation_upper_ms')
        if event['committed_record_id']<=self.previous or self.count>=self.expected_count:
            raise ValueError('original legacy typed-node ordering/count differs')
        row=_typed_sql_row(tuple(event[key] for key in columns))
        self.digest.update(_actual_prefix_v1_node_digest_data(row));self.count+=1;self.previous=event['committed_record_id']
    def finish(self):
        if self.finished or self.count!=self.expected_count or self.digest.hexdigest()!=self.expected_sha:
            raise ValueError('actual complete original V1 typed-node hash differs')
        self.finished=True;return self.digest.hexdigest()


def validate_actual_legacy_sequence_node_sha_data(events_root,events_count,raw_v1_node_sha256,lookup):
    """Independent actual sealed-root adapter for the same streaming validator."""
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup,_ActualReplayNodeLookup
    from trading.allocation_replay_basis_v1 import iter_prefix_sequence_handles_data,NodeReader
    _codec().hash_text(events_root)
    if type(lookup) is _ActualReplayNodeLookup:lookup=_ActualPrefixSequenceNodeLookup(lookup.conn)
    if type(lookup) is not _ActualPrefixSequenceNodeLookup:raise ValueError('actual sealed legacy lookup owner required')
    state=ActualLegacySequenceNodeHashData(events_count,raw_v1_node_sha256)
    for handle in iter_prefix_sequence_handles_data(events_root,events_count,lookup):state.update(NodeReader(lookup).value(handle))
    return state.finish()


def _actual_prefix_v1_mapping_digest_data(fields, hashed_fields):
    """Compose the identical V1 dictionary node from actual page digests."""
    from hashlib import sha256
    if (type(fields) is not dict or type(hashed_fields) is not dict or set(fields)&set(hashed_fields)
            or any(type(key) is not str for key in (*fields,*hashed_fields))
            or any(type(value) is not bytes or len(value)!=32 for value in hashed_fields.values())):
        raise ValueError('closed actual V1 prefix page node required')
    keys=sorted((*fields,*hashed_fields));node=sha256(b'futrend-actual-prefix-node-v1\x00')
    node.update(b'd'+len(keys).to_bytes(8,'big'))
    for key in keys:
        node.update(_actual_prefix_v1_node_digest_data(key))
        node.update(hashed_fields[key] if key in hashed_fields else _actual_prefix_v1_node_digest_data(fields[key]))
    return node.digest()


def _actual_source20_prefix_v1_from_pages_data(conn, *, operation, base_page, plan_rows, descriptor_rows):
    """Compose the identical V1 fingerprint from bounded real stage records."""
    from hashlib import sha256
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    p=_codec();base=base_page['raw'];aid=operation[0]
    def plan_digest(key):
        page=_read_actual_source20_prefix_plan_summary_db(conn,operation_id=aid,plan_sha256=p.hash_text(key))
        return bytes.fromhex(p.hash_text(page['summary']['raw_v1_node_sha256']))
    descriptors=sha256(b'futrend-actual-prefix-node-v1\x00');descriptors.update(b'd'+len(descriptor_rows).to_bytes(8,'big'))
    previous=None
    for row in descriptor_rows:
        if type(row) is not tuple or len(row)!=8 or row[1]!=aid:
            raise ValueError('actual V1 descriptor stage row differs')
        batch=p.hash_text(row[3]);key=p.hash_text(row[5])
        if previous is not None and batch<=previous:raise ValueError('actual V1 descriptor ordering differs')
        previous=batch;record=NodeReader(_ActualPrefixSequenceNodeLookup(conn)).value(dict(ref=p.hash_text(row[7])))
        if record['batch_sha256']!=batch or record['plan_sha256']!=key:
            raise ValueError('actual V1 descriptor stage identity differs')
        selected=record['selection'];replacements=record['replacements']
        if len(selected)!=1 or len(replacements)>1:raise ValueError('actual V1 descriptor slot absent')
        # Original raw readers produced tuples inside lists. Preserve these
        # exact typed nodes rather than hashing JSON-normalized stage arrays.
        selected=[tuple(item) for item in selected];replacements=[tuple(item) for item in replacements]
        real=dict(plan_key=key,descriptor=record['descriptor_raw'],selection=selected,replacements=replacements)
        hashed=dict(plan=plan_digest(key))
        if replacements:
            hashed['selected']=plan_digest(selected[0][1]);hashed['replacement']=plan_digest(replacements[0][0])
        else:real['selected']=None;real['replacement']=None
        descriptors.update(_actual_prefix_v1_node_digest_data(batch))
        descriptors.update(_actual_prefix_v1_mapping_digest_data(real,hashed))
    old=base['legacy_selection'];replacement=base['legacy_replacement']
    nodes=dict(trades=_actual_prefix_v1_node_digest_data(base['trades']),
        events=bytes.fromhex(base['event_sequence']['raw_v1_node_sha256']),descriptors=descriptors.digest(),
        legacy_selection=_actual_prefix_v1_node_digest_data(old),
        legacy_plan=_actual_prefix_v1_node_digest_data(None) if not old else plan_digest(old[0][13]),
        legacy_replacement=_actual_prefix_v1_node_digest_data(replacement),
        legacy_replacement_plan=_actual_prefix_v1_node_digest_data(None) if not replacement else plan_digest(replacement[0][3]))
    root=sha256(b'futrend-actual-sql-prefix-v1\x00')
    for key in ('trades','events','descriptors','legacy_selection','legacy_plan','legacy_replacement','legacy_replacement_plan'):
        root.update(key.encode('ascii')+b'\x00');root.update(nodes[key])
    return root.hexdigest()


def _read_actual_source20_prefix_plan_page_data(conn, *, subject, plan_sha256, expected_epoch, expected_schema_cookie):
    """Read and validate one actual original plan, with no long read lock.

    One page is bounded by the existing original plan reader; validation runs
    after its transaction ends. The returned DATA does not grant admission.
    A controller must bind all pages and its final CAS to the actual epoch.
    """
    import sqlite3
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    db,p=_db(),_codec();p.hash_text(plan_sha256)
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or type(subject) is not tuple or len(subject)!=6
            or any(type(subject[i]) is not str for i in (0,1,2,5))
            or any(type(subject[i]) is not int for i in (3,4))
            or type(expected_epoch) is not int or expected_epoch<=0
            or type(expected_schema_cookie) is not int or expected_schema_cookie<0
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated Source20 prefix plan page required')
    scope,entry,pid,physical,carrier,venue=subject;started=False
    try:
        conn.execute('BEGIN');started=True
        if (_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 prefix plan page preimage changed')
        budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES)
        raw=db._read_futrend_cash_batch_plan_raw_db(conn,plan_sha256,budget=budget)
        if (_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 prefix plan page changed')
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix plan page')
        raise
    plan=db._validate_futrend_cash_batch_plan_raw_db(plan_sha256,raw)
    if plan is None:raise ValueError('actual original prefix plan is absent')
    return dict(plan_sha256=plan_sha256,raw=raw,plan=plan,transferred_bytes=budget['bytes'],
        source_authority=False,financial_authority=False,original_ack=False)


class _ActualPrefixDescriptorKeys:
    """Actual sorted distinct inventory with bounded fresh keyset reads."""
    def __init__(self,conn,subject,epoch,cookie,count):
        self.conn=conn;self.subject=subject;self.epoch=epoch;self.cookie=cookie;self.count=count
    def __len__(self):return self.count
    def __iter__(self):
        from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
        db=_db();after='';seen=0;s=self.subject
        while True:
            begun=False
            try:
                self.conn.execute('BEGIN');begun=True
                if (_read_actual_prefix_epoch_db(self.conn,s[1],s[0],s[5],s[2])!=self.epoch
                        or self.conn.execute('PRAGMA main.schema_version').fetchone()[0]!=self.cookie):
                    raise ValueError('actual descriptor keyset epoch changed')
                rows=self.conn.execute('SELECT DISTINCT batch_sha256 FROM futrend_position_cash_events_v1 WHERE '
                    '((scope_sha256=? AND venue=? AND position_id=?) OR entry_id=?) AND batch_sha256>? '
                    'ORDER BY batch_sha256 LIMIT 128',(s[0],s[5],s[2],s[1],after)).fetchmany(128)
                self.conn.commit();begun=False
            except BaseException as error:
                if begun:db._rollback_transaction_preserving(self.conn,error,'actual original descriptor inventory page')
                raise
            for row in rows:
                key=_codec().hash_text(row[0])
                if key<=after:raise ValueError('actual descriptor inventory ordering differs')
                seen+=1
                if seen>self.count:raise ValueError('actual descriptor inventory expanded')
                after=key;yield key
            if len(rows)<128:break
        if seen!=self.count:raise ValueError('actual descriptor inventory shortened')


def _read_actual_source20_prefix_base_page_data(conn, source, *, plan, guards, source20_owners, symbol, expected_epoch, expected_schema_cookie):
    """Read the genuine bounded base rows, excluding original plan bodies."""
    import sqlite3
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    db,p=_db(),_codec()
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or type(source) is not dict
            or type(symbol) is not str or type(expected_epoch) is not int or expected_epoch<=0
            or type(expected_schema_cookie) is not int or expected_schema_cookie<0
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated Source20 base page required')
    h=source['header'];scope=p.digest(h['scope']);source_sha=p.digest(source)
    subject=(scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],h['scope']['venue'])
    if h['schema']!=20 or h['symbol']!=symbol:
        raise ValueError('actual Source20 base page subject differs')
    started=False
    try:
        conn.execute('BEGIN');started=True
        if (_read_actual_prefix_epoch_db(conn,subject[1],scope,subject[5],subject[2])!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 base page preimage changed')
        raw=_capture_allocation_raw_snapshot(conn,source,symbol=symbol,candidate_plan_key=source_sha,
            scope_sha256=scope,_defer_prefix_bodies=True,_actual_prefix_base=dict(events=()))
        if (_read_actual_prefix_epoch_db(conn,subject[1],scope,subject[5],subject[2])!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 base page changed')
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix base page')
        raise
    from hashlib import sha256
    from trading.futrend_cash_event_schema import validate_event_record
    from trading.allocation_replay_basis_v1 import NodeWriter
    columns=('committed_record_id','scope_sha256','venue','position_id','event_id','entry_id','symbol',
        'position_type','settle_time_ms','signed_cost_decimal','native_payment_sha256','canonical_payload_sha256',
        'policy_id','disposition','allocation_consumer_id','trade_id','batch_sha256','source_facts_sha256',
        'activity_facts_sha256','observation_lower_ms','observation_upper_ms')
    # COUNT is SQL metadata; complete row transfer stays at 128 per transaction.
    try:
        conn.execute('BEGIN');started=True
        if (_read_actual_prefix_epoch_db(conn,subject[1],scope,subject[5],subject[2])!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 event count preimage changed')
        event_count=conn.execute('SELECT COUNT(*) FROM futrend_position_cash_events_v1 WHERE '
            '(scope_sha256=? AND venue=? AND position_id=?) OR entry_id=?',
            (scope,subject[5],subject[2],subject[1])).fetchone()[0]
        if type(event_count) is not int or event_count<0:raise ValueError('actual event inventory count malformed')
        if conn.execute('SELECT 1 FROM futrend_position_cash_events_v1 WHERE '
                '((scope_sha256=? AND venue=? AND position_id=?) OR entry_id=?) AND '
                "(typeof(committed_record_id)!='integer' OR committed_record_id<=0) LIMIT 1",
                (scope,subject[5],subject[2],subject[1])).fetchone() is not None:
            raise ValueError('actual original prefix event key malformed')
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix event count')
        raise
    canonical_sha=sha256();canonical_sha.update(b'[')
    typed_sha=sha256(b'futrend-actual-prefix-node-v1\x00');typed_sha.update(b't'+event_count.to_bytes(8,'big'))
    observed=0
    def actual_event_handles():
        nonlocal observed
        cursor=0
        while True:
            begun=False
            try:
                conn.execute('BEGIN');begun=True
                if (_read_actual_prefix_epoch_db(conn,subject[1],scope,subject[5],subject[2])!=expected_epoch
                        or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
                    raise ValueError('actual Source20 event page preimage changed')
                page=_bounded_raw_snapshot_rows(conn,table='futrend_position_cash_events_v1',columns=columns,
                    predicate='((scope_sha256=? AND venue=? AND position_id=?) OR entry_id=?) AND committed_record_id>?',
                    params=(scope,subject[5],subject[2],subject[1],cursor),ordering=('committed_record_id',),
                    limit=128,row_cap=4096,budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES),head_only=True)
                conn.commit();begun=False
            except BaseException as error:
                if begun:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix event page')
                raise
            for row in page:
                if type(row[1]) is not int or row[1]<=cursor:
                    raise ValueError('actual original prefix event keyset differs')
                event=dict(zip(columns,row[1::2]));validate_event_record(event)
                if (event['scope_sha256']!=scope or event['venue']!=subject[5] or event['position_id']!=subject[2]
                        or event['entry_id']!=subject[1] or event['symbol']!=symbol or event['position_type']!='LONG'):
                    raise ValueError('actual original event prefix scope differs')
                encoded=p.canonical(event,4096)
                if observed:canonical_sha.update(b',')
                canonical_sha.update(encoded);typed_sha.update(_actual_prefix_v1_node_digest_data(row))
                observed+=1;cursor=row[1];p.hash_text(event['batch_sha256'])
                writer=NodeWriter();handle=writer.encode(event)
                _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
                yield handle['ref']
            if len(page)<128:break
    sequence=_stage_actual_source20_prefix_merkle_sequence_data(plan,actual_event_handles(),guards,source20_owners)
    canonical_sha.update(b']')
    if observed!=event_count or sequence['count']!=event_count:
        raise ValueError('actual complete event prefix count changed')
    raw['event_sequence']=dict(events_root=sequence['root'],events_count=event_count,
        events_sha256=canonical_sha.hexdigest(),raw_v1_node_sha256=typed_sha.hexdigest())
    _stage_actual_source20_prefix_event_index_data(plan,raw['event_sequence'],raw,subject,
        expected_epoch,expected_schema_cookie,guards,source20_owners)
    try:
        conn.execute('BEGIN');started=True
        if (_read_actual_prefix_epoch_db(conn,subject[1],scope,subject[5],subject[2])!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual original descriptor inventory epoch changed')
        descriptor_count=conn.execute('SELECT COUNT(DISTINCT batch_sha256) FROM futrend_position_cash_events_v1 WHERE '
            '(scope_sha256=? AND venue=? AND position_id=?) OR entry_id=?',
            (scope,subject[5],subject[2],subject[1])).fetchone()[0]
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual original descriptor inventory count')
        raise
    raw['descriptor_keys']=_ActualPrefixDescriptorKeys(conn,subject,expected_epoch,expected_schema_cookie,descriptor_count)
    return dict(subject=subject,source_sha256=source_sha,raw=raw,epoch=expected_epoch,schema_cookie=expected_schema_cookie,
        source_authority=False,financial_authority=False,original_ack=False)


def _freeze_actual_prefix_checks_data(value):
    """Private immutable copy for event checks; never a SQL/source grant."""
    from types import MappingProxyType
    kind=type(value)
    if kind is dict:
        if any(type(key) is not str for key in value):raise ValueError('actual prefix keys must be text')
        return MappingProxyType({key:_freeze_actual_prefix_checks_data(item) for key,item in value.items()})
    if kind is list or kind is tuple:return tuple(_freeze_actual_prefix_checks_data(item) for item in value)
    if kind in (type(None),bool,int,float,str,bytes):return value
    raise ValueError('actual closed prefix DATA atom required')


def _require_actual_prefix_producer_frame(expected):
    """Bind DATA staging to one actual original Worker-owned producer frame."""
    if type(expected) is not dict or any(type(key) is not str for key in expected):
        raise ValueError('closed actual prefix producer bindings required')
    owners=expected.get('source20_owners')
    if type(owners) is not tuple:raise ValueError('actual held prefix owner bindings required')
    frame=inspect.currentframe().f_back
    try:
        if frame is None or frame.f_back is None:raise ValueError('actual prefix producer frame required')
        frame=frame.f_back
        for item in owners:
            module_name,module,parent,name,fn,code,glob,defaults,kwdefaults,default_data,kwdefault_data,proof,attribute=item
            if (module_name=='core.futrend_allocation_sql_v3'
                    and name in ('retain_futrend_source20_event_db','_build_actual_source20_prefix_stream_data')
                    and frame.f_code is code and frame.f_globals is glob and vars(parent).get(name) is attribute
                    and attribute is fn and fn.__code__ is code and fn.__globals__ is glob):
                if any(frame.f_locals.get(key) is not value for key,value in expected.items()):
                    raise ValueError('actual prefix producer DATA identity differs')
                return True
        raise ValueError('actual original prefix producer frame required')
    finally:del frame


def _actual_prefix_worker_binding_data(plan, guards, source20_owners):
    """Use the genuine phase-held Worker code binding without per-page disk I/O."""
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from bot_utils.trade_state import TradeState
    _source20_owners_unchanged(source20_owners)
    found=[item for item in source20_owners if item[0]=='trading.futrend_cash_maintenance'
        and item[3]=='_advance_futrend_cash_entry']
    if len(found)!=1:raise ValueError('actual held prefix Worker binding required')
    item=found[0];fn,code,glob,proof=item[4],item[5],item[6],item[11]
    frame=inspect.currentframe().f_back
    try:
        while frame is not None and not (frame.f_code is code and frame.f_globals is glob):frame=frame.f_back
        if frame is None or fn.__code__ is not code or fn.__globals__ is not glob:
            raise ValueError('actual held original prefix Worker frame absent')
        local=frame.f_locals;host=local.get('host')
        if (type(getattr(host,'state',None)) is not TradeState or local.get('plan') is not plan
                or local.get('row') is not guards['expected_row'] or local.get('extra') is not guards['expected_claim_extra']
                or local.get('symbol')!=guards['symbol']):
            raise ValueError('actual held prefix Worker subject differs')
        _require_worker_context(host,guards['runtime_scope'])
        return fn,proof,host
    finally:del frame


def _start_actual_source20_prefix_stage_db(plan, source, base_page, guards, source20_owners):
    """Allocate a DATA-only prefix staging operation under genuine State/SQL CAS."""
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    from bot_utils.trade_state import TradeState
    _require_actual_prefix_producer_frame(dict(plan=plan,source=source,base_page=base_page,guards=guards,source20_owners=source20_owners))
    origin,binding,host=_worker_plan_origin(plan,guards);_worker_source20_evidence(plan,guards)
    _source20_owners_unchanged(source20_owners);p,db=_codec(),_db()
    if (type(base_page) is not dict or set(base_page)!={'subject','source_sha256','raw','epoch','schema_cookie',
            'source_authority','financial_authority','original_ack'}
            or base_page['source_authority'] is not False or base_page['financial_authority'] is not False
            or base_page['original_ack'] is not False or base_page['source_sha256']!=p.digest(source)):
        raise ValueError('actual original Source20 base page required')
    actual,prefixes=_validate_actual_prefix_base_data(base_page['raw'],source,**guards)
    source_header_canonical=p.canonical(source['header'],16384)
    frozen_carrier=_freeze_actual_prefix_checks_data(actual['carrier']);frozen_prefixes=_freeze_actual_prefix_checks_data(prefixes)
    subject=base_page['subject'];epoch=base_page['epoch'];cookie=base_page['schema_cookie']
    if (type(subject) is not tuple or len(subject)!=6 or type(epoch) is not int or epoch<=0
            or type(cookie) is not int or cookie<0 or actual['claim_sha256']!=guards['expected_claim_sha256']):
        raise ValueError('actual Source20 prefix stage subject differs')
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_proof.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual State flush required for prefix staging')
    bindings=_bind_actual_allocation_state_guard();reservation=bindings[2](host.state,guards['symbol'],expected_row=guards['expected_row']);primary=None
    conn=db.get_connection()
    if conn.in_transaction:raise ValueError('actual isolated prefix staging connection required')
    try:
        owner,row,revision=next(reservation);_assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
        _source20_owners_unchanged(source20_owners);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:raise ValueError('actual prefix staging FKs required')
            claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
                'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
            claimrows=db._select_futrend_owned_claim_rows_db(conn,symbol=guards['symbol'])
            claim=tuple(_typed_sql_row(tuple(item[key] for key in claimcols)) for item in claimrows)
            if (not _same_raw_snapshot(claim,base_page['raw']['claim'])
                    or _read_actual_prefix_epoch_db(conn,subject[1],subject[0],subject[5],subject[2])!=epoch
                    or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie):
                raise ValueError('actual prefix staging claim/epoch/schema changed; retry')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            values=(subject[0],subject[1],subject[2],subject[5],subject[3],subject[4],base_page['source_sha256'],
                guards['expected_claim_sha256'],revision,epoch,cookie)
            cursor=conn.execute('INSERT INTO futrend_allocation_prefix_stage_ops_v2 '
                '(scope_sha256,entry_id,position_id,venue,physical_revision,base_carrier_revision,source_sha256,claim_sha256,state_generation,prefix_epoch,schema_cookie) '
                'VALUES (?,?,?,?,?,?,?,?,?,?,?)',values)
            operation_id=cursor.lastrowid
            if type(operation_id) is not int or operation_id<=0:raise ValueError('actual prefix staging operation identity required')
            post=conn.execute('SELECT scope_sha256,entry_id,position_id,venue,physical_revision,base_carrier_revision,'
                'source_sha256,claim_sha256,state_generation,prefix_epoch,schema_cookie FROM futrend_allocation_prefix_stage_ops_v2 WHERE operation_id=?',
                (operation_id,)).fetchone()
            if post is None or not _same_raw_snapshot(tuple(post),values):raise ValueError('actual prefix staging postimage differs')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix stage operation')
            raise
    except BaseException as error:
        primary=error;raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise
    # Exact tuple plus recursively immutable private copies; SQL remains the
    # authority for every later page and final CAS.
    return (operation_id,subject,base_page['source_sha256'],epoch,cookie,revision,
        source_header_canonical,frozen_carrier,frozen_prefixes)


def _assert_actual_source20_prefix_stage_writer_db(conn, *, host, guards, operation, base_page, source20_owners):
    """One SQL-only actual staging owner/Claim/Epoch fence, never a grant."""
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    db=_db()
    if type(operation) is not tuple or len(operation)!=9:raise ValueError('closed actual prefix staging operation required')
    operation_id,subject,source_sha,epoch,cookie,state_generation,_,_,_=operation
    if not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:
        raise ValueError('actual prefix staging writer transaction and FKs required')
    claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    claims=db._select_futrend_owned_claim_rows_db(conn,symbol=guards['symbol'])
    claim=tuple(_typed_sql_row(tuple(item[k] for k in claimcols)) for item in claims)
    opcols=('operation_id','scope_sha256','entry_id','position_id','venue','physical_revision','base_carrier_revision',
        'source_sha256','claim_sha256','state_generation','prefix_epoch','schema_cookie')
    rows=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_stage_ops_v2',columns=opcols,
        predicate='operation_id=?',params=(operation_id,),ordering=('operation_id',),limit=1,
        row_cap=32768,budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES))
    expected=(operation_id,subject[0],subject[1],subject[2],subject[5],subject[3],subject[4],
        source_sha,guards['expected_claim_sha256'],state_generation,epoch,cookie)
    if (len(rows)!=1 or not _same_raw_snapshot(rows[0],_typed_sql_row(expected))
            or not _same_raw_snapshot(claim,base_page['raw']['claim'])
            or _read_actual_prefix_epoch_db(conn,subject[1],subject[0],subject[5],subject[2])!=epoch
            or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie):
        raise ValueError('actual prefix staging owner/claim/epoch changed')
    _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])


def _record_actual_source20_prefix_plan_db(plan, guards, operation, base_page, page, summary, event_ids, source20_owners):
    """Stage one actual uniquely validated original plan and its real SQL FK."""
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.allocation_replay_basis_v1 import NodeWriter,NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
    _require_actual_prefix_producer_frame(dict(plan=plan,guards=guards,operation=operation,base_page=base_page,
        page=page,summary=summary,event_ids=event_ids,source20_owners=source20_owners))
    origin,binding,host=_actual_prefix_worker_binding_data(plan,guards,source20_owners);p,db=_codec(),_db()
    _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
    if (type(operation) is not tuple or len(operation)!=9 or type(operation[0]) is not int or operation[0]<=0
            or type(base_page) is not dict or type(page) is not dict or type(summary) is not dict
            or summary.get('plan_sha256')!=page.get('plan_sha256')
            or summary.get('source_authority') is not False or summary.get('financial_authority') is not False
            or summary.get('original_ack') is not False):
        raise ValueError('actual original validated prefix plan summary required')
    p.hash_text(summary['raw_v1_node_sha256'])
    key=p.hash_text(page['plan_sha256']);writer=NodeWriter();root=writer.encode(summary)
    if type(root) is not dict or set(root)!={'ref'}:raise ValueError('actual prefix plan node root required')
    _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
    conn=db.get_connection();reader=NodeReader(_ActualReplayNodeLookup(conn))
    if p.canonical(reader.value(root))!=p.canonical(summary):raise ValueError('actual staged prefix plan summary differs')
    if conn.in_transaction:raise ValueError('actual isolated prefix plan staging connection required')
    started=False
    try:
        conn.execute('BEGIN IMMEDIATE');started=True
        _assert_actual_source20_prefix_stage_writer_db(conn,host=host,guards=guards,operation=operation,
            base_page=base_page,source20_owners=source20_owners)
        conn.execute('INSERT INTO futrend_allocation_prefix_stage_plans_v2 (operation_id,plan_sha256,summary_root) VALUES (?,?,?)',
            (operation[0],key,root['ref']))
        post=conn.execute('SELECT plan_sha256,summary_root FROM futrend_allocation_prefix_stage_plans_v2 '
            'WHERE operation_id=? AND plan_sha256=?',(operation[0],key)).fetchone()
        if post is None or tuple(post)!=(key,root['ref']):raise ValueError('actual prefix plan staging postimage differs')
        _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix plan staging')
        raise
    return dict(plan_sha256=key,summary_root=root['ref'],source_authority=False,financial_authority=False,original_ack=False)


def _read_actual_source20_prefix_plan_root_db(conn, *, operation_id, plan_sha256, missing_ok=False):
    """Read one genuine bounded stage-plan FK without materializing its DATA."""
    import sqlite3
    p=_codec();p.hash_text(plan_sha256)
    if (type(missing_ok) is not bool or type(conn) is not sqlite3.Connection or conn.in_transaction or type(operation_id) is not int
            or operation_id<=0
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated Source20 prefix summary read required')
    db=_db();started=False
    try:
        conn.execute('BEGIN');started=True
        rows=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_stage_plans_v2',
            columns=('operation_id','plan_sha256','summary_root'),predicate='operation_id=? AND plan_sha256=?',
            params=(operation_id,plan_sha256),ordering=('plan_sha256',),limit=1,row_cap=32768,
            budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES))
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix summary FK read')
        raise
    if not rows and missing_ok:return None
    if len(rows)!=1 or rows[0][1]!=operation_id or rows[0][3]!=plan_sha256:
        raise ValueError('actual staged Source20 prefix plan FK absent')
    return p.hash_text(rows[0][5])


def _read_actual_source20_prefix_plan_summary_db(conn, *, operation_id, plan_sha256, header_only=False):
    """Read the actual stage FK and only the needed sealed plan-summary nodes."""
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
    if type(header_only) is not bool:raise ValueError('closed Source20 prefix summary mode required')
    root=_read_actual_source20_prefix_plan_root_db(conn,operation_id=operation_id,plan_sha256=plan_sha256)
    reader=NodeReader(_ActualReplayNodeLookup(conn))
    key=reader.value(reader.object_field(root,'plan_sha256'))
    if key!=plan_sha256:raise ValueError('actual staged Source20 prefix plan key differs')
    header=reader.value(reader.object_field(root,'header'))
    if type(header) is not dict:raise ValueError('actual original prefix plan header required')
    if header_only:
        return dict(plan_sha256=plan_sha256,summary_root=root,header=header,
            source_authority=False,financial_authority=False,original_ack=False)
    summary=reader.value(dict(ref=root))
    if (type(summary) is not dict or summary.get('plan_sha256')!=plan_sha256
            or summary.get('source_authority') is not False or summary.get('financial_authority') is not False
            or summary.get('original_ack') is not False):
        raise ValueError('actual staged original prefix summary differs')
    return dict(plan_sha256=plan_sha256,summary_root=root,summary=summary,
        source_authority=False,financial_authority=False,original_ack=False)


def _record_actual_source20_prefix_descriptor_db(plan, source, guards, operation, base_page,
        descriptor_page, slot_page, batch_events, header_cache, source20_owners):
    """Validate and stage one genuine descriptor and its original plan FK."""
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.allocation_replay_basis_v1 import NodeWriter,NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
    from collections import OrderedDict
    _require_actual_prefix_producer_frame(dict(plan=plan,source=source,guards=guards,operation=operation,
        base_page=base_page,descriptor_page=descriptor_page,slot_page=slot_page,batch_events=batch_events,header_cache=header_cache,
        source20_owners=source20_owners))
    origin,binding,host=_actual_prefix_worker_binding_data(plan,guards,source20_owners);p,db=_codec(),_db()
    _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
    if (type(operation) is not tuple or len(operation)!=9 or type(operation[0]) is not int
            or type(descriptor_page) is not dict or type(slot_page) is not dict
            or type(header_cache) is not OrderedDict or len(header_cache)>8):
        raise ValueError('actual Source20 descriptor stage DATA required')
    aid=operation[0];batch=p.hash_text(descriptor_page['batch_sha256']);key=p.hash_text(descriptor_page['plan_sha256'])
    source_header_raw=operation[6]
    if type(source_header_raw) is not bytes:raise ValueError('actual immutable Source20 header required')
    source_header=db._batch_plan_json_db(source_header_raw.decode('utf8'),16384)
    if (type(batch_events) is not tuple or not batch_events
            or any(item['batch_sha256']!=batch for item in batch_events)):
        raise ValueError('actual original prefix descriptor event group differs')
    events=batch_events
    conn=db.get_connection();summary_page=_read_actual_source20_prefix_plan_summary_db(conn,operation_id=aid,plan_sha256=key)
    summary=summary_page['summary'];selection=slot_page['selection'];replacements=slot_page['replacements'];old_header=new_header=None
    def read_header(plan_key):
        plan_key=p.hash_text(plan_key);actual_root=_read_actual_source20_prefix_plan_root_db(conn,operation_id=aid,plan_sha256=plan_key)
        reader=NodeReader(_ActualReplayNodeLookup(conn));actual_handle=reader.object_field(actual_root,'header')
        cached=header_cache.get(plan_key)
        if cached is None or type(cached) is not tuple or len(cached)!=2 or cached[0]!=actual_root or type(cached[1]) is not bytes:
            actual=_read_actual_source20_prefix_plan_summary_db(conn,operation_id=aid,plan_sha256=plan_key,header_only=True)
            if actual['summary_root']!=actual_root:raise ValueError('actual cached prefix header root changed')
            header=actual['header'];header_raw=p.canonical(header,16384)
        else:
            header_raw=cached[1];header=db._batch_plan_json_db(header_raw.decode('utf8'),16384)
        if NodeWriter().encode(header)!=actual_handle:raise ValueError('actual cached prefix header DATA differs')
        header_cache[plan_key]=(actual_root,header_raw);header_cache.move_to_end(plan_key)
        if len(header_cache)>8:header_cache.popitem(last=False)
        return header
    if replacements:
        if len(selection)!=1 or len(replacements)!=1:raise ValueError('actual original prefix replacement slot differs')
        old_header=read_header(selection[0][1]);new_header=read_header(replacements[0][0])
    descriptor=db._validate_futrend_cash_descriptor_parts_data(batch,key,descriptor_page['descriptor_raw'],
        summary['descriptor'],summary['header'],selection,replacements,old_header,new_header)
    for event in events:
        _validate_actual_prefix_event_data(event,source_header,operation[7],operation[8],
            summary['header'],summary['selected_payments'])
    record=dict(schema=2,kind='actual_prefix_descriptor_stage_data_v2',batch_sha256=batch,plan_sha256=key,
        descriptor=descriptor,descriptor_raw=descriptor_page['descriptor_raw'],
        selection=[list(item) for item in selection],replacements=[list(item) for item in replacements],
        event_ids=[item['event_id'] for item in events],plan_summary_root=summary_page['summary_root'],
        source_authority=False,financial_authority=False,original_ack=False)
    writer=NodeWriter();root=writer.encode(record)
    if type(root) is not dict or set(root)!={'ref'}:raise ValueError('actual prefix descriptor node root required')
    _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
    if p.canonical(NodeReader(_ActualReplayNodeLookup(conn)).value(root))!=p.canonical(record):
        raise ValueError('actual staged prefix descriptor DATA differs')
    if conn.in_transaction:raise ValueError('actual isolated prefix descriptor staging required')
    started=False
    try:
        conn.execute('BEGIN IMMEDIATE');started=True
        _assert_actual_source20_prefix_stage_writer_db(conn,host=host,guards=guards,operation=operation,
            base_page=base_page,source20_owners=source20_owners)
        conn.execute('INSERT INTO futrend_allocation_prefix_stage_descriptors_v2 '
            '(operation_id,batch_sha256,plan_sha256,descriptor_root) VALUES (?,?,?,?)',(aid,batch,key,root['ref']))
        post=conn.execute('SELECT batch_sha256,plan_sha256,descriptor_root FROM futrend_allocation_prefix_stage_descriptors_v2 '
            'WHERE operation_id=? AND batch_sha256=?',(aid,batch)).fetchone()
        if post is None or tuple(post)!=(batch,key,root['ref']):raise ValueError('actual prefix descriptor staging postimage differs')
        _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix descriptor staging')
        raise
    return dict(batch_sha256=batch,plan_sha256=key,descriptor_root=root['ref'],
        source_authority=False,financial_authority=False,original_ack=False)


def _read_actual_source20_prefix_descriptor_page_data(conn, *, subject, batch_sha256, expected_epoch, expected_schema_cookie):
    """Read one actual descriptor-to-plan edge, without reading its plan body."""
    import sqlite3
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    db,p=_db(),_codec();p.hash_text(batch_sha256)
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or type(subject) is not tuple or len(subject)!=6
            or any(type(subject[i]) is not str for i in (0,1,2,5))
            or any(type(subject[i]) is not int for i in (3,4))
            or type(expected_epoch) is not int or expected_epoch<=0
            or type(expected_schema_cookie) is not int or expected_schema_cookie<0
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated Source20 descriptor page required')
    scope,entry,pid,physical,carrier,venue=subject;started=False
    try:
        conn.execute('BEGIN');started=True
        if (_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 descriptor page preimage changed')
        rows=conn.execute("""SELECT
            CASE WHEN typeof(plan_sha256)='text' AND length(CAST(plan_sha256 AS BLOB))=64 THEN plan_sha256 END,
            CASE WHEN typeof(descriptor_json)='text' AND length(CAST(descriptor_json AS BLOB)) BETWEEN 1 AND 16384
                THEN descriptor_json END
            FROM futrend_cash_batch_descriptors_v1 WHERE batch_sha256=? LIMIT 2""",(batch_sha256,)).fetchall()
        if len(rows)!=1 or type(rows[0][0]) is not str or type(rows[0][1]) is not str:
            raise ValueError('one bounded actual Source20 descriptor required')
        key,raw=rows[0][0],rows[0][1]
        if (_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 descriptor page changed')
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 descriptor page')
        raise
    p.hash_text(key);descriptor=db._batch_plan_json_db(raw,16384)
    if type(descriptor) is not dict or descriptor.get('batch_sha256')!=batch_sha256:
        raise ValueError('actual Source20 descriptor identity differs')
    return dict(batch_sha256=batch_sha256,plan_sha256=key,descriptor_raw=raw,
        source_authority=False,financial_authority=False,original_ack=False)


def _read_actual_source20_prefix_slot_page_data(conn, *, subject, original_header, expected_epoch, expected_schema_cookie):
    """Read actual original selection/orphan edges for one validated header."""
    import sqlite3
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    db,p=_db(),_codec()
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or type(subject) is not tuple or len(subject)!=6
            or any(type(subject[i]) is not str for i in (0,1,2,5))
            or any(type(subject[i]) is not int for i in (3,4)) or type(original_header) is not dict
            or type(expected_epoch) is not int or expected_epoch<=0
            or type(expected_schema_cookie) is not int or expected_schema_cookie<0
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated Source20 prefix slot page required')
    scope,entry,pid,physical,carrier,venue=subject;h=original_header
    if (p.digest(h['scope'])!=scope or h['entry_id']!=entry or h['position_id']!=pid or h['scope']['venue']!=venue
            or type(h['physical_revision']) is not int or type(h['base_carrier_revision']) is not int):
        raise ValueError('actual original prefix slot subject differs')
    slot=(scope,entry,pid,h['physical_revision'],h['base_carrier_revision']);budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES)
    started=False
    try:
        conn.execute('BEGIN');started=True
        if (_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 prefix slot page preimage changed')
        selected=_bounded_raw_snapshot_rows(conn,table='futrend_cash_batch_selection_v1',
            columns=('physical_set_sha256','plan_sha256'),
            predicate='scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?',
            params=slot,ordering=('plan_sha256',),limit=1,row_cap=4096,budget=budget)
        replacements=()
        if selected:
            selected_key=p.hash_text(selected[0][3]);p.hash_text(selected[0][1])
            replacements=_bounded_raw_snapshot_rows(conn,table='futrend_cash_orphan_replacements_v1',
                columns=('new_plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256'),
                predicate='old_plan_sha256=?',params=(selected_key,),ordering=('new_plan_sha256',),
                limit=1,row_cap=4096,budget=budget)
        if (_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=expected_epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=expected_schema_cookie):
            raise ValueError('actual Source20 prefix slot page changed')
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix slot page')
        raise
    return dict(selection=[row[1::2] for row in selected],replacements=[row[1::2] for row in replacements],
        transferred_bytes=budget['bytes'],source_authority=False,financial_authority=False,original_ack=False)


def _prepare_actual_source20_prefix_plan_summary_data(page, event_ids):
    """Keep only the actual descriptor/header and selected payments of one plan.

    The caller must hold the exact return of the genuine page reader and bind
    it to real SQL plan keys, page epochs and final State/SQL CAS. This DATA
    result is neither an admission nor financial authority.
    """
    p=_codec()
    if (type(page) is not dict or set(page)!={'plan_sha256','raw','plan','transferred_bytes',
            'source_authority','financial_authority','original_ack'}
            or page['source_authority'] is not False or page['financial_authority'] is not False
            or page['original_ack'] is not False or type(page['plan']) is not dict
            or type(event_ids) is not tuple or any(type(x) is not str for x in event_ids)
            or len(set(event_ids))!=len(event_ids)):
        raise ValueError('closed actual validated prefix plan page required')
    key=p.hash_text(page['plan_sha256']);plan=page['plan'];wanted=set(event_ids)
    payments=plan['payments'];selected=[item for item in payments if item['event_id'] in wanted]
    if len(selected)!=len(wanted) or {item['event_id'] for item in selected}!=wanted:
        raise ValueError('actual original prefix payments are absent or duplicated')
    projection=_actual_legacy_plan_projection_data(plan)
    return dict(plan_sha256=key,raw_v1_node_sha256=_actual_prefix_v1_node_digest_data(page['raw']).hex(),
        header=projection['header'],descriptor=projection['descriptor'],pending_order_ids=projection['pending_order_ids'],
        selected_payments=deepcopy(payments),source_authority=False,financial_authority=False,original_ack=False)


def _stage_actual_source20_prefix_stream_nodes_data(plan, nodes, guards, source20_owners):
    """Stage DATA pages using the actual phase-held original Worker binding."""
    from core.futrend_allocation_dag_sql_v1 import _prepare_replay_node_page,_stage_replay_node_page_db
    from trading.futrend_cash_commit_recovery import _require_worker_context
    origin,binding,host=_actual_prefix_worker_binding_data(plan,guards,source20_owners)
    db=_db();conn=db.get_connection();pages=0
    if conn.in_transaction:raise ValueError('actual prefix node staging refuses borrowed transaction')
    if type(nodes) is not dict:raise ValueError('actual ordered prefix node DATA required')
    for key,body in nodes.items():
        # Children may be sealed by an earlier transport page. The genuine SQL
        # FK and seal trigger require every exact ordered child to exist and be
        # sealed before this node; no in-memory history-sized closure is needed.
        page,_=_prepare_replay_node_page([dict(sha256=key,body=body)])
        _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope']);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            _stage_replay_node_page_db(conn,page)
            conn.commit();started=False;pages+=1
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix stream node page')
            raise
    _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
    return pages


def _stage_actual_source20_prefix_merkle_sequence_data(plan, handles, guards, source20_owners):
    """Build the identical 16-way sequence using a bounded carry frontier."""
    from trading.allocation_replay_basis_v1 import PrefixSequenceWriter
    p=_codec();frontier=[];leaf=[];total=0
    def put(tag,children,count,height):
        writer=PrefixSequenceWriter();node=writer.put_node(tag,[dict(ref=key) for key in children],count,height)
        _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
        return node['ref'],count,height
    def carry(item):
        height=item[2]
        while True:
            while len(frontier)<=height:frontier.append([])
            frontier[height].append(item)
            if len(frontier[height])<16:return
            group=frontier[height];frontier[height]=[]
            item=put('array_branch',tuple(child[0] for child in group),sum(child[1] for child in group),height+1)
            height+=1
    for handle in handles:
        key=p.hash_text(handle);leaf.append(key);total+=1
        if len(leaf)==16:
            carry(put('array_leaf',tuple(leaf),16,0));leaf=[]
    if leaf or not total:carry(put('array_leaf',tuple(leaf),len(leaf),0))
    while sum(len(group) for group in frontier)>1:
        height=next(i for i,group in enumerate(frontier) if group)
        group=frontier[height];frontier[height]=[]
        carry(put('array_branch',tuple(child[0] for child in group),sum(child[1] for child in group),height+1))
    root=next(item for group in frontier for item in group)
    if root[1]!=total:raise ValueError('actual complete Source20 sequence count differs')
    return dict(root=root[0],count=total,source_authority=False,financial_authority=False,original_ack=False)

def _stage_actual_source20_prefix_event_index_data(plan, sequence, base_raw, subject, epoch, cookie, guards, source20_owners):
    """Bind every actual ordered sequence leaf to its genuine EventID in SQL."""
    from trading.allocation_replay_basis_v1 import iter_prefix_sequence_handles_data,NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    db=_db();conn=db.get_connection();_,_,host=_actual_prefix_worker_binding_data(plan,guards,source20_owners)
    root=sequence['events_root'];count=sequence['events_count'];lookup=_ActualPrefixSequenceNodeLookup(conn)
    columns=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    def fence():
        actual=db._select_futrend_owned_claim_rows_db(conn,symbol=guards['symbol'])
        claim=tuple(_typed_sql_row(tuple(row[key] for key in columns)) for row in actual)
        if (not _same_raw_snapshot(claim,base_raw['claim'])
                or _read_actual_prefix_epoch_db(conn,subject[1],subject[0],subject[5],subject[2])!=epoch
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie):
            raise ValueError('actual prefix index Claim/Epoch/Schema changed')
        _source20_owners_unchanged(source20_owners)
    def stage(rows,finish=False):
        begun=False
        try:
            conn.execute('BEGIN IMMEDIATE');begun=True;fence()
            for ordinal,event_id,record_root,batch_sha in rows:
                old=conn.execute('SELECT ordinal,record_root FROM futrend_prefix_sequence_event_index_v2 '
                    'WHERE sequence_root=? AND event_id=?',(root,event_id)).fetchone()
                if old is None:
                    conn.execute('INSERT INTO futrend_prefix_sequence_event_index_v2 '
                        '(sequence_root,event_id,ordinal,record_root) VALUES (?,?,?,?)',(root,event_id,ordinal,record_root))
                elif tuple(old)!=(ordinal,record_root):raise ValueError('actual event index content differs')
                member=conn.execute('SELECT batch_sha256 FROM futrend_prefix_sequence_batch_memberships_v2 '
                    'WHERE sequence_root=? AND event_id=?',(root,event_id)).fetchone()
                if member is None:conn.execute('INSERT INTO futrend_prefix_sequence_batch_memberships_v2 VALUES (?,?,?)',
                    (root,batch_sha,event_id))
                elif tuple(member)!=(batch_sha,):raise ValueError('actual original event batch differs')
            if finish:
                old=conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 '
                    'WHERE sequence_root=?',(root,)).fetchone()
                if old is None:
                    conn.execute('INSERT INTO futrend_prefix_sequence_event_index_seals_v2 '
                        '(sequence_root,event_count) VALUES (?,?)',(root,count))
                elif tuple(old)!=(count,):raise ValueError('actual event index seal differs')
            fence();conn.commit();begun=False
        except BaseException as error:
            if begun:db._rollback_transaction_preserving(conn,error,'actual complete prefix event index')
            raise
    page=[];ordinal=0;last_record=0
    for handle in iter_prefix_sequence_handles_data(root,count,lookup):
        event=NodeReader(lookup).value(handle)
        from trading.futrend_cash_event_schema import validate_event_record
        validate_event_record(event)
        if (event['committed_record_id']<=last_record or event['scope_sha256']!=subject[0]
                or event['entry_id']!=subject[1] or event['position_id']!=subject[2] or event['venue']!=subject[5]):
            raise ValueError('actual complete event index ordered identity differs')
        last_record=event['committed_record_id'];page.append((ordinal,event['event_id'],handle['ref'],event['batch_sha256']));ordinal+=1
        if len(page)==128:stage(tuple(page));page=[]
    if ordinal!=count:raise ValueError('actual complete event index shortened')
    stage(tuple(page),finish=True)


def _read_actual_source20_prefix_batch_events_data(conn,base_page,batch):
    """Bounded actual original-plan group from the same complete sealed prefix."""
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from trading.allocation_replay_basis_v1 import NodeReader
    db,p=_db(),_codec();p.hash_text(batch);s=base_page['subject'];seq=base_page['raw']['event_sequence'];begun=False
    try:
        conn.execute('BEGIN');begun=True
        if (_read_actual_prefix_epoch_db(conn,s[1],s[0],s[5],s[2])!=base_page['epoch']
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=base_page['schema_cookie']):
            raise ValueError('actual descriptor event group epoch changed')
        seal=conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
            (seq['events_root'],)).fetchone()
        if seal is None or tuple(seal)!=(seq['events_count'],):raise ValueError('actual complete descriptor group root absent')
        rows=conn.execute("""SELECT CASE WHEN typeof(i.ordinal)='integer' THEN i.ordinal END,
            CASE WHEN typeof(i.record_root)='text' AND length(CAST(i.record_root AS BLOB))=64 THEN i.record_root END
            FROM futrend_prefix_sequence_batch_memberships_v2 b JOIN futrend_prefix_sequence_event_index_v2 i
              ON i.sequence_root=b.sequence_root AND i.event_id=b.event_id
            WHERE b.sequence_root=? AND b.batch_sha256=? ORDER BY i.ordinal LIMIT 501""",(seq['events_root'],batch)).fetchall()
        if len(rows)>500:raise ValueError('actual descriptor exceeds original native plan bound')
        conn.commit();begun=False
    except BaseException as error:
        if begun:db._rollback_transaction_preserving(conn,error,'actual descriptor event group')
        raise
    lookup=_ActualPrefixSequenceNodeLookup(conn);events=[];previous=-1
    for ordinal,root in rows:
        if type(ordinal) is not int or not previous<ordinal<seq['events_count']:raise ValueError('actual descriptor group ordering differs')
        p.hash_text(root);event=NodeReader(lookup).value(dict(ref=root))
        if event['batch_sha256']!=batch:raise ValueError('actual descriptor group record differs')
        events.append(event);previous=ordinal
    return tuple(events)


def _iter_actual_source20_prefix_events_data(snapshot,conn):
    """Walk the complete actual sealed prefix without retaining its history."""
    from trading.allocation_replay_basis_v1 import iter_legacy_prefix_events_data
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
    if 'event_sequence' in snapshot:
        sequence=snapshot['event_sequence']
        yield from iter_legacy_prefix_events_data(dict(schema=2,bookings=[],
            events_count=sequence['events_count'],events_root=sequence['events_root']),_ActualReplayNodeLookup(conn))
    else:
        columns=('committed_record_id','scope_sha256','venue','position_id','event_id','entry_id','symbol',
            'position_type','settle_time_ms','signed_cost_decimal','native_payment_sha256','canonical_payload_sha256',
            'policy_id','disposition','allocation_consumer_id','trade_id','batch_sha256','source_facts_sha256',
            'activity_facts_sha256','observation_lower_ms','observation_upper_ms')
        for row in snapshot['events']:yield dict(zip(columns,row[1::2]))


def _actual_source20_prefix_base_v2_data(subject,raw):
    """Closed lossless typed base projection, not an admission grant."""
    if type(subject) is not tuple or len(subject)!=6 or type(raw) is not dict:
        raise ValueError('actual Source20 prefix base DATA required')
    def plain(value):
        kind=type(value)
        if kind is tuple or kind is list:return [plain(item) for item in value]
        if kind is dict:
            if any(type(key) is not str for key in value):raise ValueError('actual typed prefix key differs')
            return {key:plain(item) for key,item in value.items()}
        if kind is bytes:return dict(sql_blob_hex=value.hex())
        if kind in (type(None),bool,int,float,str):return value
        raise ValueError('actual typed prefix scalar differs')
    return dict(schema=2,kind='actual_futrend_prefix_base_data_v2',subject=list(subject),
        trades=plain(raw['trades']),event_sequence=plain(raw['event_sequence']),legacy_selection=plain(raw['legacy_selection']),
        legacy_replacement=plain(raw['legacy_replacement']),descriptor_count=len(raw['descriptor_keys']))


def _prepare_actual_source20_prefix_root_v2_data(plan, guards, operation, base_page, plan_rows, descriptor_rows, source20_owners):
    """Stage a typed ordered V2 prefix root from actual stage-FK projections."""
    from trading.allocation_replay_basis_v1 import NodeWriter
    _require_actual_prefix_producer_frame(dict(plan=plan,guards=guards,operation=operation,
        base_page=base_page,plan_rows=plan_rows,descriptor_rows=descriptor_rows,source20_owners=source20_owners))
    if (type(operation) is not tuple or len(operation)!=9 or type(base_page) is not dict
            or type(plan_rows) is not _ActualPrefixStageRows or type(descriptor_rows) is not _ActualPrefixStageRows):
        raise ValueError('actual closed Source20 prefix root inputs required')
    p=_codec();raw=base_page['raw'];aid=operation[0]
    def ordered(rows,expected_length):
        previous=None
        for typed in rows:
            if type(typed) is not tuple or len(typed)!=2*expected_length or typed[1]!=aid:
                raise ValueError('actual typed Source20 prefix stage row differs')
            key=p.hash_text(typed[3]);root=p.hash_text(typed[-1])
            if previous is not None and key<=previous:raise ValueError('actual Source20 prefix stage ordering differs')
            previous=key;yield root

    plan_roots=ordered(plan_rows,3);descriptor_roots=ordered(descriptor_rows,4)
    if len(descriptor_rows)!=len(raw['descriptor_keys']):raise ValueError('actual original descriptor count differs')
    for row,key in zip(descriptor_rows,raw['descriptor_keys'],strict=True):
        if row[3]!=key:raise ValueError('actual original Source20 prefix descriptor inventory differs')
    base=_actual_source20_prefix_base_v2_data(operation[1],raw)
    writer=NodeWriter();base_handle=writer.encode(base);_stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
    plans=_stage_actual_source20_prefix_merkle_sequence_data(plan,plan_roots,guards,source20_owners)
    descriptors=_stage_actual_source20_prefix_merkle_sequence_data(plan,descriptor_roots,guards,source20_owners)
    writer=NodeWriter();fields=[('base',base_handle),('descriptor_count',dict(scalar=descriptors['count'])),
        ('descriptors',dict(ref=descriptors['root'])),('kind',dict(scalar='actual_futrend_prefix_manifest_v2')),
        ('plan_count',dict(scalar=plans['count'])),('plans',dict(ref=plans['root'])),('schema',dict(scalar=2))]
    root=writer.put_node('object',[[key,value] for key,value in fields],len(fields))
    _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
    return dict(prefix_root=root['ref'],base_root=base_handle['ref'],plan_sequence_root=plans['root'],
        descriptor_sequence_root=descriptors['root'],plan_count=plans['count'],descriptor_count=descriptors['count'],
        source_authority=False,financial_authority=False,original_ack=False)


class _ActualPrefixStageRows:
    """Immutable actual FK inventory; only one keyset page is retained."""
    def __init__(self,conn,table,columns,key,count,host,guards,operation,base_page,owners):
        self.conn=conn;self.table=table;self.columns=columns;self.key=key;self.count=count
        self.host=host;self.guards=guards;self.operation=operation;self.base_page=base_page;self.owners=owners
    def __len__(self):return self.count
    def __iter__(self):
        db=_db();after='';seen=0
        while True:
            begun=False
            try:
                self.conn.execute('BEGIN');begun=True
                _assert_actual_source20_prefix_stage_writer_db(self.conn,host=self.host,guards=self.guards,
                    operation=self.operation,base_page=self.base_page,source20_owners=self.owners)
                rows=_bounded_raw_snapshot_rows(self.conn,table=self.table,columns=self.columns,
                    predicate='operation_id=? AND '+self.key+'>?',params=(self.operation[0],after),ordering=(self.key,),
                    limit=128,row_cap=32768,budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES),head_only=True)
                self.conn.commit();begun=False
            except BaseException as error:
                if begun:db._rollback_transaction_preserving(self.conn,error,'actual prefix stage FK page')
                raise
            for row in rows:
                if type(row[3]) is not str or row[3]<=after:raise ValueError('actual stage FK keyset differs')
                seen+=1
                if seen>self.count:raise ValueError('actual stage FK inventory expanded')
                after=row[3];yield row
            if len(rows)<128:break
        if seen!=self.count:raise ValueError('actual stage FK inventory shortened')


def _read_actual_source20_prefix_stage_index_db(conn, *, host, guards, operation, base_page, source20_owners):
    """Pin bounded actual stage counts; each traversal owns short FK pages."""
    import sqlite3
    db=_db()
    if type(conn) is not sqlite3.Connection or conn.in_transaction or type(operation) is not tuple or len(operation)!=9:
        raise ValueError('actual isolated Source20 prefix stage index required')
    keys=base_page['raw']['descriptor_keys']
    if type(keys) is not _ActualPrefixDescriptorKeys:raise ValueError('actual descriptor inventory owner required')
    begun=False
    try:
        conn.execute('BEGIN');begun=True
        _assert_actual_source20_prefix_stage_writer_db(conn,host=host,guards=guards,operation=operation,
            base_page=base_page,source20_owners=source20_owners)
        counts=conn.execute('SELECT '
            '(SELECT COUNT(*) FROM futrend_allocation_prefix_stage_plans_v2 WHERE operation_id=?),'
            '(SELECT COUNT(*) FROM futrend_allocation_prefix_stage_descriptors_v2 WHERE operation_id=?)',
            (operation[0],operation[0])).fetchone()
        if (counts is None or any(type(value) is not int or value<0 for value in counts)
                or counts[0]>3*len(keys)+2 or counts[1]!=len(keys)):
            raise ValueError('actual original prefix dependency inventory differs')
        conn.commit();begun=False
    except BaseException as error:
        if begun:db._rollback_transaction_preserving(conn,error,'actual prefix stage FK inventory counts')
        raise
    return (_ActualPrefixStageRows(conn,'futrend_allocation_prefix_stage_plans_v2',
        ('operation_id','plan_sha256','summary_root'),'plan_sha256',counts[0],host,guards,operation,base_page,source20_owners),
        _ActualPrefixStageRows(conn,'futrend_allocation_prefix_stage_descriptors_v2',
        ('operation_id','batch_sha256','plan_sha256','descriptor_root'),'batch_sha256',counts[1],host,guards,operation,base_page,source20_owners))


def _complete_actual_source20_prefix_stage_db(plan, source, guards, operation, base_page, plan_rows,
        descriptor_rows, prefix_root_data, legacy_v1_sha256, legacy_orphan, source20_owners):
    """Seal genuine prefix pages under one fresh State/Claim/Epoch SQL CAS."""
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
    from bot_utils.trade_state import TradeState
    _require_actual_prefix_producer_frame(dict(plan=plan,source=source,guards=guards,operation=operation,
        base_page=base_page,plan_rows=plan_rows,descriptor_rows=descriptor_rows,prefix_root_data=prefix_root_data,
        legacy_v1_sha256=legacy_v1_sha256,legacy_orphan=legacy_orphan,source20_owners=source20_owners))
    origin,binding,host=_worker_plan_origin(plan,guards);_worker_source20_evidence(plan,guards);p,db=_codec(),_db()
    _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
    fields={'prefix_root','base_root','plan_sequence_root','descriptor_sequence_root','plan_count','descriptor_count',
        'source_authority','financial_authority','original_ack'}
    if (type(operation) is not tuple or len(operation)!=9 or type(prefix_root_data) is not dict
            or set(prefix_root_data)!=fields or prefix_root_data['source_authority'] is not False
            or prefix_root_data['financial_authority'] is not False or prefix_root_data['original_ack'] is not False
            or type(plan_rows) is not _ActualPrefixStageRows or type(descriptor_rows) is not _ActualPrefixStageRows
            or prefix_root_data['plan_count']!=len(plan_rows) or prefix_root_data['descriptor_count']!=len(descriptor_rows)
            or p.digest(source)!=operation[2]):
        raise ValueError('actual Source20 prefix completion DATA differs')
    p.hash_text(legacy_v1_sha256)
    if legacy_orphan is not None:p.hash_text(legacy_orphan)
    conn=db.get_connection();reader=NodeReader(_ActualReplayNodeLookup(conn));root=p.hash_text(prefix_root_data['prefix_root'])
    if (reader.object_field(root,'base')!=dict(ref=prefix_root_data['base_root'])
            or reader.object_field(root,'plans')!=dict(ref=prefix_root_data['plan_sequence_root'])
            or reader.object_field(root,'descriptors')!=dict(ref=prefix_root_data['descriptor_sequence_root'])
            or reader.value(reader.object_field(root,'schema'))!=2
            or reader.value(reader.object_field(root,'kind'))!='actual_futrend_prefix_manifest_v2'
            or reader.value(reader.object_field(root,'plan_count'))!=len(plan_rows)
            or reader.value(reader.object_field(root,'descriptor_count'))!=len(descriptor_rows)):
        raise ValueError('actual sealed Source20 prefix root links differ')
    reader.node(prefix_root_data['base_root'])
    from trading.allocation_replay_basis_v1 import iter_prefix_sequence_handles_data
    for field,rows in (('plan_sequence_root',plan_rows),('descriptor_sequence_root',descriptor_rows)):
        ordinal=0
        for handle,row in zip(iter_prefix_sequence_handles_data(prefix_root_data[field],len(rows),_ActualReplayNodeLookup(conn)),rows,strict=True):
            if handle!=dict(ref=row[-1]):
                raise ValueError('actual sealed Source20 prefix stage ordering differs')
            ordinal+=1
        if ordinal!=len(rows):raise ValueError('actual sealed Source20 prefix stage shortened')
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_proof.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual State flush required for prefix stage completion')
    bindings=_bind_actual_allocation_state_guard();reservation=bindings[2](host.state,guards['symbol'],expected_row=guards['expected_row']);primary=None
    try:
        owner,row,revision=next(reservation);_assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
        _source20_owners_unchanged(source20_owners);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            _assert_actual_source20_prefix_stage_writer_db(conn,host=host,guards=guards,operation=operation,
                base_page=base_page,source20_owners=source20_owners)
            # Stage rows are immutable and their complete ordered contents were
            # checked outside the reservation. Only insertions can change that
            # inventory; the real SQL completion trigger checks both counts too.
            counts=conn.execute('SELECT '
                '(SELECT COUNT(*) FROM futrend_allocation_prefix_stage_plans_v2 WHERE operation_id=?),'
                '(SELECT COUNT(*) FROM futrend_allocation_prefix_stage_descriptors_v2 WHERE operation_id=?)',
                (operation[0],operation[0])).fetchone()
            if counts is None or tuple(counts)!=(len(plan_rows),len(descriptor_rows)):
                raise ValueError('actual Source20 prefix stage FK inventory changed; retry')
            values=(operation[0],root,prefix_root_data['base_root'],prefix_root_data['plan_sequence_root'],
                prefix_root_data['descriptor_sequence_root'],len(plan_rows),len(descriptor_rows),legacy_v1_sha256,legacy_orphan)
            conn.execute('INSERT INTO futrend_allocation_prefix_stage_completions_v2 '
                '(operation_id,prefix_root,base_root,plan_sequence_root,descriptor_sequence_root,plan_count,descriptor_count,legacy_v1_sha256,legacy_orphan_plan_sha256) '
                'VALUES (?,?,?,?,?,?,?,?,?)',values)
            post=conn.execute('SELECT operation_id,prefix_root,base_root,plan_sequence_root,descriptor_sequence_root,plan_count,descriptor_count,legacy_v1_sha256,legacy_orphan_plan_sha256 '
                'FROM futrend_allocation_prefix_stage_completions_v2 WHERE operation_id=?',(operation[0],)).fetchone()
            if post is None or not _same_raw_snapshot(tuple(post),values):raise ValueError('actual prefix stage completion postimage differs')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix stage completion')
            raise
    except BaseException as error:
        primary=error;raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise
    return dict(operation_id=operation[0],prefix_version=2,prefix_root=root,
        source_authority=False,financial_authority=False,original_ack=False)


def _build_actual_source20_prefix_stream_data(plan, source, guards, registered_epoch, source20_owners):
    """Produce genuine bounded-page V2 prefix DATA with original plan FKs."""
    from collections import OrderedDict
    from heapq import heapify,heappop,heappush
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    parent,proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or frame.f_locals.get('plan') is not plan
                or frame.f_locals.get('source') is not source or frame.f_locals.get('guards') is not guards
                or frame.f_locals.get('registered_epoch')!=registered_epoch
                or frame.f_locals.get('source20_owners') is not source20_owners):
            raise ValueError('actual original Source20 prefix stream parent required')
    finally:del frame
    origin,binding,host=_worker_plan_origin(plan,guards);_worker_source20_evidence(plan,guards)
    _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
    db,p=_db(),_codec();conn=db.get_connection();h=source['header'];scope=p.digest(h['scope'])
    subject=(scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],h['scope']['venue'])
    if conn.in_transaction:raise ValueError('actual isolated Source20 prefix stream required')
    started=False
    try:
        conn.execute('BEGIN');started=True
        epoch=_read_actual_prefix_epoch_db(conn,subject[1],subject[0],subject[5],subject[2])
        cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
        if epoch!=registered_epoch or type(cookie) is not int:raise ValueError('actual Source20 stream registration changed')
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix stream registration read')
        raise
    base_page=_read_actual_source20_prefix_base_page_data(conn,source,plan=plan,guards=guards,source20_owners=source20_owners,symbol=guards['symbol'],
        expected_epoch=epoch,expected_schema_cookie=cookie)
    operation=_start_actual_source20_prefix_stage_db(plan,source,base_page,guards,source20_owners)
    old_rows=base_page['raw']['legacy_selection'];replacements=base_page['raw']['legacy_replacement']
    inserted_plans=0;header_cache=OrderedDict()
    for batch in base_page['raw']['descriptor_keys']:
        descriptor_page=_read_actual_source20_prefix_descriptor_page_data(conn,subject=subject,batch_sha256=batch,
            expected_epoch=epoch,expected_schema_cookie=cookie)
        batch_events=_read_actual_source20_prefix_batch_events_data(conn,base_page,batch)
        event_ids=tuple(event['event_id'] for event in batch_events)
        key=descriptor_page['plan_sha256']
        existing=_read_actual_source20_prefix_plan_root_db(conn,operation_id=operation[0],plan_sha256=key,missing_ok=True)
        if existing is None:
            page=_read_actual_source20_prefix_plan_page_data(conn,subject=subject,plan_sha256=key,
                expected_epoch=epoch,expected_schema_cookie=cookie)
            summary=_prepare_actual_source20_prefix_plan_summary_data(page,event_ids)
            _record_actual_source20_prefix_plan_db(plan,guards,operation,base_page,page,summary,event_ids,source20_owners)
            inserted_plans+=1
        header=_read_actual_source20_prefix_plan_summary_db(conn,operation_id=operation[0],plan_sha256=key,header_only=True)['header']
        slot_page=_read_actual_source20_prefix_slot_page_data(conn,subject=subject,original_header=header,
            expected_epoch=epoch,expected_schema_cookie=cookie)
        selected=slot_page['selection'];replacement=slot_page['replacements']
        if len(selected)!=1 or len(replacement)>1:raise ValueError('actual original descriptor slot differs')
        if replacement:
            for key in (p.hash_text(selected[0][1]),p.hash_text(replacement[0][0])):
                existing=_read_actual_source20_prefix_plan_root_db(conn,operation_id=operation[0],plan_sha256=key,missing_ok=True)
                if existing is not None:continue
                event_ids=();page=_read_actual_source20_prefix_plan_page_data(conn,subject=subject,plan_sha256=key,
                    expected_epoch=epoch,expected_schema_cookie=cookie)
                summary=_prepare_actual_source20_prefix_plan_summary_data(page,event_ids)
                _record_actual_source20_prefix_plan_db(plan,guards,operation,base_page,page,summary,event_ids,source20_owners)
                inserted_plans+=1
        _record_actual_source20_prefix_descriptor_db(plan,source,guards,operation,base_page,
            descriptor_page,slot_page,batch_events,header_cache,source20_owners)
        page=summary=descriptor_page=slot_page=batch_events=None
    for key in (() if not old_rows else (p.hash_text(old_rows[0][13]),))+( () if not replacements else (p.hash_text(replacements[0][3]),)):
        existing=_read_actual_source20_prefix_plan_root_db(conn,operation_id=operation[0],plan_sha256=key,missing_ok=True)
        if existing is not None:continue
        event_ids=();page=_read_actual_source20_prefix_plan_page_data(conn,subject=subject,plan_sha256=key,
            expected_epoch=epoch,expected_schema_cookie=cookie)
        summary=_prepare_actual_source20_prefix_plan_summary_data(page,event_ids)
        _record_actual_source20_prefix_plan_db(plan,guards,operation,base_page,page,summary,event_ids,source20_owners)
        inserted_plans+=1;page=summary=None
    plan_rows,descriptor_rows=_read_actual_source20_prefix_stage_index_db(conn,host=host,guards=guards,
        operation=operation,base_page=base_page,source20_owners=source20_owners)
    if len(plan_rows)!=inserted_plans:raise ValueError('actual complete unique plan stage inventory differs')
    old_projection=replacement_projection=None
    if old_rows:
        old_projection=_read_actual_source20_prefix_plan_summary_db(conn,operation_id=operation[0],
            plan_sha256=old_rows[0][13])['summary']
    if replacements:
        replacement_projection=_read_actual_source20_prefix_plan_summary_db(conn,operation_id=operation[0],
            plan_sha256=replacements[0][3])['summary']
    legacy_orphan=_actual_legacy_orphan_parts_data(base_page['raw'],source,old_projection,replacement_projection)
    prefix_root_data=_prepare_actual_source20_prefix_root_v2_data(plan,guards,operation,base_page,plan_rows,descriptor_rows,source20_owners)
    legacy_v1_sha256=_actual_source20_prefix_v1_from_pages_data(conn,operation=operation,base_page=base_page,
        plan_rows=plan_rows,descriptor_rows=descriptor_rows)
    completion=_complete_actual_source20_prefix_stage_db(plan,source,guards,operation,base_page,
        plan_rows,descriptor_rows,prefix_root_data,legacy_v1_sha256,legacy_orphan,source20_owners)
    _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
    if not binding.matches(origin) or p.digest(source)!=operation[2]:
        raise ValueError('actual Source20 source/worker changed after prefix stream')
    return dict(schema=2,kind='actual_source20_prefix_stream_result_v2',operation_id=operation[0],
        prefix_root=completion['prefix_root'],legacy_v1_sha256=legacy_v1_sha256,epoch=epoch,schema_cookie=cookie,
        plan_count=len(plan_rows),descriptor_count=len(descriptor_rows),legacy_orphan_plan_sha256=legacy_orphan,
        base_raw=base_page['raw'],
        source_authority=False,financial_authority=False,original_ack=False)


def _verify_actual_source20_prefix_stream_db(conn, source, raw, stream, guards, source20_owners):
    """Recheck actual staged V2 root/base and original current SQL prefix."""
    import sqlite3
    from trading.native_training_qualification import _origin
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    parent,proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or frame.f_locals.get('source') is not source
                or frame.f_locals.get('raw') is not raw or frame.f_locals.get('stream') is not stream
                or frame.f_locals.get('guards') is not guards or frame.f_locals.get('source20_owners') is not source20_owners):
            raise ValueError('actual original Source20 prefix stream verification parent required')
    finally:del frame
    fields={'schema','kind','operation_id','prefix_root','legacy_v1_sha256','epoch','schema_cookie','plan_count','base_raw',
        'descriptor_count','legacy_orphan_plan_sha256','source_authority','financial_authority','original_ack'}
    p,db=_codec(),_db()
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or type(stream) is not dict or set(stream)!=fields
            or stream['schema']!=2 or stream['kind']!='actual_source20_prefix_stream_result_v2'
            or stream['source_authority'] is not False or stream['financial_authority'] is not False or stream['original_ack'] is not False
            or type(stream['operation_id']) is not int or stream['operation_id']<=0
            or type(raw) is not dict or type(raw.get('shared')) is not dict):
        raise ValueError('actual closed Source20 prefix stream DATA required')
    _source20_owners_unchanged(source20_owners)
    source_sha=p.digest(source);header=source['header'];scope=p.digest(header['scope'])
    subject=(scope,header['entry_id'],header['position_id'],header['physical_revision'],header['base_carrier_revision'],header['scope']['venue'])
    _validate_actual_prefix_base_data(raw['shared'],source,**guards)
    expected_base=_actual_source20_prefix_base_v2_data(subject,raw['shared']);aid=stream['operation_id'];started=False
    try:
        conn.execute('BEGIN');started=True
        budget=dict(bytes=131072,maximum=MAX_SQL_PAYLOAD_BYTES)
        opcols=('operation_id','scope_sha256','entry_id','position_id','venue','physical_revision','base_carrier_revision',
            'source_sha256','claim_sha256','state_generation','prefix_epoch','schema_cookie')
        completecols=('operation_id','prefix_root','base_root','plan_sequence_root','descriptor_sequence_root',
            'plan_count','descriptor_count','legacy_v1_sha256','legacy_orphan_plan_sha256')
        op=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_stage_ops_v2',columns=opcols,
            predicate='operation_id=?',params=(aid,),ordering=('operation_id',),limit=1,row_cap=32768,budget=budget)
        done=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_stage_completions_v2',columns=completecols,
            predicate='operation_id=?',params=(aid,),ordering=('operation_id',),limit=1,row_cap=32768,budget=budget)
        claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
            'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
        actual_claim=db._select_futrend_owned_claim_rows_db(conn,symbol=guards['symbol'])
        claim=tuple(_typed_sql_row(tuple(item[key] for key in claimcols)) for item in actual_claim)
        if (len(op)!=1 or len(done)!=1 or not _same_raw_snapshot(claim,raw['shared']['claim'])
                or _read_actual_prefix_epoch_db(conn,subject[1],scope,subject[5],subject[2])!=stream['epoch']
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=stream['schema_cookie']):
            raise ValueError('actual Source20 prefix stream Claim/Epoch changed')
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix stream verification')
        raise
    operation=dict(zip(opcols,op[0][1::2]));completion=dict(zip(completecols,done[0][1::2]))
    if ((operation['scope_sha256'],operation['entry_id'],operation['position_id'],operation['physical_revision'],operation['base_carrier_revision'],operation['venue'])!=subject
            or operation['source_sha256']!=source_sha or operation['claim_sha256']!=guards['expected_claim_sha256']
            or operation['prefix_epoch']!=stream['epoch'] or operation['schema_cookie']!=stream['schema_cookie']
            or any(completion[key]!=stream[key] for key in ('operation_id','prefix_root','legacy_v1_sha256','legacy_orphan_plan_sha256','plan_count','descriptor_count'))
            or raw['prefix_epoch']!=stream['epoch'] or raw['schema_cookie']!=stream['schema_cookie']):
        raise ValueError('actual Source20 prefix stage/source binding differs')
    reader=NodeReader(_ActualReplayNodeLookup(conn));root=p.hash_text(completion['prefix_root'])
    if (reader.object_field(root,'base')!=dict(ref=completion['base_root'])
            or reader.object_field(root,'plans')!=dict(ref=completion['plan_sequence_root'])
            or reader.object_field(root,'descriptors')!=dict(ref=completion['descriptor_sequence_root'])
            or p.canonical(reader.value(dict(ref=completion['base_root'])))!=p.canonical(expected_base)):
        raise ValueError('actual sealed Source20 prefix base/root differs')
    _source20_owners_unchanged(source20_owners)
    return (aid,completion['prefix_root'],completion['legacy_v1_sha256'],completion['legacy_orphan_plan_sha256'])


def _prepare_source20_domain_work_data(source_plan, inventory, *, conn, native_events=None, basis=None):
    """One genuine current-domain scan; old equal heads remain historical only."""
    from trading.allocation_domain_equivalence_v1 import (prepare_current_domain_basis_data,
        compare_historical_domain_record_data)
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    from trading.funding_allocation_v3_r1 import authority_flags
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    if basis is None:basis=prepare_current_domain_basis_data(source_plan,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
    if native_events is None:
        from trading.allocation_replay_basis_v1 import iter_native_funding_payments_data
        native_events=tuple(iter_native_funding_payments_data(source_plan['source_facts']['funding'],_ActualPrefixSequenceNodeLookup(conn)))
    masks=_source20_structural_work_masks(source_plan,inventory,native_events=native_events)
    reader=NodeReader(_ActualReplayNodeLookup(conn))
    input_keys=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256')
    for native in native_events:
        event=native['event_id']
        if event in inventory['legacy'] or event not in inventory['heads']:
            continue
        actual=inventory['heads'][event];row=actual['row'];domain_row=inventory['head_domains'].get(event)
        if actual['version']==20:
            from core.futrend_allocation_native_batches_v2 import (_read_original_result_seal_data,
                _validate_original_result_components_data)
            sealed=_read_original_result_seal_data(conn,row)
            if sealed is None:
                masks[event]=masks.get(event,0)|32
            else:
                original=_read_actual_historical_event_raw(conn,symbol=source_plan['header']['symbol'],
                    scope_sha256=row['scope_sha256'],entry_id=source_plan['header']['entry_id'],position_id=row['position_id'],
                    event_id=event,physical_revision=source_plan['header']['physical_revision'],
                    base_carrier_revision=source_plan['header']['base_carrier_revision'])
                _validate_original_result_components_data(sealed['result'],original['replay_head']['components'],head=row)
        if domain_row is None:
            masks[event]=masks.get(event,0)|32
            continue
        record=_read_actual_source20_head_domain_data(conn,domain_row,reader=reader)
        head=dict(version=actual['version'],revision=row['revision'],resolution_sha256=row['resolution_sha256'],
            semantic_sha256=row['semantic_sha256'],resolution_status=row['resolution_status'],
            unresolved_exact_cost=dict(num=row['unresolved_num'],den=row['unresolved_den']))
        original_input={key:inventory['inputs'][event][key] for key in input_keys}
        verdict=compare_historical_domain_record_data(basis,record,actual_old_head=head,actual_input=original_input)
        flags=verdict.get('authority_flags') if type(verdict) is dict else None
        if (type(verdict) is not dict or verdict.get('decision') not in ('historical_reuse','needs_actual_replay')
                or verdict.get('historical_state')!='not_current_replayed'
                or verdict.get('current_replayed') is not False or verdict.get('current_qualification') is not False
                or type(flags) is not dict or set(flags)!=set(authority_flags())
                or any(value is not False for value in flags.values())):
            raise ValueError('actual original historical-domain comparison differs')
        if verdict['decision']=='needs_actual_replay':masks[event]=masks.get(event,0)|16
    return dict(basis=basis,reason_masks=masks)


def _prepare_source20_workplan_data(source_plan, package, inventory, raw_inventory, reason_masks, guards):
    """Build only actual new/changed workitems; historical equals have no row."""
    from trading.allocation_replay_basis_v1 import NodeReader
    p=_codec();h=source_plan['header'];key=p.digest(source_plan);scope=p.digest(h['scope'])
    if (type(reason_masks) is not dict or len(reason_masks)>500
            or any(type(event) is not str or type(mask) is not int or not 1<=mask<=63 for event,mask in reason_masks.items())):
        raise ValueError('closed actual source20 changed-event work required')
    natives=source_plan['source_facts']['funding']['payments'];positions={x['event_id']:i for i,x in enumerate(natives)}
    if len(positions)!=len(natives) or not set(reason_masks)<=set(positions):
        raise ValueError('workitems must belong to actual complete native inventory')
    manifest=package['manifest'];reader=NodeReader(package['nodes'])
    if (manifest['source_plan_version']!=20 or manifest['source_plan_sha256']!=key
            or reader.object_field(manifest['funding_root'],'payments')!=dict(ref=manifest['native_index_root'])):
        raise ValueError('actual selected source20 native root differs')
    rows=[];members=[]
    for ordinal,event in enumerate(sorted(reason_masks,key=positions.__getitem__)):
        index=positions[event];handle=reader.array_item(manifest['native_index_root'],index)
        if type(handle) is not dict or set(handle)!={'ref'}:raise ValueError('actual native event node required')
        if p.canonical(reader.value(handle))!=p.canonical(natives[index]):
            raise ValueError('actual source20 native membership differs')
        head=inventory['heads'].get(event);version=0 if head is None else head['version']
        revision=None if head is None else head['row']['revision']
        result_sha=None if head is None else head['row']['resolution_sha256']
        members.append((key,scope,h['entry_id'],h['position_id'],event,index,handle['ref']))
        rows.append((key,scope,h['entry_id'],h['position_id'],event,index,handle['ref'],version,revision,result_sha,reason_masks[event],ordinal))
    workplan=(key,scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],
        guards['expected_claim_sha256'],guards['expected_carrier_sha256'],guards['expected_bookings_sha256'],
        guards['expected_events_sha256'],_source20_actual_inventory_digest(raw_inventory),manifest['native_index_root'],len(rows))
    return dict(workplan=workplan,workitems=tuple(rows),memberships=tuple(members),
        source_authority=False,original_ack=False,financial_authority=False)


def _validate_actual_staged_workplan_data(conn, package, workplan_data):
    """Prove actual staged native membership paths before the final SQL CAS."""
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    p=_codec();manifest=package['manifest'];reader=NodeReader(_ActualReplayNodeLookup(conn))
    if reader.object_field(manifest['funding_root'],'payments')!=dict(ref=manifest['native_index_root']):
        raise ValueError('actual staged complete native inventory root differs')
    for row in workplan_data['memberships']:
        plan_key,scope,entry,pid,event,index,native_root=row
        if plan_key!=manifest['source_plan_sha256']:
            raise ValueError('actual staged workitem source differs')
        handle=reader.array_item(manifest['native_index_root'],index)
        if handle!=dict(ref=native_root):raise ValueError('actual staged workitem native path differs')
        native=reader.value(handle)
        if native['event_id']!=event:raise ValueError('actual staged workitem native identity differs')
    return True


def _prepare_source20_completion_data(source_plan, raw, choice, guards):
    """Prepare a DATA-only completion over the full actual inventory snapshot."""
    p=_codec();h=source_plan['header'];manifest=choice.get('manifest')
    if (choice.get('mode')!='resume' or choice.get('completed') is not False
            or type(manifest) is not dict or manifest.get('source_plan_sha256')!=p.digest(source_plan)):
        raise ValueError('one actual incomplete selected Source20 root required')
    actual,_=_validate_raw_guard_context(raw['shared'],source_plan,**guards)
    if actual['claim_sha256']!=guards['expected_claim_sha256']:
        raise ValueError('actual Source20 completion claim differs')
    return (manifest['source_plan_sha256'],p.digest(h['scope']),h['entry_id'],h['position_id'],
        h['physical_revision'],h['base_carrier_revision'],actual['claim_sha256'],
        guards['expected_carrier_sha256'],guards['expected_bookings_sha256'],guards['expected_events_sha256'],
        choice['workplan']['initial_headset_sha256'],_source20_actual_inventory_digest(raw['inventory']),manifest['native_index_root'])


def _prepare_source20_zero_completion_data(source_plan, raw, choice, manifest, workplan_data, guards):
    """One no-replay completion over the actual full SQL inventory."""
    p=_codec();h=source_plan['header'];key=p.digest(source_plan)
    if (choice.get('mode')!='new' or type(choice.get('selection')) is not tuple
            or type(manifest) is not dict or manifest.get('source_plan_sha256')!=key
            or type(workplan_data) is not dict or workplan_data.get('workitems')!=()
            or workplan_data.get('memberships')!=()):
        raise ValueError('actual new zero-work source20 preparation required')
    actual,_=_validate_raw_guard_context(raw['shared'],source_plan,**guards)
    work=workplan_data['workplan'];inventory_sha=_source20_actual_inventory_digest(raw['inventory'])
    if (type(work) is not tuple or len(work)!=13 or work[0]!=key or work[-1]!=0
            or work[6]!=actual['claim_sha256'] or work[10]!=inventory_sha
            or work[11]!=manifest['native_index_root']):
        raise ValueError('actual zero-work source, claim or inventory differs')
    return (key,p.digest(h['scope']),h['entry_id'],h['position_id'],h['physical_revision'],
        h['base_carrier_revision'],actual['claim_sha256'],guards['expected_carrier_sha256'],
        guards['expected_bookings_sha256'],guards['expected_events_sha256'],inventory_sha,inventory_sha,
        manifest['native_index_root'])


def _source20_structural_work_masks(source_plan, inventory, *, native_events=None):
    """Only genuinely missing inputs, original adapters, suppressions or domains."""
    result={};legacy=inventory['legacy']
    if native_events is None:
        from trading.allocation_replay_basis_v1 import iter_native_funding_payments_data
        from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
        native_events=iter_native_funding_payments_data(source_plan['source_facts']['funding'],_ActualPrefixSequenceNodeLookup(_db().get_connection()))
    for native in native_events:
        event=native['event_id'];mask=0
        if event not in inventory['inputs']:
            mask|=1
        else:
            if inventory['input_versions'][event]==3 and event not in inventory['input_backfills']:mask|=2
            if event in inventory['original_heads'] and event not in inventory['head_backfills']:mask|=4
            if event in legacy and event not in inventory['suppressions']:mask|=8
            if event not in legacy and event in inventory['heads'] and event not in inventory['head_domains']:mask|=32
        if mask:result[event]=mask
    return result


def _capture_source20_event_raw(conn, source_plan, *, symbol, event_id, source_plan_sha256, scope_sha256,
        include_inventory=True, _defer_prefix_bodies=False, _actual_prefix_base=None):
    """One transaction: original claim/prefix plus one V19/V20 event head.

    This remains raw DATA and never accepts a caller hash as source authority.
    The separate worker frame and complete original source validation must run
    before any later State reservation and fresh writer CAS.
    """
    p = _codec()
    if type(source_plan) is not dict or type(source_plan.get('header')) is not dict:
        raise ValueError('actual source20 DATA required')
    header = source_plan['header']
    if type(include_inventory) is not bool or type(_defer_prefix_bodies) is not bool:
        raise ValueError('closed source20 inventory capture mode required')
    if type(header.get('schema')) is not int or header['schema'] != 20:
        raise ValueError('source20 version required')
    p.hash_text(scope_sha256)
    subject_only=event_id is None
    if subject_only and not (header.get('header_abi_version')==2 and header['payment_count']==0) and (not include_inventory or source_plan['source_facts']['funding']['payments']!=[]):
        raise ValueError('subject-only read requires an actual empty source inventory')
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    prefix_epoch=_read_actual_prefix_epoch_db(conn,header['entry_id'],scope_sha256,header['scope']['venue'],header['position_id'])
    if prefix_epoch<=0:raise ValueError('actual tracked source20 prefix subject required')
    schema_cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
    if type(schema_cookie) is not int:raise ValueError('actual SQL schema cookie required')
    # Four pre-existing independently bounded reads and one 32-KiB domain
    # projection share an explicit cumulative ceiling. This ceiling is the sum
    # of their original maxima, so it does not silently narrow valid input.
    total_max=4*MAX_SQL_PAYLOAD_BYTES+32768;total=0
    shared = _capture_allocation_raw_snapshot(conn, source_plan, symbol=symbol,
        candidate_plan_key=source_plan_sha256,scope_sha256=scope_sha256,_budget_max=min(MAX_SQL_PAYLOAD_BYTES,total_max-total),
        _defer_prefix_bodies=_defer_prefix_bodies,_actual_prefix_base=_actual_prefix_base)
    total+=shared['transferred_bytes']
    old = _capture_one_original_allocation_head_raw(conn, symbol=symbol,
        scope_sha256=scope_sha256, position_id=header['position_id'], event_id=event_id,subject_only=subject_only,
        _budget_max=min(MAX_SQL_PAYLOAD_BYTES,total_max-total))
    total+=old['transferred_bytes']
    if not _same_raw_snapshot(shared['claim'], old['claim']):
        raise ValueError('actual claim projection differs inside SQL snapshot')
    current = _capture_one_replay_allocation_head_raw(conn, scope_sha256=scope_sha256,
        entry_id=header['entry_id'], position_id=header['position_id'], event_id=event_id,
        physical_revision=header['physical_revision'], base_carrier_revision=header['base_carrier_revision'],
        subject_only=subject_only,_budget_max=min(MAX_SQL_PAYLOAD_BYTES,total_max-total))
    total+=current['transferred_bytes']
    domain=();head_rows=current['revisions'] or old['revisions']
    if head_rows:
        version=20 if current['revisions'] else 3;revision=head_rows[0][7]
        if type(revision) is not int or revision<=0:raise ValueError('actual source20 event head revision differs')
        domain_cols=('scope_sha256','position_id','native_event_id','head_version','head_revision','v19_revision',
            'v20_revision','input_version','v19_input_event_id','v20_input_event_id',
            'resolution_sha256','domain_sha256','domain_root','common_domain_root','event_domain_root')
        domain_budget=dict(bytes=0,maximum=min(32768,total_max-total))
        domain=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_head_domains_v1',columns=domain_cols,
            predicate='scope_sha256=? AND position_id=? AND native_event_id=? AND head_version=? AND head_revision=?',
            params=(scope_sha256,header['position_id'],event_id,version,revision),
            ordering=('native_event_id',),limit=1,row_cap=32768,budget=domain_budget)
        total+=domain_budget['bytes']
    inventory_budget=dict(bytes=0,maximum=min(MAX_SQL_PAYLOAD_BYTES,total_max-total))
    inventory=(_capture_source20_inventory_raw(conn,scope_sha256=scope_sha256,position_id=header['position_id'],_budget=inventory_budget)
        if include_inventory else None)
    if inventory is not None:total+=inventory['transferred_bytes']
    if total>total_max:raise ValueError('actual cumulative Source20 preparation budget exceeded')
    if (_read_actual_prefix_epoch_db(conn,header['entry_id'],scope_sha256,header['scope']['venue'],header['position_id'])!=prefix_epoch
            or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=schema_cookie):
        raise ValueError('actual prefix epoch or schema changed within snapshot')
    return dict(shared=shared, original_head=old, replay_head=current, event_domain=domain, inventory=inventory,
        prefix_epoch=prefix_epoch,schema_cookie=schema_cookie,preparation_budget_bytes=total)


def _validate_actual_backfilled_v19_head(snapshot, *, conn, runtime_scope, symbol, event_id,
        expected_row, expected_claim_extra):
    """Targeted replay from an actual immutable V19 head-to-DAG provenance edge."""
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    from trading.allocation_replay_basis_v1 import NodeReader,expand_event_replay_record_data
    from trading.original_position_identity import normalize_entry_position_identity
    p,db=_codec(),_db()
    claim_cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(claim_cols,snapshot['claim'][0][1::2])),
        runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    revcols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256','plan_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den','resolution_json')
    metacols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256')
    backcols=('scope_sha256','position_id','native_event_id','revision','entry_id','old_plan_sha256',
        'result_sha256','source_plan_sha256','event_record_sha256')
    normcols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
        'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root',
        'native_index_root','legacy_prefix_root','source_facts_root','publication_root','replay_policy_root','manifest_body')
    eventcols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
        'context_root','source_funding_root','native_index_root','event_body')
    def row(cols,values):
        if len(values)!=1 or len(values[0])!=len(cols)*2:raise ValueError('one actual typed backfill row required')
        return dict(zip(cols,values[0][1::2]))
    head=row(revcols,snapshot['revisions'][:1]);meta=row(metacols,snapshot['original_metadata'])
    linked=row(backcols,snapshot['backfill']);norm=row(normcols,snapshot['normalized_plan']);event=row(eventcols,snapshot['normalized_event'])
    if type(norm['manifest_body']) is not bytes or type(event['event_body']) is not bytes:
        raise ValueError('actual normalized V19 BLOBs required')
    manifest=db._batch_plan_json_db(norm['manifest_body'].decode('utf8'),262144)
    record=db._batch_plan_json_db(event['event_body'].decode('utf8'),262144)
    key=p.hash_text(head['plan_sha256']);scope=p.digest(runtime_scope);carrier=actual['carrier']
    if ((head['scope_sha256'],head['position_id'],head['native_event_id'])!=(scope,meta['position_id'],event_id)
            or (linked['scope_sha256'],linked['position_id'],linked['native_event_id'],linked['revision'])!=
                (scope,meta['position_id'],event_id,head['revision'])
            or linked['old_plan_sha256']!=key or linked['source_plan_sha256']!=key
            or linked['result_sha256']!=head['resolution_sha256']
            or linked['entry_id']!=carrier['entry_id'] or norm['plan_sha256']!=key
            or norm['source_plan_version']!=3 or norm['legacy_original_plan_sha256']!=key
            or manifest.get('source_plan_sha256')!=key or manifest.get('legacy_original_plan_sha256')!=key
            or event['event_record_sha256']!=linked['event_record_sha256']
            or p.digest(record)!=event['event_record_sha256']):
        raise ValueError('actual V19 head/backfill source edge differs')
    for field in metacols:
        if not _same_raw_snapshot(norm[field],meta[field]):
            raise ValueError('actual original/normalized V19 metadata differs')
    for field in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                  'source_facts_root','publication_root','replay_policy_root'):
        if norm[field]!=manifest.get(field):raise ValueError('actual original V19 manifest root differs')
    for field in ('basis_root','native_root','payment_root','request_root','resolution_root','legacy_root',
                  'context_root','source_funding_root','native_index_root','native_index'):
        if event[field]!=record.get(field):raise ValueError('actual original V19 event root differs')
    lookup=_ActualReplayNodeLookup(conn);reader=NodeReader(lookup)
    header=reader.value(dict(ref=manifest['header_root']));basis=reader.value(dict(ref=manifest['basis_root']))
    if (header['scope']!=runtime_scope or header['entry_id']!=carrier['entry_id'] or header['symbol']!=symbol
            or header['buy_time']!=actual['row']['buy_time'] or header['original_contracts']!=carrier['original_contracts']
            or header['contract_size']!=carrier['contract_size'] or _slot(header)!=tuple(meta[k] for k in
                ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))):
        raise ValueError('actual original V19 backfill generation differs')
    identity=normalize_entry_position_identity(actual['row'].get('entry_position_identity_v1'),
        entry_id=header['entry_id'],symbol=symbol+'/USDT:USDT',position_side='LONG',
        contract_size=header['contract_size'],filled_contracts=header['original_contracts'])
    if identity['position_id']!=meta['position_id'] or p.canonical(identity)!=p.canonical(basis['entry_identity']):
        raise ValueError('actual original V19 backfill entry identity differs')
    result=expand_event_replay_record_data(manifest,record,lookup)['result']
    compact=reader.value(dict(ref=record['resolution_root']))
    if (p.canonical(compact)!=p.canonical(db._batch_plan_json_db(head['resolution_json'],16384))
            or result is None or p.digest(result)!=head['resolution_sha256']
            or p.digest(_resolution_semantics(result))!=head['semantic_sha256']
            or result['status']!=head['resolution_status']
            or result['unresolved']['exact_cost']!=dict(num=head['unresolved_num'],den=head['unresolved_den'])):
        raise ValueError('actual original V19 backfill replay differs')
    rev=head['revision']
    if type(rev) is not int or rev<1:raise ValueError('actual original V19 revision differs')
    if rev==1:
        if head['previous_resolution_sha256'] is not None:raise ValueError('actual original first revision predecessor differs')
    else:
        if len(snapshot['revisions'])<2:raise ValueError('actual original revision predecessor absent')
        previous=dict(zip(revcols,snapshot['revisions'][1][1::2]))
        if (previous['revision'],previous['resolution_sha256'])!=(rev-1,head['previous_resolution_sha256']):
            raise ValueError('actual original revision predecessor differs')
    componentcols=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind',
        'exact_cost_num','exact_cost_den','component_json')
    components={x['consumer_id']:x for x in result['components']}
    if len(components)!=len(result['components']) or len(snapshot['components'])!=len(components):
        raise ValueError('actual original component count differs')
    for raw_component in snapshot['components']:
        item=dict(zip(componentcols,raw_component[1::2]));expected=components.pop(item['consumer_id'],None)
        if expected is None or p.canonical(db._batch_plan_json_db(item['component_json'],16384))!=p.canonical(expected):
            raise ValueError('actual original component DATA differs')
        cost=expected['exact_cost']
        if (item['scope_sha256'],item['position_id'],item['native_event_id'],item['revision'],item['consumer_kind'],
                item['exact_cost_num'],item['exact_cost_den']) != (scope,meta['position_id'],event_id,rev,
                expected['kind'],None if cost is None else cost['num'],None if cost is None else cost['den']):
            raise ValueError('actual original component projection differs')
    if components:raise ValueError('actual original component missing')
    return dict(actual=actual,head=dict(revision=rev,resolution_sha256=head['resolution_sha256'],
        semantic_sha256=head['semantic_sha256']),already_backfilled=True,manifest=manifest,record=record)


def _prepare_actual_original_head_backfill(snapshot, *, conn, runtime_scope, symbol, event_id, expected_row, expected_claim_extra):
    """Validate one real legacy head and source outside every SQL/State lock."""
    from trading.allocation_replay_basis_v1 import prepare_original_event_basis_data
    from trading.original_position_identity import normalize_entry_position_identity
    db,p=_db(),_codec()
    expected={'claim','inputs','suppressions','revisions','components','orphan_components','plan',
        'backfill','original_metadata','normalized_plan','normalized_event','input_backfill','input_original_metadata',
        'input_normalized_plan','input_normalized_event','transferred_bytes'}
    if (type(snapshot) is not dict or set(snapshot)!=expected or len(snapshot['claim'])!=1 or not snapshot['revisions']):
        raise ValueError('one actual original head/plan snapshot required')
    if snapshot['backfill']:
        return _validate_actual_backfilled_v19_head(snapshot,conn=conn,runtime_scope=runtime_scope,
            symbol=symbol,event_id=event_id,expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    if len(snapshot['plan'])!=1:
        raise ValueError('actual original unbackfilled plan is absent')
    claim_cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(claim_cols,snapshot['claim'][0][1::2])),
        runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
    row=snapshot['plan'][0]
    if type(row) is not tuple or len(row)!=2*len(cols):raise ValueError('actual typed old plan row required')
    original=dict(zip(cols,row[1::2]));key=p.hash_text(original['plan_sha256'])
    raw_plan=db._batch_plan_json_db(original['plan_json'],8388608)
    # Exactly ONE selected original event is replayed by the genuine shared
    # validator; every other event remains unqualified DATA.
    basis=prepare_original_event_basis_data(raw_plan,(event_id,));plan=basis.plan;h=plan['header']
    if (p.digest(plan)!=key or p.digest(_plan_semantics(plan))!=original['semantic_sha256']
            or tuple(original[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=_slot(h)
            or original['physical_set_sha256']!=h['physical_set_sha256']
            or original['bookings_sha256']!=h['initial_bookings_sha256'] or original['events_sha256']!=h['initial_events_sha256']):
        raise ValueError('actual original plan identity/slot/source differs')
    p.hash_text(original['claim_sha256']);carrier=actual['carrier']
    if (h['scope']!=runtime_scope or h['entry_id']!=carrier['entry_id'] or h['symbol']!=symbol
            or h['buy_time']!=actual['row']['buy_time'] or h['original_contracts']!=carrier['original_contracts']
            or h['contract_size']!=carrier['contract_size']):
        raise ValueError('historical head is from another actual position generation')
    identity=normalize_entry_position_identity(actual['row'].get('entry_position_identity_v1'),
        entry_id=h['entry_id'],symbol=symbol+'/USDT:USDT',position_side='LONG',
        contract_size=h['contract_size'],filled_contracts=h['original_contracts'])
    if p.canonical(identity)!=p.canonical(plan['source_facts']['entry_identity']) or identity['position_id']!=h['position_id']:
        raise ValueError('actual entry/PID identity differs from historical head')
    data=dict(revisions=snapshot['revisions'],components=snapshot['components'],orphan_components=snapshot['orphan_components'])
    head,result=_validate_retained_original_head_raw(event_id,data,scope=p.digest(runtime_scope),pid=h['position_id'],
        plans={key:plan},cache=_new_read_cache())
    if head is None or p.canonical(result)!=p.canonical(basis.results[event_id]):
        raise ValueError('selected replay differs from actual retained head and components')
    return dict(actual=actual,plan=raw_plan,basis=basis,head=head,source_plan_sha256=key,already_backfilled=False)

def _capture_allocation_raw_snapshot(conn, plan, *, symbol, candidate_plan_key, scope_sha256=None,
        _budget_max=MAX_SQL_PAYLOAD_BYTES, _defer_prefix_bodies=False, _actual_prefix_base=None):
    """Capture actual SQL preimage. Private DATA only; never a caller capability."""
    import sqlite3
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    db,p=_db(),_codec()
    if type(conn) is not sqlite3.Connection or not conn.in_transaction or type(_defer_prefix_bodies) is not bool:
        raise ValueError('actual connection and one read snapshot required')
    if type(_budget_max) is not int or not 131072<=_budget_max<=MAX_SQL_PAYLOAD_BYTES:
        raise ValueError('actual bounded allocation snapshot budget required')
    h=plan['header'];scope=p.digest(h['scope']) if scope_sha256 is None else p.hash_text(scope_sha256);budget=dict(bytes=0,maximum=_budget_max)
    def read(table,columns,where,params,order,limit,row_cap):
        return _bounded_raw_snapshot_rows(conn,table=table,columns=columns,predicate=where,
            params=params,ordering=order,limit=limit,row_cap=row_cap,budget=budget)
    claim_cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt',
        'position_type','leverage','state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed',
        'extra_json','opened_at')
    # H10's genuine selector proves each SQL type/byte bound before transfer.
    # Reserve its complete 128-KiB ceiling before the actual selector call.
    if budget['maximum']-budget['bytes'] < 131072:
        raise ValueError('actual claim exceeds remaining SQL snapshot budget')
    budget['bytes'] += 131072
    claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
    if len(claims)!=1:raise ValueError('actual cash claim absent/conflicting')
    claim=tuple(_typed_sql_row(tuple(row[key] for key in claim_cols)) for row in claims)
    trade_cols=('id',)+TRADE_FIELDS
    trades=read('trades',trade_cols,'entry_id=?',(h['entry_id'],),('id',),128,16384)
    event_cols=('committed_record_id','scope_sha256','venue','position_id','event_id','entry_id','symbol',
        'position_type','settle_time_ms','signed_cost_decimal','native_payment_sha256','canonical_payload_sha256',
        'policy_id','disposition','allocation_consumer_id','trade_id','batch_sha256','source_facts_sha256',
        'activity_facts_sha256','observation_lower_ms','observation_upper_ms')
    if _actual_prefix_base is not None:
        if (h['schema']!=20 or not _defer_prefix_bodies or type(_actual_prefix_base) is not dict
                or type(_actual_prefix_base.get('events')) is not tuple):
            raise ValueError('actual paged original prefix base required')
        events=_actual_prefix_base['events']
    else:
        events=read('futrend_position_cash_events_v1',event_cols,
            '(scope_sha256=? AND venue=? AND position_id=?) OR entry_id=?',
            (scope,h['scope']['venue'],h['position_id'],h['entry_id']),('committed_record_id',),500,4096)
    descriptors={};legacy_plan_cache={};descriptor_keys=set()
    for row in (() if _actual_prefix_base is not None and 'descriptor_keys' in _actual_prefix_base else events):
        event=dict(zip(event_cols,row[1::2]));batch=p.hash_text(event['batch_sha256'])
        descriptor_keys.add(batch)
        if not _defer_prefix_bodies and batch not in descriptors:
            descriptors[batch]=db._read_futrend_cash_descriptor_raw_db(conn,batch,budget=budget,plan_cache=legacy_plan_cache)
    old_cols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'physical_set_sha256','plan_sha256')
    old=read('futrend_cash_batch_selection_v1',old_cols,
        'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?',
        _slot(h),('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'),1,4096)
    replacement=();old_plan=None;replacement_plan=None
    if old:
        old_key=p.hash_text(dict(zip(old_cols,old[0][1::2]))['plan_sha256'])
        if not _defer_prefix_bodies and old_key not in legacy_plan_cache:
            legacy_plan_cache[old_key]=db._read_futrend_cash_batch_plan_raw_db(conn,old_key,budget=budget)
        if not _defer_prefix_bodies:old_plan=legacy_plan_cache[old_key]
        replacement_cols=('old_plan_sha256','new_plan_sha256','scope_sha256','entry_id','position_id',
            'physical_revision','base_carrier_revision','physical_set_sha256')
        replacement=read('futrend_cash_orphan_replacements_v1',replacement_cols,'old_plan_sha256=?',
            (old_key,),('old_plan_sha256',),1,4096)
        if replacement:
            replacement_key=p.hash_text(dict(zip(replacement_cols,replacement[0][1::2]))['new_plan_sha256'])
            if not _defer_prefix_bodies and replacement_key not in legacy_plan_cache:
                legacy_plan_cache[replacement_key]=db._read_futrend_cash_batch_plan_raw_db(conn,replacement_key,budget=budget)
            if not _defer_prefix_bodies:replacement_plan=legacy_plan_cache[replacement_key]
    if h['schema']==20:
        # Source20 carries complete native inventory but intentionally no eager
        # all-event output list. Per-head V19/V20 reads are paged separately.
        schema19=None
    else:
        ids=tuple(x['native']['event_id'] for x in plan['payments'])
        schema19=_capture_schema19_scoped_rows(conn,h,ids,candidate_plan_key,budget)
    result=dict(schema=1,claim=claim,trades=trades,events=events,descriptors=descriptors,
        legacy_selection=old,legacy_plan=old_plan,legacy_replacement=replacement,
        legacy_replacement_plan=replacement_plan,schema19=schema19,transferred_bytes=budget['bytes'])
    if _defer_prefix_bodies:
        result['descriptor_keys']=(_actual_prefix_base['descriptor_keys']
            if _actual_prefix_base is not None and 'descriptor_keys' in _actual_prefix_base else tuple(sorted(descriptor_keys)))
    if _actual_prefix_base is not None and 'event_sequence' in _actual_prefix_base:
        result['event_sequence']=_actual_prefix_base['event_sequence']
    if _actual_prefix_base is not None and _actual_prefix_base.get('claim') is not None:
        for key in ('claim','trades','legacy_selection','legacy_replacement'):
            if not _same_raw_snapshot(result[key],_actual_prefix_base[key]):
                raise ValueError('actual paged prefix static preimage changed; retry')
    return result


def _validate_retained_original_plan_raw(key,rows):
    """One original schema19 plan row, preserving the existing full validator."""
    p,db=_codec(),_db()
    plan_cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','plan_json')
    def decode(columns,row):
        if type(row) is not tuple or len(row)!=2*len(columns):raise ValueError('actual typed SQL projection differs')
        return dict(zip(columns,row[1::2]))
    if not rows:
        return None
    if len(rows)!=1:raise ValueError('actual immutable Plan3 absent/ambiguous')
    raw=decode(plan_cols,rows[0]);actual=p.validate_plan(db._batch_plan_json_db(raw['plan_json'],8388608));h=actual['header']
    if (raw['plan_sha256']!=key or p.digest(actual)!=key or p.digest(_plan_semantics(actual))!=raw['semantic_sha256']
            or tuple(raw[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=_slot(h)
            or raw['physical_set_sha256']!=h['physical_set_sha256'] or raw['bookings_sha256']!=h['initial_bookings_sha256']
            or raw['events_sha256']!=h['initial_events_sha256']):
        raise ValueError('actual Plan3 row/hash/slot differs')
    p.hash_text(raw['claim_sha256']);return actual


def _validate_retained_original_head_raw(event,data,*,scope,pid,plans,cache):
    """Original head, predecessor, coupled result and actual components DATA."""
    p,db=_codec(),_db()
    revision_cols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256',
        'plan_sha256','claim_sha256','resolution_status','resolution_sha256','semantic_sha256',
        'unresolved_num','unresolved_den','resolution_json')
    component_cols=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind',
        'exact_cost_num','exact_cost_den','component_json')
    def decode(columns,row):
        if type(row) is not tuple or len(row)!=2*len(columns):raise ValueError('actual typed SQL projection differs')
        return dict(zip(columns,row[1::2]))
    if data['orphan_components']:
        raise ValueError('actual component without matching revision exists')
    rows=data['revisions']
    if not rows:
        if data['components']:raise ValueError('components without actual revision')
        return None,None
    raw=decode(revision_cols,rows[0]);rev=raw['revision'];p.integer(rev,1)
    sha=p.hash_text(raw['resolution_sha256']);sem=p.hash_text(raw['semantic_sha256']);previous=raw['previous_resolution_sha256']
    source=plans[raw['plan_sha256']]
    if source is None:raise ValueError('actual revision source Plan3 is absent')
    if p.digest(source['header']['scope'])!=scope or source['header']['position_id']!=pid:
        raise ValueError('coupled revision belongs to another original source scope')
    payments=[x for x in source['payments'] if x['native']['event_id']==event]
    compact=db._batch_plan_json_db(raw['resolution_json'],16384)
    if len(payments)!=1 or p.canonical(payments[0]['resolution'])!=p.canonical(compact):
        raise ValueError('actual coupled revision reference is not immutable SourcePlan3 payment')
    result=_expanded_payment(source,payments[0],raw['plan_sha256'],cache)
    if (result is None or p.digest(result)!=sha or p.digest(_resolution_semantics(result))!=sem
            or result['status']!=raw['resolution_status']
            or result['unresolved']['exact_cost']!=dict(num=raw['unresolved_num'],den=raw['unresolved_den'])):
        raise ValueError('actual complete coupled replay/hash/operands differ')
    if rev==1:
        if previous is not None:raise ValueError('actual first allocation predecessor differs')
    else:
        if len(rows)!=2:raise ValueError('actual coupled predecessor absent')
        prior=decode(revision_cols,rows[1])
        if (prior['revision'],prior['resolution_sha256'])!=(rev-1,previous):raise ValueError('actual coupled predecessor differs')
    expected={x['consumer_id']:x for x in result['components']}
    if len(data['components'])!=len(expected):raise ValueError('actual complete coupled component count differs')
    for component_row in data['components']:
        item=decode(component_cols,component_row);component=db._batch_plan_json_db(item['component_json'],16384)
        cid=item['consumer_id'];cost=component['exact_cost']
        if (cid not in expected or p.canonical(expected.pop(cid))!=p.canonical(component)
                or component['kind']!=item['consumer_kind']
                or (item['exact_cost_num'],item['exact_cost_den'])!=(None if cost is None else cost['num'],None if cost is None else cost['den'])):
            raise ValueError('actual coupled component body/column operands differ')
    if expected:raise ValueError('actual coupled component absent')
    return dict(revision=rev,resolution_sha256=sha,semantic_sha256=sem),result


def _validate_schema19_raw_snapshot(snapshot, header):
    """Replay genuine bounded retained plan/head/component DATA outside SQL transactions."""
    p,db=_codec(),_db();scope=p.digest(header['scope']);pid=header['position_id']
    selection_cols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_plan_sha256')
    def decode(columns,row):
        if type(row) is not tuple or len(row)!=2*len(columns):raise ValueError('actual typed SQL projection differs')
        return dict(zip(columns,row[1::2]))
    plans={key:_validate_retained_original_plan_raw(key,rows) for key,rows in snapshot['plans'].items()}
    selection_rows=snapshot['selection'];selection=None
    if selection_rows:
        current=decode(selection_cols,selection_rows[0]);rev=current['selection_revision'];key=current['plan_sha256']
        p.integer(rev,1);p.hash_text(key)
        if rev==1:
            if current['previous_plan_sha256'] is not None or len(selection_rows)!=1:raise ValueError('invalid first actual Plan3 selection')
        else:
            if len(selection_rows)!=2:raise ValueError('actual Plan3 selection predecessor absent')
            prior=decode(selection_cols,selection_rows[1])
            if (prior['selection_revision']!=rev-1 or prior['plan_sha256']!=current['previous_plan_sha256']
                    or prior['legacy_plan_sha256']!=current['legacy_plan_sha256']):raise ValueError('actual Plan3 selection chain differs')
        actual=plans[key]
        if actual is None:raise ValueError('actual selected Plan3 is absent')
        if _slot(actual['header'])!=_slot(header) or actual['header']['physical_set_sha256']!=header['physical_set_sha256']:
            raise ValueError('active Plan3 is from another physical generation')
        legacy=current['legacy_plan_sha256']
        if legacy is not None:p.hash_text(legacy)
        selection=dict(revision=rev,plan_sha256=key,previous_plan_sha256=current['previous_plan_sha256'],legacy_plan_sha256=legacy)
        selection['selection_sha256']=p.digest(selection)
    cache=_new_read_cache()
    revisions={event:_validate_retained_original_head_raw(event,data,scope=scope,pid=pid,plans=plans,cache=cache)[0]
        for event,data in snapshot['events'].items()}
    return dict(selection=selection,revisions=revisions,plans=plans)


def _actual_legacy_plan_projection_data(plan):
    """One bounded DATA projection of an already original-validated plan."""
    p=_codec()
    if type(plan) is not dict:raise ValueError('actual validated original legacy plan required')
    return dict(header=deepcopy(plan['header']),descriptor=p.batch_descriptor(plan),
        pending_order_ids=sorted({item['order_id'] for item in plan['fragments'] if not item['committed_at_plan_start']}))


def _actual_legacy_orphan_parts_data(snapshot,plan,old_projection,replacement_projection):
    """Original orphan slot/output DATA checks shared by both prefix paths."""
    p=_codec();h=plan['header'];old=snapshot['legacy_selection'];legacy=None
    if old:
        row=old[0][1::2];physical,key=row[-2:]
        if physical!=h['physical_set_sha256']:raise ValueError('actual original orphan slot differs from Plan3 physical set')
        if type(old_projection) is not dict:raise ValueError('actual original selected orphan is absent')
        legacy=key;active=old_projection;replacements=snapshot['legacy_replacement']
        if replacements:
            edge=replacements[0][1::2];new_key=edge[1]
            if tuple(edge[2:])!=(*_slot(old_projection['header']),old_projection['header']['physical_set_sha256']):
                raise ValueError('orphan replacement does not bind its exact original slot')
            if (type(replacement_projection) is not dict or old_projection['header']['schema']!=1
                    or replacement_projection['header']['schema']!=2
                    or _slot(old_projection['header'])!=_slot(replacement_projection['header'])
                    or old_projection['header']['physical_set_sha256']!=replacement_projection['header']['physical_set_sha256']):
                raise ValueError('actual orphan replacement does not preserve physical slot')
            legacy=new_key;active=replacement_projection
        elif replacement_projection is not None:
            raise ValueError('unexpected actual orphan replacement projection')
        if (active['header']['schema'] not in (1,2)
                or active['header']['initial_bookings_sha256']!=h['initial_bookings_sha256']
                or active['header']['initial_events_sha256']!=h['initial_events_sha256']):
            raise ValueError('partially adopted legacy slot requires its own real resolution')
        batch=active['descriptor']['batch_sha256']
        if any(item['batch_sha256']==batch for item in plan['legacy_prefix']['events']):
            raise ValueError('legacy selected batch has real outputs; not an orphan')
        orders=set(active['pending_order_ids'])
        if any(item['exchange_order_id'] in orders for item in plan['legacy_prefix']['bookings']):
            raise ValueError('legacy selected plan already produced an actual trade')
    elif old_projection is not None or replacement_projection is not None:
        raise ValueError('unexpected original orphan plan projections')
    return legacy


def _actual_legacy_orphan_key(snapshot,plan):
    """Shared original actual legacy-orphan validation, outside SQL locks."""
    db=_db();old=snapshot['legacy_selection'];old_projection=replacement_projection=None
    if old:
        key=old[0][-1]
        old_plan=db._validate_futrend_cash_batch_plan_raw_db(key,snapshot['legacy_plan'])
        if old_plan is None:raise ValueError('actual original selected orphan is absent')
        old_projection=_actual_legacy_plan_projection_data(old_plan);replacements=snapshot['legacy_replacement']
        if replacements:
            edge=replacements[0][1::2];new_key=edge[1]
            replacement=db._validate_futrend_cash_batch_plan_raw_db(new_key,snapshot['legacy_replacement_plan'])
            if replacement is not None:replacement_projection=_actual_legacy_plan_projection_data(replacement)
    return _actual_legacy_orphan_parts_data(snapshot,plan,old_projection,replacement_projection)


def _prepare_raw_plan_selection(snapshot,plan,validated,expected):
    """Compute selection only from validated actual snapshot; no SQL writes."""
    p,db=_codec(),_db();h=plan['header'];head=validated['selection']
    if p.canonical(head)!=p.canonical(expected):raise ValueError('actual Plan3 selection CAS changed')
    legacy=_actual_legacy_orphan_key(snapshot,plan)
    if head is not None and head['legacy_plan_sha256']!=legacy:
        raise ValueError('actual original orphan selection changed after Plan3 selection')
    semantic=p.digest(_plan_semantics(plan))
    if head is not None:
        old_plan=validated['plans'][head['plan_sha256']]
        if p.digest(_plan_semantics(old_plan))==semantic:
            return dict(head=head,selected=old_plan,append=False,insert_plan=False,legacy=legacy)
    key=p.digest(plan);existing=validated['plans'].get(key)
    if existing is not None and p.canonical(existing)!=p.canonical(plan):
        raise ValueError('actual immutable Plan3 differs from prepared plan')
    revision=1 if head is None else head['revision']+1
    selected=dict(revision=revision,plan_sha256=key,previous_plan_sha256=None if head is None else head['plan_sha256'],legacy_plan_sha256=legacy)
    selected['selection_sha256']=p.digest(selected)
    return dict(head=selected,selected=plan,append=True,insert_plan=existing is None,legacy=legacy)


def _prepare_raw_payment_rows(snapshot,selected,validated,expected_revisions,claim_sha):
    """Prepare original exact input and coupled revision rows outside SQL locks."""
    from datetime import datetime,timezone
    from trading.funding_allocation_v3_r1 import decimal_fraction,pack,rational
    p,db=_codec(),_db();h=selected['header'];scope=p.digest(h['scope']);key=p.digest(selected)
    ids={x['native']['event_id'] for x in selected['payments']}
    if type(expected_revisions) is not dict or set(expected_revisions)!=ids:
        raise ValueError('complete actual revision heads required')
    if ids!=set(snapshot['schema19']['events']):raise ValueError('selected payment snapshot differs')
    cache=_new_read_cache();states={};revisions={};inserts=[];suppression_inserts=[];revision_inserts=[];component_inserts=[]
    input_cols=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms','settlement_economic_day',
        'signed_cost_num','signed_cost_den','native_payment_sha256','first_plan_sha256',
        'legacy_event_record_id','input_state','scalar_basis','source_witness_state')
    suppression_cols=('scope_sha256','position_id','native_event_id','legacy_event_record_id','legacy_payload_sha256','first_plan_sha256')
    for payment in selected['payments']:
        n=payment['native'];event=n['event_id'];subject=(scope,h['position_id'],event);raw=snapshot['schema19']['events'][event]
        exact=pack(decimal_fraction(n['cost_usdt']))
        stamp=datetime.fromtimestamp(n['settle_time_ms']//1000,timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
        day=db.utc_to_local_date_str(stamp)
        if type(day) is not str or len(day)!=10:raise ValueError('actual original settlement calendar unavailable')
        legacy=payment['legacy_locked_event'];legacy_id=None if legacy is None else legacy['committed_record_id']
        state='exact_unprojected' if legacy is None else 'legacy_suppressed'
        expected=(h['entry_id'],n['settle_time_ms'],day,exact['num'],exact['den'],n['native_row_sha256'],legacy_id,state)
        if raw['inputs']:
            row=dict(zip(input_cols,raw['inputs'][0][1::2]))
            if tuple(row[x] for x in input_cols[3:9])!=expected[:6]:raise ValueError('actual native exact input conflicts; no rewrite')
            first=p.hash_text(row['first_plan_sha256'])
            if len(snapshot['schema19']['lineage'].get(first,()))!=1:raise ValueError('actual first Plan3 lineage row is missing')
            if row['legacy_event_record_id'] is not None and row['legacy_event_record_id']!=legacy_id:
                raise ValueError('actual initial legacy payment disappeared or changed')
            if (row['scalar_basis'],row['source_witness_state'])!=('ccxt_decoded_normalized_no_wire_witness','absent'):
                raise ValueError('actual normalized amount basis/witness differs')
            if row['input_state'] not in ('exact_unprojected','legacy_suppressed'):raise ValueError('actual native exact input state differs')
        else:
            inserts.append((*subject,*expected[:6],key,legacy_id,state,'ccxt_decoded_normalized_no_wire_witness','absent'))
        suppression=raw['suppressions']
        if legacy is None:
            if suppression:raise ValueError('immutable actual legacy suppression lost its real event')
        else:
            pair=(legacy_id,legacy['canonical_payload_sha256'])
            if suppression:
                row=dict(zip(suppression_cols,suppression[0][1::2]))
                if (row['legacy_event_record_id'],row['legacy_payload_sha256'])!=pair:
                    raise ValueError('actual legacy suppression conflicts with its original record')
                p.hash_text(row['first_plan_sha256'])
            else:suppression_inserts.append((*subject,*pair,key))
        states[event]=state
        head=validated['revisions'][event]
        if p.canonical(head)!=p.canonical(expected_revisions[event]):raise ValueError('actual allocation-revision CAS changed')
        if legacy is not None:
            revisions[event]=dict(status='legacy_suppressed',historical_revision=head);continue
        result=_expanded_payment(selected,payment,key,cache);semantic=p.digest(_resolution_semantics(result))
        if head is not None and head['semantic_sha256']==semantic:
            revisions[event]=head;continue
        total=sum((rational(x['exact_cost']) for x in result['components'] if x['exact_cost'] is not None),Fraction(0))
        remainder=rational(result['unresolved']['exact_cost'])
        if total+remainder!=rational(result['native_cash']['exact_signed_cost']):raise ValueError('exact allocation does not conserve F')
        rev=1 if head is None else head['revision']+1;sha=p.digest(result);unresolved=result['unresolved']['exact_cost']
        revision_inserts.append((*subject,rev,None if head is None else head['resolution_sha256'],key,claim_sha,
            result['status'],sha,semantic,unresolved['num'],unresolved['den'],p.canonical(payment['resolution'],16384).decode('utf8')))
        for component in result['components']:
            cost=component['exact_cost']
            component_inserts.append((*subject,rev,component['consumer_id'],component['kind'],
                None if cost is None else cost['num'],None if cost is None else cost['den'],p.canonical(component,16384).decode('utf8')))
        revisions[event]=dict(revision=rev,resolution_sha256=sha,semantic_sha256=semantic)
    return dict(native_input_states=states,revisions=revisions,inputs=inserts,suppressions=suppression_inserts,
        revision_rows=revision_inserts,component_rows=component_inserts)


def _same_raw_snapshot(left,right,_seen=None):
    """Compare exact typed SQL DATA once per shared immutable object pair."""
    if type(left) is not type(right):return False
    if type(left) in (tuple,list,dict):
        if _seen is None:_seen=set()
        pair=(id(left),id(right))
        if pair in _seen:return True
        _seen.add(pair)
        if type(left) is dict:
            return set(left)==set(right) and all(_same_raw_snapshot(left[k],right[k],_seen) for k in left)
        return len(left)==len(right) and all(_same_raw_snapshot(x,y,_seen) for x,y in zip(left,right))
    if type(left) in (str,int,float,bool,bytes,type(None)):return left==right
    raise ValueError('unexpected type in bounded actual SQL snapshot')


def _typed_sql_row(values):
    result=[]
    for value in values:
        kind={type(None):'null',int:'integer',float:'real',str:'text',bytes:'blob'}.get(type(value))
        if kind is None:raise ValueError('unexpected prepared SQL scalar')
        result.extend((kind,value))
    return tuple(result)


def _check_retention_raw_postimage(before,after,selection,prepared,plan_row,selection_row):
    """Verify exact actual rows after INSERT without resolver or original-source I/O."""
    for name in ('claim','trades','events','descriptors','legacy_selection','legacy_plan',
            'legacy_replacement','legacy_replacement_plan'):
        if not _same_raw_snapshot(before[name],after[name]):raise ValueError('actual claim or immutable prefix changed during retention')
    a,b=before['schema19'],after['schema19']
    expected_selection=(_typed_sql_row(selection_row),)+a['selection'][:1] if selection_row is not None else a['selection']
    if not _same_raw_snapshot(expected_selection,b['selection']):raise ValueError('actual selection postimage differs')
    old_plans=a['plans'];new_key=None if plan_row is None else plan_row[0]
    for key,rows in b['plans'].items():
        if key==new_key:
            expected=(_typed_sql_row(plan_row),)
        else:
            if key not in old_plans:raise ValueError('unexpected actual postimage plan reference')
            expected=old_plans[key]
        if not _same_raw_snapshot(rows,expected):raise ValueError('actual immutable plan postimage differs')
    inserted_inputs={x[2]:x for x in prepared['inputs']}
    inserted_suppressions={x[2]:x for x in prepared['suppressions']}
    inserted_revisions={x[2]:x for x in prepared['revision_rows']}
    inserted_components={}
    for row in prepared['component_rows']:inserted_components.setdefault(row[2],[]).append(row)
    if set(a['events'])!=set(b['events']):raise ValueError('actual postimage event keys differ')
    for event,old in a['events'].items():
        actual=b['events'][event]
        if actual['orphan_components'] or old['orphan_components']:
            raise ValueError('actual orphan allocation component exists')
        inputs=(_typed_sql_row(inserted_inputs[event]),) if event in inserted_inputs else old['inputs']
        suppressions=(_typed_sql_row(inserted_suppressions[event]),) if event in inserted_suppressions else old['suppressions']
        if not _same_raw_snapshot(inputs,actual['inputs']) or not _same_raw_snapshot(suppressions,actual['suppressions']):
            raise ValueError('actual native input or legacy suppression postimage differs')
        if event in inserted_revisions:
            revisions=(_typed_sql_row(inserted_revisions[event]),)+old['revisions'][:1]
            components=tuple(_typed_sql_row(x) for x in sorted(inserted_components.get(event,[]),key=lambda x:x[4]))
        else:revisions=old['revisions'];components=old['components']
        if not _same_raw_snapshot(revisions,actual['revisions']) or not _same_raw_snapshot(components,actual['components']):
            raise ValueError('actual coupled revision/component postimage differs')
    for key,rows in b['lineage'].items():
        expected=a['lineage'].get(key)
        if expected is None and (key==new_key or old_plans.get(key)):
            expected=(_typed_sql_row((key,)),)
        if expected is None or not _same_raw_snapshot(rows,expected):raise ValueError('actual first-plan lineage postimage differs')


def _bind_actual_allocation_state_guard():
    """Bind the actual source-compiled State method and real contextlib wrapper."""
    import abc,ast,contextlib,sys
    from types import CodeType,FunctionType
    from bot_utils.trade_state import TradeState
    from trading.futrend_cash_allocation_plan_v3 import _read_compiled_owner,_code_matches_fresh_compile,_plain_defaults_same
    module=sys.modules.get('bot_utils.trade_state')
    if module is None or getattr(module,'TradeState',None) is not TradeState:
        raise ValueError('actual TradeState owner required')
    wrapper=TradeState.__dict__.get('futrend_allocation_write_guard')
    if type(wrapper) is not FunctionType or wrapper.__closure__ is None or len(wrapper.__closure__)!=1:
        raise ValueError('actual original State allocation context wrapper required')
    actual=wrapper.__closure__[0].cell_contents
    if (type(actual) is not FunctionType or getattr(wrapper,'__wrapped__',None) is not actual
            or actual.__globals__ is not vars(module) or actual.__closure__ is not None
            or actual.__module__!='bot_utils.trade_state'
            or actual.__qualname__!='TradeState.futrend_allocation_write_guard'
            or actual.__defaults__ is not None or actual.__kwdefaults__ is not None):
        raise ValueError('actual State allocation guard body/owner differs')
    source_path,source_bytes,codes,_=_read_compiled_owner(module);classes=codes.get('TradeState',[])
    if len(classes)!=1:raise ValueError('unique actual TradeState class source required')
    expected=[x for x in classes[0].co_consts if type(x) is CodeType and x.co_name=='futrend_allocation_write_guard']
    if len(expected)!=1 or not _code_matches_fresh_compile(actual.__code__,expected[0]):
        raise ValueError('actual State allocation guard differs from fresh source')
    # Reservation only excludes mutations if the actual ordinary State entrypoints
    # are the freshly compiled methods which contain the reservation checks.
    tree=ast.parse(source_bytes,filename=str(source_path));class_nodes=[x for x in tree.body if isinstance(x,ast.ClassDef) and x.name=='TradeState']
    if len(class_nodes)!=1:raise ValueError('unique State class declaration required')
    state_names=('add','update','update_many','remove','release_claim_if_absent',
        '_registry_upsert_current','_retry_registry_pending_serialized','_resync_registry',
        '_persist_snapshot','_snapshot_locked','flush_pending','_mark_registry_pending',
        '_clear_registry_success_locked','prepare_futrend_cash_commit',
        'supersede_futrend_cash_orphan','discard_futrend_cash_commit',
        'clear_futrend_zero_terminal_intent','clear_futrend_locally_unsent_full_intent',

        '_clear_futrend_physical_intent','retire_futrend_completed_cash_batch')
    checked=[]
    for name in state_names:
        fn=TradeState.__dict__.get(name)
        declarations=[x for x in class_nodes[0].body if isinstance(x,ast.FunctionDef) and x.name==name]
        expected_code=[x for x in classes[0].co_consts if type(x) is CodeType and x.co_name==name]
        if (type(fn) is not FunctionType or fn.__globals__ is not vars(module) or fn.__closure__ is not None
                or len(declarations)!=1 or len(expected_code)!=1
                or not _code_matches_fresh_compile(fn.__code__,expected_code[0])):
            raise ValueError('actual State mutation/IO entrypoint differs from source')
        declaration=declarations[0]
        defaults=tuple(ast.literal_eval(x) for x in declaration.args.defaults) if declaration.args.defaults else None
        kwdefaults={x.arg:ast.literal_eval(v) for x,v in zip(declaration.args.kwonlyargs,declaration.args.kw_defaults) if v is not None}
        if not _plain_defaults_same(fn.__defaults__,defaults) or not _plain_defaults_same(fn.__kwdefaults__,kwdefaults or None):
            raise ValueError('actual State mutation/IO entrypoint defaults differ')
        checked.append((name,fn,fn.__code__,deepcopy(fn.__defaults__),deepcopy(fn.__kwdefaults__)))
    factory=contextlib.contextmanager
    _,_,stdlib_codes,_=_read_compiled_owner(contextlib);factory_source=stdlib_codes.get('contextmanager',[])
    if (type(factory) is not FunctionType or factory.__globals__ is not vars(contextlib)
            or len(factory_source)!=1 or not _code_matches_fresh_compile(factory.__code__,factory_source[0])
            or wrapper.__globals__ is not vars(contextlib)
            or wrapper.__code__ not in tuple(x for x in factory.__code__.co_consts if type(x) is CodeType)):
        raise ValueError('actual original contextmanager factory/wrapper differs')
    # State methods use @contextmanager for the IO drain: bind the actual
    # runtime manager implementation, not only the wrapper code object.
    manager=contextlib._GeneratorContextManager;base=contextlib._GeneratorContextManagerBase
    metaclass=abc.ABCMeta
    if (type(metaclass) is not type or metaclass.__module__!='abc' or metaclass.__qualname__!='ABCMeta'
            or metaclass.__bases__!=(type,) or abc.__spec__.origin!='frozen'
            or type(manager) is not metaclass or type(base) is not type
            or manager.__bases__!=(base,contextlib.AbstractContextManager,contextlib.ContextDecorator)
            or base.__bases__!=(object,)):
        raise ValueError('actual standard context manager class owners differ')
    # CPython 3.12 loads abc as a frozen stdlib module. Its real __new__ code
    # is checked against the fresh actual abc.py compile with only the known
    # frozen filename normalized; no ABC instance or code is executed here.
    abc_path,_,abc_codes,_=_read_compiled_owner(abc)
    abc_classes=abc_codes.get('ABCMeta',[]);descriptor=metaclass.__dict__.get('__new__')
    abc_new=descriptor.__func__ if type(descriptor) is staticmethod else None
    if (len(abc_classes)!=1 or type(abc_new) is not FunctionType or abc_new.__globals__ is not vars(abc)
            or abc_new.__code__.co_filename!='<frozen abc>' or abc_new.__closure__ is None
            or len(abc_new.__closure__)!=1 or abc_new.__closure__[0].cell_contents is not metaclass):
        raise ValueError('actual frozen ABCMeta constructor owner differs')
    abc_expected=[x for x in abc_classes[0].co_consts if type(x) is CodeType and x.co_name=='__new__']
    if len(abc_expected)!=1 or not _code_matches_fresh_compile(
            abc_new.__code__.replace(co_filename=str(abc_path)),abc_expected[0]):
        raise ValueError('actual frozen ABCMeta constructor differs from stdlib source')
    context_methods=[]
    for owner,class_name,name in ((base,'_GeneratorContextManagerBase','__init__'),
            (manager,'_GeneratorContextManager','__enter__'),(manager,'_GeneratorContextManager','__exit__')):
        candidates=stdlib_codes.get(class_name,[])
        if len(candidates)!=1:raise ValueError('unique standard context manager class source required')
        original=[x for x in candidates[0].co_consts if type(x) is CodeType and x.co_name==name]
        fn=owner.__dict__.get(name)
        if (type(fn) is not FunctionType or fn.__globals__ is not vars(contextlib)
                or len(original)!=1 or not _code_matches_fresh_compile(fn.__code__,original[0])):
            raise ValueError('actual context manager lifecycle differs from source')
        context_methods.append((owner,name,fn,fn.__code__))
    order_wrapper=TradeState.__dict__.get('registry_order_guard')
    if type(order_wrapper) is not FunctionType or order_wrapper.__closure__ is None or len(order_wrapper.__closure__)!=1:
        raise ValueError('actual registry-order reservation wrapper required')
    order_body=order_wrapper.__closure__[0].cell_contents
    order_source=[x for x in classes[0].co_consts if type(x) is CodeType and x.co_name=='registry_order_guard']
    if (type(order_body) is not FunctionType or order_body.__globals__ is not vars(module)
            or getattr(order_wrapper,'__wrapped__',None) is not order_body or len(order_source)!=1
            or not _code_matches_fresh_compile(order_body.__code__,order_source[0])
            or order_wrapper.__globals__ is not vars(contextlib)
            or order_wrapper.__code__ not in tuple(x for x in factory.__code__.co_consts if type(x) is CodeType)):
        raise ValueError('actual registry-order reservation differs from original source')
    checked.append(('registry_order_guard',order_wrapper,order_wrapper.__code__,deepcopy(order_wrapper.__defaults__),deepcopy(order_wrapper.__kwdefaults__)))
    io_wrapper=TradeState.__dict__.get('_allocation_io_scope')
    if type(io_wrapper) is not FunctionType or io_wrapper.__closure__ is None or len(io_wrapper.__closure__)!=1:
        raise ValueError('actual allocation IO-drain wrapper required')
    io_body=io_wrapper.__closure__[0].cell_contents
    io_source=[x for x in classes[0].co_consts if type(x) is CodeType and x.co_name=='_allocation_io_scope']
    if (type(io_body) is not FunctionType or io_body.__globals__ is not vars(module)
            or getattr(io_wrapper,'__wrapped__',None) is not io_body or len(io_source)!=1
            or not _code_matches_fresh_compile(io_body.__code__,io_source[0])
            or io_wrapper.__globals__ is not vars(contextlib)
            or io_wrapper.__code__ not in tuple(x for x in factory.__code__.co_consts if type(x) is CodeType)):
        raise ValueError('actual IO-drain scope differs from original source')
    checked.append(('_allocation_io_scope',io_wrapper,io_wrapper.__code__,deepcopy(io_wrapper.__defaults__),deepcopy(io_wrapper.__kwdefaults__)))
    from trading import futrend_cash_state_lifecycle as lifecycle
    life_path,life_bytes,life_codes,_=_read_compiled_owner(lifecycle)
    life_tree=ast.parse(life_bytes,filename=str(life_path))
    lifecycle_checked=[]
    for name in ('_reserve_locked','prepare','restore','supersede'):
        fn=getattr(lifecycle,name,None);expected_life=life_codes.get(name,[])
        if (type(fn) is not FunctionType or fn.__globals__ is not vars(lifecycle)
                or fn.__closure__ is not None or len(expected_life)!=1
                or not _code_matches_fresh_compile(fn.__code__,expected_life[0])):
            raise ValueError('actual cash lifecycle reservation differs from source')
        declarations=[x for x in life_tree.body if isinstance(x,ast.FunctionDef) and x.name==name]
        if len(declarations)!=1:raise ValueError('unique cash lifecycle source required')
        declaration=declarations[0]
        defaults=tuple(ast.literal_eval(x) for x in declaration.args.defaults) if declaration.args.defaults else None
        kwdefaults={x.arg:ast.literal_eval(v) for x,v in zip(declaration.args.kwonlyargs,declaration.args.kw_defaults) if v is not None}
        if not _plain_defaults_same(fn.__defaults__,defaults) or not _plain_defaults_same(fn.__kwdefaults__,kwdefaults or None):
            raise ValueError('actual cash lifecycle defaults differ from source')
        lifecycle_checked.append((name,fn,fn.__code__,deepcopy(fn.__defaults__),deepcopy(fn.__kwdefaults__)))
    return wrapper,wrapper.__code__,actual,actual.__code__,tuple(checked),order_body,order_body.__code__,io_body,io_body.__code__,lifecycle,tuple(lifecycle_checked),contextlib,manager,base,tuple(context_methods),abc,metaclass,abc_new,abc_new.__code__

def _new_read_cache():
    # Replay DATA cache scoped to one outside-lock preparation.
    return dict(replays={})


def _expanded_payment(plan,payment,plan_key,cache):
    from trading.futrend_cash_allocation_plan_v3 import (
        _prepare_allocation_replay_data,expand_allocation_payment_data)
    # DATA only; actual SQL membership is proven by the separate raw snapshot/CAS.
    shared=cache['replays'].get(plan_key)
    if shared is None or shared.plan is not plan:
        shared=_prepare_allocation_replay_data(plan);cache['replays'][plan_key]=shared
    return expand_allocation_payment_data(plan,payment,_context=shared)


def _validate_actual_prefix_base_data(snapshot,plan,*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):
    db,p=_db(),_codec();h=plan['header']
    from trading.original_position_identity import normalize_entry_position_identity
    for x in (expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):p.hash_text(x)
    if runtime_scope!=h['scope'] or symbol!=h['symbol']:
        raise ValueError('actual runtime/subject differs from Plan3')
    if type(snapshot) is not dict or len(snapshot['claim'])!=1:raise ValueError('actual claim snapshot required')
    claim_cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt',
        'position_type','leverage','state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed',
        'extra_json','opened_at')
    actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(claim_cols,snapshot['claim'][0][1::2])),
        runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    carrier=actual['carrier']
    terminal=h.get('terminal_snapshot_binding')
    if terminal is not None:
        if (carrier['remaining_contracts']!=0 or actual['row'].get('verified_flat_pending_accounting') is not True
                or terminal['claim_sha256']!=actual['claim_sha256'] or terminal['carrier_sha256']!=p.digest(carrier)
                or terminal['event_sequence']['events_sha256']!=expected_events_sha256):
            raise ValueError('actual terminal Source20 Claim/physical provenance differs')
    elif h.get('header_abi_version')==2 and carrier['remaining_contracts']==0:
        raise ValueError('actual terminal Source20 cannot inherit an OPEN subject')
    if (actual['claim_sha256']!=expected_claim_sha256 or p.digest(carrier)!=expected_carrier_sha256
            or carrier['revision']!=h['base_carrier_revision'] or carrier['physical_revision']!=h['physical_revision']
            or p.physical_set_sha256(carrier)!=h['physical_set_sha256']
            or p.canonical(carrier['fragments'])!=p.canonical(plan['fragments'])
            or carrier['remaining_contracts']!=h['remaining_contracts']
            or carrier['original_contracts']!=h['original_contracts'] or carrier['contract_size']!=h['contract_size']
            or carrier['batch'] is not None or any(f['cash_state']=='PREPARED' for f in carrier['fragments'])):
        raise ValueError('actual Claim/Carrier/physical-set/new-intent CAS differs')
    identity=normalize_entry_position_identity(actual['row'].get('entry_position_identity_v1'),
        entry_id=h['entry_id'],symbol=symbol+'/USDT:USDT',position_side='LONG',
        contract_size=h['contract_size'],filled_contracts=h['original_contracts'])
    if p.canonical(identity)!=p.canonical(plan['source_facts']['entry_identity']) or identity['position_id']!=h['position_id']:
        raise ValueError('actual original entry/PID/contract binding differs')
    sequence=snapshot.get('event_sequence');legacy=plan['legacy_prefix']
    if sequence is None:
        prefixes=db._validate_futrend_batch_prefix_pages_data(h,[x[1::2] for x in snapshot['trades']],
            (tuple(x[1::2] for x in snapshot['events'][start:start+128])
                for start in range(0,len(snapshot['events']),128)),expected_events=legacy['events'])
    else:
        prefixes=db._validate_futrend_batch_prefix_pages_data(h,[x[1::2] for x in snapshot['trades']],())
        if legacy.get('schema')==2:
            if (sequence['events_root']!=legacy['events_root'] or sequence['events_count']!=legacy['events_count']):
                raise ValueError('actual complete sealed legacy event sequence changed')
        else:
            # V1 remains an exact ordered comparison against the real sealed
            # sequence; merely matching an epoch or a caller digest is insufficient.
            actual_events=_iter_actual_source20_prefix_events_data(snapshot,db.get_connection());ordinal=0
            for event in actual_events:
                if ordinal>=len(legacy['events']) or p.canonical(event,4096)!=p.canonical(legacy['events'][ordinal],4096):
                    raise ValueError('actual complete ordered V1 event prefix changed')
                ordinal+=1
            if ordinal!=len(legacy['events']):raise ValueError('actual ordered V1 event prefix shortened')
        prefixes['events_sha256']=sequence['events_sha256']
        prefixes['events']=dict(events_root=sequence['events_root'],events_count=sequence['events_count'])
    if (prefixes['bookings_sha256']!=expected_bookings_sha256 or prefixes['events_sha256']!=expected_events_sha256
            or prefixes['bookings_sha256']!=h['initial_bookings_sha256'] or prefixes['events_sha256']!=h['initial_events_sha256']
            or p.canonical(prefixes['bookings'])!=p.canonical(plan['legacy_prefix']['bookings'])):
        raise ValueError('actual complete legacy booking/event prefixes changed')
    booked={r['exchange_order_id']:r for r in prefixes['bookings']}
    if len(booked)!=len(prefixes['bookings']):raise ValueError('duplicate legacy trade order')
    for f in carrier['fragments']:
        trade=booked.pop(f['order_id'],None)
        if f['cash_state']=='BOOKED':
            if trade is None or f['trade_key']!=dict(trade_id=trade['id'],payload_sha256=p.digest({k:trade[k] for k in p.TRADE_FIELDS})):
                raise ValueError('legacy BOOKED key is not the actual retained trade')
            db.validate_futrend_normalized_trade_payload({k:trade[k] for k in p.TRADE_FIELDS})
        elif trade is not None:raise ValueError('actual old trade lacks physical BOOKED membership')
    if booked:raise ValueError('old trade is outside physical inventory')
    return actual,prefixes


def _validate_raw_guard_context(snapshot,plan,*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):
    actual,prefixes=_validate_actual_prefix_base_data(snapshot,plan,runtime_scope=runtime_scope,symbol=symbol,
        expected_row=expected_row,expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
        expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
        expected_events_sha256=expected_events_sha256)
    db=_db();h=plan['header'];carrier=actual['carrier']
    descriptor_cache={};plan_cache={}
    for event in prefixes['events']:
        batch_key=event['batch_sha256']
        if batch_key not in descriptor_cache:
            descriptor_cache[batch_key]=db._validate_futrend_cash_descriptor_raw_db(
                batch_key,snapshot['descriptors'][batch_key],plan_cache=plan_cache)
        _,original=descriptor_cache[batch_key]
        _validate_actual_prefix_event_data(event,h,carrier,prefixes,original['header'],original['payments'])
    return actual,prefixes


def _validate_actual_prefix_event_data(event,header,carrier,prefixes,original_header,original_payments):
    """Original legacy event/physical/payment DATA check, shared by both readers."""
    p=_codec();h=header;oh=original_header
    fields=('scope_sha256','venue','position_id','event_id','entry_id','symbol','position_type',
        'settle_time_ms','signed_cost_decimal','native_payment_sha256','policy_id','disposition',
        'allocation_consumer_id','batch_sha256','source_facts_sha256','activity_facts_sha256',
        'observation_lower_ms','observation_upper_ms')
    if p.digest({k:event[k] for k in fields})!=event['canonical_payload_sha256']:
        raise ValueError('actual legacy event payload/hash differs')
    if any(p.canonical(oh[k])!=p.canonical(h[k]) for k in
            ('scope','entry_id','position_id','symbol','position_type','buy_time','entry_identity_sha256','original_contracts','contract_size')):
        raise ValueError('legacy event source belongs to another generation')
    if (event['source_facts_sha256']!=oh['funding_facts_sha256'] or event['activity_facts_sha256']!=oh['activity_facts_sha256']
            or event['observation_lower_ms']!=oh['source_windows']['observation_lower_ms']
            or event['observation_upper_ms']!=oh['source_windows']['observation_upper_ms']):
        raise ValueError('legacy event changed its original observation/source facts')
    if event['disposition']=='trade_allocation':
        consumers=[f for f in carrier['fragments'] if f['consumer_id']==event['allocation_consumer_id']]
        linked=[r for r in prefixes['bookings'] if consumers and r['exchange_order_id']==consumers[0]['order_id']]
        if len(consumers)!=1 or len(linked)!=1 or linked[0]['id']!=event['trade_id']:
            raise ValueError('legacy event lacks its actual immutable trade link')
    elif event['disposition']!='settlement_adjustment' or event['trade_id'] is not None:
        raise ValueError('legacy standalone settlement has a false linked trade')
    payments=[x for x in original_payments if x['event_id']==event['event_id']]
    if len(payments)!=1 or any(payments[0][k]!=event[k] for k in
            ('settle_time_ms','signed_cost_decimal','native_payment_sha256','disposition','allocation_consumer_id')):
        raise ValueError('legacy event changed its actual immutable source payment')
    return True


def _worker_plan_origin(plan,guards):
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from bot_utils.trade_state import TradeState
    fn,binding=_origin('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')
    frame=inspect.currentframe().f_back
    try:
        while frame is not None and not (frame.f_code is fn.__code__ and frame.f_globals is fn.__globals__):frame=frame.f_back
        if frame is None or not binding.matches(fn):raise ValueError('actual original Plan3 worker frame absent')
        local=frame.f_locals;host=local.get('host');p=_codec()
        if (type(getattr(host,'state',None)) is not TradeState or local.get('plan') is not plan
                or local.get('symbol')!=guards['symbol'] or p.canonical(local.get('row'))!=p.canonical(guards['expected_row'])):
            raise ValueError('actual original Plan3 worker subject differs')
        _require_worker_context(host,guards['runtime_scope'])
        return fn,binding,host
    finally:
        del frame


def _assert_actual_allocation_reservation(host, guards, bindings, reservation_owner, reservation_row, reservation_revision):
    """Same original State/lifecycle/code and in-flight proof as the V19 writer."""
    from bot_utils.trade_state import TradeState
    (guard_fn,guard_code,guard_body,guard_body_code,state_methods,order_body,order_code,io_body,io_code,
        lifecycle,lifecycle_methods,context_owner,context_manager,context_base,context_methods,
        abc_owner,context_metaclass,abc_new,abc_new_code)=bindings
    if (TradeState.__dict__.get('futrend_allocation_write_guard') is not guard_fn
            or guard_fn.__code__ is not guard_code or guard_body.__code__ is not guard_body_code
            or guard_fn.__closure__ is None or len(guard_fn.__closure__)!=1
            or guard_fn.__closure__[0].cell_contents is not guard_body
            or any(TradeState.__dict__.get(n) is not fn or fn.__code__ is not code or not _same_raw_snapshot(fn.__defaults__,defaults) or not _same_raw_snapshot(fn.__kwdefaults__,kwdefaults) for n,fn,code,defaults,kwdefaults in state_methods)
            or order_body.__code__ is not order_code
            or TradeState.__dict__['registry_order_guard'].__closure__[0].cell_contents is not order_body
            or io_body.__code__ is not io_code
            or TradeState.__dict__['_allocation_io_scope'].__closure__[0].cell_contents is not io_body
            or any(getattr(lifecycle,n,None) is not fn or fn.__code__ is not code or not _same_raw_snapshot(fn.__defaults__,defaults) or not _same_raw_snapshot(fn.__kwdefaults__,kwdefaults) for n,fn,code,defaults,kwdefaults in lifecycle_methods)
            or context_owner._GeneratorContextManager is not context_manager
            or context_owner._GeneratorContextManagerBase is not context_base
            or abc_owner.ABCMeta is not context_metaclass or type(context_manager) is not context_metaclass
            or context_manager.__bases__!=(context_base,context_owner.AbstractContextManager,context_owner.ContextDecorator)
            or context_base.__bases__!=(object,)
            or type(context_metaclass.__dict__.get('__new__')) is not staticmethod
            or context_metaclass.__dict__['__new__'].__func__ is not abc_new or abc_new.__code__ is not abc_new_code
            or abc_new.__globals__ is not vars(abc_owner)
            or any(owner.__dict__.get(name) is not fn or fn.__code__ is not code for owner,name,fn,code in context_methods)):
        raise ValueError('actual State reservation guard changed before SQL')
    if (host.state._allocation_write_owners.get(guards['symbol']) is not reservation_owner
            or host.state._trades.get(guards['symbol']) is not reservation_row
            or host.state._allocation_io_generation.get(guards['symbol'],0)!=reservation_revision
            or guards['symbol'] in host.state._allocation_invalidations
            or guards['symbol'] not in host.state._allocation_write_inflight
            or guards['symbol'] not in host.state._fenced_cash_reset_inflight
            or host.state._allocation_io_inflight.get(guards['symbol'],0)
            or host.state._allocation_io_inflight.get(None,0)):
        raise ValueError('actual reserved State owner/preimage changed before SQL')


def _worker_source20_evidence(plan, guards):
    """Check the actual worker's held collector/builder return-frame evidence."""
    from trading.native_training_qualification import _origin
    worker,worker_binding=_origin('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')
    collector,collector_binding=_origin('trading.futrend_cash_maintenance','collect_and_enrich_futrend_cash_sources')
    builder,builder_binding=_origin('trading.futrend_cash_plan_builder','build_futrend_cash_batch_plan')
    frame=inspect.currentframe().f_back
    try:
        while frame is not None and not (frame.f_code is worker.__code__ and frame.f_globals is worker.__globals__):
            frame=frame.f_back
        if frame is None or not worker_binding.matches(worker):
            raise ValueError('actual original source20 worker frame absent')
        local=frame.f_locals;prepared=local.get('source20_prepared')
        if local.get('source20_retained_plan') is plan:
            reader,reader_binding=_origin('core.futrend_allocation_sql_v3','read_selected_source20_worker_plan_db')
            if (local.get('plan') is not plan or local.get('source20_reader') is not reader
                    or local.get('source20_reader_code') is not reader.__code__
                    or local.get('source20_reader_globals') is not reader.__globals__
                    or not reader_binding.matches(reader) or local.get('source20_reader_binding') is None
                    or not local['source20_reader_binding'].matches(reader)
                    or local.get('row') is not guards['expected_row']
                    or local.get('extra') is not guards['expected_claim_extra']):
                raise ValueError('actual original source20 SQL-reader return-frame facts differ')
            return worker,collector,builder
        if (local.get('plan') is not plan or local.get('source20_collector') is not collector
                or local.get('source20_builder') is not builder
                or local.get('source20_collector_code') is not collector.__code__
                or local.get('source20_collector_globals') is not collector.__globals__
                or local.get('source20_builder_code') is not builder.__code__
                or local.get('source20_builder_globals') is not builder.__globals__
                or not collector_binding.matches(collector) or not builder_binding.matches(builder)
                or local.get('source20_collector_binding') is None or local.get('source20_builder_binding') is None
                or not local['source20_collector_binding'].matches(collector)
                or not local['source20_builder_binding'].matches(builder)
                or type(prepared) is not dict or prepared is not local.get('prepared')
                or prepared.get('expected_row') is not guards['expected_row']
                or prepared.get('expected_claim_extra') is not guards['expected_claim_extra']
                or local.get('row') is not guards['expected_row']):
            raise ValueError('actual original collector/builder return-frame facts differ')
        return worker,collector,builder
    finally:
        del frame


def _bind_actual_source20_owners(*,terminal=False):
    """Bind original producer, reconstruction, SQL and replay owners before DATA work."""
    import importlib
    from trading.native_training_qualification import _origin
    names={
        'core.futrend_allocation_sql_v3':(
            'retain_futrend_source20_event_db','_register_actual_source20_prefix_subject','_check_actual_prefix_registration_class_data','_commit_actual_source20_completion',
            '_commit_actual_source20_retained_event_db','_commit_actual_source20_new_workplan',
            '_abort_actual_source20_admission','_rebind_actual_source20_prefix_db',
            '_capture_actual_source20_abort_progress_db','_capture_actual_source20_abort_fast_db',
            '_capture_actual_source20_phase_event_fast_db','_match_actual_source20_phase_event_fast_data',
            '_assert_actual_source20_phase_fast_postimage',
            'read_selected_source20_worker_plan_db','_create_actual_source20_resume_phase',
            '_stage_actual_source20_phase_nodes','_finish_actual_source20_resume_phase',
            '_retain_actual_source20_phase_event_db',
            '_discard_actual_source20_resume_phase','_discard_actual_source20_host_phases','_worker_source20_evidence',
            '_bind_actual_source20_owners','_source20_owners_unchanged',
            '_capture_source20_event_raw','_capture_allocation_raw_snapshot','_capture_one_original_allocation_head_raw',
            '_capture_one_replay_allocation_head_raw','_capture_source20_inventory_raw','_prepare_source20_inventory_data',
            '_source20_structural_work_masks','_prepare_source20_head_domain_nodes',
            '_read_actual_source20_head_domain_data','_source20_actual_inventory_digest',
            '_actual_source20_prefix_fingerprint_data','_actual_prefix_v1_node_digest_data',
            'ActualLegacySequenceNodeHashData.__init__','ActualLegacySequenceNodeHashData.update',
            'ActualLegacySequenceNodeHashData.finish','validate_actual_legacy_sequence_node_sha_data',
            '_actual_prefix_v1_mapping_digest_data','_actual_source20_prefix_v1_from_pages_data',
            '_read_actual_source20_prefix_plan_page_data',
            '_read_actual_source20_prefix_base_page_data','_freeze_actual_prefix_checks_data',
            '_require_actual_prefix_producer_frame','_actual_prefix_worker_binding_data',
            '_stage_actual_source20_prefix_stream_nodes_data','_build_actual_source20_prefix_stream_data',
            '_verify_actual_source20_prefix_stream_db',
            '_start_actual_source20_prefix_stage_db',
            '_assert_actual_source20_prefix_stage_writer_db','_record_actual_source20_prefix_plan_db',
            '_read_actual_source20_prefix_plan_root_db','_read_actual_source20_prefix_plan_summary_db',
            '_record_actual_source20_prefix_descriptor_db',
            '_read_actual_source20_prefix_descriptor_page_data','_read_actual_source20_prefix_slot_page_data',
            '_prepare_actual_source20_prefix_plan_summary_data','_stage_actual_source20_prefix_merkle_sequence_data',
            '_actual_source20_prefix_base_v2_data','_prepare_actual_source20_prefix_root_v2_data',
            '_iter_actual_source20_prefix_events_data',
            '_stage_actual_source20_prefix_event_index_data',
            '_ActualPrefixDescriptorKeys.__init__','_ActualPrefixDescriptorKeys.__len__','_ActualPrefixDescriptorKeys.__iter__',
            '_ActualPrefixStageRows.__init__','_ActualPrefixStageRows.__len__','_ActualPrefixStageRows.__iter__',
            '_read_actual_source20_prefix_stage_index_db',
            '_complete_actual_source20_prefix_stage_db',
            '_prepare_source20_completion_data','_prepare_source20_zero_completion_data','_prepare_source20_domain_work_data',
            '_prepare_source20_head_domain_package','_prepare_source20_workplan_data',
            '_validate_actual_staged_workplan_data','_bounded_raw_snapshot_rows','_typed_sql_row','_same_raw_snapshot',
            '_prepare_source20_plan_row_data','_prepare_source20_event_rows','_materialize_source20_event_rows_data',
            '_prepare_source20_phase_event_rows_data','_prepare_current_native_input_data','_prepare_source20_revision_rows','_prepare_source20_selection_data',
            '_validate_actual_source20_input_data','_validate_actual_v2_admission_stage_db',
            '_validate_historical_source20_admission_data','_validate_actual_backfilled_v19_input','_validate_actual_replay_head_data','_validate_actual_replay_head_domain_data','_validate_actual_backfilled_v19_head','_prepare_actual_original_head_backfill',
            '_prepare_actual_v19_backfill_rows','_prepare_actual_v19_input_backfill_rows','_prepare_unbackfilled_v19_domain_operands',
            '_validate_actual_staged_source20_data',
            '_stage_source20_worker_node_data','_stage_source20_worker_nodes',
            '_read_actual_single_v19_input_plan_raw','_read_actual_historical_event_raw',
            '_prepare_actual_historical_operand_data','_read_actual_source20_event_raw_snapshot',
            '_insert_source20_exact_row_db','_insert_actual_source20_admission_db','_retain_source20_content_row_db',
            '_assert_source20_postimage','_assert_actual_allocation_reservation',
            '_worker_plan_origin','_actual_legacy_plan_projection_data','_actual_legacy_orphan_parts_data',
            '_actual_legacy_orphan_key','_validate_actual_prefix_base_data',
            '_validate_actual_prefix_event_data','_validate_raw_guard_context'),
        'core.database':('read_futrend_cash_source_snapshot_v2_db','read_selected_futrend_cash_batch_plan_v2_db','_select_futrend_owned_claim_rows_db','_validate_futrend_actual_cash_claim_raw_db',
            '_validate_futrend_batch_prefixes_raw_db','_validate_futrend_batch_prefix_pages_data','_read_futrend_cash_descriptor_raw_db',
            '_read_futrend_cash_batch_plan_raw_db','_validate_futrend_cash_descriptor_raw_db',
            '_validate_futrend_cash_descriptor_parts_data',
            '_validate_futrend_cash_batch_plan_raw_db','validate_futrend_normalized_trade_payload',
            '_batch_plan_json_db','utc_to_local_date_str','_rollback_transaction_preserving',
            '_retire_failed_native_publication_connection_db','_close_failed_connection_init'),
        'core.futrend_allocation_prefix_epoch_v1':('_validate_prefix_subject','_read_actual_prefix_epoch_db','_register_prefix_subject_db','_verify_actual_prefix_epoch_schema_db',
            'prepare_actual_prefix_registration_page_db','_validate_prefix_epoch_constants',
            '_registration_sha','_registration_index','_registration_indexes','_registration_index_sql',
            '_registration_epoch','_registration_event_pages','_registration_merge','_registration_scalar_rows','_registration_cookies'),
        'core.futrend_funding_source_stage_v1':('validate_actual_funding_sequence_db',),
        'core.futrend_allocation_native_batches_v2':('_read_actual_open_source_snapshot_v2_db','_read_actual_versioned_orphan_db',
            '_validate_native_batch_constants','_create_native_batch_schema_v2',
            '_ActualSequenceRecordMap.__init__','_ActualSequenceRecordMap.__len__','_ActualSequenceRecordMap.__iter__',
            '_ActualSequenceRecordMap.__getitem__','_ActualSequenceRecordMap.get','_ActualSequenceRecordMap.__contains__',
            '_source_native_record_map','_source_legacy_record_map','_read_native_head_epoch_db','_register_native_head_epoch_db',
            '_read_native_batch_db','_assert_native_scan_fence_db','_prepare_actual_native_scan_data','_prepare_native_workbatch_data',
            '_prepare_actual_native_coverage_data','_commit_actual_native_coverage_db','_prepare_actual_native_batch_seal_data',
            '_actual_native_handle_db','_source_native_at_data','_selected_prefix_snapshot_proof_data',
            '_capture_native_metadata_db','_effective_native_head_epoch','_expected_native_inventory_sha256',
            '_validated_native_abort_data',
            '_commit_native_transition','_retain_actual_native_sequence_v2',
            '_prepare_original_result_seal_data','_read_original_result_seal_data',
            '_validate_original_result_components_data','_insert_original_result_seal_db'),
        'core.futrend_allocation_dag_sql_v1':(
            '_verify_actual_native_schema_db','_native_schema21_subjects_data',
            '_prepare_complete_source20_data','_prepare_replay_node_page','_iter_prepared_replay_sql_pages',
            '_stage_replay_node_page_db','_read_replay_node_page_db','_decode_actual_replay_closure_data',
            '_ActualReplayNodeLookup.__init__','_ActualReplayNodeLookup.__call__',
            '_ActualPrefixSequenceNodeLookup.__init__','_ActualPrefixSequenceNodeLookup.__call__',
            'read_prefix_sequence_event_handle_db'),
        'core.futrend_allocation_schema21':('_schema_reference_definition_db','_schema_objects_for_definition_db'),
        'trading.allocation_replay_basis_v1':(
            '_codec','_flags','_no_authority','_handle','node_bytes','node_key','node_child_keys',
            'NodeWriter.__init__','NodeWriter.put_node','NodeWriter.encode',
            'PrefixSequenceWriter.__init__','PrefixSequenceWriter.put_node',
            'prefix_sequence_child_keys','iter_prefix_sequence_handles_data','iter_legacy_prefix_events_data',
            'prefix_sequence_item_handle_data','native_funding_count_data','iter_native_funding_payments_data',
            'NodeReader.__init__','NodeReader.node','NodeReader.value','NodeReader.object_field','NodeReader.array_item',
            'iter_node_pages','_inventory_template','OriginalPlanEventBasisData.__init__',
            'SealedSource20BasisData.__new__','SealedSource20BasisData.check',
            'prepare_original_event_basis_data','derive_event_replay_package','expand_event_replay_record_data',
            'prepare_source_plan20_basis_data','prepare_selected_source20_basis_from_sealed_data',
            'derive_selected_event_from_sealed_source','selected_source20_request_phase_data','_derive_selected_event_data',
            'finish_selected_source20_basis_data',
            'validate_event_replay_package_data','reconstruct_source_plan_v20_data'),
        'trading.futrend_cash_allocation_plan_v3':(
            'validate_shared_source_plan_v20','_validate_actual_sequence_source_data','_validate_legacy_native_prefix_sequence_data','_validate_allocation_source_basis','_validate_legacy_native_prefix_data','_request_common',
            '_native_inventory','_request','_resolver_snapshot','_resolver_postimage','_replay_context',
            '_read_compiled_owner','_code_matches_fresh_compile',
            '_context_profile','_validate_ref','_validate_replay_context','_resolve_ref',
            'allocation_resolution_semantics','validate_allocation_plan_event_data','_payment_request'),
        'trading.allocation_domain_equivalence_v1':('_direct_owner_witness','_owner','_immutable',
            'prepare_current_domain_basis_data',
            'CurrentDomainBasisData.__new__','CurrentDomainBasisData.check',
            'finish_current_domain_basis_data','prepare_historical_domain_data',
            '_bind_domain_basis_to_original_phase_data','_original_phase_domain_template_data',
            'bind_original_phase_domain_head_data','_event_domain_data',
            'compare_historical_domain_record_data'),
        'trading.futrend_cash_batch_plan':('canonical','digest','validate_sources','validate_native_source_header',
            '_validate_source_common','validate_funding_sequence_data','_validate_native_source_header_common','validate_native_sequence_source_header',
            'physical_set_sha256','bind_activity_fragment_executions'),
        'trading.futrend_cash_worker':('_worker_wrapper',),
        'trading.futrend_cash_commit_recovery':('_require_worker_context',),
        'trading.futrend_cash_maintenance':('collect_and_enrich_futrend_cash_sources','_advance_futrend_cash_entry'),
        'trading.futrend_cash_plan_builder':('build_futrend_cash_batch_plan',),
        'trading.position_activity_v2':('validate_position_activity_v2',),
        'trading.original_position_identity':('normalize_entry_position_identity',),
        'trading.futrend_cash_event_schema':('validate_event_record',),
    }
    if type(terminal) is not bool:raise ValueError('actual terminal source-owner dispatch required')
    if terminal:
        names['core.futrend_allocation_sql_v3']+=('_selected_terminal_prefix_snapshot_proof_data',)
        names['trading.futrend_cash_allocation_plan_v3']+=('_read_terminal_operation_subject_data',
            '_validate_terminal_source_binding_data','_terminal_snapshot_binding_data')
        names['core.futrend_funding_source_stage_v1']+=('read_actual_funding_operation_subject_db',
            'source_snapshot_subject_sha256_data','_state_subject_data','_claim_subject_data')
        names['core.futrend_native_terminal_v1']=('read_retained_terminal_prefix_snapshot_binding_db',
            'read_actual_terminal_cash_snapshot_db','schema_statements_v1')
        names['core.futrend_cash_publication_sql_v1']=('_verify_temporary_sql_profile_db',)
    compiled={};owners=[]
    for module_name,paths in names.items():
        module=importlib.import_module(module_name)
        for path in paths:
            fn,proof=_origin(module_name,path,compiled)
            parent=module
            parts=path.split('.')
            for part in parts[:-1]:parent=getattr(parent,part)
            attribute=vars(parent).get(parts[-1])
            if path in ('SealedSource20BasisData.__new__','CurrentDomainBasisData.__new__'):
                if type(attribute) is not staticmethod or attribute.__func__ is not fn:
                    raise ValueError('actual Source20 sealed-basis constructor descriptor differs')
            elif attribute is not fn:
                raise ValueError('actual source20 owner is not its genuine defining source')
            if not proof.matches(fn):raise ValueError('actual source20 owner proof differs')
            owners.append((module_name,module,parent,parts[-1],fn,fn.__code__,fn.__globals__,
                fn.__defaults__,fn.__kwdefaults__,deepcopy(fn.__defaults__),deepcopy(fn.__kwdefaults__),proof,attribute))
    return tuple(owners)


def _source20_owners_unchanged(owners, *, revalidate=False):
    """No disk/source reads: exact owner/code/default checks for writer barrier."""
    import sys
    if type(owners) is not tuple or not owners:raise ValueError('bound source20 owners required')
    for module_name,module,parent,name,fn,code,glob,defaults,kwdefaults,default_data,kwdefault_data,proof,attribute in owners:
        if (sys.modules.get(module_name) is not module or vars(parent).get(name) is not attribute
                or isinstance(parent,type) and vars(module).get(parent.__name__) is not parent
                or (type(attribute) is staticmethod and attribute.__func__ is not fn)
                or (type(attribute) is not staticmethod and attribute is not fn)
                or fn.__code__ is not code or fn.__globals__ is not glob
                or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kwdefaults
                or not _same_raw_snapshot(fn.__defaults__,default_data)
                or not _same_raw_snapshot(fn.__kwdefaults__,kwdefault_data)
                or revalidate and not proof.matches(fn)):
            raise ValueError('actual original source20 owner changed')
    return True


def _read_actual_source20_event_raw_snapshot(conn, plan, *, symbol, event_id, source_plan_sha256,
        include_inventory=True, _defer_prefix_bodies=False, _actual_prefix_base=None):
    """Take one short actual claim/prefix/head read; no borrowed transaction."""
    import sqlite3
    db=_db()
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated source20 SQL snapshot required')
    scope_sha256=_codec().digest(plan['header']['scope'])
    started=False
    try:
        conn.execute('BEGIN');started=True
        raw=_capture_source20_event_raw(conn,plan,symbol=symbol,event_id=event_id,
            source_plan_sha256=source_plan_sha256,scope_sha256=scope_sha256,include_inventory=include_inventory,
            _defer_prefix_bodies=_defer_prefix_bodies,_actual_prefix_base=_actual_prefix_base)
        conn.commit();started=False
        return raw
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'source20 actual raw read')
        raise


def _validate_actual_staged_source20_data(conn, source_plan, package, *, actual_backfill=None, require_event=True):
    """Re-read genuine immutable staged nodes before any source/root SQL CAS."""
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    from trading.allocation_replay_basis_v1 import (NodeReader,reconstruct_source_plan_v20_data,
        expand_event_replay_record_data)
    p=_codec();manifest=package['manifest'];record=package['event_record'];lookup=_ActualReplayNodeLookup(conn)
    if actual_backfill is None:
        rebuilt=reconstruct_source_plan_v20_data(manifest,lookup)
        if p.canonical(rebuilt)!=p.canonical(source_plan) or p.digest(rebuilt)!=manifest['source_plan_sha256']:
            raise ValueError('actual staged full Source20 root differs from original source')
    elif (manifest['source_plan_version']!=3 or
            manifest['legacy_original_plan_sha256']!=p.digest(actual_backfill['plan'])):
        raise ValueError('actual staged V19 adapter refers to another original plan')
    if type(require_event) is not bool:raise ValueError('closed staged-event mode required')
    if not require_event:
        if actual_backfill is not None:raise ValueError('V19 adapter needs its complete selected event')
        handle,native=_actual_native_handle_db(conn,manifest,record['native_index'],record['event_id'])
        if handle!=dict(ref=record['native_root']):raise ValueError('actual staged native membership differs')
        from core.futrend_allocation_native_batches_v2 import _source_native_at_data
        expected=_source_native_at_data(source_plan,record['native_index'],conn)
        if p.canonical(native)!=p.canonical(expected):raise ValueError('actual staged native source differs')
        return True
    replay=expand_event_replay_record_data(manifest,record,lookup)
    if p.canonical(replay['result'])!=p.canonical(package['selected_result']):
        raise ValueError('actual staged selected original replay differs')
    if actual_backfill is not None and p.canonical(replay['result'])!=p.canonical(actual_backfill['basis'].results[record['event_id']]):
        raise ValueError('actual staged replay differs from original V19 head')
    return True


class _ActualSource20ResumePhase(tuple):
    """Controller-owned ephemeral DATA; never an Admission or Source grant."""
    __slots__=()


# Cache identity is an optimization only. Actual Source/Claim/Head/epoch and
# State/SQL CAS remain mandatory at every event; restart creates a fresh phase.
_SOURCE20_RESUME_PHASES={}


def _discard_actual_source20_resume_phase(host, symbol):
    cache=_SOURCE20_RESUME_PHASES
    if type(cache) is not dict or type(symbol) is not str:
        raise ValueError('actual closed Source20 phase cache required')
    handle=cache.pop((id(host),symbol),None)
    if handle is not None:
        import types
        if type(handle) is not _ActualSource20ResumePhase or len(handle)!=16 or handle[0] is not host:
            raise ValueError('actual Source20 phase cache identity differs')
        phase=handle[11]
        if type(phase) is not types.GeneratorType:raise ValueError('actual original Source20 phase generator required')
        phase.close()


def _discard_actual_source20_host_phases(host):
    """Close all locally held DATA phases for the actual departing host."""
    cache=_SOURCE20_RESUME_PHASES
    if type(cache) is not dict:raise ValueError('actual closed Source20 phase cache required')
    errors=[]
    for key in tuple(cache):
        if type(key) is not tuple or len(key)!=2 or type(key[0]) is not int or type(key[1]) is not str:
            raise ValueError('actual Source20 phase cache key malformed')
        if key[0]==id(host):
            try:_discard_actual_source20_resume_phase(host,key[1])
            except BaseException as error:errors.append(error)
    if errors:raise BaseExceptionGroup('Source20 host phase cleanup failed',errors)


def _stage_actual_source20_phase_nodes(host, symbol, handle, nodes, guards):
    """Stage bounded immutable DATA pages from the actual retained actor.

    Staging is not an admission, seal, or financial grant. The caller still
    performs original phase POST and fresh State/Claim/epoch/Head CAS.
    """
    import threading,types
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading import allocation_replay_basis_v1 as replay
    from core.futrend_allocation_dag_sql_v1 import _iter_prepared_replay_sql_pages, _stage_replay_node_page_db
    actor,proof=_origin('core.futrend_allocation_sql_v3','_retain_actual_source20_phase_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not actor.__code__ or frame.f_globals is not actor.__globals__
                or not proof.matches(actor) or frame.f_locals.get('host') is not host
                or frame.f_locals.get('handle') is not handle or frame.f_locals.get('nodes') is not nodes
                or frame.f_locals.get('guards') is not guards):
            raise ValueError('actual retained Source20 actor node staging frame required')
    finally:del frame
    if (type(symbol) is not str or type(handle) is not _ActualSource20ResumePhase or len(handle)!=16 or handle[0] is not host
            or handle[1] is not host.state or handle[2]!=symbol or type(nodes) is not dict
            or handle[3] is not threading.current_thread()
            or type(guards) is not dict or _SOURCE20_RESUME_PHASES.get((id(host),symbol)) is not handle):
        raise ValueError('actual retained Source20 phase identity required')
    phase=handle[11];owners=handle[13];basis=handle[9];token=handle[12]
    if (type(phase) is not types.GeneratorType or phase.gi_frame is None
            or phase.gi_code is not replay.selected_source20_request_phase_data.__code__
            or phase.gi_frame.f_globals is not vars(replay)
            or phase.gi_frame.f_locals.get('basis') is not basis
            or phase.gi_frame.f_locals.get('domain_basis') is not handle[10]
            or phase.gi_frame.f_locals.get('thread') is not handle[3]
            or phase.gi_frame.f_locals.get('token') is not token):
        raise ValueError('actual original suspended Source20 phase required')
    _require_worker_context(host,guards['runtime_scope']);_source20_owners_unchanged(owners)
    db=_db();conn=db.get_connection();pages=0
    if conn.in_transaction:raise ValueError('Source20 phase staging refuses borrowed transaction')
    for page in _iter_prepared_replay_sql_pages(nodes):
        if (_SOURCE20_RESUME_PHASES.get((id(host),symbol)) is not handle or phase.gi_frame is None
                or phase.gi_frame.f_locals.get('basis') is not basis or phase.gi_frame.f_locals.get('token') is not token):
            raise ValueError('actual retained Source20 phase changed before staging')
        _source20_owners_unchanged(owners);_require_worker_context(host,guards['runtime_scope']);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            _stage_replay_node_page_db(conn,page)
            conn.commit();started=False;pages+=1
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 phase DATA staging')
            raise
    _source20_owners_unchanged(owners);_require_worker_context(host,guards['runtime_scope'])
    return pages


def _finish_actual_source20_resume_phase(host, symbol, handle, guards):
    """Finish the original held phase outside locks; never mint authority."""
    import threading,types
    from trading.native_training_qualification import _origin
    from trading.funding_allocation_v3_r1 import authority_flags
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading import allocation_replay_basis_v1 as replay
    actor,proof=_origin('core.futrend_allocation_sql_v3','_retain_actual_source20_phase_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not actor.__code__ or frame.f_globals is not actor.__globals__
                or not proof.matches(actor) or frame.f_locals.get('host') is not host
                or frame.f_locals.get('handle') is not handle or frame.f_locals.get('guards') is not guards):
            raise ValueError('actual retained Source20 actor finish frame required')
    finally:del frame
    if (type(symbol) is not str or type(handle) is not _ActualSource20ResumePhase or len(handle)!=16 or handle[0] is not host
            or handle[1] is not host.state or handle[2]!=symbol or type(guards) is not dict
            or handle[3] is not threading.current_thread()
            or _SOURCE20_RESUME_PHASES.get((id(host),symbol)) is not handle):
        raise ValueError('actual retained Source20 phase identity required')
    phase=handle[11];token=handle[12];owners=handle[13]
    if (type(phase) is not types.GeneratorType or phase.gi_frame is None
            or phase.gi_code is not replay.selected_source20_request_phase_data.__code__
            or phase.gi_frame.f_globals is not vars(replay)
            or phase.gi_frame.f_locals.get('basis') is not handle[9]
            or phase.gi_frame.f_locals.get('domain_basis') is not handle[10]
            or phase.gi_frame.f_locals.get('thread') is not handle[3]
            or phase.gi_frame.f_locals.get('token') is not token):
        raise ValueError('actual original suspended Source20 phase required')
    _require_worker_context(host,guards['runtime_scope']);_source20_owners_unchanged(owners)
    try:
        try:
            phase.send((token,'finish'))
        except StopIteration as finished:
            post=finished.value
        else:
            raise ValueError('actual original Source20 phase did not finish')
        if (type(post) is not dict or set(post)!={'schema','kind','source_plan_sha256','authority_flags'}
                or post['schema']!=1 or post['kind']!='selected_source20_phase_postimage_data_v1'
                or post['source_plan_sha256']!=handle[8] or type(post['authority_flags']) is not dict
                or set(post['authority_flags'])!=set(authority_flags())
                or any(value is not False for value in post['authority_flags'].values())):
            raise ValueError('actual original Source20 phase postimage differs')
        _source20_owners_unchanged(owners,revalidate=True);_require_worker_context(host,guards['runtime_scope'])
        return post
    finally:
        if _SOURCE20_RESUME_PHASES.get((id(host),symbol)) is handle:
            _SOURCE20_RESUME_PHASES.pop((id(host),symbol))
        phase.close()


def _selected_terminal_prefix_snapshot_proof_data(conn,source,snapshot,before,*,expected_row,expected_claim_extra):
    """Terminal3 resume uses its real immutable prefix PK and admitted paged proof."""
    import sqlite3
    from trading.native_training_qualification import _origin
    from core import futrend_native_terminal_v1 as terminal
    from core import futrend_cash_publication_sql_v1 as publication
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from trading.allocation_replay_basis_v1 import NodeReader
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    p,db=_codec(),_db();h=source['header'];runtime_scope=h['scope'];symbol=h['symbol']
    claim_preimage=before['claim'];scope_sha256=p.digest(runtime_scope)
    cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or type(snapshot.get('schema')) is not int
            or snapshot['schema']!=3 or snapshot.get('kind')!='original_futrend_terminal_cash_sql_snapshot_v3'
            or 'terminal_snapshot_binding' not in h or len(claim_preimage)!=1):
        raise ValueError('actual retained Terminal3 Source20 prefix required')
    actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(cols,claim_preimage[0][1::2])),
        runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    if (actual['claim_sha256']!=snapshot['claim_sha256'] or p.digest(actual['carrier'])!=snapshot['carrier_sha256']
            or p.canonical(actual['row'])!=p.canonical(snapshot['row'])
            or p.canonical(actual['carrier'])!=p.canonical(snapshot['carrier'])):
        raise ValueError('actual retained terminal Claim preimage differs')
    reader,reader_proof=_origin('core.futrend_native_terminal_v1','read_retained_terminal_prefix_snapshot_binding_db')
    temporary,temporary_proof=_origin('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db')
    if (reader is not terminal.read_retained_terminal_prefix_snapshot_binding_db
            or temporary is not publication._verify_temporary_sql_profile_db
            or not reader_proof.matches(reader) or not temporary_proof.matches(temporary)):
        raise ValueError('actual original terminal prefix/TEMP owners required')
    temporary_cookie=temporary(conn);started=False
    try:
        conn.execute('BEGIN');started=True
        binding=reader(conn,runtime_scope=runtime_scope,symbol=symbol,snapshot=snapshot,
            claim_preimage=claim_preimage,scope_sha256=scope_sha256,temporary_cookie=temporary_cookie)
        conn.commit();started=False
    except BaseException as error:
        if started:
            db._rollback_transaction_preserving(conn, error, 'selected terminal prefix snapshot')
        raise
    if (reader is not terminal.read_retained_terminal_prefix_snapshot_binding_db
            or temporary is not publication._verify_temporary_sql_profile_db
            or not reader_proof.matches(reader) or not temporary_proof.matches(temporary)):
        raise ValueError('actual terminal prefix/TEMP owners changed')
    admission_cols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256',
        'prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    if len(before['admission'])!=1:raise ValueError('actual terminal admitted prefix missing')
    admission=dict(zip(admission_cols,before['admission'][0][1::2]))
    if admission['prefix_fingerprint_version']!=2:
        raise ValueError('terminal Source20 requires actual paged prefix admission')
    completion=_validate_actual_v2_admission_stage_db(admission)
    base=NodeReader(_ActualPrefixSequenceNodeLookup(conn)).value(dict(ref=completion['base_root']))
    subject=[scope_sha256,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],runtime_scope['venue']]
    trades=[list(_typed_sql_row(tuple(row[key] for key in ('id',)+TRADE_FIELDS))) for row in snapshot['bookings']]
    epoch,cookie=admission['prefix_epoch'],admission['schema_cookie']
    if before.get('rebinding'):epoch,cookie=before['rebinding'][0][3],before['rebinding'][0][5]
    if (len(binding)!=13 or base.get('subject')!=subject
            or p.canonical(base['event_sequence'])!=p.canonical(snapshot['event_sequence'])
            or p.canonical(base['trades'])!=p.canonical(trades)
            or snapshot['prefix_epoch']!=epoch or snapshot['schema_cookie']!=cookie
            or any(snapshot[key]!=admission[key] for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))):
        raise ValueError('actual current terminal prefix differs from admitted sealed prefix')
    return (admission['prefix_stage_operation_id'],admission['prefix_fingerprint_sha256'],
        completion['legacy_v1_sha256'],completion['legacy_orphan_plan_sha256']),base['descriptor_count']


def _create_actual_source20_resume_phase(host, symbol, row, extra, scope, snapshot, plan, before, manifest, planrow):
    """One genuine retained Source/claim/prefix qualification per worker phase."""
    import sqlite3,threading,types
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.futrend_cash_allocation_plan_v3 import validate_shared_source_plan_v20
    from trading.allocation_domain_equivalence_v1 import prepare_current_domain_basis_data
    from trading.allocation_replay_basis_v1 import (prepare_selected_source20_basis_from_sealed_data,
        selected_source20_request_phase_data)
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    from trading.funding_allocation_v3_r1 import authority_flags
    reader,proof=_origin('core.futrend_allocation_sql_v3','read_selected_source20_worker_plan_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not reader.__code__ or frame.f_globals is not reader.__globals__
                or not proof.matches(reader) or frame.f_locals.get('host') is not host
                or frame.f_locals.get('row') is not row or frame.f_locals.get('extra') is not extra
                or frame.f_locals.get('scope') is not scope or frame.f_locals.get('snapshot') is not snapshot
                or frame.f_locals.get('plan') is not plan or frame.f_locals.get('before') is not before
                or frame.f_locals.get('manifest') is not manifest or frame.f_locals.get('planrow') is not planrow):
            raise ValueError('actual original selected Source20 reader frame required')
    finally:del frame
    _require_worker_context(host,scope);owners=_bind_actual_source20_owners(terminal=snapshot.get('schema')==3);_source20_owners_unchanged(owners,revalidate=True)
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    source=validate_shared_source_plan_v20(plan,prefix_lookup=_ActualPrefixSequenceNodeLookup(_db().get_connection()));p,db=_codec(),_db();source_sha=p.digest(source)
    h=source['header'];subject=(p.digest(h['scope']),h['entry_id'],h['position_id'],h['physical_revision'],
        h['base_carrier_revision'],h['scope']['venue'])
    if (type(before) is not dict or len(before['selection'])!=1 or len(before['admission'])!=1
            or planrow['plan_sha256']!=source_sha or manifest['source_plan_sha256']!=source_sha
            or type(subject) is not tuple or any(type(subject[i]) is not str for i in (0,1,2,5))
            or any(type(subject[i]) is not int for i in (3,4))):
        raise ValueError('actual selected Source20 phase subject differs')
    conn=db.get_connection()
    if type(conn) is not sqlite3.Connection or conn.in_transaction:raise ValueError('actual isolated phase connection required')
    from trading.allocation_replay_basis_v1 import native_funding_count_data
    from core.futrend_allocation_native_batches_v2 import _source_native_at_data,_selected_prefix_snapshot_proof_data
    count=native_funding_count_data(source['source_facts']['funding'])
    event_id=None if not count else _source_native_at_data(source,0,conn)['event_id']
    guards=dict(runtime_scope=scope,symbol=symbol,expected_row=row,expected_claim_extra=extra,
        expected_claim_sha256=snapshot['claim_sha256'],expected_carrier_sha256=snapshot['carrier_sha256'],
        expected_bookings_sha256=snapshot['bookings_sha256'],expected_events_sha256=snapshot['events_sha256'])
    prefix_proof=None
    if snapshot.get('schema') in (2,3) and before['admission'][0][31]==2:
        if snapshot.get('schema')==3:
            prefix_proof,descriptor_count=_selected_terminal_prefix_snapshot_proof_data(conn,source,snapshot,before,
                expected_row=row,expected_claim_extra=extra)
        else:prefix_proof,descriptor_count=_selected_prefix_snapshot_proof_data(conn,source,snapshot,before)
        actual_base=dict(events=(),event_sequence=snapshot['event_sequence'],
            descriptor_keys=_ActualPrefixDescriptorKeys(conn,subject,snapshot['prefix_epoch'],snapshot['schema_cookie'],descriptor_count))
        raw=_read_actual_source20_event_raw_snapshot(conn,source,symbol=symbol,event_id=event_id,
            source_plan_sha256=source_sha,include_inventory=False,_defer_prefix_bodies=True,_actual_prefix_base=actual_base)
        _validate_actual_prefix_base_data(raw['shared'],source,**guards)
        actual_prefix_sha256=prefix_proof[1]
        current=_prepare_source20_selection_data(raw,source,conn=conn,current_preimage=tuple(guards[k] for k in
            ('expected_claim_sha256','expected_carrier_sha256','expected_bookings_sha256','expected_events_sha256')),prefix_proof=prefix_proof)
    else:
        if snapshot.get('schema')==3:raise ValueError('terminal resume cannot use a full-array legacy prefix')
        raw=_read_actual_source20_event_raw_snapshot(conn,source,symbol=symbol,event_id=event_id,
            source_plan_sha256=source_sha,include_inventory=False)
        _validate_raw_guard_context(raw['shared'],source,**guards)
        actual_prefix_sha256=_actual_source20_prefix_fingerprint_data(raw['shared'])
        current=_prepare_source20_selection_data(raw,source,conn=conn,current_preimage=tuple(guards[k] for k in
            ('expected_claim_sha256','expected_carrier_sha256','expected_bookings_sha256','expected_events_sha256')))
    pending=current.get('pending_item')
    if (current.get('mode')!='resume' or type(pending) is not dict or len(before['pending'])!=1
            or before['pending'][0][1]!=pending.get('native_index')
            or before['pending'][0][3]!=pending.get('native_event_id')
            or not _same_raw_snapshot(raw['replay_head']['selections'][:1],before['selection'])
            or not _same_raw_snapshot(raw['replay_head']['admission'],before['admission'])
            or not _same_raw_snapshot(raw['shared']['claim'],before['claim'])
            or (prefix_proof is None and before['admission'][0][-6:]!=('integer',1,'text',actual_prefix_sha256,'null',None))
            or (prefix_proof is not None and (before['admission'][0][31]!=2 or before['admission'][0][33]!=actual_prefix_sha256
                or before['admission'][0][35]!=prefix_proof[0]))
            or raw['prefix_epoch']!=before['prefix_epoch'] or raw['schema_cookie']!=before['schema_cookie']):
        raise ValueError('actual selected Source20 phase changed during qualification')
    domain=prepare_current_domain_basis_data(source,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
    basis=prepare_selected_source20_basis_from_sealed_data(manifest,_ActualReplayNodeLookup(conn))
    phase=selected_source20_request_phase_data(basis,domain_basis=domain)
    if type(phase) is not types.GeneratorType or phase.gi_code is not selected_source20_request_phase_data.__code__:
        raise ValueError('actual original Source20 phase generator required')
    try:
        ready=next(phase)
        if (type(ready) is not dict or set(ready)!={'schema','kind','phase_identity','source_plan_sha256','domain_common_root','authority_flags'}
                or ready['schema']!=1 or ready['kind']!='selected_source20_private_request_phase_v1'
                or type(ready['phase_identity']) is not object or ready['source_plan_sha256']!=source_sha
                or ready['domain_common_root']!=domain.common_sha256
                or type(ready['authority_flags']) is not dict or set(ready['authority_flags'])!=set(authority_flags())
                or any(value is not False for value in ready['authority_flags'].values())):
            raise ValueError('actual original Source20 phase ready projection differs')
        _source20_owners_unchanged(owners,revalidate=True);_require_worker_context(host,scope)
        handle=_ActualSource20ResumePhase((host,host.state,symbol,threading.current_thread(),subject,
            before['selection'][0],before['admission'][0],tuple(before['plans'][0][1::2]),source_sha,
            basis,domain,phase,ready['phase_identity'],owners,raw['prefix_epoch'],raw['schema_cookie']))
        _discard_actual_source20_resume_phase(host,symbol)
        _SOURCE20_RESUME_PHASES[(id(host),symbol)]=handle
        return handle
    except BaseException:
        phase.close();raise


# DATA-only control signal: it admits no source or financial operation.
SOURCE20_RECOLLECT_REQUIRED = object()

def read_selected_source20_worker_plan_db(host, symbol, row, extra, scope, snapshot, *, completed_publication=False):
    """Read a real unfinished Source20 selection before any new collector I/O.

    Actual SQL roots and original source validation are repeated by the worker
    writer. A returned DATA plan never grants source, cash, ACK or authority.
    """
    import sqlite3,threading,types
    if type(completed_publication) is not bool:
        raise ValueError('explicit completed-source read selection required')
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.allocation_replay_basis_v1 import reconstruct_source_plan_v20_data
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    worker,proof=_origin('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not worker.__code__ or frame.f_globals is not worker.__globals__
                or not proof.matches(worker) or frame.f_locals.get('host') is not host
                or frame.f_locals.get('symbol')!=symbol or frame.f_locals.get('row') is not row
                or frame.f_locals.get('extra') is not extra or frame.f_locals.get('scope') is not scope
                or frame.f_locals.get('snapshot') is not snapshot):
            raise ValueError('actual original worker source20-read frame required')
    finally:
        del frame
    _require_worker_context(host,scope)
    p,db=_codec(),_db();carrier=snapshot['carrier'];identity=snapshot['entry_identity']
    slot=(p.digest(scope),carrier['entry_id'],identity['position_id'],carrier['physical_revision'],carrier['revision'])
    conn=db.get_connection()
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated source20 selection read required')
    cols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','selection_revision',
        'plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    plan_cols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'physical_set_sha256','claim_sha256','bookings_sha256','events_sha256','header_root','basis_root',
        'funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root',
        'replay_policy_root','manifest_body')
    claim_cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    def take():
        started=False
        try:
            conn.execute('BEGIN');started=True;budget=dict(bytes=131072,maximum=MAX_SQL_PAYLOAD_BYTES)
            claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
            if len(claims)!=1:raise ValueError('actual source20 claim absent or conflicted')
            claim=tuple(_typed_sql_row(tuple(r[k] for k in claim_cols)) for r in claims)
            selection=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_selections_v4',columns=cols,
                predicate='scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?',
                params=slot,ordering=('-selection_revision',),limit=1,row_cap=32768,budget=budget,head_only=True)
            plans=work=completion=admission=abort=pending=rebinding=();stats=()
            prefix_epoch=None;schema_cookie=None;native_batch=None;native_head_epoch=None
            if selection:
                from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
                prefix_epoch=_read_actual_prefix_epoch_db(conn,slot[1],slot[0],scope['venue'],slot[2])
                cookie=conn.execute('PRAGMA main.schema_version').fetchone()
                if cookie is None or len(cookie)!=1 or type(cookie[0]) is not int or cookie[0]<0:
                    raise ValueError('actual source20 schema version required')
                schema_cookie=cookie[0]
                key=p.hash_text(selection[0][13])
                plans=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_plans_v4',columns=plan_cols,
                    predicate='plan_sha256=?',params=(key,),ordering=('plan_sha256',),limit=1,row_cap=266240,budget=budget)
                admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
                    'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
                    'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
                admission=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_admissions_v1',columns=admcols,
                    predicate='scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=? AND selection_revision=?',
                    params=(*slot,selection[0][11]),ordering=('admission_id',),limit=1,row_cap=32768,budget=budget)
                if len(admission)!=1 or type(admission[0][1]) is not int or admission[0][1]<=0:
                    raise ValueError('actual source20 selected admission absent')
                aid=admission[0][1];native_batch=_read_native_batch_db(conn,aid)
                if native_batch is not None:
                    from core.futrend_allocation_native_batches_v2 import _read_native_head_epoch_db
                    native_head_epoch=_read_native_head_epoch_db(conn,slot[0],slot[2])
                rebinding=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_rebindings_v1',
                    columns=('admission_id','prefix_epoch','schema_cookie','prefix_fingerprint_sha256'),
                    predicate='admission_id=?',params=(aid,),ordering=('-prefix_epoch',),limit=1,
                    row_cap=32768,budget=budget,head_only=True)
                abortcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
                    'selection_revision','old_claim_sha256','current_claim_sha256','current_carrier_sha256',
                    'current_bookings_sha256','current_events_sha256','actual_headset_sha256','prefix_epoch',
                    'schema_cookie','last_delta_index','prefix_fingerprint_version','prefix_fingerprint_sha256','admission_id')
                abort=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_source_aborts_v1',columns=abortcols,
                    predicate='admission_id=?',params=(aid,),ordering=('admission_id',),limit=1,row_cap=32768,budget=budget)
                workcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
                    'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','native_index_root','work_count','admission_id')
                work=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_source_workplans_v4',columns=workcols,
                    predicate='admission_id=?',params=(aid,),ordering=('admission_id',),limit=1,row_cap=32768,budget=budget)
                donecols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
                    'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','actual_headset_sha256','native_index_root','admission_id')
                completion=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_source_completion_v4',columns=donecols,
                    predicate='admission_id=?',params=(aid,),ordering=('admission_id',),limit=1,row_cap=32768,budget=budget)
                if len(work)!=1 or type(work[0][-3]) is not int or not 0<=work[0][-3]<=500:
                    raise ValueError('actual selected source20 workplan count differs')
                last=conn.execute('SELECT native_index FROM futrend_allocation_source_delta_v4 '
                    'WHERE admission_id=? ORDER BY native_index DESC LIMIT 1',(aid,)).fetchone()
                if last is not None and (type(last[0]) is not int or not 0<=last[0]<=(499 if native_batch is None else native_batch['sequence'][2]-1)):
                    raise ValueError('actual indexed source20 last delta differs')
                after=-1 if last is None else last[0]
                predicate='admission_id=? AND native_index>?';params=(aid,after)
                if native_batch is not None:predicate+=' AND native_batch_index=?';params+=(native_batch['batch'][1],)
                pending=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_source_workitems_v4',
                    columns=('native_index','native_event_id'),predicate=predicate,params=params,
                    ordering=('native_index',),limit=1,row_cap=32768,budget=budget,head_only=True)
                if pending and (type(pending[0][1]) is not int or not after<pending[0][1]<=(499 if native_batch is None else native_batch['sequence'][2]-1)
                        or type(pending[0][3]) is not str or not 1<=len(pending[0][3])<=20):
                    raise ValueError('actual indexed source20 pending item differs')
                stats=(work[0][-3] if native_batch is None else native_batch['batch'][4],1 if pending else 0)
            conn.commit();started=False
            return dict(claim=claim,selection=selection,plans=plans,work=work,completion=completion,
                admission=admission,abort=abort,rebinding=rebinding,pending=pending,stats=stats,
                prefix_epoch=prefix_epoch,schema_cookie=schema_cookie,native_batch=native_batch,native_head_epoch=native_head_epoch)
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual source20 selection read')
            raise
    before=take()
    actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(claim_cols,before['claim'][0][1::2])),
        runtime_scope=scope,symbol=symbol,expected_row=row,expected_claim_extra=extra)
    if (actual['claim_sha256']!=snapshot['claim_sha256'] or p.digest(actual['carrier'])!=snapshot['carrier_sha256']):
        raise ValueError('actual source20 claim/carrier changed before selected-plan read')
    if not before['selection']:
        _discard_actual_source20_resume_phase(host,symbol)
        return None
    if len(before['plans'])!=1 or len(before['work'])!=1:
        raise ValueError('actual selected source20 workplan or manifest absent')
    planrow=dict(zip(plan_cols,before['plans'][0][1::2]));selected=before['selection'][0][1::2]
    workcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','native_index_root','work_count','admission_id')
    work=dict(zip(workcols,before['work'][0][1::2]));stats=before['stats']
    admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    if len(before['admission'])!=1 or (before['completion'] and before['abort']):
        raise ValueError('actual selected source20 admission lifecycle differs')
    admission=dict(zip(admcols,before['admission'][0][1::2]))
    if type(admission['prefix_fingerprint_version']) is not int or admission['prefix_fingerprint_version'] not in (1,2):
        raise ValueError('actual Source20 admission prefix version differs')
    if admission['prefix_fingerprint_version']==2:_validate_actual_v2_admission_stage_db(admission)
    elif admission['prefix_stage_operation_id'] is not None:
        raise ValueError('actual V1 admission cannot claim a V2 prefix stage')
    p.hash_text(admission['prefix_fingerprint_sha256'])
    effective_epoch=admission['prefix_epoch']
    if before['rebinding']:
        rebind_cols=('admission_id','prefix_epoch','schema_cookie','prefix_fingerprint_sha256')
        rebind=dict(zip(rebind_cols,before['rebinding'][0][1::2]))
        if (rebind['admission_id']!=admission['admission_id'] or type(rebind['prefix_epoch']) is not int
                or rebind['prefix_epoch']<=effective_epoch or type(rebind['schema_cookie']) is not int
                or rebind['schema_cookie']<0 or rebind['prefix_fingerprint_sha256']!=admission['prefix_fingerprint_sha256']):
            raise ValueError('actual unchanged Source20 prefix rebind differs')
        effective_epoch=rebind['prefix_epoch']
    if (tuple(selected[:5])!=slot or planrow['plan_sha256']!=selected[6] or planrow['source_plan_version']!=20
            or tuple(planrow[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=slot
            or work['plan_sha256']!=planrow['plan_sha256']
            or (before.get('native_batch') is None and work['work_count']!=stats[0])
            or (before.get('native_batch') is not None and (before['native_batch']['initial_batch_count']!=work['work_count']
                or before['native_batch']['batch'][4]!=stats[0]))
            or not 0<=stats[1]<=stats[0]<=500
            or work['admission_id']!=admission['admission_id'] or admission['plan_sha256']!=planrow['plan_sha256']
            or tuple(admission[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=slot
            or admission['selection_revision']!=selected[5]
            or any(work[k]!=admission[k] for k in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256'))
            or work['bookings_sha256']!=planrow['bookings_sha256']
            or work['events_sha256']!=planrow['events_sha256'] or work['native_index_root']!=planrow['native_index_root']):
        raise ValueError('actual selected source20 workplan/claim differs')
    if before['completion']:
        _discard_actual_source20_resume_phase(host,symbol)
        donecols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
            'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','actual_headset_sha256','native_index_root','admission_id')
        if len(before['completion'])!=1 or stats[1]!=0:raise ValueError('actual source20 completion is inconsistent')
        done=dict(zip(donecols,before['completion'][0][1::2]))
        if (tuple(done[k] for k in ('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'))!=slot
                or done['plan_sha256']!=planrow['plan_sha256'] or done['admission_id']!=admission['admission_id'] or done['claim_sha256']!=work['claim_sha256']
                or done['carrier_sha256']!=work['carrier_sha256'] or done['bookings_sha256']!=work['bookings_sha256']
                or done['events_sha256']!=work['events_sha256'] or done['initial_headset_sha256']!=work['initial_headset_sha256']
                or done['native_index_root']!=work['native_index_root']):
            raise ValueError('actual source20 completion/source projection differs')
        p.hash_text(done['actual_headset_sha256'])
        if not _same_raw_snapshot(before,take()) or not proof.matches(worker):
            raise ValueError('actual completed source20 selection changed during read')
        if not completed_publication:
            return None
        # This is retained DATA, never a cash grant. The separate publication
        # owner must verify every native payment/receipt and full R1 result and
        # repeat the complete finite metadata CAS before any financial effect.
        if before['native_batch'] is None:
            return None
        if (any(work[key]!=snapshot[key] for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))
                or before['prefix_epoch']!=effective_epoch):
            return None
        if type(planrow['manifest_body']) is not bytes:
            raise ValueError('actual completed source manifest BLOB required')
        manifest=db._batch_plan_json_db(planrow['manifest_body'].decode('utf8'),262144)
        for key in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
                'source_facts_root','publication_root','replay_policy_root'):
            if planrow[key]!=manifest.get(key):
                raise ValueError('actual completed source root differs')
        plan=reconstruct_source_plan_v20_data(manifest,_ActualReplayNodeLookup(conn))
        if p.digest(plan)!=planrow['plan_sha256'] or not _same_raw_snapshot(before,take()) or not proof.matches(worker):
            raise ValueError('actual completed source changed during publication read')
        _require_worker_context(host,scope)
        return dict(kind='completed_source20_publication_basis_data_v1',source_plan=plan,
            admission=admission,completion=done,selection=tuple(selected),plan_row=planrow,
            work=work,native_batch=before['native_batch'],head_epoch=before['native_head_epoch'],
            prefix_epoch=before['prefix_epoch'],schema_cookie=before['schema_cookie'],
            claim_raw=before['claim'],prefix_rebinding=before['rebinding'])
    if completed_publication:
        return None
    if before['abort']:
        from core.futrend_allocation_native_batches_v2 import _validated_native_abort_data
        _discard_actual_source20_resume_phase(host,symbol)
        abortcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
            'selection_revision','old_claim_sha256','current_claim_sha256','current_carrier_sha256',
            'current_bookings_sha256','current_events_sha256','actual_headset_sha256','prefix_epoch',
            'schema_cookie','last_delta_index','prefix_fingerprint_version','prefix_fingerprint_sha256','admission_id')
        aborted=dict(zip(abortcols,before['abort'][0][1::2]))
        if (aborted['admission_id']!=admission['admission_id'] or aborted['plan_sha256']!=planrow['plan_sha256']
                or aborted['selection_revision']!=selected[5] or aborted['old_claim_sha256']!=work['claim_sha256']
                or (aborted['prefix_fingerprint_version']!=admission['prefix_fingerprint_version'] or
                    (aborted['prefix_fingerprint_sha256']==admission['prefix_fingerprint_sha256']
                        and all(aborted['current_'+key]==work[key] for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))
                        and not _validated_native_abort_data(conn,aborted)))):
            raise ValueError('actual stored source20 abort differs')
        if not _same_raw_snapshot(before,take()) or not proof.matches(worker):
            raise ValueError('actual aborted source20 selection changed during read')
        return None
    if (all(work[key]==snapshot[key] for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))
            and before['prefix_epoch']!=effective_epoch):
        # The genuine unchanged retained source can requalify its prefix after
        # a checked schema-cookie change. Resume it before any collector I/O;
        # only the original writer may publish a fresh epoch/cookie rebind.
        if type(planrow['manifest_body']) is not bytes:raise ValueError('actual retained source manifest BLOB required')
        retained_manifest=db._batch_plan_json_db(planrow['manifest_body'].decode('utf8'),262144)
        plan=reconstruct_source_plan_v20_data(retained_manifest,_ActualReplayNodeLookup(conn))
        if p.digest(plan)!=planrow['plan_sha256'] or not _same_raw_snapshot(before,take()) or not proof.matches(worker):
            raise ValueError('actual retained source changed before prefix requalification')
        _discard_actual_source20_resume_phase(host,symbol);_require_worker_context(host,scope)
        return plan
    if (work['claim_sha256']!=snapshot['claim_sha256'] or work['carrier_sha256']!=snapshot['carrier_sha256']
            or work['bookings_sha256']!=snapshot['bookings_sha256'] or work['events_sha256']!=snapshot['events_sha256']
            or before['prefix_epoch']!=effective_epoch):
        _discard_actual_source20_resume_phase(host,symbol)
        # The signal allows only a real new collection; a bound writer must
        # still durably abort this exact selection under fresh State/SQL CAS.
        if not _same_raw_snapshot(before,take()) or not proof.matches(worker):
            raise ValueError('actual stale source20 selection changed during read')
        return SOURCE20_RECOLLECT_REQUIRED
    if type(planrow['manifest_body']) is not bytes:raise ValueError('actual source20 manifest BLOB required')
    manifest=db._batch_plan_json_db(planrow['manifest_body'].decode('utf8'),262144)
    for key in ('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root','source_facts_root','publication_root','replay_policy_root'):
        if planrow[key]!=manifest.get(key):raise ValueError('actual selected Source20 root differs')
    if before.get('native_batch') is not None:
        from core.futrend_allocation_native_batches_v2 import _effective_native_head_epoch
        if before['native_head_epoch']!=_effective_native_head_epoch(before['native_batch']):
            _discard_actual_source20_resume_phase(host,symbol)
            plan=reconstruct_source_plan_v20_data(manifest,_ActualReplayNodeLookup(conn))
            if p.digest(plan)!=planrow['plan_sha256'] or not _same_raw_snapshot(before,take()):
                raise ValueError('actual native comparison source changed during resume')
            return plan
    cached=_SOURCE20_RESUME_PHASES.get((id(host),symbol))
    if cached is not None:
        valid=(type(cached) is _ActualSource20ResumePhase and len(cached)==16 and cached[0] is host
            and cached[1] is host.state and cached[2]==symbol and cached[3] is threading.current_thread()
            and cached[4]==(slot[0],slot[1],slot[2],slot[3],slot[4],scope['venue'])
            and _same_raw_snapshot(cached[5],before['selection'][0])
            and _same_raw_snapshot(cached[6],before['admission'][0])
            and _same_raw_snapshot(cached[7],tuple(before['plans'][0][1::2]))
            and cached[8]==planrow['plan_sha256'] and cached[14]==before['prefix_epoch']
            and cached[15]==before['schema_cookie'] and type(cached[11]) is types.GeneratorType
            and cached[11].gi_frame is not None and cached[11].gi_frame.f_locals.get('basis') is cached[9]
            and cached[11].gi_frame.f_locals.get('domain_basis') is cached[10]
            and cached[11].gi_frame.f_locals.get('token') is cached[12]
            and cached[11].gi_frame.f_locals.get('thread') is cached[3])
        if valid:
            _source20_owners_unchanged(cached[13])
            if not _same_raw_snapshot(before,take()) or not proof.matches(worker):
                _discard_actual_source20_resume_phase(host,symbol)
                raise ValueError('actual retained phase selection changed during read')
            return cached
        _discard_actual_source20_resume_phase(host,symbol)
    plan=reconstruct_source_plan_v20_data(manifest,_ActualReplayNodeLookup(conn))
    if (p.digest(plan)!=planrow['plan_sha256'] or tuple((p.digest(plan['header']['scope']),plan['header']['entry_id'],
            plan['header']['position_id'],plan['header']['physical_revision'],plan['header']['base_carrier_revision']))!=slot):
        raise ValueError('actual selected source20 reconstruction differs')
    after=take()
    if not _same_raw_snapshot(before,after) or not proof.matches(worker):
        raise ValueError('actual source20 selection changed during read; retry')
    _require_worker_context(host,scope)
    if before['pending']:
        return _create_actual_source20_resume_phase(host,symbol,row,extra,scope,snapshot,plan,before,manifest,planrow)
    return plan


def _stage_source20_worker_node_data(plan, nodes, guards):
    """Stage topological immutable DATA under the actual original worker frame."""
    from core.futrend_allocation_dag_sql_v1 import _iter_prepared_replay_sql_pages,_stage_replay_node_page_db
    from trading.futrend_cash_commit_recovery import _require_worker_context
    origin,binding,host=_worker_plan_origin(plan,guards);code=origin.__code__;glob=origin.__globals__
    conn=_db().get_connection();db=_db();pages=0
    if conn.in_transaction:raise ValueError('source20 staging refuses borrowed transaction')
    for page in _iter_prepared_replay_sql_pages(nodes):
        check,proof,current=_worker_plan_origin(plan,guards)
        if (check is not origin or current is not host or origin.__code__ is not code
                or origin.__globals__ is not glob or not binding.matches(origin) or not proof.matches(check)):
            raise ValueError('actual original worker changed before source20 staging')
        _require_worker_context(host,guards['runtime_scope'])
        started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            _stage_replay_node_page_db(conn,page)
            # The original worker/source bindings are checked outside the writer
            # lock; these immutable nodes remain unqualified DATA if interrupted.
            conn.commit();started=False;pages+=1
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'source20 DATA staging')
            raise
        check,proof,current=_worker_plan_origin(plan,guards)
        if (check is not origin or current is not host or origin.__code__ is not code
                or origin.__globals__ is not glob or not binding.matches(origin) or not proof.matches(check)):
            raise ValueError('actual original worker changed after source20 staging')
    return pages


def _stage_source20_worker_nodes(plan, package, guards, *, actual_backfill=None, stage_event=True):
    """Stage sealed original-node DATA in small independent writer transactions.

    No source/financial authority is produced. Only an actual bound worker may
    call this; final source validation, State reservation and SQL CAS are separate.
    """
    from core.futrend_allocation_dag_sql_v1 import _prepare_complete_source20_data
    if actual_backfill is None:
        _prepare_complete_source20_data(plan,package)
    else:
        from trading.allocation_replay_basis_v1 import validate_event_replay_package_data
        p=_codec();replay=validate_event_replay_package_data(package)
        if (type(actual_backfill) is not dict or package['manifest']['source_plan_version']!=3
                or package['manifest']['legacy_original_plan_sha256']!=p.digest(actual_backfill['plan'])
                or package['event_record']['event_id'] not in actual_backfill['basis'].results
                or p.canonical(replay['result'])!=p.canonical(actual_backfill['basis'].results[package['event_record']['event_id']])):
            raise ValueError('actual selected original backfill DATA differs')
    if type(stage_event) is not bool or actual_backfill is not None and not stage_event:
        raise ValueError('closed staged-event mode required')
    nodes=package['nodes']
    if not stage_event:
        from trading.allocation_replay_basis_v1 import node_child_keys
        if type(nodes) is not dict:raise ValueError('actual ordered source node DATA required')
        roots=('header_root','basis_root','funding_root','native_index_root','legacy_prefix_root',
            'source_facts_root','publication_root','replay_policy_root')
        pending=[package['manifest'][key] for key in roots if package['manifest'][key] is not None]
        required=set()
        while pending:
            key=pending.pop()
            if key in required:continue
            if key not in nodes:raise ValueError('actual complete source node closure absent')
            required.add(key);pending.extend(child for _,child in node_child_keys(nodes[key]))
        nodes={key:body for key,body in nodes.items() if key in required}
    return _stage_source20_worker_node_data(plan,nodes,guards)


def _read_actual_allocation_raw_snapshot(conn,plan,*,symbol,candidate_plan_key):
    if conn.in_transaction:raise ValueError('actual allocation snapshot refuses borrowed transaction')
    db=_db();started=False
    try:
        conn.execute('BEGIN');started=True
        raw=_capture_allocation_raw_snapshot(conn,plan,symbol=symbol,candidate_plan_key=candidate_plan_key)
        conn.commit();started=False
        return raw
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'schema19 actual raw read')
        raise


def read_futrend_allocation_heads_db(plan,**guards):
    p,db=_codec(),_db();plan=p.validate_plan(plan);key=p.digest(plan)
    raw=_read_actual_allocation_raw_snapshot(db.get_connection(),plan,symbol=guards['symbol'],candidate_plan_key=key)
    _validate_raw_guard_context(raw,plan,**guards)
    validated=_validate_schema19_raw_snapshot(raw['schema19'],plan['header'])
    return dict(selection=validated['selection'],revisions=validated['revisions'])


def _commit_actual_source20_completion(plan, guards, raw, completion_row, source20_owners, event_id, *, zero_data=None, prefix_proof):
    """Commit one genuine domain-scanned completion under State and SQL CAS."""
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from bot_utils.trade_state import TradeState
    parent,parent_proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not parent_proof.matches(parent) or frame.f_locals.get('plan') is not plan
                or frame.f_locals.get('guards') is not guards or frame.f_locals.get('raw') is not raw
                or frame.f_locals.get('completion_row') is not completion_row
                or frame.f_locals.get('source20_owners') is not source20_owners
                or frame.f_locals.get('event_id')!=event_id
                or frame.f_locals.get('zero_data') is not zero_data
                or frame.f_locals.get('prefix_proof') is not prefix_proof):
            raise ValueError('actual original source20 completion parent frame required')
    finally:del frame
    if type(prefix_proof) is not tuple or len(prefix_proof)!=4 or type(prefix_proof[0]) is not int or prefix_proof[0]<=0:
        raise ValueError('actual verified streamed prefix required')
    prefix_fingerprint_sha256=_codec().hash_text(prefix_proof[1])
    origin,binding,host=_worker_plan_origin(plan,guards);code=origin.__code__;glob=origin.__globals__
    _worker_source20_evidence(plan,guards);_source20_owners_unchanged(source20_owners)
    bindings=_bind_actual_allocation_state_guard();guard_body=bindings[2]
    flush,flush_binding=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_binding.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual State flush required before source20 completion')
    db=_db();conn=db.get_connection();source_key=_codec().digest(plan);scope_sha256=_codec().digest(plan['header']['scope'])
    if conn.in_transaction or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0:
        raise ValueError('actual isolated completion transaction required')
    specs=deepcopy(_SOURCE20_INSERT_SPECS)
    header=plan['header'];subject=(scope_sha256,header['entry_id'],header['position_id'],header['physical_revision'],
        header['base_carrier_revision'],header['scope']['venue'])
    prior=raw['replay_head']['admission'];prior_id=None if not prior else prior[0][1]
    if prior_id is not None and (type(prior_id) is not int or prior_id<=0):
        raise ValueError('actual prior completion admission malformed')
    try:
        conn.execute('BEGIN');started=True
        fast_before=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=prior_id)
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'source20 completion metadata read')
        raise
    replay=raw['replay_head']
    if (not _same_raw_snapshot(fast_before['claim'],raw['shared']['claim'])
            or not _same_raw_snapshot(fast_before['selection'],replay['selections'][:1])
            or not _same_raw_snapshot(fast_before['original_selections'],replay['original_selections'])
            or not _same_raw_snapshot(fast_before['admission'],replay['admission'])
            or not _same_raw_snapshot(fast_before['workplan'],replay['workplan'])
            or not _same_raw_snapshot(fast_before['abort'],replay['abort'])
            or not _same_raw_snapshot(fast_before['completion'],replay['completion'])
            or not _same_raw_snapshot(fast_before['inventory'],raw['inventory'])
            or fast_before['prefix_epoch']!=raw['prefix_epoch'] or fast_before['schema_cookie']!=raw['schema_cookie']):
        raise ValueError('actual completion full/fast metadata changed; retry')
    if prior_id is not None:
        deltas=fast_before['progress']['deltas'];last=-1 if not deltas else deltas[-1][3]
        if last!=replay['progress_meta'][0]-1:raise ValueError('actual completion progress changed; retry')
    reservation=guard_body(host.state,guards['symbol'],expected_row=guards['expected_row']);primary_error=None
    try:
        owner,row,revision=next(reservation)
        _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
        _source20_owners_unchanged(source20_owners);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:
                raise ValueError('actual source20 completion FKs required')
            fresh=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=prior_id)
            if not _same_raw_snapshot(fresh,fast_before):raise ValueError('actual source20 completion metadata changed; retry')
            if origin.__code__ is not code or origin.__globals__ is not glob or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs):
                raise ValueError('actual completion worker or SQL schema owner changed')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            if zero_data is not None:
                if (type(zero_data) is not dict or set(zero_data)!={'plan_row','selection','workplan'}
                        or zero_data['workplan'][-1]!=0):
                    raise ValueError('closed actual source20 zero-work preparation required')
                retained_source_row=_retain_source20_content_row_db(conn,zero_data['plan_row'])
                _insert_source20_exact_row_db(conn,'futrend_allocation_selections_v4',zero_data['selection'])
                admission_id=_insert_actual_source20_admission_db(conn,zero_data['selection'],
                    claim_sha256=guards['expected_claim_sha256'],carrier_sha256=guards['expected_carrier_sha256'],
                    bookings_sha256=guards['expected_bookings_sha256'],events_sha256=guards['expected_events_sha256'],
                    initial_headset_sha256=zero_data['workplan'][10],prefix_epoch=raw['prefix_epoch'],schema_cookie=raw['schema_cookie'],
                    prefix_fingerprint_sha256=prefix_fingerprint_sha256,prefix_fingerprint_version=2,
                    prefix_stage_operation_id=prefix_proof[0])
                actual_workplan=zero_data['workplan']+(admission_id,)
                _insert_source20_exact_row_db(conn,'futrend_allocation_source_workplans_v4',actual_workplan)
            else:
                selected=raw['replay_head']['admission']
                if len(selected)!=1 or type(selected[0][1]) is not int or selected[0][1]<=0:
                    raise ValueError('actual source20 completion admission absent')
                admission_id=selected[0][1]
            completion_row=completion_row+(admission_id,)
            _insert_source20_exact_row_db(conn,'futrend_allocation_source_completion_v4',completion_row)
            after=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=admission_id)
            if (not _same_raw_snapshot(after['completion'],(_typed_sql_row(completion_row),))
                    or len(after['admission'])!=1 or after['admission'][0][1]!=admission_id):
                raise ValueError('actual source20 completion/admission postimage differs')
            stable=('claim','original_selections','prefix_epoch','schema_cookie','inventory')
            if any(not _same_raw_snapshot(fast_before[key],after[key]) for key in stable):
                raise ValueError('actual completion Claim/heads/prefix changed')
            if zero_data is None:
                if fast_before['completion'] or any(not _same_raw_snapshot(fast_before[key],after[key])
                        for key in ('selection','admission','workplan','abort','progress')):
                    raise ValueError('actual source20 completion workplan changed')
            else:
                if (not _same_raw_snapshot(after['selection'],(_typed_sql_row(zero_data['selection']),))
                        or not _same_raw_snapshot(after['workplan'],(_typed_sql_row(actual_workplan),))
                        or after['abort'] or after['progress']!=dict(items=(),deltas=(),memberships=())):
                    raise ValueError('actual zero-work source20 admission postimage differs')
            if (origin.__code__ is not code or origin.__globals__ is not glob
                    or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs)):
                raise ValueError('actual completion worker owner changed before commit')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'source20 completion')
            raise
    except BaseException as error:
        primary_error=error;raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary_error is None:raise
    return True


def _commit_actual_source20_new_workplan(plan, guards, raw, admission_data, source20_owners, *, prefix_proof):
    """Commit actual validated Source selection/work only; no event or cash.

    Source roots and native work memberships are validated/staged before the
    reservation. A fresh bounded SQL metadata/epoch CAS precedes admission.
    """
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from bot_utils.trade_state import TradeState
    parent,proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or frame.f_locals.get('plan') is not plan
                or frame.f_locals.get('guards') is not guards or frame.f_locals.get('raw') is not raw
                or frame.f_locals.get('admission_data') is not admission_data
                or frame.f_locals.get('source20_owners') is not source20_owners
                or frame.f_locals.get('prefix_proof') is not prefix_proof):
            raise ValueError('actual original new Source20 admission parent required')
    finally:del frame
    if (type(admission_data) is not dict or set(admission_data)!={'plan_row','selection','workplan','workitems','memberships'}
            or type(admission_data['workitems']) is not tuple or not admission_data['workitems']
            or len(admission_data['workitems'])!=len(admission_data['memberships'])):
        raise ValueError('closed actual nonempty Source20 workplan required')
    if type(prefix_proof) is not tuple or len(prefix_proof)!=4 or type(prefix_proof[0]) is not int or prefix_proof[0]<=0:
        raise ValueError('actual verified streamed prefix required')
    prefix_fingerprint_sha256=_codec().hash_text(prefix_proof[1])
    origin,binding,host=_worker_plan_origin(plan,guards);code=origin.__code__;glob=origin.__globals__
    _worker_source20_evidence(plan,guards);_source20_owners_unchanged(source20_owners)
    db,p=_db(),_codec();conn=db.get_connection();header=plan['header'];scope_sha=p.digest(header['scope'])
    subject=(scope_sha,header['entry_id'],header['position_id'],header['physical_revision'],
        header['base_carrier_revision'],header['scope']['venue'])
    if conn.in_transaction or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0:
        raise ValueError('actual isolated Source20 admission connection required')
    prior=raw['replay_head']['admission'];prior_id=None if not prior else prior[0][1];started=False
    try:
        conn.execute('BEGIN');started=True
        before=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=prior_id)
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 admission metadata read')
        raise
    replay=raw['replay_head']
    if (not _same_raw_snapshot(before['claim'],raw['shared']['claim'])
            or not _same_raw_snapshot(before['selection'],replay['selections'][:1])
            or not _same_raw_snapshot(before['original_selections'],replay['original_selections'])
            or not _same_raw_snapshot(before['admission'],replay['admission'])
            or not _same_raw_snapshot(before['workplan'],replay['workplan'])
            or not _same_raw_snapshot(before['abort'],replay['abort'])
            or not _same_raw_snapshot(before['completion'],replay['completion'])
            or not _same_raw_snapshot(before['inventory'],raw['inventory'])
            or before['prefix_epoch']!=raw['prefix_epoch'] or before['schema_cookie']!=raw['schema_cookie']):
        raise ValueError('actual original admission full/fast preimage differs')
    if prior_id is not None:
        deltas=before['progress']['deltas'];last=-1 if not deltas else deltas[-1][3]
        if last!=replay['progress_meta'][0]-1:raise ValueError('actual prior Source20 progress changed')
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_proof.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual State flush required before Source20 admission')
    bindings=_bind_actual_allocation_state_guard();guard_body=bindings[2];specs=deepcopy(_SOURCE20_INSERT_SPECS)
    reservation=guard_body(host.state,guards['symbol'],expected_row=guards['expected_row']);primary=None
    try:
        owner,row,revision=next(reservation);_assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
        _source20_owners_unchanged(source20_owners);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:raise ValueError('actual Source20 admission FKs required')
            fresh=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=prior_id)
            if not _same_raw_snapshot(fresh,before):raise ValueError('actual Source20 admission preimage changed; retry')
            if (origin.__code__ is not code or origin.__globals__ is not glob or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs)):
                raise ValueError('actual Source20 admission owner changed')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            _retain_source20_content_row_db(conn,admission_data['plan_row'])
            selection=admission_data['selection']
            _insert_source20_exact_row_db(conn,'futrend_allocation_selections_v4',selection)
            aid=_insert_actual_source20_admission_db(conn,selection,
                claim_sha256=guards['expected_claim_sha256'],carrier_sha256=guards['expected_carrier_sha256'],
                bookings_sha256=guards['expected_bookings_sha256'],events_sha256=guards['expected_events_sha256'],
                initial_headset_sha256=admission_data['workplan'][10],prefix_epoch=raw['prefix_epoch'],schema_cookie=raw['schema_cookie'],
                prefix_fingerprint_sha256=prefix_fingerprint_sha256,prefix_fingerprint_version=2,
                    prefix_stage_operation_id=prefix_proof[0])
            for member in admission_data['memberships']:
                _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',member)
            workplan=admission_data['workplan']+(aid,)
            _insert_source20_exact_row_db(conn,'futrend_allocation_source_workplans_v4',workplan)
            workitems=tuple(item+(aid,) for item in admission_data['workitems'])
            for item in workitems:_insert_source20_exact_row_db(conn,'futrend_allocation_source_workitems_v4',item)
            after=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=aid)
            if (not _same_raw_snapshot(after['selection'],(_typed_sql_row(selection),))
                    or not _same_raw_snapshot(after['workplan'],(_typed_sql_row(workplan),))
                    or len(after['admission'])!=1 or after['admission'][0][1]!=aid or after['abort'] or after['completion']
                    or not _same_raw_snapshot(after['progress']['items'],tuple(_typed_sql_row(item) for item in workitems))
                    or not _same_raw_snapshot(after['progress']['memberships'],tuple(_typed_sql_row(member) for member in admission_data['memberships']))
                    or after['progress']['deltas']):
                raise ValueError('actual Source20 admission/work/membership postimage differs')
            if any(not _same_raw_snapshot(before[k],after[k]) for k in ('claim','original_selections','prefix_epoch','schema_cookie','inventory')):
                raise ValueError('actual Source20 admission changed Claim/prefix/head inventory')
            if origin.__code__ is not code or origin.__globals__ is not glob or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs):
                raise ValueError('actual Source20 admission owner changed before commit')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 workplan admission')
            raise
    except BaseException as error:
        primary=error;raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise
    return aid


def _capture_actual_source20_abort_progress_db(conn, admission_id, *, _budget=None):
    """Bounded exact worklist and delta preimage inside the caller transaction."""
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction or type(admission_id) is not int or admission_id<=0:
        raise ValueError('actual source20 abort progress transaction required')
    budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES) if _budget is None else _budget
    if (type(budget) is not dict or set(budget)!={'bytes','maximum'} or type(budget['bytes']) is not int
            or type(budget['maximum']) is not int or not 0<=budget['bytes']<=budget['maximum']<=MAX_SQL_PAYLOAD_BYTES):
        raise ValueError('actual bounded shared SQL work budget required')
    itemcols=('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root',
        'expected_head_version','expected_head_revision','expected_result_sha256','reason_mask','work_ordinal','admission_id')
    deltacols=('plan_sha256','native_index','scope_sha256','position_id','native_event_id','native_root',
        'completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id')
    items=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_source_workitems_v4',columns=itemcols,
        predicate='admission_id=?',params=(admission_id,),ordering=('native_index',),limit=500,row_cap=32768,budget=budget)
    deltas=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_source_delta_v4',columns=deltacols,
        predicate='admission_id=?',params=(admission_id,),ordering=('native_index',),limit=500,row_cap=32768,budget=budget)
    membercols=('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root')
    memberships=[]
    if items:
        plan_key=items[0][1]
        if type(plan_key) is not str or len(plan_key)!=64:raise ValueError('actual work Source key malformed')
        for offset in range(0,len(items),128):
            page=items[offset:offset+128];indexes=tuple(row[11] for row in page)
            if any(type(value) is not int or not 0<=value<=499 for value in indexes):
                raise ValueError('actual work native index malformed')
            marks=','.join('?' for _ in indexes)
            rows=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_native_memberships_v4',columns=membercols,
                predicate='plan_sha256=? AND native_index IN ('+marks+')',params=(plan_key,*indexes),
                ordering=('native_index',),limit=len(indexes),row_cap=32768,budget=budget)
            if len(rows)!=len(page):raise ValueError('actual durable native membership missing')
            memberships.extend(rows)
    return dict(items=items,deltas=deltas,memberships=tuple(memberships))


def _capture_actual_source20_abort_fast_db(conn, *, subject, symbol, admission_id):
    """Bounded SQL-only fresh CAS projection; no Source/descriptor replay."""
    import sqlite3
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual fast supersede transaction required')
    if (type(subject) is not tuple or len(subject)!=6 or any(type(subject[i]) is not str for i in (0,1,2,5))
            or any(type(subject[i]) is not int for i in (3,4)) or type(symbol) is not str):
        raise ValueError('actual immutable supersede subject required')
    scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,venue=subject
    db=_db();budget=dict(bytes=131072,maximum=MAX_SQL_PAYLOAD_BYTES)
    claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    claims=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
    if len(claims)!=1:raise ValueError('actual fast supersede claim absent or conflicted')
    claim=(_typed_sql_row(tuple(claims[0][k] for k in claimcols)),)
    slot=(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision)
    selectioncols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    workcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','native_index_root','work_count','admission_id')
    abortcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','old_claim_sha256','current_claim_sha256','current_carrier_sha256',
        'current_bookings_sha256','current_events_sha256','actual_headset_sha256','prefix_epoch',
        'schema_cookie','last_delta_index','prefix_fingerprint_version','prefix_fingerprint_sha256','admission_id')
    completioncols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256',
        'actual_headset_sha256','native_index_root','admission_id')
    def read(table,columns,predicate,params,order):
        return _bounded_raw_snapshot_rows(conn,table=table,columns=columns,predicate=predicate,params=params,
            ordering=order,limit=1,row_cap=32768,budget=budget,head_only=True)
    selection=read('futrend_allocation_selections_v4',selectioncols,
        'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?',slot,('-selection_revision',))
    originalcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_plan_sha256')
    original_selections=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_selections_v3',columns=originalcols,
        predicate='scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?',
        params=slot,ordering=('-selection_revision',),limit=2,row_cap=32768,budget=budget,head_only=True)
    if admission_id is None:
        if selection:raise ValueError('actual prior selection requires its own admission identity')
        admission=work=abort=completion=rebinding=();progress=dict(items=(),deltas=(),memberships=())
    else:
        if type(admission_id) is not int or admission_id<=0:raise ValueError('actual source20 admission identity required')
        admission=read('futrend_allocation_admissions_v1',admcols,'admission_id=?',(admission_id,),('admission_id',))
    if admission_id is not None:
        work=read('futrend_allocation_source_workplans_v4',workcols,'admission_id=?',(admission_id,),('admission_id',))
        abort=read('futrend_allocation_source_aborts_v1',abortcols,'admission_id=?',(admission_id,),('admission_id',))
        completion=read('futrend_allocation_source_completion_v4',completioncols,'admission_id=?',(admission_id,),('admission_id',))
        rebinding=read('futrend_allocation_prefix_rebindings_v1',
            ('admission_id','prefix_epoch','schema_cookie','prefix_fingerprint_sha256'),
            'admission_id=?',(admission_id,),('-prefix_epoch',))
        progress=_capture_actual_source20_abort_progress_db(conn,admission_id,_budget=budget)
    epoch=_read_actual_prefix_epoch_db(conn,entry_id,scope_sha256,venue,position_id)
    cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
    if type(epoch) is not int or epoch<=0 or type(cookie) is not int:
        raise ValueError('actual fast supersede epoch/schema absent')
    inventory=_capture_source20_inventory_raw(conn,scope_sha256=scope_sha256,position_id=position_id,_budget=budget)
    return dict(claim=claim,selection=selection,original_selections=original_selections,admission=admission,workplan=work,abort=abort,completion=completion,rebinding=rebinding,
        prefix_epoch=epoch,schema_cookie=cookie,inventory=inventory,progress=progress)


def _capture_actual_source20_phase_event_fast_db(conn, *, subject, symbol, admission_id, event_id, require_current=True):
    """Bounded selected-event SQL preimage; no Source/descriptor/resolver body.

    A true originally validated and still held Source phase plus actual prefix
    epoch are mandatory before this DATA projection can participate in CAS.
    """
    import sqlite3
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(subject) is not tuple
            or len(subject)!=6 or any(type(subject[i]) is not str for i in (0,1,2,5))
            or any(type(subject[i]) is not int for i in (3,4)) or type(symbol) is not str
            or type(admission_id) is not int or admission_id<=0 or type(event_id) is not str
            or not 1<=len(event_id)<=20 or type(require_current) is not bool):
        raise ValueError('actual immutable phase event subject required')
    scope,entry,pid,physical,carrier,venue=subject;db=_db();budget=dict(bytes=131072,maximum=MAX_SQL_PAYLOAD_BYTES)
    claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    claimrows=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
    if len(claimrows)!=1:raise ValueError('actual phase Claim absent or conflicted')
    claim=(_typed_sql_row(tuple(claimrows[0][key] for key in claimcols)),)
    def read(table,columns,predicate,params,ordering,limit=1,head=False):
        return _bounded_raw_snapshot_rows(conn,table=table,columns=columns,predicate=predicate,params=params,
            ordering=ordering,limit=limit,row_cap=32768,budget=budget,head_only=head)
    slot=(scope,entry,pid,physical,carrier);identity=(scope,pid,event_id)
    selcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','selection_revision',
        'plan_sha256','legacy_plan_sha256','previous_v19_revision','previous_v20_revision')
    selection=read('futrend_allocation_selections_v4',selcols,
        'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?',
        slot,('-selection_revision',),1,True)
    admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    admission=read('futrend_allocation_admissions_v1',admcols,'admission_id=?',(admission_id,),('admission_id',))
    workcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','native_index_root','work_count','admission_id')
    work=read('futrend_allocation_source_workplans_v4',workcols,'admission_id=?',(admission_id,),('admission_id',))
    native_batch=_read_native_batch_db(conn,admission_id)
    from core.futrend_allocation_native_batches_v2 import _read_native_head_epoch_db,_effective_native_head_epoch
    native_head_epoch=_read_native_head_epoch_db(conn,scope,pid) if native_batch is not None else None
    if require_current and native_batch is not None and native_head_epoch!=_effective_native_head_epoch(native_batch):
        raise ValueError('actual complete native inventory changed before selected event')
    abortcols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','old_claim_sha256','current_claim_sha256','current_carrier_sha256',
        'current_bookings_sha256','current_events_sha256','actual_headset_sha256','prefix_epoch',
        'schema_cookie','last_delta_index','prefix_fingerprint_version','prefix_fingerprint_sha256','admission_id')
    abort=read('futrend_allocation_source_aborts_v1',abortcols,'admission_id=?',(admission_id,),('admission_id',))
    donecols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','actual_headset_sha256','native_index_root','admission_id')
    completion=read('futrend_allocation_source_completion_v4',donecols,'admission_id=?',(admission_id,),('admission_id',))
    rebinding=read('futrend_allocation_prefix_rebindings_v1',
        ('admission_id','prefix_epoch','schema_cookie','prefix_fingerprint_sha256'),
        'admission_id=?',(admission_id,),('-prefix_epoch',))
    last=conn.execute('SELECT native_index FROM futrend_allocation_source_delta_v4 WHERE admission_id=? ORDER BY native_index DESC LIMIT 1',(admission_id,)).fetchone()
    last_index=-1 if last is None else last[0]
    if type(last_index) is not int or not -1<=last_index<=(499 if native_batch is None else native_batch['sequence'][2]-1):raise ValueError('actual phase delta cursor malformed')
    itemcols=('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root',
        'expected_head_version','expected_head_revision','expected_result_sha256','reason_mask','work_ordinal','admission_id')
    predicate='admission_id=? AND native_index>?';params=(admission_id,last_index)
    if native_batch is not None:predicate+=' AND native_batch_index=?';params+=(native_batch['batch'][1],)
    item=read('futrend_allocation_source_workitems_v4',itemcols,predicate,params,('native_index',),1,True)
    if require_current and (len(item)!=1 or item[0][9]!=event_id):
        raise ValueError('actual indexed next Source20 workitem differs')
    eventwhere='scope_sha256=? AND position_id=? AND native_event_id=?'
    inputcols=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms','settlement_economic_day',
        'signed_cost_num','signed_cost_den','native_payment_sha256','first_plan_sha256','legacy_event_record_id',
        'input_state','scalar_basis','source_witness_state')
    supcols=('scope_sha256','position_id','native_event_id','legacy_event_record_id','legacy_payload_sha256','first_plan_sha256')
    rev3cols=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256','plan_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den')
    rev20cols=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision','previous_v20_revision',
        'previous_resolution_sha256','legacy_input_event_id','new_input_event_id','plan_sha256','event_record_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den','admission_id')
    compcols=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind','exact_cost_num','exact_cost_den')
    result=dict(claim=claim,selection=selection,admission=admission,workplan=work,abort=abort,completion=completion,rebinding=rebinding,
        last_delta_index=last_index,next_item=item,
        inputs3=read('futrend_native_payment_inputs_v3',inputcols,eventwhere,identity,('native_event_id',)),
        inputs20=read('futrend_native_payment_inputs_v4',inputcols+('admission_id',),eventwhere,identity,('native_event_id',)),
        suppressions3=read('futrend_native_legacy_suppressions_v3',supcols,eventwhere,identity,('native_event_id',)),
        suppressions20=read('futrend_native_legacy_suppressions_v4',supcols+('legacy_input_event_id','new_input_event_id','admission_id'),eventwhere,identity,('native_event_id',)),
        heads3=read('futrend_allocation_revisions_v3',rev3cols,eventwhere,identity,('-revision',),2,True),
        heads20=read('futrend_allocation_revisions_v4',rev20cols,eventwhere,identity,('-revision',),2,True))
    for version in (3,20):
        table='futrend_allocation_components_v3' if version==3 else 'futrend_allocation_components_v4'
        revisions='futrend_allocation_revisions_v3' if version==3 else 'futrend_allocation_revisions_v4'
        orphan=read(table,compcols,eventwhere+' AND NOT EXISTS (SELECT 1 FROM '+revisions+' r WHERE r.scope_sha256='+table+
            '.scope_sha256 AND r.position_id='+table+'.position_id AND r.native_event_id='+table+
            '.native_event_id AND r.revision='+table+'.revision)',identity,('revision','consumer_id'),1,True)
        if orphan:raise ValueError('actual phase scoped orphan component exists')
        heads=result['heads'+str(version)];components=()
        if heads:
            revision=heads[0][7]
            if type(revision) is not int or revision<=0:raise ValueError('actual phase head revision malformed')
            components=read(table,compcols,eventwhere+' AND revision=?',(*identity,revision),('consumer_id',),129)
        result['components'+str(version)]=components
    # Include actual historical Admission/Selection and Source metadata rather
    # than treating a numeric FK or a caller digest as retained provenance.
    needed_ids={row[-1] for name in ('inputs20','suppressions20','heads20') for row in result[name][:1]}
    if any(type(value) is not int or value<=0 for value in needed_ids):
        raise ValueError('actual phase historical admission identity malformed')
    links=[];link_selections=[]
    for aid in sorted(needed_ids):
        rows=read('futrend_allocation_admissions_v1',admcols,'admission_id=?',(aid,),('admission_id',))
        if len(rows)!=1:raise ValueError('actual phase historical admission absent')
        actual=dict(zip(admcols,rows[0][1::2]))
        selection_subject=tuple(actual[k] for k in ('scope_sha256','entry_id','position_id',
            'physical_revision','base_carrier_revision','selection_revision'))
        selected=read('futrend_allocation_selections_v4',selcols,
            'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=? AND selection_revision=?',
            selection_subject,('selection_revision',))
        if len(selected)!=1:raise ValueError('actual phase historical selection absent')
        links.append(rows[0]);link_selections.append(selected[0])
    result['historical_admissions']=tuple(links);result['historical_selections']=tuple(link_selections)
    old_plan_keys=set()
    if result['inputs3']:old_plan_keys.add(result['inputs3'][0][19])
    if result['heads3']:old_plan_keys.add(result['heads3'][0][11])
    plan3cols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256')
    old_plans=[]
    for key in sorted(old_plan_keys):
        if type(key) is not str or len(key)!=64:raise ValueError('actual phase original plan identity malformed')
        rows=read('futrend_allocation_plans_v3',plan3cols,'plan_sha256=?',(key,),('plan_sha256',))
        if len(rows)!=1:raise ValueError('actual phase original plan absent')
        old_plans.append(rows[0])
    result['original_plan_metadata']=tuple(old_plans)
    source_keys={row[3] for row in links}
    if admission:source_keys.add(admission[0][3])
    plan20cols=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
        'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root','native_index_root',
        'legacy_prefix_root','source_facts_root','publication_root','replay_policy_root')
    source_plans=[];memberships=[]
    for key in sorted(source_keys):
        if type(key) is not str or len(key)!=64:raise ValueError('actual phase Source plan identity malformed')
        rows=read('futrend_allocation_plans_v4',plan20cols,'plan_sha256=?',(key,),('plan_sha256',))
        if len(rows)!=1:raise ValueError('actual phase Source plan absent')
        source_plans.append(rows[0])
        membership=read('futrend_allocation_native_memberships_v4',
            ('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root'),
            'plan_sha256=? AND native_event_id=?',(key,event_id),('native_event_id',))
        if membership:memberships.append(membership[0])
    result['source_plan_metadata']=tuple(source_plans);result['native_memberships']=tuple(memberships)
    event_keys={row[21] for row in result['heads20'][:1]}
    eventcols=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root','context_root',
        'source_funding_root','native_index_root')
    event_rows=[]
    for key in sorted(event_keys):
        if type(key) is not str or len(key)!=64:raise ValueError('actual phase event record identity malformed')
        rows=read('futrend_replay_events_v1',eventcols,'event_record_sha256=?',(key,),('event_record_sha256',))
        if len(rows)!=1:raise ValueError('actual phase event record absent')
        event_rows.append(rows[0])
    result['event_record_metadata']=tuple(event_rows)
    inputbackcols=('scope_sha256','position_id','native_event_id','entry_id','old_plan_sha256','source_plan_sha256','event_record_sha256')
    headbackcols=('scope_sha256','position_id','native_event_id','revision','entry_id','old_plan_sha256',
        'result_sha256','source_plan_sha256','event_record_sha256')
    result['original_input_backfill']=read('futrend_allocation_v19_input_backfills_v1',inputbackcols,eventwhere,identity,('native_event_id',))
    head3=result['heads3'][:1]
    result['original_head_backfill']=() if not head3 else read('futrend_allocation_v19_backfills_v1',headbackcols,
        eventwhere+' AND revision=?',(*identity,head3[0][7]),('revision',))
    head20=result['heads20'][:1]
    deltacols=('plan_sha256','native_index','scope_sha256','position_id','native_event_id','native_root',
        'completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id')
    result['historical_head_delta']=() if not head20 else read('futrend_allocation_source_delta_v4',deltacols,
        'admission_id=? AND native_event_id=?',(head20[0][-1],event_id),('native_index',))
    chosen=head20 or head3;version=20 if head20 else 3
    domaincols=('scope_sha256','position_id','native_event_id','head_version','head_revision','v19_revision',
        'v20_revision','input_version','v19_input_event_id','v20_input_event_id','resolution_sha256',
        'domain_sha256','domain_root','common_domain_root','event_domain_root')
    result['head_domain']=() if not chosen else read('futrend_allocation_head_domains_v1',domaincols,
        eventwhere+' AND head_version=? AND head_revision=?',(*identity,version,chosen[0][7]),('head_revision',))
    epoch=_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid);cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
    if type(epoch) is not int or epoch<=0 or type(cookie) is not int:raise ValueError('actual phase prefix epoch or schema absent')
    result.update(prefix_epoch=epoch,schema_cookie=cookie,native_batch=native_batch,native_head_epoch=native_head_epoch)
    return result


def _match_actual_source20_phase_event_fast_data(raw, fast, *, admission_id, extra_v19_plan_rows=(),
        historical_only=False, actual_current_plan_row=None):
    """Match a validated full preimage to its bounded event-CAS projection.

    This pure DATA check issues no grant; immutable Source/epoch witnesses and
    a true fresh State/SQL reservation remain mandatory for a writer.
    """
    if (type(raw) is not dict or type(fast) is not dict or type(admission_id) is not int or admission_id<=0
            or type(historical_only) is not bool):
        raise ValueError('actual validated full and fast Source20 snapshots required')
    old=raw['original_head'];new=raw['replay_head']
    def project(rows, fullcols, smallcols):
        if type(rows) is not tuple or any(name not in fullcols for name in smallcols):
            raise ValueError('actual typed projection metadata differs')
        indexes=tuple(fullcols.index(name) for name in smallcols);out=[]
        for row in rows:
            if type(row) is not tuple or len(row)!=2*len(fullcols):
                raise ValueError('actual typed projection row differs')
            out.append(tuple(value for index in indexes for value in row[2*index:2*index+2]))
        return tuple(out)
    rev3=('scope_sha256','position_id','native_event_id','revision','previous_resolution_sha256','plan_sha256',
        'claim_sha256','resolution_status','resolution_sha256','semantic_sha256','unresolved_num','unresolved_den')
    component=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind','exact_cost_num','exact_cost_den')
    actual_head3=project(old['revisions'],rev3+('resolution_json',),rev3)
    actual_comp3=project(old['components'],component+('component_json',),component)
    actual_comp20=project(new['components'],component+('component_body',),component)
    checks=(('inputs3',old['inputs']),('inputs20',new['inputs']),
        ('suppressions3',old['suppressions']),('suppressions20',new['suppressions']),
        ('heads3',actual_head3),('heads20',new['revisions']),('components3',actual_comp3),('components20',actual_comp20),
        ('original_input_backfill',old['input_backfill']),('original_head_backfill',old['backfill']),
        ('historical_head_delta',new['head_delta']))
    if not historical_only:
        checks+=(('claim',raw['shared']['claim']),('selection',new['selections'][:1]),
            ('admission',new['admission']),('workplan',new['workplan']),('abort',new['abort']),
            ('completion',new['completion']),('next_item',new['workitems']),('head_domain',raw['event_domain']))
    if any(key not in fast or not _same_raw_snapshot(fast[key],value) for key,value in checks):
        raise ValueError('actual full/fast selected event metadata differs')
    if (len(fast['admission'])!=1 or fast['admission'][0][1]!=admission_id
            or not historical_only and (fast['last_delta_index']!=new['progress_meta'][0]-1
                or fast['prefix_epoch']!=raw['prefix_epoch'] or fast['schema_cookie']!=raw['schema_cookie'])):
        raise ValueError('actual full/fast admission or prefix epoch differs')
    planfull=('plan_sha256','source_plan_version','legacy_original_plan_sha256','semantic_sha256',
        'scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256',
        'claim_sha256','bookings_sha256','events_sha256','header_root','basis_root','funding_root','native_index_root',
        'legacy_prefix_root','source_facts_root','publication_root','replay_policy_root','manifest_body')
    planmeta=planfull[:-1];plans=new['plans']
    expected_by_key={key:project(plans[key],planfull,planmeta)[0] for key in plans}
    if historical_only:
        if type(actual_current_plan_row) is not tuple or len(actual_current_plan_row)!=len(planfull):
            raise ValueError('actual current sealed Source20 row required')
        current=_typed_sql_row(actual_current_plan_row[:-1]);key=actual_current_plan_row[0]
        if key in expected_by_key and not _same_raw_snapshot(expected_by_key[key],current):
            raise ValueError('actual retained current Source20 metadata conflicts')
        expected_by_key[key]=current
    expected=tuple(expected_by_key[key] for key in sorted(expected_by_key))
    if not _same_raw_snapshot(fast['source_plan_metadata'],expected):
        raise ValueError('actual full/fast Source plan metadata differs')
    eventfull=('event_record_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index',
        'basis_root','native_root','payment_root','request_root','resolution_root','legacy_root','context_root',
        'source_funding_root','native_index_root','event_body')
    records=new['records'];expected=tuple(project(records[key],eventfull,eventfull[:-1])[0] for key in sorted(records))
    if not _same_raw_snapshot(fast['event_record_metadata'],expected):
        raise ValueError('actual full/fast retained event metadata differs')
    originalcols=('plan_sha256','semantic_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','physical_set_sha256','claim_sha256','bookings_sha256','events_sha256')
    if type(extra_v19_plan_rows) is not tuple:raise ValueError('actual extra V19 rows must be a tuple')
    original_rows=list(old['original_metadata'])+list(old['input_original_metadata'])
    original_rows.extend(project(old['plan'],originalcols+('plan_json',),originalcols))
    original_rows.extend(project(extra_v19_plan_rows,originalcols+('plan_json',),originalcols))
    originals={}
    for row in original_rows:
        if len(row)!=2*len(originalcols):raise ValueError('actual original V19 metadata malformed')
        key=row[1]
        if key in originals and not _same_raw_snapshot(originals[key],row):
            raise ValueError('actual original V19 source metadata conflicts')
        originals[key]=row
    actual_originals={row[1]:row for row in fast['original_plan_metadata']}
    if (len(actual_originals)!=len(fast['original_plan_metadata']) or set(actual_originals)!=set(originals)
            or any(not _same_raw_snapshot(actual_originals[key],originals[key]) for key in originals)):
        raise ValueError('actual full/fast V19 original plan metadata differs')
    members={row[1]:row for row in fast['native_memberships']}
    if len(members)!=len(fast['native_memberships']):raise ValueError('actual Source native membership duplicated')
    for name in ('input_membership','suppression_membership'):
        for row in new[name]:
            if row[1] not in members or not _same_raw_snapshot(members[row[1]],row):
                raise ValueError('actual full/fast retained native membership differs')
    if not fast['next_item'] or fast['next_item'][0][1] not in members or not _same_raw_snapshot(
            fast['next_item'][0][:14],members[fast['next_item'][0][1]]):
        raise ValueError('actual next workitem native membership differs')
    if new['head_delta']:
        delta=new['head_delta'][0];member=members.get(delta[1])
        if member is None or not _same_raw_snapshot((delta[1],delta[3],delta[5],delta[7],delta[9],delta[11]),
                (member[1],member[11],member[3],member[7],member[9],member[13])):
            raise ValueError('actual retained head native membership differs')
    for stem in ('head','input','suppression'):
        rows=new[stem+'_admission'];sels=new[stem+'_selection']
        if rows:
            aid=rows[0][1]
            matches=[index for index,row in enumerate(fast['historical_admissions']) if row[1]==aid]
            if (len(matches)!=1 or not _same_raw_snapshot(rows[0],fast['historical_admissions'][matches[0]])
                    or len(sels)!=1 or not _same_raw_snapshot(sels[0],fast['historical_selections'][matches[0]])):
                raise ValueError('actual full/fast historical admission differs')
    return True


def _assert_actual_source20_phase_fast_postimage(before, after, *, input_row, suppression_row,
        revision_row, component_rows, event_row, progress_row, original_head_backfill, original_input_backfill, head_domain_row):
    """Exact selected-event metadata postimage without replay or Source bodies."""
    if type(before) is not dict or type(after) is not dict:raise ValueError('actual fast SQL pre/post required')
    unchanged=('claim','selection','admission','workplan','abort','completion','rebinding','inputs3','suppressions3',
        'heads3','components3','original_plan_metadata','prefix_epoch','schema_cookie')
    if any(not _same_raw_snapshot(before[key],after[key]) for key in unchanged):
        raise ValueError('actual phase Claim/selection/prefix/original metadata changed')
    def expected(old,row):return old if row is None else (_typed_sql_row(row),)
    if (not _same_raw_snapshot(after['inputs20'],expected(before['inputs20'],input_row))
            or not _same_raw_snapshot(after['suppressions20'],expected(before['suppressions20'],suppression_row))
            or not _same_raw_snapshot(after['original_head_backfill'],expected(before['original_head_backfill'],original_head_backfill))
            or not _same_raw_snapshot(after['original_input_backfill'],expected(before['original_input_backfill'],original_input_backfill))):
        raise ValueError('actual phase input/suppression/original backfill postimage differs')
    if revision_row is None:
        if (not _same_raw_snapshot(before['heads20'],after['heads20'])
                or not _same_raw_snapshot(before['components20'],after['components20'])
                or not _same_raw_snapshot(before['event_record_metadata'],after['event_record_metadata'])
                or not _same_raw_snapshot(after['head_domain'],expected(before['head_domain'],head_domain_row))
                or not _same_raw_snapshot(before['historical_head_delta'],after['historical_head_delta'])):
            raise ValueError('actual historical head unexpectedly changed')
    else:
        expected_heads=(_typed_sql_row(revision_row),)+before['heads20'][:1]
        expected_components=tuple(_typed_sql_row(row[:-1]) for row in sorted(component_rows,key=lambda row:row[4]))
        if (not _same_raw_snapshot(after['heads20'],expected_heads)
                or not _same_raw_snapshot(after['components20'],expected_components)
                or event_row is None or not _same_raw_snapshot(after['event_record_metadata'],(_typed_sql_row(event_row[:15]),))
                or progress_row is None or not _same_raw_snapshot(after['historical_head_delta'],(_typed_sql_row(progress_row),))
                or head_domain_row is None or not _same_raw_snapshot(after['head_domain'],(_typed_sql_row(head_domain_row),))):
            raise ValueError('actual phase new head/component/event/domain postimage differs')
    if not before['next_item'] or before['last_delta_index']>=before['next_item'][0][11]:
        raise ValueError('actual phase preceding work cursor malformed')
    current=before['next_item'][0];aid=current[-1];ordinal=current[23];index=current[11]
    if (type(aid) is not int or type(ordinal) is not int or type(index) is not int
            or after['last_delta_index']!=index or not before['workplan']):
        raise ValueError('actual phase committed cursor differs')
    count=before['workplan'][0][25] if before.get('native_batch') is None else before['native_batch']['batch'][4]
    if type(count) is not int or not 0<=ordinal<count<=500:
        raise ValueError('actual phase committed work ordinal differs')
    if after['next_item']:
        following=after['next_item'][0]
        if (len(after['next_item'])!=1 or type(following[-1]) is not int or type(following[23]) is not int
                or type(following[11]) is not int or following[-1]!=aid or following[23]!=ordinal+1
                or following[11]<=index or ordinal+1>=count):
            raise ValueError('actual phase next indexed workitem differs')
    elif ordinal+1!=count:
        raise ValueError('actual phase workitem disappeared')
    old_adm={row[1]:row for row in before['historical_admissions']}
    old_sel={row[1]:sel for row,sel in zip(before['historical_admissions'],before['historical_selections'])}
    if before['admission']:
        old_adm[before['admission'][0][1]]=before['admission'][0]
        old_sel[before['admission'][0][1]]=before['selection'][0]
    if len(after['historical_admissions'])!=len(after['historical_selections']):
        raise ValueError('actual phase historical admission closure differs')
    for row,selected in zip(after['historical_admissions'],after['historical_selections']):
        if (row[1] not in old_adm or not _same_raw_snapshot(row,old_adm[row[1]])
                or not _same_raw_snapshot(selected,old_sel[row[1]])):
            raise ValueError('actual phase historical admission unexpectedly changed')
    old_plans={row[1]:row for row in before['source_plan_metadata']}
    if any(row[1] not in old_plans or not _same_raw_snapshot(row,old_plans[row[1]])
            for row in after['source_plan_metadata']):
        raise ValueError('actual phase Source plan metadata unexpectedly changed')
    old_members={row[1]:row for row in before['native_memberships']}
    if any(row[1] not in old_members or not _same_raw_snapshot(row,old_members[row[1]])
            for row in after['native_memberships']):
        raise ValueError('actual phase native membership unexpectedly changed')
    return True


def _rebind_actual_source20_prefix_db(plan, source, guards, raw, source20_owners, *, prefix_proof):
    """Renew an unchanged original prefix fence after genuine revalidation."""
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from bot_utils.trade_state import TradeState
    parent,proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or frame.f_locals.get('plan') is not plan
                or frame.f_locals.get('source') is not source or frame.f_locals.get('raw') is not raw
                or frame.f_locals.get('guards') is not guards or frame.f_locals.get('source20_owners') is not source20_owners
                or frame.f_locals.get('prefix_proof') is not prefix_proof):
            raise ValueError('actual original Source20 prefix rebind parent required')
    finally:del frame
    origin,binding,host=_worker_plan_origin(plan,guards);_worker_source20_evidence(plan,guards)
    _source20_owners_unchanged(source20_owners);_validate_actual_prefix_base_data(raw['shared'],source,**guards)
    if (type(prefix_proof) is not tuple or len(prefix_proof)!=4 or type(prefix_proof[0]) is not int
            or prefix_proof[0]<=0):
        raise ValueError('actual verified Source20 prefix proof required')
    _codec().hash_text(prefix_proof[1]);_codec().hash_text(prefix_proof[2])
    rows=raw['replay_head']['admission']
    if len(rows)!=1:raise ValueError('actual selected Source20 admission required')
    admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision',
        'base_carrier_revision','selection_revision','claim_sha256','carrier_sha256','bookings_sha256',
        'events_sha256','initial_headset_sha256','prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    admission=dict(zip(admcols,rows[0][1::2]));aid=admission['admission_id']
    version=admission['prefix_fingerprint_version']
    if version not in (1,2):raise ValueError('actual Source20 prefix fingerprint version differs')
    prefix_sha=prefix_proof[2] if version==1 else prefix_proof[1]
    if (type(aid) is not int or aid<=0
            or admission['prefix_fingerprint_sha256']!=prefix_sha
            or any(admission[key]!=guards['expected_'+key] for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))):
        raise ValueError('actual original prefix or admission changed; rebind forbidden')
    h=source['header'];subject=(_codec().digest(h['scope']),h['entry_id'],h['position_id'],
        h['physical_revision'],h['base_carrier_revision'],h['scope']['venue'])
    db=_db();conn=db.get_connection();started=False
    if conn.in_transaction:raise ValueError('actual isolated Source20 prefix rebind required')
    try:
        conn.execute('BEGIN');started=True
        before=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=aid)
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix rebind read')
        raise
    if (not _same_raw_snapshot(before['claim'],raw['shared']['claim'])
            or not _same_raw_snapshot(before['selection'],raw['replay_head']['selections'][:1])
            or not _same_raw_snapshot(before['original_selections'],raw['replay_head']['original_selections'])
            or not _same_raw_snapshot(before['admission'],rows)
            or not _same_raw_snapshot(before['workplan'],raw['replay_head']['workplan'])
            or before['abort'] or before['completion']
            or before['prefix_epoch']!=raw['prefix_epoch'] or before['schema_cookie']!=raw['schema_cookie']):
        raise ValueError('actual Source20 prefix rebind preimage changed')
    old_epoch=admission['prefix_epoch']
    if before['rebinding']:
        keys=('admission_id','prefix_epoch','schema_cookie','prefix_fingerprint_sha256')
        previous=dict(zip(keys,before['rebinding'][0][1::2]))
        if (previous['admission_id']!=aid or type(previous['prefix_epoch']) is not int
                or previous['prefix_epoch']<=old_epoch or type(previous['schema_cookie']) is not int
                or previous['schema_cookie']<0 or previous['prefix_fingerprint_sha256']!=prefix_sha):
            raise ValueError('actual previous Source20 prefix rebind differs')
        old_epoch=previous['prefix_epoch']
    if type(old_epoch) is not int or before['prefix_epoch']<=old_epoch:
        raise ValueError('actual Source20 prefix rebind epoch did not advance')
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_proof.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual State flush required for Source20 prefix rebind')
    bindings=_bind_actual_allocation_state_guard();reservation=bindings[2](host.state,guards['symbol'],expected_row=guards['expected_row']);primary=None
    try:
        owner,row,revision=next(reservation);_assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
        _source20_owners_unchanged(source20_owners);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:raise ValueError('actual Source20 rebind FKs required')
            fresh=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=aid)
            if not _same_raw_snapshot(before,fresh):raise ValueError('actual Source20 prefix rebind changed; retry')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            newrow=(aid,raw['prefix_epoch'],raw['schema_cookie'],prefix_sha)
            _insert_source20_exact_row_db(conn,'futrend_allocation_prefix_rebindings_v1',newrow)
            after=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],admission_id=aid)
            if (not _same_raw_snapshot(after['rebinding'],(_typed_sql_row(newrow),))
                    or any(not _same_raw_snapshot(before[key],after[key]) for key in before if key!='rebinding')):
                raise ValueError('actual Source20 prefix rebind postimage changed')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix rebind')
            raise
    except BaseException as error:
        primary=error;raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise
    return True


def _abort_actual_source20_admission(plan, source, guards, source20_owners, event_id, *, raw, choice, prefix_proof):
    """Supersede an actual stale admission after a genuine new Source was validated.

    The DATA abort grants no Source/financial authority. Its full actual work,
    head, Claim, Prefix and Epoch preimage is read before, then under the real
    State reservation and fresh SQLite writer CAS. No Source/solver I/O occurs
    while either lock is held.
    """
    import sqlite3
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from bot_utils.trade_state import TradeState
    parent,proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or frame.f_locals.get('plan') is not plan
                or frame.f_locals.get('source') is not source or frame.f_locals.get('guards') is not guards
                or frame.f_locals.get('source20_owners') is not source20_owners
                or frame.f_locals.get('raw') is not raw or frame.f_locals.get('choice') is not choice
                or frame.f_locals.get('prefix_proof') is not prefix_proof):
            raise ValueError('actual original source20 supersede parent required')
    finally:del frame
    origin,binding,host=_worker_plan_origin(plan,guards);code=origin.__code__;glob=origin.__globals__
    _worker_source20_evidence(plan,guards);_source20_owners_unchanged(source20_owners)
    db,p=_db(),_codec();conn=db.get_connection();source_key=p.digest(source);scope_sha=p.digest(source['header']['scope'])
    if type(conn) is not sqlite3.Connection or conn.in_transaction or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0:
        raise ValueError('actual isolated source20 supersede connection required')
    def capture():
        rows=raw['replay_head']['admission']
        if len(rows)!=1 or type(rows[0][1]) is not int or rows[0][1]<=0:
            raise ValueError('actual stale source20 admission required')
        return dict(raw=raw,progress=_capture_actual_source20_abort_progress_db(conn,rows[0][1]))
    started=False
    try:
        conn.execute('BEGIN');started=True;before=capture();conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'source20 supersede read')
        raise
    _validate_actual_prefix_base_data(raw['shared'],source,**guards)
    current=tuple(guards[k] for k in ('expected_claim_sha256','expected_carrier_sha256',
        'expected_bookings_sha256','expected_events_sha256'))
    if choice.get('mode')!='supersede_required':raise ValueError('actual changed unfinished admission required')
    adm=choice['admission'];work=choice['workplan'];head=choice['head'];progress=before['progress']
    if (type(prefix_proof) is not tuple or len(prefix_proof)!=4 or type(prefix_proof[0]) is not int
            or prefix_proof[0]<=0 or adm['prefix_fingerprint_version'] not in (1,2)):
        raise ValueError('actual verified current prefix proof required for supersede')
    prefix_version=adm['prefix_fingerprint_version']
    prefix_sha=p.hash_text(prefix_proof[2] if prefix_version==1 else prefix_proof[1])
    if (len(progress['items'])!=work['work_count'] or len(progress['deltas'])>len(progress['items'])
            or tuple(row[23] for row in progress['items'])!=tuple(range(work['work_count']))):
        raise ValueError('actual durable source20 work/ordinal sequence differs')
    if len(progress['memberships'])!=len(progress['items']):
        raise ValueError('actual durable workitem membership closure differs')
    for item,member in zip(progress['items'],progress['memberships']):
        if (not _same_raw_snapshot((item[1],item[3],item[5],item[7],item[25]),
                (work['plan_sha256'],work['scope_sha256'],work['entry_id'],work['position_id'],adm['admission_id']))
                or not _same_raw_snapshot(item[:14],member)):
            raise ValueError('actual durable workitem admission/native membership differs')
    for item,delta in zip(progress['items'],progress['deltas']):
        if not _same_raw_snapshot((item[1],item[11],item[3],item[7],item[9],item[13],item[25]),
                (delta[1],delta[3],delta[5],delta[7],delta[9],delta[11],delta[21])):
            raise ValueError('actual durable source20 delta/work membership differs')
    last=-1 if not progress['deltas'] else progress['deltas'][-1][3]
    if type(last) is not int or last!=raw['replay_head']['progress_meta'][0]-1:
        raise ValueError('actual durable source20 delta cursor differs')
    header=source['header']
    subject=(scope_sha,header['entry_id'],header['position_id'],header['physical_revision'],
        header['base_carrier_revision'],header['scope']['venue'])
    if (any(type(subject[i]) is not str for i in (0,1,2,5))
            or any(type(subject[i]) is not int for i in (3,4))):
        raise ValueError('actual immutable source20 subject required')
    # Seal the already validated full snapshot to a short SQL-only metadata
    # projection before acquiring the State reservation. Prefix identity is the
    # actual registered mutation epoch, not a caller-provided hash or snapshot.
    try:
        conn.execute('BEGIN');started=True
        fast_before=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],
            admission_id=adm['admission_id'])
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'source20 fast supersede read')
        raise
    replay=raw['replay_head']
    if (not _same_raw_snapshot(fast_before['claim'],raw['shared']['claim'])
            or not _same_raw_snapshot(fast_before['selection'],replay['selections'][:1])
            or not _same_raw_snapshot(fast_before['original_selections'],replay['original_selections'])
            or not _same_raw_snapshot(fast_before['admission'],replay['admission'])
            or not _same_raw_snapshot(fast_before['workplan'],replay['workplan'])
            or not _same_raw_snapshot(fast_before['abort'],replay['abort'])
            or not _same_raw_snapshot(fast_before['completion'],replay['completion'])
            or not _same_raw_snapshot(fast_before['inventory'],raw['inventory'])
            or not _same_raw_snapshot(fast_before['progress'],before['progress'])
            or fast_before['prefix_epoch']!=raw['prefix_epoch'] or fast_before['schema_cookie']!=raw['schema_cookie']):
        raise ValueError('actual validated supersede prefix/metadata changed; retry')
    head_sha=_source20_actual_inventory_digest(raw['inventory'])
    abort_row=(work['plan_sha256'],work['scope_sha256'],work['entry_id'],work['position_id'],
        work['physical_revision'],work['base_carrier_revision'],head['selection_revision'],work['claim_sha256'],
        *current,head_sha,raw['prefix_epoch'],raw['schema_cookie'],last,prefix_version,
        prefix_sha,adm['admission_id'])
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_proof.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual State flush required before source20 supersede')
    bindings=_bind_actual_allocation_state_guard();guard_body=bindings[2]
    specs=deepcopy(_SOURCE20_INSERT_SPECS);reservation=guard_body(host.state,guards['symbol'],expected_row=guards['expected_row']);primary=None
    try:
        owner,row,revision=next(reservation)
        _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
        _source20_owners_unchanged(source20_owners);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:raise ValueError('actual source20 supersede FKs required')
            fresh=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],
                admission_id=adm['admission_id'])
            if not _same_raw_snapshot(fast_before,fresh):
                raise ValueError('actual supersede Claim/work/head/epoch preimage changed; retry')
            if origin.__code__ is not code or origin.__globals__ is not glob or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs):
                raise ValueError('actual supersede owner changed')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            _insert_source20_exact_row_db(conn,'futrend_allocation_source_aborts_v1',abort_row)
            after=_capture_actual_source20_abort_fast_db(conn,subject=subject,symbol=guards['symbol'],
                admission_id=adm['admission_id'])
            if not _same_raw_snapshot(after['abort'],(_typed_sql_row(abort_row),)):
                raise ValueError('actual supersede abort postimage differs')
            for key in fast_before:
                if key!='abort' and not _same_raw_snapshot(fast_before[key],after[key]):
                    raise ValueError('actual supersede changed unrelated Claim/work/head DATA')
            if origin.__code__ is not code or origin.__globals__ is not glob or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs):
                raise ValueError('actual supersede owner changed before commit')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual source20 supersede')
            raise
    except BaseException as error:
        primary=error;raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise
    return True


def _check_actual_prefix_registration_class_data(class_binding):
    """Finite original class/constructor/member identities; full compile is PRE-only."""
    module,cls,bases,keys,slots,descriptors=class_binding
    if (vars(module).get('_PreparedPrefixRegistrationPage') is not cls or type(cls) is not type
            or cls.__bases__!=bases or bases!=(object,) or tuple(vars(cls))!=keys
            or type(vars(cls).get('__slots__')) is not tuple or vars(cls)['__slots__']!=slots
            or cls.__new__ is not object.__new__ or cls.__init__ is not object.__init__
            or any(vars(cls).get(name) is not descriptor for name,descriptor in descriptors)):
        raise ValueError('actual compiled prefix registration class changed')


def _register_actual_source20_prefix_subject(plan, source, guards, source20_owners):
    """Track only a genuine selected subject, before its first full prefix read.

    This atomically registers DATA under the actual original claim preimage;
    it neither publishes a Source seal nor reserves monetary/State authority.
    """
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from core.futrend_allocation_prefix_epoch_v1 import (_register_prefix_subject_db,_read_actual_prefix_epoch_db,
        prepare_actual_prefix_registration_page_db)
    from core import futrend_allocation_prefix_epoch_v1 as prefix_module
    from trading.allocation_domain_equivalence_v1 import _direct_owner_witness
    from trading.futrend_cash_worker import _worker_wrapper
    import threading
    parent,proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or frame.f_locals.get('plan') is not plan
                or frame.f_locals.get('source') is not source or frame.f_locals.get('guards') is not guards
                or frame.f_locals.get('source20_owners') is not source20_owners):
            raise ValueError('actual original source20 registration parent required')
    finally:del frame
    origin,binding,host=_worker_plan_origin(plan,guards);origin_code=origin.__code__;origin_globals=origin.__globals__
    _worker_source20_evidence(plan,guards)
    _source20_owners_unchanged(source20_owners)
    header=source['header'];entry=header['entry_id'];db,p=_db(),_codec();conn=db.get_connection()
    import sqlite3
    if type(conn) is not sqlite3.Connection or conn.in_transaction or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0:
        raise ValueError('actual isolated prefix registration connection required')
    columns=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    def capture():
        rows=db._select_futrend_owned_claim_rows_db(conn,symbol=guards['symbol'])
        if len(rows)!=1:raise ValueError('actual prefix subject claim absent or conflicted')
        return _typed_sql_row(tuple(rows[0][key] for key in columns))
    cleanup_sources=tuple((item[3],item[4],item[5],item[6]) for item in source20_owners
        if item[0]=='core.database' and item[3] in ('_retire_failed_native_publication_connection_db','_close_failed_connection_init'))
    if len(cleanup_sources)!=2:raise ValueError('actual registration cleanup owners absent')
    def rollback_registration(primary,label):
        try:
            if not conn.in_transaction:return
            conn.rollback()
            return
        except BaseException as failure:
            try:BaseException.add_note(primary,label+' rollback: '+type(failure).__name__)
            except BaseException:pass
        try:
            if any(getattr(db,key,None) is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                    or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                    for key,fn,code,namespace in cleanup_sources):
                raise ValueError('actual registration cleanup owner changed')
            retire=next(fn for key,fn,code,namespace in cleanup_sources if key=='_retire_failed_native_publication_connection_db')
            if retire(conn,primary) is not True:raise RuntimeError('actual registration handle close remains unconfirmed')
        except BaseException as failure:
            try:BaseException.add_note(primary,label+' retirement: '+type(failure).__name__)
            except BaseException:pass
    begun=False
    try:
        conn.execute('BEGIN');begun=True;before=capture();conn.commit();begun=False
    except BaseException as error:
        rollback_registration(error,'actual prefix subject read')
        raise
    actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(columns,before[1::2])),
        runtime_scope=guards['runtime_scope'],symbol=guards['symbol'],expected_row=guards['expected_row'],
        expected_claim_extra=guards['expected_claim_extra'])
    carrier=actual['carrier']
    if (actual['claim_sha256']!=guards['expected_claim_sha256'] or p.digest(carrier)!=guards['expected_carrier_sha256']
            or header['scope']!=guards['runtime_scope'] or header['symbol']!=guards['symbol']
            or carrier['entry_id']!=entry or carrier['physical_revision']!=header['physical_revision']
            or carrier['revision']!=header['base_carrier_revision']):
        raise ValueError('actual registration claim/generation differs')
    scope_sha256=p.digest(guards['runtime_scope'])
    _require_worker_context(host,guards['runtime_scope']);_source20_owners_unchanged(source20_owners)
    exchange=_worker_wrapper(host);wrapper_namespace=vars(exchange);base=wrapper_namespace.get('_base')
    if base is None:raise ValueError('actual registration worker base missing')
    base_namespace=vars(base);venue_ref=base_namespace.get('id');key_ref=base_namespace.get('apiKey')
    if type(venue_ref) is not str or type(key_ref) is not str or not key_ref or venue_ref!=guards['runtime_scope']['venue']:
        raise ValueError('actual registration credential scope metadata differs')
    worker_thread=threading.current_thread();shutdown=host._shutdown_event
    prefix_witness=_direct_owner_witness(prefix_module)
    classes=[item for item in prefix_witness[5] if item[0]=='_PreparedPrefixRegistrationPage']
    if len(classes)!=1:raise ValueError('actual compiled registration class required')
    _,registration_class,bases,keys,methods,slots,descriptors,metadata=classes[0]
    class_binding=(prefix_module,registration_class,bases,keys,slots,descriptors)
    _check_actual_prefix_registration_class_data(class_binding)
    begun=False;cursor=0;epoch=None
    while True:
        try:
            _check_actual_prefix_registration_class_data(class_binding)
            prepared=prepare_actual_prefix_registration_page_db(conn,entry_id=entry,scope_sha256=scope_sha256,
                venue=header['scope']['venue'],position_id=header['position_id'],
                physical_revision=header['physical_revision'],base_carrier_revision=header['base_carrier_revision'],
                after_record_id=cursor)
            _check_actual_prefix_registration_class_data(class_binding)
            if type(prepared) is not registration_class:raise ValueError('actual registration PRE object differs')
        except BaseException as primary:
            try:
                if conn.in_transaction:
                    if any(getattr(db,name,None) is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                            or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                            for name,fn,code,namespace in cleanup_sources):
                        raise ValueError('actual registration cleanup owner changed')
                    retire=next(fn for name,fn,code,namespace in cleanup_sources if name=='_retire_failed_native_publication_connection_db')
                    if retire(conn,primary) is not True:raise RuntimeError('registration PRE retirement remains unconfirmed')
            except BaseException as cleanup:
                try:BaseException.add_note(primary,'Prefix registration PRE cleanup: '+type(cleanup).__name__)
                except BaseException:pass
            raise
        try:
            conn.execute('BEGIN IMMEDIATE');begun=True
            if not _same_raw_snapshot(before,capture()):raise ValueError('actual registration claim changed; retry')
            if origin.__code__ is not origin_code or origin.__globals__ is not origin_globals:
                raise ValueError('actual registration worker owner changed')
            _source20_owners_unchanged(source20_owners)
            if (host.BOT_NAME!='FUTREND' or host.simulation is not False
                    or threading.current_thread() is not worker_thread or host._reconcile_thread is not worker_thread
                    or host._shutdown_event is not shutdown or shutdown.is_set() is not False
                    or host.ex is not exchange or vars(exchange) is not wrapper_namespace
                    or wrapper_namespace.get('_base') is not base or vars(base) is not base_namespace
                    or base_namespace.get('id') is not venue_ref or base_namespace.get('apiKey') is not key_ref):
                raise ValueError('actual registration worker identity changed')
            _check_actual_prefix_registration_class_data(class_binding)
            page_epoch,next_cursor,finished=_register_prefix_subject_db(conn,entry,scope_sha256,header['scope']['venue'],header['position_id'],
                header['physical_revision'],header['base_carrier_revision'],after_record_id=cursor,prepared=prepared)
            _check_actual_prefix_registration_class_data(class_binding)
            if epoch is None:epoch=page_epoch
            if (page_epoch!=epoch or not _same_raw_snapshot(before,capture())
                    or _read_actual_prefix_epoch_db(conn,entry,scope_sha256,header['scope']['venue'],header['position_id'])!=epoch):
                raise ValueError('actual registration page postimage changed; retry')
            conn.commit();begun=False
        except BaseException as error:
            rollback_registration(error,'actual prefix subject registration page')
            raise
        if finished:
            _require_worker_context(host,guards['runtime_scope'])
            fresh_prefix_witness=_direct_owner_witness(prefix_module)
            _check_actual_prefix_registration_class_data(class_binding)
            if fresh_prefix_witness[1:3]!=prefix_witness[1:3]:raise ValueError('actual compiled registration source changed')
            return epoch
        if type(next_cursor) is not int or next_cursor<=cursor:
            raise ValueError('actual prefix dependency keyset did not advance')
        cursor=next_cursor


def _commit_actual_source20_retained_event_db(context):
    """One real selected-event DATA commit; no Source/R1 reads inside locks.

    Only the actual original producer frame may hand off the exact prepared
    context. Every Claim, selection, admission, indexed head and prefix epoch
    is freshly rechecked under the real State/SQL reservation.
    """
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.funding_allocation_v3_r1 import authority_flags
    from bot_utils.trade_state import TradeState
    names=('host','guards','source20_owners','origin','origin_code','origin_globals','origin_binding',
        'phase_fast_before','phase_subject','admission_id','event_id','source_key','scope_sha256',
        'prepared','outcome','inputs','old_rows','input_backfill_rows','head','head_domain_row',
        'source_phase_handle','original_result_seal')
    if type(context) is not dict or set(context)!=set(names):raise ValueError('closed original phase commit context required')
    frame=inspect.currentframe().f_back
    try:
        if frame is None:raise ValueError('actual original phase commit parent required')
        allowed=False
        for parent_name in ('retain_futrend_source20_event_db','_retain_actual_source20_phase_event_db'):
            parent,proof=_origin('core.futrend_allocation_sql_v3',parent_name)
            if frame.f_code is parent.__code__ and frame.f_globals is parent.__globals__ and proof.matches(parent):
                allowed=frame.f_locals.get('phase_commit') is context
                break
        if not allowed:raise ValueError('actual original phase commit parent required')
    finally:del frame
    host=context['host'];guards=context['guards'];owners=context['source20_owners'];origin=context['origin']
    code=context['origin_code'];glob=context['origin_globals'];binding=context['origin_binding']
    before=context['phase_fast_before'];subject=context['phase_subject'];aid=context['admission_id']
    event_id=context['event_id'];source_key=context['source_key'];scope=context['scope_sha256']
    prepared=context['prepared'];outcome=context['outcome'];inputs=context['inputs'];head=context['head']
    old_rows=context['old_rows'];input_backfill=context['input_backfill_rows'];domain=context['head_domain_row']
    if (type(host.state) is not TradeState or type(aid) is not int or aid<=0 or type(subject) is not tuple
            or len(subject)!=6 or type(before) is not dict or type(prepared) is not dict
            or type(outcome) is not dict or type(inputs) is not dict or subject[0]!=scope
            or not binding.matches(origin) or origin.__code__ is not code or origin.__globals__ is not glob):
        raise ValueError('actual original retained Source20 commit context differs')
    _require_worker_context(host,guards['runtime_scope']);_source20_owners_unchanged(owners,revalidate=True)
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_proof.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual State flush required before retained event')
    bindings=_bind_actual_allocation_state_guard();guard_body=bindings[2];db=_db();conn=db.get_connection()
    if conn.in_transaction or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0:
        raise ValueError('actual isolated retained event transaction required')
    specs=deepcopy(_SOURCE20_INSERT_SPECS);reservation=guard_body(host.state,guards['symbol'],expected_row=guards['expected_row']);primary=None
    try:
        owner,row,revision=next(reservation);_assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
        _source20_owners_unchanged(owners);started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:raise ValueError('actual retained event FKs required')
            fresh=_capture_actual_source20_phase_event_fast_db(conn,subject=subject,symbol=guards['symbol'],
                admission_id=aid,event_id=event_id)
            if not _same_raw_snapshot(before,fresh):raise ValueError('actual retained event preimage changed; retry')
            if (origin.__code__ is not code or origin.__globals__ is not glob
                    or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs)):
                raise ValueError('actual retained event owner changed')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(owners);_require_worker_context(host,guards['runtime_scope'])
            if old_rows is not None:
                _insert_source20_exact_row_db(conn,'futrend_allocation_plans_v4',old_rows['plan_row'])
                _insert_source20_exact_row_db(conn,'futrend_replay_events_v1',old_rows['event_row'])
                member=old_rows['membership_row']
                _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',
                    (member[0],member[1],member[2],member[3],member[4],member[6],member[7]))
                _insert_source20_exact_row_db(conn,'futrend_allocation_plan_events_v4',member)
                _insert_source20_exact_row_db(conn,'futrend_allocation_v19_backfills_v1',old_rows['backfill_row'])
            if input_backfill is not None:
                _insert_source20_exact_row_db(conn,'futrend_allocation_plans_v4',input_backfill['plan_row'])
                _insert_source20_exact_row_db(conn,'futrend_replay_events_v1',input_backfill['event_row'])
                member=input_backfill['membership_row']
                _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',
                    (member[0],member[1],member[2],member[3],member[4],member[6],member[7]))
                _insert_source20_exact_row_db(conn,'futrend_allocation_plan_events_v4',member)
                _insert_source20_exact_row_db(conn,'futrend_allocation_v19_input_backfills_v1',input_backfill['input_backfill_row'])
            _retain_source20_content_row_db(conn,prepared['plan_row'])
            _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',prepared['native_membership_row'])
            revision_row=None if outcome['revision'] is None else outcome['revision']+(aid,)
            if revision_row is not None:
                _insert_source20_exact_row_db(conn,'futrend_replay_events_v1',prepared['event_row'])
                _insert_source20_exact_row_db(conn,'futrend_allocation_plan_events_v4',prepared['membership_row'])
            input_row=prepared['input_row']+(aid,) if inputs['insert_input'] else None
            if input_row is not None:_insert_source20_exact_row_db(conn,'futrend_native_payment_inputs_v4',input_row)
            suppression_row=outcome['suppression']+(aid,) if inputs['insert_suppression'] else None
            if suppression_row is not None:_insert_source20_exact_row_db(conn,'futrend_native_legacy_suppressions_v4',suppression_row)
            component_rows=outcome['components']
            if revision_row is not None:
                _insert_source20_exact_row_db(conn,'futrend_allocation_revisions_v4',revision_row)
                for component in component_rows:_insert_source20_exact_row_db(conn,'futrend_allocation_components_v4',component)
                previous19=None;previous20=revision_row[3]
            elif prepared['legacy'] is not None:
                previous19=previous20=None
            elif head is not None:
                previous19=head['revision'] if head['version']==3 else None
                previous20=head['revision'] if head['version']==20 else None
            else:raise ValueError('actual retained event lacks a real head')
            index=prepared['native_membership_row'][5]
            progress=(source_key,index,scope,subject[2],event_id,prepared['native_membership_row'][6],previous19,previous20,
                None if prepared['legacy'] is None else prepared['legacy']['committed_record_id'],
                'legacy_suppressed' if prepared['legacy'] is not None else
                    'new_head_data_only' if revision_row is not None else 'historical_head_not_requalified',aid)
            _insert_source20_exact_row_db(conn,'futrend_allocation_source_delta_v4',progress)
            if domain is not None:_insert_source20_exact_row_db(conn,'futrend_allocation_head_domains_v1',domain)
            if context['original_result_seal'] is not None:
                from core.futrend_allocation_native_batches_v2 import _insert_original_result_seal_db
                _insert_original_result_seal_db(conn,context['original_result_seal'])
            if before.get('native_batch') is not None:
                from core.futrend_allocation_native_batches_v2 import _read_native_head_epoch_db
                post_inventory=_capture_source20_inventory_raw(conn,scope_sha256=scope,position_id=subject[2],native_event_id=event_id)
                post_inventory_sha=_source20_actual_inventory_digest(post_inventory)
                post_epoch=_read_native_head_epoch_db(conn,scope,subject[2])
                conn.execute('INSERT INTO futrend_allocation_native_delta_epochs_v2 '
                    '(admission_id,native_index,head_epoch_after,event_inventory_sha256) VALUES (?,?,?,?)',
                    (aid,index,post_epoch,post_inventory_sha))
            after=_capture_actual_source20_phase_event_fast_db(conn,subject=subject,symbol=guards['symbol'],
                admission_id=aid,event_id=event_id,require_current=False)
            _assert_actual_source20_phase_fast_postimage(before,after,input_row=input_row,suppression_row=suppression_row,
                revision_row=revision_row,component_rows=component_rows,event_row=prepared['event_row'] if revision_row is not None else None,
                progress_row=progress,original_head_backfill=None if old_rows is None else old_rows['backfill_row'],
                original_input_backfill=None if input_backfill is None else input_backfill['input_backfill_row'],head_domain_row=domain)
            if (origin.__code__ is not code or origin.__globals__ is not glob
                    or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,specs)):
                raise ValueError('actual retained event owner changed before commit')
            _assert_actual_allocation_reservation(host,guards,bindings,owner,row,revision)
            _source20_owners_unchanged(owners);_require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
            if context.get('source_phase_handle') is not None:
                from core.funding_settlement_cash_sql_v2 import retain_actual_allocation_read_receipt_db
                retain_actual_allocation_read_receipt_db(context)
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual retained source20 event')
            raise
    except BaseException as error:
        primary=error;raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise
    return dict(status='source20_event_retained_data_only',plan_sha256=source_key,event_id=event_id,
        next_index=index+1,publication_ready=False,authority_flags=authority_flags())


def _retain_actual_source20_phase_event_db(handle, **guards):
    """Resume one genuine locally held Source20 event; final SQL CAS is separate."""
    import sqlite3,threading,types
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading import allocation_replay_basis_v1 as replay
    from trading import allocation_domain_equivalence_v1 as domain_owner
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    worker,binding=_origin('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')
    frame=inspect.currentframe().f_back
    try:
        reader,reader_binding=_origin('core.futrend_allocation_sql_v3','read_selected_source20_worker_plan_db')
        if (frame is None or frame.f_code is not worker.__code__ or frame.f_globals is not worker.__globals__
                or not binding.matches(worker) or frame.f_locals.get('plan') is not handle
                or frame.f_locals.get('source20_retained_plan') is not handle
                or frame.f_locals.get('source20_reader') is not reader or not reader_binding.matches(reader)
                or frame.f_locals.get('source20_reader_code') is not reader.__code__
                or frame.f_locals.get('source20_reader_globals') is not reader.__globals__
                or frame.f_locals.get('source20_reader_binding') is None
                or not frame.f_locals['source20_reader_binding'].matches(reader)
                or frame.f_locals.get('row') is not guards.get('expected_row')
                or frame.f_locals.get('extra') is not guards.get('expected_claim_extra')):
            raise ValueError('actual original retained Source20 worker frame required')
        host=frame.f_locals.get('host');symbol=frame.f_locals.get('symbol');snapshot=frame.f_locals.get('snapshot')
    finally:del frame
    if (type(symbol) is not str or type(handle) is not _ActualSource20ResumePhase or len(handle)!=16
            or handle[0] is not host or handle[1] is not host.state or handle[2]!=symbol
            or handle[3] is not threading.current_thread() or type(snapshot) is not dict
            or _SOURCE20_RESUME_PHASES.get((id(host),symbol)) is not handle):
        raise ValueError('actual original retained Source20 phase required')
    phase=handle[11];basis=handle[9];token=handle[12];source20_owners=handle[13]
    if (type(phase) is not types.GeneratorType or phase.gi_frame is None
            or phase.gi_code is not replay.selected_source20_request_phase_data.__code__
            or phase.gi_frame.f_globals is not vars(replay) or phase.gi_frame.f_locals.get('basis') is not basis
            or phase.gi_frame.f_locals.get('domain_basis') is not handle[10]
            or phase.gi_frame.f_locals.get('token') is not token or phase.gi_frame.f_locals.get('thread') is not handle[3]):
        raise ValueError('actual original retained Source20 generator changed')
    db=_db();p=_codec();conn=db.get_connection();subject=handle[4];actual_plan_row=handle[7]
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('actual isolated retained Source20 connection required')
    _require_worker_context(host,guards['runtime_scope']);_source20_owners_unchanged(source20_owners)
    try:
        started=False
        try:
            conn.execute('BEGIN');started=True
            last=conn.execute('SELECT native_index FROM futrend_allocation_source_delta_v4 WHERE admission_id=? ORDER BY native_index DESC LIMIT 1',(handle[6][1],)).fetchone()
            after=-1 if last is None else last[0];native_batch=_read_native_batch_db(conn,handle[6][1])
            if type(after) is not int or not -1<=after<=(499 if native_batch is None else native_batch['sequence'][2]-1):raise ValueError('actual retained Source20 cursor malformed')
            budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES)
            pending=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_source_workitems_v4',
                columns=('native_index','native_event_id'),predicate='admission_id=? AND native_index>?',
                params=(handle[6][1],after),ordering=('native_index',),limit=1,row_cap=32768,budget=budget,head_only=True)
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 phase cursor')
            raise
        if not pending:
            _finish_actual_source20_resume_phase(host,symbol,handle,guards)
            return dict(status='source20_phase_finished_retry',publication_ready=False)
        index,event_id=pending[0][1],pending[0][3]
        if type(index) is not int or not after<index<=(499 if native_batch is None else native_batch['sequence'][2]-1) or type(event_id) is not str or not 1<=len(event_id)<=20:
            raise ValueError('actual Source20 phase pending event malformed')
        raw=_read_actual_historical_event_raw(conn,symbol=symbol,scope_sha256=subject[0],entry_id=subject[1],
            position_id=subject[2],event_id=event_id,physical_revision=subject[3],base_carrier_revision=subject[4])
        try:
            conn.execute('BEGIN');started=True
            phase_fast_before=_capture_actual_source20_phase_event_fast_db(conn,subject=subject,symbol=symbol,
                admission_id=handle[6][1],event_id=event_id)
            conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'actual Source20 phase event preimage')
            raise
        if (not _same_raw_snapshot(phase_fast_before['selection'],(handle[5],))
                or not _same_raw_snapshot(phase_fast_before['admission'],(handle[6],))
                or phase_fast_before['abort'] or phase_fast_before['completion']
                or phase_fast_before['prefix_epoch']!=handle[14] or phase_fast_before['schema_cookie']!=handle[15]):
            raise ValueError('actual retained Source20 admission or prefix changed; retry')
        initial_epoch=handle[6][27];prefix_sha=handle[6][33];rebinding=phase_fast_before['rebinding']
        if (type(initial_epoch) is not int or type(prefix_sha) is not str
                or (handle[14]==initial_epoch and rebinding)
                or (handle[14]!=initial_epoch and (len(rebinding)!=1
                    or rebinding[0][1]!=handle[6][1] or rebinding[0][3]!=handle[14]
                    or rebinding[0][7]!=prefix_sha))):
            raise ValueError('actual retained Source20 prefix fence lineage differs')
        claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
            'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
        claim=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(claimcols,phase_fast_before['claim'][0][1::2])),
            runtime_scope=guards['runtime_scope'],symbol=symbol,expected_row=guards['expected_row'],
            expected_claim_extra=guards['expected_claim_extra'])
        if (claim['claim_sha256']!=snapshot['claim_sha256'] or p.digest(claim['carrier'])!=snapshot['carrier_sha256']
                or tuple(snapshot[k] for k in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))
                    !=tuple(handle[6][i] for i in (17,19,21,23))):
            raise ValueError('actual retained Source20 claim/physical preimage changed')
        item=phase_fast_before['next_item'][0][1::2]
        if item[4]!=event_id or item[5]!=index or item[-1]!=handle[6][1]:
            raise ValueError('actual indexed Source20 pending item changed')
        expected=(item[7],item[8],item[9]);rows=raw['replay_head']['revisions'] or raw['original_head']['revisions']
        actual=(20,rows[0][7],rows[0][27]) if raw['replay_head']['revisions'] else ((3,rows[0][7],rows[0][17]) if rows else (0,None,None))
        if actual!=expected:raise ValueError('actual retained Source20 head changed before replay')
        packet=phase.send((token,'derive',index,_ActualReplayNodeLookup(conn)))
        if packet['event_record']['event_id']!=event_id:raise ValueError('actual selected Source20 native event differs')
        nodes=packet['new_nodes'];_stage_actual_source20_phase_nodes(host,symbol,handle,nodes,guards)
        common_root=handle[10].common_sha256
        if common_root is not None:
            existing=conn.execute('SELECT node_sha256 FROM futrend_replay_node_seals_v1 WHERE node_sha256=?',(common_root,)).fetchone()
            if existing is None:
                nodes=handle[10].common_nodes;_stage_actual_source20_phase_nodes(host,symbol,handle,nodes,guards)
            replay.NodeReader(_ActualReplayNodeLookup(conn)).node(common_root)
        prepared=_prepare_source20_phase_event_rows_data(conn,phase=phase,basis=basis,token=token,packet=packet,actual_plan_row=actual_plan_row)
        old=None;old_rows=None;head=None;original_result_seal=None
        if raw['original_head']['revisions'] and not raw['replay_head']['revisions']:
            old=_prepare_actual_original_head_backfill(raw['original_head'],conn=conn,runtime_scope=guards['runtime_scope'],
                symbol=symbol,event_id=event_id,expected_row=guards['expected_row'],expected_claim_extra=guards['expected_claim_extra'])
            if not old['already_backfilled']:old_rows=_prepare_actual_v19_backfill_rows(old,raw['original_head'],event_id)
            head=dict(version=3,**old['head'])
        inputs=_validate_actual_source20_input_data(raw,prepared,conn=conn,actual_old_head=old)
        if raw['replay_head']['revisions']:
            from core.futrend_allocation_native_batches_v2 import _read_original_result_seal_data
            headcols=_SOURCE20_INSERT_SPECS['futrend_allocation_revisions_v4'][0]
            historical_head=dict(zip(headcols,raw['replay_head']['revisions'][0][1::2]))
            original_result_seal=_read_original_result_seal_data(conn,historical_head)
            if phase_fast_before['head_domain'] and original_result_seal is not None:
                head=_validate_actual_replay_head_domain_data(raw['replay_head'],raw['original_head'],
                    phase_fast_before,conn=conn,basis=handle[10],input_row=prepared['input_row'],input_version=inputs['input_version'])
            else:
                # A genuinely unqualified historical head receives one original
                # replay/backfill; future phases use its sealed Domain record.
                original_result_seal={}
                head=_validate_actual_replay_head_data(raw['replay_head'],raw['original_head'],conn=conn,
                    scope_sha256=subject[0],position_id=subject[2],event_id=event_id,
                    original_result_capture=original_result_seal)
        reason=item[10]
        if type(reason) is not int or not 1<=reason<=63:raise ValueError('actual Source20 work reason malformed')
        outcome=_prepare_source20_revision_rows(prepared,validated_actual_head=head,input_version=inputs['input_version'],
            actual_claim_sha256=claim['claim_sha256'],force_replay_revision=bool(reason&16))
        if old_rows is not None:
            nodes=old_rows['package']['nodes'];_stage_actual_source20_phase_nodes(host,symbol,handle,nodes,guards)
            _validate_actual_staged_source20_data(conn,old['plan'],old_rows['package'],actual_backfill=old)
        input_backfill_rows=inputs['input_backfill_rows']
        if input_backfill_rows is not None and input_backfill_rows['package'] is not None:
            input_original=input_backfill_rows['actual'];nodes=input_backfill_rows['package']['nodes']
            _stage_actual_source20_phase_nodes(host,symbol,handle,nodes,guards)
            _validate_actual_staged_source20_data(conn,input_original['plan'],input_backfill_rows['package'],actual_backfill=input_original)
        domain_data=None;revision=outcome['revision']
        if revision is not None:
            from core.futrend_allocation_native_batches_v2 import _prepare_original_result_seal_data
            original_result_seal=_prepare_original_result_seal_data(packet['selected_result'],packet['event_record'],revision[3])
        if original_result_seal is not None and original_result_seal.get('nodes'):
            nodes=original_result_seal['nodes'];_stage_actual_source20_phase_nodes(host,symbol,handle,nodes,guards)
        if revision is not None:
            head_full=dict(version=20,revision=revision[3],resolution_sha256=revision[13],semantic_sha256=revision[14],
                resolution_status=revision[12],unresolved_exact_cost=dict(num=revision[15],den=revision[16]))
            input_keys=('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
                'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256')
            domain_package=domain_owner.bind_original_phase_domain_head_data(packet['domain_package'],
                actual_head=head_full,actual_input=dict(zip(input_keys,prepared['input_row'][:9])))
            domain_data=_prepare_source20_head_domain_nodes(domain_package,{k:head_full[k] for k in
                ('version','revision','resolution_sha256','semantic_sha256')},scope_sha256=subject[0],
                position_id=subject[2],event_id=event_id,input_version=inputs['input_version'])
        elif prepared['legacy'] is None and head is not None and not phase_fast_before['head_domain']:
            domain_data=_prepare_source20_head_domain_package(None,packet,prepared,outcome,head,old,
                dict(raw,event_domain=phase_fast_before['head_domain']),handle[10],conn=conn,input_version=inputs['input_version'])
        head_domain_row=None
        if domain_data is not None:
            nodes=domain_data['nodes'];_stage_actual_source20_phase_nodes(host,symbol,handle,nodes,guards)
            cols=_SOURCE20_INSERT_SPECS['futrend_allocation_head_domains_v1'][0];domain_row=dict(zip(cols,domain_data['row']))
            if p.canonical(_read_actual_source20_head_domain_data(conn,domain_row))!=p.canonical(domain_data['domain']):
                raise ValueError('actual retained staged Domain record differs')
            head_domain_row=domain_data['row']
        extra_rows=()
        if input_backfill_rows is not None and input_backfill_rows.get('actual_original_plan_row') is not None:
            extra_rows=(input_backfill_rows['actual_original_plan_row'],)
        _match_actual_source20_phase_event_fast_data(raw,phase_fast_before,admission_id=handle[6][1],
            extra_v19_plan_rows=extra_rows,historical_only=True,actual_current_plan_row=actual_plan_row)
        _source20_owners_unchanged(source20_owners,revalidate=True);_require_worker_context(host,guards['runtime_scope'])
        phase_commit=dict(source_phase_handle=handle,host=host,guards=guards,source20_owners=source20_owners,origin=worker,
            origin_code=worker.__code__,origin_globals=worker.__globals__,origin_binding=binding,
            phase_fast_before=phase_fast_before,phase_subject=subject,admission_id=handle[6][1],
            event_id=event_id,source_key=handle[8],scope_sha256=subject[0],prepared=prepared,
            outcome=outcome,inputs=inputs,old_rows=old_rows,input_backfill_rows=input_backfill_rows,
            head=head,head_domain_row=head_domain_row,original_result_seal=original_result_seal)
        return _commit_actual_source20_retained_event_db(phase_commit)
    except BaseException:
        _discard_actual_source20_resume_phase(host,symbol)
        raise


def retain_futrend_source20_event_db(plan, **guards):
    """One bounded actual Source20 event with State reservation and SQL CAS.

    Sealed replay DATA is separate from cash, trades, DAY, receipts and ACKs.
    A previous selected source must be resumed from actual SQL before replacement.
    """
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.futrend_cash_allocation_plan_v3 import validate_shared_source_plan_v20
    from trading.allocation_replay_basis_v1 import (prepare_original_event_basis_data,derive_event_replay_package,
        prepare_source_plan20_basis_data,reconstruct_source_plan_v20_data,
        prepare_selected_source20_basis_from_sealed_data,derive_selected_event_from_sealed_source,
        finish_selected_source20_basis_data)
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
    from trading.funding_allocation_v3_r1 import authority_flags
    from bot_utils.trade_state import TradeState
    origin,binding,host=_worker_plan_origin(plan,guards);origin_code=origin.__code__;origin_globals=origin.__globals__
    _worker_source20_evidence(plan,guards)
    binder,binder_binding=_origin('core.futrend_allocation_sql_v3','_bind_actual_source20_owners')
    if binder is not _bind_actual_source20_owners or not binder_binding.matches(binder):
        raise ValueError('actual original source20 owner binder differs')
    source20_owners=binder(terminal='terminal_snapshot_binding' in plan['header'])
    source20_primary_error=None;source20_cleanup_confirmed=True;db=_db()
    source20_guard_state=None;source20_guard_owner=None
    try:
        _source20_owners_unchanged(source20_owners)
        known={(item[0],item[3]):item[4] for item in source20_owners}
        if (known.get(('trading.futrend_cash_allocation_plan_v3','validate_shared_source_plan_v20')) is not validate_shared_source_plan_v20
                or known.get(('trading.allocation_replay_basis_v1','prepare_original_event_basis_data')) is not prepare_original_event_basis_data
                or known.get(('trading.allocation_replay_basis_v1','derive_event_replay_package')) is not derive_event_replay_package
                or known.get(('trading.allocation_replay_basis_v1','prepare_source_plan20_basis_data')) is not prepare_source_plan20_basis_data
                or known.get(('trading.allocation_replay_basis_v1','reconstruct_source_plan_v20_data')) is not reconstruct_source_plan_v20_data
                or known.get(('trading.allocation_replay_basis_v1','prepare_selected_source20_basis_from_sealed_data')) is not prepare_selected_source20_basis_from_sealed_data
                or known.get(('trading.allocation_replay_basis_v1','derive_selected_event_from_sealed_source')) is not derive_selected_event_from_sealed_source
                or known.get(('trading.allocation_replay_basis_v1','finish_selected_source20_basis_data')) is not finish_selected_source20_basis_data):
            raise ValueError('actual original source20 local callable differs')
        from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
        source=validate_shared_source_plan_v20(plan,prefix_lookup=_ActualPrefixSequenceNodeLookup(_db().get_connection()));p,db=_codec(),_db();source_key=p.digest(source)
        registered_epoch=_register_actual_source20_prefix_subject(plan,source,guards,source20_owners)
        if type(registered_epoch) is not int or registered_epoch<=0:raise ValueError('actual prefix registration required')
        from trading.allocation_replay_basis_v1 import native_funding_count_data
        from core.futrend_allocation_native_batches_v2 import _source_native_at_data,_retain_actual_native_sequence_v2
        funding=source['source_facts']['funding'];native_sequence_v2=funding.get('schema_version')==3
        natives=funding.get('payments');count=native_funding_count_data(funding)
        from trading.allocation_domain_equivalence_v1 import (prepare_current_domain_basis_data,
            finish_current_domain_basis_data)
        conn=db.get_connection();first_event=None if not count else _source_native_at_data(source,0,conn)['event_id'];zero_data=None
        stream=_build_actual_source20_prefix_stream_data(plan,source,guards,registered_epoch,source20_owners)
        raw=_read_actual_source20_event_raw_snapshot(conn,source,symbol=guards['symbol'],
            event_id=first_event,source_plan_sha256=source_key,include_inventory=not native_sequence_v2,
            _defer_prefix_bodies=True,_actual_prefix_base=stream['base_raw'])
        if raw['prefix_epoch']!=registered_epoch:
            raise ValueError('actual prefix changed after dependency registration; retry')
        prefix_proof=_verify_actual_source20_prefix_stream_db(conn,source,raw,stream,guards,source20_owners)
        choice=_prepare_source20_selection_data(raw,source,conn=conn,current_preimage=tuple(guards[k] for k in ('expected_claim_sha256','expected_carrier_sha256','expected_bookings_sha256','expected_events_sha256')),prefix_proof=prefix_proof)
        if choice.get('mode') in ('resume','resume_retained') and not choice.get('completed'):
            admission=choice['admission'];started=False
            try:
                conn.execute('BEGIN');started=True
                rebind=_bounded_raw_snapshot_rows(conn,table='futrend_allocation_prefix_rebindings_v1',
                    columns=('admission_id','prefix_epoch','schema_cookie','prefix_fingerprint_sha256'),
                    predicate='admission_id=?',params=(admission['admission_id'],),ordering=('-prefix_epoch',),
                    limit=1,row_cap=32768,budget=dict(bytes=0,maximum=MAX_SQL_PAYLOAD_BYTES),head_only=True)
                conn.commit();started=False
            except BaseException as error:
                if started:db._rollback_transaction_preserving(conn,error,'actual Source20 prefix fence read')
                raise
            effective_epoch=admission['prefix_epoch'] if not rebind else rebind[0][3]
            if type(effective_epoch) is not int or effective_epoch<=0:
                raise ValueError('actual Source20 prefix fence malformed')
            if raw['prefix_epoch']!=effective_epoch:
                _rebind_actual_source20_prefix_db(plan,source,guards,raw,source20_owners,prefix_proof=prefix_proof)
                return dict(status='source20_prefix_rebound_retry',publication_ready=False,authority_flags=authority_flags())
        if native_sequence_v2:
            return _retain_actual_native_sequence_v2(plan,source,guards,source20_owners,stream,raw,choice,prefix_proof)
        if choice['mode']=='supersede_required':
            _abort_actual_source20_admission(plan,source,guards,source20_owners,first_event,raw=raw,choice=choice,prefix_proof=prefix_proof)
            return dict(status='source20_superseded_retry',publication_ready=False,authority_flags=authority_flags())
        if choice['mode']=='resume_retained':
            return dict(status='source20_resume_actual_selection',source_plan=choice['source_plan'],
                publication_ready=False,authority_flags=authority_flags())
        scope_sha256=p.digest(source['header']['scope'])
        workplan_data=None;reason_masks=None
        if choice['mode']=='new' or choice.get('completed') or choice.get('pending_item') is None:
            raw=_read_actual_source20_event_raw_snapshot(conn,source,symbol=guards['symbol'],
                event_id=first_event,source_plan_sha256=source_key,include_inventory=True,_defer_prefix_bodies=True,_actual_prefix_base=stream['base_raw'])
            prefix_proof=_verify_actual_source20_prefix_stream_db(conn,source,raw,stream,guards,source20_owners)
            choice=_prepare_source20_selection_data(raw,source,conn=conn,current_preimage=tuple(guards[k] for k in ('expected_claim_sha256','expected_carrier_sha256','expected_bookings_sha256','expected_events_sha256')),prefix_proof=prefix_proof)
            if choice['mode']=='supersede_required':
                _abort_actual_source20_admission(plan,source,guards,source20_owners,first_event,raw=raw,choice=choice,prefix_proof=prefix_proof)
                return dict(status='source20_superseded_retry',publication_ready=False,authority_flags=authority_flags())
            if choice['mode']=='resume_retained':
                return dict(status='source20_resume_actual_selection',source_plan=choice['source_plan'],
                    publication_ready=False,authority_flags=authority_flags())
            inventory=_prepare_source20_inventory_data(source,raw['inventory'])
            if choice.get('completed'):
                donecols=('plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
                    'claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256','actual_headset_sha256','native_index_root','admission_id')
                done=dict(zip(donecols,raw['replay_head']['completion'][0][1::2]))
                if (done['admission_id']!=choice['admission']['admission_id']
                        or done['actual_headset_sha256']!=_source20_actual_inventory_digest(raw['inventory'])):
                    raise ValueError('actual completed source20 head inventory drifted')
                return dict(status='source20_complete_data_only',plan_sha256=source_key,
                    publication_ready=False,authority_flags=authority_flags())
            scan=_prepare_source20_domain_work_data(source,inventory,conn=conn)
            current_basis=scan['basis'];reason_masks=scan['reason_masks']
            if choice['mode']=='resume':
                if choice['pending_item'] is not None:raise ValueError('actual source20 pending work changed; retry')
                if reason_masks:raise ValueError('actual source20 completed worklist no longer covers required changes')
                finish_current_domain_basis_data(current_basis)
                _source20_owners_unchanged(source20_owners)
                event_id=first_event;completion_row=_prepare_source20_completion_data(source,raw,choice,guards)
                _commit_actual_source20_completion(plan,guards,raw,completion_row,source20_owners,event_id,prefix_proof=prefix_proof)
                return dict(status='source20_complete_data_only',plan_sha256=source_key,
                    publication_ready=False,authority_flags=authority_flags())
            if not reason_masks:
                source_basis=prepare_source_plan20_basis_data(source,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
                if (type(source_basis) is not dict or source_basis.get('kind')!='full_source20_basis_package_v1'
                        or type(source_basis.get('nodes')) is not dict or type(source_basis.get('manifest')) is not dict):
                    raise ValueError('actual full zero-work source basis required')
                _stage_source20_worker_node_data(plan,source_basis['nodes'],guards)
                actual_source=validate_shared_source_plan_v20(reconstruct_source_plan_v20_data(
                    source_basis['manifest'],_ActualReplayNodeLookup(conn)),prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
                if p.canonical(actual_source)!=p.canonical(source) or p.digest(actual_source)!=source_key:
                    raise ValueError('actual zero-work source DAG differs from genuine source')
                workplan_data=_prepare_source20_workplan_data(source,source_basis,inventory,raw['inventory'],reason_masks,guards)
                completion_row=_prepare_source20_zero_completion_data(source,raw,choice,source_basis['manifest'],workplan_data,guards)
                actual,_=_validate_actual_prefix_base_data(raw['shared'],source,**guards)
                zero_data=dict(plan_row=_prepare_source20_plan_row_data(source,source_basis['manifest'],actual_claim_sha256=actual['claim_sha256']),
                    selection=choice['selection'],workplan=workplan_data['workplan'])
                finish_current_domain_basis_data(current_basis)
                _source20_owners_unchanged(source20_owners)
                event_id=first_event
                _commit_actual_source20_completion(plan,guards,raw,completion_row,source20_owners,event_id,zero_data=zero_data,prefix_proof=prefix_proof)
                return dict(status='source20_complete_data_only',plan_sha256=source_key,
                    publication_ready=False,authority_flags=authority_flags())
            # Admit only the genuine fully validated common Source and the exact
            # changed-event worklist. The first actual R1 event is a separate
            # selected phase; no unselected R1 results are manufactured here.
            source_basis=prepare_source_plan20_basis_data(source,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
            if (type(source_basis) is not dict or source_basis.get('kind')!='full_source20_basis_package_v1'
                    or type(source_basis.get('nodes')) is not dict or type(source_basis.get('manifest')) is not dict):
                raise ValueError('actual full Source20 admission basis required')
            _stage_source20_worker_node_data(plan,source_basis['nodes'],guards)
            actual_source=validate_shared_source_plan_v20(reconstruct_source_plan_v20_data(
                source_basis['manifest'],_ActualReplayNodeLookup(conn)),prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
            if p.canonical(actual_source)!=p.canonical(source) or p.digest(actual_source)!=source_key:
                raise ValueError('actual staged Source20 admission differs from genuine source')
            workplan_data=_prepare_source20_workplan_data(source,source_basis,inventory,raw['inventory'],reason_masks,guards)
            _validate_actual_staged_workplan_data(conn,source_basis,workplan_data)
            actual,_=_validate_actual_prefix_base_data(raw['shared'],source,**guards)
            admission_data=dict(plan_row=_prepare_source20_plan_row_data(source,source_basis['manifest'],actual_claim_sha256=actual['claim_sha256']),
                selection=choice['selection'],workplan=workplan_data['workplan'],workitems=workplan_data['workitems'],
                memberships=workplan_data['memberships'])
            finish_current_domain_basis_data(current_basis);_source20_owners_unchanged(source20_owners)
            _commit_actual_source20_new_workplan(plan,guards,raw,admission_data,source20_owners,prefix_proof=prefix_proof)
            return dict(status='source20_workplan_admitted_data_only',plan_sha256=source_key,
                publication_ready=False,authority_flags=authority_flags())
        else:
            pending=choice['pending_item']
            if type(pending) is not dict:raise ValueError('actual selected source20 workitem required')
            index=pending['native_index'];event_id=pending['native_event_id']
            if type(index) is not int or not 0<=index<count or natives[index]['event_id']!=event_id:
                raise ValueError('actual pending source20 native identity differs')
            current_basis=prepare_current_domain_basis_data(source);baseline=None
        raw=_read_actual_source20_event_raw_snapshot(conn,source,symbol=guards['symbol'],
            event_id=event_id,source_plan_sha256=source_key,include_inventory=baseline is not None,_defer_prefix_bodies=True,_actual_prefix_base=stream['base_raw'])
        prefix_proof=_verify_actual_source20_prefix_stream_db(conn,source,raw,stream,guards,source20_owners)
        _validate_actual_prefix_base_data(raw['shared'],source,**guards)
        fresh_choice=_prepare_source20_selection_data(raw,source,conn=conn,current_preimage=tuple(guards[k] for k in ('expected_claim_sha256','expected_carrier_sha256','expected_bookings_sha256','expected_events_sha256')),prefix_proof=prefix_proof)
        if (fresh_choice['mode']!=choice['mode'] or fresh_choice['plan_sha256']!=choice['plan_sha256']
                or not _same_raw_snapshot(fresh_choice['selection'],choice['selection'])):
            raise ValueError('actual source20 selection changed before event work')
        if baseline is not None:
            if (not _same_raw_snapshot(baseline['shared'],raw['shared'])
                    or not _same_raw_snapshot(baseline['inventory'],raw['inventory'])):
                raise ValueError('actual source20 initial workplan inventory changed')
        elif not _same_raw_snapshot(fresh_choice['pending_item'],pending):
            raise ValueError('actual source20 pending workitem changed')
        choice=fresh_choice
        if baseline is None:
            rows=raw['replay_head']['revisions'] or raw['original_head']['revisions']
            if rows:
                if raw['replay_head']['revisions']:
                    actual_head=(20,rows[0][1::2][3],rows[0][1::2][13])
                else:
                    actual_head=(3,rows[0][1::2][3],rows[0][1::2][8])
            else:actual_head=(0,None,None)
            expected_head=(pending['expected_head_version'],pending['expected_head_revision'],pending['expected_result_sha256'])
            if actual_head!=expected_head:raise ValueError('actual pending head changed; retry')
        actual,_prefixes=_validate_actual_prefix_base_data(raw['shared'],source,**guards)
        if baseline is not None:
            source_basis=prepare_source_plan20_basis_data(source,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
            _stage_source20_worker_node_data(plan,source_basis['nodes'],guards)
            source_manifest=source_basis['manifest']
            actual_source=reconstruct_source_plan_v20_data(source_manifest,_ActualReplayNodeLookup(conn))
            if p.canonical(actual_source)!=p.canonical(source) or p.digest(actual_source)!=source_key:
                raise ValueError('actual initial selected source DAG differs')
        else:
            source_manifest=choice['manifest']
        selected_basis=prepare_selected_source20_basis_from_sealed_data(source_manifest,_ActualReplayNodeLookup(conn))
        package=derive_selected_event_from_sealed_source(selected_basis,index,_ActualReplayNodeLookup(conn))
        if package['event_record']['event_id']!=event_id:
            raise ValueError('actual selected native event differs')
        _stage_source20_worker_node_data(plan,package['new_nodes'],guards)
        prepared=_prepare_source20_event_rows(source,package,actual_claim_sha256=actual['claim_sha256'])
        if baseline is not None:
            workplan_data=_prepare_source20_workplan_data(source,source_basis,inventory,raw['inventory'],reason_masks,guards)
        old=None;old_rows=None;head=None;original_result_seal=None
        if raw['original_head']['revisions']:
            old=_prepare_actual_original_head_backfill(raw['original_head'],conn=conn,runtime_scope=guards['runtime_scope'],
                symbol=guards['symbol'],event_id=event_id,expected_row=guards['expected_row'],
                expected_claim_extra=guards['expected_claim_extra'])
            if not old['already_backfilled']:
                old_rows=_prepare_actual_v19_backfill_rows(old,raw['original_head'],event_id)
            head=dict(version=3,**old['head'])
        inputs=_validate_actual_source20_input_data(raw,prepared,conn=conn,actual_old_head=old)
        if raw['replay_head']['revisions']:
            original_result_seal={}
            head=_validate_actual_replay_head_data(raw['replay_head'],raw['original_head'],conn=conn,
                scope_sha256=p.digest(source['header']['scope']),position_id=source['header']['position_id'],event_id=event_id,
                original_result_capture=original_result_seal)
        reason_mask=reason_masks[event_id] if baseline is not None else pending['reason_mask']
        if type(reason_mask) is not int or not 1<=reason_mask<=63:
            raise ValueError('actual typed selected work reason required')
        outcome=_prepare_source20_revision_rows(prepared,validated_actual_head=head,
            input_version=inputs['input_version'],actual_claim_sha256=actual['claim_sha256'],
            force_replay_revision=bool(reason_mask & 16))
        if outcome['revision'] is not None:
            from core.futrend_allocation_native_batches_v2 import _prepare_original_result_seal_data
            original_result_seal=_prepare_original_result_seal_data(package['selected_result'],package['event_record'],outcome['revision'][3])
        if original_result_seal is not None and original_result_seal.get('nodes'):
            _stage_source20_worker_node_data(plan,original_result_seal['nodes'],guards)
        if old_rows is not None:
            _stage_source20_worker_nodes(plan,old_rows['package'],guards,actual_backfill=old)
            _validate_actual_staged_source20_data(conn,old['plan'],old_rows['package'],actual_backfill=old)
        input_backfill_rows=inputs['input_backfill_rows']
        if input_backfill_rows is not None and input_backfill_rows['package'] is not None:
            input_original=input_backfill_rows['actual']
            _stage_source20_worker_nodes(plan,input_backfill_rows['package'],guards,actual_backfill=input_original)
            _validate_actual_staged_source20_data(conn,input_original['plan'],input_backfill_rows['package'],
                actual_backfill=input_original)
        persist_event=outcome['revision'] is not None
        finish_selected_source20_basis_data(selected_basis)
        if workplan_data is not None:
            _validate_actual_staged_workplan_data(conn,source_basis,workplan_data)
        head_domain_data=_prepare_source20_head_domain_package(source,package,prepared,outcome,head,old,raw,
            current_basis,conn=conn,input_version=inputs['input_version'])
        head_domain_row=None
        if head_domain_data is not None:
            _stage_source20_worker_node_data(plan,head_domain_data['nodes'],guards)
            from trading.allocation_replay_basis_v1 import NodeReader
            from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup as _ActualReplayNodeLookup
            domain_cols=_SOURCE20_INSERT_SPECS['futrend_allocation_head_domains_v1'][0]
            domain_row=dict(zip(domain_cols,head_domain_data['row']))
            reader=NodeReader(_ActualReplayNodeLookup(conn))
            actual_domain=_read_actual_source20_head_domain_data(conn,domain_row,reader=reader)
            if (p.canonical(actual_domain)!=p.canonical(head_domain_data['domain'])
                    or p.canonical(reader.value(dict(ref=domain_row['common_domain_root'])))!=p.canonical(head_domain_data['common_domain'])
                    or p.canonical(reader.value(dict(ref=domain_row['event_domain_root'])))!=p.canonical(head_domain_data['event_domain'])):
                raise ValueError('actual staged domain closure differs')
            head_domain_row=head_domain_data['row']
        finish_current_domain_basis_data(current_basis)
        # A retained admission can establish a SQL-only event preimage once after
        # the full original validation; the final writer compares this projection
        # and the actual tracked prefix epoch instead of rereading Source bodies.
        phase_fast_before=None;phase_subject=None;phase_admission_id=None
        if choice['mode']=='resume' and baseline is None:
            admission=choice.get('admission')
            if type(admission) is not dict or type(admission.get('admission_id')) is not int:
                raise ValueError('actual retained event admission required')
            phase_admission_id=admission['admission_id'];header=source['header']
            phase_subject=(scope_sha256,header['entry_id'],header['position_id'],header['physical_revision'],
                header['base_carrier_revision'],header['scope']['venue'])
            started=False
            try:
                conn.execute('BEGIN');started=True
                phase_fast_before=_capture_actual_source20_phase_event_fast_db(conn,subject=phase_subject,
                    symbol=guards['symbol'],admission_id=phase_admission_id,event_id=event_id)
                conn.commit();started=False
            except BaseException as error:
                if started:db._rollback_transaction_preserving(conn,error,'actual phase fast metadata read')
                raise
            extra_rows=()
            if input_backfill_rows is not None and input_backfill_rows.get('actual_original_plan_row') is not None:
                extra_rows=(input_backfill_rows['actual_original_plan_row'],)
            _match_actual_source20_phase_event_fast_data(raw,phase_fast_before,admission_id=phase_admission_id,
                extra_v19_plan_rows=extra_rows)
        _source20_owners_unchanged(source20_owners)
        _worker_source20_evidence(plan,guards)
        check,proof,current=_worker_plan_origin(plan,guards)
        if (check is not origin or current is not host or origin.__code__ is not origin_code
                or origin.__globals__ is not origin_globals or not binding.matches(origin) or not proof.matches(check)):
            raise ValueError('actual original source20 worker changed before writer')
        _require_worker_context(host,guards['runtime_scope'])
        if phase_fast_before is not None:
            phase_commit=dict(source_phase_handle=None,host=host,guards=guards,source20_owners=source20_owners,origin=origin,
                origin_code=origin_code,origin_globals=origin_globals,origin_binding=binding,
                phase_fast_before=phase_fast_before,phase_subject=phase_subject,admission_id=phase_admission_id,
                event_id=event_id,source_key=source_key,scope_sha256=scope_sha256,prepared=prepared,
                outcome=outcome,inputs=inputs,old_rows=old_rows,input_backfill_rows=input_backfill_rows,
                head=head,head_domain_row=head_domain_row,original_result_seal=original_result_seal)
            return _commit_actual_source20_retained_event_db(phase_commit)
        prefix_fingerprint_sha256=_actual_source20_prefix_fingerprint_data(raw['shared'])
        bindings=_bind_actual_allocation_state_guard();guard_body=bindings[2]
        flush,flush_binding=_origin('bot_utils.trade_state','TradeState.flush_pending')
        if flush is not TradeState.flush_pending or not flush_binding.matches(flush) or flush(host.state) is not True:
            raise ValueError('actual original State JSON flush required before source20 reservation')
        # Complete source and node/record checks were performed before this lock.
        # Only exact actual preimage/owner checks and SQL reads/inserts run inside.
        helper_names=('_capture_source20_event_raw','_capture_allocation_raw_snapshot',
            '_capture_one_original_allocation_head_raw','_capture_one_replay_allocation_head_raw',
            '_bounded_raw_snapshot_rows','_typed_sql_row','_same_raw_snapshot','_insert_source20_exact_row_db',
            '_insert_actual_source20_admission_db','_retain_source20_content_row_db',
            '_assert_source20_postimage','_assert_actual_allocation_reservation')
        compiled={};owner_checks=[]
        for name in helper_names:
            fn,fn_binding=_origin('core.futrend_allocation_sql_v3',name,compiled)
            if globals().get(name) is not fn or not fn_binding.matches(fn):
                raise ValueError('actual source20 SQL helper owner differs')
            owner_checks.append((name,fn,fn.__code__,fn.__globals__,fn.__defaults__,fn.__kwdefaults__,fn_binding))
        insert_specs=deepcopy(_SOURCE20_INSERT_SPECS)
        source20_guard_state=host.state
        reservation=guard_body(source20_guard_state,guards['symbol'],expected_row=guards['expected_row']);primary_error=None
        try:
            reservation_owner,reservation_row,reservation_revision=next(reservation)
            source20_guard_owner=reservation_owner
            _assert_actual_allocation_reservation(host,guards,bindings,reservation_owner,reservation_row,reservation_revision)
            _source20_owners_unchanged(source20_owners)
            if conn.in_transaction or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0:
                raise ValueError('source20 writer requires isolated own transaction')
            started=False
            try:
                conn.execute('BEGIN IMMEDIATE');started=True
                if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:
                    raise ValueError('actual SQL20 foreign keys required')
                fresh=_capture_source20_event_raw(conn,source,symbol=guards['symbol'],event_id=event_id,
                    source_plan_sha256=source_key,scope_sha256=scope_sha256,include_inventory=baseline is not None,_defer_prefix_bodies=True,_actual_prefix_base=stream['base_raw'])
                if not _same_raw_snapshot(fresh,raw):
                    raise ValueError('actual claim/physical/legacy/source20 head drifted; retry')
                if (origin.__code__ is not origin_code or origin.__globals__ is not origin_globals
                        or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,insert_specs)
                        or any(globals().get(name) is not fn or fn.__code__ is not code or fn.__globals__ is not glob
                            or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kwdefaults
                            for name,fn,code,glob,defaults,kwdefaults,_ in owner_checks)):
                    raise ValueError('actual source20 writer owner changed')
                _assert_actual_allocation_reservation(host,guards,bindings,reservation_owner,reservation_row,reservation_revision)
                _source20_owners_unchanged(source20_owners)
                _require_worker_context(host,guards['runtime_scope'])
                if old_rows is not None:
                    _insert_source20_exact_row_db(conn,'futrend_allocation_plans_v4',old_rows['plan_row'])
                    _insert_source20_exact_row_db(conn,'futrend_replay_events_v1',old_rows['event_row'])
                    member=old_rows['membership_row']
                    _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',
                        (member[0],member[1],member[2],member[3],member[4],member[6],member[7]))
                    _insert_source20_exact_row_db(conn,'futrend_allocation_plan_events_v4',member)
                    _insert_source20_exact_row_db(conn,'futrend_allocation_v19_backfills_v1',old_rows['backfill_row'])
                if input_backfill_rows is not None:
                    _insert_source20_exact_row_db(conn,'futrend_allocation_plans_v4',input_backfill_rows['plan_row'])
                    _insert_source20_exact_row_db(conn,'futrend_replay_events_v1',input_backfill_rows['event_row'])
                    member=input_backfill_rows['membership_row']
                    _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',
                        (member[0],member[1],member[2],member[3],member[4],member[6],member[7]))
                    _insert_source20_exact_row_db(conn,'futrend_allocation_plan_events_v4',member)
                    _insert_source20_exact_row_db(conn,'futrend_allocation_v19_input_backfills_v1',input_backfill_rows['input_backfill_row'])
                retained_source_row=_retain_source20_content_row_db(conn,prepared['plan_row'])
                selection_row=choice['selection']
                if selection_row is not None:
                    if workplan_data is None:raise ValueError('actual new source20 selection needs workplan')
                    _insert_source20_exact_row_db(conn,'futrend_allocation_selections_v4',selection_row)
                    admission_id=_insert_actual_source20_admission_db(conn,selection_row,
                        claim_sha256=guards['expected_claim_sha256'],carrier_sha256=guards['expected_carrier_sha256'],
                        bookings_sha256=guards['expected_bookings_sha256'],events_sha256=guards['expected_events_sha256'],
                        initial_headset_sha256=workplan_data['workplan'][10],prefix_epoch=raw['prefix_epoch'],schema_cookie=raw['schema_cookie'],
                        prefix_fingerprint_sha256=prefix_fingerprint_sha256)
                else:
                    prior=choice.get('admission')
                    if type(prior) is not dict or type(prior.get('admission_id')) is not int or prior['admission_id']<=0:
                        raise ValueError('actual selected source20 admission required')
                    admission_id=prior['admission_id']
                if workplan_data is not None:
                    if selection_row is None:raise ValueError('actual source20 workplan requires new selection')
                    workplan_data=dict(workplan_data,workplan=workplan_data['workplan']+(admission_id,),
                        workitems=tuple(item+(admission_id,) for item in workplan_data['workitems']))
                    for membership in workplan_data['memberships']:
                        _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',membership)
                    _insert_source20_exact_row_db(conn,'futrend_allocation_source_workplans_v4',workplan_data['workplan'])
                    for item in workplan_data['workitems']:
                        _insert_source20_exact_row_db(conn,'futrend_allocation_source_workitems_v4',item)
                    admitted_count=conn.execute('SELECT COUNT(*) FROM futrend_allocation_source_workitems_v4 WHERE admission_id=?',
                        (admission_id,)).fetchone()[0]
                    if type(admitted_count) is not int or admitted_count!=len(workplan_data['workitems']):
                        raise ValueError('actual initial source20 worklist count differs')
                _insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',prepared['native_membership_row'])
                if persist_event:
                    _insert_source20_exact_row_db(conn,'futrend_replay_events_v1',prepared['event_row'])
                    _insert_source20_exact_row_db(conn,'futrend_allocation_plan_events_v4',prepared['membership_row'])
                input_row=prepared['input_row']+(admission_id,) if inputs['insert_input'] else None
                if input_row is not None:_insert_source20_exact_row_db(conn,'futrend_native_payment_inputs_v4',input_row)
                suppression_row=outcome['suppression']+(admission_id,) if inputs['insert_suppression'] else None
                if suppression_row is not None:_insert_source20_exact_row_db(conn,'futrend_native_legacy_suppressions_v4',suppression_row)
                revision_row=None if outcome['revision'] is None else outcome['revision']+(admission_id,)
                component_rows=outcome['components']
                if revision_row is not None:
                    _insert_source20_exact_row_db(conn,'futrend_allocation_revisions_v4',revision_row)
                    for component in component_rows:_insert_source20_exact_row_db(conn,'futrend_allocation_components_v4',component)
                    progress19=None;progress20=revision_row[3]
                elif prepared['legacy'] is not None:
                    progress19=progress20=None
                elif head is not None:
                    progress19=head['revision'] if head['version']==3 else None
                    progress20=head['revision'] if head['version']==20 else None
                else:raise ValueError('source20 progress has no actual retained result')
                progress_row=(source_key,index,scope_sha256,source['header']['position_id'],event_id,
                    prepared['native_membership_row'][6],progress19,progress20,
                    None if prepared['legacy'] is None else prepared['legacy']['committed_record_id'],
                    'legacy_suppressed' if prepared['legacy'] is not None else
                        'new_head_data_only' if revision_row is not None else 'historical_head_not_requalified',admission_id)
                _insert_source20_exact_row_db(conn,'futrend_allocation_source_delta_v4',progress_row)
                if head_domain_row is not None:
                    _insert_source20_exact_row_db(conn,'futrend_allocation_head_domains_v1',head_domain_row)
                if original_result_seal is not None:
                    from core.futrend_allocation_native_batches_v2 import _insert_original_result_seal_db
                    _insert_original_result_seal_db(conn,original_result_seal)
                after=_capture_source20_event_raw(conn,source,symbol=guards['symbol'],event_id=event_id,
                    source_plan_sha256=source_key,scope_sha256=scope_sha256,include_inventory=baseline is not None,_defer_prefix_bodies=True,_actual_prefix_base=stream['base_raw'])
                _assert_source20_postimage(raw,after,selection_row=selection_row,input_row=input_row,
                    suppression_row=suppression_row,revision_row=revision_row,component_rows=component_rows,progress_row=progress_row,backfill_rows=old_rows,input_backfill_rows=input_backfill_rows,workplan_data=workplan_data,head_domain_row=head_domain_row,retained_source_row=retained_source_row,
                    native_membership_row=prepared['native_membership_row'])
                if (origin.__code__ is not origin_code or origin.__globals__ is not origin_globals
                        or not _same_raw_snapshot(_SOURCE20_INSERT_SPECS,insert_specs)
                        or any(globals().get(name) is not fn or fn.__code__ is not code or fn.__globals__ is not glob
                            or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kwdefaults
                            for name,fn,code,glob,defaults,kwdefaults,_ in owner_checks)):
                    raise ValueError('actual source20 writer owner changed before commit')
                _assert_actual_allocation_reservation(host,guards,bindings,reservation_owner,reservation_row,reservation_revision)
                _source20_owners_unchanged(source20_owners)
                _require_worker_context(host,guards['runtime_scope'])
                conn.commit();started=False
                return dict(status='source20_event_retained_data_only',plan_sha256=source_key,event_id=event_id,
                    next_index=index+1,publication_ready=False,authority_flags=authority_flags())
            except BaseException as error:
                if started:db._rollback_transaction_preserving(conn,error,'source20 exact event retention')
                raise
        except BaseException as error:
            primary_error=error
            raise
        finally:
            try:reservation.close()
            except BaseException as cleanup:
                source20_cleanup_confirmed=False
                if primary_error is None:raise
                try:BaseException.add_note(primary_error,'Source20 State reservation cleanup: '+type(cleanup).__name__)
                except BaseException:pass
    except BaseException as error:
        source20_primary_error=error
        raise
    finally:
        try:
            if not source20_cleanup_confirmed:
                raise RuntimeError('Source20 State cleanup unconfirmed; source POST skipped')
            if source20_guard_owner is not None:
                with source20_guard_state._allocation_cv:
                    held=source20_guard_state._allocation_write_owners.get(guards['symbol'])
                    if (held is source20_guard_owner or held is None
                            and guards['symbol'] in source20_guard_state._allocation_write_inflight):
                        raise RuntimeError('Source20 State reservation remains active; source POST skipped')
            cached=getattr(db._conn_local,'conn',None)
            if getattr(db._retired_conn_local,'conn',None) is not None or cached is not None and cached.in_transaction:
                raise RuntimeError('Source20 cleanup unconfirmed; source POST skipped')
            _source20_owners_unchanged(source20_owners,revalidate=True)
        except BaseException as cleanup:
            if source20_primary_error is None:raise
            try:BaseException.add_note(source20_primary_error,'Source20 owner POST: '+type(cleanup).__name__)
            except BaseException:pass


def retain_futrend_allocation_inputs_db(plan,*,expected_selection,expected_revisions,**guards):
    """Prepare outside locks, then exact actual SQL preimage CAS and bounded inserts."""
    from trading.funding_allocation_v3_r1 import authority_flags
    from trading.futrend_cash_commit_recovery import _require_worker_context
    original_plan=plan;origin,binding,host=_worker_plan_origin(original_plan,guards)
    origin_code=origin.__code__;origin_globals=origin.__globals__
    p,db=_codec(),_db();plan=p.validate_plan(plan);candidate_key=p.digest(plan)
    ids={x['native']['event_id'] for x in plan['payments']}
    if type(expected_revisions) is not dict or set(expected_revisions)!=ids:
        raise ValueError('complete actual revision heads required')
    conn=db.get_connection()
    raw=_read_actual_allocation_raw_snapshot(conn,plan,symbol=guards['symbol'],candidate_plan_key=candidate_key)
    actual,_prefixes=_validate_raw_guard_context(raw,plan,**guards)
    validated=_validate_schema19_raw_snapshot(raw['schema19'],plan['header'])
    choice=_prepare_raw_plan_selection(raw,plan,validated,expected_selection)
    selected=choice['selected'];selected_key=choice['head']['plan_sha256']
    prepared=_prepare_raw_payment_rows(raw,selected,validated,expected_revisions,actual['claim_sha256'])
    h=plan['header'];slot=_slot(h);plan_row=None;selection_row=None
    if choice['append']:
        if choice['insert_plan']:
            plan_row=(candidate_key,p.digest(_plan_semantics(plan)),*slot,h['physical_set_sha256'],actual['claim_sha256'],
                h['initial_bookings_sha256'],h['initial_events_sha256'],p.canonical(plan).decode('utf8'))
        selection_row=(*slot,choice['head']['revision'],selected_key,choice['legacy'],choice['head']['previous_plan_sha256'])
    result_flags=authority_flags()
    # Source checks and all coupled solving are finished BEFORE the writer transaction.
    check_origin,check_binding,check_host=_worker_plan_origin(original_plan,guards)
    if (check_origin is not origin or check_host is not host or not binding.matches(origin)
            or not check_binding.matches(check_origin) or origin.__code__ is not origin_code
            or origin.__globals__ is not origin_globals):
        raise ValueError('actual source owner changed before writer')
    _require_worker_context(host,guards['runtime_scope'])
    (guard_fn,guard_code,guard_body,guard_body_code,state_methods,order_body,order_code,io_body,io_code,
        lifecycle,lifecycle_methods,context_owner,context_manager,context_base,context_methods,
        abc_owner,context_metaclass,abc_new,abc_new_code)=_bind_actual_allocation_state_guard()
    from bot_utils.trade_state import TradeState
    from trading.native_training_qualification import _origin
    flush,flush_binding=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if flush is not TradeState.flush_pending or not flush_binding.matches(flush) or flush(host.state) is not True:
        raise ValueError('actual original State JSON flush required before allocation reservation')
    # Reservation proves actual full State preimage and blocks new physical,
    # intent, registry, cash and quote mutations without holding a State lock.
    reservation=guard_body(host.state,guards['symbol'],expected_row=guards['expected_row'])
    primary_error=None
    try:
        reservation_owner,reservation_row,reservation_revision=next(reservation)
        if (TradeState.__dict__.get('futrend_allocation_write_guard') is not guard_fn
                or guard_fn.__code__ is not guard_code or guard_body.__code__ is not guard_body_code
                or guard_fn.__closure__ is None or len(guard_fn.__closure__)!=1
                or guard_fn.__closure__[0].cell_contents is not guard_body
                or any(TradeState.__dict__.get(n) is not fn or fn.__code__ is not code or not _same_raw_snapshot(fn.__defaults__,defaults) or not _same_raw_snapshot(fn.__kwdefaults__,kwdefaults) for n,fn,code,defaults,kwdefaults in state_methods)
                or order_body.__code__ is not order_code
                or TradeState.__dict__['registry_order_guard'].__closure__[0].cell_contents is not order_body
                or io_body.__code__ is not io_code
                or TradeState.__dict__['_allocation_io_scope'].__closure__[0].cell_contents is not io_body
                or any(getattr(lifecycle,n,None) is not fn or fn.__code__ is not code or not _same_raw_snapshot(fn.__defaults__,defaults) or not _same_raw_snapshot(fn.__kwdefaults__,kwdefaults) for n,fn,code,defaults,kwdefaults in lifecycle_methods)
                or context_owner._GeneratorContextManager is not context_manager
                or context_owner._GeneratorContextManagerBase is not context_base
                or abc_owner.ABCMeta is not context_metaclass or type(context_manager) is not context_metaclass
                or context_manager.__bases__!=(context_base,context_owner.AbstractContextManager,context_owner.ContextDecorator)
                or context_base.__bases__!=(object,)
                or type(context_metaclass.__dict__.get('__new__')) is not staticmethod
                or context_metaclass.__dict__['__new__'].__func__ is not abc_new or abc_new.__code__ is not abc_new_code
                or abc_new.__globals__ is not vars(abc_owner)
                or any(owner.__dict__.get(name) is not fn or fn.__code__ is not code for owner,name,fn,code in context_methods)):
            raise ValueError('actual State reservation guard changed before SQL')
        if (host.state._allocation_write_owners.get(guards['symbol']) is not reservation_owner
                or host.state._trades.get(guards['symbol']) is not reservation_row
                or host.state._allocation_io_generation.get(guards['symbol'],0)!=reservation_revision
                or guards['symbol'] in host.state._allocation_invalidations
                or guards['symbol'] not in host.state._allocation_write_inflight
                or guards['symbol'] not in host.state._fenced_cash_reset_inflight
                or host.state._allocation_io_inflight.get(guards['symbol'],0)
                or host.state._allocation_io_inflight.get(None,0)):
            raise ValueError('actual reserved State owner/preimage changed before SQL')
        if conn.in_transaction:raise ValueError('schema19 input writer refuses borrowed transaction')
        started=False
        try:
            conn.execute('BEGIN IMMEDIATE');started=True
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:
                raise ValueError('schema19 exact inputs require native FK enforcement')
            fresh=_capture_allocation_raw_snapshot(conn,plan,symbol=guards['symbol'],candidate_plan_key=candidate_key)
            if not _same_raw_snapshot(fresh,raw):raise ValueError('actual allocation snapshot drifted; retry from fresh SQL')
            if origin.__code__ is not origin_code or origin.__globals__ is not origin_globals:
                raise ValueError('actual source owner changed before SQL write')
            _require_worker_context(host,guards['runtime_scope'])
            if plan_row is not None:
                conn.execute('INSERT INTO futrend_allocation_plans_v3 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',plan_row)
            if selection_row is not None:
                conn.execute('INSERT INTO futrend_allocation_selections_v3 VALUES (?,?,?,?,?,?,?,?,?)',selection_row)
            if prepared['inputs']:
                conn.executemany('INSERT INTO futrend_native_payment_inputs_v3 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',prepared['inputs'])
            if prepared['suppressions']:
                conn.executemany('INSERT INTO futrend_native_legacy_suppressions_v3 VALUES (?,?,?,?,?,?)',prepared['suppressions'])
            if prepared['revision_rows']:
                conn.executemany('INSERT INTO futrend_allocation_revisions_v3 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',prepared['revision_rows'])
            if prepared['component_rows']:
                conn.executemany('INSERT INTO futrend_allocation_components_v3 VALUES (?,?,?,?,?,?,?,?,?)',prepared['component_rows'])
            after=_capture_allocation_raw_snapshot(conn,plan,symbol=guards['symbol'],candidate_plan_key=candidate_key)
            _check_retention_raw_postimage(raw,after,choice,prepared,plan_row,selection_row)
            if (origin.__code__ is not origin_code or origin.__globals__ is not origin_globals
                    or TradeState.__dict__.get('futrend_allocation_write_guard') is not guard_fn
                    or guard_fn.__code__ is not guard_code or guard_body.__code__ is not guard_body_code
                    or guard_fn.__closure__ is None or len(guard_fn.__closure__)!=1
                    or guard_fn.__closure__[0].cell_contents is not guard_body
                    or any(TradeState.__dict__.get(n) is not fn or fn.__code__ is not code or not _same_raw_snapshot(fn.__defaults__,defaults) or not _same_raw_snapshot(fn.__kwdefaults__,kwdefaults) for n,fn,code,defaults,kwdefaults in state_methods)
                or order_body.__code__ is not order_code
                or TradeState.__dict__['registry_order_guard'].__closure__[0].cell_contents is not order_body
                or io_body.__code__ is not io_code
                or TradeState.__dict__['_allocation_io_scope'].__closure__[0].cell_contents is not io_body
                or any(getattr(lifecycle,n,None) is not fn or fn.__code__ is not code or not _same_raw_snapshot(fn.__defaults__,defaults) or not _same_raw_snapshot(fn.__kwdefaults__,kwdefaults) for n,fn,code,defaults,kwdefaults in lifecycle_methods)
                or context_owner._GeneratorContextManager is not context_manager
                or context_owner._GeneratorContextManagerBase is not context_base
                or abc_owner.ABCMeta is not context_metaclass or type(context_manager) is not context_metaclass
                or context_manager.__bases__!=(context_base,context_owner.AbstractContextManager,context_owner.ContextDecorator)
                or context_base.__bases__!=(object,)
                or type(context_metaclass.__dict__.get('__new__')) is not staticmethod
                or context_metaclass.__dict__['__new__'].__func__ is not abc_new or abc_new.__code__ is not abc_new_code
                or abc_new.__globals__ is not vars(abc_owner)
                or any(owner.__dict__.get(name) is not fn or fn.__code__ is not code for owner,name,fn,code in context_methods)):
                raise ValueError('actual source or State reservation owner changed during SQL write')
            if (host.state._allocation_write_owners.get(guards['symbol']) is not reservation_owner
                    or host.state._trades.get(guards['symbol']) is not reservation_row
                or host.state._allocation_io_generation.get(guards['symbol'],0)!=reservation_revision
                    or guards['symbol'] in host.state._allocation_invalidations
                or guards['symbol'] not in host.state._allocation_write_inflight
                or guards['symbol'] not in host.state._fenced_cash_reset_inflight
                or host.state._allocation_io_inflight.get(guards['symbol'],0)
                or host.state._allocation_io_inflight.get(None,0)):
                raise ValueError('actual reserved State owner/preimage changed before COMMIT')
            _require_worker_context(host,guards['runtime_scope'])
            conn.commit();started=False
            return dict(status='exact_inputs_retained_unprojected',selection=choice['head'],revisions=prepared['revisions'],
                native_input_states=prepared['native_input_states'],cash_effect_applied=False,trade_effect_applied=False,
                receipt_ack_created=False,publication_ready=False,
                scalar_basis='exact normalized CCXT-decoded operands; no wire-lexeme proof',authority_flags=result_flags)
        except BaseException as error:
            if started:db._rollback_transaction_preserving(conn,error,'schema19 exact input retention')
            raise
    except BaseException as error:
        primary_error=error
        raise
    finally:
        try:
            reservation.close()
        except BaseException:
            if primary_error is None:
                raise
