"""Actual monotone SQL prefix epochs; integrity DATA, never authority.

The original migration creates this additive schema. Only a genuinely validated
initial Source/Claim/Prefix and a fresh actual subject epoch may be held by the
original worker. No epoch value alone grants Source, Cash or ACK authority.
"""

EPOCH_TABLE = 'futrend_allocation_prefix_epochs_v1'
DEPENDENCY_TABLE = 'futrend_allocation_prefix_plan_dependencies_v1'
DIRECT_TABLES = ('trades', 'futrend_position_cash_events_v1',
    'futrend_cash_batch_selection_v1', 'futrend_cash_orphan_replacements_v1')
PLAN_TABLES = ('futrend_cash_batch_plans_v1', 'futrend_cash_batch_fragments_v1',
    'futrend_cash_batch_payments_v1', 'futrend_cash_batch_descriptors_v1')
REPLACE_TABLES = ('trades','futrend_position_cash_events_v1','futrend_cash_batch_plans_v1',
    'futrend_cash_batch_descriptors_v1','futrend_cash_orphan_replacements_v1')
PREFIX_TRIGGER_NAMES = (tuple('futrend_prefix_epoch_' + str(i) + '_' + op.lower()
    for i in range(len(DIRECT_TABLES) + len(PLAN_TABLES)) for op in ('INSERT','UPDATE','DELETE')) +
    tuple('futrend_prefix_replace_' + str(i) + '_insert' for i in range(len(REPLACE_TABLES))))


def _validate_prefix_epoch_constants():
    direct=('trades','futrend_position_cash_events_v1','futrend_cash_batch_selection_v1','futrend_cash_orphan_replacements_v1')
    plans=('futrend_cash_batch_plans_v1','futrend_cash_batch_fragments_v1','futrend_cash_batch_payments_v1','futrend_cash_batch_descriptors_v1')
    replace=('trades','futrend_position_cash_events_v1','futrend_cash_batch_plans_v1',
        'futrend_cash_batch_descriptors_v1','futrend_cash_orphan_replacements_v1')
    names=(tuple('futrend_prefix_epoch_'+str(i)+'_'+op.lower() for i in range(8) for op in ('INSERT','UPDATE','DELETE'))+
        tuple('futrend_prefix_replace_'+str(i)+'_insert' for i in range(5)))
    if (type(DEPENDENCY_TABLE) is not str or DEPENDENCY_TABLE!='futrend_allocation_prefix_plan_dependencies_v1'
            or type(EPOCH_TABLE) is not str or EPOCH_TABLE!='futrend_allocation_prefix_epochs_v1'
            or type(DIRECT_TABLES) is not tuple or any(type(x) is not str for x in DIRECT_TABLES)
            or DIRECT_TABLES!=direct
            or type(PLAN_TABLES) is not tuple or any(type(x) is not str for x in PLAN_TABLES)
            or PLAN_TABLES!=plans
            or type(REPLACE_TABLES) is not tuple or any(type(x) is not str for x in REPLACE_TABLES) or REPLACE_TABLES!=replace
            or type(PREFIX_TRIGGER_NAMES) is not tuple or any(type(x) is not str for x in PREFIX_TRIGGER_NAMES)
            or PREFIX_TRIGGER_NAMES!=names):
        raise ValueError('actual original closed prefix epoch constants differ')
    return True


def _subject_expression(table, alias):
    _validate_prefix_epoch_constants()
    if type(table) is not str or table not in DIRECT_TABLES+PLAN_TABLES or type(alias) is not str or alias not in ('OLD','NEW'):
        raise ValueError('closed original table and row alias required')
    return alias + ('.entry_id' if table in DIRECT_TABLES else '.plan_sha256')


def _bump_subject_sql(expr, plan_dependency):
    _validate_prefix_epoch_constants()
    if type(expr) is not str or type(plan_dependency) is not bool:
        raise ValueError('closed original subject expression required')
    if plan_dependency:
        return ('UPDATE '+EPOCH_TABLE+' SET revision=revision+1 WHERE entry_id IN (SELECT entry_id FROM '+
            DEPENDENCY_TABLE+' WHERE plan_sha256='+expr+'); ')
    return 'UPDATE '+EPOCH_TABLE+' SET revision=revision+1 WHERE entry_id='+expr+'; '


def _bump_event_subject_sql(alias):
    _validate_prefix_epoch_constants()
    if type(alias) is not str or alias not in ('OLD','NEW'):
        raise ValueError('closed original event alias required')
    # Original prefix is entry_id OR exact native scope/venue/position.
    return ('UPDATE '+EPOCH_TABLE+' SET revision=revision+1 WHERE entry_id='+alias+'.entry_id OR '
        '(scope_sha256='+alias+'.scope_sha256 AND venue='+alias+'.venue AND position_id='+alias+'.position_id); ')


def _replace_old_subject_query(table):
    """Known original primary/unique conflicts which may delete old rows."""
    _validate_prefix_epoch_constants()
    if type(table) is not str or table not in REPLACE_TABLES:
        raise ValueError('closed actual original conflict table required')
    if table=='trades':
        return ("SELECT o.entry_id AS subject FROM trades o WHERE o.id=NEW.id OR "
            "(o.bot_name=NEW.bot_name AND o.symbol=NEW.symbol AND o.buy_time=NEW.buy_time "
            "AND o.sell_time=NEW.sell_time AND o.is_partial=NEW.is_partial "
            "AND COALESCE(o.is_futures,0)=COALESCE(NEW.is_futures,0) "
            "AND COALESCE(o.exchange_order_id,'')=COALESCE(NEW.exchange_order_id,'') "
            "AND COALESCE(o.entry_id,'')=COALESCE(NEW.entry_id,''))")
    if table=='futrend_position_cash_events_v1':
        return ('SELECT o.entry_id AS subject,o.scope_sha256 AS old_scope,o.venue AS old_venue,o.position_id AS old_position FROM futrend_position_cash_events_v1 o WHERE '
            'o.committed_record_id=NEW.committed_record_id OR (o.scope_sha256=NEW.scope_sha256 AND '
            'o.venue=NEW.venue AND o.position_id=NEW.position_id AND o.event_id=NEW.event_id)')
    if table=='futrend_cash_batch_plans_v1':
        return 'SELECT p.plan_sha256 AS subject FROM futrend_cash_batch_plans_v1 p WHERE p.plan_sha256=NEW.plan_sha256'
    if table=='futrend_cash_batch_descriptors_v1':
        return ('SELECT o.plan_sha256 AS subject FROM futrend_cash_batch_descriptors_v1 o '
            'WHERE o.batch_sha256=NEW.batch_sha256 OR o.plan_sha256=NEW.plan_sha256')
    return ('SELECT o.entry_id AS subject FROM futrend_cash_orphan_replacements_v1 o '
        'WHERE o.old_plan_sha256=NEW.old_plan_sha256 OR o.new_plan_sha256=NEW.new_plan_sha256')


def _bump_replaced_old_subjects_sql(table):
    """Fence actual implicit REPLACE deletions without registering subjects."""
    query=_replace_old_subject_query(table)
    if table=='futrend_position_cash_events_v1':
        changed=('(c.subject IS NOT NEW.entry_id OR c.old_scope IS NOT NEW.scope_sha256 OR '
            'c.old_venue IS NOT NEW.venue OR c.old_position IS NOT NEW.position_id)')
        return ('UPDATE '+EPOCH_TABLE+' SET revision=revision+1 WHERE entry_id IN '
            '(SELECT c.subject FROM ('+query+') c WHERE '+changed+'); '
            'UPDATE '+EPOCH_TABLE+' SET revision=revision+1 WHERE (scope_sha256,venue,position_id) IN '
            '(SELECT c.old_scope,c.old_venue,c.old_position FROM ('+query+') c WHERE '+changed+'); ')
    current=_subject_expression(table,'NEW')
    selection='SELECT DISTINCT subject FROM ('+query+') WHERE subject IS NOT NULL AND subject IS NOT ('+current+')'
    if table in PLAN_TABLES:
        return ('UPDATE '+EPOCH_TABLE+' SET revision=revision+1 WHERE entry_id IN (SELECT entry_id FROM '+
            DEPENDENCY_TABLE+' WHERE plan_sha256 IN ('+selection+')); ')
    return 'UPDATE '+EPOCH_TABLE+' SET revision=revision+1 WHERE entry_id IN ('+selection+'); '


def _create_prefix_epoch_schema(conn):
    if not conn.in_transaction:raise ValueError('actual schema transaction required')
    _validate_prefix_epoch_constants()
    conn.execute("""CREATE TABLE futrend_allocation_prefix_epochs_v1 (
        entry_id TEXT PRIMARY KEY NOT NULL CHECK(typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 256),
        scope_sha256 TEXT NOT NULL CHECK(typeof(scope_sha256)='text' AND length(scope_sha256)=64),
        venue TEXT NOT NULL CHECK(venue='mexc'),
        position_id TEXT NOT NULL CHECK(typeof(position_id)='text' AND length(position_id) BETWEEN 1 AND 20),
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0))""")
    conn.execute('CREATE INDEX futrend_prefix_epoch_native_subject ON futrend_allocation_prefix_epochs_v1(scope_sha256,venue,position_id,entry_id)')
    conn.execute("""CREATE TABLE futrend_allocation_prefix_plan_dependencies_v1 (
        entry_id TEXT NOT NULL REFERENCES futrend_allocation_prefix_epochs_v1(entry_id),
        plan_sha256 TEXT NOT NULL REFERENCES futrend_cash_batch_plans_v1(plan_sha256),
        PRIMARY KEY(entry_id,plan_sha256))""")
    conn.execute('CREATE INDEX futrend_prefix_dependency_plan_entry ON futrend_allocation_prefix_plan_dependencies_v1(plan_sha256,entry_id)')
    for operation in ('UPDATE','DELETE'):
        conn.execute('CREATE TRIGGER futrend_prefix_dependency_no_'+operation.lower()+' BEFORE '+operation+
            ' ON futrend_allocation_prefix_plan_dependencies_v1 BEGIN SELECT RAISE(ABORT,\'immutable prefix dependency\'); END')
    conn.execute("""CREATE TRIGGER futrend_prefix_epoch_initial BEFORE INSERT ON futrend_allocation_prefix_epochs_v1
        WHEN NEW.revision!=1 OR EXISTS (SELECT 1 FROM futrend_allocation_prefix_epochs_v1 e WHERE e.entry_id=NEW.entry_id)
        BEGIN SELECT RAISE(ABORT,'prefix epoch must start once'); END""")
    conn.execute("""CREATE TRIGGER futrend_prefix_epoch_monotone BEFORE UPDATE ON futrend_allocation_prefix_epochs_v1
        WHEN NEW.entry_id!=OLD.entry_id OR NEW.scope_sha256!=OLD.scope_sha256 OR NEW.venue!=OLD.venue
            OR NEW.position_id!=OLD.position_id OR typeof(NEW.revision)!='integer' OR NEW.revision!=OLD.revision+1
        BEGIN SELECT RAISE(ABORT,'prefix epoch must advance monotonically'); END""")
    conn.execute("""CREATE TRIGGER futrend_prefix_epoch_no_delete BEFORE DELETE ON futrend_allocation_prefix_epochs_v1
        BEGIN SELECT RAISE(ABORT,'actual prefix epoch cannot be deleted'); END""")
    tables=DIRECT_TABLES+PLAN_TABLES
    for index,table in enumerate(tables):
        for operation in ('INSERT','UPDATE','DELETE'):
            aliases=('OLD','NEW') if operation=='UPDATE' else (('NEW',) if operation=='INSERT' else ('OLD',))
            body=''.join(_bump_event_subject_sql(alias) if table=='futrend_position_cash_events_v1' else
                _bump_subject_sql(_subject_expression(table,alias),table in PLAN_TABLES) for alias in aliases)
            name='futrend_prefix_epoch_'+str(index)+'_'+operation.lower()
            conn.execute('CREATE TRIGGER '+name+' AFTER '+operation+' ON '+table+' BEGIN '+body+'END')
    for index,table in enumerate(REPLACE_TABLES):
        name='futrend_prefix_replace_'+str(index)+'_insert'
        conn.execute('CREATE TRIGGER '+name+' BEFORE INSERT ON '+table+' BEGIN '+_bump_replaced_old_subjects_sql(table)+'END')


def _read_actual_prefix_owner_table_ddl(conn):
    """Bound the actual existing original table DDL for isolated comparison only."""
    _validate_prefix_epoch_constants()
    names=DIRECT_TABLES+PLAN_TABLES
    marks=','.join('?' for _ in names)
    rows=conn.execute("""SELECT CASE WHEN typeof(name)='text' AND length(CAST(name AS BLOB))<=128 THEN name END,
        CASE WHEN typeof(sql)='text' AND length(CAST(sql AS BLOB))<=65536 THEN sql END
        FROM main.sqlite_master WHERE type='table' AND name IN ("""+marks+") LIMIT ?",(*names,len(names)+1)).fetchall()
    if len(rows)!=len(names):raise ValueError('actual original prefix owner tables missing or ambiguous')
    found={}
    for row in rows:
        name,sql=tuple(row)
        if (type(name) is not str or name not in names or name in found or type(sql) is not str
                or not sql.lstrip().upper().startswith('CREATE TABLE ')):
            raise ValueError('actual bounded original prefix table DDL differs')
        found[name]=sql
    return tuple((name,found[name]) for name in names)


def _create_reference_trade_unique_index(conn):
    """The exact original post-migration trade dedup index, reference only."""
    conn.execute("""CREATE UNIQUE INDEX idx_trades_dedup ON trades
        (bot_name, symbol, buy_time, sell_time, is_partial,
         COALESCE(is_futures, 0), COALESCE(exchange_order_id, ''), COALESCE(entry_id, ''))""")


def _read_prefix_unique_indexes(conn):
    """Actual bounded unique-key metadata; reject unknown conflict surfaces."""
    _validate_prefix_epoch_constants()
    indexes=[]
    for table in DIRECT_TABLES+PLAN_TABLES:
        rows=conn.execute("""SELECT CASE WHEN typeof(name)='text' AND length(CAST(name AS BLOB))<=128 THEN name END,
            CASE WHEN typeof(origin)='text' AND length(CAST(origin AS BLOB))<=8 THEN origin END,partial
            FROM pragma_index_list(?) WHERE "unique"=1 LIMIT 129""",(table,)).fetchmany(129)
        if len(rows)>128:raise ValueError('actual prefix unique index count exceeds bounded schema')
        for row in rows:
            name,origin,partial=tuple(row)
            if type(name) is not str or type(origin) is not str or type(partial) is not int or partial not in (0,1):
                raise ValueError('actual bounded prefix unique index metadata differs')
            cols=conn.execute("""SELECT seqno,cid,typeof(name),length(CAST(name AS BLOB)),
                CASE WHEN name IS NULL OR length(CAST(name AS BLOB))<=256 THEN name END,"desc",
                CASE WHEN typeof(coll)='text' AND length(CAST(coll AS BLOB))<=128 THEN coll END,"key"
                FROM pragma_index_xinfo(?) LIMIT 129""",(name,)).fetchmany(129)
            if len(cols)>128:raise ValueError('actual prefix unique index columns exceed bound')
            values=[]
            for raw in cols:
                seq,cid,typ,size,column,descending,coll,key=tuple(raw)
                if (type(seq) is not int or type(cid) is not int or typ not in ('null','text')
                        or (typ=='text' and (type(size) is not int or not 0<=size<=256 or type(column) is not str))
                        or (typ=='null' and column is not None) or type(descending) is not int
                        or type(coll) not in (str,type(None)) or type(key) is not int):
                    raise ValueError('actual prefix unique index column metadata differs')
                values.append((seq,cid,column,descending,coll,key))
            indexes.append((table,name,origin,partial,tuple(values)))
    return tuple(sorted(indexes))


def _verify_actual_prefix_unique_indexes(conn, reference):
    """Compare against actual original CREATE TABLEs plus known trade index."""
    actual_indexes=_read_prefix_unique_indexes(conn)
    if actual_indexes!=_read_prefix_unique_indexes(reference):
        raise ValueError('actual prefix uniqueness differs from original conflict keys')
    trade_indexes=[item for item in actual_indexes if item[0]=='trades']
    if len(trade_indexes)!=1 or trade_indexes[0][1:4]!=('idx_trades_dedup','c',0):
        raise ValueError('actual trades has an unsupported unique conflict surface')
    identity=conn.execute("""SELECT CASE WHEN typeof(type)='text' AND length(CAST(type AS BLOB))<=32 THEN type END,pk
        FROM pragma_table_info('trades') WHERE name='id' LIMIT 2""").fetchall()
    if (len(identity)!=1 or type(identity[0][0]) is not str or identity[0][0].upper()!='INTEGER'
            or type(identity[0][1]) is not int or identity[0][1]!=1):
        raise ValueError('actual trades primary identity differs')
    rows=conn.execute("""SELECT CASE WHEN typeof(sql)='text' AND length(CAST(sql AS BLOB))<=65536 THEN sql END
        FROM main.sqlite_master WHERE type='index' AND name='idx_trades_dedup' LIMIT 2""").fetchall()
    if len(rows)!=1 or type(rows[0][0]) is not str:raise ValueError('actual original trade dedup definition missing')
    actual=''.join(rows[0][0].lower().split()).replace('ifnotexists','')
    expected="createuniqueindexidx_trades_dedupontrades(bot_name,symbol,buy_time,sell_time,is_partial,coalesce(is_futures,0),coalesce(exchange_order_id,''),coalesce(entry_id,''))"
    if actual!=expected:raise ValueError('actual original trade dedup expression differs')
    return True


def _read_prefix_epoch_trigger_schema(conn):
    """Bound exact actual trigger metadata; it is not source authority."""
    _validate_prefix_epoch_constants()
    marks=','.join('?' for _ in PREFIX_TRIGGER_NAMES)
    rows=conn.execute("""SELECT CASE WHEN typeof(type)='text' AND length(CAST(type AS BLOB))<=128 THEN type END,
        CASE WHEN typeof(name)='text' AND length(CAST(name AS BLOB))<=128 THEN name END,
        CASE WHEN typeof(tbl_name)='text' AND length(CAST(tbl_name AS BLOB))<=128 THEN tbl_name END,
        CASE WHEN typeof(sql)='text' AND length(CAST(sql AS BLOB))<=65536 THEN sql END
        FROM main.sqlite_master WHERE name IN ("""+marks+") LIMIT ?",(*PREFIX_TRIGGER_NAMES,len(PREFIX_TRIGGER_NAMES)+1)).fetchall()
    if len(rows)>len(PREFIX_TRIGGER_NAMES):raise ValueError('ambiguous actual prefix epoch trigger metadata')
    values=tuple(tuple(row) for row in rows)
    if any(any(type(v) is not str for v in row) for row in values):raise ValueError('invalid bounded actual epoch trigger metadata')
    return tuple(sorted(values))


def _verify_actual_prefix_epoch_schema_db(conn):
    """Use actual original owner DDL solely to compare exact additive schema DATA."""
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual original schema transaction required')
    _validate_prefix_epoch_constants()
    original=_read_actual_prefix_owner_table_ddl(conn)
    from sqlite_safety import open_sqlite_schema_reference
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        for _name,sql in original:reference.execute(sql)
        _create_reference_trade_unique_index(reference)
        _verify_actual_prefix_unique_indexes(conn,reference)
        _create_prefix_epoch_schema(reference)
        expected=_read_prefix_epoch_trigger_schema(reference)
        if _read_prefix_epoch_trigger_schema(conn)!=expected:
            raise ValueError('actual original prefix epoch triggers differ')
        names=(EPOCH_TABLE,DEPENDENCY_TABLE,'futrend_prefix_epoch_initial','futrend_prefix_epoch_monotone',
            'futrend_prefix_epoch_no_delete','futrend_prefix_dependency_no_update','futrend_prefix_dependency_no_delete')
        def metadata(connection,limit):
            marks=','.join('?' for _ in names)
            rows=connection.execute("""SELECT CASE WHEN length(CAST(type AS BLOB))<=128 THEN type END,
                CASE WHEN length(CAST(name AS BLOB))<=128 THEN name END,
                CASE WHEN length(CAST(tbl_name AS BLOB))<=128 THEN tbl_name END,
                typeof(sql),length(CAST(sql AS BLOB)),
                CASE WHEN sql IS NULL OR length(CAST(sql AS BLOB))<=65536 THEN sql END
                FROM main.sqlite_master WHERE name IN ("""+marks+") OR tbl_name IN (?,?) LIMIT ?",(*names,EPOCH_TABLE,DEPENDENCY_TABLE,limit+1)).fetchmany(limit+1)
            if len(rows)>limit:raise ValueError('actual prefix epoch object count exceeds reference')
            values=[]
            for row in rows:
                kind,name,table,sql_type,size,sql=tuple(row)
                if (any(type(x) is not str for x in (kind,name,table,sql_type))
                        or sql_type not in ('null','text')
                        or (sql_type=='null' and (sql is not None or kind!='index'))
                        or (sql_type=='text' and (type(size) is not int or not 0<size<=65536 or type(sql) is not str))):
                    raise ValueError('actual bounded prefix epoch metadata differs')
                values.append((kind,name,table,sql))
            return tuple(sorted(values,key=lambda row:(row[0],row[1])))
        expected_metadata=metadata(reference,128)
        if (not expected_metadata or metadata(conn,len(expected_metadata))!=expected_metadata
                or _read_actual_prefix_owner_table_ddl(conn)!=original):
            raise ValueError('actual original prefix epoch schema differs')
        _validate_prefix_epoch_constants()
        return True
    finally:reference.close()


def _validate_prefix_subject(entry_id, scope_sha256, venue, position_id):
    if (type(entry_id) is not str or not 1<=len(entry_id.encode('utf8'))<=256
            or type(scope_sha256) is not str or len(scope_sha256)!=64
            or any(c not in '0123456789abcdef' for c in scope_sha256)
            or type(venue) is not str or venue!='mexc'
            or type(position_id) is not str or not 1<=len(position_id)<=20):
        raise ValueError('actual validated prefix subject required')


def _read_actual_prefix_epoch_db(conn, entry_id, scope_sha256, venue, position_id):
    import sqlite3
    _validate_prefix_subject(entry_id,scope_sha256,venue,position_id)
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual scoped prefix epoch read required')
    rows=conn.execute("""SELECT CASE WHEN typeof(revision)='integer' AND revision>0 THEN revision END,
        CASE WHEN typeof(scope_sha256)='text' AND length(CAST(scope_sha256 AS BLOB))=64 THEN scope_sha256 END,
        CASE WHEN typeof(venue)='text' AND length(CAST(venue AS BLOB))<=16 THEN venue END,
        CASE WHEN typeof(position_id)='text' AND length(CAST(position_id AS BLOB))<=20 THEN position_id END
        FROM main.futrend_allocation_prefix_epochs_v1 WHERE entry_id=? LIMIT 2""",(entry_id,)).fetchall()
    if (len(rows)>1 or (rows and (type(rows[0][0]) is not int or rows[0][0]<=0
            or tuple(rows[0][1:])!=(scope_sha256,venue,position_id)))):
        raise ValueError('actual prefix epoch subject malformed or ambiguous')
    return 0 if not rows else rows[0][0]


class _PreparedPrefixRegistrationPage:
    """Bounded actual read preimages, not Source/Claim/money authority."""
    __slots__=('connection','thread','subject','cookies','epoch','indexes',
        'pages','slot','headers','relations','selections','dependencies','cursor','done')


def _registration_sha(value):
    if type(value) is not str or len(value)!=64 or any(c not in '0123456789abcdef' for c in value):
        raise ValueError('actual registration SHA key required')
    return value


def _registration_index(conn, table, columns, *, unique):
    """Actual main-schema equality-prefix indexes, bounded metadata only."""
    rows=conn.execute('SELECT CASE WHEN typeof(name)=\'text\' AND length(CAST(name AS BLOB)) BETWEEN 1 AND 128 THEN name END,"unique",partial FROM pragma_index_list(?,\'main\') LIMIT 33',
        (table,)).fetchmany(33)
    if len(rows)>32:raise ValueError('registration index metadata exceeds bound')
    matches=[]
    for raw in rows:
        name,is_unique,partial=tuple(raw)
        if type(name) is not str or not 1<=len(name.encode('utf8'))<=128:
            raise ValueError('registration index name differs')
        cols=conn.execute('SELECT CASE WHEN name IS NULL OR length(CAST(name AS BLOB))<=128 THEN name END,"desc",CASE WHEN length(CAST(coll AS BLOB))<=128 THEN coll END,"key" FROM pragma_index_xinfo(?,\'main\') LIMIT 17',
            (name,)).fetchmany(17)
        if len(cols)>16:raise ValueError('registration index columns exceed bound')
        keys=tuple((r[0],r[1],r[2]) for r in cols if r[3]==1)
        if (partial==0 and (not unique or is_unique==1)
                and keys==tuple((column,0,'BINARY') for column in columns)):
            matches.append(name)
    if len(matches)!=1:raise ValueError('one exact indexed registration key required')
    return matches[0]


def _registration_indexes(conn):
    specifications=(
        ('event_entry','futrend_position_cash_events_v1',('entry_id','committed_record_id'),False),
        ('event_scope','futrend_position_cash_events_v1',('scope_sha256','venue','position_id','committed_record_id'),False),
        ('descriptor','futrend_cash_batch_descriptors_v1',('batch_sha256',),True),
        ('plan','futrend_cash_batch_plans_v1',('plan_sha256',),True),
        ('selection','futrend_cash_batch_selection_v1',('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision'),True),
        ('old','futrend_cash_orphan_replacements_v1',('old_plan_sha256',),True),
        ('new','futrend_cash_orphan_replacements_v1',('new_plan_sha256',),True),
        ('epoch',EPOCH_TABLE,('entry_id',),True),
        ('dependency',DEPENDENCY_TABLE,('entry_id','plan_sha256'),True))
    indexes=tuple((tag,_registration_index(conn,table,columns,unique=unique))
        for tag,table,columns,unique in specifications)
    identity=conn.execute("SELECT type,pk FROM pragma_table_info('futrend_position_cash_events_v1','main') "
        "WHERE name='committed_record_id' LIMIT 2").fetchall()
    if len(identity)!=1 or tuple(identity[0])!=('INTEGER',1):
        raise ValueError('actual indexed event integer primary identity required')
    return indexes


def _registration_index_sql(indexes, tag):
    values=dict(indexes)
    name=values[tag]
    if type(name) is not str or not 1<=len(name.encode('utf8'))<=128:
        raise ValueError('actual registration index identifier required')
    return ' INDEXED BY "'+name.replace('"','""')+'" '


def _registration_epoch(conn, indexes, subject):
    entry,scope,venue,pid=subject[:4]
    rows=conn.execute("SELECT CASE WHEN typeof(scope_sha256)='text' AND length(CAST(scope_sha256 AS BLOB))=64 THEN scope_sha256 END,CASE WHEN typeof(venue)='text' AND length(CAST(venue AS BLOB))<=16 THEN venue END,CASE WHEN typeof(position_id)='text' AND length(CAST(position_id AS BLOB))<=20 THEN position_id END,CASE WHEN typeof(revision)='integer' THEN revision END FROM main."+EPOCH_TABLE+
        _registration_index_sql(indexes,'epoch')+'WHERE entry_id=? LIMIT 2',(entry,)).fetchmany(2)
    if not rows:return 0
    if len(rows)!=1 or tuple(rows[0][:3])!=(scope,venue,pid) or type(rows[0][3]) is not int or rows[0][3]<=0:
        raise ValueError('actual prefix registration epoch subject differs')
    return rows[0][3]


def _registration_event_pages(conn, indexes, subject):
    entry,scope,venue,pid,physical,carrier,cursor=subject
    pages=[]
    for tag,where,args in (
            ('event_entry','e.entry_id=?',(entry,)),
            ('event_scope','e.scope_sha256=? AND e.venue=? AND e.position_id=?',(scope,venue,pid))):
        index=_registration_index_sql(indexes,tag)
        invalid=conn.execute('SELECT e.committed_record_id FROM main.futrend_position_cash_events_v1 AS e'+
            index+'WHERE '+where+' AND e.committed_record_id<=0 ORDER BY e.committed_record_id LIMIT 1',args).fetchone()
        if invalid is not None:raise ValueError('actual prefix event identity must be positive')
        rows=conn.execute("SELECT e.committed_record_id,CASE WHEN typeof(e.batch_sha256)='text' "
            "AND length(CAST(e.batch_sha256 AS BLOB))=64 THEN e.batch_sha256 END,"
            "CASE WHEN typeof(d.plan_sha256)='text' AND length(CAST(d.plan_sha256 AS BLOB))=64 THEN d.plan_sha256 END "
            'FROM main.futrend_position_cash_events_v1 AS e'+index+
            'LEFT JOIN main.futrend_cash_batch_descriptors_v1 AS d'+_registration_index_sql(indexes,'descriptor')+
            'ON d.batch_sha256=e.batch_sha256 WHERE '+where+
            ' AND e.committed_record_id>? ORDER BY e.committed_record_id LIMIT 128',(*args,cursor)).fetchmany(128)
        values=tuple(tuple(row) for row in rows)
        last=cursor
        for record,batch,key in values:
            if type(record) is not int or record<=last:raise ValueError('actual event keyset order differs')
            _registration_sha(batch);_registration_sha(key);last=record
        pages.append(values)
    return tuple(pages)


def _registration_merge(pages):
    # Both inputs are independently indexed, ordered and bounded to 128 rows.
    output=[];left=right=0
    while len(output)<128 and (left<len(pages[0]) or right<len(pages[1])):
        a=pages[0][left] if left<len(pages[0]) else None
        b=pages[1][right] if right<len(pages[1]) else None
        if a is not None and b is not None and a[0]==b[0]:
            if a!=b:raise ValueError('actual duplicate event key has unequal preimages')
            output.append(a);left+=1;right+=1
        elif b is None or (a is not None and a[0]<b[0]):output.append(a);left+=1
        else:output.append(b);right+=1
    return tuple(output)


def _registration_scalar_rows(conn,indexes,tag,args):
    if tag=='plan':
        sql="SELECT CASE WHEN typeof(header_json)='text' AND length(CAST(header_json AS BLOB)) BETWEEN 1 AND 16384 THEN header_json END FROM main.futrend_cash_batch_plans_v1"
        predicate='plan_sha256=?'
    elif tag=='selection':
        sql="SELECT CASE WHEN typeof(physical_set_sha256)='text' AND length(CAST(physical_set_sha256 AS BLOB))=64 THEN physical_set_sha256 END,CASE WHEN typeof(plan_sha256)='text' AND length(CAST(plan_sha256 AS BLOB))=64 THEN plan_sha256 END FROM main.futrend_cash_batch_selection_v1"
        predicate='scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=?'
    elif tag in ('old','new'):
        fields=(('old_plan_sha256',64),('new_plan_sha256',64),('scope_sha256',64),('entry_id',256),('position_id',20),('physical_set_sha256',64))
        bounded={column:"CASE WHEN typeof("+column+")='text' AND length(CAST("+column+" AS BLOB)) BETWEEN 1 AND "+str(cap)+" THEN "+column+' END' for column,cap in fields}
        sql='SELECT '+','.join(bounded[column] if column in bounded else "CASE WHEN typeof("+column+")='integer' THEN "+column+' END' for column in ('old_plan_sha256','new_plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision','physical_set_sha256'))+' FROM main.futrend_cash_orphan_replacements_v1'
        predicate=('old_plan_sha256' if tag=='old' else 'new_plan_sha256')+'=?'
    else:raise ValueError('closed registration scalar read required')
    rows=tuple(tuple(row) for row in conn.execute(sql+_registration_index_sql(indexes,tag)+
        'WHERE '+predicate+' LIMIT 2',args).fetchmany(2))
    if len(rows)>1:raise ValueError('actual registration unique scalar read differs')
    return rows


def _registration_cookies(conn):
    return (conn.execute('PRAGMA main.schema_version').fetchone()[0],
        conn.execute('PRAGMA temp.schema_version').fetchone()[0])


def prepare_actual_prefix_registration_page_db(conn, *,entry_id,scope_sha256,venue,position_id,
        physical_revision,base_carrier_revision,after_record_id=0):
    """Idle actual PRE. JSON and bounded union work precede State/Writer guards.

    The original caller retains Source/Claim or immutable native-anchor authority.
    Every PRE is rechecked inside its caller's genuine guarded writer transaction.
    A page bounds transport/dependencies; it does not cap historical event count.
    """
    import sqlite3,threading,json
    from trading import futrend_cash_batch_plan as plan
    _validate_prefix_subject(entry_id,scope_sha256,venue,position_id)
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or type(after_record_id) is not int or after_record_id<0
            or type(physical_revision) is not int or physical_revision<=0
            or type(base_carrier_revision) is not int or base_carrier_revision<physical_revision):
        raise ValueError('idle actual registration connection and physical generation required')
    subject=(entry_id,scope_sha256,venue,position_id,physical_revision,base_carrier_revision,after_record_id)
    result=_PreparedPrefixRegistrationPage();result.connection=conn;result.thread=threading.current_thread();result.subject=subject
    try:
        conn.execute('BEGIN')
        result.cookies=_registration_cookies(conn)
        if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1:raise ValueError('actual registration foreign keys required')
        result.indexes=_registration_indexes(conn)
        result.epoch=_registration_epoch(conn,result.indexes,subject)
        result.pages=_registration_event_pages(conn,result.indexes,subject)
        merged=_registration_merge(result.pages)
        current_slot=(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision)
        result.slot=_registration_scalar_rows(conn,result.indexes,'selection',current_slot)
        keys=tuple(dict.fromkeys(tuple(row[2] for row in merged)+tuple(row[1] for row in result.slot)))
        headers=[]
        for key in keys:
            _registration_sha(key)
            rows=_registration_scalar_rows(conn,result.indexes,'plan',(key,))
            if len(rows)!=1 or type(rows[0][0]) is not str:raise ValueError('actual bounded registration plan header missing')
            headers.append((key,rows))
        result.headers=tuple(headers)
        conn.commit()
        # No State lock and no SQL transaction during parsing/canonical hashing.
        header_slots={};header_sets={}
        for key,rows in result.headers:
            raw=rows[0][0];header=json.loads(raw)
            if type(header) is not dict or plan.canonical(header,16384).decode('utf8')!=raw:
                raise ValueError('actual canonical bounded plan header required')
            if (plan.digest(header['scope'])!=scope_sha256 or header['scope']['venue']!=venue
                    or header['entry_id']!=entry_id or header['position_id']!=position_id
                    or type(header['physical_revision']) is not int or header['physical_revision']<=0
                    or type(header['base_carrier_revision']) is not int
                    or header['base_carrier_revision']<header['physical_revision']):
                raise ValueError('actual prefix plan header subject differs')
            header_slots[key]=(scope_sha256,entry_id,position_id,header['physical_revision'],header['base_carrier_revision'])
            header_sets[key]=_registration_sha(header['physical_set_sha256'])
        conn.execute('BEGIN')
        if _registration_cookies(conn)!=result.cookies or _registration_epoch(conn,result.indexes,subject)!=result.epoch:
            raise ValueError('actual registration epoch changed during PRE')
        relations=[];selections=[];dependencies={}
        for key in keys:
            linked=[]
            for tag in ('old','new'):
                rows=_registration_scalar_rows(conn,result.indexes,tag,(key,))
                relations.append((tag,key,rows))
                linked.extend(rows)
            selected=_registration_scalar_rows(conn,result.indexes,'selection',header_slots[key])
            selections.append((header_slots[key],selected))
            if len(selected)!=1:raise ValueError('actual plan lacks its selected physical slot')
            physical_set,selected_key=selected[0]
            _registration_sha(physical_set);_registration_sha(selected_key)
            if physical_set!=header_sets[key]:raise ValueError('actual selected physical set differs from header')
            # All header parsing finished above; compare only scalar SQL values here.
            found=False;members={key}
            for relation in linked:
                old_key,new_key,scope,entry,pid,physical,carrier,set_key=relation
                _registration_sha(old_key);_registration_sha(new_key);_registration_sha(set_key)
                if (scope,entry,pid,physical,carrier)!=header_slots[key] or set_key!=physical_set:
                    raise ValueError('actual orphan relationship physical subject differs')
                members.update((old_key,new_key))
                if old_key==selected_key and new_key==key:found=True
            if selected_key!=key and not found:raise ValueError('actual same-slot selection edge missing')
            dependencies[key]=tuple(sorted(members))
        result.relations=tuple(relations);result.selections=tuple(selections)
        conn.commit()
        selected_dependencies=set()
        for row in result.slot:selected_dependencies.update(dependencies[row[1]])
        cursor=after_record_id;consumed=0
        for record,batch,key in merged:
            members=dependencies[key]
            if len(selected_dependencies.union(members))>128:break
            selected_dependencies.update(members);cursor=record;consumed+=1
        if merged and consumed==0:raise ValueError('actual registration page cannot advance')
        result.dependencies=tuple(sorted(selected_dependencies));result.cursor=cursor
        result.done=len(merged)<128 and consumed==len(merged)
        return result
    except BaseException as primary:
        # The enclosing original owner performs shared retirement if this rollback fails.
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as cleanup:
            try:primary.add_note('registration PRE rollback unconfirmed: '+type(cleanup).__name__)
            except BaseException:pass
        raise


def _register_prefix_subject_db(conn, entry_id,scope_sha256,venue,position_id,physical_revision,base_carrier_revision,
        *,after_record_id=0,prepared=None):
    """Apply one actual PRE with bounded indexed CAS; never parses/hashes under locks."""
    import sqlite3,threading
    subject=(entry_id,scope_sha256,venue,position_id,physical_revision,base_carrier_revision,after_record_id)
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or type(prepared) is not _PreparedPrefixRegistrationPage
            or prepared.connection is not conn or prepared.thread is not threading.current_thread()
            or prepared.subject!=subject or not 0<=len(prepared.dependencies)<=128
            or _registration_cookies(conn)!=prepared.cookies
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual same-connection prepared registration writer required')
    before=_registration_epoch(conn,prepared.indexes,subject)
    if before!=prepared.epoch:raise ValueError('actual prefix epoch changed after registration PRE')
    if _registration_event_pages(conn,prepared.indexes,subject)!=prepared.pages:
        raise ValueError('actual indexed registration event preimages changed')
    current_slot=(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision)
    if _registration_scalar_rows(conn,prepared.indexes,'selection',current_slot)!=prepared.slot:
        raise ValueError('actual current selection changed after PRE')
    for key,rows in prepared.headers:
        if _registration_scalar_rows(conn,prepared.indexes,'plan',(key,))!=rows:
            raise ValueError('actual registration plan header changed')
    for tag,key,rows in prepared.relations:
        if _registration_scalar_rows(conn,prepared.indexes,tag,(key,))!=rows:
            raise ValueError('actual registration relationship changed')
    for slot,rows in prepared.selections:
        if _registration_scalar_rows(conn,prepared.indexes,'selection',slot)!=rows:
            raise ValueError('actual historical selection changed')
    if before==0:
        conn.execute('INSERT INTO main.'+EPOCH_TABLE+'(entry_id,scope_sha256,venue,position_id,revision) VALUES (?,?,?,?,1)',
            (entry_id,scope_sha256,venue,position_id))
    for key in prepared.dependencies:
        conn.execute('INSERT OR IGNORE INTO main.'+DEPENDENCY_TABLE+'(entry_id,plan_sha256) VALUES (?,?)',(entry_id,key))
    after=_registration_epoch(conn,prepared.indexes,subject)
    if after!=(1 if before==0 else before):raise ValueError('actual registered prefix epoch differs')
    return after,prepared.cursor,prepared.done
