"""Administrative Legacy20 -> Native21 structural upgrade.

Only the original _run_migrations frame may enter. Runtime snapshots only
verify exact DDL. Old rowids, SQLite value types and payload bytes are copied
and compared; no allocation, source or financial payload is regenerated.
"""
import hashlib
import re
import struct
import sys


def _schema_reference_definition_db(reference,subjects):
    """Complete owned DDL from the original freshly created in-memory owner.

    The bound is the actual declared object set, including SQLite-created
    indexes; it is not a larger global allowance for arbitrary actual DDL.
    """
    import sqlite3
    if (type(reference) is not sqlite3.Connection or not reference.in_transaction
            or type(subjects) is not tuple or not subjects or any(type(name) is not str for name in subjects)):
        raise ValueError('actual in-memory schema definition and closed ownership subjects required')
    databases=tuple(tuple(row) for row in reference.execute('PRAGMA database_list'))
    if any(row[1]!='temp' and (row[1]!='main' or row[2]!='') for row in databases):
        raise ValueError('schema declaration bound must come from the fresh in-memory reference')
    marks=','.join('?' for name in subjects);params=subjects+subjects
    where=' WHERE tbl_name IN ('+marks+') OR name IN ('+marks+')'
    count=reference.execute('SELECT COUNT(*) FROM main.sqlite_master'+where,params).fetchone()[0]
    if type(count) is not int or count<0:raise ValueError('actual declared schema object count required')
    rows=tuple(tuple(row) for row in reference.execute('SELECT type,name,tbl_name,sql FROM main.sqlite_master'+where+
        ' ORDER BY type,name LIMIT ?',params+(count+1,)))
    if len(rows)!=count or any(any(type(value) is not str for value in row[:3]) or row[3] is not None
            and type(row[3]) is not str for row in rows):raise ValueError('complete original schema declaration differs')
    maximum=max((len(value.encode('utf8')) for row in rows for value in row if value is not None),default=1)
    if not 1<=maximum<=65536:raise ValueError('original schema declaration exceeds its supported per-object byte bound')
    return dict(subjects=subjects,objects=rows,count=count,max_sql_bytes=maximum)


def _schema_objects_for_definition_db(connection,definition):
    """Bound actual metadata to every exact original declared object."""
    subjects=definition['subjects'];count=definition['count'];maximum=definition['max_sql_bytes']
    if (type(subjects) is not tuple or not subjects or type(count) is not int or count!=len(definition['objects'])
            or type(maximum) is not int or not 1<=maximum<=65536):
        raise ValueError('actual complete schema definition bound required')
    extensions=();day_reader=day_proof=None;day_cookies=None
    if 'futrend_allocation_head_epochs_v2' in subjects:
        from core import futrend_cash_day_v4 as day
        from trading.native_training_qualification import _origin
        day_reader,day_proof=_origin('core.futrend_cash_day_v4','verified_day_schema_extensions_db')
        if day_reader is not day.verified_day_schema_extensions_db or not day_proof.matches(day_reader):
            raise ValueError('actual HeadEpoch DAY extension owner differs')
        day_cookies=(connection.execute('PRAGMA main.schema_version').fetchone()[0],
            connection.execute('PRAGMA temp.schema_version').fetchone()[0])
        extensions=day_reader(connection,'futrend_allocation_head_epochs_v2')
        expected={('trigger','futrend_day_dirty_futrend_allocation_head_epochs_v2_'+operation+'_v1',
            'futrend_allocation_head_epochs_v2') for operation in ('insert','update','delete')}
        if (type(extensions) is not tuple or extensions and
                (len(extensions)!=3 or any(type(row) is not tuple or len(row)!=4 or type(row[3]) is not str for row in extensions)
                 or {row[:3] for row in extensions}!=expected)):
            raise ValueError('actual exact HeadEpoch DAY trigger identities differ')
    exclusion='' if not extensions else ' AND NOT ('+' OR '.join(
        '(type=? AND name=? AND tbl_name=? AND sql=?)' for row in extensions)+')'
    extension_params=tuple(value for row in extensions for value in row)
    marks=','.join('?' for name in subjects)
    rows=connection.execute('SELECT '+','.join('CASE WHEN length(CAST('+column+' AS BLOB))<=? THEN '+column+' END'
        for column in ('type','name','tbl_name','sql'))+',length(CAST(sql AS BLOB)) FROM main.sqlite_master '
        'WHERE (tbl_name IN ('+marks+') OR name IN ('+marks+'))'+exclusion+' ORDER BY type,name LIMIT ?',
        (maximum,)*4+subjects+subjects+extension_params+(count+1,)).fetchmany(count+1)
    if len(rows)>count:raise ValueError('actual schema has an undeclared owned object')
    result=[]
    for raw in rows:
        kind,name,table,sql,size=tuple(raw)
        if (any(type(value) is not str for value in (kind,name,table))
                or size is not None and (size>maximum or type(sql) is not str)):
            raise ValueError('actual schema object exceeds its exact original declaration')
        result.append((kind,name,table,sql))
    if day_reader is not None and (day_reader is not day.verified_day_schema_extensions_db
            or not day_proof.matches(day_reader) or day_cookies!=(
                connection.execute('PRAGMA main.schema_version').fetchone()[0],
                connection.execute('PRAGMA temp.schema_version').fetchone()[0])):
        raise ValueError('actual HeadEpoch DAY schema/source changed')
    return tuple(result)


def _quoted(name):
    if type(name) is not str or re.fullmatch('[A-Za-z_][A-Za-z0-9_]*',name) is None:
        raise ValueError('closed schema21 identifier required')
    return '"'+name+'"'


def _table_preservation_digest(conn,table,columns):
    """Admin-only complete rowid/type/value digest over unchanged old columns."""
    digest=hashlib.sha256(b'futrend-admin-schema21-rowid-types-bytes\0');count=0
    select=['rowid']
    for column in columns:select.extend(('typeof('+_quoted(column)+')',_quoted(column)))
    cursor=conn.execute('SELECT '+','.join(select)+' FROM '+_quoted(table)+' ORDER BY rowid')
    while True:
        rows=cursor.fetchmany(128)
        if not rows:break
        for raw in rows:
            row=tuple(raw);digest.update(row[0].to_bytes(8,'big',signed=True));count+=1
            for index in range(1,len(row),2):
                kind,value=row[index:index+2];digest.update(kind.encode('ascii')+b'\0')
                if kind=='null':encoded=b''
                elif kind=='integer' and type(value) is int:encoded=str(value).encode('ascii')
                elif kind=='real' and type(value) is float:encoded=struct.pack('>d',value)
                elif kind=='text' and type(value) is str:encoded=value.encode('utf8')
                elif kind=='blob' and type(value) is bytes:encoded=value
                else:raise ValueError('actual SQLite storage type is not preserved by the administrative connection')
                digest.update(len(encoded).to_bytes(8,'big')+encoded)
    return count,digest.digest()


def _replace_table_data(conn,table,new_sql,old_info):
    """Supported create-new/copy/drop-old/rename-new procedure, FK-off only."""
    temporary='futrend_upgrade21_'+table
    if conn.execute('SELECT 1 FROM sqlite_master WHERE name=?',(temporary,)).fetchone() is not None:
        raise ValueError('partial schema21 temporary table requires explicit recovery')
    pattern=r'\ACREATE TABLE\s+(?:"'+re.escape(table)+r'"|'+re.escape(table)+r')(?=\s*\()'
    replacement='CREATE TABLE '+_quoted(temporary)
    new_sql,count=re.subn(pattern,lambda match:replacement,new_sql,count=1,flags=re.IGNORECASE)
    if count!=1:raise ValueError('exact schema21 table declaration required')
    columns=tuple(row[1] for row in old_info)
    before=_table_preservation_digest(conn,table,columns)
    sequence_table=conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'").fetchone()
    old_sequence=None if sequence_table is None else conn.execute('SELECT name,seq FROM sqlite_sequence WHERE name=?',(table,)).fetchone()
    old_sequence=None if old_sequence is None else tuple(old_sequence)
    conn.execute(new_sql)
    pk=[row for row in old_info if row[5]]
    alias=pk[0][1] if len(pk)==1 and pk[0][2].upper()=='INTEGER' else None
    copied=tuple(column for column in columns if column!=alias)
    names=','.join(['rowid']+[_quoted(column) for column in copied])
    conn.execute('INSERT INTO '+_quoted(temporary)+' ('+names+') SELECT '+names+' FROM '+_quoted(table))
    if _table_preservation_digest(conn,temporary,columns)!=before:
        raise ValueError('schema21 temporary copy changed original rowids types or payload bytes')
    # Drop triggers before entering this function. Never rename the old table:
    # SQLite may then rewrite foreign keys or external trigger references.
    conn.execute('DROP TABLE '+_quoted(table))
    conn.execute('ALTER TABLE '+_quoted(temporary)+' RENAME TO '+_quoted(table))
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'").fetchone() is not None:
        conn.execute('DELETE FROM sqlite_sequence WHERE name=?',(table,))
        if old_sequence is not None:conn.execute('INSERT INTO sqlite_sequence(name,seq) VALUES (?,?)',old_sequence)
    if _table_preservation_digest(conn,table,columns)!=before:
        raise ValueError('schema21 renamed copy changed original rowids types or payload bytes')
    return before


def _backfill_actual_prefix_batch_memberships_db(conn):
    """Index only retained actual event nodes; never replay or create payments."""
    from core import database as db
    from trading.allocation_replay_basis_v1 import NodeReader,node_key
    from trading.futrend_cash_batch_plan import hash_text
    def lookup(key):
        hash_text(key)
        row=conn.execute('SELECT n.node_body FROM futrend_replay_nodes_v1 n '
            'JOIN futrend_replay_node_seals_v1 s ON s.node_sha256=n.node_sha256 WHERE n.node_sha256=?',(key,)).fetchone()
        if row is None or type(row[0]) is not bytes:raise ValueError('actual preserved event node seal absent')
        value=db._batch_plan_json_db(row[0].decode('utf8'),16777216)
        if node_key(value)!=key:raise ValueError('actual preserved event node hash differs')
        return value
    after=None
    while True:
        predicate='';params=()
        if after is not None:predicate=' WHERE (sequence_root,event_id)>(?,?)';params=after
        rows=conn.execute('SELECT sequence_root,event_id,record_root FROM futrend_prefix_sequence_event_index_v2'+
            predicate+' ORDER BY sequence_root,event_id LIMIT 128',params).fetchall()
        if not rows:break
        for raw in rows:
            root,event_id,record_root=tuple(raw);record=NodeReader(lookup).value(dict(ref=record_root))
            if type(record) is not dict or record.get('event_id')!=event_id:
                raise ValueError('actual preserved prefix index event identity differs')
            # Legacy20 indexed only actual committed cash prefix events.
            # Their immutable batch reference is copied without reinterpretation.
            batch=hash_text(record.get('batch_sha256'))
            conn.execute('INSERT INTO futrend_prefix_sequence_batch_memberships_v2 '
                '(sequence_root,batch_sha256,event_id) VALUES (?,?,?)',(root,batch,event_id))
            after=(root,event_id)


def migrate_futrend_allocation_schema21(conn):
    """Original administrative entry only; _run_migrations owns FK/TX changes."""
    from sqlite_safety import open_sqlite_schema_reference
    from core import database as db
    from core import futrend_allocation_dag_sql_v1 as current
    from core import futrend_allocation_schema20_legacy as legacy
    from core.futrend_allocation_prefix_epoch_v1 import (_read_actual_prefix_owner_table_ddl,
        _create_reference_trade_unique_index,_verify_actual_prefix_unique_indexes,_read_prefix_epoch_trigger_schema)
    from trading.native_training_qualification import _origin
    owner,proof=_origin('core.database','_run_migrations');frame=sys._getframe(1)
    if (frame.f_code is not owner.__code__ or frame.f_globals is not owner.__globals__
            or frame.f_locals.get('conn') is not conn or not proof.matches(owner) or not conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=0):
        raise ValueError('actual original administrative schema21 FK-off transaction required')
    checked=[]
    for module,name,function in (
            ('core.futrend_allocation_schema21','_schema_reference_definition_db',_schema_reference_definition_db),
            ('core.futrend_allocation_schema21','_schema_objects_for_definition_db',_schema_objects_for_definition_db),
            ('core.futrend_allocation_schema21','_quoted',_quoted),
            ('core.futrend_allocation_schema21','_table_preservation_digest',_table_preservation_digest),
            ('core.futrend_allocation_schema21','_replace_table_data',_replace_table_data),
            ('core.futrend_allocation_schema21','_backfill_actual_prefix_batch_memberships_db',_backfill_actual_prefix_batch_memberships_db),
            ('core.futrend_allocation_schema20_legacy','_create_schema20',legacy._create_schema20),
            ('core.futrend_allocation_schema20_legacy','_create_node_schema',legacy._create_node_schema),
            ('core.futrend_allocation_schema20_legacy','_create_growth_schema',legacy._create_growth_schema),
            ('core.futrend_allocation_dag_sql_v1','_create_schema21',current._create_schema21),
            ('core.futrend_allocation_dag_sql_v1','_native_schema21_subjects_data',current._native_schema21_subjects_data),
            ('core.futrend_allocation_dag_sql_v1','_create_node_schema',current._create_node_schema),
            ('core.futrend_allocation_dag_sql_v1','_create_growth_schema',current._create_growth_schema)):
        original,binding=_origin(module,name)
        if original is not function or not binding.matches(original):raise ValueError('actual schema21 defining owner differs')
        checked.append((original,binding))
    markers=lambda version:tuple(tuple(row) for row in conn.execute('SELECT version FROM schema_versions WHERE version=? LIMIT 2',(version,)))
    if markers(20)!=((20,),):raise ValueError('exact original schema20 predecessor required')
    if markers(21):
        if markers(21)!=((21,),):raise ValueError('ambiguous schema21 marker')
        current._verify_actual_native_schema_db(conn)
        return
    prefix_ddl=_read_actual_prefix_owner_table_ddl(conn)
    references=[]
    try:
        for creator in (legacy._create_schema20,current._create_schema21):
            ref=open_sqlite_schema_reference();references.append(ref);ref.execute('BEGIN')
            for _name,ddl in prefix_ddl:ref.execute(ddl)
            _create_reference_trade_unique_index(ref);_verify_actual_prefix_unique_indexes(conn,ref)
            from core.futrend_allocation_sql_v3 import _create_schema as create_schema19
            create_schema19(ref);creator(ref);legacy._create_v19_fences(ref)
        old_ref,new_ref=references
        old_definition=_schema_reference_definition_db(old_ref,legacy.TABLES);old_objects=old_definition['objects']
        if (_schema_objects_for_definition_db(conn,old_definition)!=old_objects
                or legacy._read_v19_fences(conn)!=legacy._read_v19_fences(old_ref)
                or _read_prefix_epoch_trigger_schema(conn)!=_read_prefix_epoch_trigger_schema(old_ref)):
            raise ValueError('actual legacy20 DDL differs; unsupported/partial upgrade is not repaired')
        subjects=current._native_schema21_subjects_data()
        new_names=tuple(name for name in subjects if name not in legacy.TABLES)
        absent_definition=_schema_reference_definition_db(old_ref,new_names)
        if absent_definition['objects'] or _schema_objects_for_definition_db(conn,absent_definition):
            raise ValueError('partial native21 objects require explicit recovery')
        definition=_schema_reference_definition_db(new_ref,subjects);expected=definition['objects']
        old_tables={row[1]:row[3] for row in old_objects if row[0]=='table'}
        new_tables={row[1]:row[3] for row in expected if row[0]=='table'}
        preservation={table:_table_preservation_digest(conn,table,tuple(row[1] for row in conn.execute('PRAGMA table_info('+_quoted(table)+')')))
            for table in legacy.TABLES}
        infos={table:tuple(tuple(row) for row in conn.execute('PRAGMA table_info('+_quoted(table)+')')) for table in legacy.TABLES}
        for row in old_objects:
            if row[0]=='trigger':conn.execute('DROP TRIGGER '+_quoted(row[1]))
        for name in legacy.V19_FENCE_NAMES:conn.execute('DROP TRIGGER '+_quoted(name))
        for table,ddl in new_tables.items():
            if table not in old_tables:conn.execute(ddl)
            elif ddl!=old_tables[table]:_replace_table_data(conn,table,ddl,infos[table])
        # Only structural membership indexes are derived from original nodes.
        _backfill_actual_prefix_batch_memberships_db(conn)
        for kind,name,table,ddl in expected:
            if kind=='index' and ddl is not None:
                old=conn.execute('SELECT sql FROM sqlite_master WHERE type=? AND name=?',(kind,name)).fetchone()
                if old is None:conn.execute(ddl)
                elif old[0]!=ddl:raise ValueError('schema21 explicit index conflicts')
        for kind,name,table,ddl in expected:
            if kind=='trigger':conn.execute(ddl)
        legacy._create_v19_fences(conn)
        from core.futrend_funding_source_stage_v1 import initialize_funding_source_stage_schema_db
        from core.funding_settlement_cash_sql_v2 import initialize_settlement_cash_schema_v2_db
        initialize_funding_source_stage_schema_db(conn);initialize_settlement_cash_schema_v2_db(conn)
        for table,info in infos.items():
            if _table_preservation_digest(conn,table,tuple(row[1] for row in info))!=preservation[table]:
                raise ValueError('administrative schema21 changed original rowid SQLite type or payload bytes')
            columns={row[1] for row in conn.execute('PRAGMA table_info('+_quoted(table)+')')}
            if 'native_index_version' in columns:
                if conn.execute('SELECT 1 FROM '+_quoted(table)+" WHERE typeof(native_index_version)!='integer' OR native_index_version!=1 LIMIT 1").fetchone() is not None:
                    raise ValueError('legacy native-index semantics changed during upgrade')
            if 'native_batch_index' in columns:
                if conn.execute('SELECT 1 FROM '+_quoted(table)+" WHERE typeof(native_batch_index)!='integer' OR native_batch_index!=0 LIMIT 1").fetchone() is not None:
                    raise ValueError('legacy batch-zero semantics changed during upgrade')
        if (_schema_objects_for_definition_db(conn,definition)!=expected
                or _read_actual_prefix_owner_table_ddl(conn)!=prefix_ddl
                or _read_prefix_epoch_trigger_schema(conn)!=_read_prefix_epoch_trigger_schema(new_ref)
                or legacy._read_v19_fences(conn)!=legacy._read_v19_fences(new_ref)
                or conn.execute('PRAGMA foreign_key_check').fetchone() is not None):
            raise ValueError('exact native21 DDL original prefix or foreign keys differ after structural upgrade')
        if not proof.matches(owner) or any(not binding.matches(function) for function,binding in checked):
            raise ValueError('actual schema21 administrative owner changed')
        conn.execute('INSERT INTO schema_versions(version,applied_at) VALUES (?,?)',(21,db._utcnow_str()))
    finally:
        for ref in references:ref.close()
