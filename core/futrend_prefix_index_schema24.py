"""Administrative contiguous prefix-index upgrade; no financial or runtime DDL grant."""

SCHEMA_VERSION=24
INDEX_TABLE='futrend_prefix_sequence_event_index_v2'
SEAL_TABLE='futrend_prefix_sequence_event_index_seals_v2'
IDENTITY_INDEX='sqlite_autoindex_futrend_prefix_sequence_event_index_v2_1'
ORDINAL_INDEX='sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2'


def _validate_prefix_index_schema24_constants_data():
    if type(SCHEMA_VERSION) is not int or SCHEMA_VERSION!=24:
        raise ValueError('actual closed prefix-index schema24 constants differ')
    for actual,expected in ((INDEX_TABLE,'futrend_prefix_sequence_event_index_v2'),
            (SEAL_TABLE,'futrend_prefix_sequence_event_index_seals_v2'),
            (IDENTITY_INDEX,'sqlite_autoindex_futrend_prefix_sequence_event_index_v2_1'),
            (ORDINAL_INDEX,'sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2')):
        if type(actual) is not str or actual!=expected:
            raise ValueError('actual closed prefix-index schema24 identifier differs')


def prefix_index_schema24_statements_data():
    """Exact replacements plus additive append/replace fences, no table changes."""
    _validate_prefix_index_schema24_constants_data()
    return (
        """CREATE TRIGGER futrend_prefix_sequence_index_no_replace BEFORE INSERT
        ON futrend_prefix_sequence_event_index_v2 WHEN
        EXISTS (SELECT 1 FROM futrend_prefix_sequence_event_index_v2 i
            INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_1
            WHERE i.sequence_root=NEW.sequence_root AND i.event_id=NEW.event_id)
        OR EXISTS (SELECT 1 FROM futrend_prefix_sequence_event_index_v2 i
            INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2
            WHERE i.sequence_root=NEW.sequence_root AND i.ordinal=NEW.ordinal)
        BEGIN SELECT RAISE(ABORT,'actual event index identities are immutable before seal'); END""",
        """CREATE TRIGGER futrend_prefix_sequence_index_append_v24 BEFORE INSERT
        ON futrend_prefix_sequence_event_index_v2 WHEN
        NEW.ordinal!=COALESCE((SELECT i.ordinal+1 FROM futrend_prefix_sequence_event_index_v2 i
            INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2
            WHERE i.sequence_root=NEW.sequence_root ORDER BY i.ordinal DESC LIMIT 1),0)
        BEGIN SELECT RAISE(ABORT,'actual event index requires contiguous ordinal append'); END""",
        """CREATE TRIGGER futrend_prefix_sequence_index_complete BEFORE INSERT
        ON futrend_prefix_sequence_event_index_seals_v2 WHEN
        (NEW.event_count=0 AND EXISTS (SELECT 1 FROM futrend_prefix_sequence_event_index_v2 i
            INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2
            WHERE i.sequence_root=NEW.sequence_root LIMIT 1))
        OR (NEW.event_count>0 AND (
            COALESCE((SELECT i.ordinal FROM futrend_prefix_sequence_event_index_v2 i
                INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2
                WHERE i.sequence_root=NEW.sequence_root ORDER BY i.ordinal LIMIT 1),-1)!=0
            OR COALESCE((SELECT i.ordinal FROM futrend_prefix_sequence_event_index_v2 i
                INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2
                WHERE i.sequence_root=NEW.sequence_root ORDER BY i.ordinal DESC LIMIT 1),-1)!=NEW.event_count-1))
        BEGIN SELECT RAISE(ABORT,'complete actual contiguous event index closure required'); END""",
        """CREATE TRIGGER futrend_prefix_sequence_seal_no_replace_v24 BEFORE INSERT
        ON futrend_prefix_sequence_event_index_seals_v2 WHEN EXISTS (
            SELECT 1 FROM futrend_prefix_sequence_event_index_seals_v2 s WHERE s.sequence_root=NEW.sequence_root)
        BEGIN SELECT RAISE(ABORT,'actual event index seal replacement prohibited'); END""",
    )


def has_prefix_index_schema24_db(conn):
    """Read the explicit structural version marker; no schema inference or repair."""
    _validate_prefix_index_schema24_constants_data()
    rows=tuple(tuple(row) for row in conn.execute(
        'SELECT version FROM main.schema_versions WHERE version=24 LIMIT 2').fetchall())
    if rows not in ((),((24,),)):raise ValueError('ambiguous prefix-index schema24 marker')
    return bool(rows)


def apply_prefix_index_schema24_reference_db(reference):
    """Compose exact upgraded DDL only in a fresh in-memory reference."""
    import sqlite3
    if type(reference) is not sqlite3.Connection or not reference.in_transaction:
        raise ValueError('actual isolated prefix-index schema reference required')
    databases=tuple(tuple(row) for row in reference.execute('PRAGMA database_list'))
    if not databases or any(row[1]!='temp' and (row[1]!='main' or row[2]!='') for row in databases):
        raise ValueError('prefix-index reference must be a fresh in-memory database')
    reference.execute('DROP TRIGGER futrend_prefix_sequence_index_no_replace')
    reference.execute('DROP TRIGGER futrend_prefix_sequence_index_complete')
    for statement in prefix_index_schema24_statements_data():reference.execute(statement)


def verify_prefix_index_schema24_db(conn):
    """Exact finite owner definitions; does not establish historical row authority."""
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction or not has_prefix_index_schema24_db(conn):
        raise ValueError('actual versioned prefix-index schema24 snapshot required')
    statements=prefix_index_schema24_statements_data()
    names=('futrend_prefix_sequence_index_no_replace','futrend_prefix_sequence_index_append_v24',
        'futrend_prefix_sequence_index_complete','futrend_prefix_sequence_seal_no_replace_v24')
    maximum=max(len(value.encode('utf8')) for value in statements)
    rows=tuple(tuple(row) for row in conn.execute("SELECT type,name,tbl_name,"
        'CASE WHEN length(CAST(sql AS BLOB))<=? THEN sql END FROM main.sqlite_master '
        'WHERE name IN (?,?,?,?) ORDER BY name LIMIT 5',(maximum,)+names).fetchall())
    expected=tuple(sorted((('trigger',name,INDEX_TABLE if index<2 else SEAL_TABLE,statements[index])
        for index,name in enumerate(names)),key=lambda row:row[1]))
    if rows!=expected:raise ValueError('actual prefix-index schema24 definitions differ')
    return True


def _validate_unsealed_prefix_index_contiguity_db(conn):
    """Administrative complete keyset walk; never repair or truncate old rows."""
    import sys
    parent=sys._getframe(1)
    if (parent.f_code is not migrate_prefix_index_schema24_db.__code__
            or parent.f_globals is not globals() or parent.f_locals.get('conn') is not conn):
        raise ValueError('actual prefix-index administrative migration required')
    lower=None;roots=0;unsealed_roots=0;unsealed_rows=0
    while True:
        predicate='' if lower is None else ' WHERE sequence_root>?'
        args=() if lower is None else (lower,)
        root=conn.execute('SELECT sequence_root FROM main.futrend_prefix_sequence_event_index_v2 '
            'INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2'+predicate+
            ' ORDER BY sequence_root,ordinal LIMIT 1',args).fetchone()
        if root is None:break
        key=root[0]
        if (type(key) is not str or len(key)!=64 or any(char not in '0123456789abcdef' for char in key)
                or lower is not None and key<=lower):
            raise ValueError('actual immutable prefix sequence key malformed')
        roots+=1
        seal=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 '
            'WHERE sequence_root=?',(key,)).fetchone()
        if seal is None:
            # Existing sealed rows already passed the original full COUNT/MIN/MAX
            # trigger, and both index/seal owners prohibit UPDATE/DELETE. Only
            # unsealed partial indexes need this complete one-time ordinal proof.
            unsealed_roots+=1;expected=0;cursor=-1
            while True:
                page=conn.execute('SELECT ordinal FROM main.futrend_prefix_sequence_event_index_v2 '
                    'INDEXED BY sqlite_autoindex_futrend_prefix_sequence_event_index_v2_2 '
                    'WHERE sequence_root=? AND ordinal>? ORDER BY ordinal LIMIT 128',(key,cursor)).fetchall()
                for row in page:
                    if type(row[0]) is not int or row[0]!=expected:
                        raise ValueError('historical unsealed prefix index has an ordinal gap; no automatic repair')
                    cursor=row[0];expected+=1;unsealed_rows+=1
                if len(page)<128:break
        elif len(seal)!=1 or type(seal[0]) is not int or seal[0]<0:
            raise ValueError('actual pre-existing complete prefix seal malformed')
        lower=key
    return roots,unsealed_roots,unsealed_rows


def migrate_prefix_index_schema24_db(conn):
    """Only original administrative startup may replace the two legacy fences."""
    import sqlite3,sys
    from core import database as db
    from core import futrend_allocation_dag_sql_v1 as dag
    from trading.native_training_qualification import _origin
    parent,proof=_origin('core.database','_run_migrations');frame=sys._getframe(1)
    if (parent is not db._run_migrations or not proof.matches(parent)
            or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
            or frame.f_locals.get('conn') is not conn or type(conn) is not sqlite3.Connection
            or not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('original FK-on administrative schema24 transaction required')
    functions=('_validate_prefix_index_schema24_constants_data','prefix_index_schema24_statements_data',
        'has_prefix_index_schema24_db','apply_prefix_index_schema24_reference_db','verify_prefix_index_schema24_db',
        '_validate_unsealed_prefix_index_contiguity_db','migrate_prefix_index_schema24_db')
    checked=[]
    for name in functions:
        fn,held=_origin(__name__,name)
        if globals().get(name) is not fn or not held.matches(fn):raise ValueError('actual prefix-index schema24 owner differs')
        checked.append((fn,held))
    for version in (21,23):
        rows=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=? LIMIT 2',(version,)))
        if rows!=((version,),):raise ValueError('actual schema21/23 predecessor required')
    native,native_proof=_origin('core.futrend_allocation_dag_sql_v1','_verify_actual_native_schema_db')
    if native is not dag._verify_actual_native_schema_db or not native_proof.matches(native):
        raise ValueError('actual complete native schema verifier differs')
    native(conn)
    upgrading=not has_prefix_index_schema24_db(conn)
    if upgrading:
        _validate_unsealed_prefix_index_contiguity_db(conn)
        conn.execute('DROP TRIGGER futrend_prefix_sequence_index_no_replace')
        conn.execute('DROP TRIGGER futrend_prefix_sequence_index_complete')
        for statement in prefix_index_schema24_statements_data():conn.execute(statement)
        conn.execute("INSERT INTO main.schema_versions(version,applied_at) VALUES(24,datetime('now'))")
    verify_prefix_index_schema24_db(conn);native(conn)
    if (upgrading and conn.execute('PRAGMA main.foreign_key_check').fetchone() is not None
            or not proof.matches(parent) or not native_proof.matches(native)
            or any(not held.matches(fn) for fn,held in checked)):
        raise ValueError('actual schema24 source/FK postimage differs')
    return True
