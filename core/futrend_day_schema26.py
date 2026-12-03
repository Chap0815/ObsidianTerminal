"""Administrative inventory/DAY schema after genuine Closed25; no runtime DDL."""


def verify_futrend_day_schema26_db(conn):
    import sqlite3
    from core import futrend_cash_day_v4 as day
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_entry_finance_seal_v1 as entry
    from trading.native_training_qualification import _origin
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual isolated FK-on DAY Schema26 read transaction required')
    specs=((day,'day_coverage_schema_records_v1'),(day,'verify_day_coverage_schema_db'),
        (day,'read_day_source_epoch_db'),(inventory,'_constants'),(inventory,'schema_records_v1'),
        (inventory,'verify_inventory_schema_db'),(entry,'schema_records_v1'),(entry,'verify_schema_v1'))
    owners=[]
    for module,name in specs:
        function,proof=_origin(module.__name__,name)
        if getattr(module,name,None) is not function or not proof.matches(function):
            raise ValueError('actual DAY Schema26 verification source differs')
        owners.append((module,name,function,proof))
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
        conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    marker=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=26 LIMIT 2'))
    if marker!=((26,),):raise ValueError('actual completely administered DAY Schema26 required')
    day.verify_day_coverage_schema_db(conn)
    inventory.verify_inventory_schema_db(conn)
    if entry.verify_schema_v1(conn) is not True:raise ValueError('actual complete Entry PIT schema required')
    day.read_day_source_epoch_db(conn)
    if (cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
            or any(getattr(module,name,None) is not function or not proof.matches(function)
                for module,name,function,proof in owners)):
        raise ValueError('actual DAY Schema26 verification changed')
    return True


def migrate_futrend_day_schema26_db(conn):
    """Create once inside the original migration TX; exact restart verifier."""
    import sqlite3
    import sys
    from core import database as db
    from core import futrend_cash_day_v4 as day
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_entry_finance_seal_v1 as entry
    from core import futrend_native_closed_allocation_v1 as closed
    from core import futrend_native_closed_baseline_v1 as applied
    from trading.native_training_qualification import _origin
    parent,parent_proof=_origin('core.database','_run_migrations')
    frame=sys._getframe(1)
    try:
        if (parent is not db._run_migrations or not parent_proof.matches(parent)
                or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or frame.f_locals.get('conn') is not conn or type(conn) is not sqlite3.Connection
                or not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
            raise ValueError('original FK-on administrative DAY Schema26 transaction required')
    finally:
        del frame
    specs=((sys.modules[__name__],'verify_futrend_day_schema26_db'),
        (sys.modules[__name__],'migrate_futrend_day_schema26_db'),
        (inventory,'_constants'),(inventory,'schema_records_v1'),(inventory,'schema_statements_v1'),
        (inventory,'verify_inventory_schema_db'),(day,'day_coverage_schema_records_v1'),
        (day,'day_coverage_schema_statements_v1'),(day,'verify_day_coverage_schema_db'),
        (day,'initialize_day_coverage_epoch_db'),(closed,'verify_schema25_db'),
        (applied,'verify_applied_schema_db'),(entry,'schema_records_v1'),(entry,'verify_schema_v1'))
    checked=[]
    for module,name in specs:
        function,proof=_origin(module.__name__,name)
        if getattr(module,name,None) is not function or not proof.matches(function):
            raise ValueError('actual administrative DAY Schema26 source differs')
        checked.append((module,name,function,proof))
    for version in (21,23,24,25):
        rows=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=? LIMIT 2',(version,)))
        if rows!=((version,),):raise ValueError('actual complete DAY Schema26 predecessors required')
    marker=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=26 LIMIT 2'))
    if marker not in ((),((26,),)):raise ValueError('ambiguous actual DAY Schema26 marker')
    records=inventory.schema_records_v1()+day.day_coverage_schema_records_v1()+entry.schema_records_v1()
    names=tuple(row[1] for row in records)
    if len(set(names))!=len(names):raise ValueError('actual DAY administrative object identities overlap')
    upgrading=not marker
    if upgrading:
        if conn.execute('SELECT 1 FROM main.sqlite_master WHERE lower(name) IN ('+
                ','.join('lower(?)' for _ in names)+') LIMIT 1',names).fetchone() is not None:
            raise ValueError('unmarked partial DAY Schema26 objects')
        if closed.verify_schema25_db(conn) is not True or applied.verify_applied_schema_db(conn) is not True:
            raise ValueError('actual complete Closed25 predecessor differs')
        for record in records:conn.execute(record[3])
        day.initialize_day_coverage_epoch_db(conn)
        conn.execute("INSERT INTO main.schema_versions(version,applied_at) VALUES(26,datetime('now'))")
    if (verify_futrend_day_schema26_db(conn) is not True
            or closed.verify_schema25_db(conn) is not True or applied.verify_applied_schema_db(conn) is not True):
        raise ValueError('actual complete DAY/Closed25 Schema26 postimage differs')
    if (upgrading and conn.execute('PRAGMA main.foreign_key_check').fetchone() is not None
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1 or not parent_proof.matches(parent)
            or any(getattr(module,name,None) is not function or not proof.matches(function)
                for module,name,function,proof in checked)):
        raise ValueError('actual DAY Schema26 source/FK postimage differs')
    return True


def verify_futrend_day_schema27_db(conn):
    """Exact additive original schema; marker alone is never a qualification."""
    import sqlite3
    from core import futrend_cash_day_v4 as day, futrend_entry_finance_seal_v1 as entry
    from trading.native_training_qualification import _origin
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual Schema27 read transaction required')
    specs=((day,'day_coverage_schema_records_v2'),(day,'_actual_day_schema_records_db'),
        (entry,'schema_records_v2'),(entry,'verify_schema_v2'))
    held=[]
    for module,name in specs:
        fn,proof=_origin(module.__name__,name)
        if getattr(module,name) is not fn or not proof.matches(fn):
            raise ValueError('actual Schema27 original owner differs')
        held.append((module,name,fn,proof))
    if tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=27 LIMIT 2'))!=((27,),):
        raise ValueError('actual administered Schema27 required')
    if verify_futrend_day_schema26_db(conn) is not True or entry.verify_schema_v2(conn) is not True:
        raise ValueError('actual Schema27 complete predecessor/extension differs')
    if any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in held):
        raise ValueError('actual Schema27 original owner changed')
    return True


def migrate_futrend_day_schema27_db(conn):
    """Explicit original administrative migration only. No runtime DDL/row repair."""
    import sqlite3,sys
    from core import database as db, futrend_cash_day_v4 as day, futrend_entry_finance_seal_v1 as entry
    from trading.native_training_qualification import _origin
    parent,proof=_origin('core.database','_run_migrations');frame=sys._getframe(1)
    try:
        if (parent is not db._run_migrations or not proof.matches(parent)
                or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or frame.f_locals.get('conn') is not conn or type(conn) is not sqlite3.Connection
                or not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
            raise ValueError('original FK-on Schema27 administration required')
    finally:del frame
    specs=((day,'day_coverage_schema_records_v1'),(day,'day_coverage_schema_records_v2'),
        (day,'verify_day_coverage_schema_db'),(entry,'schema_records_v2'),(entry,'verify_schema_v2'),
        (sys.modules[__name__],'verify_futrend_day_schema27_db'))
    held=[]
    for module,name in specs:
        fn,pin=_origin(module.__name__,name)
        if getattr(module,name) is not fn or not pin.matches(fn):
            raise ValueError('actual Schema27 administrative source differs')
        held.append((module,name,fn,pin))
    marker=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=27 LIMIT 2'))
    if marker not in ((),((27,),)):raise ValueError('ambiguous Schema27 marker')
    if not marker:
        verify_futrend_day_schema26_db(conn)
        records=entry.schema_records_v2();names=tuple(row[1] for row in records)
        stages=('futrend_day_audit_work_schema27_old','futrend_day_audit_facts_schema27_old')
        if conn.execute('SELECT 1 FROM main.sqlite_master WHERE lower(name) IN ('+
                ','.join('lower(?)' for _ in names+stages)+') LIMIT 1',names+stages).fetchone() is not None:
            raise ValueError('unmarked partial Schema27 objects')
        for table,stage in zip(('futrend_day_audit_work_v1','futrend_day_audit_facts_v1'),stages):
            conn.execute('ALTER TABLE main.'+table+' RENAME TO '+stage)
            owned=[row for row in day.day_coverage_schema_records_v2() if row[2]==table]
            tables=[row for row in owned if row[0]=='table']
            if len(tables)!=1:raise ValueError('actual Schema27 cache profile differs')
            conn.execute(tables[0][3])
            columns=('scope_sha256,fact_kind,fact_key,cause_epoch,operation_id,body_sha256,body'
                if table=='futrend_day_audit_work_v1' else
                'scope_sha256,fact_kind,fact_key,revision,source_epoch,position_id,entry_id,consumer_id,economic_day,body_sha256,body')
            conn.execute('INSERT INTO main.'+table+'('+columns+') SELECT '+columns+' FROM main.'+stage)
            for left,right in ((table,stage),(stage,table)):
                if conn.execute('SELECT '+columns+' FROM main.'+left+' EXCEPT SELECT '+columns+' FROM main.'+right+' LIMIT 1').fetchone() is not None:
                    raise ValueError('actual original cache rows changed in Schema27')
            conn.execute('DROP TABLE main.'+stage)
            for record in owned:
                if record[0]!='table':conn.execute(record[3])
        for record in records:conn.execute(record[3])
        conn.execute("INSERT INTO main.schema_versions(version,applied_at) VALUES(27,datetime('now'))")
    if verify_futrend_day_schema27_db(conn) is not True or conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
        raise ValueError('actual complete Schema27/FK postimage differs')
    if not proof.matches(parent) or any(getattr(module,name) is not fn or not pin.matches(fn)
            for module,name,fn,pin in held):raise ValueError('actual Schema27 administrative source changed')
    return True
