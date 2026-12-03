"""Original administrative Schema25 entry; no runtime repair or financial grant."""


def migrate_native_closed_schema25_db(conn):
    """Create the independent closed-allocation owner once, after Schema24."""
    import sqlite3,sys
    from core import database as db
    from core import futrend_native_closed_allocation_v1 as owner
    from core import futrend_native_closed_baseline_v1 as applied
    from core import futrend_prefix_index_schema24 as prefix
    from core import futrend_allocation_dag_sql_v1 as dag
    from trading.native_training_qualification import _origin
    parent,parent_proof=_origin('core.database','_run_migrations')
    frame=sys._getframe(1)
    if (parent is not db._run_migrations or not parent_proof.matches(parent)
            or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
            or frame.f_locals.get('conn') is not conn or type(conn) is not sqlite3.Connection
            or not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('original FK-on administrative Schema25 transaction required')
    specs=((sys.modules[__name__],'migrate_native_closed_schema25_db'),
        (owner,'_validate_constants'),(owner,'schema_statements_v1'),
        (owner,'_schema_inventory_db'),(owner,'verify_schema25_db'),
        (applied,'schema_statements_v1'),(applied,'_schema_inventory_db'),(applied,'verify_applied_schema_db'),
        (prefix,'verify_prefix_index_schema24_db'),(dag,'_verify_actual_native_schema_db'))
    checked=[]
    for module,name in specs:
        function,proof=_origin(module.__name__,name)
        if getattr(module,name,None) is not function or not proof.matches(function):
            raise ValueError('actual administrative Schema25 source owner differs')
        checked.append((module,name,function,proof))
    for version in (21,23,24):
        rows=tuple(tuple(row) for row in conn.execute(
            'SELECT version FROM main.schema_versions WHERE version=? LIMIT 2',(version,)))
        if rows!=((version,),):raise ValueError('actual Schema21/23/24 predecessors required')
    if (prefix.verify_prefix_index_schema24_db(conn) is not True
            or dag._verify_actual_native_schema_db(conn) is not True):
        raise ValueError('actual complete Schema24 predecessor differs')
    marker=tuple(tuple(row) for row in conn.execute(
        'SELECT version FROM main.schema_versions WHERE version=25 LIMIT 2'))
    if marker not in ((),((25,),)):raise ValueError('ambiguous closed allocation Schema25 marker')
    upgrading=not marker
    if upgrading:
        # An unmarked partial schema is an error, never an upgrade/repair base.
        closed_inventory=owner._schema_inventory_db(conn)
        applied_inventory=applied._schema_inventory_db(conn)
        if closed_inventory or applied_inventory:
            raise ValueError('unmarked partial closed allocation/Applied Schema25 objects')
        for statement in owner.schema_statements_v1():conn.execute(statement)
        for statement in applied.schema_statements_v1():conn.execute(statement)
        conn.execute("INSERT INTO main.schema_versions(version,applied_at) VALUES(25,datetime('now'))")
    if (owner.verify_schema25_db(conn) is not True or applied.verify_applied_schema_db(conn) is not True):
        raise ValueError('actual complete closed allocation/Applied Schema25 postimage differs')
    if (upgrading and conn.execute('PRAGMA main.foreign_key_check').fetchone() is not None
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1
            or not parent_proof.matches(parent)
            or any(getattr(module,name,None) is not function or not proof.matches(function)
                for module,name,function,proof in checked)):
        raise ValueError('actual Schema25 source/FK postimage differs')
    return True
