"""Versioned local cash-plan selection; retained facts never become new intents.

All writes use the original SQLite connection and its own transaction. Source
collection finishes before these functions run. These rows convey no account,
receipt, native-time, funding-entitlement or research authority.
"""
from copy import deepcopy

OPEN_TABLE = 'futrend_cash_orphan_replacements_v1'
CLOSED_TABLE = 'futrend_closed_cash_orphan_replacements_v1'


def _db():
    from core import database
    return database


def _plan():
    from trading import futrend_cash_batch_plan
    return futrend_cash_batch_plan


def _ready(row):
    carrier = row.get('futures_physical_close_pending_v1') if type(row) is dict else None
    batch = carrier.get('batch') if type(carrier) is dict else None
    return batch.get('commit_ready') if type(batch) is dict else None


def _slot(header):
    p = _plan()
    return (p.digest(header['scope']), header['entry_id'], header['position_id'],
        header['physical_revision'], header['base_carrier_revision'])


def _create_schema(conn):
    if not conn.in_transaction:
        raise ValueError('original schema transaction required')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_cash_orphan_replacements_v1 (
        old_plan_sha256 TEXT PRIMARY KEY REFERENCES futrend_cash_batch_plans_v1(plan_sha256),
        new_plan_sha256 TEXT NOT NULL UNIQUE REFERENCES futrend_cash_batch_plans_v1(plan_sha256),
        scope_sha256 TEXT NOT NULL, entry_id TEXT NOT NULL, position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL, base_carrier_revision INTEGER NOT NULL,
        physical_set_sha256 TEXT NOT NULL, claim_sha256 TEXT NOT NULL,
        initial_bookings_sha256 TEXT NOT NULL, initial_events_sha256 TEXT NOT NULL,
        CHECK(length(old_plan_sha256)=64 AND length(new_plan_sha256)=64
            AND length(scope_sha256)=64 AND length(physical_set_sha256)=64
            AND length(claim_sha256)=64 AND length(initial_bookings_sha256)=64
            AND length(initial_events_sha256)=64 AND length(entry_id) BETWEEN 1 AND 64
            AND length(position_id) BETWEEN 1 AND 20 AND physical_revision>0
            AND base_carrier_revision>=physical_revision),
        UNIQUE(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision))''')
    # The old CLOSED table's UNIQUE(anchor, initial-prefix) is never weakened.
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_closed_cash_orphan_replacements_v1 (
        old_plan_sha256 TEXT PRIMARY KEY CHECK(length(old_plan_sha256)=64)
            REFERENCES futrend_closed_cash_plans_v1(plan_sha256),
        plan_sha256 TEXT NOT NULL UNIQUE CHECK(length(plan_sha256)=64),
        anchor_id INTEGER NOT NULL REFERENCES futrend_closed_cash_anchors_v1(anchor_id),
        anchor_payload_sha256 TEXT NOT NULL CHECK(length(anchor_payload_sha256)=64),
        initial_events_sha256 TEXT NOT NULL CHECK(length(initial_events_sha256)=64),
        batch_sha256 TEXT NOT NULL UNIQUE CHECK(length(batch_sha256)=64),
        plan_json TEXT NOT NULL CHECK(length(CAST(plan_json AS BLOB))<=8388608),
        descriptor_json TEXT NOT NULL CHECK(length(CAST(descriptor_json AS BLOB))<=16384),
        UNIQUE(anchor_id,initial_events_sha256))''')
    for table in (OPEN_TABLE, CLOSED_TABLE):
        for operation in ('UPDATE', 'DELETE'):
            conn.execute(f'''CREATE TRIGGER IF NOT EXISTS {table}_no_{operation.lower()}
                BEFORE {operation} ON {table}
                BEGIN SELECT RAISE(ABORT,'immutable orphan replacement'); END''')


def migrate_futrend_cash_orphan_schema18(conn):
    """Validate exact bounded DDL, then register only this reserved schema slot."""
    from sqlite_safety import open_sqlite_schema_reference
    db = _db()
    # This feature patch is not a replacement schema16/17 implementation.
    # Only the genuine separately composed owner migration can establish the
    # complete supported predecessor DDL. Base15 alone must fail closed.
    required = (
            '_create_futrend_open_source_body_schema_db',
            '_create_futrend_economic_retention_schema_db')
    if any(not callable(getattr(db, name, None)) for name in required):
        raise ValueError('schema18 requires the separately reviewed complete schema16/17 composition')
    from trading.native_training_qualification import _origin
    origins = [_origin('core.database', name) for name in (*required, '_migrate_futrend_cash_schema_db')]
    if any(not binding.matches(function) for function, binding in origins):
        raise ValueError('original predecessor migration source is not current')
    db._migrate_futrend_cash_schema_db(conn)
    if any(not binding.matches(function) for function, binding in origins):
        raise ValueError('original predecessor migration changed during validation')
    reference = open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        _create_schema(reference)
        expected = db._futrend_cash_schema_objects_db(reference, (OPEN_TABLE, CLOSED_TABLE))
        maximum = max(len(row[3].encode('utf8')) for row in expected if row[3] is not None)
        if not conn.in_transaction:
            raise ValueError('migration18 belongs to original schema transaction')
        present = db._futrend_cash_schema_objects_db(conn, (OPEN_TABLE, CLOSED_TABLE),
            max_objects=len(expected), max_sql_bytes=maximum)
        recorded = conn.execute('SELECT version FROM schema_versions WHERE version=18 LIMIT 2').fetchall()
        if recorded and present != expected:
            raise ValueError('recorded schema18 is incomplete; no repair')
        if present and present != expected:
            raise ValueError('incompatible orphan schema18; no silent repair')
        if not present:
            _create_schema(conn)
        if db._futrend_cash_schema_objects_db(conn, (OPEN_TABLE, CLOSED_TABLE),
                max_objects=len(expected), max_sql_bytes=maximum) != expected:
            raise ValueError('orphan schema18 readback differs')
        conn.execute('INSERT OR IGNORE INTO schema_versions(version,applied_at) VALUES (?,?)',
            (18, db._utcnow_str()))
    finally:
        reference.close()


def active_open_plan_key(conn, header, original_key):
    """Exactly one closed V1->V2 edge, never a caller-directed replacement chain."""
    p, db = _plan(), _db()
    rows = conn.execute('''SELECT new_plan_sha256,scope_sha256,entry_id,position_id,
        physical_revision,base_carrier_revision,physical_set_sha256
        FROM futrend_cash_orphan_replacements_v1 WHERE old_plan_sha256=? LIMIT 2''',
        (original_key,)).fetchall()
    if not rows:
        return original_key
    if len(rows) != 1 or tuple(rows[0][1:]) != (*_slot(header), header['physical_set_sha256']):
        raise ValueError('orphan replacement does not bind its exact original slot')
    key = p.hash_text(rows[0][0])
    old = db._read_futrend_cash_batch_plan_rows_db(conn, original_key)
    new = db._read_futrend_cash_batch_plan_rows_db(conn, key)
    if (old is None or new is None or old['header']['schema'] != 1 or new['header']['schema'] != 2
            or _slot(old['header']) != _slot(new['header'])
            or old['header']['physical_set_sha256'] != new['header']['physical_set_sha256']):
        raise ValueError('replacement must retain one exact schema1/schema2 physical slot')
    return key


def assert_open_selection_membership(conn, plan, original_rows):
    """Retained slot membership is deliberately weaker than active eligibility."""
    p = _plan()
    h, key = plan['header'], p.digest(plan)
    if len(original_rows) != 1 or original_rows[0][0] != h['physical_set_sha256']:
        raise ValueError('actual original selection slot is missing or conflicting')
    original_key = original_rows[0][1]
    if key not in (original_key, active_open_plan_key(conn, h, original_key)):
        raise ValueError('plan is not an immutable member of the selected slot')


def assert_active_open_plan(conn, plan):
    p = _plan()
    h = plan['header']
    rows = conn.execute('''SELECT physical_set_sha256,plan_sha256
        FROM futrend_cash_batch_selection_v1 WHERE scope_sha256=? AND entry_id=?
        AND position_id=? AND physical_revision=? AND base_carrier_revision=? LIMIT 2''',
        _slot(h)).fetchall()
    assert_open_selection_membership(conn, plan, rows)
    if active_open_plan_key(conn, h, rows[0][1]) != p.digest(plan):
        raise ValueError('retained superseded plan is not active for new preparation')


def _assert_orphan_prefix(conn, old, new, prefixes, descriptor):
    p = _plan()
    if old['header']['schema'] != 1 or new['header']['schema'] != 2:
        raise ValueError('only one actual legacy orphan to native DealTime transition is supported')
    for key in ('initial_bookings_sha256', 'initial_events_sha256'):
        actual_key = 'bookings_sha256' if key == 'initial_bookings_sha256' else 'events_sha256'
        if old['header'][key] != prefixes[actual_key] or new['header'][key] != prefixes[actual_key]:
            raise ValueError('orphan supersede cannot change a committed economic prefix')
    if any(event['batch_sha256'] == descriptor['batch_sha256'] for event in prefixes['events']):
        raise ValueError('partially committed legacy batch is not an orphan')
    new_orders = {f['order_id'] for f in old.get('fragments', []) if not f['committed_at_plan_start']}
    if any(trade['exchange_order_id'] in new_orders for trade in prefixes['bookings']):
        raise ValueError('legacy orphan already has an actual trade output')
    if p.canonical(new['source_facts']['entry_identity']) != p.canonical(old['source_facts']['entry_identity']):
        raise ValueError('replacement cannot invent another original position identity')
    old_upper = old['header']['source_windows']['observation_upper_ms']
    if new['header']['source_windows']['observation_lower_ms'] <= old_upper:
        raise ValueError('replacement requires a later actual source observation')


def supersede_futrend_cash_orphan_db(plan, *, old_plan_sha256, runtime_scope, symbol,
        expected_row, expected_claim_extra, expected_claim_sha256, expected_carrier_sha256,
        expected_bookings_sha256, expected_events_sha256):
    """Atomic actual orphan CAS. Original selection, plans and claim stay intact."""
    from trading.futrend_cash_state_lifecycle import require_state_supersede_frame
    require_state_supersede_frame(symbol, expected_row, plan, runtime_scope)
    db, p = _db(), _plan()
    plan = p.validate_plan(plan)
    conn = db.get_connection()
    if conn.in_transaction:
        raise ValueError('orphan writer refuses borrowed transaction')
    try:
        conn.execute('BEGIN IMMEDIATE')
        actual = db._read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        carrier = actual['carrier']
        if (actual['claim_sha256'] != expected_claim_sha256 or p.digest(carrier) != expected_carrier_sha256
                or carrier['batch'] is not None
                or any(f['cash_state'] == 'PREPARED' for f in carrier['fragments'])):
            raise ValueError('replacement needs exact actual unadopted state/claim')
        prefixes = db._guard_futrend_batch_plan_db(conn, plan, runtime_scope=runtime_scope,
            expected_claim_revision=carrier['revision'], expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,
            expected_bookings_sha256=expected_bookings_sha256, expected_events_sha256=expected_events_sha256)
        old = db._read_futrend_cash_batch_plan_rows_db(conn, p.hash_text(old_plan_sha256))
        if old is None or _slot(old['header']) != _slot(plan['header']):
            raise ValueError('legacy selected orphan slot differs')
        descriptor, stored = db._read_futrend_cash_descriptor_plan_db(conn, p.batch_descriptor(old)['batch_sha256'])
        if p.canonical(old) != p.canonical(stored):
            raise ValueError('legacy selected descriptor differs')
        _assert_orphan_prefix(conn, old, plan, prefixes, descriptor)
        rows = conn.execute('''SELECT physical_set_sha256,plan_sha256 FROM futrend_cash_batch_selection_v1
            WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=?
            AND base_carrier_revision=? LIMIT 2''', _slot(old['header'])).fetchall()
        if len(rows) != 1 or tuple(rows[0]) != (old['header']['physical_set_sha256'], old_plan_sha256):
            raise ValueError('original first-selection CAS differs')
        descriptor, inserted = db._persist_futrend_cash_plan_rows_db(conn, plan)
        actual_descriptor, actual_plan = db._read_futrend_cash_descriptor_plan_db(conn, descriptor['batch_sha256'])
        if p.canonical(actual_descriptor) != p.canonical(descriptor) or p.canonical(actual_plan) != p.canonical(plan):
            raise ValueError('replacement exact plan/descriptor readback differs')
        values = (old_plan_sha256, p.digest(plan), *_slot(plan['header']),
            plan['header']['physical_set_sha256'], expected_claim_sha256,
            expected_bookings_sha256, expected_events_sha256)
        conn.execute('''INSERT OR IGNORE INTO futrend_cash_orphan_replacements_v1
            (old_plan_sha256,new_plan_sha256,scope_sha256,entry_id,position_id,physical_revision,
            base_carrier_revision,physical_set_sha256,claim_sha256,initial_bookings_sha256,initial_events_sha256)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)''', values)
        if active_open_plan_key(conn, plan['header'], old_plan_sha256) != p.digest(plan):
            raise ValueError('immutable orphan slot already replaced differently')
        actual_map = conn.execute('SELECT * FROM futrend_cash_orphan_replacements_v1 WHERE old_plan_sha256=?',
            (old_plan_sha256,)).fetchall()
        if len(actual_map) != 1 or tuple(actual_map[0]) != values:
            raise ValueError('exact orphan CAS replay differs')
        conn.commit()
        return dict(plan=plan, batch_descriptor=descriptor, plan_sha256=p.digest(plan), **prefixes)
    except BaseException as error:
        db._rollback_transaction_preserving(conn, error, 'actual V1 orphan supersede')
        raise


def resolve_closed_rows(conn, *, anchor, initial_events_sha256, batch_sha256, original_rows):
    """Resolve active CLOSED selection; retained old batch reads stay historical."""
    field, key = ('initial_events_sha256', initial_events_sha256) if initial_events_sha256 is not None else ('batch_sha256', batch_sha256)
    rows = conn.execute(f'''SELECT plan_sha256,anchor_payload_sha256,initial_events_sha256,batch_sha256,
        CASE WHEN length(CAST(plan_json AS BLOB))<=8388608 THEN plan_json END,
        CASE WHEN length(CAST(descriptor_json AS BLOB))<=16384 THEN descriptor_json END,old_plan_sha256
        FROM futrend_closed_cash_orphan_replacements_v1 WHERE anchor_id=? AND {field}=? LIMIT 2''',
        (anchor['anchor_id'], key)).fetchall()
    if not rows:
        return original_rows
    if len(rows) != 1 or batch_sha256 is not None and original_rows:
        raise ValueError('ambiguous original/replacement closed batch')
    row = tuple(rows[0])
    if initial_events_sha256 is not None and (len(original_rows) != 1 or original_rows[0][0] != row[6]):
        raise ValueError('closed replacement lacks its immutable original slot')
    db = _db()
    new_plan = db._batch_plan_json_db(row[4], 8388608)
    old_rows = conn.execute('''SELECT CASE WHEN length(CAST(plan_json AS BLOB))<=8388608 THEN plan_json END
        FROM futrend_closed_cash_plans_v1 WHERE plan_sha256=? AND anchor_id=? LIMIT 2''',
        (row[6], anchor['anchor_id'])).fetchall()
    if len(old_rows) != 1:
        raise ValueError('closed replacement original plan is missing')
    old_plan = db._batch_plan_json_db(old_rows[0][0], 8388608)
    if (old_plan['header']['schema'] != 1 or new_plan['header']['schema'] != 2
            or old_plan['header']['initial_events_sha256'] != row[2]
            or old_plan['header']['anchor_payload_sha256'] != row[1]):
        raise ValueError('closed replacement must retain one genuine schema1/schema2 anchor slot')
    return [row[:6]]


def supersede_futrend_closed_cash_orphan_db(plan, *, old_plan_sha256, runtime_scope,
        symbol, entry_id, expected_anchor_sha256, expected_events_sha256):
    db, p = _db(), _plan()
    from trading.futrend_closed_cash_plan import validate_closed_cash_plan, closed_cash_batch_descriptor
    conn = db.get_connection()
    if conn.in_transaction:
        raise ValueError('closed orphan writer refuses borrowed transaction')
    try:
        conn.execute('BEGIN IMMEDIATE')
        context = db._read_futrend_closed_cash_context_db(conn, runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        anchor, prefixes = context['anchor'], context['prefixes']
        if anchor['anchor_payload_sha256'] != expected_anchor_sha256 or prefixes['events_sha256'] != expected_events_sha256:
            raise ValueError('closed orphan current immutable context differs')
        raw = conn.execute('''SELECT batch_sha256 FROM futrend_closed_cash_plans_v1
            WHERE plan_sha256=? AND anchor_id=? AND initial_events_sha256=? LIMIT 2''',
            (old_plan_sha256, anchor['anchor_id'], expected_events_sha256)).fetchall()
        if len(raw) != 1:
            raise ValueError('closed original orphan selection absent')
        old = db._read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, batch_sha256=raw[0][0])
        if old is None or p.digest(old['plan']) != old_plan_sha256:
            raise ValueError('closed original selected plan differs')
        plan = validate_closed_cash_plan(plan, anchor=anchor, closing_plan=context['closing_plan'],
            actual_bookings=prefixes['bookings'], actual_events=prefixes['events'], retained_payments=context['retained_payments'])
        _assert_orphan_prefix(conn, old['plan'], plan, prefixes, old['descriptor'])
        descriptor = closed_cash_batch_descriptor(plan)
        values = (old_plan_sha256, p.digest(plan), anchor['anchor_id'], expected_anchor_sha256,
            expected_events_sha256, descriptor['batch_sha256'], p.canonical(plan).decode('utf8'),
            p.canonical(descriptor, 16384).decode('utf8'))
        conn.execute('''INSERT OR IGNORE INTO futrend_closed_cash_orphan_replacements_v1
            (old_plan_sha256,plan_sha256,anchor_id,anchor_payload_sha256,initial_events_sha256,
            batch_sha256,plan_json,descriptor_json) VALUES (?,?,?,?,?,?,?,?)''', values)
        actual = conn.execute('''SELECT old_plan_sha256,plan_sha256,anchor_id,anchor_payload_sha256,
            initial_events_sha256,batch_sha256,plan_json,descriptor_json
            FROM futrend_closed_cash_orphan_replacements_v1 WHERE old_plan_sha256=? LIMIT 2''', (old_plan_sha256,)).fetchall()
        if len(actual) != 1 or tuple(actual[0]) != values:
            raise ValueError('closed orphan immutable replay differs')
        selected = db._read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, initial_events_sha256=expected_events_sha256)
        if selected is None or p.canonical(selected['plan']) != p.canonical(plan):
            raise ValueError('closed replacement active readback differs')
        conn.commit()
        return selected
    except BaseException as error:
        db._rollback_transaction_preserving(conn, error, 'actual closed V1 orphan supersede')
        raise


def _new_prepare_context(conn, previous, candidate, *, runtime_scope, symbol):
    db, p = _db(), _plan()
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
    actual = db._read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope, symbol=symbol,
        expected_row=previous, expected_claim_extra={k: previous[k] for k in _CLAIM_EXTRA_FIELDS if k in previous})
    old, new = actual['carrier'], candidate['futures_physical_close_pending_v1']
    if _ready(previous) is not None or _ready(candidate) is None:
        raise ValueError('actual new preparation edge required')
    from trading.futures_physical_close_pending import assert_carrier_transition
    assert_carrier_transition(previous, candidate)
    descriptor, plan = db._read_futrend_cash_descriptor_plan_db(conn, new['batch']['batch_sha256'])
    if p.canonical(dict(new['batch'], commit_ready=None)) != p.canonical(descriptor):
        raise ValueError('new WAL does not bind actual durable descriptor')
    prefixes = db._read_futrend_batch_prefixes_db(conn, plan['header'])
    db._guard_futrend_batch_plan_db(conn, plan, runtime_scope=runtime_scope,
        expected_claim_revision=old['revision'], expected_claim_sha256=actual['claim_sha256'],
        expected_carrier_sha256=p.digest(old), expected_bookings_sha256=prefixes['bookings_sha256'],
        expected_events_sha256=prefixes['events_sha256'])
    return actual, descriptor, plan


def read_futrend_new_cash_preparation_db(previous, candidate, *, runtime_scope, symbol):
    native_ready=_ready(candidate)
    if type(native_ready) is dict and native_ready.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import read_new_native_cash_preparation_db
        return read_new_native_cash_preparation_db(previous,candidate,runtime_scope=runtime_scope,symbol=symbol)
    db = _db()
    conn = db.get_connection()
    if conn.in_transaction:
        raise ValueError('preparation admission refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        actual, descriptor, plan = _new_prepare_context(conn, previous, candidate, runtime_scope=runtime_scope, symbol=symbol)
        if plan['header']['schema'] != 2:
            raise ValueError('new preparation requires actual native DealTime plan2')
        assert_active_open_plan(conn, plan)
        conn.commit()
        return deepcopy(descriptor)
    except BaseException as error:
        db._rollback_transaction_preserving(conn, error, 'actual new cash preparation admission')
        raise


def assert_new_claim_wal_db(conn, previous, candidate, *, runtime_scope, symbol):
    """Only new None->ready edges enter here; exact retained WAL mirrors do not."""
    native_ready=_ready(candidate)
    if type(native_ready) is dict and native_ready.get('schema')==2:
        if _ready(previous) is not None:return
        from core.futrend_cash_publication_sql_v1 import assert_new_native_claim_wal_db
        return assert_new_native_claim_wal_db(conn,previous,candidate,runtime_scope=runtime_scope,symbol=symbol)
    if _ready(previous) is not None or _ready(candidate) is None:
        return
    actual, descriptor, plan = _new_prepare_context(conn, previous, candidate, runtime_scope=runtime_scope, symbol=symbol)
    if plan['header']['schema'] == 2:
        assert_active_open_plan(conn, plan)
    else:
        assert_active_open_plan(conn, plan)
    from trading.futrend_cash_state_lifecycle import require_persisted_wal_mirror
    require_persisted_wal_mirror(candidate, symbol=symbol, runtime_scope=runtime_scope)


def read_futrend_owned_claim_restore_db(candidate=None, *, expected_claim=None, runtime_scope, symbol):
    """One actual SQL-row dispatch; no fake State/WAL or exception fallback."""
    if candidate is None and expected_claim is None:
        raise ValueError('owned restoration requires its original candidate or complete expected claim')
    import sys
    native_owner=sys.modules.get('core.futrend_cash_publication_sql_v1')
    native_local=None if native_owner is None else getattr(native_owner,'_LIFECYCLE_LOCAL',None)
    if native_local is not None and getattr(native_local,'restore',None) is not None:
        return native_owner.read_prepared_native_owned_claim_restore_db(candidate,expected_claim=expected_claim,
            runtime_scope=runtime_scope,symbol=symbol)
    db, p = _db(), _plan()
    conn = db.get_connection()
    if conn.in_transaction:
        raise ValueError('owned claim restore refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        actual = db._read_futrend_owned_claim_row_db(conn, runtime_scope=runtime_scope, symbol=symbol)
        if expected_claim is not None:
            if type(expected_claim) is not dict or set(expected_claim) != set(actual['claim']):
                raise ValueError('actual complete expected claim shape differs')
            expected = deepcopy(expected_claim)
            if type(expected['extra_json']) is str:
                expected['extra_json'] = db._strict_claim_extra_object(expected['extra_json'])
            if type(expected['extra_json']) is not dict:
                raise ValueError('expected original claim metadata is malformed')
            if p.canonical(expected, 128 * 1024) != p.canonical(actual['claim'], 128 * 1024):
                raise ValueError('actual complete claim changed before owned restoration')
        row = actual['row']
        if 'futrend_open_funding_checkpoint_v1' in row:
            raise ValueError('OPEN funding checkpoint/dual-marker restoration remains unsupported')
        field = 'futures_physical_close_pending_v1'
        if field in row:
            if _ready(row) is None:
                raise ValueError('physical carrier without held WAL/partial V1 is not an economic fallback')
            # Reuse the exact original physical/Scope validator, not another
            # selector or a State row invented from the claim.
            actual = db._read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope, symbol=symbol)
            if candidate is not None:
                _assert_restore_candidate(actual, candidate)
            if actual['carrier']['batch'].get('schema') == 2:
                from core.futrend_cash_publication_sql_v1 import read_retained_native_owned_wal_db
                descriptor = read_retained_native_owned_wal_db(conn, actual, runtime_scope=runtime_scope, symbol=symbol)
            else:
                descriptor, plan = db._read_futrend_cash_descriptor_plan_db(conn, actual['carrier']['batch']['batch_sha256'])
            if p.canonical(descriptor) != p.canonical(dict(actual['carrier']['batch'], commit_ready=None)):
                raise ValueError('actual restored WAL descriptor differs')
            actual['restore_kind'] = 'held_cash_wal'
        else:
            if expected_claim is None:
                if candidate is None:
                    raise ValueError('non-WAL restore requires full SQL preimage or genuine JSON retry')
                from trading.futrend_cash_state_lifecycle import require_owned_retry_source
                require_owned_retry_source(candidate, symbol=symbol, runtime_scope=runtime_scope)
                _assert_restore_candidate(actual, candidate)
            if any(key in row for key in ('futrend_cash_abort_fence_v1', 'futrend_exit_reporting_v1',
                    'futrend_zero_terminal_checkpoint_v1', 'futrend_cash_retired_batch_v1')):
                raise ValueError('physical/recovery siblings cannot become economic no-carrier DATA')
            if (type(row.get('entry_id')) is not str or not 1 <= len(row['entry_id']) <= 64
                    or row.get('position_type') not in ('LONG', 'SHORT')):
                raise ValueError('owned economic generation is unsupported; no legacy authority inferred')
            import math
            if any(type(row.get(key)) not in (int, float) or not math.isfinite(row[key])
                    or row[key] <= 0 for key in ('buy_price', 'amount', 'invested_usdt', 'leverage')):
                raise ValueError('economic restore cannot reconstruct absent/invalid SQL position scalars')
            actual['restore_kind'] = 'economic_no_carrier'
        actual['economic_restore'] = _read_economic_restore_context_db(conn, actual,
            runtime_scope=runtime_scope, symbol=symbol)
        conn.commit()
        return deepcopy(actual)
    except BaseException as error:
        db._rollback_transaction_preserving(conn, error, 'actual owned claim restoration read')
        raise


def _assert_restore_candidate(actual, candidate):
    p = _plan()
    if (type(candidate) is not dict
            or p.canonical(actual.get('carrier')) != p.canonical(candidate.get('futures_physical_close_pending_v1'))
            or actual['row'].get('entry_id') != candidate.get('entry_id')
            or p.canonical(actual['row'].get('entry_position_identity_v1')) != p.canonical(candidate.get('entry_position_identity_v1'))
            or any(actual['row'].get(key) != candidate.get(key) for key in
                ('buy_time', 'amount', 'invested_usdt', 'leverage', 'position_type'))):
        raise ValueError('actual held WAL/position differs from the restore subject')
    expected_buy = candidate.get('buy_price') if candidate.get('buy_price') is not None else candidate.get('buy')
    if actual['row']['buy_price'] != expected_buy:
        raise ValueError('actual restored entry price differs')



def _read_economic_restore_context_db(conn, actual, *, runtime_scope, symbol):
    """Closed metadata and actual retained body share the claim read snapshot."""
    from trading.futrend_economic_restore_data import (
        FIELD, FLAG, RetainedEconomicBodyStale, project_economic_claim_data)
    db = _db()
    row, claim = actual['row'], actual['claim']
    projection = project_economic_claim_data(claim, claim['extra_json'], symbol=symbol,
        entry_id=row.get('entry_id'), runtime_scope=runtime_scope)
    reference = projection.get(FIELD)
    body_status = 'unavailable'
    if reference is not None:
        try:
            body = db._read_original_open_source_body_db(conn, reference,
                scope=runtime_scope, symbol=symbol, row=row)
        except RetainedEconomicBodyStale:
            body_status = 'stale'
        else:
            body_status = 'missing' if body is None else 'retained_data'
    observation = projection.get('futrend_open_funding_observation_v1')
    unknown = (projection.get(FLAG) is True or body_status != 'retained_data'
        or type(observation) is not dict or observation['status'] not in ('observed', 'estimated')
        or _plan().canonical(observation['value_usdt']) != _plan().canonical(row.get('funding_paid')))
    return dict(schema=1, kind='actual_economic_restore_data_v1',
        projection=projection, body_status=body_status, requires_unverified=unknown)


def assert_new_open_write_db(conn, context):
    db = _db()
    if context['plan']['header']['schema'] != 2:
        # The original resolver first proves real SQL absence, then invokes
        # the original immutable abort-fence/reset path for this typed result.
        raise db.CashWriteSlotStale('legacy held plan cannot create new cash; exact retained read or fenced reset required')
    assert_active_open_plan(conn, context['plan'])


def assert_retained_restore_claim_cas_db(conn, candidate, *, runtime_scope, symbol):
    """Original claim writer rechecks the whole exact restore read preimage."""
    native_ready=_ready(candidate)
    if type(native_ready) is dict and native_ready.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import assert_native_owned_restore_claim_cas_db
        return assert_native_owned_restore_claim_cas_db(conn,candidate,runtime_scope=runtime_scope,symbol=symbol)
    from trading.futrend_cash_state_lifecycle import retained_restore_preimage
    expected = retained_restore_preimage(candidate, symbol=symbol, runtime_scope=runtime_scope)
    if expected is None:
        return
    scope = expected.pop('_actual_runtime_scope')
    actual = _db()._read_futrend_owned_claim_row_db(conn, runtime_scope=scope, symbol=symbol)
    p = _plan()
    if (actual['claim_sha256'] != expected['claim_sha256']
            or p.digest(actual['row']) != expected['row_sha256']):
        raise ValueError('actual complete SQL claim preimage changed after retained-WAL restore read')


def assert_new_closed_write_db(conn, *, plan, anchor, prefixes):
    db, p = _db(), _plan()
    if plan['header']['schema'] != 2:
        raise ValueError('new closed settlement requires actual DealTime plan2')
    selected = db._read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor,
        initial_events_sha256=prefixes['events_sha256'])
    if selected is None or p.canonical(selected['plan']) != p.canonical(plan):
        raise ValueError('new closed settlement requires exact active replacement/selection')
