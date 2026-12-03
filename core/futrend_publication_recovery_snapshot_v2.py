"""Read-only held-publication recovery snapshot with a complete paged prefix.

This is Snapshot4 DATA, never an OPEN-v2 sealed sequence, a replay ACK or a
new-write permission. All history decoding runs outside State/writer locks.
"""
from copy import deepcopy
from hashlib import sha256
import sqlite3
import sys
from types import CodeType, FunctionType

PUBLICATION_BINDING_FIELDS = frozenset(('publication_sha256', 'source_plan_sha256',
    'publication_root', 'source_operation_id', 'uid_receipt_id', 'native_count',
    'physical_revision', 'base_carrier_revision', 'expected_head_epoch',
    'current_head_epoch', 'prefix_epoch', 'publication_epoch', 'schema_cookie',
    'descriptor_sha256', 'claim_epoch'))
CLAIM_COLUMNS = ('bot_name', 'symbol', 'buy_price', 'buy_time', 'amount',
    'invested_usdt', 'position_type', 'leverage', 'state', 'rsi_15m', 'rsi_1h',
    'rsi_4h', 'change_pct', 'btc_trend', 'fear_greed', 'extra_json', 'opened_at')
EVENT_COLUMNS = ('committed_record_id', 'scope_sha256', 'venue', 'position_id',
    'event_id', 'entry_id', 'symbol', 'position_type', 'settle_time_ms',
    'signed_cost_decimal', 'native_payment_sha256', 'canonical_payload_sha256',
    'policy_id', 'disposition', 'allocation_consumer_id', 'trade_id',
    'batch_sha256', 'source_facts_sha256', 'activity_facts_sha256',
    'observation_lower_ms', 'observation_upper_ms')


def read_publication_recovery_snapshot_db(*, host, runtime_scope, symbol,
        expected_row, expected_claim_extra):
    from core import database as db
    from core import futrend_allocation_sql_v3 as sql_owner
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    from core.futrend_allocation_dag_sql_v1 import _verify_actual_native_schema_db
    from core.futrend_cash_publication_sql_v1 import (prepare_retained_native_publication_snapshot_binding_db,
        read_retained_native_publication_snapshot_binding_db)
    from core.futrend_publication_recovery_seeks_v4 import (EVENT_COLUMNS as SEEK_EVENT_COLUMNS,
        require_actual_seek_indexes_db, read_actual_seek_page_db, merge_actual_event_seek_pages_data)
    from core import futrend_cash_publication_sql_v1 as publication_owner
    from trading import futrend_cash_commit_recovery as recovery
    from trading.futures_physical_close_pending import FIELD
    from trading.futrend_cash_batch_plan import TRADE_FIELDS, canonical, digest, hash_text, integer, shape
    from trading.futrend_cash_event_schema import validate_event_record
    from trading.native_training_qualification import _origin
    from trading.original_position_identity import normalize_entry_position_identity
    from bot_utils.trade_state import TradeState

    # Every source owner is acquired before any SQLite snapshot. The publication
    # port may inspect these real bindings, but never creates an owner in a TX.
    paths = (
        ('core.futrend_publication_recovery_snapshot_v2', 'read_publication_recovery_snapshot_db'),
        ('trading.futrend_cash_commit_recovery', '_actual_cash_snapshot'),
        ('trading.futrend_cash_commit_recovery', '_require_worker_context'),
        ('trading.futrend_cash_worker', '_worker_wrapper'),
        ('trading.futures_reduce_fill_ledger', 'runtime_scope'),
        ('core.database', 'get_connection'),
        ('core.database', '_retire_failed_native_publication_connection_db'),
        ('core.database', '_close_failed_connection_init'),
        ('core.database', '_select_futrend_owned_claim_rows_db'),
        ('core.database', '_validate_futrend_actual_cash_claim_raw_db'),
        ('core.database', 'validate_futrend_normalized_trade_payload'),
        ('core.futrend_allocation_sql_v3', '_typed_sql_row'),
        ('core.futrend_allocation_sql_v3', '_actual_prefix_v1_node_digest_data'),
        ('core.futrend_allocation_sql_v3', '_assert_actual_allocation_reservation'),
        ('core.futrend_allocation_sql_v3', '_same_raw_snapshot'),
        ('core.futrend_allocation_prefix_epoch_v1', '_read_actual_prefix_epoch_db'),
        ('core.futrend_allocation_dag_sql_v1', '_verify_actual_native_schema_db'),
        ('core.futrend_cash_publication_sql_v1', 'prepare_retained_native_publication_snapshot_binding_db'),
        ('core.futrend_cash_publication_sql_v1', 'read_retained_native_publication_snapshot_binding_db'),
        ('core.futrend_publication_recovery_seeks_v4', 'require_actual_seek_indexes_db'),
        ('core.futrend_publication_recovery_seeks_v4', 'read_actual_seek_page_db'),
        ('core.futrend_publication_recovery_seeks_v4', 'merge_actual_event_seek_pages_data'),
        ('core.futrend_cash_publication_sql_v1', 'verify_schema23'),
        ('core.futrend_cash_publication_sql_v1', '_schema'),
        ('core.futrend_cash_publication_sql_v1', '_validate_constants'),
        ('core.futrend_cash_publication_sql_v1', '_schema_objects'),
        ('core.futrend_cash_publication_sql_v1', '_verify_claim_unique_profile_db'),
        ('core.futrend_cash_publication_sql_v1', '_claim_base_sql'),
        ('core.futrend_cash_publication_sql_v1', '_claim_epoch_bump_sql'),
        ('core.futrend_cash_publication_sql_v1', '_read_header_summary_db'),
        ('core.futrend_cash_publication_sql_v1', '_certified_totals_db'),
        ('core.futrend_cash_publication_sql_v1', '_prepare_certified_totals_db'),
        ('core.futrend_cash_publication_sql_v1', '_read_certified_totals_pins_db'),
        ('core.futrend_cash_publication_sql_v1', '_prepare_financial_metadata_source_guard_data'),
        ('core.futrend_cash_publication_sql_v1', '_prepare_recovery_function_identity_data'),
        ('core.futrend_cash_publication_sql_v1', '_same_recovery_small_value'),
        ('core.futrend_cash_publication_sql_v1', '_native_source_post_cleanup_clear'),
        ('core.futrend_cash_publication_sql_v1', '_add_native_cleanup_note'),
        ('core.futrend_cash_publication_sql_v1', '_verify_temporary_sql_profile_db'),
        ('core.futrend_cash_publication_sql_v1', '_read_transaction'),
        ('core.futrend_allocation_dag_sql_v1', '_read_actual_replay_values_db'),
        ('core.futrend_cash_publication_sql_v1', '_initial_totals_data'),
        ('core.futrend_cash_publication_sql_v1', '_current_metadata_db'),
        ('core.futrend_cash_publication_sql_v1', '_read_recovery_publication_pin_db'),
        ('core.futrend_cash_publication_sql_v1', '_read_claim_epoch_db'),
        ('core.futrend_cash_publication_sql_v1', '_blob'),
        ('core.futrend_cash_publication_sql_v1', '_integer'),
        ('core.futrend_allocation_native_batches_v2', '_read_native_head_epoch_db'),
        ('core.futrend_cash_day_v4', 'schema_statements_v4'),
        ('core.native_cash_price_receipt_v4', 'schema_statements_v4'),
        ('core.native_cash_price_receipt_v4', '_validate_constants'),
        ('trading.futrend_cash_event_schema', 'validate_event_record'),
        ('trading.original_position_identity', 'normalize_entry_position_identity'))
    source_bindings = tuple((module, name, *_origin(module, name)) for module, name in paths)
    reader_owner, reader_owner_proof = source_bindings[0][2:]
    parent_owner, parent_proof = source_bindings[1][2:]
    publication_reader, publication_reader_proof = next(item[2:] for item in source_bindings
        if item[:2] == ('core.futrend_cash_publication_sql_v1', 'read_retained_native_publication_snapshot_binding_db'))
    publication_preparer, publication_preparer_proof = next(item[2:] for item in source_bindings
        if item[:2] == ('core.futrend_cash_publication_sql_v1', 'prepare_retained_native_publication_snapshot_binding_db'))
    if SEEK_EVENT_COLUMNS != EVENT_COLUMNS:
        raise ValueError('actual recovery seek event column ABI changed')
    if (reader_owner is not read_publication_recovery_snapshot_db
            or publication_preparer is not prepare_retained_native_publication_snapshot_binding_db
            or parent_owner is not recovery._actual_cash_snapshot
            or publication_reader is not read_retained_native_publication_snapshot_binding_db):
        raise ValueError('actual recovery/publication source owners differ')
    caller = sys._getframe(1)
    if (caller.f_code is not parent_owner.__code__ or caller.f_globals is not parent_owner.__globals__
            or not parent_proof.matches(parent_owner) or caller.f_locals.get('host') is not host
            or caller.f_locals.get('row') is not expected_row or caller.f_locals.get('extra') is not expected_claim_extra
            or caller.f_locals.get('scope') is not runtime_scope):
        raise ValueError('actual original cash recovery snapshot frame required')
    del caller
    recovery._require_worker_context(host, runtime_scope)
    if type(host.state) is not TradeState or type(expected_row) is not dict:
        raise ValueError('actual original physical TradeState required')
    carrier = expected_row.get(FIELD)
    if type(carrier) is not dict:
        raise ValueError('actual retained physical carrier required')
    batch = carrier.get('batch'); abort = expected_row.get('futrend_cash_abort_fence_v1')
    held_publication = (type(batch) is dict and type(batch.get('schema')) is int and batch['schema'] == 2)
    retained_fence = (batch is None and type(abort) is dict and type(abort.get('schema')) is int and abort['schema'] == 2)
    abort_fence = deepcopy(abort) if retained_fence else None
    if not held_publication and not retained_fence:
        raise ValueError('actual descriptor2 or SQL-fenced publication recovery required')
    if held_publication:
        if batch['policy_id'] != 'native_cash_allocation_r1_v4':
            raise ValueError('actual native publication descriptor policy required')
        ready = batch.get('commit_ready')
        if ready is not None and (type(ready) is not dict or type(ready.get('schema')) is not int or ready['schema'] != 2):
            raise ValueError('actual native ready2 or retained batch2 required')
    # Exact small original callable/default profile, prepared before State/SQL.
    # The final checks compare immutable identities and flat values only.
    def small_value_pin(value):
        kind = type(value)
        if kind in (type(None), bool, int):
            return kind, value
        if kind is CodeType:
            return kind, value
        if kind is FunctionType:
            if value.__defaults__ is not None or value.__kwdefaults__ is not None or value.__closure__ is not None:
                raise ValueError('unsupported nested recovery default function profile')
            return kind, value, value.__code__, value.__globals__
        raise ValueError('unsupported recovery default/closure value profile')

    def same_small_value(value, pin):
        if type(value) is not pin[0]:
            return False
        if pin[0] in (type(None), bool, int):
            return value == pin[1]
        if pin[0] is CodeType:
            return value is pin[1]
        return (value is pin[1] and value.__code__ is pin[2] and value.__globals__ is pin[3]
            and value.__defaults__ is None and value.__kwdefaults__ is None and value.__closure__ is None)

    identity_bindings = []
    for module_name, name, function, proof in source_bindings:
        module = sys.modules.get(module_name)
        if module is None or vars(module).get(name) is not function or type(function) is not FunctionType:
            raise ValueError('actual recovery namespace/function changed before identity PRE')
        defaults, keywords, closure = function.__defaults__, function.__kwdefaults__, function.__closure__
        if defaults is not None and (type(defaults) is not tuple or len(defaults) > 8):
            raise ValueError('unsupported original recovery positional default profile')
        if keywords is not None and (type(keywords) is not dict or len(keywords) > 8
                or any(type(key) is not str or len(key) > 64 for key in keywords)):
            raise ValueError('unsupported original recovery keyword default profile')
        if closure is not None and (type(closure) is not tuple or len(closure) > 8):
            raise ValueError('unsupported original recovery closure profile')
        positional_pins = () if defaults is None else tuple(small_value_pin(value) for value in defaults)
        keyword_pins = () if keywords is None else tuple((key, small_value_pin(value)) for key, value in keywords.items())
        cell_pins = () if closure is None else tuple((cell, small_value_pin(cell.cell_contents)) for cell in closure)
        identity_bindings.append((module_name, name, module, function, function.__code__, function.__globals__,
            defaults, keywords, closure, positional_pins, keyword_pins, cell_pins))
    identity_bindings = tuple(identity_bindings)
    worker_owner = next(item[2] for item in source_bindings
        if item[:2] == ('trading.futrend_cash_worker', '_worker_wrapper'))
    worker_wrapper = worker_owner(host)
    wrapper_namespace = vars(worker_wrapper)
    worker_base = wrapper_namespace.get('_base')
    if worker_base is None:
        raise ValueError('actual worker base identity absent')
    base_namespace = vars(worker_base)
    scope_venue = base_namespace.get('id')
    scope_key = base_namespace.get('apiKey')
    # Original CCXT describe()+config construction assigns both to the base
    # instance. Never route a missing attribute through clone construction here.
    if (type(scope_venue) is not str or scope_venue != runtime_scope['venue']
            or type(scope_key) is not str or not scope_key):
        raise ValueError('original worker scope operands are not direct base attributes')

    def check_source_identities():
        for item in identity_bindings:
            module_name, name, module, function, code, namespace, defaults, keywords, closure, positional, keyword, cells = item
            if (sys.modules.get(module_name) is not module or vars(module).get(name) is not function
                    or function.__code__ is not code or function.__globals__ is not namespace
                    or function.__defaults__ is not defaults or function.__kwdefaults__ is not keywords
                    or function.__closure__ is not closure):
                raise ValueError('actual recovery callable identity changed inside final CAS')
            if defaults is not None and (len(defaults) != len(positional)
                    or any(not same_small_value(value, pin) for value, pin in zip(defaults, positional))):
                raise ValueError('actual recovery positional default value changed')
            if keywords is not None and (len(keywords) != len(keyword)
                    or any(key not in keywords or not same_small_value(keywords[key], pin) for key, pin in keyword)):
                raise ValueError('actual recovery keyword keyset/value changed')
            if closure is not None and (len(closure) != len(cells)
                    or any(current is not original or not same_small_value(current.cell_contents, pin)
                        for current, (original, pin) in zip(closure, cells))):
                raise ValueError('actual recovery closure cell/value changed')
        if (worker_owner(host) is not worker_wrapper or vars(worker_wrapper) is not wrapper_namespace
                or wrapper_namespace.get('_base') is not worker_base or vars(worker_base) is not base_namespace
                or base_namespace.get('id') is not scope_venue or base_namespace.get('apiKey') is not scope_key):
            raise ValueError('actual worker lifecycle/scope operand identity changed inside final CAS')


    bindings = sql_owner._bind_actual_allocation_state_guard()
    conn = db.get_connection()
    if type(conn) is not sqlite3.Connection or conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0] != 1:
        raise ValueError('actual idle native SQLite/FK connection required')
    before = None; binding = None; cookie = None; begun = False; primary_error = None
    reservation_cleanup_confirmed = True
    def check_sources():
        if any(not proof.matches(function) for _module, _name, function, proof in source_bindings):
            raise ValueError('actual recovery source binding changed')
        recovery._require_worker_context(host, runtime_scope)
    def claim_raw():
        rows = db._select_futrend_owned_claim_rows_db(conn, symbol=symbol)
        if len(rows) != 1:
            raise ValueError('actual publication Claim absent or conflicted')
        return tuple(sql_owner._typed_sql_row(tuple(row[key] for key in CLAIM_COLUMNS)) for row in rows)
    def verify_binding(value):
        shape(value, PUBLICATION_BINDING_FIELDS)
        for key in ('publication_sha256', 'source_plan_sha256', 'publication_root', 'descriptor_sha256'):
            hash_text(value[key])
        for key in ('source_operation_id', 'uid_receipt_id', 'physical_revision', 'base_carrier_revision'):
            integer(value[key], 1)
        for key in ('native_count', 'expected_head_epoch', 'current_head_epoch', 'prefix_epoch', 'publication_epoch', 'schema_cookie', 'claim_epoch'):
            integer(value[key], 0)
        if value['schema_cookie'] != cookie:
            raise ValueError('actual publication/recovery schema cookie differs')
    def fence_metadata(*, check_claim=True):
        if check_claim:
            check_sources()
        else:
            check_source_identities()
        if (check_claim and claim_raw() != before) or conn.execute('PRAGMA main.schema_version').fetchone()[0] != cookie:
            raise ValueError('actual publication recovery Claim/Schema changed')
        actual_epoch = _read_actual_prefix_epoch_db(conn, entry, scope_sha, runtime_scope['venue'], pid)
        if actual_epoch != binding['prefix_epoch']:
            raise ValueError('actual complete publication recovery prefix changed')
    try:
        check_sources()
        conn.execute('BEGIN'); begun = True
        before = claim_raw(); cookie = conn.execute('PRAGMA main.schema_version').fetchone()[0]
        conn.commit(); begun = False
        actual = db._validate_futrend_actual_cash_claim_raw_db(dict(zip(CLAIM_COLUMNS, before[0][1::2])),
            runtime_scope=runtime_scope, symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        carrier = actual['carrier']; row = actual['row']
        if canonical(row.get('futrend_cash_abort_fence_v1') if retained_fence else None) != canonical(abort_fence):
            raise ValueError('actual SQL Claim publication-fence2 differs from original State')
        identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=carrier['entry_id'], symbol=carrier['symbol'], contract_size=carrier['contract_size'])
        scope_sha, entry, pid = digest(runtime_scope), carrier['entry_id'], identity['position_id']
        conn.execute('BEGIN'); begun = True
        _verify_actual_native_schema_db(conn)
        require_actual_seek_indexes_db(conn)
        conn.commit(); begun = False
        # The original DAG decoder owns short reads and requires an idle connection.
        publication_prepared = publication_preparer(conn, carrier, runtime_scope, symbol, abort_fence=abort_fence)
        conn.execute('BEGIN'); begun = True
        binding = publication_reader(conn, carrier, runtime_scope, symbol, abort_fence=abort_fence,
            prepared_binding=publication_prepared)
        verify_binding(binding); binding = deepcopy(binding)
        fence_metadata(); conn.commit(); begun = False
        # Fixed physical cap, including final trades. Never truncate SQL history.
        conn.execute('BEGIN'); begun = True; fence_metadata()
        raw_bookings = read_actual_seek_page_db(conn, 'bookings', entry_id=entry)
        fence_metadata(); conn.commit(); begun = False
        # Assigned SQL identity is metadata outside the original 37-field
        # producer cap. Keep that exact cap; do not count the id twice against
        # a legal near-limit/Unicode payload as the old combined-row reader did.
        bookings = []
        for raw in raw_bookings:
            trade = dict(zip(('id',) + TRADE_FIELDS, raw[1::2]))
            integer(trade['id'], 1)
            if (trade['bot_name'] != 'FUTREND' or trade['symbol'] != symbol or trade['entry_id'] != entry
                    or trade['buy_time'] != carrier['buy_time'] or trade['position_type'] != 'LONG'
                    or type(trade['is_sim']) is not int or trade['is_sim'] != 0
                    or type(trade['is_futures']) is not int or trade['is_futures'] != 1):
                raise ValueError('actual recovery booking scope differs')
            canonical({key: trade[key] for key in TRADE_FIELDS}, 16384)
            bookings.append(trade)
        prefixes = dict(bookings=bookings, bookings_sha256=digest(bookings))
        orders = {fragment['order_id']: fragment for fragment in carrier['fragments']}
        seen_orders = set()
        for trade in prefixes['bookings']:
            order = trade['exchange_order_id']; fragment = orders.get(order)
            if fragment is None or order in seen_orders:
                raise ValueError('foreign or duplicate recovery booking')
            seen_orders.add(order)
            payload = {key: trade[key] for key in TRADE_FIELDS}
            db.validate_futrend_normalized_trade_payload(payload)
            key = dict(trade_id=trade['id'], payload_sha256=digest(payload))
            if fragment['cash_state'] == 'BOOKED':
                if fragment['trade_key'] != key:
                    raise ValueError('actual BOOKED SQL identity differs')
            else:
                ready = None if carrier['batch'] is None else carrier['batch']['commit_ready']
                if (fragment['cash_state'] != 'PREPARED' or ready is None or ready['kind'] != 'trade'
                        or ready['consumer_id'] != fragment['consumer_id'] or ready['payload_sha256'] != key['payload_sha256']
                        or canonical(ready['payload'], 16384) != canonical(payload, 16384)):
                    raise ValueError('actual unmarked SQL row lacks its exact held ready2')
        if any(fragment['cash_state'] == 'BOOKED' and fragment['order_id'] not in seen_orders for fragment in carrier['fragments']):
            raise ValueError('actual BOOKED physical consumer lost its SQL record')
        events_sha = sha256(b'[')
        typed_sha = sha256(b'futrend-publication-recovery-typed-prefix-v4\x00')
        cursor = None; observed = 0
        while True:
            conn.execute('BEGIN'); begun = True; fence_metadata()
            entry_page = read_actual_seek_page_db(conn, 'entry_events', entry_id=entry, after_record_id=cursor)
            scope_page = read_actual_seek_page_db(conn, 'scope_events', scope_sha256=scope_sha,
                venue=runtime_scope['venue'], position_id=pid, after_record_id=cursor)
            fence_metadata(); conn.commit(); begun = False
            # Detached merge is bounded by two pages, at most256 rows.
            page = merge_actual_event_seek_pages_data(entry_page, scope_page)
            # Detached bounded page: no transaction, State reservation or writer.
            for raw in page:
                event = dict(zip(EVENT_COLUMNS, raw[1::2])); validate_event_record(event)
                if (type(event['committed_record_id']) is not int or event['committed_record_id'] <= 0
                        or cursor is not None and event['committed_record_id'] <= cursor
                        or event['scope_sha256'] != scope_sha or event['venue'] != runtime_scope['venue']
                        or event['position_id'] != pid or event['entry_id'] != entry
                        or event['symbol'] != symbol or event['position_type'] != 'LONG'):
                    raise ValueError('actual recovery event prefix identity/order differs')
                if observed:
                    events_sha.update(b',')
                events_sha.update(canonical(event, 4096))
                typed_sha.update(sql_owner._actual_prefix_v1_node_digest_data(raw))
                observed += 1; cursor = event['committed_record_id']
            if len(page) < 128:
                break
        events_sha.update(b']'); typed_sha.update(observed.to_bytes(8, 'big'))
        # Last full Claim read and current monotone ClaimEpoch CAS happen
        # before the State reservation. The final read only uses scalars.
        conn.execute('BEGIN'); begun = True; fence_metadata()
        preflight_binding = publication_reader(conn, carrier, runtime_scope, symbol, abort_fence=abort_fence,
            prepared_binding=publication_prepared)
        verify_binding(preflight_binding)
        if preflight_binding != binding:
            raise ValueError('actual publication/ClaimEpoch changed before recovery finisher')
        fence_metadata(); conn.commit(); begun = False
        # Only the final constant metadata CAS uses the true original State
        # reservation. No history, normalizer, node decoding or filesystem here.
        reservation = bindings[2](host.state, symbol, expected_row=expected_row)
        primary = None
        try:
            owner, state_row, generation = next(reservation)
            sql_owner._assert_actual_allocation_reservation(host, dict(symbol=symbol), bindings, owner, state_row, generation)
            conn.execute('BEGIN'); begun = True; fence_metadata(check_claim=False)
            check_source_identities()
            final_binding = publication_reader(conn, carrier, runtime_scope, symbol, abort_fence=abort_fence,
                prepared_binding=publication_prepared)
            check_source_identities()
            verify_binding(final_binding)
            if final_binding != binding:
                raise ValueError('actual publication pins changed across complete recovery prefix')
            fence_metadata(check_claim=False)
            sql_owner._assert_actual_allocation_reservation(host, dict(symbol=symbol), bindings, owner, state_row, generation)
            conn.commit(); begun = False
        except BaseException as error:
            primary = error
            raise
        finally:
            try:
                reservation.close()
            except BaseException as close_error:
                reservation_cleanup_confirmed = False
                if primary is None:
                    raise
                publication_owner._add_native_cleanup_note(primary,
                    'Publication recovery reservation close also failed: ' + type(close_error).__name__)
        return dict(schema=4, kind='original_futrend_publication_recovery_snapshot_v4', scope=deepcopy(runtime_scope),
            entry_identity=identity, claim=actual['claim'], row=row, carrier=carrier,
            claim_sha256=actual['claim_sha256'], carrier_sha256=digest(carrier),
            bookings=prefixes['bookings'], bookings_sha256=prefixes['bookings_sha256'], events_sha256=events_sha.hexdigest(),
            prefix_proof=dict(schema=4, kind='actual_paged_publication_recovery_prefix_v4',
                event_count=observed, last_event_record_id=0 if cursor is None else cursor, events_sha256=events_sha.hexdigest(),
                typed_rows_sha256=typed_sha.hexdigest(), page_limit=128),
            publication_binding=binding, prefix_epoch=binding['prefix_epoch'], schema_cookie=cookie)
    except BaseException as error:
        primary_error = error
        # The idle PRE may have owned a child read TX. Inspect the genuine cache
        # as well as our local flag; do not reuse an unconfirmed failed reader.
        try:
            active = getattr(db._conn_local, 'conn', None) is conn and conn.in_transaction
            if begun or active:
                try:
                    conn.rollback(); begun = False
                except BaseException as rollback_error:
                    publication_owner._add_native_cleanup_note(error,
                        'Publication recovery rollback also failed: ' + type(rollback_error).__name__)
                    check_source_identities()
                    if db._retire_failed_native_publication_connection_db(conn, error) is not True:
                        publication_owner._add_native_cleanup_note(error,
                            'Publication recovery connection cleanup remains unconfirmed')
        except BaseException as cleanup_error:
            publication_owner._add_native_cleanup_note(error,
                'Publication recovery cleanup also failed: ' + type(cleanup_error).__name__)
        raise
    finally:
        try:
            if not reservation_cleanup_confirmed or not publication_owner._native_source_post_cleanup_clear(conn):
                raise RuntimeError('Publication recovery cleanup unconfirmed; source POST skipped')
            check_sources()
        except BaseException as error:
            if primary_error is None:
                raise
            publication_owner._add_native_cleanup_note(primary_error,
                'Publication recovery source POST unavailable: ' + type(error).__name__)
