"""Three fixed, source-declared index seeks for actual recovery Snapshot4."""
import sqlite3
from trading.futrend_cash_batch_plan import TRADE_FIELDS

EVENT_COLUMNS = ('committed_record_id', 'scope_sha256', 'venue', 'position_id',
    'event_id', 'entry_id', 'symbol', 'position_type', 'settle_time_ms',
    'signed_cost_decimal', 'native_payment_sha256', 'canonical_payload_sha256',
    'policy_id', 'disposition', 'allocation_consumer_id', 'trade_id',
    'batch_sha256', 'source_facts_sha256', 'activity_facts_sha256',
    'observation_lower_ms', 'observation_upper_ms')
SEEK_INDEX_DDL = (
    ('idx_futrend_trade_receipt_entry_v1', 'trades',
     'CREATE INDEX idx_futrend_trade_receipt_entry_v1 ON trades(entry_id,id)'),
    ('idx_futrend_cash_event_entry', 'futrend_position_cash_events_v1',
     'CREATE INDEX idx_futrend_cash_event_entry ON futrend_position_cash_events_v1(entry_id,committed_record_id)'),
    ('idx_futrend_cash_event_scope_pid_record_v4', 'futrend_position_cash_events_v1',
     'CREATE INDEX idx_futrend_cash_event_scope_pid_record_v4 ON futrend_position_cash_events_v1(scope_sha256,venue,position_id,committed_record_id)'))


def require_actual_seek_indexes_db(conn):
    """Bind exactly these declared indexes; never create or repair a schema."""
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual SQLite read snapshot required for recovery index check')
    names = tuple(item[0] for item in SEEK_INDEX_DDL)
    rows = conn.execute("SELECT type,name,tbl_name,CASE WHEN length(CAST(sql AS BLOB))<=4096 THEN sql END "
        'FROM main.sqlite_master WHERE name IN (?,?,?) ORDER BY name LIMIT 4', names).fetchall()
    if len(rows) != 3:
        raise ValueError('actual managed recovery seek indexes missing or conflicting')
    expected = {name: (table, sql) for name, table, sql in SEEK_INDEX_DDL}
    for kind, name, table, sql in rows:
        wanted = expected.pop(name, None)
        # Whitespace only: these three fixed literal definitions contain no
        # string literals, expressions, collations, predicates or quoted names.
        if (kind != 'index' or wanted is None or table != wanted[0] or type(sql) is not str
                or ''.join(sql.split()).lower() != ''.join(wanted[1].split()).lower()):
            raise ValueError('actual managed recovery index DDL differs')


def read_actual_seek_page_db(conn, route, *, entry_id=None, scope_sha256=None,
        venue=None, position_id=None, after_record_id=None):
    """Fixed equality-prefix/range seeks, each fetching at most 128 rows.

    INDEXED BY plus exact index DDL makes the requested order the next index
    key after its equality prefix. There is no OR, table-walk or sort fallback.
    """
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual SQLite recovery seek snapshot required')
    if after_record_id is not None and (type(after_record_id) is not int or after_record_id <= 0):
        raise ValueError('actual positive recovery keyset cursor required')
    if route == 'bookings':
        if type(entry_id) is not str or any(value is not None for value in (scope_sha256, venue, position_id, after_record_id)):
            raise ValueError('fixed actual booking seek operands required')
        table, index, columns, key = 'trades', SEEK_INDEX_DDL[0][0], ('id',) + TRADE_FIELDS, 'id'
        predicate, params, sql_limit, row_cap = 'entry_id=?', (entry_id,), 129, 16384
    elif route == 'entry_events':
        if type(entry_id) is not str or any(value is not None for value in (scope_sha256, venue, position_id)):
            raise ValueError('fixed actual entry-event seek operands required')
        table, index, columns, key = 'futrend_position_cash_events_v1', SEEK_INDEX_DDL[1][0], EVENT_COLUMNS, 'committed_record_id'
        predicate, params, sql_limit, row_cap = 'entry_id=?', (entry_id,), 128, 4096
    elif route == 'scope_events':
        if entry_id is not None or any(type(value) is not str for value in (scope_sha256, venue, position_id)):
            raise ValueError('fixed actual PID-event seek operands required')
        table, index, columns, key = 'futrend_position_cash_events_v1', SEEK_INDEX_DDL[2][0], EVENT_COLUMNS, 'committed_record_id'
        predicate, params, sql_limit, row_cap = 'scope_sha256=? AND venue=? AND position_id=?', (scope_sha256, venue, position_id), 128, 4096
    else:
        raise ValueError('unsupported recovery seek route')
    if after_record_id is not None:
        predicate += ' AND ' + key + '>?'
        params += (after_record_id,)
    suffix = (' FROM "' + table + '" INDEXED BY "' + index + '" WHERE ' + predicate
        + ' ORDER BY "' + key + '" LIMIT ' + str(sql_limit))
    lengths = '+'.join('COALESCE(length(CAST("' + column + '" AS BLOB)),0)' for column in columns)
    count, total, largest = tuple(conn.execute('SELECT COUNT(*),COALESCE(SUM(n),0),COALESCE(MAX(n),0) '
        'FROM (SELECT (' + lengths + ') AS n' + suffix + ')', params).fetchone())
    if (type(count) is not int or not 0 <= count <= 128 or type(total) is not int or total < 0
            or total > 128 * row_cap or type(largest) is not int or largest > row_cap):
        raise ValueError('actual recovery seek page exceeds original physical/transport bound')
    selected = ','.join('typeof("' + column + '"),"' + column + '"' for column in columns)
    rows = tuple(tuple(row) for row in conn.execute('SELECT ' + selected + suffix, params).fetchall())
    if len(rows) != count:
        raise ValueError('actual recovery seek page changed within snapshot')
    return rows


def merge_actual_event_seek_pages_data(entry_page, scope_page):
    """Merge only the two actual bounded pages; identical PKs denote one row."""
    if any(type(page) is not tuple or len(page) > 128 for page in (entry_page, scope_page)):
        raise ValueError('two bounded actual event pages required')
    merged = {}
    for page in (entry_page, scope_page):
        previous = None
        for row in page:
            if type(row) is not tuple or len(row) != 2 * len(EVENT_COLUMNS) or type(row[1]) is not int or row[1] <= 0:
                raise ValueError('actual event seek identity/type differs')
            identity = row[1]
            if previous is not None and identity <= previous:
                raise ValueError('actual event seek page order differs')
            previous = identity
            if identity in merged and merged[identity] != row:
                raise ValueError('same actual event PK has conflicting seek readback')
            merged[identity] = row
    return tuple(merged[key] for key in sorted(merged)[:128])
