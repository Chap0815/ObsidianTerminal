"""B-only complete event DATA schema and SQLite DDL; no writer/ACK authority.

No tests/imports performed for this next slice. The economic body intentionally
has no availability fields. Receipt facts join the exact committed record later.
"""
from copy import deepcopy
import re

from trading.futrend_cash_batch_plan import (POLICY, canonical, decimal_text,
    digest, hash_text, integer, shape, token)

PAYLOAD_FIELDS = frozenset(('scope_sha256', 'venue', 'position_id', 'event_id',
    'entry_id', 'symbol', 'position_type', 'settle_time_ms', 'signed_cost_decimal',
    'native_payment_sha256', 'policy_id', 'disposition', 'allocation_consumer_id',
    'batch_sha256', 'source_facts_sha256', 'activity_facts_sha256',
    'observation_lower_ms', 'observation_upper_ms'))
RECORD_FIELDS = PAYLOAD_FIELDS | {'committed_record_id', 'trade_id', 'canonical_payload_sha256'}
MAX_EVENT_BYTES = 4096


def validate_event_payload(value):
    shape(value, PAYLOAD_FIELDS)
    canonical(value, MAX_EVENT_BYTES)
    for key in ('scope_sha256', 'native_payment_sha256', 'batch_sha256',
            'source_facts_sha256', 'activity_facts_sha256'):
        hash_text(value[key])
    if value['venue'] != 'mexc' or value['position_type'] != 'LONG' or value['policy_id'] != POLICY:
        raise ValueError('private native LONG cash-event policy required')
    for key in ('position_id', 'event_id'):
        if type(value[key]) is not str or re.fullmatch('[1-9][0-9]{0,19}', value[key]) is None:
            raise ValueError('actual native bounded event/PID required')
    token(value['entry_id'], 64); token(value['symbol'], 64)
    if '/' in value['symbol'] or ':' in value['symbol']:
        raise ValueError('original database base symbol required')
    integer(value['settle_time_ms'], 1)
    lower = integer(value['observation_lower_ms'], 1)
    upper = integer(value['observation_upper_ms'], 1)
    if lower > upper or value['settle_time_ms'] > lower - 15000:
        raise ValueError('event source does not close actual settlement observation window')
    decimal_text(value['signed_cost_decimal'])
    if value['disposition'] == 'trade_allocation':
        token(value['allocation_consumer_id'], 512)
    elif value['disposition'] != 'settlement_adjustment' or value['allocation_consumer_id'] is not None:
        raise ValueError('closed allocation/adjustment disposition required')
    return deepcopy(value)


def validate_event_record(value):
    shape(value, RECORD_FIELDS)
    payload = validate_event_payload({key: value[key] for key in PAYLOAD_FIELDS})
    integer(value['committed_record_id'], 1)
    if value['disposition'] == 'trade_allocation':
        integer(value['trade_id'], 1)
    elif value['trade_id'] is not None:
        raise ValueError('standalone settlement has no trade ID')
    if digest(payload) != hash_text(value['canonical_payload_sha256']):
        raise ValueError('actual SQL economic event payload digest differs')
    canonical(value, MAX_EVENT_BYTES)
    return deepcopy(value)


def create_cash_event_schema(connection):
    """Run only in the existing original schema transaction; never executescript."""
    if not connection.in_transaction:
        raise ValueError('original schema transaction required')
    connection.execute('''CREATE TABLE IF NOT EXISTS futrend_position_cash_events_v1 (
        committed_record_id INTEGER PRIMARY KEY AUTOINCREMENT,
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64 AND scope_sha256 NOT GLOB '*[^0-9a-f]*'),
        venue TEXT NOT NULL CHECK(venue='mexc'),
        position_id TEXT NOT NULL CHECK(length(position_id) BETWEEN 1 AND 20),
        event_id TEXT NOT NULL CHECK(length(event_id) BETWEEN 1 AND 20),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 256),
        symbol TEXT NOT NULL CHECK(length(CAST(symbol AS BLOB)) BETWEEN 1 AND 256),
        position_type TEXT NOT NULL CHECK(position_type='LONG'),
        settle_time_ms INTEGER NOT NULL CHECK(typeof(settle_time_ms)='integer' AND settle_time_ms>0),
        signed_cost_decimal TEXT NOT NULL CHECK(length(signed_cost_decimal) BETWEEN 1 AND 256),
        native_payment_sha256 TEXT NOT NULL CHECK(length(native_payment_sha256)=64 AND native_payment_sha256 NOT GLOB '*[^0-9a-f]*'),
        canonical_payload_sha256 TEXT NOT NULL CHECK(length(canonical_payload_sha256)=64 AND canonical_payload_sha256 NOT GLOB '*[^0-9a-f]*'),
        policy_id TEXT NOT NULL CHECK(policy_id='private_position_cash_batch_event_v3'),
        disposition TEXT NOT NULL CHECK(disposition IN ('trade_allocation','settlement_adjustment')),
        allocation_consumer_id TEXT CHECK(length(CAST(allocation_consumer_id AS BLOB)) BETWEEN 1 AND 2048),
        trade_id INTEGER REFERENCES trades(id),
        batch_sha256 TEXT NOT NULL CHECK(length(batch_sha256)=64 AND batch_sha256 NOT GLOB '*[^0-9a-f]*'),
        source_facts_sha256 TEXT NOT NULL CHECK(length(source_facts_sha256)=64 AND source_facts_sha256 NOT GLOB '*[^0-9a-f]*'),
        activity_facts_sha256 TEXT NOT NULL CHECK(length(activity_facts_sha256)=64 AND activity_facts_sha256 NOT GLOB '*[^0-9a-f]*'),
        observation_lower_ms INTEGER NOT NULL CHECK(typeof(observation_lower_ms)='integer' AND observation_lower_ms>0),
        observation_upper_ms INTEGER NOT NULL CHECK(typeof(observation_upper_ms)='integer' AND observation_upper_ms>=observation_lower_ms),
        CHECK(settle_time_ms<=observation_lower_ms-15000),
        CHECK((disposition='trade_allocation' AND allocation_consumer_id IS NOT NULL
            AND typeof(trade_id)='integer' AND trade_id>0)
            OR (disposition='settlement_adjustment' AND allocation_consumer_id IS NULL AND trade_id IS NULL)),
        UNIQUE(scope_sha256,venue,position_id,event_id))''')
    connection.execute('''CREATE INDEX IF NOT EXISTS idx_futrend_cash_event_entry
        ON futrend_position_cash_events_v1(entry_id,committed_record_id)''')
    connection.execute('''CREATE INDEX IF NOT EXISTS idx_futrend_cash_event_scope_time
        ON futrend_position_cash_events_v1(scope_sha256,settle_time_ms,committed_record_id)''')
    for operation in ('UPDATE', 'DELETE'):
        connection.execute(f'''CREATE TRIGGER IF NOT EXISTS futrend_cash_events_no_{operation.lower()}
            BEFORE {operation} ON futrend_position_cash_events_v1
            BEGIN SELECT RAISE(ABORT,'immutable original funding cash event'); END''')
