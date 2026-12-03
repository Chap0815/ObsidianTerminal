"""Closed event persistence facts; a DATA record never manufactures an ACK."""
from copy import deepcopy
from trading.futrend_cash_batch_plan import canonical, digest, integer, hash_text, shape
from trading.futrend_cash_event_schema import validate_event_record

FACT_FIELDS = frozenset(('committed_record_id', 'event', 'event_sha256', 'durable_ref',
    'durability', 'sqlite_synchronous', 'database_generation_verified'))
INSERT_KIND = 'accounting_cash_event_insert_commit_ack'
READ_KIND = 'accounting_existing_cash_event_read_ack'


def validate_cash_event_persistence_facts(facts, *, recovery_read=False):
    shape(facts, FACT_FIELDS)
    canonical(facts, 16384)
    event = validate_event_record(facts['event'])
    if integer(facts['committed_record_id'], 1) != event['committed_record_id']:
        raise ValueError('cash receipt must bind the actual committed SQL event ID')
    if hash_text(facts['event_sha256']) != digest(event):
        raise ValueError('cash receipt full actual event record digest differs')
    reference = facts['durable_ref']
    if type(reference) is not dict or type(reference.get('schema')) is not int:
        raise ValueError('actual original immutable plan reference required')
    if reference['schema'] == 1:
        shape(reference, ('schema', 'plan_sha256', 'fragment_count', 'payment_count'))
        hash_text(reference['plan_sha256'])
        integer(reference['fragment_count'], 1, 128); integer(reference['payment_count'], 0, 500)
    elif reference['schema'] == 2:
        shape(reference, ('schema', 'kind', 'plan_sha256', 'anchor_payload_sha256',
            'closing_plan_sha256', 'payment_count'))
        if reference['kind'] != 'closed_anchor_settlement' or event['disposition'] != 'settlement_adjustment' or event['trade_id'] is not None:
            raise ValueError('closed reference cannot impersonate a trade allocation')
        for key in ('plan_sha256', 'anchor_payload_sha256', 'closing_plan_sha256'):
            hash_text(reference[key])
        integer(reference['payment_count'], 1, 500)
    else:
        raise ValueError('unknown actual immutable cash plan reference')
    expected = 'sqlite_existing_cash_event_read_ack' if recovery_read else 'sqlite_commit_ack'
    if facts['durability'] != expected or facts['database_generation_verified'] is not False:
        raise ValueError('cash read cannot impersonate an original insert commit')
    integer(facts['sqlite_synchronous'], 0, 3)
    return deepcopy(facts)
