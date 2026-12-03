"""B-only closed schema3 DATA and full retained-plan/prefix binding candidate.

No SQL access, account authority, receipt verification or availability is minted.
The qualified reader must independently supply original source-bound snapshots.
Historical schema2 is neither rewritten nor accepted as a per-event prefix.
"""
from copy import deepcopy
from decimal import Decimal, localcontext
import math
import re

from trading.futrend_cash_batch_plan import (POLICY, MAX_FRAGMENTS, MAX_PAYMENTS,
    canonical, decimal_text, digest, durable_ref, hash_text, integer, number,
    shape, stamp, token, validate_plan, WINDOW_FIELDS)
from trading.futrend_cash_event_schema import validate_event_record

ROOT = frozenset(('schema_version', 'status', 'binding', 'cost_usdt', 'booked_cost_usdt',
    'source', 'model_basis', 'coverage', 'allocation', 'batch'))
BINDING = frozenset(('bot_name', 'mode', 'symbol', 'entry_id', 'buy_time', 'sell_time',
    'is_futures', 'is_partial', 'exchange_order_id'))
COVERAGE = frozenset(('complete', 'observed_settlements', 'source_sha256',
    'historical_retention_verified', 'server_snapshot_atomicity_verified'))
ALLOCATION = frozenset(('fragment_base_quantity', 'pos_base_quantity'))
PREFIX = frozenset(('booking_count', 'event_count', 'last_trade_id', 'last_event_id',
    'bookings_sha256', 'events_sha256'))
BATCH = frozenset(('durable_ref', 'batch_sha256', 'consumer_id', 'scope_sha256',
    'position_id', 'entry_identity_sha256', 'physical_revision', 'physical_set_sha256',
    'source_policy_sha256', 'funding_facts_sha256', 'activity_facts_sha256',
    'source_windows', 'fragment_cost_decimal', 'assigned_payments_sha256', 'actual_prefix',
    'source_authority_verified', 'account_truth_verified', 'original_first_ack_verified',
    'exchange_lot_allocation_verified'))


def prefix_ref(actual_bookings, actual_events):
    if (type(actual_bookings) is not list or len(actual_bookings) > MAX_FRAGMENTS
            or type(actual_events) is not list or len(actual_events) > MAX_PAYMENTS):
        raise ValueError('bounded complete actual SQL prefix required')
    for rows, key in ((actual_bookings, 'id'), (actual_events, 'committed_record_id')):
        previous = 0
        for row in rows:
            if type(row) is not dict or integer(row.get(key), 1) <= previous:
                raise ValueError('actual SQL prefix identity/order differs')
            previous = row[key]
    return dict(booking_count=len(actual_bookings), event_count=len(actual_events),
        last_trade_id=actual_bookings[-1]['id'] if actual_bookings else 0,
        last_event_id=actual_events[-1]['committed_record_id'] if actual_events else 0,
        bookings_sha256=digest(actual_bookings), events_sha256=digest(actual_events))


def _coverage_source_digest(batch):
    return digest({key: batch[key] for key in ('durable_ref', 'batch_sha256',
        'entry_identity_sha256', 'physical_revision', 'physical_set_sha256',
        'source_policy_sha256', 'funding_facts_sha256', 'activity_facts_sha256',
        'source_windows', 'actual_prefix', 'assigned_payments_sha256')})


def validate_position_cash_batch_evidence(value):
    """Closed shape only. A standalone JSON object grants no qualified cash basis."""
    shape(value, ROOT); canonical(value, 8192)
    if (type(value['schema_version']) is not int or value['schema_version'] != 3
            or value['status'] != 'observed_position_cash_batch'
            or value['source'] != 'private_position_payments' or value['model_basis'] != POLICY):
        raise ValueError('closed private schema3 policy required')
    binding, batch = value['binding'], value['batch']
    shape(binding, BINDING); shape(batch, BATCH)
    if (binding['bot_name'] != 'FUTREND' or binding['mode'] != 'LIVE'
            or binding['is_futures'] is not True or type(binding['is_partial']) is not bool):
        raise ValueError('original FUTREND LIVE trade binding required')
    for key in ('symbol', 'entry_id', 'exchange_order_id'):
        token(binding[key], 256 if key == 'exchange_order_id' else 64)
    stamp(binding['buy_time']); stamp(binding['sell_time'])
    shape(batch['durable_ref'], ('schema', 'plan_sha256', 'fragment_count', 'payment_count'))
    ref = batch['durable_ref']
    if type(ref['schema']) is not int or ref['schema'] != 1:
        raise ValueError('exact durable plan reference required')
    hash_text(ref['plan_sha256']); integer(ref['fragment_count'], 1, MAX_FRAGMENTS)
    integer(ref['payment_count'], 0, MAX_PAYMENTS)
    for key in ('batch_sha256', 'scope_sha256', 'entry_identity_sha256', 'physical_set_sha256',
            'source_policy_sha256', 'funding_facts_sha256', 'activity_facts_sha256', 'assigned_payments_sha256'):
        hash_text(batch[key])
    token(batch['consumer_id'], 512)
    if type(batch['position_id']) is not str or re.fullmatch('[1-9][0-9]{0,19}', batch['position_id']) is None:
        raise ValueError('actual native bounded PID required')
    integer(batch['physical_revision'], 1)
    for key in ('source_authority_verified', 'account_truth_verified',
            'original_first_ack_verified', 'exchange_lot_allocation_verified'):
        if batch[key] is not False:
            raise ValueError('retained schema3 DATA cannot confer authority/ACK/lot proof')
    shape(batch['source_windows'], WINDOW_FIELDS)
    windows = batch['source_windows']
    for v in windows.values(): integer(v, 1)
    for lower, upper in (('activity_since_ms', 'activity_until_ms'),
            ('funding_since_ms', 'funding_until_ms'), ('observation_lower_ms', 'observation_upper_ms')):
        if windows[lower] > windows[upper]: raise ValueError('reversed source window')
    if (windows['funding_until_ms'] > windows['observation_lower_ms'] - 15000
            or windows['activity_until_ms'] > windows['observation_upper_ms']):
        raise ValueError('source window does not close actual observation')
    cost = decimal_text(batch['fragment_cost_decimal'])
    if number(value['cost_usdt']) != float(cost) or number(value['booked_cost_usdt']) != float(cost):
        raise ValueError('exact native cost differs from original numeric booking operand')
    shape(value['allocation'], ALLOCATION)
    for v in value['allocation'].values(): number(v, True)
    if value['allocation']['fragment_base_quantity'] > value['allocation']['pos_base_quantity']:
        raise ValueError('fragment exceeds original quantity')
    shape(value['coverage'], COVERAGE)
    coverage = value['coverage']
    if (coverage['complete'] is not True or coverage['historical_retention_verified'] is not False
            or coverage['server_snapshot_atomicity_verified'] is not False):
        raise ValueError('source resultset completeness is not historical/atomic authority')
    integer(coverage['observed_settlements'], 0, MAX_PAYMENTS)
    if coverage['source_sha256'] != _coverage_source_digest(batch):
        raise ValueError('schema3 source/prefix commitment differs')
    shape(batch['actual_prefix'], PREFIX)
    prefix = batch['actual_prefix']
    integer(prefix['booking_count'], 0, MAX_FRAGMENTS); integer(prefix['event_count'], 0, MAX_PAYMENTS)
    integer(prefix['last_trade_id']); integer(prefix['last_event_id'])
    if ((prefix['booking_count'] == 0) != (prefix['last_trade_id'] == 0)
            or (prefix['event_count'] == 0) != (prefix['last_event_id'] == 0)):
        raise ValueError('actual prefix count/highwater differs')
    hash_text(prefix['bookings_sha256']); hash_text(prefix['events_sha256'])
    return deepcopy(value)


def bind_position_cash_batch_evidence(value, *, plan, batch_sha256, actual_bookings, actual_events):
    """Bind the complete actual supplied SQL inventory; never create prior rows."""
    evidence = validate_position_cash_batch_evidence(value)
    plan = validate_plan(plan)
    h, batch = plan['header'], evidence['batch']
    if batch['durable_ref'] != durable_ref(plan) or batch['batch_sha256'] != hash_text(batch_sha256):
        raise ValueError('actual durable plan/descriptor differs')
    for key in ('entry_identity_sha256', 'physical_revision', 'physical_set_sha256',
            'source_policy_sha256', 'funding_facts_sha256', 'activity_facts_sha256', 'source_windows', 'position_id'):
        if batch[key] != h[key]: raise ValueError('batch source/position binding differs')
    if batch['scope_sha256'] != digest(h['scope']): raise ValueError('batch scope differs')
    fragments = [f for f in plan['fragments'] if f['consumer_id'] == batch['consumer_id']]
    if len(fragments) != 1: raise ValueError('actual physical consumer absent/ambiguous')
    f = fragments[0]
    expected_binding = dict(bot_name='FUTREND', mode='LIVE', symbol=h['symbol'], entry_id=h['entry_id'],
        buy_time=h['buy_time'], sell_time=f['trade_operands']['sell_time'], is_futures=True,
        is_partial=f['kind'] == 'partial', exchange_order_id=f['order_id'])
    if evidence['binding'] != expected_binding: raise ValueError('original trade binding differs')
    if evidence['allocation'] != dict(fragment_base_quantity=f['closed_contracts'] * h['contract_size'],
            pos_base_quantity=h['original_contracts'] * h['contract_size']):
        raise ValueError('original fragment quantity differs')
    selected = [p for p in plan['payments'] if p['allocation_consumer_id'] == f['consumer_id']]
    with localcontext() as ctx:
        ctx.prec = 512
        total = sum((decimal_text(p['signed_cost_decimal']) for p in selected), Decimal(0))
    if (batch['assigned_payments_sha256'] != digest(selected)
            or total != decimal_text(batch['fragment_cost_decimal'])
            or batch['fragment_cost_decimal'] != f['funding_cost_decimal']):
        raise ValueError('exact full payment allocation differs')
    if evidence['coverage']['observed_settlements'] != plan['source_facts']['funding']['observed_settlements']:
        raise ValueError('complete original settlement inventory differs')
    # The source-bound reader supplies the full current retained inventory.
    # Historical prefixes are selected by real SQL IDs, never by invented rows.
    prefix_ref(actual_bookings, actual_events)
    prefix = batch['actual_prefix']
    previous_trades = [r for r in actual_bookings if r['id'] <= prefix['last_trade_id']]
    previous_events = [r for r in actual_events if r['committed_record_id'] <= prefix['last_event_id']]
    if prefix_ref(previous_trades, previous_events) != prefix:
        raise ValueError('real committed SQL prefix differs')
    target_index = next(i for i, item in enumerate(plan['fragments']) if item['consumer_id'] == f['consumer_id'])
    if ([row.get('exchange_order_id') for row in previous_trades]
            != [item['order_id'] for item in plan['fragments'][:target_index]]):
        raise ValueError('actual preceding fragment chain is incomplete/out of order')
    for trade, preceding in zip(previous_trades, plan['fragments'][:target_index]):
        if (trade.get('bot_name') != 'FUTREND' or trade.get('entry_id') != h['entry_id']
                or trade.get('symbol') != h['symbol'] or trade.get('is_sim') != 0
                or trade.get('exchange_order_id') == f['order_id']):
            raise ValueError('prefix includes foreign or target/future trade')
        operands = preceding['trade_operands']
        if canonical({key: trade.get(key) for key in operands}) != canonical(operands):
            raise ValueError('actual previous SQL trade differs from frozen original operands')
    assigned_ids = {p['event_id'] for p in selected}
    for event in previous_events:
        event = validate_event_record(event)
        if (event['scope_sha256'] != batch['scope_sha256'] or event['position_id'] != h['position_id']
                or event['entry_id'] != h['entry_id'] or event['event_id'] in assigned_ids):
            raise ValueError('actual payment was already consumed or belongs to another entry')
    return evidence


def prepare_position_cash_prefix_stream_data(*, actual_bookings, event_sequence, lookup):
    """Read the full actual current sequence once, with bounded retained DATA.

    Up to MAX_PAYMENTS initial events suffice for every original schema3
    historical prefix. All later events are still read, ordered and hashed.
    Callers qualify the genuine idle SQL lookup, roots/seals, subject, schema
    and final epochs. This result is DATA, never source/financial authority.
    """
    from hashlib import sha256
    from trading.allocation_replay_basis_v1 import iter_legacy_prefix_events_data
    shape(event_sequence, ('events_root', 'events_count', 'events_sha256', 'raw_v1_node_sha256'))
    for name in ('events_root', 'events_sha256', 'raw_v1_node_sha256'):
        hash_text(event_sequence[name])
    count = integer(event_sequence['events_count'])
    if type(actual_bookings) is not list or len(actual_bookings) > MAX_FRAGMENTS:
        raise ValueError('complete bounded actual SQL bookings required')
    previous_trade = 0
    for row in actual_bookings:
        if type(row) is not dict or integer(row.get('id'), 1) <= previous_trade:
            raise ValueError('actual SQL booking identity/order differs')
        previous_trade = row['id']
    actual_bookings = deepcopy(actual_bookings)
    sequence = deepcopy(event_sequence)
    initial_events = []
    observed = last_id = 0
    fingerprint = sha256(b'[')
    stream_prefix = dict(schema=2, bookings=actual_bookings,
        events_count=count, events_root=sequence['events_root'])
    for row in iter_legacy_prefix_events_data(stream_prefix, lookup):
        if observed >= count or type(row) is not dict:
            raise ValueError('actual event sequence exceeds its complete count')
        record_id = integer(row.get('committed_record_id'), 1)
        if record_id <= last_id:
            raise ValueError('actual complete event sequence identity/order differs')
        validate_event_record(row)
        # The original SQL prefix builder uses this exact per-record codec.
        encoded = canonical(row, 4096)
        if observed:
            fingerprint.update(b',')
        fingerprint.update(encoded)
        observed += 1
        last_id = record_id
        if len(initial_events) < MAX_PAYMENTS:
            initial_events.append(deepcopy(row))
    fingerprint.update(b']')
    if observed != count or fingerprint.hexdigest() != sequence['events_sha256']:
        raise ValueError('actual full event sequence count or canonical hash differs')
    return dict(schema=1, kind='actual_position_cash_prefix_stream_data_v1',
        bookings=actual_bookings, bookings_sha256=digest(actual_bookings),
        initial_events=initial_events, event_sequence=sequence,
        observed_event_count=observed, last_event_id=last_id)


def bind_position_cash_batch_evidence_stream_data(value, *, plan, batch_sha256, prefix_data):
    """Bind one legacy trade against a once-read complete current prefix DATA.

    No new SQL read or whole-history pass occurs per trade. The original binder
    receives exactly the real historical subrange; actual target-trade/receipt
    and SQL-root/current-epoch qualification remain the caller's duty.
    """
    evidence = validate_position_cash_batch_evidence(value)
    shape(prefix_data, ('schema', 'kind', 'bookings', 'bookings_sha256', 'initial_events',
        'event_sequence', 'observed_event_count', 'last_event_id'))
    if (type(prefix_data['schema']) is not int or prefix_data['schema'] != 1
            or prefix_data['kind'] != 'actual_position_cash_prefix_stream_data_v1'):
        raise ValueError('closed actual streamed prefix DATA required')
    sequence = prefix_data['event_sequence']
    shape(sequence, ('events_root', 'events_count', 'events_sha256', 'raw_v1_node_sha256'))
    for name in ('events_root', 'events_sha256', 'raw_v1_node_sha256'):
        hash_text(sequence[name])
    count = integer(sequence['events_count'])
    if (integer(prefix_data['observed_event_count']) != count
            or type(prefix_data['initial_events']) is not list
            or len(prefix_data['initial_events']) != min(count, MAX_PAYMENTS)
            or digest(prefix_data['bookings']) != prefix_data['bookings_sha256']):
        raise ValueError('complete current streamed prefix DATA differs')
    integer(prefix_data['last_event_id'])
    if (count == 0) != (prefix_data['last_event_id'] == 0):
        raise ValueError('actual current event count/highwater differs')
    previous = 0
    for row in prefix_data['initial_events']:
        if type(row) is not dict or integer(row.get('committed_record_id'), 1) <= previous:
            raise ValueError('actual initial event order differs')
        previous = row['committed_record_id']
    if previous > prefix_data['last_event_id'] or count <= MAX_PAYMENTS and previous != prefix_data['last_event_id']:
        raise ValueError('actual current event prefix/highwater differs')
    prefix = evidence['batch']['actual_prefix']
    if prefix['event_count'] > count or prefix['last_event_id'] > prefix_data['last_event_id']:
        raise ValueError('historical event prefix exceeds the actual current sequence')
    historical = [row for row in prefix_data['initial_events']
        if row['committed_record_id'] <= prefix['last_event_id']]
    if len(historical) != prefix['event_count']:
        raise ValueError('actual historical event prefix is incomplete')
    # This is the real historical subrange selected from the complete stream,
    # never a substituted empty current inventory. The original binder repeats
    # all plan, payment, prefix hash, scope, consumer and preceding-trade checks.
    bound = bind_position_cash_batch_evidence(evidence, plan=plan,
        batch_sha256=batch_sha256, actual_bookings=prefix_data['bookings'],
        actual_events=historical)
    return dict(schema=1, kind='streamed_position_cash_prefix_binding_data_v1',
        evidence=bound, actual_event_sequence=deepcopy(sequence),
        observed_event_count=count, last_event_id=prefix_data['last_event_id'],
        actual_bookings_sha256=prefix_data['bookings_sha256'])


def build_position_cash_batch_evidence(*, plan, batch_sha256, consumer_id,
        actual_bookings, actual_events):
    """Build only from the complete immutable plan and actual committed prefix.

    This builder does not invent a target trade ID, timestamp, previous trade,
    source availability, or ACK. It is called before that real INSERT only.
    """
    plan = validate_plan(plan)
    h = plan['header']
    matches = [f for f in plan['fragments'] if f['consumer_id'] == consumer_id]
    if len(matches) != 1: raise ValueError('physical consumer absent/ambiguous')
    f = matches[0]
    selected = [p for p in plan['payments'] if p['allocation_consumer_id'] == consumer_id]
    batch = dict(durable_ref=durable_ref(plan), batch_sha256=hash_text(batch_sha256),
        consumer_id=consumer_id, scope_sha256=digest(h['scope']), position_id=h['position_id'],
        entry_identity_sha256=h['entry_identity_sha256'], physical_revision=h['physical_revision'],
        physical_set_sha256=h['physical_set_sha256'], source_policy_sha256=h['source_policy_sha256'],
        funding_facts_sha256=h['funding_facts_sha256'], activity_facts_sha256=h['activity_facts_sha256'],
        source_windows=deepcopy(h['source_windows']), fragment_cost_decimal=f['funding_cost_decimal'],
        assigned_payments_sha256=digest(selected), actual_prefix=prefix_ref(actual_bookings, actual_events),
        source_authority_verified=False, account_truth_verified=False,
        original_first_ack_verified=False, exchange_lot_allocation_verified=False)
    evidence = dict(schema_version=3, status='observed_position_cash_batch',
        binding=dict(bot_name='FUTREND', mode='LIVE', symbol=h['symbol'], entry_id=h['entry_id'],
            buy_time=h['buy_time'], sell_time=f['trade_operands']['sell_time'], is_futures=True,
            is_partial=f['kind'] == 'partial', exchange_order_id=f['order_id']),
        cost_usdt=float(decimal_text(f['funding_cost_decimal'])),
        booked_cost_usdt=float(decimal_text(f['funding_cost_decimal'])),
        source='private_position_payments', model_basis=POLICY,
        coverage=dict(complete=True, observed_settlements=plan['source_facts']['funding']['observed_settlements'],
            source_sha256=_coverage_source_digest(batch), historical_retention_verified=False,
            server_snapshot_atomicity_verified=False),
        allocation=dict(fragment_base_quantity=f['closed_contracts'] * h['contract_size'],
            pos_base_quantity=h['original_contracts'] * h['contract_size']), batch=batch)
    return bind_position_cash_batch_evidence(evidence, plan=plan, batch_sha256=batch_sha256,
        actual_bookings=actual_bookings, actual_events=actual_events)
