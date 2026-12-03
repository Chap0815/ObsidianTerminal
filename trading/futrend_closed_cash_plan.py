"""Closed-anchor late settlement DATA: no OPEN claim, carrier revision or ACK.

The SQL caller must load/validate the real anchor, closing plan, actual prefixes
and every retained payment's original source plan. These arguments are DATA;
passing a hash or a public dictionary never supplies that database authority.
"""
from copy import deepcopy
from decimal import localcontext
import re

from trading.futrend_cash_batch_plan import (POLICY, MAX_PLAN_BYTES, MAX_PAYMENTS,
    WINDOW_FIELDS, PAYMENT_FIELDS, canonical, digest, shape, integer, hash_text,
    token, decimal_text, validate_plan, validate_sources)

KIND = 'original_futrend_closed_cash_event_plan_v1'
HEADER_FIELDS = frozenset(('schema', 'kind', 'policy_id', 'scope', 'entry_id', 'symbol',
    'position_id', 'position_type', 'anchor_payload_sha256', 'closing_plan_sha256',
    'source_windows', 'source_policy_sha256', 'activity_facts_sha256', 'funding_facts_sha256',
    'initial_bookings_sha256', 'initial_events_sha256', 'payment_count',
    'collector_max_pages', 'collector_page_size', 'collector_max_bytes'))


def validate_closed_cash_plan(value, *, anchor, closing_plan, actual_bookings,
        actual_events, retained_payments):
    """Closed source grammar and sticky assignments; no SQL/source self-grant."""
    from trading.futrend_cash_event_schema import validate_event_record
    shape(value, ('header', 'source_facts', 'payments'))
    canonical(value, MAX_PLAN_BYTES)
    header = value['header']
    shape(header, HEADER_FIELDS); canonical(header, 16384)
    integer(header['schema'], 1, 2)
    if header['kind'] != KIND or header['policy_id'] != POLICY:
        raise ValueError('explicit original closed-anchor settlement plan required')
    shape(header['scope'], ('bot', 'mode', 'venue', 'account_scope'))
    if (header['scope']['bot'] != 'FUTREND' or header['scope']['mode'] != 'LIVE'
            or header['scope']['venue'] != 'mexc' or header['position_type'] != 'LONG'):
        raise ValueError('original closed private FUTREND scope required')
    hash_text(header['scope']['account_scope'])
    for key in ('anchor_payload_sha256', 'closing_plan_sha256', 'source_policy_sha256',
            'activity_facts_sha256', 'funding_facts_sha256', 'initial_bookings_sha256', 'initial_events_sha256'):
        hash_text(header[key])
    token(header['entry_id'], 64); token(header['symbol'], 24); token(header['position_id'], 20)
    if '/' in header['symbol'] or ':' in header['symbol'] or re.fullmatch('[1-9][0-9]{0,19}', header['position_id']) is None:
        raise ValueError('canonical original symbol and private PID required')
    closing_plan = validate_plan(closing_plan)
    original = closing_plan['header']
    if (digest(closing_plan) != header['closing_plan_sha256']
            or header['closing_plan_sha256'] != anchor['closing_plan_sha256']
            or header['anchor_payload_sha256'] != anchor['anchor_payload_sha256']
            or digest(header['scope']) != anchor['scope_sha256']
            or canonical(original['scope']) != canonical(header['scope'])
            or original['remaining_contracts'] != 0
            or any(header[key] != anchor[key] or header[key] != original[key]
                for key in ('entry_id', 'symbol', 'position_id', 'position_type'))):
        raise ValueError('late cash plan differs from its actual closed generation')
    for key, expected in (('collector_max_pages', 10), ('collector_page_size', 50),
            ('collector_max_bytes', MAX_PLAN_BYTES)):
        if type(header[key]) is not int or header[key] != expected:
            raise ValueError('closed source collector limits changed')
    windows = header['source_windows']
    shape(windows, WINDOW_FIELDS)
    for value_ms in windows.values():
        integer(value_ms, 1)
    for lower, upper in (('activity_since_ms', 'activity_until_ms'), ('funding_since_ms', 'funding_until_ms'),
            ('observation_lower_ms', 'observation_upper_ms')):
        if windows[lower] > windows[upper]:
            raise ValueError('reversed actual closed source window')
    if (windows['funding_until_ms'] > windows['observation_lower_ms'] - 15000
            or windows['activity_until_ms'] > windows['observation_upper_ms']
            or any(windows['observation_lower_ms'] < fragment['execution_interval_ms'][1] + 30000
                for fragment in closing_plan['fragments'])):
        raise ValueError('actual late source window is not mature')
    if (type(actual_bookings) is not list or type(actual_events) is not list
            or type(retained_payments) is not dict or len(actual_events) > MAX_PAYMENTS
            or len(actual_bookings) > 128
            or digest(actual_bookings) != header['initial_bookings_sha256']
            or digest(actual_bookings) != anchor['bookings_sha256']
            or digest(actual_events) != header['initial_events_sha256']):
        raise ValueError('late plan differs from complete actual financial prefixes')
    retained = {}
    for record in actual_events:
        record = validate_event_record(record)
        if record['event_id'] in retained:
            raise ValueError('duplicate actual original cash event')
        if any(record[key] != header[key] for key in ('entry_id', 'symbol', 'position_id', 'position_type')):
            raise ValueError('actual closed event belongs to another generation')
        if record['scope_sha256'] != digest(header['scope']):
            raise ValueError('actual closed event belongs to another account scope')
        retained[record['event_id']] = record
    if set(retained_payments) != set(retained):
        raise ValueError('every actual event needs its immutable original payment plan')
    payments = value['payments']
    if type(payments) is not list or integer(header['payment_count'], 0, MAX_PAYMENTS) != len(payments):
        raise ValueError('complete bounded closed payment inventory required')
    seen, previous = set(), None
    for payment in payments:
        shape(payment, PAYMENT_FIELDS); canonical(payment, 2048)
        event_id = token(payment['event_id'], 20)
        if re.fullmatch('[1-9][0-9]{0,19}', event_id) is None or event_id in seen:
            raise ValueError('duplicate/invalid native settlement ID')
        seen.add(event_id)
        when = integer(payment['settle_time_ms'], 1)
        if not windows['funding_since_ms'] <= when <= windows['funding_until_ms']:
            raise ValueError('settlement leaves actual closed query window')
        order = (when, int(event_id))
        if previous is not None and order <= previous:
            raise ValueError('closed payments must preserve original canonical order')
        previous = order
        hash_text(payment['native_payment_sha256']); decimal_text(payment['signed_cost_decimal'])
        from datetime import date
        if (type(payment['economic_day']) is not str
                or date.fromisoformat(payment['economic_day']).isoformat() != payment['economic_day']):
            raise ValueError('canonical original economic day required')
        if type(payment['committed_at_plan_start']) is not bool:
            raise ValueError('actual SQL membership flag required')
        old = retained.get(event_id)
        if old is None:
            if (payment['committed_at_plan_start'] or payment['disposition'] != 'settlement_adjustment'
                    or payment['allocation_consumer_id'] is not None):
                raise ValueError('new cash after close must be a genuine standalone settlement')
        else:
            source_payment = retained_payments[event_id]
            shape(source_payment, PAYMENT_FIELDS)
            expected = dict(source_payment, committed_at_plan_start=True)
            if canonical(payment) != canonical(expected) or any(payment[key] != old[key] for key in (
                    'event_id', 'settle_time_ms', 'signed_cost_decimal', 'native_payment_sha256',
                    'disposition', 'allocation_consumer_id')):
                raise ValueError('closed generation cannot reallocate/reprice/redate an old event')
    if not set(retained) <= seen:
        raise ValueError('new complete native inventory lost an actual committed event')
    # This is a DATA projection for the single original source validator, not
    # an invented active claim, cash revision, future SQL prefix or insertion.
    source_header = dict(original, schema=header['schema'], **{key: header[key] for key in ('source_windows', 'source_policy_sha256',
        'activity_facts_sha256', 'funding_facts_sha256')})
    with localcontext() as context:
        context.prec = 512
        validate_sources(value['source_facts'], source_header, closing_plan['fragments'], payments)
    return deepcopy(value)


def closed_cash_batch_descriptor(validated_plan):
    header = validated_plan['header']
    body = dict(schema=1, kind='original_futrend_closed_cash_event_batch_v1',
        scope=deepcopy(header['scope']), entry_id=header['entry_id'], position_id=header['position_id'],
        anchor_payload_sha256=header['anchor_payload_sha256'], plan_sha256=digest(validated_plan),
        closing_plan_sha256=header['closing_plan_sha256'], payment_count=header['payment_count'],
        source_windows=deepcopy(header['source_windows']), source_policy_sha256=header['source_policy_sha256'],
        activity_facts_sha256=header['activity_facts_sha256'], funding_facts_sha256=header['funding_facts_sha256'])
    body['durable_ref'] = dict(schema=2, kind='closed_anchor_settlement',
        plan_sha256=body['plan_sha256'], anchor_payload_sha256=body['anchor_payload_sha256'],
        closing_plan_sha256=body['closing_plan_sha256'], payment_count=body['payment_count'])
    body['batch_sha256'] = digest(body)
    return body
