"""Explicit native PID cash booking, separate from v1 account and model costs.

This records a cumulative position-payment delta at the observed read boundary.
It is not the exchange's allocation of payments to individual closing lots, a
historical-retention guarantee, or authenticated whole-account performance.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import math
import re

SCHEMA = 2
# Single schema3 implementation; old schema2 validator/equations stay separate.
from trading.position_cash_batch_evidence import (
    validate_position_cash_batch_evidence,
    bind_position_cash_batch_evidence,
    build_position_cash_batch_evidence,
)
STATUS = 'observed_position_cash_allocation'
SOURCE = 'private_position_payments'
BASIS = 'position_cumulative_cash_delta_at_observation_v2'
MEXC_DELTA_BASIS = 'mexc_position_cumulative_cash_delta_at_observation_v2'
COST_POLICY = 'private_position_payments_v2'
MAX_BYTES = 8192
MAX_BOOKINGS = 16
SETTLEMENT_BATCH_BOUND_MS = 15000
MIN_CLOSE_OBSERVATION_AGE_MS = 30000
_SHA = re.compile(r'[0-9a-f]{64}\Z')
_DECIMAL = re.compile(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?\Z')
_ROOT = {'schema_version', 'status', 'binding', 'cost_usdt', 'booked_cost_usdt',
         'source', 'model_basis', 'coverage', 'allocation', 'position'}
_BINDING = {'bot_name', 'mode', 'symbol', 'entry_id', 'buy_time', 'sell_time',
            'is_futures', 'is_partial', 'exchange_order_id'}
_COVERAGE = {'complete', 'observed_settlements', 'source_sha256', 'basis',
             'historical_retention_verified', 'server_snapshot_atomicity_verified'}
_ALLOCATION = {'fragment_base_quantity', 'pos_base_quantity', 'previously_booked_cost_usdt'}
_POSITION = {'position_id', 'entry_identity_sha256', 'entry_order_id', 'close_order_id',
    'contract_size', 'original_contracts', 'closed_contracts', 'remaining_contracts',
    'funding_facts_sha256', 'activity_facts_sha256', 'bookings_read_sha256',
    'funding_since_ms', 'funding_until_ms', 'activity_since_ms', 'activity_until_ms',
    'last_close_fill_ms', 'observation_lower_ms', 'observation_upper_ms',
    'cumulative_cost_decimal', 'previous_cost_decimal', 'fragment_cost_decimal',
    'prior_bookings', 'source_authority_verified', 'account_truth_verified',
    'original_first_ack_verified', 'exchange_lot_allocation_verified'}
_BOOKING = {'trade_id', 'order_id', 'closed_contracts', 'cost_usdt_decimal', 'evidence_sha256'}
_BOOKINGS_READ = {'schema_version', 'kind', 'bot_name', 'mode', 'symbol', 'entry_id',
                 'identity_sha256', 'bookings', 'database_generation_verified', 'facts_sha256'}


def _shape(value, fields, label):
    if type(value) is not dict or set(value) != fields:
        raise ValueError('invalid position cash ' + label)


def _token(value, maximum=128):
    if (type(value) is not str or not 1 <= len(value) <= maximum or value != value.strip()
            or any(ord(ch) < 33 or ord(ch) > 126 for ch in value)):
        raise ValueError('invalid position cash identity')
    return value


def _integer(value, *, positive=False):
    if type(value) is not int or not (0 < value < 2**63 if positive else 0 <= value < 2**63):
        raise ValueError('invalid position cash integer')
    return value


def _number(value, *, positive=False):
    if type(value) not in (int, float):
        raise ValueError('invalid position cash native number')
    try:
        number = float(value)
    except OverflowError as error:
        raise ValueError('position cash number overflow') from error
    if not math.isfinite(number) or positive and number <= 0:
        raise ValueError('invalid position cash finite number')
    return number


def _decimal(value):
    if type(value) is not str or len(value) > 256 or not _DECIMAL.fullmatch(value):
        raise ValueError('invalid position cash decimal')
    try:
        result = Decimal(value)
    except InvalidOperation as error:
        raise ValueError('invalid position cash decimal') from error
    if not result.is_finite() or abs(result.adjusted()) > 100:
        raise ValueError('position cash decimal representation exceeded')
    return result


def _text(value):
    if value == 0:
        return '0'
    text = format(value, 'f')
    return text.rstrip('0').rstrip('.') if '.' in text else text


def _stamp(value):
    if type(value) is not str or len(value) != 19:
        raise ValueError('position cash requires canonical native journal time')
    result = datetime.strptime(value, '%Y-%m-%d %H:%M:%S')
    if result.strftime('%Y-%m-%d %H:%M:%S') != value:
        raise ValueError('position cash requires canonical native journal time')
    return result


def _hash(value):
    if type(value) is not str or not _SHA.fullmatch(value):
        raise ValueError('invalid position cash facts digest')
    return value


def _canonical(value):
    # The exact public schema has only bounded fields and a <=16 item ledger.
    # Check scalar occurrences before JSON encoding, including repeated aliases.
    stack, nodes, characters = [(value, 0)], 0, 0
    while stack:
        item, depth = stack.pop()
        nodes += 1
        if nodes > 4096 or depth > 12:
            raise ValueError('position cash object budget exceeded')
        if type(item) is dict:
            if any(type(key) is not str for key in item):
                raise ValueError('position cash JSON keys must be strings')
            characters += sum(len(key) for key in item)
            stack.extend((child, depth + 1) for child in item.values())
        elif type(item) is list:
            stack.extend((child, depth + 1) for child in item)
        elif type(item) is str:
            characters += len(item)
        elif item is not None and type(item) not in (bool, int, float):
            raise ValueError('position cash requires plain JSON')
        if characters > MAX_BYTES:
            raise ValueError('position cash string budget exceeded')
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                     allow_nan=False).encode('utf8')
    if len(raw) > MAX_BYTES:
        raise ValueError('position cash byte budget exceeded')
    return raw


def _bookings(values):
    if type(values) is not list or len(values) > MAX_BOOKINGS:
        raise ValueError('position cash prior bookings budget exceeded')
    seen_ids, seen_orders, result = set(), set(), []
    for item in values:
        _shape(item, _BOOKING, 'prior booking')
        trade = _integer(item['trade_id'], positive=True)
        order = _token(item['order_id'])
        if trade in seen_ids or order in seen_orders:
            raise ValueError('position cash prior booking identity repeats')
        seen_ids.add(trade)
        seen_orders.add(order)
        _number(item['closed_contracts'], positive=True)
        _decimal(item['cost_usdt_decimal'])
        _hash(item['evidence_sha256'])
        result.append(dict(item))
    return result


def build_position_bookings_read(*, symbol, entry_id, identity_sha256, bookings, bot_name='FUTREND'):
    body = dict(schema_version=1, kind='native_position_cash_bookings_read_v1',
        bot_name=bot_name, mode='LIVE', symbol=symbol, entry_id=entry_id,
        identity_sha256=identity_sha256, bookings=_bookings(bookings),
        database_generation_verified=False)
    body['facts_sha256'] = hashlib.sha256(_canonical(body)).hexdigest()
    return validate_position_bookings_read(body, symbol=symbol, entry_id=entry_id,
                                          identity_sha256=identity_sha256, bot_name=bot_name)


def validate_position_bookings_read(value, *, symbol, entry_id, identity_sha256, bot_name='FUTREND'):
    _shape(value, _BOOKINGS_READ, 'native bookings read')
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['kind'] != 'native_position_cash_bookings_read_v1'
            or bot_name not in ('FUTREND', 'FUTURES', 'CROSS') or value['bot_name'] != bot_name or value['mode'] != 'LIVE'
            or value['symbol'] != symbol or value['entry_id'] != entry_id
            or value['identity_sha256'] != identity_sha256
            or value['database_generation_verified'] is not False):
        raise ValueError('position cash read differs from its native entry scope')
    _token(symbol, 64)
    _token(entry_id, 64)
    _hash(identity_sha256)
    _bookings(value['bookings'])
    body = {key: item for key, item in value.items() if key != 'facts_sha256'}
    if hashlib.sha256(_canonical(body)).hexdigest() != value['facts_sha256']:
        raise ValueError('position cash bookings read facts changed')
    return json.loads(_canonical(value))


def validate_position_cash_evidence(value):
    _canonical(value)
    _shape(value, _ROOT, 'evidence')
    if (type(value['schema_version']) is not int or value['schema_version'] != SCHEMA
            or value['status'] != STATUS or value['source'] != SOURCE):
        raise ValueError('unsupported position cash evidence policy')
    binding = value['binding']
    _shape(binding, _BINDING, 'trade binding')
    if ((binding['bot_name'], value['model_basis']) not in (
            ('FUTREND', BASIS), ('FUTURES', MEXC_DELTA_BASIS), ('CROSS', MEXC_DELTA_BASIS))
            or binding['mode'] != 'LIVE'
            or binding['is_futures'] is not True or type(binding['is_partial']) is not bool):
        raise ValueError('position cash requires an explicit native FUTREND LIVE fragment')
    _token(binding['symbol'], 64)
    _token(binding['entry_id'], 64)
    _token(binding['exchange_order_id'])
    if _stamp(binding['sell_time']) < _stamp(binding['buy_time']):
        raise ValueError('position cash close precedes its original entry')
    coverage, allocation, position = value['coverage'], value['allocation'], value['position']
    _shape(coverage, _COVERAGE, 'coverage')
    if (coverage['complete'] is not True
            or coverage['basis'] != 'fresh_forward_pid_api_resultset_v1'
            or coverage['historical_retention_verified'] is not False
            or coverage['server_snapshot_atomicity_verified'] is not False):
        raise ValueError('position cash coverage cannot confer historical or atomic authority')
    _integer(coverage['observed_settlements'])
    _hash(coverage['source_sha256'])
    _shape(allocation, _ALLOCATION, 'allocation')
    fragment = _number(allocation['fragment_base_quantity'], positive=True)
    original = _number(allocation['pos_base_quantity'], positive=True)
    previous = _number(allocation['previously_booked_cost_usdt'])
    if fragment > original:
        raise ValueError('position cash fragment exceeds its filled entry')
    _shape(position, _POSITION, 'position binding')
    size = _number(position['contract_size'], positive=True)
    original_contracts = _number(position['original_contracts'], positive=True)
    closed_contracts = _number(position['closed_contracts'], positive=True)
    remaining_contracts = _number(position['remaining_contracts'])
    if remaining_contracts < 0 or not math.isclose(original_contracts * size, original, rel_tol=1e-9, abs_tol=0.):
        raise ValueError('position cash quantity has another contract unit or entry basis')
    from trading.position_funding import _integer as native_integer
    if str(native_integer(position['position_id'], positive=True)) != position['position_id']:
        raise ValueError('position cash PID is not canonical')
    for name in ('entry_identity_sha256', 'funding_facts_sha256', 'activity_facts_sha256', 'bookings_read_sha256'):
        _hash(position[name])
    _token(position['entry_order_id'])
    if position['close_order_id'] != binding['exchange_order_id']:
        raise ValueError('position cash is bound to another closing order')
    for name in ('funding_since_ms', 'funding_until_ms', 'activity_since_ms', 'activity_until_ms',
                 'last_close_fill_ms', 'observation_lower_ms', 'observation_upper_ms'):
        _integer(position[name], positive=True)
    if (position['funding_since_ms'] > position['funding_until_ms']
            or position['activity_since_ms'] > position['last_close_fill_ms']
            or position['last_close_fill_ms'] > position['activity_until_ms']
            or position['observation_lower_ms'] > position['observation_upper_ms']
            or position['activity_until_ms'] > position['observation_upper_ms']
            or position['funding_until_ms'] + SETTLEMENT_BATCH_BOUND_MS > position['observation_lower_ms']
            or position['last_close_fill_ms'] + MIN_CLOSE_OBSERVATION_AGE_MS > position['observation_lower_ms']):
        raise ValueError('position cash observation does not close its declared settlement window')
    for name in ('source_authority_verified', 'account_truth_verified', 'original_first_ack_verified',
                 'exchange_lot_allocation_verified'):
        if position[name] is not False:
            raise ValueError('position cash metadata cannot confer authority or a lot-cost proof')
    bookings = _bookings(position['prior_bookings'])
    if position['close_order_id'] in {item['order_id'] for item in bookings}:
        raise ValueError('position cash current order was already booked')
    with localcontext() as context:
        context.prec = 512
        prior = sum((_decimal(item['cost_usdt_decimal']) for item in bookings), Decimal(0))
        total = _decimal(position['cumulative_cost_decimal'])
        delta = total - prior
    previous_quantity = math.fsum(item['closed_contracts'] for item in bookings)
    if (not math.isclose(previous_quantity + fragment / size, closed_contracts, rel_tol=1e-9, abs_tol=0.)
            or not math.isclose(closed_contracts + remaining_contracts, original_contracts, rel_tol=1e-9, abs_tol=0.)
            or not binding['is_partial'] and remaining_contracts != 0.):
        raise ValueError('position cash fragment and prior quantities do not close the native ledger')
    if (prior != _decimal(position['previous_cost_decimal'])
            or delta != _decimal(position['fragment_cost_decimal'])
            or float(prior) != previous
            or float(delta) != _number(value['cost_usdt'])
            or _number(value['cost_usdt']) != _number(value['booked_cost_usdt'])):
        raise ValueError('position cash cumulative total or unique prior bookings conflict')
    expected = {
        'entry_identity_sha256': position['entry_identity_sha256'],
        'funding_facts_sha256': position['funding_facts_sha256'],
        'activity_facts_sha256': position['activity_facts_sha256'],
        'bookings_read_sha256': position['bookings_read_sha256'],
        'funding_since_ms': position['funding_since_ms'], 'funding_until_ms': position['funding_until_ms'],
        'observation_lower_ms': position['observation_lower_ms'],
        'observation_upper_ms': position['observation_upper_ms'],
    }
    digest = hashlib.sha256(json.dumps(expected, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    if digest != coverage['source_sha256']:
        raise ValueError('position cash source components differ from their bound digest')
    return json.loads(_canonical(value))


def build_position_cash_evidence(*, symbol, entry_id, buy_time, sell_time, exchange_order_id,
        is_partial, identity, funding_facts, activity_facts, prior_bookings, bookings_read_sha256,
        fragment_base_quantity, original_base_quantity, observation_lower_ms, observation_upper_ms,
        bot_name='FUTREND'):
    from trading.original_position_identity import normalize_entry_position_identity, normalize_mexc_position_cash_identity
    from trading.position_funding import _raw
    if bot_name == 'FUTREND':
        identity = normalize_entry_position_identity(identity)
        activity_identity_hash = identity['identity_sha256']
    else:
        scoped = normalize_mexc_position_cash_identity(identity, entry_id=entry_id, symbol=symbol + '/USDT:USDT')
        if scoped['bot_name'] != bot_name:
            raise ValueError('position cash identity has a different bot')
        identity = {**scoped['observation'], **scoped}
        activity_identity_hash = identity['observation_sha256']
    if identity['entry_id'] != entry_id or identity['symbol'] != symbol + '/USDT:USDT':
        raise ValueError('position cash identity differs from its original trade')
    for facts, kind in ((funding_facts, 'position_filtered_private_funding_v1'),
                        (activity_facts, 'position_lifetime_activity_v1')):
        if type(facts) is not dict or facts.get('kind') != kind or facts.get('status') != 'complete':
            raise ValueError('position cash requires complete native source facts')
        body = {key: item for key, item in facts.items() if key != 'facts_sha256'}
        if hashlib.sha256(_raw(body, 8 * 1024 * 1024)).hexdigest() != facts.get('facts_sha256'):
            raise ValueError('position cash source facts changed')
        if facts.get('position_id') != identity['position_id'] or facts.get('symbol') != identity['symbol']:
            raise ValueError('position cash source facts belong to another position')
        if bot_name != 'FUTREND' and facts.get('position_type') != identity['position_side']:
            raise ValueError('MEXC position cash source facts have a different position side')
    if (activity_facts.get('identity_sha256') != activity_identity_hash
            or activity_facts.get('verdict') != 'own_entry_and_known_reductions_only'
            or activity_facts.get('entry_order_id') != identity['order_id']
            or not math.isclose(_number(activity_facts['entry_filled_contracts']),
                                identity['filled_contracts'], rel_tol=1e-9, abs_tol=0.)):
        raise ValueError('position cash activity does not close the original entry identity')
    bookings = _bookings(prior_bookings)
    with localcontext() as context:
        context.prec = 512
        prior = sum((_decimal(item['cost_usdt_decimal']) for item in bookings), Decimal(0))
        total = _decimal(funding_facts['total_cost_usdt_decimal'])
        delta = total - prior
    position = dict(position_id=identity['position_id'], entry_identity_sha256=identity['identity_sha256'],
        entry_order_id=identity['order_id'], close_order_id=exchange_order_id,
        contract_size=identity['contract_size'], original_contracts=identity['filled_contracts'],
        closed_contracts=activity_facts['closed_contracts'],
        remaining_contracts=activity_facts['remaining_contracts'],
        funding_facts_sha256=funding_facts['facts_sha256'], activity_facts_sha256=activity_facts['facts_sha256'],
        bookings_read_sha256=bookings_read_sha256, funding_since_ms=funding_facts['since_ms'],
        funding_until_ms=funding_facts['until_ms'], activity_since_ms=activity_facts['since_ms'],
        activity_until_ms=activity_facts['until_ms'], last_close_fill_ms=activity_facts['last_close_fill_ms'],
        observation_lower_ms=observation_lower_ms, observation_upper_ms=observation_upper_ms,
        cumulative_cost_decimal=_text(total), previous_cost_decimal=_text(prior),
        fragment_cost_decimal=_text(delta), prior_bookings=bookings,
        source_authority_verified=False, account_truth_verified=False,
        original_first_ack_verified=False, exchange_lot_allocation_verified=False)
    components = {name: position[name] for name in ('entry_identity_sha256', 'funding_facts_sha256',
        'activity_facts_sha256', 'bookings_read_sha256', 'funding_since_ms', 'funding_until_ms',
        'observation_lower_ms', 'observation_upper_ms')}
    source_sha = hashlib.sha256(json.dumps(components, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    return validate_position_cash_evidence(dict(schema_version=SCHEMA, status=STATUS,
        binding=dict(bot_name=bot_name, mode='LIVE', symbol=symbol, entry_id=entry_id,
            buy_time=buy_time, sell_time=sell_time, is_futures=True, is_partial=is_partial,
            exchange_order_id=exchange_order_id), cost_usdt=float(delta), booked_cost_usdt=float(delta),
        source=SOURCE, model_basis=BASIS if bot_name == 'FUTREND' else MEXC_DELTA_BASIS,
        coverage=dict(complete=True, observed_settlements=funding_facts['observed_settlements'],
            source_sha256=source_sha, basis='fresh_forward_pid_api_resultset_v1',
            historical_retention_verified=False, server_snapshot_atomicity_verified=False),
        allocation=dict(fragment_base_quantity=fragment_base_quantity,
            pos_base_quantity=original_base_quantity, previously_booked_cost_usdt=float(prior)),
        position=position))
