"""Resolve original PID cash at a measured observation boundary.

Unknown inputs stay unknown. The cumulative native-payment delta is a declared
booking policy and does not claim exchange allocation of cash to closing lots.
"""
from __future__ import annotations

from decimal import Decimal
import math
import time

MAX_REQUESTS = 128
MAX_BYTES = 8 * 1024 * 1024
MAX_SECONDS = 60
SETTLEMENT_BATCH_BOUND_MS = 15000
MIN_CLOSE_OBSERVATION_AGE_MS = 30000


class _BudgetStopped(Exception):
    pass


def _monotonic_ns():
    from trading.original_close_capture import invoke_native_close_leaf
    return invoke_native_close_leaf('clock.monotonic_ns', time.monotonic_ns, (), {})


def _clock_sample(clock):
    before = _monotonic_ns()
    interval = clock()
    after = _monotonic_ns()
    if (type(before) is not int or type(after) is not int or before < 0 or after < before
            or type(interval) not in (tuple, list) or len(interval) != 2
            or any(type(value) is not int for value in interval)
            or not 0 < interval[0] <= interval[1] < 2**63):
        raise _BudgetStopped('original exchange-time interval is unavailable')
    return interval[0], interval[1], before, after


def _same(a, b):
    return abs(a - b) <= max(abs(a), abs(b)) * Decimal('1e-9')


def _number(value, *, positive=False):
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError('original position cash quantity is not finite')
    result = Decimal(str(value))
    if result < 0 or positive and result <= 0:
        raise ValueError('original position cash quantity is negative/empty')
    return result


def is_position_cash_candidate(row, *, bot_name, symbol, contract_size):
    """Select only a complete measured original binding; legacy stays usable."""
    from trading.original_position_identity import normalize_entry_position_identity
    try:
        if (bot_name != 'FUTREND' or type(symbol) is not str or not symbol or '/' in symbol
                or type(row) is not dict or row.get('mode', 'LIVE') != 'LIVE'
                or row.get('position_type', 'LONG') != 'LONG'):
            return False
        identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=row.get('entry_id'), symbol=symbol + '/USDT:USDT', contract_size=contract_size)
        return identity['submission_lower_ms'] is not None and identity['fill_observed_upper_ms'] is not None
    except Exception:
        return False


def frozen_position_cash_fragment(row, *, bot_name, symbol, sell_time, closed_amount,
                                  contract_size, exchange_order_id, is_partial=False):
    """Reuse one complete original pending v2 fragment without new private I/O."""
    from trading.position_cash_evidence import validate_position_cash_evidence
    try:
        if (not is_position_cash_candidate(row, bot_name=bot_name, symbol=symbol, contract_size=contract_size)
                or row.get('accounting_pending') is not True
                or row.get('accounting_pending_funding_unverified') is True):
            return None
        value = validate_position_cash_evidence(row.get('accounting_pending_funding_evidence'))
        expected = dict(bot_name=bot_name, mode='LIVE', symbol=symbol, entry_id=row['entry_id'],
            buy_time=row['buy_time'], sell_time=sell_time, is_futures=True,
            is_partial=is_partial, exchange_order_id=exchange_order_id)
        identity = row['entry_position_identity_v1']
        if (value['binding'] != expected
                or value['position']['entry_identity_sha256'] != identity['identity_sha256']
                or value['position']['position_id'] != identity['position_id']
                or value['cost_usdt'] != row.get('accounting_pending_funding_paid')
                or not _same(_number(value['allocation']['fragment_base_quantity'], positive=True),
                    _number(closed_amount, positive=True) * _number(contract_size, positive=True))
                or not _same(_number(value['allocation']['pos_base_quantity'], positive=True),
                    _number(identity['filled_contracts'], positive=True) * _number(contract_size, positive=True))):
            return None
        return value['cost_usdt'], value
    except Exception:
        return None


def resolve_position_cash_fragment(exchange, *, bot_name, symbol, row, sell_time,
        closed_amount, contract_size, exchange_order_id, is_partial=False,
        read_bookings=None, clock_interval=None):
    """Return (native cumulative cash delta, v2 evidence), or None.

    The native LIVE close call site selects this helper. Neither retained row
    flags nor a caller's identity/exclusivity boolean supplies SQL or PID proof.
    Injectable read/clock functions support offline integration; native defaults
    remain observable through the original close graph.
    """
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.position_funding import collect_position_funding, _raw
    from trading.position_activity import collect_position_activity
    from trading.position_cash_evidence import build_position_cash_evidence, validate_position_bookings_read
    from trading.original_close_capture import invoke_native_close_leaf, observe_native_close_call
    from bot_utils.api_budget import try_consume_api_call, record_api_error

    try:
        if (not is_position_cash_candidate(row, bot_name=bot_name, symbol=symbol, contract_size=contract_size)
                or type(is_partial) is not bool
                or type(exchange_order_id) is not str or not exchange_order_id
                or exchange_order_id.strip() != exchange_order_id):
            return None
        identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=row.get('entry_id'), symbol=symbol + '/USDT:USDT',
            contract_size=contract_size)
        if identity['submission_lower_ms'] is None or identity['fill_observed_upper_ms'] is None:
            return None
        original = _number(identity['filled_contracts'], positive=True)
        close = _number(closed_amount, positive=True)
        size = _number(contract_size, positive=True)
        amount = _number(row.get('amount'), positive=True)
        if ('entry_contract_size' in row and not _same(_number(row['entry_contract_size'], positive=True), size)
                or exchange_order_id == identity['order_id']):
            return None
        if clock_interval is None:
            from core.clock import availability_time_interval_ms
            def clock_interval():
                return invoke_native_close_leaf('clock.availability_time_interval_ms',
                    availability_time_interval_ms, (), {})
        if not callable(clock_interval) or read_bookings is not None and not callable(read_bookings):
            return None
        first = _clock_sample(clock_interval)
        if first[1] < identity['fill_observed_upper_ms']:
            return None
        if read_bookings is None:
            from core.database import read_position_cash_bookings_db
            bookings_read = observe_native_close_call('service.read_position_cash_bookings',
                read_position_cash_bookings_db, (symbol, identity['entry_id'], identity), {})
        else:
            bookings_read = read_bookings(symbol, identity['entry_id'], identity)
        bookings_read = validate_position_bookings_read(bookings_read, symbol=symbol,
            entry_id=identity['entry_id'], identity_sha256=identity['identity_sha256'])
        bookings = bookings_read['bookings']
        if exchange_order_id in {item['order_id'] for item in bookings}:
            return None
        previous_quantity = sum((_number(item['closed_contracts'], positive=True) for item in bookings), Decimal(0))
        remaining = original - previous_quantity - close
        if (remaining < 0 or not _same(amount, original - previous_quantity)
                or not is_partial and remaining != 0):
            return None
        close_orders = [dict(order_id=item['order_id'], filled_contracts=item['closed_contracts']) for item in bookings]
        close_orders.append(dict(order_id=exchange_order_id, filled_contracts=float(close)))
        requests, response_bytes = 0, 0
        last_monotonic = first[3]

        def check():
            nonlocal last_monotonic
            now = _monotonic_ns()
            if (type(now) is not int or now < last_monotonic
                    or now - first[2] > MAX_SECONDS * 1_000_000_000):
                raise _BudgetStopped('position cash global monotonic budget reached')
            last_monotonic = now

        def consume(endpoint, **kwargs):
            nonlocal requests
            check()
            if requests >= MAX_REQUESTS:
                return False
            requests += 1
            return try_consume_api_call(endpoint, **kwargs)

        def leaf(role, target, args, kwargs):
            nonlocal response_bytes
            check()
            response = invoke_native_close_leaf(role, target, args, kwargs)
            encoded = _raw(response, MAX_BYTES - response_bytes)
            response_bytes += len(encoded)
            check()
            return response

        check()
        activity = collect_position_activity(exchange, identity, until_ms=first[1],
            expected_remaining_contracts=float(remaining), own_close_orders=close_orders,
            consume_call=consume, record_error=record_api_error, invoke_leaf=leaf,
            max_requests=MAX_REQUESTS, max_bytes=MAX_BYTES, max_seconds=MAX_SECONDS)
        check()
        if (activity is None or type(activity.get('last_close_fill_ms')) is not int
                or first[0] < activity['last_close_fill_ms'] + MIN_CLOSE_OBSERVATION_AGE_MS):
            return None
        funding_until = first[0] - SETTLEMENT_BATCH_BOUND_MS
        funding_since = max(1, identity['submission_lower_ms'] - SETTLEMENT_BATCH_BOUND_MS)
        if funding_until < funding_since:
            return None
        funding = collect_position_funding(exchange, identity['symbol'], position_id=identity['position_id'],
            position_type='LONG', since_ms=funding_since, until_ms=funding_until,
            consume_call=consume, record_error=record_api_error, invoke_leaf=leaf,
            max_bytes=MAX_BYTES, max_seconds=MAX_SECONDS)
        check()
        if funding is None:
            return None
        second = _clock_sample(clock_interval)
        check()
        elapsed_lower = (second[2] - first[3]) // 1_000_000
        elapsed_upper = (second[3] - first[2] + 999_999) // 1_000_000
        if (second[2] < first[3] or second[0] < first[0] or second[1] < first[1]
                or second[1] < first[0] + elapsed_lower
                or second[0] > first[1] + elapsed_upper):
            return None
        evidence = build_position_cash_evidence(symbol=symbol, entry_id=identity['entry_id'],
            buy_time=row.get('buy_time'), sell_time=sell_time, exchange_order_id=exchange_order_id,
            is_partial=is_partial, identity=identity, funding_facts=funding, activity_facts=activity,
            prior_bookings=bookings, bookings_read_sha256=bookings_read['facts_sha256'],
            fragment_base_quantity=float(close * size), original_base_quantity=float(original * size),
            observation_lower_ms=first[0], observation_upper_ms=second[1])
        check()
        return evidence['cost_usdt'], evidence
    except Exception:
        return None
