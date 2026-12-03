"""Bounded native MEXC funding pages filtered by an original position identity.

This collector proves what PID filter it requested and what pages it consumed.
It does not establish that one strategy campaign exclusively owned that venue
position. No symbol/side lookup, account identity, estimated zero or current-rate
fallback can replace the explicit caller-supplied position ID.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import math
import re
import sys
import time
from types import ModuleType

PATH = 'position/funding_records'
API = ('contract', 'private')
METHOD = 'GET'
LEAF_ROLE = 'exchange.request_position_funding'
_DIGITS = re.compile(r'(?:0|[1-9][0-9]{0,19})\Z')
_DECIMAL = re.compile(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?\Z')
_FLAGS = dict(position_filter_request_verified=True, position_lifetime_exclusive_verified=False,
    account_truth_verified=False, source_authority_verified=False,
    original_first_ack_verified=False, server_snapshot_atomicity_verified=False,
    promotion_eligible=False)


def _integer(value, *, positive=False):
    if type(value) is int:
        number = value
    elif type(value) is str and _DIGITS.fullmatch(value):
        number = int(value)
    else:
        raise ValueError('native funding requires canonical integer fields')
    if not (0 < number < 2**63 if positive else 0 <= number < 2**63):
        raise ValueError('native funding integer is outside its declared range')
    return number


def _decimal(value):
    if type(value) not in (str, int, float):
        raise ValueError('native funding money is not a finite scalar')
    text = str(value)
    if len(text) > 128 or not _DECIMAL.fullmatch(text):
        raise ValueError('native funding money has another numeric format')
    try:
        number = Decimal(text)
    except InvalidOperation as error:
        raise ValueError('native funding money is invalid') from error
    if not number.is_finite() or abs(number.adjusted()) > 100:
        raise ValueError('native funding money exceeds its finite representation')
    return number


def _decimal_text(number):
    return format(number, 'f').rstrip('0').rstrip('.') if number and number.as_tuple().exponent < 0 else format(number, 'f') if number else '0'


def _raw(value, limit):
    """Bound object work and repeated string aliases before JSON allocation."""
    stack, nodes, characters = [(value, 0)], 0, 0
    while stack:
        item, depth = stack.pop()
        nodes += 1
        if nodes > 100_000 or depth > 24:
            raise ValueError('native funding response structure exceeds budget')
        if type(item) is dict:
            if len(item) > 128:
                raise ValueError('native funding object exceeds field budget')
            for key, child in item.items():
                if type(key) is not str:
                    raise ValueError('native funding response has a non-string field')
                characters += len(key)
                stack.append((child, depth + 1))
        elif type(item) is list:
            if len(item) > 1000:
                raise ValueError('native funding response list exceeds budget')
            stack.extend((child, depth + 1) for child in item)
        elif type(item) is str:
            characters += len(item)
        elif item is not None and type(item) not in (bool, int, float):
            raise ValueError('native funding response is not plain JSON')
        if characters > limit:
            raise ValueError('native funding response string budget exceeded')
    try:
        raw = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                         allow_nan=False).encode('utf-8')
    except (ValueError, TypeError, RecursionError, OverflowError) as error:
        raise ValueError('native funding response is not finite JSON') from error
    if len(raw) > limit:
        raise ValueError('native funding response byte budget exceeded')
    return raw


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _allowed(reservation):
    if type(reservation) is bool:
        # return_reservation=True requires the native DTO even when its row-ID
        # is unavailable. A bare True cannot carry original error attribution.
        return False
    # Avoid bootstrapping a runtime package from this otherwise pure collector.
    # Only the already loaded defining reservation class is an accepted DTO.
    module = sys.modules.get('bot_utils.api_budget')
    cls = module.__dict__.get('ApiCallReservation') if type(module) is ModuleType else None
    return cls is not None and type(reservation) is cls and reservation.allowed is True


def _allocation_operands(row):
    """Optional exact native scalars; absent/invalid are never zero/exposure.

    positionValue/rate are documented. Charged-quantity spelling and units are
    not documented by this endpoint: any such original scalar is retained as
    unqualified DATA, never used as a quantity constraint by this producer.
    The exact native row SHA binds this projection in the original collector.
    """
    result = {}
    for key in ('positionValue', 'rate', 'chargedQty', 'chargedQuantity', 'chargedVol'):
        if key not in row:
            continue
        try:
            amount = _decimal(row[key])
            if key != 'rate' and amount < 0:
                raise ValueError('negative native size/value')
            result[key] = dict(status='parsed_native_scalar', exact_decimal=_decimal_text(amount))
        except (ValueError, TypeError, OverflowError):
            result[key] = dict(status='invalid_native_scalar', exact_decimal=None)
    return result


def _page(response, *, current, page_size, native_symbol, position_type, position_id,
          since_ms, until_ms, remaining_bytes, retain_allocation_operands=False,
          total_limit=5000):
    raw = _raw(response, remaining_bytes)
    # Freeze response aliases before deriving any completeness or source facts.
    response = json.loads(raw)
    if (type(response) is not dict or response.get('success') is not True
            or _integer(response.get('code')) != 0 or type(response.get('data')) is not dict):
        raise ValueError('native funding response is not an explicit success')
    data = response['data']
    fields = ('currentPage', 'pageSize', 'totalCount', 'totalPage')
    meta = {name: _integer(data.get(name)) for name in fields}
    rows = data.get('resultList')
    if (meta['currentPage'] != current or meta['pageSize'] != page_size
            or type(rows) is not list or len(rows) > page_size
            or total_limit is not None and meta['totalCount'] > total_limit):
        raise ValueError('native funding pagination fields contradict the request')
    total_pages = (meta['totalCount'] + page_size - 1) // page_size
    if (meta['totalPage'] != total_pages and not (meta['totalCount'] == 0 and meta['totalPage'] == 1)
            or len(rows) != max(0, min(page_size, meta['totalCount'] - (current - 1) * page_size))):
        raise ValueError('native funding page is incomplete or has conflicting totals')
    payments = []
    for row in rows:
        if type(row) is not dict:
            raise ValueError('native funding payment is not an object')
        identity = str(_integer(row.get('id'), positive=True))
        timestamp = _integer(row.get('settleTime'), positive=True)
        side = _integer(row.get('positionType'), positive=True)
        if (row.get('symbol') != native_symbol or side != position_type
                or not since_ms <= timestamp <= until_ms):
            raise ValueError('native funding row contradicts the PID-filtered query scope')
        if 'positionId' in row and str(_integer(row['positionId'], positive=True)) != position_id:
            raise ValueError('native funding response declares another position identity')
        paid = _decimal(row.get('funding'))
        payments.append(dict(event_id=identity, native_symbol=native_symbol,
            position_type=side, settle_time_ms=timestamp,
            amount_usdt=_decimal_text(paid), cost_usdt=_decimal_text(paid.copy_negate()),
            native_row_sha256=_sha(_raw(row, remaining_bytes))))
        if retain_allocation_operands:
            payments[-1]['native_allocation_operands'] = _allocation_operands(row)
    return meta, payments, _sha(raw), len(raw)


def read_position_funding_stream_page(exchange, symbol_full, *, position_id,
        position_type, since_ms, until_ms, page_num, page_size,
        consume_call, record_error, invoke_leaf, max_bytes=8 * 1024 * 1024):
    """One actual bounded page for the durable Source20 native sequence.

    Completion belongs to the actual SQL page sequence, NativeID index and
    final page-one reread. This function never constructs a complete inventory
    or treats exhaustion of the current worker turn as an empty native set.
    """
    pid = str(_integer(position_id, positive=True))
    start = _integer(since_ms, positive=True)
    end = _integer(until_ms, positive=True)
    number = _integer(page_num, positive=True)
    if (type(position_type) is not str or position_type not in ('LONG', 'SHORT')
            or start > end or type(symbol_full) is not str or len(symbol_full) > 128
            or type(page_size) is not int or not 1 <= page_size <= 100
            or type(max_bytes) is not int or not 1024 <= max_bytes <= 8 * 1024 * 1024):
        raise ValueError('bounded original native stream page controls required')
    if exchange.id != 'mexc':
        raise ValueError('original MEXC stream client required')
    market = exchange.market(symbol_full)
    if (type(market) is not dict or market.get('symbol') != symbol_full
            or market.get('swap') is not True or market.get('contract') is not True
            or market.get('quote') != 'USDT' or market.get('settle') != 'USDT'
            or market.get('linear') is not True or market.get('inverse') is not False
            or type(market.get('id')) is not str or not 1 <= len(market['id']) <= 128):
        raise ValueError('original warmed native swap market required')
    native_symbol = market['id']
    side = 1 if position_type == 'LONG' else 2
    native_params = dict(symbol=native_symbol, position_id=pid, position_type=side,
        start_time=start, end_time=end, page_num=number, page_size=page_size)
    reservation = consume_call('fetch_funding_history', return_reservation=True)
    if not _allowed(reservation):
        raise ValueError('native stream page has no actual budget reservation')
    request = exchange.request
    try:
        response = invoke_leaf(LEAF_ROLE, request,
            (PATH, list(API), METHOD, dict(native_params, maxRetriesOnFailure=0)),
            {'config': {'cost': 2}})
        meta, rows, response_sha, count = _page(response, current=number,
            page_size=page_size, native_symbol=native_symbol, position_type=side,
            position_id=pid, since_ms=start, until_ms=end, remaining_bytes=max_bytes,
            retain_allocation_operands=True, total_limit=None)
    except Exception:
        try:
            record_error('fetch_funding_history', reservation)
        except Exception:
            pass
        raise ValueError('actual native stream page unavailable') from None
    return dict(schema=3,kind='original_position_funding_stream_page_v3',
        native_params=native_params,adapter_controls={'maxRetriesOnFailure':0},
        response_sha256=response_sha,metadata=meta,rows=rows,response_bytes=count,
        complete_inventory=False,**_FLAGS)


def collect_position_funding(exchange, symbol_full, *, position_id, position_type,
        since_ms, until_ms, consume_call, record_error, invoke_leaf,
        max_pages=10, page_size=50, max_seconds=30., max_bytes=8 * 1024 * 1024,
        retain_allocation_operands=False):
    """Return complete PID-filtered source facts, or None on unavailable evidence.

    Invalid explicit controls raise before any request. Each SDK request gets
    one reservation and per-call retry=0, including the final page-one recheck.
    Ordinary transport/schema failures mark that reservation exactly once.
    Limits are returned-data and cooperative time bounds, not process RAM or a
    guarantee of an atomic exchange snapshot across pages.
    """
    if type(retain_allocation_operands) is not bool:
        raise ValueError('explicit source DTO version control required')
    pid = str(_integer(position_id, positive=True))
    start, end = _integer(since_ms, positive=True), _integer(until_ms, positive=True)
    if (type(position_type) is not str or position_type not in ('LONG', 'SHORT')
            or start > end or type(symbol_full) is not str or len(symbol_full) > 128
            or type(max_pages) is not int or not 1 <= max_pages <= 50
            or type(page_size) is not int or not 1 <= page_size <= 100
            or type(max_seconds) not in (int, float) or not math.isfinite(max_seconds)
            or not 0 < max_seconds <= 120 or type(max_bytes) is not int
            or not 1024 <= max_bytes <= 64 * 1024 * 1024
            or any(not callable(fn) for fn in (consume_call, record_error, invoke_leaf))):
        raise ValueError('invalid native funding source controls')
    side = 1 if position_type == 'LONG' else 2
    try:
        if exchange.id != 'mexc':
            return None
        market = exchange.market(symbol_full)
        if (type(market) is not dict or market.get('symbol') != symbol_full
                or market.get('swap') is not True or market.get('contract') is not True
                or market.get('quote') != 'USDT' or market.get('settle') != 'USDT'
                or market.get('linear') is not True or market.get('inverse') is not False
                or type(market.get('id')) is not str or not 1 <= len(market['id']) <= 128):
            return None
        native_symbol, request = market['id'], exchange.request
        if not callable(request):
            return None
    except Exception:
        return None
    deadline, used_bytes = time.monotonic() + max_seconds, 0
    pages, payments, seen = [], [], {}

    def page_error(reservation):
        try:
            record_error('fetch_funding_history', reservation)
        except Exception:
            pass

    def read_page(number):
        nonlocal used_bytes
        if time.monotonic() >= deadline:
            return None
        try:
            reservation = consume_call('fetch_funding_history', return_reservation=True)
        except Exception:
            return None
        if not _allowed(reservation):
            return None
        native_params = dict(symbol=native_symbol, position_id=pid, position_type=side,
            start_time=start, end_time=end, page_num=number, page_size=page_size)
        adapter_params = {**native_params, 'maxRetriesOnFailure': 0}
        try:
            response = invoke_leaf(LEAF_ROLE, request,
                (PATH, list(API), METHOD, adapter_params), {'config': {'cost': 2}})
            meta, rows, response_sha, count = _page(response, current=number, page_size=page_size,
                native_symbol=native_symbol, position_type=side, position_id=pid,
                since_ms=start, until_ms=end, remaining_bytes=max_bytes - used_bytes,
                retain_allocation_operands=retain_allocation_operands)
            used_bytes += count
            if time.monotonic() >= deadline:
                return None
            return (dict(native_params=native_params, adapter_controls={'maxRetriesOnFailure': 0},
                         response_sha256=response_sha, metadata=meta), rows, reservation)
        except Exception:
            page_error(reservation)
            return None

    first = read_page(1)
    if first is None:
        return None
    total = first[0]['metadata']['totalCount']
    count_pages = max(1, first[0]['metadata']['totalPage'])
    if count_pages > max_pages:
        return None
    for number in range(1, count_pages + 1):
        result = first if number == 1 else read_page(number)
        if result is None:
            return None
        page, rows, reservation = result
        if any(page['metadata'][name] != first[0]['metadata'][name]
               for name in ('pageSize', 'totalCount', 'totalPage')):
            page_error(reservation)
            return None
        pages.append(page)
        for row in rows:
            old = seen.get(row['event_id'])
            if old is not None:
                # Repeated pages/IDs cannot stand in for missing declared rows.
                page_error(reservation)
                return None
            seen[row['event_id']] = row
            payments.append(row)
    if len(payments) != total:
        return None
    repeated = read_page(1)
    if repeated is None:
        return None
    if repeated[:2] != first[:2]:
        page_error(repeated[2])
        return None
    payments.sort(key=lambda row: (row['settle_time_ms'], int(row['event_id'])))
    with localcontext() as context:
        # At most 10000 finite inputs, each bounded to 128 characters and an
        # adjusted exponent within +/-100; retain cancellation residuals too.
        context.prec = 512
        total_cost = sum((_decimal(row['cost_usdt']) for row in payments), Decimal(0))
    numeric_cost = float(total_cost)
    if not math.isfinite(numeric_cost):
        return None
    version = 2 if retain_allocation_operands else 1
    facts = dict(schema_version=version, kind='position_filtered_private_funding_v' + str(version), status='complete',
        venue='mexc', market_type='swap', symbol=symbol_full, native_symbol=native_symbol,
        position_id=pid, position_type=position_type, since_ms=start, until_ms=end,
        query_window='inclusive_native_query_window_v1', filter_basis='native_request_position_id_filter_v1',
        path=PATH, api=list(API), method=METHOD, pages=pages, first_page_recheck=repeated[0],
        first_page_rechecked=True, payments=payments, total_cost_usdt=numeric_cost,
        total_cost_usdt_decimal=_decimal_text(total_cost),
        observed_settlements=len({row['settle_time_ms'] for row in payments}),
        has_matching_events=bool(payments), requests_consumed=len(pages) + 1,
        response_bytes=used_bytes, **_FLAGS)
    if time.monotonic() >= deadline:
        return None
    try:
        facts['facts_sha256'] = _sha(_raw(facts, max_bytes))
    except ValueError:
        return None
    return facts
