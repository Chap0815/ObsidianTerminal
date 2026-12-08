"""Native filled activity for one original PID and its declared campaign orders.

The collector reads explicit endpoints; it never looks at normalized position
IDs/margins and never treats a caller's exclusivity flag as evidence. Unfilled
resting orders do not change past funding membership and are not queried.
"""
from __future__ import annotations

from decimal import Decimal
import json
import math
import time

from trading.position_funding import _allowed, _decimal, _decimal_text, _integer, _raw, _sha
from trading.original_position_identity import (
    MEXC_OBSERVATION_FIELD, normalize_entry_position_identity, normalize_mexc_entry_position_observation,
)

LEAF_ROLE = 'exchange.request_position_activity'
DEALS_PATH = 'order/list/order_deals/v3'
ORDER_PATH = 'order/get/{order_id}'
OPEN_PATH = 'position/open_positions'
HISTORY_PATH = 'position/list/history_positions'
ARRAY_CONTRACT = 'native_array_short_page_v1'
MEXC_TERMINAL_REDUCTIONS = 'mexc_terminal_close_orders_v1'
MEXC_TERMINAL_PARTIAL_FILL = 'mexc_terminal_partial_fill_v1'


class _Unavailable(Exception):
    pass


def _text(value):
    if type(value) is int and 0 < value < 2**63:
        return str(value)
    if (type(value) is not str or not 1 <= len(value) <= 256 or value.strip() != value
            or any(ord(c) < 33 or ord(c) > 126 for c in value)):
        raise ValueError('native activity identity must be lossless original text')
    return value


def _quantity(value, *, positive=False):
    number = _decimal(value)
    if number < 0 or positive and number <= 0:
        raise ValueError('native activity quantity is not positive/nonnegative')
    return number


def _same(a, b):
    return abs(a - b) <= max(abs(a), abs(b)) * Decimal('1e-9')


def validate_mexc_terminal_reductions(value):
    """Validate the local terminal order inventory before any private reads."""
    if type(value) is not list or not 1 <= len(value) <= 64:
        raise ValueError('invalid MEXC terminal reduction inventory')
    reductions, order_ids, client_ids = [], set(), set()
    for item in value:
        if type(item) is not dict or set(item) != {'order_id', 'client_order_id', 'filled_contracts'}:
            raise ValueError('invalid MEXC terminal reduction')
        oid, cid = _text(item['order_id']), _text(item['client_order_id'])
        filled = item['filled_contracts']
        if type(filled) not in (int, float) or not math.isfinite(filled):
            raise ValueError('invalid MEXC terminal fill size')
        _quantity(filled, positive=True)
        if oid in order_ids or cid in client_ids:
            raise ValueError('duplicate MEXC terminal order identity')
        order_ids.add(oid)
        client_ids.add(cid)
        reductions.append(dict(order_id=oid, client_order_id=cid, filled_contracts=filled))
    return reductions


def record_mexc_terminal_reduction(row, *, order_id, client_order_id, filled_contracts, cumulative_contracts):
    previous = row.get(MEXC_TERMINAL_REDUCTIONS)
    orders = [] if previous is None else validate_mexc_terminal_reductions(previous)
    observed = dict(order_id=order_id, client_order_id=client_order_id, filled_contracts=filled_contracts)
    if not orders or orders[-1] != observed:
        orders = validate_mexc_terminal_reductions([*orders, observed])
    total = sum((_quantity(item['filled_contracts']) for item in orders), Decimal(0))
    if not _same(total, _quantity(cumulative_contracts, positive=True)):
        raise ValueError('terminal reductions do not cover the durable close fills')
    return orders


def validate_mexc_terminal_partial_fill(row):
    fill = row.get(MEXC_TERMINAL_PARTIAL_FILL)
    if type(fill) is not dict or set(fill) != {'order_id', 'client_order_id', 'contracts', 'price', 'fee'}:
        raise ValueError('invalid MEXC terminal partial checkpoint')
    last = validate_mexc_terminal_reductions(row.get(MEXC_TERMINAL_REDUCTIONS))[-1]
    if (fill['order_id'] != last['order_id'] or fill['client_order_id'] != last['client_order_id']
            or fill['client_order_id'] != row.get('partial_exit_client_order_id')
            or not _same(_quantity(fill['contracts'], positive=True), _quantity(last['filled_contracts'], positive=True))
            or not _same(_quantity(fill['contracts'], positive=True),
                         _quantity(row.get('partial_exit_observed_filled'), positive=True))):
        raise ValueError('MEXC terminal partial checkpoint does not match its intent')
    _quantity(fill['price'], positive=True)
    _decimal(fill['fee'])
    return fill


class _Reads:
    def __init__(self, exchange, consume, error, leaf, *, pages, size, requests, byte_limit, seconds, contract):
        self.exchange, self.consume, self.error, self.leaf = exchange, consume, error, leaf
        self.max_pages, self.size, self.max_requests = pages, size, requests
        self.byte_limit, self.bytes = byte_limit, 0
        self.deadline, self.contract = time.monotonic() + seconds, contract
        self.requests = []
        self.row_reservations = {}
        self.latest_reservation = None
        self.latest_error_recorded = False

    def check(self):
        if time.monotonic() >= self.deadline:
            raise _Unavailable('native activity cooperative deadline reached')

    def failed(self):
        if self.latest_reservation is not None and not self.latest_error_recorded:
            self.latest_error_recorded = True
            try:
                self.error('position_activity_read', self.latest_reservation)
            except Exception:
                pass

    def row_source(self, row):
        source = self.row_reservations.get(id(row))
        if source is not None:
            self.latest_reservation = source
            self.latest_error_recorded = False

    def request(self, path, params):
        self.check()
        if len(self.requests) >= self.max_requests:
            raise _Unavailable('native activity request budget reached')
        self.latest_reservation = None
        self.latest_error_recorded = False
        try:
            reservation = self.consume('position_activity_read', return_reservation=True)
        except Exception as error:
            raise _Unavailable('native activity admission unavailable') from error
        if not _allowed(reservation):
            raise _Unavailable('native activity request denied')
        self.latest_reservation = reservation
        try:
            response = self.leaf(LEAF_ROLE, self.exchange.request,
                (path, ['contract', 'private'], 'GET', {**params, 'maxRetriesOnFailure': 0}),
                {'config': {'cost': 2}})
            raw = _raw(response, self.byte_limit - self.bytes)
            self.bytes += len(raw)
            response = json.loads(raw)
            if (type(response) is not dict or response.get('success') is not True
                    or _integer(response.get('code')) != 0 or 'data' not in response):
                raise ValueError('native activity response is not an explicit success')
            self.requests.append(dict(path=path, native_params=dict(params),
                adapter_controls={'maxRetriesOnFailure': 0}, response_sha256=_sha(raw)))
            data = response['data']
            rows = data if type(data) is list else data.get('resultList') if type(data) is dict else None
            if type(rows) is list:
                for row in rows:
                    self.row_reservations[id(row)] = reservation
            self.check()
            return response['data']
        except _Unavailable:
            raise
        except Exception as error:
            self.failed()
            raise _Unavailable('native activity read failed') from error

    def paged(self, path, params):
        rows, first, mode, header = [], None, None, None
        for page in range(1, self.max_pages + 1):
            data = self.request(path, {**params, 'page_num': page, 'page_size': self.size})
            # Keep exact response shape/order for the later page-one recheck.
            if page == 1:
                first = data
            if type(data) is dict:
                meta = {key: _integer(data.get(key)) for key in
                        ('currentPage', 'pageSize', 'totalCount', 'totalPage')}
                values = data.get('resultList')
                pages = (meta['totalCount'] + self.size - 1) // self.size
                if (meta['currentPage'] != page or meta['pageSize'] != self.size
                        or meta['totalCount'] > 10000
                        or meta['totalPage'] != pages and not (meta['totalCount'] == 0 and meta['totalPage'] == 1)
                        or type(values) is not list or len(values) != max(0, min(self.size,
                            meta['totalCount'] - (page - 1) * self.size))):
                    raise ValueError('native activity pagination metadata conflicts')
                selected = tuple(meta[key] for key in ('pageSize', 'totalCount', 'totalPage'))
                if mode not in (None, 'metadata') or header is not None and header != selected:
                    raise ValueError('native activity pagination shape/counts changed')
                mode, header = 'metadata', selected
                complete = page >= max(1, meta['totalPage'])
            elif type(data) is list and self.contract == ARRAY_CONTRACT:
                if mode not in (None, 'array') or len(data) > self.size:
                    raise ValueError('native activity array page conflicts')
                mode, values, complete = 'array', data, len(data) < self.size
            else:
                raise ValueError('native activity has no declared pagination contract')
            rows.extend(values)
            if len(rows) > 10000:
                raise _Unavailable('native activity row budget reached')
            if complete:
                break
        else:
            raise _Unavailable('native activity page budget reached before completion')
        again = self.request(path, {**params, 'page_num': 1, 'page_size': self.size})
        if _raw(again, self.byte_limit) != _raw(first, self.byte_limit):
            raise ValueError('native activity page-one recheck changed')
        return rows


def _order(data, oid, native_symbol):
    if (type(data) is not dict or _text(data.get('orderId')) != oid
            or data.get('symbol') != native_symbol):
        raise ValueError('native activity detail does not belong to its requested order')
    return dict(order_id=oid, position_id=str(_integer(data.get('positionId'), positive=True)),
        side=_integer(data.get('side'), positive=True), state=_integer(data.get('state'), positive=True),
        filled_contracts=_quantity(data.get('dealVol'), positive=True),
        requested_contracts=_quantity(data.get('vol'), positive=True),
        client_order_id=_text(data['externalOid']) if data.get('externalOid') not in (None, '') else None,
        native_row_sha256=_sha(_raw(data, 256 * 1024)))


def collect_position_activity(exchange, identity, *, until_ms, expected_remaining_contracts,
        own_close_orders, consume_call, record_error, invoke_leaf, max_pages=10,
        page_size=50, max_requests=128, max_bytes=8 * 1024 * 1024, max_seconds=30.,
        pagination_contract=ARRAY_CONTRACT):
    """Read native past fills/PID snapshots; return None on uncertain membership.

    ``own_close_orders`` is an explicit list of original order IDs and their
    original filled contracts, not an exclusivity assertion. ``until_ms`` is a
    separately witnessed ledger/fill coverage bound; no seconds-floor padding
    or current-time fallback is introduced here.
    """
    binding = normalize_entry_position_identity(identity)
    return _collect_position_activity(exchange, binding, until_ms=until_ms,
        expected_remaining_contracts=expected_remaining_contracts, own_close_orders=own_close_orders,
        consume_call=consume_call, record_error=record_error, invoke_leaf=invoke_leaf, max_pages=max_pages,
        page_size=page_size, max_requests=max_requests, max_bytes=max_bytes, max_seconds=max_seconds,
        pagination_contract=pagination_contract)


def collect_mexc_whole_close_activity(exchange, row, symbol, *, until_ms, close_order_id,
        close_client_order_id, closed_contracts, consume_call, record_error, invoke_leaf,
        max_pages=10, page_size=50, max_requests=128, max_bytes=8 * 1024 * 1024, max_seconds=30.,
        expected_remaining_contracts=0.):
    """Match the original entry, all terminal reductions and the native remainder."""
    try:
        if row.get('accounting_pending_partials'):
            return None
        observation = normalize_mexc_entry_position_observation(row.get(MEXC_OBSERVATION_FIELD), row=row, symbol=symbol)
        close_oid, close_cid = _text(close_order_id), _text(close_client_order_id)
        if (close_cid == observation['client_order_id'] or close_oid == observation['order_id']
                or not _same(_quantity(closed_contracts, positive=True) + _quantity(expected_remaining_contracts),
                             _quantity(row.get('amount'), positive=True))):
            return None
        reductions = row.get(MEXC_TERMINAL_REDUCTIONS)
        if reductions is None:
            reductions = [dict(order_id=close_oid, client_order_id=close_cid, filled_contracts=closed_contracts)]
        reductions = validate_mexc_terminal_reductions(reductions)
        if (reductions[-1]['order_id'], reductions[-1]['client_order_id']) != (close_oid, close_cid):
            return None
        close_client_ids = {item['order_id']: item['client_order_id'] for item in reductions}
        if observation['client_order_id'] in close_client_ids.values():
            return None
        own_close_orders = [dict(order_id=item['order_id'], filled_contracts=item['filled_contracts']) for item in reductions]
        binding = {**observation, 'entry_id': _text(row.get('entry_id')),
                   'identity_sha256': observation['observation_sha256'],
                   'submission_lower_ms': observation['execution_lower_ms'],
                   'fill_observed_upper_ms': observation['execution_upper_ms']}
        return _collect_position_activity(exchange, binding, until_ms=until_ms,
            expected_remaining_contracts=expected_remaining_contracts, own_close_orders=own_close_orders,
            close_client_ids=close_client_ids, consume_call=consume_call, record_error=record_error,
            invoke_leaf=invoke_leaf, max_pages=max_pages, page_size=page_size, max_requests=max_requests,
            max_bytes=max_bytes, max_seconds=max_seconds, pagination_contract=ARRAY_CONTRACT)
    except (TypeError, ValueError, OverflowError):
        return None


def _collect_position_activity(exchange, binding, *, until_ms, expected_remaining_contracts, own_close_orders,
        consume_call, record_error, invoke_leaf, max_pages, page_size, max_requests, max_bytes, max_seconds,
        pagination_contract, close_client_ids=None):
    end = _integer(until_ms, positive=True)
    if (type(expected_remaining_contracts) not in (int, float)
            or type(own_close_orders) not in (list, tuple) or len(own_close_orders) > 1000
            or type(max_pages) is not int or not 1 <= max_pages <= 50
            or type(page_size) is not int or not 1 <= page_size <= 100
            or type(max_requests) is not int or not 1 <= max_requests <= 512
            or type(max_bytes) is not int or not 1024 <= max_bytes <= 64 * 1024 * 1024
            or type(max_seconds) not in (int, float) or not math.isfinite(max_seconds)
            or not 0 < max_seconds <= 120
            or pagination_contract not in (ARRAY_CONTRACT, 'native_metadata_v1')
            or any(not callable(fn) for fn in (consume_call, record_error, invoke_leaf))):
        raise ValueError('invalid native activity source controls')
    remaining = _quantity(expected_remaining_contracts)
    own_entry = _quantity(binding['filled_contracts'], positive=True)
    closes = {}
    for item in own_close_orders:
        if type(item) is not dict or set(item) != {'order_id', 'filled_contracts'}:
            raise ValueError('native activity requires exact original close order quantities')
        oid, quantity = _text(item['order_id']), _quantity(item['filled_contracts'], positive=True)
        if oid == binding['order_id'] or oid in closes:
            raise ValueError('native activity close order identity repeats')
        closes[oid] = quantity
    if (binding['submission_lower_ms'] is None or binding['fill_observed_upper_ms'] is None
            or end < binding['fill_observed_upper_ms'] or remaining > own_entry
            or not _same(sum(closes.values(), Decimal(0)) + remaining, own_entry)):
        return None
    start, pid, native_symbol = binding['submission_lower_ms'], binding['position_id'], binding['native_symbol']
    position_side = binding['position_side']
    open_action, close_action, native_position_type = (1, 4, 1) if position_side == 'LONG' else (3, 2, 2)
    reads = _Reads(exchange, consume_call, record_error, invoke_leaf,
        pages=max_pages, size=page_size, requests=max_requests, byte_limit=max_bytes,
        seconds=max_seconds, contract=pagination_contract)
    try:
        if exchange.id != 'mexc':
            return None
        market = exchange.market(binding['symbol'])
        if (type(market) is not dict or market.get('id') != native_symbol
                or market.get('symbol') != binding['symbol'] or market.get('quote') != 'USDT'
                or market.get('settle') != 'USDT' or market.get('linear') is not True
                or market.get('inverse') is not False or market.get('swap') is not True
                or market.get('contract') is not True):
            return None
        raw_fills = reads.paged(DEALS_PATH, dict(symbol=native_symbol, start_time=start, end_time=end))
        fills, seen, by_order = [], set(), {}
        excluded = 0
        for item in raw_fills:
            reads.row_source(item)
            if type(item) is not dict or item.get('symbol') != native_symbol:
                raise ValueError('native activity fill symbol/shape conflicts')
            timestamp = _integer(item.get('timestamp'), positive=True)
            if not start <= timestamp <= end:
                if close_client_ids is not None:
                    order_id = _text(item.get('orderId'))
                    if order_id == binding['order_id'] or order_id in closes:
                        raise ValueError('owned order has a native fill outside the observed interval')
                excluded += 1
                continue
            fid, oid = str(_integer(item.get('id'), positive=True)), _text(item.get('orderId'))
            if fid in seen:
                raise ValueError('native activity fill identity repeats')
            seen.add(fid)
            side = _integer(item.get('side'), positive=True)
            if side not in (1, 2, 3, 4) or item.get('feeCurrency') != 'USDT':
                raise ValueError('native activity fill side/currency conflicts')
            row = dict(fill_id=fid, order_id=oid, side=side, timestamp_ms=timestamp,
                contracts=_decimal_text(_quantity(item.get('vol'), positive=True)),
                price=_decimal_text(_quantity(item.get('price'), positive=True)),
                fee_usdt=_decimal_text(_decimal(item.get('fee'))),
                native_row_sha256=_sha(_raw(item, 256 * 1024)))
            fills.append(row)
            by_order.setdefault(oid, []).append(row)
        # Count before dispatch; no half order inventory can become a verdict.
        if len(reads.requests) + len(by_order) + 1 > max_requests:
            return None
        orders, owned, foreign_count = [], [], 0
        totals = {}
        for oid in sorted(by_order):
            raw_order = reads.request(ORDER_PATH, {'order_id': oid})
            detail = _order(raw_order, oid, native_symbol)
            observed_fills = by_order[oid]
            if any(row['side'] != detail['side'] for row in observed_fills):
                raise ValueError('native activity order/fill side differs')
            if detail['position_id'] != pid:
                foreign_count += len(observed_fills)
                continue
            is_entry = oid == binding['order_id']
            expected = own_entry if is_entry else closes.get(oid)
            expected_cid = binding['client_order_id'] if is_entry else (close_client_ids or {}).get(oid)
            if close_client_ids is not None:
                created_at = _integer(raw_order.get('createTime'), positive=True)
                updated_at = _integer(raw_order.get('updateTime'), positive=True)
                if (not start <= created_at <= updated_at <= end
                        or is_entry and (created_at, updated_at) != (start, binding['fill_observed_upper_ms'])
                        or raw_order.get('positionType') is not None
                           and _integer(raw_order['positionType'], positive=True) != native_position_type
                        or any(not created_at <= row['timestamp_ms'] <= updated_at for row in observed_fills)):
                    raise ValueError('filled activity differs from native order side or execution interval')
            if (expected is None or detail['side'] != (open_action if is_entry else close_action)
                    or detail['state'] not in (3, 4)
                    or detail['filled_contracts'] > detail['requested_contracts']
                    or detail['state'] == 3 and not _same(detail['filled_contracts'], detail['requested_contracts'])
                    or not _same(detail['filled_contracts'], expected)
                    or not _same(sum((_quantity(r['contracts']) for r in observed_fills), Decimal(0)), expected)
                    or expected_cid is not None and detail['client_order_id'] != expected_cid):
                raise ValueError('native activity includes another open/close order or incomplete own fills')
            totals[oid] = expected
            orders.append({**detail, 'filled_contracts': _decimal_text(detail['filled_contracts']),
                           'requested_contracts': _decimal_text(detail['requested_contracts'])})
            owned.extend(observed_fills)
        if set(totals) != {binding['order_id'], *closes}:
            return None
        entry_fills = [row for row in owned if row['order_id'] == binding['order_id']]
        last_entry_fill = max(row['timestamp_ms'] for row in entry_fills)
        if (last_entry_fill > binding['fill_observed_upper_ms']
                or any(row['side'] == close_action and row['timestamp_ms'] < last_entry_fill for row in owned)):
            raise ValueError('native activity entry/reduction times contradict final original entry observation')
        if close_client_ids is not None:
            previous_fill = last_entry_fill
            for oid in close_client_ids:
                times = [row['timestamp_ms'] for row in by_order[oid]]
                if min(times) < previous_fill:
                    raise ValueError('MEXC reductions contradict the terminal order sequence')
                previous_fill = max(times)
        if remaining:
            positions = reads.request(OPEN_PATH, dict(symbol=native_symbol, positionId=pid))
            if type(positions) is not list or len(positions) > 1000:
                raise ValueError('native current position response is not a bounded array')
        else:
            positions = reads.paged(HISTORY_PATH, dict(symbol=native_symbol, position_type=native_position_type,
                start_time=start, end_time=end))
        matches = []
        for item in positions:
            reads.row_source(item)
            if type(item) is not dict:
                raise ValueError('native position row is not an object')
            if str(_integer(item.get('positionId'), positive=True)) == pid:
                matches.append(item)
        if len(matches) != 1:
            return None
        position = matches[0]
        reads.row_source(position)
        created = _integer(position.get('createTime'), positive=True)
        hold, closed = _quantity(position.get('holdVol')), _quantity(position.get('closeVol'))
        state = _integer(position.get('state'), positive=True)
        if (position.get('symbol') != native_symbol or _integer(position.get('positionType'), positive=True) != native_position_type
                or not start <= created <= binding['fill_observed_upper_ms']
                or created > min(row['timestamp_ms'] for row in entry_fills)
                or not _same(hold, remaining) or not _same(closed, own_entry - remaining)
                or state != (1 if remaining else 3) or position.get('positionDrop') is True):
            raise ValueError('native position lifetime or quantities contradict original campaign membership')
        last_close_fill = max((r['timestamp_ms'] for r in owned if r['side'] == close_action), default=None)
        if close_client_ids is not None:
            final_order_id = next(reversed(close_client_ids))
            if (not last_close_fill <= _integer(position.get('updateTime'), positive=True) <= end
                    or not any(r['order_id'] == final_order_id and r['timestamp_ms'] == last_close_fill for r in owned)):
                raise ValueError('terminal position update differs from the observed close window')
        snapshot = dict(position_id=pid, native_symbol=native_symbol, state=state, created_ms=created,
            hold_contracts=_decimal_text(hold), close_contracts=_decimal_text(closed),
            native_row_sha256=_sha(_raw(position, 256 * 1024)))
        if close_client_ids is not None:
            snapshot['funding_cost_usdt'] = _decimal_text(_decimal(position.get('holdFee')).copy_negate())
        result = dict(schema_version=1, kind='position_lifetime_activity_v1', status='complete',
            verdict='own_entry_and_known_reductions_only', identity_sha256=binding['identity_sha256'],
            entry_id=binding['entry_id'], position_id=pid, symbol=binding['symbol'], native_symbol=native_symbol,
            position_type=position_side, since_ms=start, until_ms=end, pagination_contract=pagination_contract,
            entry_order_id=binding['order_id'], entry_filled_contracts=float(own_entry),
            remaining_contracts=float(remaining), closed_contracts=float(own_entry - remaining),
            last_close_fill_ms=last_close_fill,
            position_created_ms=created,
            own_close_orders=[dict(order_id=oid, filled_contracts=_decimal_text(q)) for oid, q in sorted(closes.items())],
            fills=sorted(owned, key=lambda row: (row['timestamp_ms'], row['fill_id'])),
            orders=orders, position=snapshot, requests=reads.requests, response_bytes=reads.bytes,
            foreign_position_fill_count=foreign_count, excluded_outside_window_fill_count=excluded,
            position_lifetime_exclusive_verified=False, account_truth_verified=False,
            source_authority_verified=False, original_first_ack_verified=False,
            server_snapshot_atomicity_verified=False, promotion_eligible=False)
        reads.check()
        result['facts_sha256'] = _sha(_raw(result, max_bytes))
        return result
    except _Unavailable:
        return None
    except Exception:
        reads.failed()
        return None
