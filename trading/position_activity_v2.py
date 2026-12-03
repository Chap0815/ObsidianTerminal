"""FUTREND LONG/PID activity with exact order-detail DealTime joins.

V3 timestamps remain discovery update times. This bounded DATA collector never
infers execution time, a previous fill, a fee, or account/source authority.
"""
from decimal import Decimal, localcontext
import math

from trading.original_position_identity import normalize_entry_position_identity
from trading.position_activity import (
    _Reads, _Unavailable, _order, _quantity, _same, _text,
    LEAF_ROLE, DEALS_PATH, ORDER_PATH, OPEN_PATH, HISTORY_PATH, ARRAY_CONTRACT,
)
from trading.position_funding import _decimal, _decimal_text, _integer, _raw, _sha

DETAILS_PATH = 'order/deal_details/{order_id}'
KIND = 'position_lifetime_activity_v2'
TIME_BASIS = 'mexc_order_deal_time_v1'
MAX_REQUESTS = 128
MAX_BYTES = 8 * 1024 * 1024
MAX_SECONDS = 30.
MAX_ROWS = 500
FALSE_FLAGS = frozenset(('position_lifetime_exclusive_verified', 'account_truth_verified',
    'source_authority_verified', 'original_first_ack_verified',
    'server_snapshot_atomicity_verified', 'promotion_eligible'))
DISCOVERY_FIELDS = frozenset(('fill_id', 'order_id', 'side', 'updated_time_ms',
    'contracts', 'price', 'fee_usdt', 'fee_currency', 'native_row_sha256'))
DETAIL_FILL_FIELDS = frozenset(('fill_id', 'order_id', 'side', 'timestamp_ms',
    'contracts', 'price', 'fee_usdt', 'fee_currency', 'native_row_sha256'))
JOINED_FILL_FIELDS = DETAIL_FILL_FIELDS | frozenset(('updated_time_ms',
    'discovery_row_sha256', 'order_row_sha256', 'order_position_id'))
ORDER_FIELDS = frozenset(('order_id', 'position_id', 'side', 'state',
    'filled_contracts', 'requested_contracts', 'client_order_id', 'native_row_sha256'))
DETAIL_FIELDS = frozenset(('order_id', 'order_before_request_index',
    'first_request_index', 'recheck_request_index', 'order_after_request_index',
    'first_inventory_sha256', 'recheck_inventory_sha256', 'order_after_sha256', 'fills'))
POSITION_FIELDS = frozenset(('position_id', 'native_symbol', 'state', 'created_ms',
    'hold_contracts', 'close_contracts', 'position_drop', 'native_row_sha256'))
ACTIVITY_FIELDS = frozenset(('schema_version', 'kind', 'status', 'verdict', 'time_basis',
    'identity_sha256', 'entry_id', 'position_id', 'symbol', 'native_symbol', 'position_type',
    'since_ms', 'until_ms', 'discovery_until_ms', 'pagination_contract', 'entry_order_id',
    'entry_filled_contracts', 'remaining_contracts', 'closed_contracts', 'last_close_fill_ms',
    'position_created_ms', 'own_close_orders', 'fills', 'discovery_fills', 'orders', 'foreign_orders',
    'order_deal_details', 'position', 'requests', 'response_bytes',
    'foreign_position_fill_count', 'excluded_outside_window_fill_count', 'facts_sha256')) | FALSE_FLAGS


def _id(value):
    result = str(_integer(value, positive=True))
    if type(value) is str and value != result:
        raise ValueError('native TradeID/OrderID text must remain exact canonical integer text')
    return result


def _shape(value, fields):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('closed activity-v2 DATA shape differs')


def _hash(value):
    if type(value) is not str or len(value) != 64 or any(c not in '0123456789abcdef' for c in value):
        raise ValueError('activity-v2 native digest is invalid')


def _native_fill(item, native_symbol, *, discovery):
    if type(item) is not dict or item.get('symbol') != native_symbol or item.get('feeCurrency') != 'USDT':
        raise ValueError('native deal symbol/fee currency differs')
    side = _integer(item.get('side'), positive=True)
    if side not in (1, 2, 3, 4):
        raise ValueError('native deal side is unavailable')
    time_key = 'updated_time_ms' if discovery else 'timestamp_ms'
    return dict(fill_id=_id(item.get('id')), order_id=_id(item.get('orderId')), side=side,
        **{time_key: _integer(item.get('timestamp'), positive=True)},
        contracts=_decimal_text(_quantity(item.get('vol'), positive=True)),
        price=_decimal_text(_quantity(item.get('price'), positive=True)),
        fee_usdt=_decimal_text(_decimal(item.get('fee'))), fee_currency='USDT',
        native_row_sha256=_sha(_raw(item, 256 * 1024)))


def _detail_inventory(data, oid, native_symbol):
    if type(data) is not list or not 1 <= len(data) <= MAX_ROWS:
        raise ValueError('order deal details are missing, truncated, or over budget')
    rows, seen = [], set()
    for item in data:
        row = _native_fill(item, native_symbol, discovery=False)
        if row['order_id'] != oid or row['fill_id'] in seen:
            raise ValueError('order detail TradeID/OrderID conflicts')
        seen.add(row['fill_id'])
        rows.append(row)
    return sorted(rows, key=lambda row: row['fill_id'])


def _order_projection(value):
    return {key: value[key] for key in ORDER_FIELDS if key != 'native_row_sha256'}


def collect_position_activity_v2(exchange, identity, *, until_ms, discovery_until_ms,
        expected_remaining_contracts, own_close_orders, consume_call, record_error, invoke_leaf,
        max_pages=10, page_size=50, max_requests=128, max_bytes=8 * 1024 * 1024,
        max_seconds=30., pagination_contract=ARRAY_CONTRACT):
    """Return complete joined DATA or None; bounds and every real RPC stay charged.

    ``until_ms`` is the economic DealTime cutoff. ``discovery_until_ms`` is
    separately witnessed query coverage, never a V3-execution-time assertion.
    Each owned order needs order/get + details + details recheck + order/get.
    """
    with localcontext() as arithmetic:
        arithmetic.prec = 512
        binding = normalize_entry_position_identity(identity)
        end = _integer(until_ms, positive=True)
        discovery_end = _integer(discovery_until_ms, positive=True)
        if (type(expected_remaining_contracts) not in (int, float)
                or not math.isfinite(expected_remaining_contracts)
                or type(own_close_orders) not in (list, tuple) or len(own_close_orders) > 128
                or type(max_pages) is not int or not 1 <= max_pages <= 10
                or type(page_size) is not int or not 1 <= page_size <= 50
                or type(max_requests) is not int or not 1 <= max_requests <= MAX_REQUESTS
                or type(max_bytes) is not int or not 1024 <= max_bytes <= MAX_BYTES
                or type(max_seconds) not in (int, float) or not math.isfinite(max_seconds)
                or not 0 < max_seconds <= MAX_SECONDS
                or pagination_contract not in (ARRAY_CONTRACT, 'native_metadata_v1')
                or any(not callable(fn) for fn in (consume_call, record_error, invoke_leaf))):
            raise ValueError('activity-v2 controls exceed the original bounded contract')
        remaining = _quantity(expected_remaining_contracts)
        own_entry = _quantity(binding['filled_contracts'], positive=True)
        entry_order = _id(binding['order_id'])
        closes = {}
        for item in own_close_orders:
            _shape(item, ('order_id', 'filled_contracts', 'client_order_id'))
            oid = _id(item['order_id'])
            if oid == entry_order or oid in closes:
                raise ValueError('original close OrderID repeats')
            closes[oid] = (_quantity(item['filled_contracts'], positive=True), _text(item['client_order_id']))
        if (binding['position_side'] != 'LONG' or binding['submission_lower_ms'] is None
                or binding['fill_observed_upper_ms'] is None or end < binding['fill_observed_upper_ms']
                or discovery_end < end or remaining > own_entry
                or not _same(sum((item[0] for item in closes.values()), Decimal(0)) + remaining, own_entry)):
            return None
        start, pid, native_symbol = binding['submission_lower_ms'], binding['position_id'], binding['native_symbol']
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
            raw_discovery = reads.paged(DEALS_PATH,
                dict(symbol=native_symbol, start_time=start, end_time=discovery_end))
            if len(raw_discovery) > MAX_ROWS:
                return None
            discovery, seen, by_order = [], set(), {}
            for item in raw_discovery:
                reads.row_source(item)
                row = _native_fill(item, native_symbol, discovery=True)
                if row['fill_id'] in seen:
                    raise ValueError('V3 discovery TradeID repeats')
                seen.add(row['fill_id'])
                discovery.append(row)
                by_order.setdefault(row['order_id'], []).append(row)
            # Conservative preflight includes even foreign candidate orders. The
            # shared adapter gate still charges every actual read independently.
            position_reads = 1 if remaining else max_pages + 1
            if len(reads.requests) + 4 * len(by_order) + position_reads > max_requests:
                return None
            orders, owned, details, totals, foreign_orders = [], [], [], {}, []
            foreign_count = 0
            for oid in sorted(by_order):
                order_index = len(reads.requests)
                detail = _order(reads.request(ORDER_PATH, {'order_id': oid}), oid, native_symbol)
                listed = by_order[oid]
                if any(row['side'] != detail['side'] for row in listed):
                    raise ValueError('V3 discovery/order side differs')
                if detail['position_id'] != pid:
                    foreign_count += len(listed)
                    foreign_orders.append({**detail, 'filled_contracts': _decimal_text(detail['filled_contracts']),
                                           'requested_contracts': _decimal_text(detail['requested_contracts'])})
                    continue
                expected = (own_entry, binding['client_order_id']) if oid == entry_order else closes.get(oid)
                if (expected is None or detail['side'] != (1 if oid == entry_order else 4)
                        or detail['state'] not in (3, 4) or detail['client_order_id'] != expected[1]
                        or detail['filled_contracts'] > detail['requested_contracts']
                        or detail['state'] == 3 and not _same(detail['filled_contracts'], detail['requested_contracts'])
                        or not _same(detail['filled_contracts'], expected[0])):
                    raise ValueError('owned order terminal/CID/PID/quantity proof differs')
                first_index = len(reads.requests)
                first = _detail_inventory(reads.request(DETAILS_PATH, {'order_id': oid}), oid, native_symbol)
                recheck_index = len(reads.requests)
                again = _detail_inventory(reads.request(DETAILS_PATH, {'order_id': oid}), oid, native_symbol)
                if _raw(first, max_bytes) != _raw(again, max_bytes):
                    raise ValueError('native order deal inventory changed during its bounded read')
                order_after_index = len(reads.requests)
                after = _order(reads.request(ORDER_PATH, {'order_id': oid}), oid, native_symbol)
                if _order_projection(after) != _order_projection(detail):
                    raise ValueError('native order binding changed across detail reads')
                indexed = {row['fill_id']: row for row in listed}
                if set(indexed) != {row['fill_id'] for row in first}:
                    raise ValueError('V3 discovery and actual per-order TradeID sets differ')
                joined = []
                for row in first:
                    source = indexed[row['fill_id']]
                    if (any(row[key] != source[key] for key in
                            ('order_id', 'side', 'contracts', 'price', 'fee_usdt', 'fee_currency'))
                            or not start <= row['timestamp_ms'] <= end):
                        raise ValueError('actual native deal joins or economic cutoff differ')
                    joined.append(dict(row, updated_time_ms=source['updated_time_ms'],
                        discovery_row_sha256=source['native_row_sha256'],
                        order_row_sha256=detail['native_row_sha256'], order_position_id=detail['position_id']))
                quantity = sum((_quantity(row['contracts'], positive=True) for row in joined), Decimal(0))
                if not _same(quantity, expected[0]):
                    raise ValueError('actual per-order details do not cover the terminal filled quantity')
                inventory_sha = _sha(_raw(first, max_bytes))
                details.append(dict(order_id=oid, order_before_request_index=order_index,
                    first_request_index=first_index, recheck_request_index=recheck_index,
                    order_after_request_index=order_after_index, first_inventory_sha256=inventory_sha,
                    recheck_inventory_sha256=inventory_sha, order_after_sha256=after['native_row_sha256'], fills=first))
                orders.append({**detail, 'filled_contracts': _decimal_text(detail['filled_contracts']),
                               'requested_contracts': _decimal_text(detail['requested_contracts'])})
                totals[oid] = expected[0]
                owned.extend(joined)
            if set(totals) != {entry_order, *closes}:
                return None
            entry_fills = [row for row in owned if row['order_id'] == entry_order]
            last_entry = max(row['timestamp_ms'] for row in entry_fills)
            if (last_entry > binding['fill_observed_upper_ms']
                    or any(row['side'] == 4 and row['timestamp_ms'] < last_entry for row in owned)):
                return None
            if remaining:
                positions = reads.request(OPEN_PATH, dict(symbol=native_symbol, positionId=pid))
                if type(positions) is not list or len(positions) > 1000:
                    return None
            else:
                positions = reads.paged(HISTORY_PATH,
                    dict(symbol=native_symbol, position_type=1, start_time=start, end_time=discovery_end))
            matches = [row for row in positions if type(row) is dict and _id(row.get('positionId')) == pid]
            if len(matches) != 1 or any(type(row) is not dict for row in positions):
                return None
            position = matches[0]
            reads.row_source(position)
            created = _integer(position.get('createTime'), positive=True)
            hold, closed = _quantity(position.get('holdVol')), _quantity(position.get('closeVol'))
            state = _integer(position.get('state'), positive=True)
            if (position.get('symbol') != native_symbol or _integer(position.get('positionType'), positive=True) != 1
                    or not start <= created <= binding['fill_observed_upper_ms']
                    or created > min(row['timestamp_ms'] for row in entry_fills)
                    or (hold == 0) != (remaining == 0)
                    or not _same(hold, remaining) or not _same(closed, own_entry - remaining)
                    or state != (1 if remaining else 3) or position.get('positionDrop') is not False):
                return None
            native_entry = sum((_quantity(row['contracts'], positive=True) for row in entry_fills), Decimal(0))
            native_closed = sum((_quantity(row['contracts'], positive=True) for row in owned if row['side'] == 4), Decimal(0))
            if native_closed != closed or native_entry != native_closed + hold:
                return None
            snapshot = dict(position_id=pid, native_symbol=native_symbol, state=state, created_ms=created,
                hold_contracts=_decimal_text(hold), close_contracts=_decimal_text(closed), position_drop=False,
                native_row_sha256=_sha(_raw(position, 256 * 1024)))
            result = dict(schema_version=2, kind=KIND, status='complete', time_basis=TIME_BASIS,
                verdict='own_entry_and_known_reductions_only', identity_sha256=binding['identity_sha256'],
                entry_id=binding['entry_id'], position_id=pid, symbol=binding['symbol'], native_symbol=native_symbol,
                position_type='LONG', since_ms=start, until_ms=end, discovery_until_ms=discovery_end,
                pagination_contract=pagination_contract, entry_order_id=entry_order,
                entry_filled_contracts=_lossless_float(native_entry), remaining_contracts=_lossless_float(hold),
                closed_contracts=_lossless_float(native_closed),
                last_close_fill_ms=max((row['timestamp_ms'] for row in owned if row['side'] == 4), default=None),
                position_created_ms=created,
                own_close_orders=[dict(order_id=oid, filled_contracts=_decimal_text(q), client_order_id=cid)
                    for oid, (q, cid) in sorted(closes.items())],
                fills=sorted(owned, key=lambda row: (row['timestamp_ms'], row['fill_id'])),
                discovery_fills=sorted(discovery, key=lambda row: row['fill_id']),
                orders=orders, foreign_orders=foreign_orders, order_deal_details=details, position=snapshot,
                requests=reads.requests, response_bytes=reads.bytes, foreign_position_fill_count=foreign_count,
                excluded_outside_window_fill_count=0, **{key: False for key in FALSE_FLAGS})
            reads.check()
            result['facts_sha256'] = _sha(_raw(result, max_bytes))
            return validate_position_activity_v2(result, identity=binding)
        except _Unavailable:
            return None
        except Exception:
            reads.failed()
            return None


def validate_position_activity_v2(value, *, identity=None):
    """Check closed joined DATA without minting native/source/receipt authority."""
    with localcontext() as arithmetic:
        arithmetic.prec = 512
        _shape(value, ACTIVITY_FIELDS)
        if (type(value['schema_version']) is not int or value['schema_version'] != 2
                or value['kind'] != KIND or value['status'] != 'complete' or value['time_basis'] != TIME_BASIS
                or value['verdict'] != 'own_entry_and_known_reductions_only' or value['position_type'] != 'LONG'
                or any(value[key] is not False for key in FALSE_FLAGS)
                or value['pagination_contract'] not in (ARRAY_CONTRACT, 'native_metadata_v1')):
            raise ValueError('activity-v2 schema/time/source qualification differs')
        _hash(value['facts_sha256'])
        if _sha(_raw({key: child for key, child in value.items() if key != 'facts_sha256'}, MAX_BYTES)) != value['facts_sha256']:
            raise ValueError('activity-v2 complete facts digest differs')
        start, end = _integer(value['since_ms'], positive=True), _integer(value['until_ms'], positive=True)
        if _integer(value['discovery_until_ms'], positive=True) < end or start > end:
            raise ValueError('activity-v2 economic/discovery bounds differ')
        if identity is not None:
            binding = normalize_entry_position_identity(identity)
            if (any(value[key] != binding[source] for key, source in (
                    ('entry_id', 'entry_id'), ('position_id', 'position_id'), ('symbol', 'symbol'),
                    ('native_symbol', 'native_symbol'), ('identity_sha256', 'identity_sha256'),
                    ('entry_order_id', 'order_id')))
                    or start != binding['submission_lower_ms'] or end < binding['fill_observed_upper_ms']):
                raise ValueError('activity-v2 original entry identity differs')
        for key, maximum in (('fills', MAX_ROWS), ('discovery_fills', MAX_ROWS), ('orders', 129), ('foreign_orders', MAX_ROWS),
                             ('own_close_orders', 128), ('order_deal_details', 129), ('requests', MAX_REQUESTS)):
            if type(value[key]) is not list or len(value[key]) > maximum:
                raise ValueError('activity-v2 normalized inventory exceeds original limits')
        if type(value['response_bytes']) is not int or not 0 <= value['response_bytes'] <= MAX_BYTES:
            raise ValueError('activity-v2 native byte budget differs')
        if (type(value['excluded_outside_window_fill_count']) is not int
                or value['excluded_outside_window_fill_count'] != 0
                or type(value['foreign_position_fill_count']) is not int
                or not 0 <= value['foreign_position_fill_count'] <= MAX_ROWS):
            raise ValueError('V3 update times cannot silently exclude economic fills')
        for request in value['requests']:
            _shape(request, ('path', 'native_params', 'adapter_controls', 'response_sha256'))
            if (request['path'] not in (DEALS_PATH, ORDER_PATH, DETAILS_PATH, OPEN_PATH, HISTORY_PATH)
                    or type(request['native_params']) is not dict
                    or request['adapter_controls'] != {'maxRetriesOnFailure': 0}):
                raise ValueError('activity-v2 request leaves its concrete native route set')
            _hash(request['response_sha256'])
            params = request['native_params']
            if request['path'] in (ORDER_PATH, DETAILS_PATH):
                if set(params) != {'order_id'} or _id(params['order_id']) != params['order_id']:
                    raise ValueError('actual per-order native argument differs')
            elif request['path'] == OPEN_PATH:
                if params != {'symbol': value['native_symbol'], 'positionId': value['position_id']}:
                    raise ValueError('actual current-position identity differs')
            else:
                fields = {'symbol', 'start_time', 'end_time', 'page_num', 'page_size'}
                if request['path'] == HISTORY_PATH:
                    fields.add('position_type')
                if (set(params) != fields or params['symbol'] != value['native_symbol']
                        or params['start_time'] != start or params['end_time'] != value['discovery_until_ms']
                        or type(params['page_num']) is not int or not 1 <= params['page_num'] <= 10
                        or type(params['page_size']) is not int or not 1 <= params['page_size'] <= 50
                        or request['path'] == HISTORY_PATH and (type(params['position_type']) is not int or params['position_type'] != 1)):
                    raise ValueError('actual discovery/history query bounds differ')
        discovery = {}
        for row in value['discovery_fills']:
            _shape(row, DISCOVERY_FIELDS)
            _validate_fill_data(row, 'updated_time_ms')
            if row['fill_id'] in discovery:
                raise ValueError('duplicate V3 discovery TradeID')
            discovery[row['fill_id']] = row
        orders = {}
        for row in value['orders']:
            _shape(row, ORDER_FIELDS)
            if row['order_id'] in orders or row['position_id'] != value['position_id']:
                raise ValueError('duplicate/foreign original order binding')
            _hash(row['native_row_sha256'])
            if (row['side'] not in (1, 4) or type(row['side']) is not int
                    or type(row['state']) is not int or row['state'] not in (3, 4)):
                raise ValueError('activity-v2 original order side/terminal state differs')
            _text(row['client_order_id'])
            filled = _quantity(row['filled_contracts'], positive=True)
            requested = _quantity(row['requested_contracts'], positive=True)
            if (filled > requested or row['state'] == 3 and not _same(filled, requested)
                    or _id(row['order_id']) != row['order_id'] or _id(row['position_id']) != row['position_id']):
                raise ValueError('terminal native order fill/ID differs')
            orders[row['order_id']] = row
        foreign = {}
        for row in value['foreign_orders']:
            _shape(row, ORDER_FIELDS)
            if (row['order_id'] in orders or row['order_id'] in foreign
                    or row['position_id'] == value['position_id'] or _id(row['order_id']) != row['order_id']
                    or _id(row['position_id']) != row['position_id']):
                raise ValueError('foreign discovery order lacks a distinct genuine PID binding')
            _hash(row['native_row_sha256'])
            if (type(row['side']) is not int or row['side'] not in (1, 2, 3, 4)
                    or type(row['state']) is not int or row['state'] not in (1, 2, 3, 4, 5)
                    or _quantity(row['filled_contracts'], positive=True) > _quantity(row['requested_contracts'], positive=True)
                    or any(item['side'] != row['side'] for item in discovery.values() if item['order_id'] == row['order_id'])):
                raise ValueError('foreign native order/discovery binding differs')
            if row['client_order_id'] is not None:
                _text(row['client_order_id'])
            foreign[row['order_id']] = row
        if ({row['order_id'] for row in discovery.values()} != set(orders) | set(foreign)
                or value['foreign_position_fill_count'] != sum(row['order_id'] in foreign for row in discovery.values())):
            raise ValueError('complete V3 discovery order/PID inventory differs')
        details, seen_detail_ids = {}, set()
        used_indexes = set()
        for item in value['order_deal_details']:
            _shape(item, DETAIL_FIELDS)
            oid = item['order_id']
            if oid not in orders or oid in details or type(item['fills']) is not list or not item['fills']:
                raise ValueError('missing/duplicate actual order-detail inventory')
            normalized = []
            for row in item['fills']:
                _shape(row, DETAIL_FILL_FIELDS)
                _validate_fill_data(row, 'timestamp_ms')
                if row['order_id'] != oid or row['fill_id'] in seen_detail_ids:
                    raise ValueError('actual detail TradeID/OrderID conflicts')
                seen_detail_ids.add(row['fill_id'])
                normalized.append(row)
            if normalized != sorted(normalized, key=lambda row: row['fill_id']):
                raise ValueError('canonical actual detail ID ordering required')
            actual = _sha(_raw(normalized, MAX_BYTES))
            if item['first_inventory_sha256'] != actual or item['recheck_inventory_sha256'] != actual:
                raise ValueError('actual complete detail read/recheck differs')
            _hash(item['order_after_sha256'])
            indexes = [item[key] for key in ('order_before_request_index', 'first_request_index',
                                            'recheck_request_index', 'order_after_request_index')]
            if any(type(index) is not int or not 0 <= index < len(value['requests']) for index in indexes):
                raise ValueError('actual detail read index is unavailable')
            if indexes != sorted(set(indexes)) or any(index in used_indexes for index in indexes):
                raise ValueError('actual detail read order/reuse differs')
            used_indexes.update(indexes)
            for index, path in zip(indexes, (ORDER_PATH, DETAILS_PATH, DETAILS_PATH, ORDER_PATH)):
                request = value['requests'][index]
                if (request.get('path') != path or request.get('native_params') != {'order_id': oid}
                        or request.get('adapter_controls') != {'maxRetriesOnFailure': 0}):
                    raise ValueError('actual per-order route/argument binding differs')
                _hash(request['response_sha256'])
            details[oid] = {row['fill_id']: row for row in normalized}
        if set(details) != set(orders):
            raise ValueError('activity-v2 details do not cover every original order')
        foreign_reads = [index for index, request in enumerate(value['requests'])
            if request['path'] == ORDER_PATH and request['native_params']['order_id'] in foreign]
        if (len(foreign_reads) != len(foreign)
                or {value['requests'][index]['native_params']['order_id'] for index in foreign_reads} != set(foreign)
                or {index for index, request in enumerate(value['requests'])
                    if request['path'] in (ORDER_PATH, DETAILS_PATH)} != used_indexes | set(foreign_reads)):
            raise ValueError('actual native order/detail request inventory differs')
        for path in (DEALS_PATH, OPEN_PATH if _quantity(value['remaining_contracts']) else HISTORY_PATH):
            pages = [request for request in value['requests'] if request['path'] == path]
            if not pages or path == OPEN_PATH and len(pages) != 1:
                raise ValueError('actual position/discovery read is missing or repeated')
            if path != OPEN_PATH:
                numbers = [request['native_params']['page_num'] for request in pages]
                if (len(pages) < 2 or numbers != [*range(1, len(pages)), 1]
                        or _raw(pages[0], MAX_BYTES) != _raw(pages[-1], MAX_BYTES)):
                    raise ValueError('actual discovery/position page-one recheck differs')
        forbidden = HISTORY_PATH if _quantity(value['remaining_contracts']) else OPEN_PATH
        if any(request['path'] == forbidden for request in value['requests']):
            raise ValueError('activity-v2 position source shape conflicts with actual residual')
        joined = {}
        by_order = {}
        for row in value['fills']:
            _shape(row, JOINED_FILL_FIELDS)
            _validate_fill_data(row, 'timestamp_ms')
            source = discovery.get(row['fill_id'])
            detail = details.get(row['order_id'], {}).get(row['fill_id'])
            order = orders.get(row['order_id'])
            if (row['fill_id'] in joined or source is None or detail is None or order is None
                    or not start <= row['timestamp_ms'] <= end
                    or any(row[key] != detail[key] for key in DETAIL_FILL_FIELDS)
                    or any(row[key] != source[key] for key in
                        ('order_id', 'side', 'contracts', 'price', 'fee_usdt', 'fee_currency'))
                    or row['updated_time_ms'] != source['updated_time_ms']
                    or row['discovery_row_sha256'] != source['native_row_sha256']
                    or row['order_row_sha256'] != order['native_row_sha256']
                    or row['order_position_id'] != order['position_id'] or row['side'] != order['side']):
                raise ValueError('actual TradeID/OrderID/PID/DealTime/fee join differs')
            joined[row['fill_id']] = row
            by_order.setdefault(row['order_id'], []).append(row)
        if (set(joined) != seen_detail_ids
                or set(joined) != {key for key, row in discovery.items() if row['order_id'] in orders}):
            raise ValueError('activity-v2 own discovery/detail/joined TradeID inventory differs')
        if value['fills'] != sorted(value['fills'], key=lambda row: (row['timestamp_ms'], row['fill_id'])):
            raise ValueError('canonical genuine DealTime/TradeID ordering required')
        closes = {}
        for row in value['own_close_orders']:
            _shape(row, ('order_id', 'filled_contracts', 'client_order_id'))
            oid = row['order_id']
            if oid in closes or oid == value['entry_order_id']:
                raise ValueError('activity-v2 original close order repeats')
            closes[oid] = (_quantity(row['filled_contracts'], positive=True), _text(row['client_order_id']))
        if set(by_order) != {value['entry_order_id'], *closes}:
            raise ValueError('activity-v2 includes a nonoriginal campaign order')
        for oid, rows in by_order.items():
            expected = _quantity(value['entry_filled_contracts'], positive=True) if oid == value['entry_order_id'] else closes[oid][0]
            native_quantity = sum((_quantity(row['contracts'], positive=True) for row in rows), Decimal(0))
            if (not _same(native_quantity, expected)
                    or _quantity(orders[oid]['filled_contracts'], positive=True) != native_quantity
                    or orders[oid]['side'] != (1 if oid == value['entry_order_id'] else 4)
                    or oid in closes and orders[oid]['client_order_id'] != closes[oid][1]):
                raise ValueError('activity-v2 terminal order/own CID/cumulative quantity differs')
        last_entry = max(row['timestamp_ms'] for row in by_order[value['entry_order_id']])
        closes_rows = [row for row in value['fills'] if row['side'] == 4]
        if (any(row['timestamp_ms'] < last_entry for row in closes_rows)
                or value['last_close_fill_ms'] != max((row['timestamp_ms'] for row in closes_rows), default=None)):
            raise ValueError('native deal ordering or last closing fill differs')
        _shape(value['position'], POSITION_FIELDS)
        position = value['position']
        remaining = _quantity(value['remaining_contracts'])
        original = _quantity(value['entry_filled_contracts'], positive=True)
        close_total = sum((_quantity(row['contracts'], positive=True) for row in closes_rows), Decimal(0))
        close_orders_total = sum((item[0] for item in closes.values()), Decimal(0))
        native_entry = sum((_quantity(row['contracts'], positive=True)
            for row in by_order[value['entry_order_id']]), Decimal(0))
        native_hold = _quantity(position['hold_contracts'])
        native_closed = _quantity(position['close_contracts'])
        for key, native in (('entry_filled_contracts', native_entry),
                ('remaining_contracts', native_hold), ('closed_contracts', close_total)):
            if (type(value[key]) is not float or _lossless_float(native) != value[key]
                    or _quantity(value[key]) != native):
                raise ValueError('normalized total loses its actual native Decimal quantity')
        if (not _same(close_total, close_orders_total) or native_closed != close_total
                or native_entry != close_total + native_hold):
            raise ValueError('actual native entry/close/position quantities do not conserve exactly')
        if (remaining > original or not _same(_quantity(value['closed_contracts']), original - remaining)
                or position['position_id'] != value['position_id'] or position['native_symbol'] != value['native_symbol']
                or position['position_drop'] is not False or type(position['state']) is not int
                or position['state'] != (1 if remaining else 3)
                or (_quantity(position['hold_contracts']) == 0) != (remaining == 0)
                or not _same(_quantity(position['hold_contracts']), remaining)
                or not _same(_quantity(position['close_contracts']), original - remaining)
                or type(position['created_ms']) is not int or type(value['position_created_ms']) is not int
                or position['created_ms'] != value['position_created_ms']
                or not start <= position['created_ms'] <= min(row['timestamp_ms'] for row in by_order[value['entry_order_id']])):
            raise ValueError('actual original position lifetime/quantity differs')
        _hash(position['native_row_sha256'])
        if identity is not None and (orders[value['entry_order_id']]['client_order_id'] != binding['client_order_id']
                or last_entry > binding['fill_observed_upper_ms']):
            raise ValueError('original entry CID/native deal time differs')
        return value


def _validate_fill_data(row, time_key):
    if (_id(row['fill_id']) != row['fill_id'] or _id(row['order_id']) != row['order_id']
            or type(row['side']) is not int or row['side'] not in (1, 2, 3, 4)
            or row['fee_currency'] != 'USDT'):
        raise ValueError('native deal ID/side/currency DATA differs')
    if type(row[time_key]) is not int or not 0 < row[time_key] < 2**63:
        raise ValueError('normalized native timestamp must be exact positive milliseconds')
    _quantity(row['contracts'], positive=True)
    _quantity(row['price'], positive=True)
    _decimal(row['fee_usdt'])
    _hash(row['native_row_sha256'])


def _lossless_float(value):
    number = float(value)
    if not math.isfinite(number) or Decimal(str(number)) != value:
        raise ValueError('native quantity cannot enter compatible float totals without information loss')
    return number
