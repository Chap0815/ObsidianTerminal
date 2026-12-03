"""First explicit RAW MEXC/Binance spot profiles: pure data, never authority.

STAGED DRAFT. No SDK import, transport, pagination, native source claim or fee
valuation occurs here. Other venues remain explicitly unsupported.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, localcontext
import json
import re

from trading.spot_cash_evidence import canonical_decimal, _decimal, _decimal_text, _hash, _raw

SDK_PIN = '4.5.64'
MAX_RAW_BYTES = 8 * 1024 * 1024
MAX_PAGES = 32
MAX_FILLS = 10000
_PROFILES = {
    'mexc_spot_v3_order_mytrades_v1': dict(venue='mexc', sdk_version=SDK_PIN,
        order_path='/api/v3/order', fills_path='/api/v3/myTrades',
        quote_field='quoteQty', fee_field='commission', currency_field='commissionAsset',
        id_policy='bounded_ascii_opaque_token_v1',
        order_quote_alias_policy='mexc_single_double_m_decimal_equal_v1'),
    'binance_spot_v3_order_mytrades_v1': dict(venue='binance', sdk_version=SDK_PIN,
        order_path='/api/v3/order', fills_path='/api/v3/myTrades',
        quote_field='quoteQty', fee_field='commission', currency_field='commissionAsset'),
}
_ORDER_FIELDS = frozenset(('symbol', 'orderId', 'orderListId', 'clientOrderId', 'origClientOrderId',
    'price', 'origQty', 'executedQty', 'cummulativeQuoteQty', 'status', 'timeInForce', 'type', 'side',
    'stopPrice', 'icebergQty', 'time', 'updateTime', 'transactTime', 'isWorking', 'workingTime',
    'origQuoteOrderQty', 'selfTradePreventionMode', 'fills', 'strategyId', 'strategyType',
    'preventedMatchId', 'preventedQuantity', 'usedSor', 'workingFloor'))
_TRADE_FIELDS = frozenset(('symbol', 'id', 'orderId', 'orderListId', 'price', 'qty', 'quoteQty',
    'commission', 'commissionAsset', 'time', 'isBuyer', 'isMaker', 'isBestMatch', 'isSelfTrade',
    'clientOrderId', 'isIsolated'))
_MEXC_ORDER_FIELDS = _ORDER_FIELDS | {'Qty', 'cumulativeQuoteQty', 'stpMode', 'cancelReason'}
_TERMINAL = frozenset(('FILLED', 'CANCELED', 'PARTIALLY_CANCELED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED'))
_FLAGS = dict(native_qualification=False, raw_request_origin_verified=False,
    native_page_coverage_verified=False, database_generation_verified=False,
    account_truth_verified=False, source_authority_verified=False, serving_authorized=False)


@dataclass(frozen=True, slots=True)
class SpotNativeFillsetData:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def _snapshot(value):
    count = 0
    def check(item, depth=0):
        nonlocal count
        count += 1
        if depth > 16 or count > MAX_FILLS * 50:
            raise ValueError('raw spot tree budget')
        if item is None or type(item) in (str, int, bool):
            if type(item) is str and len(item) > MAX_RAW_BYTES: raise ValueError('raw spot string budget')
            return
        if type(item) is list:
            if len(item) > MAX_FILLS: raise ValueError('raw spot list budget')
            for child in item: check(child, depth + 1)
            return
        if type(item) is dict:
            for key, child in item.items():
                if type(key) is not str: raise ValueError('raw spot key')
                check(key, depth + 1); check(child, depth + 1)
            return
        raise ValueError('raw native decimal strings required, without float coercion')
    check(value)
    raw = _raw(value)
    if len(raw) > MAX_RAW_BYTES: raise ValueError('raw spot byte budget')
    return json.loads(raw)


def _id(value):
    if type(value) is int and 0 <= value < 2**128:
        return str(value)
    if type(value) is str and 1 <= len(value) <= 160 and all(ord(c) >= 32 for c in value):
        return value
    raise ValueError('lossless native identity required')


def _native_sdk_integer(value, *, minimum=0):
    """Accept the pinned SDK's parse_int=str without changing representation.

    Only canonical ASCII integer text within signed64's positive range is
    admitted. The reviewed -1 sentinel is opt-in for particular order fields.
    """
    if type(value) is int:
        number = value
    elif (type(value) is str and 1 <= len(value) <= 19 and value.isascii()
            and value.isdecimal() and (value == '0' or value[0] != '0')):
        number = int(value)
    elif type(value) is str and value == '-1' and minimum == -1:
        number = -1
    else:
        raise ValueError('bounded canonical native SDK integer required')
    if not minimum <= number < 2**63:
        raise ValueError('native SDK integer outside field domain')
    return value


def _native_id(value, venue):
    if venue == 'binance':
        return str(_native_sdk_integer(value))
    if venue == 'mexc':
        if type(value) is int and 0 <= value < 2**63:
            return str(value)
        if type(value) is str and re.fullmatch(r'[A-Za-z0-9_.-]{1,160}', value) is not None:
            return value
    raise ValueError('venue-bound native identity required')


def _order_fields(venue):
    if venue == 'mexc': return _MEXC_ORDER_FIELDS
    if venue == 'binance': return _ORDER_FIELDS
    raise ValueError('reviewed native venue required')


def _order_quote_total(order, venue):
    aliases = ('cummulativeQuoteQty', 'cumulativeQuoteQty') if venue == 'mexc' else ('cummulativeQuoteQty',)
    present = [_decimal(canonical_decimal(order[key])) for key in aliases if key in order]
    if not present or any(value != present[0] for value in present[1:]):
        raise ValueError('native quote alias missing or contradictory')
    if venue == 'mexc':
        quantities = [_decimal(canonical_decimal(order[key])) for key in ('Qty', 'origQty') if key in order]
        if any(value < 0 or value != quantities[0] for value in quantities):
            raise ValueError('native original quantity alias contradictory')
        if 'stpMode' in order and (type(order['stpMode']) is not str
                or order['stpMode'] not in ('', 'cancel_maker', 'cancel_taker', 'cancel_both')):
            raise ValueError('unsupported native STP mode')
        if 'cancelReason' in order and (type(order['cancelReason']) is not str
                or order['cancelReason'] not in ('', 'stp_cancel')):
            raise ValueError('unsupported native cancel reason')
    return present[0]


def _currency(value):
    if type(value) is not str or not 1 <= len(value) <= 32 or any(ord(c) < 33 for c in value):
        raise ValueError('actual native currency required')
    return value


def _client(value):
    if value is None:
        return None
    if (type(value) is not str or not 1 <= len(value) <= 160 or value != value.strip()
            or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError('bounded native client order text required')
    return value


def _result(profile_id, *, issues, data=None):
    body = dict(schema_version=1, kind='spot_native_fillset_data_v1', profile_id=profile_id,
        data_status='unavailable' if issues else 'internally_complete',
        unavailable_reasons=sorted(set(issues)), data=data, verification_flags=dict(_FLAGS))
    body['data_sha256'] = _hash(body)
    return SpotNativeFillsetData(_raw(body))


def parse_spot_native_fillset(profile_id, raw_order, raw_pages, *, symbol, base_currency,
        quote_currency, expected_order_id, expected_client_order_id=None):
    """Project native RAW arrays plus projected request arguments to data.

    Each raw page is exactly {request:{symbol,orderId,limit,...}, items:[...]};
    requests contain no auth headers/signatures. Pages and final order are still
    untrusted data until an actual collector/capture/reader binds their origin.
    Matching equations alone are not pagination/settlement/native proof.
    """
    if type(profile_id) is not str or profile_id not in _PROFILES:
        return _result(None, issues=['unsupported_native_spot_profile'])
    issues = []
    try:
        payload = _snapshot(dict(order=raw_order, pages=raw_pages))
        order, pages = payload['order'], payload['pages']
        profile = _PROFILES[profile_id]
        base, quote = _currency(base_currency), _currency(quote_currency)
        if base == quote or type(symbol) is not str or not 1 <= len(symbol) <= 80:
            raise ValueError('explicit native pair required')
        venue = profile['venue']
        expected = _native_id(expected_order_id, venue)
        if type(order) is not dict or set(order) - _order_fields(venue):
            raise ValueError('unsupported raw order schema')
        if order.get('symbol') != symbol or _native_id(order.get('orderId'), venue) != expected:
            raise ValueError('raw order binding mismatch')
        client = _client(order.get('clientOrderId'))
        _client(order.get('origClientOrderId'))
        if expected_client_order_id is not None and client != _client(expected_client_order_id):
            raise ValueError('raw client order binding mismatch')
        if order.get('side') not in ('BUY', 'SELL'):
            raise ValueError('raw spot side required')
        if order.get('status') not in _TERMINAL:
            issues.append('native_order_not_terminal')
        filled = _decimal(canonical_decimal(order.get('executedQty')))
        quote_total = _order_quote_total(order, venue)
        if filled <= 0 or quote_total <= 0:
            issues.append('native_order_has_no_positive_executed_basis')
        if type(pages) is not list or not 1 <= len(pages) <= MAX_PAGES:
            raise ValueError('bounded native raw pages required')
        unique, all_ids, page_digests = {}, set(), []
        fee_components, base_total, executed_quote = [], Decimal(0), Decimal(0)
        with localcontext() as arithmetic:
            arithmetic.prec = 512
            for page in pages:
                if type(page) is not dict or set(page) != {'request', 'items'}:
                    raise ValueError('closed projected native request and raw response required')
                request, items = page['request'], page['items']
                allowed = {'symbol', 'orderId', 'startTime', 'endTime', 'limit'}
                if profile['venue'] == 'binance': allowed.add('fromId')
                if (type(request) is not dict or set(request) - allowed
                        or request.get('symbol') != symbol or _native_id(request.get('orderId'), venue) != expected):
                    raise ValueError('native fill request binding mismatch')
                limit = request.get('limit')
                if type(limit) is not int or not 1 <= limit <= 1000:
                    raise ValueError('explicit bounded raw fill limit required')
                if type(items) is not list or len(items) > limit:
                    raise ValueError('native raw page shape mismatch')
                for key in ('startTime', 'endTime'):
                    if key in request and (type(request[key]) is not int or not 0 < request[key] < 2**63):
                        raise ValueError('native request time domain')
                if request.get('startTime', 0) > request.get('endTime', 2**63 - 1):
                    raise ValueError('native fill request time reversed')
                if 'fromId' in request: _native_id(request['fromId'], 'binance')
                page_digests.append(_hash(page))
                for row in items:
                    if type(row) is not dict or set(row) - _TRADE_FIELDS:
                        raise ValueError('unsupported native fill schema')
                    trade_id = _native_id(row.get('id'), venue)
                    if row.get('symbol') != symbol or _native_id(row.get('orderId'), venue) != expected:
                        raise ValueError('native fill leaves exact order/symbol')
                    fill_client = _client(row.get('clientOrderId'))
                    if fill_client is not None and client is not None and fill_client != client:
                        raise ValueError('native fill client order identity contradicts its order')
                    if row.get('isIsolated') is True:
                        raise ValueError('margin fill is outside spot profile')
                    if type(row.get('isBuyer')) is not bool or row['isBuyer'] != (order['side'] == 'BUY'):
                        raise ValueError('native fill side mismatch')
                    _native_sdk_integer(row.get('time'), minimum=1)
                    if trade_id in unique:
                        if unique[trade_id] != row: raise ValueError('native duplicate fill conflicts')
                        continue
                    if len(unique) >= MAX_FILLS: raise ValueError('native fill count budget')
                    unique[trade_id] = row; all_ids.add(trade_id)
                    quantity = _decimal(canonical_decimal(row.get('qty')))
                    cost = _decimal(canonical_decimal(row.get('quoteQty')))
                    price = _decimal(canonical_decimal(row.get('price')))
                    if quantity <= 0 or cost <= 0 or price <= 0:
                        raise ValueError('positive native execution fields required')
                    base_total += quantity; executed_quote += cost
                    # Raw quoteQty, not a reconstructed price*quantity or a
                    # guessed rounding epsilon, is the quote cash datum.
                    amount = currency = quote_value = None
                    conversion_kind = 'unknown'
                    if row.get('commission') is None or row.get('commissionAsset') is None:
                        issues.append('native_fee_component_missing')
                    else:
                        amount = canonical_decimal(row['commission'])
                        currency = _currency(row['commissionAsset'])
                        fee = _decimal(amount)
                        if fee < 0: issues.append('negative_commission_requires_separate_rebate_profile')
                        if fee == 0:
                            conversion_kind, quote_value = 'zero_identity', '0'
                        elif currency == quote:
                            conversion_kind, quote_value = 'quote_identity', amount
                        elif currency == base:
                            conversion_kind = 'base_inventory'
                    fee_components.append(dict(component_id=trade_id + ':commission', currency=currency,
                        amount=amount, quote_value=quote_value, conversion_kind=conversion_kind, conversion_ref=None))
            if base_total != filled or executed_quote != quote_total:
                issues.append('native_fills_do_not_match_terminal_order_totals')
            if not unique: issues.append('native_fillset_empty')
        data = dict(venue=profile['venue'], sdk_version=SDK_PIN, api_profile=dict(profile),
            profile_sha256=_hash(profile), symbol=symbol, base_currency=base, quote_currency=quote,
            order_id=expected, client_order_id=client, side=order['side'], native_status=order.get('status'),
            gross_base=_decimal_text(base_total), executed_quote_cost_ex_fee=_decimal_text(executed_quote),
            native_order_executed_base=_decimal_text(filled), native_order_executed_quote=_decimal_text(quote_total),
            native_trade_ids=sorted(all_ids), fee_components=fee_components,
            raw_order_sha256=_hash(order), raw_page_sha256s=page_digests,
            order_fills_summary_counted=False, native_collector_and_terminal_recheck_required=True)
        return _result(profile_id, issues=issues, data=data)
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        # Do not echo raw request/response values or arbitrary exception text.
        return _result(profile_id, issues=['raw_native_profile_input_unavailable'])
