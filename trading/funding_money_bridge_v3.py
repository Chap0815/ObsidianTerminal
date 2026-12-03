"""Pure DATA comparison of exact allocations with original binary64 operands.

No SQL, calendar, network, ACK producer or monetary writer. The caller supplies
original normalized payload, actual readback and optional original receipt DATA;
these are compared, never authenticated. Legacy payloads are never rewritten.
Native cash is counted once at native settlement time. Trade cash projection
adds back exactly the funding operand that the original producer subtracted.
"""
from fractions import Fraction
import hashlib
import json
import math
from trading.funding_allocation_v3 import (
    MAX_BYTES, OPEN, authority_flags, pack, rational, refs, resolve_allocation_v3,
    shape, token,
)

TRADE_FIELDS = ('bot_name','symbol','buy_price','sell_price','buy_time','sell_time',
    'profit_pct','profit_usdt','invested_usdt','reason','rsi_15m','rsi_1h','rsi_4h',
    'change_pct','hour_of_day','day_of_week','is_win','is_partial','btc_trend',
    'fear_greed','is_futures','position_type','leverage','liquidation_price',
    'funding_paid','funding_evidence_json','fees_usdt','mfe_pct','mae_pct',
    'giveback_pct','is_sim','mode_source','entry_quality_score',
    'entry_quality_label','entry_quality_reasons','entry_id','exchange_order_id')


def _exact(value):
    if type(value) is not float or not math.isfinite(value):
        raise ValueError('original finite binary64 operand required')
    return Fraction(*value.as_integer_ratio())


def binary64_candidate_data(exact_cost):
    """Conditional nearest-even binary64 candidate, never a producer/ACK grant.

    No venue currency quantization occurs. In particular a nonzero exact cost
    may convert to signed zero; its entire exact remainder remains explicit.
    """
    amount = rational(exact_cost)
    try:
        stored = float(amount)
    except OverflowError:
        return dict(status='binary64_overflow', exact_cost=pack(amount),
                    candidate=None, exact_remainder=pack(amount),
                    authority_flags=authority_flags())
    if not math.isfinite(stored):
        return dict(status='binary64_overflow', exact_cost=pack(amount),
                    candidate=None, exact_remainder=pack(amount),
                    authority_flags=authority_flags())
    operand = _exact(stored)
    return dict(status='binary64_underflow' if amount and not stored else 'candidate_data',
        exact_cost=pack(amount), candidate=dict(hex=stored.hex(), ratio=pack(operand)),
        exact_remainder=pack(amount-operand), authority_flags=authority_flags())


def _payload(value):
    shape(value, TRADE_FIELDS)
    signature = []
    for key in TRADE_FIELDS:
        item = value[key]
        if item is None:
            signature.append((key, 'none', None))
        elif type(item) is bool:
            signature.append((key, 'bool', item))
        elif type(item) is int and item.bit_length() <= 63:
            signature.append((key, 'int', str(item)))
        elif type(item) is float and math.isfinite(item):
            signature.append((key, 'float', item.hex()))
        elif type(item) is str and len(item) <= 65536:
            signature.append((key, 'str', item))
        else:
            raise ValueError('bounded original normalized payload scalar required')
    # Reuse the original WAL UTF-8 encoding and pre-allocation budget.
    from trading.futrend_cash_batch_plan import canonical
    canonical(value, 16384)
    return signature


def _add(left, right):
    result = left + right
    pack(result)  # Bound every intermediate rational, including denominator LCM.
    return result


def compare_money_bridge_v3(data):
    """Recompute conditional allocations and compare original operand DATA.

    Original producer semantics (P already subtracts B) must be explicitly
    supplied. This contract is DATA, not proof that those semantics are native,
    original or suitable for a money commit. No receipt DATA becomes an ACK.
    """
    shape(data, ('schema','allocation_inputs','producer_contract','trades'))
    if type(data['schema']) is not int or data['schema'] != 3:
        raise ValueError('money bridge DATA schema 3 required')
    inputs = data['allocation_inputs']
    if type(inputs) is not list or not 1 <= len(inputs) <= 500:
        raise ValueError('bounded distinct native payment inventory required')
    raw = json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf8')
    if len(raw) > MAX_BYTES:
        raise ValueError('bridge input byte budget exceeded')
    contract = data['producer_contract']
    shape(contract, ('body_sha256','normalizer_sha256','net_subtracts_funding_operand',
                     'funding_conversion','currency_quantization','source_refs'))
    refs([contract['body_sha256']]); refs([contract['normalizer_sha256']]); refs(contract['source_refs'])
    if contract['net_subtracts_funding_operand'] is not True:
        raise ValueError('original P-minus-B semantics must be explicit DATA')
    if contract['funding_conversion'] not in (None, 'nearest_even_binary64_of_exact_fraction'):
        raise ValueError('no implicit funding rounding rule supported')
    if contract['currency_quantization'] is not None:
        raise ValueError('no additional venue currency quantization authorized')
    # Validate aggregate declared search work before running any pure resolver.
    declared_work = 0
    for request in inputs:
        if type(request) is not dict or type(request.get('budget')) is not dict:
            raise ValueError('original closed resolver input required')
        value = request['budget'].get('max_states')
        if type(value) is not int or value < 1:
            raise ValueError('bounded declared resolver budget required')
        declared_work += value
    if declared_work > 100000:
        raise ValueError('aggregate bridge resolution budget exceeded')
    resolutions = [resolve_allocation_v3(request) for request in inputs]
    first = resolutions[0]
    # All payments must use the same complete native inventory and generation.
    def inventory(request):
        clean = lambda row: {k: v for k, v in row.items() if k != 'source_refs'}
        return dict(identity=clean(request['identity']),
            deals=sorted((clean(row) for row in request['deals']),key=lambda row: row['deal_id']),
            consumers=sorted((dict(clean(row),deal_ids=sorted(row['deal_ids']))
                              for row in request['consumers']),key=lambda row: row['consumer_id']))
    inventory_data = inventory(inputs[0])
    if any(inventory(request) != inventory_data for request in inputs[1:]):
        raise ValueError('payments must share the complete original native generation inventory')
    consumer_orders = {row['consumer_id']: row['order_id'] for row in inputs[0]['consumers']}
    events, exact_by_consumer = set(), {}
    known_by_consumer = {}
    native_total = Fraction(0)
    payment_rows = []
    all_computed = True
    for resolution in resolutions:
        cash = resolution['native_cash']
        if (resolution['scope'] != first['scope'] or resolution['entry_id'] != first['entry_id']
                or cash['position_id'] != first['native_cash']['position_id']
                or cash['symbol'] != first['native_cash']['symbol'] or cash['event_id'] in events):
            raise ValueError('payment generation/scope/PID/symbol differs or repeats')
        events.add(cash['event_id'])
        amount = rational(cash['exact_signed_cost'])
        native_total = _add(native_total, amount)
        all_computed &= resolution['status'] == 'computed_unique'
        for component in resolution['components']:
            name = component['consumer_id']
            exact_by_consumer.setdefault(name, Fraction(0))
            known_by_consumer.setdefault(name, True)
            if component['exact_cost'] is None:
                known_by_consumer[name] = False
            else:
                exact_by_consumer[name] = _add(exact_by_consumer[name], rational(component['exact_cost']))
        payment_rows.append(dict(event_id=cash['event_id'],
            settle_time_ms=cash['settle_time_ms'], exact_native_cost=pack(amount),
            exact_cash_contribution=pack(-amount), resolver_status=resolution['status'],
            exposure_status=resolution['exposure_status'],
            allocation_status=resolution['allocation_status'],
            unresolved=resolution['unresolved'], source_refs=cash['source_refs']))
    rows = data['trades']
    if type(rows) is not list or len(rows) > 128:
        raise ValueError('bounded original trade operand inventory required')
    seen, trade_ids, trade_rows = set(), set(), []
    posted_funding = posted_profit = Fraction(0)
    all_matched, all_present_receipts_match = True, True
    receipt_counts = dict(absent=0, matched=0, mismatch=0)
    for row in rows:
        shape(row, ('consumer_id','trade_id','original_payload','sql_readback',
                    'receipt_payload_projection','source_refs'))
        name = token(row['consumer_id']); token(row['trade_id']); refs(row['source_refs'])
        if (name == OPEN or name in seen or name not in exact_by_consumer
                or row['trade_id'] in trade_ids):
            raise ValueError('trade consumer repeats or leaves resolved inventory')
        seen.add(name); trade_ids.add(row['trade_id'])
        original, readback = row['original_payload'], row['sql_readback']
        original_signature, read_signature = _payload(original), _payload(readback)
        if any(type(original[key]) is not int or original[key] not in (0,1)
               for key in ('is_sim','is_futures','is_partial','is_win')):
            raise ValueError('original normalized SQL flags must be exact ints')
        if (original['bot_name'] != 'FUTREND' or original['entry_id'] != first['entry_id']
                or original['is_sim'] != 0 or original['is_futures'] != 1
                or original['mode_source'] != 'runtime'
                or original['exchange_order_id'] != consumer_orders[name]):
            raise ValueError('original trade payload leaves FUTREND LIVE generation')
        full_symbol = first['native_cash']['symbol']
        if original['symbol'] not in (full_symbol, full_symbol.split('/')[0]):
            raise ValueError('original trade symbol differs')
        if original['position_type'] != 'LONG':
            raise ValueError('canonical FUTREND LONG payload required')
        if (type(original['sell_time']) is not str or not 1 <= len(original['sell_time']) <= 64
                or any(ord(c) < 32 or ord(c) > 126 for c in original['sell_time'])):
            raise ValueError('bounded original sell-time text required')
        p, b = _exact(original['profit_usdt']), _exact(original['funding_paid'])
        posted_profit, posted_funding = _add(posted_profit,p), _add(posted_funding,b)
        read_matches = original_signature == read_signature
        receipt = row['receipt_payload_projection']
        receipt_matches = receipt is not None and _payload(receipt) == original_signature
        receipt_status = 'absent' if receipt is None else 'matched' if receipt_matches else 'mismatch'
        receipt_counts[receipt_status] += 1
        all_present_receipts_match &= receipt_status != 'mismatch'
        amount = exact_by_consumer[name] if known_by_consumer[name] else None
        candidate = None if amount is None else binary64_candidate_data(pack(amount))
        operand_matches = (amount is not None and contract['funding_conversion'] is not None
            and candidate['candidate'] is not None and candidate['candidate']['hex'] == original['funding_paid'].hex())
        all_matched &= read_matches and operand_matches
        trade_rows.append(dict(consumer_id=name, trade_id=row['trade_id'],
            original_sell_time=original['sell_time'], exact_allocation=None if amount is None else pack(amount),
            original_profit=dict(hex=original['profit_usdt'].hex(), ratio=pack(p)),
            original_funding_operand=dict(hex=original['funding_paid'].hex(), ratio=pack(b)),
            exact_net_plus_posted_funding=pack(_add(p,b)),
            exact_allocation_minus_posted=None if amount is None else pack(_add(amount,-b)),
            binary64_candidate=candidate, original_sql_readback_matches=read_matches,
            receipt_payload_data_matches=receipt_matches,
            receipt_payload_data_status=receipt_status,
            declared_conversion_matches=operand_matches, source_refs=list(row['source_refs'])))
    unposted = sorted(set(exact_by_consumer)-seen-{OPEN})
    remaining = [dict(consumer_id=name, kind='open' if name == OPEN else 'unposted_trade',
        exact_cost=pack(exact_by_consumer[name]) if known_by_consumer[name] else None)
        for name in sorted(set(exact_by_consumer)-seen)]
    complete = all_computed and all_matched and all_present_receipts_match and not unposted
    total_exact = Fraction(0)
    if all(known_by_consumer.values()):
        for amount in exact_by_consumer.values():
            total_exact = _add(total_exact,amount)
        if total_exact != native_total:
            raise ValueError('exact allocation vector does not conserve native cash')
    result = dict(schema=3, kind='funding_money_operand_comparison_v3',
        input_sha256=hashlib.sha256(raw).hexdigest(),
        status='compared_data' if complete else 'unavailable_data',
        scope=dict(first['scope']), entry_id=first['entry_id'],
        payment_rows=payment_rows, trade_rows=trade_rows, remaining_components=remaining,
        exact_native_cost_total=pack(native_total),
        exact_original_posted_funding_total=pack(posted_funding),
        exact_original_posted_profit_total=pack(posted_profit),
        exact_cash_projection_total=pack(_add(_add(posted_profit,posted_funding),-native_total)),
        exact_projection_minus_original_profit=pack(_add(posted_funding,-native_total)),
        time_basis=dict(cash='native settle_time_ms, once per event_id',
            trade='original sell_time, P plus actual posted B',
            availability='not provided; no PIT availability claim'),
        receipt_projection_counts=receipt_counts,
        receipt_semantics='optional original payload projection DATA; absent does not block comparison, mismatch does; no ACK authentication',
        conversion_semantics='conditional declared conversion DATA; no producer or source authority',
        unposted_trade_consumers=unposted,
        legacy_booked_unchanged=True, authority_flags=authority_flags())
    if len(json.dumps(result, sort_keys=True, separators=(',', ':'),allow_nan=False).encode('utf8')) > MAX_BYTES:
        raise ValueError('bridge result representation budget exceeded')
    return result
