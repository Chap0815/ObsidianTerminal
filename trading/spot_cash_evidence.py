"""Pure SPOT/TREND cash-data equations; no capture or qualification authority.

STAGED DRAFT. Native collectors, original caller capture, receipt/SQL readers,
feature qualification and integration proofs are separate required work.
Availability/AsOf observations deliberately live outside this immutable body.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import re

MAX_BYTES = 256 * 1024
MAX_ITEMS = 10000
MAX_DECIMAL_CHARS = 128
_DECIMAL = re.compile(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?\Z')
_HASH = re.compile(r'[0-9a-f]{64}\Z')
_FLAGS = dict(native_qualification=False, database_generation_verified=False,
              source_authority_verified=False, account_truth_verified=False,
              serving_authorized=False, runtime_model_changed=False)


def _raw(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def _hash(value):
    return hashlib.sha256(_raw(value)).hexdigest()


def _closed(value, fields):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('closed spot cash object required')


def _text(value, *, nullable=False, maximum=160):
    if value is None and nullable:
        return None
    if type(value) is not str or not 1 <= len(value) <= maximum or any(ord(c) < 32 for c in value):
        raise ValueError('bounded native spot text required')
    return value


def _decimal(value, *, nullable=False, canonical=True):
    if value is None and nullable:
        return None
    if type(value) is not str or not 1 <= len(value) <= MAX_DECIMAL_CHARS:
        raise ValueError('spot money requires bounded decimal strings')
    if _DECIMAL.fullmatch(value) is None:
        raise ValueError('finite plain decimal required')
    try:
        result = Decimal(value)
    except InvalidOperation as error:
        raise ValueError('invalid native decimal') from error
    if not result.is_finite() or result.adjusted() > 100 or result.as_tuple().exponent < -100:
        raise ValueError('spot decimal domain exceeded')
    if canonical and _decimal_text(result) != value:
        raise ValueError('noncanonical spot decimal')
    return result


def _decimal_text(value):
    if value == 0:
        return '0'
    text = format(value, 'f')
    if '.' in text:
        text = text.rstrip('0').rstrip('.')
    if len(text) > MAX_DECIMAL_CHARS:
        raise ValueError('derived spot decimal domain exceeded')
    return text


def canonical_decimal(value):
    """Normalize actual native text, never a float, boolean or exponent guess."""
    return _decimal_text(_decimal(value, canonical=False))


def _clone(value):
    count = 0
    def visit(item, depth=0):
        nonlocal count
        count += 1
        if count > MAX_ITEMS * 40 or depth > 20:
            raise ValueError('spot cash tree budget exceeded')
        if item is None or type(item) in (str, bool, int):
            if type(item) is str and len(item) > MAX_BYTES:
                raise ValueError('spot cash text budget exceeded')
            return
        if type(item) is list:
            if len(item) > MAX_ITEMS:
                raise ValueError('spot cash list budget exceeded')
            for child in item: visit(child, depth + 1)
            return
        if type(item) is dict:
            for key, child in item.items():
                if type(key) is not str: raise ValueError('spot object key required')
                visit(key, depth + 1); visit(child, depth + 1)
            return
        raise ValueError('spot cash is plain bounded JSON, without monetary floats')
    visit(value)
    raw = _raw(value)
    if len(raw) > MAX_BYTES:
        raise ValueError('spot cash byte budget exceeded')
    return json.loads(raw)


def _ref(value):
    if value is None:
        return None
    _closed(value, ('record_id', 'sha256'))
    _text(value['record_id'])
    if type(value['sha256']) is not str or _HASH.fullmatch(value['sha256']) is None:
        raise ValueError('native source digest required')
    return deepcopy(value)


def _refs(values):
    if type(values) is not list or len(values) > MAX_ITEMS:
        raise ValueError('bounded original source references required')
    result = {}
    for value in values:
        current = _ref(value)
        if current is None: raise ValueError('null source reference')
        key = current['record_id']
        if key in result and result[key] != current:
            raise ValueError('native source identity has conflicting bytes')
        result[key] = current
    return sorted(result.values(), key=lambda item: item['record_id'])


def _fees(values, scope):
    if type(values) is not list or len(values) > MAX_ITEMS:
        raise ValueError('bounded fee components required')
    result = {}
    for fee in values:
        _closed(fee, ('component_id', 'currency', 'amount', 'quote_value', 'conversion_kind', 'conversion_ref'))
        _text(fee['component_id']); _text(fee['currency'], nullable=True, maximum=32)
        amount = _decimal(fee['amount'], nullable=True)
        quote = _decimal(fee['quote_value'], nullable=True)
        conversion = _ref(fee['conversion_ref'])
        expected = 'unknown'
        if amount is not None and fee['currency'] is not None:
            if amount == 0:
                expected = 'zero_identity'
                if quote != Decimal(0) or conversion is not None:
                    raise ValueError('settled zero needs zero quote value and no invented FX')
            elif fee['currency'] == scope['quote_currency']:
                expected = 'quote_identity'
                if quote != amount or conversion is not None:
                    raise ValueError('quote fee retains its exact signed amount')
            elif fee['currency'] == scope['base_currency']:
                expected = 'base_inventory'
                if quote is not None or conversion is not None:
                    raise ValueError('base fee consumes inventory, not another quote expense')
            elif quote is not None and conversion is not None:
                expected = 'native_quote_conversion'
                if (quote > 0) != (amount > 0) or quote == 0:
                    raise ValueError('native third fee conversion changed sign')
        if fee['conversion_kind'] != expected:
            raise ValueError('fee conversion basis mismatch')
        if expected == 'unknown' and (quote is not None or conversion is not None):
            raise ValueError('unknown fee cannot gain an inferred quote value')
        key = fee['component_id']
        if key in result and result[key] != fee:
            raise ValueError('fee component identity conflicts')
        result[key] = deepcopy(fee)
    return sorted(result.values(), key=lambda item: item['component_id'])


def _basis(value, fees, scope, *, buy):
    _closed(value, ('kind', 'amount', 'included_fee_component_ids'))
    allowed = ('executed_quote_ex_fee', 'actual_quote_debit_including_fees') if buy else (
        'executed_quote_ex_fee', 'actual_quote_credit_including_fees')
    amount = _decimal(value['amount'], nullable=True)
    if value['kind'] not in (*allowed, 'unknown'):
        raise ValueError('explicit native quote basis required')
    included = value['included_fee_component_ids']
    if type(included) is not list or any(type(item) is not str for item in included) or len(set(included)) != len(included):
        raise ValueError('unique included fee identities required')
    by_id = {fee['component_id']: fee for fee in fees}
    if any(key not in by_id or by_id[key]['currency'] != scope['quote_currency'] for key in included):
        raise ValueError('inclusive native quote basis can include only actual QUOTE fees')
    if value['kind'] in ('unknown', 'executed_quote_ex_fee') and included:
        raise ValueError('ex-fee or unknown quote basis cannot include fees')
    if value['kind'] == 'unknown' and amount is not None:
        raise ValueError('unknown quote basis cannot assert a value')
    if amount is not None and amount < 0:
        raise ValueError('native traded quote amount must be nonnegative')
    cash = amount
    for fee in fees:
        if fee['amount'] is None or fee['currency'] is None:
            cash = None
        elif fee['currency'] != scope['base_currency'] and fee['component_id'] not in included:
            quote = _decimal(fee['quote_value'], nullable=True)
            if quote is None: cash = None
            elif cash is not None: cash += quote if buy else quote.copy_negate()
        elif fee['component_id'] in included and fee['quote_value'] is None:
            cash = None
    return cash


def _base_fee(fees, scope):
    if not fees or any(fee['amount'] is None or fee['currency'] is None for fee in fees):
        return None
    return sum((_decimal(fee['amount']) for fee in fees if fee['currency'] == scope['base_currency']), Decimal(0))


def _fill_refs(values, order_ids, seen):
    if type(values) is not list or not values or len(values) > MAX_ITEMS:
        raise ValueError('native fill references required')
    result = []
    for value in values:
        _closed(value, ('trade_id', 'order_id', 'source_ref'))
        _text(value['trade_id']); _text(value['order_id'])
        if value['order_id'] not in order_ids or value['trade_id'] in seen:
            raise ValueError('native fill identity was reused or changed order')
        if _ref(value['source_ref']) is None:
            raise ValueError('native fill source reference required')
        seen.add(value['trade_id']); result.append(deepcopy(value))
    return result


@dataclass(frozen=True, slots=True)
class SpotCashEvidence:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def build_spot_cash_evidence(*, scope, campaign_identity, entry_basis, fragments, residual, source_refs):
    value = _clone(dict(scope=scope, campaign_identity=campaign_identity, entry_basis=entry_basis,
                        fragments=fragments, residual=residual, source_refs=source_refs))
    scope = value['scope']
    _closed(scope, ('bot', 'mode', 'venue', 'account_scope', 'symbol', 'base_currency', 'quote_currency', 'direction'))
    if scope['bot'] not in ('SPOT', 'TREND') or scope['mode'] not in ('LIVE', 'SIM') or scope['direction'] != 'LONG':
        raise ValueError('explicit SPOT/TREND LONG domain required')
    for key in ('venue', 'symbol', 'base_currency', 'quote_currency'): _text(scope[key], maximum=160)
    _text(scope['account_scope'], nullable=True)
    if scope['base_currency'] == scope['quote_currency']: raise ValueError('distinct traded currencies required')
    identity = value['campaign_identity']
    _closed(identity, ('entry_id', 'buy_order_ids', 'buy_client_order_ids'))
    _text(identity['entry_id'])
    for key in ('buy_order_ids', 'buy_client_order_ids'):
        if type(identity[key]) is not list or len(set(identity[key])) != len(identity[key]):
            raise ValueError('unique original buy identities required')
        for item in identity[key]: _text(item)
    if not identity['buy_order_ids']: raise ValueError('original BUY order identity required')
    entry = value['entry_basis']
    _closed(entry, ('gross_base', 'received_base', 'quote_basis', 'fee_components', 'fill_refs'))
    entry['fee_components'] = _fees(entry['fee_components'], scope)
    seen_fee_ids = {fee['component_id'] for fee in entry['fee_components']}
    seen_fills = set()
    entry['fill_refs'] = _fill_refs(entry['fill_refs'], set(identity['buy_order_ids']), seen_fills)
    reasons = set()
    with localcontext() as arithmetic:
        arithmetic.prec = 512
        gross = _decimal(entry['gross_base'], nullable=True)
        received = _decimal(entry['received_base'], nullable=True)
        base_fee = _base_fee(entry['fee_components'], scope)
        if gross is not None and gross <= 0 or received is not None and received <= 0:
            raise ValueError('positive final entry quantities required')
        if None not in (gross, received, base_fee) and gross - base_fee != received:
            raise ValueError('original gross/net entry base conservation failed')
        denominator = _basis(entry['quote_basis'], entry['fee_components'], scope, buy=True)
        if denominator is not None and denominator <= 0: raise ValueError('positive original acquisition denominator required')
        if None in (gross, received, base_fee, denominator): reasons.add('entry_cash_basis_unknown')
        remaining, cash_total = received, Decimal(0)
        unique, sql_ids = {}, set()
        if type(value['fragments']) is not list or len(value['fragments']) > MAX_ITEMS:
            raise ValueError('bounded native cash fragments required')
        normalized = []
        for fragment in value['fragments']:
            _closed(fragment, ('fragment_id', 'entry_id', 'role', 'order_id', 'client_order_id',
                'base_filled', 'quote_basis', 'fee_components', 'before_base', 'after_base', 'fill_refs', 'booking'))
            key = _text(fragment['fragment_id'])
            if key in unique:
                if unique[key] != fragment: raise ValueError('native cash fragment conflicts')
                continue
            unique[key] = deepcopy(fragment)
            if fragment['entry_id'] != identity['entry_id'] or fragment['role'] not in (
                    'partial', 'terminal', 'recovery_partial', 'recovery_terminal'):
                raise ValueError('cash fragment leaves its original entry')
            _text(fragment['order_id']); _text(fragment['client_order_id'], nullable=True)
            fragment['fee_components'] = _fees(fragment['fee_components'], scope)
            for fee in fragment['fee_components']:
                if fee['component_id'] in seen_fee_ids:
                    raise ValueError('fee component reused across distinct cash effects')
                seen_fee_ids.add(fee['component_id'])
            fragment['fill_refs'] = _fill_refs(fragment['fill_refs'], {fragment['order_id']}, seen_fills)
            filled = _decimal(fragment['base_filled'], nullable=True)
            before = _decimal(fragment['before_base'], nullable=True)
            after = _decimal(fragment['after_base'], nullable=True)
            consumed_fee = _base_fee(fragment['fee_components'], scope)
            if filled is not None and filled <= 0 or after is not None and after < 0:
                raise ValueError('invalid native sold/residual quantity')
            if before is not None and remaining is not None and before != remaining:
                raise ValueError('unexplained topup or changed original inventory')
            if None not in (before, after, filled, consumed_fee) and before - filled - consumed_fee != after:
                raise ValueError('native sell plus signed base fee does not conserve inventory')
            if None in (before, after, filled, consumed_fee): reasons.add('fragment_quantity_unknown')
            remaining = after
            cash = _basis(fragment['quote_basis'], fragment['fee_components'], scope, buy=False)
            if cash is None: cash_total = None; reasons.add('fragment_quote_cash_unknown')
            elif cash_total is not None: cash_total += cash
            booking = fragment['booking']
            _closed(booking, ('trade_id', 'trade_sha256', 'wal_ref', 'sql_ref', 'clear_ref'))
            trade_id = booking['trade_id']
            if trade_id is not None:
                if type(trade_id) is not int or not 0 < trade_id < 2**63 or trade_id in sql_ids:
                    raise ValueError('native SQL cash identity duplicated or invalid')
                sql_ids.add(trade_id)
            if booking['trade_sha256'] is not None and (type(booking['trade_sha256']) is not str
                    or _HASH.fullmatch(booking['trade_sha256']) is None): raise ValueError('SQL trade digest required')
            refs = [_ref(booking[name]) for name in ('wal_ref', 'sql_ref', 'clear_ref')]
            if trade_id is None or booking['trade_sha256'] is None or any(ref is None for ref in refs):
                reasons.add('native_wal_sql_clear_chain_incomplete')
            normalized.append(fragment)
        value['fragments'] = normalized
        residual = value['residual']
        _closed(residual, ('remaining_base', 'disposition'))
        final = _decimal(residual['remaining_base'], nullable=True)
        if residual['disposition'] not in ('zero', 'held', 'dust', 'unknown'): raise ValueError('explicit residual disposition required')
        if final is not None and final < 0: raise ValueError('negative native residual')
        if final is not None and remaining is not None and final != remaining: raise ValueError('residual contradicts actual fragments')
        if final is None or final != 0 or residual['disposition'] != 'zero': reasons.add('residual_not_proven_zero')
        if not normalized or normalized[-1]['role'] not in ('terminal', 'recovery_terminal'): reasons.add('native_terminal_fragment_missing')
        value['source_refs'] = _refs(value['source_refs'])
        if not value['source_refs']: reasons.add('native_sources_missing')
        net = None if denominator is None or cash_total is None else cash_total - denominator
        target = dict(label_unit='quote_cash_return_bps', quote_currency=scope['quote_currency'],
            cash_policy_id='spot_native_signed_currency_cash_v1',
            denominator_basis='original_final_entry_acquisition_cost_in_quote_v1',
            original_acquisition_cost=None if denominator is None else _decimal_text(denominator),
            net_quote_cash=None if net is None else _decimal_text(net),
            exact_return_ratio=None if reasons or net is None else dict(
                numerator=_decimal_text(net), denominator=_decimal_text(denominator), scale='10000'))
    body = dict(schema_version=1, kind='spot_cash_evidence_v1', **value, target=target,
        data_status='unready' if reasons else 'internally_complete', unavailable_reasons=sorted(reasons),
        verification_flags=dict(_FLAGS))
    body['evidence_sha256'] = _hash(body)
    return SpotCashEvidence(_raw(_clone(body)))


def validate_spot_cash_evidence(value):
    original_bytes = value if type(value) is bytes else None
    if type(value) is bytes:
        if len(value) > MAX_BYTES: raise ValueError('spot cash byte budget exceeded')
        def unique(pairs):
            result = {}
            for key, item in pairs:
                if key in result: raise ValueError('duplicate spot object key')
                result[key] = item
            return result
        value = json.loads(value.decode('utf-8'), object_pairs_hook=unique)
    value = _clone(value)
    if original_bytes is not None and original_bytes != _raw(value):
        raise ValueError('noncanonical spot cash bytes')
    _closed(value, ('schema_version', 'kind', 'scope', 'campaign_identity', 'entry_basis', 'fragments',
        'residual', 'source_refs', 'target', 'data_status', 'unavailable_reasons', 'verification_flags', 'evidence_sha256'))
    if type(value['schema_version']) is not int or value['schema_version'] != 1 or value['kind'] != 'spot_cash_evidence_v1':
        raise ValueError('unsupported spot cash schema')
    result = build_spot_cash_evidence(**{key: value[key] for key in
        ('scope', 'campaign_identity', 'entry_basis', 'fragments', 'residual', 'source_refs')})
    if result.canonical_bytes != _raw(value):
        raise ValueError('spot cash digest, exact types, flags or derived data mismatch')
    return result
