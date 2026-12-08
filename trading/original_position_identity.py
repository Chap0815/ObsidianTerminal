"""Bound a positive native MEXC order position ID without claiming ownership.

The native create/update timestamps are an order interval, not an exact fill
time. Hashes check consistency; neither source authority nor an exclusive
position lifetime follows from this original entry projection.
"""
from __future__ import annotations

import hashlib
import json
import math
import re

STATE_FIELD = 'entry_position_identity_v1'
SUBMISSION_FIELD = 'entry_position_submission_v1'
MEXC_OBSERVATION_FIELD = 'mexc_entry_position_observation_v1'
_KIND = 'original_futrend_entry_position_identity_v1'
_OBS_KIND = 'original_futrend_order_position_observation_v1'
_BASIS = 'native_order_create_update_interval_v1'
_SOURCES = {'original_order', 'validated_order_refresh', 'mexc_exact_cid_lookup'}
_OBS = frozenset(('schema_version', 'kind', 'symbol', 'native_symbol', 'position_side',
    'position_id', 'order_id', 'client_order_id', 'filled_contracts',
    'execution_lower_ms', 'execution_upper_ms', 'observation_basis',
    'observation_source', 'observation_sha256'))
_WINDOW = {'submission_lower_ms', 'fill_observed_upper_ms', 'submission_monotonic_ns',
           'fill_observed_monotonic_ns', 'submission_observation_basis'}
_FIELDS = _OBS | _WINDOW | {'venue', 'market_type', 'entry_id', 'contract_size', 'identity_sha256',
                           'source_authority_verified', 'position_lifetime_exclusive_verified'}
_SAMPLE = {'schema_version', 'kind', 'lower_ms', 'upper_ms', 'monotonic_before_ns',
           'monotonic_after_ns', 'clock_bound_kind'}


def _canonical(value):
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                     allow_nan=False).encode('utf8')
    if len(raw) > 8192:
        raise ValueError('entry position identity byte budget exceeded')
    return raw


def _digest(value):
    return hashlib.sha256(_canonical(value)).hexdigest()


def _text(value):
    if type(value) is int and 0 < value < 2**63:
        return str(value)
    if (type(value) is not str or not 0 < len(value) <= 256 or value != value.strip()
            or any(ord(char) < 33 or ord(char) > 126 for char in value)):
        raise ValueError('invalid entry position identity text')
    return value


def _integer(value):
    if type(value) is str and re.fullmatch(r'[1-9][0-9]{0,18}', value):
        value = int(value)
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError('invalid native positive integer')
    return value


def _positive(value):
    if type(value) not in (int, float):
        raise ValueError('entry position quantity must be native numeric')
    try:
        result = float(value)
    except OverflowError as error:
        raise ValueError('entry position quantity overflow') from error
    if not math.isfinite(result) or result <= 0:
        raise ValueError('invalid entry position quantity')
    return result


def _native_number(value):
    if type(value) is str:
        if len(value) > 64 or not re.fullmatch(r'[0-9]+(?:\.[0-9]+)?', value):
            raise ValueError('invalid native decimal quantity')
        value = float(value)
    return _positive(value)


def _same(left, right):
    return math.isclose(left, right, rel_tol=1e-12, abs_tol=0.)


def _validate_symbols(symbol, native_symbol):
    if (type(symbol) is not str or not re.fullmatch(r'[A-Z0-9]{1,32}/USDT:USDT', symbol)
            or type(native_symbol) is not str or not re.fullmatch(r'[A-Z0-9_]{1,128}', native_symbol)):
        raise ValueError('invalid entry position market identity')


def _observation(value, *, kind=_OBS_KIND, position_side='LONG'):
    if (type(value) is not dict or any(type(key) is not str for key in value) or set(value) != _OBS
            or any(type(item) not in (str, int, float, bool) for item in value.values())):
        raise ValueError('invalid original entry observation shape')
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['kind'] != kind or value['position_side'] != position_side
            or value['observation_basis'] != _BASIS or value['observation_source'] not in _SOURCES):
        raise ValueError('invalid original entry observation version')
    _validate_symbols(value['symbol'], value['native_symbol'])
    if type(value['position_id']) is not str or str(_integer(value['position_id'])) != value['position_id']:
        raise ValueError('original entry PID must be lossless canonical positive text')
    for key in ('order_id', 'client_order_id'):
        if type(value[key]) is not str or _text(value[key]) != value[key]:
            raise ValueError('original entry order identity is not canonical text')
    _positive(value['filled_contracts'])
    if (type(value['execution_lower_ms']) is not int or type(value['execution_upper_ms']) is not int
            or not 0 < value['execution_lower_ms'] <= value['execution_upper_ms'] < 2**63):
        raise ValueError('invalid native order execution interval')
    if value['observation_sha256'] != _digest({key: item for key, item in value.items()
                                              if key != 'observation_sha256'}):
        raise ValueError('original entry observation digest mismatch')
    return json.loads(_canonical(value))


def normalize_entry_position_submission(value):
    """Validate one actual interval sample, without inventing clock authority."""
    if (type(value) is not dict or any(type(key) is not str for key in value) or set(value) != _SAMPLE
            or any(type(item) not in (str, int) for item in value.values())
            or any(type(value[key]) is not int for key in ('schema_version', 'lower_ms', 'upper_ms',
                       'monotonic_before_ns', 'monotonic_after_ns'))
            or value['schema_version'] != 1 or value['kind'] != 'original_entry_position_submission_v1'
            or value['clock_bound_kind'] != 'exchange_rtt_interval_v1'
            or not 0 < value['lower_ms'] <= value['upper_ms'] < 2**63
            or not 0 <= value['monotonic_before_ns'] <= value['monotonic_after_ns'] < 2**63):
        raise ValueError('invalid measured original entry submission interval')
    return json.loads(_canonical(value))


def extract_entry_position_observation(order, *, symbol, native_symbol, expected_order_id,
        expected_client_id, filled_contracts, original_order=None, source='original_order'):
    return _extract_entry_position_observation(order, symbol=symbol, native_symbol=native_symbol,
        expected_order_id=expected_order_id, expected_client_id=expected_client_id,
        filled_contracts=filled_contracts, original_order=original_order, source=source,
        kind=_OBS_KIND, position_side='LONG')


def _extract_entry_position_observation(order, *, symbol, native_symbol, expected_order_id,
        expected_client_id, filled_contracts, source, kind, position_side, original_order=None):
    """Return only a complete native order projection; uncertain input stays None.

    Refresh callers must first perform their existing order-conflict check.
    Exact CID callers must establish the actual native MEXC lookup succeeded.
    This additionally prevents a new PID from replacing a positive original PID.
    No order object or caller-supplied facts are mutated.
    """
    try:
        _validate_symbols(symbol, native_symbol)
        if (type(order) is not dict or type(order.get('info')) is not dict
                or type(source) is not str or source not in _SOURCES
                or source == 'validated_order_refresh' and type(original_order) is not dict
                or source == 'mexc_exact_cid_lookup' and original_order is not None):
            return None
        raw_cid_result = source == 'mexc_exact_cid_lookup'
        side = order.get('side')
        action, native_action = ('buy', 1) if position_side == 'LONG' else ('sell', 3)
        if raw_cid_result:
            opened = _integer(side) == native_action
        else:
            # Pinned MEXC CCXT passes the short-open code through as text.
            opened = type(side) is str and (side == action or (
                kind == MEXC_OBSERVATION_FIELD and side == str(native_action)))
        info = order['info']
        oid, cid = _text(expected_order_id), _text(expected_client_id)
        actual = _positive(filled_contracts)
        pid = str(_integer(info.get('positionId')))
        if (type(order.get('symbol')) is not str or order['symbol'] != symbol
                or type(info.get('symbol')) is not str or info['symbol'] != native_symbol
                or not opened
                or type(order.get('status')) is not str or _integer(info.get('side')) != native_action
                or _text(order.get('id', order.get('orderId'))) != oid
                or _text(info.get('orderId')) != oid or _text(info.get('externalOid')) != cid
                or ('clientOrderId' in order and order['clientOrderId'] is not None
                    and _text(order['clientOrderId']) != cid)):
            return None
        if (order.get('reduceOnly') is not None and order['reduceOnly'] is not False
                or order.get('positionSide') is not None
                   and (type(order['positionSide']) is not str
                        or order['positionSide'] not in (position_side, position_side.lower(), 'BOTH', 'both'))):
            return None
        if (kind == MEXC_OBSERVATION_FIELD and info.get('positionType') is not None
                and _integer(info['positionType']) != (1 if position_side == 'LONG' else 2)):
            return None
        native_filled, native_requested = _native_number(info.get('dealVol')), _native_number(info.get('vol'))
        if (not _same(_native_number(order.get('filled')), actual) or not _same(native_filled, actual)
                or native_filled > native_requested and not _same(native_filled, native_requested)
                or 'amount' in order and order['amount'] is not None
                   and not _same(_native_number(order['amount']), native_requested)):
            return None
        state = _integer(info.get('state'))
        if ((state == 3 and (order.get('status') != 'closed' or not _same(native_filled, native_requested)))
                or (state == 4 and order.get('status') not in ('canceled', 'cancelled'))
                or state not in (3, 4)):
            return None
        lower, upper = _integer(info.get('createTime')), _integer(info.get('updateTime'))
        if lower > upper:
            return None
        for key, expected in (('timestamp', lower), ('lastUpdateTimestamp', upper)):
            if key in order and order[key] is not None and _integer(order[key]) != expected:
                return None
        if order.get('lastTradeTimestamp') is not None and not lower <= _integer(order['lastTradeTimestamp']) <= upper:
            return None
        if original_order is not None:
            if type(original_order) is not dict or type(original_order.get('info')) is not dict:
                return None
            previous = original_order['info']
            if previous.get('side') is not None and _integer(previous['side']) != native_action:
                return None
            for key, expected in (('orderId', oid), ('externalOid', cid), ('symbol', native_symbol)):
                if key in previous and previous[key] is not None and _text(previous[key]) != expected:
                    return None
            previous_pid = previous.get('positionId')
            absent = (previous_pid is None or type(previous_pid) is int and previous_pid == 0
                      or type(previous_pid) is str and previous_pid == '0')
            if not absent:
                if str(_integer(previous_pid)) != pid:
                    return None
        result = dict(schema_version=1, kind=kind, symbol=symbol, native_symbol=native_symbol,
            position_side=position_side, position_id=pid, order_id=oid, client_order_id=cid,
            filled_contracts=actual, execution_lower_ms=lower, execution_upper_ms=upper,
            observation_basis=_BASIS, observation_source=source)
        result['observation_sha256'] = _digest(result)
        return _observation(result, kind=kind, position_side=position_side)
    except (ValueError, TypeError, OverflowError, UnicodeError):
        return None


def record_mexc_entry_position_observation(exchange, symbol, order, row, *, original_order=None, lookup_status=None):
    """Attach a native order observation only to an identified filled opening."""
    side = row.get('position_type')
    if (getattr(exchange, 'id', None) != 'mexc' or side not in ('LONG', 'SHORT')
            or type(order) is not dict or order.get('_bot_recovery_conflict') is True):
        return
    if lookup_status is None and '_bot_mexc_exact_entry_envelope' in order:
        lookup_status = {'mexc_exact_entry_envelope': order['_bot_mexc_exact_entry_envelope']}
    if lookup_status is not None and lookup_status.get('mexc_exact_entry_envelope') is not True:
        return
    try:
        market = exchange.market(symbol)
    except Exception:
        return
    if (type(market) is not dict or market.get('symbol') != symbol or market.get('swap') is not True
            or market.get('linear') is not True or market.get('settle') != 'USDT'):
        return
    source = 'original_order'
    if lookup_status is not None:
        source = 'mexc_exact_cid_lookup'
    elif type(original_order) is dict and type(original_order.get('info')) is dict:
        source = 'validated_order_refresh'
    else:
        original_order = None
    observation = _extract_entry_position_observation(order, symbol=symbol, native_symbol=market.get('id'),
        expected_order_id=row.get('futures_entry_order_id'), expected_client_id=row.get('futures_entry_client_order_id'),
        filled_contracts=row.get('original_amount'), kind=MEXC_OBSERVATION_FIELD, position_side=side,
        source=source, original_order=original_order)
    if observation is not None:
        row[MEXC_OBSERVATION_FIELD] = observation


def normalize_mexc_entry_position_observation(value, *, row, symbol):
    side = row.get('position_type')
    if side not in ('LONG', 'SHORT'):
        raise ValueError('invalid MEXC opening side')
    observation = _observation(value, kind=MEXC_OBSERVATION_FIELD, position_side=side)
    if (observation['symbol'] != symbol
            or observation['order_id'] != _text(row.get('futures_entry_order_id'))
            or observation['client_order_id'] != _text(row.get('futures_entry_client_order_id'))
            or not _same(observation['filled_contracts'], _positive(row.get('original_amount')))):
        raise ValueError('MEXC opening observation conflicts with its position row')
    return observation


def build_mexc_position_cash_identity(row, *, bot_name, symbol, contract_size):
    """Bind the observed opening to the local generation and its contract unit."""
    observation = normalize_mexc_entry_position_observation(row.get(MEXC_OBSERVATION_FIELD), row=row, symbol=symbol)
    if bot_name not in ('FUTURES', 'CROSS'):
        raise ValueError('MEXC cash identity requires its original bot')
    identity = dict(bot_name=bot_name, entry_id=_text(row.get('entry_id')),
                    contract_size=_positive(contract_size), observation=observation)
    return {**identity, 'identity_sha256': _digest(identity)}


def normalize_mexc_position_cash_identity(value, *, entry_id, symbol):
    if type(value) is not dict or set(value) != {'bot_name', 'entry_id', 'contract_size', 'observation', 'identity_sha256'}:
        raise ValueError('invalid MEXC position cash identity shape')
    observation = value['observation']
    if type(observation) is not dict or value['entry_id'] != entry_id:
        raise ValueError('invalid MEXC position cash entry')
    canonical = build_mexc_position_cash_identity(dict(entry_id=entry_id,
        position_type=observation.get('position_side'), original_amount=observation.get('filled_contracts'),
        futures_entry_order_id=observation.get('order_id'), futures_entry_client_order_id=observation.get('client_order_id'),
        **{MEXC_OBSERVATION_FIELD: observation}), bot_name=value['bot_name'], symbol=symbol,
        contract_size=value['contract_size'])
    if canonical != value:
        raise ValueError('MEXC position cash identity digest mismatch')
    return canonical


def build_entry_position_identity(observation, *, entry_id, venue='mexc', contract_size,
                                  submission_observation=None, fill_observation=None):
    """Bind the observed native order to this original filled entry generation."""
    original = _observation(observation)
    if type(venue) is not str or venue != 'mexc' or type(entry_id) is not str:
        raise ValueError('original entry PID projection is MEXC-specific')
    result = {**original, 'kind': _KIND, 'entry_id': _text(entry_id), 'venue': venue,
        'market_type': 'swap', 'contract_size': _positive(contract_size),
        'source_authority_verified': False, 'position_lifetime_exclusive_verified': False}
    window = {key: None for key in _WINDOW}
    if submission_observation is not None and fill_observation is not None:
        submitted = normalize_entry_position_submission(submission_observation)
        observed = normalize_entry_position_submission(fill_observation)
        if (submitted['monotonic_after_ns'] <= observed['monotonic_before_ns']
                and submitted['lower_ms'] <= observed['upper_ms']):
            window.update(submission_lower_ms=submitted['lower_ms'], fill_observed_upper_ms=observed['upper_ms'],
                submission_monotonic_ns=submitted['monotonic_before_ns'],
                fill_observed_monotonic_ns=observed['monotonic_after_ns'],
                submission_observation_basis='same_invocation_exchange_rtt_interval_v1')
    result.update(window)
    result['identity_sha256'] = _digest(result)
    return normalize_entry_position_identity(result)


def normalize_entry_position_identity(value, **expected):
    """Validate a retained binding; never upgrade a legacy row or a partial PID."""
    if (type(value) is not dict or any(type(key) is not str for key in value) or set(value) != _FIELDS
            or any(item is not None and type(item) not in (str, int, float, bool) for item in value.values())):
        raise ValueError('invalid original entry position identity shape')
    if (value['kind'] != _KIND or value['venue'] != 'mexc' or value['market_type'] != 'swap'
            or value['source_authority_verified'] is not False
            or value['position_lifetime_exclusive_verified'] is not False):
        raise ValueError('invalid original entry position identity authority')
    if type(value['entry_id']) is not str:
        raise ValueError('entry position generation must be original text')
    _text(value['entry_id'])
    _positive(value['contract_size'])
    if not all(value[key] is None for key in _WINDOW):
        if (any(type(value[key]) is not int for key in _WINDOW - {'submission_observation_basis'})
                or not 0 < value['submission_lower_ms'] <= value['fill_observed_upper_ms'] < 2**63
                or not 0 <= value['submission_monotonic_ns'] <= value['fill_observed_monotonic_ns'] < 2**63
                or value['submission_observation_basis'] != 'same_invocation_exchange_rtt_interval_v1'):
            raise ValueError('invalid original submit-to-fill observation window')
    projection = {key: value[key] for key in _OBS}
    projection['kind'] = _OBS_KIND
    _observation(projection)
    if value['observation_source'] == 'mexc_exact_cid_lookup':
        lower = value['submission_lower_ms']
        upper = value['fill_observed_upper_ms']
        if (lower is None or upper is None or not lower <= value['execution_lower_ms']
                <= value['execution_upper_ms'] <= upper):
            raise ValueError('exact CID identity requires its original submit-to-fill interval')
    if value['identity_sha256'] != _digest({key: item for key, item in value.items() if key != 'identity_sha256'}):
        raise ValueError('original entry position identity digest mismatch')
    allowed = {'entry_id', 'symbol', 'native_symbol', 'position_side', 'filled_contracts',
               'contract_size', 'order_id', 'client_order_id', 'venue'}
    if set(expected) - allowed:
        raise ValueError('unsupported original entry identity binding')
    for key, item in expected.items():
        if key in ('filled_contracts', 'contract_size'):
            matches = _same(_positive(value[key]), _positive(item))
        else:
            matches = type(item) is str and value[key] == item
        if not matches:
            raise ValueError('original entry position identity differs from ' + key)
    return json.loads(_canonical(value))
