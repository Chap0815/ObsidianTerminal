"""Bounded OPEN funding observation DATA; never account/source authority."""
import math
from copy import deepcopy

FIELD = 'futrend_open_funding_observation_v1'


def _number(value):
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError('finite original OPEN funding value required')
    return value


def _hash(value):
    return (type(value) is str and len(value) == 64
            and all(ch in '0123456789abcdef' for ch in value))


def validate_observation(value, *, funding_paid, entry_id=None, symbol=None):
    from trading.futrend_cash_batch_plan import canonical
    if (type(value) is not dict or set(value) != {'schema', 'status', 'source',
            'observed_interval_ms', 'facts_sha256', 'value_usdt', 'observed_contracts', 'entry_id', 'symbol', 'mode'}
            or type(value['schema']) is not int or value['schema'] != 1
            or value['status'] not in ('observed', 'estimated', 'unknown', 'stale')):
        raise ValueError('closed OPEN funding observation required')
    if (type(value['entry_id']) is not str or not value['entry_id']
            or len(value['entry_id'].encode('utf8')) > 256
            or type(value['symbol']) is not str or not value['symbol'].endswith('/USDT:USDT')
            or len(value['symbol'].encode('utf8')) > 256 or value['mode'] != 'LIVE'
            or entry_id is not None and value['entry_id'] != entry_id
            or symbol is not None and value['symbol'] != symbol):
        raise ValueError('exact original OPEN funding generation required')
    amount = _number(funding_paid)
    if canonical(value['value_usdt']) != canonical(amount):
        raise ValueError('OPEN observation differs from retained funding value')
    source, interval, digest = value['source'], value['observed_interval_ms'], value['facts_sha256']
    contracts = _number(value['observed_contracts'])
    if source == 'unknown':
        if interval is not None or digest is not None or contracts is not None:
            raise ValueError('unavailable source cannot carry invented observation facts')
    else:
        if (source not in ('native_history', 'legacy_history', 'legacy_estimate')
                or type(interval) is not list or len(interval) != 2
                or any(type(x) is not int for x in interval)
                or not 0 < interval[0] <= interval[1] < 2**63 or not _hash(digest)
                or contracts is None or contracts <= 0):
            raise ValueError('original bounded OPEN funding fact reference required')
    if value['status'] == 'unknown':
        if amount is not None or source != 'unknown':
            raise ValueError('unknown OPEN observation has no retained value or source')
    elif value['status'] == 'stale':
        if amount is None:
            raise ValueError('stale OPEN observation requires retained value')
    elif value['status'] == 'observed':
        if amount is None or source not in ('native_history', 'legacy_history'):
            raise ValueError('observed OPEN observation requires measured history')
    elif amount is None or source != 'legacy_estimate':
        raise ValueError('estimated OPEN observation requires original legacy model')
    canonical(value, 2048)
    return deepcopy(value)


def build_observation(row, result, *, symbol):
    """Bind actual collector DATA or mark an unchanged retained value stale."""
    if type(row) is not dict:
        raise ValueError('actual OPEN row required')
    if type(symbol) is not str or not symbol or '/' in symbol:
        raise ValueError('exact original OPEN funding symbol required')
    full_symbol = symbol + '/USDT:USDT'
    entry_id = row.get('entry_id')
    if type(entry_id) is not str or not entry_id or len(entry_id.encode('utf8')) > 256:
        raise ValueError('original OPEN funding entry id required')
    previous_value = _number(row.get('funding_paid'))
    previous = row.get(FIELD)
    if previous is not None:
        from trading.futrend_cash_batch_plan import canonical
        previous = validate_observation(previous, funding_paid=previous.get('value_usdt'),
                                        entry_id=entry_id, symbol=full_symbol)
        if canonical(previous['value_usdt']) != canonical(previous_value):
            previous = None  # Original value changed elsewhere; never relabel old evidence.
    if result is None:
        if previous_value is None:
            return dict(schema=1, entry_id=entry_id, symbol=full_symbol, mode='LIVE',
                        status='unknown', source='unknown', observed_interval_ms=None,
                        facts_sha256=None, value_usdt=None, observed_contracts=None)
        return dict(schema=1, entry_id=entry_id, symbol=full_symbol, mode='LIVE',
                    status='stale', source=previous['source'] if previous else 'unknown',
                    observed_interval_ms=deepcopy(previous['observed_interval_ms']) if previous else None,
                    facts_sha256=previous['facts_sha256'] if previous else None, value_usdt=previous_value,
                    observed_contracts=previous['observed_contracts'] if previous else None)
    if type(result) is not dict:
        raise ValueError('original OPEN source result required')
    kind = result.get('kind')
    if kind == 'open_private_funding_observation_v1':
        facts = result['funding']
        if type(facts) is not dict or facts.get('status') != 'complete':
            raise ValueError('complete native history DATA required')
        from hashlib import sha256
        from trading.position_funding import _raw
        digest = facts.get('facts_sha256')
        if not _hash(digest) or sha256(_raw({key: value for key, value in facts.items()
                if key != 'facts_sha256'}, 8 * 1024 * 1024)).hexdigest() != digest:
            raise ValueError('native OPEN funding facts digest mismatch')
        amount, source = _number(facts.get('total_cost_usdt')), 'native_history'
    elif kind == 'open_legacy_funding_observation_v1':
        resolution = result.get('resolution')
        if type(resolution) is not dict:
            raise ValueError('original legacy resolution required')
        source_map = {'private_account_payments': 'legacy_history',
                      'public_current_rate_schedule': 'legacy_estimate'}
        source = source_map.get(resolution.get('source'))
        amount, digest = _number(result.get('cost_usdt')), resolution.get('source_sha256')
    else:
        raise ValueError('unknown OPEN observation kind')
    value = dict(schema=1, entry_id=entry_id, symbol=full_symbol, mode='LIVE', status='estimated' if source == 'legacy_estimate' else 'observed',
        source=source, observed_interval_ms=deepcopy(result.get('observed_interval_ms')),
        facts_sha256=digest, value_usdt=amount, observed_contracts=_number(row.get('amount')))
    return validate_observation(value, funding_paid=amount, entry_id=entry_id, symbol=full_symbol)
