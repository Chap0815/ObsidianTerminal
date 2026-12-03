"""Closed economic restore DATA; no Actor, SQL writer or source authority."""
import copy
import math

FLAG = 'futrend_open_source_recovery_unverified_v1'
FIELD = 'futrend_open_source_body_ref_v1'


class RetainedEconomicBodyStale(ValueError):
    """Valid original body DATA no longer matches the actual row observation."""


def project_economic_claim_data(row, extra, *, symbol, entry_id, runtime_scope):
    """Project original claim bytes as DATA, without minting source authority."""
    from trading.futrend_cash_batch_plan import canonical
    from trading.futrend_open_funding_observation import validate_observation
    if type(row) is not dict or type(extra) is not dict or row.get('bot_name') != 'FUTREND':
        raise ValueError('original FUTREND claim required')
    if (type(runtime_scope) is not dict or set(runtime_scope) != {'bot','mode','venue','account_scope'}
            or runtime_scope['bot'] != 'FUTREND' or runtime_scope['mode'] != 'LIVE'
            or runtime_scope['venue'] != 'mexc' or type(runtime_scope['account_scope']) is not str
            or len(runtime_scope['account_scope']) != 64
            or any(c not in '0123456789abcdef' for c in runtime_scope['account_scope'])):
        raise ValueError('exact FUTREND LIVE runtime scope required')
    result = {}
    if 'funding_paid' in extra:
        amount = extra['funding_paid']
        if amount is not None and (type(amount) not in (int,float) or not math.isfinite(amount)):
            raise ValueError('claim funding is not finite')
        result['funding_paid'] = amount
    names = ('funding_next_check_at','futrend_open_funding_revision',
             'futrend_open_funding_observation_v1',FIELD,FLAG)
    if FLAG in extra:
        if extra[FLAG] is not True:
            raise ValueError('invalid OPEN source recovery status')
        result[FLAG] = True
    # Original legacy claims can contain only the scheduled refresh deadline;
    # that is not a native observation or an invented funding revision.
    source_keys = ('futrend_open_funding_revision','futrend_open_funding_observation_v1',FIELD)
    if not any(key in extra for key in source_keys):
        if 'funding_next_check_at' in extra:
            deadline = extra['funding_next_check_at']
            if type(deadline) not in (int,float) or not math.isfinite(deadline) or deadline <= 0:
                raise ValueError('actual legacy OPEN funding schedule invalid')
            result['funding_next_check_at'] = deadline
        return result
    revision = extra.get('futrend_open_funding_revision')
    if type(revision) is not int or not 1 <= revision < 2**63:
        raise ValueError('actual OPEN funding revision unavailable')
    deadline = extra.get('funding_next_check_at')
    if type(deadline) not in (int,float) or not math.isfinite(deadline) or deadline <= 0:
        raise ValueError('actual OPEN funding schedule unavailable')
    observation = validate_observation(extra.get('futrend_open_funding_observation_v1'),
        funding_paid=extra.get('futrend_open_funding_observation_v1', {}).get('value_usdt'),
        entry_id=entry_id, symbol=symbol+'/USDT:USDT')
    reference = extra.get(FIELD)
    if reference is not None:
        if (type(reference) is not dict or set(reference) != {'schema','body_sha256','scope','symbol','entry_id','revision'}
                or type(reference['schema']) is not int or reference['schema'] != 1
                or type(reference['body_sha256']) is not str or len(reference['body_sha256']) != 64
                or any(c not in '0123456789abcdef' for c in reference['body_sha256'])
                or type(reference['scope']) is not dict
                or set(reference['scope']) != {'bot','mode','venue','account_scope'}
                or reference['scope']['bot'] != 'FUTREND' or reference['scope']['mode'] != 'LIVE'
                or reference['scope']['venue'] != 'mexc'
                or type(reference['scope']['account_scope']) is not str
                or len(reference['scope']['account_scope']) != 64
                or reference['symbol'] != symbol or reference['entry_id'] != entry_id
                or type(reference['revision']) is not int or reference['revision'] != revision
                or canonical(reference['scope']) != canonical(runtime_scope)):
            raise ValueError('actual OPEN source reference is malformed or foreign')
    for key in names:
        if key in extra:
            result[key] = copy.deepcopy(extra[key])
    canonical(result, 4096)
    return result

