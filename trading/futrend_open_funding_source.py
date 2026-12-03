"""Candidate: native private OPEN funding observation, never a cash authority.

The caller must take real SQL snapshots before and after collection and perform
an atomic State/SQL CAS before using this result. Legacy uses a distinct adapter.
"""
import math
from types import MethodType


def collect_open_private_funding(host, symbol, row, snapshot):
    from trading.futrend_open_funding_economic_evidence import begin_original_collector, finish_original_collector
    begin_original_collector()
    from bot_utils.api_budget import try_consume_api_call, record_api_error
    from bot_utils.futures_order import futures_contract_size_or_none
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
    from trading.futrend_cash_batch_plan import canonical
    from bot_utils.futures_funding import _utc_ms_or_none, funding_amount_is_plausible
    from core.clock import availability_time_interval_ms
    from trading.futrend_cash_sources import _require_idle_thread_database
    from trading.futrend_cash_worker import acquire_worker_client, require_current_worker_request
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.original_close_capture import invoke_native_close_leaf, observe_native_close_call
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.position_cash_runtime import _clock_sample, _monotonic_ns, MAX_REQUESTS, MAX_SECONDS
    from trading.position_funding import collect_position_funding, LEAF_ROLE

    if (type(row) is not dict or type(symbol) is not str or not symbol or '/' in symbol
            or type(snapshot) is not dict
            or snapshot.get('kind') != 'original_futrend_open_funding_claim_snapshot_v1'
            or snapshot.get('scope') != runtime_scope(host)
            or snapshot.get('row', {}).get('entry_id') != row.get('entry_id')
            or 'futures_physical_close_pending_v1' in row):
        raise ValueError('actual OPEN claim or runtime scope unavailable')
    claim = snapshot.get('claim')
    if type(claim) is not dict or type(claim.get('extra_json')) is not dict:
        raise ValueError('actual OPEN registry claim unavailable')
    ignored = {'highest', 'last_price'}
    expected_extra = {key: row[key] for key in _CLAIM_EXTRA_FIELDS if key in row and key not in ignored}
    actual_extra = {key: value for key, value in claim['extra_json'].items() if key not in ignored}
    if ('funding_next_check_at' not in actual_extra and 'futrend_open_funding_revision' not in actual_extra
            and 'futrend_open_funding_revision' not in expected_extra):
        expected_extra.pop('funding_next_check_at', None)
    bases = {'buy_price': row.get('buy_price') if row.get('buy_price') is not None else row.get('buy'),
             'buy_time': row.get('buy_time'), 'amount': row.get('amount'),
             'invested_usdt': row.get('invested_usdt'), 'leverage': row.get('leverage'),
             'position_type': row.get('position_type')}
    if (canonical(expected_extra) != canonical(actual_extra)
            or any(claim.get(key) != value for key, value in bases.items())):
        raise ValueError('actual OPEN claim differs from economic row preimage')
    full = symbol + '/USDT:USDT'
    binding = acquire_worker_client(host, full)
    size = futures_contract_size_or_none(binding.client, full)
    if size is None:
        raise ValueError('actual warm contract size unavailable')
    identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
        entry_id=row.get('entry_id'), symbol=full, position_side=row.get('position_type'),
        contract_size=size)
    if row.get('entry_contract_size') is not None:
        normalize_entry_position_identity(identity, contract_size=row['entry_contract_size'])
    if identity['submission_lower_ms'] is None or identity['fill_observed_upper_ms'] is None:
        raise ValueError('native entry observation window unavailable')
    original = row.get('original_amount', row.get('amount'))
    entry, leverage = row.get('buy'), row.get('leverage')
    for value in (original, entry, leverage, size):
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError('original whole-position notional unavailable')
    notional = original * size * entry
    if not math.isfinite(notional) or notional <= 0:
        raise ValueError('original whole-position notional is not finite')
    start = _utc_ms_or_none(row.get('buy_time'))
    if type(start) is not int or start <= 0:
        raise ValueError('original opening time unavailable')
    def exchange_interval():
        return invoke_native_close_leaf('clock.availability_time_interval_ms',
            availability_time_interval_ms, (), {})

    first = _clock_sample(exchange_interval)
    end = first[0]
    if end < start:
        raise ValueError('exchange observation predates opening')
    requests = 0
    last = first[3]

    def check():
        nonlocal last
        now = _monotonic_ns()
        if (host._shutdown_event.is_set() or type(now) is not int or now < last
                or now - first[2] > MAX_SECONDS * 1_000_000_000):
            raise ValueError('OPEN funding worker stopped or timed out')
        last = now

    def consume(endpoint, **kwargs):
        nonlocal requests
        check()
        if endpoint != 'fetch_funding_history' or kwargs != {'return_reservation': True}:
            raise ValueError('unexpected funding admission')
        if requests >= MAX_REQUESTS:
            return False
        requests += 1
        return observe_native_close_call('service.try_consume_api_call',
            try_consume_api_call, (endpoint,), kwargs)

    def error(endpoint, reservation):
        if endpoint != 'fetch_funding_history':
            raise ValueError('unexpected funding error endpoint')
        return observe_native_close_call('service.record_api_error',
            record_api_error, (endpoint, reservation), {})

    def leaf(role, target, args, kwargs):
        check()
        require_current_worker_request(host, binding)
        _require_idle_thread_database()
        if (role != LEAF_ROLE or type(target) is not MethodType
                or target.__self__ is not binding.client
                or target.__func__ is not binding.client.request.__func__):
            raise ValueError('funding request is not the actual worker clone')
        from trading.futrend_open_funding_native_origin import before_native_open_funding, after_native_open_funding
        native = before_native_open_funding(host, binding, 'request', target)
        result = invoke_native_close_leaf(role, target, args, kwargs)
        after_native_open_funding(host, binding, 'request', target, native)
        check()
        require_current_worker_request(host, binding)
        _require_idle_thread_database()
        return result

    check()
    facts = collect_position_funding(binding.client, full, position_id=identity['position_id'],
        position_type=row['position_type'], since_ms=start, until_ms=end,
        consume_call=consume, record_error=error, invoke_leaf=leaf)
    check()
    last_sample = _clock_sample(exchange_interval)
    if last_sample[2] < first[3] or last_sample[1] < first[0]:
        raise ValueError('OPEN funding observation clock regressed')
    check()
    if facts is None or facts.get('status') != 'complete':
        return None
    cost = facts.get('total_cost_usdt')
    if type(cost) not in (int, float) or not math.isfinite(cost) or not funding_amount_is_plausible(cost, notional):
        raise ValueError('measured private funding is not plausible for whole position')
    source_value = dict(schema=1, kind='open_private_funding_observation_v1',
        scope=snapshot['scope'], claim_sha256=snapshot['claim_sha256'],
        entry_identity_sha256=identity['identity_sha256'], whole_notional_usdt=notional,
        observed_interval_ms=[first[0], last_sample[1]], funding=facts)
    return finish_original_collector(host, symbol, row, snapshot, source_value)
