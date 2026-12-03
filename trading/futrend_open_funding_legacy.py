"""Legacy OPEN funding source using the original resolver and native worker clone."""
import math
from datetime import datetime, timezone


def collect_open_legacy_funding(host, symbol, row, snapshot):
    from trading.futrend_open_funding_economic_evidence import begin_original_collector, finish_original_collector
    begin_original_collector()
    from bot_utils.futures_order import futures_contract_size_or_none
    from bot_utils.futures_funding import fetch_or_estimate_funding, fetch_realized_funding
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
    from core.clock import availability_time_interval_ms
    from trading.futrend_cash_batch_plan import canonical
    from trading.futrend_cash_sources import _require_idle_thread_database
    from trading.futrend_cash_worker import acquire_worker_client, require_current_worker_request
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.original_close_capture import invoke_native_close_leaf
    from trading.position_cash_runtime import _clock_sample

    if (type(row) is not dict or row.get('entry_position_identity_v1') is not None
            or type(snapshot) is not dict
            or snapshot.get('kind') != 'original_futrend_open_funding_claim_snapshot_v1'
            or snapshot.get('scope') != runtime_scope(host)
            or type(symbol) is not str or not symbol or '/' in symbol
            or 'futures_physical_close_pending_v1' in row):
        raise ValueError('original legacy OPEN scope is unavailable')
    claim = snapshot.get('claim')
    if type(claim) is not dict or type(claim.get('extra_json')) is not dict:
        raise ValueError('actual legacy claim unavailable')
    ignored = {'highest', 'last_price'}
    expected = {key: row[key] for key in _CLAIM_EXTRA_FIELDS if key in row and key not in ignored}
    actual = {key: value for key, value in claim['extra_json'].items() if key not in ignored}
    if ('funding_next_check_at' not in actual and 'futrend_open_funding_revision' not in actual
            and 'futrend_open_funding_revision' not in expected):
        expected.pop('funding_next_check_at', None)
    bases = {'buy_price': row.get('buy_price') if row.get('buy_price') is not None else row.get('buy'),
             'buy_time': row.get('buy_time'), 'amount': row.get('amount'),
             'invested_usdt': row.get('invested_usdt'), 'leverage': row.get('leverage'),
             'position_type': row.get('position_type')}
    if canonical(expected) != canonical(actual) or any(claim.get(k) != v for k, v in bases.items()):
        raise ValueError('legacy economic claim preimage differs')
    full = symbol + '/USDT:USDT'
    binding = acquire_worker_client(host, full)
    require_current_worker_request(host, binding)
    _require_idle_thread_database()
    size = futures_contract_size_or_none(binding.client, full)
    original = row.get('original_amount', row.get('amount'))
    entry, leverage = row.get('buy'), row.get('leverage')
    for value in (original, entry, leverage, size):
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError('legacy whole-position basis unavailable')
    notional = original * size * entry
    if not math.isfinite(notional) or notional <= 0:
        raise ValueError('legacy whole-position notional unavailable')
    def exchange_interval():
        return invoke_native_close_leaf('clock.availability_time_interval_ms',
            availability_time_interval_ms, (), {})

    first = _clock_sample(exchange_interval)
    cutoff = datetime.fromtimestamp(first[0] / 1000, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    worker_binding = (host, binding)
    resolution = {}
    if row.get('entry_funding_window_unverified') is True:
        result = fetch_realized_funding(binding.client, full, row.get('buy_time'),
            until_time_str=cutoff, notional_usdt=notional, _history_evidence=resolution,
            _expected_position_type=row.get('position_type'), _open_worker_binding=worker_binding)
    else:
        current = row.get('funding_paid')
        if type(current) not in (int, float) or not math.isfinite(current):
            current = None
        result = fetch_or_estimate_funding(binding.client, full, row.get('buy_time'),
            notional_usdt=notional, pos_type=row.get('position_type'),
            fallback_state_value=current, until_time_str=cutoff,
            _resolution_evidence=resolution, _open_worker_binding=worker_binding)
    require_current_worker_request(host, binding)
    _require_idle_thread_database()
    last = _clock_sample(exchange_interval)
    if last[2] < first[3] or last[1] < first[0]:
        raise ValueError('legacy funding observation clock regressed')
    if (type(result) not in (int, float) or not math.isfinite(result)
            or resolution.get('source') not in ('private_account_payments', 'public_current_rate_schedule')):
        return None
    source_value = dict(schema=1, kind='open_legacy_funding_observation_v1', scope=snapshot['scope'],
        claim_sha256=snapshot['claim_sha256'], whole_notional_usdt=notional,
        observed_interval_ms=[first[0], last[1]], resolution=resolution, cost_usdt=result)
    return finish_original_collector(host, symbol, row, snapshot, source_value)
