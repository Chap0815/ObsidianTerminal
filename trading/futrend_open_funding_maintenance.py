"""Bounded worker-side OPEN funding refresh, candidate pending review/integration."""
import math
import time


def advance_futrend_open_funding(host):
    from bot_utils.trade_state import TradeState
    from core.futures_bot_exits import _funding_refresh_active
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.original_runtime_capture import invoke_original

    _worker_wrapper(host)
    if type(host.state) is not TradeState:
        raise ValueError('actual FUTREND TradeState is required')
    interval = getattr(host, '_FUNDING_REFRESH_INTERVAL_SEC', None)
    if type(interval) not in (int, float) or not math.isfinite(interval) or interval <= 0:
        raise ValueError('original funding refresh interval is unavailable')
    rows = host.state.get_all()
    due = []
    for symbol, row in rows.items():
        if (type(symbol) is not str or type(row) is not dict
                or 'futures_physical_close_pending_v1' in row
                or 'futrend_open_funding_checkpoint_v1' in row):
            continue
        deadline = row.get('funding_next_check_at')
        if (type(deadline) in (int, float) and math.isfinite(deadline) and deadline > 0
                and not _funding_refresh_active(host, symbol, deadline)):
            due.append(symbol)
    if not due:
        return {'status': 'no_due_open_funding'}
    due.sort()
    cursor = getattr(host, '_futrend_open_funding_cursor', None)
    later = [symbol for symbol in due if type(cursor) is str and symbol > cursor]
    symbol = later[0] if later else due[0]
    host._futrend_open_funding_cursor = symbol
    row = rows[symbol]
    return invoke_original(host, 'private_open_funding_maintenance',
        {'symbol': symbol + '/USDT:USDT', 'row': row},
        _advance_futrend_open_funding_row, (host, symbol, row), {})


def _advance_futrend_open_funding_row(host, symbol, expected_row):
    """Process the actual selected no-carrier generation on the same worker."""
    from bot_utils.trade_state import TradeState, _CLAIM_FIELDS, _CLAIM_EXTRA_FIELDS
    from core.database import read_futrend_open_funding_claim_snapshot_db
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.futrend_cash_batch_plan import canonical
    from trading.futrend_open_funding_source import collect_open_private_funding
    from trading.futrend_open_funding_legacy import collect_open_legacy_funding
    from trading.futrend_open_funding_state import commit_open_funding
    from trading.futrend_open_funding_observation import build_observation
    from trading.futures_reduce_fill_ledger import runtime_scope

    _worker_wrapper(host)
    if (type(host.state) is not TradeState or type(symbol) is not str or not symbol or '/' in symbol
            or type(expected_row) is not dict or not expected_row.get('entry_id')
            or 'futures_physical_close_pending_v1' in expected_row
            or 'futrend_open_funding_checkpoint_v1' in expected_row):
        raise ValueError('actual selected OPEN funding generation required')
    interval = getattr(host, '_FUNDING_REFRESH_INTERVAL_SEC', None)
    if type(interval) not in (int, float) or not math.isfinite(interval) or interval <= 0:
        raise ValueError('original funding refresh interval is unavailable')
    keys = (_CLAIM_FIELDS | _CLAIM_EXTRA_FIELDS) - {'highest', 'last_price'}
    project = lambda value: {key: value[key] for key in keys if key in value}
    actual = host.state.get(symbol)
    if (type(actual) is not dict or canonical(project(actual)) != canonical(project(expected_row))
            or actual.get('entry_id') != expected_row['entry_id']):
        return {'status': 'open_funding_changed', 'symbol': symbol}
    row = expected_row
    scope = runtime_scope(host)
    from trading.original_close_capture import invoke_native_close_leaf, observe_native_close_call

    def read_snapshot(actual_row):
        return invoke_native_close_leaf('source.read_open_funding_snapshot',
            read_futrend_open_funding_claim_snapshot_db, (), dict(runtime_scope=scope, symbol=symbol,
                expected_row=actual_row,
                expected_claim_extra={key: actual_row[key] for key in _CLAIM_EXTRA_FIELDS if key in actual_row}))

    before = read_snapshot(row)
    try:
        if row.get('entry_position_identity_v1') is None:
            observation = observe_native_close_call('source.collect_open_legacy_funding',
                collect_open_legacy_funding, (host, symbol, row, before), {})
        else:
            observation = observe_native_close_call('source.collect_open_private_funding',
                collect_open_private_funding, (host, symbol, row, before), {})
    except Exception:
        if host._shutdown_event.is_set():
            return {'status': 'open_funding_stopped', 'symbol': symbol}
        observation = None
    if host._shutdown_event.is_set():
        return {'status': 'open_funding_stopped', 'symbol': symbol}
    current = host.state.get(symbol)
    if type(current) is not dict:
        return {'status': 'open_funding_changed', 'symbol': symbol}
    keys = (_CLAIM_FIELDS | _CLAIM_EXTRA_FIELDS) - {'highest', 'last_price'}
    project = lambda value: {key: value[key] for key in keys if key in value}
    if canonical(project(current)) != canonical(project(row)):
        return {'status': 'open_funding_changed', 'symbol': symbol}
    after = read_snapshot(current)
    if (after['claim_sha256'] != before['claim_sha256']
            or observation is not None and observation['claim_sha256'] != before['claim_sha256']):
        return {'status': 'open_funding_changed', 'symbol': symbol}
    next_check = time.time() + interval
    if not math.isfinite(next_check):
        raise ValueError('original funding schedule deadline unavailable')
    source_ref = None
    if observation is not None:
        from core.database import stage_original_open_source_body
        try:
            source_ref = stage_original_open_source_body(host, symbol, current, observation)
        except Exception:
            source_ref = None  # Funding refresh remains independent of optional retained source data.
    committed = commit_open_funding(host.state, symbol, expected_row=current,
        expected_claim_sha256=before['claim_sha256'],
        funding_paid=(None if observation is None else
                      observation['cost_usdt'] if observation['kind'] == 'open_legacy_funding_observation_v1'
                      else observation['funding']['total_cost_usdt']),
        next_check_at=next_check, runtime_scope=scope,
        observation=build_observation(current, observation, symbol=symbol), source_ref=source_ref)
    status = ('open_funding_source_pending' if observation is None else 'open_funding_refreshed')
    return {'status': status if committed else 'open_funding_mirror_pending', 'symbol': symbol}
