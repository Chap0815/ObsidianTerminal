"""Actual FUTREND universe, closed-bar and recovery flows with explicit services.

Runtime consumes these same bodies. Offline services supply original I/O;
this module owns no state, retry implementation or persistence authority.
"""
from __future__ import annotations

from trading.original_recovery_capture import (
    observe_native_recovery_call as _recovery_call,
    invoke_native_recovery_leaf as _recovery_leaf,
    resolve_native_recovery_attribute as _recovery_attr,
    observe_native_recovery_context as _recovery_context,
    resolve_native_recovery_imports as _recovery_imports,
)
import math
from typing import Dict, List, Optional, Tuple
from trading.safe_numeric import parse_ohlcv_closes

def futrend_bars_needed(p) -> int:
    return max(p.sma_slow, p.cross_slow, p.sma_fast, p.cross_fast) + 60

def handle_futrend_exit_recovery_gate(host, services, base: str, d: dict) -> bool:
    """Handle recovery/conflict state before any FUTREND exit action."""
    if d.get('accounting_pending_partials') and (d.get('accounting_pending') or d.get('accounting_already_booked')):
        _recovery_call('host._retry_pending_partial_accounting', host._retry_pending_partial_accounting, (base, d,), {})
        fresh = _recovery_call('state.get', _recovery_attr('resolve.host.state', host, 'state').get, (base,), {})
        same_position_generation = _recovery_attr('resolve.service.same_position_generation', services, 'same_position_generation')
        if not isinstance(fresh, dict) or not _recovery_call('service.same_position_generation', same_position_generation, (fresh, d,), {}):
            return True
        d = fresh
    if d.get('accounting_already_booked'):
        close_lock = _recovery_attr('resolve.service.close_lock', services, 'close_lock')
        try:
            with _recovery_context(close_lock, (base,), {'timeout': 2.0, 'bot_name': host.BOT_NAME}, role='core.symbol_locks.close_lock') as acquired:
                if not acquired:
                    return True
                live = _recovery_call('state.get', _recovery_attr('resolve.host.state', host, 'state').get, (base,), {})
                if not isinstance(live, dict):
                    return True
                if live.get('accounting_already_booked') is True:
                    _recovery_call('service.cleanup_accounted_close_state', _recovery_attr('resolve.service.cleanup_accounted_close_state', services, 'cleanup_accounted_close_state'), (host, base, live,), {})
                    return True
            return False
        except Exception as exc:
            _recovery_leaf('host._log_error', host._log_error, (f'trend accounted cleanup lock {base}', exc,), {})
            return True
    if d.get('accounting_pending'):
        log_event = _recovery_attr('resolve.service.log_event', services, 'log_event')
        close_lock = _recovery_attr('resolve.service.close_lock', services, 'close_lock')
        update_many_if_current = _recovery_attr('resolve.service.update_many_if_current', services, 'update_many_if_current')
        try:
            with _recovery_context(close_lock, (base,), {'timeout': 2.0, 'bot_name': host.BOT_NAME}, role='core.symbol_locks.close_lock') as acquired:
                if not acquired:
                    return True
                live = _recovery_call('state.get', _recovery_attr('resolve.host.state', host, 'state').get, (base,), {})
                if not isinstance(live, dict) or not live.get('accounting_pending'):
                    return True
                _offline_accounting_retry_due = _recovery_attr('resolve.service._offline_accounting_retry_due', services, '_offline_accounting_retry_due')
                if not _recovery_call('service._offline_accounting_retry_due', _offline_accounting_retry_due, (live,), {}):
                    return True
                pending_fields = {key: value for key, value in live.items() if key == 'accounting_pending' or key.startswith('accounting_pending_')}
                durable = _recovery_call('service.update_many_if_current', update_many_if_current, (_recovery_attr('resolve.host.state', host, 'state'), base, pending_fields, live,), {})
                if durable is not None and durable is not True:
                    _recovery_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: pending full accounting retry deferred; recovery marker is not durable', 'ERROR',), {})
                    return True
                if not _recovery_call('host._record_offline_close', host._record_offline_close, (base, live,), {}):
                    return True
                booked = dict(live)
                booked.update({'accounting_already_booked': True, 'accounting_booked_sell_time': live.get('accounting_pending_sell_time'), 'accounting_booked_exchange_order_id': live.get('accounting_pending_exchange_order_id'), 'accounting_booked_reason': live.get('accounting_pending_reason') or 'Trend offline close'})
                _recovery_call('service.cleanup_accounted_close_state', _recovery_attr('resolve.service.cleanup_accounted_close_state', services, 'cleanup_accounted_close_state'), (host, base, booked,), {})
        except Exception as exc:
            _recovery_leaf('host._log_error', host._log_error, (f'trend pending accounting retry {base}', exc,), {})
        return True
    if d.get('verified_flat_pending_accounting') is True:
        return True
    if d.get('claim_conflict'):
        try:
            log_event = _recovery_attr('resolve.service.log_event', services, 'log_event')
            warned = getattr(host, '_claim_conflict_warned', set())
            if base not in warned:
                _recovery_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: registry claim conflict - monitor skipped fail-closed; run claim/state repair', 'ERROR',), {})
                warned.add(base)
                host._claim_conflict_warned = warned
        except Exception:
            pass
        return True
    _recovery_call('host._retry_pending_partial_accounting', host._retry_pending_partial_accounting, (base, d,), {})
    d_live = _recovery_call('state.get', _recovery_attr('resolve.host.state', host, 'state').get, (base,), {}) or d
    if not d_live.get('accounting_pending_partials'):
        return False
    partial_accounting_allows_protection = _recovery_attr('resolve.service.partial_accounting_allows_protection', services, 'partial_accounting_allows_protection')
    return not _recovery_call('service.partial_accounting_allows_protection', partial_accounting_allows_protection, (_recovery_attr('resolve.host.state', host, 'state'), base, d_live,), {'bot_name': host.BOT_NAME, 'mode_is_sim': host.simulation, 'is_futures': True})

def run_futrend_build_universe(host, services) -> Dict[str, str]:
    """{base: full_symbol} for the top-N liquid crypto perps, excluding
        non-crypto perps, delisted/blacklisted coins, and coins another bot
        already holds (coexistence)."""
    ApiCallReservation = services.ApiCallReservation
    try_consume_api_call = services.try_consume_api_call
    record_api_error = services.record_api_error
    explicit_trade_symbol_matches = services.explicit_trade_symbol_matches
    _is_crypto_base = services.is_crypto_base
    log_event = services.log_event
    is_claimed_by_other, is_blacklisted = (services.is_claimed_by_other, services.is_blacklisted)
    try:
        n = host._i('TREND_UNIVERSE_SIZE', 30)
    except (TypeError, ValueError, OverflowError):
        n = 30
    if not 10 <= n <= 100:
        n = 30
    min_vol = host._f('MIN_VOLUME', 10000000.0)
    try:
        ticker_reservation = try_consume_api_call('futrend_fetch_tickers', return_reservation=True)
        if not ticker_reservation:
            log_event(f'[{host.BOT_NAME}] universe scan skipped (API budget exhausted)', 'WARN')
            return {}
    except Exception as exc:
        log_event(f'[{host.BOT_NAME}] universe scan skipped (API budget gate unavailable: {type(exc).__name__})', 'WARN')
        return {}
    try:
        tickers = host.ex.fetch_tickers()
        if not isinstance(tickers, dict):
            raise TypeError('futrend ticker universe returned invalid payload')
    except Exception as e:
        if isinstance(ticker_reservation, ApiCallReservation):
            try:
                record_api_error('futrend_fetch_tickers', ticker_reservation)
            except Exception:
                pass
        log_event(f'[{host.BOT_NAME}] ticker fetch failed: {e}', 'WARN')
        return {}
    invalid_ticker_rows = any((not isinstance(symbol, str) or not isinstance(ticker, dict) or (not explicit_trade_symbol_matches(ticker, symbol)) for symbol, ticker in tickers.items()))
    if invalid_ticker_rows and isinstance(ticker_reservation, ApiCallReservation):
        try:
            record_api_error('futrend_fetch_tickers', ticker_reservation)
        except Exception:
            pass
    cands: List[Tuple[float, str, str]] = []
    for sym, t in tickers.items():
        if not isinstance(sym, str) or not isinstance(t, dict) or (not explicit_trade_symbol_matches(t, sym)):
            continue
        if not sym.endswith(':USDT'):
            continue
        base = sym.split('/')[0].upper()
        if not _is_crypto_base(base):
            continue
        try:
            mkt = (getattr(host.ex, 'markets', {}) or {}).get(sym) or {}
            if mkt.get('active') is False:
                continue
        except Exception:
            pass
        try:
            if is_blacklisted(base, host.BOT_NAME):
                continue
        except Exception as exc:
            log_event(f'[{host.BOT_NAME}] universe scan aborted: blacklist registry unavailable ({type(exc).__name__})', 'WARN')
            return {}
        if host._is_in_cooldown(base):
            continue
        raw_qv = t.get('quoteVolume')
        try:
            qv = 0.0 if isinstance(raw_qv, bool) else float(raw_qv)
        except Exception:
            qv = 0.0
        if not math.isfinite(qv) or qv <= 0 or qv < min_vol:
            continue
        if is_claimed_by_other(sym, host.BOT_NAME, is_futures=True):
            continue
        cands.append((qv, sym, base))
    cands.sort(reverse=True)
    return {base: sym for _qv, sym, base in cands[:n]}

def fetch_futrend_closes(host, services, full_symbol: str, need: int) -> Optional[List[float]]:
    ApiCallReservation = services.ApiCallReservation
    try_consume_api_call = services.try_consume_api_call
    record_api_error = services.record_api_error
    with_network_retry = services.with_network_retry
    from trading.original_fetch_capture import invoke_original_fetch
    tf = invoke_original_fetch(host, 'host._timeframe', host._timeframe, ())

    def _fetch_once():
        from trading.original_fetch_capture import invoke_original_fetch
        try:
            reservation = invoke_original_fetch(host, 'service.try_consume_api_call',
                try_consume_api_call, ('futrend_fetch_ohlcv',), {'return_reservation': True})
            if not reservation:
                return None
        except Exception:
            return None
        try:
            bars = invoke_original_fetch(host, 'exchange.fetch_ohlcv', host.ex.fetch_ohlcv,
                (full_symbol, tf), {'limit': need + 2})
        except Exception:
            if isinstance(reservation, ApiCallReservation):
                try:
                    invoke_original_fetch(host, 'service.record_api_error', record_api_error,
                        ('futrend_fetch_ohlcv', reservation))
                except Exception:
                    pass
            raise
        if not isinstance(bars, list):
            if isinstance(reservation, ApiCallReservation):
                try:
                    invoke_original_fetch(host, 'service.record_api_error', record_api_error,
                        ('futrend_fetch_ohlcv', reservation))
                except Exception:
                    pass
            return None
        if any((not isinstance(bar, (list, tuple)) or len(bar) < 5 for bar in bars)):
            if isinstance(reservation, ApiCallReservation):
                try:
                    invoke_original_fetch(host, 'service.record_api_error', record_api_error,
                        ('futrend_fetch_ohlcv', reservation))
                except Exception:
                    pass
            return None
        for bar in bars:
            try:
                if isinstance(bar[4], bool):
                    raise ValueError('boolean close')
                close = float(bar[4])
                if not math.isfinite(close) or close <= 0:
                    raise ValueError('invalid close')
            except Exception:
                if isinstance(reservation, ApiCallReservation):
                    try:
                        invoke_original_fetch(host, 'service.record_api_error', record_api_error,
                            ('futrend_fetch_ohlcv', reservation))
                    except Exception:
                        pass
                return None
        return bars
    try:
        from trading.original_retry_capture import invoke_original_retry
        bars = invoke_original_retry(host, with_network_retry, (),
            {'operation': _fetch_once, 'action_label': f'ohlcv {full_symbol}',
             'max_attempts': 2, 'base_delay': 0.5, 'shutdown_event': host._shutdown_event},
            {'ApiCallReservation': ApiCallReservation, 'full_symbol': full_symbol,
             'host': host, 'need': need, 'record_api_error': record_api_error,
             'tf': tf, 'try_consume_api_call': try_consume_api_call})
    except Exception:
        return None
    interval_ms = {'1h': 3600000, '4h': 14400000, '1d': 86400000}[tf]
    try:
        _clock_now_ms = services.now_ms
        current_time_ms = int(invoke_original_fetch(host, 'service.now_ms', _clock_now_ms, ()))
    except Exception:
        return None
    from trading.original_feature_observation import begin_producer, finish_producer
    feature_producer = begin_producer(host, full_symbol, 'native_closed_bars',
        {'timeframe': tf, 'interval_ms': interval_ms, 'now_ms': current_time_ms,
         'rows': [[bar[0], bar[4]] for bar in bars] if isinstance(bars, list) and all(isinstance(bar, (list, tuple)) and len(bar)>4 for bar in bars) else []},
        {'parse_closed_bars': parse_ohlcv_closes})
    closes = parse_ohlcv_closes(bars, expected_interval_ms=interval_ms, now_ms=current_time_ms)
    finish_producer(feature_producer, {'closes': closes})
    if closes is None:
        return None
    return closes if len(closes) >= 2 else None
