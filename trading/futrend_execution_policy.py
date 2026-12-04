"""Shared actual FuTrend scan/safety flows with explicit I/O services.

This module has no runtime/config/database imports. Runtime and research callers
provide their own host and services; no execution or availability authority is
inferred here. Bodies retain the original ordering and policy thresholds.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Dict, Optional

from trading.trend_signal import has_full_history, is_in_trend, params_from_cfg
from trading.vol_target import basket_median_vol, realized_vol, vol_target_multiplier

def run_futrend_scan(host, services) -> None:
    from trading.original_feature_observation import feature_scan_scope
    with feature_scan_scope(host):
        return _run_futrend_scan(host, services)


def _run_futrend_scan(host, services) -> None:
    log_event = services.log_event
    log_struct = services.log_struct
    is_bot_paused = services.is_bot_paused
    p = params_from_cfg(host.C)
    need = host._bars_needed(p)
    vt_on = str(host.C('TREND_VOL_TARGET', 0)).strip().lower() in ('1', 'true', 'yes', 'on')
    lookback = host._i('TREND_VOL_TARGET_LOOKBACK', 30)
    if vt_on:
        need = max(need, lookback + 1)
    held = dict(host.state.get_all())
    max_open = host._i('MAX_OPEN_TRADES', 6)
    slots_available = max(0, max_open - len(held))
    universe = host._build_universe() if slots_available > 0 else {}
    bases = set(universe) | set(held)
    signals: Dict[str, bool] = {}
    vols: Dict[str, float] = {}
    signal_meta: Dict[str, dict] = {}
    signal_failures = getattr(host, '_signal_failures', None)
    if signal_failures is None:
        signal_failures = host._signal_failures = {}
    stale_limit = max(1, host._i('TREND_EXIT_STALE_LIMIT', 3))
    scan_base_order = getattr(services, 'scan_base_order', None)
    for base in bases if scan_base_order is None else scan_base_order(bases):
        if not services.is_crypto_base(base):
            if base in held:
                seen = getattr(host, '_noncrypto_held_warned', None)
                if seen is None:
                    seen = host._noncrypto_held_warned = set()
                if base not in seen:
                    seen.add(base)
                    log_event(f'[{host.BOT_NAME}] {base}: non-crypto/stock state row ignored by trend engine; monitor safety only', 'WARN')
            continue
        full = universe.get(base) or f'{base}/USDT:USDT'
        closes = host._fetch_closes(full, need)
        if closes is None:
            if base in held:
                n = int(signal_failures.get(base, 0)) + 1
                signal_failures[base] = n
                if n >= stale_limit:
                    signals[base] = False
                    log_event(f'[{host.BOT_NAME}] {base}: trend data stale ({n}/{stale_limit})  defensive exit', 'WARN')
            continue
        if not has_full_history(closes, p):
            host._warn_short_history(base, len(closes), need, held=base in held)
            if base in held:
                n = int(signal_failures.get(base, 0)) + 1
                signal_failures[base] = n
                if n >= stale_limit:
                    signals[base] = False
                    log_event(f'[{host.BOT_NAME}] {base}: insufficient trend history while held ({n}/{stale_limit})  defensive exit', 'WARN')
            continue
        from trading.original_feature_observation import begin_producer, finish_producer, current_bars_evidence
        bars_evidence = current_bars_evidence(host, full)
        signal_producer = begin_producer(host, full, 'native_trend_signal',
            {'bars_evidence_sha256': None if bars_evidence is None else bars_evidence['evidence_sha256'],
             'closes': closes, 'trend_params': {name: getattr(p, name) for name in
                ('sma_fast','sma_slow','cross_fast','cross_slow','vote_min','exit_vote')},
             'vol_lookback': lookback, 'currently_held': base in held},
            {'trend_signal': is_in_trend, 'realized_vol': realized_vol})
        in_trend, votes, _ = is_in_trend(closes, p, currently_held=base in held)
        signals[base] = in_trend
        signal_failures.pop(base, None)
        _v = realized_vol(closes, lookback)
        finish_producer(signal_producer, {'in_trend': bool(in_trend), 'votes': votes, 'vol': _v})
        signal_meta[base] = {'closed_bars': len(closes), 'needed_bars': need, 'votes': votes, 'signal': bool(in_trend)}
        if _v:
            vols[base] = _v
            signal_meta[base]['vol'] = _v
    for base, d in held.items():
        if base in signals and (not signals[base]):
            try:
                if host._handle_exit_recovery_gate(base, d):
                    continue
                host._close_position(base, d, reason='Trend-Exit')
            except Exception as exc:
                log_event(f'[{host.BOT_NAME}] {base}: trend exit failed ({type(exc).__name__})', 'WARN')
                host._log_error(f'trend exit {base}', exc)
    if host.safe_mode is not None and host.safe_mode.is_active():
        return
    try:
        paused, why = is_bot_paused(host.BOT_NAME, exchange=host.ex, simulation=host.simulation, settlement_host=host)
    except Exception as exc:
        log_event(f'[{host.BOT_NAME}] risk gate unavailable ({type(exc).__name__})  entries skipped', 'WARN')
        log_struct('trend_tick', bot=host.BOT_NAME, universe=len(universe), held=host.state.count(), in_trend=sum((1 for v in signals.values() if v)), risk_gate='unavailable')
        return
    if paused:
        log_event(f'[{host.BOT_NAME}] paused: {why}', 'WAIT')
        return
    med = basket_median_vol(list(vols.values())) if vt_on else None
    if vt_on and med is None:
        seen = getattr(host, '_vol_target_warned', False)
        if not seen:
            host._vol_target_warned = True
            log_event(f'[{host.BOT_NAME}] vol-targeting unavailable (insufficient volatility history); using flat position size', 'INFO')
    default_new_limit = max_open if host.simulation else 1
    max_new = max(0, host._i('MAX_NEW_TRADES_PER_TICK', default_new_limit))
    if max_new <= 0:
        log_event(f'[{host.BOT_NAME}] entries disabled (MAX_NEW_TRADES_PER_TICK=0)', 'WAIT')
        log_struct('trend_tick', bot=host.BOT_NAME, universe=len(universe), held=host.state.count(), in_trend=sum((1 for v in signals.values() if v)))
        return
    opened_this_tick = 0
    for base, full in universe.items():
        if host._shutdown_event.is_set():
            return
        if host._is_in_cooldown(base):
            continue
        try:
            is_blacklisted = services.is_blacklisted
            if is_blacklisted(base, host.BOT_NAME):
                continue
        except Exception as exc:
            log_event(f'[{host.BOT_NAME}] entry scan aborted: blacklist registry unavailable ({type(exc).__name__})', 'WARN')
            return
        if services.state_exposure_count(host.state) >= max_open:
            break
        if opened_this_tick >= max_new:
            log_event(f'[{host.BOT_NAME}] entry ramp limit reached ({opened_this_tick}/{max_new})  remaining trend signals deferred to next scan', 'WAIT')
            break
        if host.state.has(base):
            continue
        if not signals.get(base):
            continue
        mult = vol_target_multiplier(vols.get(base), med) if vt_on else 1.0
        entry_meta = dict(signal_meta.get(base, {}))
        entry_meta['size_mult'] = mult
        entry_meta['vol_target_on'] = vt_on
        host._open_position(base, full, size_mult=mult, entry_meta=entry_meta)
        if host.state.has(base):
            opened_this_tick += 1
    log_struct('trend_tick', bot=host.BOT_NAME, universe=len(universe), held=host.state.count(), in_trend=sum((1 for v in signals.values() if v)))

def run_futrend_safety(host, services, base: str, d: dict) -> None:
    upsert_futures_state = services.upsert_futures_state
    same_position_generation = services.same_position_generation
    update_many_if_current = services.update_many_if_current
    price_move_pct = services.price_move_pct
    calc_unrealized_pnl = services.calc_unrealized_pnl
    calc_liquidation_price = services.calc_liquidation_price
    distance_to_liquidation_pct = services.distance_to_liquidation_pct
    liq_buffer_consumed_pct = services.liq_buffer_consumed_pct
    get_exchange_liq_price = services.get_exchange_liq_price
    get_maintenance_margin_rate = services.get_maintenance_margin_rate
    if d.get('provisional') or d.get('entry_price_unverified') is True:
        return
    if host._handle_exit_recovery_gate(base, d):
        return
    live = host.state.get(base)
    if not isinstance(live, dict):
        return
    if not same_position_generation(live, d) and live != d:
        return
    d = live
    full = f'{base}/USDT:USDT'
    try:
        tk = host.ticker_cache.get(host.ex, full, timeout=5.0, critical=True)
        curr = host._safe_float(tk.get('last'), 0.0)
        if curr <= 0:
            curr = host._safe_float(tk.get('close'), 0.0)
    except Exception:
        curr = 0.0
    if not math.isfinite(curr) or curr <= 0:
        try:
            curr = host._safe_float(host._fallback_mark_price(full), 0.0)
        except Exception:
            curr = 0.0
    if not math.isfinite(curr) or curr <= 0:
        try:
            host._note_price_unavailable(base)
        except Exception:
            pass
        return
    try:
        host._clear_price_unavailable(base)
    except Exception:
        pass
    entry = host._safe_float(d.get('buy'), 0.0)
    if entry <= 0:
        return
    lev = host._safe_float(d.get('leverage'), 1.0)
    if lev <= 0:
        lev = 1.0
    amount = abs(host._safe_float(d.get('amount'), 0.0))
    margin = host._safe_float(d.get('invested_usdt'), 0.0)
    if margin <= 0 and amount > 0:
        futures_contract_size_or_none = services.futures_contract_size_or_none
        cs = services.position_contract_size(host, full, d, futures_contract_size_or_none)
        if cs <= 0.0:
            return
        margin = amount * cs * entry / lev
    if margin <= 0:
        return
    if host._safe_float(d.get('invested_usdt'), 0.0) != margin:
        d['invested_usdt'] = margin
        try:
            update_many_if_current(host.state, base, {'invested_usdt': margin}, d)
        except Exception as e:
            host._log_error(f'trend margin repair {base}', e)
    pos_type = d.get('position_type', 'LONG')
    d['last_price'] = curr
    try:
        persisted_last_price = update_many_if_current(host.state, base, {'last_price': curr}, d)
        if persisted_last_price is False:
            host._log_error(f'trend last_price update {base}', RuntimeError('last price update is not durable'))
    except Exception as e:
        host._log_error(f'trend last_price update {base}', e)
    move = price_move_pct(entry, curr, pos_type)
    pnl_now, _pct_margin_now = calc_unrealized_pnl(entry, curr, margin, lev, pos_type)
    telemetry = {}
    try:
        prev_max_pct = host._safe_float(d.get('max_profit_pct'), move)
    except (TypeError, ValueError):
        prev_max_pct = move
    try:
        prev_min_pct = host._safe_float(d.get('min_profit_pct'), move)
    except (TypeError, ValueError):
        prev_min_pct = move
    try:
        prev_max_usdt = host._safe_float(d.get('max_profit_usdt'), pnl_now)
    except (TypeError, ValueError):
        prev_max_usdt = pnl_now
    try:
        prev_min_usdt = host._safe_float(d.get('min_profit_usdt'), pnl_now)
    except (TypeError, ValueError):
        prev_min_usdt = pnl_now
    if 'max_profit_pct' not in d or move > prev_max_pct:
        telemetry['max_profit_pct'] = move
    if 'min_profit_pct' not in d or move < prev_min_pct:
        telemetry['min_profit_pct'] = move
    if 'max_profit_usdt' not in d or pnl_now > prev_max_usdt:
        telemetry['max_profit_usdt'] = pnl_now
    if 'min_profit_usdt' not in d or pnl_now < prev_min_usdt:
        telemetry['min_profit_usdt'] = pnl_now
    if telemetry:
        d.update(telemetry)
        try:
            update_many_if_current(host.state, base, telemetry, d)
        except Exception as e:
            host._log_error(f'trend telemetry update {base}', e)
    highest = host._safe_float(d.get('highest'), entry)
    if pos_type == 'LONG' and curr > highest:
        highest = curr
        d['highest'] = highest
        try:
            persisted_highest = update_many_if_current(host.state, base, {'highest': highest}, d)
            if persisted_highest is False:
                host._log_error(f'trend highest update {base}', RuntimeError('highest price update is not durable'))
        except Exception as e:
            host._log_error(f'trend highest update {base}', e)
    lowest = host._safe_float(d.get('lowest'), entry)
    if pos_type == 'SHORT' and curr < lowest:
        lowest = curr
        d['lowest'] = lowest
        try:
            persisted_lowest = update_many_if_current(host.state, base, {'lowest': lowest}, d)
            if persisted_lowest is False:
                host._log_error(f'trend lowest update {base}', RuntimeError('lowest price update is not durable'))
        except Exception as e:
            host._log_error(f'trend lowest update {base}', e)
    extreme = highest if pos_type == 'LONG' else lowest
    high_move = price_move_pct(entry, extreme, pos_type)
    if host._recover_pending_partial_exit(base, d, curr):
        return
    hard_stop = services.safe_stop_loss_pct(host._f('INITIAL_STOP_LOSS', -12.0), -12.0, leverage=lev)
    if hard_stop < 0 and move <= hard_stop:
        host._close_position(base, d, reason='Stop-Loss')
        return
    if host._failed_entry_stop_hit(d, move, high_move):
        host._close_position(base, d, reason='Failed-Entry Stop')
        return
    mm = get_maintenance_margin_rate(host.ex, full)
    liq = host._safe_float(d.get('liquidation_price'), calc_liquidation_price(entry, lev, pos_type, mm))
    if not host.simulation:
        interval = host._safe_float(getattr(host, 'LIQ_REFRESH_INTERVAL_SEC', 90.0), 90.0)
        if interval <= 0:
            interval = 90.0
        if not services.liq_refresh_active(host, base, d, interval):
            now_ts = services.wall_time()
            upd = {'liq_next_check_at': now_ts + interval}
            try:
                exch_liq = get_exchange_liq_price(host.ex, full, expected_position_side=pos_type)
            except Exception:
                exch_liq = 0.0
            if exch_liq > 0:
                liq = exch_liq
                upd['liquidation_price'] = exch_liq
            try:
                update_many_if_current(host.state, base, upd, d)
            except Exception:
                pass
    cur_dist = distance_to_liquidation_pct(curr, liq, pos_type)
    init_dist = host._safe_float(d.get('initial_liq_distance'), 0.0)
    if init_dist <= 0:
        init_dist = max(1.0, 100.0 / max(1.0, lev))
    consumed = liq_buffer_consumed_pct(init_dist, cur_dist)
    liq_safety = services.safe_liq_safety_pct(host._f('LIQ_SAFETY_PCT', 20.0), 20.0)
    if consumed >= 100.0 - liq_safety:
        host._close_position(base, d, reason='Liq protection')
        return
    if host._pre_activation_giveback_stop_hit(d, move, high_move):
        host._close_position(base, d, reason='Pre-Activation Giveback Stop')
        return
    try:
        trailing_stop_hit = services.trailing_stop_hit
        breakeven_stop_hit = services.breakeven_stop_hit
        fee_buffered_breakeven = services.fee_buffered_breakeven
        persist_breakeven_transition = services.persist_breakeven_transition
        be_trigger = host._f('BREAKEVEN_TRIGGER', 0.0)
        be_price = None
        if be_trigger > 0 and (not d.get('be_active')) and (move >= be_trigger):
            be_price = fee_buffered_breakeven(entry, pos_type, fee_buffer=0.003)
        try:
            persisted_be = persist_breakeven_transition(host, base, d, be_price)
            if persisted_be is False:
                host._log_error(f'trend breakeven audit update {base}', RuntimeError('BREAKEVEN activation is not durable'))
        except Exception as e:
            host._log_error(f'trend breakeven audit update {base}', e)
        activation = host._f('ACTIVATION_PROFIT', 0.0)
        partial_pct = host._f('PARTIAL_SELL_PCT', 0.0)
        if not d.get('accounting_pending_partials') and activation > 0 and (partial_pct > 0) and (not d.get('partial_sold')) and (move >= activation):
            close_lock = services.close_lock
            with close_lock(base, bot_name=host.BOT_NAME) as got:
                if not got:
                    return
                live = host.state.get(base)
                if not isinstance(live, dict):
                    return
                if not same_position_generation(live, d) and live != d:
                    return
                if live.get('partial_sold'):
                    return
                live_entry = host._safe_float(live.get('buy'), 0.0)
                live_margin = host._safe_float(live.get('invested_usdt'), 0.0)
                live_lev = host._safe_float(live.get('leverage'), 0.0)
                live_amount = host._safe_float(live.get('amount'), 0.0)
                live_side = live.get('position_type')
                if live_entry <= 0 or live_margin <= 0 or live_lev <= 0 or (live_amount <= 0) or (live_side not in {'LONG', 'SHORT'}):
                    return
                live_move = price_move_pct(live_entry, curr, live_side)
                if not math.isfinite(live_move):
                    return
                live_pnl, live_pct = calc_unrealized_pnl(live_entry, curr, live_margin, live_lev, live_side)
                if not math.isfinite(live_pnl) or not math.isfinite(live_pct):
                    return
                live_liq = host._safe_float(live.get('liquidation_price'), 0.0)
                if live_liq <= 0:
                    live_liq = host._safe_float(calc_liquidation_price(live_entry, live_lev, live_side, mm), 0.0)
                d = live
                entry, margin, lev = (live_entry, live_margin, live_lev)
                amount, pos_type, move = (live_amount, live_side, live_move)
                pnl_now, _pct_margin_now = (live_pnl, live_pct)
                liq = live_liq
                cur_dist = distance_to_liquidation_pct(curr, liq, pos_type)
                highest = host._safe_float(d.get('highest'), entry)
                lowest = host._safe_float(d.get('lowest'), entry)
                if highest <= 0:
                    highest = entry
                if lowest <= 0:
                    lowest = entry
                if pos_type == 'LONG':
                    highest = max(highest, curr)
                else:
                    lowest = min(lowest, curr)
                extreme = highest if pos_type == 'LONG' else lowest
                high_move = price_move_pct(entry, extreme, pos_type)
                if not math.isfinite(high_move):
                    return
                activation = host._f('ACTIVATION_PROFIT', 0.0)
                partial_pct = host._f('PARTIAL_SELL_PCT', 0.0)
                partial_done = False
                if activation > 0 and partial_pct > 0 and (move >= activation):
                    partial_done = host._execute_partial_tp(base, d, curr, move, live_pct, entry, liq, margin, lev, pos_type)
            if partial_done:
                return
        try:
            trailing = float(host.C('TRAILING_DISTANCE', 0.0))
        except Exception:
            trailing = float('nan')
        trailing_invalid = not math.isfinite(trailing) or trailing < 0
        if trailing > 0 or trailing_invalid:
            if trailing_invalid:
                effective_trailing = trailing
                audit_trailing = 0.0
                audit_base_trailing = 0.0
                post_partial_trailing = False
            else:
                effective_trailing, post_partial_trailing = host._post_partial_trailing(trailing, d)
                audit_trailing = effective_trailing
                audit_base_trailing = trailing
            trailing_armed = bool(d.get('break_even')) or (activation > 0 and high_move >= activation)
            trail_stop = extreme * (1.0 - effective_trailing / 100.0) if pos_type == 'LONG' else extreme * (1.0 + effective_trailing / 100.0)
            if not math.isfinite(trail_stop):
                trail_stop = 0.0
            trail_audit = {'trailing_enabled': True, 'trailing_armed': trailing_armed, 'trailing_activation_pct': activation, 'trailing_distance_pct': audit_trailing, 'trailing_base_distance_pct': audit_base_trailing, 'post_partial_trailing_active': post_partial_trailing, 'trailing_peak_move_pct': high_move, 'trailing_current_move_pct': move, 'trailing_giveback_pct': max(0.0, high_move - move), 'trailing_stop_price': trail_stop}
            d.update(trail_audit)
            try:
                persisted_trailing = update_many_if_current(host.state, base, trail_audit, d)
                if persisted_trailing is False:
                    host._log_error(f'trend trailing audit update {base}', RuntimeError('trailing audit update is not durable'))
            except Exception as e:
                host._log_error(f'trend trailing audit update {base}', e)
            audit_decision = host._trailing_audit_log_decision(base, trail_audit)
            if audit_decision is not None:
                try:
                    log_struct = services.log_struct
                    log_struct('futrend_trailing_audit', bot=host.BOT_NAME, symbol=base, mode='SIM' if host.simulation else 'LIVE', **audit_decision, **trail_audit)
                except Exception:
                    pass
            if trailing_armed and trailing_stop_hit(curr, extreme, effective_trailing, pos_type):
                host._close_position(base, d, reason='Trailing Stop')
                return
        if d.get('be_active') and breakeven_stop_hit(curr, host._safe_float(d.get('be_price'), entry), pos_type):
            host._close_position(base, d, reason='Breakeven-Stop')
            return
        if d.get('break_even') and breakeven_stop_hit(curr, entry, pos_type):
            host._close_position(base, d, reason='Break-Even Stop')
            return
    except Exception as e:
        host._log_error(f'trend profit safety {base}', e)
    try:
        position_age_minutes = services.position_age_minutes
        time_decay_decision = services.time_decay_decision
        age_minutes = position_age_minutes(d.get('buy_time'))
        if age_minutes is not None:
            decay = time_decay_decision(age_minutes=age_minutes, max_age_minutes=host._f('TIME_DECAY_MAX_AGE_MINUTES', 360.0), mfe_pct=high_move, min_mfe_pct=host._f('TIME_DECAY_MIN_MFE_PCT', 0.5), mode=str(host.C('TIME_DECAY_MODE', 'shadow') or 'shadow'))
            if decay.shadow_should_exit and (not d.get('time_decay_shadow_seen')):
                log_struct = services.log_struct
                log_struct('time_decay_decision', bot=host.BOT_NAME, symbol=base, mode=str(host.C('TIME_DECAY_MODE', 'shadow')), age_minutes=age_minutes, mfe_pct=high_move, should_exit=decay.should_exit)
                d['time_decay_shadow_seen'] = True
                update_many_if_current(host.state, base, {'time_decay_shadow_seen': True}, d)
            if decay.should_exit:
                host._close_position(base, d, reason='Time-Decay Exit')
                return
    except Exception as e:
        host._log_error(f'trend time-decay {base}', e)
    try:
        upsert_futures_state(symbol=base, bot_name=host.BOT_NAME, mode_is_sim=host.simulation, position_type=pos_type, entry_price=entry, current_price=curr, leverage=lev, margin_usdt=margin, position_size_usdt=margin * lev, unrealized_pnl=pnl_now, unrealized_pct=_pct_margin_now, liquidation_price=liq, liq_distance_pct=cur_dist, funding_paid=d.get('funding_paid', 0.0), opened_at=d.get('buy_time', ''), entry_id=d.get('entry_id'))
    except Exception as exc:
        host._log_error(f'futrend dashboard state {base}', exc)

def futrend_failed_entry_stop(host, d: dict, move: float, high_move: float) -> bool:
    if not host._bool_cfg('FAILED_ENTRY_STOP_ENABLED', False):
        return False
    if d.get('adopted'):
        return False
    if d.get('partial_sold') or d.get('be_active') or d.get('break_even'):
        return False
    max_age = max(1, host._i('FAILED_ENTRY_MAX_AGE_MIN', 120))
    age = host._position_age_minutes(d)
    if age is None or age > max_age:
        return False
    min_mfe = max(0.0, host._f('FAILED_ENTRY_MIN_MFE_PCT', 0.5))
    loss_pct = host._f('FAILED_ENTRY_LOSS_PCT', -2.5)
    from trading.futures_math import futrend_failed_entry_stop_hit
    return futrend_failed_entry_stop_hit(move, high_move, minimum_mfe_pct=min_mfe, loss_pct=loss_pct)

def futrend_pre_activation_giveback_stop(host, d: dict, move: float, high_move: float) -> bool:
    if not host._bool_cfg('PRE_ACTIVATION_GIVEBACK_STOP_ENABLED', False):
        return False
    if d.get('adopted'):
        return False
    if d.get('partial_sold') or d.get('be_active') or d.get('break_even'):
        return False
    activation = host._f('ACTIVATION_PROFIT', 0.0)
    if activation <= 0.0 or high_move >= activation:
        return False
    min_mfe = max(0.0, host._f('PRE_ACTIVATION_MIN_MFE_PCT', 0.8))
    giveback_limit = max(0.1, host._f('PRE_ACTIVATION_GIVEBACK_PCT', 2.75))
    from trading.futures_math import futrend_pre_activation_giveback_stop_hit
    return futrend_pre_activation_giveback_stop_hit(move, high_move, minimum_mfe_pct=min_mfe, giveback_limit_pct=giveback_limit)

def futrend_post_partial_trailing(host, base_distance: float, d: dict) -> tuple[float, bool]:
    amount = abs(host._safe_float(d.get('amount'), 0.0))
    if 'original_amount' in d:
        original = abs(host._safe_float(d.get('original_amount'), 0.0))
    else:
        original = amount
    if not d.get('partial_sold') or amount <= 0 or original <= 0 or (amount >= original):
        return (base_distance, False)
    configured = host._f('POST_PARTIAL_TRAILING_DISTANCE', 1.0)
    if configured <= 0:
        return (base_distance, False)
    from trading.futures_math import futrend_post_partial_trailing_distance
    return (futrend_post_partial_trailing_distance(base_distance, configured), True)

def futrend_position_age_minutes(d: dict, *, now_utc) -> Optional[float]:
    raw = d.get('buy_time') or d.get('opened_at')
    if not raw:
        return None
    try:
        if isinstance(raw, (int, float)) and (not isinstance(raw, bool)):
            opened = datetime.fromtimestamp(float(raw), tz=timezone.utc)
        else:
            text = str(raw).strip().replace('Z', '+00:00')
            opened = datetime.fromisoformat(text)
            if opened.tzinfo is None:
                opened = opened.replace(tzinfo=timezone.utc)
            else:
                opened = opened.astimezone(timezone.utc)
        age_minutes = ((now_utc() if callable(now_utc) else now_utc) - opened).total_seconds() / 60.0
        return age_minutes if age_minutes >= 0.0 else None
    except Exception:
        return None
