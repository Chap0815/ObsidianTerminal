"""Actual FUTREND close and recovery caller policies with explicit I/O ports.

Runtime services preserve the original operations and failure contracts. Offline
adapters must supply recorded I/O; this module grants no venue/account authority
or equivalence for the internal implementation of an injected external service.
"""
from __future__ import annotations

import math
import time
from typing import Optional, Tuple

from trading.close_protection import UNPRICED_PROTECTION_REASON, matches_unpriced_protection_snapshot
from trading.original_close_capture import (
    observe_native_close_call as _close_call, invoke_native_close_leaf as _close_leaf,
    resolve_native_close_attribute as _close_attr, observe_native_close_context as _close_context,
)

def run_futrend_close_position(host, services, base: str, d: dict, reason: str, *,

                               protective_mark_deadline: float | None = None) -> None:
    log_event = _close_attr('resolve.service.log_event', services, 'log_event')
    send_telegram = _close_attr('resolve.service.send_telegram', services, 'send_telegram')
    _utc = _close_attr('resolve.service.utc_time_str', services, 'utc_time_str')
    close_lock = _close_attr('resolve.service.close_lock', services, 'close_lock')
    _has_futures_partial_exit_intent = _close_attr('resolve.service._has_futures_partial_exit_intent', services, '_has_futures_partial_exit_intent')
    calc_unrealized_pnl = _close_attr('resolve.service.math_calc_unrealized_pnl', services, 'math_calc_unrealized_pnl')
    price_move_pct = _close_attr('resolve.service.math_price_move_pct', services, 'math_price_move_pct')
    TELEGRAM_TOKEN = _close_attr('resolve.service.TELEGRAM_TOKEN', services, 'TELEGRAM_TOKEN')
    TELEGRAM_CHAT_ID = _close_attr('resolve.service.TELEGRAM_CHAT_ID', services, 'TELEGRAM_CHAT_ID')
    timeout = 5.0
    unpriced_protection = reason == UNPRICED_PROTECTION_REASON or protective_mark_deadline is not None

    if protective_mark_deadline is not None:

        now = _close_call('clock.protective_close_monotonic', time.monotonic, ())

        timeout = min(timeout, protective_mark_deadline - now)

        if timeout <= 0:

            return

    with _close_context(close_lock, (base,), {'timeout': timeout, 'bot_name': host.BOT_NAME}, role='core.symbol_locks.close_lock') as got:
        if not got:
            return
        d_live = _close_call('state.get', _close_attr('resolve.host.state', host, 'state').get, (base,), {})
        if d_live is None:
            return
        same_position_generation = _close_attr('resolve.service.same_position_generation', services, 'same_position_generation')
        same_generation = _close_call('service.same_position_generation', same_position_generation, (d_live, d,), {})
        if not same_generation and (protective_mark_deadline is not None or d_live != d):
            return
        physical_scope = is_futrend_physical_scope(host)
        if (d_live.get('position_type') != d.get('position_type')
                or d_live.get('buy_time') != d.get('buy_time')):
            return
        if ((protective_mark_deadline is not None
                and _close_call('clock.protective_close_monotonic', time.monotonic, ()) >= protective_mark_deadline)
                or (unpriced_protection and not matches_unpriced_protection_snapshot(d_live, d))):
            return
        if _close_call('service._has_futures_partial_exit_intent', _has_futures_partial_exit_intent, (d_live,), {}):
            if physical_scope:
                recover_futrend_physical_partial_under_lock(host, base, d_live, log_event)
                refreshed = _close_call('state.get', host.state.get, (base,), {})
                if (type(refreshed) is not dict
                        or not _close_call('service.same_position_generation', same_position_generation, (refreshed, d_live), {})
                        or refreshed.get('buy_time') != d_live.get('buy_time')
                        or refreshed.get('position_type') != d_live.get('position_type')
                        or _close_call('service._has_futures_partial_exit_intent', _has_futures_partial_exit_intent, (refreshed,), {})):
                    return
                d_live = refreshed
            else:
                _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: full close deferred while partial-exit recovery is pending', 'WARN',), {})
                return
        if ((protective_mark_deadline is not None
                and _close_call('clock.protective_close_monotonic', time.monotonic, ()) >= protective_mark_deadline)
                or (unpriced_protection and not matches_unpriced_protection_snapshot(d_live, d))):
            return
        d = d_live
        options = {} if protective_mark_deadline is None else {
            'protective_mark_deadline': protective_mark_deadline,
        }
        _close_call('host._close_inner', host._close_inner, (base, d, reason, calc_unrealized_pnl, price_move_pct, log_event, send_telegram, _utc, TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,), options)

def run_futrend_close_inner(host, services, base, d, reason, calc_unrealized_pnl, price_move_pct, log_event, send_telegram, _utc, tg_token, tg_chat, *,
                           protective_mark_deadline: float | None = None) -> None:
    if is_futrend_physical_scope(host):
        run_futrend_physical_full_exit(
            host, services, base, d, reason, log_event,
            protective_mark_deadline=protective_mark_deadline,
        )
        return
    if protective_mark_deadline is not None:
        return
    if host.simulation and (d.get('accounting_pending') or d.get('accounting_already_booked')
                            or d.get('verified_flat_pending_accounting')):
        return
    save_trade_db = _close_attr('resolve.service.save_trade_db', services, 'save_trade_db')
    _futures_full_exit_clear_fields = _close_attr('resolve.service._futures_full_exit_clear_fields', services, '_futures_full_exit_clear_fields')
    log_struct = _close_attr('resolve.service.log_struct', services, 'log_struct')
    full = f'{base}/USDT:USDT'
    blocked_fragments = getattr(host, '_close_fragment_recovery_blocked', None)
    if isinstance(blocked_fragments, set) and base in blocked_fragments:
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close blocked pending restart reconciliation of an undurable verified fill fragment', 'ERROR',), {})
        return
    sentinel = object()

    def _finite_float(value, default=0.0):
        if isinstance(value, bool):
            return default
        try:
            parsed = float(value)
        except Exception:
            return default
        return parsed if math.isfinite(parsed) else default

    def _positive_float(value, default=0.0):
        parsed = _finite_float(value, default)
        return parsed if parsed is not None and parsed > 0 else default

    def _nonnegative_float(value, default=0.0):
        parsed = _finite_float(value, default)
        return parsed if parsed is not None and parsed >= 0 else default

    def _required_positive(key):
        return _positive_float(d.get(key), None)

    def _optional_positive(key, default):
        if d.get(key, sentinel) is sentinel:
            return default
        return _positive_float(d.get(key), None)

    def _finite_non_bool_number(value) -> bool:
        if isinstance(value, bool):
            return False
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            return False
        return math.isfinite(parsed)

    def _pending_fragment_is_complete(p_amount, p_price, p_fee, state) -> bool:
        if abs(p_amount - amt) > max(1e-12, amt * 1e-09) or p_price <= 0:
            return False
        for key in ('pending_close_filled_amount', 'pending_close_notional_sum', 'pending_close_price', 'pending_close_fee'):
            raw = state.get(key)
            if raw is not None and (not _finite_non_bool_number(raw)):
                return False
        return _finite_non_bool_number(p_fee)

    def _log_invalid_pending_fragment() -> None:
        _defer_verified_flat_close = _close_attr('resolve.service._defer_verified_flat_close', services, '_defer_verified_flat_close')
        _close_call('service._defer_verified_flat_close', _defer_verified_flat_close, (host, base, d, reason, log_event,), {})
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: invalid pending close fragment - state kept for reconcile/offline accounting', 'WARN',), {})
    if d.get('verified_flat_pending_accounting'):
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: position already verified flat; waiting for reconcile/offline accounting', 'WARN',), {})
        return
    pos_type = d.get('position_type', 'LONG')
    entry = _required_positive('buy')
    margin = _required_positive('invested_usdt')
    lev = _required_positive('leverage')
    amt = _required_positive('amount')
    if entry is None or margin is None or lev is None or (amt is None):
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close accounting skipped due to invalid core state - state kept for review', 'WARN',), {})
        return
    close_fee = 0.0
    fill_price_known = False
    initial_entry_fee = _finite_float(d.get('initial_entry_fee', d.get('fees_paid', 0.0)), 0.0)
    original_amount = _nonnegative_float(d.get('original_amount', amt), 0.0)
    close_price = _optional_positive('last_price', entry)
    if close_price is None:
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close accounting skipped due to invalid close price - state kept for review', 'WARN',), {})
        return
    exch_oid = None
    futures_contract_size_or_none = _close_attr('resolve.service.futures_contract_size_or_none', services, 'futures_contract_size_or_none')
    cs = _close_call('service.position_contract_size', _close_attr('resolve.service.position_contract_size', services, 'position_contract_size'), (host, full, d, futures_contract_size_or_none,), {})
    live_close_already_verified = False
    if not host.simulation and d.get('pending_close_price'):
        _closed = False
        try:
            verify_position_closed = _close_attr('resolve.service.verify_position_closed', services, 'verify_position_closed')
            pending_close_values = _close_attr('resolve.service.pending_close_values', services, 'pending_close_values')
            _closed, _remaining = _close_call('service.verify_position_closed', verify_position_closed, (_close_attr('resolve.host.ex', host, 'ex'), full,), {'expected_position_side': pos_type})
            if _closed:
                _amt, _price, _fee, _oid = _close_call('service.pending_close_values', pending_close_values, (d,), {})
                if not _pending_fragment_is_complete(_amt, _price, _fee, d):
                    _log_invalid_pending_fragment()
                    return
                if _price > 0:
                    close_price = _price
                close_fee = _fee
                exch_oid = _oid or exch_oid
                live_close_already_verified = True
        except Exception:
            if _closed:
                _log_invalid_pending_fragment()
                return
    if host.simulation:
        taker_fee_rate = _close_attr('resolve.service.taker_fee_rate', services, 'taker_fee_rate')
        if cs > 0:
            close_fee += amt * cs * close_price * _close_call('service.taker_fee_rate', taker_fee_rate, (_close_attr('resolve.host.ex', host, 'ex'), f'{base}/USDT:USDT',), {})
    elif amt > 0 and (not live_close_already_verified):
        is_no_position_error = _close_attr('resolve.service.is_no_position_error', services, 'is_no_position_error')
        verify_position_closed = _close_attr('resolve.service.verify_position_closed', services, 'verify_position_closed')
        safe_amount_to_precision = _close_attr('resolve.service.safe_amount_to_precision', services, 'safe_amount_to_precision')
        lev_cap = max(1, int(math.ceil(lev)))
        try:
            pending_close_values = _close_attr('resolve.service.pending_close_values', services, 'pending_close_values')
            prior_filled, _px, _fee, _oid = _close_call('service.pending_close_values', pending_close_values, (d,), {})
        except Exception:
            prior_filled = 0.0
        close_amount = max(0.0, amt - prior_filled)
        try:
            close_amount = _nonnegative_float(_close_call('service.safe_amount_to_precision', safe_amount_to_precision, (_close_attr('resolve.host.ex', host, 'ex'), full, close_amount,), {}), 0.0)
        except Exception:
            pass
        if close_amount <= 0:
            _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close amount rounded to 0 - keeping state for retry', 'WARN',), {})
            return
        margin_mode = str(_close_leaf('host.C', host.C, ('MARGIN_MODE', 'isolated',), {}) or 'isolated').lower()
        try:
            close_side = 'sell' if pos_type == 'LONG' else 'buy'
            _recover_or_submit_futures_full_exit = _close_attr('resolve.service._recover_or_submit_futures_full_exit', services, '_recover_or_submit_futures_full_exit')
            order, close_amount, full_exit_order_terminal = _close_call('service._recover_or_submit_futures_full_exit', _recover_or_submit_futures_full_exit, (host, base, d,), {'symbol_full': full, 'requested_amount': close_amount, 'position_side': pos_type, 'close_side': close_side, 'margin_mode': margin_mode, 'leverage': lev_cap, 'action_label': f'trend close {base}', 'log_event': log_event})
            if order is None:
                return
        except Exception as e:
            if _close_call('service.is_no_position_error', is_no_position_error, (e,), {}):
                try:
                    _closed, _remaining = _close_call('service.verify_position_closed', verify_position_closed, (_close_attr('resolve.host.ex', host, 'ex'), full,), {'expected_position_side': pos_type})
                except Exception as ve:
                    _close_leaf('host._log_error', host._log_error, (f'trend verify-close-after-error {base}', ve,), {})
                    _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}]  {base}: close error looked flat but verification failed - kept for reconcile', 'WARN',), {})
                    return
                if _closed:
                    if not d.get('pending_close_order_id'):
                        _defer_verified_flat_close = _close_attr('resolve.service._defer_verified_flat_close', services, '_defer_verified_flat_close')
                        _close_call('service._defer_verified_flat_close', _defer_verified_flat_close, (host, base, d, reason, log_event,), {})
                        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: position already flat on exchange ({str(e)[:80]}) - keeping state for reconcile/offline accounting', 'WARN',), {})
                        return
                    _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: position already flat on exchange ({str(e)[:80]}) after our close order - booking pending close', 'WARN',), {})
                    try:
                        pending_close_values = _close_attr('resolve.service.pending_close_values', services, 'pending_close_values')
                        _amt, _price, _fee, _oid = _close_call('service.pending_close_values', pending_close_values, (d,), {})
                        if not _pending_fragment_is_complete(_amt, _price, _fee, d):
                            _log_invalid_pending_fragment()
                            return
                        if _price > 0:
                            close_price = _price
                        close_fee = _fee
                        exch_oid = _oid or d.get('pending_close_order_id') or exch_oid
                    except Exception:
                        _log_invalid_pending_fragment()
                        return
                    live_close_already_verified = True
                else:
                    _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}]  {base}: close error but {_remaining:.6f} contracts remain - kept for retry', 'WARN',), {})
                    return
            else:
                _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}]  {base}: close FAILED ({e})  KEPT for retry', 'ERROR',), {})
                _close_leaf('host._log_error', host._log_error, (f'trend close {base}', e,), {})
                return
        if not live_close_already_verified:
            exch_oid = _close_call('service.order_id_text_or_none', _close_attr('resolve.service.order_id_text_or_none', services, 'order_id_text_or_none'), (order.get('id'),), {}) or _close_call('service.order_id_text_or_none', _close_attr('resolve.service.order_id_text_or_none', services, 'order_id_text_or_none'), (order.get('orderId'),), {})
            try:
                _resolve_fill_price = _close_attr('resolve.service._resolve_fill_price', services, '_resolve_fill_price')
                close_price, _fill_src = _close_call('service._resolve_fill_price', _resolve_fill_price, (_close_attr('resolve.host.ex', host, 'ex'), full, order, close_price, log_event,), {'expected_side': close_side, 'expected_position_side': pos_type, 'expected_client_id': d.get('full_exit_client_order_id'), 'expected_amount': close_amount, 'contract_size': cs})
                fill_price_known = _fill_src in {'order', 'fetch_order', 'trades'}
            except Exception:
                fill_price_known = False
        if not live_close_already_verified:
            _verify_full_exit_coverage = _close_attr('resolve.service._verify_full_exit_coverage', services, '_verify_full_exit_coverage')
            evidence = _close_call('service._verify_full_exit_coverage', _verify_full_exit_coverage, (host, base, d, order,), {'symbol_full': full, 'close_amount': close_amount, 'close_price': close_price, 'price_known': fill_price_known, 'order_terminal': full_exit_order_terminal, 'contract_size': cs, 'position_side': pos_type, 'reason': reason, 'log_event': log_event})
            if evidence is None:
                return
            _amount, close_price, close_fee, exch_oid = evidence
    if not host.simulation and (d.get('unpriced_external_partials') or d.get('entry_price_unverified') is True):
        _defer_verified_flat_close = _close_attr('resolve.service._defer_verified_flat_close', services, '_defer_verified_flat_close')
        _close_call('service._defer_verified_flat_close', _defer_verified_flat_close, (host, base, d, reason, log_event,), {})
        return
    if host.simulation and d.get('funding_close_time') is not None:
        # Match the cutoff to the newly valued SIM close before writing its WAL.
        d = dict(d, funding_close_time=None)
    freeze_funding_close_time = _close_attr('resolve.service.freeze_funding_close_time', services, 'freeze_funding_close_time')
    sell_time = _close_call('service.freeze_funding_close_time', freeze_funding_close_time, (_close_attr('resolve.host.state', host, 'state'), base, d, _close_leaf('service.utc_time_str', _utc, (), {}),), {})
    if sell_time is None:
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: funding cutoff is not durable; accounting deferred', 'ERROR',), {})
        return
    profit_usdt = 0.0
    if entry > 0 and close_price > 0 and (margin > 0):
        pnl, _ = _close_call('service.math_calc_unrealized_pnl', calc_unrealized_pnl, (entry, close_price, margin, lev, pos_type,), {})
        safe_remaining_funding = _close_attr('resolve.service.safe_remaining_funding', services, 'safe_remaining_funding')
        safe_proportional_fee = _close_attr('resolve.service.safe_proportional_fee', services, 'safe_proportional_fee')
        partial_sold = bool(d.get('partial_sold'))
        funding = _finite_float(d.get('funding_paid'), 0.0)
        funding_resolution_pending = False
        funding_evidence = None
        funding_resolution = {}
        funding_requires_history = d.get('entry_funding_window_unverified') is True or d.get('accounting_pending_funding_unverified') is True
        funding_history_resolved = False
        funding_booked = _finite_float(d.get('funding_booked_on_partials'), 0.0)
        from trading.position_cash_runtime import (
            is_position_cash_candidate, resolve_position_cash_fragment, frozen_position_cash_fragment)
        stored_position_cash = (type(d.get('accounting_pending_funding_evidence')) is dict
            and d['accounting_pending_funding_evidence'].get('schema_version') == 2)
        position_cash_candidate = not host.simulation and (stored_position_cash or is_position_cash_candidate(
            d, bot_name=host.BOT_NAME, symbol=base, contract_size=cs))
        if position_cash_candidate:
            if (d.get('accounting_pending') is True and d.get('accounting_pending_funding_unverified') is not True
                    and type(d.get('accounting_pending_funding_evidence')) is dict
                    and d['accounting_pending_funding_evidence'].get('schema_version') == 2):
                cash_fragment = _close_call('service.frozen_position_cash_fragment', frozen_position_cash_fragment,
                    (d,), {'bot_name': host.BOT_NAME, 'symbol': base, 'sell_time': sell_time,
                    'closed_amount': amt, 'contract_size': cs, 'exchange_order_id': exch_oid})
            else:
                cash_fragment = _close_call('service.resolve_position_cash_fragment', resolve_position_cash_fragment,
                    (_close_attr('resolve.host.ex', host, 'ex'),), {'bot_name': host.BOT_NAME, 'symbol': base,
                    'row': d, 'sell_time': sell_time, 'closed_amount': amt, 'contract_size': cs,
                    'exchange_order_id': exch_oid})
            funding_resolution_pending = cash_fragment is None
            if cash_fragment is not None:
                funding, funding_evidence = cash_fragment
                funding_history_resolved = True
        elif not host.simulation:
            try:
                notional = margin * lev if margin > 0 else 0.0
                if partial_sold and amt > 0 and (original_amount > 0):
                    remaining_ratio = amt / original_amount
                    if 0 < remaining_ratio < 1:
                        notional = notional / remaining_ratio
                if funding_requires_history:
                    fetch_realized_funding = _close_attr('resolve.service.fetch_realized_funding', services, 'fetch_realized_funding')
                    fresh_funding = _close_call('service.fetch_realized_funding', fetch_realized_funding, (_close_attr('resolve.host.ex', host, 'ex'), full, d.get('buy_time'),), {'notional_usdt': notional, 'until_time_str': sell_time, '_history_evidence': funding_resolution, '_expected_position_type': pos_type})
                else:
                    fetch_or_estimate_funding = _close_attr('resolve.service.fetch_or_estimate_funding', services, 'fetch_or_estimate_funding')
                    fresh_funding = _close_call('service.fetch_or_estimate_funding', fetch_or_estimate_funding, (_close_attr('resolve.host.ex', host, 'ex'), full, d.get('buy_time'),), {'notional_usdt': notional, 'pos_type': pos_type, 'fallback_state_value': funding, 'until_time_str': sell_time, '_resolution_evidence': funding_resolution})
                fresh_funding = _finite_float(fresh_funding, None)
                funding_resolution_pending = fresh_funding is None
                if funding_requires_history:
                    funding_history_resolved = fresh_funding is not None
                if funding_resolution.get('source') == 'private_account_payments' and fresh_funding is not None:
                    allocate_private_funding_remaining = _close_attr('resolve.service.allocate_private_funding_remaining', services, 'allocate_private_funding_remaining')
                    fresh_funding = _close_call('service.allocate_private_funding_remaining', allocate_private_funding_remaining, (fresh_funding, d,), {})
                    if fresh_funding is None:
                        funding_resolution_pending = True
                if fresh_funding is not None:
                    funding = fresh_funding
            except Exception:
                funding_resolution_pending = True
        else:
            sim_fragment_funding = _close_attr('resolve.service.sim_fragment_funding', services, 'sim_fragment_funding')
            funding, funding_evidence = _close_call('service.sim_fragment_funding', sim_fragment_funding, (_close_attr('resolve.host.ex', host, 'ex'),), {'bot_name': host.BOT_NAME, 'symbol': base, 'row': d, 'sell_time': sell_time, 'closed_amount': amt, 'contract_size': cs, 'exchange_order_id': exch_oid})
        if not host.simulation and not position_cash_candidate and partial_sold and (original_amount > 0) and (funding_resolution.get('source') != 'private_account_payments'):
            funding = _close_call('service.safe_remaining_funding', safe_remaining_funding, (funding, amt, original_amount,), {'partial_sold': True, 'booked_on_partials': funding_booked, 'booked_on_partials_known': d.get('funding_booked_on_partials_known') is True})
        if not host.simulation and not position_cash_candidate:
            live_close_funding_evidence = _close_attr('resolve.service.live_close_funding_evidence', services, 'live_close_funding_evidence')
            funding_evidence = _close_call('service.live_close_funding_evidence', live_close_funding_evidence, (), {'bot_name': host.BOT_NAME, 'symbol': base, 'row': d, 'sell_time': sell_time, 'closed_amount': amt, 'contract_size': cs, 'booked_cost': funding, 'resolution': funding_resolution, 'exchange_order_id': exch_oid})
        entry_fee = _close_call('service.safe_proportional_fee', safe_proportional_fee, (initial_entry_fee, amt, original_amount,), {'partial_sold': partial_sold})
        profit_usdt = round(pnl - entry_fee - close_fee - funding, 4)
        move = _close_call('service.math_price_move_pct', price_move_pct, (entry, close_price, pos_type,), {})
        mfe_pct = max(0.0, move, _finite_float(d.get('max_profit_pct'), 0.0))
        mae_pct = min(0.0, move, _finite_float(d.get('min_profit_pct'), 0.0))
        giveback_pct = max(0.0, mfe_pct - move)
        try:
            _close_leaf('service.log_struct', log_struct, ('futrend_close_audit',), {'bot': host.BOT_NAME, 'symbol': base, 'mode': 'SIM' if host.simulation else 'LIVE', 'reason': reason, 'entry_price': entry, 'close_price': close_price, 'move_pct': move, 'profit_usdt': profit_usdt, 'mfe_pct': mfe_pct, 'mae_pct': mae_pct, 'giveback_pct': giveback_pct, 'max_profit_usdt': d.get('max_profit_usdt'), 'min_profit_usdt': d.get('min_profit_usdt'), 'trailing_armed': d.get('trailing_armed'), 'trailing_peak_move_pct': d.get('trailing_peak_move_pct'), 'trailing_stop_price': d.get('trailing_stop_price'), 'entry_shadow_would_block': d.get('entry_shadow_would_block'), 'entry_shadow_reasons': d.get('entry_shadow_reasons'), 'entry_quality_score': d.get('entry_quality_score'), 'entry_quality_label': d.get('entry_quality_label'), 'entry_quality_reasons': d.get('entry_quality_reasons')})
        except Exception:
            pass
        validated_close_accounting_mode_or_none = _close_attr('resolve.service.validated_close_accounting_mode_or_none', services, 'validated_close_accounting_mode_or_none')
        accounting_mode_is_sim = _close_call('service.validated_close_accounting_mode_or_none', validated_close_accounting_mode_or_none, (d, host.simulation,), {})
        if accounting_mode_is_sim is None:
            _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close accounting mode conflicts with runtime; state kept for recovery', 'ERROR',), {})
            return
        pending_close = {'accounting_pending': True, 'accounting_pending_reason': f'Trend {reason}', 'accounting_pending_sell_price': close_price, 'accounting_pending_sell_time': sell_time, 'accounting_pending_profit_pct': move, 'accounting_pending_profit_usdt': profit_usdt, 'accounting_pending_mode_is_sim': accounting_mode_is_sim, 'accounting_pending_fees_usdt': entry_fee + close_fee, 'accounting_pending_funding_paid': funding, 'accounting_pending_funding_evidence': funding_evidence, 'accounting_pending_exchange_order_id': exch_oid, 'accounting_pending_mfe_pct': mfe_pct, 'accounting_pending_mae_pct': mae_pct, 'accounting_pending_giveback_pct': giveback_pct, 'accounting_pending_entry_quality_score': d.get('entry_quality_score'), 'accounting_pending_entry_quality_label': d.get('entry_quality_label'), 'accounting_pending_entry_quality_reasons': d.get('entry_quality_reasons')}
        exit_cooldown_fields = _close_attr('resolve.service.exit_cooldown_fields', services, 'exit_cooldown_fields')
        pending_close.update(_close_call('service.exit_cooldown_fields', exit_cooldown_fields, (host, reason, profit_usdt, sell_time,), {}))
        if funding_resolution_pending:
            pending_close['accounting_pending_funding_unverified'] = True
        elif funding_history_resolved:
            pending_close['entry_funding_window_unverified'] = False
            pending_close['accounting_pending_funding_unverified'] = False
        if not host.simulation:
            pending_close.update(_close_call('service._futures_full_exit_clear_fields', _futures_full_exit_clear_fields, (), {}))
        same_position_generation = _close_attr('resolve.service.same_position_generation', services, 'same_position_generation')
        update_many_if_current = _close_attr('resolve.service.update_many_if_current', services, 'update_many_if_current')
        opening_fields = {key: d[key] for key in ('buy_time', 'position_type') if key in d}
        opening_guard = {'expected_fields': opening_fields} if opening_fields else {}
        try:
            pending_persisted = _close_call('service.update_many_if_current', update_many_if_current, (_close_attr('resolve.host.state', host, 'state'), base, pending_close, d,), opening_guard)
            getter = getattr(_close_attr('resolve.host.state', host, 'state'), 'get', None)
            if pending_persisted and callable(getter):
                current = _close_call('state.get', getter, (base,), {})
                pending_persisted = bool((_close_call('service.same_position_generation', same_position_generation, (current, d,), {}) or current == {**d, **pending_close}) and isinstance(current, dict)
                                         and all(current.get(key) == value for key, value in opening_fields.items())
                                         and all((current.get(key) == value for key, value in pending_close.items())))
        except Exception as state_err:
            pending_persisted = False
            _close_leaf('host._log_error', host._log_error, (f'trend full accounting write-ahead {base}', state_err,), {})
        if pending_persisted is not None and pending_persisted is not True:
            _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: verified flat close was not booked because its accounting recovery marker was not durable', 'ERROR',), {})
            return
        if funding_resolution_pending:
            _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: verified flat close kept for accounting recovery because exact funding history is unavailable', 'ERROR',), {})
            return
        accounting_ok = False
        try:
            accounting_ok = _close_call('service.save_trade_db', save_trade_db, (), {'bot_name': host.BOT_NAME, 'mode_is_sim': accounting_mode_is_sim, 'symbol': base, 'buy_price': entry, 'sell_price': close_price, 'buy_time': d.get('buy_time', ''), 'sell_time': sell_time, 'profit_pct': move, 'profit_usdt': profit_usdt, 'invested_usdt': margin, 'reason': f'Trend {reason}', 'is_futures': True, 'position_type': pos_type, 'leverage': lev, 'funding_paid': funding, 'funding_evidence': funding_evidence, 'fees_usdt': entry_fee + close_fee, 'exchange_order_id': exch_oid, 'mfe_pct': mfe_pct, 'mae_pct': mae_pct, 'giveback_pct': giveback_pct, 'entry_quality_score': d.get('entry_quality_score'), 'entry_quality_label': d.get('entry_quality_label'), 'entry_quality_reasons': d.get('entry_quality_reasons'), 'entry_id': d.get('entry_id')}) is True
            if not accounting_ok:
                raise RuntimeError('save_trade_db did not return True')
        except Exception as e:
            _close_leaf('host._log_error', host._log_error, (f'trend save_trade {base}', e,), {})
            _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: DB accounting failed after verified close ({e}) - state kept for recovery', 'WARN',), {})
            return
    else:
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close accounting skipped due to invalid state - state kept for review', 'WARN',), {})
        return
    cleanup_row = dict(d)
    cleanup_row.update(pending_close)
    cleanup_row.update({'accounting_already_booked': True, 'accounting_booked_sell_time': sell_time, 'accounting_booked_exchange_order_id': exch_oid, 'accounting_booked_reason': f'Trend {reason}'})
    _close_call('service.cleanup_accounted_close_state', _close_attr('resolve.service.cleanup_accounted_close_state', services, 'cleanup_accounted_close_state'), (host, base, cleanup_row,), {'log_event': log_event})
    _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] CLOSE {pos_type} {base} @ {close_price:.6f} ({reason}, PnL {profit_usdt:+.2f})', 'INFO',), {})
    try:
        if not host.simulation:
            _close_leaf('service.send_telegram', send_telegram, (tg_token, tg_chat, f"{('' if profit_usdt >= 0 else '')} [{host.BOT_NAME}] CLOSE {pos_type} {base}\nPnL {profit_usdt:+.2f} USDT  {reason}",), {})
    except Exception:
        pass

def recover_futrend_pending_partial_exit(host, services, base: str, snapshot: dict, curr: float) -> bool:
    """Prioritize a durable partial intent over every FUTREND full close."""
    if is_futrend_physical_scope(host):
        if not snapshot.get('partial_exit_client_order_id'):
            return False
        with services.close_lock(base, bot_name=host.BOT_NAME) as got:
            if got:
                live = _close_attr('resolve.host.state', host, 'state').get(base)
                if type(live) is dict:
                    recover_futrend_physical_partial_under_lock(host, base, live, services.log_event)
        return True
    FuturesExitsMixin = services.FuturesExitsMixin
    _has_futures_partial_exit_intent = services._has_futures_partial_exit_intent
    close_lock = services.close_lock
    calc_liquidation_price = services.calc_liquidation_price
    calc_unrealized_pnl = services.calc_unrealized_pnl
    get_maintenance_margin_rate = services.get_maintenance_margin_rate
    price_move_pct = services.price_move_pct
    if not _has_futures_partial_exit_intent(snapshot):
        return False
    with close_lock(base, bot_name=host.BOT_NAME) as got:
        if not got or not host.state.has(base):
            return True
        live = host.state.get(base) or snapshot
        if not _has_futures_partial_exit_intent(live):
            return True
        if FuturesExitsMixin._claim_conflict_blocks_monitor(host, base, live):
            return True
        pos_type = live.get('position_type')
        if pos_type not in {'LONG', 'SHORT'}:
            return True
        entry = FuturesExitsMixin._safe_positive_price(live.get('buy'))
        lev = FuturesExitsMixin._safe_positive_float(live.get('leverage'), 0.0)
        margin = FuturesExitsMixin._safe_positive_float(live.get('invested_usdt'), 0.0)
        if entry <= 0 or lev <= 0 or margin <= 0:
            return True
        move = price_move_pct(entry, curr, pos_type)
        _pnl, pnl_pct_margin = calc_unrealized_pnl(entry, curr, margin, lev, pos_type)
        mm = get_maintenance_margin_rate(host.ex, f'{base}/USDT:USDT')
        liq = FuturesExitsMixin._safe_positive_float(live.get('liquidation_price'), calc_liquidation_price(entry, lev, pos_type, mm))
        host._execute_partial_tp(base, live, curr, move, pnl_pct_margin, entry, liq, margin, lev, pos_type)
    return True

def cleanup_futrend_accounted_close_state(host, services, base: str, d: dict, log_event=None) -> bool:
    """Remove FUTREND dashboard/local state after close accounting exists."""
    from bot_utils.shutdown_control import close_position_direction_guard

    if is_futrend_physical_scope(host) and 'futures_physical_close_pending_v1' in d:
        # New carrier cleanup requires the finance owner's exact records/anchor
        # transaction. The old bool/booked marker cannot release this generation.
        wake_futrend_cash_maintenance(host)
        return False
    if log_event is None:
        _log_event = _close_attr('resolve.service.log_event', services, 'log_event')
        log_event = _log_event
    remove_futures_state = _close_attr('resolve.service.remove_futures_state', services, 'remove_futures_state')
    remove_with_restore_fields = _close_attr('resolve.service.remove_with_restore_fields', services, 'remove_with_restore_fields')
    update_many_if_current = _close_attr('resolve.service.update_many_if_current', services, 'update_many_if_current')
    _defer_offline_accounting_retry = _close_attr('resolve.service._defer_offline_accounting_retry', services, '_defer_offline_accounting_retry')
    _offline_accounting_retry_due = _close_attr('resolve.service._offline_accounting_retry_due', services, '_offline_accounting_retry_due')
    if not _close_call('service._offline_accounting_retry_due', _offline_accounting_retry_due, (d,), {}):
        return False
    replay_exit_cooldown = _close_attr('resolve.service.replay_exit_cooldown', services, 'replay_exit_cooldown')
    if not _close_call('service.replay_exit_cooldown', replay_exit_cooldown, (host, base, d,), {}):
        return False
    if _close_call('host._maybe_blacklist_bad_symbol', host._maybe_blacklist_bad_symbol, (base, d.get('accounting_pending_reason') or d.get('accounting_booked_reason') or '', d.get('accounting_pending_profit_usdt', 0.0), d.get('accounting_pending_profit_pct', 0.0),), {'log_event': log_event, 'recovery_row': d}) is False:
        return False
    restore = {'accounting_already_booked': True, 'accounting_booked_sell_time': d.get('accounting_booked_sell_time') or d.get('sell_time'), 'accounting_booked_exchange_order_id': d.get('accounting_booked_exchange_order_id') or d.get('exchange_order_id'), 'accounting_booked_reason': d.get('accounting_booked_reason') or d.get('accounting_pending_reason') or d.get('reason') or 'Trend close'}
    direction_guard = close_position_direction_guard(d)
    opening_guard = {}
    if direction_guard:
        opening_guard['expected_fields'] = {'buy_time': d['buy_time'], 'position_type': d['position_type']}
    try:
        _close_call('service.remove_futures_state', remove_futures_state, (base, host.BOT_NAME,), {'mode_is_sim': getattr(host, 'simulation', None), 'expected_opened_at': d.get('buy_time'), 'expected_entry_id': d.get('entry_id'), **direction_guard})
    except Exception as exc:
        _close_leaf('host._log_error', host._log_error, (f'trend remove_futures_state accounted {base}', exc,), {})
        try:
            keep = dict(restore)
            keep['futures_state_cleanup_pending'] = True
            _close_call('service.update_many_if_current', update_many_if_current, (_close_attr('resolve.host.state', host, 'state'), base, keep, d,), opening_guard)
        except Exception as state_exc:
            _close_leaf('host._log_error', host._log_error, (f'trend mark cleanup pending {base}', state_exc,), {})
        retry_delay = _close_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (host, base, d,), {})
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close already booked, but futures_state cleanup failed; state kept for retry in {retry_delay:.0f}s', 'WARN',), {})
        return False
    try:
        ok = _close_call('service.remove_with_restore_fields', remove_with_restore_fields, (_close_attr('resolve.host.state', host, 'state'), base, restore,), {'expected_row': d, **opening_guard})
    except Exception as exc:
        ok = False
        _close_leaf('host._log_error', host._log_error, (f'trend remove accounted state {base}', exc,), {})
    if not ok:
        retry_delay = _close_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (host, base, d,), {})
        _close_leaf('service.log_event', log_event, (f'[{host.BOT_NAME}] {base}: close already booked, but claim/state cleanup failed; state kept for retry in {retry_delay:.0f}s', 'WARN',), {})
        return False
    entry_id = d.get('entry_id')
    if isinstance(entry_id, str) and entry_id.strip():
        try:
            _close_call('service.remove_futures_state', remove_futures_state, (base, host.BOT_NAME,), {'mode_is_sim': getattr(host, 'simulation', None), 'expected_opened_at': d.get('buy_time'), 'expected_entry_id': entry_id})
        except Exception as exc:
            _close_leaf('host._log_error', host._log_error, (f'trend finalize futures_state cleanup {base}', exc,), {})
    return True

def futrend_position_contract_size(host, services, full: str, row: dict, _fallback_reader) -> float:
    """Resolve close accounting size from durable entry evidence first."""
    stored = [row.get(key) for key in ('entry_contract_size', 'contract_size') if key in row and row.get(key) is not None]
    if stored:
        validated = []
        for candidate in stored:
            value = _close_call('service.finite_float_or_none', _close_attr('resolve.service.finite_float_or_none', services, 'finite_float_or_none'), (candidate,), {})
            if value is None or value <= 0.0:
                return 0.0
            validated.append(value)
        if any((not math.isclose(value, validated[0], rel_tol=1e-12) for value in validated[1:])):
            return 0.0
        return validated[0]
    markets = getattr(_close_attr('resolve.host.ex', host, 'ex', None), 'markets', None) or {}
    market = markets.get(full) or {}
    info = market.get('info') if isinstance(market, dict) else {}
    if not isinstance(info, dict):
        info = {}
    explicit = [candidate for candidate in (market.get('contractSize') if isinstance(market, dict) else None, market.get('contract_size') if isinstance(market, dict) else None, info.get('contractSize'), info.get('contract_size')) if candidate is not None]
    if explicit:
        validated = []
        for candidate in explicit:
            value = _close_call('service.finite_float_or_none', _close_attr('resolve.service.finite_float_or_none', services, 'finite_float_or_none'), (candidate,), {})
            if value is None or value <= 0.0:
                return 0.0
            validated.append(value)
        if any((not math.isclose(value, validated[0], rel_tol=1e-12) for value in validated[1:])):
            return 0.0
        return validated[0]
    try:
        raw_value = _close_call('service.futures_contract_size_or_none', _fallback_reader, (_close_attr('resolve.host.ex', host, 'ex', None), full,), {})
        value = _close_call('service.finite_float_or_none', _close_attr('resolve.service.finite_float_or_none', services, 'finite_float_or_none'), (raw_value,), {})
    except Exception:
        raw_value = None
        value = None
    if value is not None and value > 0.0:
        return value
    if raw_value is not None:
        return 0.0
    amount = _close_call('service.safe_float', _close_attr('resolve.service.safe_float', services, 'safe_float'), (host, row.get('amount'), 0.0,), {})
    entry = _close_call('service.safe_float', _close_attr('resolve.service.safe_float', services, 'safe_float'), (host, row.get('buy'), 0.0,), {})
    margin = _close_call('service.safe_float', _close_attr('resolve.service.safe_float', services, 'safe_float'), (host, row.get('invested_usdt'), 0.0,), {})
    leverage = _close_call('service.safe_float', _close_attr('resolve.service.safe_float', services, 'safe_float'), (host, row.get('leverage'), 0.0,), {})
    if amount > 0.0 and entry > 0.0 and (margin > 0.0) and (leverage > 0.0):
        derived = margin * leverage / (amount * entry)
        if math.isfinite(derived) and derived > 0.0:
            return derived
    return 0.0

def futrend_finite_float_or_none(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        out = float(value)
    except Exception:
        return None
    return out if math.isfinite(out) else None

def futrend_safe_float(host, value, default: float=0.0) -> float:
    if isinstance(value, bool):
        return default
    try:
        out = float(value)
        return out if math.isfinite(out) else default
    except Exception:
        return default


def is_futrend_physical_scope(host):
    return getattr(host, 'BOT_NAME', None) == 'FUTREND' and getattr(host, 'simulation', None) is False


def wake_futrend_cash_maintenance(host):
    """Signal only; durable position/anchor state remains the authoritative work."""
    if is_futrend_physical_scope(host) and not host._shutdown_event.is_set():
        from threading import Event
        wakeup = getattr(host, '_futrend_cash_wakeup_event', None)
        if type(wakeup) is Event:
            wakeup.set()


def enqueue_futrend_cash_maintenance(host, trades, now_epoch):
    """Original due scheduling, with wakeup instead of monitor funding I/O."""
    from core.futures_bot_exits import _funding_refresh_active, _persist_futures_funding_schedule
    from trading.original_runtime_capture import invoke_original_monitor_port
    due = False
    for base, row in trades.items():
        if row.get('futures_physical_close_pending_v1') or any(row.get(key) for key in
                ('accounting_pending_partials', 'accounting_pending', 'verified_flat_pending_accounting')):
            due = True
            continue
        next_check = futrend_finite_float_or_none(row.get('funding_next_check_at'))
        if next_check is None or next_check <= 0:
            invoke_original_monitor_port(host, 'service.persist_monitor_funding_schedule',
                _persist_futures_funding_schedule, (host.state, base, row,
                now_epoch + host._FUNDING_REFRESH_INTERVAL_SEC + abs(hash(base)) % 600))
        elif not _funding_refresh_active(host, base, next_check):
            due = True
    if due:
        invoke_original_monitor_port(host, 'service.wake_monitor_cash_maintenance',
            wake_futrend_cash_maintenance, (host,))


def _physical_number(value, *, positive=False):
    if (type(value) not in (int, float) or not math.isfinite(value)
            or value < 0 or positive and value <= 0):
        raise ValueError('physical quantity/basis is unavailable')
    return value


def _physical_live_row(host, base, expected, *, record_state=False, allow_stopping=False):
    from bot_utils.trade_state import same_position_generation
    from trading.original_persistence_receipts import digest
    if not is_futrend_physical_scope(host) or (not allow_stopping and host._shutdown_event.is_set()):
        raise ValueError('physical FUTREND LIVE context is unavailable')
    if base in getattr(host, '_close_fragment_recovery_blocked', set()):
        raise ValueError('undurable physical execution recovery barrier is active')
    state = _close_attr('resolve.host.state', host, 'state') if record_state else host.state
    current = state.get(base)
    if (type(current) is not dict or not same_position_generation(current, expected)
            or digest(current.get('futures_physical_close_pending_v1')) != digest(expected.get('futures_physical_close_pending_v1'))
            or digest(current.get('futrend_exit_reporting_v1')) != digest(expected.get('futrend_exit_reporting_v1'))
            or digest(current.get('futrend_cash_abort_fence_v1')) != digest(expected.get('futrend_cash_abort_fence_v1'))
            or current.get('amount') != expected.get('amount')
            or current.get('invested_usdt') != expected.get('invested_usdt')
            or any(current.get(key) is not None and current.get(key) is not False for key in ('claim_registry_pending', 'claim_conflict', 'claim_release_pending'))):
        raise ValueError('physical state generation/revision/basis changed or mirror is pending')
    return current



def _physical_claim_mirror(host, base, row):
    """One original read snapshot binds aliases, bounded claim DATA and real fence."""
    from core.database import (get_connection, _strict_claim_extra_object,
        _literal_symbol_match_params)
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futures_physical_close_pending import validate_abort_fence_reference
    from trading.original_persistence_receipts import digest
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('physical claim read would inherit an active transaction')
    literal, slash, colon = _literal_symbol_match_params(base)
    conn.execute('BEGIN')
    try:
        records = conn.execute(
            "SELECT bot_name, symbol, state, amount, invested_usdt, buy_price, leverage, position_type, buy_time, "
            "CASE WHEN length(CAST(extra_json AS BLOB))<=65536 THEN extra_json END AS extra_json, "
            "length(CAST(extra_json AS BLOB)) AS extra_bytes FROM bot_open_positions "
            "WHERE (UPPER(TRIM(symbol))=? OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!' "
            "OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!') "
            "AND UPPER(TRIM(COALESCE(state,''))) NOT IN ('CLOSED','FLAT') "
            "AND UPPER(TRIM(COALESCE(position_type,'SPOT'))) <> 'SPOT' LIMIT 2",
            (literal, slash, colon)).fetchall()
        if len(records) != 1:
            raise ValueError('physical owner/alias claim is absent or ambiguous')
        claim = dict(records[0])
        if (claim['bot_name'] != host.BOT_NAME or claim['symbol'] != base or claim['state'] != 'OPEN'
                or type(claim['extra_bytes']) is not int or not 0 < claim['extra_bytes'] <= 65536):
            raise ValueError('physical owner or bounded claim metadata is unavailable')
        extra = _strict_claim_extra_object(claim['extra_json'])
        if (type(extra) is not dict or extra.get('entry_id') != row.get('entry_id')
                or claim['buy_time'] != row.get('buy_time')
                or claim['position_type'] != row.get('position_type')
                or not _physical_qty_equal(claim['amount'], row.get('amount'))
                or claim['invested_usdt'] != row.get('invested_usdt')
                or claim['buy_price'] != (row.get('buy_price') if row.get('buy_price') is not None else row.get('buy'))
                or claim['leverage'] != row.get('leverage')
                or digest(extra.get('futures_physical_close_pending_v1')) != digest(row.get('futures_physical_close_pending_v1'))
                or any(extra.get(key) is not None and extra.get(key) is not False for key in
                       ('claim_registry_pending', 'claim_conflict', 'claim_release_pending'))):
            raise ValueError('physical state differs from actual owner claim or release is pending')
        for prefix in ('partial_exit_', 'full_exit_'):
            for suffix in ('client_order_id', 'requested_amount', 'position_side', 'mode', 'created_at'):
                if extra.get(prefix + suffix) != row.get(prefix + suffix):
                    raise ValueError('physical claim intent differs from state')
        for key in ('original_amount', 'initial_entry_fee', 'fees_paid', 'funding_paid',
                'funding_booked_on_partials', 'funding_booked_on_partials_known',
                'entry_funding_window_unverified', 'entry_contract_size', 'entry_position_identity_v1',
                'partial_exit_observed_filled', 'partial_exit_outcome_uncertain',
                'full_exit_base_filled_amount', 'full_exit_base_notional_sum',
                'full_exit_base_fee', 'full_exit_outcome_uncertain'):
            if extra.get(key) != row.get(key):
                raise ValueError('physical frozen basis differs from actual claim')
        for key in ('futrend_exit_reporting_v1', 'futrend_zero_terminal_checkpoint_v1'):
            if digest(extra.get(key)) != digest(row.get(key)):
                raise ValueError('physical retained report/zero checkpoint differs from actual claim')
        if any((key in extra) != (key in row) for key in ('initial_entry_fee', 'fees_paid')):
            raise ValueError('original entry-fee/fallback key presence differs from actual claim')
        fence_field = 'futrend_cash_abort_fence_v1'
        if fence_field in row or fence_field in extra:
            from core.database import _verify_futrend_cash_abort_fence_reference_db
            if fence_field not in row or fence_field not in extra or row[fence_field] != extra[fence_field]:
                raise ValueError('physical abort fence reference differs from actual claim')
            scope = runtime_scope(host)
            reference = validate_abort_fence_reference(row[fence_field], row=row,
                bot_name=host.BOT_NAME, mode_is_sim=False, runtime_scope=scope)
            _verify_futrend_cash_abort_fence_reference_db(conn, reference,
                runtime_scope=scope, entry_id=row['entry_id'])
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    if conn.in_transaction:
        raise ValueError('physical claim snapshot did not finish before SDK boundary')


def prepare_futrend_physical_reduce(host, base, row, contract_size):
    """Close-lock caller: initialize once with absence CAS, never migrate history."""
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futures_physical_close_pending import (
        FIELD, initialize_physical_pending, validate_physical_pending,
    )
    current = _physical_live_row(host, base, row)
    scope = runtime_scope(host)
    _physical_number(contract_size, positive=True)
    if FIELD not in current:
        if (current.get('pending_close_filled_amount') or current.get('full_exit_base_filled_amount')
                or current.get('unpriced_external_partials') or current.get('accounting_pending')):
            raise ValueError('legacy execution/accounting history requires its own proven migration')
        patch = initialize_physical_pending(current, symbol=base, scope=scope,
            contract_size=contract_size, bot_name=host.BOT_NAME, mode_is_sim=False, runtime_scope=scope)
        if _close_call('state.physical_initialize', host.state.update_many, (base, patch),
            {'expected_row': current, 'require_carrier_absent': True}) is not True:
            raise ValueError('initial physical carrier was not durable')
        expected = {**current, **patch}
        current = _physical_live_row(host, base, expected)
    validate_physical_pending(current[FIELD], row=current, bot_name=host.BOT_NAME,
        mode_is_sim=False, symbol=base, runtime_scope=scope)
    if current[FIELD]['contract_size'] != contract_size or current[FIELD]['remaining_contracts'] <= 0:
        raise ValueError('physical contract size or residual is unavailable')
    _physical_claim_mirror(host, base, current)
    return current


def _native_physical_position_quantity(response, *, native_symbol, expected_side, expected_pid):
    from trading.position_funding import _raw, _integer, _decimal
    from bot_utils.futures_order import _position_contracts_abs
    if (type(native_symbol) is not str or not 1 <= len(native_symbol) <= 128
            or any(character not in 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_' for character in native_symbol)
            or type(expected_side) is not int or expected_side not in (1, 2)):
        raise ValueError('native physical symbol/side binding is unavailable')
    if (type(response) is not dict or response.get('success') is not True
            or _integer(response.get('code')) != 0
            or type(response.get('data')) is not list or len(response['data']) > 5000
            or set(response) - {'success', 'code', 'data', 'message', 'msg'}):
        raise ValueError('complete native MEXC positions envelope is unavailable')
    _raw(response, 8 * 1024 * 1024)
    pids, matching = set(), []
    for native in response['data']:
        if type(native) is not dict:
            raise ValueError('native position row is unavailable')
        symbol = native.get('symbol')
        if (type(symbol) is not str or not 1 <= len(symbol) <= 128
                or any(character not in 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_' for character in symbol)):
            raise ValueError('native position symbol is unavailable')
        pid = str(_integer(native.get('positionId'), positive=True))
        side = _integer(native.get('positionType'), positive=True)
        if pid in pids or side not in (1, 2):
            raise ValueError('native position identity/side is contradictory')
        pids.add(pid)
        # MEXC's documented native statuses are 1 holding, 2 system-held,
        # 3 closed. Airdrop positions have distinct semantics, so this adapter
        # defers instead of normalizing or discarding their positive volume.
        state = _integer(native.get('state'))
        if state not in (1, 2, 3):
            raise ValueError('native MEXC position state is unavailable')
        if type(native.get('positionDrop')) is not bool or native['positionDrop'] is not False:
            raise ValueError('native MEXC airdrop semantics are unsupported')
        exact = _decimal(native.get('holdVol'))
        if (state in (1, 2) and exact <= 0) or (state == 3 and exact != 0):
            raise ValueError('native MEXC state and hold volume contradict')
        if exact < 0:
            raise ValueError('native MEXC hold volume is negative')
        amount = _physical_number(_position_contracts_abs({'contracts': native.get('holdVol')}))
        if exact != 0 and amount == 0:
            raise ValueError('positive native hold volume cannot become zero')
        if symbol == native_symbol and side == expected_side:
            if amount > 0 and expected_pid is not None and pid != expected_pid:
                raise ValueError('native current position belongs to another original PID')
            matching.append(amount)
    if len(matching) > 1:
        raise ValueError('native physical side position is ambiguous')
    return matching[0] if matching else 0.0


class _BitgetPhysicalNotSent(ValueError):
    """A local guard failed before the native Bitget submit was called."""


def _bitget_physical_io(host, base):
    """Pin one native Classic linear swap receiver for position/order I/O."""
    from ccxt.bitget import bitget
    from bot_utils.thread_exchange import ThreadLocalExchange
    from bot_utils.api_budget import ApiCallReservation, record_api_error, try_consume_api_call
    from bot_utils.futures_order import FuturesOrderDeadlineExpired
    from config.exchange_config import enable_single_rpc_source_mode
    from trading.futrend_cash_sources import _require_idle_thread_database
    from trading.futrend_cash_worker import _settings, _warm_market
    from trading.original_close_capture import _position_request_target
    import re

    wrapper = host.ex
    if (not is_futrend_physical_scope(host) or type(wrapper) is not ThreadLocalExchange
            or type(wrapper.base) is not bitget):
        raise ValueError('Bitget physical close requires the original Classic TLS client')
    base_client = wrapper.base
    client = ThreadLocalExchange._get_clone(wrapper)
    base_session, session = base_client.session, client.session
    settings = _settings(base_client)
    credentials = (base_client.apiKey, base_client.secret, base_client.password)
    if any(type(value) is not str or not value for value in credentials):
        raise ValueError('Bitget Classic private account credentials are unavailable')

    def current():
        return (host.ex is wrapper and wrapper.base is base_client and type(client) is bitget
                and client is not base_client and session is not None and session is not base_session
                and client.session is session and base_client.session is base_session
                and (client.apiKey, client.secret, client.password) == credentials
                and (base_client.apiKey, base_client.secret, base_client.password) == credentials
                and _settings(client) == _settings(base_client) == settings
                and _position_request_target(host, client.request))

    if not current() or client.options.get('uta', False) is not False:
        raise ValueError('Bitget physical close receiver or Classic mode is unavailable')
    full = base + '/USDT:USDT'
    _warm_market(client, full)
    market = client.markets[full]
    if (market.get('symbol') != full or market.get('swap') is not True
            or market.get('linear') is not True or market.get('settleId') != 'USDT'
            or market.get('contractSize') != 1
            or not re.fullmatch(r'[A-Z0-9]{1,64}USDT', str(market.get('id', '')))):
        raise ValueError('Bitget physical close market is not a Classic USDT linear swap')

    def request(endpoint, path, method, params, *, deadline=None, before_submit=None):
        try:
            if host._shutdown_event.is_set() or not current():
                raise ValueError('Bitget physical request is stopping or stale')
            _require_idle_thread_database()
            reservation = _close_call('service.try_consume_api_call', try_consume_api_call,
                (endpoint,), {'critical': True, 'return_reservation': True})
            if type(reservation) is not ApiCallReservation or reservation.allowed is not True:
                raise ValueError('Bitget physical request budget denied')
            _require_idle_thread_database()
            if host._shutdown_event.is_set() or not current():
                raise ValueError('Bitget physical request stopped after budget admission')
            if before_submit is not None:
                before_submit()
            if deadline is not None and time.monotonic() >= deadline:
                raise FuturesOrderDeadlineExpired('Bitget protective close expired before native submit')
            prior_rpc_mode = getattr(client, '_nonce_selfheal_single_rpc', None)
            enable_single_rpc_source_mode(client)
        except FuturesOrderDeadlineExpired:
            raise
        except Exception as error:
            if before_submit is not None:
                raise _BitgetPhysicalNotSent(str(error)) from error
            raise
        try:
            response = client.request(path, ['private', 'mix'], method,
                {'productType': 'USDT-FUTURES', **params, 'maxRetriesOnFailure': 0},
                config={'cost': 1})
            if not current():
                raise ValueError('Bitget physical request receiver changed after transport')
            if type(response) is not dict or response.get('code') != '00000':
                raise ValueError('Bitget physical request lacks a successful native envelope')
            return response
        except Exception:
            _close_call('service.record_api_error', record_api_error, (endpoint, reservation), {})
            raise
        finally:
            client._nonce_selfheal_single_rpc = prior_rpc_mode

    return client, market, request


def _bitget_physical_position(response, native_symbol, side):
    from trading.position_funding import _decimal, _raw
    import re

    rows = response.get('data')
    if (type(rows) is not list or len(rows) > 5000
            or set(response) - {'code', 'msg', 'requestTime', 'data'}):
        raise ValueError('Bitget complete Classic positions envelope is unavailable')
    _raw(response, 8 * 1024 * 1024)
    positions, modes = {}, {}
    for row in rows:
        if type(row) is not dict:
            raise ValueError('Bitget Classic position is unavailable')
        symbol, leg = row.get('symbol'), row.get('holdSide')
        mode, margin = row.get('posMode'), row.get('marginMode')
        if (type(symbol) is not str or not re.fullmatch(r'[A-Z0-9]{1,64}USDT', symbol)
                or leg not in ('long', 'short') or row.get('marginCoin') != 'USDT'
                or mode not in ('hedge_mode', 'one_way_mode')
                or margin not in ('crossed', 'isolated') or (symbol, leg) in positions
                or symbol in modes and (modes[symbol] != mode or mode == 'one_way_mode')):
            raise ValueError('Bitget Classic symbol, mode or position leg is ambiguous')
        total, available, locked = (_decimal(row.get(key)) for key in ('total', 'available', 'locked'))
        if min(total, available, locked) < 0 or total != available + locked:
            raise ValueError('Bitget Classic position quantity is contradictory')
        modes[symbol] = mode
        positions[symbol, leg] = total, available, margin
    total, available, margin = positions.get((native_symbol, side), (0, 0, None))
    quantity = _physical_number(float(total))
    if total > 0 and quantity == 0:
        raise ValueError('Positive Bitget position quantity cannot become zero')
    return quantity, available, modes.get(native_symbol), margin


def _bitget_physical_remaining(host, base, position_side, *, io=None):
    from trading.original_persistence_receipts import digest
    if position_side not in ('LONG', 'SHORT'):
        raise ValueError('Bitget physical position leg is unavailable')
    row = host.state.get(base)
    if (type(row) is not dict or row.get('position_type') != position_side
            or row.get('entry_position_identity_v1') is not None
            or row.get('entry_contract_size', row.get('contract_size')) != 1):
        raise ValueError('Bitget existing physical position basis is unavailable')
    _, market, request = io if io is not None else _bitget_physical_io(host, base)
    symbol, side = market['id'], position_side.lower()
    reads, snapshots = [], []
    for endpoint in ('fetch_positions:scoped', 'fetch_positions:global'):
        _, before = _physical_close_observation()
        response = request(endpoint, 'v2/mix/position/all-position', 'GET', {'marginCoin': 'USDT'})
        snapshot = _bitget_physical_position(response, symbol, side)
        _, after = _physical_close_observation()
        snapshots.append(snapshot)
        reads.append(dict(endpoint=endpoint, response_sha256=digest(response),
            native_symbol=symbol, side=side, position_mode=snapshot[2],
            remaining_contracts=snapshot[0], observation_interval_ms=[before[0], after[1]]))
    if snapshots[0] != snapshots[1]:
        raise ValueError('Bitget complete Classic position snapshots contradict')
    amount, available, mode, margin = snapshots[1]
    return dict(remaining_contracts=amount, available_contracts=available,
                position_mode=mode, margin_mode=margin, reads=reads)


def _fresh_physical_remaining(host, base, position_side, *, with_evidence=False):
    if getattr(host.ex, 'id', None) == 'bitget':
        observed = _bitget_physical_remaining(host, base, position_side)
        return observed if with_evidence else observed['remaining_contracts']
    from trading.futrend_cash_sources import _require_idle_thread_database
    from trading.original_persistence_receipts import digest
    evidence = []
    from bot_utils.thread_exchange import ThreadLocalExchange
    from bot_utils.api_budget import ApiCallReservation, try_consume_api_call, record_api_error
    from trading.original_close_capture import _position_request_target
    from trading.futrend_cash_worker import _warm_market, _settings
    from trading.original_position_identity import normalize_entry_position_identity
    if (not is_futrend_physical_scope(host)
            or type(host.ex) is not ThreadLocalExchange or host.ex.id != 'mexc'):
        raise ValueError('this complete native physical position reader supports MEXC TLS clients only')
    client = ThreadLocalExchange._get_clone(host.ex)
    wrapper, base_client = host.ex, host.ex.base
    base_session = base_client.session
    if (client is host.ex.base or client.session is None or client.session is host.ex.base.session
            or not _position_request_target(host, client.request)):
        raise ValueError('native protective position request has another client/session owner')
    session = client.session
    settings = _settings(host.ex.base)
    if _settings(client) != settings:
        raise ValueError('native protective client differs from original limiter/options policy')
    full = base + '/USDT:USDT'
    _warm_market(client, full)
    market = client.markets[full]
    native_symbol = market['id']
    expected_side = {'LONG': 1, 'SHORT': 2}.get(position_side)
    if expected_side is None:
        raise ValueError('physical position side is unavailable')
    row = host.state.get(base)
    if type(row) is not dict:
        raise ValueError('physical position generation is unavailable')
    expected_pid = None
    if row.get('entry_position_identity_v1') is not None:
        identity = normalize_entry_position_identity(row['entry_position_identity_v1'],
            entry_id=row.get('entry_id'), symbol=full,
            contract_size=row.get('entry_contract_size', row.get('contract_size')))
        expected_pid = identity['position_id']

    def read(endpoint):
        def current_client():
            return (host.ex is wrapper and wrapper.base is base_client
                    and base_client.session is base_session and base_session is not session
                    and client.session is session and _settings(client) == settings
                    and _settings(base_client) == settings
                    and _position_request_target(host, client.request))
        if host._shutdown_event.is_set() or not current_client():
            raise ValueError('native protective position request is stopping or stale')
        _require_idle_thread_database()
        reservation = _close_call('service.try_consume_api_call', try_consume_api_call,
            (endpoint,), {'critical': True, 'return_reservation': True})
        if type(reservation) is not ApiCallReservation or reservation.allowed is not True:
            raise ValueError('original protective position budget denied this request')
        _require_idle_thread_database()
        if host._shutdown_event.is_set() or not current_client():
            raise ValueError('native protective position request stopped after budget admission')
        try:
            _, before = _physical_close_observation()
            response = _close_leaf('exchange.request_protective_positions', client.request,
                ('position/open_positions', ['contract', 'private'], 'GET', {'maxRetriesOnFailure': 0}),
                {'config': {'cost': 2}})
            if not current_client():
                raise ValueError('native protective position receiver changed after the request')
            quantity = _native_physical_position_quantity(response, native_symbol=native_symbol,
                expected_side=expected_side, expected_pid=expected_pid)
            _, after = _physical_close_observation()
            evidence.append(dict(endpoint=endpoint, response_sha256=digest(response),
                native_symbol=native_symbol, side=expected_side, position_id=expected_pid,
                remaining_contracts=quantity, observation_interval_ms=[before[0], after[1]]))
            return quantity
        except Exception:
            _close_call('service.record_api_error', record_api_error, (endpoint, reservation), {})
            raise

    # These are two genuine complete native account snapshots, locally selected
    # by the original market symbol/side/PID. No remote symbol/PID filter is claimed.
    first = read('fetch_positions:scoped')
    second = read('fetch_positions:global')
    if (first == 0) != (second == 0) or not _physical_qty_equal(first, second):
        raise ValueError('complete native position snapshots contradict')
    return (dict(remaining_contracts=second, reads=evidence) if with_evidence else second)


def retain_futrend_exit_reporting(host, base, row, *, kind, reason,
                                  trigger_move_pct, liquidation_price, origin, allow_stopping=False):
    """Persist the actual caller's report after durable CID and before submit.

    A retained marker is immutable. Recovery without a retained marker records
    only this real recovery caller's facts and explicitly labels their origin.
    """
    from copy import deepcopy
    from trading.futures_physical_close_pending import (FIELD, REPORT_FIELD,
        REPORT_ROW_FIELDS, validate_reporting_intent)
    current = _physical_live_row(host, base, row, allow_stopping=allow_stopping)
    _physical_claim_mirror(host, base, current)
    marker = current.get(REPORT_FIELD)
    prefix = 'partial_exit_' if kind == 'partial' else 'full_exit_'
    if marker is not None:
        marker = validate_reporting_intent(marker, row=current)
        if marker['kind'] != kind or marker['client_id'] != current.get(prefix + 'client_order_id'):
            raise ValueError('retained physical report belongs to another actual intent')
        return current
    if kind not in ('partial', 'full') or origin not in ('trigger', 'recovery'):
        raise ValueError('original physical report kind/origin is unavailable')
    # Native replay observes the original mapping order across processes.
    snapshot = {key: deepcopy(current.get(key)) if origin == 'trigger' else None
                for key in sorted(REPORT_ROW_FIELDS)}
    if origin == 'recovery':
        reason = ('Partial Take-Profit [recovery]' if kind == 'partial'
                  else 'Trend recovery (original reason unknown)')
        trigger_move_pct, liquidation_price = None, None
    snapshot.update(reason=reason, trigger_move_pct=trigger_move_pct,
                    liquidation_price=liquidation_price,
                    partial_sold=bool(current.get('partial_sold')))
    marker = dict(schema=1, entry_id=current['entry_id'], kind=kind,
                  client_id=current.get(prefix + 'client_order_id'), basis=origin,
                  reporting_snapshot=snapshot)
    validate_reporting_intent(marker, row=current)
    patch = {REPORT_FIELD: marker}
    if _close_call('state.physical_reporting', host.state.update_many, (base, patch),
            {'expected_row': current, 'expected_carrier_revision': current[FIELD]['revision']}) is not True:
        raise ValueError('actual physical reporting intent was not durable')
    fresh = _physical_live_row(host, base, {**current, **patch}, allow_stopping=allow_stopping)
    _physical_claim_mirror(host, base, fresh)
    return fresh


def checkpoint_futrend_zero_terminal(host, base, row, order, *, kind):
    """Actual terminal-zero + unchanged independent native reads, no fake fill."""
    from bot_utils.futures_order import _order_confirmed_terminal_zero_fill, _explicit_order_ids
    from trading.futures_physical_close_pending import FIELD, REPORT_FIELD, validate_reporting_intent
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.original_persistence_receipts import digest
    current = _physical_live_row(host, base, row)
    marker = validate_reporting_intent(current.get(REPORT_FIELD), row=current)
    if marker['kind'] != kind or not _positive_physical_order(host, base, current, order, kind):
        return False
    if not _order_confirmed_terminal_zero_fill(order) or _physical_number(order.get('filled')) != 0:
        return False
    _physical_claim_mirror(host, base, current)
    observed = _fresh_physical_remaining(host, base, current['position_type'], with_evidence=True)
    if (getattr(host.ex, 'id', None) == 'bitget'
            and observed.get('position_mode') != order['info']['posMode']):
        return False
    remaining = current[FIELD]['remaining_contracts']
    reads = observed['reads']
    if (len(reads) != 2 or observed['remaining_contracts'] != remaining
            or any(value['remaining_contracts'] != remaining for value in reads)):
        return False
    current = _physical_live_row(host, base, current)
    _physical_claim_mirror(host, base, current)
    prefix = 'partial_exit_' if kind == 'partial' else 'full_exit_'
    evidence = dict(order_id=next(iter(_explicit_order_ids(order))),
        requested_contracts=current[prefix + 'requested_amount'],
        terminal_status=order['status'].strip().lower(), terminal_filled_contracts=0.,
        observed_remaining_contracts=remaining,
        observation_interval_ms=[reads[0]['observation_interval_ms'][0], reads[-1]['observation_interval_ms'][1]],
        order_sha256=digest(order), position_reads_sha256=digest(reads))
    revision = current[FIELD]['revision']
    if _close_call('state.physical_zero_terminal', host.state.clear_futrend_zero_terminal_intent,
            (base,), {'expected_row': current, 'expected_carrier_revision': revision,
                      'zero_evidence': evidence, 'runtime_scope': runtime_scope(host)}) is not True:
        return False
    fresh = host.state.get(base)
    from bot_utils.trade_state import same_position_generation
    if (type(fresh) is not dict or not same_position_generation(fresh, current)
            or fresh.get(REPORT_FIELD) is not None or fresh.get(prefix + 'client_order_id') is not None
            or fresh.get(FIELD, {}).get('revision') != revision + 1):
        return False
    _physical_claim_mirror(host, base, fresh)
    return True


def require_futrend_physical_submit(host, base, row, requested_amount):
    """Inside original registry_order_guard, immediately before original submit."""
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futures_physical_close_pending import FIELD, reserve_physical_capacity
    current = _physical_live_row(host, base, row)
    _physical_claim_mirror(host, base, current)
    reserve_physical_capacity(current, bot_name=host.BOT_NAME, mode_is_sim=False,
                              symbol=base, runtime_scope=runtime_scope(host))
    remaining = current[FIELD]['remaining_contracts']
    if _physical_number(requested_amount, positive=True) > remaining + _physical_qty_tolerance(remaining):
        raise ValueError('physical submission exceeds the durable residual')
    bitget = getattr(host.ex, 'id', None) == 'bitget'
    io = _bitget_physical_io(host, base) if bitget else None
    observed = (_bitget_physical_remaining(host, base, current['position_type'], io=io)
                if bitget else None)
    exchange_remaining = (observed['remaining_contracts'] if observed is not None else
                          _fresh_physical_remaining(host, base, current['position_type']))
    if not _physical_qty_equal(exchange_remaining, remaining):
        raise ValueError('fresh private residual differs before physical submission')
    if observed is not None:
        from decimal import Decimal
        if (observed['position_mode'] is None
                or observed['available_contracts'] < Decimal(str(requested_amount))):
            raise ValueError('Bitget Classic leg or available reduction quantity is unavailable')
    # The network read above cannot license a stale same-generation carrier.
    _physical_live_row(host, base, current)
    _physical_claim_mirror(host, base, current)
    return (io, observed) if bitget else None


def _bitget_physical_detail(host, base, row, kind, *, io=None, expected_order_id=None, expected_mode=None):
    client, market, request = io if io is not None else _bitget_physical_io(host, base)
    cid = row.get(kind + '_exit_client_order_id')
    if type(cid) is not str or not cid:
        raise ValueError('Bitget physical detail lacks a durable client ID')
    native_id = market['id']
    detail = request('fetch_order', 'v2/mix/order/detail', 'GET',
                     {'symbol': native_id, 'clientOid': cid}).get('data')
    if (type(detail) is not dict
            or (expected_order_id is not None and detail.get('orderId') != expected_order_id)
            or (expected_mode is not None and detail.get('posMode') != expected_mode)):
        raise ValueError('Bitget physical detail differs from the original submit')
    if detail.get('symbol') != native_id:
        return None
    order = client.parse_order(detail, market)
    return order if _positive_physical_order(
        host, base, row, order, kind, bitget_market_id=native_id) else None


def _submit_bitget_physical_reduce(host, base, row, kind, amount, preflight, *, deadline=None):
    from trading.position_funding import _decimal
    from decimal import Decimal
    io, observed = preflight
    client, market, request = io
    side, mode = row['position_type'], observed['position_mode']
    cid = row[kind + '_exit_client_order_id']
    try:
        size = client.amount_to_precision(market['symbol'], amount)
        if _decimal(size) != Decimal(str(amount)):
            raise ValueError('Bitget physical close precision differs from its durable intent')
    except Exception as error:
        raise _BitgetPhysicalNotSent(str(error)) from error
    params = {'symbol': market['id'], 'marginCoin': 'USDT',
              'marginMode': observed['margin_mode'], 'orderType': 'market',
              'size': size, 'clientOid': cid}
    if mode == 'hedge_mode':
        params.update(side='buy' if side == 'LONG' else 'sell', tradeSide='close')
    elif mode == 'one_way_mode':
        params.update(side='sell' if side == 'LONG' else 'buy', reduceOnly='YES')
    else:
        raise _BitgetPhysicalNotSent('Bitget physical close mode is unavailable')

    def before_submit():
        _physical_live_row(host, base, row)
        _physical_claim_mirror(host, base, row)
        if kind == 'partial' and host._shutdown_event.is_set():
            raise _BitgetPhysicalNotSent('Bitget physical partial stopped before dispatch')

    ack = request('create_order', 'v2/mix/order/place-order', 'POST', params,
                  deadline=deadline, before_submit=before_submit).get('data')
    if type(ack) is not dict or ack.get('clientOid') not in (None, cid):
        raise ValueError('Bitget physical submit acknowledgment conflicts with its durable intent')
    oid = ack.get('orderId')
    if oid is not None and (type(oid) is not str or not oid):
        raise ValueError('Bitget physical submit acknowledgment order ID is invalid')
    return _bitget_physical_detail(host, base, row, kind, io=io,
                                  expected_order_id=oid, expected_mode=mode)


def _physical_observed_fee(order):
    """Use only actual USDT fee payloads; never call fee refetch/conversion I/O."""
    from bot_utils.futures_order import _extract_order_fee_futures_known
    fees = order.get('fees')
    rows = fees if type(fees) is list and fees else [order.get('fee')]
    if not rows or any(type(fee) is not dict or fee.get('currency') != 'USDT'
            or type(fee.get('cost')) not in (int, float) or not math.isfinite(fee['cost']) for fee in rows):
        return None, 'unknown'
    cost, known = _extract_order_fee_futures_known(order)
    return (cost, 'observed') if known else (None, 'unknown')


def _physical_qty_tolerance(reference):
    # Same contracts tolerance as original order request/recovery checks.
    return max(1e-12, abs(reference) * 1e-9)


def _physical_qty_equal(left, right):
    left, right = _physical_number(left), _physical_number(right)
    return abs(left - right) <= _physical_qty_tolerance(max(left, right))


def _positive_physical_order(host, base, row, order, kind, *, bitget_market_id=None):
    """Positive native response fields, in addition to original conflict checks."""
    from bot_utils.futures_order import (_explicit_order_ids, _explicit_client_order_ids,
        _order_refresh_conflicts, _exchange_id, _mexc_contract_action,
        _normalize_order_side, _normalize_order_position_side, _normalize_order_bool)
    if type(order) is not dict:
        return False
    prefix = 'partial_exit_' if kind == 'partial' else 'full_exit_'
    cid, requested = row.get(prefix + 'client_order_id'), row.get(prefix + 'requested_amount')
    expected_side = 'sell' if row['position_type'] == 'LONG' else 'buy'
    if (type(cid) is not str or _explicit_client_order_ids(order) != {cid}
            or len(_explicit_order_ids(order)) != 1 or order.get('symbol') != base + '/USDT:USDT'
            or row.get(prefix + 'position_side') != row['position_type']
            or row.get(prefix + 'mode') != 'LIVE'):
        return False
    try:
        amount = _physical_number(order.get('amount'), positive=True)
        filled = _physical_number(order.get('filled'))
        requested = _physical_number(requested, positive=True)
    except (ValueError, TypeError, OverflowError):
        return False
    if not _physical_qty_equal(amount, requested) or filled > requested + _physical_qty_tolerance(requested):
        return False
    venue = _exchange_id(host.ex)
    info = order.get('info') if type(order.get('info')) is dict else {}
    if venue == 'bitget':
        from trading.position_funding import _decimal
        from decimal import Decimal
        if bitget_market_id is None:
            # Checkpoint revalidates the native identifier of the canonical market.
            _, market, _ = _bitget_physical_io(host, base)
            bitget_market_id = market['id']
        leg = row['position_type'].lower()
        mode = info.get('posMode')
        wire_side, intent = info.get('side'), info.get('tradeSide')
        if mode == 'hedge_mode':
            is_close = (info.get('posSide') == leg and intent == 'close'
                        and wire_side == ('buy' if leg == 'long' else 'sell')
                        and info.get('reduceOnly') in ('NO', 'YES'))
        else:
            is_close = (mode == 'one_way_mode' and info.get('posSide') == 'net'
                        and wire_side == expected_side and info.get('reduceOnly') == 'YES'
                        and intent in (None, '', 'close'))
        try:
            return (is_close and info.get('symbol') == bitget_market_id
                    and info.get('orderType') == 'market'
                    and info.get('orderId') == order.get('id')
                    and info.get('clientOid') == cid
                    and _decimal(info.get('size')) == Decimal(str(requested))
                    and _decimal(info.get('baseVolume')) == Decimal(str(filled)))
        except (ValueError, TypeError, ArithmeticError):
            return False
    if _normalize_order_side(order.get('side'), venue) != expected_side:
        return False
    action = _mexc_contract_action(info.get('side')) if venue == 'mexc' else None
    expected_leg = row['position_type'].lower()
    action_proves_close = action == (expected_side, expected_leg, True)
    legs = [_normalize_order_position_side(source.get(key)) for source in (order, info)
            for key in ('positionSide', 'posSide', 'holdSide') if source.get(key) not in (None, '')]
    reduces = [_normalize_order_bool(source.get(key)) for source in (order, info)
               for key in ('reduceOnly', 'reduce_only') if source.get(key) not in (None, '')]
    explicit_close = expected_leg in legs and True in reduces
    if not (action_proves_close or explicit_close):
        return False
    return not _order_refresh_conflicts(order, order, base + '/USDT:USDT', expected_side,
        row['position_type'], venue, expected_reduce_only=True, allow_one_way_position_side=True,
        expected_client_id=cid, expected_amount=requested)


def _recover_positive_physical_order(host, base, row, order, kind, log_event):
    """Incomplete native ACK must be recovered by its ORIGINAL persisted CID."""
    if _positive_physical_order(host, base, row, order, kind):
        return order
    if getattr(host.ex, 'id', None) == 'bitget':
        return _bitget_physical_detail(host, base, row, kind)
    from bot_utils.futures_order import _find_order_by_client_id, _exchange_id
    from core.futures_bot_exits import _futures_full_exit_lookup_since_ms
    from trading.futures_partial_exit_policy import _futures_partial_exit_lookup_since_ms
    prefix = 'partial_exit_' if kind == 'partial' else 'full_exit_'
    since = (_futures_partial_exit_lookup_since_ms(row) if kind == 'partial'
             else _futures_full_exit_lookup_since_ms(row))
    if since is None:
        return None
    refreshed = _close_call('service._find_order_by_client_id', _find_order_by_client_id,
        (host.ex, base + '/USDT:USDT', row.get(prefix + 'client_order_id')),
        dict(log_event=log_event, lookup_status={}, expected_amount=row.get(prefix + 'requested_amount'),
             expected_side='sell' if row['position_type'] == 'LONG' else 'buy',
             expected_position_side=row['position_type'], exchange_id=_exchange_id(host.ex),
             expected_reduce_only=True, lookup_since_ms=since))
    return refreshed if _positive_physical_order(host, base, row, refreshed, kind) else None


def _physical_close_observation():
    from core.clock import availability_time_interval_ms
    from core.logger import _date
    before = _close_leaf('clock.availability_time_interval_ms', availability_time_interval_ms, (), {})
    observed_time = _close_leaf('service.utc_time_str', _date, (), {})
    after = _close_leaf('clock.availability_time_interval_ms', availability_time_interval_ms, (), {})
    for sample in (before, after):
        if (type(sample) not in (list, tuple) or len(sample) != 2
                or any(type(value) is not int or value <= 0 for value in sample) or sample[0] > sample[1]):
            raise ValueError('physical UTC observation is unavailable')
    if before[0] > after[0] or before[1] > after[1]:
        raise ValueError('physical UTC observation clock regressed')
    return observed_time, [before[0], after[1]]


def checkpoint_futrend_physical_exit(host, base, row, order, *, kind,
                                     price=None, price_basis='unknown', log_event):
    """Terminal exact order fill + fresh independent residual -> one durable CAS.

    No funding/history/accounting call occurs. Failure retains intent or raises
    the existing undurable-fragment recovery barrier; it never grants cleanup.
    """
    from bot_utils.futures_order import _explicit_order_ids
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futures_physical_close_pending import (FIELD, stage_terminal_fragment,
        legacy_generation_identity_sha256, original_entry_fee_operand,
        REPORT_FIELD, validate_reporting_intent)
    from trading.position_cash_runtime import is_position_cash_candidate
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.original_persistence_receipts import digest
    current = _physical_live_row(host, base, row)
    carrier = current[FIELD]
    order = _recover_positive_physical_order(host, base, current, order, kind, log_event)
    if order is None:
        return False
    from bot_utils.futures_order import _order_confirmed_terminal_zero_fill
    if _order_confirmed_terminal_zero_fill(order):
        return checkpoint_futrend_zero_terminal(host, base, current, order, kind=kind)
    marker = validate_reporting_intent(current.get(REPORT_FIELD), row=current)
    if marker['kind'] != kind:
        return False
    prefix = 'partial_exit_' if kind == 'partial' else 'full_exit_'
    requested = _physical_number(current.get(prefix + 'requested_amount'), positive=True)
    filled = _physical_number(order['filled'])
    observed_filled = None
    if kind == 'partial':
        observed_filled = _physical_number(current.get('partial_exit_observed_filled'))
        if filled + _physical_qty_tolerance(requested) < observed_filled:
            return False
    status = order.get('status')
    terminal = type(status) is str and status.strip().lower() in ('closed', 'filled', 'canceled', 'cancelled', 'expired')
    if not terminal or filled <= 0:
        if kind == 'partial' and filled > observed_filled + _physical_qty_tolerance(requested):
            # Keep original intent, carrier and residual. This records only a
            # positively scoped cumulative observation and never creates a fill.
            _close_call('state.physical_observation', host.state.update_many,
                (base, {'partial_exit_observed_filled': filled}),
                {'expected_row': current, 'expected_carrier_revision': carrier['revision']})
        return False
    if filled > carrier['remaining_contracts'] + _physical_qty_tolerance(carrier['remaining_contracts']):
        return False
    oid, cid = next(iter(_explicit_order_ids(order))), current[prefix + 'client_order_id']
    if getattr(host.ex, 'id', None) == 'bitget':
        post = _fresh_physical_remaining(host, base, current['position_type'], with_evidence=True)
        if post.get('position_mode') not in (None, order['info']['posMode']):
            return False
        remaining = post['remaining_contracts']
    else:
        remaining = _fresh_physical_remaining(host, base, current['position_type'])
    expected_remaining = carrier['remaining_contracts'] - filled
    if abs(remaining - expected_remaining) > _physical_qty_tolerance(carrier['remaining_contracts']):
        return False
    _physical_live_row(host, base, current)
    _physical_claim_mirror(host, base, current)
    observed_time, interval = _physical_close_observation()
    # Quantity is checkpointed first. No fill-price lookup, sleep or fee I/O
    # may precede this CAS. Actual later execution/activity facts enrich it.
    price, price_basis = None, 'unknown'
    fee, fee_basis = _physical_observed_fee(order)
    scope = runtime_scope(host)
    if is_position_cash_candidate(current, bot_name=host.BOT_NAME, symbol=base,
                                  contract_size=carrier['contract_size']):
        identity = normalize_entry_position_identity(current.get('entry_position_identity_v1'),
            entry_id=current.get('entry_id'), symbol=base + '/USDT:USDT',
            contract_size=carrier['contract_size'])
        identity_sha256, cash_policy = identity['identity_sha256'], 'private_position_cash_batch_event_v3'
    else:
        identity_sha256 = legacy_generation_identity_sha256(current, symbol=base, runtime_scope=scope)
        cash_policy = None
    basis = dict(entry_price=current.get('buy'), original_contracts=carrier['original_contracts'],
        pre_fragment_contracts=carrier['remaining_contracts'], pre_fragment_margin=current.get('invested_usdt'),
        leverage=current.get('leverage'), initial_entry_fee=current.get('initial_entry_fee'),
        entry_fee_operand=original_entry_fee_operand(current, kind),
        fees_paid=current.get('fees_paid'), funding_paid=current.get('funding_paid'),
        funding_booked_on_partials=current.get('funding_booked_on_partials'),
        funding_booked_on_partials_known=current.get('funding_booked_on_partials_known'),
        entry_funding_window_unverified=current.get('entry_funding_window_unverified'),
        contract_size=carrier['contract_size'],
        position_identity_sha256=identity_sha256)
    facts = dict(order_id=oid, client_id=cid, filled=filled, requested=requested,
                 status=order['status'], remaining=remaining, price=price, price_basis=price_basis,
                 fee=fee, fee_basis=fee_basis, observation_interval_ms=interval)
    execution = dict(consumer_id=digest(dict(entry_id=current['entry_id'], kind=kind, client_id=cid, order_id=oid)),
        kind=kind, client_id=cid, order_id=oid, requested_contracts=requested,
        cumulative_filled_contracts=filled, closed_contracts=filled,
        observed_remaining_contracts=remaining,
        reporting_snapshot=marker['reporting_snapshot'], reporting_origin=marker['basis'],
        execution_price=price, price_basis=price_basis, execution_fee_usdt=fee, fee_basis=fee_basis,
        observed_close_time=observed_time, observed_interval_ms=interval, native_fill_ms=None,
        cash_policy=cash_policy, accounting_basis=basis,
        cash_state='UNKNOWN', cash_cost=None, trade_key=None,
        execution_evidence_sha256=digest(facts), execution_observed_interval_ms=interval)
    patch = stage_terminal_fragment(current, expected_revision=carrier['revision'], execution=execution,
        observed_remaining_contracts=remaining,
        bot_name=host.BOT_NAME, mode_is_sim=False, symbol=base, runtime_scope=scope)
    if kind == 'partial':
        patch.update(break_even=True, partial_tp_blocked_min_notional=False,
                     partial_tp_blocked_min_notional_until=0.0)
    try:
        durable = _close_call('state.physical_checkpoint', host.state.update_many, (base, patch),
            {'expected_row': current, 'expected_carrier_revision': carrier['revision']}) is True
        if durable:
            fresh = _physical_live_row(host, base, {**current, **patch})
            _physical_claim_mirror(host, base, fresh)
    except Exception:
        durable = False
    if not durable:
        host._block_close_fragment_recovery(base, log_event, 'physical carrier/CAS/claim mirror not confirmed')
        return False
    wake_futrend_cash_maintenance(host)
    return True


def _clear_proven_unsent_futrend_intent(host, base, row, kind):
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futures_physical_close_pending import FIELD

    # Both callers have unwound the registry-order guard and still hold their
    # symbol close lock. The state owner compares the exact intent and mirror.
    try:
        clear = (host.state.clear_futrend_locally_unsent_full_intent if kind == 'full'
                 else host.state.clear_futrend_locally_unsent_partial_intent)
        return clear(base, expected_row=row, expected_carrier_revision=row[FIELD]['revision'],
                     client_order_id=row[kind + '_exit_client_order_id'], runtime_scope=runtime_scope(host))
    except Exception as error:
        host._log_error('trend physical non-submit cleanup ' + base, error)
        return False


def run_futrend_physical_full_exit(host, services, base, row, reason, log_event, *,
                                  protective_mark_deadline=None):
    """Original full-submit ABI, with physical checkpoint instead of funding tail."""
    from bot_utils.futures_order import FuturesOrderDeadlineExpired
    from trading.futures_physical_close_pending import FIELD, validate_physical_pending
    from trading.futures_reduce_fill_ledger import runtime_scope

    unsent_row = None
    try:
        if row.get('partial_exit_client_order_id'):
            recover_futrend_physical_partial_under_lock(host, base, row, log_event)
            fresh = host.state.get(base)
            from bot_utils.trade_state import same_position_generation
            if (type(fresh) is not dict or not same_position_generation(fresh, row)
                    or fresh.get('partial_exit_client_order_id')):
                return
            row = fresh
        carrier = row.get(FIELD)
        if type(carrier) is dict and carrier.get('remaining_contracts') == 0:
            current = _physical_live_row(host, base, row)
            validate_physical_pending(current[FIELD], row=current, bot_name=host.BOT_NAME,
                mode_is_sim=False, symbol=base, runtime_scope=runtime_scope(host))
            _physical_claim_mirror(host, base, current)
            wake_futrend_cash_maintenance(host)
            return
        contract_size = row.get('entry_contract_size', row.get('contract_size'))
        current = prepare_futrend_physical_reduce(host, base, row, contract_size)
        if current.get('full_exit_client_order_id'):
            current = retain_futrend_exit_reporting(host, base, current, kind='full',
                reason='Trend ' + reason, trigger_move_pct=None,
                liquidation_price=current.get('liquidation_price'), origin='recovery')
            recovered = _recover_positive_physical_order(host, base, current, None, 'full', log_event)
            if recovered is not None:
                checkpoint_futrend_physical_exit(host, base, current, recovered,
                    kind='full', log_event=log_event)
            return
        full = base + '/USDT:USDT'
        safe_amount = services.safe_amount_to_precision
        amount = _physical_number(safe_amount(host.ex, full, current['amount']), positive=True)
        position_side = current['position_type']
        close_side = 'sell' if position_side == 'LONG' else 'buy'

        if protective_mark_deadline is not None:
            before_submit = _close_call('clock.protective_before_submit', time.monotonic, ())
            if before_submit >= protective_mark_deadline:
                return

        def submit(ex, symbol, side, requested, **kwargs):
            nonlocal unsent_row
            from bot_utils import create_order_with_retry
            if ex is not host.ex or symbol != full or side != close_side:
                raise ValueError('physical full-submit operands differ')
            fresh = host.state.get(base)
            if fresh.get('futures_physical_close_pending_v1') != current['futures_physical_close_pending_v1']:
                raise ValueError('physical full-submit carrier changed')
            fresh = retain_futrend_exit_reporting(host, base, fresh, kind='full',
                reason='Trend ' + reason, trigger_move_pct=None,
                liquidation_price=fresh.get('liquidation_price'), origin='trigger')
            try:
                preflight = require_futrend_physical_submit(host, base, fresh, requested)
            except Exception as error:
                unsent_row = fresh
                if protective_mark_deadline is None or _close_call(
                        'clock.protective_preflight_failed', time.monotonic, (),
                ) < protective_mark_deadline:
                    raise
                raise FuturesOrderDeadlineExpired("protective close expired in private preflight") from error
            if protective_mark_deadline is not None:
                kwargs["submission_deadline"] = protective_mark_deadline
            try:
                if preflight is not None:
                    return _submit_bitget_physical_reduce(host, base, fresh, 'full', requested,
                        preflight, deadline=protective_mark_deadline)
                return create_order_with_retry(ex, symbol, side, requested, **kwargs)
            except _BitgetPhysicalNotSent:
                unsent_row = fresh
                raise
            except FuturesOrderDeadlineExpired:
                if protective_mark_deadline is not None:
                    unsent_row = fresh
                raise

        order, requested, terminal = services._recover_or_submit_futures_full_exit(
            host, base, current, symbol_full=full, requested_amount=amount,
            position_side=position_side, close_side=close_side,
            margin_mode=str(host.C('MARGIN_MODE', 'isolated') or 'isolated').lower(),
            leverage=max(1, int(math.ceil(current['leverage']))), action_label='trend close ' + base,
            log_event=log_event, submit_order=submit)
        if order is None or not terminal:
            return
        checkpoint_futrend_physical_exit(host, base, host.state.get(base), order,
            kind='full', log_event=log_event)
    except Exception as error:
        if unsent_row is not None and _clear_proven_unsent_futrend_intent(host, base, unsent_row, 'full'):
            if isinstance(error, FuturesOrderDeadlineExpired):
                return
        host._log_error('trend physical close ' + base, error)


def run_futrend_physical_partial_tp(host, services, base, row, curr,
                                    move_pct, liquidation_price, lev, pos_type):
    """Original partial caller: physical quantity first; cash remains pending.

    An existing CID is recovery-only. No fill-price, funding or fee fetch may
    precede the existing terminal-filled/native-residual carrier checkpoint.
    """
    log_event, = services.resolve('core.logger', 'log_event')
    unsent_row = None
    try:
        from bot_utils import create_order_with_retry
        from bot_utils.futures_order import FuturesOrderNotSubmitted
        from bot_utils.trade_state import registry_order_guard, update_many_if_current
        from bot_utils.futures_exits import _check_min_notional
        from config.exchange_config import reduce_only_params, safe_amount_to_precision
        from trading.futures_physical_close_pending import FIELD
        helpers = services.private_helpers
        current = _physical_live_row(host, base, row, record_state=True)
        if helpers._futures_exit_intent_schema_status(current, 'full')[0]:
            return False
        present, valid = helpers._futures_exit_intent_schema_status(current, 'partial')
        if present:
            if not valid:
                return False
            return recover_futrend_physical_partial_under_lock(host, base, current, log_event)
        if host._shutdown_event.is_set():
            return False
        if current.get('partial_sold'):
            return False
        if pos_type != current.get('position_type') or pos_type not in ('LONG', 'SHORT'):
            return False
        pct = min(1.0, _physical_number(host.C('PARTIAL_SELL_PCT')))
        if pct <= 0:
            return False
        full = base + '/USDT:USDT'
        price = _physical_number(curr, positive=True)
        contract_size = _physical_number(host._get_contract_size(full), positive=True)
        current = prepare_futrend_physical_reduce(host, base, current, contract_size)
        raw_partial = current[FIELD]['remaining_contracts'] * pct
        remainder = current[FIELD]['remaining_contracts'] - raw_partial
        ok_slice, _ = _check_min_notional(host.ex, full, raw_partial * contract_size, price)
        ok_remainder, _ = _check_min_notional(host.ex, full, remainder * contract_size, price)
        if not ok_slice or not ok_remainder:
            import time
            # Preserve the existing durable trailing transition; no order/CID.
            update_many_if_current(host.state, base, {
                'break_even': True, 'partial_tp_blocked_min_notional': True,
                'partial_tp_blocked_min_notional_until': time.time() + 300.0,
            }, current)
            return False
        try:
            requested = services.exit_helpers._precision_amount_or_none(
                safe_amount_to_precision(host.ex, full, raw_partial))
            if requested is None:
                return False
        except Exception:
            from decimal import Decimal, ROUND_DOWN
            requested = float(Decimal(str(raw_partial)).quantize(
                Decimal('0.0001'), rounding=ROUND_DOWN))
        requested = _physical_number(requested, positive=True)
        if requested > current[FIELD]['remaining_contracts'] + _physical_qty_tolerance(requested):
            return False
        client_id, requested, created = helpers._ensure_futures_partial_exit_intent(
            host.state, base, current, requested_amount=requested,
            position_side=pos_type, bot_name=host.BOT_NAME)
        # A concurrently retained intent can only be recovered, never resent.
        if not created:
            return recover_futrend_physical_partial_under_lock(host, base, current, log_event)
        # Finish the local marker so shutdown can undo this exact unsubmitted CID.
        current = retain_futrend_exit_reporting(host, base, current, kind='partial',
            reason='Partial Take-Profit', trigger_move_pct=move_pct,
            liquidation_price=liquidation_price, origin='trigger', allow_stopping=True)
        unsent_row = current
        if host._shutdown_event.is_set():
            return False
        margin_mode = str(current.get('margin_mode') or host.C('MARGIN_MODE', 'isolated') or 'isolated').lower()
        params = reduce_only_params(position_side='long' if pos_type == 'LONG' else 'short',
            margin_mode=margin_mode, leverage=max(1, int(math.ceil(lev))),
            client_order_id=client_id)
        close_side = 'sell' if pos_type == 'LONG' else 'buy'
        with _close_context(registry_order_guard, (host.state, base, current),
                role='bot_utils.trade_state.registry_order_guard') as ownership_live:
            if type(ownership_live) is not dict or ownership_live.get('claim_conflict'):
                return False
            fresh = _physical_live_row(host, base, current)
            present, valid = helpers._futures_exit_intent_schema_status(fresh, 'partial')
            if (not present or not valid
                    or helpers._futures_exit_intent_schema_status(fresh, 'full')[0]
                    or fresh.get('partial_exit_client_order_id') != client_id
                    or not _physical_qty_equal(fresh.get('partial_exit_requested_amount'), requested)
                    or fresh.get('partial_exit_position_side') != pos_type
                    or fresh.get('partial_exit_mode') != 'LIVE'):
                return False
            preflight = require_futrend_physical_submit(host, base, fresh, requested)
            # Only an explicit pre-dispatch veto can undo the intent from here.
            unsent_row = None
            if preflight is not None:
                try:
                    order = _submit_bitget_physical_reduce(host, base, fresh, 'partial', requested, preflight)
                except _BitgetPhysicalNotSent:
                    unsent_row = fresh
                    raise
                if order is None:
                    return False
            else:
                try:
                    order = create_order_with_retry(host.ex, full, close_side, requested,
                        params=params, shutdown_event=host._shutdown_event, max_attempts=1,
                        action_label='partial-TP ' + base, log_event=log_event,
                        admit_reduce_submission=lambda: not host._shutdown_event.is_set())
                    if order is None:
                        raise FuturesOrderNotSubmitted('physical partial dispatch was not admitted')
                except FuturesOrderNotSubmitted:
                    unsent_row = fresh
                    raise
        return checkpoint_futrend_physical_exit(host, base, host.state.get(base), order,
            kind='partial', log_event=log_event)
    except Exception as error:
        host._log_error('trend physical partial ' + base, error)
        return False
    finally:
        if unsent_row is not None:
            _clear_proven_unsent_futrend_intent(host, base, unsent_row, 'partial')


def recover_futrend_physical_partial_under_lock(host, base, row, log_event):
    """Recover the actual persisted partial CID without quote, price or funding I/O."""
    if not row.get('partial_exit_client_order_id'):
        return False
    try:
        current = prepare_futrend_physical_reduce(host, base, row,
            row.get('entry_contract_size', row.get('contract_size')))
        order = _recover_positive_physical_order(host, base, current, None, 'partial', log_event)
        if order is None:
            return False
        current = retain_futrend_exit_reporting(host, base, current, kind='partial',
            reason='Partial Take-Profit', trigger_move_pct=None,
            liquidation_price=None, origin='recovery')
        return checkpoint_futrend_physical_exit(host, base, current, order,
            kind='partial', log_event=log_event)
    except Exception as error:
        host._log_error('trend physical partial recovery ' + base, error)
        return False


def reconcile_futrend_physical_offline(host, base, row, log_event=None):
    """Already-held original close-lock: genuine intent recovery or durable defer.

    Exchange absence alone is not an order, CID, fill price, funding0 or trade.
    Finance completes actual unknown cash through its own later worker/SQL path.
    """
    if log_event is None:
        from core.logger import log_event
    if row.get('partial_exit_client_order_id'):
        recover_futrend_physical_partial_under_lock(host, base, row, log_event)
    elif row.get('full_exit_client_order_id'):
        from core.trend_futures_bot import _RuntimeFutrendCloseServices
        run_futrend_physical_full_exit(host, _RuntimeFutrendCloseServices(), base, row,
                                      'offline physical recovery', log_event)
    wake_futrend_cash_maintenance(host)
    return False
