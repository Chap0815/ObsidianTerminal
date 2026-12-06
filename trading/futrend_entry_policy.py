"""Actual FUTREND entry and recovery caller policies with explicit I/O ports.

Runtime services preserve the original operations and failure contracts. Offline
adapters must supply recorded I/O; this module grants no venue/account authority
or equivalence for the internal implementation of an injected external service.
"""
from __future__ import annotations

import math
from typing import Optional, Tuple


def _entry_position_clock_sample():
    """Best-effort actual submit/fill observation; no wall/order-time fallback."""
    try:
        import time
        from core.clock import availability_time_interval_ms
        from trading.original_position_identity import normalize_entry_position_submission
        before = time.monotonic_ns()
        interval = availability_time_interval_ms()
        after = time.monotonic_ns()
        if type(interval) is not tuple or len(interval) != 2:
            return None
        return normalize_entry_position_submission(dict(schema_version=1,
            kind='original_entry_position_submission_v1', lower_ms=interval[0], upper_ms=interval[1],
            monotonic_before_ns=before, monotonic_after_ns=after, clock_bound_kind='exchange_rtt_interval_v1'))
    except Exception:
        return None


def _entry_position_observation(host, services, full, order, amount, expected_client_id, *,
                                original_order=None, source='original_order', supplement=False):
    """One optional, normal-budget order detail read; native fill stays untouched."""
    try:
        from trading.original_position_identity import extract_entry_position_observation
        from trading.original_service_port_capture import invoke_original_port
        if getattr(host.ex, 'id', None) != 'mexc':
            return None
        markets = getattr(host.ex, 'markets', None)
        market = markets.get(full) if type(markets) is dict else None
        if type(market) is not dict or market.get('symbol') != full or type(market.get('id')) is not str:
            return None
        oid = services.order_id_text_or_none((order or {}).get('id')) or services.order_id_text_or_none((order or {}).get('orderId'))
        options = dict(symbol=full, native_symbol=market['id'], expected_order_id=oid,
                       expected_client_id=expected_client_id, filled_contracts=amount,
                       original_order=original_order, source=source)
        observation = extract_entry_position_observation(order, **options)
        if observation is not None or not supplement or not oid:
            return observation
        fetch = getattr(host.ex, 'fetch_order', None)
        if not callable(fetch):
            return None
        endpoint = 'futrend_entry_position_identity'
        reservation = invoke_original_port(host, 'service.try_consume_api_call',
            services.try_consume_api_call, (endpoint,), {'return_reservation': True})
        if not reservation:
            return None
        try:
            refreshed = fetch(oid, full, params={'maxRetriesOnFailure': 0})
        except Exception:
            if isinstance(reservation, services.ApiCallReservation):
                invoke_original_port(host, 'service.record_api_error', services.record_api_error,
                                     (endpoint, reservation))
            return None
        if services._order_refresh_conflicts(order, refreshed, full, 'buy', 'LONG',
                services._exchange_id(host.ex), expected_reduce_only=False,
                allow_one_way_position_side=True, expected_client_id=expected_client_id,
                expected_amount=amount):
            return None
        options.update(original_order=order, source='validated_order_refresh')
        return extract_entry_position_observation(refreshed, **options)
    except Exception:
        return None


def _attach_entry_position_identity(host, entry_basis, observation, *, entry_id, contract_size):

    if observation is None:

        return

    try:

        from trading.original_position_identity import build_entry_position_identity



        identity = build_entry_position_identity(

            observation, entry_id=entry_id, venue=getattr(host.ex, 'id', None),

            contract_size=contract_size,

            submission_observation=entry_basis.get('entry_position_submission_v1'),

            fill_observation=_entry_position_clock_sample(),

        )

        entry_basis['entry_position_identity_v1'] = identity

    except Exception:

        pass  # Identity evidence is optional for managing an already-filled position.





def recovered_futrend_entry_basis(host, services, full, order, client_order_id, requested_amount, amount, *,

                                  entry_id, contract_size, submission_observation, provisional, lookup_status):

    """Entry operands for an already selected order after a submit exception."""

    basis = {

        'futures_entry_client_order_id': client_order_id,

        'futures_entry_order_id': order.get('id') or order.get('orderId'),

        'futures_entry_requested_amount': requested_amount,

        'futures_entry_observed_amount': amount,

    }

    if submission_observation is not None:

        basis['entry_position_submission_v1'] = submission_observation

    if (not provisional and not lookup_status.get('unavailable')

            and lookup_status.get('budget_denied') is not True

            and lookup_status.get('result') == 'found'

            and lookup_status.get('sources') == {'mexc_exact': 'found'}

            and lookup_status.get('mexc_exact_entry_envelope') is True

            and order.get('_bot_recovery_conflict') is not True):

        observation = _entry_position_observation(

            host, services, full, order, amount, client_order_id,

            source='mexc_exact_cid_lookup',

        )

        _attach_entry_position_identity(

            host, basis, observation, entry_id=entry_id, contract_size=contract_size,

        )

    return basis





def run_futrend_open_position(host, services, base: str, full: str, size_mult: float=1.0, entry_meta: Optional[dict]=None) -> None:
    from trading.original_feature_observation import feature_entry_scope
    with feature_entry_scope(host, full):
        return _run_futrend_open_position(host, services, base, full, size_mult, entry_meta)


def _run_futrend_open_position(host, services, base: str, full: str, size_mult: float=1.0, entry_meta: Optional[dict]=None) -> None:
    from trading.original_service_port_capture import invoke_original_port
    log_event = services.log_event
    log_struct = services.log_struct
    send_telegram = services.send_telegram
    if not invoke_original_port(host, 'service.entry_recovery_allows_live_open',
                                services.entry_recovery_allows_live_open, (host,)):
        log_event(f'[{host.BOT_NAME}] {base}: entry recovery unresolved - new trend position blocked', 'WAIT')
        return
    claim_symbol_for_entry = services.claim_symbol_for_entry
    is_blacklisted = services.is_blacklisted
    is_claimed_by_other = services.is_claimed_by_other
    TELEGRAM_TOKEN = services.TELEGRAM_TOKEN
    TELEGRAM_CHAT_ID = services.TELEGRAM_CHAT_ID
    FuturesOrderNotSubmitted = services.FuturesOrderNotSubmitted
    FuturesOrderOutcomeUnknown = services.FuturesOrderOutcomeUnknown
    create_order_with_retry = services.create_order_with_retry
    extract_or_estimate_futures_fee = services.extract_or_estimate_futures_fee
    filled_margin_usdt = services.filled_margin_usdt
    futures_contract_size = services.futures_contract_size
    get_maintenance_margin_rate = services.get_maintenance_margin_rate
    must_set_leverage = services.must_set_leverage
    LeverageNotSetError = services.LeverageNotSetError
    safe_set_margin_mode = services.safe_set_margin_mode
    safe_amount_to_precision = services.safe_amount_to_precision
    entry_params = services.entry_params
    if invoke_original_port(host, 'service.is_claimed_by_other', is_claimed_by_other,
                            (full, host.BOT_NAME), {'is_futures': True}):
        return
    eff_lev, lev_cap = host._effective_leverage()
    margin = host._f('POSITION_SIZE', 20.0) * max(0.0, size_mult)
    margin_cap = host._f('POSITION_SIZE_MAX', 0.0)
    if margin_cap > 0:
        margin = min(margin, margin_cap)
    if margin <= 0:
        return
    try:
        tk = host._entry_ticker(full, timeout=5.0)
        price = host._safe_float(tk.get('last'), 0.0)
        if price <= 0:
            price = host._safe_float(tk.get('close'), 0.0)
    except Exception:
        return
    if not math.isfinite(price) or price <= 0:
        return
    notional = margin * eff_lev
    emit_entry_lifecycle = services.emit_entry_lifecycle
    new_entry_id = services.new_entry_id
    entry_mode = 'SIM' if host.simulation else 'LIVE'
    entry_id = new_entry_id(bot=host.BOT_NAME, symbol=base, mode=entry_mode, direction='LONG')
    shadow = host._entry_shadow_snapshot(base, full, tk, price, margin, eff_lev, entry_meta)
    shadow['entry_id'] = entry_id
    try:
        log_struct('futrend_entry_shadow', **shadow)
    except Exception:
        pass
    expectancy_feature_bps = services.expectancy_feature_bps
    expectancy_feature_value = services.expectancy_feature_value
    raw_spread_pct = shadow.get('spread_pct')
    expectancy_features = {'score': expectancy_feature_value(shadow.get('entry_quality_score'), missing_default=None), 'spread_bps': None if raw_spread_pct is None or raw_spread_pct == '' else expectancy_feature_bps(raw_spread_pct), 'funding_rate_pct': expectancy_feature_value(shadow.get('funding_rate_pct'), missing_default=None), 'trend_votes': expectancy_feature_value(shadow.get('trend_votes'), missing_default=None), 'realized_vol': expectancy_feature_value(shadow.get('realized_vol'), missing_default=None)}
    emit_expectancy_candidate = services.emit_expectancy_candidate
    invoke_original_port(host, 'service.emit_expectancy_candidate', emit_expectancy_candidate, (),
                         {'bot': host.BOT_NAME, 'entry_id': entry_id, 'symbol': base, 'mode': entry_mode, 'direction': 'LONG', 'features': expectancy_features, 'venue_symbol': full, 'quality_decision': {'score': float(shadow.get('entry_quality_score') or 0.0), 'minimum_score': float(shadow.get('entry_quality_min_score') or 0.0), 'label': str(shadow.get('entry_quality_label') or 'UNKNOWN'), 'reasons': [reason for reason in str(shadow.get('entry_quality_reasons') or '').split(',') if reason], 'would_block': bool(shadow.get('would_block'))}})
    if host.simulation and getattr(host, '_entry_model_pin_session', None) is not None:
        from trading.entry_model_pin import (
            DevEntryModelSession, entry_model_decision_scope, prepare_entry_model_context,
        )
        from trading.expectancy_runtime import evaluate_runtime_expectancy
        from trading.native_entry_namespace import is_dev_native_capture_namespace

        session = host._entry_model_pin_session
        if (type(session) is DevEntryModelSession and session.source == 'active'
                and session.native_training_qualification is not None
                and is_dev_native_capture_namespace(session.native_feature_namespace)):
            try:
                context = prepare_entry_model_context(host, entry_id=entry_id,
                    symbol=full, direction='LONG', execution_mode='SIM')
                if context is not None:
                    with entry_model_decision_scope(context):
                        evaluate_runtime_expectancy(bot_name=host.BOT_NAME, features=expectancy_features, mode='shadow')
            except Exception as error:
                # Optional model and journal failures must leave the SIM entry intact.
                try:
                    log_event(f'[{host.BOT_NAME}] {base}: SIM model shadow unavailable ({type(error).__name__})', 'WARN')
                except Exception:
                    pass
    if not host.simulation and shadow.get('would_block'):
        log_event(f"[{host.BOT_NAME}] {base}: entry blocked by live shadow filter ({shadow.get('reasons')})", 'WAIT')
        emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='entry_quality', direction='LONG')
        return
    sim_tca_pending = None
    entry_identity_out = {}
    submission_observation = None
    if not host.simulation:
        evaluate_entry_admission = services.evaluate_entry_admission
        portfolio_limits_from_config = services.portfolio_limits_from_config
        portfolio_mode = services.normalize_gate_mode(host.C('PORTFOLIO_RISK_MODE', 'shadow'))
        expectancy_mode = services.normalize_gate_mode(host.C('NET_EXPECTANCY_MODE', 'shadow'))
        from trading.entry_model_pin import (
            prepare_entry_model_context, entry_model_decision_scope, entry_model_protocol_ready,
        )
        try:
            model_context = prepare_entry_model_context(host, entry_id=entry_id,
                symbol=full, direction='LONG', execution_mode=entry_mode)
        except (ValueError, TypeError):
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked',
                mode=entry_mode, reason='entry_model_pin_unavailable', direction='LONG')
            return
        with entry_model_decision_scope(model_context):
            admission = invoke_original_port(host, 'service.evaluate_entry_admission', evaluate_entry_admission, (),
                {'exchange': host.ex, 'intent_id': entry_id, 'bot_name': host.BOT_NAME, 'symbol': full,
                 'side': 'LONG', 'requested_notional': notional, 'portfolio_mode': portfolio_mode,
                 'expectancy_mode': expectancy_mode, 'features': expectancy_features,
                 'limits': invoke_original_port(host, 'service.portfolio_limits_from_config',
                                                portfolio_limits_from_config, (host.C,))})
        try:
            log_struct('entry_admission', bot=host.BOT_NAME, entry_id=entry_id, symbol=base, portfolio_mode=portfolio_mode, portfolio_allowed=admission.portfolio.allowed, portfolio_shadow_allowed=admission.portfolio.shadow_allowed, portfolio_reasons=list(admission.portfolio.reasons), expectancy_mode=expectancy_mode, expectancy_allowed=admission.expectancy.allowed, expectancy_shadow_allowed=admission.expectancy.shadow_allowed, expected_net_bps=admission.expectancy.expected_net_bps, model_version=admission.expectancy.model_version)
        except Exception:
            pass
        if not entry_model_protocol_ready(model_context):
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked',
                mode=entry_mode, reason='entry_model_pin_unavailable', direction='LONG')
            return
        if not admission.allowed:
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='entry_admission', direction='LONG')
            return
    if not host.simulation:
        try:
            safe_fetch_balance_usdt = services.safe_fetch_balance_usdt
            available = invoke_original_port(host, 'service.safe_fetch_balance_usdt',
                safe_fetch_balance_usdt, (host.ex,), {'error_logger': host._log_error})
        except Exception as exc:
            host._log_error(f'{base} balance precheck', exc)
            available = None
        if available is None:
            log_event(f'[{host.BOT_NAME}] {base}: entry skipped - free USDT balance unavailable', 'WARN')
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='balance_unavailable', direction='LONG')
            return
        required = margin * 1.05
        if required > available:
            log_event(f'[{host.BOT_NAME}] {base}: entry skipped - need {required:.2f} USDT free margin, available {available:.2f}', 'WARN')
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='insufficient_balance', direction='LONG')
            return
    try:
        mm = get_maintenance_margin_rate(host.ex, full)
    except Exception:
        mm = 0.01
    cs = host._entry_contract_size(full, futures_contract_size)
    if not math.isfinite(cs) or cs <= 0:
        log_event(f'[{host.BOT_NAME}] {base}: invalid contract size - skip', 'WARN')
        emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='aborted', mode=entry_mode, reason='invalid_contract_size', direction='LONG')
        return
    contracts = notional / price / max(cs, 1e-09)
    if not math.isfinite(contracts) or contracts <= 0:
        emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='aborted', mode=entry_mode, reason='invalid_contract_amount', direction='LONG')
        return
    fill = price
    fees = 0.0
    amount = contracts
    provisional = False
    margin_mode = str(host.C('MARGIN_MODE', 'isolated') or 'isolated').lower()
    if not host.simulation:
        min_contracts = 0.0
        try:
            _lim = (getattr(host.ex, 'markets', {}) or {}).get(full, {}).get('limits') or {}
            _min = (_lim.get('amount') or {}).get('min')
            min_contracts = host._safe_float(_min, 0.0)
            if min_contracts > 0.0 and contracts < min_contracts:
                log_event(f'[{host.BOT_NAME}] {base}: {contracts:g} < min {min_contracts:g} - skip (notional too small)', 'INFO')
                emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='below_min_amount', direction='LONG')
                return
            _cmin = (_lim.get('cost') or {}).get('min')
            min_cost = host._safe_float(_cmin, 0.0)
            if min_cost > 0.0 and notional < min_cost:
                log_event(f'[{host.BOT_NAME}] {base}: notional {notional:.2f} < exchange min-cost {min_cost:.2f} - skip', 'INFO')
                emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='below_min_cost', direction='LONG')
                return
        except Exception:
            pass
        try:
            raw_contracts = safe_amount_to_precision(host.ex, full, contracts)
            contracts = 0.0 if isinstance(raw_contracts, bool) else float(raw_contracts)
        except Exception:
            raw_contracts = contracts
            contracts = 0.0
        if not math.isfinite(contracts) or contracts <= 0:
            log_event(f'[{host.BOT_NAME}] {base}: invalid contracts {raw_contracts!r} after precision - skip', 'WARN')
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='aborted', mode=entry_mode, reason='invalid_precision_amount', direction='LONG')
            return
        if min_contracts > 0.0 and contracts < min_contracts:
            log_event(f'[{host.BOT_NAME}] {base}: precision amount {contracts:g} < min {min_contracts:g} - skip', 'INFO')
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='precision_below_min_amount', direction='LONG')
            return
        make_client_order_id = services.make_client_order_id
        _cid = make_client_order_id(entry_id, 'entry', host.BUY_PREFIX)
        params = entry_params(position_side='long', margin_mode=margin_mode, leverage=lev_cap, client_order_id=_cid)
        try:
            freshly_blacklisted = invoke_original_port(host, 'service.is_blacklisted',
                                                       is_blacklisted, (base, host.BOT_NAME))
        except Exception as exc:
            log_event(f'[{host.BOT_NAME}] {base}: final blacklist check unavailable ({type(exc).__name__}) - entry blocked', 'WARN')
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='blacklist_recheck_unavailable', direction='LONG')
            return
        if freshly_blacklisted:
            log_event(f'[{host.BOT_NAME}] {base}: entry blocked by fresh blacklist', 'WAIT')
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='blacklist_recheck', direction='LONG')
            return
        if host._is_in_cooldown(base):
            log_event(f'[{host.BOT_NAME}] {base}: entry blocked by fresh cooldown', 'WAIT')
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='cooldown_recheck', direction='LONG')
            return
        # Bind the actual no-argument method once; a second attribute lookup
        # would create a different bound-method object.
        no_send_guard = host._entry_pre_submit_allowed
        from core.futrend_episode_intent_v1 import prepare_actual_no_send_scope
        with prepare_actual_no_send_scope(host, entry_id=entry_id, symbol=full,
                client_order_id=_cid, guard=no_send_guard) as no_send_admission:
            if not invoke_original_port(host, 'service.claim_symbol_for_entry', claim_symbol_for_entry,
                (host.BOT_NAME, full, 'LONG'), {'intent_id': entry_id, 'notional_usdt': notional,
                'mode': entry_mode, 'reservation_ceiling_usdt': admission.portfolio.reservation_ceiling_usdt if portfolio_mode == 'enforce' else None}):
                log_event(f'[{host.BOT_NAME}] {base}: claimed by another bot  skip', 'WAIT')
                emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='blocked', mode=entry_mode, reason='claim_conflict', direction='LONG')
                return
            try:
                must_set_leverage(host.ex, lev_cap, full, direction='LONG', margin_mode=margin_mode, shutdown_event=host._shutdown_event)
            except LeverageNotSetError as e:
                log_event(f'[{host.BOT_NAME}] {base}: set_leverage failed ({e})  skip', 'WARN')
                emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='aborted', mode=entry_mode, reason='set_leverage_failed', direction='LONG')
                cleaned = host._cleanup_untracked_entry_state(base, 'set leverage failed before entry', entry_id=entry_id)
                if cleaned:
                    try:
                        release_portfolio_reservation = services.release_portfolio_reservation
                        release_portfolio_reservation(entry_id)
                    except Exception as cleanup_exc:
                        host._log_error(f'release leverage-failed reservation {base}', cleanup_exc)
                return
            safe_set_margin_mode(host.ex, margin_mode, full, leverage=lev_cap, direction='LONG', shutdown_event=host._shutdown_event)
            try:
                if getattr(host.ex, 'id', None) == 'mexc':
                    submission_observation = _entry_position_clock_sample()
            except Exception:
                submission_observation = None
            if not host._record_open(base, fill, margin, eff_lev, contracts, 0.0, provisional=True, lev_cap=lev_cap, mm_rate=mm, margin_mode=margin_mode, entry_inflight=True, entry_shadow=shadow, entry_id=entry_id, contract_size=cs, entry_basis_fields={'futures_entry_client_order_id': _cid, 'futures_entry_requested_amount': contracts, 'futures_entry_observed_amount': 0.0, **({'entry_position_submission_v1': submission_observation} if submission_observation is not None else {})}):
                emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='state_failed', mode=entry_mode, reason='pre_order_state_write', direction='LONG')
                log_event(f'[{host.BOT_NAME}] {base}: state write failed before LIVE entry - aborting open', 'ERROR')
                cleaned = host._cleanup_untracked_entry_state(base, 'state write failed before entry', entry_id=entry_id)
                if cleaned is not True:
                    log_event(f'[{host.BOT_NAME}] {base}: pre-order entry claim/state cleanup incomplete; kept for retry', 'ERROR')
                return
            try:
                emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='order_attempt', mode=entry_mode, direction='LONG')
                MakerFirstConfig = services.MakerFirstConfig
                execute_entry_order = services.execute_entry_order
                episode_turn_owner = object()
                episode_prepare = None
                try:
                    try:
                        from core.futrend_episode_intent_v1 import prepare_actual_episode_intent
                        episode_prepare = prepare_actual_episode_intent(host, entry_id=entry_id, symbol=full,
                            client_order_id=_cid, episode_turn_owner=episode_turn_owner)
                    except Exception as episode_error:
                        raise FuturesOrderNotSubmitted('original episode intent preparation unavailable') from episode_error
                    order = execute_entry_order(_no_send_admission=no_send_admission, episode_prepare=episode_prepare, exchange=host.ex, symbol=full, side='buy', amount=contracts, intent_id=entry_id, client_order_id=_cid, bot_name=host.BOT_NAME, mode=entry_mode, reference_price=fill, market_order=lambda: create_order_with_retry(host.ex, full, 'buy', contracts, params=params, shutdown_event=host._shutdown_event, action_label=f'trend open {base}', log_event=log_event, log_struct=log_struct), pre_submit_guard=no_send_guard, config=MakerFirstConfig(mode='disabled'))
                finally:
                    if episode_prepare is not None:
                        from core.futrend_episode_intent_v1 import release_actual_episode_intent
                        release_actual_episode_intent(episode_prepare)
            except Exception as e:
                _OrderSnapshotConflict = services._OrderSnapshotConflict
                if isinstance(e, _OrderSnapshotConflict):
                    host._mark_futures_entry_recovery_pending()
                    return
                _not_submitted = isinstance(e, FuturesOrderNotSubmitted)
                _outcome_unknown = isinstance(e, FuturesOrderOutcomeUnknown)
                emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='order_failed', mode=entry_mode, reason=type(e).__name__, direction='LONG')
                log_event(f'[{host.BOT_NAME}] {base}: open failed ({e})', 'WARN')
                try:
                    host._log_error(f'trend open {base}', e)
                except Exception:
                    pass
                if _not_submitted:
                    cleaned = host._cleanup_untracked_entry_state(base, 'trend entry was not submitted', entry_id=entry_id)
                    if cleaned is not True:
                        log_event(f'[{host.BOT_NAME}] {base}: not-submitted entry claim/state cleanup incomplete; kept for retry', 'ERROR')
                    return
                _landed = False
                try:
                    _exchange_id = services._exchange_id
                    _find_order_by_client_id = services._find_order_by_client_id
                    _order_confirmed_terminal_zero_fill = services._order_confirmed_terminal_zero_fill
                    _order_landed = services._order_landed
                    _requested_position_side = services._requested_position_side
                    lookup_status = {}
                    landed = _find_order_by_client_id(host.ex, full, _cid, log_event=log_event, expected_amount=contracts, expected_side='buy', expected_position_side=_requested_position_side(params), exchange_id=_exchange_id(host.ex), expected_reduce_only=False, lookup_status=lookup_status)
                    recovery_conflict = landed is not None and landed.get('_bot_recovery_conflict') is True
                    landed_amount = host._safe_float((landed or {}).get('filled'), 0.0)
                    recovery_unavailable = bool(lookup_status.get('unavailable'))
                    if recovery_unavailable:
                        _outcome_unknown = True
                    elif landed is None:
                        _outcome_unknown = True
                    elif landed is not None and (not recovery_conflict) and _order_confirmed_terminal_zero_fill(landed):
                        _outcome_unknown = False
                    elif recovery_conflict or (landed is not None and _order_landed(landed) and (landed_amount <= 0)):
                        _outcome_unknown = True
                    if landed and (not recovery_conflict) and (landed_amount > 0):
                        amount = landed_amount
                        landed_fill = price
                        landed_price_verified = False
                        for _k in ('average',):
                            _fv = host._safe_float(landed.get(_k), 0.0)
                            if _fv > 0:
                                landed_fill = _fv
                                landed_price_verified = True
                                break
                        actual_margin, _ = filled_margin_usdt(amount, cs, landed_fill, eff_lev, margin)
                        landed_fee_verified = False
                        landed_fee = 0.0
                        try:
                            raw_fee = extract_or_estimate_futures_fee(host.ex, landed, full, landed_fill, amount=amount, contract_size=cs)
                            if isinstance(raw_fee, bool):
                                raise ValueError('boolean recovered entry fee')
                            landed_fee = float(raw_fee)
                            if not math.isfinite(landed_fee):
                                raise ValueError('nonfinite recovered entry fee')
                            landed_fee_verified = True
                        except Exception as fee_exc:
                            host._log_error(f'trend recovered entry fee {base}', fee_exc)
                        provisional = not landed_price_verified or not landed_fee_verified

                        entry_basis = recovered_futrend_entry_basis(

                            host, services, full, landed, _cid, contracts, amount, entry_id=entry_id,

                            contract_size=cs, submission_observation=submission_observation,

                            provisional=provisional, lookup_status=lookup_status,

                        )

                        tracked = host._record_open(

                            base, landed_fill, actual_margin, eff_lev, amount, landed_fee,

                            provisional=provisional, lev_cap=lev_cap, mm_rate=mm, entry_shadow=shadow,

                            entry_id=entry_id, contract_size=cs, margin_mode=margin_mode,

                            entry_basis_fields=entry_basis,

                        )
                        if tracked is None:
                            log_event(f'[{host.BOT_NAME}] {base}: landed-order recovery was superseded by another entry generation; no rollback was sent', 'ERROR')
                            return
                        if tracked is False:
                            host._rollback_untracked_live_entry(base, full, amount, eff_lev, margin_mode, 'landed order after open error', entry_id=entry_id)
                            return
                        _landed = True
                        emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='opened', mode=entry_mode, fill_price=landed_fill, margin_usdt=float(actual_margin), direction='LONG', recovered_after_error=True)
                        log_event(f'[{host.BOT_NAME}]  {base}: landed despite error  tracked and monitoring enabled', 'WARN')
                except Exception as recovery_exc:
                    _outcome_unknown = True
                    try:
                        host._log_error(f'trend reconcile failed open {base}', recovery_exc)
                    except Exception:
                        pass
                if not _landed and _outcome_unknown:
                    host._mark_futures_entry_recovery_pending()
                    log_event(f'[{host.BOT_NAME}] {base}: entry outcome unknown; provisional state and claim kept pending clientOrderId reconciliation', 'ERROR')
                elif not _landed:
                    cleaned = host._cleanup_untracked_entry_state(base, 'terminal-zero entry after trend open error', entry_id=entry_id)
                    if cleaned is not True:
                        log_event(f'[{host.BOT_NAME}] {base}: terminal-zero entry claim/state cleanup incomplete; kept for retry', 'ERROR')
                return
        amount, fill, positions_unavailable, verified_source = host._verify_entry_fill(base, full, order, contracts, fill, expected_client_id=_cid, entry_identity_out=entry_identity_out)
        entry_observed_amount = amount if amount > 0 and not positions_unavailable else host._safe_float(order.get('filled'), 0.0)
        if amount <= 0 and (not positions_unavailable):
            emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='order_failed', mode=entry_mode, reason='no_verified_fill', direction='LONG')
            log_event(f'[{host.BOT_NAME}] {base}: order returned no fill and no exchange position was found - aborting state write', 'WARN')
            cleaned = host._cleanup_untracked_entry_state(base, 'verified zero-fill entry after trend open', entry_id=entry_id)
            if cleaned is not True:
                log_event(f'[{host.BOT_NAME}] {base}: verified zero-fill entry claim/state cleanup incomplete; kept for retry', 'ERROR')
            return
        provisional = verified_source in {'order_unpriced', 'order_refresh_unpriced', 'position_unpriced'}
        if amount <= 0:
            amount = contracts
            provisional = True
            log_event(f'[{host.BOT_NAME}] {base}: entry fill not yet verified (positions unavailable) - tracking provisionally', 'WARN')
        elif verified_source == 'position':
            log_event(f'[{host.BOT_NAME}] {base}: entry amount verified from exchange position ({amount:g} contracts)', 'INFO')
        try:
            fees = extract_or_estimate_futures_fee(host.ex, order, full, fill, amount=amount, contract_size=cs)
        except Exception:
            fees = 0.0
    else:
        taker_fee_rate = services.taker_fee_rate
        fee_rate = taker_fee_rate(host.ex, full)
        fees = notional * fee_rate
        sim_tca_pending = host._new_simulated_entry_tca_pending(entry_id=entry_id, symbol=full, side='buy', amount=contracts, fill_price=fill, fee_rate=fee_rate, notional_usdt=notional)
    actual_margin, margin_from_fill = filled_margin_usdt(amount, cs, fill, eff_lev, margin)
    try:
        if margin_from_fill and margin > 0:
            fill_ratio = actual_margin / max(float(margin), 1e-09)
            if fill_ratio < 0.9 or fill_ratio > 1.1:
                log_event(f'[{host.BOT_NAME}] {base}: entry margin adjusted from fill {margin:.2f} -> {actual_margin:.2f} USDT (filled={amount:g}, contract_size={cs})', 'INFO')
    except Exception:
        pass
    entry_basis = None
    if not host.simulation:
        entry_basis = {'futures_entry_client_order_id': _cid, 'futures_entry_order_id': order.get('id') or order.get('orderId'), 'futures_entry_requested_amount': contracts, 'futures_entry_observed_amount': entry_observed_amount}
        if submission_observation is not None:
            entry_basis['entry_position_submission_v1'] = submission_observation
        if not provisional:
            _attach_entry_position_identity(
                host, entry_basis, entry_identity_out.get('observation'),
                entry_id=entry_id, contract_size=cs,
            )
    tracked = host._record_open(base, fill, actual_margin, eff_lev, amount, fees, provisional=provisional, lev_cap=lev_cap, mm_rate=mm, entry_shadow=shadow, margin_mode=margin_mode, entry_id=entry_id, sim_tca_pending=sim_tca_pending, contract_size=cs, entry_basis_fields=entry_basis)
    if tracked is None:
        log_event(f'[{host.BOT_NAME}] {base}: final state promotion was superseded by another entry generation; no rollback was sent', 'ERROR')
        return
    if tracked is False:
        emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='state_failed', mode=entry_mode, reason='post_fill_state_write', direction='LONG')
        if host.simulation is not False:
            log_event(f'[{host.BOT_NAME}] {base}: simulated entry state write failed; entry aborted', 'ERROR')
            return
        log_event(f'[{host.BOT_NAME}] {base}: state write failed after LIVE entry - attempting immediate rollback close', 'ERROR')
        host._rollback_untracked_live_entry(base, full, amount, eff_lev, margin_mode, 'state write failed after entry', entry_id=entry_id)
        return
    if sim_tca_pending is not None:
        host._finalize_simulated_entry_tca(base, sim_tca_pending)
    emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='opened', mode=entry_mode, fill_price=fill, margin_usdt=float(actual_margin), direction='LONG')
    if not provisional:
        log_event(f'[{host.BOT_NAME}] OPEN LONG {base} @ {fill:.6f} ({eff_lev:g}x, notional {actual_margin * eff_lev:.1f}, fee {fees:.4f})', 'INFO')
        try:
            if not host.simulation:
                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID, f' [{host.BOT_NAME}] LONG {base} @ {eff_lev:g}x\nEntry: {fill:.6f}  Margin: {actual_margin:.2f} (Notional {actual_margin * eff_lev:.2f})')
        except Exception:
            pass

def futrend_entry_shadow_snapshot(host, services, base: str, full: str, ticker: dict, price: float, margin: float, eff_lev: float, entry_meta: Optional[dict]=None) -> dict:
    from trading.original_service_port_capture import invoke_original_port
    from trading.original_feature_observation import begin_producer, finish_producer
    bid_raw = host._ticker_field(ticker, 'bid', 'bidPrice')
    ask_raw = host._ticker_field(ticker, 'ask', 'askPrice')
    spread_source = 'ticker'
    spread_producer = begin_producer(host, full, 'native_spread', {'bid_raw': bid_raw, 'ask_raw': ask_raw, 'source': spread_source})
    bid = host._safe_float(bid_raw)
    ask = host._safe_float(ask_raw)
    if (bid <= 0 or ask <= 0) and (not host.simulation):
        try:
            shadow_book_reservation = invoke_original_port(host, 'service.try_consume_api_call',
                services.try_consume_api_call, ('futrend_shadow_fetch_order_book',), {'return_reservation': True})
            if shadow_book_reservation:
                try:
                    ob = host.ex.fetch_order_book(full, limit=1)
                    if not services.explicit_trade_symbol_matches(ob, full):
                        raise ValueError('futrend shadow book changed requested symbol')
                except Exception:
                    if isinstance(shadow_book_reservation, services.ApiCallReservation):
                        try:
                            invoke_original_port(host, 'service.record_api_error', services.record_api_error,
                                ('futrend_shadow_fetch_order_book', shadow_book_reservation))
                        except Exception:
                            pass
                    raise
                try:
                    bids = (ob or {}).get('bids') or []
                    asks = (ob or {}).get('asks') or []
                    valid_book = False
                    if bids and asks:
                        bid_raw, ask_raw = bids[0][0], asks[0][0]
                        spread_source = 'order_book'
                        spread_producer = begin_producer(host, full, 'native_spread', {'bid_raw': bid_raw, 'ask_raw': ask_raw, 'source': spread_source})
                        bid = host._safe_float(bid_raw)
                        ask = host._safe_float(ask_raw)
                        valid_book = bid > 0 and ask > bid
                except Exception:
                    if isinstance(shadow_book_reservation, services.ApiCallReservation):
                        try:
                            invoke_original_port(host, 'service.record_api_error', services.record_api_error,
                                ('futrend_shadow_fetch_order_book', shadow_book_reservation))
                        except Exception:
                            pass
                    raise
                if not valid_book and isinstance(shadow_book_reservation, services.ApiCallReservation):
                    try:
                        invoke_original_port(host, 'service.record_api_error', services.record_api_error,
                            ('futrend_shadow_fetch_order_book', shadow_book_reservation))
                    except Exception:
                        pass
        except Exception:
            pass
    mid = (bid + ask) / 2.0 if bid > 0 and ask > 0 else price
    spread_pct = (ask - bid) / mid * 100.0 if bid > 0 and ask > 0 and (mid > 0) else None
    finish_producer(spread_producer, {'spread_pct': spread_pct})
    funding_raw = host._ticker_field(ticker, 'fundingRate', 'funding_rate', 'fundingRateLong')
    funding_producer = begin_producer(host, full, 'native_funding', {'funding_raw': funding_raw})
    funding_rate_pct = None
    if funding_raw is not None:
        funding_rate_pct = host._safe_float(funding_raw) * 100.0
    finish_producer(funding_producer, {'funding_rate_pct': funding_rate_pct})
    meta = dict(entry_meta or {})
    spread_limit = host._f('SHADOW_MAX_SPREAD_PCT', 0.25)
    funding_limit = host._f('SHADOW_MAX_FUNDING_RATE_PCT', 0.05)
    reasons = []
    if spread_pct is None and (not host.simulation):
        reasons.append('spread_unavailable')
    elif spread_pct is not None and spread_pct > spread_limit:
        reasons.append('wide_spread')
    if funding_rate_pct is not None and funding_rate_pct > funding_limit:
        reasons.append('long_pays_funding')
    snapshot = {'bot': host.BOT_NAME, 'symbol': base, 'full_symbol': full, 'stage': 'candidate_pre_order', 'mode': 'SIM' if host.simulation else 'LIVE', 'would_block': bool(reasons), 'reasons': ','.join(reasons), 'spread_pct': spread_pct, 'funding_rate_pct': funding_rate_pct, 'price': price, 'margin': margin, 'effective_leverage': eff_lev, 'notional': margin * eff_lev, 'timeframe': host._timeframe(), 'closed_bars': meta.get('closed_bars'), 'needed_bars': meta.get('needed_bars'), 'trend_votes': meta.get('votes'), 'realized_vol': meta.get('vol'), 'vol_size_mult': meta.get('size_mult'), 'spread_limit_pct': spread_limit, 'funding_limit_pct': funding_limit}
    quality_operands = dict(trend_votes=snapshot.get('trend_votes'), spread_pct=spread_pct, spread_limit_pct=spread_limit, funding_rate_pct=funding_rate_pct, funding_limit_pct=funding_limit, realized_vol=snapshot.get('realized_vol'), vol_size_mult=snapshot.get('vol_size_mult'), would_block=snapshot.get('would_block'))
    quality_producer = None
    score_error = False
    try:
        quality_target = services.score_futrend_entry
        quality_producer = begin_producer(host, full, 'native_entry_quality', quality_operands, {'entry_quality': quality_target})
        quality = quality_target(**quality_operands)
    except Exception:
        score_error = True
        quality = services.EntryQuality(score=0, label='LOW', reasons=('score_error',), components={})
    try:
        finish_producer(quality_producer, {'score': quality.score, 'score_error': score_error})
    except Exception:
        pass
    snapshot.update(quality.as_log_fields())
    snapshot['entry_quality_min_score'] = host._entry_quality_min_score()
    if host._entry_quality_filter_enabled() and ('score_error' in quality.reasons or quality.score < snapshot['entry_quality_min_score']):
        snapshot['would_block'] = True
        existing = [r for r in str(snapshot.get('reasons') or '').split(',') if r]
        existing.append('low_entry_quality')
        snapshot['reasons'] = ','.join(dict.fromkeys(existing))
    return snapshot

def verify_futrend_entry_fill(host, services, base: str, full: str, order: dict, requested_amount: float, fallback_fill: float, expected_client_id: str | None=None, *, entry_identity_out=None) -> tuple[float, float, bool, str]:
    """Return verified contracts/fill after a market entry.

        ``positions_unavailable=True`` means the exchange position endpoint could
        not be trusted; callers should keep a provisional state instead of
        creating either a phantom final position or an unmanaged live orphan.
        """
    from trading.original_service_port_capture import invoke_original_port
    if type(entry_identity_out) is dict:
        entry_identity_out.clear()
    amount = host._safe_float((order or {}).get('filled'), 0.0)
    fill = fallback_fill
    priced = False
    for key in ('average',):
        value = (order or {}).get(key)
        fv = 0.0 if isinstance(value, bool) else host._safe_float(value, 0.0)
        if fv > 0:
            fill = fv
            priced = True
            break
    if amount > 0:
        if priced and type(entry_identity_out) is dict:
            observation = _entry_position_observation(host, services, full, order, amount,
                expected_client_id, supplement=True)
            if observation is not None:
                entry_identity_out['observation'] = observation
        return (amount, fill, False, 'order' if priced else 'order_unpriced')
    oid = services.order_id_text_or_none((order or {}).get('id')) or services.order_id_text_or_none((order or {}).get('orderId'))
    latest_order = order
    refresh_conflict = False
    if oid:
        _exchange_id = services._exchange_id
        _order_confirmed_terminal_zero_fill = services._order_confirmed_terminal_zero_fill
        _order_refresh_conflicts = services._order_refresh_conflicts
        for attempt in range(2):
            services.sleep(0.4 * (1 + attempt))
            try:
                reservation = invoke_original_port(host, 'service.try_consume_api_call',
                    services.try_consume_api_call, ('futrend_entry_fetch_order',),
                    {'critical': True, 'return_reservation': True})
            except Exception:
                reservation = False
            if not reservation:
                continue
            try:
                _fetch_native = host.ex.fetch_order
                _fetch_capture = None
                try:
                    # Only explicitly enabled capture preloads this module. The
                    # ordinary path performs no capture import or source walk.
                    import sys as _fetch_sys
                    from types import ModuleType as _fetch_module_type
                    _fetch_module = _fetch_sys.modules.get('trading.original_futrend_entry_fetch_capture')
                    _fetch_selected = False
                    if type(_fetch_module) is _fetch_module_type:
                        from contextvars import ContextVar as _fetch_context_type
                        _fetch_persistence = _fetch_sys.modules.get('trading.original_persistence_receipts')
                        _fetch_runtime = _fetch_sys.modules.get('trading.original_runtime_capture')
                        _fetch_owner_mod = _fetch_sys.modules.get('trading.original_futrend_owner_capture')
                        if all(type(x) is _fetch_module_type for x in (_fetch_persistence,_fetch_runtime,_fetch_owner_mod)):
                            _fetch_context=vars(_fetch_persistence).get('_RUNTIME')
                            if (type(_fetch_context) is _fetch_context_type
                                    and vars(_fetch_runtime).get('_RUNTIME') is _fetch_context
                                    and vars(_fetch_module).get('_RUNTIME') is _fetch_context):
                                _fetch_invocation=_fetch_context_type.get(_fetch_context)
                                _fetch_invocation_cls=vars(_fetch_runtime).get('_Invocation')
                                _fetch_recorder_cls=vars(_fetch_runtime).get('RuntimeCapture')
                                _fetch_owner_cls=vars(_fetch_owner_mod).get('FutrendOwnerRecorder')
                                if (type(_fetch_invocation_cls) is type and type(_fetch_invocation) is _fetch_invocation_cls
                                        and type(_fetch_recorder_cls) is type and type(_fetch_owner_cls) is type):
                                    _fetch_recorder=vars(_fetch_invocation).get('recorder')
                                    if type(_fetch_recorder) is _fetch_recorder_cls and vars(_fetch_recorder).get('owner') is host:
                                        _fetch_owner=vars(_fetch_recorder).get('_entry_owner_recorder')
                                        if type(_fetch_owner) is _fetch_owner_cls:
                                            _fetch_lease=vars(_fetch_owner).get('active')
                                            _fetch_selected=(type(_fetch_lease) is dict
                                                and _fetch_lease.get('invocation') is _fetch_invocation
                                                and _fetch_lease.get('observation') is not None)
                    if _fetch_selected:
                        from trading.native_training_qualification import _origin as _fetch_origin
                        _fetch_matcher, _ = _fetch_origin('trading.loaded_code_identity', 'FrozenFunction.matches')
                        _fetch_codec = _fetch_sys.modules.get('trading.loaded_code_identity')
                        _fetch_cls = None if type(_fetch_codec) is not _fetch_module_type else vars(_fetch_codec).get('FrozenFunction')
                        if (type(_fetch_cls) is not type or vars(_fetch_cls).get('matches') is not _fetch_matcher
                                or _fetch_matcher.__globals__ is not vars(_fetch_codec)
                                or _fetch_matcher.__defaults__ is not None or _fetch_matcher.__kwdefaults__ is not None
                                or _fetch_matcher.__closure__ is not None):
                            raise ValueError('original fetch matcher required')
                        _fetch_matcher_code = _fetch_matcher.__code__
                        _fetch_begin, _fetch_begin_binding = _fetch_origin(_fetch_module.__name__, 'begin_original_futrend_entry_fetch')
                        _fetch_finish, _fetch_finish_binding = _fetch_origin(_fetch_module.__name__, 'finish_original_futrend_entry_fetch')
                        if (_fetch_sys.modules.get('trading.loaded_code_identity') is not _fetch_codec
                                or vars(_fetch_codec).get('FrozenFunction') is not _fetch_cls
                                or vars(_fetch_cls).get('matches') is not _fetch_matcher
                                or _fetch_matcher.__code__ is not _fetch_matcher_code
                                or _fetch_matcher.__globals__ is not vars(_fetch_codec)
                                or _fetch_matcher.__defaults__ is not None or _fetch_matcher.__kwdefaults__ is not None
                                or _fetch_matcher.__closure__ is not None
                                or vars(_fetch_module).get('begin_original_futrend_entry_fetch') is not _fetch_begin
                                or vars(_fetch_module).get('finish_original_futrend_entry_fetch') is not _fetch_finish
                                or not _fetch_matcher(_fetch_begin_binding, _fetch_begin)
                                or not _fetch_matcher(_fetch_finish_binding, _fetch_finish)):
                            raise ValueError('original fetch capture dispatch required')
                        _fetch_ticket = _fetch_begin(host, oid, full, _fetch_native)
                        if _fetch_ticket is not None:
                            _fetch_capture = (_fetch_module, _fetch_finish, _fetch_finish_binding,
                                _fetch_matcher, _fetch_matcher_code, _fetch_codec, _fetch_cls, _fetch_ticket)
                except Exception:
                    _fetch_capture = None
                refreshed = _fetch_native(oid, full)
            except Exception:
                if isinstance(reservation, services.ApiCallReservation):
                    try:
                        invoke_original_port(host, 'service.record_api_error', services.record_api_error,
                            ('futrend_entry_fetch_order', reservation))
                    except Exception:
                        pass
                continue
            if _fetch_capture is not None:
                try:
                    (_fetch_module, _fetch_finish, _fetch_binding, _fetch_matcher,
                        _fetch_code, _fetch_codec, _fetch_cls, _fetch_ticket) = _fetch_capture
                    if (_fetch_sys.modules.get(_fetch_module.__name__) is not _fetch_module
                            or vars(_fetch_module).get('finish_original_futrend_entry_fetch') is not _fetch_finish
                            or _fetch_sys.modules.get('trading.loaded_code_identity') is not _fetch_codec
                            or vars(_fetch_codec).get('FrozenFunction') is not _fetch_cls
                            or vars(_fetch_cls).get('matches') is not _fetch_matcher
                            or _fetch_matcher.__globals__ is not vars(_fetch_codec)
                            or _fetch_matcher.__code__ is not _fetch_code
                            or _fetch_matcher.__defaults__ is not None or _fetch_matcher.__kwdefaults__ is not None
                            or _fetch_matcher.__closure__ is not None or not _fetch_matcher(_fetch_binding,_fetch_finish)):
                        raise ValueError('held FUTREND fetch finisher changed')
                    _fetch_finish(_fetch_ticket, refreshed)
                except Exception:
                    pass
            if not isinstance(refreshed, dict) or not refreshed:
                if isinstance(reservation, services.ApiCallReservation):
                    try:
                        invoke_original_port(host, 'service.record_api_error', services.record_api_error,
                            ('futrend_entry_fetch_order', reservation))
                    except Exception:
                        pass
                continue
            if _order_refresh_conflicts(order, refreshed, full, 'buy', 'LONG', _exchange_id(host.ex), expected_reduce_only=False, allow_one_way_position_side=True, expected_client_id=expected_client_id, expected_amount=requested_amount):
                refresh_conflict = True
                break
            if refreshed:
                latest_order = refreshed
            rf = host._safe_float(refreshed.get('filled'), 0.0)
            if rf > 0:
                priced = False
                for key in ('average',):
                    value = refreshed.get(key)
                    fv = 0.0 if isinstance(value, bool) else host._safe_float(value, 0.0)
                    if fv > 0:
                        fill = fv
                        priced = True
                        break
                if priced and type(entry_identity_out) is dict:
                    observation = _entry_position_observation(host, services, full, refreshed, rf,
                        expected_client_id, original_order=order, source='validated_order_refresh')
                    if observation is not None:
                        entry_identity_out['observation'] = observation
                return (rf, fill, False, 'order_refresh' if priced else 'order_refresh_unpriced')
    if refresh_conflict:
        try:
            log_event = services.log_event
            log_event(f'[{host.BOT_NAME}] {full}: entry order refresh conflict; ignoring refresh and using position-only recovery', 'ERROR')
        except Exception:
            pass
    pos, unavailable = host._fetch_exchange_position(full, 'LONG')
    if pos:
        _position_contracts_abs = services._position_contracts_abs
        contracts = _position_contracts_abs(pos)
        if contracts is None:
            return (0.0, fill, True, 'position_quantity_unverified')
        priced = False
        for key in ('entryPrice', 'entry_price'):
            fv = host._safe_float(pos.get(key), 0.0)
            if fv > 0:
                fill = fv
                priced = True
                break
        return (contracts, fill, False, 'position' if priced else 'position_unpriced')
    if refresh_conflict:
        return (0.0, fill, True, 'order_refresh_conflict')
    if oid and (not _order_confirmed_terminal_zero_fill(latest_order)):
        return (0.0, fill, True, 'order_status_unknown')
    return (0.0, fill, unavailable, 'none')

def record_futrend_open(host, services, base, fill, margin, eff_lev, amount, fees, provisional: bool=False, lev_cap=None, mm_rate: float=0.01, entry_shadow: Optional[dict]=None, entry_id: str='', margin_mode: str='isolated', entry_inflight: bool=False, sim_tca_pending: Optional[dict]=None, contract_size: Optional[float]=None, entry_basis_fields: Optional[dict]=None) -> Optional[bool]:
    _utc = services.utc_time_str
    calc_liquidation_price = services.calc_liquidation_price
    distance_to_liquidation_pct = services.distance_to_liquidation_pct
    liq_lev = lev_cap if lev_cap else math.ceil(eff_lev)
    liq = calc_liquidation_price(fill, liq_lev, 'LONG', mm_rate)
    row = {'position_type': 'LONG', 'buy': fill, 'highest': fill, 'last_price': fill, 'buy_time': _utc(), 'invested_usdt': margin, 'margin_mode': margin_mode, 'leverage': eff_lev, 'liquidation_price': liq, 'initial_liq_distance': distance_to_liquidation_pct(fill, liq, 'LONG'), 'amount': amount, 'original_amount': amount, 'funding_paid': 0.0, 'initial_entry_fee': fees, 'fees_paid': fees, 'strategy': 'trend', 'provisional': provisional, 'entry_price_unverified': bool(provisional and (not host.simulation))}
    if entry_basis_fields:
        row.update(entry_basis_fields)
    if provisional and entry_inflight:
        now_ms = services.now_ms
        row['entry_inflight_until'] = now_ms() / 1000.0 + 120.0
    if sim_tca_pending is not None:
        row[host._SIM_TCA_PENDING_FIELD] = sim_tca_pending
    stored_contract_size = host._safe_float(contract_size, 0.0)
    if stored_contract_size > 0.0:
        row['entry_contract_size'] = stored_contract_size
    if entry_shadow:
        row.update({'entry_id': entry_shadow.get('entry_id'), 'entry_shadow_would_block': bool(entry_shadow.get('would_block')), 'entry_shadow_reasons': entry_shadow.get('reasons', ''), 'entry_spread_pct': entry_shadow.get('spread_pct'), 'entry_funding_rate_pct': entry_shadow.get('funding_rate_pct'), 'entry_closed_bars': entry_shadow.get('closed_bars'), 'entry_needed_bars': entry_shadow.get('needed_bars'), 'entry_trend_votes': entry_shadow.get('trend_votes'), 'entry_realized_vol': entry_shadow.get('realized_vol'), 'entry_vol_size_mult': entry_shadow.get('vol_size_mult'), 'entry_quality_score': entry_shadow.get('entry_quality_score'), 'entry_quality_label': entry_shadow.get('entry_quality_label'), 'entry_quality_reasons': entry_shadow.get('entry_quality_reasons')})
    if isinstance(entry_id, str) and entry_id.strip():
        row['entry_id'] = entry_id.strip()
    expected_entry_id = row.get('entry_id')
    from trading.original_service_port_capture import invoke_original_port
    if not isinstance(expected_entry_id, str) or not expected_entry_id.strip():
        result = invoke_original_port(host, 'state.add', host.state.add, (base, row))
        stored = result is None or result is True
    else:
        promote_position_generation = services.promote_position_generation
        stored = invoke_original_port(host, 'service.promote_position_generation',
            promote_position_generation, (host.state, base, row, {'entry_id': expected_entry_id.strip()}),
            {'finalize_entry': not entry_inflight, 'create_if_absent': host.simulation or entry_inflight})
    if stored is True and getattr(host, 'simulation', None) is False:
        wakeup = getattr(host, '_reconcile_wakeup_event', None)
        if wakeup is not None:
            try:
                wakeup.set()
            except Exception as exc:
                try:
                    host._log_error(f'trend post-fill reconcile wakeup {base}', exc)
                except Exception:
                    pass
    return stored

def cleanup_futrend_untracked_entry_state(host, services, base: str, reason: str, *, entry_id: str='') -> bool:
    release_claim_if_absent_for_generation = services.release_claim_if_absent_for_generation
    remove_with_restore_fields = services.remove_with_restore_fields
    update_many_if_current = services.update_many_if_current
    expected_row = {'entry_id': entry_id.strip()} if isinstance(entry_id, str) and entry_id.strip() else None
    restore = {'provisional': True, 'entry_inflight_until': 0.0, 'entry_aborted': True, 'entry_abort_reason': reason, 'claim_release_pending': True}
    remove_raised = False
    try:
        removed = remove_with_restore_fields(host.state, base, restore, expected_row=expected_row)
    except Exception as exc:
        host._log_error(f'trend cleanup untracked state {base}', exc)
        removed = False
        remove_raised = True
    if removed:
        return True
    try:
        state_exists = host.state.has(base)
    except Exception as exc:
        host._log_error(f'trend inspect untracked cleanup {base}', exc)
        return False
    if state_exists:
        try:
            if expected_row is None:
                host.state.update_many(base, restore)
            else:
                update_many_if_current(host.state, base, restore, expected_row)
        except Exception as exc:
            host._log_error(f'trend mark untracked cleanup pending {base}', exc)
        return False
    if remove_raised:
        return False
    try:
        if expected_row is None:
            result = host.state.release_claim_if_absent(base)
            return result is None or result is True
        return release_claim_if_absent_for_generation(host.state, base, expected_row)
    except Exception as exc:
        host._log_error(f'trend retry untracked claim cleanup {base}', exc)
        return False

def rollback_futrend_untracked_live_entry(host, services, base: str, full: str, amount: float, leverage: float, margin_mode: str, reason: str, *, entry_id: str='') -> bool:
    """Close a live entry when durable state could not be written."""
    if host.simulation is not False:
        return False
    log_event = services.log_event
    create_order_with_retry = services.create_order_with_retry
    verify_position_closed = services.verify_position_closed
    reduce_only_params = services.reduce_only_params
    safe_amount_to_precision = services.safe_amount_to_precision
    try:
        amt = services.precision_amount_or_none(safe_amount_to_precision(host.ex, full, amount))
        if amt is None:
            log_event(f'[{host.BOT_NAME}] {base}: cannot rollback untracked live entry ({reason}) - invalid precision amount', 'ERROR')
            return False
    except Exception:
        amt = services.precision_amount_or_none(amount)
        if amt is None:
            log_event(f'[{host.BOT_NAME}] {base}: cannot rollback untracked live entry ({reason}) - invalid raw amount', 'ERROR')
            return False
    if amt <= 0:
        log_event(f'[{host.BOT_NAME}] {base}: cannot rollback untracked live entry ({reason}) - invalid amount', 'ERROR')
        return False
    lev_int = max(1, int(math.ceil(float(leverage or 1.0))))
    try:
        create_order_with_retry(host.ex, full, 'sell', amt, params=reduce_only_params(position_side='long', margin_mode=margin_mode, leverage=lev_int), shutdown_event=host._shutdown_event, action_label=f'trend rollback untracked {base}', log_event=log_event)
        closed, remaining = verify_position_closed(host.ex, full, expected_position_side='LONG')
        if closed:
            cleaned = host._cleanup_untracked_entry_state(base, reason, entry_id=entry_id)
            if cleaned is not True:
                log_event(f'[{host.BOT_NAME}] {base}: rollback verified flat but durable claim/state cleanup is incomplete', 'ERROR')
                return False
            log_event(f'[{host.BOT_NAME}] {base}: untracked live entry rollback verified flat ({reason})', 'WARN')
            if entry_id:
                try:
                    emit_entry_lifecycle = services.emit_entry_lifecycle
                    emit_entry_lifecycle(entry_id, bot=host.BOT_NAME, symbol=base, stage='aborted', mode='LIVE', reason='state_write_rollback_verified', direction='LONG')
                except Exception:
                    pass
            return True
        log_event(f'[{host.BOT_NAME}] {base}: rollback close not verified (remaining {remaining:g}) - claim kept for reconcile', 'ERROR')
        return False
    except Exception as exc:
        host._log_error(f'trend rollback untracked {base}', exc)
        log_event(f'[{host.BOT_NAME}] {base}: rollback close failed after state write failure - claim kept for reconcile: {exc}', 'ERROR')
        return False

def futrend_effective_leverage(host) -> Tuple[float, int]:
    eff = host._f('LEVERAGE', 1.0)
    eff = max(1.0, min(6.0, eff))
    return (eff, int(math.ceil(eff)))

def futrend_entry_contract_size(host, full: str, _fallback_reader) -> float:
    markets = getattr(host.ex, 'markets', None) or {}
    market = markets.get(full) or {}
    info = market.get('info') if isinstance(market, dict) else {}
    if not isinstance(info, dict):
        info = {}
    candidates = []
    if isinstance(market, dict):
        candidates.extend([market.get('contractSize'), market.get('contract_size')])
    candidates.extend([info.get('contractSize'), info.get('contract_size')])
    explicit = [value for value in candidates if value is not None]
    for value in explicit:
        cs = host._safe_float(value, 0.0)
        if cs > 0.0:
            return cs
    return 0.0

def futrend_precision_amount_or_none(value):
    if isinstance(value, bool):
        return None
    try:
        amount = float(value)
    except Exception:
        return None
    return amount if math.isfinite(amount) else None

def futrend_ticker_field(host, ticker: dict, *keys, default=None):
    if not isinstance(ticker, dict):
        return default
    for key in keys:
        if key in ticker and ticker.get(key) is not None:
            return ticker.get(key)
    info = ticker.get('info') if isinstance(ticker, dict) else None
    if isinstance(info, dict):
        for key in keys:
            if key in info and info.get(key) is not None:
                return info.get(key)
    return default

def futrend_entry_quality_min_score(host) -> float:
    return max(0.0, min(100.0, host._f('ENTRY_QUALITY_MIN_SCORE', 75.0)))

def futrend_entry_quality_filter_enabled(host) -> bool:
    return bool(host._i('ENTRY_QUALITY_FILTER_ENABLED', 1))

def futrend_timeframe(host) -> str:
    tf = str(host.C('TREND_TIMEFRAME', '4h')).strip().lower()
    return tf if tf in ('1h', '4h', '1d') else '4h'
