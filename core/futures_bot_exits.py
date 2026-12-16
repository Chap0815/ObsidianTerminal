"""

core/futures_bot_exits.py  Monitor thread + exit logic for FuturesBot.



Runs at MONITOR_INTERVAL (~20s) and handles ONLY exits:

  Per-position price fetch (cached + bounded thread pool)

  Highest-favorable-move tracking (LONG up, SHORT down)

  Liquidation buffer check (priority 1  relative to initial distance)

  Breakeven activation with fee-buffer

  Partial take-profit at ACTIVATION_PROFIT

  Full exit: liq protection / break-even stop / trailing stop / SL



LIVE state for dashboard is upserted on every tick (futures_state table).

"""

from __future__ import annotations



from trading.original_recovery_capture import (
    observe_native_recovery_call as _recovery_call,
    invoke_native_recovery_leaf as _recovery_leaf,
    resolve_native_recovery_attribute as _recovery_attr,
    observe_native_recovery_context as _recovery_context,
    resolve_native_recovery_imports as _recovery_imports,
)
from trading.original_close_capture import invoke_native_close_leaf, observe_native_close_context
from core.logger import _date as _utc_now_str



import inspect

import math

import time

from datetime import datetime, timezone

from decimal import Decimal, ROUND_DOWN



from bot_utils import (

    budget_exhausted,

    calc_liquidation_price,

    distance_to_liquidation_pct,

    liq_buffer_consumed_pct,

    calc_unrealized_pnl,

    price_move_pct,

    is_new_high,

    trailing_stop_hit,

    breakeven_stop_hit,

    fee_buffered_breakeven,

    get_exchange_liq_price,

    get_maintenance_margin_rate,

    safe_proportional_fee,

    safe_funding_scale,

    safe_remaining_funding,

)

from bot_utils.api_budget import (

    ApiCallReservation,

    record_api_error,

    try_consume_api_call,

)

from bot_utils.order_utils import order_id_text_or_none

from bot_utils.safe_numeric import safe_liq_safety_pct, safe_stop_loss_pct

from bot_utils.state_persist import persisted_epoch_ttl_active





def _fetch_positions_compat_once(exchange, symbol_full: str):

    """Call one adapter shape without retrying a remote ``TypeError``."""

    fetch_positions = exchange.fetch_positions

    try:

        parameters = inspect.signature(fetch_positions).parameters.values()

        needs_symbols = any(

            parameter.kind in (

                inspect.Parameter.POSITIONAL_ONLY,

                inspect.Parameter.POSITIONAL_OR_KEYWORD,

            )

            and parameter.default is inspect.Parameter.empty

            for parameter in parameters

        )

    except (TypeError, ValueError):

        needs_symbols = False

    if needs_symbols:

        return fetch_positions([symbol_full]), True

    return fetch_positions(), False





_PARTIAL_EXIT_CLIENT_ID = "partial_exit_client_order_id"

_PARTIAL_EXIT_AMOUNT = "partial_exit_requested_amount"

_PARTIAL_EXIT_SIDE = "partial_exit_position_side"

_PARTIAL_EXIT_MODE = "partial_exit_mode"

_PARTIAL_EXIT_OBSERVED_FILLED = "partial_exit_observed_filled"

_PARTIAL_EXIT_CREATED_AT = "partial_exit_created_at"

_FULL_EXIT_CLIENT_ID = "full_exit_client_order_id"

_FULL_EXIT_AMOUNT = "full_exit_requested_amount"

_FULL_EXIT_SIDE = "full_exit_position_side"

_FULL_EXIT_MODE = "full_exit_mode"

_FULL_EXIT_BASE_FILLED = "full_exit_base_filled_amount"

_FULL_EXIT_BASE_NOTIONAL = "full_exit_base_notional_sum"

_FULL_EXIT_BASE_FEE = "full_exit_base_fee"

_FULL_EXIT_CREATED_AT = "full_exit_created_at"

_PARTIAL_TP_BLOCK_TTL_SEC = 300.0





def _partial_tp_block_active(bot, sym: str, row: dict) -> bool:

    deadlines = getattr(bot, "_partial_tp_block_deadlines", None)

    if not isinstance(deadlines, dict):

        deadlines = {}

        bot._partial_tp_block_deadlines = deadlines

    return persisted_epoch_ttl_active(

        deadlines,

        sym,

        enabled=row.get("partial_tp_blocked_min_notional") is True,

        expires_at=row.get("partial_tp_blocked_min_notional_until"),

        max_ttl_sec=_PARTIAL_TP_BLOCK_TTL_SEC,

    )





def _liq_refresh_active(bot, sym: str, row: dict, interval: float) -> bool:

    deadlines = getattr(bot, "_liq_refresh_deadlines", None)

    if not isinstance(deadlines, dict):

        deadlines = {}

        bot._liq_refresh_deadlines = deadlines

    return persisted_epoch_ttl_active(

        deadlines,

        sym,

        enabled=True,

        expires_at=row.get("liq_next_check_at"),

        max_ttl_sec=interval,

    )





def _funding_refresh_active(bot, sym: str, expires_at: float) -> bool:

    deadlines = getattr(bot, "_funding_refresh_deadlines", None)

    if not isinstance(deadlines, dict):

        deadlines = {}

        bot._funding_refresh_deadlines = deadlines

    interval = FuturesExitsMixin._safe_positive_float(

        getattr(bot, "_FUNDING_REFRESH_INTERVAL_SEC", 4 * 3600),

        4 * 3600,

    )

    return persisted_epoch_ttl_active(

        deadlines,

        sym,

        enabled=True,

        expires_at=expires_at,

        max_ttl_sec=interval + 599.0,

    )





def _futures_order_lookup_since_ms(value) -> int | None:

    from trading import futures_partial_exit_policy as _policy
    return _policy._futures_order_lookup_since_ms(value, services=_RuntimeFuturesPartialServices())




def _futures_partial_exit_lookup_since_ms(row: dict) -> int | None:

    from trading import futures_partial_exit_policy as _policy
    return _policy._futures_partial_exit_lookup_since_ms(row, services=_RuntimeFuturesPartialServices())




def _futures_full_exit_lookup_since_ms(row: dict) -> int | None:

    if not isinstance(row, dict):

        return None

    return (

        _futures_order_lookup_since_ms(row.get(_FULL_EXIT_CREATED_AT))

        or _futures_order_lookup_since_ms(row.get("buy_time"))

    )





def _has_futures_partial_exit_intent(row: dict) -> bool:

    from trading import futures_partial_exit_policy as _policy
    return _policy._has_futures_partial_exit_intent(row, services=_RuntimeFuturesPartialServices())




def _is_legacy_completed_partial_exit_tail(row: dict) -> bool:

    from trading import futures_partial_exit_policy as _policy
    return _policy._is_legacy_completed_partial_exit_tail(row, services=_RuntimeFuturesPartialServices())




def _futures_exit_intent_schema_status(

    row: dict,

    leg: str,

) -> tuple[bool, bool]:

    from trading import futures_partial_exit_policy as _policy
    return _policy._futures_exit_intent_schema_status(row, leg, services=_RuntimeFuturesPartialServices())




def _futures_partial_exit_order_is_terminal(

    order: dict,

    *,

    requested_amount: float,

    filled_amount: float,

) -> bool:

    from trading import futures_partial_exit_policy as _policy
    return _policy._futures_partial_exit_order_is_terminal(order, requested_amount=requested_amount, filled_amount=filled_amount, services=_RuntimeFuturesPartialServices())




def _ensure_futures_partial_exit_intent(

    state,

    sym: str,

    row: dict,

    *,

    requested_amount: float,

    position_side: str,

    bot_name: str,

) -> tuple[str, float, bool]:

    from trading import futures_partial_exit_policy as _policy
    return _policy._ensure_futures_partial_exit_intent(state, sym, row, requested_amount=requested_amount, position_side=position_side, bot_name=bot_name, services=_RuntimeFuturesPartialServices())




def _persist_futures_partial_fill_checkpoint(

    state, sym: str, row: dict, observed_filled: float,

) -> bool:

    from trading import futures_partial_exit_policy as _policy
    return _policy._persist_futures_partial_fill_checkpoint(state, sym, row, observed_filled, services=_RuntimeFuturesPartialServices())




def _persist_futures_partial_accounting_wal(

    state, sym: str, row: dict, updates: dict,

) -> bool:

    from trading import futures_partial_exit_policy as _policy
    return _policy._persist_futures_partial_accounting_wal(state, sym, row, updates, services=_RuntimeFuturesPartialServices())




def _persist_futures_partial_exact_funding(

    state, sym: str, row: dict, funding_paid: float,

) -> bool:

    from trading import futures_partial_exit_policy as _policy
    return _policy._persist_futures_partial_exact_funding(state, sym, row, funding_paid, services=_RuntimeFuturesPartialServices())




def _persist_futures_funding_schedule(

    state, sym: str, row: dict, next_check_at: float,

) -> bool:

    getter = getattr(state, "get", None)
    if callable(getter) and callable(

        getattr(state, "update_many", None)

    ):

        from bot_utils.trade_state import update_many_if_current

        fields = {"funding_next_check_at": next_check_at}
        if getter(sym) != row or not update_many_if_current(
                state, sym, fields, row, require_unchanged_row=True):
            return False
        return getter(sym) == {**row, **fields}

    result = state.update(sym, "funding_next_check_at", next_check_at)

    return result is None or result is True





def _persist_futures_initial_liq_distance(

    state, sym: str, row: dict, initial_liq_distance: float,

) -> bool:

    if callable(getattr(state, "get", None)) and callable(

        getattr(state, "update_many", None)

    ):

        return _persist_full_exit_intent_generation(

            state,

            sym,

            row,

            {"initial_liq_distance": initial_liq_distance},

        )

    result = state.update(sym, "initial_liq_distance", initial_liq_distance)

    return result is None or result is True





def _persist_futures_peak_trail_decision(

    state, sym: str, row: dict, fields: dict,

) -> bool:

    if callable(getattr(state, "get", None)) and callable(

        getattr(state, "update_many", None)

    ):

        return _persist_full_exit_intent_generation(state, sym, row, fields)

    result = state.update_many(sym, fields)

    return result is None or result is True





def _clear_futures_partial_exit_intent(state, sym: str, row: dict) -> bool:

    from trading import futures_partial_exit_policy as _policy
    return _policy._clear_futures_partial_exit_intent(state, sym, row, services=_RuntimeFuturesPartialServices())




def _full_exit_priced_baseline(row, base_filled):

    from trading import futures_partial_exit_policy as _policy
    return _policy._full_exit_priced_baseline(row, base_filled, services=_RuntimeFuturesPartialServices())




def _full_exit_cumulative_fragment(row, *, filled, price, fee, order_id,

                                   requested_amount):

    """Replace this intent's cumulative observation, never infer venue fills."""

    from bot_utils.close_fragments import pending_close_values



    previous, _price, _fee, _oid = pending_close_values(row)

    base = row.get(_FULL_EXIT_BASE_FILLED, previous)

    values = (base, filled, price, fee, requested_amount, row.get("amount"))

    if any(isinstance(value, bool) for value in values):

        raise ValueError("invalid cumulative full-exit evidence")

    base, filled, price, fee, requested_amount, amount = map(float, values)

    if not all(math.isfinite(value) for value in (

        base, filled, price, fee, requested_amount, amount,

    )):

        raise ValueError("nonfinite cumulative full-exit evidence")

    tolerance = max(1e-12, amount * 1e-9)

    if (base < 0 or filled <= 0 or price <= 0 or requested_amount <= 0

            or amount <= 0 or filled > requested_amount + tolerance

            or base + filled > amount + tolerance

            or base + filled + tolerance < previous):

        raise ValueError("conflicting cumulative full-exit evidence")

    base_notional, base_fee = _full_exit_priced_baseline(row, base)

    total_amount = base + filled

    total_notional = base_notional + filled * price

    total_fee = base_fee + fee

    if not all(math.isfinite(value) for value in (total_notional, total_fee)):

        raise ValueError("overflowing cumulative full-exit evidence")

    previous_notional = previous * _price

    if (total_amount > previous + tolerance

            and total_notional <= previous_notional):

        raise ValueError("growing full-exit fill has nonpositive incremental cost")

    return {

        "pending_close_filled_amount": total_amount,

        "pending_close_notional_sum": total_notional,

        "pending_close_price": total_notional / total_amount,

        "pending_close_fee": total_fee,

        "pending_close_order_id": order_id_text_or_none(order_id) or _oid,

    }





def _defer_verified_flat_close(bot, sym, row, reason, log_event):

    """Keep full accounting basis and its claim until all fills are priced."""

    fields = {

        "verified_flat_pending_accounting": True,

        "verified_flat_reason": reason,

        "verified_flat_at": _futures_verified_flat_at(bot),

    }

    if not _has_unresolved_futures_full_exit(bot, row):

        fields.update(_futures_full_exit_clear_fields(row))

    return FuturesExitsMixin._persist_close_fragment(

        bot, sym, fields, log_event, expected_row=row,

    )





def _protect_unpriced_futures_position(bot, sym, row):

    """Use actual mark/liquidation evidence, not an estimated BUY, for risk exit."""

    from bot_utils.close_fragments import UNPRICED_PROTECTION_REASON, matches_unpriced_protection_snapshot
    from trading.original_runtime_capture import observe_original_monitor_row_call as _monitor_row_call
    from bot_utils.futures_order import fetch_open_position

    side = row.get("position_type")

    if side not in {"LONG", "SHORT"} or row.get("verified_flat_pending_accounting"):

        return False

    try:

        position, unavailable = _monitor_row_call(bot, 'service.fetch_open_position', fetch_open_position,
            (bot.ex, f'{sym}/USDT:USDT'), {'expected_position_side': side,
                '_api_endpoint_prefix': 'unpriced_liquidation_', '_api_critical': True})

        if unavailable or not isinstance(position, dict):

            return False

        mark = FuturesExitsMixin._safe_positive_price(position.get("markPrice"))

        liq = FuturesExitsMixin._safe_positive_price(position.get("liquidationPrice"))

        lev = FuturesExitsMixin._safe_positive_float(row.get("leverage"), 0.0)

        if liq <= 0 or lev <= 0:

            return False

        protective_mark_deadline = None

        if (mark <= 0 and bot.BOT_NAME == "FUTREND" and bot.simulation is False

                and getattr(bot.ex, "id", None) == "mexc"):

            from config.exchange_config import safe_fetch_mexc_liquidation_mark



            quote = _monitor_row_call(

                bot, "service.fetch_mexc_liquidation_mark",

                safe_fetch_mexc_liquidation_mark, (bot.ex, f"{sym}/USDT:USDT"),

            )

            if quote is None:

                return False

            mark, protective_mark_deadline = quote

        if mark <= 0:

            return False

        # Existing default buffer policy; its baseline is independent of BUY.

        initial = max(1.0, 100.0 / max(1.0, lev))

        dist = distance_to_liquidation_pct(mark, liq, side)

        threshold = 100.0 - safe_liq_safety_pct(_monitor_row_call(bot, 'host.C', bot.C, ('LIQ_SAFETY_PCT', 25.0)), 25.0)

        if liq_buffer_consumed_pct(initial, dist) < threshold:

            return False

        reason = UNPRICED_PROTECTION_REASON

        if bot.BOT_NAME == "CROSS":

            bot._close_leg(sym, row, reason)

        elif bot.BOT_NAME == "FUTREND":

            options = None if protective_mark_deadline is None else {

                'protective_mark_deadline': protective_mark_deadline,

            }

            _monitor_row_call(bot, 'host.monitor_close', bot._close_position, (sym, row, reason), options)

        else:

            from core.symbol_locks import close_lock

            from bot_utils.trade_state import same_position_generation

            with close_lock(sym, bot_name=bot.BOT_NAME) as acquired:

                if not acquired:

                    return False

                current = bot.state.get(sym)

                if (not same_position_generation(current, row)
                        or not matches_unpriced_protection_snapshot(current, row)):

                    return False

                bot._execute_full_close(

                    sym, current, mark, 0.0, 0.0, 0.0, liq, 0.0, lev, side, reason,

                )

        return True

    except Exception:

        return False





def _has_unresolved_futures_full_exit(bot, row):

    return (

        getattr(bot, "BOT_NAME", None) == "FUTURES"

        and bool(row.get(_FULL_EXIT_CLIENT_ID))

        and not row.get("verified_flat_full_exit_v1")

    )





def _has_complete_futures_close_fragment(bot, row, amount, fragment):

    filled, price, _, order_id = fragment

    return (

        getattr(bot, "BOT_NAME", None) == "FUTURES"

        and amount > 0 and order_id is not None and price > 0

        and math.isclose(filled, amount, rel_tol=1e-9, abs_tol=1e-12)

        and not row.get(_FULL_EXIT_CLIENT_ID)

        and not row.get("unpriced_external_partials")

    )


def _carry_mexc_terminal_partial_into_full_close(bot, sym, row, symbol_full, pos_type, reason):
    from bot_utils.close_fragments import add_close_fragment_update, pending_close_values
    from bot_utils.futures_order import fetch_open_position
    from bot_utils.trade_state import update_many_if_current
    from trading.original_position_identity import MEXC_OBSERVATION_FIELD, normalize_mexc_entry_position_observation
    from trading.position_activity import MEXC_TERMINAL_PARTIAL_FILL, validate_mexc_terminal_partial_fill
    from trading.position_funding import _integer

    try:
        if (getattr(bot.ex, 'id', None) != 'mexc' or bot.BOT_NAME != 'FUTURES' or row.get('accounting_pending')
                or row.get('accounting_pending_partials') or row.get(_FULL_EXIT_CLIENT_ID)
                or row.get('partial_exit_mode') != 'LIVE' or row.get('partial_exit_position_side') != pos_type
                or pending_close_values(row)[0] != 0):
            return False
        fill = validate_mexc_terminal_partial_fill(row)
        opening = normalize_mexc_entry_position_observation(row.get(MEXC_OBSERVATION_FIELD), row=row, symbol=symbol_full)
        expected_remaining = row['amount'] - fill['contracts']
        if expected_remaining <= 0:
            return False
        position, unavailable = fetch_open_position(bot.ex, symbol_full, expected_position_side=pos_type,
                                                   _api_critical=True, _deadline_monotonic=time.monotonic() + 5.)
        if unavailable or not isinstance(position, dict):
            return False
        raw = position.get('info')
        if (type(raw) is not dict or str(_integer(raw.get('positionId'), positive=True)) != opening['position_id']
                or raw.get('symbol') != opening['native_symbol']
                or _integer(raw.get('positionType'), positive=True) != (1 if pos_type == 'LONG' else 2)
                or raw.get('positionDrop') is True
                or not math.isclose(float(raw.get('holdVol')), expected_remaining, rel_tol=1e-9)
                or not math.isclose(float(position.get('contracts')), expected_remaining, rel_tol=1e-9)):
            return False
        fields = add_close_fragment_update(row, amount=fill['contracts'], price=fill['price'], fee=fill['fee'],
                                           order_id=fill['order_id'])
        fields.update({_PARTIAL_EXIT_CLIENT_ID: None, _PARTIAL_EXIT_AMOUNT: None, _PARTIAL_EXIT_SIDE: None,
                       _PARTIAL_EXIT_MODE: None, _PARTIAL_EXIT_OBSERVED_FILLED: None, _PARTIAL_EXIT_CREATED_AT: None,
                       MEXC_TERMINAL_PARTIAL_FILL: None, 'funding_partial_close_time': None,
                       'pending_close_reason': reason})
        persisted = update_many_if_current(bot.state, sym, fields, row, expected_fields={
            'buy_time': row['buy_time'], _PARTIAL_EXIT_CLIENT_ID: fill['client_order_id'],
            MEXC_TERMINAL_PARTIAL_FILL: fill})
        if persisted:
            row.update(fields)
        return persisted is True
    except (KeyError, TypeError, ValueError, OverflowError):
        return False





def _futures_monitor_close_recovery_due(bot, row):

    if bot.simulation or bot.BOT_NAME != "FUTURES" or row.get("accounting_pending_partials"):

        return False

    if _has_unresolved_futures_full_exit(bot, row):

        return True

    from bot_utils.close_fragments import pending_close_values



    try:

        fragment = pending_close_values(row)

    except ValueError:

        return False

    amount = FuturesExitsMixin._safe_positive_float(row.get("amount"), 0.0)

    return _has_complete_futures_close_fragment(bot, row, amount, fragment)





def _futures_verified_flat_at(bot):

    if getattr(bot, "BOT_NAME", None) in {"FUTURES", "CROSS"}:

        from core.clock import now_utc



        return now_utc().isoformat(sep=" ", timespec="milliseconds")

    return _utc_now_str()





class _FullExitObservationConflict(ValueError):
    """An incoming order snapshot contradicts the durable close observation."""


def _verify_full_exit_coverage(bot, sym, row, order, *, symbol_full,

                               close_amount, close_price, price_known,

                               order_terminal, contract_size, position_side,

                               reason, log_event):

    """Return complete priced evidence, or durably retain the recovery state."""

    getter = getattr(bot.state, "get", None)

    current = getter(sym) if callable(getter) else row

    if (

        _has_futures_partial_exit_intent(row)

        or _has_futures_partial_exit_intent(current)

    ):

        log_event(f"{sym}: pending partial exit blocks full accounting", "WARN")

        return None

    from bot_utils import extract_or_estimate_futures_fee, verify_position_closed

    from bot_utils.close_fragments import pending_close_values

    from bot_utils.futures_order import (

        _extract_order_fee_futures_known, _order_with_fee_context,

    )



    fields = {}

    bot_name = getattr(bot, "BOT_NAME", None)
    exact_terminal = bot_name == "FUTURES"

    observed_oid = order_id_text_or_none(order.get("id") or order.get("orderId"))

    try:

        raw_filled = order.get("filled", 0.0)

        if isinstance(raw_filled, bool):

            raise ValueError("boolean full-exit fill")

        filled = float(raw_filled or 0.0)

        if not math.isfinite(filled) or filled < 0:

            raise ValueError("invalid full-exit fill")

        if bot_name in {"FUTURES", "CROSS"}:

            from bot_utils.futures_order import _explicit_order_ids



            prior, prior_price, _, prior_oid = pending_close_values(row)

            base = float(row.get(_FULL_EXIT_BASE_FILLED) or 0.0)

            order_ids = _explicit_order_ids(order)

            if len(order_ids) > 1:

                raise _FullExitObservationConflict("conflicting venue order identities")

            observed_oid = next(iter(order_ids), None)

            tolerance = max(1e-12, close_amount * 1e-9)

            if filled > close_amount + tolerance:

                raise _FullExitObservationConflict("full-exit fill exceeds requested amount")

            if filled > 0 and observed_oid is None:

                price_known = False

            if prior > base + tolerance and (

                observed_oid is None or observed_oid != prior_oid

                or filled + base < prior - tolerance

            ):

                raise _FullExitObservationConflict("full-exit observation conflicts with durable fill")

            if (price_known and prior > base + tolerance

                    and abs(filled + base - prior) <= tolerance):

                base_notional, _ = _full_exit_priced_baseline(row, base)

                if not math.isclose(base_notional + filled * close_price, prior * prior_price,

                                    rel_tol=1e-9, abs_tol=1e-12):

                    raise _FullExitObservationConflict("full-exit observation conflicts with durable notional")

        if price_known and filled > 0:

            from bot_utils.futures_exits import _extract_fill_from_order, _mexc_close_catalog_size

            proved_price = _extract_fill_from_order(

                order, contract_size=contract_size, mexc_catalog_size=_mexc_close_catalog_size(bot.ex, symbol_full))

            price_known = (

                proved_price is not None

                and math.isclose(proved_price, close_price, rel_tol=1e-8,

                                 abs_tol=1e-12)

            )

        if price_known and filled > 0:

            fee_payload = _order_with_fee_context(

                order, ex=bot.ex, symbol_full=symbol_full,

                contract_size=contract_size,

            )

            fee, fee_known = _extract_order_fee_futures_known(fee_payload)

            if not fee_known:

                fee = extract_or_estimate_futures_fee(

                    bot.ex, order, symbol_full, close_price,

                    amount=filled, contract_size=contract_size,
                    confirmed_filled=filled,

                )

            fields = _full_exit_cumulative_fragment(

                row, filled=filled, price=close_price, fee=fee,

                order_id=observed_oid,

                requested_amount=close_amount,

            )

            fields["pending_close_reason"] = reason

        pending_view = dict(row)

        pending_view.update(fields)

        evidence = pending_close_values(pending_view)

    except Exception as exc:
        if bot_name == "CROSS" and isinstance(exc, _FullExitObservationConflict):
            log_event(f"{sym}: full close observation rejected ({exc}); intent retained for retry", "WARN")
        else:
            FuturesExitsMixin._block_close_fragment_recovery(bot, sym, log_event, type(exc).__name__)

        bot._log_error(f"build causal full-close evidence {sym}", exc)

        return None

    try:

        closed, remaining = verify_position_closed(

            bot.ex, symbol_full, expected_position_side=position_side,

        )

    except Exception as exc:

        closed = False

        remaining = None

        bot._log_error(f"verify full-close evidence {sym}", exc)

    amount = FuturesExitsMixin._safe_positive_float(row.get("amount"), 0.0)

    tolerance = max(1e-12, amount * 1e-9)

    complete = (

        abs(evidence[0] - amount) <= tolerance

        and evidence[1] > 0 and not row.get("unpriced_external_partials")

    )

    if (bot_name == "CROSS" and row.get("verified_flat_pending_accounting") is True
            and not (closed and complete and order_terminal and price_known)):
        # Recovery of an existing flat marker must retain its own CID until the
        # terminal fill actually accounts for the entire opening.
        return None

    # Venue flatness cannot settle a CROSS order that is still reported open.
    # Keep its CID eligible for monitor recovery before handing off to the
    # unscoped offline-accounting path.
    awaiting_cross_close_terminal = (
        not order_terminal and getattr(bot, "BOT_NAME", None) == "CROSS"
        and getattr(bot, "simulation", None) is False
        and bool(row.get(_FULL_EXIT_CLIENT_ID))
    )
    flat_without_coverage = closed and not complete and not awaiting_cross_close_terminal

    retain_history_context = flat_without_coverage and exact_terminal

    if order_terminal and observed_oid == evidence[3] and fields:
        if exact_terminal and closed and complete and price_known and observed_oid is not None:
            # Keep the confirmed fill usable at startup even if the process
            # stops before the funding lookup or the final accounting WAL.
            verified_at = row.get("verified_flat_at") or _futures_verified_flat_at(bot)
            fields.update({
                "verified_flat_pending_accounting": True,
                "verified_flat_reason": reason,
                "verified_flat_at": verified_at,
            })
            if row.get("funding_close_time") is None:
                from bot_utils.futures_funding import select_funding_close_time
                from core.futures_bot_reconcile import _utc_datetime_or_none

                flat_time = _utc_datetime_or_none(verified_at)
                if flat_time is not None:
                    cutoff = select_funding_close_time(row, flat_time.strftime("%Y-%m-%d %H:%M:%S"))
                    if cutoff is not None:
                        fields["funding_close_time"] = cutoff
        from trading.position_cash_runtime import MEXC_CLOSE_CID_FIELD, is_mexc_whole_position_cash
        from trading.position_activity import MEXC_TERMINAL_REDUCTIONS, record_mexc_terminal_reduction

        close_cid = order_id_text_or_none(row.get(_FULL_EXIT_CLIENT_ID))
        if close_cid and is_mexc_whole_position_cash(bot.ex, row, bot_name=bot.BOT_NAME):
            try:
                fields[MEXC_TERMINAL_REDUCTIONS] = record_mexc_terminal_reduction(row,
                    order_id=observed_oid, client_order_id=close_cid, filled_contracts=filled,
                    cumulative_contracts=float(row['original_amount']) - amount + evidence[0])
            except (ValueError, TypeError, OverflowError):
                log_event(f"{sym}: incomplete MEXC terminal order inventory; position cash proof deferred", "WARN")
            if complete:
                fields[MEXC_CLOSE_CID_FIELD] = close_cid
            if closed and complete and "verified_flat_pending_accounting" not in fields:
                fields.update({
                    "verified_flat_pending_accounting": True,
                    "verified_flat_reason": reason,
                    "verified_flat_at": row.get("verified_flat_at") or (
                        _utc_now_str() if bot.BOT_NAME == "CROSS" else _futures_verified_flat_at(bot)),
                })
            if (bot.BOT_NAME == "CROSS" and not row.get("entry_contract_size")
                    and FuturesExitsMixin._safe_positive_float(row.get("contract_size"), 0.0) == contract_size):
                fields["entry_contract_size"] = contract_size

    # A terminal reply without a venue ID cannot settle this CROSS close.
    # Keep its original CID on the flat marker for exact lookup after restart.
    retain_cross_client_id = (
        flat_without_coverage and bot_name == "CROSS" and getattr(bot, "simulation", None) is False
        and observed_oid is None and order_id_text_or_none(row.get(_FULL_EXIT_CLIENT_ID)) is not None
    )
    if not (retain_history_context or retain_cross_client_id) and (
        (order_terminal and fields) or flat_without_coverage
    ):

        fields.update(_futures_full_exit_clear_fields(row))

    if flat_without_coverage:

        fields.update({

            "verified_flat_pending_accounting": True,

            "verified_flat_reason": reason,

            "verified_flat_at": (

                row.get("verified_flat_at") or row.get("verified_flat_time")

                or _futures_verified_flat_at(bot)

            ),

        })

        if retain_cross_client_id:
            fields[_FULL_EXIT_CLIENT_ID] = row[_FULL_EXIT_CLIENT_ID]
            from core.cross_bot import CrossBot
            from trading.cross_close_evidence import FLAT_CLOSE_INTENT, validate_flat_close_intent

            entry_size = row.get("entry_contract_size") or row.get("contract_size")
            if entry_size == contract_size:
                try:
                    intent = dict(scope=CrossBot._cross_risk_scope(bot), symbol=sym,
                                  entry_id=row.get("entry_id"), buy_time=row.get("buy_time"),
                                  position_side=position_side, close_cid=row[_FULL_EXIT_CLIENT_ID],
                                  contracts=amount, contract_size=contract_size)
                    basis = {**row, **fields, "entry_contract_size": entry_size}
                    fields[FLAT_CLOSE_INTENT] = validate_flat_close_intent(intent, basis, symbol=sym)
                    fields["entry_contract_size"] = entry_size
                except (TypeError, ValueError, OverflowError):
                    pass  # State recovery keeps its CID even without a claim-only basis.

        if retain_history_context and order_terminal:

            fields["verified_flat_full_exit_v1"] = {

                "entry_id": row.get("entry_id"),

                "client_order_id": row.get(_FULL_EXIT_CLIENT_ID),

                "order_id": observed_oid,

            }

    if bot_name == "CROSS" and not bot.simulation and order_terminal and fields:
        from trading.cross_close_evidence import DISASTER_CLOSE_CHAIN, FIELD, observed_disaster_close_chain, observed_terminal_close

        if price_known and filled > 0 and fee_known and reason == "disaster-stop":
            chain = observed_disaster_close_chain(bot, sym, symbol_full, position_side, row, order, evidence,
                filled=filled, price=close_price, fee=fee, complete=closed and complete)
            if chain is not None:
                fields[DISASTER_CLOSE_CHAIN] = chain
                if (chain["complete"] and row.get("entry_contract_size") is None
                        and contract_size > 0
                        and FuturesExitsMixin._safe_positive_float(row.get("contract_size"), 0.0) == contract_size):
                    fields["entry_contract_size"] = contract_size
        if closed and complete:
            close_evidence = observed_terminal_close(bot, sym, symbol_full, position_side, row, order, evidence)
            if close_evidence is not None:
                fields[FIELD] = close_evidence
            if FIELD in fields or DISASTER_CLOSE_CHAIN in fields:
                # Persist verified flatness with the same CAS that clears the CID.
                fields.update({"verified_flat_pending_accounting": True,
                               "verified_flat_reason": reason, "verified_flat_at": _utc_now_str()})
    if bot_name == "CROSS" and row.get("verified_flat_pending_accounting") is True:
        from trading.cross_close_evidence import DISASTER_CLOSE_CHAIN, FIELD

        if FIELD not in fields and not fields.get(DISASTER_CLOSE_CHAIN, {}).get("complete"):
            return None
    if (closed and complete and order_terminal and getattr(bot, "BOT_NAME", None) == "FUTREND"

            and getattr(bot, "simulation", None) is False):

        try:

            from trading.futrend_original_order_coverage import FIELD, append_order

            if FIELD in row:

                fields[FIELD] = append_order(bot, symbol_full, row, order,

                    quantity=amount, client_id=row.get("full_exit_client_order_id"),

                    consumer_id=f"offline-final:{row.get('entry_id')}:{amount:.12g}")

        except (ValueError, TypeError, AttributeError, OverflowError):

            pass  # The exact physical close remains; accounting stays unqualified.

    if fields:

        if bot_name == "CROSS":
            from trading.cross_close_evidence import DISASTER_CLOSE_FILL, DISASTER_CLOSE_INTENT, disaster_close_hours

            close_cid = row.get(_FULL_EXIT_CLIENT_ID)
            if close_cid and price_known and filled > 0 and disaster_close_hours(row, DISASTER_CLOSE_INTENT, close_cid) is not None:
                fields[DISASTER_CLOSE_FILL] = row[DISASTER_CLOSE_INTENT]

        if not FuturesExitsMixin._persist_close_fragment(

            bot, sym, fields, log_event, expected_row=row,

        ):

            return None

        row.update(fields)

    if (not closed or not complete or awaiting_cross_close_terminal
            or (exact_terminal and not order_terminal)):

        log_event(

            f"{sym}: full close accounting deferred; priced evidence "

            f"{evidence[0]:.12g}/{amount:.12g}, remaining={remaining!r}",

            "ERROR" if closed else "WARN",

        )

        return None

    if row.get("entry_price_unverified") is True:

        _defer_verified_flat_close(bot, sym, row, reason, log_event)

        return None

    return evidence





def _persist_full_exit_intent_generation(state, sym, row, fields):

    from trading import futures_partial_exit_policy as _policy
    return _policy._persist_full_exit_intent_generation(state, sym, row, fields, services=_RuntimeFuturesPartialServices())




def _ensure_futures_full_exit_intent(

    state,

    sym: str,

    row: dict,

    *,

    requested_amount: float,

    position_side: str,

    bot_name: str,

    cross_disaster_blacklist_hours: int | None = None,
    original_reason: str | None = None,

) -> tuple[str, float, bool]:

    """Return one durable full-close intent and whether this call created it."""

    existing = order_id_text_or_none(row.get(_FULL_EXIT_CLIENT_ID))

    raw_amount = row.get(_FULL_EXIT_AMOUNT)

    raw_side = row.get(_FULL_EXIT_SIDE)

    raw_mode = row.get(_FULL_EXIT_MODE)

    raw_base_filled = row.get(_FULL_EXIT_BASE_FILLED)

    raw_created_at = row.get(_FULL_EXIT_CREATED_AT)

    if existing:

        if not existing.isascii() or len(existing) > 32:

            raise RuntimeError(f"invalid pending full-exit client id for {sym}")

        if isinstance(raw_amount, bool):

            raise RuntimeError(f"invalid pending full-exit amount for {sym}")

        try:

            stored_amount = float(raw_amount)

        except (TypeError, ValueError, OverflowError) as exc:

            raise RuntimeError(

                f"invalid pending full-exit amount for {sym}"

            ) from exc

        if not math.isfinite(stored_amount) or stored_amount <= 0:

            raise RuntimeError(f"invalid pending full-exit amount for {sym}")

        stored_side = raw_side.strip().upper() if isinstance(raw_side, str) else ""

        if stored_side not in {"LONG", "SHORT"} or stored_side != position_side:

            raise RuntimeError(f"invalid pending full-exit side for {sym}")

        if raw_mode != "LIVE":

            raise RuntimeError(f"invalid pending full-exit mode for {sym}")

        if (

            raw_created_at not in (None, "")

            and _futures_order_lookup_since_ms(raw_created_at) is None

        ):

            raise RuntimeError(

                f"invalid pending full-exit creation time for {sym}"

            )

        if isinstance(raw_base_filled, bool):

            raise RuntimeError(

                f"invalid pending full-exit fill baseline for {sym}"

            )

        try:

            base_filled = float(raw_base_filled)

        except (TypeError, ValueError, OverflowError) as exc:

            raise RuntimeError(

                f"invalid pending full-exit fill baseline for {sym}"

            ) from exc

        if not math.isfinite(base_filled) or base_filled < 0:

            raise RuntimeError(

                f"invalid pending full-exit fill baseline for {sym}"

            )

        try:

            from bot_utils.close_fragments import pending_close_values



            current_filled, _price, _fee, _order_id = pending_close_values(row)

        except Exception as exc:

            raise RuntimeError(

                f"invalid pending full-exit fill evidence for {sym}"

            ) from exc

        tolerance = max(1e-12, max(stored_amount, base_filled) * 1e-9)

        if current_filled + tolerance < base_filled:

            raise RuntimeError(

                f"pending full-exit fill baseline exceeds evidence for {sym}"

            )

        base_notional, base_fee = _full_exit_priced_baseline(row, base_filled)

        durable_fields = {

            _FULL_EXIT_CLIENT_ID: existing,

            _FULL_EXIT_AMOUNT: stored_amount,

            _FULL_EXIT_SIDE: stored_side,

            _FULL_EXIT_MODE: "LIVE",

            _FULL_EXIT_BASE_FILLED: base_filled,

            _FULL_EXIT_BASE_NOTIONAL: base_notional,

            _FULL_EXIT_BASE_FEE: base_fee,

        }

        if raw_created_at not in (None, ""):

            durable_fields[_FULL_EXIT_CREATED_AT] = raw_created_at

        try:

            persisted = _persist_full_exit_intent_generation(

                state, sym, row, durable_fields,

            )

        except Exception as exc:

            raise RuntimeError(

                f"cannot confirm durable full-exit intent for {sym}"

            ) from exc

        if persisted is not None and persisted is not True:

            raise RuntimeError(

                f"cannot confirm durable full-exit intent for {sym}"

            )

        row.update(durable_fields)

        return existing, stored_amount, False



    if any(

        value not in (None, "")

        for value in (

            row.get(_FULL_EXIT_CLIENT_ID),

            raw_amount,

            raw_side,

            raw_mode,

            raw_base_filled,

            raw_created_at,

            row.get(_FULL_EXIT_BASE_NOTIONAL),

            row.get(_FULL_EXIT_BASE_FEE),

        )

    ):

        raise RuntimeError(f"incomplete pending full-exit intent for {sym}")

    if (

        isinstance(requested_amount, bool)

        or not math.isfinite(requested_amount)

        or requested_amount <= 0

        or position_side not in {"LONG", "SHORT"}

    ):

        raise RuntimeError(f"invalid new full-exit intent for {sym}")



    from uuid import uuid4

    from trading.execution_quality import make_client_order_id



    entry_id = order_id_text_or_none(row.get("entry_id")) or "legacy"

    try:

        from bot_utils.close_fragments import pending_close_values



        base_filled, _price, _fee, _order_id = pending_close_values(row)

        base_notional = base_filled * _price

        if not math.isfinite(base_notional):

            raise ValueError("invalid full-exit baseline notional")

    except Exception as exc:

        raise RuntimeError(

            f"invalid new full-exit fill baseline for {sym}"

        ) from exc

    client_order_id = make_client_order_id(

        f"{entry_id}:{invoke_native_close_leaf('source.uuid4', uuid4, ()).hex}",

        f"{bot_name}:{sym}:full",

        prefix="fx",

    )

    updates = {

        _FULL_EXIT_CLIENT_ID: client_order_id,

        _FULL_EXIT_AMOUNT: requested_amount,

        _FULL_EXIT_SIDE: position_side,

        _FULL_EXIT_MODE: "LIVE",

        _FULL_EXIT_BASE_FILLED: base_filled,

        _FULL_EXIT_BASE_NOTIONAL: base_notional,

        _FULL_EXIT_BASE_FEE: _fee,

        _FULL_EXIT_CREATED_AT: invoke_native_close_leaf('service.utc_time_str', _utc_now_str, ()),

    }
    if cross_disaster_blacklist_hours is not None:
        from trading.cross_close_evidence import DISASTER_CLOSE_INTENT, validate_disaster_close_policy

        if bot_name != "CROSS":
            raise ValueError("disaster-close policy requires CROSS")
        updates[DISASTER_CLOSE_INTENT] = validate_disaster_close_policy({
            "client_order_id": client_order_id, "blacklist_hours": cross_disaster_blacklist_hours,
        })
    if bot_name == "FUTURES" and original_reason is not None:
        from trading.futures_partial_exit_policy import FULL_EXIT_REASON, full_exit_reason

        marker = {"client_order_id": client_order_id, "reason": original_reason}
        if full_exit_reason({**updates, FULL_EXIT_REASON: marker}) is not None:
            updates[FULL_EXIT_REASON] = marker

    persisted = _persist_full_exit_intent_generation(state, sym, row, updates)

    if persisted is not None and persisted is not True:

        raise RuntimeError(

            f"cannot persist full-exit intent before live order for {sym}"

        )

    row.update(updates)

    return client_order_id, requested_amount, True





def _futures_full_exit_clear_fields(row=None) -> dict:

    fields = {

        _FULL_EXIT_CLIENT_ID: None,

        _FULL_EXIT_AMOUNT: None,

        _FULL_EXIT_SIDE: None,

        _FULL_EXIT_MODE: None,

        _FULL_EXIT_BASE_FILLED: None,

        _FULL_EXIT_BASE_NOTIONAL: None,

        _FULL_EXIT_BASE_FEE: None,

        _FULL_EXIT_CREATED_AT: None,

    }
    if row is not None and row.get("cross_disaster_close_intent_v1") is not None:
        fields["cross_disaster_close_intent_v1"] = None
    if row is not None and row.get("cross_flat_close_intent_v1") is not None:
        fields["cross_flat_close_intent_v1"] = None
    from trading.futures_partial_exit_policy import FULL_EXIT_REASON
    if row is not None and row.get(FULL_EXIT_REASON) is not None:
        fields[FULL_EXIT_REASON] = None
    return fields





def _clear_futures_full_exit_intent(state, sym: str, row: dict) -> bool:

    updates = _futures_full_exit_clear_fields(row)

    previous = {

        _FULL_EXIT_CLIENT_ID: row.get(_FULL_EXIT_CLIENT_ID),

        _FULL_EXIT_AMOUNT: row.get(_FULL_EXIT_AMOUNT),

        _FULL_EXIT_SIDE: row.get(_FULL_EXIT_SIDE),

        _FULL_EXIT_MODE: row.get(_FULL_EXIT_MODE),

        _FULL_EXIT_BASE_FILLED: row.get(_FULL_EXIT_BASE_FILLED),

        _FULL_EXIT_BASE_NOTIONAL: row.get(_FULL_EXIT_BASE_NOTIONAL),

        _FULL_EXIT_BASE_FEE: row.get(_FULL_EXIT_BASE_FEE),

        _FULL_EXIT_CREATED_AT: row.get(_FULL_EXIT_CREATED_AT),

    }
    from trading.cross_close_evidence import DISASTER_CLOSE_INTENT, FLAT_CLOSE_INTENT
    from trading.futures_partial_exit_policy import FULL_EXIT_REASON

    for field in (DISASTER_CLOSE_INTENT, FLAT_CLOSE_INTENT, FULL_EXIT_REASON):
        if field in updates:
            previous[field] = row[field]

    try:

        persisted = _persist_full_exit_intent_generation(state, sym, row, updates)

    except Exception:

        persisted = False

    if persisted is not None and persisted is not True:

        try:

            _persist_full_exit_intent_generation(

                state, sym, {**row, **updates}, previous,

            )

        except Exception:

            pass

        row.update(previous)

        return False

    row.update(updates)

    return True





def _recover_or_submit_futures_full_exit(

    bot,

    sym: str,

    row: dict,

    *,

    symbol_full: str,

    requested_amount: float,

    position_side: str,

    close_side: str,

    margin_mode: str,

    leverage: int,

    action_label: str,

    log_event,

    log_struct=None,

    submit_order=None,

    new_submission_admitted=None,

    shutdown_close=False,

    cross_disaster_blacklist_hours: int | None = None,
    original_reason: str | None = None,

):

    """Recover a durable full-close intent or submit it exactly once."""

    from bot_utils.trade_state import same_position_generation

    def matches_opening(candidate):
        return (
            isinstance(candidate, dict)
            and candidate.get("buy_time") == row.get("buy_time")
            and (same_position_generation(candidate, row) or candidate == row)
        )

    getter = getattr(bot.state, "get", None)

    current = getter(sym) if callable(getter) else row
    if not matches_opening(current):
        return None, requested_amount, False

    if (

        _has_futures_partial_exit_intent(row)

        or _has_futures_partial_exit_intent(current)

    ):

        log_event(

            f"{action_label}: pending partial exit must recover first",

            "WARN",

        )

        return None, requested_amount, False

    if (isinstance(current, dict) and current.get("accounting_pending_partials")

            and not current.get(_FULL_EXIT_CLIENT_ID)):

        # This exceptional protection path separates an executed partial's

        # durable ledger from the physical rest. Re-prove that rest privately

        # before creating a new full-close intent; ordinary exits/replays keep

        # their existing reduce-only contract.

        from bot_utils.trade_state import (

            partial_accounting_allows_protection,

        )

        from bot_utils.futures_order import fetch_open_position, _position_contracts_abs

        if not partial_accounting_allows_protection(

                bot.state, sym, current, bot_name=bot.BOT_NAME,

                mode_is_sim=False, is_futures=True):

            log_event(f"{action_label}: physical safety blocked: partial WAL unverified", "ERROR")

            return None, requested_amount, False

        position, unavailable = fetch_open_position(

            bot.ex, symbol_full, expected_position_side=position_side,

            _api_endpoint_prefix="partial_safety_positions:", _api_critical=True,

        )

        venue_amount = _position_contracts_abs(position)

        tolerance = max(1e-12, requested_amount * 1e-9)

        refreshed = getter(sym) if callable(getter) else None

        physical_local_amount = (FuturesExitsMixin._safe_positive_float(refreshed.get("amount"), 0.0)

                                 if isinstance(refreshed, dict) else 0.0)

        try:

            from bot_utils.close_fragments import pending_close_values

            prior_filled, _prior_price, _prior_fee, prior_oid = pending_close_values(refreshed)

            if prior_filled > 0:

                _full_exit_priced_baseline(refreshed, prior_filled)

                if not prior_oid:

                    raise ValueError("prior full close has no causal order id")

                physical_local_amount -= prior_filled

        except (TypeError, ValueError, OverflowError):

            physical_local_amount = 0.0

        if (unavailable or venue_amount is None or venue_amount <= 0

                or abs(venue_amount - requested_amount) > tolerance

                or not same_position_generation(refreshed, current)

                or not isinstance(refreshed, dict)
                or refreshed.get("buy_time") != row.get("buy_time")

                or physical_local_amount <= 0

                or abs(physical_local_amount - requested_amount) > tolerance

                or not partial_accounting_allows_protection(

                    bot.state, sym, refreshed, bot_name=bot.BOT_NAME,

                    mode_is_sim=False, is_futures=True)):

            log_event(f"{action_label}: physical safety blocked: fresh position/ownership unverified", "ERROR")

            return None, requested_amount, False

    disaster_options = {} if cross_disaster_blacklist_hours is None else {
        "cross_disaster_blacklist_hours": cross_disaster_blacklist_hours,
    }
    client_order_id, close_amount, created_intent = (

        _ensure_futures_full_exit_intent(

            bot.state,

            sym,

            row,

            requested_amount=requested_amount,

            position_side=position_side,

            bot_name=bot.BOT_NAME,
            original_reason=original_reason,

            **disaster_options,

        )

    )

    intent_base_filled = FuturesExitsMixin._safe_nonnegative_amount(

        row.get(_FULL_EXIT_BASE_FILLED)

    )

    intent_base_notional, intent_base_fee = _full_exit_priced_baseline(

        row, intent_base_filled,

    )

    from config.exchange_config import reduce_only_params

    from bot_utils.futures_order import (

        _exchange_id,

        _find_order_by_client_id,

        _order_confirmed_terminal_zero_fill,

        _order_landed,

        _TradeRecoveryOrder,

        _requested_position_side,

        classify_order_state,

        is_terminal_order_state,

    )



    order_params = reduce_only_params(

        position_side=("long" if position_side == "LONG" else "short"),

        margin_mode=margin_mode,

        leverage=leverage,

        client_order_id=client_order_id,

    )

    requested_position_side = _requested_position_side(order_params)

    order = None

    if not created_intent:

        lookup_status = {}

        order = _find_order_by_client_id(

            bot.ex,

            symbol_full,

            client_order_id,

            log_event=log_event,

            lookup_status=lookup_status,

            expected_amount=close_amount,

            expected_side=close_side,

            expected_position_side=requested_position_side,

            exchange_id=_exchange_id(bot.ex),

            expected_reduce_only=True,

            lookup_since_ms=_futures_full_exit_lookup_since_ms(row),

        )

        recovery_conflict = (

            isinstance(order, dict)

            and order.get("_bot_recovery_conflict") is True

        )

        if lookup_status.get("unavailable") or recovery_conflict:

            log_event(

                f"{action_label}: pending full-close recovery unavailable "

                "or conflicting - additional submit remains blocked",

                "ERROR" if recovery_conflict else "WARN",

            )

            return None, close_amount, False

        if order is None:

            lookup_since_ms = _futures_full_exit_lookup_since_ms(row)

            if (

                lookup_since_ms is not None

                and lookup_status.get("complete_negative") is True

                and not (

                    getattr(bot, "BOT_NAME", None) in {"FUTURES", "CROSS"}

                    and (

                        row.get("verified_flat_pending_accounting") is True

                        or FuturesExitsMixin._safe_nonnegative_amount(

                            row.get("pending_close_filled_amount")

                        ) > intent_base_filled

                    )

                )

            ):

                if not _clear_futures_full_exit_intent(bot.state, sym, row):

                    log_event(

                        f"{action_label}: complete-negative intent could not "

                        "be cleared durably",

                        "ERROR",

                    )

                return None, close_amount, False

            log_event(

                f"{action_label}: pending full-close order is not proven "

                "absent - additional submit remains blocked",

                "WARN",

            )

            return None, close_amount, False

        if _order_confirmed_terminal_zero_fill(order):

            if (getattr(bot, "BOT_NAME", None) == "CROSS"
                    and row.get("verified_flat_pending_accounting") is True):
                return None, close_amount, False

            try:

                from bot_utils.close_fragments import pending_close_values



                prior_filled, _price, _fee, _oid = pending_close_values(row)

            except Exception:

                log_event(

                    f"{action_label}: terminal zero-fill conflicts with "

                    "invalid pending close evidence",

                    "ERROR",

                )

                return None, close_amount, False

            tolerance = max(1e-12, close_amount * 1e-9)

            if abs(prior_filled - intent_base_filled) > tolerance:

                log_event(

                    f"{action_label}: terminal zero-fill conflicts with "

                    "fill evidence recorded after this intent was created",

                    "ERROR",

                )

                return None, close_amount, False

            if not _clear_futures_full_exit_intent(

                bot.state, sym, row

            ):

                log_event(

                    f"{action_label}: terminal zero-fill intent could not "

                    "be cleared durably",

                    "ERROR",

                )

            return None, close_amount, False

        if order is not None and not _order_landed(order):

            log_event(

                f"{action_label}: pending full-close order is not proven "

                "landed - additional submit remains blocked",

                "WARN",

            )

            return None, close_amount, False



    if order is None:

        from bot_utils import create_order_with_retry

        from bot_utils.trade_state import registry_order_guard



        with observe_native_close_context(registry_order_guard, (bot.state, sym, row), role='bot_utils.trade_state.registry_order_guard') as ownership_live:

            if not isinstance(ownership_live, dict):

                return None, close_amount, False




            if not matches_opening(ownership_live):

                return None, close_amount, False

            if ownership_live.get("claim_conflict"):

                log_event(

                    f"{action_label}: close blocked by registry claim conflict",

                    "ERROR",

                )

                return None, close_amount, False

            if _has_futures_partial_exit_intent(ownership_live):

                return None, close_amount, False

            live_client_order_id = order_id_text_or_none(

                ownership_live.get(_FULL_EXIT_CLIENT_ID)

            )

            live_amount = FuturesExitsMixin._safe_positive_float(

                ownership_live.get(_FULL_EXIT_AMOUNT), 0.0

            )

            live_base_filled = FuturesExitsMixin._safe_nonnegative_amount(

                ownership_live.get(_FULL_EXIT_BASE_FILLED)

            )

            try:

                live_base_notional, live_base_fee = _full_exit_priced_baseline(

                    ownership_live, live_base_filled,

                )

            except (TypeError, ValueError, OverflowError):

                return None, close_amount, False

            tolerance = max(1e-12, close_amount * 1e-9)

            if (

                live_client_order_id != client_order_id

                or abs(live_amount - close_amount) > tolerance

                or ownership_live.get(_FULL_EXIT_SIDE) != position_side

                or ownership_live.get(_FULL_EXIT_MODE) != "LIVE"

                or abs(live_base_filled - intent_base_filled) > tolerance

                or live_base_notional != intent_base_notional

                or live_base_fee != intent_base_fee

            ):

                log_event(

                    f"{action_label}: durable full-close intent changed "

                    "before submit",

                    "ERROR",

                )

                return None, close_amount, False

            if new_submission_admitted is not None and not new_submission_admitted():
                return None, close_amount, False

            submit = create_order_with_retry if submit_order is None else submit_order
            submit_options = {}
            if shutdown_close:
                submit_options["abort_on_shutdown"] = False
                submit_options["return_terminal_zero_fill"] = True
            if new_submission_admitted is not None:
                submit_options["admit_reduce_submission"] = new_submission_admitted

            from bot_utils.futures_order import FuturesOrderNotSubmitted

            try:
                order = submit(

                    bot.ex,

                    symbol_full,

                    close_side,

                    close_amount,

                    params=order_params,

                    shutdown_event=bot._shutdown_event,

                    max_attempts=1,

                    action_label=action_label,

                    log_event=log_event,

                    log_struct=log_struct,

                    **submit_options,

                )
            except FuturesOrderNotSubmitted:
                if not shutdown_close:
                    raise
                if not _clear_futures_full_exit_intent(bot.state, sym, row):
                    log_event(f"{action_label}: unsent shutdown intent could not be cleared", "ERROR")
                return None, close_amount, False
            if shutdown_close and _order_confirmed_terminal_zero_fill(order):
                if not _clear_futures_full_exit_intent(bot.state, sym, row):
                    log_event(f"{action_label}: zero-fill shutdown intent could not be cleared", "ERROR")
                return None, close_amount, False
            if new_submission_admitted is not None and order is None:
                return None, close_amount, False



    # A market-order ACK (notably MEXC) may contain only its exchange id.

    # Price-only recovery downstream must not discard the matching fill size:

    # carry one identity-checked snapshot into the causal coverage check.

    from bot_utils.futures_exits import _order_id_is_fetchable

    from bot_utils.futures_order import (

        _explicit_order_ids,

        _order_refresh_conflicts,

    )



    raw_filled = order.get("filled") if isinstance(order, dict) else None

    ack_without_fill = raw_filled is None

    if not isinstance(raw_filled, bool) and raw_filled is not None:

        try:

            ack_without_fill = float(raw_filled) == 0.0

        except (TypeError, ValueError, OverflowError):

            pass

    order_ids = _explicit_order_ids(order)

    fetch_order = getattr(bot.ex, "fetch_order", None)

    if (

        ack_without_fill and len(order_ids) == 1 and callable(fetch_order)

        and not _order_confirmed_terminal_zero_fill(order)

    ):

        order_id = next(iter(order_ids))

        reservation = None

        if _order_id_is_fetchable(bot.ex, symbol_full, order_id):

            try:

                reservation = try_consume_api_call(

                    "futures_full_exit_fill_fetch_order", critical=True,

                    return_reservation=True,

                )

                if reservation:

                    refreshed = invoke_native_close_leaf('exchange.fetch_order', fetch_order, (order_id, symbol_full, ))

                    if not isinstance(refreshed, dict) or not refreshed:

                        raise ValueError("empty full-close refresh")

                    if _order_refresh_conflicts(

                        order, refreshed, symbol_full, close_side,

                        position_side, _exchange_id(bot.ex),

                        expected_reduce_only=True,

                        allow_one_way_position_side=True,

                        expected_client_id=client_order_id,

                        expected_amount=close_amount,

                    ):

                        raise ValueError("conflicting full-close refresh")

                    fill = refreshed.get("filled")

                    if isinstance(fill, bool):

                        raise ValueError("boolean full-close fill")

                    fill = float(fill)

                    if not math.isfinite(fill) or not 0 < fill <= close_amount:

                        raise ValueError("invalid full-close fill")

                    order = refreshed

            except Exception:

                if isinstance(reservation, ApiCallReservation):

                    try:

                        record_api_error(

                            "futures_full_exit_fill_fetch_order", reservation,

                        )

                    except Exception:

                        pass

                # Keep the ACK and durable intent. No retry submit and no

                # guessed fill; existing recovery/coverage gates remain active.

                log_event(

                    f"{action_label}: full-close fill refresh unavailable "

                    "or invalid; accounting still requires verified fills",

                    "WARN",

                )



    terminal = is_terminal_order_state(classify_order_state(order))

    if getattr(bot, "BOT_NAME", None) in {"FUTURES", "CROSS"}:

        if isinstance(order, _TradeRecoveryOrder):

            # Sum the validated trade atoms exactly; the synthetic status and

            # its rounded float total cannot release an unfilled residual.

            from fractions import Fraction



            try:

                filled = sum(Fraction(str(trade["amount"])) for trade in order["trades"])

                terminal = filled == Fraction(str(close_amount))

            except (ArithmeticError, KeyError, TypeError, ValueError):

                terminal = False

        else:

            # An explicit venue status governs ordinary order responses.

            status = order.get("status") if isinstance(order, dict) else None

            terminal = terminal and isinstance(status, str) and status.strip().lower() in {

                "closed", "filled", "canceled", "cancelled", "expired", "rejected",

            }

    return order, close_amount, terminal





class FuturesExitsMixin:

    _MARK_FALLBACK_CACHE_TTL_SEC = 2.0



    def _record_futures_exit_shadow(

        self, sym: str, d: dict, *, move_pct: float,

        mfe_pct: float, mae_pct: float, now=None,

    ) -> None:

        """Persist first-hit counterfactual telemetry without changing exits."""

        try:

            from core.logger import log_struct

            from trading.futures_exit_shadow import evaluate_exit_shadow_rules



            triggers = evaluate_exit_shadow_rules(

                buy_time=d.get("buy_time"),

                move_pct=move_pct,

                mfe_pct=mfe_pct,

                mae_pct=mae_pct,

                now=now,

            )

            raw_seen = d.get("exit_shadow_triggered_rules", [])

            if isinstance(raw_seen, (list, tuple, set)):

                seen = {str(item) for item in raw_seen if str(item)}

            elif isinstance(raw_seen, str):

                seen = {item for item in raw_seen.split(",") if item}

            else:

                seen = set()

            new_triggers = [

                item for item in triggers if str(item.get("rule")) not in seen

            ]

            if not new_triggers:

                return



            margin = self._safe_positive_float(d.get("invested_usdt"), 0.0)

            leverage = self._safe_positive_float(d.get("leverage"), 1.0)

            for trigger in new_triggers:

                trigger_move = self._safe_finite_float(

                    trigger.get("trigger_move_pct"), move_pct)

                log_struct(

                    "futures_exit_shadow",

                    bot=self.BOT_NAME,

                    symbol=sym,

                    mode="SIM" if self.simulation else "LIVE",

                    entry_id=d.get("entry_id", ""),

                    direction=d.get("position_type", ""),

                    entry_quality_score=d.get("entry_quality_score"),

                    entry_quality_label=d.get("entry_quality_label"),

                    gross_pnl_usdt=(

                        margin * leverage * trigger_move / 100.0),

                    actual_initial_stop_pct=self.C(

                        "INITIAL_STOP_LOSS", -100.0),

                    actual_breakeven_trigger_pct=self.C(

                        "BREAKEVEN_TRIGGER", 0.0),

                    actual_activation_profit_pct=self.C(

                        "ACTIVATION_PROFIT", 0.0),

                    actual_trailing_distance_pct=self.C(

                        "TRAILING_DISTANCE", 0.0),

                    **trigger,

                )

                seen.add(str(trigger["rule"]))

            persisted = sorted(seen)

            from bot_utils.trade_state import update_many_if_current



            persist_result = update_many_if_current(

                self.state,

                sym,

                {"exit_shadow_triggered_rules": persisted},

                d,

            )

            d["exit_shadow_triggered_rules"] = persisted

            if persist_result is not None and persist_result is not True:

                raise RuntimeError("state update returned non-success")

        except Exception as exc:

            # Observability must never disturb exit supervision. Log once per

            # process so a programming error remains visible without spamming.

            if not getattr(self, "_exit_shadow_error_logged", False):

                self._exit_shadow_error_logged = True

                try:

                    self._log_error(f"futures exit shadow {sym}", exc)

                except Exception:

                    pass



    def _record_peak_trail_execution(

        self, sym: str, d: dict, *, reason: str,

        decision_price: float, fill_price: float,

        decision_move_pct: float, fill_move_pct: float,

        mfe_pct: float, latency_ms: float, profit_usdt: float,

        fees_usdt: float, funding_paid: float,

        accounting_saved: bool, exchange_order_id=None,

    ) -> None:

        """Persist verified peak-exit execution quality without affecting close."""

        if reason != "Pre-Activation Giveback Stop":

            return

        try:

            from core.logger import log_struct

            from trading.futures_peak_trail import build_execution_metrics



            metrics = build_execution_metrics(

                position_type=d.get("position_type"),

                decision_price=decision_price,

                fill_price=fill_price,

                decision_move_pct=decision_move_pct,

                fill_move_pct=fill_move_pct,

                mfe_pct=mfe_pct,

                latency_ms=latency_ms,

            )

            log_struct(

                "futures_peak_trail_execution",

                bot=self.BOT_NAME,

                symbol=sym,

                mode="SIM" if self.simulation else "LIVE",

                entry_id=d.get("entry_id", ""),

                direction=d.get("position_type", ""),

                reason=reason,

                accounting_saved=bool(accounting_saved),

                exchange_order_id=exchange_order_id,

                profit_usdt=round(float(profit_usdt), 6),

                fees_usdt=round(float(fees_usdt), 6),

                funding_paid=round(float(funding_paid), 6),

                configured_activation_mfe_pct=self.C(

                    "PRE_ACTIVATION_MIN_MFE_PCT", 1.5),

                configured_giveback_pct=self.C(

                    "PRE_ACTIVATION_GIVEBACK_PCT", 0.75),

                **metrics,

            )

        except Exception as exc:

            if not getattr(self, "_peak_trail_execution_error_logged", False):

                self._peak_trail_execution_error_logged = True

                try:

                    self._log_error(f"peak trail execution telemetry {sym}", exc)

                except Exception:

                    pass



    def _prepare_peak_trail_decision(

        self, sym: str, d: dict, *, reason: str,

        decision_price: float, decision_move_pct: float, mfe_pct: float,

    ) -> dict:

        """Keep the first peak-exit decision stable across close retries."""

        if reason != "Pre-Activation Giveback Stop":

            return d



        decision_at = FuturesExitsMixin._safe_positive_float(

            d.get("peak_trail_decision_at"), 0.0)

        stored_price = FuturesExitsMixin._safe_positive_price(

            d.get("peak_trail_decision_price"))

        stored_move = FuturesExitsMixin._safe_finite_float(

            d.get("peak_trail_decision_move_pct"), None)

        stored_mfe = FuturesExitsMixin._safe_finite_float(

            d.get("peak_trail_decision_mfe_pct"), None)

        if (decision_at > 0.0 and stored_price > 0.0

                and stored_move is not None and stored_mfe is not None):

            return d



        fields = {

            "peak_trail_decision_at": time.time(),

            "peak_trail_decision_price": decision_price,

            "peak_trail_decision_move_pct": decision_move_pct,

            "peak_trail_decision_mfe_pct": mfe_pct,

        }

        prepared = dict(d)

        prepared.update(fields)

        try:

            persisted = _persist_futures_peak_trail_decision(

                self.state, sym, d, fields

            )

            if not persisted:

                raise RuntimeError("state update returned False")

        except Exception as exc:

            if not getattr(self, "_peak_trail_decision_error_logged", False):

                self._peak_trail_decision_error_logged = True

                try:

                    self._log_error(

                        f"persist peak trail decision {sym}", exc)

                except Exception:

                    pass

        return prepared



    @staticmethod

    def _safe_positive_price(value) -> float:

        from trading import futures_partial_exit_policy as _policy
        return _policy.FuturesPartialExitHelpers._safe_positive_price(value)


    @staticmethod

    def _safe_nonnegative_amount(value) -> float:

        from trading import futures_partial_exit_policy as _policy
        return _policy.FuturesPartialExitHelpers._safe_nonnegative_amount(value)


    @staticmethod

    def _safe_finite_float(value, default: float = 0.0) -> float:

        from trading import futures_partial_exit_policy as _policy
        return _policy.FuturesPartialExitHelpers._safe_finite_float(value, default)


    @classmethod

    def _safe_positive_float(cls, value, default: float = 0.0) -> float:

        from trading import futures_partial_exit_policy as _policy
        return _policy.FuturesPartialExitHelpers._safe_positive_float.__func__(cls, value, default)


    @staticmethod

    def _safe_daily_loss_limit(value, default: float = -30.0) -> float:

        parsed = FuturesExitsMixin._safe_finite_float(value, default)

        return parsed if -1000.0 <= parsed < 0.0 else default



    @classmethod

    def _reconstructed_margin_usdt(

        cls, *, amount, contract_size, entry_price, leverage

    ) -> float | None:

        amount_value = cls._safe_positive_float(amount, 0.0)

        contract_value = cls._safe_positive_float(contract_size, 0.0)

        entry_value = cls._safe_positive_float(entry_price, 0.0)

        leverage_value = cls._safe_positive_float(leverage, 0.0)

        if not all(

            value > 0.0

            for value in (

                amount_value,

                contract_value,

                entry_value,

                leverage_value,

            )

        ):

            return None

        try:

            margin = amount_value * contract_value * entry_value / leverage_value

        except OverflowError:

            return None

        return margin if math.isfinite(margin) and margin > 0.0 else None



    @staticmethod

    def _precision_amount_or_none(value):

        from trading import futures_partial_exit_policy as _policy
        return _policy.FuturesPartialExitHelpers._precision_amount_or_none(value)


    @classmethod

    def _order_fill_price(cls, order: dict, *, contract_size=None) -> float:

        from trading import futures_partial_exit_policy as _policy
        return _policy.FuturesPartialExitHelpers._order_fill_price.__func__(cls, order, contract_size=contract_size, services=_RuntimeFuturesPartialServices())


    @classmethod

    def _ticker_price(cls, ticker: dict) -> float:

        if not isinstance(ticker, dict):

            return 0.0

        price = cls._safe_positive_price(ticker.get("last"))

        if price <= 0:

            price = cls._safe_positive_price(ticker.get("close"))

        return price



    def _retry_pending_partial_accounting(self, sym: str, d: dict, *, already_locked: bool = False) -> None:

        if d.get("entry_price_unverified") is True:

            return

        from bot_utils.trade_state import (

            normalize_pending_accounting_items,

            same_position_generation,

            update_many_if_current,

            validated_pending_partial_accounting_item,

        )

        from core.futures_bot_reconcile import (

            _defer_offline_accounting_retry,

            _offline_accounting_retry_due,

        )

        if not _recovery_call('service.normalize_pending_accounting_items', normalize_pending_accounting_items, (d.get("accounting_pending_partials"),), {}):

            return

        from core.database import save_trade_db

        from core.logger import log_event

        from core.symbol_locks import close_lock



        from contextlib import nullcontext

        lock = (nullcontext(True) if already_locked else _recovery_context(close_lock, (sym,), {'timeout': 2.0, 'bot_name': getattr(self, "BOT_NAME", "FUTURES")}, role='core.symbol_locks.close_lock'))

        with lock as got:

            if not got:

                return

            live = _recovery_call('state.get', _recovery_attr('resolve.host.state', self, 'state').get, (sym,), {})

            if (not isinstance(live, dict) or live.get("buy_time") != d.get("buy_time")
                    or (not _recovery_call('service.same_position_generation', same_position_generation, (live, d), {})
                        and live != d)):

                return

            if live.get("entry_price_unverified") is True:

                return

            pending = _recovery_call('service.normalize_pending_accounting_items', normalize_pending_accounting_items, (live.get("accounting_pending_partials"),), {})

            if not pending:

                return

            if not _recovery_call('service._offline_accounting_retry_due', _offline_accounting_retry_due, (live,), {}):

                return

            buy_time = live.get("buy_time")
            entry_id = live.get("entry_id")
            wal_guard = {"accounting_pending_partials": live["accounting_pending_partials"]}
            if buy_time:
                wal_guard["buy_time"] = buy_time
            try:

                from trading.original_futures_state_capture import invoke_original_futures_state_update

                durable = invoke_original_futures_state_update(self, 'recovery_wal', update_many_if_current,

                    _recovery_attr('resolve.host.state', self, 'state'), sym,

                    {"accounting_pending_partials": pending}, live,

                    recovery_role='service.update_many_if_current', expected_fields=wal_guard)

                current = _recovery_call('state.get', _recovery_attr('resolve.host.state', self, 'state').get, (sym,), {})

                durable = bool(

                    durable

                    and isinstance(current, dict)

                    and current.get("buy_time") == buy_time
                    and (

                        _recovery_call('service.same_position_generation', same_position_generation, (current, live,), {})

                        or current == {

                            **live,

                            "accounting_pending_partials": pending,

                        }

                    )

                    and current.get("accounting_pending_partials") == pending

                )

            except Exception as exc:

                _recovery_leaf('host._log_error', self._log_error, (f"futures partial accounting write-ahead {sym}", exc,), {})

                _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (self, sym, live,), {'expected_fields': wal_guard})

                return

            if durable is not None and durable is not True:

                retry_delay = _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (self, sym, live,), {'expected_fields': wal_guard})

                _recovery_leaf('service.log_event', log_event, (f"{sym}: futures partial accounting state is not durable "

                    f"- DB retry deferred for {retry_delay:.0f}s", "ERROR",), {})

                return

            remaining = []
            cross_sim = self.simulation is True and self.BOT_NAME == "CROSS"
            if cross_sim:
                from trading.cross_sim_funding_schedule import partial_schedule_from_wal, partial_schedule_wal_fields

            for item in pending:

                try:

                    retry_item = _recovery_call('service.validated_pending_partial_accounting_item', validated_pending_partial_accounting_item, (item,), {'symbol': sym, 'bot_name': self.BOT_NAME, 'mode_is_sim': self.simulation, 'is_futures': True})

                    if (buy_time and retry_item.get("buy_time") != buy_time
                            or entry_id and retry_item.get("entry_id") not in (None, entry_id)):
                        remaining.append(item)
                        continue
                    if str(retry_item.get('reason') or '').startswith('External partial close ('):
                        from trading.futures_reduce_fill_ledger import has_allocation
                        if (any(current.get(key) is not None and current.get(key) is not False
                                for key in ('claim_registry_pending', 'claim_conflict'))
                                or not has_allocation(self, sym, current, retry_item.get('exchange_order_id'))):
                            remaining.append(item)
                            continue

                    if cross_sim:
                        schedule = partial_schedule_from_wal(current, retry_item)
                        if schedule is not None:
                            retry_item["cross_sim_funding_schedule"] = schedule
                    saved = _recovery_call('service.save_trade_db', save_trade_db, (), {**retry_item}) is True

                except Exception as exc:

                    saved = False

                    _recovery_leaf('host._log_error', self._log_error, (f"futures partial accounting retry {sym}", exc,), {})

                if not saved:

                    remaining.append(item)

            clear_guard = {**wal_guard, "accounting_pending_partials": pending}
            try:

                from trading.original_futures_state_capture import invoke_original_futures_state_update

                clear_updates = {"accounting_pending_partials": remaining}
                if cross_sim:
                    clear_updates.update(partial_schedule_wal_fields(current, remaining))
                cleared = invoke_original_futures_state_update(self, 'recovery_clear', update_many_if_current,

                    _recovery_attr('resolve.host.state', self, 'state'), sym,

                    clear_updates, current,

                    recovery_role='service.update_many_if_current', expected_fields=clear_guard)

            except Exception as exc:

                cleared = False

                _recovery_leaf('host._log_error', self._log_error, (f"futures partial accounting clear {sym}", exc,), {})

            if cleared is not None and cleared is not True:

                retry_delay = _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (self, sym, current,), {'expected_fields': clear_guard})

                _recovery_leaf('service.log_event', log_event, (f"{sym}: futures partial accounting was booked but its "

                    f"durable pending marker could not be updated; idempotent "

                    f"retry retained for {retry_delay:.0f}s", "ERROR",), {})

                return

            remaining_guard = {**clear_guard, "accounting_pending_partials": remaining}
            if remaining:

                retry_delay = _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (self, sym, current,), {'expected_fields': remaining_guard})

                _recovery_leaf('service.log_event', log_event, (f"{sym}: {len(remaining)} futures partial accounting "

                    f"event(s) still pending; retry in {retry_delay:.0f}s", "WARN",), {})

            else:

                if (

                    "accounting_retry_attempts" in live

                    or "accounting_retry_next_at" in live

                ):

                    try:

                        _recovery_call('service.update_many_if_current', update_many_if_current, (_recovery_attr('resolve.host.state', self, 'state'), sym, {

                                "accounting_retry_attempts": 0,

                                "accounting_retry_next_at": 0.0,

                            }, current,), {'expected_fields': remaining_guard})

                    except Exception as exc:

                        _recovery_leaf('host._log_error', self._log_error, (f"futures partial accounting backoff reset {sym}", exc,), {})

                _recovery_leaf('service.log_event', log_event, (f"{sym}: pending futures partial accounting flushed", "INFO",), {})



    def _cleanup_accounted_close_state(self, sym: str, d: dict) -> bool:

        """Remove dashboard/local state after PnL was already booked.



        If cleanup fails, keep a marked local row so the next monitor/reconcile

        pass retries cleanup instead of sending another reduce-only close.

        """

        from core.logger import log_event

        from core.database import remove_futures_state

        from bot_utils.trade_state import (

            remove_with_restore_fields,

            update_many_if_current,

        )

        from core.futures_bot_reconcile import (

            _defer_offline_accounting_retry,

            _offline_accounting_retry_due,

        )



        if not _offline_accounting_retry_due(d):

            return False



        from trading.cooldown_utils import replay_exit_cooldown

        if not replay_exit_cooldown(self, sym, d):

            return False



        from bot_utils.shutdown_control import close_position_direction_guard

        buy_time = d.get("buy_time")
        fields = {"buy_time": buy_time} if self.BOT_NAME in {"CROSS", "FUTURES"} and buy_time else {}
        if d.get("position_type") in ("LONG", "SHORT"):
            fields["position_type"] = d["position_type"]
        opening_guard = {"expected_fields": fields} if fields else {}
        direction_guard = close_position_direction_guard(d)

        restore = {

            "accounting_already_booked": True,

            "accounting_booked_sell_time": d.get("accounting_booked_sell_time")

                                      or d.get("sell_time"),

            "accounting_booked_exchange_order_id": (

                d.get("accounting_booked_exchange_order_id")

                or d.get("exchange_order_id")

            ),

            "accounting_booked_reason": (

                d.get("accounting_booked_reason")

                or d.get("accounting_pending_reason")

                or d.get("reason")

                or "Close"

            ),

        }

        try:

            remove_futures_state(

                sym, self.BOT_NAME,

                mode_is_sim=getattr(self, "simulation", None),

                expected_opened_at=d.get("buy_time"),

                expected_entry_id=d.get("entry_id"),
                **direction_guard,

            )

        except Exception as exc:

            self._log_error(f"remove_futures_state accounted {sym}", exc)

            try:

                keep = dict(restore)

                keep["futures_state_cleanup_pending"] = True

                if getattr(self, "BOT_NAME", None) == "CROSS":
                    from trading.original_cross_state_capture import invoke_original_cross_offline_cleanup_update
                    invoke_original_cross_offline_cleanup_update(
                        self, update_many_if_current, self.state, sym, keep, d, **opening_guard,
                    )
                else:
                    update_many_if_current(self.state, sym, keep, d, **opening_guard)

            except Exception as state_exc:

                self._log_error(f"mark futures cleanup pending {sym}", state_exc)

            retry_delay = _defer_offline_accounting_retry(self, sym, d, **opening_guard)

            log_event(

                f"{sym}: close already booked, but futures_state cleanup "

                f"failed; state kept for retry in {retry_delay:.0f}s",

                "WARN",

            )

            return False



        try:

            if getattr(self, "BOT_NAME", None) == "CROSS":

                from trading.original_cross_state_capture import invoke_original_cross_offline_state_remove

                ok = invoke_original_cross_offline_state_remove(

                    self, remove_with_restore_fields, self.state, sym, restore, expected_row=d,
                    **opening_guard,

                )

            else:

                from trading.original_futures_state_capture import invoke_original_futures_state_remove

                ok = invoke_original_futures_state_remove(

                    self, remove_with_restore_fields, self.state, sym, restore, expected_row=d,
                    **opening_guard,

                )

        except Exception as exc:

            ok = False

            self._log_error(f"remove accounted futures state {sym}", exc)

        if not ok:

            retry_delay = _defer_offline_accounting_retry(self, sym, d, **opening_guard)

            log_event(

                f"{sym}: close already booked, but claim/state cleanup "

                f"failed; state kept for retry in {retry_delay:.0f}s",

                "WARN",

            )

            return False

        entry_id = d.get("entry_id")

        if isinstance(entry_id, str) and entry_id.strip():

            try:

                # Close a narrow race where an already-running old monitor

                # wrote once more after the pre-release delete. LIVE upserts

                # are claim-bound, so no old generation can reappear after

                # this pass. Legacy rows have no exact identity and must not

                # be deleted a second time by timestamp alone.

                remove_futures_state(

                    sym, self.BOT_NAME,

                    mode_is_sim=getattr(self, "simulation", None),

                    expected_opened_at=d.get("buy_time"),

                    expected_entry_id=entry_id,
                    **direction_guard,

                )

            except Exception as exc:

                self._log_error(f"finalize futures_state cleanup {sym}", exc)

        return True



    def _monitor_loop(self):

        """Thread body - runs forever until shutdown_event is set."""

        from core.logger import log_event



        monitor_interval = int(self.C("MONITOR_INTERVAL",

                                       self.DEFAULT_MONITOR_INTERVAL))

        log_event(

            f"Position-Monitor started (interval: {monitor_interval}s)",

            "INFO"

        )



        idle_ticks = 0

        last_idle_log = 0.0

        last_killswitch_monotonic = None

        try:

            from core.constants import KILLSWITCH_CHECK_INTERVAL_SEC as KILLSWITCH_INTERVAL

        except Exception:

            KILLSWITCH_INTERVAL = 60.0

        ks_interval = KILLSWITCH_INTERVAL    # adaptive: tightens near the limit

        consecutive_errors = 0

        MONITOR_ERR_THRESHOLD = 5



        while not self._shutdown_event.is_set():

            try:

                refreshed_interval = int(float(self.C(

                    "MONITOR_INTERVAL",

                    self.DEFAULT_MONITOR_INTERVAL,

                )))

                if 5 <= refreshed_interval <= 600:

                    monitor_interval = refreshed_interval

            except (TypeError, ValueError, OverflowError):

                pass

            try:

                trades = self.state.get_all()

                now = time.time()

                now_monotonic = time.monotonic()



  # Killswitch  ADAPTIVE cadence: normally 60s, but tighten to

                # ~8s once today's loss is past 70% of the limit, so a fast 20%

                # drop can't overshoot the cap between checks. This runs even

                # with an empty book so a just-realized loss still blocks the

                # next entry.

                if (

                    last_killswitch_monotonic is None

                    or now_monotonic - last_killswitch_monotonic >= ks_interval

                ):

                    ks_ok = self._check_killswitch(trades)

                    if ks_ok is not False:

                        last_killswitch_monotonic = now_monotonic

                        try:

                            _today = getattr(self, "_ks_last_total", 0.0)

                            _maxloss = FuturesExitsMixin._safe_daily_loss_limit(

                                self.C("MAX_DAILY_LOSS", -30.0)

                            )

                            ks_interval = (

                                8.0

                                if (_today is None or (_maxloss < 0 and _today <= _maxloss * 0.7))

                                else KILLSWITCH_INTERVAL

                            )

                        except Exception:

                            ks_interval = KILLSWITCH_INTERVAL



                if not trades:

                    idle_ticks += 1

                    if now - last_idle_log >= 300:

                        log_event(

                            f"Monitor idle - no open positions "

                            f"(Tick #{idle_ticks})", "INFO"

                        )

                        last_idle_log = now

                    if self._shutdown_event.wait(timeout=min(monitor_interval, 10)):

                        return

                    continue



                # Non-critical scanners may exhaust their budget, but exit

                # price calls are critical and explicitly bypass that budget.

                # Never add a blind window before bot-side stops.

                if budget_exhausted():

                    last_budget_warn = float(

                        getattr(self, "_last_budget_monitor_warn", 0.0)

                    )

                    if now - last_budget_warn >= 60.0:

                        self._last_budget_monitor_warn = now

                        log_event(

                            "[Monitor] non-critical API budget exhausted - "

                            "prioritizing critical position monitoring",

                            "WARN",

                        )



                # Killswitch evaluation runs above the empty-book branch so

                # realized losses remain protected without open positions.

                # Periodic funding persistence: refresh funding_paid every ~4h

                # (between Bitget's 8h settlements) so that even an API outage

                # at the close call still has a recent value to fall back on

                # instead of the 0.0 written at entry.

                self._maybe_persist_funding_for_all(trades, now)



                # Per-position exit check

                for sym, d in trades.items():

                    if self._shutdown_event.is_set():

                        break

                    try:

                        self._check_position_exits(sym, d)

                    except Exception as e:

                        self._log_error(f"monitor {sym}", e)



                consecutive_errors = 0



            except Exception as e:

                consecutive_errors += 1

                log_event(f"Monitor tick error: {e}", "WARN")

                self._log_error("monitor loop", e)

                if consecutive_errors >= MONITOR_ERR_THRESHOLD:

                    log_event(

                        f"Monitor: {consecutive_errors} consecutive errors - "

                        f"investigation needed (check error_log.txt)",

                        "WARN"

                    )



            if self._shutdown_event.wait(timeout=monitor_interval):

                return



  #  Killswitch 



    def _check_killswitch(self, trades: dict) -> bool:

        """Two-tier daily-loss killswitch.



  SOFT tier (MAX_DAILY_LOSS): trigger SAFE_MODE  stop opening NEW

          entries but let existing positions manage themselves out. Reversible.



  HARD tier (MAX_DAILY_LOSS  MAX_DAILY_LOSS_HARD_MULT, default 1.5):

          flatten ALL open positions immediately. The soft tier only blocks

          entries, so a leveraged book can keep bleeding far past the limit

  while losers run  this tier is what makes MAX_DAILY_LOSS an actual

          cap. Fires once per process (idempotent via ``_hard_kill_fired``):

          a hard stop should require a human to look before trading resumes.

        """

        from trading.original_runtime_capture import invoke_original_monitor_port

        from bot_utils.trade_state import state_rows_exposure_count

        try:

            from core.database import (

                get_today_pnl,

                opened_today_local,

                pause_bot_today,

            )

            from core.logger import log_event

            if not getattr(self, "safe_mode", None):

                return True  # bot not fully initialized yet

            retry_required = False

            if self.BOT_NAME == 'FUTREND' and self.simulation is False:

                try:

                    from trading.futrend_risk_day_v4 import read_actual_futrend_risk_day

                    pnl_info = invoke_original_monitor_port(self, 'source.monitor_risk_day',

                        read_actual_futrend_risk_day, (self,))

                    today_realized = pnl_info['total_profit'] if pnl_info['qualified'] else None

                except Exception:

                    today_realized = None

            else:

                pnl_info = get_today_pnl(self.BOT_NAME, mode_is_sim=self.simulation)

                today_realized = None

                if pnl_info.get("profit_available", True) is True:

                    today_realized = pnl_info.get("total_profit")

                if today_realized is None:

                    retry_required = True

            # Add unrealized from open positions (best-effort). Track two totals:

  #  unrealized_all  every open position (genuine current risk)

  #  unrealized_today  only positions OPENED TODAY (local tz)

            unrealized_all = 0.0

            unrealized_today = 0.0

            for sym, d in trades.items():

                if self.BOT_NAME == "FUTURES" and (

                    not state_rows_exposure_count({sym: d})

                    or d.get("verified_flat_pending_accounting") is True

                ):

                    # Keep terminal rows for cleanup, but never price them as exposure.

                    if d.get("accounting_already_booked") is not True:

                        today_realized = None

                        retry_required = True

                    continue

                if d.get("entry_price_unverified") is True:

                    retry_required = True

                    continue

                try:

                    entry = FuturesExitsMixin._safe_positive_price(

                        d.get("buy"))

                    margin = FuturesExitsMixin._safe_positive_float(

                        d.get("invested_usdt"), 0.0)

                    lev = FuturesExitsMixin._safe_positive_float(

                        d.get("leverage"),

                        FuturesExitsMixin._safe_positive_float(

                            invoke_original_monitor_port(self, 'config.monitor_get', self.C, ('LEVERAGE', 3)), 3.0),

                    )

                    pt = d.get("position_type", "LONG")

                    last = invoke_original_monitor_port(self, 'host.monitor_killswitch_price',

                        self._killswitch_price, (sym, d, entry))

                    if entry > 0 and margin > 0 and last > 0:

                        u, _ = calc_unrealized_pnl(entry, last, margin, lev, pt)

                        unrealized_all += u

  # buy_time is UTC; the daily bucket is local  compare in

                        # one frame (opened_today_local), not a UTC-string prefix.

                        if invoke_original_monitor_port(self, 'service.monitor_opened_today',

                                opened_today_local, (d.get("buy_time", ""),)):

                            unrealized_today += u

                except (TypeError, ValueError):

                    continue

  # HARD/SYSTEMIC tiers act on the FULL drawdown  an old underwater

            # leveraged position is real current risk and must be flattened. The

            # SOFT tier (only blocks NEW entries) ignores pre-today positions so

            # an old bag can't freeze fresh trades (mirrors the spot daily gate).

            total_all = today_realized + unrealized_all if today_realized is not None else None

            total_soft = today_realized + unrealized_today if today_realized is not None else None

            self._ks_last_total = total_all   # adaptive cadence tracks the hard cap

            max_loss = FuturesExitsMixin._safe_daily_loss_limit(

                invoke_original_monitor_port(self, 'config.monitor_get', self.C, ('MAX_DAILY_LOSS', -30.0))

            )



  #  SOFT tier: block new entries (reversible) 

            # Guard on is_active() so we don't re-log/re-trigger every 60s.

            if total_soft is not None and total_soft <= max_loss and not invoke_original_monitor_port(self, 'safe_mode.monitor_is_active', self.safe_mode.is_active, ()):

                log_event(

                    f"KILLSWITCH (soft): today's loss {total_soft:+.2f} USDT "

                    f"<= {max_loss} USDT - SAFE_MODE, no new entries",

                    "WARN"

                )

                invoke_original_monitor_port(self, 'safe_mode.monitor_trigger', self.safe_mode.trigger,

                    (f"daily-loss killswitch ({total_soft:+.2f} USDT)",))

                try:

                    invoke_original_monitor_port(self, 'service.monitor_pause_today', pause_bot_today,

                        (self.BOT_NAME, f"Daily loss {total_soft:+.2f} USDT reached"),

                        {'mode_is_sim':self.simulation})

                except Exception as exc:

                    self._log_error("persist futures daily-loss pause", exc)



  #  HARD tier: flatten everything (one-shot per process) 

            try:

                hard_mult = float(invoke_original_monitor_port(self, 'config.monitor_get', self.C, ('MAX_DAILY_LOSS_HARD_MULT', 1.5)))

            except (TypeError, ValueError):

                hard_mult = 1.5

            if not math.isfinite(hard_mult) or not 1.0 <= hard_mult <= 10.0:

                hard_mult = 1.5

  # both operands negative  hard_limit is MORE negative than max_loss

            hard_limit = max_loss * hard_mult

            if (total_all is not None and total_all <= hard_limit

                    and not getattr(self, "_hard_kill_fired", False)):

                log_event(

                    f"HARD KILLSWITCH: daily loss {total_all:+.2f} USDT "

                    f"<= {hard_limit:.2f} USDT - FLATTENING ALL POSITIONS NOW",

                    "ERROR"

                )

                if not invoke_original_monitor_port(self, 'safe_mode.monitor_is_active', self.safe_mode.is_active, ()):

                    invoke_original_monitor_port(self, 'safe_mode.monitor_trigger', self.safe_mode.trigger,

                        (f"HARD daily-loss killswitch ({total_all:+.2f} USDT)",))

                if total_soft > max_loss:

                    try:

                        invoke_original_monitor_port(self, 'service.monitor_pause_today', pause_bot_today,

                            (self.BOT_NAME, f"Hard daily loss {total_all:+.2f} USDT reached"),

                            {'mode_is_sim':self.simulation})

                    except Exception as exc:

                        self._log_error(

                            "persist futures hard daily-loss pause", exc

                        )

                try:

                    invoke_original_monitor_port(self, 'host.monitor_emergency_close',

                        self._emergency_close_all, (), {'reason':f"HARD daily-loss killswitch {total_all:+.2f} USDT"})

                except Exception as _ce:

                    self._log_error("hard killswitch flatten", _ce)

                if not invoke_original_monitor_port(self, 'state.monitor_get_all', self.state.get_all, ()):

                    self._hard_kill_fired = True

                else:

                    retry_required = True

                    log_event(

                        "HARD KILLSWITCH: positions remain after flatten - "

                        "will retry on next tick", "WARN"

                    )



  #  SYSTEMIC tier: flatten on a severe BTC crash (Threat 5) 

  # A market-wide crash is a clear 'get out' signal  a leveraged book

            # of correlated alts follows BTC down. Separate, configurable

            # threshold (default -12% in 4h = a REAL crash, beyond the -8% that

            # elsewhere merely pauses NEW entries). One-shot via _hard_kill_fired

            # so it requires a human before resuming. Set

            # FUT_FLATTEN_BTC_CRASH_PCT=0 to disable. NOTE: flattening into a

  # crash can deepen slippage  but an unmanaged leveraged book in a

            # -12% BTC move is the bigger risk; reduce-only market exits cap it.

            if not getattr(self, "_hard_kill_fired", False):

                try:

                    crash_pct = float(invoke_original_monitor_port(self, 'config.monitor_get', self.C, ('FUT_FLATTEN_BTC_CRASH_PCT', -12.0)))

                except (TypeError, ValueError, OverflowError):

                    crash_pct = -12.0

                if not math.isfinite(crash_pct) or not -100.0 <= crash_pct <= 0.0:

                    crash_pct = -12.0

                if crash_pct < 0:

                    try:

                        from trading.market_filters import get_btc_change

                        # closed_only: a forming-candle wick must not trip the

                        # one-shot systemic FLATTEN (needs a human to resume).

                        btc_4h = float(invoke_original_monitor_port(self, 'source.monitor_btc_change', get_btc_change,

                                (self.ex,), {'hours':4,'closed_only':True}))

                    except Exception:

                        btc_4h = 0.0

                    if not math.isfinite(btc_4h):

                        btc_4h = 0.0

                    if btc_4h <= crash_pct:

                        log_event(

                            f"SYSTEMIC KILLSWITCH: BTC {btc_4h:+.1f}% in 4h "

                            f"<= {crash_pct:.0f}% - FLATTENING ALL POSITIONS NOW",

                            "ERROR")

                        if not invoke_original_monitor_port(self, 'safe_mode.monitor_is_active', self.safe_mode.is_active, ()):

                            invoke_original_monitor_port(self, 'safe_mode.monitor_trigger', self.safe_mode.trigger,

                                (f"BTC crash {btc_4h:+.1f}%/4h",))

                        try:

                            invoke_original_monitor_port(self, 'host.monitor_emergency_close',

                                self._emergency_close_all, (), {'reason':f"BTC crash {btc_4h:+.1f}%/4h"})

                        except Exception as _ce:

                            self._log_error("BTC-crash flatten", _ce)

                        if not invoke_original_monitor_port(self, 'state.monitor_get_all', self.state.get_all, ()):

                            self._hard_kill_fired = True

                        else:

                            retry_required = True

                            log_event(

                                "SYSTEMIC KILLSWITCH: positions remain after "

                                "flatten - will retry on next tick", "WARN")

            return not retry_required

        except Exception as e:

            self._log_error("killswitch check", e)

            return False



    def _killswitch_price(self, sym: str, d: dict, entry: float) -> float:

        """Best-effort fresh price for daily-loss killswitch accounting.



        The killswitch runs before per-position monitor updates on some ticks.

        Reading only the previous ``last_price`` can delay a hard flatten after

        a gap. Use the existing ticker cache with a short timeout, then the

        mark-price fallback, and only then fall back to stale state.

        """

        symbol_full = f"{sym}/USDT:USDT"

        try:

            tk = self.ticker_cache.get(self.ex, symbol_full, timeout=1.5,

                                       critical=True)

            px = FuturesExitsMixin._safe_positive_price(tk.get("last"))

            if px <= 0:

                px = FuturesExitsMixin._safe_positive_price(tk.get("close"))

            if px > 0:

                return px

        except Exception:

            pass

        try:

            px = FuturesExitsMixin._safe_positive_price(

                self._fallback_mark_price(symbol_full))

            if px > 0:

                return px

        except Exception:

            pass

        px = FuturesExitsMixin._safe_positive_price(d.get("last_price"))

        if px > 0:

            return px

        return FuturesExitsMixin._safe_positive_price(entry)



  #  Periodic funding-paid persistence 



  # How often to refresh per position (4h is  of Bitget's 8h settlement

  # window  guarantees at most one missed settlement on API outage).

    _FUNDING_REFRESH_INTERVAL_SEC = 4 * 3600



    # How often to re-pull the exchange's liquidation price per position. The

    # liq price moves only on margin/size/funding changes, so a real API call

    # every monitor tick (~20s) is wasteful; the liq-distance check still uses

    # the cached value + live price every tick.

    LIQ_REFRESH_INTERVAL_SEC = 90.0



    def _maybe_persist_funding_for_all(self, trades: dict, now_epoch: float

                                         ) -> None:

        """Refresh ``funding_paid`` in state for positions that haven't

  been checked recently. Silent on failure  best-effort only.



        Keeps a recent value so that if Bitget's funding-history endpoint is

        briefly down or rate-limited at close time, the fallback

        ``funding_paid`` isn't the 0.0 written at entry (which would

  over-report PnL by the real funding, 1 USDT/day on a sizable

        position).

        """

        if (getattr(self, 'BOT_NAME', None) == 'FUTREND'

                and getattr(self, 'simulation', None) is False):

            from trading.futrend_close_policy import enqueue_futrend_cash_maintenance

            enqueue_futrend_cash_maintenance(self, trades, now_epoch)

            return



        try:

            from bot_utils import fetch_or_estimate_funding

            from bot_utils.futures_funding import estimate_funding_paid

            from bot_utils.trade_state import update_many_if_current

        except ImportError:

            return



        def _finite_money(value):

            if isinstance(value, bool):

                return None

            try:

                parsed = float(value)

            except (TypeError, ValueError, OverflowError):

                return None

            return parsed if math.isfinite(parsed) else None



        for sym, d in trades.items():

            try:

                next_check = FuturesExitsMixin._safe_finite_float(

                    d.get("funding_next_check_at", 0), 0.0)

                if next_check <= 0:

                    # First sight (just opened / adopted): stagger the initial

                    # fetch instead of bursting every position at once on the

                    # first monitor tick. Per-symbol jitter spreads later

                    # refreshes too. Funding right after open is ~0, so deferring

                    # the first read by one interval loses nothing.

                    jitter = abs(hash(sym)) % 600

                    _persist_futures_funding_schedule(

                        self.state,

                        sym,

                        d,

                        now_epoch + self._FUNDING_REFRESH_INTERVAL_SEC + jitter,

                    )

                    continue

                if _funding_refresh_active(self, sym, next_check):

                    continue  # not yet due

                buy_time = d.get("buy_time")

                if not buy_time:

                    continue

                lev = FuturesExitsMixin._safe_positive_float(

                    d.get("leverage"), 0.0)

                entry = FuturesExitsMixin._safe_positive_price(d.get("buy"))

  # WHOLE-position notional (original_amount  contract_size  entry),

  # NOT the partial-reduced invested_usdt  lev. funding_paid must

                # stay the funding of the FULL position so the close-time

  # proportional scaling (remaining/original) is the SOLE scaling 

                # using the reduced notional here AND scaling at close double-counted

  # the reduction (remaining/original) and understated funding.

                pos_type = d.get("position_type", "LONG")

                symbol_full = f"{sym}/USDT:USDT"

                orig_amt = FuturesExitsMixin._safe_positive_float(

                    d.get("original_amount", d.get("amount", 0)), 0.0)

                if lev <= 0 or entry <= 0 or orig_amt <= 0:

                    continue

                from trading.futures_partial_exit_policy import sim_entry_contract_size

                contract_size = sim_entry_contract_size(self, d) or FuturesExitsMixin._safe_positive_float(

                    self._get_contract_size(symbol_full), 0.0)

                if contract_size <= 0:

                    continue

                notional = orig_amt * contract_size * entry

                current = _finite_money(d.get("funding_paid"))

                if self.simulation:

  # No real exchange position to query  estimate funding from

  # the live rate  settlements crossed so paper PnL carries it.

                    realized = estimate_funding_paid(

                        self.ex, symbol_full, buy_time, notional, pos_type)

                elif d.get("entry_funding_window_unverified") is True:

                    from bot_utils.futures_funding import fetch_realized_funding



                    if (getattr(self.ex, "id", None) == "mexc"

                            and (type(d.get("position_type")) is not str

                                 or d.get("position_type") not in {"LONG", "SHORT"})):

                        realized = None

                    else:

                        realized = fetch_realized_funding(

                            self.ex,

                            symbol_full,

                            buy_time,

                            notional_usdt=notional,

                            _expected_position_type=(

                                pos_type if getattr(self.ex, "id", None) == "mexc" else None

                            ),

                        )

                else:

                    realized = fetch_or_estimate_funding(

                        self.ex, symbol_full, buy_time,

                        notional_usdt=notional, pos_type=pos_type,

                        fallback_state_value=current if current is not None else 0.0,

                    )

                update = {

                    "funding_next_check_at": now_epoch + self._FUNDING_REFRESH_INTERVAL_SEC,

                }

                realized = _finite_money(realized)

                if realized is not None:

                    update["funding_paid"] = realized

                elif current is None and not (

                    not self.simulation

                    and d.get("entry_funding_window_unverified") is True

                    and getattr(self.ex, "id", None) == "mexc"

                ):

                    update["funding_paid"] = 0.0

                # An in-flight request may outlive this snapshot or a newer refresh.
                update_many_if_current(self.state, sym, update, d, require_unchanged_row=True)

            except Exception as _fr_err:

  # Best-effort  don't fail the monitor over a funding refresh.

                try:

                    from bot_utils import silent_log

                    silent_log(f"funding-refresh {sym}", _fr_err)

                except Exception:

                    pass



  #  Price-feed resilience 



    def _fallback_mark_price(self, symbol_full: str) -> float:

        """Mark price from the exchange POSITION when the ticker feed is dead.



        Keeps the liq-buffer protection and the killswitch's unrealized-PnL read

        alive for a symbol whose ticker stopped being fetchable (delist/halt/

        symbol-specific error) while the leveraged position is still open. SIM has

        no real position to query, so it returns 0 (paper exits wait for a tick).

        """

        if self.simulation:

            return 0.0

        now = time.monotonic()

        exchange_id = id(getattr(self, "ex", None))

        cached_at = getattr(self, "_fallback_marks_cached_at", None)

        cached_exchange_id = getattr(

            self,

            "_fallback_marks_exchange_id",

            None,

        )

        cached_marks = getattr(self, "_fallback_marks", None)

        if (

            isinstance(cached_marks, dict)

            and cached_exchange_id == exchange_id

            and isinstance(cached_at, (int, float))

            and not isinstance(cached_at, bool)

            and 0.0 <= now - float(cached_at)

            <= FuturesExitsMixin._MARK_FALLBACK_CACHE_TTL_SEC

        ):

            return FuturesExitsMixin._safe_positive_price(

                cached_marks.get(symbol_full)

            )

        try:

            reservation = try_consume_api_call(

                "futures_exit_mark_fetch_positions",

                critical=True,

                return_reservation=True,

            )

            if not reservation:

                return 0.0

            try:

                poss, positions_scoped = _fetch_positions_compat_once(

                    self.ex,

                    symbol_full,

                )

                poss = poss or []

            except Exception:

                try:

                    from bot_utils.api_budget import (

                        ApiCallReservation,

                        record_api_error,

                    )



                    if isinstance(reservation, ApiCallReservation):

                        record_api_error(

                            "futures_exit_mark_fetch_positions",

                            reservation,

                        )

                except Exception:

                    pass

                raise

            valid_positions = [p for p in poss if isinstance(p, dict)]

            marks = {}

            for p in valid_positions:

                position_symbol = p.get("symbol")

                if position_symbol in (None, ""):

                    if not positions_scoped or len(valid_positions) != 1:

                        continue

                    position_symbol = symbol_full

                elif (

                    type(position_symbol) is not str

                    or position_symbol.strip() != position_symbol

                    or not position_symbol.isascii()

                    or not position_symbol.isprintable()

                ):

                    continue

                raw_info = p.get("info")

                info = raw_info if isinstance(raw_info, dict) else {}

                raw_symbol = info.get("symbol")

                if raw_symbol not in (None, ""):

                    if type(raw_symbol) is not str:

                        continue

                    if raw_symbol != position_symbol:

                        try:

                            market = self.ex.market(position_symbol)

                        except Exception:

                            continue

                        if (

                            not isinstance(market, dict)

                            or raw_symbol != market.get("id")

                        ):

                            continue

                for raw_mark in (

                    p.get("markPrice"),

                    info.get("markPrice"),

                    info.get("marketPrice"),

                    p.get("lastPrice"),

                ):

                    mark = FuturesExitsMixin._safe_positive_price(raw_mark)

                    if mark > 0:

                        marks[position_symbol] = mark

                        break

            self._fallback_marks = marks

            self._fallback_marks_cached_at = time.monotonic()

            self._fallback_marks_exchange_id = exchange_id

            return FuturesExitsMixin._safe_positive_price(

                marks.get(symbol_full)

            )

        except Exception:

            pass

        return 0.0



    def _note_price_unavailable(self, sym: str) -> None:

        """Count consecutive ticks with NO usable price (ticker AND mark both

  dead) and report once past a threshold. LIVE positions require a safety

        escalation; SIM positions receive a non-actionable research notice."""

        from core.logger import log_event

        counts = getattr(self, "_price_unavail_counts", None)

        if counts is None:

            counts = {}

            self._price_unavail_counts = counts

        counts[sym] = counts.get(sym, 0) + 1

        if counts[sym] == 5:                      # ~5 consecutive monitor ticks

            if bool(getattr(self, "simulation", False)):

                log_event(

                    f"{sym}: SIM price unavailable for {counts[sym]} "

                    "consecutive ticks (ticker unavailable; no exchange "

                    "position exists) - paper exit evaluation deferred",

                    "INFO",

                )

            else:

                log_event(

                    f"{sym}: price unavailable for {counts[sym]} consecutive "

                    "ticks (ticker AND mark) - liq protection is BLIND on this "

                    "leveraged position. Check the symbol on the exchange / "

                    "close manually.",

                    "WARN",

                )

            try:

                if not self.simulation:

                    from core.logger import send_telegram

                    from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

                    send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,

                        f"[{self.BOT_NAME}] {sym}: no price (ticker+mark) - "

                        f"liq protection blind. Check/close manually.")

            except Exception:

                pass



    def _clear_price_unavailable(self, sym: str) -> None:

        counts = getattr(self, "_price_unavail_counts", None)

        if counts:

            counts.pop(sym, None)



  #  Per-position exit check 



    def _claim_conflict_blocks_monitor(self, sym: str, row: dict) -> bool:

        if not isinstance(row, dict) or not row.get("claim_conflict"):

            return False

        from core.logger import log_event

        warned = getattr(self, "_claim_conflict_warned", set())

        if sym not in warned:

            log_event(

                f"[{self.BOT_NAME}] {sym}: claim conflict - monitor skipped "

                f"fail-closed; run claim/state repair",

                "ERROR",

            )

            warned.add(sym)

            self._claim_conflict_warned = warned

        return True



    def _retry_pending_full_accounting_locked(self, sym: str, live: dict) -> bool:
        from bot_utils.trade_state import same_position_generation
        from core.logger import log_event

        from core.futures_bot_reconcile import (
            _defer_offline_accounting_retry,
            _offline_accounting_retry_due,
            _persist_offline_accounting_replay,
        )
        if not _offline_accounting_retry_due(live):
            return False
        pending_fields = {
            key: value
            for key, value in live.items()
            if key == "accounting_pending"
            or key.startswith("accounting_pending_")
        }
        if live.get("accounting_pending") is True:
            try:
                durable = _persist_offline_accounting_replay(self.state, sym, live, pending_fields)
            except Exception as exc:
                self._log_error(f"futures pending accounting marker {sym}", exc)
                durable = False
            if not durable:
                retry_delay = _defer_offline_accounting_retry(self, sym, live)
                log_event(
                    f"{sym}: pending full accounting retry deferred; "
                    f"recovery marker is not durable; retry in {retry_delay:.0f}s",
                    "ERROR",
                )
                return False
        saved = self._record_offline_close(sym, live)
        current = self.state.get(sym)
        if (not same_position_generation(current, live)
                or current.get("buy_time") != live.get("buy_time")
                or current.get("position_type") != live.get("position_type")):
            return False
        if saved:
            booked = dict(current)
            booked.update({
                "accounting_already_booked": True,
                "accounting_booked_sell_time": (
                    current.get("accounting_pending_sell_time")),
                "accounting_booked_exchange_order_id": (
                    current.get("accounting_pending_exchange_order_id")),
                "accounting_booked_reason": (
                    current.get("accounting_pending_reason")
                    or "Offline close"),
            })
            return FuturesExitsMixin._cleanup_accounted_close_state(
                self, sym, booked
            )
        if _offline_accounting_retry_due(current):
            _defer_offline_accounting_retry(self, sym, current)
        return False

    def _retry_futures_full_close_locked(self, sym: str, live: dict, *, scoped_order_id=None,
                                         shutdown_reason: str | None = None) -> float | None:
        from core.logger import log_event

        side = str(live.get("position_type") or "").upper()
        entry = FuturesExitsMixin._safe_positive_price(live.get("buy"))
        margin = FuturesExitsMixin._safe_positive_float(live.get("invested_usdt"), 0.0)
        leverage = FuturesExitsMixin._safe_positive_float(live.get("leverage"), 0.0)
        amount = FuturesExitsMixin._safe_nonnegative_amount(live.get("amount"))
        if side not in ("LONG", "SHORT") or min(entry, margin, leverage, amount) <= 0:
            log_event(f"{sym}: pending close has invalid position accounting basis", "ERROR")
            return
        if shutdown_reason is not None:
            reason = shutdown_reason
        elif live.get("oversize_rollback_pending"):
            reason = str(live.get("oversize_rollback_reason") or "Oversized Entry Rollback")
        else:
            reason = str(live.get("pending_close_reason") or live.get("verified_flat_reason")
                         or "Pending Full Close Retry")
        close_options = {}
        if scoped_order_id is not None:
            close_options["scoped_order_id"] = scoped_order_id
        if shutdown_reason is not None:
            close_options["shutdown_close"] = True
        return self._execute_full_close(
            sym, live, FuturesExitsMixin._safe_positive_price(live.get("last_price")) or entry,
            0.0, 0.0, entry, FuturesExitsMixin._safe_positive_price(live.get("liquidation_price")),
            margin, leverage, side, reason=reason,
            **close_options,
        )

    def _close_shutdown_position_locked(self, sym: str, live: dict, reason: str) -> float | None:
        return FuturesExitsMixin._retry_futures_full_close_locked(self, sym, live, shutdown_reason=reason)

    def _recover_shutdown_accounting(self) -> bool:
        """Keep the accounting resources available until pending closes settle."""
        if self.BOT_NAME != "FUTURES" or self.simulation is not False:
            return True
        generation = self._emergency_close_generation
        if generation is None:
            return True
        if not generation["done"].is_set():
            return False

        from bot_utils.shutdown_control import is_approved_close_generation
        from bot_utils.trade_state import (
            same_position_generation, validated_close_accounting_mode_or_none,
        )
        from core.futures_bot_reconcile import (
            _defer_offline_accounting_retry, _offline_accounting_retry_due,
        )
        from core.symbol_locks import close_lock

        rows = self.state.get_all()
        if rows:
            generation["accounting_recovered"] = False
        recovered = 0
        pending = False
        authorized = generation.get("launcher_generations")
        for sym, row in rows.items():
            if not isinstance(row, dict) or not (
                row.get("accounting_pending") is True
                or row.get("accounting_already_booked") is True
                or _futures_exit_intent_schema_status(row, "full")[0]
            ):
                continue
            pending = True
            if not _offline_accounting_retry_due(row):
                continue
            with close_lock(sym, timeout=2.0, bot_name=self.BOT_NAME) as acquired:
                if not acquired:
                    continue
                live = self.state.get(sym)
                if (not isinstance(live, dict) or not same_position_generation(live, row)
                        or live.get("buy_time") != row.get("buy_time")
                        or not _offline_accounting_retry_due(live)):
                    continue
                booked = live.get("accounting_already_booked") is True
                if authorized is not None and not is_approved_close_generation(sym, live, authorized):
                    continue
                side = live.get("position_type")
                if (side not in ("LONG", "SHORT")
                        or validated_close_accounting_mode_or_none(
                            {**live, "accounting_pending": True} if booked else live, self.simulation,
                        ) is not False
                        or live.get("accounting_pending_partials")
                        or any(live.get(key) is not None and live.get(key) is not False
                               for key in ("claim_registry_pending", "claim_conflict"))):
                    continue
                flat_context = live.get("verified_flat_full_exit_v1")
                scoped_flat = (
                    live.get("verified_flat_pending_accounting") is True
                    and type(flat_context) is dict
                    and bool(live.get(_FULL_EXIT_CLIENT_ID))
                    and live.get(_FULL_EXIT_CLIENT_ID) == row.get(_FULL_EXIT_CLIENT_ID)
                    and flat_context.get("entry_id") == live.get("entry_id")
                    and flat_context.get("client_order_id") == live.get(_FULL_EXIT_CLIENT_ID)
                )
                if not (booked or live.get("accounting_pending") is True):
                    cid = live.get(_FULL_EXIT_CLIENT_ID)
                    if (not cid or cid != row.get(_FULL_EXIT_CLIENT_ID)
                            or _futures_exit_intent_schema_status(live, "full") != (True, True)
                            or _has_futures_partial_exit_intent(live)):
                        continue
                    scoped_order_id = order_id_text_or_none(flat_context.get("order_id")) if scoped_flat else None
                    if scoped_order_id or _has_unresolved_futures_full_exit(self, live):
                        FuturesExitsMixin._retry_futures_full_close_locked(
                            self, sym, live, scoped_order_id=scoped_order_id,
                        )
                    current = self.state.get(sym)
                    if current is None:
                        recovered += 1
                        continue
                    if (not same_position_generation(current, live)
                            or current.get("buy_time") != live.get("buy_time")
                            or current.get(_FULL_EXIT_CLIENT_ID) != cid
                            or current.get("accounting_pending") is True):
                        continue
                    if not scoped_flat:
                        if not _offline_accounting_retry_due(current):
                            continue
                        _defer_offline_accounting_retry(self, sym, current, expected_fields={
                            "buy_time": live.get("buy_time"), _FULL_EXIT_CLIENT_ID: cid,
                        })
                        continue
                    live = current
                if self._still_open_on_exchange(sym, side):
                    _defer_offline_accounting_retry(self, sym, live)
                    continue
                if booked:
                    settled = self._cleanup_accounted_close_state(sym, live)
                else:
                    settled = self._retry_pending_full_accounting_locked(sym, live)
                if settled:
                    recovered += 1

        if recovered and recovered == len(rows):
            generation["accounting_recovered"] = True
        if generation.get("accounting_recovered") is True:
            remaining = self.state.count()
            if type(remaining) is not int:
                return False
            if remaining == 0:
                # The runtime finalizer holds the transition gate, and no
                # trading workers can open a position during this check.
                with self._shutdown_lock:
                    self._emergency_closed = True
                return True
            generation["accounting_recovered"] = False
        return not pending

    def _check_position_exits(self, sym: str, d: dict) -> None:

        """Run all exit checks for ONE futures position.



        Priority order:

          1. Liquidation protection (highest priority)

          2. Breakeven activation (sets be_active + be_price)

          3. Breakeven stop (when be_active)

          4. Partial take-profit at ACTIVATION_PROFIT

          5. Trailing stop / SL (depends on partial_sold state)

        """

        from core.logger import log_event

        from core.database import upsert_futures_state

        from bot_utils.trade_state import (

            same_position_generation,

            update_many_if_current,

        )

        opening_fields = (
            "entry_id", "buy_time", "position_type",
            "futures_entry_client_order_id", "futures_entry_order_id",
        )



        if d.get("accounting_pending_partials") and (

                d.get("accounting_pending") or d.get("accounting_already_booked")):

            self._retry_pending_partial_accounting(sym, d)

            live = self.state.get(sym)

            if (not isinstance(live, dict) or not same_position_generation(live, d)
                    or live.get("buy_time") != d.get("buy_time")):

                return

            d = live

        if d.get("entry_price_unverified") is True:

            from core.futures_bot_reconcile import _heal_futures_entry_price_basis

            opening = tuple(d.get(key) for key in opening_fields)
            if not _heal_futures_entry_price_basis(self, sym, d):

                _protect_unpriced_futures_position(self, sym, d)

                return

            d = self.state.get(sym)

            if (not isinstance(d, dict)
                    or tuple(d.get(key) for key in opening_fields) != opening):

                return



        if d.get("accounting_already_booked"):

            # The monitor row is a snapshot.  Serialize cleanup with every

            # other close/reconcile path and re-read under the lock before the

            # dashboard delete; otherwise a completed cleanup followed by a

            # fast same-symbol re-entry can make this stale snapshot target the

            # replacement generation.

            from core.symbol_locks import close_lock

            try:

                with close_lock(

                    sym,

                    timeout=2.0,

                    bot_name=getattr(self, "BOT_NAME", "FUTURES"),

                ) as acquired:

                    if not acquired:

                        return

                    live = self.state.get(sym)

                    if (not isinstance(live, dict) or not same_position_generation(live, d)
                            or live.get("buy_time") != d.get("buy_time")):

                        return

                    if live.get("accounting_already_booked") is True:

                        FuturesExitsMixin._cleanup_accounted_close_state(

                            self, sym, live

                        )

                        return

                    d = live

            except Exception as exc:

                self._log_error(f"futures accounted cleanup lock {sym}", exc)

                return

        if d.get("accounting_pending"):

            from core.symbol_locks import close_lock

            try:

                with close_lock(

                    sym,

                    timeout=2.0,

                    bot_name=getattr(self, "BOT_NAME", "FUTURES"),

                ) as acquired:

                    if not acquired:

                        return

                    live = self.state.get(sym)

                    if (not isinstance(live, dict) or not same_position_generation(live, d)
                            or live.get("buy_time") != d.get("buy_time")
                            or not live.get("accounting_pending")):

                        return

                    FuturesExitsMixin._retry_pending_full_accounting_locked(self, sym, live)
            except Exception as exc:

                self._log_error(f"futures pending accounting retry {sym}", exc)

            return

        if (d.get("verified_flat_pending_accounting") is True

                and not _has_unresolved_futures_full_exit(self, d)):

            return

        if FuturesExitsMixin._claim_conflict_blocks_monitor(self, sym, d):

            return

        live = self.state.get(sym)

        if live == {}:

            # Compatibility for narrow legacy/test state adapters.  Real

            # TradeState rows are schema-validated and never empty.

            live = d

        if (not isinstance(live, dict) or live.get("buy_time") != d.get("buy_time")
                or (not same_position_generation(live, d) and live != d)):

            return

        d = live

        if FuturesExitsMixin._claim_conflict_blocks_monitor(self, sym, d):

            return

        if d.get("entry_price_unverified") is True:

            from core.futures_bot_reconcile import _heal_futures_entry_price_basis

            opening = tuple(d.get(key) for key in opening_fields)
            if not _heal_futures_entry_price_basis(self, sym, d):

                return

            d = self.state.get(sym)

            if (not isinstance(d, dict)
                    or tuple(d.get(key) for key in opening_fields) != opening):

                return

        retry_full_exit = _futures_monitor_close_recovery_due(self, d)

        if d.get("oversize_rollback_pending") or retry_full_exit:

            from core.symbol_locks import close_lock
            from core.futures_bot_reconcile import _offline_accounting_retry_due



            try:

                with close_lock(sym, bot_name=self.BOT_NAME) as acquired:

                    if not acquired:

                        return

                    live = self.state.get(sym)

                    if (not isinstance(live, dict) or live.get("buy_time") != d.get("buy_time")
                            or (not same_position_generation(live, d) and live != d)):

                        return

                    if (live.get("accounting_pending") or live.get("accounting_already_booked")
                            or not _offline_accounting_retry_due(live)):
                        return

                    if not live.get("oversize_rollback_pending") and (

                        not retry_full_exit

                        or not same_position_generation(live, d)

                        or not _futures_monitor_close_recovery_due(self, live)

                    ):

                        return

                    if FuturesExitsMixin._claim_conflict_blocks_monitor(

                        self, sym, live

                    ):

                        return

                    FuturesExitsMixin._retry_futures_full_close_locked(self, sym, live)
            except Exception as exc:

                self._log_error(f"retry pending full close {sym}", exc)

            return

        self._retry_pending_partial_accounting(sym, d)

        live = self.state.get(sym)

        if live == {}:

            live = d

        if (not isinstance(live, dict) or live.get("buy_time") != d.get("buy_time")
                or (not same_position_generation(live, d) and live != d)):

            return

        d = live

        if FuturesExitsMixin._claim_conflict_blocks_monitor(self, sym, d):

            return

        protection_only = bool(d.get("accounting_pending_partials"))

        if protection_only:

            from bot_utils.trade_state import partial_accounting_allows_protection

            if not partial_accounting_allows_protection(

                    self.state, sym, d, bot_name=self.BOT_NAME,

                    mode_is_sim=getattr(self, "simulation", None), is_futures=True):

                return



        symbol_full = f"{sym}/USDT:USDT"



        # Fetch current price (cached, timeout-protected)
        exit_quote_timing = None
        if getattr(self, "_futures_sim_close_build", None) is not None:
            try:
                from trading.futures_sim_close_build import supports_futures_sim_exit_quote

                if supports_futures_sim_exit_quote(self):
                    exit_quote_timing = {}
            except Exception:
                pass  # Keep the existing ticker call usable without timing evidence.
        exit_quote_options = {} if exit_quote_timing is None else {"quote_timing": exit_quote_timing}

        try:

  # critical=True  this is the price for an OPEN position; it must

            # not be dropped by the API-budget gate under contention, or the

            # stop-loss/liquidation checks below silently stop running.

            ticker = self.ticker_cache.get(self.ex, symbol_full, timeout=5.0,

                                           critical=True, **exit_quote_options)

            curr = FuturesExitsMixin._ticker_price(ticker)

        except Exception:

            curr = 0.0

        if not math.isfinite(curr) or curr <= 0:

            # DON'T go blind: every safety check below (liq-buffer protection,

            # SL/trailing) and the last_price write the killswitch reads live

            # PAST this point. When the ticker feed is down (delist/halt/symbol

            # error), fall back to the exchange position's mark price so the

            # leveraged position keeps its liq protection and the daily-loss

            # killswitch keeps seeing a real drawdown instead of a stale value.

            exit_quote_timing = None
            curr = self._fallback_mark_price(symbol_full)

        if not math.isfinite(curr) or curr <= 0:

            self._note_price_unavailable(sym)

            return

        self._clear_price_unavailable(sym)



        pos_type = d["position_type"]

        lev = FuturesExitsMixin._safe_positive_float(

            d.get("leverage"),

            FuturesExitsMixin._safe_positive_float(self.C("LEVERAGE", 3), 3.0),

        )

        margin = FuturesExitsMixin._safe_positive_float(

            d.get("invested_usdt"), 0.0)

        entry = FuturesExitsMixin._safe_positive_price(d.get("buy"))



        # Guard: a corrupted/zero entry price would cause a ZeroDivisionError

        # in calc_unrealized_pnl (divides by entry). This can happen if a

        # state row was written before the fill price came back, or after a

        # partial DB write. Skip this monitor tick rather than crashing the

        # whole monitor thread for this position.

        if entry <= 0:

            log_event(

                f"Monitor: {sym} has invalid entry price ({entry}) - "

                f"skipping tick, will retry next cycle", "WARN"

            )

            return



        # Sanity: heal margin if broken (defensive)

        if margin <= 0:

            try:

                from bot_utils import futures_contract_size_or_none
                from trading.futures_partial_exit_policy import sim_entry_contract_size



                # contract_size-aware: _amt is in CONTRACTS, so notional =

                # amount * contract_size * price (required for contract_size!=1

                # coins, else the healed margin feeds the full-close PnL wrong).

                repaired_margin = FuturesExitsMixin._reconstructed_margin_usdt(

                    amount=d.get("amount"),

                    contract_size=sim_entry_contract_size(self, d) or futures_contract_size_or_none(

                        self.ex, f"{sym}/USDT:USDT"

                    ),

                    entry_price=entry,

                    leverage=lev,

                )

                if repaired_margin is not None:

                    margin = round(repaired_margin, 4)

            except Exception:

                pass

        if margin <= 0:

            log_event(

                f"Monitor: {sym} has invalid margin - skipping tick, "

                f"will retry next cycle", "WARN"

            )

            return

        if FuturesExitsMixin._safe_positive_float(

                d.get("invested_usdt"), 0.0) != margin:

            d["invested_usdt"] = margin

            try:

                update_many_if_current(

                    self.state, sym, {"invested_usdt": margin}, d

                )

            except Exception as e:

                self._log_error(f"futures margin repair {sym}", e)



        # Liquidation price: exchange-reported > local approximation.

        # Feed the exchange's ACTUAL maintenance-margin tier into the

        # approximation instead of the flat 0.01 default: a higher MM moves the

        # liq price closer to entry (conservative), so the buffer trigger fires

        # earlier rather than too late.

        mm_rate = get_maintenance_margin_rate(self.ex, symbol_full)

        if not self.simulation:

            # Throttle the exchange-liq API call; between refreshes use the

            # cached liquidation_price (or a local estimate if none stored yet).

            interval = FuturesExitsMixin._safe_positive_float(

                getattr(self, "LIQ_REFRESH_INTERVAL_SEC", 90.0), 90.0)

            if not _liq_refresh_active(self, sym, d, interval):

                now_ts = time.time()

                exch_liq = get_exchange_liq_price(

                    self.ex,

                    symbol_full,

                    expected_position_side=pos_type,

                )

                upd = {"liq_next_check_at": now_ts + interval}

                if exch_liq > 0:

                    liq_price = exch_liq

                    upd["liquidation_price"] = exch_liq

                else:

                    liq_price = FuturesExitsMixin._safe_positive_float(

                        d.get("liquidation_price"),

                        calc_liquidation_price(entry, lev, pos_type, mm_rate))

                update_many_if_current(self.state, sym, upd, d)

            else:

                liq_price = FuturesExitsMixin._safe_positive_float(

                    d.get("liquidation_price"),

                    calc_liquidation_price(entry, lev, pos_type, mm_rate))

        else:

            liq_price = FuturesExitsMixin._safe_positive_float(

                d.get("liquidation_price"),

                calc_liquidation_price(entry, lev, pos_type, mm_rate))



        pnl_usdt, pnl_pct_margin = calc_unrealized_pnl(entry, curr, margin, lev, pos_type)

        move_pct = price_move_pct(entry, curr, pos_type)

        liq_dist = distance_to_liquidation_pct(curr, liq_price, pos_type)

        telemetry = {}

        try:

            prev_max_pct = FuturesExitsMixin._safe_finite_float(

                d.get("max_profit_pct"), move_pct)

        except (TypeError, ValueError):

            prev_max_pct = move_pct

        try:

            prev_min_pct = FuturesExitsMixin._safe_finite_float(

                d.get("min_profit_pct"), move_pct)

        except (TypeError, ValueError):

            prev_min_pct = move_pct

        try:

            prev_max_usdt = FuturesExitsMixin._safe_finite_float(

                d.get("max_profit_usdt"), pnl_usdt)

        except (TypeError, ValueError):

            prev_max_usdt = pnl_usdt

        try:

            prev_min_usdt = FuturesExitsMixin._safe_finite_float(

                d.get("min_profit_usdt"), pnl_usdt)

        except (TypeError, ValueError):

            prev_min_usdt = pnl_usdt

        if "max_profit_pct" not in d or move_pct > prev_max_pct:

            telemetry["max_profit_pct"] = move_pct

        if "min_profit_pct" not in d or move_pct < prev_min_pct:

            telemetry["min_profit_pct"] = move_pct

        if "max_profit_usdt" not in d or pnl_usdt > prev_max_usdt:

            telemetry["max_profit_usdt"] = pnl_usdt

        if "min_profit_usdt" not in d or pnl_usdt < prev_min_usdt:

            telemetry["min_profit_usdt"] = pnl_usdt

        if telemetry:

            update_many_if_current(self.state, sym, telemetry, d)

            d.update(telemetry)



        FuturesExitsMixin._record_futures_exit_shadow(

            self,

            sym,

            d,

            move_pct=move_pct,

            mfe_pct=FuturesExitsMixin._safe_finite_float(

                d.get("max_profit_pct"), move_pct),

            mae_pct=FuturesExitsMixin._safe_finite_float(

                d.get("min_profit_pct"), move_pct),

        )



        # Update highest favorable move

        highest = FuturesExitsMixin._safe_positive_float(

            d.get("highest"), entry)

        if is_new_high(curr, highest, pos_type):

            update_many_if_current(

                self.state, sym, {"highest": curr}, d

            )

            highest = curr



        # Stash last_price for emergency-close fallback

        update_many_if_current(

            self.state, sym, {"last_price": curr}, d

        )



        # ``_maybe_persist_funding_for_all`` already runs once per monitor

        # tick and refreshes funding_paid for every open position whose

  # ``funding_next_check_at`` deadline has passed  no per-position call

        # needed here.



        # Dashboard state

        try:

            upsert_futures_state(

                symbol=sym, bot_name=self.BOT_NAME, mode_is_sim=self.simulation,

                position_type=pos_type,

                entry_price=entry, current_price=curr,

                leverage=lev, margin_usdt=margin,

                position_size_usdt=margin * lev,

                unrealized_pnl=pnl_usdt, unrealized_pct=pnl_pct_margin,

                liquidation_price=liq_price, liq_distance_pct=liq_dist,

                funding_paid=d.get("funding_paid", 0.0),

                opened_at=d["buy_time"], entry_id=d.get("entry_id")

            )

        except Exception as exc:

            self._log_error(f"futures dashboard state {sym}", exc)



  #  Breakeven activation 

        be_trigger = FuturesExitsMixin._safe_finite_float(

            self.C("BREAKEVEN_TRIGGER", 0), 0.0)

        safe_be_price = None

        if be_trigger > 0 and not d.get("be_active", False) and move_pct >= be_trigger:

            safe_be_price = fee_buffered_breakeven(entry, pos_type, fee_buffer=0.003)

        from bot_utils.trade_state import persist_breakeven_transition



        try:

            persisted_be = persist_breakeven_transition(self, sym, d, safe_be_price)

        except Exception:

            # Keep evaluating existing protective exits while durability retries

            # remain pending; a storage/registry exception is not a price gap.

            persisted_be = False

        if persisted_be is True:

            log_event(

                f"BREAKEVEN activated: {sym} ({pos_type}) @ "

                f"+{move_pct:.2f}% - SL at {d['be_price']:.6f} "

                f"(entry {entry:.6f} +0.3% fee buffer)",

                "INFO"

            )

        elif persisted_be is False:

            log_event(

                f"{sym}: BREAKEVEN activation is not durable; "

                "protective transition deferred",

                "ERROR",

            )



  #  Decide exit 

        sell_trigger, reason = self._evaluate_futures_exit(

            sym, d, curr, move_pct, highest, entry, liq_price, liq_dist, lev, pos_type

        )



  #  Partial TP (only if no exit fired) 

        activation = FuturesExitsMixin._safe_finite_float(

            self.C("ACTIVATION_PROFIT"), 0.0)

        partial_block_active = _partial_tp_block_active(self, sym, d)

        pending_partial_intent = _has_futures_partial_exit_intent(d)
        from trading.position_activity import MEXC_TERMINAL_PARTIAL_FILL
        terminal_partial_for_exit = sell_trigger and type(d.get(MEXC_TERMINAL_PARTIAL_FILL)) is dict

        if (

            not protection_only and ((pending_partial_intent and not terminal_partial_for_exit)

            or (

                not sell_trigger

                and activation > 0.0

                and not d.get("partial_sold")

                and not partial_block_active

                and move_pct >= activation

            ))

        ):

            from core.symbol_locks import close_lock

            partial_path_taken = False

            with close_lock(sym, bot_name=self.BOT_NAME) as got:

                if not got or not self.state.has(sym):

                    return

                live = self.state.get(sym) or d

                if not same_position_generation(live, d) and live != d:

                    return

                if FuturesExitsMixin._claim_conflict_blocks_monitor(

                    self, sym, live

                ):

                    return

                live_pending_partial = _has_futures_partial_exit_intent(live)

                live_partial_block_active = _partial_tp_block_active(

                    self, sym, live

                )

                if (live_pending_partial and not (sell_trigger and type(live.get(MEXC_TERMINAL_PARTIAL_FILL)) is dict)) or (

                    not sell_trigger

                    and activation > 0.0

                    and not live.get("partial_sold")

                    and not live_partial_block_active

                    and move_pct >= activation

                ):

                    self._execute_partial_tp(

                        sym,

                        live,

                        curr,

                        move_pct,

                        pnl_pct_margin,

                        entry,

                        liq_price,

                        margin,

                        lev,

                        pos_type,

                    )

                    partial_path_taken = True

            if partial_path_taken:

                return



        if sell_trigger:

            # Serialize the flatten against the reconcile-thread offline-close

            # (same per-symbol lock) so it can't be double-booked as a phantom

  # offline-close. Skip on contention  retried next monitor tick.

            from core.symbol_locks import close_lock

            with close_lock(sym, bot_name=self.BOT_NAME) as got:

                if not got or not self.state.has(sym):

                    return

                live = self.state.get(sym) or d

                if not same_position_generation(live, d) and live != d:

                    return

                if FuturesExitsMixin._claim_conflict_blocks_monitor(

                    self, sym, live

                ):

                    return

                if (_has_futures_partial_exit_intent(live)
                        and type(live.get(MEXC_TERMINAL_PARTIAL_FILL)) is not dict):

                    self._execute_partial_tp(

                        sym,

                        live,

                        curr,

                        move_pct,

                        pnl_pct_margin,

                        entry,

                        liq_price,

                        margin,

                        lev,

                        pos_type,

                    )

                    return

                live_pos_type = live.get("position_type")

                if live_pos_type not in {"LONG", "SHORT"}:

                    log_event(

                        f"{sym}: full close blocked by invalid live position side",

                        "ERROR",

                    )

                    return

                live_entry = FuturesExitsMixin._safe_positive_price(

                    live.get("buy")

                )

                live_lev = FuturesExitsMixin._safe_positive_float(

                    live.get("leverage"), 0.0

                )

                live_margin = FuturesExitsMixin._safe_positive_float(

                    live.get("invested_usdt"), 0.0

                )

                if live_entry <= 0 or live_lev <= 0 or live_margin <= 0:

                    log_event(

                        f"{sym}: full close blocked by invalid live accounting "

                        "basis",

                        "ERROR",

                    )

                    return

                live_move_pct = price_move_pct(

                    live_entry, curr, live_pos_type

                )

                live_pnl_usdt, _ = calc_unrealized_pnl(

                    live_entry,

                    curr,

                    live_margin,

                    live_lev,

                    live_pos_type,

                )

                live_liq_price = FuturesExitsMixin._safe_positive_float(

                    live.get("liquidation_price"),

                    calc_liquidation_price(

                        live_entry, live_lev, live_pos_type, mm_rate

                    ),

                )

                live_liq_dist = distance_to_liquidation_pct(

                    curr, live_liq_price, live_pos_type

                )

                live_highest = FuturesExitsMixin._safe_positive_float(

                    live.get("highest"), live_entry

                )

                live_sell_trigger, live_reason = self._evaluate_futures_exit(

                    sym,

                    live,

                    curr,

                    live_move_pct,

                    live_highest,

                    live_entry,

                    live_liq_price,

                    live_liq_dist,

                    live_lev,

                    live_pos_type,

                )

                if not live_sell_trigger:

                    return

                live = FuturesExitsMixin._prepare_peak_trail_decision(

                    self, sym, live, reason=live_reason,

                    decision_price=curr, decision_move_pct=live_move_pct,

                    mfe_pct=FuturesExitsMixin._safe_finite_float(

                        live.get("max_profit_pct"), live_move_pct),

                )

                self._execute_full_close(

                    sym,

                    live,

                    curr,

                    live_move_pct,

                    live_pnl_usdt,

                    live_entry,

                    live_liq_price,

                    live_margin,

                    live_lev,

                    live_pos_type,

                    live_reason,

                )



  #  Exit evaluation (pure decision) 



    def _evaluate_futures_exit(self, sym, d, curr, move_pct, highest, entry,

                                 liq_price, liq_dist, lev, pos_type):

        """Decide whether to close. Returns (should_close, reason).



        Priority:

          1. Previously verified partial full-close retry

          2. Liquidation buffer consumed  "Liq protection"

          3. Breakeven stop (when be_active)

          4. (Partial TP handled by caller)

          5. Pre-activation peak giveback (FUTURES only, before first partial)

          6. Age-gated MFE fallback (owned FUTURES positions only)

          7. Trailing or SL  depends on partial_sold state



  ``sym`` is passed explicitly (the trades dict has no "symbol" field 

        sym is the outer key) so the ``initial_liq_distance`` heal-write

        targets the right row.

        """

        from core.logger import log_event



        # A verified fragment from a previous full-close attempt commits the

        # position to flattening. Do not let a price rebound cancel the retry.

        pending_filled = FuturesExitsMixin._safe_nonnegative_amount(

            d.get("pending_close_filled_amount"))

        if pending_filled > 0.0 or _has_unresolved_futures_full_exit(self, d):

            pending_reason = str(d.get("pending_close_reason") or "").strip()

            return True, pending_reason or "Pending Full Close Retry"



  #  1. Liquidation protection (highest priority) 

        initial_liq_dist = FuturesExitsMixin._safe_positive_float(

            d.get("initial_liq_distance"), 0.0)

        if initial_liq_dist <= 0:

            initial_liq_dist = max(1.0, 100.0 / max(1.0, lev))

            try:

                _persist_futures_initial_liq_distance(

                    self.state, sym, d, initial_liq_dist

                )

            except Exception:

                pass



        consumed = liq_buffer_consumed_pct(initial_liq_dist, liq_dist)

        panic_threshold = 100.0 - safe_liq_safety_pct(

            self.C("LIQ_SAFETY_PCT", 25.0), 25.0

        )

        if consumed >= panic_threshold:

            log_event(

                f"EMERGENCY: Liquidation buffer "

                f"{consumed:.0f}% consumed (current dist {liq_dist:.1f}%, "

                f"initial {initial_liq_dist:.1f}%) - closing!",

                "WARN"

            )

            return True, (f"Liq protection ({liq_dist:.1f}% left, "

                          f"{consumed:.0f}% buffer consumed)")



  #  2. Breakeven stop (when be_active) 

        if d.get("be_active"):

            be_price = FuturesExitsMixin._safe_positive_float(

                d.get("be_price"), entry)

            if breakeven_stop_hit(curr, be_price, pos_type):

                return True, "Breakeven-Stop"



        # Protect a proven favorable move before the regular partial-TP arms.

        # This is deliberately FUTURES-only: CROSS shares this class but has a

        # separate portfolio exit model, while FUTREND owns an independent

        # pre-activation giveback implementation.

        if (str(getattr(self, "BOT_NAME", "")).upper() == "FUTURES"

                and not d.get("partial_sold")

                and not d.get("break_even")):

            from trading.futures_peak_trail import (

                PEAK_TRAIL_EXIT_REASON,

                peak_trail_hit,

                validate_peak_trail_config,

            )



            peak_config, peak_error = validate_peak_trail_config(

                enabled=self.C(

                    "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED", True),

                activation_mfe_pct=self.C(

                    "PRE_ACTIVATION_MIN_MFE_PCT", 1.5),

                giveback_pct=self.C(

                    "PRE_ACTIVATION_GIVEBACK_PCT", 0.75),

            )

            if peak_error:

                boot_cfg = getattr(self, "cfg", None)

                required_boot_keys = (

                    "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED",

                    "PRE_ACTIVATION_MIN_MFE_PCT",

                    "PRE_ACTIVATION_GIVEBACK_PCT",

                )

                if (

                    isinstance(boot_cfg, dict)

                    and all(key in boot_cfg for key in required_boot_keys)

                ):

                    peak_config, _boot_error = validate_peak_trail_config(

                        enabled=boot_cfg[

                            "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED"

                        ],

                        activation_mfe_pct=boot_cfg[

                            "PRE_ACTIVATION_MIN_MFE_PCT"

                        ],

                        giveback_pct=boot_cfg[

                            "PRE_ACTIVATION_GIVEBACK_PCT"

                        ],

                    )

                else:

                    peak_config = None

                if getattr(self, "_peak_trail_config_warning", "") != peak_error:

                    self._peak_trail_config_warning = peak_error

                    fallback_action = (

                        "using validated boot config"

                        if peak_config is not None

                        else "protection ignored"

                    )

                    log_event(

                        f"[FUTURES] invalid live peak trail config; "

                        f"{fallback_action}: {peak_error}",

                        "WARN",

                    )

            else:

                self._peak_trail_config_warning = ""

            if peak_config is not None:

                mfe_pct = FuturesExitsMixin._safe_finite_float(

                    d.get("max_profit_pct"), move_pct)

                if peak_trail_hit(

                        move_pct=move_pct, mfe_pct=mfe_pct,

                        config=peak_config):

                    return True, PEAK_TRAIL_EXIT_REASON



        # Cut a failed favorable excursion only after enough observation time.

        # Adopted positions have incomplete path history and an adoption-time

        # timestamp, so they are intentionally outside this rule.

        if (str(getattr(self, "BOT_NAME", "")).upper() == "FUTURES"

                and not d.get("partial_sold")

                and not d.get("break_even")

                and not d.get("adopted")):

            from trading.futures_mfe_fallback import (

                MFE_FALLBACK_EXIT_REASON,

                mfe_fallback_hit,

                validate_mfe_fallback_config,

            )



            fallback_config, fallback_error = validate_mfe_fallback_config(

                enabled=self.C("MFE_FALLBACK_STOP_ENABLED", True),

                min_age_minutes=self.C(

                    "MFE_FALLBACK_MIN_AGE_MINUTES", 45.0),

                min_mfe_pct=self.C("MFE_FALLBACK_MIN_MFE_PCT", 0.8),

                exit_move_pct=self.C("MFE_FALLBACK_EXIT_MOVE_PCT", -1.5),

                initial_stop_loss_pct=safe_stop_loss_pct(

                    self.C("INITIAL_STOP_LOSS", -4.0),

                    -4.0,

                    leverage=lev,

                ),

            )

            if fallback_error:

                if (getattr(self, "_mfe_fallback_config_warning", "")

                        != fallback_error):

                    self._mfe_fallback_config_warning = fallback_error

                    log_event(

                        f"[FUTURES] MFE fallback config ignored: "

                        f"{fallback_error}",

                        "WARN",

                    )

            else:

                self._mfe_fallback_config_warning = ""

                mfe_pct = FuturesExitsMixin._safe_finite_float(

                    d.get("max_profit_pct"), move_pct)

                if mfe_fallback_hit(

                        buy_time=d.get("buy_time"), move_pct=move_pct,

                        mfe_pct=mfe_pct, config=fallback_config):

                    return True, MFE_FALLBACK_EXIT_REASON



  #  3. Trailing / SL 

        trailing_dist = FuturesExitsMixin._safe_finite_float(

            self.C("TRAILING_DISTANCE"), 0.0)

        post_partial_trailing_dist = FuturesExitsMixin._safe_finite_float(

            self.C("POST_PARTIAL_TRAILING_DISTANCE", trailing_dist),

            trailing_dist)

        activation = FuturesExitsMixin._safe_finite_float(

            self.C("ACTIVATION_PROFIT"), 0.0)

        if (post_partial_trailing_dist <= 0.0

                or (activation > 0.0 and post_partial_trailing_dist >= activation)):

            post_partial_trailing_dist = trailing_dist

        initial_sl = safe_stop_loss_pct(

            self.C("INITIAL_STOP_LOSS", -4.0),

            -4.0,

            leverage=lev,

        )



        if d.get("break_even"):

            # Post-partial-TP: trailing fully armed

            if trailing_stop_hit(curr, highest, post_partial_trailing_dist, pos_type):

                return True, "Trailing Stop"

            be_floor = FuturesExitsMixin._safe_positive_float(

                d.get("be_price"),

                fee_buffered_breakeven(entry, pos_type, fee_buffer=0.003),

            )

            if breakeven_stop_hit(curr, be_floor, pos_type):

                return True, "Break-Even Stop"

        else:

            # Pre-partial. Trailing only after ACTIVATION_PROFIT high-water.

            # Gate on high_prof (peak), not current move_pct, so a position

            # that hits +5% then pulls back to +4% keeps the trailing block

            # active instead of falling through to only INITIAL_STOP_LOSS.

            high_prof = price_move_pct(entry, highest, pos_type)

            if activation > 0.0 and trailing_dist > 0.0 and high_prof >= activation:

                if trailing_stop_hit(curr, highest, trailing_dist, pos_type):

                    return True, "Trailing Stop"

            if not d.get("be_active") and move_pct <= initial_sl:

                return True, "Stop-Loss"



        # Lowest-priority capital-efficiency experiment. Shadow is the default:

        # it records what would have exited without changing position handling.

        from trading.profit_experiments import (

            position_age_minutes,

            time_decay_decision,

        )

        age_minutes = position_age_minutes(d.get("buy_time"))

        if age_minutes is not None:

            decay = time_decay_decision(

                age_minutes=age_minutes,

                max_age_minutes=FuturesExitsMixin._safe_finite_float(

                    self.C("TIME_DECAY_MAX_AGE_MINUTES", 360.0), 360.0

                ),

                mfe_pct=FuturesExitsMixin._safe_finite_float(

                    d.get("max_profit_pct"), move_pct

                ),

                min_mfe_pct=FuturesExitsMixin._safe_finite_float(

                    self.C("TIME_DECAY_MIN_MFE_PCT", 0.5), 0.5

                ),

                mode=str(self.C("TIME_DECAY_MODE", "shadow") or "shadow").lower(),

            )

            shadow_identity = str(

                d.get("entry_id")

                or d.get("buy_time")

                or d.get("buy")

                or "unknown"

            )[:192]

            shadow_key = f"{str(sym)[:64]}:{shadow_identity}"

            shadow_cache = getattr(

                self, "_time_decay_shadow_log_cache", None

            )

            if not isinstance(shadow_cache, dict):

                shadow_cache = {}

                self._time_decay_shadow_log_cache = shadow_cache

            shadow_seen = bool(

                d.get("time_decay_shadow_seen")

                or shadow_key in shadow_cache

            )

            should_log_decay = bool(

                decay.shadow_should_exit

                and (

                    decay.should_exit

                    or not shadow_seen

                )

            )

            shadow_logged = False

            if should_log_decay:

                try:

                    from core.logger import log_struct



                    log_struct(

                        "time_decay_decision",

                        bot=self.BOT_NAME,

                        symbol=sym,

                        mode=str(self.C("TIME_DECAY_MODE", "shadow")),

                        age_minutes=age_minutes,

                        mfe_pct=d.get("max_profit_pct"),

                        enforced=decay.should_exit,

                        emission_reason=(

                            "enforced"

                            if decay.should_exit

                            else "first_shadow_candidate"

                        ),

                    )

                    shadow_logged = True

                except Exception:

                    pass

            if shadow_logged and not decay.should_exit:

                shadow_cache.pop(shadow_key, None)

                shadow_cache[shadow_key] = True

                while len(shadow_cache) > 128:

                    shadow_cache.pop(next(iter(shadow_cache)))

                d["time_decay_shadow_seen"] = True

                try:

                    if callable(getattr(self.state, "update_many", None)):

                        from bot_utils.trade_state import update_many_if_current



                        update_many_if_current(

                            self.state,

                            sym,

                            {"time_decay_shadow_seen": True},

                            d,

                        )

                    else:

                        self.state.update(

                            sym, "time_decay_shadow_seen", True

                        )

                except Exception:  # noqa: BLE001 -- telemetry must not block exits

                    self._time_decay_shadow_persist_failed = True

            if decay.should_exit:

                return True, "Time Decay"



        return False, ""



  #  Partial TP 



    def _get_contract_size(self, symbol_full: str) -> float:

        """Contract size from CCXT market metadata (1.0 default).



  Thin wrapper over ``bot_utils.futures_contract_size``  single source of

        truth so the open/exit/reconcile paths all read the size identically

        (incl. the ``info.contractSize`` fallback for markets that only expose

        it there).

        """

        from bot_utils import futures_contract_size

        return futures_contract_size(self.ex, symbol_full)



    def _execute_partial_tp(self, sym, d, curr, move_pct, pnl_pct_margin, entry, liq_price, margin, lev, pos_type, *, services=None) -> bool:
        from trading import futures_partial_exit_policy as _policy
        from trading.original_runtime_capture import invoke_original
        return invoke_original(self, 'private_partial_tp',
                               lambda: {'symbol': f'{sym}/USDT:USDT', 'row': d, 'curr': curr,
                                        'move_pct': move_pct, 'pnl_pct_margin': pnl_pct_margin,
                                        'entry': entry, 'liq_price': liq_price, 'margin': margin,
                                        'lev': lev, 'pos_type': pos_type},
                               _policy.execute_futures_partial_tp,
                               (self, sym, d, curr, move_pct, pnl_pct_margin, entry, liq_price, margin, lev, pos_type),
                               {'services': services})


    def _block_close_fragment_recovery(

        self,

        sym: str,

        log_event,

        detail: str,

    ) -> None:

        blocked = getattr(self, "_close_fragment_recovery_blocked", None)

        if not isinstance(blocked, set):

            blocked = set()

            self._close_fragment_recovery_blocked = blocked

        blocked.add(sym)

        log_event(

            f"{sym}: verified close fragment was not durable ({detail}); "

            f"further close attempts are blocked until restart reconciliation",

            "ERROR",

        )



    def _persist_close_fragment(

        self,

        sym: str,

        fields: dict,

        log_event,

        *,

        expected_row=None,

    ) -> bool:

        from bot_utils.state_persist import _valid_buy_time
        from bot_utils.trade_state import _position_generation_key, update_many_if_current

        getter = getattr(self.state, "get", None)
        buy_time = expected_row.get("buy_time") if expected_row is not None else None
        opening_guard = {"expected_fields": {"buy_time": buy_time}} if buy_time else {}
        retained_client_id = fields.get(_FULL_EXIT_CLIENT_ID)
        if retained_client_id is not None:
            opening_guard.setdefault("expected_fields", {})[_FULL_EXIT_CLIENT_ID] = retained_client_id
        if "cross_disaster_close_chain_v1" in fields:
            if not buy_time:
                return False
            # Also bind absence of an earlier fragment or chain in the first write.
            opening_guard["require_unchanged_row"] = True

        def read_opening():
            # True is the observed opening, False is a proven replacement or
            # absence, and None means the read cannot distinguish the opening.
            if expected_row is None or not callable(getter):
                return True, None
            live = getter(sym)
            if live is None:
                return False, None
            if not isinstance(live, dict):
                return None, None
            if retained_client_id is not None and live.get(_FULL_EXIT_CLIENT_ID) != retained_client_id:
                return False, live
            if live == expected_row or live == {**expected_row, **fields}:
                return True, live
            current_generation = _position_generation_key(live)
            expected_generation = _position_generation_key(expected_row)
            if current_generation is None or expected_generation is None:
                return None, live
            if current_generation != expected_generation:
                return False, live
            live_time = live.get("buy_time")
            if live_time == buy_time:
                return True, live
            if _valid_buy_time(live_time) and _valid_buy_time(buy_time):
                return False, live
            return None, live

        try:
            same_opening, _ = read_opening()
            if same_opening is False:
                return False
            if same_opening is None:
                raise ValueError("close fragment opening unavailable")
            if expected_row is None:
                persisted = self.state.update_many(sym, fields)
            elif getattr(self, "BOT_NAME", None) == "CROSS":
                from trading.original_cross_state_capture import invoke_original_cross_full_exit_fragment_update

                persisted = invoke_original_cross_full_exit_fragment_update(
                    self, update_many_if_current, self.state, sym, fields, expected_row,
                    **opening_guard,
                )
            else:
                persisted = update_many_if_current(
                    self.state, sym, fields, expected_row, **opening_guard,
                )

            same_opening, live = read_opening()
            if same_opening is False:
                return False
            if persisted is not None and persisted is not True:
                failure = "state persistence returned non-success"
            elif same_opening is None or (live is not None and any(
                    key not in live or live[key] != value for key, value in fields.items())):
                failure = "state readback differs"
            else:
                failure = None
        except Exception as exc:
            failure = type(exc).__name__
            self._log_error(f"persist close fragment {sym}", exc)
            try:
                same_opening, _ = read_opening()
            except Exception as read_error:
                same_opening = None
                self._log_error(f"read close fragment opening {sym}", read_error)
            if same_opening is False:
                return False

        if failure is not None:
            FuturesExitsMixin._block_close_fragment_recovery(self, sym, log_event, failure)
            return False
        blocked = getattr(self, "_close_fragment_recovery_blocked", None)
        if isinstance(blocked, set):
            blocked.discard(sym)
        return True

  #  Full close 



    def _execute_full_close(self, sym, d, curr, move_pct, pnl_usdt,

                              entry, liq_price, margin, lev, pos_type,

                              reason, *, scoped_order_id=None, shutdown_close=False) -> float | None:

        """Close the remaining position via reduce-only market order.



        Verifies via fetch_positions that contracts==0 before removing

  local state  without this, IOC partial fills leave ghost

        positions on the exchange.

        """

        from core.logger import log_event, log_sell, send_telegram, save_trade, log_struct

        from core.database import save_trade_db

        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
        from bot_utils.trade_state import same_position_generation

        from trading.risk_manager import analyze_and_adapt

        from bot_utils import (fetch_or_estimate_funding,

                                 is_no_position_error,

                                 verify_position_closed)



        if self.simulation and (d.get("accounting_pending") or d.get("accounting_already_booked")
                                or d.get("verified_flat_pending_accounting")):
            return

        close_started_mono = time.monotonic()

        symbol_full = f"{sym}/USDT:USDT"

        blocked_fragments = getattr(

            self, "_close_fragment_recovery_blocked", None

        )

        if isinstance(blocked_fragments, set) and sym in blocked_fragments:

            log_event(

                f"{sym}: close blocked pending restart reconciliation of an "

                f"undurable verified fill fragment",

                "ERROR",

            )

            return

        if not self.simulation:

            getter = getattr(self.state, "get", None)

            current = getter(sym) if callable(getter) else d

            if self.BOT_NAME == "FUTURES" and same_position_generation(current, d):
                from trading.futures_partial_exit_policy import full_exit_reason

                reason = full_exit_reason(current) or reason

            if (

                _has_futures_partial_exit_intent(d)

                or _has_futures_partial_exit_intent(current)

            ):

                if (scoped_order_id is not None or not same_position_generation(current, d)
                        or current.get('buy_time') != d.get('buy_time')
                        or current.get('position_type') != pos_type or d.get('position_type') != pos_type
                        or not _carry_mexc_terminal_partial_into_full_close(self, sym, current, symbol_full, pos_type, reason)):
                    log_event(f"{sym}: pending partial exit must recover before full close", "WARN")
                    return
                d.update(current)

        if scoped_order_id is not None and not d.get(_FULL_EXIT_CLIENT_ID):
            return
        if (d.get("verified_flat_pending_accounting") and scoped_order_id is None

                and not _has_unresolved_futures_full_exit(self, d)):

            log_event(

                f"{sym}: position already verified flat; waiting for "

                f"reconcile/offline accounting",

                "WARN",

            )

            return

        if not self.simulation:

            try:

                from bot_utils.close_fragments import pending_close_values

                pending_close_values(d)

            except Exception as fragment_error:

                FuturesExitsMixin._block_close_fragment_recovery(

                    self,

                    sym,

                    log_event,

                    type(fragment_error).__name__,

                )

                self._log_error(

                    f"read durable close fragment {sym}", fragment_error

                )

                return

        fill_price = curr
        exit_quote = None
        if self.simulation and getattr(self, "_futures_sim_close_build", None) is not None:
            try:
                from trading.futures_sim_close_build import capture_futures_sim_exit_quote

                exit_quote = capture_futures_sim_exit_quote(self, d, fill_price, is_partial=False)
            except Exception:
                pass  # Optional market evidence cannot veto an exit.

        close_fee = 0.0

        fill_price_known = False

        raw_amount = FuturesExitsMixin._safe_nonnegative_amount(

            d.get("amount", 0))

        if raw_amount <= 0:

            log_event(

                f"{sym}: close skipped, invalid state amount "

                f"({d.get('amount')!r})",

                "ERROR",

            )

            return

        contract_size = (FuturesExitsMixin._safe_positive_float(d.get("entry_contract_size"), 0.0)
                         or FuturesExitsMixin._safe_positive_float(d.get("contract_size"), 0.0))
        if not contract_size:
            contract_size = FuturesExitsMixin._safe_positive_float(self._get_contract_size(symbol_full), 0.0)

        exch_oid = None  # real order id - unique trade-dedup key

        margin_mode = str(d.get("margin_mode") or self.C("MARGIN_MODE", "isolated") or "isolated").lower()



        if self.simulation:

            if raw_amount > 0 and fill_price > 0:

                from bot_utils.fee_math import taker_fee_rate

                if contract_size > 0:

                    close_fee = (raw_amount * contract_size * fill_price

                                 * taker_fee_rate(self.ex, symbol_full))



        if not self.simulation:

            order = None

            close_amount = raw_amount

            full_exit_order_terminal = False

            try:

                close_side = "sell" if pos_type == "LONG" else "buy"

                try:

                    from bot_utils.close_fragments import pending_close_values



                    fragment = pending_close_values(d)

                except Exception:

                    fragment = (0.0, 0.0, 0.0, None)

                prior_filled = fragment[0]

                complete_durable_fill = _has_complete_futures_close_fragment(

                    self, d, raw_amount, fragment,

                )

                if not complete_durable_fill:

                    intent_amount = d.get(_FULL_EXIT_AMOUNT) if (

                        self.BOT_NAME == "FUTURES" and d.get(_FULL_EXIT_CLIENT_ID)

                    ) else None

                    requested_residual = (

                        FuturesExitsMixin._safe_positive_float(intent_amount, 0.0)

                        if intent_amount is not None else max(0.0, raw_amount - prior_filled)

                    )

                    try:

                        from config.exchange_config import safe_amount_to_precision

                        rounded_amount = (

                            requested_residual if intent_amount is not None else

                            FuturesExitsMixin._precision_amount_or_none(

                                safe_amount_to_precision(self.ex, symbol_full, requested_residual)

                            )

                        )

                        if rounded_amount is None:

                            log_event(

                                f"{sym}: close skipped, invalid precision amount",

                                "ERROR",

                            )

                            return

                        close_amount = (

                            rounded_amount

                            if rounded_amount > 0

                            else requested_residual

                        )

                    except Exception:

                        close_amount = requested_residual

                    if close_amount <= 0:

                        log_event(

                            f"{sym}: no unaccounted residual remains for a new "

                            "full-close order",

                            "WARN",

                        )

                        return

                    (

                        order,

                        close_amount,

                        full_exit_order_terminal,

                    ) = _recover_or_submit_futures_full_exit(

                        self,

                        sym,

                        d,

                        symbol_full=symbol_full,

                        requested_amount=close_amount,

                        position_side=pos_type,

                        close_side=close_side,

                        margin_mode=margin_mode,

                        leverage=max(1, int(math.ceil(lev))),

                        action_label=f"close {sym}",

                        log_event=log_event,

                        log_struct=log_struct,
                        original_reason=reason,
                        **({"shutdown_close": True} if shutdown_close else {}),

                    )

                    if order is None:

                        return

                    exch_oid = (

                        order_id_text_or_none(order.get("id"))

                        or order_id_text_or_none(order.get("orderId"))

                    )
                    if scoped_order_id is not None:
                        from bot_utils.futures_order import _explicit_client_order_ids, _explicit_order_ids
                        from core.futures_bot_reconcile import _trade_reduce_only_evidence

                        if (_explicit_order_ids(order) != {scoped_order_id}
                                or _explicit_client_order_ids(order) != {d[_FULL_EXIT_CLIENT_ID]}
                                or _trade_reduce_only_evidence(order) != (True, True)):
                            return

                    try:

                        from bot_utils.futures_exits import _resolve_fill_price

                        fill_price, _fill_src = _resolve_fill_price(

                            self.ex,

                            symbol_full,

                            order,

                            fill_price,

                            log_event,

                            expected_side=close_side,

                            expected_position_side=pos_type,

                            expected_client_id=d.get(_FULL_EXIT_CLIENT_ID),

                            expected_amount=close_amount,

                            contract_size=contract_size or None,

                        )

                        fill_price_known = _fill_src in {"order", "fetch_order", "trades"}

                    except Exception:

                        fill_price_known = False

                    close_fee = 0.0

            except Exception as e:

                if is_no_position_error(e):

                    pending_oid = d.get("pending_close_order_id")

                    if _has_unresolved_futures_full_exit(self, d) and pending_oid:

                        return

                    if not pending_oid:

                        try:

                            closed, remaining = verify_position_closed(

                                self.ex,

                                symbol_full,

                                expected_position_side=pos_type,

                            )

                        except Exception as ve:

                            self._log_error(f"verify-flat-after-no-position {sym}", ve)

                            log_event(

                                f"{sym}: close error looked already-flat but "

                                f"verification failed - keeping state for reconcile",

                                "WARN",

                            )

                            return

                        if closed:

                            _defer_verified_flat_close(

                                self, sym, d, reason, log_event,

                            )

                            log_event(

                                f"{sym}: position already flat on exchange "

                                f"({str(e)[:80]}) - keeping state for "

                                f"reconcile/offline accounting",

                                "WARN",

                            )

                            return

                        log_event(

                            f"{sym}: close error looked already-flat but "

                            f"{remaining:.6f} contracts remain - keeping state "

                            f"for retry",

                            "WARN",

                        )

                        return

                    try:

                        from bot_utils.close_fragments import pending_close_values

                        _amt, _px, _fee, _oid = pending_close_values(d)

                        if _px > 0:

                            fill_price = _px

                        close_fee = _fee

                        if _oid:

                            pending_oid = _oid

                    except Exception:

                        pending_price = FuturesExitsMixin._safe_positive_price(

                            d.get("pending_close_price"))

                        if pending_price > 0:

                            fill_price = pending_price

                        pending_fee = FuturesExitsMixin._safe_finite_float(

                            d.get("pending_close_fee"), None)

                        if pending_fee is not None:

                            close_fee = pending_fee

                    exch_oid = pending_oid or exch_oid

                    log_event(

                        f"{sym}: position no longer exists on exchange "

                        f"({str(e)[:80]}) after our close order - "

                        f"booking pending close.",

                        "WARN"

                    )

                else:

                    log_event(

                        f"Close-order {sym} FAILED: {e} - position remains OPEN",

                        "WARN"

                    )

                    self._log_error(f"Close {sym}", e)

                    return  # leave state, retry next tick



        funding_requires_history = (

            d.get("entry_funding_window_unverified") is True

            or d.get("accounting_pending_funding_unverified") is True

        )

        funding_history_resolved = False

        if not self.simulation:

            if order is None:

                from bot_utils.close_fragments import pending_close_values



                try:

                    closed, _remaining = verify_position_closed(

                        self.ex, symbol_full, expected_position_side=pos_type,

                    )

                    if not closed:

                        return

                    evidence = pending_close_values(d)

                    tolerance = max(1e-12, raw_amount * 1e-9)

                    complete = (

                        abs(evidence[0] - raw_amount) <= tolerance

                        and evidence[1] > 0

                        and not d.get("unpriced_external_partials")

                    )

                except Exception:

                    return

                if not complete:

                    _defer_verified_flat_close(self, sym, d, reason, log_event)

                    return

            else:

                evidence = _verify_full_exit_coverage(

                    self, sym, d, order, symbol_full=symbol_full,

                    close_amount=close_amount, close_price=fill_price,

                    price_known=fill_price_known,

                    order_terminal=full_exit_order_terminal,

                    contract_size=contract_size, position_side=pos_type,

                    reason=reason, log_event=log_event,

                )

                if evidence is None:

                    return

            _amount, fill_price, close_fee, exch_oid = evidence



        if not self.simulation and d.get("entry_price_unverified") is True:

            _defer_verified_flat_close(self, sym, d, reason, log_event)

            return



        if self.simulation and d.get("funding_close_time") is not None:
            # Match the cutoff to the newly valued SIM close before writing its WAL.
            d = dict(d, funding_close_time=None)

        from bot_utils.futures_funding import freeze_funding_close_time

        sell_time = freeze_funding_close_time(
            self.state, sym, d, _utc_now_str(), require_current_opening=True,
        )

        if sell_time is None:

            log_event(f"{sym}: close funding cutoff is not durable; accounting deferred", "ERROR")

            return



        # PnL with real fill + funding + proportional entry fee

        move_pct_real = price_move_pct(entry, fill_price, pos_type) if entry > 0 else move_pct

        peak_decision_at = FuturesExitsMixin._safe_positive_float(

            d.get("peak_trail_decision_at"), 0.0)

        if reason == "Pre-Activation Giveback Stop" and peak_decision_at > 0.0:

            execution_latency_ms = max(

                0.0, (time.time() - peak_decision_at) * 1000.0)

        else:

            execution_latency_ms = max(

                0.0, (time.monotonic() - close_started_mono) * 1000.0)

        pnl_real, _ = (calc_unrealized_pnl(entry, fill_price, margin, lev, pos_type)

                        if entry > 0 and margin > 0 else (pnl_usdt, 0.0))

        # The final fill is excursion evidence too, even if no monitor tick

        # observed this price before close accounting.

        mfe_pct = max(0.0, move_pct_real,

                      FuturesExitsMixin._safe_finite_float(

                          d.get("max_profit_pct"), 0.0))

        peak_decision_price = FuturesExitsMixin._safe_positive_float(

            d.get("peak_trail_decision_price"), curr)

        peak_decision_move_pct = FuturesExitsMixin._safe_finite_float(

            d.get("peak_trail_decision_move_pct"), move_pct)

        peak_decision_mfe_pct = FuturesExitsMixin._safe_finite_float(

            d.get("peak_trail_decision_mfe_pct"), mfe_pct)

        mae_pct = min(0.0, move_pct_real,

                      FuturesExitsMixin._safe_finite_float(

                          d.get("min_profit_pct"), 0.0))

        giveback_pct = max(0.0, mfe_pct - move_pct_real)



        initial_entry_fee = FuturesExitsMixin._safe_finite_float(

            d.get("initial_entry_fee", d.get("fees_paid", 0.0)), 0.0)

        original_amount = FuturesExitsMixin._safe_nonnegative_amount(

            d.get("original_amount", d.get("amount", 0)))

        current_amount = FuturesExitsMixin._safe_nonnegative_amount(

            d.get("amount", 0))

  # Safe helper  defends against the original_amount=0 + partial_sold=True

        # combination (would otherwise double-deduct the entry fee).

        partial_sold = bool(d.get("partial_sold"))

        proportional_entry_fee = safe_proportional_fee(

            initial_entry_fee, current_amount, original_amount,

            partial_sold=partial_sold

        )



        funding_pd = FuturesExitsMixin._safe_finite_float(

            d.get("funding_paid"), 0.0)

        funding_resolution_pending = False

        funding_evidence = None

        funding_resolution = {}

        funding_booked = FuturesExitsMixin._safe_finite_float(

            d.get("funding_booked_on_partials"), 0.0)

        from trading.position_cash_runtime import (
            MEXC_CLOSE_CID_FIELD, is_mexc_whole_position_cash, mexc_whole_close_client_id,
            resolve_mexc_whole_position_cash, is_position_cash_candidate,
            resolve_position_cash_fragment, frozen_position_cash_fragment)
        from bot_utils.futures_funding import has_pending_funding_scope_conflict
        stored_position_cash = (type(d.get("accounting_pending_funding_evidence")) is dict
            and d["accounting_pending_funding_evidence"].get("schema_version") == 2)
        mexc_whole_cash = not self.simulation and is_mexc_whole_position_cash(self.ex, d, bot_name=self.BOT_NAME)
        position_cash_candidate = not self.simulation and not mexc_whole_cash and (
            stored_position_cash or is_position_cash_candidate(d, bot_name=self.BOT_NAME, symbol=sym, contract_size=contract_size))
        mexc_close_cid = mexc_whole_close_client_id(d) if mexc_whole_cash else None
        # Scale by ACTUAL remaining ratio via the safe helper so a corrupted

        # original_amount can't crash the math.

        if not position_cash_candidate and partial_sold and original_amount > 0:

            funding_pd = safe_remaining_funding(

                funding_pd, current_amount, original_amount,

                partial_sold=True, booked_on_partials=funding_booked,

                booked_on_partials_known=(

                    d.get("funding_booked_on_partials_known") is True

                ),

            )

        if position_cash_candidate:
            if (d.get("accounting_pending") is True and d.get("accounting_pending_funding_unverified") is not True
                    and type(d.get("accounting_pending_funding_evidence")) is dict
                    and d["accounting_pending_funding_evidence"].get("schema_version") == 2):
                cash_fragment = frozen_position_cash_fragment(d, bot_name=self.BOT_NAME, symbol=sym,
                    sell_time=sell_time, closed_amount=current_amount, contract_size=contract_size,
                    exchange_order_id=exch_oid)
            else:
                cash_fragment = resolve_position_cash_fragment(self.ex, bot_name=self.BOT_NAME, symbol=sym,
                    row=d, sell_time=sell_time, closed_amount=current_amount, contract_size=contract_size,
                    exchange_order_id=exch_oid)
            funding_resolution_pending = cash_fragment is None
            if cash_fragment is not None:
                funding_pd, funding_evidence = cash_fragment
                funding_history_resolved = True
        elif mexc_whole_cash:
            cash_fragment = resolve_mexc_whole_position_cash(self.ex, bot_name=self.BOT_NAME, symbol=sym,
                row=d, sell_time=sell_time, closed_amount=current_amount, contract_size=contract_size,
                exchange_order_id=exch_oid, close_client_order_id=mexc_close_cid)
            funding_resolution_pending = cash_fragment is None
            if cash_fragment is not None:
                funding_pd, funding_evidence = cash_fragment
                sell_time = funding_evidence['binding']['sell_time']
                funding_history_resolved = True
        elif not self.simulation and has_pending_funding_scope_conflict(d):
            funding_evidence = d["accounting_pending_funding_evidence"]
            funding_resolution_pending = True
        elif not self.simulation:
            try:
                notional = margin * lev if margin > 0 else 0.0

                if partial_sold and current_amount > 0 and original_amount > 0:

                    remaining_ratio = current_amount / original_amount

                    if 0 < remaining_ratio < 1:

                        notional = notional / remaining_ratio

                if funding_requires_history:

                    from bot_utils.futures_funding import fetch_realized_funding



                    realized = fetch_realized_funding(

                        self.ex,

                        symbol_full,

                        d.get("buy_time"),

                        notional_usdt=notional,

                        until_time_str=sell_time,

                        _history_evidence=funding_resolution,

                        _expected_position_type=pos_type,

                    )

                else:

                    realized = fetch_or_estimate_funding(

                        self.ex, symbol_full, d.get("buy_time"),

                        notional_usdt=notional, pos_type=pos_type,

                        fallback_state_value=(

                            FuturesExitsMixin._safe_finite_float(

                                d.get("funding_paid"), 0.0

                            )

                        ),

                        until_time_str=sell_time,

                        _resolution_evidence=funding_resolution,

                    )

                realized = FuturesExitsMixin._safe_finite_float(realized, None)

                funding_resolution_pending = realized is None

                if funding_requires_history:

                    funding_history_resolved = realized is not None

                if realized is not None:

                    # Safe helper for the realized-funding scaling too

                    if funding_resolution.get("source") == "private_account_payments":

                        from bot_utils.futures_funding import allocate_private_funding_remaining

                        realized = allocate_private_funding_remaining(realized, d)

                        if realized is None:

                            funding_resolution_pending = True

                    elif partial_sold and original_amount > 0:

                        realized = safe_remaining_funding(

                            realized, current_amount, original_amount,

                            partial_sold=True,

                            booked_on_partials=funding_booked,

                            booked_on_partials_known=(

                                d.get("funding_booked_on_partials_known")

                                is True

                            ),

                        )

                    if realized is not None:

                        funding_pd = realized

            except Exception:

                funding_resolution_pending = True

            from bot_utils.futures_funding import live_close_funding_evidence

            funding_evidence = live_close_funding_evidence(

                bot_name=self.BOT_NAME, symbol=sym, row=d, sell_time=sell_time,

                closed_amount=current_amount, contract_size=contract_size,

                booked_cost=funding_pd, resolution=funding_resolution,

                exchange_order_id=exch_oid,

            )

        else:

            from bot_utils.futures_funding import sim_fragment_funding

            funding_pd, funding_evidence = sim_fragment_funding(

                self.ex, bot_name=self.BOT_NAME, symbol=sym, row=d,

                sell_time=sell_time, closed_amount=current_amount,

                contract_size=contract_size, exchange_order_id=exch_oid,

            )



        slice_fees = proportional_entry_fee + close_fee

        profit_usdt = round(pnl_real - slice_fees - funding_pd, 2)

        # Round-trip fee total for the whole trade (Telegram display only).

        lifetime_fees = FuturesExitsMixin._safe_finite_float(

            d.get("fees_paid"), 0.0) + close_fee



        # Persist the exact replay key before accounting. Once a live close is

        # verified flat, local state is the last recoverable source for PnL.

        buy_time = d.get("buy_time", "")

        trade_row = {

            "bot_name": self.BOT_NAME,

            "mode_is_sim": self.simulation,

            "symbol": sym,

            "buy_price": entry,

            "sell_price": fill_price,

            "buy_time": buy_time,

            "sell_time": sell_time,

            "profit_pct": move_pct_real,

            "profit_usdt": profit_usdt,

            "invested_usdt": margin,

            "reason": reason,

            "rsi_15m": d.get("rsi_15m"),

            "rsi_1h": d.get("rsi_1h"),

            "rsi_4h": d.get("rsi_4h"),

            "change_pct": d.get("change_pct"),

            "btc_trend": d.get("btc_trend"),

            "fear_greed": d.get("fear_greed"),

            "is_futures": True,

            "position_type": pos_type,

            "leverage": lev,

            "liquidation_price": liq_price,

            "funding_paid": funding_pd,

            "funding_evidence": funding_evidence,

            "fees_usdt": slice_fees,

            "exchange_order_id": exch_oid,

            "mfe_pct": mfe_pct,

            "mae_pct": mae_pct,

            "giveback_pct": giveback_pct,

            "entry_quality_score": d.get("entry_quality_score"),

            "entry_quality_label": d.get("entry_quality_label"),

            "entry_quality_reasons": d.get("entry_quality_reasons"),

            "entry_id": d.get("entry_id"),

        }

        pending_close = {

            "accounting_pending": True,

            "accounting_pending_reason": reason,

            "accounting_pending_sell_price": fill_price,

            "accounting_pending_sell_time": sell_time,

            "accounting_pending_profit_pct": move_pct_real,

            "accounting_pending_profit_usdt": profit_usdt,

            "accounting_pending_mode_is_sim": self.simulation,

            "accounting_pending_fees_usdt": slice_fees,

            "accounting_pending_funding_paid": funding_pd,

            "accounting_pending_funding_evidence": funding_evidence,

            "accounting_pending_exchange_order_id": exch_oid,

            "accounting_pending_mfe_pct": mfe_pct,

            "accounting_pending_mae_pct": mae_pct,

            "accounting_pending_giveback_pct": giveback_pct,

            "accounting_pending_entry_quality_score": d.get(

                "entry_quality_score"

            ),

            "accounting_pending_entry_quality_label": d.get(

                "entry_quality_label"

            ),

            "accounting_pending_entry_quality_reasons": d.get(

                "entry_quality_reasons"

            ),

        }

        if self.BOT_NAME == "FUTURES" and self.simulation:
            # The close decision can supply a different liquidation estimate
            # from the position row. Replay must send the original SQL value.
            pending_close["accounting_pending_liquidation_price"] = (
                FuturesExitsMixin._safe_finite_float(liq_price, None)
            )

        if funding_resolution_pending:

            pending_close["accounting_pending_funding_unverified"] = True

        elif funding_history_resolved:

            pending_close["entry_funding_window_unverified"] = False

            pending_close["accounting_pending_funding_unverified"] = False

        from trading.cooldown_utils import exit_cooldown_fields

        pending_close.update(exit_cooldown_fields(self, reason, profit_usdt, sell_time))

        if not self.simulation:

            pending_close.update(_futures_full_exit_clear_fields(d))
            if mexc_whole_cash and mexc_close_cid is not None:
                pending_close[MEXC_CLOSE_CID_FIELD] = mexc_close_cid
                if funding_history_resolved:
                    pending_close['funding_close_time'] = sell_time

        from bot_utils.trade_state import update_many_if_current

        try:

            from trading.original_futures_state_capture import invoke_original_futures_state_update

            opening_fields = {"buy_time": d["buy_time"]}
            if d.get("position_type") in ("LONG", "SHORT"):
                opening_fields["position_type"] = d["position_type"]
            pending_persisted = invoke_original_futures_state_update(

                self, 'terminal_wal', update_many_if_current, self.state, sym, pending_close, d,
                expected_fields=opening_fields,

            )

            getter = getattr(self.state, "get", None)

            if pending_persisted and callable(getter):

                current = getter(sym)

                pending_persisted = bool(

                    (

                        same_position_generation(current, d)

                        or current == {**d, **pending_close}

                    )

                    and isinstance(current, dict)
                    and all(current.get(key) == value for key, value in opening_fields.items())

                    and all(

                        current.get(key) == value

                        for key, value in pending_close.items()

                    )

                )

        except Exception as state_err:

            pending_persisted = False

            self._log_error(

                f"futures full accounting write-ahead {sym}", state_err

            )

        if pending_persisted is not None and pending_persisted is not True:

            log_event(

                f"{sym}: verified flat close was not booked because its "

                f"accounting recovery marker was not durable",

                "ERROR",

            )

            FuturesExitsMixin._record_peak_trail_execution(

                self, sym, d, reason=reason,

                decision_price=peak_decision_price, fill_price=fill_price,

                decision_move_pct=peak_decision_move_pct,

                fill_move_pct=move_pct_real,

                mfe_pct=peak_decision_mfe_pct,

                latency_ms=execution_latency_ms,

                profit_usdt=profit_usdt, fees_usdt=slice_fees,

                funding_paid=funding_pd, accounting_saved=False,

                exchange_order_id=exch_oid,

            )

            return

        if funding_resolution_pending:

            log_event(

                f"{sym}: verified flat close kept for accounting recovery "

                "because exact funding history is unavailable",

                "ERROR",

            )

            return

        accounting_ok = False

        try:

            if pending_persisted is True and getattr(self, "_futures_sim_close_build", None) is not None:
                try:
                    from trading.futures_sim_close_build import publish_futures_sim_close_origin

                    publish_futures_sim_close_origin(self, trade_row, is_partial=False)
                except Exception:
                    pass  # Optional process evidence cannot veto accounting.
            accounting_ok = save_trade_db(**trade_row) is True

            if not accounting_ok:

                raise RuntimeError("save_trade_db returned False")

        except Exception as e:

            log_event(

                f"save_trade_db {sym} failed after verified flat close: {e}. "

                f"State kept for accounting recovery.", "WARN")

            FuturesExitsMixin._record_peak_trail_execution(

                self, sym, d, reason=reason,

                decision_price=peak_decision_price, fill_price=fill_price,

                decision_move_pct=peak_decision_move_pct,

                fill_move_pct=move_pct_real,

                mfe_pct=peak_decision_mfe_pct,

                latency_ms=execution_latency_ms,

                profit_usdt=profit_usdt, fees_usdt=slice_fees,

                funding_paid=funding_pd, accounting_saved=False,

                exchange_order_id=exch_oid,

            )

            return

        FuturesExitsMixin._record_peak_trail_execution(

            self, sym, d, reason=reason,

            decision_price=peak_decision_price, fill_price=fill_price,

            decision_move_pct=peak_decision_move_pct,

            fill_move_pct=move_pct_real,

            mfe_pct=peak_decision_mfe_pct,

            latency_ms=execution_latency_ms,

            profit_usdt=profit_usdt, fees_usdt=slice_fees,

            funding_paid=funding_pd, accounting_saved=True,

            exchange_order_id=exch_oid,

        )

        try:

            save_trade(

                log_dir=self.LOG_DIR, symbol=sym,

                buy_price=entry, buy_time=buy_time,

                sell_price=fill_price, profit_pct=move_pct_real,

                profit_usdt=profit_usdt, reason=f"{reason} ({pos_type})"

            )

        except Exception as e:

            log_event(f"save_trade {sym} failed: {e}", "WARN")

        try:

            log_sell(self.BOT_NAME, sym, move_pct_real, profit_usdt,

                      f"{reason} | {pos_type} @ {lev}x")

        except Exception as e:

            log_event(f"log_sell {sym} failed: {e}", "WARN")



        try:

            partial_realized = FuturesExitsMixin._safe_finite_float(

                d.get("partial_profit_realized"), 0.0)

            if d.get("partial_sold") and abs(partial_realized) > 0.005:

                total = profit_usdt + partial_realized

                total_line = (f"Total PnL: {total:+.2f} USDT "

                              f"(partial {partial_realized:+.2f} + final {profit_usdt:+.2f})\n")

            else:

                total_line = ""

            if not self.simulation:

                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,

                    f"[{self.BOT_NAME}] "

                    f"{pos_type} CLOSE {sym}\n"

                    f"Move: {move_pct_real:+.2f}% ({profit_usdt:+.2f} USDT auf "

                    f"{margin:.0f} Margin @ {lev}x)\n"

                    f"{total_line}"

                    f"Fees: {lifetime_fees:.4f} | Funding: {funding_pd:+.3f}\n"

                    f"Reason: {reason}"

                )

        except Exception as e:

            log_event(f"telegram send for {sym} failed: {e}", "WARN")



        # Cooldown on liquidation-protection or ANY losing protective stop

  # (SL / trailing / break-even)  outcome-gated via the shared classifier

        # so a losing trailing/BE close also blocks immediate re-entry, not just

        # an exact "Stop-Loss".

  # State removal  the close was already CONFIRMED flat at the top of

        # this method, so booking + removal here are unconditional.

        # Scope by bot: FUTURES + CROSS share futures_state; an unscoped delete

        # would wipe the OTHER bot's dashboard row for the same base coin.

        cleanup_row = dict(d)

        cleanup_row.update(pending_close)

        cleanup_row.update({

            "accounting_already_booked": True,

            "accounting_booked_sell_time": sell_time,

            "accounting_booked_exchange_order_id": exch_oid,

            "accounting_booked_reason": reason,

        })

        cleaned = FuturesExitsMixin._cleanup_accounted_close_state(self, sym, cleanup_row)

        try:

            analyze_and_adapt(self.BOT_NAME)

        except Exception as e:

            self._log_error("analyze_and_adapt", e)

        if shutdown_close and cleaned:
            return profit_usdt



class _RuntimeFuturesPartialServices:
    """Resolve each original lazy import and keep class/global patch semantics."""

    def resolve(self, module, *names):
        import importlib
        loaded = importlib.import_module(module)
        return tuple(getattr(loaded, name) for name in names)

    def module(self, name):
        import importlib
        return importlib.import_module(name)

    def global_value(self, name):
        return globals()[name]

    @property
    def private_helpers(self):
        import sys
        return sys.modules[__name__]

    @property
    def exit_helpers(self):
        return FuturesExitsMixin
