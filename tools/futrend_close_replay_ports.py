"""Recorded I/O bindings for the actual FUTREND close caller.

The adapter has no state store, financial ledger or persistence authority. Pure
bindings are the canonical runtime functions; all other operations belong to
the caller's typed recording/continuation boundary.
"""
from __future__ import annotations

from types import SimpleNamespace

from trading import fee_math, futures_math
from trading import futrend_close_policy as policy


_RECORDED_OPERATIONS = frozenset("""
    log_event log_struct send_telegram utc_time_str same_position_generation
    save_trade_db _futures_full_exit_clear_fields _defer_verified_flat_close
    futures_contract_size_or_none verify_position_closed pending_close_values
    is_no_position_error safe_amount_to_precision _recover_or_submit_futures_full_exit
    _resolve_fill_price _verify_full_exit_coverage freeze_funding_close_time
    fetch_realized_funding fetch_or_estimate_funding allocate_private_funding_remaining
    sim_fragment_funding live_close_funding_evidence validated_close_accounting_mode_or_none
    exit_cooldown_fields update_many_if_current get_maintenance_margin_rate
    remove_futures_state remove_with_restore_fields _defer_offline_accounting_retry
    _offline_accounting_retry_due replay_exit_cooldown order_id_text_or_none
""".split())


class CloseReplayServices:
    """Closed service map; factories construct ports without consuming I/O."""

    def __init__(self, operation_factory, *, context_factory, reference_factory,
                 partial_services):
        if any(not callable(factory) for factory in
               (operation_factory, context_factory, reference_factory)):
            raise TypeError("close replay factories must be callable")
        private = getattr(partial_services, "private_helpers", None)
        exits = getattr(partial_services, "exit_helpers", None)
        if not isinstance(private, SimpleNamespace) or not isinstance(exits, SimpleNamespace):
            raise TypeError("close replay requires canonical partial helper namespaces")
        required = ((private, "_has_futures_partial_exit_intent"),
                    (exits, "_safe_positive_price"), (exits, "_safe_positive_float"))
        if any(not callable(getattr(owner, name, None)) for owner, name in required):
            raise TypeError("close replay is missing a canonical partial helper")
        self._bindings = {
            name: self._operation(operation_factory, name)
            for name in sorted(_RECORDED_OPERATIONS)
        }
        lock = context_factory("service.close_lock")
        if not callable(lock):
            raise TypeError("close replay context factory must return a callable")
        self._bindings.update(
            close_lock=lock,
            TELEGRAM_TOKEN=reference_factory("telegram_token"),
            TELEGRAM_CHAT_ID=reference_factory("telegram_chat_id"),
            math_calc_unrealized_pnl=futures_math.calc_unrealized_pnl,
            math_price_move_pct=futures_math.price_move_pct,
            calc_unrealized_pnl=futures_math.calc_unrealized_pnl,
            price_move_pct=futures_math.price_move_pct,
            calc_liquidation_price=futures_math.calc_liquidation_price,
            taker_fee_rate=fee_math.taker_fee_rate,
            safe_proportional_fee=fee_math.safe_proportional_fee,
            safe_remaining_funding=fee_math.safe_remaining_funding,
            finite_float_or_none=policy.futrend_finite_float_or_none,
            safe_float=policy.futrend_safe_float,
            _has_futures_partial_exit_intent=private._has_futures_partial_exit_intent,
        )
        helpers = {**vars(private), **vars(exits)}
        helpers["_claim_conflict_blocks_monitor"] = self._operation(
            operation_factory, "_claim_conflict_blocks_monitor")
        self._bindings["FuturesExitsMixin"] = SimpleNamespace(**helpers)

    @staticmethod
    def _operation(factory, name):
        operation = factory("service." + name)
        if not callable(operation):
            raise TypeError("close replay operation factory must return a callable")
        return operation

    def __getattr__(self, name):
        bindings = self.__dict__.get("_bindings", {})
        if name not in bindings:
            raise AttributeError(name)
        return bindings[name]

    def cleanup_accounted_close_state(self, host, base, row, log_event=None):
        return policy.cleanup_futrend_accounted_close_state(
            host, self, base, row, log_event=log_event)

    def position_contract_size(self, host, full, row, fallback_reader):
        return policy.futrend_position_contract_size(
            host, self, full, row, fallback_reader)
