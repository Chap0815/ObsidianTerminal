"""Recorded ports for the actual shared FUTREND scan and safety callers.

These bindings own no position store or persistence authority. Pure functions
are the canonical runtime implementations; observations and side effects stay
at explicit recorded I/O boundaries.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from trading import futures_math, safe_numeric
from trading.profit_experiments import position_age_minutes, time_decay_decision


_FLOW_OPERATIONS = frozenset("""
    log_event log_struct is_bot_paused is_blacklisted is_crypto_base
    state_exposure_count get_exchange_liq_price get_maintenance_margin_rate
    liq_refresh_active wall_time persist_breakeven_transition upsert_futures_state
    same_position_generation update_many_if_current
""".split())

_HELPER_OPERATIONS = frozenset("""
    log_event is_claimed_by_other is_blacklisted try_consume_api_call
    record_api_error explicit_trade_symbol_matches is_crypto_base
    with_network_retry now_ms same_position_generation update_many_if_current
    _offline_accounting_retry_due partial_accounting_allows_protection
""".split())


def _operation(factory, name):
    operation = factory("service." + name)
    if not callable(operation):
        raise TypeError("flow operation factory must return a callable")
    return operation


def _validate_factories(operation_factory, context_factory, reference_factory):
    if any(not callable(factory) for factory in
           (operation_factory, context_factory, reference_factory)):
        raise TypeError("flow replay factories must be callable")


class _AgeClockUnavailable(Exception):
    """The original age helper returns None when its UTC reader fails."""


class _LazyUtcNow:
    """Keep the original age helper's parse-before-clock ordering."""

    def __init__(self, reader):
        self._reader = reader
        self._value = None

    def _read(self):
        if self._value is None:
            try:
                value = self._reader()
            except Exception as exc:
                raise _AgeClockUnavailable() from exc
            if (type(value) is not datetime or value.tzinfo is None
                    or value.utcoffset() != timedelta(0)):
                raise ValueError("flow age clock must return a native aware UTC datetime")
            self._value = value
        return self._value

    @property
    def tzinfo(self):
        return self._read().tzinfo

    def astimezone(self, zone):
        return self._read().astimezone(zone)


class FlowReplayServices:
    """Closed scan/safety service map sharing the existing close bindings."""

    def __init__(self, operation_factory, *, context_factory, reference_factory,
                 close_services, flow_helper_services=None):
        _validate_factories(operation_factory, context_factory, reference_factory)
        required = ("close_lock", "position_contract_size", "futures_contract_size_or_none")
        if any(not callable(getattr(close_services, name, None)) for name in required):
            raise TypeError("flow replay requires canonical close service bindings")
        self._bindings = {
            name: _operation(operation_factory, name) for name in sorted(_FLOW_OPERATIONS)
        }
        if flow_helper_services is not None:
            for name in _FLOW_OPERATIONS & _HELPER_OPERATIONS:
                port = getattr(flow_helper_services, name, None)
                if not callable(port):
                    raise TypeError("flow replay requires complete helper service bindings")
                self._bindings[name] = port
        self._bindings.update(
            close_lock=close_services.close_lock,
            position_contract_size=close_services.position_contract_size,
            futures_contract_size_or_none=close_services.futures_contract_size_or_none,
            safe_stop_loss_pct=safe_numeric.safe_stop_loss_pct,
            safe_liq_safety_pct=safe_numeric.safe_liq_safety_pct,
            time_decay_decision=time_decay_decision,
        )
        for name in ("breakeven_stop_hit", "calc_liquidation_price", "calc_unrealized_pnl",
                     "distance_to_liquidation_pct", "fee_buffered_breakeven",
                     "liq_buffer_consumed_pct", "price_move_pct", "trailing_stop_hit"):
            self._bindings[name] = getattr(futures_math, name)
        self._now_utc = _operation(operation_factory, "now_utc")
        self._scan_base_order = _operation(operation_factory, "scan_base_order")

    def __getattr__(self, name):
        bindings = self.__dict__.get("_bindings", {})
        if name not in bindings:
            raise AttributeError(name)
        return bindings[name]

    def position_age_minutes(self, opened_at):
        try:
            return position_age_minutes(opened_at, now=_LazyUtcNow(self._now_utc))
        except _AgeClockUnavailable:
            return None

    def scan_base_order(self, bases):
        if type(bases) is not set or any(type(base) is not str for base in bases):
            raise ValueError("flow scan order requires the actual base membership set")
        order = self._scan_base_order(sorted(bases))
        if (type(order) is not list or len(order) != len(bases)
                or any(type(base) is not str for base in order)
                or len(set(order)) != len(order) or set(order) != bases):
            raise ValueError("flow scan order must preserve the exact original permutation")
        return list(order)


class FlowHelperReplayServices:
    """Original helper imports represented by canonical or recorded ports.

    The retry service receives the original operation callback unchanged. The
    replay worker, rather than this adapter, owns its explicit callback protocol.
    """

    def __init__(self, operation_factory, *, context_factory, reference_factory,
                 close_services, api_reservation_type):
        _validate_factories(operation_factory, context_factory, reference_factory)
        if not isinstance(api_reservation_type, type):
            raise TypeError("flow helper reservation must be a native type")
        if any(not callable(getattr(close_services, name, None)) for name in
               ("close_lock", "cleanup_accounted_close_state")):
            raise TypeError("flow helpers require canonical close service bindings")
        self._bindings = {
            name: _operation(operation_factory, name) for name in sorted(_HELPER_OPERATIONS)
        }
        self._bindings.update(
            ApiCallReservation=api_reservation_type,
            close_lock=close_services.close_lock,
            cleanup_accounted_close_state=close_services.cleanup_accounted_close_state,
        )

    def __getattr__(self, name):
        bindings = self.__dict__.get("_bindings", {})
        if name not in bindings:
            raise AttributeError(name)
        return bindings[name]
