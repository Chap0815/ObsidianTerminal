"""Explicit recorded ports for the actual shared partial-exit caller.

This adapter owns neither state nor an accounting ledger. Recorded operations
retain their native return types and effects; they confer no persistence proof.
Importing it never selects the runtime service defaults.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN
import math
from types import SimpleNamespace

from trading import fee_math, futures_math
from trading import futures_partial_exit_policy as policy


_OPERATIONS = {
    "bot_utils": (
        "create_order_with_retry", "extract_or_estimate_futures_fee",
        "safe_remaining", "fetch_open_position",
    ),
    "bot_utils.close_fragments": ("pending_close_values",),
    "bot_utils.futures_exits": (
        "_check_min_notional", "_extract_fill_from_order", "_resolve_fill_price",
        "_trade_order_ids", "_trade_as_order_snapshot",
    ),
    "bot_utils.futures_funding": (
        "fetch_realized_funding", "freeze_funding_close_time", "sim_fragment_funding",
    ),
    "bot_utils.futures_order": (
        "_exchange_id", "_find_order_by_client_id", "_order_confirmed_terminal_zero_fill",
        "_order_landed", "_order_refresh_conflicts", "_requested_position_side",
        "_position_contracts_abs", "futures_contract_size_or_none",
        "_explicit_order_ids", "_explicit_client_order_ids", "_order_request_conflicts",
        "_order_from_recovery_trades", "_finite_order_telemetry_value",
        "strict_order_snapshot_equal",
    ),
    "bot_utils.trade_state": (
        "normalize_pending_accounting_items", "update_many_if_current",
        "same_position_generation",
    ),
    "config.exchange_config": ("reduce_only_params", "safe_amount_to_precision"),
    "core.clock": ("now_ms",),
    "core.database": ("save_trade_db",),
    "core.logger": ("log_event", "send_telegram"),
    "trading.execution_quality": ("make_client_order_id",),
    "uuid": ("uuid4",),
}
_GLOBAL_OPERATIONS = {
    "_utc_now_str": "utc_time_str",
    "order_id_text_or_none": "order_id_text_or_none",
    "record_api_error": "record_api_error",
    "try_consume_api_call": "try_consume_api_call",
}


class ReplayTradeRecoveryOrder(dict):
    """Typed trade aggregate supplied by an offline replay owner."""


class PartialReplayServices:
    """Closed original-import mapping, supplied entirely by the replay owner.

    Factories construct callables; only invoking those callables consumes a
    recorded response. The context factory retains enter/exit around the real
    order call. References are opaque labels rather than account credentials.
    The recovery type must match the aggregates returned by the replay owner.
    """

    def __init__(self, operation_factory, *, context_factory, reference_factory,
                 api_reservation_type, trade_recovery_type=ReplayTradeRecoveryOrder):
        for factory in (operation_factory, context_factory, reference_factory):
            if not callable(factory):
                raise TypeError("partial replay factories must be callable")
        if not isinstance(api_reservation_type, type):
            raise TypeError("partial replay reservation must be a native type")
        if (not isinstance(trade_recovery_type, type) or trade_recovery_type is dict
                or not issubclass(trade_recovery_type, dict)):
            raise TypeError("partial replay recovery order must have a distinct dict type")
        self._exports = {}
        for module, names in _OPERATIONS.items():
            for name in names:
                self._exports[module, name] = self._operation(operation_factory, name)
        self._exports["bot_utils.futures_order", "_TradeRecoveryOrder"] = trade_recovery_type
        self._exports["bot_utils.fee_math", "taker_fee_rate"] = fee_math.taker_fee_rate
        guard = context_factory("service.registry_order_guard")
        if not callable(guard):
            raise TypeError("partial registry context factory must return a callable")
        self._exports["bot_utils.trade_state", "registry_order_guard"] = guard
        self._exports["config.telegram_config", "TELEGRAM_TOKEN"] = reference_factory("telegram_token")
        self._exports["config.telegram_config", "TELEGRAM_CHAT_ID"] = reference_factory("telegram_chat_id")
        clock = SimpleNamespace(time=self._operation(operation_factory, "time"),
                                sleep=self._operation(operation_factory, "sleep"))
        self._modules = {"time": clock}
        self._globals = {
            "ApiCallReservation": api_reservation_type,
            "Decimal": Decimal, "ROUND_DOWN": ROUND_DOWN,
            "datetime": datetime, "timezone": timezone, "math": math,
            "calc_unrealized_pnl": futures_math.calc_unrealized_pnl,
            "safe_proportional_fee": fee_math.safe_proportional_fee,
            "safe_funding_scale": fee_math.safe_funding_scale,
            "time": clock,
            **{name: self._operation(operation_factory, port)
               for name, port in _GLOBAL_OPERATIONS.items()},
        }
        self.private_helpers = policy.bind_partial_helpers(self)
        self.exit_helpers = policy.canonical_exit_helpers(self)

    @staticmethod
    def _operation(factory, name):
        operation = factory("service." + name)
        if not callable(operation):
            raise TypeError("partial operation factory must return a callable")
        return operation

    def resolve(self, module, *names):
        if not names or any((module, name) not in self._exports for name in names):
            raise ValueError("unsupported partial replay import")
        return tuple(self._exports[module, name] for name in names)

    def module(self, name):
        if name not in self._modules:
            raise ValueError("unsupported partial replay module")
        return self._modules[name]

    def global_value(self, name):
        if name not in self._globals:
            raise ValueError("unsupported partial replay global")
        return self._globals[name]
