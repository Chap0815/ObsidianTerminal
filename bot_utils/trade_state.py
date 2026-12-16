"""
bot_utils/trade_state.py  Thread-safe state container for dual-thread bots
(Monitor + Scanner).

Design contract:
  All reads return DEEP COPIES  a Monitor thread iterating an entry
    while the Scan thread is mid-add would otherwise see torn state.
    Cost is small (3-5 open trades typical).
  Snapshot under the lock, save OUTSIDE the lock  holding the lock during
    the atomic save (~30ms SSD, up to 500ms on HDD or during AV scan) would
    block the Monitor and Scan threads from any state read.
"""
from __future__ import annotations

import copy
import hashlib
import inspect
import json
import sys
from _thread import LockType
from types import ModuleType
import math
import threading
import time
from contextlib import contextmanager, nullcontext
from datetime import datetime
from typing import Optional, Dict, Any, List

from bot_utils.state_persist import (atomic_save_json,
                                       _POSITION_BOOLEAN_FIELDS,
                                       _normalized_entry_id_or_none,
                                       _normalized_margin_mode_or_none,
                                       _valid_buy_time,
                                       _valid_pending_accounting_items,
                                       is_canonical_position_symbol,
                                       position_boolean_rejection_field,
                                       validate_spot_state,
                                       validate_futures_state)
from bot_utils.order_utils import order_id_text_or_none

# Fields that, when changed via update()/update_many(), must be mirrored to the
# shared bot_open_positions claim row. Deliberately EXCLUDES the high-frequency
# last_price/highest fields so the monitor's per-tick updates don't hammer the
# DB  only position- or recovery-defining changes (e.g. a partial sell
# shrinking amount/invested or clearing its accounting WAL) refresh the claim.
_CLAIM_FIELDS = frozenset((
    "amount", "invested_usdt", "buy_price", "buy",
    "leverage", "position_type", "buy_time",
    "accounting_pending_partials",
))

_CLAIM_NUMERIC_FIELDS = frozenset((
    "amount", "invested_usdt", "buy_price", "buy", "leverage",
    "original_amount",
))

_CLAIM_EXTRA_FIELDS = frozenset((
    "futures_reduce_fill_ledger_v1", "futrend_original_order_coverage_v1", "futures_physical_close_pending_v1", "futrend_cash_abort_fence_v1", "futrend_exit_reporting_v1", "futrend_zero_terminal_checkpoint_v1", "futrend_cash_retired_batch_v1", "futrend_locally_unsent_full_checkpoint_v1",
    "original_amount", "initial_entry_fee", "fees_paid", "funding_paid",
    "funding_next_check_at", "futrend_open_funding_revision", "futrend_open_funding_observation_v1", "futrend_open_source_body_ref_v1", "futrend_open_source_recovery_unverified_v1",
    "funding_booked_on_partials", "funding_booked_on_partials_known",
    "partial_sold", "break_even", "be_active",
    "be_price", "highest", "last_price", "liquidation_price",
    "initial_liq_distance", "margin_mode", "accounting_pending_partials",
    "unpriced_external_partials", "entry_id", "entry_quality_score",
    "entry_quality_label", "entry_quality_reasons", "provisional", "adopted",
    "claim_release_pending", "futures_pre_submit_release_v1", "entry_intended_notional",
    "entry_contract_size", "entry_oversize_notional_ceiling",
    "entry_sizing_recovery_pending", "entry_sizing_recovery_unverified",
    "entry_claim_opened_at", "entry_funding_window_unverified",
    "accounting_pending_funding_unverified",
    "oversize_rollback_pending", "oversize_rollback_reason",
    "oversize_intended_notional", "oversize_real_notional",
    "entry_price_unverified", "entry_basis_pending_closes", "entry_basis_remaining_amount",
    "spot_entry_client_order_id", "spot_entry_order_id", "spot_entry_observed_amount",
    "spot_entry_requested_amount", "spot_entry_quote_budget", "spot_entry_quote_first",
    "spot_entry_initial_invested_usdt",
    "spot_acquisition_entry_v1", "spot_acquisition_basis_v1", "spot_close_acquisition_v1",
    "spot_claim_entry_subject_v1",
    "accounting_pending_spot_acquisition_record",
    "entry_fee_finalization_pending",
    "futures_entry_client_order_id", "futures_entry_order_id",
    "futures_entry_observed_amount", "futures_entry_requested_amount",
    "entry_position_identity_v1", "entry_position_submission_v1",
    "mexc_entry_position_observation_v1",
    "verified_flat_pending_accounting", "verified_flat_reason", "verified_flat_time", "verified_flat_at",
    "accounting_pending", "accounting_already_booked", "accounting_pending_mode_is_sim",
    "accounting_booked_sell_time", "accounting_booked_exchange_order_id", "accounting_booked_reason",
    "accounting_pending_mfe_pct", "accounting_pending_mae_pct", "accounting_pending_giveback_pct",
    "accounting_pending_sell_price", "accounting_pending_sell_time",
    "accounting_pending_exchange_order_id", "accounting_pending_profit_pct",
    "accounting_pending_profit_usdt", "accounting_pending_invested_usdt",
    "accounting_pending_fees_usdt", "accounting_pending_reason",
    "accounting_pending_funding_paid",
    "accounting_pending_funding_evidence", "funding_close_time",
    "accounting_pending_mexc_close_cid",
    "mexc_terminal_close_orders_v1",
    "mexc_terminal_partial_fill_v1",
    "funding_partial_close_time",
    "accounting_pending_cooldown_until",
    "accounting_pending_blacklist_decision", "accounting_pending_blacklist_checked",
    "pending_close_filled_amount", "pending_close_notional_sum", "pending_close_price",
    "pending_close_fee", "pending_close_order_id", "pending_close_reason",
    "cross_terminal_close_v1", "verified_flat_full_exit_v1", "cross_flat_close_intent_v1",
    "cross_disaster_close_intent_v1", "cross_disaster_close_fill_v1",
    "cross_disaster_close_chain_v1",
    "full_exit_client_order_id", "full_exit_requested_amount", "full_exit_position_side",
    "full_exit_mode", "full_exit_created_at", "full_exit_base_filled_amount",
    "full_exit_base_notional_sum", "full_exit_base_fee", "full_exit_outcome_uncertain",
    "full_exit_reason_v1",
    "partial_exit_client_order_id", "partial_exit_requested_amount", "partial_exit_position_side",
    "partial_exit_mode", "partial_exit_created_at", "partial_exit_observed_filled",
    "partial_exit_outcome_uncertain", "emergency_exit_client_order_id",
    "emergency_exit_requested_amount", "emergency_exit_outcome_uncertain",
    "launcher_exit_client_order_id", "launcher_exit_requested_amount", "launcher_exit_outcome_uncertain",
))

_CROSS_BOOKING_FIELDS = frozenset((
    "accounting_pending_liquidation_price", "accounting_pending_entry_quality_score",
    "accounting_pending_entry_quality_label", "accounting_pending_entry_quality_reasons",
    "accounting_pending_cross_disaster_blacklist_hours",
))


def _claim_extra_fields_for(bot_name, row):
    if (bot_name == "CROSS" and row.get("accounting_pending") is True
            and row.get("accounting_pending_mode_is_sim") is False
            and "accounting_pending_liquidation_price" in row):
        return _CLAIM_EXTRA_FIELDS | _CROSS_BOOKING_FIELDS
    return _CLAIM_EXTRA_FIELDS


# Every recovery-defining claim field must publish its new generation when it
# changes.  Only the two deliberately high-frequency price observations stay
# piggy-backed on the next recovery/position update instead of hammering the
# registry on every monitor tick.
_CLAIM_UPDATE_FIELDS = (
    _CLAIM_FIELDS | _CROSS_BOOKING_FIELDS | (_CLAIM_EXTRA_FIELDS - {"highest", "last_price"})
)


def _row_is_proven_flat_pending_accounting(row: dict) -> bool:
    if row.get("accounting_pending") is not True:
        return False
    if order_id_text_or_none(
        row.get("accounting_pending_exchange_order_id")
    ) is not None:
        return True
    sell_price = _finite_float_or_none(
        row.get("accounting_pending_sell_price")
    )
    raw_sell_time = row.get("accounting_pending_sell_time")
    try:
        parsed_sell_time = datetime.strptime(
            raw_sell_time, "%Y-%m-%d %H:%M:%S"
        )
        canonical_sell_time = (
            parsed_sell_time.strftime("%Y-%m-%d %H:%M:%S")
            == raw_sell_time
        )
    except (TypeError, ValueError, OverflowError):
        canonical_sell_time = False
    return bool(
        sell_price is not None
        and sell_price > 0.0
        and canonical_sell_time
        and isinstance(row.get("accounting_pending_reason"), str)
        and row["accounting_pending_reason"].strip()
    )


def state_row_is_accounting_remainder(row: dict) -> bool:
    """Return whether the persisted close or booking proves a flat remainder."""
    return (row.get("accounting_already_booked") is True
            or _row_is_proven_flat_pending_accounting(row))


def _rows_exposure_count(rows) -> int:
    if not isinstance(rows, dict):
        return 0
    return sum(
        1
        for row in rows.values()
        if not (isinstance(row, dict) and state_row_is_accounting_remainder(row))
    )


def state_rows_exposure_count(rows) -> int:
    """Return physical exposure count from one already-owned state snapshot."""
    return _rows_exposure_count(rows)


def state_exposure_count(state) -> int:
    """Return physical exposure count for TradeState and narrow test doubles."""
    counter = getattr(state, "exposure_count", None)
    if callable(counter):
        return max(0, int(counter()))
    getter = getattr(state, "get_all", None)
    if callable(getter):
        return state_rows_exposure_count(getter())
    fallback = getattr(state, "count", None)
    return max(0, int(fallback())) if callable(fallback) else 0


@contextmanager
def registry_order_guard(state, sym: str, fallback_row=None):
    """Use TradeState's ownership barrier, with a narrow test-double fallback."""
    guard = getattr(state, "registry_order_guard", None)
    if callable(guard):
        with guard(sym) as row:
            yield row
        return
    getter = getattr(state, "get", None)
    if callable(getter):
        yield getter(sym)
    else:
        yield copy.deepcopy(fallback_row)


def _finite_float(value, default: float = 0.0) -> float:
    parsed = _finite_float_or_none(value)
    return default if parsed is None else parsed


def _finite_float_or_none(value) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except Exception:
        return None
    return parsed if math.isfinite(parsed) else None


def _validate_numeric_field(key: str, value) -> Optional[str]:
    if key not in _CLAIM_NUMERIC_FIELDS:
        return None
    parsed = _finite_float_or_none(value)
    if parsed is None:
        return f"invalid {key}=non-numeric"
    if key in (
        "buy", "buy_price", "amount", "leverage", "original_amount"
    ) and parsed <= 0:
        return f"invalid {key}={parsed!r}"
    if key == "invested_usdt" and parsed < 0:
        return f"invalid {key}={parsed!r}"
    return None


def _nonfinite_value_path(value, path: str = "value", seen=None) -> str | None:
    if isinstance(value, float):
        return None if math.isfinite(value) else path
    if isinstance(value, (str, bytes, bytearray, int, bool, type(None))):
        return None
    if seen is None:
        seen = set()
    if isinstance(value, dict):
        marker = id(value)
        if marker in seen:
            return f"{path}(cycle)"
        seen.add(marker)
        try:
            for key, item in value.items():
                found = _nonfinite_value_path(
                    item,
                    f"{path}.{key}",
                    seen,
                )
                if found is not None:
                    return found
        finally:
            seen.discard(marker)
    elif isinstance(value, (list, tuple)):
        marker = id(value)
        if marker in seen:
            return f"{path}(cycle)"
        seen.add(marker)
        try:
            for index, item in enumerate(value):
                found = _nonfinite_value_path(
                    item,
                    f"{path}[{index}]",
                    seen,
                )
                if found is not None:
                    return found
        finally:
            seen.discard(marker)
    return None


def _generic_cash_update_allowed(before, after):
    """Generic mutation never creates a WAL or edits its local restore CAS."""
    field = 'futures_physical_close_pending_v1'
    old_carrier, new_carrier = before.get(field), after.get(field)
    old_batch = old_carrier.get('batch') if type(old_carrier) is dict else None
    new_batch = new_carrier.get('batch') if type(new_carrier) is dict else None
    old_ready = old_batch.get('commit_ready') if type(old_batch) is dict else None
    new_ready = new_batch.get('commit_ready') if type(new_batch) is dict else None
    return not (old_ready is None and new_ready is not None) and (
        before.get('futrend_cash_claim_restore_v1') == after.get('futrend_cash_claim_restore_v1'))


def _normalize_position_row(
    data: dict,
    *,
    is_futures: bool = False,
    symbol: str | None = None,
    previous: dict | None = None,
    carrier_context_bot_name=None,
    carrier_context_mode_is_sim=None,
    carrier_runtime_scope=None,
) -> tuple[Optional[dict], str]:
    normalized, reason = _normalize_position_row_fields(data, is_futures=is_futures,
        carrier_context_bot_name=carrier_context_bot_name,
        carrier_context_mode_is_sim=carrier_context_mode_is_sim,
        carrier_runtime_scope=carrier_runtime_scope, symbol=symbol, previous=previous)
    if normalized is None:
        return None, reason
    cross_close_field = "cross_terminal_close_v1"
    if cross_close_field in normalized:
        from trading.cross_close_evidence import validate_close_evidence

        try:
            if not is_futures or carrier_context_bot_name not in (None, "CROSS"):
                raise ValueError("CROSS terminal close evidence on a foreign position")
            validate_close_evidence(normalized[cross_close_field], symbol=symbol,
                entry_id=normalized.get("entry_id"), buy_time=normalized.get("buy_time"),
                position_side=normalized.get("position_type"), contracts=normalized.get("amount"))
        except (TypeError, ValueError, OverflowError):
            return None, "invalid CROSS terminal close evidence"
    if previous is not None and cross_close_field in previous and (
            normalized.get(cross_close_field) != previous[cross_close_field]):
        return None, "CROSS terminal close evidence cannot change within its generation"
    key = 'futrend_open_funding_observation_v1'
    if previous is not None and (key in previous or key in normalized):
        from trading.futrend_cash_batch_plan import canonical
        if canonical({key: previous[key]} if key in previous else {}) != canonical({key: normalized[key]} if key in normalized else {}):
            return None, 'generic OPEN funding observation transition forbidden'
    key = 'futrend_open_source_body_ref_v1'
    if previous is not None and (key in previous or key in normalized):
        from trading.futrend_cash_batch_plan import canonical
        if canonical({key: previous[key]} if key in previous else {}) != canonical({key: normalized[key]} if key in normalized else {}):
            return None, 'generic OPEN source body transition forbidden'
    return normalized, ""


def _normalize_futrend_owned_restore_row(data, *, previous, actual_claim, runtime_scope, symbol):
    """Structural checks use real State-before; metadata is exact actual SQL DATA."""
    from trading.futrend_cash_batch_plan import canonical
    normalized, reason = _normalize_position_row_fields(data, is_futures=True,
        carrier_context_bot_name='FUTREND', carrier_context_mode_is_sim=False,
        carrier_runtime_scope=runtime_scope, symbol=symbol, previous=previous)
    if normalized is None:
        return None, reason
    keys = ('fees_paid', 'initial_entry_fee', 'funding_booked_on_partials', 'funding_paid',
        'funding_next_check_at', 'futrend_open_funding_revision',
        'futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1')
    if (type(actual_claim) is not dict or canonical({k:normalized[k] for k in keys if k in normalized})
            != canonical({k:actual_claim[k] for k in keys if k in actual_claim})):
        return None, 'controlled restoration differs from actual SQL economic projection'
    return normalized, ""


def _normalize_position_row_fields(
    data: dict,
    *,
    is_futures: bool = False,
    symbol: str | None = None,
    previous: dict | None = None,
    carrier_context_bot_name=None,
    carrier_context_mode_is_sim=None,
    carrier_runtime_scope=None,
) -> tuple[Optional[dict], str]:
    if not isinstance(data, dict):
        return None, "not-dict"
    invalid_boolean = position_boolean_rejection_field(data)
    if invalid_boolean is not None:
        return None, f"invalid {invalid_boolean}=non-boolean"
    invalid_pending = next(
        (
            field
            for field in (
                "accounting_pending_partials",
                "unpriced_external_partials",
            )
            if field in data and not _valid_pending_accounting_items(data[field])
        ),
        None,
    )
    if invalid_pending is not None:
        return None, f"invalid {invalid_pending} structure"
    position_type = data.get("position_type")
    if is_futures and (
        not isinstance(position_type, str)
        or position_type not in ("LONG", "SHORT")
    ):
        return None, f"invalid position_type={position_type!r}"
    raw_margin_mode = data.get("margin_mode")
    if raw_margin_mode is not None:
        margin_mode = _normalized_margin_mode_or_none(raw_margin_mode)
        if margin_mode is None:
            return None, f"invalid margin_mode={raw_margin_mode!r}"
    if not _valid_buy_time(data.get("buy_time")):
        return None, f"invalid buy_time={data.get('buy_time')!r}"

    raw_buy = data.get("buy_price")
    buy_val = _finite_float_or_none(raw_buy)
    if buy_val is None or buy_val <= 0:
        raw_buy = data.get("buy")
        buy_val = _finite_float_or_none(raw_buy)
    if buy_val is None or buy_val <= 0:
        return None, "invalid buy=0.0"

    amount = _finite_float_or_none(data.get("amount"))
    if amount is None or amount <= 0:
        return None, "invalid amount=0.0"

    try:
        normalized = copy.deepcopy(data)
    except Exception:
        return None, "uncopyable-state"
    nonfinite_path = _nonfinite_value_path(normalized)
    if nonfinite_path is not None:
        return None, f"non-finite {nonfinite_path}"
    for field in (
        "fees_paid",
        "initial_entry_fee",
        "funding_paid",
        "funding_booked_on_partials",
    ):
        raw_accounting = normalized.get(field)
        if raw_accounting is not None:
            accounting = _finite_float_or_none(raw_accounting)
            if accounting is None:
                return None, f"invalid {field}=non-numeric"
            normalized[field] = accounting
    if "buy_price" in normalized:
        normalized["buy_price"] = buy_val
    if "buy" in normalized:
        normalized["buy"] = buy_val
    if raw_margin_mode is not None:
        normalized["margin_mode"] = margin_mode
    if "entry_id" in normalized:
        try:
            entry_id = _normalized_entry_id_or_none(normalized.get("entry_id"))
        except (TypeError, ValueError):
            return None, "invalid entry_id"
        if entry_id is None:
            normalized.pop("entry_id", None)
        else:
            normalized["entry_id"] = entry_id
    normalized["amount"] = amount

    raw_original_amount = normalized.get("original_amount")
    if raw_original_amount is not None:
        original_amount = _finite_float_or_none(raw_original_amount)
        tolerance = max(1e-12, amount * 1e-9)
        if (
            original_amount is None
            or original_amount <= 0.0
            or original_amount + tolerance < amount
        ):
            return None, f"invalid original_amount={raw_original_amount!r}"
        normalized["original_amount"] = original_amount

    raw_leverage = normalized.get("leverage")
    leverage = _finite_float_or_none(raw_leverage)
    if is_futures and "leverage" in normalized and (
        leverage is None or leverage <= 0
    ):
        return None, f"invalid leverage={raw_leverage!r}"
    if leverage is None or leverage <= 0:
        leverage = 1.0
    normalized["leverage"] = leverage

    invested = _finite_float_or_none(normalized.get("invested_usdt"))
    if invested is None or invested < 0:
        invested = buy_val * amount / leverage
    normalized["invested_usdt"] = invested
    if 'futures_reduce_fill_ledger_v1' in normalized:
        try:
            if not is_futures:
                raise ValueError('futures ledger on spot state')
            from trading.futures_reduce_fill_ledger import validate_ledger
            normalized['futures_reduce_fill_ledger_v1'] = validate_ledger(
                normalized['futures_reduce_fill_ledger_v1'], row=normalized, symbol=symbol)
        except (TypeError, ValueError, OverflowError):
            return None, 'invalid futures reduce fill ledger'
    if 'futrend_original_order_coverage_v1' in normalized:
        try:
            if not is_futures:
                raise ValueError('futures order coverage on spot state')
            from trading.futrend_original_order_coverage import validate_order_coverage
            normalized['futrend_original_order_coverage_v1'] = validate_order_coverage(
                normalized['futrend_original_order_coverage_v1'], row=normalized, symbol=symbol)
        except (TypeError, ValueError, OverflowError):
            return None, 'invalid original futures order coverage'
    if previous is not None and 'futrend_original_order_coverage_v1' in previous:
        try:
            from trading.futrend_original_order_coverage import assert_order_coverage_transition
            assert_order_coverage_transition(previous, normalized)
        except (TypeError, ValueError, OverflowError):
            return None, 'original futures order coverage regressed'
    if previous is not None and 'futures_reduce_fill_ledger_v1' in previous:
        try:
            from trading.futures_reduce_fill_ledger import assert_ledger_transition
            assert_ledger_transition(previous, normalized)
        except (TypeError, ValueError, OverflowError):
            return None, 'futures reduce fill consumption regressed'
    if 'futures_physical_close_pending_v1' in normalized:
        try:
            if not is_futures:
                raise ValueError('carrier requires futures')
            from trading.futures_physical_close_pending import validate_physical_pending
            normalized['futures_physical_close_pending_v1'] = validate_physical_pending(
                normalized['futures_physical_close_pending_v1'], row=normalized,
                bot_name=carrier_context_bot_name, mode_is_sim=carrier_context_mode_is_sim,
                symbol=symbol, runtime_scope=carrier_runtime_scope)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'invalid physical close carrier'
    if 'futrend_cash_abort_fence_v1' in normalized:
        try:
            if not is_futures:
                raise ValueError('abort fence requires futures')
            from trading.futures_physical_close_pending import validate_abort_fence_reference
            normalized['futrend_cash_abort_fence_v1'] = validate_abort_fence_reference(
                normalized['futrend_cash_abort_fence_v1'], row=normalized,
                bot_name=carrier_context_bot_name,mode_is_sim=carrier_context_mode_is_sim,
                runtime_scope=carrier_runtime_scope)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'invalid physical cash abort fence reference'
    if previous is not None and 'futrend_cash_abort_fence_v1' in previous:
        if normalized.get('futrend_cash_abort_fence_v1') != previous['futrend_cash_abort_fence_v1']:
            return None, 'physical cash abort fence cannot be removed or rewritten'
    if normalized.get('futrend_cash_retired_batch_v1') is not None:
        try:
            if not is_futures:
                raise ValueError('retired batch checkpoint requires futures')
            from trading.futures_physical_close_pending import validate_retired_batch_checkpoint
            validate_retired_batch_checkpoint(normalized['futrend_cash_retired_batch_v1'],
                row=normalized,runtime_scope=carrier_runtime_scope)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'invalid retired batch checkpoint'
    if previous is not None and previous.get('futrend_cash_retired_batch_v1') is not None:
        from trading.futures_physical_close_pending import _bytes
        if _bytes(normalized.get('futrend_cash_retired_batch_v1')) != _bytes(previous['futrend_cash_retired_batch_v1']):
            return None, 'retired batch checkpoint cannot be removed or rewritten generically'
    if normalized.get('futrend_zero_terminal_checkpoint_v1') is not None:
        try:
            if not is_futures:
                raise ValueError('zero checkpoint requires futures')
            from trading.futures_physical_close_pending import validate_zero_terminal_checkpoint
            validate_zero_terminal_checkpoint(normalized['futrend_zero_terminal_checkpoint_v1'],
                row=normalized,runtime_scope=carrier_runtime_scope)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'invalid zero terminal checkpoint'
    if previous is not None and previous.get('futrend_zero_terminal_checkpoint_v1') is not None:
        from trading.futures_physical_close_pending import _bytes
        if _bytes(normalized.get('futrend_zero_terminal_checkpoint_v1')) != _bytes(previous['futrend_zero_terminal_checkpoint_v1']):
            return None, 'zero terminal checkpoint cannot be removed or rewritten generically'
    unsent_field = 'futrend_locally_unsent_full_checkpoint_v1'
    if unsent_field in normalized:
        try:
            if not is_futures:
                raise ValueError('local non-submit checkpoint requires futures')
            from trading.futures_physical_close_pending import validate_locally_unsent_checkpoint
            validate_locally_unsent_checkpoint(normalized[unsent_field],
                row=normalized, runtime_scope=carrier_runtime_scope)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'invalid local non-submit checkpoint'
    if previous is not None and previous.get(unsent_field) != normalized.get(unsent_field):
        return None, 'local non-submit checkpoint cannot change generically'
    if normalized.get('futrend_exit_reporting_v1') is not None:
        try:
            if not is_futures:
                raise ValueError('report intent requires futures')
            from trading.futures_physical_close_pending import validate_reporting_intent, _bind_reporting_snapshot
            validate_reporting_intent(normalized['futrend_exit_reporting_v1'],row=normalized)
            if previous is not None and previous.get('futrend_exit_reporting_v1') is None:
                _bind_reporting_snapshot({'reporting_snapshot': normalized['futrend_exit_reporting_v1']['reporting_snapshot']},previous or {},
                    origin=normalized['futrend_exit_reporting_v1']['basis'],
                    kind=normalized['futrend_exit_reporting_v1']['kind'])
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'invalid retained physical reporting intent'
    if previous is not None:
        try:
            from trading.futures_physical_close_pending import assert_reporting_transition
            assert_reporting_transition(previous,normalized)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'physical reporting intent regressed'
    if 'futrend_cash_claim_restore_v1' in normalized:
        try:
            from trading.futrend_cash_state_lifecycle import validate_restore_marker
            validate_restore_marker(normalized['futrend_cash_claim_restore_v1'], row=normalized,
                symbol=symbol, runtime_scope=carrier_runtime_scope)
            if normalized['futrend_cash_claim_restore_v1']['schema'] == 2:
                # The controlled actor/actual JSON + full SQL CAS bind these
                # original numeric DATA bytes. Do not silently cast 0 to 0.0.
                for key in ('fees_paid', 'initial_entry_fee', 'funding_paid', 'funding_booked_on_partials'):
                    if key in data:
                        if data[key] is not None and type(data[key]) not in (int, float):
                            raise ValueError('owned restore requires original numeric accounting DATA')
                        normalized[key] = copy.deepcopy(data[key])
        except (ValueError, TypeError, KeyError):
            return None, 'invalid retained-claim restore marker'
    if previous is not None and 'futures_physical_close_pending_v1' in previous:
        try:
            from trading.futures_physical_close_pending import assert_carrier_transition
            assert_carrier_transition(previous, normalized)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'physical close carrier regressed'
    if 'futrend_open_funding_observation_v1' in normalized:
        if type(normalized.get('entry_id')) is not str or not normalized['entry_id'] or type(symbol) is not str:
            return None, 'OPEN funding observation lacks original generation'
        try:
            from trading.futrend_open_funding_observation import validate_observation
            validate_observation(normalized['futrend_open_funding_observation_v1'],
                                 funding_paid=normalized['futrend_open_funding_observation_v1'].get('value_usdt'),
                                 entry_id=normalized.get('entry_id'),
                                 symbol=symbol + '/USDT:USDT' if type(symbol) is str and '/' not in symbol else symbol)
        except (TypeError, ValueError, OverflowError, KeyError):
            return None, 'invalid OPEN funding observation'
    recovery_flag = 'futrend_open_source_recovery_unverified_v1'
    if (recovery_flag in normalized and normalized[recovery_flag] is not True
            or previous is not None and previous.get(recovery_flag) is True
            and normalized.get(recovery_flag) is not True):
        return None, 'generic OPEN source recovery marker transition forbidden'
    return normalized, ""


def _reject_update_reason(fields: dict) -> Optional[str]:
    nonfinite_path = _nonfinite_value_path(fields)
    if nonfinite_path is not None:
        return f"non-finite {nonfinite_path}"
    for key, value in fields.items():
        if key == 'futrend_original_order_coverage_v1':
            try:
                from trading.futrend_original_order_coverage import validate_order_coverage
                validate_order_coverage(value)
            except (TypeError, ValueError, OverflowError):
                return 'invalid original futures order coverage'
        if key == 'futures_reduce_fill_ledger_v1':
            try:
                from trading.futures_reduce_fill_ledger import validate_ledger
                validate_ledger(value)
            except (TypeError, ValueError, OverflowError):
                return 'invalid futures reduce fill ledger'
        if key == "entry_id":
            try:
                entry_id = _normalized_entry_id_or_none(value)
            except (TypeError, ValueError):
                return "invalid entry_id"
            if entry_id is None or entry_id != value:
                return "non-canonical entry_id"
        if key in _POSITION_BOOLEAN_FIELDS and not isinstance(value, bool):
            return f"invalid {key}=non-boolean"
        if key in (
            "accounting_pending_partials",
            "unpriced_external_partials",
        ) and not _valid_pending_accounting_items(value):
            return f"invalid {key} structure"
        reason = _validate_numeric_field(key, value)
        if reason is not None:
            return reason
    return None


def _update_still_current(
    current: Optional[dict],
    expected_row: Optional[dict],
    expected_fields: Dict[str, Any],
) -> bool:
    """Return whether an update still belongs to the current row generation."""
    if current is not expected_row or current is None:
        return False
    try:
        return all(
            key in current and current[key] == value
            for key, value in expected_fields.items()
        )
    except Exception:
        return False


def _position_generation_key(row: Any) -> Optional[tuple]:
    """Return a stable identity for one logical position generation."""
    if not isinstance(row, dict):
        return None
    try:
        entry_id = _normalized_entry_id_or_none(row.get("entry_id"))
    except (TypeError, ValueError):
        return None
    if entry_id is not None:
        return ("entry_id", entry_id)
    buy_time = row.get("buy_time")
    buy = _finite_float_or_none(
        row.get("buy_price")
        if row.get("buy_price") is not None
        else row.get("buy")
    )
    original_amount = _finite_float_or_none(row.get("original_amount"))
    if original_amount is None:
        original_amount = _finite_float_or_none(row.get("amount"))
    position_type = row.get("position_type")
    if not _valid_buy_time(buy_time) or buy is None or buy <= 0.0:
        return None
    if original_amount is None or original_amount <= 0.0:
        return None
    return (
        "legacy",
        buy_time,
        str(position_type or "").upper(),
        buy,
        original_amount,
    )


def _same_position_generation(current: Any, expected: Any) -> bool:
    current_key = _position_generation_key(current)
    expected_key = _position_generation_key(expected)
    return expected_key is not None and current_key == expected_key


def same_position_generation(current: Any, expected: Any) -> bool:
    """Public generation check for recovery paths outside this module."""
    return _same_position_generation(current, expected)


_CROSS_SIM_MARGIN_STOP = "cross_sim_margin_stop_v1"


def _cross_sim_margin_stop_subject(row: dict) -> list | None:
    if not _valid_buy_time(row.get("buy_time")) or _position_generation_key(row) is None:
        return None
    return [row.get("entry_id"), row["buy_time"]]


def cross_sim_margin_stop_pending(row: dict) -> bool:
    subject = _cross_sim_margin_stop_subject(row)
    return subject is not None and row.get(_CROSS_SIM_MARGIN_STOP) == subject


def normalize_pending_accounting_items(value) -> List[Dict[str, Any]]:
    """Return valid pending accounting items from legacy/corrupt state shapes."""
    if value is None:
        return []
    if isinstance(value, dict):
        return [dict(value)]
    if not _valid_pending_accounting_items(value):
        raise ValueError("pending accounting items have invalid structure")
    return [dict(item) for item in value]


def validated_close_accounting_mode_or_none(
    row: Dict[str, Any],
    runtime_mode_is_sim: bool,
) -> Optional[bool]:
    """Return the runtime-bound mode for a fresh close or pending replay."""
    if not isinstance(row, dict) or not isinstance(runtime_mode_is_sim, bool):
        return None
    pending = row.get("accounting_pending", False)
    if not isinstance(pending, bool):
        return None
    if not pending:
        # A stale recovery field must never redirect a new close into the
        # other accounting namespace.
        return runtime_mode_is_sim
    if "accounting_pending_mode_is_sim" not in row:
        # Legacy markers predate the explicit field. State paths are already
        # separated by runtime mode, so the active runtime is authoritative.
        return runtime_mode_is_sim
    stored_mode = row.get("accounting_pending_mode_is_sim")
    if not isinstance(stored_mode, bool) or stored_mode is not runtime_mode_is_sim:
        return None
    return stored_mode


def validated_pending_partial_accounting_item(
    value: Dict[str, Any],
    *,
    symbol: str,
    bot_name: str,
    mode_is_sim: bool,
    is_futures: bool,
) -> Dict[str, Any]:
    """Bind a pending partial DB replay to its owning runtime position."""
    item = dict(value)
    if not isinstance(mode_is_sim, bool):
        raise ValueError("runtime mode_is_sim must be boolean")
    item_mode = item.get("mode_is_sim", mode_is_sim)
    if not isinstance(item_mode, bool):
        raise ValueError("pending mode_is_sim must be boolean")
    if item_mode is not mode_is_sim:
        raise ValueError("pending mode_is_sim conflicts with runtime mode")
    if item.get("symbol") != symbol:
        raise ValueError("pending symbol conflicts with owning position")
    if item.get("bot_name") != bot_name:
        raise ValueError("pending bot_name conflicts with owning bot")
    if item.get("is_partial") is not True:
        raise ValueError("pending trade must be marked partial")
    if item.get("is_futures") is not is_futures:
        raise ValueError("pending market kind conflicts with owning bot")
    item["mode_is_sim"] = item_mode
    return item


def partial_accounting_allows_protection(state, sym: str, row: dict, *,
                                        bot_name: str, mode_is_sim: bool,
                                        is_futures: bool) -> bool:
    """A priced, completed partial WAL may coexist with reducing the rest.

    This is not permission to retry an unknown order. The caller must retain
    its normal exit-intent/claim/flatness guards and close serialization.
    """
    if not isinstance(row, dict):
        return False
    if not is_futures:
        from trading.spot_acquisition_basis import runtime_entry_marker
        try:runtime_entry_marker(row,bot_name=bot_name,mode_is_sim=mode_is_sim)
        except ValueError:return False
    pending = row.get("accounting_pending_partials")
    if not pending:
        return True
    if (not isinstance(pending, list) or row.get("claim_conflict")
            or row.get("entry_price_unverified")
            or row.get("accounting_pending") or row.get("accounting_already_booked")
            or row.get("verified_flat_pending_accounting")):
        return False
    try:
        for item in pending:
            checked = validated_pending_partial_accounting_item(
                item, symbol=sym, bot_name=bot_name,
                mode_is_sim=mode_is_sim, is_futures=is_futures,
            )
            if row.get("entry_id") and checked.get("entry_id") != row.get("entry_id"):
                return False
            if checked.get("buy_time") != row.get("buy_time"):
                return False
            if not is_futures and "spot_acquisition_entry_v1"in row:
                from core.database import confirm_committed_spot_acquisition_record
                record=checked.get("spot_acquisition_record")
                if record is None or not confirm_committed_spot_acquisition_record(record):return False
            for key in ("buy_price", "sell_price", "invested_usdt"):
                value = _finite_float_or_none(checked.get(key))
                if value is None or value <= 0.0:
                    return False
            for key in ("profit_usdt", "profit_pct"):
                value = checked.get(key)
                if isinstance(value, bool) or not math.isfinite(float(value)):
                    return False
        if not update_many_if_current(
                state, sym, {"accounting_pending_partials": pending}, row):
            return False
        live = state.get(sym)
        return bool(isinstance(live, dict) and _same_position_generation(live, row)
                    and live.get("accounting_pending_partials") == pending)
    except Exception:
        return False


def _unaccounted_entry_basis_closes(row: dict, restore_fields: Optional[dict] = None) -> bool:
    fragments = row.get("entry_basis_pending_closes")
    if not fragments:
        return False
    if not isinstance(fragments, list) or row.get("entry_price_unverified"):
        return True
    booked = row.get("accounting_already_booked") is True or (
        isinstance(restore_fields, dict) and restore_fields.get("accounting_already_booked") is True)
    if not booked:
        return True
    return any(not isinstance(fragment, dict) or fragment.get("staged") is not True
               or (index < len(fragments) - 1 and fragment.get("accounted") is not True)
               for index, fragment in enumerate(fragments))


def remove_with_restore_fields(
    state,
    sym: str,
    fields: Dict[str, Any],
    *,
    expected_row: Optional[dict] = None,
    expected_fields: Optional[dict] = None,
    require_unchanged_row: bool = False,
) -> bool:
    """Remove state while supporting older/fake state objects in tests/tools."""
    getter = getattr(state, "get", None)
    current = getter(sym) if callable(getter) else None
    if require_unchanged_row and (expected_row is None or current != expected_row):
        return False
    if expected_fields is not None and (expected_row is None or (current is not None and (
            not _same_position_generation(current, expected_row)
            or not _update_still_current(current, current, expected_fields)))):
        return False
    if (isinstance(current, dict)
            and (expected_row is None or _same_position_generation(current, expected_row))
            and (current.get("accounting_pending_partials")
                 or _unaccounted_entry_basis_closes(current, fields))):
        update_many_if_current(state, sym, fields, current, expected_fields=expected_fields)
        return False
    remove = state.remove
    try:
        params = inspect.signature(remove).parameters
    except (TypeError, ValueError):
        params = {}
    if require_unchanged_row:
        if "require_unchanged_row" not in params:
            return False
        options = {"expected_row": expected_row, "require_unchanged_row": True}
        if expected_fields is not None:
            if "expected_fields" not in params:
                return False
            options["expected_fields"] = expected_fields
        result = remove(sym, fields, **options)
        return result is None or result is True
    supports_restore = any(
        p.kind == inspect.Parameter.VAR_POSITIONAL for p in params.values()
    ) or len(params) >= 2
    supports_expected = (
        "expected_row" in params
        or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    )
    if expected_row is not None and supports_expected:
        if expected_fields is not None and "expected_fields" in params:
            result = remove(sym, fields, expected_row=expected_row, expected_fields=expected_fields)
            return result is None or result is True
        result = remove(sym, fields, expected_row=expected_row)
        return result is None or result is True
    if expected_row is not None:
        getter = getattr(state, "get", None)
        if callable(getter):
            current = getter(sym)
            current_key = _position_generation_key(current)
            expected_key = _position_generation_key(expected_row)
            if (
                current is None
                or (
                    current_key is not None
                    and expected_key is not None
                    and current_key != expected_key
                )
            ):
                return True
    if not supports_restore:
        result = state.remove(sym)
        return result is None or result is True
    result = remove(sym, fields)
    return result is None or result is True


def trade_state_book_sha256(rows: dict) -> str:
    encoded = json.dumps(
        rows, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False,
    ).encode('utf-8')
    return hashlib.sha256(encoded).hexdigest()


def update_many_if_current(
    state,
    sym: str,
    fields: Dict[str, Any],
    expected_row: dict,
    *,
    expected_fields: Optional[dict] = None,
    require_unchanged_row: bool = False,
    expected_book_sha256: str | None = None,
) -> bool:
    """Update only the position generation represented by ``expected_row``.

    Real ``TradeState`` instances perform the check atomically.  Older test and
    tool doubles receive a conservative pre-check before their legacy method is
    called; an absent or replaced generation makes the stale update obsolete.
    """
    update_many = state.update_many
    try:
        params = inspect.signature(update_many).parameters
    except (TypeError, ValueError):
        params = {}
    supports_expected = (
        "expected_row" in params
        or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    )
    guards = {}
    if expected_fields is not None and "expected_fields" in params:
        guards["expected_fields"] = expected_fields
    if require_unchanged_row and "require_unchanged_row" in params:
        guards["require_unchanged_row"] = True
    if expected_book_sha256 is not None:
        if "expected_book_sha256" not in params:
            return False
        guards["expected_book_sha256"] = expected_book_sha256
    check_fields = expected_fields is not None and "expected_fields" not in guards
    check_row = require_unchanged_row and "require_unchanged_row" not in guards
    if check_fields or check_row:
        getter = getattr(state, "get", None)
        current = getter(sym) if callable(getter) else None
        if (check_fields and not _update_still_current(current, current, expected_fields)
                or check_row and current != expected_row):
            return False
    if supports_expected:
        result = update_many(sym, fields, expected_row=expected_row, **guards)
        return result is None or result is True

    getter = getattr(state, "get", None)
    if callable(getter):
        current = getter(sym)
        current_key = _position_generation_key(current)
        expected_key = _position_generation_key(expected_row)
        if current is None or (
            current_key is not None
            and expected_key is not None
            and current_key != expected_key
        ):
            return True
    result = update_many(sym, fields)
    return result is None or result is True


_BREAKEVEN_REPLAY_LOCK = threading.Lock()


def persist_breakeven_transition(
    owner, sym: str, row: dict, be_price: Optional[float] = None,
) -> Optional[bool]:
    """Persist/replay one generation's BE activation, including its claim.

    None means no transition (or an obsolete generation). False keeps the
    exact intent retryable even if another snapshot already saved its RAM
    flags. This process-local bookkeeping never rolls back position facts;
    startup resync mirrors any flags that reached the restart snapshot.
    """
    state = owner.state
    getter = getattr(state, "get", None)
    if not callable(getter):
        return False if be_price is not None else None

    def matches(current, expected, fields=None):
        if _same_position_generation(current, expected):
            return True
        # Narrow legacy adapters may not carry a canonical generation. Keep
        # their existing exact-row behavior; real TradeState rows have keys.
        return (
            isinstance(current, dict)
            and _position_generation_key(current) is None
            and _position_generation_key(expected) is None
            and (current == expected or current == {**expected, **(fields or {})})
        )

    with _BREAKEVEN_REPLAY_LOCK:
        pending = getattr(owner, "_pending_breakeven_replays", None)
        if pending is None:
            pending = {}
            owner._pending_breakeven_replays = pending
        observed = list(pending.items())
    # Only live failed generations may occupy the map. State reads can retry
    # registry I/O, so they must never run under the bookkeeping lock.
    for key, pending_replay in observed:
        obsolete = pending_replay["state"] is not state
        if not obsolete:
            try:
                current = getter(key)
            except Exception:
                continue  # Unknown is not proof that the intent disappeared.
            obsolete = not matches(
                current, pending_replay["row"], pending_replay["fields"]
            )
        if obsolete:
            with _BREAKEVEN_REPLAY_LOCK:
                if pending.get(key) is pending_replay:
                    pending.pop(key, None)

    with _BREAKEVEN_REPLAY_LOCK:
        pending_replay = pending.get(sym)
    if pending_replay is None and be_price is None:
        return None
    if owner.state is not state or not matches(getter(sym), row):
        return None
    if pending_replay is None:
        price = _finite_float_or_none(be_price)
        if price is None or price <= 0.0:
            return False
        candidate = {
            "state": state,
            "row": copy.deepcopy(row),
            "fields": {"be_active": True, "be_price": price},
        }
        with _BREAKEVEN_REPLAY_LOCK:
            pending_replay = pending.setdefault(sym, candidate)
    if pending_replay["state"] is not state or not matches(
        row, pending_replay["row"], pending_replay["fields"]
    ):
        return None

    persisted = update_many_if_current(
        state, sym, pending_replay["fields"], pending_replay["row"]
    )
    current = getter(sym)
    obsolete = owner.state is not state or not matches(
        current, pending_replay["row"], pending_replay["fields"]
    )
    if persisted and not obsolete:
        obsolete = (
            current.get("be_active") is not True
            or _finite_float_or_none(current.get("be_price"))
            != pending_replay["fields"]["be_price"]
        )
    if obsolete:
        with _BREAKEVEN_REPLAY_LOCK:
            if pending.get(sym) is pending_replay:
                pending.pop(sym, None)
        return None
    if persisted:
        with _BREAKEVEN_REPLAY_LOCK:
            if pending.get(sym) is pending_replay:
                pending.pop(sym, None)
        row.update(pending_replay["fields"])
    return persisted


def release_claim_if_absent_for_generation(
    state,
    sym: str,
    expected_row: dict,
) -> bool:
    """Release only the absent claim generation represented by a row."""
    release = state.release_claim_if_absent
    try:
        params = inspect.signature(release).parameters
    except (TypeError, ValueError):
        params = {}
    supports_expected = (
        "expected_row" in params
        or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    )
    if supports_expected:
        result = release(sym, expected_row=expected_row)
        return result is None or result is True

    getter = getattr(state, "get", None)
    if callable(getter):
        current = getter(sym)
        if current is not None:
            if not _same_position_generation(current, expected_row):
                return True
            return False
    result = release(sym)
    return result is None or result is True


def _merge_final_entry_fields(current: dict, fields: dict) -> dict:
    """Final entry metadata cannot rewind an already monitored generation."""
    merged = copy.deepcopy(fields)
    active = current.get("entry_price_unverified") is not True
    reduced = _finite_float(current.get("amount")) < _finite_float(current.get("original_amount"))
    basis_recovery = bool(current.get("entry_basis_pending_closes")) and current.get("entry_price_unverified") is True
    closed = current.get("accounting_pending") or current.get("accounting_already_booked") or current.get("verified_flat_pending_accounting")
    if active or reduced or closed or basis_recovery:
        for key in ("amount", "invested_usdt", "original_amount", "highest", "lowest",
                    "funding_paid", "liquidation_price", "initial_liq_distance"):
            if key in current:
                merged.pop(key, None)
        for key in ("partial_sold", "break_even", "be_active"):
            if current.get(key) is True:
                merged[key] = True
        if closed or basis_recovery:
            for key in ("buy", "initial_entry_fee", "fees_paid"):
                merged.pop(key, None)
        else:
            old_fee = _finite_float(current.get("initial_entry_fee"))
            final_fee = _finite_float(fields.get("initial_entry_fee"), old_fee)
            if "fees_paid" in fields:
                merged["fees_paid"] = _finite_float(current.get("fees_paid")) + (final_fee - old_fee)
            # Spot's final net amount may remove a base-currency entry fee.
            # Apply that correction to the CURRENT rest, never its old gross.
            if current.get("position_type", "SPOT") == "SPOT":
                gross = _finite_float(current.get("original_amount"))
                final_original = _finite_float(fields.get("original_amount"), gross)
                base_fee = max(0.0, gross - final_original)
                if base_fee:
                    merged["amount"] = max(0.0, _finite_float(current.get("amount")) - base_fee)
                    merged["original_amount"] = final_original
    if "spot_acquisition_entry_v1"in fields:
        from trading.spot_acquisition_basis import runtime_entry_marker,check_runtime_acquisition
        marker=runtime_entry_marker(current)
        if marker is None:
            # Existing untagged state is never upgraded by a late annotation.
            merged.pop("spot_acquisition_entry_v1",None)
            merged.pop("spot_acquisition_basis_v1",None)
            merged.pop("spot_claim_entry_subject_v1",None)
        elif basis_recovery or closed or marker['state']=='finalized':
            if marker['state']=='finalized':check_runtime_acquisition(current)
            # Keep the entire actual bound operand set atomically. Dedicated
            # raw-fill recovery, not this late result, owns unresolved changes.
            for key in ("spot_acquisition_entry_v1","spot_acquisition_basis_v1", "spot_claim_entry_subject_v1", "buy",
                    "amount","invested_usdt","original_amount","initial_entry_fee","fees_paid",
                    "spot_entry_initial_invested_usdt","spot_entry_observed_amount","spot_entry_order_id",
                    "entry_price_unverified","entry_fee_finalization_pending","provisional"):
                merged.pop(key,None)
    identity = fields.get("entry_position_identity_v1")
    if (type(identity) is dict and identity.get("observation_source") == "mexc_exact_cid_lookup"
            and (active or reduced or closed or basis_recovery
                 or current.get("futures_entry_client_order_id") != identity.get("client_order_id")
                 or current.get("entry_position_submission_v1") != fields.get("entry_position_submission_v1")
                 or any(current.get(key) is not None for key in (
                "entry_position_identity_v1", "futures_physical_close_pending_v1",
                "full_exit_client_order_id", "partial_exit_client_order_id",
            )))):
        # An entry response arriving after physical exit work cannot replace
        # the identity already used by that work or upgrade its legacy basis.
        merged.pop("entry_position_identity_v1", None)
    if basis_recovery:
        # Executed close receipts must still pass the dedicated entry-basis
        # healer. Late entry completion cannot declare that ledger resolved.
        for key in ("entry_price_unverified", "provisional", "entry_fee_finalization_pending"):
            merged.pop(key, None)
    if "mexc_entry_position_observation_v1" in merged and (
            active or reduced or closed or basis_recovery
            or current.get("mexc_entry_position_observation_v1") is not None
            or current.get("full_exit_client_order_id") is not None
            or current.get("partial_exit_client_order_id") is not None):
        merged.pop("mexc_entry_position_observation_v1", None)
    if current.get("buy_time"):
        merged.pop("buy_time", None)
    return merged


def promote_position_generation(
    state,
    sym: str,
    fields: Dict[str, Any],
    expected_row: dict,
    *,
    create_fields: Optional[Dict[str, Any]] = None,
    finalize_entry: bool = False,
    create_if_absent: bool = True,
) -> Optional[bool]:
    """Promote one entry generation without rewriting a replacement.

    ``True`` means the expected generation is current and durable, ``False``
    means its write failed, and ``None`` means another generation superseded
    the operation.  Callers must never rollback an exchange position on the
    ``None`` outcome because it may belong to that replacement generation.
    """
    has = getattr(state, "has", None)
    create_path = not (callable(has) and has(sym))
    if create_path and not create_if_absent:
        return None
    if not create_path:
        if finalize_entry and "finalize_entry" in inspect.signature(state.update_many).parameters:
            result = state.update_many(sym, fields, expected_row=expected_row, finalize_entry=True)
        else:
            if finalize_entry:
                current = state.get(sym)
                if isinstance(current, dict) and _same_position_generation(current, expected_row):
                    fields = _merge_final_entry_fields(current, fields)
            result = update_many_if_current(state, sym, fields, expected_row)
    else:
        payload = fields if create_fields is None else create_fields
        add = state.add
        try:
            params = inspect.signature(add).parameters
        except (TypeError, ValueError):
            params = {}
        supports_if_absent = (
            "if_absent" in params
            or any(
                p.kind == inspect.Parameter.VAR_KEYWORD
                for p in params.values()
            )
        )
        if supports_if_absent:
            result = add(sym, payload, if_absent=True)
        else:
            result = add(sym, payload)
    getter = getattr(state, "get", None)
    if callable(getter):
        current = getter(sym)
        if current is None:
            # A failed first insert is a real durability failure.  Absence
            # after any other outcome means the generation became obsolete
            # while the write was in flight and must not trigger a rollback.
            if create_path and result is False:
                return False
            return None
        if not _same_position_generation(current, expected_row):
            return None
        if create_path and result is False:
            # The atomic create may have lost to the same generation, or its
            # first persistence attempt may have failed after memory mutation.
            # Retry as a guarded merge so monitor-written fields survive.
            update_many = getattr(state, "update_many", None)
            if callable(update_many):
                result = update_many_if_current(
                    state, sym, fields, expected_row
                )
                current = getter(sym)
                if current is None or not _same_position_generation(
                    current, expected_row
                ):
                    return None
    return result is None or result is True


def add_position_if_absent(
    state,
    sym: str,
    row: Dict[str, Any],
) -> Optional[bool]:
    """Create one recovered position without replacing concurrent state.

    ``True`` means this row was created, ``False`` means its write failed, and
    ``None`` means another position generation already exists or won the race.
    Production ``TradeState`` instances perform the absence check atomically;
    older test/tool doubles retain their legacy ``add`` contract.
    """
    add = state.add
    try:
        params = inspect.signature(add).parameters
    except (TypeError, ValueError):
        params = {}
    explicit_if_absent = "if_absent" in params
    supports_if_absent = (
        explicit_if_absent
        or any(
            p.kind == inspect.Parameter.VAR_KEYWORD
            for p in params.values()
        )
    )
    if supports_if_absent:
        result = add(sym, row, if_absent=True)
    else:
        result = add(sym, row)

    # TradeState reports an atomically occupied slot as ``None``.  Keep
    # legacy adapters that conventionally return None-for-success compatible
    # unless they explicitly expose the new keyword contract.
    if explicit_if_absent and result is None:
        return None

    getter = getattr(state, "get", None)
    if callable(getter):
        current = getter(sym)
        if current is None:
            return False if result is False else None
        if isinstance(current, dict):
            if not _same_position_generation(current, row):
                return None
            if result is False:
                return False
    return result is None or result is True


class TradeState:
    """Thread-safe wrapper around the trades dict + persistence.

    Parameters
    ----------
    db_file : str
        Path to trades.json on disk.
    initial : dict | None
        Pre-loaded raw state (already loaded from disk by caller). If
        None, starts empty.
    is_futures : bool
        Selects the validator: spot tolerates missing position_type,
        futures requires it.
    """

    def __init__(self,
                 db_file: str,
                 initial: Optional[dict] = None,
                 is_futures: bool = False,
                 bot_name: Optional[str] = None,
                 carrier_context_bot_name: Optional[str] = None,
                 carrier_context_mode_is_sim: Optional[bool] = None,
                 carrier_runtime_scope: Optional[dict] = None):
        self._db_file = db_file
        self._lock = threading.Lock()
        self._persist_lock = threading.Lock()
        # Registry callbacks/tests can synchronously trigger a newer state
        # update; reentrancy preserves ordering without self-deadlocking.
        self._registry_lock = threading.RLock()
        self._rev = 0
        self._persisted_rev = 0
        self._is_futures = is_futures
        self._registry_retry_pending: Dict[str, Dict[str, Any]] = {}
        self._registry_retry_generation: Dict[str, int] = {}
        self._registry_order_inflight: Dict[str, int] = {}
        self._fenced_cash_reset_inflight: set[str] = set()
        self._allocation_write_inflight: set[str] = set()
        self._allocation_io_inflight: dict = {}
        self._allocation_io_generation: dict = {}
        self._allocation_barrier_condition = threading.Condition(self._lock)
        self._allocation_write_owners: dict = {}
        self._allocation_invalidations: set[str] = set()
        self._anchor_cleanup_pending: set[str] = set()
        self._anchor_closed_bases: set[str] = set()
        self._registry_conflict_deferred: set[str] = set()
        self._registry_retry_interval_sec = 5.0
        self._registry_retry_next_at = 0.0
        # bot_name drives the SHARED multi-bot ownership registry
        # (bot_open_positions). When set, add()/remove() mirror the claim so
        # is_claimed_by_other() actually works (see _registry_* below).
        self._bot_name = bot_name
        # Independent runtime context; None never means LIVE.
        self._carrier_context_bot_name = carrier_context_bot_name
        self._carrier_context_mode_is_sim = carrier_context_mode_is_sim
        self._carrier_runtime_scope = copy.deepcopy(carrier_runtime_scope)
        # Stashed so caller can log rejections from main thread (we can't
        # log from __init__ without circular imports).
        if initial is None:
            initial = {}
        validator = validate_futures_state if is_futures else validate_spot_state
        clean, rejected = validator(initial)
        # Never silently drop or self-authorize a persisted carrier on restart.
        if isinstance(initial, dict):
            for sym, raw in initial.items():
                if isinstance(raw, dict) and 'futures_physical_close_pending_v1' in raw:
                    restored = clean.get(sym)
                    if not isinstance(restored, dict) or 'futures_physical_close_pending_v1' not in restored:
                        raise ValueError('physical close carrier could not be restored')
                    from trading.futures_physical_close_pending import validate_physical_pending
                    validate_physical_pending(restored['futures_physical_close_pending_v1'],
                        row=restored, bot_name=carrier_context_bot_name,
                        mode_is_sim=carrier_context_mode_is_sim, symbol=sym,
                        runtime_scope=self._carrier_runtime_scope)
        if isinstance(initial, dict):
            for sym, raw in initial.items():
                if isinstance(raw, dict) and 'futrend_cash_abort_fence_v1' in raw:
                    restored = clean.get(sym)
                    if not isinstance(restored, dict) or 'futrend_cash_abort_fence_v1' not in restored:
                        raise ValueError('cash abort fence reference could not be restored')
                    from trading.futures_physical_close_pending import validate_abort_fence_reference
                    validate_abort_fence_reference(restored['futrend_cash_abort_fence_v1'],
                        row=restored,bot_name=carrier_context_bot_name,
                        mode_is_sim=carrier_context_mode_is_sim,runtime_scope=self._carrier_runtime_scope)
        self._trades: Dict[str, Dict[str, Any]] = clean
        self.init_rejected: List[str] = rejected
        for sym, row in list(clean.items()):
            self._cleanup_committed_zero_fill(sym, row)
        self._recover_finalized_cash_anchors_on_startup()
        self._cleanup_orphaned_claim_release_markers(clean)
        # Startup resync: re-claim positions we just loaded. Do not delete
        # registry rows missing from local JSON here: a corrupted/lagging state
        # file can be empty while the exchange still holds a live position.
        # Exchange-aware close/reconcile paths release claims via remove().
        self._resync_registry(clean)

    #  Shared multi-bot ownership registry (bot_open_positions) 
    # The claim is written/removed at the canonical lifecycle choke-points
    # (add/remove) so EVERY path  normal open, provisional orphan write,
    # full close, emergency close, reconcile removal  keeps the registry in
    # sync from ONE place (no per-call-site patchwork).

    def _cleanup_committed_zero_fill(self, sym: str, row: dict) -> bool:
        """Remove only the unchanged provisional row of a committed SQL recovery."""
        if (not self._is_futures or not self._bot_name or row.get("provisional") is not True
                or not row.get("futures_entry_client_order_id")):
            return False
        from core.database import get_committed_zero_fill_intent, is_completed_unprepared_futures_release
        from core.futures_bot_reconcile import (
            _UNPREPARED_ABORT_REASON, _ZERO_FILL_ABORT_REASON, _matches_unsubmitted_provisional_row,
            _unsubmitted_provisional_generation,
        )

        try:
            entry_id = row.get("entry_id")
            opening = {}
            if self._bot_name == "CROSS":
                from trading.cross_rebalance_recovery import unfunded_cross_opening_time

                opening["opening_time"] = unfunded_cross_opening_time(row)
            receipt = get_committed_zero_fill_intent(self._bot_name, sym, entry_id, **opening)
            confirmed = _unsubmitted_provisional_generation(
                row, receipt, retry_abort_reason=_ZERO_FILL_ABORT_REASON, intent_status="FINALIZED",
            )
            if not confirmed and self._bot_name == "FUTURES":
                cid = row["futures_entry_client_order_id"]
                confirmed = _matches_unsubmitted_provisional_row(
                    row, entry_id, cid, row.get("position_type"), retry_abort_reason=_UNPREPARED_ABORT_REASON,
                ) and is_completed_unprepared_futures_release(sym, entry_id, cid)
        except Exception:
            # The SQL mirror independently checks the receipt before an upsert.
            self._log_registry_warning(f"zero-fill receipt unavailable for {self._bot_name}:{sym}")
            return False
        if not confirmed:
            return False
        with self._registry_lock:
            with self._lock:
                if (self._trades.get(sym) != row or self._registry_order_inflight.get(sym)
                        or sym in self._allocation_write_inflight):
                    return False
                self._trades.pop(sym)
                rev, snapshot = self._snapshot_locked()
            self._clear_registry_retry_if_absent(sym)
            self._persist_snapshot(rev, snapshot)
        return True

    def _recover_finalized_cash_anchors_on_startup(self) -> None:
        """Resolve terminal retained JSON before any original claim resync."""
        if (self._is_futures is not True or self._bot_name != 'FUTREND'
                or self._carrier_context_bot_name != 'FUTREND'
                or self._carrier_context_mode_is_sim is not False):
            return
        for sym, row in list(self._trades.items()):
            carrier=row.get('futures_physical_close_pending_v1') if isinstance(row,dict) else None
            if type(carrier) is dict and carrier.get('remaining_contracts') == 0:
                status=self._try_futrend_finalized_anchor_cleanup(sym,expected_row=copy.deepcopy(row),
                    runtime_scope=self._carrier_runtime_scope)
                if status == 'removed': self._anchor_closed_bases.add(sym)

    def _try_futrend_finalized_anchor_cleanup(self, sym: str, *, expected_row: dict,
            runtime_scope: dict) -> str:
        """Read actual immutable anchor before deleting one exact JSON generation.

        Native/source and original receipt authority are not created here. An
        unavailable reader or persist failure blocks old-generation resync.
        """
        if (self._is_futures is not True or self._bot_name != 'FUTREND'
                or self._carrier_context_bot_name != 'FUTREND'
                or self._carrier_context_mode_is_sim is not False
                or type(expected_row) is not dict or type(runtime_scope) is not dict
                or runtime_scope != self._carrier_runtime_scope):
            return 'pending'
        marker=expected_row.get('futrend_cash_retired_batch_v1')
        if type(marker) is dict and type(marker.get('schema')) is int and marker['schema']==2:
            return self._try_native_finalized_anchor_cleanup(sym,expected_row=expected_row,runtime_scope=runtime_scope)
        try:
            safe_expected=copy.deepcopy(expected_row); safe_scope=copy.deepcopy(runtime_scope)
            from core.database import read_futrend_finalized_cash_anchor_db
            from trading.futures_physical_close_pending import FIELD, _bytes
        except Exception:
            with self._lock:
                self._anchor_cleanup_pending.add(sym); self._fenced_cash_reset_inflight.add(sym)
            return 'pending'
        with self._registry_lock:
            removed=None
            try:
                with self._lock:
                    current=self._trades.get(sym)
                    if current is None:
                        self._anchor_cleanup_pending.discard(sym)
                        self._fenced_cash_reset_inflight.discard(sym)
                        return 'absent'
                    if (_bytes(current)!=_bytes(safe_expected)
                            or not _same_position_generation(current,safe_expected)
                            or self._registry_order_inflight.get(sym,0)
                            or sym in self._fenced_cash_reset_inflight and sym not in self._anchor_cleanup_pending):
                        return 'pending'
                    carrier=current.get(FIELD)
                    if type(carrier) is not dict or carrier.get('remaining_contracts') != 0:
                        return 'pending'
                    self._anchor_cleanup_pending.add(sym)
                    self._fenced_cash_reset_inflight.add(sym)
                    anchor=read_futrend_finalized_cash_anchor_db(runtime_scope=safe_scope,
                        symbol=sym,expected_row=copy.deepcopy(current))
                    if anchor is None:
                        self._anchor_cleanup_pending.discard(sym)
                        self._fenced_cash_reset_inflight.discard(sym)
                        return 'not_finalized'
                    if type(anchor) is not dict or anchor.get('entry_id')!=current.get('entry_id'):
                        return 'pending'
                    removed=self._trades.pop(sym)
                    rev,snapshot=self._snapshot_locked()
                if self._persist_snapshot(rev,snapshot) not in ('persisted','stale'):
                    with self._lock:
                        if sym not in self._trades: self._trades[sym]=removed
                    return 'pending'
                with self._lock:
                    self._registry_retry_pending.pop(sym,None)
                    self._registry_retry_generation.pop(sym,None)
                    self._registry_conflict_deferred.discard(sym)
                    self._anchor_cleanup_pending.discard(sym)
                    self._fenced_cash_reset_inflight.discard(sym)
                return 'removed'
            except BaseException as exc:
                with self._lock:
                    if removed is not None and sym not in self._trades:
                        self._trades[sym]=removed
                    self._anchor_cleanup_pending.add(sym)
                    self._fenced_cash_reset_inflight.add(sym)
                if not isinstance(exc,Exception):
                    raise
                return 'pending'


    def _try_native_finalized_anchor_cleanup(self,sym,*,expected_row,runtime_scope):
        """Native anchor PRE outside Registry/State, followed by original cleanup CAS."""
        from _thread import RLock as _NativeStateRLock
        native_state = self
        native_state_module = sys.modules.get('bot_utils.trade_state')
        native_state_class = (vars(native_state_module).get('TradeState')
            if type(native_state_module) is ModuleType else None)
        native_state_data = (object.__getattribute__(native_state, '__dict__')
            if type(native_state) is native_state_class else {})
        native_state_lock = native_state_data.get('_lock')
        native_state_barrier = native_state_data.get('_allocation_barrier_condition')
        if (type(native_state_lock) is not LockType or native_state_lock.locked()
                or type(native_state_barrier) is not threading.Condition
                or vars(native_state_barrier).get('_lock') is not native_state_lock):
            return 'pending'
        if (type(self._registry_lock) is not _NativeStateRLock or self._registry_lock._is_owned() is not False):
            return 'pending'
        from core.symbol_locks import is_symbol_lock_active
        if is_symbol_lock_active(sym) is not False:
            return 'pending'
        from core import database as native_db
        cached=getattr(native_db._conn_local,'conn',None)
        if cached is not None and cached.in_transaction:return 'pending'
        from trading.native_training_qualification import _origin
        native_constructor, native_constructor_proof = _origin('bot_utils.trade_state', 'TradeState.__init__')
        if (native_state_class.__init__ is not native_constructor
                or native_constructor.__globals__ is not vars(native_state_module)
                or not native_constructor_proof.matches(native_constructor)):
            return 'pending'
        safe_expected=copy.deepcopy(expected_row);safe_scope=copy.deepcopy(runtime_scope)
        from core.database import read_futrend_finalized_cash_anchor_db
        from trading.futures_physical_close_pending import FIELD
        removed=None
        try:
            with self._registry_lock:
                with self._lock:
                    current=self._trades.get(sym)
                    if current is None:
                        self._anchor_cleanup_pending.discard(sym);self._fenced_cash_reset_inflight.discard(sym)
                        return 'absent'
                    if (current!=safe_expected or not _same_position_generation(current,safe_expected)
                            or self._registry_order_inflight.get(sym,0)
                            or sym in self._fenced_cash_reset_inflight and sym not in self._anchor_cleanup_pending):
                        return 'pending'
                    carrier=current.get(FIELD)
                    if type(carrier) is not dict or carrier.get('remaining_contracts')!=0 or carrier.get('batch') is not None:
                        return 'pending'
                    original=current;generation=self._allocation_io_generation.get(sym,0)
                    self._anchor_cleanup_pending.add(sym);self._fenced_cash_reset_inflight.add(sym)
            anchor=read_futrend_finalized_cash_anchor_db(runtime_scope=safe_scope,symbol=sym,expected_row=safe_expected)
            with self._registry_lock:
                with self._lock:
                    current=self._trades.get(sym)
                    if (current is not original or current!=safe_expected
                            or self._allocation_io_generation.get(sym,0)!=generation
                            or self._registry_order_inflight.get(sym,0)
                            or sym not in self._fenced_cash_reset_inflight or sym not in self._anchor_cleanup_pending):
                        return 'pending'
                    if anchor is None:
                        self._anchor_cleanup_pending.discard(sym);self._fenced_cash_reset_inflight.discard(sym)
                        return 'not_finalized'
                    if (type(anchor) is not dict or anchor.get('kind')!='actual_native_terminal_anchor_v1'
                            or anchor.get('entry_id')!=current.get('entry_id')):
                        return 'pending'
                    removed=self._trades.pop(sym);rev,snapshot=self._snapshot_locked()
                if self._persist_snapshot(rev,snapshot) not in ('persisted','stale'):
                    with self._lock:
                        if sym not in self._trades:self._trades[sym]=removed
                    return 'pending'
                with self._lock:
                    self._registry_retry_pending.pop(sym,None);self._registry_retry_generation.pop(sym,None)
                    self._registry_conflict_deferred.discard(sym)
                    self._anchor_cleanup_pending.discard(sym);self._fenced_cash_reset_inflight.discard(sym)
                return 'removed'
        except BaseException as error:
            with self._registry_lock:
                with self._lock:
                    if removed is not None and sym not in self._trades:self._trades[sym]=removed
                    self._anchor_cleanup_pending.add(sym);self._fenced_cash_reset_inflight.add(sym)
            if not isinstance(error,Exception):raise
            return 'pending'
    def cleanup_futrend_finalized_cash_anchor(self, sym: str, *, expected_row: dict,
            runtime_scope: dict) -> bool:
        """Cleanup only an anchor-verified JSON row; never release/recreate claims."""
        status=self._try_futrend_finalized_anchor_cleanup(sym,expected_row=expected_row,
            runtime_scope=runtime_scope)
        if status == 'not_finalized':
            current=self.get(sym)
            if current is not None: self._resync_registry({sym:current})
        return status == 'removed'

    def _registry_upsert(self, sym: str, data: dict, *, _state_lock_held: bool = False) -> bool:
        native_primary_error = None
        native_wal_mirror = None
        native_wal_mirror_close_identity = None
        native_wal_mirror_close = native_wal_mirror_close_proof = None
        if sym in getattr(self,'_anchor_cleanup_pending',set()):
            return False
        try:
            if self._bot_name == 'FUTREND' and self._carrier_context_mode_is_sim is False:
                from trading.futrend_cash_batch_plan import canonical
                if type(_state_lock_held) is not bool:
                    return False
                if _state_lock_held:
                    # remove keeps StateLock across its generation check, claim
                    # staging and pop. Only that exact caller may borrow it.
                    frame = inspect.currentframe()
                    caller = frame.f_back if frame is not None else None
                    try:
                        if (caller is None or caller.f_code is not TradeState.remove.__code__
                                or caller.f_globals is not globals()
                                or caller.f_locals.get('self') is not self
                                or caller.f_locals.get('sym') != sym
                                or caller.f_locals.get('marker_expected') is not data
                                or caller.f_locals.get('current') is not self._trades.get(sym)
                                or not self._lock.locked()):
                            return False
                    finally:
                        del caller
                        del frame
                with nullcontext() if _state_lock_held else self._lock:
                    current = self._trades.get(sym)
                    if isinstance(current, dict) and 'futrend_open_funding_checkpoint_v1' in current:
                        return False
                    keys = ('funding_paid', 'funding_next_check_at', 'futrend_open_funding_revision',
                        'futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1', 'futrend_open_source_recovery_unverified_v1')
                    if (isinstance(current, dict) and isinstance(data, dict)
                            and canonical({key: current[key] for key in keys if key in current})
                            != canonical({key: data[key] for key in keys if key in data})):
                        return False
        except Exception:
            return False
        if not self._bot_name:
            return True
        try:
            from core.database import upsert_open_position
            normalized, reason = _normalize_position_row(
                data,
                is_futures=self._is_futures,
                carrier_context_bot_name=self._carrier_context_bot_name,
                carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,
                carrier_runtime_scope=self._carrier_runtime_scope,
                symbol=sym,
            )
            if normalized is None:
                self._log_registry_warning(
                    f"upsert rejected invalid numeric state for "
                    f"{self._bot_name}:{sym}: {reason}"
                )
                return False

            native_carrier = normalized.get('futures_physical_close_pending_v1')
            native_batch = native_carrier.get('batch') if type(native_carrier) is dict else None
            native_ready = native_batch.get('commit_ready') if type(native_batch) is dict else None
            native_markers = {key: normalized.get(key) for key in ('futrend_cash_retired_batch_v1', 'futrend_cash_abort_fence_v1')}
            native_marker = native_batch is None and any(
                type(value) is dict and type(value.get('schema')) is int and value['schema'] == 2
                for value in native_markers.values())
            if (self._is_futures is True and self._bot_name == 'FUTREND'
                    and self._carrier_context_mode_is_sim is False
                    and ((type(native_batch) is dict and type(native_batch.get('schema')) is int and native_batch['schema'] == 2
                        and type(native_ready) is dict and type(native_ready.get('schema')) is int and native_ready['schema'] == 2)
                        or native_marker)):
                def same_ready_data(left, right):
                    # Local physical no-new-edge comparison, not a
                    # financial grant or substitute for SQL CAS.
                    work = [(left, right, 0, False)]
                    active_left, active_right = set(), set()
                    nodes = characters = integer_bits = 0
                    while work:
                        first, second, depth, leaving = work.pop()
                        if leaving:
                            active_left.remove(id(first))
                            active_right.remove(id(second))
                            continue
                        nodes += 1
                        if nodes > 4096 or depth > 32 or type(first) is not type(second):
                            return False
                        kind = type(first)
                        if kind is dict or kind is list:
                            if (len(first) != len(second) or len(first) > 4096
                                    or len(work) + len(first) + 1 > 4096
                                    or id(first) in active_left or id(second) in active_right):
                                return False
                            active_left.add(id(first))
                            active_right.add(id(second))
                            work.append((first, second, depth, True))
                            if kind is dict:
                                if (any(type(key) is not str or len(key) > 16384 for key in first)
                                        or any(type(key) is not str or len(key) > 16384 for key in second)):
                                    return False
                                for key, value in first.items():
                                    characters += len(key)
                                    if characters > 16384 or key not in second:
                                        return False
                                    work.append((value, second[key], depth + 1, False))
                            else:
                                for index in range(len(first)):
                                    work.append((first[index], second[index], depth + 1, False))
                        elif kind is str:
                            characters += len(first)
                            if characters > 16384 or len(first) != len(second) or first != second:
                                return False
                        elif kind is int:
                            integer_bits += first.bit_length() + second.bit_length()
                            if integer_bits > 131072 or first != second:
                                return False
                        elif kind is float:
                            first_hex, second_hex = float.hex(first), float.hex(second)
                            if first_hex in ('nan', 'inf', '-inf') or first_hex != second_hex:
                                return False
                        elif kind is bool or first is None:
                            if first is not second:
                                return False
                        else:
                            return False
                    return True
                # A physical update can carry the exact old WAL while close_lock
                # is held. Skipping PRE grants nothing: SQL independently checks
                # previous Ready; a new SQL edge without a handle stays pending.
                same_physical_wal = False
                actor_frame = None
                caller = inspect.currentframe().f_back
                try:
                    if (caller is not None and caller.f_code is TradeState.update_many.__code__
                            and caller.f_globals is globals() and caller.f_locals.get('self') is self
                            and caller.f_locals.get('sym') == sym):
                        previous = caller.f_locals.get('safe_expected_row')
                        previous_carrier = previous.get('futures_physical_close_pending_v1') if type(previous) is dict else None
                        previous_batch = previous_carrier.get('batch') if type(previous_carrier) is dict else None
                        previous_ready = previous_batch.get('commit_ready') if type(previous_batch) is dict else None
                        if native_marker and type(previous_carrier) is dict:
                            previous_markers = {key: previous.get(key) for key in native_markers}
                            same_physical_wal = same_ready_data(previous_markers, native_markers)
                        elif (type(previous_batch) is dict and type(previous_batch.get('schema')) is int and previous_batch['schema'] == 2
                                and type(previous_ready) is dict and type(previous_ready.get('schema')) is int and previous_ready['schema'] == 2):
                            same_physical_wal = same_ready_data(previous_ready, native_ready)
                    elif not native_marker and caller is not None:
                        # The genuine owned-restore actor already holds its full
                        # native PRE. Do not repeat Source/R1 preparation while
                        # that actor's original fenced reservation is active.
                        publisher = caller.f_globals.get('_publish_reserved')
                        actor = caller.f_globals.get('restore')
                        actor_frame = caller.f_back
                        if (type(publisher) is type(TradeState._registry_upsert)
                                and type(actor) is type(TradeState._registry_upsert)
                                and caller.f_globals.get('__name__') == 'trading.futrend_cash_state_lifecycle'
                                and caller.f_code is publisher.__code__ and caller.f_globals is publisher.__globals__
                                and actor_frame is not None and actor_frame.f_code is actor.__code__
                                and actor_frame.f_globals is caller.f_globals and actor.__globals__ is caller.f_globals
                                and actor_frame.f_locals.get('native_restore_publisher') is publisher
                                and type(actor_frame.f_locals.get('native_restore_publisher_identity')) is tuple
                                and len(actor_frame.f_locals['native_restore_publisher_identity']) == 2
                                and publisher.__code__ is actor_frame.f_locals['native_restore_publisher_identity'][0]
                                and publisher.__globals__ is actor_frame.f_locals['native_restore_publisher_identity'][1]
                                and caller.f_locals.get('state') is self and caller.f_locals.get('sym') == sym
                                and actor_frame.f_locals.get('state') is self and actor_frame.f_locals.get('sym') == sym
                                and actor_frame.f_locals.get('native_restore_prepared') is not None):
                            restored = actor_frame.f_locals.get('restored')
                            if (type(restored) is dict and restored.get('restore_kind') == 'held_cash_wal'
                                    and caller.f_locals.get('actual_restore') is restored
                                    and caller.f_locals.get('before') is actor_frame.f_locals.get('before')
                                    and caller.f_locals.get('candidate') is actor_frame.f_locals.get('actual')):
                                restored_row = restored.get('row')
                                restored_carrier = restored_row.get('futures_physical_close_pending_v1') if type(restored_row) is dict else None
                                restored_batch = restored_carrier.get('batch') if type(restored_carrier) is dict else None
                                restored_ready = restored_batch.get('commit_ready') if type(restored_batch) is dict else None
                                if (type(restored_batch) is dict and type(restored_batch.get('schema')) is int and restored_batch['schema'] == 2
                                        and type(restored_ready) is dict and type(restored_ready.get('schema')) is int and restored_ready['schema'] == 2):
                                    # No handle/grant: the actual SQL owned-claim
                                    # mirror still must consume its live PRE CAS.
                                    same_physical_wal = same_ready_data(restored_ready, native_ready)
                        if (caller.f_globals.get('__name__') == 'trading.futrend_cash_state_lifecycle'
                                and caller.f_code.co_name == '_publish_reserved'
                                and actor_frame is not None and actor_frame.f_globals is caller.f_globals
                                and actor_frame.f_code.co_name == 'restore' and not same_physical_wal):
                            # Names alone may only reject. A failed complete
                            # original-restore proof must never fall through to
                            # full Registry PRE inside its fenced reservation.
                            raise ValueError('native owned-restore retained WAL carry remains unconfirmed')
                finally:
                    del actor_frame
                    del caller
                if not same_physical_wal:
                    # Read-only momentary rejection before any Source/Logger
                    # PRE. These checks grant nothing and never acquire locks.
                    from core.symbol_locks import is_symbol_lock_active
                    if is_symbol_lock_active(sym) is not False:
                        raise ValueError('native WAL mirror close serialization remains active or unknown')
                    native_state = self
                    native_state_module = sys.modules.get('bot_utils.trade_state')
                    native_state_class = (vars(native_state_module).get('TradeState')
                        if type(native_state_module) is ModuleType else None)
                    native_state_data = (object.__getattribute__(native_state, '__dict__')
                        if type(native_state) is native_state_class else {})
                    native_state_lock = native_state_data.get('_lock')
                    native_state_barrier = native_state_data.get('_allocation_barrier_condition')
                    if (type(native_state_lock) is not LockType or native_state_lock.locked()
                            or type(native_state_barrier) is not threading.Condition
                            or vars(native_state_barrier).get('_lock') is not native_state_lock):
                        raise ValueError('native WAL mirror State lock remains active or unknown')
                    connection_local = upsert_open_position.__globals__.get('_conn_local')
                    current_connection = getattr(connection_local, 'conn', None)
                    if current_connection is not None and getattr(current_connection, 'in_transaction', True) is not False:
                        raise ValueError('native WAL mirror refuses an active or unknown SQLite transaction')
                    from core.futrend_cash_publication_sql_v1 import (prepare_actual_native_claim_wal_mirror,
                        close_actual_native_claim_wal_mirror)
                    from trading.native_training_qualification import _origin
                    native_constructor, native_constructor_proof = _origin('bot_utils.trade_state', 'TradeState.__init__')
                    if (native_state_class.__init__ is not native_constructor
                            or native_constructor.__globals__ is not vars(native_state_module)
                            or not native_constructor_proof.matches(native_constructor)):
                        raise ValueError('native WAL mirror original State constructor changed')
                    prepare, prepare_proof = _origin('core.futrend_cash_publication_sql_v1', 'prepare_actual_native_claim_wal_mirror')
                    close, close_proof = _origin('core.futrend_cash_publication_sql_v1', 'close_actual_native_claim_wal_mirror')
                    if (prepare is not prepare_actual_native_claim_wal_mirror or not prepare_proof.matches(prepare)
                            or close is not close_actual_native_claim_wal_mirror or not close_proof.matches(close)):
                        raise ValueError('actual native WAL mirror PRE/close source owners differ')
                    if close.__defaults__ is not None or close.__kwdefaults__ is not None or close.__closure__ is not None:
                        raise ValueError('actual native WAL mirror close callable profile differs')
                    native_wal_mirror_close_identity = (close.__code__, close.__globals__)
                    native_wal_mirror_close, native_wal_mirror_close_proof = close, close_proof
                    native_wal_mirror = prepare(self, sym, normalized)
                    if not prepare_proof.matches(prepare):
                        raise ValueError('actual native WAL mirror PRE owner changed')

            extra = {k: copy.deepcopy(normalized.get(k))
                     for k in _claim_extra_fields_for(self._bot_name, normalized) if k in normalized}
            if (not self._is_futures and self._bot_name in('SPOT','TREND')
                    and 'spot_acquisition_entry_v1'in normalized):
                from trading.spot_acquisition_basis import claim_entry_subject_data,AcquisitionPolicyError
                try:
                    extra['spot_claim_entry_subject_v1']=claim_entry_subject_data(normalized,
                        bot_name=self._bot_name,symbol=sym,mode_is_sim=False)
                except (AcquisitionPolicyError,KeyError,TypeError,ValueError,ArithmeticError):
                    # Preserve malformed marked state for repair, never invent
                    # a header-derived or legacy-qualified entry subject.
                    extra['spot_claim_entry_subject_v1']=None
            ok = upsert_open_position(
                bot_name=self._bot_name, symbol=sym,
                buy_price=_finite_float(
                    normalized.get("buy_price")
                    if normalized.get("buy_price") is not None
                    else normalized.get("buy")
                ),
                buy_time=normalized.get("buy_time") or "",
                amount=_finite_float(normalized.get("amount")),
                invested_usdt=_finite_float(normalized.get("invested_usdt")),
                position_type=normalized.get(
                    "position_type",
                    "FUTURES" if self._is_futures else "SPOT",
                ),
                leverage=_finite_float(normalized.get("leverage"), 1.0),
                state="OPEN",
                extra=extra,
                preserve_existing_generation=True,
                **({key: copy.deepcopy(normalized.get(key)) for key in
                    ('rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct', 'btc_trend', 'fear_greed')}
                    if 'futrend_cash_claim_restore_v1' in normalized else {}),
                **({'physical_carrier_runtime_scope': copy.deepcopy(self._carrier_runtime_scope)}
                   if ('futures_physical_close_pending_v1' in extra or 'futrend_cash_abort_fence_v1' in extra) else {}),
            )
            if ok is not True:
                self._log_registry_warning(
                    f"upsert failed or blocked for {self._bot_name}:{sym}"
                )
            return ok is True
        except Exception:
            # Registry is a coordination mirror, never the position truth
            # (trades.json is). A failure here must never break a trade.
            try:
                self._log_registry_warning(
                    f"upsert raised for {self._bot_name}:{sym}"
                )
                return False
            except BaseException as native_handler_error:
                native_primary_error = native_handler_error
                raise
        except BaseException as native_body_error:
            native_primary_error = native_body_error
            raise
        finally:
            if native_wal_mirror is not None:
                primary_error = native_primary_error
                try:
                    if (native_wal_mirror_close.__code__ is not native_wal_mirror_close_identity[0]
                            or native_wal_mirror_close.__globals__ is not native_wal_mirror_close_identity[1]
                            or native_wal_mirror_close.__defaults__ is not None
                            or native_wal_mirror_close.__kwdefaults__ is not None
                            or native_wal_mirror_close.__closure__ is not None):
                        raise ValueError('actual native WAL mirror close callable changed')
                    # The original owner clears its reference-only handle before
                    # its full proof POST. No full proof may skip that release.
                    native_wal_mirror_close(native_wal_mirror)
                    if not native_wal_mirror_close_proof.matches(native_wal_mirror_close):
                        raise ValueError('actual native WAL mirror close owner changed during cleanup')
                except BaseException as cleanup_error:
                    if primary_error is not None:
                        BaseException.add_note(primary_error, 'Native WAL mirror cleanup remained unconfirmed; primary failure preserved.')
                    elif isinstance(cleanup_error, Exception):
                        self._log_registry_warning('native WAL mirror cleanup remained unconfirmed')
                        return False
                    else:
                        raise

    def _registry_upsert_current(self, sym: str) -> bool:
        """Serialize registry mirrors and upsert only the current state row."""
        with self._allocation_io_scope(sym) as admitted:
            if not admitted:return False
            if sym in getattr(self,'_anchor_cleanup_pending',set()):
                return False
            if not self._bot_name:
                return True
            with self._lock:
                pending_open = isinstance(self._trades.get(sym), dict) and (
                    'futrend_open_funding_checkpoint_v1' in self._trades[sym])
            if pending_open:
                from trading.futrend_open_funding_state import retry_open_funding
                return retry_open_funding(self, sym)
            with self._registry_lock:
                with self._lock:
                    current = self._trades.get(sym)
                    data = copy.deepcopy(current) if current is not None else None
                if data is None:
                    return True
                if ('futrend_open_funding_checkpoint_v1' in data
                        and 'futrend_cash_claim_restore_v1' in data):
                    return False  # Explicit controller conflict; no priority policy.
                if 'futrend_open_funding_checkpoint_v1' in data:
                    from trading.futrend_open_funding_state import retry_open_funding
                    return retry_open_funding(self, sym)
                if 'futrend_cash_claim_restore_v1' in data:
                    # Retry/restart reuses the same exact SQL-held-WAL actor and
                    # refreshes its complete preimage; never mirror a stale cache.
                    from trading.futrend_cash_state_lifecycle import restore
                    return restore(self, sym, data)
                # A fence reset may have survived only in memory after a failed
                # snapshot. Never mirror its postimage before JSON is durable.
                if ('futrend_cash_abort_fence_v1' in data or 'futrend_zero_terminal_checkpoint_v1' in data or 'futrend_cash_retired_batch_v1' in data or 'futrend_locally_unsent_full_checkpoint_v1' in data) and not self.flush_pending():
                    return False
                with self._lock:
                    if self._trades.get(sym) != data:
                        return False
                return self._registry_upsert(sym, data)

    def _registry_generation_conflict(
        self,
        sym: str,
        data: dict,
    ) -> Optional[bool]:
        """Read whether an active self-claim proves another generation."""
        if not self._bot_name:
            return False
        try:
            from core.database import open_position_claim_generation_conflicts

            return open_position_claim_generation_conflicts(
                self._bot_name,
                sym,
                data.get("position_type", "FUTURES" if self._is_futures else "SPOT"),
                data.get("entry_id"),
            )
        except Exception:
            return None

    def _registry_remove(
        self,
        sym: str,
        *,
        expected_entry_id: Optional[str] = None,
        expected_buy_time: Optional[str] = None,
        expected_position_type: Optional[str] = None,
    ) -> bool:
        if not self._bot_name:
            return True
        try:
            from core.database import remove_open_position
            if expected_entry_id is None:
                ok = remove_open_position(self._bot_name, sym)
            else:
                guards = {"expected_entry_id": expected_entry_id}
                if expected_buy_time is not None:
                    guards["expected_buy_time"] = expected_buy_time
                if expected_position_type is not None:
                    guards["expected_position_type"] = expected_position_type
                ok = remove_open_position(self._bot_name, sym, **guards)
            if ok is not True:
                self._log_registry_warning(
                    f"remove failed for {self._bot_name}:{sym}"
                )
            return ok is True
        except Exception:
            self._log_registry_warning(
                f"remove raised for {self._bot_name}:{sym}"
            )
            return False

    def _registry_remove_expected(self, sym: str, expected_row: Any) -> bool:
        """Remove a claim generation while preserving legacy test doubles."""
        entry_id = (
            expected_row.get("entry_id")
            if isinstance(expected_row, dict)
            else None
        )
        if not isinstance(entry_id, str) or not entry_id.strip():
            return self._registry_remove(sym)
        remove = self._registry_remove
        try:
            params = inspect.signature(remove).parameters
        except (TypeError, ValueError):
            params = {}
        supports_keywords = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        if "expected_entry_id" in params or supports_keywords:
            guards = {"expected_entry_id": entry_id.strip()}
            buy_time = expected_row.get("buy_time")
            if (self._bot_name in {"CROSS", "FUTURES", "FUTREND"} and isinstance(buy_time, str) and buy_time
                    and ("expected_buy_time" in params or supports_keywords)):
                guards["expected_buy_time"] = buy_time
                if "expected_position_type" in params or supports_keywords:
                    from bot_utils.shutdown_control import close_position_direction_guard
                    guards.update(close_position_direction_guard(expected_row))
            return bool(remove(sym, **guards))
        return bool(remove(sym))

    def _log_registry_warning(self, msg: str) -> None:
        try:
            from core.logger import log_event
            log_event(f"[TradeState] registry mirror warning: {msg}", "WARN")
        except Exception:
            try:
                from bot_utils.silent_log import silent_log
                silent_log("TradeState registry mirror", RuntimeError(msg))
            except Exception:
                pass

    def _mark_registry_pending(
        self,
        sym: str,
        reason: str,
        *,
        expected_row: Optional[dict] = None,
    ) -> bool:
        if not self._bot_name:
            return True
        with self._allocation_barrier_condition:
            # A delayed mirror failure must never drop pending evidence.  The
            # reservation holds no registry or State lock while SQL is active.
            while sym in self._allocation_write_inflight:
                self._allocation_barrier_condition.wait()
            current = self._trades.get(sym)
            if current is None or (
                expected_row is not None and current is not expected_row
            ):
                return False
            current["claim_registry_pending"] = True
            current["claim_registry_pending_reason"] = reason
            self._registry_retry_pending[sym] = copy.deepcopy(current)
            self._registry_retry_generation[sym] = (
                self._registry_retry_generation.get(sym, 0) + 1
            )
            self._registry_retry_next_at = max(
                self._registry_retry_next_at,
                time.monotonic() + self._registry_retry_interval_sec,
            )
            rev, snapshot = self._snapshot_locked()
        return self._persist_snapshot(rev, snapshot) in ("persisted", "stale")

    def _clear_registry_retry_if_absent(self, sym: str) -> None:
        """Drop retry metadata only after the position is still absent."""
        with self._lock:
            if sym in self._trades:
                return
            self._registry_retry_pending.pop(sym, None)
            self._registry_retry_generation.pop(sym, None)
            self._registry_conflict_deferred.discard(sym)
            if not self._registry_retry_pending:
                self._registry_retry_next_at = 0.0

    def _clear_registry_conflict_locked(self, sym: str) -> bool:
        current = self._trades.get(sym)
        if not current or current.get("claim_conflict_reason") not in {
            "registry_owner_conflict_on_startup",
            "registry_owner_conflict_after_retry",
            "registry_generation_conflict_on_startup",
            "registry_generation_conflict_after_retry",
        }:
            return False
        current.pop("claim_conflict", None)
        current.pop("claim_conflict_reason", None)
        return True

    def _clear_registry_success_locked(
        self,
        sym: str,
        expected_row: dict,
        pending_generation_at_mutation: int,
    ) -> Optional[tuple[int, dict]]:
        """Clear only retry state older than one successful mirror write."""
        if sym in self._allocation_write_inflight:
            self._allocation_invalidations.add(sym)
            return None
        if self._trades.get(sym) is not expected_row:
            return None
        newer_pending = (
            sym in self._registry_retry_pending
            and self._registry_retry_generation.get(sym, 0)
            != pending_generation_at_mutation
        )
        if newer_pending:
            return None
        self._registry_retry_pending.pop(sym, None)
        self._registry_retry_generation.pop(sym, None)
        self._registry_conflict_deferred.discard(sym)
        markers_cleared = self._clear_registry_conflict_locked(sym)
        for marker in (
            "claim_registry_pending",
            "claim_registry_pending_reason",
        ):
            if marker in expected_row:
                expected_row.pop(marker, None)
                markers_cleared = True
        if not self._registry_retry_pending:
            self._registry_retry_next_at = 0.0
        return self._snapshot_locked() if markers_cleared else None

    def _resync_registry(self, clean: Dict[str, Dict[str, Any]]) -> None:
        """Re-claim locally loaded positions at startup.

        This intentionally does not remove registry rows absent from `clean`.
        Only exchange-aware lifecycle paths can safely decide that a claim is
        stale; deleting here can free a still-live position after a bad JSON
        load and let another bot open/adopt the same symbol.
        """
        with self._allocation_io_scope(None) as admitted:
            if not admitted:return None
            if not self._bot_name:
                return
            conflicted = {}
            pending = []
            pending_reasons = {}
            healed = []
            for sym, data in clean.items():
                if sym in self._anchor_cleanup_pending:
                    continue
                if self._registry_upsert_current(sym):
                    with self._lock:
                        current = self._trades.get(sym)
                        markers_cleared = self._clear_registry_conflict_locked(sym)
                        if isinstance(current, dict):
                            if "claim_registry_pending" in current:
                                current.pop("claim_registry_pending", None)
                                markers_cleared = True
                            if "claim_registry_pending_reason" in current:
                                current.pop("claim_registry_pending_reason", None)
                                markers_cleared = True
                        self._registry_retry_pending.pop(sym, None)
                        self._registry_retry_generation.pop(sym, None)
                        self._registry_conflict_deferred.discard(sym)
                        if markers_cleared:
                            healed.append(sym)
                    continue
                if self._registry_generation_conflict(sym, data) is True:
                    conflicted[sym] = "registry_generation_conflict_on_startup"
                    self._log_registry_warning(
                        f"startup resync kept {self._bot_name}:{sym} fail-closed; "
                        "registry contains another position generation"
                    )
                    continue
                try:
                    from core.database import get_all_claimed_bases, _base_symbol
                    claimed = get_all_claimed_bases(
                        exclude_bot=self._bot_name,
                        is_futures=self._is_futures,
                        fail_closed=True,
                    )
                    claimed_elsewhere = (
                        _base_symbol(sym) in claimed
                        if claimed is not None
                        else False
                    )
                except Exception:
                    claimed = None
                    claimed_elsewhere = False
                if claimed is None:
                    self._log_registry_warning(
                        f"startup resync kept {self._bot_name}:{sym}; "
                        f"registry unavailable; retry pending"
                    )
                    pending.append(sym)
                    pending_reasons[sym] = "registry_unavailable_on_startup"
                    self._registry_retry_pending[sym] = copy.deepcopy(data)
                    self._registry_retry_next_at = max(
                        self._registry_retry_next_at,
                        time.monotonic() + self._registry_retry_interval_sec,
                    )
                    continue
                if not claimed_elsewhere:
                    self._log_registry_warning(
                        f"startup resync kept {self._bot_name}:{sym}; "
                        f"claim write failed and no owner was found; retry pending"
                    )
                    pending.append(sym)
                    pending_reasons[sym] = "registry_unclaimed_on_startup"
                    self._registry_retry_pending[sym] = copy.deepcopy(data)
                    self._registry_retry_next_at = max(
                        self._registry_retry_next_at,
                        time.monotonic() + self._registry_retry_interval_sec,
                    )
                    continue
                conflicted[sym] = "registry_owner_conflict_on_startup"
                self._log_registry_warning(
                    f"startup resync kept {self._bot_name}:{sym} fail-closed; "
                    f"registry says another bot owns it"
                )
            if conflicted or pending or healed:
                with self._lock:
                    for sym, reason in conflicted.items():
                        if sym in self._trades:
                            self._trades[sym]["claim_conflict"] = True
                            self._trades[sym]["claim_conflict_reason"] = reason
                    for sym in pending:
                        if sym in self._trades:
                            self._trades[sym]["claim_registry_pending"] = True
                            self._trades[sym]["claim_registry_pending_reason"] = (
                                pending_reasons[sym]
                            )
                            self._registry_retry_pending[sym] = copy.deepcopy(
                                self._trades[sym])
                            self._registry_retry_generation[sym] = (
                                self._registry_retry_generation.get(sym, 0) + 1
                            )
                    snapshot = copy.deepcopy(self._trades)
                    self._rev += 1
                    rev = self._rev
                self._persist_snapshot(rev, snapshot)

    def _cleanup_orphaned_claim_release_markers(
        self,
        clean: Dict[str, Dict[str, Any]],
    ) -> None:
        """Finish only explicitly staged claim releases after a JSON loss.

        An ordinary claim without local JSON may still represent a live
        exchange position and must remain for exchange-aware reconciliation.
        ``claim_release_pending`` is written to the claim before the local row
        can be deleted, so an absent local row plus this exact marker is the
        narrow durable proof that claim removal was already authorized.
        """
        if not self._bot_name:
            return
        try:
            from core.database import (
                _base_symbol,
                _strict_claim_extra_object,
                get_open_positions_db,
                remove_pending_open_position_claim,
            )

            local_bases = {
                _base_symbol(symbol) for symbol in clean if _base_symbol(symbol)
            } | {_base_symbol(symbol) for symbol in self._anchor_closed_bases if _base_symbol(symbol)}
            rows = get_open_positions_db(self._bot_name)
        except Exception:
            self._log_registry_warning(
                f"startup pending-release scan failed for {self._bot_name}"
            )
            return
        for row in rows:
            try:
                symbol = row.get("symbol", "")
                base = _base_symbol(symbol)
                extra = _strict_claim_extra_object(row.get("extra_json"))
            except (AttributeError, TypeError, ValueError):
                continue
            if (
                not base
                or base in local_bases
                or extra is None
                or extra.get("claim_release_pending") is not True
                or "futures_pre_submit_release_v1" in extra
            ):
                continue
            with self._registry_lock:
                with self._lock:
                    current_bases = {
                        _base_symbol(current)
                        for current in self._trades
                        if _base_symbol(current)
                    }
                if base in current_bases:
                    continue
                if remove_pending_open_position_claim(
                    self._bot_name,
                    symbol,
                ) is True:
                    self._clear_registry_retry_if_absent(base)
                else:
                    self._log_registry_warning(
                        f"startup pending release kept for "
                        f"{self._bot_name}:{symbol}"
                    )

    def retry_registry_pending(self, *, force: bool = True) -> int:
        """Best-effort repair for claim rows that failed during startup."""
        if not self._bot_name:
            return 0
        with self._registry_lock:
            return self._retry_registry_pending_serialized(force=force)

    @contextmanager
    def _allocation_io_scope(self, sym):
        """Drain already-started FUTREND LIVE mutation/JSON/registry paths."""
        if (self._is_futures is not True or self._bot_name != 'FUTREND'
                or self._carrier_context_bot_name != 'FUTREND'
                or self._carrier_context_mode_is_sim is not False):
            yield True
            return
        admitted = False
        registered = False
        prior = 0
        try:
            with self._lock:
                blocked = bool(self._allocation_write_inflight) if sym is None else sym in self._allocation_write_inflight
                if not blocked:
                    prior = self._allocation_io_inflight.get(sym, 0)
                    had_generation = sym in self._allocation_io_generation
                    prior_generation = self._allocation_io_generation.get(sym, 0)
                    try:
                        self._allocation_io_inflight[sym] = prior + 1
                        if sym is not None:
                            self._allocation_io_generation[sym] = prior_generation + 1
                        registered = True
                        admitted = True
                    except BaseException:
                        registered = False
                        if prior:
                            self._allocation_io_inflight[sym] = prior
                        else:
                            self._allocation_io_inflight.pop(sym, None)
                        if sym is not None:
                            if had_generation:
                                self._allocation_io_generation[sym] = prior_generation
                            else:
                                self._allocation_io_generation.pop(sym, None)
                        raise
            yield admitted
        finally:
            if registered:
                with self._lock:
                    count = self._allocation_io_inflight.get(sym, 0)
                    if count <= 1:
                        self._allocation_io_inflight.pop(sym, None)
                    else:
                        self._allocation_io_inflight[sym] = count - 1

    @contextmanager
    def futrend_allocation_write_guard(self, sym: str, *, expected_row: dict):
        """Brief real State reservation; never hold either State lock across SQL."""
        from trading.futrend_cash_batch_plan import canonical
        if (self._is_futures is not True or self._bot_name != 'FUTREND'
                or self._carrier_context_bot_name != 'FUTREND'
                or self._carrier_context_mode_is_sim is not False or type(expected_row) is not dict):
            raise ValueError('actual FUTREND LIVE allocation state required')
        if any(type(key) is not str for key in expected_row):
            raise ValueError('actual allocation State keys must be plain strings')
        canonical(expected_row, 128 * 1024)  # Preserve full original type/size admissibility.
        expected = canonical({key:value for key,value in expected_row.items()
            if key not in ('highest','last_price')}, 128 * 1024)
        reserved = False
        owner = object()
        try:
            # Finish any older serialized registry retry before reserving the row.
            with self._registry_lock:
                with self._lock:
                    current = self._trades.get(sym)
                    if type(current) is dict:
                        canonical(current, 128 * 1024)  # Validate current quote values and full size too.
                    if (type(current) is not dict or any(type(key) is not str for key in current)
                            or canonical({key:value for key,value in current.items()
                            if key not in ('highest','last_price')}, 128 * 1024) != expected
                            or type(current.get('futures_physical_close_pending_v1')) is not dict
                            or self._persisted_rev < self._rev
                            or sym in self._registry_retry_pending or sym in self._registry_conflict_deferred
                            or sym in self._anchor_cleanup_pending or sym in self._fenced_cash_reset_inflight
                            or sym in self._allocation_write_inflight or self._registry_order_inflight.get(sym, 0)
                            or self._allocation_io_inflight.get(sym, 0) or self._allocation_io_inflight.get(None, 0)
                            or any(current.get(k) is not None and current.get(k) is not False for k in
                                ('claim_registry_pending','claim_conflict','claim_release_pending'))):
                        raise ValueError('actual allocation State preimage or reservation changed; retry')
                    # Roll back partial setup while still holding the same lock;
                    # no other owner can publish a fence between add and rollback.
                    try:
                        self._allocation_write_inflight.add(sym)
                        self._fenced_cash_reset_inflight.add(sym)
                        self._allocation_write_owners[sym] = owner
                        self._allocation_invalidations.discard(sym)
                        reserved = True
                    except BaseException:
                        reserved = False
                        self._allocation_write_owners.pop(sym, None)
                        self._allocation_invalidations.discard(sym)
                        self._allocation_write_inflight.discard(sym)
                        self._fenced_cash_reset_inflight.discard(sym)
                        raise
            yield owner, current, self._allocation_io_generation.get(sym, 0)
        finally:
            if reserved:
                with self._lock:
                    if self._allocation_write_owners.get(sym) is owner:
                        self._allocation_write_owners.pop(sym, None)
                        self._allocation_invalidations.discard(sym)
                        self._allocation_write_inflight.discard(sym)
                        self._fenced_cash_reset_inflight.discard(sym)
                        self._allocation_barrier_condition.notify_all()

    @contextmanager
    def registry_order_guard(self, sym: str):
        """Linearize a managed physical order with registry-conflict writes.

        Callers must acquire the per-symbol ``close_lock`` first and keep this
        guard only through the bounded exchange submit/recovery operation.
        Registry retries defer a conflict commit for this symbol while the
        reservation is live; unrelated symbols and state readers stay free.
        """
        # A physical exit is rare and ownership-sensitive: bypass the normal
        # read backoff so a recovered registry can publish a newly confirmed
        # foreign owner before the order linearization point.
        self.retry_registry_pending(force=True)
        with self._lock:
            current = self._trades.get(sym)
            row = copy.deepcopy(current) if current is not None else None
            conflict_deferred = (sym in self._registry_conflict_deferred
                or sym in self._fenced_cash_reset_inflight
                or sym in getattr(self, '_anchor_cleanup_pending', set())
                or isinstance(current, dict) and 'futrend_open_funding_checkpoint_v1' in current)
            if conflict_deferred:
                if row is not None:
                    row["claim_conflict"] = True
                    row["claim_conflict_reason"] = (
                        "registry_owner_conflict_after_retry"
                    )
            else:
                self._registry_order_inflight[sym] = (
                    self._registry_order_inflight.get(sym, 0) + 1
                )
        try:
            yield row
        finally:
            if not conflict_deferred:
                with self._lock:
                    inflight = self._registry_order_inflight.get(sym, 0)
                    if inflight <= 1:
                        self._registry_order_inflight.pop(sym, None)
                        if sym in self._registry_retry_pending:
                            self._registry_retry_next_at = 0.0
                    else:
                        self._registry_order_inflight[sym] = inflight - 1

    def _retry_registry_pending_serialized(self, *, force: bool) -> int:
        """Evaluate and commit one retry generation as an atomic cycle."""
        with self._allocation_io_scope(None) as admitted:
            if not admitted:return 0
            with self._lock:
                if (
                    not force
                    and self._registry_retry_pending
                    and time.monotonic() < self._registry_retry_next_at
                ):
                    return 0
                pending = {
                    sym: copy.deepcopy(self._trades.get(sym, data))
                    for sym, data in self._registry_retry_pending.items()
                    if sym in self._trades
                }
                pending_generation = {
                    sym: self._registry_retry_generation.get(sym, 0)
                    for sym in pending
                }
            if not pending:
                return 0
            next_retry_at = time.monotonic() + self._registry_retry_interval_sec
            repaired = []
            conflicted = {}
            recovered = 0
            for sym, row in pending.items():
                if self._cleanup_committed_zero_fill(sym, row):
                    recovered += 1
                    continue
                if self._registry_upsert_current(sym):
                    repaired.append(sym)
                    continue
                if self._registry_generation_conflict(sym, pending[sym]) is True:
                    conflicted[sym] = "registry_generation_conflict_after_retry"
                    continue
                try:
                    from core.database import get_all_claimed_bases, _base_symbol
                    claimed = get_all_claimed_bases(
                        exclude_bot=self._bot_name,
                        is_futures=self._is_futures,
                        fail_closed=True,
                    )
                    if claimed is not None and _base_symbol(sym) in claimed:
                        conflicted[sym] = "registry_owner_conflict_after_retry"
                except Exception:
                    pass
            if not repaired and not conflicted:
                with self._lock:
                    if self._registry_retry_pending:
                        self._registry_retry_next_at = max(
                            self._registry_retry_next_at, next_retry_at)
                return recovered
            with self._lock:
                cleared_repaired = []
                for sym in repaired:
                    if (
                        self._registry_retry_generation.get(sym, 0)
                        != pending_generation.get(sym, 0)
                    ):
                        continue
                    self._registry_retry_pending.pop(sym, None)
                    self._registry_retry_generation.pop(sym, None)
                    self._registry_conflict_deferred.discard(sym)
                    if sym in self._trades:
                        self._trades[sym].pop("claim_registry_pending", None)
                        self._trades[sym].pop("claim_registry_pending_reason", None)
                        self._clear_registry_conflict_locked(sym)
                    cleared_repaired.append(sym)
                for sym, conflict_reason in conflicted.items():
                    # Foreign ownership or a mismatched self-generation is durable
                    # conflict evidence.  If a newer failed mirror write advanced
                    # the retry generation after the DB query, the evidence still
                    # applies. Only a proven repair or row removal may clear it.
                    if (
                        sym not in self._trades
                        or sym not in self._registry_retry_pending
                    ):
                        self._registry_conflict_deferred.discard(sym)
                        continue
                    # The order reservation and this commit both linearize under
                    # _lock.  If submit won the race, retain the pending generation
                    # and publish the confirmed conflict immediately after submit.
                    if self._registry_order_inflight.get(sym, 0) > 0:
                        self._registry_conflict_deferred.add(sym)
                        continue
                    self._registry_retry_pending.pop(sym, None)
                    self._registry_retry_generation.pop(sym, None)
                    self._registry_conflict_deferred.discard(sym)
                    if sym in self._trades:
                        self._trades[sym]["claim_conflict"] = True
                        self._trades[sym]["claim_conflict_reason"] = conflict_reason
                        self._trades[sym].pop("claim_registry_pending", None)
                        self._trades[sym].pop("claim_registry_pending_reason", None)
                self._registry_retry_next_at = (
                    0.0 if not self._registry_retry_pending else next_retry_at
                )
                rev, snapshot = self._snapshot_locked()
            self._persist_snapshot(rev, snapshot)
            return recovered + len(cleared_repaired)

    #  Reads (always return deep copies) 

    def _snapshot_locked(self) -> tuple[int, dict]:
        self._rev += 1
        return self._rev, copy.deepcopy(self._trades)

    def _persist_snapshot(self, rev: int, snapshot: dict) -> str:
        with self._persist_lock:
            if rev < self._persisted_rev:
                return "stale"
            prepared = None
            acknowledge = None
            try:
                from trading.original_persistence_receipts import (
                    acknowledge_state_write, prepare_state_write,
                )
                acknowledge = acknowledge_state_write
                prepared = prepare_state_write(self, rev, snapshot)
            except Exception:
                # Optional capture must not alter the original write contract.
                pass
            if atomic_save_json(self._db_file, snapshot) is True:
                self._persisted_rev = rev
                if prepared is not None and acknowledge is not None:
                    try:
                        acknowledge(prepared)
                    except Exception:
                        # The original snapshot is already durable. A missing
                        # receipt remains unknown rather than failing trading.
                        pass
                return "persisted"
            return "failed"

    def flush_pending(self) -> bool:
        """Retry the latest full restart snapshot when a prior write failed."""
        with self._lock:
            rev = self._rev
            if rev <= self._persisted_rev:
                return True
            snapshot = copy.deepcopy(self._trades)
        return self._persist_snapshot(rev, snapshot) in ("persisted", "stale")

    def finalize_pending(self) -> bool:
        """Finalize durable JSON plus any unresolved shared claim generation."""
        registry_ok = True
        if self._bot_name:
            try:
                self.retry_registry_pending(force=True)
            except Exception as exc:
                self._log_registry_warning(
                    f"final registry retry raised for {self._bot_name}: "
                    f"{type(exc).__name__}"
                )
                registry_ok = False
            with self._lock:
                registry_ok = registry_ok and not bool(
                    self._registry_retry_pending
                    or self._registry_conflict_deferred
                    or self._registry_order_inflight
                )
        state_ok = self.flush_pending()
        return registry_ok and state_ok

    def get_all(self) -> dict:
        """Deep-copy snapshot of all trades  safe to iterate without lock."""
        self.retry_registry_pending(force=False)
        with self._lock:
            return copy.deepcopy(self._trades)

    def get(self, sym: str) -> Optional[dict]:
        """Deep-copy of one trade, or None."""
        self.retry_registry_pending(force=False)
        with self._lock:
            if sym not in self._trades:
                return None
            return copy.deepcopy(self._trades[sym])

    def count(self) -> int:
        self.retry_registry_pending(force=False)
        with self._lock:
            return len(self._trades)

    def exposure_count(self) -> int:
        """Count positions that can still represent exchange exposure.

        A full-close accounting WAL remains in ``trades.json`` until its DB
        row is durable, but ``accounting_pending=True`` is written only after
        the exchange close was verified flat. Keeping that recovery evidence
        must not consume a live strategy slot.
        """
        self.retry_registry_pending(force=False)
        with self._lock:
            return _rows_exposure_count(self._trades)

    def has(self, sym: str) -> bool:
        self.retry_registry_pending(force=False)
        with self._lock:
            return sym in self._trades

    def keys(self) -> List[str]:
        self.retry_registry_pending(force=False)
        with self._lock:
            return list(self._trades.keys())

    def arm_cross_sim_margin_stop(self, observed: dict) -> bool:
        """Persist the entire observed paper basket before initiating any close."""
        if not self._is_futures or self._bot_name is not None or not observed:
            return False
        subjects = {base: _cross_sim_margin_stop_subject(row) for base, row in observed.items()}
        if any(subject is None for subject in subjects.values()):
            return False
        with self._lock:
            if self._trades != observed:
                return False
            for base, subject in subjects.items():
                self._trades[base][_CROSS_SIM_MARGIN_STOP] = subject
            rev, snapshot = self._snapshot_locked()
        return self._persist_snapshot(rev, snapshot) in ("persisted", "stale")

    #  Writes (snapshot under lock, save outside) 

    def add(
        self,
        sym: str,
        data: dict,
        *,
        if_absent: bool = False,
    ) -> Optional[bool]:
        """Insert a new trade (or overwrite existing).

        With ``if_absent=True``, an already occupied symbol returns ``None``
        without mutation. Normal validation or durability failures return
        ``False``; callers can therefore distinguish contention from failure.

        DEFENSIVE: rejects entries with invalid buy/amount. If a bot's screener
        returned price=0 for some illiquid coin, the trade would otherwise be
        persisted with buy=0  launcher renders zeros forever.

        Silent rejects are also emitted on the event bus (TRADE_REJECTED) so a
        buggy screener producing amount=0 consistently is visible to the
        dashboard / Telegram instead of just silently yielding no trades.
        """
        with self._allocation_io_scope(sym) as admitted:
            if not admitted:return False
            if is_canonical_position_symbol(sym):
                normalized, rejection_reason = _normalize_position_row(
                    data,
                    is_futures=self._is_futures,
                    carrier_context_bot_name=self._carrier_context_bot_name,
                    carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,
                    carrier_runtime_scope=self._carrier_runtime_scope,
                    symbol=sym,
                )
            else:
                normalized, rejection_reason = None, "symbol"
            if normalized is not None:
                data = normalized
                rejection_reason = None
            source = data if isinstance(data, dict) else {}
            buy_val = _finite_float(
                source.get("buy_price")
                if source.get("buy_price") is not None
                else source.get("buy")
            )
            amt_val = _finite_float(source.get("amount"))

            if rejection_reason is not None:
                import sys as _sys
                try:
                    stderr = _sys.stderr
                    if stderr is not None:
                        stderr.write(
                            f"[TradeState] REJECT add({sym}): {rejection_reason}\n"
                        )
                except Exception:
                    # The launcher owns the bot's stderr pipe. Losing that UI
                    # consumer must never turn a state rejection into a worker
                    # exception or change the fail-closed return value below.
                    pass
                # surface the reject on the event bus so the dashboard /
                # logger / Telegram-alert can react. Wrapped in try/except so
                # the rejection still happens even if the event bus is down.
                try:
                    from core.event_bus import get_bus
                    get_bus().emit("TRADE_REJECTED", {
                        "symbol": sym,
                        "reason": rejection_reason,
                        "buy":    buy_val,
                        "amount": amt_val,
                        "source": "TradeState.add",
                    })
                except Exception:
                    pass
                return False

            if if_absent:
                with self._lock:
                    if sym in self._trades:
                        return None
            if 'futrend_cash_claim_restore_v1' in data:
                return False
            cash_carrier = data.get('futures_physical_close_pending_v1')
            cash_batch = cash_carrier.get('batch') if type(cash_carrier) is dict else None
            if type(cash_batch) is dict and cash_batch.get('commit_ready') is not None:
                from trading.futrend_cash_state_lifecycle import restore as _restore_cash_wal
                return _restore_cash_wal(self, sym, data, if_absent=if_absent)
            with self._lock:
                current = self._trades.get(sym)
                if ('futrend_open_funding_checkpoint_v1' in data
                        or isinstance(current, dict) and 'futrend_open_funding_checkpoint_v1' in current):
                    return False
                observation_key = 'futrend_open_funding_observation_v1'
                if (observation_key in data or isinstance(current, dict) and observation_key in current):
                    from trading.futrend_cash_batch_plan import canonical
                    old_observation = {observation_key: current[observation_key]} if isinstance(current, dict) and observation_key in current else {}
                    new_observation = {observation_key: data[observation_key]} if observation_key in data else {}
                    if canonical(old_observation) != canonical(new_observation):
                        return False
                source_key = 'futrend_open_source_body_ref_v1'
                if (source_key in data or isinstance(current, dict) and source_key in current):
                    from trading.futrend_cash_batch_plan import canonical
                    old_source = {source_key: current[source_key]} if isinstance(current, dict) and source_key in current else {}
                    new_source = {source_key: data[source_key]} if source_key in data else {}
                    if canonical(old_source) != canonical(new_source):
                        return False
                if (sym in self._fenced_cash_reset_inflight or
                        isinstance(current,dict) and (current.get('futrend_cash_abort_fence_v1') is not None or current.get('futrend_zero_terminal_checkpoint_v1') is not None or current.get('futrend_cash_retired_batch_v1') is not None
                            or current.get('futrend_locally_unsent_full_checkpoint_v1') is not None)
                        and current.get('claim_registry_pending')):
                    return False
                if if_absent and sym in self._trades:
                    return None
                if isinstance(current, dict) and not _generic_cash_update_allowed(current, data):
                    return False
                if ('futrend_cash_abort_fence_v1' in data
                        and (not isinstance(current, dict) or current.get('futrend_cash_abort_fence_v1') != data['futrend_cash_abort_fence_v1'])):
                    return False
                if (isinstance(current, dict) and 'futrend_cash_abort_fence_v1' in current
                        and data.get('futrend_cash_abort_fence_v1') != current['futrend_cash_abort_fence_v1']):
                    return False
                # add() has no revision predicate; it cannot create or advance a carrier.
                if 'futures_physical_close_pending_v1' in data and (
                    not isinstance(current, dict)
                    or current.get('futures_physical_close_pending_v1') != data['futures_physical_close_pending_v1']
                ):
                    return False
                if isinstance(current, dict) and 'futrend_original_order_coverage_v1' in current:
                    try:
                        if not self._is_futures:
                            return False
                        from trading.futrend_original_order_coverage import assert_order_coverage_transition
                        assert_order_coverage_transition(current, data)
                    except (TypeError, ValueError, OverflowError):
                        return False
                if isinstance(current, dict) and 'futures_reduce_fill_ledger_v1' in current:
                    try:
                        if not self._is_futures:
                            return False
                        from trading.futures_reduce_fill_ledger import assert_ledger_transition
                        assert_ledger_transition(current, data)
                    except (TypeError, ValueError, OverflowError):
                        return False
                if isinstance(current, dict) and 'futures_physical_close_pending_v1' in current:
                    try:
                        from trading.futures_physical_close_pending import assert_carrier_transition
                        assert_carrier_transition(current, data)
                    except (TypeError, ValueError, OverflowError, KeyError):
                        return False
                self._trades[sym] = data
                inserted_row = self._trades[sym]
                pending_generation_at_insert = self._registry_retry_generation.get(
                    sym, 0
                )
                rev, snapshot = self._snapshot_locked()
            status = self._persist_snapshot(rev, snapshot)
            state_ok = status in ("persisted", "stale")
            if not state_ok:
                # Never publish a claim generation that the restart truth does not
                # contain. The caller can clean up the in-memory candidate after
                # the failed add, while the durable registry remains unchanged.
                return False
            # Publish only a generation that still exists after the durable JSON
            # write. A concurrent remove can win while persistence is in flight;
            # returning True for that now-absent row would let pre-order callers
            # open a position without either local state or a registry claim.
            # Keep the registry lock through the presence check and mirror write so
            # remove() cannot cross that publication boundary.
            with self._registry_lock:
                with self._lock:
                    current = self._trades.get(sym)
                    if current is not inserted_row:
                        return False
                    expected_row = inserted_row
                    claim_data = (
                        copy.deepcopy(current) if current is not None else None
                    )
                if claim_data is None:
                    return False
                registry_mirrored = self._registry_upsert(sym, claim_data)
                registry_ok = registry_mirrored
                if not registry_mirrored:
                    registry_ok = self._mark_registry_pending(
                        sym,
                        "registry_add_failed",
                        expected_row=expected_row,
                    )
                clear_snapshot = None
                with self._lock:
                    if self._trades.get(sym) is not expected_row:
                        return False
                    if registry_mirrored:
                        cleared = self._clear_registry_success_locked(
                            sym,
                            expected_row,
                            pending_generation_at_insert,
                        )
                        if cleared is not None:
                            clear_rev, clear_snapshot = cleared
                if clear_snapshot is not None:
                    if self._persist_snapshot(
                        clear_rev, clear_snapshot
                    ) == "failed":
                        self._log_registry_warning(
                            f"add could not persist cleared registry markers for "
                            f"{self._bot_name}:{sym}"
                        )
            return state_ok and registry_ok

    def update(self, sym: str, key: str, value) -> bool:
        """Set one field on an existing trade. Returns False if not durable."""
        with self._allocation_io_scope(sym) as admitted:
            if not admitted:return False
            if key in ('futures_physical_close_pending_v1','futrend_cash_abort_fence_v1','futrend_exit_reporting_v1','futrend_zero_terminal_checkpoint_v1','futrend_cash_retired_batch_v1','futrend_locally_unsent_full_checkpoint_v1','futrend_open_funding_checkpoint_v1','futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1', 'futrend_open_source_recovery_unverified_v1','futrend_cash_claim_restore_v1'):
                return False  # Carrier updates require the opt-in atomic CAS path.
            snapshot = None
            claim_row = None
            expected_row = None
            expected_fields = {}
            pending_generation_at_mutation = 0
            locked_reject_reason = None
            try:
                safe_value = copy.deepcopy(value)
            except Exception:
                self._log_registry_warning(
                    f"update rejected uncopyable value for "
                    f"{self._bot_name or '-'}:{sym}:{key}"
                )
                return False
            if not self._is_futures and key in ('futures_reduce_fill_ledger_v1','futrend_original_order_coverage_v1'):
                return False
            reject_reason = _reject_update_reason({key: safe_value})
            if reject_reason is not None:
                self._log_registry_warning(
                    f"update rejected invalid numeric field for "
                    f"{self._bot_name or '-'}:{sym}: {reject_reason}"
                )
                return False
            with self._lock:
                current_guard=self._trades.get(sym)
                if sym in self._allocation_write_inflight:
                    return False
                if (isinstance(current_guard, dict) and 'futrend_open_funding_checkpoint_v1' in current_guard
                        and key not in ('highest', 'last_price')):
                    return False
                reset_blocked=(sym in self._fenced_cash_reset_inflight or
                    isinstance(current_guard,dict) and (current_guard.get('futrend_cash_abort_fence_v1') is not None or current_guard.get('futrend_zero_terminal_checkpoint_v1') is not None or current_guard.get('futrend_cash_retired_batch_v1') is not None
                            or current_guard.get('futrend_locally_unsent_full_checkpoint_v1') is not None)
                    and current_guard.get('claim_registry_pending'))
                if reset_blocked and key not in ('highest','last_price'):
                    return False
                if sym in self._trades:
                    if key in _CLAIM_UPDATE_FIELDS:
                        candidate = copy.deepcopy(self._trades[sym])
                        candidate[key] = safe_value
                        normalized, reason = _normalize_position_row(
                            candidate,
                            is_futures=self._is_futures,
                            carrier_context_bot_name=self._carrier_context_bot_name,
                            carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,
                    carrier_runtime_scope=self._carrier_runtime_scope,
                            symbol=sym,
                            previous=self._trades[sym],
                        )
                        if normalized is None:
                            locked_reject_reason = reason
                        else:
                            self._trades[sym] = normalized
                            claim_row = copy.deepcopy(normalized)
                            expected_row = self._trades[sym]
                            pending_generation_at_mutation = (
                                self._registry_retry_generation.get(sym, 0)
                            )
                            expected_fields = {key: copy.deepcopy(normalized[key])}
                            rev, snapshot = self._snapshot_locked()
                    else:
                        self._trades[sym][key] = safe_value
                        expected_row = self._trades[sym]
                        expected_fields = {
                            key: copy.deepcopy(self._trades[sym][key])
                        }
                        rev, snapshot = self._snapshot_locked()
            if locked_reject_reason is not None:
                self._log_registry_warning(
                    f"update rejected invalid state for "
                    f"{self._bot_name or '-'}:{sym}: {locked_reject_reason}"
                )
                return False
            if snapshot is not None:
                status = self._persist_snapshot(rev, snapshot)
                state_ok = status in ("persisted", "stale")
                if not state_ok:
                    return False
                # Keep the shared claim row in sync when a claim-relevant field
                # changed (e.g. amount/invested after a partial sell). Skipping the
                # frequent last_price/highest updates avoids hammering the DB.
                registry_ok = True
                if claim_row is not None:
                    with self._registry_lock:
                        with self._lock:
                            current = self._trades.get(sym)
                            if not _update_still_current(
                                current, expected_row, expected_fields
                            ):
                                return False
                            claim_data = copy.deepcopy(current)
                        registry_mirrored = self._registry_upsert(sym, claim_data)
                        registry_ok = registry_mirrored
                        if not registry_mirrored:
                            registry_ok = self._mark_registry_pending(
                                sym,
                                "registry_update_failed",
                                expected_row=expected_row,
                            )
                        clear_snapshot = None
                        with self._lock:
                            if not _update_still_current(
                                self._trades.get(sym),
                                expected_row,
                                expected_fields,
                            ):
                                return False
                            if registry_mirrored:
                                cleared = self._clear_registry_success_locked(
                                    sym,
                                    expected_row,
                                    pending_generation_at_mutation,
                                )
                                if cleared is not None:
                                    clear_rev, clear_snapshot = cleared
                        if clear_snapshot is not None:
                            if self._persist_snapshot(
                                clear_rev, clear_snapshot
                            ) == "failed":
                                self._log_registry_warning(
                                    f"update could not persist cleared registry "
                                    f"markers for {self._bot_name}:{sym}"
                                )
                else:
                    with self._lock:
                        if not _update_still_current(
                            self._trades.get(sym), expected_row, expected_fields
                        ):
                            return False
                return registry_ok
            return False

    def restore_futrend_owned_claim(self, sym: str, *, expected_claim: dict,
            runtime_scope: dict, if_absent: bool = True):
        """Restore actual owned SQL DATA through the single existing actor."""
        from trading.futrend_cash_state_lifecycle import restore
        return restore(self, sym, expected_claim=expected_claim,
            runtime_scope=runtime_scope, if_absent=if_absent)

    def prepare_futrend_cash_commit(self, sym: str, *, expected_row: dict,
            expected_carrier_revision: int, batch_descriptor: dict, commit_ready: dict,
            runtime_scope: dict) -> bool:
        """New intent through actual plan2 admission before original JSON/claim writes."""
        from trading.futrend_cash_state_lifecycle import prepare
        return prepare(self, sym, expected_row=expected_row,
            expected_carrier_revision=expected_carrier_revision,
            batch_descriptor=batch_descriptor, commit_ready=commit_ready, runtime_scope=runtime_scope)

    def supersede_futrend_cash_orphan(self, sym: str, plan: dict, *, old_plan_sha256: str,
            expected_row: dict, runtime_scope: dict, expected_claim_sha256: str,
            expected_carrier_sha256: str, expected_bookings_sha256: str, expected_events_sha256: str):
        """Serialize exactly one supported unadopted V1->V2 selection CAS."""
        from trading.futrend_cash_state_lifecycle import supersede
        return supersede(self, sym, plan, old_plan_sha256=old_plan_sha256,
            expected_row=expected_row, runtime_scope=runtime_scope,
            expected_claim_sha256=expected_claim_sha256, expected_carrier_sha256=expected_carrier_sha256,
            expected_bookings_sha256=expected_bookings_sha256, expected_events_sha256=expected_events_sha256)

    def discard_futrend_cash_commit(self, sym: str, *, expected_row: dict,
            expected_carrier_revision: int, abort_fence_record_key: dict,
            runtime_scope: dict) -> bool:
        """Durable, fence-bound reset; True may include pending claim mirror.

        Caller must hold the original per-symbol close serialization and prove
        the actual runtime scope/source. SQL fence verification is local and
        occurs before any JSON mutation; no funding or other SDK I/O occurs.
        The SQL mirror independently rechecks the same actual immutable fence.
        """
        if (self._is_futures is not True or self._bot_name != 'FUTREND'
                or self._carrier_context_bot_name != 'FUTREND'
                or self._carrier_context_mode_is_sim is not False
                or type(expected_carrier_revision) is not int
                or not 1 <= expected_carrier_revision < 2**63
                or type(expected_row) is not dict or type(runtime_scope) is not dict
                or runtime_scope != self._carrier_runtime_scope):
            return False
        try:
            safe_expected=copy.deepcopy(expected_row)
            safe_fence=copy.deepcopy(abort_fence_record_key)
            safe_scope=copy.deepcopy(runtime_scope)
        except Exception:
            return False
        if _position_generation_key(safe_expected) is None:
            return False
        try:
            from core.database import read_futrend_cash_abort_fence_db
            from trading.futures_physical_close_pending import (
                FIELD, ABORT_FIELD, discard_uncommitted_cash_commit,
            )
        except ImportError:
            return False
        native_carrier=safe_expected.get(FIELD)
        native_batch=native_carrier.get('batch') if type(native_carrier) is dict else None
        if (type(native_batch) is dict and type(native_batch.get('schema')) is int
                and native_batch['schema']==2):
            if (type(safe_fence) is not dict or type(safe_fence.get('schema')) is not int
                    or safe_fence['schema']!=2):
                return False
            with self._registry_lock:
                mutation_row=None
                barrier_set=False
                try:
                    with self._lock:
                        current=self._trades.get(sym)
                        if (type(current) is not dict or current != safe_expected
                                or not _same_position_generation(current,safe_expected)
                                or current.get('claim_registry_pending')
                                or current.get('claim_conflict')
                                or current.get('claim_release_pending')
                                or self._registry_order_inflight.get(sym,0)
                                or sym in self._fenced_cash_reset_inflight
                                or sym in self._registry_conflict_deferred):
                            return False
                        held=current.get(FIELD)
                        if (type(held) is not dict or type(held.get('revision')) is not int
                                or held['revision']!=expected_carrier_revision):
                            return False
                        self._fenced_cash_reset_inflight.add(sym)
                        barrier_set=True
                        native_preimage=current
                        current=copy.deepcopy(current)
                    expected_extra={k:copy.deepcopy(current[k]) for k in _CLAIM_EXTRA_FIELDS if k in current}
                    try:
                        actual=read_futrend_cash_abort_fence_db(safe_fence, runtime_scope=safe_scope,
                            symbol=sym, expected_row=copy.deepcopy(current), expected_claim_extra=expected_extra)
                        if actual != safe_fence:
                            return False
                        patch=discard_uncommitted_cash_commit(current,expected_revision=expected_carrier_revision,
                            abort_fence_record_key=actual,bot_name=self._carrier_context_bot_name,
                            mode_is_sim=self._carrier_context_mode_is_sim,symbol=sym,runtime_scope=safe_scope)
                        if type(patch) is not dict or set(patch)!={FIELD,ABORT_FIELD}:
                            return False
                        candidate=copy.deepcopy(current);candidate.update(patch)
                        # The pure discard constructs the only allowed pre/post pair.
                        # All other state/ledger fields remain byte-for-byte unchanged.
                        normalized,reason=_normalize_position_row(candidate,is_futures=True,symbol=sym,
                            carrier_context_bot_name=self._carrier_context_bot_name,
                            carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,
                            carrier_runtime_scope=safe_scope)
                        if normalized is None or any(normalized.get(k)!=v for k,v in current.items()
                                if k not in (FIELD,ABORT_FIELD)):
                            return False
                    except Exception:
                        return False
                    with self._lock:
                        if (self._trades.get(sym) is not native_preimage
                                or self._trades.get(sym) != safe_expected
                                or not _same_position_generation(self._trades.get(sym),safe_expected)):
                            return False
                        mutation_row=normalized
                        self._trades[sym]=normalized
                        expected_fields={FIELD:copy.deepcopy(normalized[FIELD]),ABORT_FIELD:copy.deepcopy(normalized[ABORT_FIELD])}
                        pending_generation=self._registry_retry_generation.get(sym,0)
                        rev,snapshot=self._snapshot_locked()
                    if self._persist_snapshot(rev,snapshot) not in ('persisted','stale'):
                        # Keep the fenced postimage blocked and retryable. The registry
                        # retry path flushes it before any SQL mirror attempt.
                        self._mark_registry_pending(sym,'fenced_cash_reset_snapshot_failed',
                            expected_row=mutation_row)
                        return False
                    with self._lock:
                        current=self._trades.get(sym)
                        if not _update_still_current(current,mutation_row,expected_fields):
                            return False
                        claim_data=copy.deepcopy(current)
                    mirrored=self._registry_upsert(sym,claim_data)
                    registry_ok=mirrored
                    if not mirrored:
                        registry_ok=self._mark_registry_pending(sym,'fenced_cash_reset_mirror_failed',
                            expected_row=mutation_row)
                    clear_snapshot=None
                    with self._lock:
                        if not _update_still_current(self._trades.get(sym),mutation_row,expected_fields):
                            return False
                        if mirrored:
                            cleared=self._clear_registry_success_locked(sym,mutation_row,pending_generation)
                            if cleared is not None:
                                clear_rev,clear_snapshot=cleared
                    if clear_snapshot is not None and self._persist_snapshot(clear_rev,clear_snapshot)=='failed':
                        return False
                    return registry_ok
                except BaseException as native_lifecycle_error:
                    # Never release a mutated postimage without a retry guard.
                    if barrier_set and mutation_row is not None:
                        try:
                            self._mark_registry_pending(sym,'fenced_cash_reset_interrupted',
                                expected_row=mutation_row)
                        except BaseException as native_marking_error:
                            try:
                                BaseException.add_note(native_lifecycle_error, 'Native lifecycle pending marking also failed: '+type(native_marking_error).__name__)
                            except BaseException:
                                pass
                    raise
                finally:
                    if barrier_set:
                        with self._lock:
                            self._fenced_cash_reset_inflight.discard(sym)
        with self._registry_lock:
            mutation_row=None
            barrier_set=False
            try:
                with self._lock:
                    current=self._trades.get(sym)
                    if (type(current) is not dict or current != safe_expected
                            or not _same_position_generation(current,safe_expected)
                            or current.get('claim_registry_pending')
                            or current.get('claim_conflict')
                            or current.get('claim_release_pending')
                            or self._registry_order_inflight.get(sym,0)
                            or sym in self._fenced_cash_reset_inflight
                            or sym in self._registry_conflict_deferred):
                        return False
                    held=current.get(FIELD)
                    if (type(held) is not dict or type(held.get('revision')) is not int
                            or held['revision']!=expected_carrier_revision):
                        return False
                    expected_extra={k:copy.deepcopy(current[k]) for k in _CLAIM_EXTRA_FIELDS if k in current}
                    try:
                        actual=read_futrend_cash_abort_fence_db(safe_fence, runtime_scope=safe_scope,
                            symbol=sym, expected_row=copy.deepcopy(current), expected_claim_extra=expected_extra)
                        if actual != safe_fence:
                            return False
                        patch=discard_uncommitted_cash_commit(current,expected_revision=expected_carrier_revision,
                            abort_fence_record_key=actual,bot_name=self._carrier_context_bot_name,
                            mode_is_sim=self._carrier_context_mode_is_sim,symbol=sym,runtime_scope=safe_scope)
                        if type(patch) is not dict or set(patch)!={FIELD,ABORT_FIELD}:
                            return False
                        candidate=copy.deepcopy(current);candidate.update(patch)
                        # The pure discard constructs the only allowed pre/post pair.
                        # All other state/ledger fields remain byte-for-byte unchanged.
                        normalized,reason=_normalize_position_row(candidate,is_futures=True,symbol=sym,
                            carrier_context_bot_name=self._carrier_context_bot_name,
                            carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,
                            carrier_runtime_scope=safe_scope)
                        if normalized is None or any(normalized.get(k)!=v for k,v in current.items()
                                if k not in (FIELD,ABORT_FIELD)):
                            return False
                    except Exception:
                        return False
                    self._fenced_cash_reset_inflight.add(sym)
                    barrier_set=True
                    mutation_row=normalized
                    self._trades[sym]=normalized
                    expected_fields={FIELD:copy.deepcopy(normalized[FIELD]),ABORT_FIELD:copy.deepcopy(normalized[ABORT_FIELD])}
                    pending_generation=self._registry_retry_generation.get(sym,0)
                    rev,snapshot=self._snapshot_locked()
                if self._persist_snapshot(rev,snapshot) not in ('persisted','stale'):
                    # Keep the fenced postimage blocked and retryable. The registry
                    # retry path flushes it before any SQL mirror attempt.
                    self._mark_registry_pending(sym,'fenced_cash_reset_snapshot_failed',
                        expected_row=mutation_row)
                    return False
                with self._lock:
                    current=self._trades.get(sym)
                    if not _update_still_current(current,mutation_row,expected_fields):
                        return False
                    claim_data=copy.deepcopy(current)
                mirrored=self._registry_upsert(sym,claim_data)
                registry_ok=mirrored
                if not mirrored:
                    registry_ok=self._mark_registry_pending(sym,'fenced_cash_reset_mirror_failed',
                        expected_row=mutation_row)
                clear_snapshot=None
                with self._lock:
                    if not _update_still_current(self._trades.get(sym),mutation_row,expected_fields):
                        return False
                    if mirrored:
                        cleared=self._clear_registry_success_locked(sym,mutation_row,pending_generation)
                        if cleared is not None:
                            clear_rev,clear_snapshot=cleared
                if clear_snapshot is not None and self._persist_snapshot(clear_rev,clear_snapshot)=='failed':
                    return False
                return registry_ok
            except BaseException:
                # Never release a mutated postimage without a retry guard.
                if barrier_set and mutation_row is not None:
                    try:
                        self._mark_registry_pending(sym,'fenced_cash_reset_interrupted',
                            expected_row=mutation_row)
                    except Exception:
                        pass
                raise
            finally:
                if barrier_set:
                    with self._lock:
                        self._fenced_cash_reset_inflight.discard(sym)

    def clear_futrend_zero_terminal_intent(self, sym: str, *, expected_row: dict,
            expected_carrier_revision: int, zero_evidence: dict, runtime_scope: dict) -> bool:
        """CAS and mirror a zero-terminal DATA checkpoint after real caller source proof.

        The caller holds original close serialization and proves terminal zero and
        independent current side reads. This method grants no native/source authority.
        """
        if type(zero_evidence) is not dict:
            return False
        from trading.futures_physical_close_pending import clear_zero_terminal_reporting_intent

        return self._clear_futrend_physical_intent(
            sym, expected_row, expected_carrier_revision, runtime_scope,
            clear_zero_terminal_reporting_intent, {'zero_evidence': zero_evidence}, 'zero_terminal',
        )

    def clear_futrend_locally_unsent_full_intent(self, sym: str, *, expected_row: dict,
            expected_carrier_revision: int, client_order_id: str, runtime_scope: dict) -> bool:
        """Undo the exact fresh intent when the original caller proved no submit."""
        if type(client_order_id) is not str or not client_order_id:
            return False
        from trading.futures_physical_close_pending import clear_locally_unsent_full_intent

        return self._clear_futrend_physical_intent(
            sym, expected_row, expected_carrier_revision, runtime_scope,
            clear_locally_unsent_full_intent, {'client_order_id': client_order_id}, 'locally_unsent',
        )

    def clear_futrend_locally_unsent_partial_intent(self, sym: str, *, expected_row: dict,
            expected_carrier_revision: int, client_order_id: str, runtime_scope: dict) -> bool:
        """Undo this process's proven unsubmitted partial intent through the original CAS."""
        if type(client_order_id) is not str or not client_order_id:
            return False
        from trading.futures_physical_close_pending import clear_locally_unsent_intent

        return self._clear_futrend_physical_intent(
            sym, expected_row, expected_carrier_revision, runtime_scope,
            clear_locally_unsent_intent, {'client_order_id': client_order_id, 'kind': 'partial'}, 'locally_unsent',
        )

    def _clear_futrend_physical_intent(self, sym, expected_row, expected_carrier_revision,
            runtime_scope, build_patch, evidence, reason):
        if (self._is_futures is not True or self._bot_name != 'FUTREND'
                or self._carrier_context_bot_name != 'FUTREND'
                or self._carrier_context_mode_is_sim is not False
                or type(expected_carrier_revision) is not int
                or not 1 <= expected_carrier_revision < 2**63
                or type(expected_row) is not dict
                or type(runtime_scope) is not dict or runtime_scope != self._carrier_runtime_scope):
            return False
        try:
            safe_expected=copy.deepcopy(expected_row)
            safe_evidence=copy.deepcopy(evidence)
            safe_scope=copy.deepcopy(runtime_scope)
            from core.database import read_futrend_physical_claim_snapshot_db
            from trading.futures_physical_close_pending import FIELD, _bytes
        except Exception:
            return False
        if _position_generation_key(safe_expected) is None:
            return False
        with self._registry_lock:
            mutation_row=None
            barrier_set=False
            try:
                with self._lock:
                    current=self._trades.get(sym)
                    if (type(current) is not dict
                            or not _same_position_generation(current,safe_expected)
                            or current.get('claim_registry_pending') or current.get('claim_conflict')
                            or current.get('claim_release_pending') or self._registry_order_inflight.get(sym,0)
                            or sym in self._fenced_cash_reset_inflight or sym in self._registry_conflict_deferred):
                        return False
                    held=current.get(FIELD)
                    if (type(held) is not dict or type(held.get('revision')) is not int
                            or held['revision']!=expected_carrier_revision):
                        return False
                    if reason == 'locally_unsent':
                        quotes = {'highest', 'last_price'}
                        before = {k: v for k, v in safe_expected.items() if k not in quotes}
                        after = {k: v for k, v in current.items() if k not in quotes}
                        if _bytes(before) != _bytes(after):
                            return False
                    elif current != safe_expected:
                        return False
                    expected_extra={k:copy.deepcopy(current[k]) for k in _CLAIM_EXTRA_FIELDS if k in current}
                    try:
                        actual=read_futrend_physical_claim_snapshot_db(runtime_scope=safe_scope,
                            symbol=sym,expected_row=copy.deepcopy(current),expected_claim_extra=expected_extra)
                        if (type(actual) is not dict or actual.get('kind')!='original_futrend_physical_claim_snapshot_v1'
                                or actual.get('carrier')!=held):
                            return False
                        patch=build_patch(current,expected_revision=expected_carrier_revision,
                            bot_name=self._carrier_context_bot_name, mode_is_sim=self._carrier_context_mode_is_sim,
                            symbol=sym,runtime_scope=safe_scope, **safe_evidence)
                        candidate=copy.deepcopy(current); candidate.update(patch)
                        normalized,_normalization_error=_normalize_position_row(candidate,is_futures=True,symbol=sym,
                            carrier_context_bot_name=self._carrier_context_bot_name,
                            carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,carrier_runtime_scope=safe_scope)
                        if normalized is None or any(normalized.get(k)!=v for k,v in current.items() if k not in patch):
                            return False
                        expected_fields = {k: copy.deepcopy(normalized.get(k)) for k in patch}
                        if reason == 'locally_unsent' and _bytes(expected_fields) != _bytes(patch):
                            return False
                    except Exception:
                        return False
                    self._fenced_cash_reset_inflight.add(sym)
                    barrier_set=True
                    mutation_row=normalized
                    self._trades[sym]=normalized
                    pending_generation=self._registry_retry_generation.get(sym,0)
                    rev,snapshot=self._snapshot_locked()
                if self._persist_snapshot(rev,snapshot) not in ('persisted','stale'):
                    self._mark_registry_pending(sym,reason + '_snapshot_failed',expected_row=mutation_row)
                    return False
                with self._lock:
                    current=self._trades.get(sym)
                    if not _update_still_current(current,mutation_row,expected_fields):
                        return False
                    claim_data=copy.deepcopy(current)
                mirrored=self._registry_upsert(sym,claim_data)
                if not mirrored:
                    self._mark_registry_pending(sym,reason + '_mirror_failed',expected_row=mutation_row)
                    return False
                clear_snapshot=None
                with self._lock:
                    if not _update_still_current(self._trades.get(sym),mutation_row,expected_fields):
                        return False
                    cleared=self._clear_registry_success_locked(sym,mutation_row,pending_generation)
                    if cleared is not None:
                        clear_rev,clear_snapshot=cleared
                if clear_snapshot is not None and self._persist_snapshot(clear_rev,clear_snapshot)=='failed':
                    return False
                return True
            except BaseException as exc:
                if barrier_set and mutation_row is not None:
                    try:
                        self._mark_registry_pending(sym,reason + '_interrupted',expected_row=mutation_row)
                    except Exception:
                        pass
                if not isinstance(exc, Exception):
                    raise
                return False
            finally:
                if barrier_set:
                    with self._lock:
                        self._fenced_cash_reset_inflight.discard(sym)

    def retire_futrend_completed_cash_batch(self, sym: str, *, expected_row: dict,
            expected_carrier_revision: int, runtime_scope: dict) -> bool:
        """Retire only an actually SQL-verified completed batch; no FirstACK grant."""
        if (self._is_futures is not True or self._bot_name != 'FUTREND'
                or self._carrier_context_bot_name != 'FUTREND'
                or self._carrier_context_mode_is_sim is not False
                or type(expected_carrier_revision) is not int
                or not 1 <= expected_carrier_revision < 2**63
                or type(expected_row) is not dict
                or type(runtime_scope) is not dict or runtime_scope != self._carrier_runtime_scope):
            return False
        try:
            safe_expected=copy.deepcopy(expected_row)
            safe_scope=copy.deepcopy(runtime_scope)
            from core.database import read_futrend_completed_batch_db
            from trading.futures_physical_close_pending import (
                FIELD, RETIRED_FIELD, retire_completed_cash_batch)
        except Exception:
            return False
        if _position_generation_key(safe_expected) is None:
            return False
        native_carrier=safe_expected.get(FIELD)
        native_batch=native_carrier.get('batch') if type(native_carrier) is dict else None
        if (type(native_batch) is dict and type(native_batch.get('schema')) is int
                and native_batch['schema']==2):
            with self._registry_lock:
                mutation_row=None
                barrier_set=False
                try:
                    with self._lock:
                        current=self._trades.get(sym)
                        if (type(current) is not dict or current != safe_expected
                                or not _same_position_generation(current,safe_expected)
                                or current.get('claim_registry_pending') or current.get('claim_conflict')
                                or current.get('claim_release_pending') or self._registry_order_inflight.get(sym,0)
                                or sym in self._fenced_cash_reset_inflight or sym in self._registry_conflict_deferred):
                            return False
                        held=current.get(FIELD)
                        if (type(held) is not dict or type(held.get('revision')) is not int
                                or held['revision']!=expected_carrier_revision):
                            return False
                        self._fenced_cash_reset_inflight.add(sym)
                        barrier_set=True
                        native_preimage=current
                        current=copy.deepcopy(current)
                    expected_extra={k:copy.deepcopy(current[k]) for k in _CLAIM_EXTRA_FIELDS if k in current}
                    try:
                        actual=read_futrend_completed_batch_db(runtime_scope=safe_scope,
                            symbol=sym,expected_row=copy.deepcopy(current),expected_claim_extra=expected_extra)
                        if (type(actual) is not dict or type(actual.get('schema')) is not int
                                or actual['schema']!=2):
                            return False
                        patch=retire_completed_cash_batch(current,expected_revision=expected_carrier_revision,
                            completion_checkpoint=actual,bot_name=self._carrier_context_bot_name,
                            mode_is_sim=self._carrier_context_mode_is_sim,symbol=sym,runtime_scope=safe_scope)
                        if type(patch) is not dict or set(patch)!={FIELD,RETIRED_FIELD}:
                            return False
                        candidate=copy.deepcopy(current); candidate.update(patch)
                        normalized,reason=_normalize_position_row(candidate,is_futures=True,symbol=sym,
                            carrier_context_bot_name=self._carrier_context_bot_name,
                            carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,carrier_runtime_scope=safe_scope)
                        if normalized is None or any(normalized.get(k)!=v for k,v in current.items() if k not in patch):
                            return False
                    except Exception:
                        return False
                    with self._lock:
                        if (self._trades.get(sym) is not native_preimage
                                or self._trades.get(sym) != safe_expected
                                or not _same_position_generation(self._trades.get(sym),safe_expected)):
                            return False
                        mutation_row=normalized
                        self._trades[sym]=normalized
                        expected_fields={k:copy.deepcopy(normalized[k]) for k in patch}
                        pending_generation=self._registry_retry_generation.get(sym,0)
                        rev,snapshot=self._snapshot_locked()
                    if self._persist_snapshot(rev,snapshot) not in ('persisted','stale'):
                        self._mark_registry_pending(sym,'completed_batch_snapshot_failed',expected_row=mutation_row)
                        return False
                    with self._lock:
                        current=self._trades.get(sym)
                        if not _update_still_current(current,mutation_row,expected_fields):
                            return False
                        claim_data=copy.deepcopy(current)
                    mirrored=self._registry_upsert(sym,claim_data)
                    if not mirrored:
                        self._mark_registry_pending(sym,'completed_batch_mirror_failed',expected_row=mutation_row)
                        return False
                    clear_snapshot=None
                    with self._lock:
                        if not _update_still_current(self._trades.get(sym),mutation_row,expected_fields):
                            return False
                        cleared=self._clear_registry_success_locked(sym,mutation_row,pending_generation)
                        if cleared is not None:
                            clear_rev,clear_snapshot=cleared
                    if clear_snapshot is not None and self._persist_snapshot(clear_rev,clear_snapshot)=='failed':
                        return False
                    return True
                except BaseException as exc:
                    if barrier_set and mutation_row is not None:
                        try:
                            self._mark_registry_pending(sym,'completed_batch_interrupted',expected_row=mutation_row)
                        except BaseException as native_marking_error:
                            try:
                                BaseException.add_note(exc, 'Native lifecycle pending marking also failed: '+type(native_marking_error).__name__)
                            except BaseException:
                                pass
                    if not isinstance(exc, Exception):
                        raise
                    return False
                finally:
                    if barrier_set:
                        with self._lock:
                            self._fenced_cash_reset_inflight.discard(sym)
        with self._registry_lock:
            mutation_row=None
            barrier_set=False
            try:
                with self._lock:
                    current=self._trades.get(sym)
                    if (type(current) is not dict or current != safe_expected
                            or not _same_position_generation(current,safe_expected)
                            or current.get('claim_registry_pending') or current.get('claim_conflict')
                            or current.get('claim_release_pending') or self._registry_order_inflight.get(sym,0)
                            or sym in self._fenced_cash_reset_inflight or sym in self._registry_conflict_deferred):
                        return False
                    held=current.get(FIELD)
                    if (type(held) is not dict or type(held.get('revision')) is not int
                            or held['revision']!=expected_carrier_revision):
                        return False
                    expected_extra={k:copy.deepcopy(current[k]) for k in _CLAIM_EXTRA_FIELDS if k in current}
                    try:
                        actual=read_futrend_completed_batch_db(runtime_scope=safe_scope,
                            symbol=sym,expected_row=copy.deepcopy(current),expected_claim_extra=expected_extra)
                        patch=retire_completed_cash_batch(current,expected_revision=expected_carrier_revision,
                            completion_checkpoint=actual,bot_name=self._carrier_context_bot_name,
                            mode_is_sim=self._carrier_context_mode_is_sim,symbol=sym,runtime_scope=safe_scope)
                        if type(patch) is not dict or set(patch)!={FIELD,RETIRED_FIELD}:
                            return False
                        candidate=copy.deepcopy(current); candidate.update(patch)
                        normalized,reason=_normalize_position_row(candidate,is_futures=True,symbol=sym,
                            carrier_context_bot_name=self._carrier_context_bot_name,
                            carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,carrier_runtime_scope=safe_scope)
                        if normalized is None or any(normalized.get(k)!=v for k,v in current.items() if k not in patch):
                            return False
                    except Exception:
                        return False
                    self._fenced_cash_reset_inflight.add(sym)
                    barrier_set=True
                    mutation_row=normalized
                    self._trades[sym]=normalized
                    expected_fields={k:copy.deepcopy(normalized[k]) for k in patch}
                    pending_generation=self._registry_retry_generation.get(sym,0)
                    rev,snapshot=self._snapshot_locked()
                if self._persist_snapshot(rev,snapshot) not in ('persisted','stale'):
                    self._mark_registry_pending(sym,'completed_batch_snapshot_failed',expected_row=mutation_row)
                    return False
                with self._lock:
                    current=self._trades.get(sym)
                    if not _update_still_current(current,mutation_row,expected_fields):
                        return False
                    claim_data=copy.deepcopy(current)
                mirrored=self._registry_upsert(sym,claim_data)
                if not mirrored:
                    self._mark_registry_pending(sym,'completed_batch_mirror_failed',expected_row=mutation_row)
                    return False
                clear_snapshot=None
                with self._lock:
                    if not _update_still_current(self._trades.get(sym),mutation_row,expected_fields):
                        return False
                    cleared=self._clear_registry_success_locked(sym,mutation_row,pending_generation)
                    if cleared is not None:
                        clear_rev,clear_snapshot=cleared
                if clear_snapshot is not None and self._persist_snapshot(clear_rev,clear_snapshot)=='failed':
                    return False
                return True
            except BaseException as exc:
                if barrier_set and mutation_row is not None:
                    try:
                        self._mark_registry_pending(sym,'completed_batch_interrupted',expected_row=mutation_row)
                    except Exception:
                        pass
                if not isinstance(exc, Exception):
                    raise
                return False
            finally:
                if barrier_set:
                    with self._lock:
                        self._fenced_cash_reset_inflight.discard(sym)

    def update_many(
        self,
        sym: str,
        fields: dict,
        *,
        expected_row: Optional[dict] = None,
        expected_fields: Optional[dict] = None,
        require_unchanged_row: bool = False,
        expected_book_sha256: str | None = None,
        finalize_entry: bool = False,
        expected_carrier_revision: Optional[int] = None,
        require_carrier_absent: bool = False,
    ) -> bool:
        """Set multiple fields atomically; returns False if not durable.

        When ``expected_row`` is supplied, an absent or replaced position makes
        the stale operation an idempotent no-op instead of modifying the new
        generation. ``expected_fields`` additionally requires exact current
        field values under the mutation lock before writing.
        ``require_unchanged_row`` compares the full expected snapshot.
        ``expected_book_sha256`` fences a paper futures write against the
        entire book under the same mutation lock.
        """
        with self._allocation_io_scope(sym) as admitted:
            if not admitted:return False
            if not isinstance(fields, dict):
                self._log_registry_warning(
                    f"update_many rejected non-dict fields for "
                    f"{self._bot_name or '-'}:{sym}"
                )
                return False
            try:
                safe_fields = copy.deepcopy(fields)
            except Exception:
                self._log_registry_warning(
                    f"update_many rejected uncopyable fields for "
                    f"{self._bot_name or '-'}:{sym}"
                )
                return False
            if any(key in safe_fields for key in ('futrend_zero_terminal_checkpoint_v1', 'futrend_cash_retired_batch_v1', 'futrend_locally_unsent_full_checkpoint_v1', 'futrend_open_funding_checkpoint_v1', 'futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1', 'futrend_open_source_recovery_unverified_v1', 'futrend_cash_claim_restore_v1')):
                return False
            safe_expected_row = None
            required_fields = None
            if expected_book_sha256 is not None and (
                not self._is_futures or self._bot_name is not None or expected_row is None
                or type(expected_book_sha256) is not str or len(expected_book_sha256) != 64
            ):
                return False
            if type(require_unchanged_row) is not bool or (require_unchanged_row and type(expected_row) is not dict):
                return False
            if expected_fields is not None:
                if expected_row is None or type(expected_fields) is not dict or not expected_fields:
                    return False
                try:
                    required_fields = copy.deepcopy(expected_fields)
                except Exception:
                    return False
            if expected_row is not None:
                try:
                    safe_expected_row = copy.deepcopy(expected_row)
                except Exception:
                    self._log_registry_warning(
                        f"update_many rejected uncopyable expected generation for "
                        f"{self._bot_name or '-'}:{sym}"
                    )
                    return False
                if _position_generation_key(safe_expected_row) is None:
                    self._log_registry_warning(
                        f"update_many rejected invalid expected generation for "
                        f"{self._bot_name or '-'}:{sym}"
                    )
                    return False
            # This opt-in predicate is checked under the mutation lock.
            if type(require_carrier_absent) is not bool:
                return False
            if expected_carrier_revision is not None and (
                type(expected_carrier_revision) is not int
                or not 1 <= expected_carrier_revision < 2**63
                or require_carrier_absent
            ):
                return False
            carrier_cas = require_carrier_absent or expected_carrier_revision is not None
            if 'futrend_exit_reporting_v1' in safe_fields and not carrier_cas:
                return False
            if 'futrend_cash_abort_fence_v1' in safe_fields:
                return False  # Only the future SQL-fence-aware reset path may write it.
            if 'futures_physical_close_pending_v1' in safe_fields and not carrier_cas:
                return False
            if carrier_cas and safe_expected_row is None:
                return False
            snapshot = None
            claim_row = None
            mutation_row = None
            expected_fields = {}
            pending_generation_at_mutation = 0
            locked_reject_reason = None
            generation_obsolete = False
            if not self._is_futures and any(key in safe_fields for key in ('futures_reduce_fill_ledger_v1','futrend_original_order_coverage_v1')):
                return False
            reject_reason = _reject_update_reason(safe_fields)
            if reject_reason is not None:
                self._log_registry_warning(
                    f"update_many rejected invalid numeric field for "
                    f"{self._bot_name or '-'}:{sym}: {reject_reason}"
                )
                return False
            if 'futures_physical_close_pending_v1' in safe_fields:
                from trading.futrend_cash_state_lifecycle import is_new_ready as _new_cash_ready, restore as _restore_cash_wal
                with self._lock:
                    cash_before = copy.deepcopy(self._trades.get(sym))
                if type(cash_before) is dict:
                    cash_candidate = copy.deepcopy(cash_before)
                    cash_candidate.update(safe_fields)
                    if _new_cash_ready(cash_before, cash_candidate):
                        if (required_fields is not None or require_unchanged_row
                                or expected_carrier_revision != cash_before.get('futures_physical_close_pending_v1', {}).get('revision')
                                or safe_expected_row != cash_before):
                            return False
                        return _restore_cash_wal(self, sym, cash_candidate)
            with self._lock:
                current_row = self._trades.get(sym)
                if expected_book_sha256 is not None:
                    try:
                        if trade_state_book_sha256(self._trades) != expected_book_sha256:
                            return False
                    except (TypeError, ValueError):
                        return False
                if require_unchanged_row and current_row != safe_expected_row:
                    return False
                if required_fields is not None and not _update_still_current(current_row, current_row, required_fields):
                    return False
                if sym in self._allocation_write_inflight:
                    return False
                if (isinstance(current_row, dict) and 'futrend_open_funding_checkpoint_v1' in current_row
                        and set(safe_fields) - {'highest', 'last_price'}):
                    return False
                reset_blocked=(sym in self._fenced_cash_reset_inflight or
                    isinstance(current_row,dict) and (current_row.get('futrend_cash_abort_fence_v1') is not None or current_row.get('futrend_zero_terminal_checkpoint_v1') is not None or current_row.get('futrend_cash_retired_batch_v1') is not None
                            or current_row.get('futrend_locally_unsent_full_checkpoint_v1') is not None)
                    and current_row.get('claim_registry_pending'))
                if reset_blocked and set(safe_fields)-{'highest','last_price'}:
                    return False
                if carrier_cas and (
                    self._carrier_context_bot_name != 'FUTREND'
                    or self._carrier_context_mode_is_sim is not False
                    or self._is_futures is not True
                ):
                    return False
                if carrier_cas:
                    if not _same_position_generation(current_row, safe_expected_row):
                        return False
                    field = 'futures_physical_close_pending_v1'
                    if require_carrier_absent:
                        if field in current_row:
                            return False
                    else:
                        carrier = current_row.get(field)
                        if (type(carrier) is not dict
                                or type(carrier.get('revision')) is not int
                                or carrier['revision'] != expected_carrier_revision):
                            return False
                if safe_expected_row is not None and not _same_position_generation(
                    current_row, safe_expected_row
                ):
                    generation_obsolete = True
                elif current_row is not None:
                    if finalize_entry:
                        safe_fields = _merge_final_entry_fields(current_row, safe_fields)
                        locked_reject_reason = _reject_update_reason(safe_fields)
                        if locked_reject_reason is not None:
                            return False
                    if _CLAIM_UPDATE_FIELDS.intersection(safe_fields):
                        candidate = copy.deepcopy(current_row)
                        candidate.update(safe_fields)
                        if not _generic_cash_update_allowed(current_row, candidate):
                            return False
                        normalized, reason = _normalize_position_row(
                            candidate,
                            is_futures=self._is_futures,
                            carrier_context_bot_name=self._carrier_context_bot_name,
                            carrier_context_mode_is_sim=self._carrier_context_mode_is_sim,
                    carrier_runtime_scope=self._carrier_runtime_scope,
                            symbol=sym,
                            previous=current_row,
                        )
                        if normalized is None:
                            locked_reject_reason = reason
                        else:
                            self._trades[sym] = normalized
                            claim_row = copy.deepcopy(normalized)
                            mutation_row = self._trades[sym]
                            pending_generation_at_mutation = (
                                self._registry_retry_generation.get(sym, 0)
                            )
                            expected_fields = {
                                key: copy.deepcopy(normalized[key])
                                for key in safe_fields
                            }
                            rev, snapshot = self._snapshot_locked()
                    else:
                        current_row.update(safe_fields)
                        mutation_row = current_row
                        expected_fields = {
                            key: copy.deepcopy(current_row[key])
                            for key in safe_fields
                        }
                        rev, snapshot = self._snapshot_locked()
            if generation_obsolete:
                return True
            if locked_reject_reason is not None:
                self._log_registry_warning(
                    f"update_many rejected invalid state for "
                    f"{self._bot_name or '-'}:{sym}: {locked_reject_reason}"
                )
                return False
            if snapshot is not None:
                status = self._persist_snapshot(rev, snapshot)
                state_ok = status in ("persisted", "stale")
                if not state_ok:
                    return False
                registry_ok = True
                if claim_row is not None:
                    with self._registry_lock:
                        with self._lock:
                            current = self._trades.get(sym)
                            if not _update_still_current(
                                current, mutation_row, expected_fields
                            ):
                                return False
                            claim_data = copy.deepcopy(current)
                        registry_mirrored = self._registry_upsert(sym, claim_data)
                        registry_ok = registry_mirrored
                        if not registry_mirrored:
                            registry_ok = self._mark_registry_pending(
                                sym,
                                "registry_update_failed",
                                expected_row=mutation_row,
                            )
                        clear_snapshot = None
                        with self._lock:
                            if not _update_still_current(
                                self._trades.get(sym),
                                mutation_row,
                                expected_fields,
                            ):
                                return False
                            if registry_mirrored:
                                cleared = self._clear_registry_success_locked(
                                    sym,
                                    mutation_row,
                                    pending_generation_at_mutation,
                                )
                                if cleared is not None:
                                    clear_rev, clear_snapshot = cleared
                        if clear_snapshot is not None:
                            if self._persist_snapshot(
                                clear_rev, clear_snapshot
                            ) == "failed":
                                self._log_registry_warning(
                                    f"update_many could not persist cleared "
                                    f"registry markers for {self._bot_name}:{sym}"
                                )
                else:
                    with self._lock:
                        if not _update_still_current(
                            self._trades.get(sym), mutation_row, expected_fields
                        ):
                            return False
                return registry_ok
            return False

    def release_claim_if_absent(
        self,
        sym: str,
        *,
        expected_row: Optional[dict] = None,
    ) -> bool:
        """Release only a stale registry claim, never a concurrent state row.

        Entry rollback cleanup can observe an already-absent row after a
        transient registry failure. Hold both coordination locks across the
        final absence check and registry delete so a concurrent ``add`` cannot
        be mistaken for the stale generation being cleaned up.
        """
        safe_expected_row = None
        if expected_row is not None:
            try:
                safe_expected_row = copy.deepcopy(expected_row)
            except Exception:
                return False
            if _position_generation_key(safe_expected_row) is None:
                return False
        with self._registry_lock:
            with self._lock:
                current = self._trades.get(sym)
                # Until a separately reviewed anchor protocol exists, preserve
                # any local carrier and its claim on every generic remove path.
                if isinstance(current, dict) and ('futures_physical_close_pending_v1' in current or 'futrend_cash_abort_fence_v1' in current or 'futrend_open_funding_checkpoint_v1' in current):
                    return False
                if (
                    safe_expected_row is not None
                    and current is not None
                    and not _same_position_generation(current, safe_expected_row)
                ):
                    return True
                if current is not None:
                    return False
                if safe_expected_row is None:
                    removed = self._registry_remove(sym)
                else:
                    removed = self._registry_remove_expected(
                        sym,
                        safe_expected_row,
                    )
                if not removed:
                    return False
                self._registry_retry_pending.pop(sym, None)
                self._registry_retry_generation.pop(sym, None)
                self._registry_conflict_deferred.discard(sym)
                if not self._registry_retry_pending:
                    self._registry_retry_next_at = 0.0
                return True

    def finalize_provisional_zero_fill(
        self, sym: str, *, expected_row: dict, expected_open_claim: dict,
        expected_attempt_count: int,
    ) -> bool:
        """Commit SQL recovery before removing this never-filled local generation."""
        from core.database import finalize_qualified_zero_fill_order_intent

        if (not self._is_futures or not self._bot_name
                or expected_open_claim.get("buy_time") != expected_row.get("buy_time")):
            return False
        return self._retire_no_fill_state(sym, expected_row, lambda: finalize_qualified_zero_fill_order_intent(
            expected_row["entry_id"], bot_name=self._bot_name,
            expected_attempt_count=expected_attempt_count, expected_open_claim=expected_open_claim,
        ))

    def finalize_absent_zero_fill(self, sym: str, *, intent_id: str, expected_attempt_count: int) -> bool:
        """Keep an empty local slot stable through the SQL retirement."""
        from core.database import finalize_qualified_zero_fill_order_intent

        if not self._is_futures or not self._bot_name:
            return False
        return self._retire_no_fill_state(sym, None, lambda: finalize_qualified_zero_fill_order_intent(
            intent_id, bot_name=self._bot_name, expected_attempt_count=expected_attempt_count,
            allow_released_claim=True,
        ))

    def retire_unprepared_futures_claim(self, sym, *, expected_row, expected_open_claim, intent_id, cid,
                                      deadline_monotonic) -> bool:
        from core.database import release_unprepared_futures_entry_reservation

        if (self._bot_name != "FUTURES" or not self._is_futures
                or (expected_row is not None and expected_row.get("buy_time") != expected_open_claim["buy_time"])):
            return False
        return self._retire_no_fill_state(sym, expected_row, lambda: release_unprepared_futures_entry_reservation(
            intent_id, cid, sym, expected_open_claim["position_type"], deadline_monotonic=deadline_monotonic,
            expected_open_claim=expected_open_claim,
        ))

    def _retire_no_fill_state(self, sym, expected_row, commit) -> bool:
        with self._registry_lock:
            with self._lock:
                if self._trades.get(sym) != expected_row or self._registry_order_inflight.get(sym):
                    return False
                if not commit():
                    return False
                self._trades.pop(sym, None)
                self._registry_retry_pending.pop(sym, None)
                self._registry_retry_generation.pop(sym, None)
                self._registry_conflict_deferred.discard(sym)
                if not self._registry_retry_pending:
                    self._registry_retry_next_at = 0.0
                if expected_row is None:
                    return True
                rev, snapshot = self._snapshot_locked()
            if self._persist_snapshot(rev, snapshot) == "failed":
                self._log_registry_warning(f"zero-fill state cleanup will retry for {self._bot_name}:{sym}")
        return True

    def remove(
        self,
        sym: str,
        restore_fields: Optional[Dict[str, Any]] = None,
        *,
        expected_row: Optional[dict] = None,
        expected_fields: Optional[dict] = None,
        require_unchanged_row: bool = False,
    ) -> bool:
        """Remove a trade and return whether removal was persisted.

        If JSON persistence fails, the in-memory row is restored and the shared
        claim is intentionally kept. ``restore_fields`` lets money paths mark
        a verified-flat row as already accounted so reconcile will not book it
        a second time while the state file is still locked.
        """
        if type(require_unchanged_row) is not bool or (require_unchanged_row and type(expected_row) is not dict):
            return False
        safe_restore_fields = None
        safe_expected_row = None
        if expected_fields is not None:
            if expected_row is None or type(expected_fields) is not dict or not expected_fields:
                return False
            try:
                expected_fields = copy.deepcopy(expected_fields)
            except Exception:
                return False
        if restore_fields is not None:
            if not isinstance(restore_fields, dict):
                self._log_registry_warning(
                    f"remove rejected non-dict restore fields for "
                    f"{self._bot_name or '-'}:{sym}"
                )
                return False
            try:
                safe_restore_fields = copy.deepcopy(restore_fields)
            except Exception:
                self._log_registry_warning(
                    f"remove rejected uncopyable restore fields for "
                    f"{self._bot_name or '-'}:{sym}"
                )
                return False
        if expected_row is not None:
            try:
                safe_expected_row = copy.deepcopy(expected_row)
            except Exception:
                self._log_registry_warning(
                    f"remove rejected uncopyable expected generation for "
                    f"{self._bot_name or '-'}:{sym}"
                )
                return False
            if _position_generation_key(safe_expected_row) is None:
                self._log_registry_warning(
                    f"remove rejected invalid expected generation for "
                    f"{self._bot_name or '-'}:{sym}"
                )
                return False
        with self._registry_lock:
            marker_snapshot = None
            removed = None
            with self._lock:
                current = self._trades.get(sym)
                # Until a separately reviewed anchor protocol exists, preserve
                # any local carrier and its claim on every generic remove path.
                if isinstance(current, dict) and ('futures_physical_close_pending_v1' in current or 'futrend_cash_abort_fence_v1' in current):
                    return False
                if require_unchanged_row and current != safe_expected_row:
                    return False
                if (
                    safe_expected_row is not None
                    and current is not None
                    and not _same_position_generation(current, safe_expected_row)
                ):
                    # A newer position generation owns this symbol now.
                    return True
                if (expected_fields is not None and current is not None
                        and not _update_still_current(current, current, expected_fields)):
                    return False
                if current is None:
                    state_absent = True
                else:
                    state_absent = False
                    if current.get("accounting_pending_partials") or _unaccounted_entry_basis_closes(current, safe_restore_fields):
                        return False
                    if self._bot_name:
                        staged = copy.deepcopy(self._trades[sym])
                        if safe_restore_fields:
                            staged.update(safe_restore_fields)
                        staged["claim_release_pending"] = True
                        self._trades[sym] = staged
                        marker_expected = copy.deepcopy(staged)
                        marker_rev, marker_snapshot = self._snapshot_locked()
                    else:
                        removed = self._trades.pop(sym)
                        rev, snapshot = self._snapshot_locked()

            if state_absent:
                # Idempotent state removal must also heal a stale coordination
                # mirror. Keep the state lock across the registry delete: add()
                # publishes its local generation before waiting for the registry
                # lock, so a check-then-delete gap here could delete that newer
                # generation's claim.
                with self._lock:
                    if sym in self._trades:
                        return True
                    if safe_expected_row is None:
                        registry_removed = self._registry_remove(sym)
                    else:
                        registry_removed = self._registry_remove_expected(
                            sym,
                            safe_expected_row,
                        )
                    if not registry_removed:
                        return False
                    self._registry_retry_pending.pop(sym, None)
                    self._registry_retry_generation.pop(sym, None)
                    self._registry_conflict_deferred.discard(sym)
                    if not self._registry_retry_pending:
                        self._registry_retry_next_at = 0.0
                    return True

            if marker_snapshot is not None:
                marker_status = self._persist_snapshot(
                    marker_rev,
                    marker_snapshot,
                )
                if marker_status == "failed":
                    self._log_registry_warning(
                        f"remove could not persist pending release for "
                        f"{self._bot_name}:{sym}"
                    )
                    return False
                with self._lock:
                    current = self._trades.get(sym)
                    if current != marker_expected:
                        if require_unchanged_row:
                            return False
                        if (
                            isinstance(current, dict)
                            and current.get("claim_release_pending") is not True
                        ):
                            # A concurrent add replaced the staged generation.
                            # The requested row is gone, but the new row and its
                            # claim must remain untouched.
                            return True
                        self._log_registry_warning(
                            f"remove deferred after concurrent state change for "
                            f"{self._bot_name}:{sym}"
                        )
                        return False
                    # Only the LIVE FUTREND funding guard reacquires StateLock.
                    # Preserve the existing locked generation/CAS boundary.
                    registry_options = ({'_state_lock_held': True}
                        if self._bot_name == 'FUTREND' and self._carrier_context_mode_is_sim is False else {})
                    if not self._registry_upsert(sym, marker_expected, **registry_options):
                        self._log_registry_warning(
                            f"remove could not stage durable claim release for "
                            f"{self._bot_name}:{sym}"
                        )
                        return False
                    removed = self._trades.pop(sym)
                    rev, snapshot = self._snapshot_locked()

            status = self._persist_snapshot(rev, snapshot)
            if status in ("persisted", "stale"):
                # A newer durable snapshot may already include this removal,
                # so stale is successful too. Do not release the claim if a
                # concurrent add has since recreated the symbol. Keep the
                # state lock across the registry delete for the same reason as
                # the idempotent path above: the absence check and delete must
                # describe one local generation boundary.
                with self._lock:
                    if sym in self._trades:
                        return not require_unchanged_row
                    # Release the claim so other bots can trade this coin.
                    if self._registry_remove_expected(sym, removed):
                        self._registry_retry_pending.pop(sym, None)
                        self._registry_retry_generation.pop(sym, None)
                        self._registry_conflict_deferred.discard(sym)
                        if not self._registry_retry_pending:
                            self._registry_retry_next_at = 0.0
                        return True
                with self._lock:
                    restore_snapshot = None
                    if sym not in self._trades and removed is not None:
                        restored = copy.deepcopy(removed)
                        if safe_restore_fields:
                            restored.update(safe_restore_fields)
                        restored["claim_release_pending"] = True
                        self._trades[sym] = restored
                        restore_rev, restore_snapshot = (
                            self._snapshot_locked()
                        )
                if restore_snapshot is not None:
                    self._persist_snapshot(restore_rev, restore_snapshot)
                try:
                    from bot_utils.silent_log import silent_log
                    silent_log(
                        f"TradeState.remove({self._bot_name or '-'}:{sym})",
                        RuntimeError("claim release failed; state restored"),
                    )
                except Exception:
                    pass
                return False
            elif status == "failed":
                with self._lock:
                    restore_snapshot = None
                    if sym not in self._trades and removed is not None:
                        restored = copy.deepcopy(removed)
                        if safe_restore_fields:
                            restored.update(safe_restore_fields)
                        self._trades[sym] = restored
                        # Another symbol may have persisted a newer snapshot
                        # while this failed removal was awaiting restoration.
                        # The restored row is a new mutation, not a clean
                        # return to the revision of the failed snapshot.
                        restore_rev, restore_snapshot = self._snapshot_locked()
                if restore_snapshot is not None:
                    self._persist_snapshot(restore_rev, restore_snapshot)
                try:
                    from bot_utils.silent_log import silent_log
                    silent_log(
                        f"TradeState.remove({self._bot_name or '-'}:{sym})",
                        RuntimeError("state persist failed; claim kept"),
                    )
                except Exception:
                    pass
                return False
        return True

    def save_now(self) -> bool:
        """Force a persist of the current state (used by emergency-close paths
        that mutated trades via direct refs without going through update())."""
        with self._lock:
            rev, snapshot = self._snapshot_locked()
        return self._persist_snapshot(rev, snapshot) in ("persisted", "stale")
