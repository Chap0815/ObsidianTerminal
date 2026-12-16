"""
core/futures_bot_reconcile.py  Reconciliation for FuturesBot.

Two reconciliation paths:
  1. startup_reconciliation()  boot-time: compares state vs exchange
     fetch_positions; removes local-only positions, warns on orphans
  2. _reconcile_loop()  every RECONCILE_INTERVAL_SEC, repeats
     the drift check + adjusts amounts on partial drift
"""
from __future__ import annotations

from trading.original_recovery_capture import (
    observe_native_recovery_call as _recovery_call,
    invoke_native_recovery_leaf as _recovery_leaf,
    resolve_native_recovery_attribute as _recovery_attr,
    observe_native_recovery_context as _recovery_context,
    resolve_native_recovery_imports as _recovery_imports,
)
import json
import math
import time
from datetime import datetime, timezone

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.futures_order import (
    FUTURES_DEFAULT_TAKER_FEE,
    _mexc_contract_action,
    _position_contracts_abs,
    position_row_side,
)
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    order_id_text_or_none,
    strict_order_snapshot_equal,
)
from core.clock import now_utc

_OFFLINE_ACCOUNTING_RETRY_BASE_SEC = 30.0
_OFFLINE_ACCOUNTING_RETRY_MAX_SEC = 300.0
_ZERO_FILL_ABORT_REASON = "qualified zero-fill recovery"
_UNPREPARED_ABORT_REASON = "futures entry was not submitted"


def _finite_float_or_none(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _positive_float_or_none(value) -> float | None:
    parsed = _finite_float_or_none(value)
    return parsed if parsed is not None and parsed > 0 else None


def _zero_fill_close_conflict(row: dict) -> bool:
    from trading.futures_partial_exit_policy import futures_exit_intent_fields_present

    return (
        _finite_float_or_none(row.get("pending_close_filled_amount", 0)) != 0.0
        or "futures_physical_close_pending_v1" in row
        or any(row.get(key) for key in (
            "pending_close_order_id", "accounting_pending", "entry_basis_pending_closes",
            "accounting_pending_partials", "unpriced_external_partials",
            "verified_flat_pending_accounting", "accounting_already_booked", "claim_conflict",
            "full_exit_outcome_uncertain", "partial_exit_outcome_uncertain",
            "emergency_exit_client_order_id", "emergency_exit_requested_amount",
            "emergency_exit_outcome_uncertain", "launcher_exit_client_order_id",
            "launcher_exit_requested_amount", "launcher_exit_outcome_uncertain",
        ))
        or futures_exit_intent_fields_present(row, "full")
        or futures_exit_intent_fields_present(row, "partial")
    )


def _unsubmitted_provisional_generation(
    row: dict, intent: dict, *, retry_abort_reason: str | None = None,
    intent_status: str = "RECOVERY_REQUIRED",
) -> bool:
    """Only a never-observed entry may be removed after zero-fill quorum."""
    if not isinstance(row, dict) or not isinstance(intent, dict):
        return False
    return bool(
        intent.get("status") == intent_status
        and str(intent.get("mode") or "").upper() == "LIVE"
        and not intent.get("filled_amount")
        and not intent.get("exchange_order_id")
        and _matches_unsubmitted_provisional_row(
            row, intent.get("intent_id"), intent.get("client_order_id"),
            str(intent.get("direction") or "").upper(), retry_abort_reason=retry_abort_reason,
        )
    )


def _matches_unsubmitted_provisional_row(
    row, entry_id, client_order_id, direction, *, retry_abort_reason=None,
) -> bool:
    return bool(
        isinstance(row, dict)
        and direction in {"LONG", "SHORT"}
        and isinstance(entry_id, str) and entry_id
        and isinstance(client_order_id, str) and client_order_id
        and str(row.get("position_type") or "").upper() == direction
        and row.get("entry_id") == entry_id
        and row.get("futures_entry_client_order_id") == client_order_id
        and row.get("provisional") is True
        and row.get("entry_price_unverified") is True
        and _finite_float_or_none(row.get("futures_entry_observed_amount")) == 0.0
        and not _zero_fill_close_conflict(row)
        and _positive_float_or_none(row.get("futures_entry_requested_amount"))
        and not row.get("futures_entry_order_id")
        and (
            row.get("claim_release_pending") is not True
            or (
                retry_abort_reason is not None
                and row.get("entry_aborted") is True
                and row.get("entry_abort_reason") == retry_abort_reason
            )
        )
    )


def _actual_futures_entry_price(order: dict) -> float | None:
    average = _positive_float_or_none(order.get("average"))
    if average is not None:
        return average
    # CCXT derives cost from price and filled, even when a minimal ACK has no
    # type. Neither its limit/quoted price nor this synthetic cost proves VWAP.
    return None


def _futrend_owned_claim_requires_restore(bot, claim):
    """Every actual owned FUTREND LIVE row is restore-or-pending DATA.

    Fee-only, entry-only and empty metadata never become a new exchange-only
    orphan with invented fees/time. The bounded SQL dispatcher decides support.
    """
    return (getattr(bot, 'BOT_NAME', None) == 'FUTREND'
        and getattr(bot, 'simulation', None) is False and type(claim) is dict)


def _futrend_owned_native_claim_matches(bot, sym, claim, position):
    """Exact positive native basis from this original reconcile snapshot only.

    This is a local DATA consistency gate. It proves neither native snapshot
    completeness/flatness nor funding/fee/source authority.
    """
    from decimal import Decimal, InvalidOperation
    from core.database import _strict_claim_extra_object
    from trading.futures_reduce_fill_ledger import runtime_scope
    scope = runtime_scope(bot)
    if (scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE' or scope['venue'] != 'mexc'
            or type(claim) is not dict or type(position) is not dict
            or claim.get('bot_name') != 'FUTREND' or claim.get('symbol') != sym
            or claim.get('state') != 'OPEN' or position.get('symbol') != sym + '/USDT:USDT'):
        return False
    extra = _strict_claim_extra_object(claim.get('extra_json'))
    native = position.get('info')
    if (extra is None or type(native) is not dict
            or any(extra.get(key, False) is not False for key in
                ('claim_registry_pending', 'claim_conflict', 'claim_release_pending'))
            or native.get('symbol') != sym + '_USDT' or native.get('positionDrop') is not False):
        return False
    def number(value):
        if type(value) not in (str, int, float) or len(str(value)) > 128:
            return None
        try:
            parsed = Decimal(str(value))
        except InvalidOperation:
            return None
        return parsed if parsed.is_finite() and parsed > 0 else None
    side_value = native.get('positionType')
    native_side = {1:'LONG', 2:'SHORT', '1':'LONG', '2':'SHORT'}.get(side_value) if type(side_value) in (int, str) else None
    state_value = native.get('state')
    if (type(state_value) not in (int, str) or state_value not in (1, 2, '1', '2')
            or native_side is None or claim.get('position_type') != native_side
            or _position_side_or_none(position) != native_side):
        return False
    native_qty = number(native.get('holdVol'))
    claim_qty = number(claim.get('amount'))
    unified_qty = number(position.get('contracts'))
    native_entry = number(native.get('openAvgPrice'))  # CCXT 4.5.64 parse_position entryPrice.
    if (native_qty is None or native_qty != claim_qty or native_qty != unified_qty
            or native_entry is None or native_entry != number(claim.get('buy_price'))
            or native_entry != number(position.get('entryPrice'))):
        return False
    pid = native.get('positionId')
    if type(pid) is int and pid > 0:
        pid = str(pid)
    if (type(pid) is not str or not 1 <= len(pid) <= 128 or pid[0] == '0'
            or any(ch not in '0123456789' for ch in pid)):
        return False
    if 'entry_position_identity_v1' in extra:
        from trading.original_position_identity import normalize_entry_position_identity
        identity = normalize_entry_position_identity(extra['entry_position_identity_v1'],
            entry_id=extra.get('entry_id'), symbol=sym + '/USDT:USDT',
            native_symbol=sym + '_USDT', position_side=native_side)
        if identity['position_id'] != pid:
            return False
    return True


def _restore_futrend_owned_claim(bot, sym, claim, position, *, snapshot_complete):
    """Restore the exact owned generation through the one serialized actor."""
    from core.database import read_futrend_owned_claim_snapshot_db
    from core.symbol_locks import close_lock
    from trading.futrend_cash_batch_plan import canonical
    from trading.futures_reduce_fill_ledger import runtime_scope
    if (snapshot_complete is not True or not _futrend_owned_claim_requires_restore(bot, claim)
            or not _futrend_owned_native_claim_matches(bot, sym, claim, position)):
        return False
    with close_lock(sym, timeout=2.0, bot_name=bot.BOT_NAME) as acquired:
        if not acquired:
            return False
        current_claim = read_futrend_owned_claim_snapshot_db(
            runtime_scope=runtime_scope(bot), symbol=sym)
        if canonical(current_claim, 128 * 1024) != canonical(claim, 128 * 1024):
            return False
        return bot.state.restore_futrend_owned_claim(sym, expected_claim=current_claim,
            runtime_scope=runtime_scope(bot), if_absent=True)


def _restore_futures_basis_claims(bot, claim_rows, metadata, exchange_open, foreign_bases, *, snapshot_complete=True):
    """Restore an owned entry-basis or verified flat close claim."""
    from bot_utils.trade_state import add_position_if_absent
    from core.database import _base_symbol, get_connection, get_open_positions_db
    from core.symbol_locks import close_lock
    from trading.cross_close_evidence import (
        DISASTER_CLOSE_CHAIN, FIELD as cross_close_field, FLAT_CLOSE_INTENT, validate_flat_close_intent,
    )
    from trading.original_position_identity import MEXC_OBSERVATION_FIELD
    from trading.position_activity import MEXC_TERMINAL_REDUCTIONS
    from trading.position_cash_runtime import MEXC_CLOSE_CID_FIELD
    grouped = {}
    for claim in claim_rows:
        if isinstance(claim, dict):
            grouped.setdefault(_base_symbol(claim.get("symbol")), []).append(claim)
    for sym, records in grouped.items():
        if any(_futrend_owned_claim_requires_restore(bot, claim) for claim in records):
            if len(records) == 1 and sym not in foreign_bases:
                try:
                    _restore_futrend_owned_claim(bot, sym, records[0], exchange_open.get(sym),
                        snapshot_complete=snapshot_complete)
                except Exception:
                    pass  # The same owned generation stays deferred; no orphan fallback.
            continue
        info = metadata.get(sym, {})
        if not isinstance(info, dict):
            continue
        unpriced = info.get("entry_price_unverified") is True
        scoped_flat = (
            bot.BOT_NAME == "FUTURES" and info.get("verified_flat_pending_accounting") is True
            and isinstance(info.get("verified_flat_full_exit_v1"), dict)
        )
        scoped_cross_intent = False
        if FLAT_CLOSE_INTENT in info:
            from core.cross_bot import CrossBot

            if (bot.BOT_NAME != "CROSS" or bot.simulation is not False or len(records) != 1
                    or records[0].get("state") != "OPEN"
                    or snapshot_complete is not True or exchange_open.get(sym) is not None):
                continue
            claim = records[0]
            basis = {**info, "buy_time": claim.get("buy_time"),
                     "position_type": claim.get("position_type"), "amount": claim.get("amount")}
            try:
                validate_flat_close_intent(info[FLAT_CLOSE_INTENT], basis,
                                           symbol=sym, scope=CrossBot._cross_risk_scope(bot))
            except (TypeError, ValueError, OverflowError):
                continue
            scoped_cross_intent = True
        chain = info.get(DISASTER_CLOSE_CHAIN)
        if chain is not None:
            from core.cross_bot import CrossBot

            if bot.BOT_NAME != "CROSS" or bot.simulation is not False:
                continue
            try:
                if chain["scope"] != CrossBot._cross_risk_scope(bot):
                    continue
            except ValueError:
                continue
        scoped_cross_flat = isinstance(chain, dict) and chain.get("complete") is True
        if scoped_cross_flat:
            if (snapshot_complete is not True or exchange_open.get(sym) is not None
                    or info.get("verified_flat_pending_accounting") is not True):
                continue
            if info.get("accounting_pending") and info.get("accounting_pending_exchange_order_id") != chain["close_oid"]:
                continue
            single = info.get(cross_close_field)
            if single is not None and any(single[key] != chain[key] for key in ("scope", "close_cid", "close_oid")):
                continue
        scoped_mexc_flat = (bot.BOT_NAME in ("FUTURES", "CROSS")
            and snapshot_complete is True and exchange_open.get(sym) is None
            and getattr(getattr(bot, 'ex', None), 'id', None) == 'mexc'
            and MEXC_OBSERVATION_FIELD in info and order_id_text_or_none(info.get(MEXC_CLOSE_CID_FIELD))
            and order_id_text_or_none(info.get('pending_close_order_id'))
            and (not info.get('accounting_pending')
                 or info.get('pending_close_order_id') == info.get('accounting_pending_exchange_order_id')))
        scoped_mexc_remainder = (bot.BOT_NAME in ('FUTURES', 'CROSS') and snapshot_complete is True
            and getattr(getattr(bot, 'ex', None), 'id', None) == 'mexc'
            and MEXC_TERMINAL_REDUCTIONS in info and MEXC_OBSERVATION_FIELD in info
            and not info.get('accounting_pending') and not info.get('verified_flat_pending_accounting')
            and exchange_open.get(sym) is not None)
        carries_mexc_close = MEXC_TERMINAL_REDUCTIONS in info or MEXC_CLOSE_CID_FIELD in info
        if carries_mexc_close:
            restore_allowed = scoped_mexc_flat or scoped_mexc_remainder
        else:
            restore_allowed = (unpriced or scoped_flat or scoped_cross_intent
                               or (scoped_cross_flat and not info.get("accounting_pending")))
        if (len(records) != 1 or sym in foreign_bases or not restore_allowed
                or any(info.get(key) is True for key in (
                    "claim_release_pending", "claim_recovery_invalid", "partial_claim_recovery_invalid",
                ))
                or not _safe_identifier(info.get("entry_id"), max_length=64)
                or (unpriced and not order_id_text_or_none(info.get("futures_entry_client_order_id")))):
            continue
        claim = records[0]
        raw_side = claim.get("position_type")
        side = raw_side.strip().upper() if isinstance(raw_side, str) else None
        if side not in {"LONG", "SHORT"}:
            continue
        buy = _positive_float_or_none(claim.get("buy_price"))
        amount = _positive_float_or_none(claim.get("amount"))
        margin = _positive_float_or_none(claim.get("invested_usdt"))
        lev = _positive_float_or_none(claim.get("leverage"))
        _has_cs, cs = _durable_contract_size_evidence(info)
        opened = _safe_identifier(claim.get("buy_time"), max_length=64)
        if (None in (buy, amount, margin, lev, cs) or opened is None
                or _utc_datetime_or_none(opened) is None):
            continue
        if scoped_mexc_flat:
            from bot_utils.close_fragments import pending_close_values

            try:
                filled, price, _, order_id = pending_close_values(info)
            except ValueError:
                continue
            if not order_id or not math.isclose(filled, amount, rel_tol=1e-9, abs_tol=1e-12) or price <= 0:
                continue
            if info.get('verified_flat_pending_accounting') is not True:
                info = {**info, 'verified_flat_pending_accounting': True,
                        'verified_flat_at': now_utc().strftime('%Y-%m-%d %H:%M:%S')}
        position = exchange_open.get(sym)
        flat = info.get("verified_flat_pending_accounting") is True
        if flat:
            if position is not None or not snapshot_complete:
                continue
            remaining = 0.0
        else:
            if not isinstance(position, dict) or _position_side_or_none(position) != side:
                continue
            remaining = _position_contracts_abs(position)
            if remaining is None or remaining <= 0:
                continue
            if scoped_mexc_remainder:
                from trading.position_funding import _integer

                native = position.get('info')
                entry_observation = info[MEXC_OBSERVATION_FIELD]
                try:
                    native_side = _integer(native['positionType'], positive=True)
                    native_state = _integer(native['state'], positive=True)
                    pid = str(_integer(native['positionId'], positive=True))
                    native_remaining = _positive_float_or_none(native.get('holdVol'))
                except (KeyError, TypeError, ValueError, OverflowError):
                    continue
                if (native_side != (1 if side == 'LONG' else 2) or native_state not in (1, 2)
                        or pid != entry_observation['position_id'] or native.get('positionDrop') is True
                        or native.get('symbol') != entry_observation['native_symbol']
                        or native_remaining != remaining):
                    continue
            # Raw/WAL quantities are accounting bases; do not overwrite them
            # with a residual position or erase their sold slices on restart.
            has_raw = bool(info.get("entry_basis_pending_closes") or info.get("accounting_pending_partials")
                           or info.get("pending_close_filled_amount")
                           or scoped_mexc_remainder and info.get('partial_exit_observed_filled'))
            if has_raw:
                full_sold = _finite_float_or_none(info.get("pending_close_filled_amount", 0.0))
                if full_sold is not None and scoped_mexc_remainder:
                    full_sold += _nonnegative_float_or_none(info.get('partial_exit_observed_filled')) or 0.0
                if full_sold is None or not math.isclose(amount - full_sold, remaining, rel_tol=1e-9, abs_tol=1e-12):
                    continue
            else:
                amount = remaining
        restored = {
            "buy": buy, "highest": buy, "buy_time": opened,
            "amount": amount, "original_amount": info.get("original_amount", amount),
            "invested_usdt": margin, "leverage": lev, "position_type": side,
            "entry_contract_size": cs, "provisional": unpriced,
            **info, "entry_basis_remaining_amount": remaining,
        }
        try:
            with close_lock(sym, timeout=2.0, bot_name=bot.BOT_NAME) as acquired:
                if not acquired or bot.state.has(sym):
                    continue
                # The snapshot predates the symbol lock. A released, replaced,
                # or economically changed claim must not resurrect old state.
                current_claims = [
                    row for row in get_open_positions_db(bot.BOT_NAME)
                    if _base_symbol(row.get("symbol")) == sym
                ]
                if len(current_claims) != 1 or current_claims[0] != claim:
                    continue
                if scoped_cross_intent and get_connection().execute(
                    "SELECT 1 FROM trades WHERE entry_id=? LIMIT 1",
                    (info["entry_id"],),
                ).fetchone():
                    continue
                add_position_if_absent(bot.state, sym, restored)
        except Exception:
            continue


def _heal_futures_entry_price_basis(bot, sym: str, row: dict, *, already_locked: bool = False) -> bool:
    """Heal a generation's BUY basis from venue evidence, never its estimate.

    Flat positions still require the original entry receipt. Physical residual
    quantity is not enlarged, and unbooked close fragments remain durable.
    """
    if row.get("entry_price_unverified") is not True:
        return True
    from bot_utils.futures_order import (
        _exchange_id, _find_order_by_client_id, _order_request_conflicts,
        _order_client_id_matches, _order_from_recovery_trades,
        fetch_open_position,
    )
    from bot_utils.trade_state import update_many_if_current

    full = f"{sym}/USDT:USDT"
    side = str(row.get("position_type", "")).upper()
    if side not in {"LONG", "SHORT"}:
        return False
    _has_cs, cs = _durable_contract_size_evidence(row)
    lev = _positive_float_or_none(row.get("leverage"))
    amount = _finite_float_or_none(row.get("amount"))
    if cs is None or lev is None or amount is None or amount < 0:
        return False
    raw_closes = row.get("entry_basis_pending_closes", [])
    if type(raw_closes) is not list or len(raw_closes) > 1000:
        return False
    sold = 0.0
    close_ids = set()
    close_cids = set()
    for fragment in raw_closes:
        if type(fragment) is not dict:
            return False
        filled = _positive_float_or_none(fragment.get("filled"))
        if filled is None:
            return False
        close_id = order_id_text_or_none(fragment.get("order_id"))
        close_cid = order_id_text_or_none(fragment.get("client_order_id"))
        if not close_id or not close_cid or close_id in close_ids or close_cid in close_cids:
            return False
        close_ids.add(close_id)
        close_cids.add(close_cid)
        sold += filled
        if not math.isfinite(sold):
            return False
    cid = order_id_text_or_none(row.get("futures_entry_client_order_id"))
    oid = order_id_text_or_none(row.get("futures_entry_order_id"))
    order = None
    try:
        if oid and _recovery_call('service.try_consume_api_call', try_consume_api_call, ("entry_basis_fetch_order",), {'critical': True}):
            order = _recovery_leaf('exchange.fetch_order', _recovery_attr('resolve.host.ex', bot, 'ex').fetch_order, (oid, full,), {})
        if isinstance(order, dict) and str(order.get("status", "")).lower() in {"open", "new", "pending", "partially_filled"}:
            return False
        if (not isinstance(order, dict) or not (
            _actual_futures_entry_price(order)
        )) and cid:
            order = _recovery_call('service._find_order_by_client_id', _find_order_by_client_id, (_recovery_attr('resolve.host.ex', bot, 'ex'), full, cid,), {'expected_side': "buy" if side == "LONG" else "sell", 'expected_position_side': side.lower(), 'expected_reduce_only': False, 'exchange_id': _exchange_id(_recovery_attr('resolve.host.ex', bot, 'ex'))})
    except Exception:
        order = None
    if isinstance(order, dict) and str(order.get("status", "")).lower() in {"open", "new", "pending", "partially_filled"}:
        return False
    if not isinstance(order, dict) or not (
        _actual_futures_entry_price(order)
    ):
        try:
            if not (oid or cid) or not _recovery_call('service.try_consume_api_call', try_consume_api_call, ("entry_basis_fetch_trades",), {'critical': True}):
                raise ValueError("entry trade lookup lacks identity or budget")
            trades = _recovery_leaf('exchange.fetch_my_trades', _recovery_attr('resolve.host.ex', bot, 'ex').fetch_my_trades, (full,), {'limit': 200})
            if type(trades) is not list or len(trades) > 200:
                raise ValueError("invalid entry trade lookup")
            matching = []
            for trade in trades:
                if not isinstance(trade, dict):
                    continue
                info = trade.get("info") if isinstance(trade.get("info"), dict) else {}
                trade_oid = order_id_text_or_none(trade.get("order") or trade.get("orderId") or info.get("orderId"))
                if (oid and trade_oid == oid) or (cid and _recovery_call('service._order_client_id_matches', _order_client_id_matches, (trade, cid,), {})):
                    matching.append(trade)
            if matching:
                order = _recovery_call('service._order_from_recovery_trades', _order_from_recovery_trades, (matching, cid or "", full,), {'exchange_id': _exchange_id(_recovery_attr('resolve.host.ex', bot, 'ex'))})
        except Exception:
            pass
    entry = None
    original = None
    full_sold = _finite_float_or_none(row.get("pending_close_filled_amount", 0.0))
    if full_sold is None or full_sold < 0:
        return False
    quantity_unknown = (
        _finite_float_or_none(row.get("futures_entry_observed_amount")) == 0.0
    )
    if isinstance(order, dict) and not _recovery_call('service._order_request_conflicts', _order_request_conflicts, (order, full, "buy" if side == "LONG" else "sell", side.lower(), _exchange_id(_recovery_attr('resolve.host.ex', bot, 'ex')),), {'expected_reduce_only': False, 'allow_one_way_position_side': True, 'expected_client_id': cid}):
        actual_oid = order_id_text_or_none(order.get("id") or order.get("orderId"))
        if not oid or actual_oid == oid:
            original = _positive_float_or_none(order.get("filled"))
            entry = _actual_futures_entry_price(order)
    if entry is None or original is None:
        if quantity_unknown and (raw_closes or full_sold > 0):
            # A residual venue position cannot prove the original BUY quantity.
            return False
        try:
            position, unavailable = _recovery_call('service.fetch_open_position', fetch_open_position, (_recovery_attr('resolve.host.ex', bot, 'ex'), full,), {'expected_position_side': side, '_api_endpoint_prefix': "entry_basis_positions_", '_api_critical': True})
        except Exception:
            return False
        if unavailable or not isinstance(position, dict):
            return False
        contracts = _position_contracts_abs(position)
        if contracts is None or (not quantity_unknown and abs(contracts - amount) > max(1e-12, amount * 1e-9)):
            return False
        if quantity_unknown:
            amount = contracts
        entry = _positive_float_or_none(position.get("entryPrice")) or _positive_float_or_none(position.get("entry_price"))
        original = amount + sold
    if quantity_unknown and original is not None:
        requested = _positive_float_or_none(row.get("futures_entry_requested_amount"))
        if requested is None or original > requested + max(1e-12, requested * 1e-9):
            return False
        amount = original - sold
        if amount < 0 or full_sold > amount + max(1e-12, original * 1e-9):
            return False
    if entry is None or original is None or abs(original - amount - sold) > max(1e-12, original * 1e-9):
        return False
    margin = amount * cs * entry / lev
    if not math.isfinite(margin):
        return False
    try:
        from bot_utils import extract_or_estimate_futures_fee
        healed_fee = _finite_float_or_none(_recovery_call('service.extract_or_estimate_futures_fee', extract_or_estimate_futures_fee, (_recovery_attr('resolve.host.ex', bot, 'ex'), order or {}, full, entry,), {'amount': original, 'contract_size': cs}))
    except Exception:
        return False
    old_entry_fee = _finite_float_or_none(row.get("initial_entry_fee", 0.0))
    all_fees = _finite_float_or_none(row.get("fees_paid", 0.0))
    if healed_fee is None or old_entry_fee is None or all_fees is None:
        return False
    fields = {
        "buy": entry, "highest": entry, "last_price": entry,
        "invested_usdt": margin,
        "original_amount": original, "entry_contract_size": cs,
        "amount": amount,
        "futures_entry_observed_amount": original,
        "entry_price_unverified": False, "provisional": False,
        "initial_entry_fee": healed_fee,
        "fees_paid": all_fees - old_entry_fee + healed_fee,
    }
    if row.get("accounting_pending") is True:
        # Preserve the real SELL receipt, but invalidate calculations made with
        # the explicitly unverified BUY. Offline accounting rebuilds them.
        fields.update({
            "accounting_pending_profit_usdt": None,
            "accounting_pending_profit_pct": None,
            "accounting_pending_fees_usdt": None,
            "accounting_pending_mfe_pct": None,
            "accounting_pending_mae_pct": None,
            "accounting_pending_giveback_pct": None,
        })
    # Raw slices move atomically into the existing idempotent accounting WAL.
    # They never disappear merely because a price has become available.
    if raw_closes:
        from bot_utils.trade_state import normalize_pending_accounting_items
        pending = _recovery_call('service.normalize_pending_accounting_items', normalize_pending_accounting_items, (row.get("accounting_pending_partials"),), {})
        realized = _finite_float_or_none(row.get("partial_profit_realized", 0.0))
        entry_fee = healed_fee
        booked_funding = _finite_float_or_none(row.get("funding_booked_on_partials", 0.0))
        if None in (realized, entry_fee, booked_funding):
            return False
        for fragment in raw_closes:
            filled = _positive_float_or_none(fragment.get("filled"))
            price = _positive_float_or_none(fragment.get("price"))
            fee = _finite_float_or_none(fragment.get("fee"))
            funding = _finite_float_or_none(fragment.get("funding_total"))
            if (price is None or fee is None or funding is None
                    or fragment.get("funding_window_unverified") is True
                    or not order_id_text_or_none(fragment.get("order_id"))):
                return False
            portion = filled / original
            gross = filled * cs * (price - entry) * (1 if side == "LONG" else -1)
            funding_slice = funding * portion
            fees = entry_fee * portion + fee
            profit = round(gross - fees - funding_slice, 2)
            if not all(math.isfinite(v) for v in (profit, fees, funding_slice)):
                return False
            pending.append({
                "bot_name": bot.BOT_NAME, "mode_is_sim": False, "symbol": sym,
                "buy_price": entry, "sell_price": price,
                "buy_time": row.get("buy_time", ""), "sell_time": fragment.get("sell_time"),
                "profit_pct": (price / entry - 1) * 100 * (1 if side == "LONG" else -1),
                "profit_usdt": profit, "invested_usdt": filled * cs * entry / lev,
                "reason": fragment.get("reason", "Partial Take-Profit"),
                "is_futures": True, "position_type": side, "leverage": lev,
                "funding_paid": funding_slice, "is_partial": True, "fees_usdt": fees,
                "exchange_order_id": fragment["order_id"], "entry_id": row.get("entry_id"),
            })
            realized += profit
            booked_funding += funding_slice
            fields["fees_paid"] += fee
        fields.update({
            "entry_basis_pending_closes": [], "accounting_pending_partials": pending,
            "partial_profit_realized": realized,
            "funding_booked_on_partials": booked_funding,
            "funding_booked_on_partials_known": True,
        })
    try:
        from core.symbol_locks import close_lock
        from contextlib import nullcontext
        lock = nullcontext(True) if already_locked else _recovery_context(close_lock, (sym,), {'timeout': 0.0, 'bot_name': bot.BOT_NAME}, role='core.symbol_locks.close_lock')
        with lock as acquired:
            if not acquired:
                return False
            current = _recovery_call('state.get', _recovery_attr('resolve.host.state', bot, 'state').get, (sym,), {})
            if not _recovery_call('service.strict_order_snapshot_equal', strict_order_snapshot_equal, (current, row,), {}):
                return False
            return _recovery_call(
                'service.update_many_if_current', update_many_if_current,
                (_recovery_attr('resolve.host.state', bot, 'state'), sym, fields, current),
                {'require_unchanged_row': True},
            ) is True
    except Exception:
        return False


def _durable_contract_size_evidence(
    row: dict,
) -> tuple[bool, float | None]:
    stored = [
        row.get(key)
        for key in ("entry_contract_size", "contract_size")
        if key in row and row.get(key) is not None
    ]
    if not stored:
        return False, None
    validated = []
    for candidate in stored:
        value = _positive_float_or_none(candidate)
        if value is None:
            return True, None
        validated.append(value)
    if any(
        not math.isclose(value, validated[0], rel_tol=1e-12)
        for value in validated[1:]
    ):
        return True, None
    return True, validated[0]


def _positive_abs_float_or_none(value) -> float | None:
    parsed = _finite_float_or_none(value)
    if parsed is None:
        return None
    parsed = abs(parsed)
    return parsed if parsed > 0 else None


def _position_signed_contracts_or_none(position: dict | None) -> float | None:
    if not isinstance(position, dict):
        return None
    contracts = _position_contracts_abs(position)
    if contracts is None or contracts == 0.0:
        return contracts
    for key in ("contracts", "size"):
        if key not in position or position.get(key) is None:
            continue
        parsed = _finite_float_or_none(position.get(key))
        if parsed is None:
            return None
        if parsed != 0:
            return -contracts if parsed < 0.0 else contracts
    return 0.0


def _position_contracts_or_none(position: dict | None) -> float | None:
    signed = _position_signed_contracts_or_none(position)
    if signed is None:
        return None
    contracts = abs(signed)
    return contracts if contracts > 0 else 0.0


def _position_side_or_none(position: dict | None) -> str | None:
    side, contradictory = position_row_side(position)
    if contradictory or not side:
        return None
    return side.upper()


def _position_entry_order_id_or_none(position: dict | None) -> str | None:
    """Return a conflict-free venue-provided entry-order identity."""
    if not isinstance(position, dict):
        return None
    info = position.get("info")
    sources = (position, info if isinstance(info, dict) else {})
    aliases = ("entryOrderId", "entry_order_id", "openOrderId", "open_order_id")
    found: set[str] = set()
    for source in sources:
        for key in aliases:
            if key not in source or source.get(key) is None:
                continue
            order_id = _safe_identifier(source.get(key), max_length=128)
            if order_id is None:
                return None
            found.add(order_id)
    return next(iter(found)) if len(found) == 1 else None


def _side_conflict_details(
    local_side,
    exchange_side,
) -> tuple[str, str]:
    if local_side not in ("LONG", "SHORT"):
        return "", ""
    if exchange_side not in ("LONG", "SHORT"):
        return (
            f"exchange_side_unavailable:{local_side}",
            f"side unavailable local={local_side}",
        )
    if local_side != exchange_side:
        return (
            f"exchange_side_mismatch:{local_side}:{exchange_side}",
            f"side mismatch local={local_side}, exchange={exchange_side}",
        )
    return "", ""


def _nonnegative_float_or_none(value) -> float | None:
    parsed = _finite_float_or_none(value)
    return parsed if parsed is not None and parsed >= 0 else None


def _is_true_bool(value) -> bool:
    return value is True


def _offline_accounting_retry_due(
    row: dict,
    *,
    now_epoch: float | None = None,
) -> bool:
    if not isinstance(row, dict):
        return True
    retry_at = _finite_float_or_none(
        row.get("accounting_retry_next_at")
    )
    if retry_at is None:
        return True
    current = _finite_float_or_none(
        _recovery_leaf('source.time_time', time.time, (), {}) if now_epoch is None else now_epoch
    )
    if current is None:
        return True
    # Persisted deadlines are bounded by the writer's maximum backoff.  A
    # farther future value can only come from clock rollback or corrupt state;
    # never let it suppress idempotent accounting recovery indefinitely.
    if retry_at > current + _OFFLINE_ACCOUNTING_RETRY_MAX_SEC:
        return True
    return current >= retry_at


def _defer_offline_accounting_retry(
    bot, sym: str, row: dict, *, expected_fields=None, funding_scope_conflict=None,
) -> float:
    from bot_utils.trade_state import update_many_if_current

    attempts_raw = row.get("accounting_retry_attempts", 0)
    try:
        attempts = max(0, int(attempts_raw)) + 1
    except (TypeError, ValueError, OverflowError):
        attempts = 1
    delay = min(
        _OFFLINE_ACCOUNTING_RETRY_MAX_SEC,
        _OFFLINE_ACCOUNTING_RETRY_BASE_SEC * (2 ** min(attempts - 1, 8)),
    )
    retry_at = _recovery_leaf('source.time_time', time.time, (), {}) + delay
    try:
        if expected_fields is None:
            expected_fields = {"buy_time": row["buy_time"]} if row.get("buy_time") else {}
            if row.get("position_type") in ("LONG", "SHORT"):
                expected_fields["position_type"] = row["position_type"]
        guarded = {"expected_fields": expected_fields} if expected_fields else {}
        fields = {"accounting_retry_attempts": attempts, "accounting_retry_next_at": retry_at}
        if funding_scope_conflict is not None:
            binding = funding_scope_conflict['binding']
            fields.update(
                accounting_pending_funding_unverified=True,
                accounting_pending_funding_evidence=funding_scope_conflict,
                accounting_pending_sell_time=binding['sell_time'],
                accounting_pending_funding_paid=funding_scope_conflict['booked_cost_usdt'],
                accounting_pending_mode_is_sim=False,
            )
            if binding['exchange_order_id'] is not None:
                fields['accounting_pending_exchange_order_id'] = binding['exchange_order_id']
        _recovery_call('service.update_many_if_current', update_many_if_current,
            (_recovery_attr('resolve.host.state', bot, 'state'), sym, fields, row,), guarded)
    except Exception:
        pass
    return delay


def _persist_offline_accounting_replay(
    state, sym: str, row: dict, fields: dict,
) -> bool:
    getter = _recovery_attr('resolve.state.get', state, "get", None)
    buy_time = row.get("buy_time")
    position_type = row.get("position_type")
    expected = {"buy_time": buy_time} if buy_time else {}
    if position_type in ("LONG", "SHORT"):
        expected["position_type"] = position_type
    guarded = {"expected_fields": expected} if expected else {}
    if buy_time and "cross_disaster_close_chain_v1" in row:
        from trading.cross_close_evidence import disaster_close_replay_fields

        guarded["expected_fields"].update(disaster_close_replay_fields(row))
    if callable(getter):
        from bot_utils.trade_state import (
            same_position_generation,
            update_many_if_current,
        )

        current = _recovery_call('state.get', getter, (sym,), {})
        if (not isinstance(current, dict) or current.get("buy_time") != buy_time
                or current.get("position_type") != position_type):
            return False
        if not _recovery_call('service.same_position_generation', same_position_generation, (current, row,), {}) and current != row:
            return False
        import sys
        cross_capture = sys.modules.get('trading.original_cross_state_capture')
        if cross_capture is not None and cross_capture.original_cross_state_capture_active_for(state):
            replay = cross_capture.invoke_original_cross_state_replay_update
        else:
            from trading.original_futures_state_capture import invoke_original_futures_state_replay_update
            replay = invoke_original_futures_state_replay_update
        if not replay(update_many_if_current, state, sym, fields, row, **guarded):
            return False
        current = _recovery_call('state.get', getter, (sym,), {})
        if (not isinstance(current, dict) or current.get("buy_time") != buy_time
                or current.get("position_type") != position_type):
            return False
        if not _recovery_call('service.same_position_generation', same_position_generation, (current, row,), {}) and current != {
            **row,
            **fields,
        }:
            return False
        return all(
            key in current and current[key] == value
            for key, value in fields.items()
        )
    result = _recovery_call('state.update_many', state.update_many, (sym, fields,), {})
    return result is None or result is True


def _safe_identifier(value, *, max_length: int) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if (
        not text
        or len(text) > max_length
        or any(ord(char) < 32 for char in text)
    ):
        return None
    return text


def _base_symbol(value) -> str:
    if not isinstance(value, str):
        return ""
    text = value.strip().upper()
    return text.split("/")[0].split(":")[0]


def _utc_datetime_or_none(value) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    try:
        return parsed.astimezone(timezone.utc)
    except (OverflowError, ValueError):
        return None


def _validated_entry_sizing_recovery(
    metadata: dict,
    intent: dict | None,
    *,
    bot_name: str,
    base: str,
    side: str,
    contracts: float,
    entry_price: float,
    current_time: datetime,
    require_settlement_safe: bool = True,
) -> dict | None:
    """Bind pre-state crash sizing evidence to one fresh finalized entry."""
    if not (
        metadata.get("entry_sizing_recovery_pending") is True
        or metadata.get("oversize_rollback_pending") is True
    ):
        return None
    if not isinstance(intent, dict):
        return None
    entry_id = _safe_identifier(metadata.get("entry_id"), max_length=64)
    if entry_id is None or _safe_identifier(
        intent.get("intent_id"), max_length=64
    ) != entry_id:
        return None
    if str(intent.get("bot_name") or "").strip() != str(bot_name).strip():
        return None
    if str(intent.get("mode") or "").strip().upper() != "LIVE":
        return None
    if _base_symbol(intent.get("symbol")) != _base_symbol(base):
        return None
    if str(intent.get("direction") or "").strip().upper() != side:
        return None
    if metadata.get("entry_claim_position_type") != side:
        return None
    if str(intent.get("status") or "").strip().upper() != "FINALIZED":
        return None
    if _safe_identifier(
        intent.get("exchange_order_id"), max_length=128
    ) is None:
        return None

    filled_amount = _positive_float_or_none(intent.get("filled_amount"))
    filled_notional = _positive_float_or_none(intent.get("filled_notional"))
    contract_size = _positive_float_or_none(
        metadata.get("entry_contract_size")
    )
    intended = _positive_float_or_none(
        metadata.get("entry_intended_notional")
    )
    ceiling = _positive_float_or_none(
        metadata.get("entry_oversize_notional_ceiling")
    )
    if None in (
        filled_amount,
        filled_notional,
        contract_size,
        intended,
        ceiling,
    ):
        return None
    if not math.isclose(
        float(filled_amount), contracts, rel_tol=1e-6, abs_tol=1e-9
    ):
        return None
    actual_notional = contracts * float(contract_size) * entry_price
    if not math.isfinite(actual_notional) or actual_notional <= 0.0:
        return None
    if not math.isclose(
        float(filled_notional), actual_notional, rel_tol=0.01, abs_tol=1e-6
    ):
        return None

    claim_opened = _utc_datetime_or_none(metadata.get("entry_claim_opened_at"))
    intent_created = _utc_datetime_or_none(intent.get("created_at"))
    intent_updated = _utc_datetime_or_none(intent.get("updated_at"))
    if None in (claim_opened, intent_created, intent_updated):
        return None
    if abs((intent_created - claim_opened).total_seconds()) > 120.0:
        return None
    if intent_updated < intent_created:
        return None
    # The journal bounds the fill between creation and final update.  If that
    # uncertainty interval crosses an 8-hour funding settlement, neither edge
    # is a safe accounting start time; require manual/venue-history recovery.
    funding_period_seconds = 8 * 60 * 60
    funding_window_unverified = (
        int(intent_created.timestamp()) // funding_period_seconds
        != int(intent_updated.timestamp()) // funding_period_seconds
    )
    if require_settlement_safe and funding_window_unverified:
        return None
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=timezone.utc)
    current_time = current_time.astimezone(timezone.utc)
    age_seconds = (current_time - intent_updated).total_seconds()
    if age_seconds < -300.0 or age_seconds > 1800.0:
        return None

    fee = _nonnegative_float_or_none(intent.get("fee_usdt"))
    if fee is None:
        return None
    if fee == 0.0:
        fee = round(actual_notional * FUTURES_DEFAULT_TAKER_FEE, 6)
    return {
        "actual_notional": actual_notional,
        "buy_time": intent_created.strftime("%Y-%m-%d %H:%M:%S"),
        "contract_size": float(contract_size),
        "intended_notional": float(intended),
        "notional_ceiling": float(ceiling),
        "entry_fee": fee,
        "funding_window_unverified": funding_window_unverified,
        "oversized": (
            actual_notional / max(float(intended), 1e-9) > 2.0
            or float(intended) > float(ceiling)
        ),
    }


def _trade_evidence_sources(t: dict) -> tuple[dict, ...]:
    if not isinstance(t, dict):
        return ()
    raw_info = t.get("info")
    if isinstance(raw_info, dict):
        return t, raw_info
    return (t,)


def _trade_reduce_only_evidence(t: dict) -> tuple[bool | None, bool]:
    """Return ``(value, valid)`` for conflict-aware reduce-only evidence."""
    values = []
    for source in _trade_evidence_sources(t):
        for key in ("reduceOnly", "reduce_only"):
            if key not in source:
                continue
            raw = source.get(key)
            if raw is None or (isinstance(raw, str) and not raw.strip()):
                continue
            if isinstance(raw, bool):
                parsed = raw
            elif isinstance(raw, int) and raw in (0, 1):
                parsed = bool(raw)
            elif isinstance(raw, str):
                normalized = raw.strip().lower()
                if normalized in {"1", "true", "yes"}:
                    parsed = True
                elif normalized in {"0", "false", "no"}:
                    parsed = False
                else:
                    return None, False
            else:
                return None, False
            values.append(parsed)
    if not values:
        return None, True
    if any(value != values[0] for value in values[1:]):
        return None, False
    return values[0], True


def _trade_position_leg_evidence(t: dict) -> tuple[str | None, bool]:
    """Return an explicit LONG/SHORT leg without trusting conflicting aliases."""
    legs = []
    for source in _trade_evidence_sources(t):
        for key in ("positionSide", "posSide", "holdSide"):
            if key not in source:
                continue
            raw = source.get(key)
            if raw is None or (isinstance(raw, str) and not raw.strip()):
                continue
            if not isinstance(raw, str):
                return None, False
            normalized = raw.strip().upper().replace("-", "_")
            if normalized in {"LONG", "SHORT"}:
                legs.append(normalized)
            elif normalized not in {"BOTH", "NET", "ONEWAY", "ONE_WAY"}:
                return None, False
    if not legs:
        return None, True
    if any(leg != legs[0] for leg in legs[1:]):
        return None, False
    return legs[0], True


def _is_reduce_only_trade(t: dict) -> bool:
    reduce_only, valid = _trade_reduce_only_evidence(t)
    return valid and reduce_only is True


def _reconcile_hedge_mode_or_none(bot) -> bool | None:
    getter = _recovery_attr('resolve.host.C', bot, "C", None)
    if not callable(getter):
        return False
    try:
        raw = _recovery_call('host.C', getter, ("HEDGE_MODE", False,), {})
    except Exception:
        return None
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, int) and raw in (0, 1):
        return bool(raw)
    if isinstance(raw, str):
        normalized = raw.strip().lower()
        if normalized in {"1", "true", "yes", "on"}:
            return True
        if normalized in {"0", "false", "no", "off"}:
            return False
    return None


def _normalized_margin_mode_or_none(value) -> str | None:
    if not isinstance(value, str):
        return None
    normalized = value.strip().lower()
    return normalized if normalized in {"isolated", "cross"} else None


def _position_margin_mode_evidence(
    position: dict,
) -> tuple[str | None, bool]:
    if not isinstance(position, dict):
        return None, False
    info = position.get("info")
    info = info if isinstance(info, dict) else {}
    observed = []
    for source, key in (
        (position, "marginMode"),
        (info, "marginMode"),
        (info, "marginType"),
    ):
        if key not in source:
            continue
        raw = source.get(key)
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            continue
        normalized = _normalized_margin_mode_or_none(raw)
        if normalized is None:
            return None, False
        observed.append(normalized)
    if not observed:
        return None, True
    if any(value != observed[0] for value in observed[1:]):
        return None, False
    return observed[0], True


def _mexc_private_trade_action(t: dict):
    """Documented native 1..4 action plus the pinned CCXT 4.5.64 projection.

    That adapter maps native 2 to unified 'sell', although native 2 is a
    SHORT close/buy. Recognize this exact projection, not arbitrary aliases.
    """
    info = t.get('info') if isinstance(t, dict) else None
    if not isinstance(info, dict) or info.get('side') is None:
        return None, True
    raw = info['side']
    if isinstance(raw, str) and not raw.strip():
        return None, True
    if isinstance(raw, str) and raw.strip().lower() in ('buy', 'sell', 'long', 'short'):
        return None, True  # Historical semantic aliases keep their old checks.
    if type(raw) is int:
        code = str(raw) if raw in (1, 2, 3, 4) else ''
    elif type(raw) is str:
        code = raw.strip() if raw.strip() in ('1', '2', '3', '4') else ''
    else:
        return None, False
    action = _mexc_contract_action(code)
    unified = t.get('side')
    if action is None or type(unified) is not str:
        return None, False
    normalized = unified.strip().lower()
    semantic = ('buy', 'long') if action[0] == 'buy' else ('sell', 'short')
    consistent = normalized in semantic or normalized == code
    pinned_short_close = code == '2' and normalized == 'sell'
    return (action, True) if consistent or pinned_short_close else (None, False)


def _trade_side(t: dict, exchange_id: str = "") -> str:
    if not isinstance(t, dict):
        return ""
    if exchange_id == 'mexc':
        action, valid = _mexc_private_trade_action(t)
        if not valid:
            return ''
        if action is not None:
            return action[0]
    raw_info = t.get("info")
    info = raw_info if isinstance(raw_info, dict) else {}
    sides = []
    for source in (t, info):
        raw = source.get("side")
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            continue
        if not isinstance(raw, str):
            return ""
        normalized = raw.strip().lower()
        # MEXC contract deals retain a raw 1..4 action code in ``info``
        # alongside CCXT's unified buy/sell value.
        mexc_action = (
            _mexc_contract_action(normalized)
            if exchange_id == "mexc"
            else None
        )
        if normalized in {"buy", "long"} or (
            mexc_action is not None and mexc_action[0] == "buy"
        ):
            sides.append("buy")
        elif normalized in {"sell", "short"} or (
            mexc_action is not None and mexc_action[0] == "sell"
        ):
            sides.append("sell")
        else:
            return ""
    if not sides or any(side != sides[0] for side in sides[1:]):
        return ""
    return sides[0]


def _is_close_trade_for_position(
    t: dict,
    pos_type: str | None,
    *,
    hedge_mode: bool = False,
    exchange_id: str = "",
) -> bool:
    side = _trade_side(t, exchange_id)
    ptype = str(pos_type or "").upper()
    reduce_only, reduce_valid = _trade_reduce_only_evidence(t)
    position_leg, leg_valid = _trade_position_leg_evidence(t)
    if not reduce_valid or not leg_valid:
        return False
    if exchange_id == 'mexc':
        action, valid = _mexc_private_trade_action(t)
        if not valid:
            return False
        if action is not None:
            native_side, native_leg, native_reduce = action
            if (native_reduce is not True
                    or ptype in ('LONG', 'SHORT') and native_leg.upper() != ptype
                    or position_leg is not None and position_leg != native_leg.upper()
                    or reduce_only is not None and reduce_only != native_reduce):
                return False
            if ptype not in ('LONG', 'SHORT'):
                return reduce_only is True
            return side == native_side
    if ptype not in {"LONG", "SHORT"}:
        return reduce_only is True
    if position_leg is not None and position_leg != ptype:
        return False
    if hedge_mode:
        if reduce_only is not True and position_leg != ptype:
            return False
    if ptype == "LONG":
        return side in {"sell", "short"}
    return side in {"buy", "long"}


def _trade_amount(t: dict) -> float:
    amount = _finite_float_or_none(t.get("amount"))
    if amount is None:
        return 0.0
    return amount if amount > 0 else 0.0


def _trade_fee_usdt(t: dict) -> float:
    fee, _known = _trade_fee_usdt_known(t)
    return fee


def _trade_fee_usdt_known(t: dict) -> tuple[float, bool]:
    fee = t.get("fee") or {}
    if not isinstance(fee, dict):
        return 0.0, False
    cost = _finite_float_or_none(fee.get("cost"))
    if cost is None:
        return 0.0, False
    currency = str(fee.get("currency", "") if isinstance(fee, dict) else "").upper()
    if currency not in {"USDT", "USD"}:
        return 0.0, False
    return cost, True


def _trade_price(t: dict) -> float:
    price = _finite_float_or_none(t.get("price"))
    if price is None:
        return 0.0
    return price if price > 0 else 0.0


def _estimate_futures_close_fee_usdt(
    amount: float,
    contract_size: float,
    close_price: float,
    fee_rate: float,
) -> float:
    amt = _finite_float_or_none(amount)
    cs = _finite_float_or_none(contract_size)
    price = _finite_float_or_none(close_price)
    rate = _finite_float_or_none(fee_rate)
    if amt is None or cs is None or price is None or rate is None:
        return 0.0
    if not all(v >= 0 for v in (amt, cs, price, rate)):
        return 0.0
    try:
        fee = amt * cs * price * rate
    except OverflowError:
        return 0.0
    return fee if math.isfinite(fee) else 0.0


def _entry_trade_boundary_ms(buy_time: str) -> int | None:
    """Earliest trade millisecond provably after a second-resolution entry."""
    if not isinstance(buy_time, str):
        return None
    try:
        opened = datetime.strptime(buy_time, "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc
        )
    except ValueError:
        return None
    if opened.strftime("%Y-%m-%d %H:%M:%S") != buy_time:
        return None
    try:
        return int(opened.timestamp() * 1000) + 1000
    except (OSError, OverflowError, ValueError):
        return None


def _iso_timestamp_ms_or_none(value) -> float | None:
    if not isinstance(value, str) or not value:
        return None
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    try:
        timestamp_ms = parsed.astimezone(timezone.utc).timestamp() * 1000.0
    except (OSError, OverflowError, ValueError):
        return None
    return timestamp_ms if math.isfinite(timestamp_ms) and timestamp_ms > 0 else None


def _trade_timestamp_ms_or_none(trade: dict) -> float | None:
    raw_timestamp = trade.get("timestamp")
    raw_datetime = trade.get("datetime")
    timestamp_ms = None
    if raw_timestamp is not None:
        timestamp_ms = _finite_float_or_none(raw_timestamp)
        if timestamp_ms is None or timestamp_ms <= 0:
            return None
        try:
            datetime.fromtimestamp(timestamp_ms / 1000.0, tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return None
    datetime_ms = None
    if raw_datetime is not None:
        datetime_ms = _iso_timestamp_ms_or_none(raw_datetime)
        if datetime_ms is None:
            return None
    if timestamp_ms is None:
        return datetime_ms
    if datetime_ms is not None and not math.isclose(
        timestamp_ms, datetime_ms, rel_tol=0.0, abs_tol=1.0
    ):
        return None
    return timestamp_ms


def _offline_trade_future_ceiling_ms() -> int | None:
    try:
        current = _recovery_leaf('source.now_utc', now_utc, (), {})
        if current.tzinfo is None:
            return None
        milliseconds = int(
            current.astimezone(timezone.utc).timestamp() * 1000
        )
    except (AttributeError, OSError, OverflowError, TypeError, ValueError):
        return None
    return milliseconds + 60_000 if milliseconds > 0 else None


def _bound_close_trade_order(trade, order_id, client_id):
    from bot_utils.futures_order import _explicit_client_order_ids

    info = trade.get("info")
    info = info if isinstance(info, dict) else {}
    order_ids = {
        value for value in (
            order_id_text_or_none(trade.get("order")),
            *(order_id_text_or_none(source.get(key)) for source in (trade, info)
              for key in ("orderId", "order_id", "orderID", "ordId")),
        ) if value is not None
    }
    client_ids = _explicit_client_order_ids(trade)
    matches_order = order_id is not None and order_id in order_ids
    matches_client = client_id is not None and client_id in client_ids
    if not (matches_order or matches_client):
        return None
    if (len(order_ids) != 1 or (order_id is not None and not matches_order)
            or (client_ids and (len(client_ids) != 1 or (client_id is not None and not matches_client)))):
        raise ValueError("conflicting frozen close history order identity")
    fill_id = order_id_text_or_none(trade.get("id"))
    native_fill_ids = {
        value for key in ("id", "tradeId", "trade_id", "execId")
        if (value := order_id_text_or_none(info.get(key))) is not None
    }
    if fill_id is None or (native_fill_ids and native_fill_ids != {fill_id}):
        raise ValueError("conflicting frozen close history fill identity")
    return next(iter(order_ids))


def _matches_cross_frozen_fragment(trades, target, position_side, hedge_mode, fragment):
    """Prove the durable partial and the entire close from one bounded history."""
    from fractions import Fraction

    anchor_id, anchor_amount, anchor_price, anchor_fee = fragment
    total = anchored = Fraction(0)
    anchor_notional = 0.0
    matched_fee = 0.0
    for _timestamp, trade in trades:
        info = trade.get("info")
        if (not isinstance(info, dict) or info.get("tradeSide") != "close"
                or _trade_reduce_only_evidence(trade)[0] is False
                or not _is_close_trade_for_position(
                    trade, position_side, hedge_mode=hedge_mode, exchange_id="bitget")):
            return False
        venue_id = order_id_text_or_none(trade.get("order"))
        if venue_id is None or _bound_close_trade_order(trade, venue_id, None) != venue_id:
            return False
        amount, price = _trade_amount(trade), _trade_price(trade)
        fee, fee_known = _trade_fee_usdt_known(trade)
        if amount <= 0 or price <= 0 or not fee_known:
            return False
        quantity = Fraction(str(amount))
        total += quantity
        if venue_id == anchor_id:
            anchored += quantity
            anchor_notional += amount * price
            matched_fee += fee
    return (total == Fraction(str(target))
            and anchored == Fraction(str(anchor_amount))
            and math.isclose(anchor_notional, anchor_amount * anchor_price, rel_tol=1e-9, abs_tol=1e-12)
            and math.isclose(matched_fee, anchor_fee, rel_tol=1e-9, abs_tol=1e-12))


def _aggregate_futures_reduce_trades(bot, symbol_full: str,
                                     target_contracts: float,
                                     pos_type: str | None,
                                     buy_time: str, *, state_row=None,
                                     allocation_id=None, with_allocations=False,
                                     history_through_ms=None, frozen_order=None,
                                     cross_frozen_fragment=None):
    # Legacy callers retain their three-tuple. Writers explicitly request the
    # original selector's actual allocation ledger, never a recomputation.
    ledger = None
    selected = []
    def finish(price, fee, source):
        if not with_allocations:
            return price, fee, source
        if price <= 0 or ledger is None or not selected:
            return 0.0, 0.0, source, None
        try:
            from trading.futures_reduce_fill_ledger import allocate_selected
            updated = allocate_selected(ledger, selected, consumer_id=allocation_id)
        except (TypeError, ValueError, OverflowError):
            return 0.0, 0.0, 'unavailable', None
        return price, fee, source, updated
    if state_row is not None:
        try:
            from trading.futures_reduce_fill_ledger import original_ledger
            ledger = original_ledger(bot, symbol_full, state_row)
            if ledger['position_type'] != str(pos_type or '').upper() or ledger['buy_time'] != buy_time:
                raise ValueError('selector arguments differ from ledger generation/side')
        except (TypeError, ValueError, OverflowError, AttributeError):
            return finish(0.0, 0.0, 'unavailable')
    elif with_allocations:
        return finish(0.0, 0.0, 'unavailable')
    try:
        target = max(0.0, float(target_contracts or 0.0))
    except (TypeError, ValueError, OverflowError):
        target = 0.0
    if target >= float("inf"):
        target = 0.0
    boundary_ms = _entry_trade_boundary_ms(buy_time)
    future_ceiling_ms = _recovery_call('service._offline_trade_future_ceiling_ms', _offline_trade_future_ceiling_ms, (), {})
    if (
        target <= 0
        or boundary_ms is None
        or future_ceiling_ms is None
        or not hasattr(_recovery_attr('resolve.host.ex', bot, 'ex'), "fetch_my_trades")
    ):
        return finish(0.0, 0.0, "unavailable")
    hedge_mode = _recovery_call('service._reconcile_hedge_mode_or_none', _reconcile_hedge_mode_or_none, (bot,), {})
    if hedge_mode is None:
        return finish(0.0, 0.0, "unavailable")
    exchange_id = str(getattr(_recovery_attr('resolve.host.ex', bot, 'ex'), "id", "") or "").strip().lower()
    history_limit = 50
    history_request = {"limit": history_limit}
    if cross_frozen_fragment is not None:
        if (exchange_id != "bitget" or type(history_through_ms) is not int
                or not boundary_ms <= history_through_ms <= future_ceiling_ms
                or frozen_order is not None or ledger is None):
            return finish(0.0, 0.0, "unavailable")
        history_request.update(since=boundary_ms, params={"until": history_through_ms})
    try:
        api_reservation = _recovery_call('service.try_consume_api_call', try_consume_api_call, ("futures_reconcile_fetch_my_trades",), {'return_reservation': True})
        if not api_reservation:
            return finish(0.0, 0.0, "budget_unavailable")
    except Exception:
        return finish(0.0, 0.0, "budget_unavailable")

    def _record_fetch_error() -> None:
        if not isinstance(api_reservation, ApiCallReservation):
            return
        try:
            _recovery_call('service.record_api_error', record_api_error, ("futures_reconcile_fetch_my_trades", api_reservation,), {})
        except Exception:
            pass

    try:
        trades = _recovery_leaf('exchange.fetch_my_trades', _recovery_attr('resolve.host.ex', bot, 'ex').fetch_my_trades, (symbol_full,), history_request)
    except Exception:
        _record_fetch_error()
        return finish(0.0, 0.0, "unavailable")
    if not isinstance(trades, list):
        _record_fetch_error()
        return finish(0.0, 0.0, "unavailable")
    eligible_trades = []
    seen_trade_ids: dict[str, dict] = {}
    unidentified_trades: list[dict] = []
    rejected_side_evidence: dict | None = None
    for trade in trades:
        if not isinstance(trade, dict):
            _record_fetch_error()
            return finish(0.0, 0.0, "unavailable")
        if not explicit_trade_symbol_matches(trade, symbol_full):
            _record_fetch_error()
            return finish(0.0, 0.0, "unavailable")
        raw_trade_id = trade.get("id")
        if raw_trade_id is not None:
            trade_id = order_id_text_or_none(raw_trade_id)
            if trade_id is None:
                _record_fetch_error()
                return finish(0.0, 0.0, "unavailable")
            previous_trade = seen_trade_ids.get(trade_id)
            if previous_trade is not None:
                if not _recovery_call('service.strict_order_snapshot_equal', strict_order_snapshot_equal, (previous_trade, trade,), {}):
                    _record_fetch_error()
                    return finish(0.0, 0.0, "unavailable")
                continue
            seen_trade_ids[trade_id] = trade
        else:
            if any(
                _recovery_call('service.strict_order_snapshot_equal', strict_order_snapshot_equal, (previous_trade, trade,), {})
                for previous_trade in unidentified_trades
            ):
                _record_fetch_error()
                return finish(0.0, 0.0, "unavailable")
            unidentified_trades.append(trade)
        timestamp_ms = _trade_timestamp_ms_or_none(trade)
        if timestamp_ms is None and (cross_frozen_fragment is not None or _is_close_trade_for_position(
            trade,
            pos_type,
            hedge_mode=hedge_mode,
            exchange_id=exchange_id,
        )):
            _record_fetch_error()
            return finish(0.0, 0.0, "unavailable")
        if timestamp_ms is not None and timestamp_ms > future_ceiling_ms:
            _record_fetch_error()
            return finish(0.0, 0.0, "unavailable")
        if timestamp_ms is None or timestamp_ms < boundary_ms:
            continue
        if history_through_ms is not None and timestamp_ms > history_through_ms:
            continue
        if (
            rejected_side_evidence is None
            and (not _trade_side(trade, exchange_id)
                or exchange_id == 'mexc' and _mexc_private_trade_action(trade)[0] is not None
                    and _mexc_private_trade_action(trade)[0][1].upper() != str(pos_type or '').upper())
        ):
            info = trade.get("info")
            info = info if isinstance(info, dict) else {}
            rejected_side_evidence = {
                "bot_name": str(getattr(bot, "BOT_NAME", "") or ""),
                "symbol": symbol_full,
                "exchange_id": exchange_id,
                "position_type": str(pos_type or "").upper(),
                "trade_id": order_id_text_or_none(trade.get("id")),
                "timestamp_ms": timestamp_ms,
                "unified_side": trade.get("side"),
                "raw_side": info.get("side"),
            }
        eligible_trades.append((timestamp_ms, trade))
    if cross_frozen_fragment is not None:
        try:
            if (len(trades) >= history_limit
                    or not _matches_cross_frozen_fragment(
                        eligible_trades, target, pos_type, hedge_mode, cross_frozen_fragment)):
                return finish(0.0, 0.0, "unavailable")
        except (TypeError, ValueError, OverflowError):
            return finish(0.0, 0.0, "unavailable")
    # Frozen reconstruction uses an exact prefix for its priced observation.
    eligible_trades.sort(key=lambda item: item[0], reverse=frozen_order is None)

    # All relevant deals are checked before any other deal may be allocated.
    if state_row is not None and 'futrend_original_order_coverage_v1' in state_row:
        try:
            from trading.futrend_original_order_coverage import validate_reserved_history_prepass
            close_trades=[(timestamp,trade,bool(_is_close_trade_for_position(
                trade,pos_type,hedge_mode=hedge_mode,exchange_id=exchange_id)))
                for timestamp,trade in eligible_trades]
            validate_reserved_history_prepass(bot,symbol_full,state_row,close_trades)
        except (TypeError,ValueError,OverflowError,AttributeError):
            return finish(0.0,0.0,'unavailable')

    qty = 0.0
    notional = 0.0
    fee_usdt = 0.0
    fees_known = True
    used_side_fallback = False
    frozen_venue_id = None
    priced_prefix_seen = frozen_order is None or frozen_order[2] == 0
    tolerance = max(1e-12, target * 1e-9)
    for _timestamp_ms, t in eligible_trades:
        is_reduce = cross_frozen_fragment is not None or _is_reduce_only_trade(t)
        if frozen_order is not None:
            order_id, client_id, _, _, start_ms = frozen_order
            try:
                found_order = _bound_close_trade_order(t, order_id, client_id)
            except ValueError:
                return finish(0.0, 0.0, "unavailable")
            if found_order is None:
                continue
            native_action, native_valid = (
                _mexc_private_trade_action(t) if exchange_id == "mexc" else (None, True)
            )
            if (not native_valid or not (is_reduce or (native_action and native_action[2] is True))
                    or _timestamp_ms < start_ms
                    or frozen_venue_id not in (None, found_order)):
                return finish(0.0, 0.0, "unavailable")
            frozen_venue_id = found_order
        if not _is_close_trade_for_position(
            t,
            pos_type,
            hedge_mode=hedge_mode,
            exchange_id=exchange_id,
        ):
            if frozen_order is not None:
                return finish(0.0, 0.0, "unavailable")
            continue
        if state_row is not None and 'futrend_original_order_coverage_v1' in state_row:
            try:
                from trading.futrend_original_order_coverage import history_order_is_reserved
                if history_order_is_reserved(bot, symbol_full, state_row, t):
                    continue
            except (TypeError, ValueError, OverflowError, AttributeError):
                return finish(0.0, 0.0, "unavailable")
        amt = _trade_amount(t)
        price = _trade_price(t)
        if amt <= 0 or price <= 0:
            _record_fetch_error()
            return finish(0.0, 0.0, "unavailable")
        trade_fee, fee_known = _trade_fee_usdt_known(t)
        available, selected_row = amt, None
        if ledger is not None:
            try:
                from trading.futures_reduce_fill_ledger import available_contracts
                available, selected_row = available_contracts(ledger, t,
                    identity=order_id_text_or_none(t.get('id')), contracts=amt, price=price,
                    timestamp_ms=_timestamp_ms, fee_usdt=trade_fee, fee_known=fee_known)
            except (TypeError, ValueError, OverflowError):
                return finish(0.0, 0.0, "unavailable")
        take = min(available, max(0.0, target - qty))
        if cross_frozen_fragment is not None and (selected_row is None or selected_row["allocations"]):
            return finish(0.0, 0.0, "unavailable")
        if frozen_order is not None or cross_frozen_fragment is not None:
            if (not math.isclose(available, amt, rel_tol=1e-9, abs_tol=1e-12)
                    or qty + amt > target + tolerance):
                return finish(0.0, 0.0, "unavailable")
            take = amt
        elif take <= 0:
            continue
        used_side_fallback = used_side_fallback or not is_reduce
        try:
            trade_notional = take * price
            fee_part = trade_fee * (take / amt)
        except (OverflowError, ZeroDivisionError):
            continue
        if not (math.isfinite(trade_notional) and math.isfinite(fee_part)):
            continue
        fees_known = fees_known and fee_known
        if selected_row is not None:
            selected.append((selected_row, take))
        qty += take
        notional += trade_notional
        fee_usdt += fee_part
        if not (
            math.isfinite(qty)
            and math.isfinite(notional)
            and math.isfinite(fee_usdt)
        ):
            return finish(0.0, 0.0, "unavailable")
        if not priced_prefix_seen:
            _, _, known_amount, known_notional, _ = frozen_order
            if math.isclose(qty, known_amount, rel_tol=1e-9, abs_tol=1e-12):
                if not math.isclose(notional, known_notional, rel_tol=1e-9, abs_tol=1e-12):
                    return finish(0.0, 0.0, "unavailable")
                priced_prefix_seen = True
            elif qty > known_amount + tolerance:
                return finish(0.0, 0.0, "unavailable")
        if frozen_order is None and cross_frozen_fragment is None and qty + 1e-12 >= target:
            break
    if (not priced_prefix_seen
            or qty + (tolerance if frozen_order or cross_frozen_fragment else 1e-12) < target
            or qty <= 0):
        if rejected_side_evidence is not None:
            try:
                from core.logger import log_struct

                _recovery_leaf('service.log_struct', log_struct, ("futures_offline_close_side_rejected",), {**rejected_side_evidence})
            except Exception:
                pass
        return finish(0.0, 0.0, "unavailable")
    if used_side_fallback:
        source = (
            "fetch_my_trades_side_vwap"
            if fees_known else "fetch_my_trades_side_vwap_fee_unknown"
        )
    else:
        source = (
            "fetch_my_trades_vwap"
            if fees_known else "fetch_my_trades_vwap_fee_unknown"
        )
    vwap = notional / qty
    if not (math.isfinite(vwap) and math.isfinite(fee_usdt)):
        return finish(0.0, 0.0, "unavailable")
    return finish(vwap, fee_usdt, source)


def _find_futures_external_close_price(bot, symbol_full: str,
                                       contracts: float = 0.0,
                                       allow_ticker: bool = True,
                                       pos_type: str | None = None,
                                       buy_time: str = "", *, state_row=None,
                                        allocation_id=None, with_allocations=False,
                                        history_through_ms=None, frozen_order=None,
                                        cross_frozen_fragment=None):
    def finish(price, fee, source, ledger=None):
        return (price, fee, source, ledger) if with_allocations else (price, fee, source)
    ledger = None
    if with_allocations and state_row is None:
        return finish(0.0, 0.0, 'unavailable')
    if state_row is None:
        price, fee, source = _recovery_call('service._aggregate_futures_reduce_trades', _aggregate_futures_reduce_trades, (bot, symbol_full, contracts, pos_type, buy_time,), {})
    else:
        price, fee, source, ledger = _recovery_call('service._aggregate_futures_reduce_trades', _aggregate_futures_reduce_trades,
            (bot, symbol_full, contracts, pos_type, buy_time,),
            dict(state_row=state_row, allocation_id=allocation_id, with_allocations=True,
                 **({"history_through_ms": history_through_ms, "frozen_order": frozen_order}
                    if history_through_ms is not None else {}),
                 **({"cross_frozen_fragment": cross_frozen_fragment}
                    if cross_frozen_fragment is not None else {})))
    if price > 0:
        return finish(price, fee, source, ledger)
    if state_row is not None:
        # A later ticker or an incomplete/consumed history tail cannot price
        # this original generation's unresolved quantity.
        return finish(0.0, 0.0, 'unavailable')
    if source == "budget_unavailable":
        return finish(0.0, 0.0, "unavailable")
    if not allow_ticker:
        return finish(0.0, 0.0, "unavailable")
    try:
        api_reservation = _recovery_call('service.try_consume_api_call', try_consume_api_call, ("futures_reconcile_fetch_ticker",), {'return_reservation': True})
        if not api_reservation:
            return finish(0.0, 0.0, "unavailable")
        try:
            ticker = _recovery_leaf('exchange.fetch_ticker', _recovery_attr('resolve.host.ex', bot, 'ex').fetch_ticker, (symbol_full,), {})
            if not explicit_trade_symbol_matches(ticker, symbol_full):
                raise ValueError(
                    "futures reconcile ticker returned a symbol mismatch"
                )
            price = _positive_float_or_none(ticker.get("last"))
            if price is None:
                price = _positive_float_or_none(ticker.get("close"))
            if price is None or price <= 0:
                raise ValueError(
                    "futures reconcile ticker returned no positive price"
                )
        except Exception:
            if isinstance(api_reservation, ApiCallReservation):
                try:
                    _recovery_call('service.record_api_error', record_api_error, ("futures_reconcile_fetch_ticker", api_reservation,), {})
                except Exception:
                    pass
            return finish(0.0, 0.0, "unavailable")
        return finish(price, 0.0, "current_ticker")
    except Exception:
        pass
    return finish(0.0, 0.0, "unavailable")


def _futures_close_fee_is_known(source: str) -> bool:
    return (
        source == "durable_full_receipt"
        or (
        isinstance(source, str)
        and source.startswith("fetch_my_trades")
        and not source.endswith("_fee_unknown")
        )
    )


def _append_pending_partial(row: dict, item: dict) -> list:
    from bot_utils.trade_state import normalize_pending_accounting_items
    pending = normalize_pending_accounting_items(
        row.get("accounting_pending_partials"))
    pending.append(dict(item))
    return pending


def _append_unpriced_partial(row: dict, item: dict) -> list:
    from bot_utils.trade_state import normalize_pending_accounting_items
    pending = normalize_pending_accounting_items(
        row.get("unpriced_external_partials"))
    pending.append(dict(item))
    return pending


def _persist_futures_external_partial_state(
    bot,
    sym: str,
    state_row: dict,
    fields: dict,
) -> bool:
    """Persist the physical shrink and any accounting WAL atomically."""
    from core.logger import log_event

    try:
        durable = _persist_offline_accounting_replay(
            bot.state, sym, state_row, fields
        )
    except Exception as exc:
        durable = False
        try:
            bot._log_error(f"futures external partial write-ahead {sym}", exc)
        except Exception:
            pass
    if not durable:
        log_event(
            f" Reconciliation: {sym} futures partial state write-ahead "
            f"failed; DB booking deferred fail-closed",
            "ERROR",
        )
    return durable


def _clear_futures_external_partial_wal(
    bot,
    sym: str,
    state_row: dict,
    wal_fields: dict,
    remaining_pending: list,
) -> bool:
    state = bot.state
    if callable(getattr(state, "get", None)) and callable(
        getattr(state, "update_many", None)
    ):
        expected = {**state_row, **wal_fields}
        return _persist_offline_accounting_replay(
            state,
            sym,
            expected,
            {"accounting_pending_partials": remaining_pending},
        )
    result = state.update(
        sym,
        "accounting_pending_partials",
        remaining_pending,
    )
    return result is None or result is True


def _is_fresh_position(state_row: dict, max_age_s: float) -> bool:
    """Block partial drift adjustment while age is fresh or unknowable."""
    bt = state_row.get("buy_time", "")
    if not bt:
        return True
    from datetime import datetime, timezone
    try:
        opened = datetime.strptime(str(bt), "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return True
    try:
        from core.clock import now_utc

        age_seconds = (now_utc() - opened).total_seconds()
    except Exception:
        # A transient clock failure must not authorize a destructive drift
        # adjustment against a possibly not-yet-propagated venue position.
        return True
    return age_seconds < max_age_s


def _fetch_futures_contracts(
    bot,
    sym: str,
    *,
    expected_side: str | None = None,
) -> float | None:
    """Return confirmed open contracts, or None when the exchange is unclear."""
    full = f"{sym}/USDT:USDT"
    try:
        from config.exchange_config import safe_fetch_positions
        poss = safe_fetch_positions(
            bot.ex,
            [full],
            endpoint="futures_reconcile_fetch_positions_scoped",
            critical=True,
            raise_on_budget_denied=True,
        )
        scoped_has_symbol = False
        if poss is not None:
            try:
                scoped_has_symbol = any((p.get("symbol") or "") == full for p in poss)
            except Exception:
                scoped_has_symbol = False
        if poss is None or not scoped_has_symbol:
            poss = safe_fetch_positions(
                bot.ex,
                endpoint="futures_reconcile_fetch_positions_global",
                critical=True,
                raise_on_budget_denied=True,
            )
            if poss is None:
                return None
    except Exception:
        return None
    open_matches = []
    for p in poss or []:
        if not isinstance(p, dict):
            return None
        if (p.get("symbol") or "") != full:
            continue
        contracts = _position_contracts_or_none(p)
        if contracts is None:
            return None
        if contracts > 0:
            open_matches.append((contracts, _position_side_or_none(p)))
    if not open_matches:
        return 0.0
    if len(open_matches) != 1:
        return None
    contracts, observed_side = open_matches[0]
    if expected_side in ("LONG", "SHORT") and observed_side != expected_side:
        return None
    return contracts


def _record_futures_external_partial(bot, sym: str, state_row: dict,
                                     remaining_contracts: float) -> tuple[bool, dict]:
    """Book a futures position shrink caused outside the bot.

    The reduced position and its pending accounting event are written durably
    before DB booking. A DB failure leaves the event under
    ``accounting_pending_partials`` for retry without another close order.
    """
    if state_row.get("entry_price_unverified") is True:
        return False, {}
    # A durable full-exit intent or fragment already owns this shrink.  Do not
    # book it a second time as an external partial; the original CID/fragment
    # recovery must resolve it first.  Malformed residual fields also block.
    if any(state_row.get(key) is not None for key in (
        "full_exit_client_order_id", "full_exit_requested_amount",
        "full_exit_position_side", "full_exit_mode",
        "full_exit_base_filled_amount", "full_exit_base_notional_sum",
        "full_exit_base_fee", "full_exit_created_at",
        "pending_close_filled_amount", "pending_close_notional_sum",
        "pending_close_price", "pending_close_fee", "pending_close_order_id",
    )):
        return False, {}
    from core.database import save_trade_db
    from core.logger import log_event
    from bot_utils import (
        futures_contract_size_or_none,
        safe_funding_scale,
        safe_proportional_fee,
    )
    from bot_utils.futures_order import FUTURES_DEFAULT_TAKER_FEE

    entry = _positive_float_or_none(state_row.get("buy"))
    local_amt = _positive_abs_float_or_none(state_row.get("amount"))
    remaining_contracts = _positive_abs_float_or_none(remaining_contracts)
    if entry is None or local_amt is None or remaining_contracts is None:
        return False, {}
    sold_contracts = max(0.0, local_amt - remaining_contracts)
    pos_type = str(state_row.get("position_type") or "LONG").upper()
    lev = _positive_float_or_none(state_row.get("leverage", 1))
    margin = _nonnegative_float_or_none(state_row.get("invested_usdt"))
    if lev is None or margin is None:
        return False, {}
    if entry <= 0 or local_amt <= 0 or sold_contracts <= 0 or remaining_contracts <= 0:
        return False, {}

    symbol_full = f"{sym}/USDT:USDT"
    durable_contract_size, contract_size = _durable_contract_size_evidence(
        state_row
    )
    if not durable_contract_size:
        contract_size = futures_contract_size_or_none(
            getattr(bot, "ex", None), symbol_full
        )
    ratio_sold = min(1.0, sold_contracts / local_amt)
    margin_sold = round(margin * ratio_sold, 8)
    margin_remaining = max(0.0, margin - margin_sold)
    allocation_id = (f"external-partial:{bot.BOT_NAME}:{sym}:"
        f"{state_row.get('buy_time', '')}:{local_amt:.12g}->{remaining_contracts:.12g}")
    observed = _find_futures_external_close_price(
        bot, symbol_full, sold_contracts, allow_ticker=False,
        pos_type=pos_type, buy_time=state_row.get("buy_time", ""), state_row=state_row,
        allocation_id=allocation_id, with_allocations=True)
    if type(observed) is tuple and len(observed) == 4:
        close_price, close_fee_actual, source, selected_ledger = observed
    else:
        close_price, close_fee_actual, source, selected_ledger = 0.0, 0.0, 'unavailable', None
    if close_price > 0:
        try:
            from trading.futures_reduce_fill_ledger import validate_ledger
            selected_ledger = validate_ledger(selected_ledger, row=state_row, symbol=symbol_full)
        except (TypeError, ValueError, OverflowError):
            close_price, close_fee_actual, source, selected_ledger = 0.0, 0.0, 'unavailable', None
    if close_price <= 0:
        fields = {
            "amount": remaining_contracts,
            "invested_usdt": margin_remaining,
            "partial_sold": True,
            # No funding was booked for this unpriced slice. Marking the
            # existing accumulator as known lets a claim restore the complete
            # WAL bundle after local JSON loss without inventing funding.
            "funding_booked_on_partials": (
                _finite_float_or_none(
                    state_row.get("funding_booked_on_partials", 0.0)
                )
                or 0.0
            ),
            "funding_booked_on_partials_known": True,
        }
        original_amount = _positive_abs_float_or_none(
            state_row.get("original_amount"))
        repair_original_amount = original_amount is None
        if repair_original_amount:
            fields["original_amount"] = local_amt
        fields["unpriced_external_partials"] = _append_unpriced_partial(
            state_row,
            {
                "symbol": sym,
                "sold_contracts": sold_contracts,
                "remaining_contracts": remaining_contracts,
                "position_type": pos_type,
                "buy_price": entry,
                "buy_time": state_row.get("buy_time", ""),
                "invested_usdt": margin_sold,
                "leverage": lev,
                "detected_at": now_utc().strftime("%Y-%m-%d %H:%M:%S"),
                "reason": "External futures partial close (price unavailable)",
                "is_futures": True,
                "is_partial": True,
            },
        )
        log_event(
            f" Reconciliation: {sym} external futures partial detected "
            f"but close price unavailable; state shrunk without PnL booking",
            "WARN")
        _persist_futures_external_partial_state(bot, sym, state_row, fields)
        return False, fields

    if pos_type == "SHORT":
        move_pct = ((entry - close_price) / entry) * 100
    else:
        move_pct = ((close_price - entry) / entry) * 100
    gross_pnl = margin_sold * (move_pct * lev) / 100.0
    partial_sold = _is_true_bool(state_row.get("partial_sold"))
    original_amount = _positive_abs_float_or_none(state_row.get("original_amount"))
    repair_original_amount = original_amount is None
    if repair_original_amount and partial_sold:
        return False, {}
    if repair_original_amount:
        original_amount = local_amt
    initial_entry_fee = _finite_float_or_none(state_row.get(
        "initial_entry_fee", state_row.get("fees_paid", 0))) or 0.0
    funding_total = _finite_float_or_none(state_row.get("funding_paid", 0))
    if funding_total is None:
        funding_total = 0.0
    entry_fee = safe_proportional_fee(
        initial_entry_fee, sold_contracts, original_amount,
        partial_sold=partial_sold,
    )
    funding_partial = safe_funding_scale(
        funding_total, sold_contracts, original_amount,
        partial_sold=partial_sold,
    )
    if _futures_close_fee_is_known(source) and math.isfinite(close_fee_actual):
        close_fee = close_fee_actual
    else:
        if contract_size is None:
            log_event(
                f" Reconciliation: {sym} external futures partial fee "
                "cannot be estimated without verified contract size",
                "WARN",
            )
            return False, {}
        close_fee = _estimate_futures_close_fee_usdt(
            sold_contracts, contract_size, close_price,
            FUTURES_DEFAULT_TAKER_FEE,
        )
    profit_usdt = round(gross_pnl - entry_fee - close_fee - funding_partial, 4)
    prev_realized = _finite_float_or_none(
        state_row.get("partial_profit_realized", 0.0))
    prev_funding = _finite_float_or_none(
        state_row.get("funding_booked_on_partials", 0.0))
    if prev_realized is None or prev_funding is None:
        return False, {}
    if not all(math.isfinite(v) for v in (
        close_price, entry_fee, close_fee, funding_partial, gross_pnl,
        profit_usdt, margin_sold, margin_remaining, prev_realized,
        prev_funding,
    )):
        log_event(
            f" Reconciliation: {sym} external futures partial skipped  "
            f"non-finite accounting value",
            "WARN")
        return False, {}
    item = {
        "bot_name": bot.BOT_NAME,
        "mode_is_sim": getattr(bot, "simulation", None),
        "symbol": sym,
        "buy_price": entry,
        "sell_price": close_price,
        "buy_time": state_row.get("buy_time", ""),
        "sell_time": now_utc().strftime("%Y-%m-%d %H:%M:%S"),
        "profit_pct": move_pct,
        "profit_usdt": profit_usdt,
        "invested_usdt": margin_sold,
        "reason": f"External partial close ({source})",
        "is_futures": True,
        "position_type": pos_type,
        "leverage": lev,
        "liquidation_price": state_row.get("liquidation_price"),
        "funding_paid": funding_partial,
        "fees_usdt": entry_fee + close_fee,
        "is_partial": True,
        "entry_id": state_row.get("entry_id"),
        "exchange_order_id": allocation_id,
    }
    fields = {
        "amount": remaining_contracts,
        "invested_usdt": margin_remaining,
        "partial_sold": True,
        "partial_profit_realized": prev_realized + profit_usdt,
        "funding_booked_on_partials": prev_funding + funding_partial,
        "funding_booked_on_partials_known": True,
        "futures_reduce_fill_ledger_v1": selected_ledger,
    }
    if repair_original_amount:
        fields["original_amount"] = local_amt
    pending = _append_pending_partial(state_row, item)
    fields["accounting_pending_partials"] = pending
    if not _persist_futures_external_partial_state(
        bot, sym, state_row, fields
    ):
        return False, fields
    current = bot.state.get(sym)
    if (not isinstance(current, dict) or current.get('entry_id') != state_row.get('entry_id')
            or current.get('buy_time') != state_row.get('buy_time')
            or current.get('accounting_pending_partials') != pending
            or any(current.get(key) is not None and current.get(key) is not False
                for key in ('claim_registry_pending', 'claim_conflict'))):
        return False, fields
    try:
        saved = save_trade_db(**item) is True
    except Exception as exc:
        saved = False
        try:
            bot._log_error(f"futures external partial accounting {sym}", exc)
        except Exception:
            pass
    if saved:
        try:
            cleared = _clear_futures_external_partial_wal(
                bot,
                sym,
                state_row,
                fields,
                pending[:-1],
            )
        except Exception as exc:
            cleared = False
            try:
                bot._log_error(
                    f"futures external partial pending clear {sym}", exc
                )
            except Exception:
                pass
        if not cleared:
            log_event(
                f" Reconciliation: {sym} external futures partial booked "
                f"but durable pending clear failed; idempotent retry retained",
                "ERROR",
            )
        log_event(
            f" Reconciliation: {sym} external futures partial recorded "
            f"({sold_contracts:.6f} contracts, PnL={profit_usdt:+.2f} USDT)",
            "WARN")
    else:
        log_event(
            f" Reconciliation: {sym} external futures partial DB save "
            f"failed; durable accounting retry retained",
            "WARN",
        )
    return saved, fields


def _row_with_unpriced_futures_partials(state_row: dict) -> dict:
    """Rebuild the not-yet-booked slice for a later full offline close.

    Unpriced external partials intentionally do not create fake PnL at drift
    detection time. If the whole exchange position is later gone, this combines
    those unbooked partial slices with the remaining state slice so one offline
    close can book the full not-yet-accounted exposure and then release state.
    """
    from bot_utils.trade_state import normalize_pending_accounting_items

    row = dict(state_row)
    pending = normalize_pending_accounting_items(
        row.get("unpriced_external_partials"))
    if not pending:
        return row
    amount = _nonnegative_float_or_none(row.get("amount"))
    invested = _nonnegative_float_or_none(row.get("invested_usdt"))
    if (
        (amount is None and "amount" in row)
        or (invested is None and "invested_usdt" in row)
    ):
        return row
    amount = amount or 0.0
    invested = invested or 0.0
    for item in pending:
        if not isinstance(item, dict):
            return row
        sold_contracts = _nonnegative_float_or_none(item.get("sold_contracts"))
        if sold_contracts is None:
            return row
        amount += sold_contracts
        invested_usdt = _nonnegative_float_or_none(item.get("invested_usdt"))
        if invested_usdt is None:
            return row
        invested += invested_usdt
        if not (math.isfinite(amount) and math.isfinite(invested)):
            return row
    if amount > 0:
        row["amount"] = amount
    if invested > 0:
        row["invested_usdt"] = invested
    row["unpriced_external_partials"] = []
    return row


class FuturesReconcileMixin:

    def _store_entry_recovery_health(self, health: dict, blocked: bool) -> None:
        invalid_snapshot = {
            "ok": False,
            "component": "entry_recovery",
            "state": "blocked",
            "reason": "invalid_health_payload",
            "unresolved_count": 1,
        }
        if isinstance(health, dict):
            try:
                encoded = json.dumps(
                    dict(health),
                    allow_nan=False,
                    sort_keys=True,
                    separators=(",", ":"),
                )
                if len(encoded.encode("utf-8")) > 64 * 1024:
                    raise ValueError("entry recovery health payload is oversized")
                snapshot = json.loads(encoded)
            except (TypeError, ValueError, OverflowError, RecursionError):
                snapshot = invalid_snapshot
        else:
            snapshot = invalid_snapshot
        lock = getattr(self, "_entry_recovery_lock", None)
        if lock is None:
            self._entry_recovery_health = snapshot
            self._entry_recovery_blocked = bool(blocked)
        else:
            with lock:
                self._entry_recovery_health = snapshot
                self._entry_recovery_blocked = bool(blocked)

    def _log_entry_recovery_health(
        self,
        log_event,
        health: dict,
        *,
        context: str,
    ) -> None:
        evidence = health.get("evidence_counts")
        if not isinstance(evidence, dict):
            evidence = {}

        def bounded_int(value, minimum: int = 0) -> int:
            if isinstance(value, bool):
                return minimum
            try:
                parsed = int(value or 0)
            except (TypeError, ValueError, OverflowError):
                return minimum
            return max(minimum, min(parsed, 2_147_483_647))

        key = (
            health.get("ok") is True,
            str(health.get("state") or ""),
            str(health.get("reason") or ""),
            bounded_int(health.get("unresolved_count")),
            health.get("budget_denied") is True,
            tuple(sorted(
                (str(k)[:32], bounded_int(v))
                for k, v in list(evidence.items())[:8]
            )),
        )
        now = time.monotonic()
        previous = getattr(self, "_entry_recovery_last_log_key", None)
        last_at = float(
            getattr(self, "_entry_recovery_last_log_monotonic", 0.0) or 0.0
        )
        reminder = float(
            getattr(self, "ENTRY_RECOVERY_LOG_REMINDER_SEC", 300.0)
        )
        changed = key != previous
        due = now - last_at >= max(30.0, reminder)
        self._entry_recovery_last_log_key = key
        if health.get("ok") is True:
            if previous is not None and previous[0] is False:
                self._entry_recovery_last_log_monotonic = now
                log_event(
                    f"[{self.BOT_NAME}] entry recovery clear; "
                    "new entries may resume after position reconciliation",
                    "OK",
                )
            return
        if not (changed or due):
            return
        self._entry_recovery_last_log_monotonic = now
        count = bounded_int(health.get("unresolved_count"), minimum=1)
        age = bounded_int(health.get("oldest_age_seconds"))
        retry = health.get("next_retry_seconds")
        retry_text = "unknown"
        if isinstance(retry, (int, float)) and not isinstance(retry, bool):
            retry_value = float(retry)
            if math.isfinite(retry_value):
                retry_text = str(max(0, math.ceil(retry_value)))
        reason = str(health.get("reason") or "unresolved_intents")[:64]
        budget = "; API budget denied" if health.get("budget_denied") else ""
        level = "ERROR" if changed else "WARN"
        log_event(
            f"[{self.BOT_NAME}] entry recovery blocked ({context}): "
            f"{count} unresolved, oldest={age}s, next_retry={retry_text}s, "
            f"reason={reason}{budget}",
            level,
        )

    def _entry_recovery_retry_wait_seconds(self) -> float:
        if not bool(getattr(self, "_entry_recovery_blocked", False)):
            return float(getattr(self, "RECONCILE_INTERVAL_SEC", 300))
        lock = getattr(self, "_entry_recovery_lock", None)
        if lock is None:
            health = getattr(self, "_entry_recovery_health", {})
        else:
            with lock:
                health = dict(getattr(self, "_entry_recovery_health", {}) or {})
        retry = health.get("next_retry_seconds") if isinstance(health, dict) else None
        if not isinstance(retry, (int, float)) or isinstance(retry, bool):
            retry = float(getattr(self, "ENTRY_RECOVERY_RETRY_BASE_SEC", 15))
        maximum = float(getattr(self, "ENTRY_RECOVERY_RETRY_MAX_SEC", 300))
        return max(1.0, min(maximum, float(retry)))

    def _refresh_entry_recovery_barrier(
        self,
        log_event,
        *,
        context: str,
        terminal_entries: dict | None = None,
    ) -> tuple[bool, int]:
        lock = getattr(self, "_entry_recovery_lock", None)
        if lock is None:
            recovery_generation = int(
                getattr(self, "_entry_recovery_generation", 0)
            )
        else:
            with lock:
                recovery_generation = int(
                    getattr(self, "_entry_recovery_generation", 0)
                )
        if bool(getattr(self, "simulation", True)):
            FuturesReconcileMixin._store_entry_recovery_health(self, {
                "ok": True,
                "component": "entry_recovery",
                "state": "clear",
                "reason": "",
                "unresolved_count": 0,
            }, False)
            return True, recovery_generation
        claimed = []
        try:
            from core.database import (
                claim_due_order_intent_recoveries,
                order_intent_recovery_health,
                record_order_intent_recovery_evidence,
            )
            from trading.entry_executor import recover_nonterminal_order_intents

            batch_limit = int(getattr(self, "ENTRY_RECOVERY_BATCH_MAX", 8))
            if self.BOT_NAME == "FUTURES":
                FuturesReconcileMixin._recover_futures_before_submission(self, batch_limit)
                FuturesReconcileMixin._recover_fenced_futures_claims(self, batch_limit)
            claimed = claim_due_order_intent_recoveries(
                self.BOT_NAME,
                base_delay_seconds=int(getattr(
                    self, "ENTRY_RECOVERY_RETRY_BASE_SEC", 15
                )),
                max_delay_seconds=int(getattr(
                    self, "ENTRY_RECOVERY_RETRY_MAX_SEC", 300
                )),
                limit=batch_limit,
            )
            if claimed:
                report: dict = {}
                recover_nonterminal_order_intents(
                    self.ex,
                    self.BOT_NAME,
                    log_event=log_event,
                    intent_ids={row["intent_id"] for row in claimed},
                    recovery_report=report,
                )
                for row in claimed:
                    item = report.get(row["intent_id"]) or {
                        "evidence_state": "attempt_error",
                        "sources": {},
                        "budget_denied": False,
                        "complete_negative": False,
                    }
                    recorded = record_order_intent_recovery_evidence(
                        row["intent_id"],
                        bot_name=self.BOT_NAME,
                        expected_attempt_count=row["recovery_attempt_count"],
                        evidence_state=item["evidence_state"],
                        sources=item.get("sources"),
                        budget_denied=item.get("budget_denied") is True,
                        complete_negative=(
                            item.get("complete_negative") is True
                        ),
                    )
                    if recorded and terminal_entries is not None:
                        terminal = item.get("terminal_full") or item.get("terminal_partial")
                        if terminal is not None:
                            terminal_entries[row["intent_id"]] = {
                                **terminal, "attempt_count": row["recovery_attempt_count"],
                            }
            health = order_intent_recovery_health(
                self.BOT_NAME,
                max_retry_seconds=int(getattr(
                    self, "ENTRY_RECOVERY_RETRY_MAX_SEC", 300
                )),
            )
            if not claimed and health.get("ok") is True:
                # A zero-work pass performs no venue I/O in production, but
                # still closes the generation race with an entry that became
                # uncertain while this refresh was in progress.
                recover_nonterminal_order_intents(
                    self.ex,
                    self.BOT_NAME,
                    log_event=log_event,
                )
                health = order_intent_recovery_health(
                    self.BOT_NAME,
                    max_retry_seconds=int(getattr(
                        self, "ENTRY_RECOVERY_RETRY_MAX_SEC", 300
                    )),
                )
        except Exception as exc:
            if terminal_entries is not None:
                terminal_entries.clear()
            try:
                from core.database import record_order_intent_recovery_evidence

                for row in claimed:
                    record_order_intent_recovery_evidence(
                        row["intent_id"],
                        bot_name=self.BOT_NAME,
                        expected_attempt_count=row["recovery_attempt_count"],
                        evidence_state="attempt_error",
                        sources={},
                    )
            except Exception as evidence_exc:
                self._log_error(
                    f"{context} recovery evidence persistence",
                    evidence_exc,
                )
            health = {
                "ok": False,
                "component": "entry_recovery",
                "state": "blocked",
                "reason": "attempt_error",
                "error_type": type(exc).__name__,
                "unresolved_count": max(1, len(claimed)),
                "next_retry_seconds": float(getattr(
                    self, "ENTRY_RECOVERY_RETRY_BASE_SEC", 15
                )),
                "evidence_counts": {"attempt_error": max(1, len(claimed))},
            }
            FuturesReconcileMixin._store_entry_recovery_health(
                self, health, True
            )
            FuturesReconcileMixin._log_entry_recovery_health(
                self, log_event, health, context=context
            )
            return False, recovery_generation
        blocked = health.get("ok") is not True
        barrier_blocked = blocked or bool(
            getattr(self, "_entry_recovery_blocked", False)
        )
        FuturesReconcileMixin._store_entry_recovery_health(
            self, health, barrier_blocked
        )
        FuturesReconcileMixin._log_entry_recovery_health(
            self, log_event, health, context=context
        )
        return not blocked, recovery_generation

    def _recover_futures_before_submission(self, limit: int) -> None:
        from contextlib import nullcontext
        from core.database import (
            _base_symbol,
            get_order_intent,
            list_expired_futures_pre_submit_intents,
            transition_order_intent,
        )
        from core.symbol_locks import close_lock

        reason = "expired durable checkpoint before FUTURES submission"
        lock = getattr(self, "_entry_recovery_lock", None)
        with lock if lock is not None else nullcontext():
            proofs = getattr(self, "_futures_dispatch_rejections", {})
            rejected = tuple(proofs)[:limit]
        for intent_id in rejected:
            try:
                # A typed veto confirmed in this process can survive restart
                # only after its original SUBMITTING checkpoint accepts it.
                transition_order_intent(
                    intent_id, "RECOVERY_REQUIRED", error=reason, reject_before_dispatch=True,
                )
            except ValueError as exc:
                self._log_error("persist FUTURES pre-dispatch veto", exc)
            with lock if lock is not None else nullcontext():
                proofs.pop(intent_id, None)

        after = getattr(self, "_futures_pre_submit_recovery_cursor", ("", ""))
        candidates = list_expired_futures_pre_submit_intents(limit, after=after)
        for candidate in candidates:
            intent_id = candidate["intent_id"]
            self._futures_pre_submit_recovery_cursor = (candidate["created_at"], intent_id)
            base = _base_symbol(candidate["symbol"])
            if not base:
                continue
            with close_lock(base, bot_name=self.BOT_NAME) as acquired:
                if not acquired:
                    continue
                try:
                    intent = get_order_intent(intent_id)
                    if intent is None or intent.get("pre_submit_deadline_epoch") is None:
                        continue
                    # Win against SUBMITTING and re-check venue evidence on every retry.
                    transition_order_intent(
                        intent_id, "RECOVERY_REQUIRED", error=reason, recover_before_submission=True,
                    )
                    intent = get_order_intent(intent_id)
                    if intent is None or intent["status"] != "RECOVERY_REQUIRED":
                        continue
                    row = self.state.get(base)
                    if row is not None:
                        if (
                            not _unsubmitted_provisional_generation(row, intent, retry_abort_reason=reason)
                            or row.get("pending_close_order_id")
                            or row.get("accounting_pending")
                        ):
                            continue
                        if not self.state.remove(
                            base, {
                                "entry_aborted": True,
                                "entry_abort_reason": reason,
                                "futures_pre_submit_release_v1": intent_id,
                            },
                            expected_row=row, require_unchanged_row=True,
                        ):
                            continue
                    transition_order_intent(
                        intent_id, "FINALIZED", error=reason, release_terminal_zero_claim=True,
                        recover_before_submission=True,
                    )
                except ValueError as exc:
                    self._log_error("pre-submit FUTURES recovery", exc)
        if len(candidates) < limit:
            self._futures_pre_submit_recovery_cursor = ("", "")

    def _recover_fenced_futures_claims(self, limit: int) -> None:
        from core.database import list_futures_unprepared_claims
        from core.symbol_locks import close_lock

        after = getattr(self, "_fenced_futures_claim_cursor", "")
        candidates = list_futures_unprepared_claims(limit, after=after)
        for claim in candidates:
            entry_id = claim.pop("intent_id")
            cid = claim.pop("unprepared_release_cid")
            self._fenced_futures_claim_cursor = entry_id
            base = claim["symbol"]
            with close_lock(base, bot_name="FUTURES") as acquired:
                if not acquired:
                    continue
                row = self.state.get(base)
                if row is not None and not _matches_unsubmitted_provisional_row(
                    row, entry_id, cid, claim["position_type"], retry_abort_reason=_UNPREPARED_ABORT_REASON,
                ):
                    continue
                if self._still_open_on_exchange(base):
                    continue
                self.state.retire_unprepared_futures_claim(
                    base, expected_row=row, expected_open_claim=claim, intent_id=entry_id, cid=cid,
                    deadline_monotonic=time.monotonic() + .25,
                )
        if len(candidates) < limit:
            self._fenced_futures_claim_cursor = ""

    def _finalize_qualified_zero_fill_recoveries(
        self,
        log_event,
        *,
        reconciliation_ok: bool,
    ) -> bool:
        """Resolve qualified absence after batch and fresh symbol checks."""
        if bool(getattr(self, "simulation", True)) or not reconciliation_ok:
            return False
        snapshot = getattr(self, "_entry_recovery_position_snapshot", None)
        if not isinstance(snapshot, dict) or snapshot.get("complete") is not True:
            return False
        open_bases = snapshot.get("open_bases")
        ambiguous_bases = snapshot.get("ambiguous_bases")
        if not isinstance(open_bases, frozenset) or not isinstance(
            ambiguous_bases, frozenset
        ):
            return False
        try:
            from core.database import (
                _base_symbol,
                _strict_claim_extra_object,
                get_open_positions_db,
                get_order_intent,
                list_qualified_zero_fill_order_intents,
                order_intent_recovery_health,
            )
            from core.symbol_locks import close_lock
            finalized = 0
            for item in list_qualified_zero_fill_order_intents(self.BOT_NAME):
                base = _base_symbol(item.get("symbol"))
                if not base or base in open_bases or base in ambiguous_bases:
                    continue
                with close_lock(base, bot_name=self.BOT_NAME) as acquired:
                    if not acquired:
                        continue
                    row = self.state.get(base)
                    attempt = item["recovery_attempt_count"]
                    if row is None:
                        if self._still_open_on_exchange(base):
                            continue
                        resolved = self.state.finalize_absent_zero_fill(
                            base, intent_id=item["intent_id"], expected_attempt_count=attempt,
                        )
                    else:
                        intent = get_order_intent(item["intent_id"])
                        if not _unsubmitted_provisional_generation(
                            row, intent, retry_abort_reason=_ZERO_FILL_ABORT_REASON,
                        ):
                            continue
                        if self._still_open_on_exchange(base):
                            continue
                        claims = [
                            claim for claim in get_open_positions_db(self.BOT_NAME)
                            if _base_symbol(claim.get("symbol")) == base
                        ]
                        if len(claims) != 1:
                            continue
                        claim = claims[0]
                        extra = _strict_claim_extra_object(claim.get("extra_json"))
                        if not (
                            str(claim.get("state") or "").upper() == "OPEN"
                            and claim.get("buy_time") == row.get("buy_time")
                            and isinstance(extra, dict)
                            and extra.get("entry_id") == item["intent_id"]
                            and extra.get("futures_entry_client_order_id")
                            == intent.get("client_order_id")
                            and extra.get("entry_price_unverified") is True
                            and _finite_float_or_none(
                                extra.get("futures_entry_observed_amount")
                            ) == 0.0
                            and not extra.get("futures_entry_order_id")
                            and not _zero_fill_close_conflict(extra)
                        ):
                            continue
                        resolved = self.state.finalize_provisional_zero_fill(
                            base, expected_row=row, expected_open_claim=claim,
                            expected_attempt_count=attempt,
                        )
                    if resolved:
                        finalized += 1
            health = order_intent_recovery_health(
                self.BOT_NAME,
                max_retry_seconds=int(getattr(
                    self, "ENTRY_RECOVERY_RETRY_MAX_SEC", 300
                )),
            )
            if finalized:
                log_event(
                    f"[FUTURES] Automatically resolved {finalized} proven "
                    "zero-fill order intent(s) after complete exchange and "
                    "position reconciliation",
                    "OK",
                )
            FuturesReconcileMixin._store_entry_recovery_health(
                self, health, health.get("ok") is not True
            )
            return health.get("ok") is True
        except Exception as exc:
            self._log_error("zero-fill recovery finalization", exc)
            return False

    def _finalize_interrupted_candidates(
        self,
        log_event,
        *,
        reconciliation_ok: bool,
        startup_cutoff: str,
    ) -> bool:
        """Classify prior-process Candidates using the completed startup snapshot."""
        if bool(getattr(self, "simulation", True)) or not reconciliation_ok:
            return False
        snapshot = getattr(self, "_entry_recovery_position_snapshot", None)
        if not isinstance(snapshot, dict) or snapshot.get("complete") is not True:
            return False
        open_bases = snapshot.get("open_bases")
        ambiguous_bases = snapshot.get("ambiguous_bases")
        if not isinstance(open_bases, frozenset) or not isinstance(
            ambiguous_bases, frozenset
        ):
            return False
        try:
            from core.database import (
                _base_symbol,
                finalize_interrupted_futures_candidates,
            )

            local_bases = frozenset(
                base
                for symbol in self.state.get_all()
                if (base := _base_symbol(symbol))
            )
            finalized = finalize_interrupted_futures_candidates(
                bot_name=self.BOT_NAME,
                startup_cutoff=startup_cutoff,
                local_bases=local_bases,
                exchange_open_bases=open_bases,
                exchange_ambiguous_bases=ambiguous_bases,
                exchange_snapshot_complete=True,
            )
            if finalized is None:
                return False
            if finalized:
                log_event(
                    f"[FUTURES] Classified {len(finalized)} pre-order "
                    "candidate interruption(s) from the previous process after "
                    "complete negative reconciliation",
                    "OK",
                )
            return True
        except Exception as exc:
            self._log_error("interrupted candidate finalization", exc)
            return False

    def _complete_entry_recovery_barrier(
        self,
        recovery_generation: int,
        *,
        recovery_ok: bool,
        reconciliation_ok: bool,
    ) -> bool:
        clear_barrier = bool(recovery_ok and reconciliation_ok)
        # Only explicit SIM skips LIVE claim reconciliation; unknown mode
        # retains the existing fail-closed LIVE check and generation fence.
        if clear_barrier and getattr(self, "simulation", False) is not True:
            try:
                from core.database import (
                    _base_symbol,
                    _causal_entry_id_db,
                    _strict_claim_extra_object,
                    get_open_positions_db,
                )

                claim_rows = get_open_positions_db(self.BOT_NAME)
                claim_generations = {}
                for row in claim_rows:
                    claim_symbol = _base_symbol(row.get("symbol"))
                    if not claim_symbol or claim_symbol in claim_generations:
                        clear_barrier = False
                        break
                    try:
                        amount = float(row.get("amount", 0.0))
                        invested = float(row.get("invested_usdt", 0.0))
                    except (TypeError, ValueError, OverflowError):
                        clear_barrier = False
                        break
                    if (
                        str(row.get("state", "")).strip().upper()
                        in {"CLAIMING", "ADOPTING"}
                        or not math.isfinite(amount)
                        or not math.isfinite(invested)
                        or amount <= 0.0
                        or invested <= 0.0
                    ):
                        clear_barrier = False
                        break
                    try:
                        claim_extra = _strict_claim_extra_object(
                            row.get("extra_json")
                        )
                        if claim_extra is None:
                            raise ValueError("claim metadata is not an object")
                        if (
                            claim_extra.get("entry_sizing_recovery_pending") is True
                            or claim_extra.get(
                                "entry_sizing_recovery_unverified"
                            ) is True
                        ):
                            clear_barrier = False
                            break
                        claim_generations[claim_symbol] = (
                            _causal_entry_id_db(
                                claim_extra.get("entry_id"),
                                required=True,
                            )
                            if "entry_id" in claim_extra
                            else None
                        )
                    except (TypeError, ValueError):
                        clear_barrier = False
                        break
                if clear_barrier:
                    state_generations = {}
                    for symbol, state_row in self.state.get_all().items():
                        state_symbol = _base_symbol(symbol)
                        if (
                            not state_symbol
                            or state_symbol in state_generations
                            or not isinstance(state_row, dict)
                        ):
                            clear_barrier = False
                            break
                        try:
                            if (
                                state_row.get(
                                    "entry_sizing_recovery_pending"
                                ) is True
                                or state_row.get(
                                    "entry_sizing_recovery_unverified"
                                ) is True
                            ):
                                clear_barrier = False
                                break
                            state_generations[state_symbol] = (
                                _causal_entry_id_db(
                                    state_row.get("entry_id"),
                                    required=True,
                                )
                                if "entry_id" in state_row
                                else None
                            )
                        except (TypeError, ValueError):
                            clear_barrier = False
                            break
                    if clear_barrier and state_generations != claim_generations:
                        clear_barrier = False
            except Exception as exc:
                self._log_error("entry recovery claim verification", exc)
                clear_barrier = False
        lock = getattr(self, "_entry_recovery_lock", None)
        if lock is None:
            same_generation = int(
                getattr(self, "_entry_recovery_generation", 0)
            ) == int(recovery_generation)
            self._entry_recovery_blocked = not (
                clear_barrier and same_generation
            )
        else:
            with lock:
                same_generation = int(
                    getattr(self, "_entry_recovery_generation", 0)
                ) == int(recovery_generation)
                self._entry_recovery_blocked = not (
                    clear_barrier and same_generation
                )
        return not self._entry_recovery_blocked

    def _startup_reconciliation(
        self,
        *,
        telemetry_phase: str = "startup",
        during_shutdown: bool = False,
    ) -> bool:
        'Full reconciliation compares local, claim and exchange state.\n\n        Defensive against ``safe_fetch_positions`` returning an EMPTY list\n        (could be a real exchange state, or an auth/network glitch). Local-only\n        state is removed only after an authoritative per-symbol scoped+global\n        re-fetch also proves the target leg absent. A structurally complete\n        startup snapshot can use that proof immediately; periodic and\n        incomplete snapshots retain the time-separated two-cycle gate.\n        '
        from trading.original_startup_capture import (
            startup_root,
            prepare_startup_call as _startup_prepare,
            finish_startup_call as _startup_finish,
            observed_startup_exception as _startup_caught,
            return_startup_result as _startup_return,
            observe_startup_context as _startup_context,
        )
        with startup_root(self, telemetry_phase) as _startup_scope:
            from core.logger import log_event, send_telegram
            from config.exchange_config import (
                is_authentication_error,
                safe_fetch_positions,
            )
            from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

            self._entry_recovery_position_snapshot = None
            try:
                shutdown_event = getattr(self, '_shutdown_event', None)
                if during_shutdown and (shutdown_event is None or not shutdown_event.is_set()):
                    raise ValueError('shutdown reconciliation requires stopped trading')
                local_state = (
                    ((_startup_operands_0 := (
                            self.state.get_all,
                            (),
                            {},
                        )), None)[1],
                    (_startup_ticket_0 := _startup_prepare('state.get_all', *_startup_operands_0)),
                    _startup_finish(
                        _startup_ticket_0,
                        _startup_operands_0[0](
                            *_startup_operands_0[1],
                            **(_startup_operands_0[2], (_startup_operands_0 := None))[0],
                        ),
                    ),
                )[2]
                try:
                    exchange_positions = (
                        ((_startup_operands_1 := (
                                safe_fetch_positions,
                                (self.ex,),
                                {'endpoint': 'futures_reconcile_fetch_positions', 'critical': True, 'transient_retry': not during_shutdown, 'raise_on_error': True, 'raise_on_budget_denied': True, 'shutdown_event': None if during_shutdown else shutdown_event},
                            )), None)[1],
                        (_startup_ticket_1 := _startup_prepare('service.safe_fetch_positions', *_startup_operands_1)),
                        _startup_finish(
                            _startup_ticket_1,
                            _startup_operands_1[0](
                                *_startup_operands_1[1],
                                **(_startup_operands_1[2], (_startup_operands_1 := None))[0],
                            ),
                        ),
                    )[2]
                except Exception as exc:
                    _startup_caught(_startup_scope)
                    auth_failure = is_authentication_error(exc)
                    record_private_api = getattr(
                        self, "_record_private_api_health", None
                    )
                    changed = bool(
                        (
                            ((_startup_operands_31 := (
                                    record_private_api,
                                    (),
                                    {'ok': False, 'reason': 'authentication_failed' if auth_failure else 'position_snapshot_unavailable', 'error_type': type(exc).__name__},
                                )), None)[1],
                            (_startup_ticket_31 := _startup_prepare('host._record_private_api_health', *_startup_operands_31)),
                            _startup_finish(
                                _startup_ticket_31,
                                _startup_operands_31[0](
                                    *_startup_operands_31[1],
                                    **(_startup_operands_31[2], (_startup_operands_31 := None))[0],
                                ),
                            ),
                        )[2]
                    ) if callable(record_private_api) else False
                    if changed:
                        detail = (
                            "private API authentication failed" if auth_failure
                            else "private position snapshot unavailable"
                        )
                        log_event(
                            f"[{self.BOT_NAME}] {detail} "
                            f"({type(exc).__name__}); "
                            "new entries remain blocked while reconciliation and "
                            "exit supervision keep retrying",
                            "WARN",
                        )
                    return _startup_return(_startup_scope, False)
                if exchange_positions is None:
                    record_private_api = getattr(self, "_record_private_api_health", None)
                    if callable(record_private_api):
                        (
                            ((_startup_operands_8 := (
                                    record_private_api,
                                    (),
                                    {'ok': False, 'reason': 'position_snapshot_unavailable', 'error_type': 'snapshot_unavailable'},
                                )), None)[1],
                            (_startup_ticket_8 := _startup_prepare('host._record_private_api_health', *_startup_operands_8)),
                            _startup_finish(
                                _startup_ticket_8,
                                _startup_operands_8[0](
                                    *_startup_operands_8[1],
                                    **(_startup_operands_8[2], (_startup_operands_8 := None))[0],
                                ),
                            ),
                        )[2]
                    log_event(
                        "Reconciliation: fetch_positions unavailable on this "
                        "exchange; new entries blocked, local state retained.", "WARN"
                    )
                    return _startup_return(_startup_scope, False)
                record_private_api = getattr(
                    self, "_record_private_api_health", None
                )
                if callable(record_private_api):
                    changed = bool((
                        ((_startup_operands_9 := (
                                record_private_api,
                                (),
                                {'ok': True},
                            )), None)[1],
                        (_startup_ticket_9 := _startup_prepare('host._record_private_api_health', *_startup_operands_9)),
                        _startup_finish(
                            _startup_ticket_9,
                            _startup_operands_9[0](
                                *_startup_operands_9[1],
                                **(_startup_operands_9[2], (_startup_operands_9 := None))[0],
                            ),
                        ),
                    )[2])
                    if changed:
                        log_event(
                            f"[{self.BOT_NAME}] private API authentication healthy",
                            "INFO",
                        )

                # Build set of symbols with non-zero contracts on exchange
                exchange_open: dict = {}
                ambiguous_exchange_bases = set()
                exchange_snapshot_complete = True
                for p in exchange_positions:
                    contracts = _position_contracts_or_none(p)
                    if contracts is None:
                        exchange_snapshot_complete = False
                        continue
                    if contracts <= 0:
                        continue
                    full_sym = p.get("symbol")
                    if not isinstance(full_sym, str):
                        exchange_snapshot_complete = False
                        continue
                    full_sym = full_sym.strip()
                    if not full_sym:
                        exchange_snapshot_complete = False
                        continue
                    base = full_sym.split("/")[0] if "/" in full_sym else full_sym
                    if base:
                        if base in ambiguous_exchange_bases:
                            continue
                        if base in exchange_open:
                            exchange_open.pop(base, None)
                            ambiguous_exchange_bases.add(base)
                            continue
                        exchange_open[base] = p
                for base in sorted(ambiguous_exchange_bases):
                    log_event(
                        f" Reconciliation: {base} has multiple open exchange legs; "
                        f"state model cannot represent them safely  skipping "
                        f"reconciliation and adoption",
                        "ERROR",
                    )

                # Startup already has a freshly authenticated global snapshot.
                # When that snapshot is structurally complete, the authoritative
                # per-symbol re-fetch below adds both scoped and global absence
                # evidence.  That three-query chain is strong enough to repair an
                # exchange-flat restart immediately.  Periodic reconciliation and
                # incomplete snapshots keep the time-separated two-cycle gate.
                missing_strikes_required = (
                    1
                    if telemetry_phase == "startup" and exchange_snapshot_complete
                    else 2
                )

                # SAFETY GATE  an empty batch snapshot alone never authorizes
                # deletion. Each local leg still needs the scoped+global proof
                # below; uncertainty keeps the row and claim intact.
                if (
                    local_state
                    and not exchange_open
                    and not ambiguous_exchange_bases
                ):
                    log_event(
                        f" Reconciliation verification: {len(local_state)} local "
                        f"position(s) but the global exchange snapshot returned 0; "
                        f"keeping state and verifying each symbol before any "
                        f"offline-close decision.",
                        "WARN"
                    )
                    try:
                        if not bool(getattr(self, "simulation", True)):
                            send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                                f" [{self.BOT_NAME}] Reconcile verification\n"
                                f"{len(local_state)} local position(s) but "
                                f"the global exchange snapshot shows 0. State is "
                                f"kept while each symbol is verified."
                            )
                    except Exception:
                        _startup_caught(_startup_scope)
                        pass
                    # Continue into the per-symbol 2-strike + authoritative
                    # re-fetch path below. A real "all positions manually closed"
                    # state also appears as an empty batch result.

                # Local-only  likely closed (manual close, liquidation, or
                # SL/TP that the bot couldn't see because it was offline).
                # Before removing from state, write a final trade-record to the DB
                # so the PnL is reflected in dashboards  otherwise a liquidation
                # during downtime would vanish from the user's PnL history.
                from core.symbol_locks import close_lock
                strikes = getattr(self, "_recon_missing_strikes", None)
                if strikes is None:
                    strikes = self._recon_missing_strikes = {}
                for sym in list(local_state.keys()):
                    if sym in ambiguous_exchange_bases:
                        strikes.pop(sym, None)
                        continue
                    if sym in exchange_open:
                        strikes.pop(sym, None)
                        try:
                            local_row = local_state[sym]
                            local_amt = _positive_abs_float_or_none(
                                local_row.get("amount")) or 0.0
                            p = exchange_open.get(sym) or {}
                            local_side = local_row.get("position_type")
                            exchange_side = _position_side_or_none(p)
                            side_conflict, side_message = _side_conflict_details(
                                local_side,
                                exchange_side,
                            )
                            if side_conflict:
                                with _startup_context(close_lock, (sym,), {'bot_name': self.BOT_NAME}) as got:
                                    if not got:
                                        log_event(
                                            f" Reconciliation: {sym} side conflict "
                                            f"could not acquire close lock; monitor "
                                            f"state left unchanged this cycle",
                                            "ERROR",
                                        )
                                        continue
                                    live_row = (
                                        ((_startup_operands_39 := (
                                                self.state.get,
                                                (sym,),
                                                {},
                                            )), None)[1],
                                        (_startup_ticket_39 := _startup_prepare('state.get', *_startup_operands_39)),
                                        _startup_finish(
                                            _startup_ticket_39,
                                            _startup_operands_39[0](
                                                *_startup_operands_39[1],
                                                **(_startup_operands_39[2], (_startup_operands_39 := None))[0],
                                            ),
                                        ),
                                    )[2]
                                    if not isinstance(live_row, dict):
                                        continue
                                    local_side = live_row.get("position_type")
                                    side_conflict, side_message = (
                                        _side_conflict_details(
                                            local_side,
                                            exchange_side,
                                        )
                                    )
                                    if not side_conflict:
                                        continue
                                    persisted = (
                                        ((_startup_operands_40 := (
                                                _persist_offline_accounting_replay,
                                                (self.state, sym, live_row, {'claim_conflict': True, 'claim_conflict_reason': side_conflict}),
                                                {},
                                            )), None)[1],
                                        (_startup_ticket_40 := _startup_prepare('service._persist_offline_accounting_replay', *_startup_operands_40)),
                                        _startup_finish(
                                            _startup_ticket_40,
                                            _startup_operands_40[0](
                                                *_startup_operands_40[1],
                                                **(_startup_operands_40[2], (_startup_operands_40 := None))[0],
                                            ),
                                        ),
                                    )[2]
                                suffix = "" if persisted else " (persistence failed)"
                                log_event(
                                    f" Reconciliation: {sym} {side_message}; "
                                    f"monitor blocked fail-closed{suffix}",
                                    "ERROR",
                                )
                                continue
                            exch_amt = _position_contracts_or_none(p) or 0.0
                            if (local_amt > 0 and exch_amt > 0
                                    and exch_amt < local_amt * 0.95
                                    and not _is_fresh_position(
                                        local_row, self.RECONCILE_INTERVAL_SEC)):
                                with _startup_context(close_lock, (sym,), {'bot_name': self.BOT_NAME}) as got:
                                    if not got or not (
                                        ((_startup_operands_49 := (
                                                self.state.has,
                                                (sym,),
                                                {},
                                            )), None)[1],
                                        (_startup_ticket_49 := _startup_prepare('state.has', *_startup_operands_49)),
                                        _startup_finish(
                                            _startup_ticket_49,
                                            _startup_operands_49[0](
                                                *_startup_operands_49[1],
                                                **(_startup_operands_49[2], (_startup_operands_49 := None))[0],
                                            ),
                                        ),
                                    )[2]:
                                        continue
                                    live_row = (
                                        ((_startup_operands_46 := (
                                                self.state.get,
                                                (sym,),
                                                {},
                                            )), None)[1],
                                        (_startup_ticket_46 := _startup_prepare('state.get', *_startup_operands_46)),
                                        _startup_finish(
                                            _startup_ticket_46,
                                            _startup_operands_46[0](
                                                *_startup_operands_46[1],
                                                **(_startup_operands_46[2], (_startup_operands_46 := None))[0],
                                            ),
                                        ),
                                    )[2] or local_row
                                    live_amt = _positive_abs_float_or_none(
                                        live_row.get("amount")) or 0.0
                                    refetched_amt = (
                                        ((_startup_operands_42 := (
                                                _fetch_futures_contracts,
                                                (self, sym),
                                                {'expected_side': live_row.get('position_type')},
                                            )), None)[1],
                                        (_startup_ticket_42 := _startup_prepare('service._fetch_futures_contracts', *_startup_operands_42)),
                                        _startup_finish(
                                            _startup_ticket_42,
                                            _startup_operands_42[0](
                                                *_startup_operands_42[1],
                                                **(_startup_operands_42[2], (_startup_operands_42 := None))[0],
                                            ),
                                        ),
                                    )[2]
                                    if refetched_amt is None:
                                        log_event(
                                            f" Reconciliation: {sym} partial shrink "
                                            f"not confirmed  skipping this cycle",
                                            "WARN")
                                        continue
                                    if (live_amt <= 0 or refetched_amt <= 0
                                            or refetched_amt >= live_amt * 0.95
                                            or _is_fresh_position(
                                                live_row, self.RECONCILE_INTERVAL_SEC)):
                                        continue
                                    external_partial_observer = None
                                    if self.BOT_NAME == 'CROSS':
                                        import sys
                                        cross_capture = sys.modules.get('trading.original_cross_state_capture')
                                        try:
                                            if (cross_capture is not None
                                                    and cross_capture.original_cross_state_capture_active_for(self.state)):
                                                observer = cross_capture.invoke_original_cross_external_partial
                                                if callable(observer):
                                                    external_partial_observer = observer
                                        except Exception:
                                            # Optional capture setup cannot block the physical shrink.
                                            _startup_caught(_startup_scope)
                                            external_partial_observer = None
                                    if external_partial_observer is not None:
                                        external_partial_observer(
                                            self, _record_futures_external_partial,
                                            sym, dict(live_row), refetched_amt)
                                    else:
                                        (
                                            ((_startup_operands_47 := (
                                                    _record_futures_external_partial,
                                                    (self, sym, dict(live_row), refetched_amt),
                                                    {},
                                                )), None)[1],
                                            (_startup_ticket_47 := _startup_prepare('service._record_futures_external_partial', *_startup_operands_47)),
                                            _startup_finish(
                                                _startup_ticket_47,
                                                _startup_operands_47[0](
                                                    *_startup_operands_47[1],
                                                    **(_startup_operands_47[2], (_startup_operands_47 := None))[0],
                                                ),
                                            ),
                                        )[2]
                        except (TypeError, ValueError):
                            _startup_caught(_startup_scope)
                            pass
                        continue
                    # Require 2 consecutive cycles absent before booking an offline
                    # close  a transient fetch_positions glitch (a real position
                    # briefly reported with 0 contracts) would otherwise book a
                    # phantom close and re-adopt next cycle (double-count).  A
                    # complete startup snapshot may proceed in this cycle because
                    # the authoritative scoped+global re-fetch below supplies the
                    # additional independent absence evidence.
                    strikes[sym] = strikes.get(sym, 0) + 1
                    if strikes[sym] < missing_strikes_required:
                        log_event(
                            f" Reconciliation: {sym} missing from exchange "
                            f"(strike {strikes[sym]}/"
                            f"{missing_strikes_required})  deferring removal",
                            "WARN",
                        )
                        continue
                    # Lock + re-check live state: the monitor thread may have closed
                    # and booked this leg between the snapshot and now.
                    with _startup_context(close_lock, (sym,), {'bot_name': self.BOT_NAME}) as got:
                        if not got:
                            continue
                        if not (
                            ((_startup_operands_22 := (
                                    self.state.has,
                                    (sym,),
                                    {},
                                )), None)[1],
                            (_startup_ticket_22 := _startup_prepare('state.has', *_startup_operands_22)),
                            _startup_finish(
                                _startup_ticket_22,
                                _startup_operands_22[0](
                                    *_startup_operands_22[1],
                                    **(_startup_operands_22[2], (_startup_operands_22 := None))[0],
                                ),
                            ),
                        )[2]:
                            strikes.pop(sym, None)
                            continue
                        live_row = (
                            ((_startup_operands_23 := (
                                    self.state.get,
                                    (sym,),
                                    {},
                                )), None)[1],
                            (_startup_ticket_23 := _startup_prepare('state.get', *_startup_operands_23)),
                            _startup_finish(
                                _startup_ticket_23,
                                _startup_operands_23[0](
                                    *_startup_operands_23[1],
                                    **(_startup_operands_23[2], (_startup_operands_23 := None))[0],
                                ),
                            ),
                        )[2] or local_state[sym]
                        # Authoritative re-fetch before the irreversible booking: a
                        # position that reappears was a transient snapshot glitch,
                        # not an offline close (M-6).
                        if (
                            ((_startup_operands_11 := (
                                    self._still_open_on_exchange,
                                    (sym, live_row.get('position_type')),
                                    {},
                                )), None)[1],
                            (_startup_ticket_11 := _startup_prepare('host._still_open_on_exchange', *_startup_operands_11)),
                            _startup_finish(
                                _startup_ticket_11,
                                _startup_operands_11[0](
                                    *_startup_operands_11[1],
                                    **(_startup_operands_11[2], (_startup_operands_11 := None))[0],
                                ),
                            ),
                        )[2]:
                            strikes.pop(sym, None)
                            log_event(
                                f" Reconciliation: {sym} present on authoritative "
                                f"re-fetch  NOT booking a close (transient "
                                f"snapshot glitch)", "WARN")
                            continue
                        if self.BOT_NAME == 'FUTREND' and self.simulation is False:
                            # New physical/cash generations are staged or deferred.
                            # The old financial tail and bool cleanup must never run
                            # while this original close_lock is held.
                            (
                                ((_startup_operands_24 := (
                                        self._record_offline_close,
                                        (sym, live_row),
                                        {},
                                    )), None)[1],
                                (_startup_ticket_24 := _startup_prepare('host._record_offline_close', *_startup_operands_24)),
                                _startup_finish(
                                    _startup_ticket_24,
                                    _startup_operands_24[0](
                                        *_startup_operands_24[1],
                                        **(_startup_operands_24[2], (_startup_operands_24 := None))[0],
                                    ),
                                ),
                            )[2]
                            continue
                        if bool(live_row.get("accounting_already_booked")):
                            log_event(
                                f" Reconciliation: {sym} already has close "
                                f"accounting booked; removing stale state only",
                                "WARN",
                            )
                            try:
                                from core.futures_bot_exits import FuturesExitsMixin
                                cleaned = (
                                    (
                                        ((_startup_operands_32 := (
                                                FuturesExitsMixin._cleanup_accounted_close_state,
                                                (self, sym, live_row),
                                                {},
                                            )), None)[1],
                                        (_startup_ticket_32 := _startup_prepare('service.cleanup_accounted_close_state', *_startup_operands_32)),
                                        _startup_finish(
                                            _startup_ticket_32,
                                            _startup_operands_32[0](
                                                *_startup_operands_32[1],
                                                **(_startup_operands_32[2], (_startup_operands_32 := None))[0],
                                            ),
                                        ),
                                    )[2]
                                )
                                if cleaned:
                                    strikes.pop(sym, None)
                            except Exception as e:
                                _startup_caught(_startup_scope)
                                self._log_error(f"reconcile-remove booked {sym}", e)
                            continue
                        if live_row.get("accounting_pending_partials"):
                            log_event(
                                f" Reconciliation: {sym} absent on exchange but "
                                f"partial accounting is pending  state kept "
                                f"for retry",
                                "WARN")
                            continue
                        close_row = (
                            _row_with_unpriced_futures_partials(live_row)
                            if live_row.get("unpriced_external_partials")
                            else live_row
                        )
                        if close_row.get("unpriced_external_partials"):
                            log_event(
                                f" Reconciliation: {sym} has invalid unpriced "
                                f"partial accounting evidence  state kept for "
                                f"recovery",
                                "ERROR",
                            )
                            continue
                        if not _offline_accounting_retry_due(close_row):
                            continue
                        recorded = (
                            ((_startup_operands_12 := (
                                    self._record_offline_close,
                                    (sym, close_row),
                                    {},
                                )), None)[1],
                            (_startup_ticket_12 := _startup_prepare('host._record_offline_close', *_startup_operands_12)),
                            _startup_finish(
                                _startup_ticket_12,
                                _startup_operands_12[0](
                                    *_startup_operands_12[1],
                                    **(_startup_operands_12[2], (_startup_operands_12 := None))[0],
                                ),
                            ),
                        )[2]
                        if not recorded:
                            log_event(
                                f" Reconciliation: {sym} is absent on exchange "
                                f"but close accounting failed  keeping state "
                                f"for retry/recovery.",
                                "WARN"
                            )
                            continue
                        from bot_utils.trade_state import same_position_generation
                        latest_row = (
                            ((_startup_operands_13 := (
                                    self.state.get,
                                    (sym,),
                                    {},
                                )), None)[1],
                            (_startup_ticket_13 := _startup_prepare('state.get', *_startup_operands_13)),
                            _startup_finish(
                                _startup_ticket_13,
                                _startup_operands_13[0](
                                    *_startup_operands_13[1],
                                    **(_startup_operands_13[2], (_startup_operands_13 := None))[0],
                                ),
                            ),
                        )[2]
                        if latest_row is None:
                            strikes.pop(sym, None)
                            continue
                        if (not same_position_generation(latest_row, close_row)
                                or latest_row.get("buy_time") != close_row.get("buy_time")):
                            log_event(
                                f" Reconciliation: {sym} generation changed after "
                                "close accounting; replacement state kept",
                                "ERROR",
                            )
                            continue
                        log_event(
                            f" Reconciliation: {sym} in local state but NOT "
                            f"on exchange  removing (likely manually closed "
                            f"or liquidated while bot was offline)",
                            "WARN"
                        )
                        booked_row = dict(latest_row)
                        booked_row.update({
                            "accounting_already_booked": True,
                            "accounting_booked_reason": "Offline reconcile",
                        })
                        if close_row.get("accounting_pending_sell_time") is not None:
                            booked_row["accounting_booked_sell_time"] = (
                                close_row.get("accounting_pending_sell_time")
                            )
                        if (
                            close_row.get("accounting_pending_exchange_order_id")
                            is not None
                        ):
                            booked_row["accounting_booked_exchange_order_id"] = (
                                close_row.get("accounting_pending_exchange_order_id")
                            )
                        try:
                            from core.futures_bot_exits import FuturesExitsMixin
                            cleaned = (
                                ((_startup_operands_25 := (
                                        FuturesExitsMixin._cleanup_accounted_close_state,
                                        (self, sym, booked_row),
                                        {},
                                    )), None)[1],
                                (_startup_ticket_25 := _startup_prepare('service.cleanup_accounted_close_state', *_startup_operands_25)),
                                _startup_finish(
                                    _startup_ticket_25,
                                    _startup_operands_25[0](
                                        *_startup_operands_25[1],
                                        **(_startup_operands_25[2], (_startup_operands_25 := None))[0],
                                    ),
                                ),
                            )[2]
                            if cleaned:
                                strikes.pop(sym, None)
                        except Exception as e:
                            _startup_caught(_startup_scope)
                            self._log_error(f"reconcile-remove {sym}", e)

                # Exchange-only positions. COEXISTENCE: a coin held by ANOTHER bot
                # (shared claims registry) is NOT our orphan  subtract those.
                orphan_syms = set(exchange_open.keys()) - set(local_state.keys())
                foreign_claimed_bases = set()
                claim_registry_verified = True
                own_claim_metadata = {}
                own_claim_rows = []
                try:
                    from core.database import get_open_positions_db
                    from trading.runtime_observability import (
                        claim_recovery_metadata)
                    own_claim_rows = (
                        ((_startup_operands_2 := (
                                get_open_positions_db,
                                (self.BOT_NAME,),
                                {},
                            )), None)[1],
                        (_startup_ticket_2 := _startup_prepare('service.get_open_positions_db', *_startup_operands_2)),
                        _startup_finish(
                            _startup_ticket_2,
                            _startup_operands_2[0](
                                *_startup_operands_2[1],
                                **(_startup_operands_2[2], (_startup_operands_2 := None))[0],
                            ),
                        ),
                    )[2]
                    own_claim_metadata = (
                        ((_startup_operands_3 := (
                                claim_recovery_metadata,
                                (own_claim_rows,),
                                {},
                            )), None)[1],
                        (_startup_ticket_3 := _startup_prepare('service.claim_recovery_metadata', *_startup_operands_3)),
                        _startup_finish(
                            _startup_ticket_3,
                            _startup_operands_3[0](
                                *_startup_operands_3[1],
                                **(_startup_operands_3[2], (_startup_operands_3 := None))[0],
                            ),
                        ),
                    )[2]
                except Exception as claim_metadata_exc:
                    _startup_caught(_startup_scope)
                    self._log_error(
                        "read futures orphan claim metadata",
                        claim_metadata_exc,
                    )
                    claim_registry_verified = False
                    orphan_syms = set()
                if orphan_syms or own_claim_metadata:
                    try:
                        from core.database import get_all_claimed_bases, _base_symbol
                        _other = (
                            ((_startup_operands_14 := (
                                    get_all_claimed_bases,
                                    (),
                                    {'exclude_bot': self.BOT_NAME, 'is_futures': True, 'fail_closed': True},
                                )), None)[1],
                            (_startup_ticket_14 := _startup_prepare('service.get_all_claimed_bases', *_startup_operands_14)),
                            _startup_finish(
                                _startup_ticket_14,
                                _startup_operands_14[0](
                                    *_startup_operands_14[1],
                                    **(_startup_operands_14[2], (_startup_operands_14 := None))[0],
                                ),
                            ),
                        )[2]
                        if _other is None:
                            log_event(
                                " Reconciliation: claim registry unavailable; "
                                "skipping exchange-only adoption this cycle",
                                "WARN",
                            )
                            claim_registry_verified = False
                            orphan_syms = set()
                        else:
                            normalized_other = {
                                _base_symbol(symbol) for symbol in _other
                            }
                            if "" in normalized_other:
                                claim_registry_verified = False
                                orphan_syms = set()
                            else:
                                foreign_claimed_bases = normalized_other
                                orphan_syms = {
                                    symbol for symbol in orphan_syms
                                    if _base_symbol(symbol)
                                    not in foreign_claimed_bases
                                }
                    except Exception:
                        _startup_caught(_startup_scope)
                        claim_registry_verified = False
                        orphan_syms = set()

                if claim_registry_verified and not during_shutdown:
                    (
                        ((_startup_operands_4 := (
                                _restore_futures_basis_claims,
                                (self, own_claim_rows, own_claim_metadata, exchange_open, foreign_claimed_bases | ambiguous_exchange_bases),
                                {'snapshot_complete': exchange_snapshot_complete},
                            )), None)[1],
                        (_startup_ticket_4 := _startup_prepare('service._restore_futures_basis_claims', *_startup_operands_4)),
                        _startup_finish(
                            _startup_ticket_4,
                            _startup_operands_4[0](
                                *_startup_operands_4[1],
                                **(_startup_operands_4[2], (_startup_operands_4 := None))[0],
                            ),
                        ),
                    )[2]
                    # Restored own generations are not new orphan adoptions.
                    orphan_syms -= set((
                        ((_startup_operands_15 := (
                                self.state.get_all,
                                (),
                                {},
                            )), None)[1],
                        (_startup_ticket_15 := _startup_prepare('state.get_all', *_startup_operands_15)),
                        _startup_finish(
                            _startup_ticket_15,
                            _startup_operands_15[0](
                                *_startup_operands_15[1],
                                **(_startup_operands_15[2], (_startup_operands_15 := None))[0],
                            ),
                        ),
                    )[2])

                # ADOPT: a LIVE trading bot must NEVER leave a leveraged exchange
                # position unmanaged. On ANY stateexchange desync (SIM/LIVE toggle,
                # crash, lost state file) pull the REAL entry/size/side/leverage from
                # the exchange and add the position to state: the monitor manages its
                # exits, and the write claims the coin so the scan/rebalance never
                # re-opens it (which would net).
                adopted = []
                unadoptable = list(ambiguous_exchange_bases)
                try:
                    from core.database import try_claim_orphan, remove_open_position
                except Exception:
                    _startup_caught(_startup_scope)
                    def try_claim_orphan(*a, **k): return False
                    def remove_open_position(*a, **k): return None

                def release_orphan_claim(base, reason):
                    try:
                        released = (
                            ((_startup_operands_16 := (
                                    remove_open_position,
                                    (self.BOT_NAME, base),
                                    {},
                                )), None)[1],
                            (_startup_ticket_16 := _startup_prepare('service.remove_open_position', *_startup_operands_16)),
                            _startup_finish(
                                _startup_ticket_16,
                                _startup_operands_16[0](
                                    *_startup_operands_16[1],
                                    **(_startup_operands_16[2], (_startup_operands_16 := None))[0],
                                ),
                            ),
                        )[2]
                        if released is not True:
                            raise RuntimeError(
                                "remove_open_position did not return True"
                            )
                    except Exception as release_exc:
                        _startup_caught(_startup_scope)
                        self._log_error(
                            f"futures release {reason} orphan claim {base}",
                            release_exc,
                        )

                for base in sorted(orphan_syms):
                    if during_shutdown:
                        # A position without local state needs its own entry
                        # and ownership verification before any close.
                        unadoptable.append(base)
                        continue
                    if any(_base_symbol(claim.get('symbol')) == base
                            and _futrend_owned_claim_requires_restore(self, claim) for claim in own_claim_rows):
                        # The actual owned-claim controller already attempted this
                        # generation. Never replace its economics with fee0/Now defaults.
                        unadoptable.append(base)
                        continue
                    p = exchange_open.get(base) or {}
                    info = p.get("info") if isinstance(p.get("info"), dict) else {}
                    try:
                        entry = (
                            _positive_float_or_none(p.get("entryPrice"))
                            or _positive_float_or_none(info.get("entryPrice"))
                            or _positive_float_or_none(info.get("openAvgPrice"))
                        )
                        if entry is None:
                            raise ValueError("invalid exchange entry price")
                        raw_contracts = _position_signed_contracts_or_none(p)
                        if raw_contracts is None:
                            raise ValueError("invalid exchange contracts")
                        contracts = abs(raw_contracts)
                        side = _position_side_or_none(p)
                        lev = (
                            _positive_float_or_none(p.get("leverage"))
                            or _positive_float_or_none((
                                ((_startup_operands_33 := (
                                        self.C,
                                        ('LEVERAGE', 3),
                                        {},
                                    )), None)[1],
                                (_startup_ticket_33 := _startup_prepare('host.C', *_startup_operands_33)),
                                _startup_finish(
                                    _startup_ticket_33,
                                    _startup_operands_33[0](
                                        *_startup_operands_33[1],
                                        **(_startup_operands_33[2], (_startup_operands_33 := None))[0],
                                    ),
                                ),
                            )[2])
                            or 3.0
                        )
                        liq = (
                            _finite_float_or_none(p.get("liquidationPrice"))
                            or _finite_float_or_none(info.get("liquidationPrice"))
                            or 0.0
                        )
                        mm_mode, margin_mode_valid = (
                            _position_margin_mode_evidence(p)
                        )
                        if not margin_mode_valid:
                            raise ValueError("invalid exchange margin mode")
                        if mm_mode is None:
                            mm_mode = _normalized_margin_mode_or_none(
                                (
                                    ((_startup_operands_34 := (
                                            self.C,
                                            ('MARGIN_MODE', 'isolated'),
                                            {},
                                        )), None)[1],
                                    (_startup_ticket_34 := _startup_prepare('host.C', *_startup_operands_34)),
                                    _startup_finish(
                                        _startup_ticket_34,
                                        _startup_operands_34[0](
                                            *_startup_operands_34[1],
                                            **(_startup_operands_34[2], (_startup_operands_34 := None))[0],
                                        ),
                                    ),
                                )[2]
                            )
                        if mm_mode is None:
                            raise ValueError("invalid configured margin mode")
                    except (TypeError, ValueError):
                        _startup_caught(_startup_scope)
                        entry = contracts = lev = liq = 0.0
                        side = None
                        mm_mode = ""
                    if entry <= 0 or contracts <= 0 or side not in ("LONG", "SHORT"):
                        # Validate before claiming: the claim API also accepts an
                        # existing own claim whose recovery evidence must survive.
                        unadoptable.append(base)
                        continue
                    recovered_metadata = dict(own_claim_metadata.get(base, {}))
                    if recovered_metadata.get("claim_release_pending") is True:
                        log_event(
                            f" Reconciliation: {base} claim release is pending; "
                            "adoption deferred",
                            "ERROR",
                        )
                        unadoptable.append(base)
                        continue
                    if recovered_metadata.get("claim_recovery_invalid") is True:
                        log_event(
                            f" Reconciliation: {base} claim recovery metadata "
                            "is invalid; adoption deferred",
                            "ERROR",
                        )
                        unadoptable.append(base)
                        continue
                    cross_chain = recovered_metadata.get("cross_disaster_close_chain_v1")
                    if (recovered_metadata.get("verified_flat_full_exit_v1") is not None
                            or recovered_metadata.get("cross_flat_close_intent_v1") is not None
                            or isinstance(cross_chain, dict) and cross_chain.get("complete") is True):
                        log_event(
                            f" Reconciliation: {base} has a flat close claim "
                            "and an open venue position; adoption deferred",
                            "ERROR",
                        )
                        unadoptable.append(base)
                        continue
                    if cross_chain is not None:
                        log_event(f" Reconciliation: {base} scoped CROSS close claim could not be restored", "ERROR")
                        unadoptable.append(base)
                        continue
                    if 'mexc_terminal_close_orders_v1' in recovered_metadata:
                        log_event(f" Reconciliation: {base} scoped MEXC close claim could not be restored", "ERROR")
                        unadoptable.append(base)
                        continue
                    if recovered_metadata.get("partial_claim_recovery_invalid") is True:
                        log_event(
                            f" Reconciliation: {base} claim-only partial "
                            "accounting evidence is invalid; adoption deferred",
                            "ERROR",
                        )
                        unadoptable.append(base)
                        continue
                    # SQLite serializes competing adoptions. A losing bot must
                    # not manage the position owned by the winner.
                    if (
                        ((_startup_operands_17 := (
                                try_claim_orphan,
                                (self.BOT_NAME, base),
                                {},
                            )), None)[1],
                        (_startup_ticket_17 := _startup_prepare('service.try_claim_orphan', *_startup_operands_17)),
                        _startup_finish(
                            _startup_ticket_17,
                            _startup_operands_17[0](
                                *_startup_operands_17[1],
                                **(_startup_operands_17[2], (_startup_operands_17 := None))[0],
                            ),
                        ),
                    )[2] is not True:
                        continue
                    full = f"{base}/USDT:USDT"
                    try:
                        cs = (
                            ((_startup_operands_18 := (
                                    self._get_contract_size,
                                    (full,),
                                    {},
                                )), None)[1],
                            (_startup_ticket_18 := _startup_prepare('host._get_contract_size', *_startup_operands_18)),
                            _startup_finish(
                                _startup_ticket_18,
                                _startup_operands_18[0](
                                    *_startup_operands_18[1],
                                    **(_startup_operands_18[2], (_startup_operands_18 := None))[0],
                                ),
                            ),
                        )[2]
                    except Exception:
                        _startup_caught(_startup_scope)
                        cs = 1.0
                    pos_type = side
                    if recovered_metadata.get(
                        "funding_booked_on_partials_known"
                    ) is True:
                        partial_claim_amount = _positive_float_or_none(
                            recovered_metadata.pop("partial_claim_amount", None)
                        )
                        partial_claim_side = recovered_metadata.pop(
                            "partial_claim_position_type", None
                        )
                        partial_claim_buy = _positive_float_or_none(
                            recovered_metadata.pop("partial_claim_buy_price", None)
                        )
                        partial_claim_matches = (
                            partial_claim_amount is not None
                            and partial_claim_side == pos_type
                            and partial_claim_buy is not None
                            and math.isclose(
                                partial_claim_amount,
                                contracts,
                                rel_tol=1e-6,
                                abs_tol=1e-9,
                            )
                            and math.isclose(
                                partial_claim_buy,
                                entry,
                                rel_tol=1e-6,
                                abs_tol=1e-9,
                            )
                        )
                        position_info = p.get("info")
                        identity_sources = (
                            p,
                            position_info if isinstance(position_info, dict) else {},
                        )
                        position_has_entry_identity = any(
                            key in source and source.get(key) is not None
                            for source in identity_sources
                            for key in (
                                "entryOrderId",
                                "entry_order_id",
                                "openOrderId",
                                "open_order_id",
                            )
                        )
                        if partial_claim_matches and position_has_entry_identity:
                            position_entry_order_id = (
                                _position_entry_order_id_or_none(p)
                            )
                            intent_entry_order_id = None
                            try:
                                from core.database import get_order_intent
                                partial_intent = (
                                    ((_startup_operands_35 := (
                                            get_order_intent,
                                            (recovered_metadata.get('entry_id'),),
                                            {},
                                        )), None)[1],
                                    (_startup_ticket_35 := _startup_prepare('service.get_order_intent', *_startup_operands_35)),
                                    _startup_finish(
                                        _startup_ticket_35,
                                        _startup_operands_35[0](
                                            *_startup_operands_35[1],
                                            **(_startup_operands_35[2], (_startup_operands_35 := None))[0],
                                        ),
                                    ),
                                )[2]
                                if (
                                    isinstance(partial_intent, dict)
                                    and str(
                                        partial_intent.get("status") or ""
                                    ).strip().upper() == "FINALIZED"
                                ):
                                    intent_entry_order_id = _safe_identifier(
                                        partial_intent.get("exchange_order_id"),
                                        max_length=128,
                                    )
                            except Exception as intent_exc:
                                _startup_caught(_startup_scope)
                                self._log_error(
                                    f"verify partial claim identity {base}",
                                    intent_exc,
                                )
                            partial_claim_matches = (
                                position_entry_order_id is not None
                                and intent_entry_order_id is not None
                                and position_entry_order_id
                                == intent_entry_order_id
                            )
                        if not partial_claim_matches:
                            if 'futures_reduce_fill_ledger_v1' in recovered_metadata:
                                # A new residual amount or entry conflict is not
                                # permission to discard already-consumed fill IDs.
                                log_event(f" Reconciliation: {base} allocation claim does not match the current position; adoption deferred", "ERROR")
                                unadoptable.append(base)
                                continue
                            recovered_metadata.clear()
                            log_event(
                                f" Reconciliation: {base} stale partial claim "
                                "economics ignored because current position shape "
                                "does not match",
                                "ERROR",
                            )
                    claim_amount = recovered_metadata.get(
                        "entry_claim_amount", None
                    )
                    actual_notional = contracts * cs * entry
                    entry_fee = 0.0
                    recovered_buy_time = (
                        ((_startup_operands_26 := (
                                now_utc,
                                (),
                                {},
                            )), None)[1],
                        (_startup_ticket_26 := _startup_prepare('source.now_utc', *_startup_operands_26)),
                        _startup_finish(
                            _startup_ticket_26,
                            _startup_operands_26[0](
                                *_startup_operands_26[1],
                                **(_startup_operands_26[2], (_startup_operands_26 := None))[0],
                            ),
                        ),
                    )[2].strftime("%Y-%m-%d %H:%M:%S")

                    if recovered_metadata.get(
                        "entry_sizing_recovery_pending"
                    ) is True:
                        intent = None
                        intent_lookup_failed = False
                        try:
                            from core.database import get_order_intent
                            intent = (
                                ((_startup_operands_27 := (
                                        get_order_intent,
                                        (recovered_metadata.get('entry_id'),),
                                        {},
                                    )), None)[1],
                                (_startup_ticket_27 := _startup_prepare('service.get_order_intent', *_startup_operands_27)),
                                _startup_finish(
                                    _startup_ticket_27,
                                    _startup_operands_27[0](
                                        *_startup_operands_27[1],
                                        **(_startup_operands_27[2], (_startup_operands_27 := None))[0],
                                    ),
                                ),
                            )[2]
                        except Exception as intent_exc:
                            _startup_caught(_startup_scope)
                            intent_lookup_failed = True
                            self._log_error(
                                f"recover entry sizing evidence {base}", intent_exc
                            )
                        intent_status = (
                            str(intent.get("status") or "").strip().upper()
                            if isinstance(intent, dict)
                            else ""
                        )
                        if intent_lookup_failed or intent_status != "FINALIZED":
                            log_event(
                                f" Reconciliation: {base} pre-state entry intent "
                                "is unavailable or nonterminal; adoption deferred",
                                "ERROR",
                            )
                            unadoptable.append(base)
                            continue
                        sizing_recovery = _validated_entry_sizing_recovery(
                            recovered_metadata,
                            intent,
                            bot_name=self.BOT_NAME,
                            base=base,
                            side=pos_type,
                            contracts=contracts,
                            entry_price=entry,
                            current_time=(
                                ((_startup_operands_36 := (
                                        now_utc,
                                        (),
                                        {},
                                    )), None)[1],
                                (_startup_ticket_36 := _startup_prepare('source.now_utc', *_startup_operands_36)),
                                _startup_finish(
                                    _startup_ticket_36,
                                    _startup_operands_36[0](
                                        *_startup_operands_36[1],
                                        **(_startup_operands_36[2], (_startup_operands_36 := None))[0],
                                    ),
                                ),
                            )[2],
                        )
                        economics_recovery = (
                            sizing_recovery
                            or _validated_entry_sizing_recovery(
                                recovered_metadata,
                                intent,
                                bot_name=self.BOT_NAME,
                                base=base,
                                side=pos_type,
                                contracts=contracts,
                                entry_price=entry,
                                current_time=(
                                    ((_startup_operands_43 := (
                                            now_utc,
                                            (),
                                            {},
                                        )), None)[1],
                                    (_startup_ticket_43 := _startup_prepare('source.now_utc', *_startup_operands_43)),
                                    _startup_finish(
                                        _startup_ticket_43,
                                        _startup_operands_43[0](
                                            *_startup_operands_43[1],
                                            **(_startup_operands_43[2], (_startup_operands_43 := None))[0],
                                        ),
                                    ),
                                )[2],
                                require_settlement_safe=False,
                            )
                        )
                        position_entry_order_id = (
                            _position_entry_order_id_or_none(p)
                        )
                        intent_entry_order_id = (
                            _safe_identifier(
                                intent.get("exchange_order_id"), max_length=128
                            )
                            if isinstance(intent, dict)
                            else None
                        )
                        if (
                            economics_recovery is not None
                            and (
                                position_entry_order_id is None
                                or position_entry_order_id != intent_entry_order_id
                            )
                        ):
                            economics_recovery = None
                            sizing_recovery = None
                        if economics_recovery is None:
                            recovered_metadata[
                                "entry_sizing_recovery_unverified"
                            ] = True
                            log_event(
                                f" Reconciliation: {base} pre-state entry sizing "
                                "could not be generation-verified; adopting without "
                                "a forced rollback marker",
                                "ERROR",
                            )
                        else:
                            recovered_metadata.pop(
                                "entry_sizing_recovery_pending", None
                            )
                            recovered_metadata.pop("entry_claim_opened_at", None)
                            cs = economics_recovery["contract_size"]
                            actual_notional = economics_recovery["actual_notional"]
                            entry_fee = economics_recovery["entry_fee"]
                            recovered_buy_time = economics_recovery["buy_time"]
                            if sizing_recovery is None:
                                recovered_metadata.update({
                                    "entry_sizing_recovery_unverified": True,
                                    "entry_funding_window_unverified": True,
                                })
                            else:
                                recovered_metadata.pop(
                                    "entry_sizing_recovery_unverified", None
                                )
                                recovered_metadata.pop(
                                    "entry_funding_window_unverified", None
                                )
                            if (
                                sizing_recovery is not None
                                and sizing_recovery["oversized"]
                            ):
                                recovered_metadata.update({
                                    "oversize_rollback_pending": True,
                                    "oversize_rollback_reason": (
                                        "Oversized Entry Rollback"
                                    ),
                                    "oversize_intended_notional": (
                                        sizing_recovery["intended_notional"]
                                    ),
                                    "oversize_real_notional": actual_notional,
                                })
                    elif recovered_metadata.get(
                        "oversize_rollback_pending"
                    ) is True:
                        intended_notional = _positive_float_or_none(
                            recovered_metadata.get("oversize_intended_notional")
                        )
                        stored_real_notional = _positive_float_or_none(
                            recovered_metadata.get("oversize_real_notional")
                        )
                        intent = None
                        try:
                            from core.database import get_order_intent
                            intent = (
                                ((_startup_operands_37 := (
                                        get_order_intent,
                                        (recovered_metadata.get('entry_id'),),
                                        {},
                                    )), None)[1],
                                (_startup_ticket_37 := _startup_prepare('service.get_order_intent', *_startup_operands_37)),
                                _startup_finish(
                                    _startup_ticket_37,
                                    _startup_operands_37[0](
                                        *_startup_operands_37[1],
                                        **(_startup_operands_37[2], (_startup_operands_37 := None))[0],
                                    ),
                                ),
                            )[2]
                        except Exception as intent_exc:
                            _startup_caught(_startup_scope)
                            self._log_error(
                                f"verify oversize recovery marker {base}",
                                intent_exc,
                            )
                        sizing_recovery = _validated_entry_sizing_recovery(
                            recovered_metadata,
                            intent,
                            bot_name=self.BOT_NAME,
                            base=base,
                            side=pos_type,
                            contracts=contracts,
                            entry_price=entry,
                            current_time=(
                                ((_startup_operands_44 := (
                                        now_utc,
                                        (),
                                        {},
                                    )), None)[1],
                                (_startup_ticket_44 := _startup_prepare('source.now_utc', *_startup_operands_44)),
                                _startup_finish(
                                    _startup_ticket_44,
                                    _startup_operands_44[0](
                                        *_startup_operands_44[1],
                                        **(_startup_operands_44[2], (_startup_operands_44 := None))[0],
                                    ),
                                ),
                            )[2],
                        )
                        economics_recovery = (
                            sizing_recovery
                            or _validated_entry_sizing_recovery(
                                recovered_metadata,
                                intent,
                                bot_name=self.BOT_NAME,
                                base=base,
                                side=pos_type,
                                contracts=contracts,
                                entry_price=entry,
                                current_time=(
                                    ((_startup_operands_48 := (
                                            now_utc,
                                            (),
                                            {},
                                        )), None)[1],
                                    (_startup_ticket_48 := _startup_prepare('source.now_utc', *_startup_operands_48)),
                                    _startup_finish(
                                        _startup_ticket_48,
                                        _startup_operands_48[0](
                                            *_startup_operands_48[1],
                                            **(_startup_operands_48[2], (_startup_operands_48 := None))[0],
                                        ),
                                    ),
                                )[2],
                                require_settlement_safe=False,
                            )
                        )
                        position_entry_order_id = (
                            _position_entry_order_id_or_none(p)
                        )
                        intent_entry_order_id = (
                            _safe_identifier(
                                intent.get("exchange_order_id"), max_length=128
                            )
                            if isinstance(intent, dict)
                            else None
                        )
                        marker_matches = (
                            sizing_recovery is not None
                            and sizing_recovery["oversized"] is True
                            and position_entry_order_id is not None
                            and position_entry_order_id == intent_entry_order_id
                            and intended_notional is not None
                            and stored_real_notional is not None
                            and _positive_float_or_none(claim_amount) is not None
                            and math.isclose(
                                float(claim_amount),
                                contracts,
                                rel_tol=1e-6,
                                abs_tol=1e-9,
                            )
                            and math.isclose(
                                stored_real_notional,
                                sizing_recovery["actual_notional"],
                                rel_tol=0.01,
                                abs_tol=1e-6,
                            )
                            and math.isclose(
                                intended_notional,
                                sizing_recovery["intended_notional"],
                                rel_tol=1e-9,
                                abs_tol=1e-9,
                            )
                        )
                        if marker_matches:
                            cs = sizing_recovery["contract_size"]
                            actual_notional = sizing_recovery["actual_notional"]
                            entry_fee = sizing_recovery["entry_fee"]
                            recovered_buy_time = sizing_recovery["buy_time"]
                        else:
                            if (
                                economics_recovery is not None
                                and position_entry_order_id is not None
                                and position_entry_order_id
                                == intent_entry_order_id
                                and economics_recovery[
                                    "funding_window_unverified"
                                ] is True
                            ):
                                cs = economics_recovery["contract_size"]
                                actual_notional = economics_recovery[
                                    "actual_notional"
                                ]
                                entry_fee = economics_recovery["entry_fee"]
                                recovered_buy_time = economics_recovery["buy_time"]
                                recovered_metadata[
                                    "entry_funding_window_unverified"
                                ] = True
                            for key in (
                                "oversize_rollback_pending",
                                "oversize_rollback_reason",
                                "oversize_intended_notional",
                                "oversize_real_notional",
                            ):
                                recovered_metadata.pop(key, None)
                            recovered_metadata[
                                "entry_sizing_recovery_unverified"
                            ] = True
                            log_event(
                                f" Reconciliation: {base} stale or mismatched "
                                "oversize rollback marker ignored",
                                "ERROR",
                            )
                    recovered_metadata.pop("entry_claim_amount", None)
                    recovered_metadata.pop("entry_claim_position_type", None)
                    retain_claim_on_state_failure = (
                        _safe_identifier(
                            recovered_metadata.get("entry_id"), max_length=64
                        )
                        is not None
                        or recovered_metadata.get(
                            "entry_sizing_recovery_pending"
                        ) is True
                        or recovered_metadata.get(
                            "entry_sizing_recovery_unverified"
                        ) is True
                        or recovered_metadata.get(
                            "oversize_rollback_pending"
                        ) is True
                    )
                    margin = actual_notional / lev if lev > 0 else 0.0
                    try:
                        from bot_utils import get_maintenance_margin_rate
                        from bot_utils.futures_math import (
                            calc_liquidation_price,
                            distance_to_liquidation_pct,
                        )
                        mm = (
                            ((_startup_operands_19 := (
                                    get_maintenance_margin_rate,
                                    (self.ex, full),
                                    {},
                                )), None)[1],
                            (_startup_ticket_19 := _startup_prepare('service.get_maintenance_margin_rate', *_startup_operands_19)),
                            _startup_finish(
                                _startup_ticket_19,
                                _startup_operands_19[0](
                                    *_startup_operands_19[1],
                                    **(_startup_operands_19[2], (_startup_operands_19 := None))[0],
                                ),
                            ),
                        )[2]
                        if liq <= 0:
                            liq = calc_liquidation_price(entry, lev, pos_type, mm)
                        initial_liq_distance = distance_to_liquidation_pct(
                            entry, liq, pos_type) if liq > 0 else 0.0
                    except Exception:
                        _startup_caught(_startup_scope)
                        initial_liq_distance = 0.0
                    if initial_liq_distance <= 0:
                        initial_liq_distance = max(1.0, 100.0 / max(1.0, lev))
                    adopted_state = None
                    try:
                        adopted_state = {
                            "position_type": pos_type, "buy": entry, "highest": entry,
                            "last_price": entry,
                            "buy_time": recovered_buy_time,
                            "invested_usdt": margin, "leverage": lev,
                            "amount": contracts, "original_amount": contracts,
                            "liquidation_price": liq, "funding_paid": 0.0,
                            "initial_liq_distance": initial_liq_distance,
                            "initial_entry_fee": entry_fee,
                            "fees_paid": entry_fee,
                            "partial_sold": False, "break_even": False,
                            "be_active": False, "adopted": True,
                            "margin_mode": mm_mode,
                        }
                        adopted_state.update(recovered_metadata)
                        if recovered_metadata.get(
                            "funding_booked_on_partials_known"
                        ) is not True:
                            adopted_state["initial_entry_fee"] = entry_fee
                            adopted_state["fees_paid"] = entry_fee
                        adopted_state["adopted"] = True
                        from bot_utils.trade_state import add_position_if_absent

                        added = (
                            ((_startup_operands_20 := (
                                    add_position_if_absent,
                                    (self.state, base, adopted_state),
                                    {},
                                )), None)[1],
                            (_startup_ticket_20 := _startup_prepare('service.add_position_if_absent', *_startup_operands_20)),
                            _startup_finish(
                                _startup_ticket_20,
                                _startup_operands_20[0](
                                    *_startup_operands_20[1],
                                    **(_startup_operands_20[2], (_startup_operands_20 := None))[0],
                                ),
                            ),
                        )[2]
                        if added is None:
                            log_event(
                                f" Reconciliation: {base} adoption was "
                                "superseded by current local state; replacement "
                                "retained",
                                "WARN",
                            )
                            continue
                        if added is False:
                            from bot_utils.trade_state import (
                                promote_position_generation,
                            )

                            pending_fields = {
                                "claim_registry_pending": True,
                                "claim_registry_pending_reason": (
                                    "adoption state.add returned False"
                                ),
                                "adopted": True,
                            }
                            pending_row = dict(adopted_state)
                            pending_row.update(pending_fields)
                            pending = (
                                ((_startup_operands_28 := (
                                        promote_position_generation,
                                        (self.state, base, pending_fields, adopted_state),
                                        {'create_fields': pending_row},
                                    )), None)[1],
                                (_startup_ticket_28 := _startup_prepare('service.promote_position_generation', *_startup_operands_28)),
                                _startup_finish(
                                    _startup_ticket_28,
                                    _startup_operands_28[0](
                                        *_startup_operands_28[1],
                                        **(_startup_operands_28[2], (_startup_operands_28 := None))[0],
                                    ),
                                ),
                            )[2]
                            if pending is None:
                                log_event(
                                    f" Reconciliation: {base} adoption state "
                                    "failure was superseded; replacement retained",
                                    "WARN",
                                )
                                continue
                            if pending is False:
                                raise RuntimeError("state.add returned False")
                        adopted.append(base)
                    except Exception as _ae:
                        _startup_caught(_startup_scope)
                        recovered = None
                        if isinstance(adopted_state, dict):
                            try:
                                from bot_utils.trade_state import (
                                    promote_position_generation,
                                )

                                pending_fields = {
                                    "claim_registry_pending": True,
                                    "claim_registry_pending_reason": (
                                        "adoption state write raised after state mutation"
                                    ),
                                    "adopted": True,
                                }
                                pending_row = dict(adopted_state)
                                pending_row.update(pending_fields)
                                recovered = (
                                    ((_startup_operands_45 := (
                                            promote_position_generation,
                                            (self.state, base, pending_fields, adopted_state),
                                            {'create_fields': pending_row},
                                        )), None)[1],
                                    (_startup_ticket_45 := _startup_prepare('service.promote_position_generation', *_startup_operands_45)),
                                    _startup_finish(
                                        _startup_ticket_45,
                                        _startup_operands_45[0](
                                            *_startup_operands_45[1],
                                            **(_startup_operands_45[2], (_startup_operands_45 := None))[0],
                                        ),
                                    ),
                                )[2]
                            except Exception as state_exc:
                                _startup_caught(_startup_scope)
                                self._log_error(
                                    f"mark adopted claim pending {base}",
                                    state_exc,
                                )
                        if recovered is True:
                            adopted.append(base)
                            self._log_error(f"adopt orphan {base}", _ae)
                            continue
                        if (
                            ((_startup_operands_29 := (
                                    self.state.has,
                                    (base,),
                                    {},
                                )), None)[1],
                            (_startup_ticket_29 := _startup_prepare('state.has', *_startup_operands_29)),
                            _startup_finish(
                                _startup_ticket_29,
                                _startup_operands_29[0](
                                    *_startup_operands_29[1],
                                    **(_startup_operands_29[2], (_startup_operands_29 := None))[0],
                                ),
                            ),
                        )[2]:
                            log_event(
                                f" Reconciliation: {base} adoption failed after "
                                "local state appeared; current generation retained",
                                "WARN",
                            )
                            self._log_error(f"adopt orphan {base}", _ae)
                            continue
                        if not retain_claim_on_state_failure:
                            # Release only an unproven generic orphan claim.
                            release_orphan_claim(base, "failed adoption")
                        self._log_error(f"adopt orphan {base}", _ae)
                        unadoptable.append(base)

                if adopted:
                    log_event(
                        f" Reconciliation: ADOPTED {len(adopted)} untracked exchange "
                        f"position(s)  now MANAGED (SL/Liq/Trailing) + claimed: "
                        f"{', '.join(sorted(adopted))}", "WARN")
                    try:
                        if not bool(getattr(self, "simulation", True)):
                            send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                                f" [{self.BOT_NAME}] Adopted {len(adopted)} untracked "
                                f"position(s):\n{', '.join(sorted(adopted))}\n"
                                f"Now managed (stop-loss + liquidation protection).")
                    except Exception as e:
                        _startup_caught(_startup_scope)
                        log_event(f"Telegram failed: {e}", "WARN")
                if unadoptable:
                    log_event(
                        f" Reconciliation: {len(unadoptable)} exchange position(s) "
                        f"could NOT be safely reconciled/adopted  CHECK MANUALLY: "
                        f"{', '.join(sorted(unadoptable))}", "WARN")
                    try:
                        if not bool(getattr(self, "simulation", True)):
                            send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                                f" [{self.BOT_NAME}] {len(unadoptable)} position(s) could "
                                f"not be safely reconciled/adopted:\n"
                                f"{', '.join(sorted(unadoptable))}\n"
                                f"Check manually on the exchange.")
                    except Exception as e:
                        _startup_caught(_startup_scope)
                        log_event(f"Telegram failed: {e}", "WARN")
                if not orphan_syms:
                    retained = (
                        ((_startup_operands_5 := (
                                self.state.get_all,
                                (),
                                {},
                            )), None)[1],
                        (_startup_ticket_5 := _startup_prepare('state.get_all', *_startup_operands_5)),
                        _startup_finish(
                            _startup_ticket_5,
                            _startup_operands_5[0](
                                *_startup_operands_5[1],
                                **(_startup_operands_5[2], (_startup_operands_5 := None))[0],
                            ),
                        ),
                    )[2]
                    missing = set(retained) - set(exchange_open)
                    if missing:
                        log_event(
                            f" Reconciliation: {len(missing)} local record(s) "
                            "awaiting reconciliation/accounting; state retained",
                            "WARN",
                        )
                    else:
                        # No orphans alone is not proof of matching sides,
                        # quantities, claims or completed accounting.
                        log_event(
                            " Reconciliation: exchange snapshot checked; "
                            f"{len(retained)} local record(s) retained", "INFO",
                        )
                try:
                    from trading.runtime_observability import emit_startup_integrity
                    exchange_layer = {}
                    for base, position in exchange_open.items():
                        side = _position_side_or_none(position) or ""
                        exchange_layer[base] = {
                            "amount": _position_contracts_or_none(position),
                            "direction": side,
                        }
                    integrity_report = (
                        ((_startup_operands_6 := (
                                emit_startup_integrity,
                                (),
                                {'bot_name': self.BOT_NAME, 'mode': 'LIVE', 'state_rows': (
                                    ((_startup_operands_30 := (
                                            self.state.get_all,
                                            (),
                                            {},
                                        )), None)[1],
                                    (_startup_ticket_30 := _startup_prepare('state.get_all', *_startup_operands_30)),
                                    _startup_finish(
                                        _startup_ticket_30,
                                        _startup_operands_30[0](
                                            *_startup_operands_30[1],
                                            **(_startup_operands_30[2], (_startup_operands_30 := None))[0],
                                        ),
                                    ),
                                )[2], 'exchange_rows': exchange_layer, 'telemetry_phase': telemetry_phase},
                            )), None)[1],
                        (_startup_ticket_6 := _startup_prepare('service.emit_startup_integrity', *_startup_operands_6)),
                        _startup_finish(
                            _startup_ticket_6,
                            _startup_operands_6[0](
                                *_startup_operands_6[1],
                                **(_startup_operands_6[2], (_startup_operands_6 := None))[0],
                            ),
                        ),
                    )[2]
                    record_integrity = getattr(
                        self, "_record_position_integrity_health", None
                    )
                    if callable(record_integrity):
                        (
                            ((_startup_operands_21 := (
                                    record_integrity,
                                    (integrity_report,),
                                    {'telemetry_phase': telemetry_phase},
                                )), None)[1],
                            (_startup_ticket_21 := _startup_prepare('host._record_position_integrity_health', *_startup_operands_21)),
                            _startup_finish(
                                _startup_ticket_21,
                                _startup_operands_21[0](
                                    *_startup_operands_21[1],
                                    **(_startup_operands_21[2], (_startup_operands_21 := None))[0],
                                ),
                            ),
                        )[2]
                except Exception:
                    _startup_caught(_startup_scope)
                    pass
                managed_symbols = set((
                    ((_startup_operands_7 := (
                            self.state.get_all,
                            (),
                            {},
                        )), None)[1],
                    (_startup_ticket_7 := _startup_prepare('state.get_all', *_startup_operands_7)),
                    _startup_finish(
                        _startup_ticket_7,
                        _startup_operands_7[0](
                            *_startup_operands_7[1],
                            **(_startup_operands_7[2], (_startup_operands_7 := None))[0],
                        ),
                    ),
                )[2])
                reconciliation_ok = (
                    exchange_snapshot_complete
                    and not ambiguous_exchange_bases
                    and not unadoptable
                    and claim_registry_verified
                    and set(exchange_open).issubset(
                        managed_symbols | foreign_claimed_bases
                    )
                )
                if reconciliation_ok:
                    position_snapshot = {
                        "complete": True,
                        "open_bases": frozenset(exchange_open),
                        "ambiguous_bases": frozenset(ambiguous_exchange_bases),
                    }
                    if self.BOT_NAME == "CROSS":
                        from threading import get_ident

                        position_snapshot["cross_thread"] = get_ident()
                    self._entry_recovery_position_snapshot = position_snapshot
                return _startup_return(_startup_scope, reconciliation_ok)
            except Exception as e:
                _startup_caught(_startup_scope)
                self._log_error("reconciliation", e)
                return _startup_return(_startup_scope, False)


    def _still_open_on_exchange(
        self,
        sym: str,
        expected_side: str | None = None,
    ) -> bool:
        """Authoritative single-symbol position re-fetch (M-6).

        The batch snapshot can transiently report a real position with 0
        contracts; two such glitches in a row pass the 2-strike gate and would
        book a phantom offline-close, then re-adopt next cycle. Before that
        irreversible booking we re-fetch JUST this symbol. Returns True if the
        expected target leg is still present OR the fetch can't confirm it's
        gone, so the caller DEFERS rather than booking on doubt. False is
        returned only when the exchange authoritatively reports that target
        leg flat."""
        full = f"{sym}/USDT:USDT"

        try:
            from bot_utils.futures_order import fetch_open_position
            position, unavailable = fetch_open_position(
                self.ex,
                full,
                expected_position_side=expected_side,
                _api_endpoint_prefix="futures_reconcile_fetch_positions_",
                _api_critical=True,
            )
        except Exception as e:
            self._log_error(f"reconcile re-fetch {sym}", e)
            return True  # can't confirm closed  conservative: defer
        return unavailable or position is not None

    def _record_offline_close(self, sym: str, state_row: dict) -> bool:
        """When reconciliation finds a position gone from the exchange,
        write a trade record so the PnL shows up in dashboards.

        Sources for the close price (priority order):
          1. fetch_order_history for this symbol  find the most recent
             reduceOnly fill (the actual close price)

        A later current ticker is not evidence of the historical execution.
        Missing fill history therefore keeps state for a later retry.

        Sign: matches the bot's normal close logic. The fee is estimated
        from the standard taker rate since we have no order dict.

        Notes:
          Best-effort only. Wrapped in broad except so a failure here
            returns False when accounting could not be written; callers must
            keep state in that case so recovery can retry.
          A Telegram heads-up is sent so the user notices the close
            (especially important for liquidations during long downtime).
        """
        if self.BOT_NAME == 'FUTREND' and self.simulation is False:
            from trading.futrend_close_policy import reconcile_futrend_physical_offline
            from trading.original_runtime_capture import invoke_original
            return invoke_original(self, 'private_physical_offline',
                lambda: {'symbol': sym + '/USDT:USDT', 'row': state_row},
                reconcile_futrend_physical_offline, (self, sym, state_row))
        if any(state_row.get(key) is not None and state_row.get(key) is not False
                for key in ('claim_registry_pending', 'claim_conflict')):
            return False
        if state_row.get("entry_price_unverified") is True:
            opening_fields = ('entry_id', 'buy_time', 'position_type')
            expected_opening = tuple(state_row.get(key) for key in opening_fields)
            # All production offline-close callers already own close_lock:
            # reconcile, monitor recovery, FUTREND recovery, and launcher.
            if not _recovery_call('service._heal_futures_entry_price_basis', _heal_futures_entry_price_basis, (self, sym, state_row,), {'already_locked': True}):
                return False
            state_row = _recovery_call('state.get', _recovery_attr('resolve.host.state', self, 'state').get, (sym,), {})
            if (not isinstance(state_row, dict)
                    or tuple(state_row.get(key) for key in opening_fields) != expected_opening):
                return False
            if state_row.get("accounting_pending_partials"):
                return False
        from core.logger import log_event, send_telegram
        from core.database import save_trade_db
        TELEGRAM_TOKEN, TELEGRAM_CHAT_ID = _recovery_imports('source.telegram_credentials', 'config.telegram_config', ('TELEGRAM_TOKEN', 'TELEGRAM_CHAT_ID'))
        from bot_utils import (
            futures_contract_size_or_none,
            safe_proportional_fee,
            safe_remaining_funding,
        )
        from bot_utils.futures_order import FUTURES_DEFAULT_TAKER_FEE

        try:
            from bot_utils.trade_state import (
                validated_close_accounting_mode_or_none,
            )
            accounting_mode_is_sim = _recovery_call('service.validated_close_accounting_mode_or_none', validated_close_accounting_mode_or_none, (state_row, getattr(self, "simulation", None),), {})
            if accounting_mode_is_sim is None:
                _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close skipped - accounting mode "
                    "conflicts with runtime", "ERROR",), {})
                return False
            entry = _positive_float_or_none(state_row.get("buy"))
            amount = _positive_abs_float_or_none(state_row.get("amount"))
            pos_type = state_row.get("position_type", "LONG")
            lev = _positive_float_or_none(state_row.get("leverage", 1))
            margin = _nonnegative_float_or_none(state_row.get("invested_usdt"))
            buy_time = state_row.get("buy_time", "")
            receipt_sell_time = None
            receipt_order_id = None
            history_through_ms = None
            frozen_order = None
            cross_frozen_fragment = None
            raw_amount = 0.0
            frozen_flat = state_row.get("verified_flat_pending_accounting") is True
            live_futures = self.BOT_NAME == "FUTURES" and not accounting_mode_is_sim
            pending_accounting = bool(state_row.get("accounting_pending"))
            pending_price = (
                _positive_float_or_none(state_row.get("accounting_pending_sell_price"))
                if pending_accounting else None
            )
            if (self.BOT_NAME == "CROSS" and pending_accounting
                    and "accounting_pending_liquidation_price" in state_row
                    and pending_price is None):
                # A receipt cannot replace one operand of an existing booking.
                return False
            cid = state_row.get("full_exit_client_order_id") if live_futures else None
            flat_context = state_row.get("verified_flat_full_exit_v1") if live_futures else None
            if cid and not pending_accounting and not (frozen_flat and flat_context):
                return False
            if frozen_flat:
                from bot_utils.close_fragments import pending_close_values

                raw_amount, raw_price, raw_fee, raw_oid = _recovery_call('service.pending_close_values', pending_close_values, (state_row,), {})
                if live_futures and raw_amount == 0 and flat_context is None and pending_price is None:
                    # Legacy flatness alone cannot scope fills to this close.
                    return False
                if raw_amount > 0 or flat_context is not None:
                    raw_time = _safe_identifier(
                        state_row.get("verified_flat_at") or state_row.get("verified_flat_time"),
                        max_length=64,
                    )
                    parsed_time = _utc_datetime_or_none(raw_time)
                    opened_time = _utc_datetime_or_none(buy_time)
                    ceiling_ms = _recovery_call('service._offline_trade_future_ceiling_ms', _offline_trade_future_ceiling_ms, (), {})
                    if (amount is None
                            or (raw_amount > 0 and (raw_price <= 0 or raw_oid is None))
                            or parsed_time is None or opened_time is None
                            or parsed_time < opened_time or ceiling_ms is None
                            or parsed_time.timestamp() * 1000 > ceiling_ms):
                        return False
                    receipt_sell_time = parsed_time.strftime("%Y-%m-%d %H:%M:%S")
                    if math.isclose(raw_amount, amount, rel_tol=1e-9, abs_tol=1e-12):
                        receipt_order_id = raw_oid
                    elif live_futures and raw_amount < amount:
                        started_ms = _entry_trade_boundary_ms(buy_time)
                        oid = raw_oid
                        if flat_context is not None:
                            from core.futures_bot_exits import _futures_order_lookup_since_ms

                            if (type(flat_context) is not dict
                                    or flat_context.get("entry_id") != state_row.get("entry_id")
                                    or order_id_text_or_none(cid) is None
                                    or flat_context.get("client_order_id") != cid
                                    or state_row.get("full_exit_position_side") != pos_type
                                    or state_row.get("full_exit_mode") != "LIVE"
                                    or state_row.get("full_exit_base_filled_amount") != 0.0):
                                return False
                            oid = order_id_text_or_none(flat_context.get("order_id"))
                            if raw_amount > 0 and oid != raw_oid:
                                return False
                            intent_start = _futures_order_lookup_since_ms(
                                state_row.get("full_exit_created_at")
                            )
                            if started_ms is None or intent_start is None:
                                return False
                            started_ms = max(started_ms, intent_start)
                        if started_ms is None or (oid is None and cid is None):
                            return False
                        history_through_ms = round(parsed_time.timestamp() * 1000)
                        frozen_order = (oid, cid, raw_amount, raw_amount * raw_price, started_ms)
                        raw_amount = 0.0
                    elif (self.BOT_NAME == "CROSS" and not accounting_mode_is_sim
                          and 0 < raw_amount < amount):
                        history_through_ms = round(parsed_time.timestamp() * 1000)
                        cross_frozen_fragment = (raw_oid, raw_amount, raw_price, raw_fee)
                        raw_amount = 0.0
                    else:
                        return False
            initial_entry_fee = _finite_float_or_none(state_row.get(
                "initial_entry_fee", state_row.get("fees_paid", 0))) or 0.0
            funding_total = _finite_float_or_none(
                state_row.get("funding_paid", 0))
            funding_resolution = {}
            if funding_total is None:
                funding_total = 0.0
            funding_requires_history = (
                state_row.get("entry_funding_window_unverified") is True
                or state_row.get(
                    "accounting_pending_funding_unverified"
                ) is True
            )
            funding_notional = (
                margin * lev
                if margin is not None and lev is not None
                else None
            )
            if funding_notional is not None:
                from bot_utils.futures_funding import (
                    funding_amount_is_plausible,
                )

                pending_funding = _finite_float_or_none(
                    state_row.get("accounting_pending_funding_paid")
                )
                if (
                    not _recovery_call('service.funding_amount_is_plausible', funding_amount_is_plausible, (funding_total, funding_notional,), {})
                    or (
                        pending_funding is not None
                        and not _recovery_call('service.funding_amount_is_plausible', funding_amount_is_plausible, (pending_funding, funding_notional,), {})
                    )
                ):
                    funding_requires_history = True
            funding_requires_history = funding_requires_history and not accounting_mode_is_sim
            funding_booked = _finite_float_or_none(
                state_row.get("funding_booked_on_partials", 0))
            if funding_booked is None:
                funding_booked = 0.0
            partial_sold = _is_true_bool(state_row.get("partial_sold"))
            original_amount = _positive_abs_float_or_none(
                state_row.get("original_amount"))
            if original_amount is None and partial_sold:
                _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close record skipped  invalid "
                    f"original_amount for partial position", "WARN",), {})
                return False
            if original_amount is None:
                original_amount = amount
            liq_price = _positive_float_or_none(
                state_row.get("liquidation_price")) or 0.0

            if entry is None or amount is None or lev is None or margin is None:
                _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close record skipped  invalid "
                    f"state (entry={entry}, amount={amount})", "WARN",), {})
                return False

            symbol_full = f"{sym}/USDT:USDT"

            # Try to find the actual close price from order history
            close_price = 0.0
            close_fee_actual = 0.0
            close_source = "estimate"
            history_ledger = None
            order_coverage_complete = False
            if pending_accounting and self.BOT_NAME == 'FUTREND' and not accounting_mode_is_sim:
                try:
                    from trading.futrend_original_order_coverage import FIELD, final_reserved
                    if FIELD in state_row:
                        order_coverage_complete = final_reserved(self, symbol_full, state_row, amount)
                except (TypeError, ValueError, OverflowError, AttributeError):
                    order_coverage_complete = False
            # An explicitly SIM-bound pending close has modelled fills and
            # no exchange reduce ledger. Any present ledger still needs proof.
            from trading.position_cash_runtime import (
                MEXC_CLOSE_CID_FIELD, is_mexc_whole_position_cash, mexc_whole_close_client_id,
                resolve_mexc_whole_position_cash, is_position_cash_candidate,
            )
            mexc_whole_cash = not accounting_mode_is_sim and is_mexc_whole_position_cash(
                self.ex, state_row, bot_name=self.BOT_NAME)
            mexc_close_cid = mexc_whole_close_client_id(state_row) if mexc_whole_cash else None
            mexc_priced_receipt = (mexc_close_cid and frozen_flat and receipt_order_id is not None
                and receipt_order_id == state_row.get('accounting_pending_exchange_order_id')
                and raw_price == pending_price and math.isclose(raw_amount, amount, rel_tol=1e-9))
            explicit_sim_wal = accounting_mode_is_sim and state_row.get("accounting_pending_mode_is_sim") is True
            if pending_accounting and not order_coverage_complete and not mexc_priced_receipt and (
                    (partial_sold and not explicit_sim_wal)
                    or 'futures_reduce_fill_ledger_v1' in state_row):
                # Partial history consumption cannot qualify a final pending
                # price, even alongside a distinct full receipt. Only a prior
                # final WAL's exact generation/account-bound allocation permits
                # replay of its captured values; ambiguous legacy WAL stays pending.
                try:
                    from trading.futures_reduce_fill_ledger import validate_ledger, runtime_scope
                    pending_ledger = validate_ledger(state_row.get('futures_reduce_fill_ledger_v1'),
                        row=state_row, symbol=symbol_full, scope=runtime_scope(self))
                    final_consumer = f"offline-final:{state_row.get('entry_id')}:{amount:.12g}"
                    reserved = sum(allocation['contracts'] for fill in pending_ledger['fills']
                        for allocation in fill['allocations']
                        if allocation['consumer_id'] == final_consumer)
                    if not math.isclose(reserved, amount, rel_tol=1e-9, abs_tol=1e-12):
                        return False
                except (TypeError, ValueError, OverflowError):
                    return False
            if pending_price is not None:
                close_price = pending_price
                close_source = "accounting_pending"
            if close_price <= 0 and raw_amount > 0:
                # Preserve the stored fee (including estimates/rebates), not
                # a newly inferred venue fee, and the exact durable identity.
                close_price, close_fee_actual = raw_price, raw_fee
                close_source = "durable_full_receipt"
            if close_price <= 0:
                if self.BOT_NAME == "CROSS" and not accounting_mode_is_sim:
                    from core.futures_bot_exits import _futures_exit_intent_schema_status

                    present, _valid = _futures_exit_intent_schema_status(state_row, "full")
                    if present:
                        # General fills cannot resolve a pending owner intent.
                        # The original CROSS close path looks up its CID.
                        return False
                history = _recovery_call('service._find_futures_external_close_price', _find_futures_external_close_price,
                    (self, symbol_full, amount,), dict(allow_ticker=False, pos_type=pos_type, buy_time=buy_time,
                        state_row=state_row, allocation_id=f"offline-final:{state_row.get('entry_id')}:{amount:.12g}",
                         with_allocations=True,
                         **({"history_through_ms": history_through_ms, "frozen_order": frozen_order}
                            if history_through_ms is not None else {}),
                         **({"cross_frozen_fragment": cross_frozen_fragment}
                            if cross_frozen_fragment is not None else {})))
                if type(history) is tuple and len(history) == 4:
                    close_price, close_fee_actual, close_source, history_ledger = history
                    if close_price > 0:
                        try:
                            from trading.futures_reduce_fill_ledger import validate_ledger
                            history_ledger = validate_ledger(history_ledger, row=state_row, symbol=symbol_full)
                        except (TypeError, ValueError, OverflowError):
                            close_price, close_fee_actual, close_source, history_ledger = 0.0, 0.0, 'unavailable', None
                else:
                    close_price, close_fee_actual, close_source = 0.0, 0.0, 'unavailable'

            if close_price <= 0:
                # A liquidation threshold is not evidence of an execution.
                _recovery_leaf('service.log_event', log_event, (f" {sym}: cannot determine offline-close price  "
                    f"skipping DB record. State kept for retry.", "WARN",), {})
                return False

            from bot_utils.futures_funding import freeze_funding_close_time
            sell_time = _recovery_call('service.freeze_funding_close_time', freeze_funding_close_time, (_recovery_attr('resolve.host.state', self, 'state'), sym, state_row, state_row.get("accounting_pending_sell_time") or receipt_sell_time
                or _recovery_leaf('source.now_utc', now_utc, (), {}).strftime("%Y-%m-%d %H:%M:%S"),), {'require_current_opening': True})
            if sell_time is None:
                return False
            private_cash_size = _positive_float_or_none(state_row.get("entry_contract_size"))
            private_cash_candidate = (not accounting_mode_is_sim and is_position_cash_candidate(
                state_row, bot_name=self.BOT_NAME, symbol=sym, contract_size=private_cash_size))
            retained_cash = state_row.get("accounting_pending_funding_evidence")
            private_cash_policy = not mexc_whole_cash and (private_cash_candidate or (
                type(retained_cash) is dict and retained_cash.get("schema_version") == 2))
            from bot_utils.futures_funding import has_pending_funding_scope_conflict
            if (not accounting_mode_is_sim and not private_cash_policy and not mexc_whole_cash
                    and has_pending_funding_scope_conflict(state_row)):
                _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry,
                    (self, sym, state_row), {})
                return False
            if funding_requires_history and not private_cash_policy and not mexc_whole_cash:
                from bot_utils.futures_funding import fetch_realized_funding, live_close_funding_evidence

                exact_funding = _recovery_call('service.fetch_realized_funding', fetch_realized_funding, (_recovery_attr('resolve.host.ex', self, 'ex'), symbol_full, buy_time,), {'until_time_str': sell_time, 'notional_usdt': funding_notional, '_history_evidence': funding_resolution, '_expected_position_type': pos_type})
                if exact_funding is None:
                    retry_options = {}
                    if funding_resolution.get("position_scope_conflict") is True:
                        pending_funding = _finite_float_or_none(state_row.get('accounting_pending_funding_paid'))
                        close_order_id = state_row.get('accounting_pending_exchange_order_id') or receipt_order_id
                        evidence = _recovery_call('service.live_close_funding_evidence', live_close_funding_evidence,
                            (), {'bot_name': self.BOT_NAME, 'symbol': sym, 'row': state_row,
                                 'sell_time': sell_time, 'closed_amount': amount, 'contract_size': private_cash_size,
                                 'booked_cost': funding_total if pending_funding is None else pending_funding,
                                 'resolution': funding_resolution, 'exchange_order_id': close_order_id})
                        retry_options['funding_scope_conflict'] = evidence
                    retry_delay = _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry,
                        (self, sym, state_row,), retry_options)
                    _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close accounting deferred; exact "
                        f"funding history unavailable; retry in {retry_delay:.0f}s", "ERROR",), {})
                    return False
                funding_total = exact_funding

            # Calculate PnL the same way the bot's normal close does
            if pos_type == "LONG":
                price_move_pct = ((close_price - entry) / entry) * 100
            else:  # SHORT
                price_move_pct = ((entry - close_price) / entry) * 100
            # Keep price-derived excursion evidence independent of the frozen
            # PnL percentage, which legacy pending payloads may override below.
            close_move_pct = price_move_pct

            # Margin  move  leverage = realized P&L on margin
            pnl_pct_margin = price_move_pct * lev
            gross_pnl = (margin * pnl_pct_margin / 100) if margin > 0 else 0.0

            # Estimate close fee (no order dict available).
            # Include contract_size  `amount` is in CONTRACTS, so for
            # contract_size != 1 coins the fee would otherwise be understated by
            # that factor. Mirrors the live close/partial paths.
            pending_fee_total = None
            if pending_accounting and close_source == "accounting_pending":
                pending_fee_total = _finite_float_or_none(
                    state_row.get("accounting_pending_fees_usdt")
                )
            if pending_fee_total is not None:
                close_fee = pending_fee_total
            elif (
                _futures_close_fee_is_known(close_source)
                and math.isfinite(close_fee_actual)
            ):
                close_fee = close_fee_actual
            else:
                durable_contract_size, _cs = (
                    _durable_contract_size_evidence(state_row)
                )
                if not durable_contract_size:
                    _cs = _recovery_call('service.futures_contract_size_or_none', futures_contract_size_or_none, (getattr(self, "ex", None), symbol_full,), {})
                if _cs is None:
                    _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close fee cannot be estimated "
                        "without verified contract size; state kept for "
                        "retry", "WARN",), {})
                    return False
                close_fee = _estimate_futures_close_fee_usdt(
                    amount, _cs, close_price, FUTURES_DEFAULT_TAKER_FEE
                )
            entry_fee = _recovery_call('service.safe_proportional_fee', safe_proportional_fee, (initial_entry_fee, amount, original_amount,), {'partial_sold': partial_sold})
            funding_pd = _recovery_call('service.safe_remaining_funding', safe_remaining_funding, (funding_total, amount, original_amount,), {'partial_sold': partial_sold, 'booked_on_partials': funding_booked, 'booked_on_partials_known': state_row.get("funding_booked_on_partials_known") is True})
            if funding_resolution.get("source") == "private_account_payments":
                from bot_utils.futures_funding import allocate_private_funding_remaining
                funding_pd = _recovery_call('service.allocate_private_funding_remaining', allocate_private_funding_remaining, (funding_total, state_row,), {})
                if funding_pd is None:
                    _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (self, sym, state_row,), {})
                    return False

            # Net PnL  fees and funding deducted. If emergency-close already
            # flattened the exchange position but DB accounting failed, prefer
            # its captured realized values over a later ticker estimate.
            net_pnl = round(gross_pnl - entry_fee - close_fee - funding_pd, 4)
            if pending_accounting and close_source == "accounting_pending":
                if pending_fee_total is not None:
                    entry_fee = 0.0
                    close_fee = pending_fee_total
                if funding_requires_history:
                    net_pnl = round(
                        gross_pnl - entry_fee - close_fee - funding_pd,
                        4,
                    )
                else:
                    pending_pnl = _finite_float_or_none(
                        state_row.get("accounting_pending_profit_usdt"))
                    if pending_pnl is not None:
                        net_pnl = pending_pnl
                    pending_funding = _finite_float_or_none(
                        state_row.get("accounting_pending_funding_paid"))
                    if pending_funding is not None:
                        funding_pd = pending_funding
                pending_pct = _finite_float_or_none(
                    state_row.get("accounting_pending_profit_pct"))
                if pending_pct is not None:
                    price_move_pct = pending_pct
            mfe_pct = _finite_float_or_none(
                state_row.get("accounting_pending_mfe_pct"))
            if mfe_pct is None:
                mfe_pct = _finite_float_or_none(state_row.get("max_profit_pct"))
            mae_pct = _finite_float_or_none(
                state_row.get("accounting_pending_mae_pct"))
            if mae_pct is None:
                mae_pct = _finite_float_or_none(state_row.get("min_profit_pct"))
            # Repair legacy replay excursions before the existing durable WAL
            # gate. Do not alter its captured price, PnL, fees or funding.
            mfe_pct = max(0.0, close_move_pct, mfe_pct or 0.0)
            mae_pct = min(0.0, close_move_pct, mae_pct or 0.0)
            giveback_pct = max(0.0, mfe_pct - close_move_pct)

            durable_close_reason = (
                state_row.get("verified_flat_reason")
                if live_futures and close_source == "durable_full_receipt" else None
            )
            if live_futures and close_source == "durable_full_receipt" and cid:
                from trading.futures_partial_exit_policy import full_exit_reason

                durable_close_reason = full_exit_reason(state_row) or durable_close_reason
            reason = str(state_row.get("accounting_pending_reason")
                         or durable_close_reason or f"Offline close ({close_source})")

            if not all(math.isfinite(v) for v in (
                entry, amount, lev, margin, initial_entry_fee, funding_total,
                funding_booked, original_amount, liq_price, close_price,
                close_fee, entry_fee, funding_pd, price_move_pct, net_pnl,
            )):
                _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close record skipped  "
                    f"non-finite accounting value", "WARN",), {})
                return False

            trade_liquidation_price = liq_price
            if ((self.BOT_NAME == "FUTURES" and accounting_mode_is_sim or self.BOT_NAME == "CROSS")
                    and close_source == "accounting_pending"
                    and "accounting_pending_liquidation_price" in state_row):
                frozen_liq = state_row["accounting_pending_liquidation_price"]
                trade_liquidation_price = _finite_float_or_none(frozen_liq)
                if frozen_liq is not None and trade_liquidation_price is None:
                    return False
                if self.BOT_NAME == "CROSS" and frozen_liq is not None and (
                        type(frozen_liq) not in (int, float) or trade_liquidation_price < 0):
                    return False

            accounting_exchange_order_id = state_row.get(
                "accounting_pending_exchange_order_id"
            ) or receipt_order_id
            entry_quality_score = state_row.get(
                "accounting_pending_entry_quality_score",
                state_row.get("entry_quality_score"),
            )
            entry_quality_label = state_row.get(
                "accounting_pending_entry_quality_label",
                state_row.get("entry_quality_label"),
            )
            entry_quality_reasons = state_row.get(
                "accounting_pending_entry_quality_reasons",
                state_row.get("entry_quality_reasons"),
            )
            funding_evidence = state_row.get("accounting_pending_funding_evidence")
            if private_cash_policy:
                if not private_cash_candidate:
                    _recovery_call('service._defer_offline_accounting_retry',
                        _defer_offline_accounting_retry, (self, sym, state_row,), {})
                    return False
                frozen_private_cash = (pending_accounting
                    and state_row.get("accounting_pending_funding_unverified") is not True
                    and type(funding_evidence) is dict and funding_evidence.get("schema_version") == 2)
                if frozen_private_cash:
                    from trading.position_cash_runtime import frozen_position_cash_fragment
                    frozen = frozen_position_cash_fragment(state_row, bot_name=self.BOT_NAME,
                        symbol=sym, sell_time=sell_time, closed_amount=amount,
                        contract_size=private_cash_size, exchange_order_id=accounting_exchange_order_id)
                    net_pnl = _finite_float_or_none(state_row.get("accounting_pending_profit_usdt"))
                    if frozen is None or net_pnl is None:
                        return False
                    funding_pd, funding_evidence = frozen
                else:
                    from trading.position_cash_runtime import resolve_position_cash_fragment
                    resolved = _recovery_call('service.resolve_position_cash_fragment',
                        resolve_position_cash_fragment,
                        (_recovery_attr('resolve.host.ex', self, 'ex'),),
                        {'bot_name': self.BOT_NAME, 'symbol': sym, 'row': state_row,
                         'sell_time': sell_time, 'closed_amount': amount,
                         'contract_size': private_cash_size,
                         'exchange_order_id': accounting_exchange_order_id})
                    if resolved is None:
                        _recovery_call('service._defer_offline_accounting_retry',
                            _defer_offline_accounting_retry, (self, sym, state_row,), {})
                        return False
                    funding_pd, funding_evidence = resolved
                    net_pnl = round(gross_pnl - entry_fee - close_fee - funding_pd, 4)
            elif mexc_whole_cash:
                cash_size = private_cash_size or _positive_float_or_none(state_row.get('contract_size'))
                resolved = _recovery_call('service.resolve_mexc_whole_position_cash', resolve_mexc_whole_position_cash,
                    (_recovery_attr('resolve.host.ex', self, 'ex'),),
                    {'bot_name': self.BOT_NAME, 'symbol': sym, 'row': state_row, 'sell_time': sell_time,
                     'closed_amount': amount, 'contract_size': cash_size, 'exchange_order_id': accounting_exchange_order_id,
                     'close_client_order_id': mexc_close_cid})
                if resolved is None:
                    _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry,
                        (self, sym, state_row,), {})
                    return False
                funding_pd, funding_evidence = resolved
                sell_time = funding_evidence['binding']['sell_time']
                net_pnl = round(gross_pnl - entry_fee - close_fee - funding_pd, 4)
            elif not accounting_mode_is_sim and (funding_requires_history or not pending_accounting):
                from bot_utils.futures_funding import live_close_funding_evidence
                funding_cs = _positive_float_or_none(state_row.get("entry_contract_size"))
                if funding_cs is None:
                    funding_cs = _recovery_call('service.futures_contract_size_or_none', futures_contract_size_or_none, (_recovery_attr('resolve.host.ex', self, 'ex'), symbol_full,), {})
                funding_evidence = _recovery_call('service.live_close_funding_evidence', live_close_funding_evidence, (), {'bot_name': self.BOT_NAME, 'symbol': sym, 'row': state_row, 'sell_time': sell_time, 'closed_amount': amount, 'contract_size': funding_cs, 'booked_cost': funding_pd, 'resolution': funding_resolution, 'exchange_order_id': accounting_exchange_order_id})
            if accounting_mode_is_sim and not pending_accounting:
                from bot_utils.futures_funding import sim_fragment_funding
                funding_cs = _positive_float_or_none(state_row.get("entry_contract_size"))
                if funding_cs is None:
                    funding_cs = _recovery_call('service.futures_contract_size_or_none', futures_contract_size_or_none, (_recovery_attr('resolve.host.ex', self, 'ex'), symbol_full,), {})
                funding_pd, funding_evidence = _recovery_call('service.sim_fragment_funding', sim_fragment_funding, (_recovery_attr('resolve.host.ex', self, 'ex'),), {'bot_name': self.BOT_NAME, 'symbol': sym, 'row': state_row, 'sell_time': sell_time, 'closed_amount': amount, 'contract_size': funding_cs, 'exchange_order_id': accounting_exchange_order_id})
                net_pnl = round(gross_pnl - entry_fee - close_fee - funding_pd, 4)
            from trading.cross_close_evidence import (
                DISASTER_CLOSE_CHAIN, DISASTER_CLOSE_FILL, FIELD as cross_close_field, disaster_close_hours,
                validate_close_evidence, validate_disaster_close_chain,
            )

            close_evidence = state_row.get(cross_close_field)
            receipt_disaster_hours = None
            if close_evidence is not None:
                from core.cross_bot import CrossBot

                if (self.BOT_NAME != "CROSS" or accounting_mode_is_sim or not accounting_exchange_order_id
                        or close_source not in ("accounting_pending", "durable_full_receipt")):
                    return False
                validate_close_evidence(close_evidence, symbol=sym, entry_id=state_row.get("entry_id"),
                    buy_time=buy_time, position_side=pos_type, contracts=amount,
                    exchange_order_id=accounting_exchange_order_id, scope=CrossBot._cross_risk_scope(self),
                    market=symbol_full)
                if not pending_accounting and close_source == "durable_full_receipt":
                    receipt_disaster_hours = disaster_close_hours(state_row, DISASTER_CLOSE_FILL, close_evidence["close_cid"])
                    if receipt_disaster_hours is not None:
                        reason = "Cross disaster-stop"
            chain = state_row.get(DISASTER_CLOSE_CHAIN)
            if (self.BOT_NAME == "CROSS" and not accounting_mode_is_sim and not pending_accounting
                    and close_evidence is None and chain is not None and chain.get("complete") is True):
                from core.cross_bot import CrossBot

                contracts, notional, fee = validate_disaster_close_chain(
                    chain, state_row, market=symbol_full, scope=CrossBot._cross_risk_scope(self),
                )
                if (close_source != "durable_full_receipt" or chain["close_oid"] != accounting_exchange_order_id
                        or not math.isclose(contracts, amount, rel_tol=1e-9, abs_tol=1e-12)
                        or not math.isclose(notional, raw_amount * raw_price, rel_tol=1e-9, abs_tol=1e-12)
                        or not math.isclose(fee, raw_fee, rel_tol=1e-9, abs_tol=1e-12)):
                    return False
                receipt_disaster_hours = disaster_close_hours(state_row, DISASTER_CLOSE_FILL, chain["close_cid"])
                if receipt_disaster_hours != chain["blacklist_hours"]:
                    return False
                reason = "Cross disaster-stop"
            replay_fields = {
                "accounting_pending": True,
                "accounting_pending_sell_price": close_price,
                "accounting_pending_sell_time": sell_time,
                "accounting_pending_reason": reason,
                "accounting_pending_profit_usdt": net_pnl,
                "accounting_pending_profit_pct": price_move_pct,
                "accounting_pending_fees_usdt": entry_fee + close_fee,
                "accounting_pending_funding_paid": funding_pd,
                "accounting_pending_funding_evidence": funding_evidence,
                "accounting_pending_mode_is_sim": accounting_mode_is_sim,
                "accounting_pending_exchange_order_id": (
                    accounting_exchange_order_id
                ),
                "accounting_pending_mfe_pct": mfe_pct,
                "accounting_pending_mae_pct": mae_pct,
                "accounting_pending_giveback_pct": giveback_pct,
                "accounting_pending_entry_quality_score": entry_quality_score,
                "accounting_pending_entry_quality_label": entry_quality_label,
                "accounting_pending_entry_quality_reasons": (
                    entry_quality_reasons
                ),
                # Exact funding history has now been folded into funding_pd.
                # Replays must not depend on the venue still serving history.
                "accounting_pending_funding_unverified": False,
                "entry_funding_window_unverified": False,
            }
            if self.BOT_NAME == "CROSS" and (
                    not pending_accounting or "accounting_pending_liquidation_price" in state_row):
                replay_fields["accounting_pending_liquidation_price"] = trade_liquidation_price
            cross_booking = {}
            blacklist_field = "accounting_pending_cross_disaster_blacklist_hours"
            if self.BOT_NAME == "CROSS" and pending_accounting and blacklist_field in state_row:
                hours = state_row[blacklist_field]
                replay_fields[blacklist_field] = hours
                cross_booking["cross_disaster_blacklist_hours"] = hours
            elif receipt_disaster_hours is not None:
                replay_fields[blacklist_field] = receipt_disaster_hours
                cross_booking["cross_disaster_blacklist_hours"] = receipt_disaster_hours
            if close_evidence is not None:
                replay_fields[cross_close_field] = close_evidence
            if mexc_whole_cash and mexc_close_cid is not None:
                replay_fields[MEXC_CLOSE_CID_FIELD] = mexc_close_cid
                replay_fields['funding_close_time'] = sell_time
            if history_ledger is not None:
                from trading.futures_reduce_fill_ledger import validate_ledger
                replay_fields['futures_reduce_fill_ledger_v1'] = validate_ledger(
                    history_ledger, row=state_row, symbol=symbol_full)
            try:
                replay_durable = _recovery_call('service._persist_offline_accounting_replay', _persist_offline_accounting_replay, (_recovery_attr('resolve.host.state', self, 'state'), sym, state_row, replay_fields,), {})
            except Exception as exc:
                replay_durable = False
                try:
                    _recovery_leaf('host._log_error', self._log_error, (f"futures-offline-replay-persist {sym}", exc,), {})
                except Exception:
                    pass
            if replay_durable is not True:
                _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close accounting replay is not durable  "
                    f"DB save deferred.", "ERROR",), {})
                return False

            current = _recovery_call('state.get', _recovery_attr('resolve.host.state', self, 'state').get, (sym,), {})
            if (not isinstance(current, dict) or current.get('entry_id') != state_row.get('entry_id')
                    or current.get('buy_time') != buy_time
                    or any(current.get(key) is not None and current.get(key) is not False
                        for key in ('claim_registry_pending', 'claim_conflict'))):
                return False
            if current.get('entry_id') is None:
                from bot_utils.trade_state import same_position_generation

                matches = _recovery_call('service.same_position_generation',
                    same_position_generation, (current, state_row,), {})
                if not matches and current != {**state_row, **replay_fields}:
                    return False

            # The regular FUTREND SIM close omits liquidation_price from its
            # SQL payload. Older pending journals identify that producer by reason.
            if (self.BOT_NAME == "FUTREND" and accounting_mode_is_sim
                    and close_source == "accounting_pending" and reason.startswith("Trend ")):
                trade_liquidation_price = None
            saved = _recovery_call('service.save_trade_db', save_trade_db, (), {'bot_name': self.BOT_NAME, 'mode_is_sim': accounting_mode_is_sim, 'symbol': sym, 'buy_price': entry, 'sell_price': close_price, 'buy_time': buy_time, 'sell_time': sell_time, 'profit_pct': price_move_pct, 'profit_usdt': net_pnl, 'invested_usdt': margin, 'reason': reason, 'is_futures': True, 'position_type': pos_type, 'leverage': lev, 'liquidation_price': trade_liquidation_price, 'funding_paid': funding_pd, 'funding_evidence': funding_evidence, 'fees_usdt': entry_fee + close_fee, 'exchange_order_id': accounting_exchange_order_id, 'mfe_pct': mfe_pct, 'mae_pct': mae_pct, 'giveback_pct': giveback_pct, 'entry_quality_score': entry_quality_score, 'entry_quality_label': entry_quality_label, 'entry_quality_reasons': entry_quality_reasons, 'entry_id': state_row.get("entry_id"), **({"cross_close_evidence": close_evidence} if close_evidence is not None else {}), **cross_booking})
            if saved is not True:
                retry_delay = _recovery_call('service._defer_offline_accounting_retry', _defer_offline_accounting_retry, (self, sym, state_row,), {})
                _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close DB save failed  state kept "
                    f"for accounting retry in {retry_delay:.0f}s.", "WARN",), {})
                return False

            _recovery_leaf('service.log_event', log_event, (f" {sym}: offline-close recorded "
                f"({pos_type}, entry={entry:.4f}, close={close_price:.4f}, "
                f"PnL={net_pnl:+.2f} USDT, source={close_source})", "WARN",), {})
            try:
                if not bool(getattr(self, "simulation", True)):
                    _recovery_leaf('service.send_telegram', send_telegram, (TELEGRAM_TOKEN, TELEGRAM_CHAT_ID, f" [{self.BOT_NAME}] Offline close detected\n"
                        f"{sym} {pos_type}: {entry:.4f}  {close_price:.4f}\n"
                        f"PnL: {net_pnl:+.2f} USDT\n"
                        f"Reason: {reason}",), {})
            except Exception:
                pass
            return True
        except Exception as e:
            _recovery_leaf('host._log_error', self._log_error, (f"offline-close record {sym}", e,), {})
            return False

    #  Periodic reconcile thread 

    def _reconcile_loop(self) -> None:
        cross_live = (getattr(self, 'BOT_NAME', None) == 'CROSS'
                      and getattr(self, 'simulation', None) is False)
        cash_worker = (getattr(self, 'BOT_NAME', None) == 'FUTREND'
                       and getattr(self, 'simulation', None) is False)
        if cash_worker:
            import threading
            cash_wakeup = threading.Event()
            self._futrend_cash_wakeup_event = cash_wakeup
            cash_wakeup.set()  # Durable startup work need not wait for a monitor tick.
            import sys
            from trading.futrend_cash_worker_lifecycle import close_cash_worker_resources
        cash_primary_error = None
        try:
            from config.exchange_config import refresh_exchange_clock
            from core.logger import log_event
            from core.symbol_locks import gc_idle_locks

            if self.simulation:
                # SIM: reconcile against the exchange is a no-op; stay quiet (no
                # log line). We still run lock-gc / clone-reaping periodically.
                while not self._shutdown_event.is_set():
                    if self._shutdown_event.wait(
                        timeout=self.GC_LOCKS_INTERVAL_SEC
                    ):
                        return
                    refresh_exchange_clock(self.ex)
                    try:
                        self._recover_simulated_entry_tca_pending()
                    except Exception as exc:
                        try:
                            self._log_error("SIM TCA recovery", exc)
                        except Exception:
                            pass
                    try:
                        n = gc_idle_locks()
                        if n:
                            log_event(f"[maintenance] dropped {n} idle locks", "INFO")
                    except Exception as e:
                        log_event(f"[maintenance] gc_idle_locks failed: {e}", "WARN")
                    # Reap CCXT clones whose worker thread has exited so transient
                    # screener/pool threads don't leak deep-copied markets maps
                    # over long uptime.
                    try:
                        reaper = getattr(self.ex, "reap_dead_thread_clones", None)
                        if callable(reaper):
                            reaped = reaper()
                            if reaped:
                                log_event(f"[maintenance] reaped {reaped} dead-thread "
                                          f"exchange clones", "INFO")
                    except Exception:
                        pass
                return

            log_event(
                f"Futures reconcile thread started (interval: "
                f"{self.RECONCILE_INTERVAL_SEC}s)",
                "INFO"
            )

            cross_owner_busy = False

            def reconciliation_wait_seconds():
                interval = float(self.RECONCILE_INTERVAL_SEC)
                if bool(getattr(self, "_entry_recovery_blocked", False)):
                    interval = min(interval,
                        FuturesReconcileMixin._entry_recovery_retry_wait_seconds(self))
                if cross_owner_busy:
                    interval = min(interval, 2.0)
                return interval

            last_gc = 0.0
            last_reconciliation = time.monotonic()
            next_reconciliation_tick = time.monotonic() + reconciliation_wait_seconds()
            next_cash_tick = time.monotonic()
            while not self._shutdown_event.is_set():
                wait_timeout = reconciliation_wait_seconds()
                if cash_worker:
                    wait_timeout = min(1.0, max(0.0, next_reconciliation_tick - time.monotonic()))
                reconciliation_signaled = False
                wakeup = getattr(self, "_reconcile_wakeup_event", None)
                if wakeup is None:
                    if self._shutdown_event.wait(timeout=wait_timeout):
                        return
                else:
                    reconciliation_signaled = wakeup.wait(timeout=wait_timeout)
                    wakeup.clear()
                    if self._shutdown_event.is_set():
                        return

                # GC idle locks
                now = time.monotonic()
                run_reconciliation = (not cash_worker or reconciliation_signaled
                    or now >= next_reconciliation_tick)
                if run_reconciliation:
                    refresh_exchange_clock(self.ex)
                if now - last_gc >= self.GC_LOCKS_INTERVAL_SEC:
                    last_gc = now
                    try:
                        n = gc_idle_locks()
                        if n:
                            log_event(f"[maintenance] dropped {n} idle locks", "INFO")
                    except Exception as e:
                        log_event(f"[maintenance] gc_idle_locks failed: {e}", "WARN")
                    # Reap CCXT clones whose worker thread has exited so transient
                    # screener/pool threads don't leak deep-copied markets maps
                    # over long uptime.
                    try:
                        reaper = getattr(self.ex, "reap_dead_thread_clones", None)
                        if callable(reaper):
                            reaped = reaper()
                            if reaped:
                                log_event(f"[maintenance] reaped {reaped} dead-thread "
                                          f"exchange clones", "INFO")
                    except Exception:
                        pass

                # Cash polls preserve the absolute original retry/interval deadline.
                if run_reconciliation and cross_live:
                    try:
                        completed = self._cross_reconcile_runtime_entries(
                            phase="reconcile", last_reconciliation=last_reconciliation,
                        )
                        cross_owner_busy = completed is None
                        if completed:
                            last_reconciliation = time.monotonic()
                    except Exception as e:
                        cross_owner_busy = False
                        self._entry_recovery_blocked = True
                        self._log_error("periodic CROSS reconciliation", e)
                elif run_reconciliation:
                    # Drift check (same logic as startup)
                    try:
                        recovery_ok, recovery_generation = (
                            FuturesReconcileMixin._refresh_entry_recovery_barrier(
                                self,
                                log_event,
                                context="periodic",
                            )
                        )
                        reconciliation_due = (
                            time.monotonic() - last_reconciliation
                            >= float(self.RECONCILE_INTERVAL_SEC)
                        )
                        if recovery_ok or reconciliation_due:
                            reconciliation_ok = self._startup_reconciliation(
                                telemetry_phase="reconcile"
                            )
                            last_reconciliation = time.monotonic()
                            if reconciliation_ok:
                                recovery_ok = FuturesReconcileMixin._finalize_qualified_zero_fill_recoveries(
                                    self,
                                    log_event,
                                    reconciliation_ok=reconciliation_ok,
                                )
                        else:
                            # Keep the entry gate closed. The latest full position
                            # snapshot remains valid for monitoring/exits, while
                            # retry-only wakeups perform no extra position request.
                            reconciliation_ok = False
                        FuturesReconcileMixin._complete_entry_recovery_barrier(
                            self,
                            recovery_generation,
                            recovery_ok=recovery_ok,
                            reconciliation_ok=reconciliation_ok,
                        )
                    except Exception as e:
                        self._entry_recovery_blocked = True
                        self._log_error("periodic reconciliation", e)

                if run_reconciliation:
                    next_reconciliation_tick = time.monotonic() + reconciliation_wait_seconds()

                # Cash maintenance uses the same worker after all reconciliation
                # close locks/transactions have ended. Failures stay local to cash.
                if cash_worker and (cash_wakeup.is_set() or run_reconciliation
                        or time.monotonic() >= next_cash_tick):
                    cash_wakeup.clear()
                    next_cash_tick = time.monotonic() + 30.0
                    cash_handle_available = [True]
                    def require_actual_idle_cash_connection():
                        if not cash_handle_available[0]:
                            raise RuntimeError('actual cash connection unavailable for this turn')
                        try:
                            from core.database import get_connection
                            actual_cash_connection = get_connection()
                            if actual_cash_connection.in_transaction:
                                raise RuntimeError('actual cash connection is not idle')
                        except BaseException:
                            cash_handle_available[0] = False
                            raise
                    try:
                        # Original get_connection drains any retained failed handle
                        # before source/receipt binding or further financial work.
                        require_actual_idle_cash_connection()
                        from core.futrend_trade_receipt_sql_v1 import bind_actual_worker
                        try:
                            bind_actual_worker(self)
                        except Exception:
                            # Receipt availability is optional for this turn;
                            # genuine maintenance still runs and remains truth.
                            pass
                        try:
                            require_actual_idle_cash_connection()
                            from core.native_cash_price_receipt_v4 import bind_actual_v4_receipt_worker
                            bind_actual_v4_receipt_worker(self)
                        except Exception:
                            # Financial publication remains valid; recovery uses a fresh read.
                            pass
                        require_actual_idle_cash_connection()
                        from trading.futrend_cash_maintenance import advance_futrend_cash_maintenance
                        cash_result = advance_futrend_cash_maintenance(self, max_entries=1)
                        if (type(cash_result) is dict and cash_result.get('status') in
                                ('native_publication_page_retained', 'native_publication_complete',
                                 'economic_record_booked', 'completed_batch_retired')):
                            cash_wakeup.set()  # Continue durable work at the next bounded poll.
                    except Exception as cash_error:
                        try:
                            self._log_error("FUTREND cash maintenance", cash_error)
                        except Exception:
                            pass
                    finally:
                        # The financial writer only enqueues; retention runs on
                        # this original worker after maintenance releases locks.
                        try:
                            require_actual_idle_cash_connection()
                            from core.futrend_trade_receipt_sql_v1 import recover_one_actual_trade_intent
                            if recover_one_actual_trade_intent(self):
                                cash_wakeup.set()
                        except Exception as recovery_error:
                            try:
                                self._log_error("FUTREND trade receipt recovery", recovery_error)
                            except Exception:
                                pass
                        try:
                            require_actual_idle_cash_connection()
                            from core.futrend_trade_receipt_sql_v1 import recover_one_closed_anchor_trade
                            if recover_one_closed_anchor_trade(self):
                                cash_wakeup.set()
                        except Exception as recovery_error:
                            try:
                                self._log_error("FUTREND closed-anchor receipt recovery", recovery_error)
                            except Exception:
                                pass
                        try:
                            require_actual_idle_cash_connection()
                            from core.futrend_trade_receipt_sql_v1 import drain_one_actual_trade_receipt
                            for _ in range(4):
                                require_actual_idle_cash_connection()
                                if not drain_one_actual_trade_receipt(self):
                                    break
                        except Exception as receipt_error:
                            try:
                                self._log_error("FUTREND trade receipt retention", receipt_error)
                            except Exception:
                                pass
                        finally:
                            try:
                                require_actual_idle_cash_connection()
                                from core.futrend_trade_receipt_sql_v1 import has_pending_actual_trade_receipts
                                if has_pending_actual_trade_receipts(self):
                                    cash_wakeup.set()
                            except Exception:
                                pass
                            try:
                                from core.futrend_trade_receipt_sql_v1 import release_actual_worker
                                release_actual_worker(self)
                            except Exception:
                                pass
                        try:
                            require_actual_idle_cash_connection()
                            from core.native_cash_price_receipt_v4 import recover_one_actual_v4_receipt
                            if recover_one_actual_v4_receipt(self):
                                cash_wakeup.set()
                        except Exception as recovery_error:
                            try:
                                self._log_error("FUTREND native price receipt recovery", recovery_error)
                            except Exception:
                                pass
                        try:
                            require_actual_idle_cash_connection()
                            from core.native_cash_price_receipt_v4 import drain_one_actual_v4_receipt
                            for _ in range(4):
                                require_actual_idle_cash_connection()
                                if not drain_one_actual_v4_receipt(self):
                                    break
                        except Exception as receipt_error:
                            try:
                                self._log_error("FUTREND native price receipt retention", receipt_error)
                            except Exception:
                                pass
                        finally:
                            try:
                                require_actual_idle_cash_connection()
                                from core.native_cash_price_receipt_v4 import has_pending_actual_v4_receipts
                                if has_pending_actual_v4_receipts(self):
                                    cash_wakeup.set()
                            except Exception:
                                pass
                            try:
                                from core.native_cash_price_receipt_v4 import release_actual_v4_receipt_worker
                                release_actual_v4_receipt_worker(self)
                            except Exception:
                                pass
                        # One genuine unfiltered inventory RPC per existing
                        # worker turn. This is observation DATA, never a cash
                        # booking or a claim/account-flatness substitution.
                        try:
                            require_actual_idle_cash_connection()
                            from core.futrend_day_inventory_sql_v1 import advance_actual_day_inventory_db
                            inventory_result = advance_actual_day_inventory_db(self)
                            if (type(inventory_result) is dict and inventory_result.get('status')
                                    in ('inventory_page_observed','inventory_local_subjects_progressed',
                                        'inventory_order_unavailable')):
                                cash_wakeup.set()
                        except Exception as inventory_error:
                            try:
                                self._log_error('FUTREND DAY inventory pending',
                                    RuntimeError(type(inventory_error).__name__))
                            except Exception:
                                pass
                        try:
                            require_actual_idle_cash_connection()
                            from core.futrend_cash_day_v4 import advance_actual_day_audit_db
                            day_result = advance_actual_day_audit_db(self)
                            if (type(day_result) is dict and day_result.get('status') in (
                                    'day_audit_progressed','day_audit_rejected_window_skipped',
                                    'day_snapshot_committed_pending_read','day_snapshot_read_witnessed')):
                                cash_wakeup.set()
                        except Exception as day_error:
                            try:
                                self._log_error('FUTREND DAY audit pending',RuntimeError(type(day_error).__name__))
                            except Exception:
                                pass
                        try:
                            require_actual_idle_cash_connection()
                            from core.futrend_entry_finance_seal_v1 import advance_actual_entry_finance_seal_db
                            entry_result = advance_actual_entry_finance_seal_db(self)
                            if (type(entry_result) is dict and entry_result.get('has_more') is True):
                                cash_wakeup.set()
                        except Exception as entry_error:
                            try:
                                self._log_error('FUTREND Entry finance inventory pending',RuntimeError(type(entry_error).__name__))
                            except Exception:
                                pass
                        # Retry delay starts after IO, including a slow failure.
                        next_cash_tick = time.monotonic() + 30.0
        except BaseException as cash_body_error:
            cash_primary_error = cash_body_error
            raise
        finally:
            if cash_worker:
                try:
                    from core.native_cash_price_receipt_v4 import release_actual_v4_receipt_worker
                    release_actual_v4_receipt_worker(self)
                except BaseException:
                    pass
                closed_cleanup_error = None
                closed_primary_error = cash_primary_error
                try:
                    from core.futrend_native_closed_allocation_v1 import discard_actual_native_closed_host_phases
                    discard_actual_native_closed_host_phases(self)
                except BaseException as cleanup_error:
                    closed_cleanup_error = cleanup_error
                    if closed_primary_error is not None:
                        try:
                            BaseException.add_note(closed_primary_error,
                                'Native closed phase cleanup failed: ' + type(cleanup_error).__name__)
                        except BaseException:
                            pass
                try:
                    close_cash_worker_resources(self,
                        primary_error=closed_primary_error if closed_primary_error is not None else closed_cleanup_error)
                except BaseException as resource_error:
                    if closed_primary_error is None and closed_cleanup_error is None:
                        raise
                    try:
                        BaseException.add_note(closed_primary_error if closed_primary_error is not None else closed_cleanup_error,
                            'Cash worker resource cleanup failed: ' + type(resource_error).__name__)
                    except BaseException:
                        pass
                if closed_primary_error is None and closed_cleanup_error is not None:
                    raise closed_cleanup_error
