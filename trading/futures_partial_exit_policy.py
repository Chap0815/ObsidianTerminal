"""Actual futures partial-close policy with explicit original I/O services.

Runtime defaults preserve the original import and global binding points. An
offline caller must provide services explicitly; importing this module does
not import bots, configuration, a database, or an exchange client.
"""
from __future__ import annotations

import math
from functools import partial
from types import SimpleNamespace


def _resolve_services(services):
    if services is None:
        from core.futures_bot_exits import _RuntimeFuturesPartialServices
        return _RuntimeFuturesPartialServices()
    return services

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
FULL_EXIT_REASON = "full_exit_reason_v1"


def full_exit_reason(row: dict) -> str | None:
    value = row.get(FULL_EXIT_REASON)
    if (type(value) is not dict or set(value) != {"client_order_id", "reason"}
            or row.get(_FULL_EXIT_MODE) != "LIVE" or type(row.get(_FULL_EXIT_CLIENT_ID)) is not str
            or not row[_FULL_EXIT_CLIENT_ID] or value["client_order_id"] != row[_FULL_EXIT_CLIENT_ID]):
        return None
    reason = value["reason"]
    if type(reason) is str and 0 < len(reason) <= 160 and reason.isprintable() and reason == reason.strip():
        return reason
    return None

_EXIT_INTENT_FIELDS = {
    "partial": (_PARTIAL_EXIT_CLIENT_ID, _PARTIAL_EXIT_AMOUNT, _PARTIAL_EXIT_SIDE,
                _PARTIAL_EXIT_MODE, _PARTIAL_EXIT_OBSERVED_FILLED, _PARTIAL_EXIT_CREATED_AT),
    "full": (_FULL_EXIT_CLIENT_ID, _FULL_EXIT_AMOUNT, _FULL_EXIT_SIDE,
             _FULL_EXIT_MODE, _FULL_EXIT_BASE_FILLED, _FULL_EXIT_CREATED_AT,
             _FULL_EXIT_BASE_NOTIONAL, _FULL_EXIT_BASE_FEE),
}


def futures_exit_intent_fields_present(row: dict, leg: str) -> bool:
    """Check persisted field presence without consulting the exchange clock."""
    return any(row.get(key) not in (None, "") for key in _EXIT_INTENT_FIELDS[leg])


def _futures_order_lookup_since_ms(value, *, services=None) -> int | None:
    services = _resolve_services(services)
    datetime = services.global_value('datetime')
    math = services.global_value('math')
    timezone = services.global_value('timezone')
    if value is None or isinstance(value, bool):

        return None

    try:

        if isinstance(value, (int, float)):

            seconds = float(value)

            if seconds > 100_000_000_000:

                seconds /= 1000.0

        else:

            text = str(value).strip().replace("Z", "+00:00")

            if not text:

                return None

            parsed = datetime.fromisoformat(text)

            if parsed.tzinfo is None:

                parsed = parsed.replace(tzinfo=timezone.utc)

            seconds = parsed.timestamp()

        if not math.isfinite(seconds) or seconds <= 0:

            return None

        milliseconds = int(seconds * 1000)

        try:

            now_ms, = services.resolve('core.clock', 'now_ms')



            current_ms = float(now_ms())

        except Exception:

            return None

        if not math.isfinite(current_ms) or current_ms <= 0.0:

            return None

        if milliseconds > int(current_ms) + 60_000:

            return None

        return milliseconds

    except (TypeError, ValueError, OverflowError, OSError):

        return None



def _futures_partial_exit_lookup_since_ms(row: dict, *, services=None) -> int | None:
    services = _resolve_services(services)
    _futures_order_lookup_since_ms = services.private_helpers._futures_order_lookup_since_ms
    if not isinstance(row, dict):

        return None

    return (

        _futures_order_lookup_since_ms(row.get(_PARTIAL_EXIT_CREATED_AT))

        or _futures_order_lookup_since_ms(row.get("buy_time"))

    )



def _has_futures_partial_exit_intent(row: dict, *, services=None) -> bool:
    services = _resolve_services(services)
    return isinstance(row, dict) and any(

        row.get(key) not in (None, "")

        for key in (

            _PARTIAL_EXIT_CLIENT_ID,

            _PARTIAL_EXIT_AMOUNT,

            _PARTIAL_EXIT_SIDE,

            _PARTIAL_EXIT_MODE,

            _PARTIAL_EXIT_OBSERVED_FILLED,

            _PARTIAL_EXIT_CREATED_AT,

        )

    )



def _is_legacy_completed_partial_exit_tail(row: dict, *, services=None) -> bool:
    'Identify the exact pre-fix residue of a committed partial exit.'
    services = _resolve_services(services)
    _futures_order_lookup_since_ms = services.private_helpers._futures_order_lookup_since_ms
    created_at = row.get(_PARTIAL_EXIT_CREATED_AT) if isinstance(row, dict) else None

    return (

        isinstance(row, dict)

        and row.get("partial_sold") is True

        and isinstance(created_at, str)

        and _futures_order_lookup_since_ms(created_at) is not None

        and all(

            key in row and row[key] is None

            for key in (

                _PARTIAL_EXIT_CLIENT_ID,

                _PARTIAL_EXIT_AMOUNT,

                _PARTIAL_EXIT_SIDE,

                _PARTIAL_EXIT_MODE,

                _PARTIAL_EXIT_OBSERVED_FILLED,

            )

        )

    )



def _futures_exit_intent_schema_status(row: dict, leg: str, *, services=None) -> tuple[bool, bool]:
    'Return ``(present, valid)`` for one durable futures exit intent.'
    services = _resolve_services(services)
    _full_exit_priced_baseline = services.private_helpers._full_exit_priced_baseline
    _futures_order_lookup_since_ms = services.private_helpers._futures_order_lookup_since_ms
    math = services.global_value('math')
    order_id_text_or_none = services.global_value('order_id_text_or_none')
    if not isinstance(row, dict) or leg not in {"partial", "full"}:

        return False, False

    if not futures_exit_intent_fields_present(row, leg):
        return False, True

    client_id_key, amount_key, side_key, mode_key, progress_key, created_at_key = _EXIT_INTENT_FIELDS[leg][:6]

    client_id = order_id_text_or_none(row.get(client_id_key))

    if not client_id or not client_id.isascii() or len(client_id) > 32:

        return True, False

    raw_amount = row.get(amount_key)

    raw_progress = row.get(progress_key)

    if isinstance(raw_amount, bool) or isinstance(raw_progress, bool):

        return True, False

    try:

        amount = float(raw_amount)

        progress = float(raw_progress)

    except (TypeError, ValueError, OverflowError):

        return True, False

    if (

        not math.isfinite(amount)

        or amount <= 0.0

        or not math.isfinite(progress)

        or progress < 0.0

    ):

        return True, False

    tolerance = max(1e-12, max(amount, progress) * 1e-9)

    if leg == "partial" and progress > amount + tolerance:

        return True, False



    raw_side = row.get(side_key)

    side = raw_side.strip().upper() if isinstance(raw_side, str) else ""

    if (

        side not in {"LONG", "SHORT"}

        or side != row.get("position_type")

        or row.get(mode_key) != "LIVE"

    ):

        return True, False

    created_at = row.get(created_at_key)

    if (

        created_at not in (None, "")

        and _futures_order_lookup_since_ms(created_at) is None

    ):

        return True, False

    if leg == "full":

        try:

            pending_close_values, = services.resolve('bot_utils.close_fragments', 'pending_close_values')



            current_filled, _price, _fee, _order_id = pending_close_values(row)

        except Exception:

            return True, False

        if current_filled + tolerance < progress:

            return True, False

        try:

            _full_exit_priced_baseline(row, progress)

        except (TypeError, ValueError, OverflowError):

            return True, False

    return True, True



def _futures_partial_exit_order_is_terminal(order: dict, *, requested_amount: float, filled_amount: float, services=None) -> bool:
    services = _resolve_services(services)
    if not isinstance(order, dict):

        return False

    raw_status = order.get("status")

    status = raw_status.strip().lower() if isinstance(raw_status, str) else ""

    if status in {

        "closed",

        "filled",

        "canceled",

        "cancelled",

        "expired",

        "rejected",

    }:

        return True

    tolerance = max(1e-12, requested_amount * 1e-9)

    return filled_amount >= requested_amount - tolerance



def _ensure_futures_partial_exit_intent(state, sym: str, row: dict, *, requested_amount: float, position_side: str, bot_name: str, services=None) -> tuple[str, float, bool]:
    'Return a durable partial-close intent and whether this call created it.'
    services = _resolve_services(services)
    _futures_order_lookup_since_ms = services.private_helpers._futures_order_lookup_since_ms
    _persist_full_exit_intent_generation = services.private_helpers._persist_full_exit_intent_generation
    _utc_now_str = services.global_value('_utc_now_str')
    math = services.global_value('math')
    order_id_text_or_none = services.global_value('order_id_text_or_none')
    existing = order_id_text_or_none(row.get(_PARTIAL_EXIT_CLIENT_ID))

    raw_amount = row.get(_PARTIAL_EXIT_AMOUNT)

    raw_side = row.get(_PARTIAL_EXIT_SIDE)

    raw_mode = row.get(_PARTIAL_EXIT_MODE)

    raw_observed_filled = row.get(_PARTIAL_EXIT_OBSERVED_FILLED)

    raw_created_at = row.get(_PARTIAL_EXIT_CREATED_AT)

    if existing:

        if not existing.isascii() or len(existing) > 32:

            raise RuntimeError(f"invalid pending partial-exit client id for {sym}")

        if isinstance(raw_amount, bool):

            raise RuntimeError(f"invalid pending partial-exit amount for {sym}")

        try:

            stored_amount = float(raw_amount)

        except (TypeError, ValueError, OverflowError) as exc:

            raise RuntimeError(

                f"invalid pending partial-exit amount for {sym}"

            ) from exc

        if not math.isfinite(stored_amount) or stored_amount <= 0:

            raise RuntimeError(f"invalid pending partial-exit amount for {sym}")

        stored_side = raw_side.strip().upper() if isinstance(raw_side, str) else ""

        if stored_side not in {"LONG", "SHORT"} or stored_side != position_side:

            raise RuntimeError(f"invalid pending partial-exit side for {sym}")

        if raw_mode != "LIVE":

            raise RuntimeError(f"invalid pending partial-exit mode for {sym}")

        if (

            raw_created_at not in (None, "")

            and _futures_order_lookup_since_ms(raw_created_at) is None

        ):

            raise RuntimeError(

                f"invalid pending partial-exit creation time for {sym}"

            )

        if isinstance(raw_observed_filled, bool):

            raise RuntimeError(

                f"invalid pending partial-exit observed fill for {sym}"

            )

        try:

            observed_filled = float(raw_observed_filled)

        except (TypeError, ValueError, OverflowError) as exc:

            raise RuntimeError(

                f"invalid pending partial-exit observed fill for {sym}"

            ) from exc

        tolerance = max(1e-12, stored_amount * 1e-9)

        if (

            not math.isfinite(observed_filled)

            or observed_filled < 0

            or observed_filled > stored_amount + tolerance

        ):

            raise RuntimeError(

                f"invalid pending partial-exit observed fill for {sym}"

            )

        return existing, stored_amount, False



    if any(

        value not in (None, "")

        for value in (

            row.get(_PARTIAL_EXIT_CLIENT_ID),

            raw_amount,

            raw_side,

            raw_mode,

            raw_observed_filled,

            raw_created_at,

        )

    ):

        raise RuntimeError(f"incomplete pending partial-exit intent for {sym}")

    if (

        isinstance(requested_amount, bool)

        or not math.isfinite(requested_amount)

        or requested_amount <= 0

        or position_side not in {"LONG", "SHORT"}

    ):

        raise RuntimeError(f"invalid new partial-exit intent for {sym}")



    uuid4, = services.resolve('uuid', 'uuid4')

    make_client_order_id, = services.resolve('trading.execution_quality', 'make_client_order_id')
    from trading.original_close_capture import invoke_native_close_leaf



    entry_id = order_id_text_or_none(row.get("entry_id")) or "legacy"

    client_order_id = make_client_order_id(

        f"{entry_id}:{invoke_native_close_leaf('source.uuid4', uuid4, ()).hex}",

        f"{bot_name}:{sym}:partial",

        prefix="fx",

    )

    updates = {

        _PARTIAL_EXIT_CLIENT_ID: client_order_id,

        _PARTIAL_EXIT_AMOUNT: requested_amount,

        _PARTIAL_EXIT_SIDE: position_side,

        _PARTIAL_EXIT_MODE: "LIVE",

        _PARTIAL_EXIT_OBSERVED_FILLED: 0.0,

        _PARTIAL_EXIT_CREATED_AT: invoke_native_close_leaf('service.utc_time_str', _utc_now_str, ()),

    }

    persisted = _persist_full_exit_intent_generation(

        state, sym, row, updates,

    )

    if not persisted:

        raise RuntimeError(

            f"cannot persist partial-exit intent before live order for {sym}"

        )

    row.update(updates)

    return client_order_id, requested_amount, True



def _persist_futures_partial_fill_checkpoint(state, sym: str, row: dict, observed_filled: float, *, services=None) -> bool:
    services = _resolve_services(services)
    _persist_full_exit_intent_generation = services.private_helpers._persist_full_exit_intent_generation
    if callable(getattr(state, "update_many", None)):

        return _persist_full_exit_intent_generation(

            state,

            sym,

            row,

            {_PARTIAL_EXIT_OBSERVED_FILLED: observed_filled},

        )

    result = state.update(

        sym, _PARTIAL_EXIT_OBSERVED_FILLED, observed_filled

    )

    return result is None or result is True



def _persist_futures_partial_accounting_wal(state, sym: str, row: dict, updates: dict, *, services=None) -> bool:
    services = _resolve_services(services)
    _persist_full_exit_intent_generation = services.private_helpers._persist_full_exit_intent_generation
    return _persist_full_exit_intent_generation(state, sym, row, updates)



def _persist_futures_partial_exact_funding(state, sym: str, row: dict, funding_paid: float, *, services=None) -> bool:
    services = _resolve_services(services)
    _persist_full_exit_intent_generation = services.private_helpers._persist_full_exit_intent_generation
    return _persist_full_exit_intent_generation(

        state, sym, row, {"funding_paid": funding_paid},

    )



def _clear_futures_partial_exit_intent(state, sym: str, row: dict, *, services=None) -> bool:
    services = _resolve_services(services)
    same_position_generation, update_many_if_current = services.resolve('bot_utils.trade_state', 'same_position_generation', 'update_many_if_current')



    updates = {

        _PARTIAL_EXIT_CLIENT_ID: None,

        _PARTIAL_EXIT_AMOUNT: None,

        _PARTIAL_EXIT_SIDE: None,

        _PARTIAL_EXIT_MODE: None,

        _PARTIAL_EXIT_OBSERVED_FILLED: None,

        _PARTIAL_EXIT_CREATED_AT: None,

    }

    previous = {key: row.get(key) for key in updates}

    getter = getattr(state, "get", None)

    if callable(getter):

        current = getter(sym)

        if (

            not same_position_generation(current, row)

            and current != row

        ) or not isinstance(current, dict) or any(

            current.get(key) != value for key, value in previous.items()

        ):

            return False

    if not update_many_if_current(state, sym, updates, row):

        # TradeState keeps a failed persistence mutation in RAM so later

        # snapshots cannot roll facts back. Re-arm the original intent there;

        # the durable pre-clear snapshot remains retryable after restart too.

        try:

            current = getter(sym) if callable(getter) else None

            if (

                isinstance(current, dict)

                and same_position_generation(current, row)

                and all(current.get(key) is None for key in updates)

            ):

                update_many_if_current(state, sym, previous, row)

        except Exception:

            pass

        return False

    if callable(getter):

        current = getter(sym)

        if (

            not same_position_generation(current, row)

            and current != {**row, **updates}

        ) or not isinstance(current, dict) or any(

            current.get(key) is not None for key in updates

        ):

            return False

    row.update(updates)

    return True



def _persist_full_exit_intent_generation(state, sym, row, fields, *, services=None):
    services = _resolve_services(services)
    same_position_generation, update_many_if_current = services.resolve('bot_utils.trade_state', 'same_position_generation', 'update_many_if_current')
    buy_time = row.get("buy_time")
    opening_guard = {"expected_fields": {"buy_time": buy_time}} if buy_time else {}
    bound_reason_change = FULL_EXIT_REASON in fields
    if bound_reason_change:
        opening_guard["require_unchanged_row"] = True



    getter = getattr(state, "get", None)
    expected = row

    if callable(getter):

        current = getter(sym)

        if (not isinstance(current, dict) or current.get("buy_time") != buy_time
                or (not same_position_generation(current, row) and current != row)):

            return False
        if bound_reason_change:
            if any(current.get(key) != row.get(key) for key in (_FULL_EXIT_CLIENT_ID, FULL_EXIT_REASON)):
                return False
            expected = current

    from trading.original_futures_state_capture import invoke_original_futures_state_active_update

    if bound_reason_change:
        persisted = update_many_if_current(state, sym, fields, expected, **opening_guard)
    else:
        persisted = invoke_original_futures_state_active_update(
            update_many_if_current, state, sym, fields, expected, **opening_guard,
        )
    if not persisted:
        return False

    if callable(getter):

        current = getter(sym)

        if not same_position_generation(current, row) and current != {**row, **fields}:

            return False

        if not isinstance(current, dict) or current.get("buy_time") != buy_time or any(

            key not in current or current[key] != value for key, value in fields.items()

        ):

            return False

    return True



def _full_exit_priced_baseline(row, base_filled, *, services=None):
    'Recover only an unambiguous pre-order price/fee baseline.'
    services = _resolve_services(services)
    math = services.global_value('math')
    pending_close_values, = services.resolve('bot_utils.close_fragments', 'pending_close_values')



    present = [key in row for key in (

        _FULL_EXIT_BASE_NOTIONAL, _FULL_EXIT_BASE_FEE,

    )]

    if any(present):

        if not all(present):

            raise ValueError("incomplete full-exit priced baseline")

        values = []

        for key in (_FULL_EXIT_BASE_NOTIONAL, _FULL_EXIT_BASE_FEE):

            raw = row[key]

            if isinstance(raw, bool):

                raise ValueError("invalid full-exit priced baseline")

            value = float(raw)

            if not math.isfinite(value):

                raise ValueError("invalid full-exit priced baseline")

            values.append(value)

        notional, fee = values

        if notional < 0 or (base_filled > 0 and notional <= 0):

            raise ValueError("invalid full-exit baseline notional")

        if base_filled == 0 and (notional != 0 or fee != 0):

            raise ValueError("zero full-exit baseline has nonzero costs")

        current_amount, current_price, current_fee, _oid = pending_close_values(row)

        tolerance = max(1e-12, base_filled * 1e-9)

        if abs(current_amount - base_filled) <= tolerance:

            if (not math.isclose(notional, current_amount * current_price,

                                 rel_tol=1e-9, abs_tol=1e-12)

                    or not math.isclose(fee, current_fee, rel_tol=1e-9, abs_tol=1e-12)):

                raise ValueError("full-exit priced baseline conflicts with evidence")

        return notional, fee

    if base_filled == 0:

        return 0.0, 0.0

    current_amount, price, fee, _oid = pending_close_values(row)

    tolerance = max(1e-12, base_filled * 1e-9)

    if abs(current_amount - base_filled) > tolerance:

        raise ValueError("legacy full-exit priced baseline is ambiguous")

    notional = current_amount * price

    if not math.isfinite(notional) or notional <= 0:

        raise ValueError("invalid legacy full-exit priced baseline")

    return notional, fee



class FuturesPartialExitHelpers:
    @staticmethod
    def _safe_positive_price(value) -> float:

        if isinstance(value, bool):

            return 0.0

        try:

            price = float(value)

        except Exception:

            return 0.0

        return price if math.isfinite(price) and price > 0 else 0.0


    @staticmethod
    def _safe_nonnegative_amount(value) -> float:

        if isinstance(value, bool):

            return 0.0

        try:

            amount = float(value)

        except Exception:

            return 0.0

        return amount if math.isfinite(amount) and amount >= 0 else 0.0


    @staticmethod
    def _safe_finite_float(value, default: float = 0.0) -> float:

        if isinstance(value, bool):

            return default

        try:

            parsed = float(value)

        except Exception:

            return default

        return parsed if math.isfinite(parsed) else default


    @classmethod
    def _safe_positive_float(cls, value, default: float = 0.0) -> float:

        parsed = cls._safe_finite_float(value, default)

        return parsed if parsed > 0 else default


    @staticmethod
    def _precision_amount_or_none(value):

        if isinstance(value, bool):

            return None

        try:

            amount = float(value)

        except Exception:

            return None

        return amount if math.isfinite(amount) else None


    @classmethod
    def _order_fill_price(cls, order: dict, *, contract_size=None, services=None) -> float:
        services = _resolve_services(services)
        _extract_fill_from_order, = services.resolve('bot_utils.futures_exits', '_extract_fill_from_order')

        return _extract_fill_from_order(order, contract_size=contract_size) or 0.0



def _bound_partial_trade_aggregate(order, trades, request, client_id, requested_amount, *,
                                   embedded, services):
    _trade_order_ids, _trade_as_order_snapshot = services.resolve(
        'bot_utils.futures_exits', '_trade_order_ids', '_trade_as_order_snapshot',
    )
    _explicit_order_ids, _order_request_conflicts, _order_from_recovery_trades, finite_quantity, strict_equal = services.resolve(
        'bot_utils.futures_order', '_explicit_order_ids', '_order_request_conflicts',
        '_order_from_recovery_trades', '_finite_order_telemetry_value', 'strict_order_snapshot_equal',
    )
    order_id_text_or_none = services.global_value('order_id_text_or_none')
    math = services.global_value('math')
    if not isinstance(trades, list):
        raise ValueError("invalid partial-exit trade list")
    order_ids = _explicit_order_ids(order)
    explicit_order_id = next(iter(order_ids), None)
    symbol, _, _, exchange_id = request
    priced = []
    quantities = []
    unkeyed_quantity = 0.0
    trades_by_id = {}
    for trade in trades:
        if not isinstance(trade, dict):
            raise ValueError("invalid partial-exit trade")
        trade_orders = _trade_order_ids(trade)
        if not embedded and not (order_ids & trade_orders):
            continue
        if trade_orders and trade_orders != order_ids:
            raise ValueError("conflicting partial-exit trade order")
        if _order_request_conflicts(
            _trade_as_order_snapshot(trade, explicit_order_id, exchange_id), *request,
            expected_reduce_only=True, allow_one_way_position_side=True, expected_client_id=client_id,
        ):
            raise ValueError("conflicting partial-exit trade scope")
        info = trade.get("info")
        info = info if isinstance(info, dict) else {}
        fill_ids = {
            value for raw in (
                trade.get("id"), trade.get("tradeId"), info.get("tradeId"),
                info.get("trade_id"), info.get("execId"), info.get("fillId"),
            ) if (value := order_id_text_or_none(raw)) is not None
        }
        if len(fill_ids) > 1:
            raise ValueError("conflicting partial-exit trade identity")
        fill_id = next(iter(fill_ids), None)
        if fill_id is not None:
            previous = trades_by_id.get(fill_id)
            if previous is not None:
                if not strict_equal(previous, trade):
                    raise ValueError("conflicting duplicate partial-exit trade")
                continue
            trades_by_id[fill_id] = trade
        if trade.get("amount") is None:
            continue
        quantity = finite_quantity(trade["amount"], positive=True)
        if quantity is None:
            raise ValueError("invalid partial-exit trade quantity")
        if fill_id is None:
            # An unkeyed fill can contradict the order by itself.
            unkeyed_quantity = max(unkeyed_quantity, quantity)
        else:
            quantities.append(quantity)
        if trade_orders and trade.get("price") is not None:
            priced.append(trade)
    known_quantity = max(math.fsum(quantities), unkeyed_quantity)
    if known_quantity > requested_amount and not math.isclose(
        known_quantity, requested_amount, rel_tol=1e-9, abs_tol=1e-12,
    ):
        raise ValueError("partial-exit trades exceed requested amount")
    if not priced:
        return known_quantity, None
    aggregate = _order_from_recovery_trades(
        priced, client_id, symbol, expected_amount=requested_amount, exchange_id=exchange_id,
    )
    if aggregate.get("_bot_recovery_conflict") is True:
        raise ValueError("contradictory partial-exit trade aggregate")
    return known_quantity, aggregate


def _qualified_partial_order_price(order, actual_filled, request, client_id,
                                    requested_amount, contract_size, *, mexc_catalog_size=None, services):
    extract, = services.resolve('bot_utils.futures_exits', '_extract_fill_from_order')
    math = services.global_value('math')
    price_options = dict(contract_size=contract_size)
    if mexc_catalog_size is not None:
        price_options['mexc_catalog_size'] = mexc_catalog_size
    price = extract(order, **price_options) if actual_filled > 0 else None
    info = order.get("info")
    for source in (order, info if isinstance(info, dict) else {}):
        for key in ("trades", "fills"):
            trades = source.get(key)
            if trades is None:
                continue
            known_quantity, aggregate = _bound_partial_trade_aggregate(
                order, trades, request, client_id, requested_amount,
                embedded=True, services=services,
            )
            if actual_filled > 0 and known_quantity > actual_filled and not math.isclose(
                known_quantity, actual_filled, rel_tol=1e-9, abs_tol=1e-12,
            ):
                raise ValueError("partial-exit trade quantity contradicts cumulative fill")
            if aggregate is None:
                continue
            quantity = aggregate["filled"]
            trade_price = extract(aggregate, contract_size=contract_size)
            if trade_price is None:
                raise ValueError("conflicting partial-exit trade prices")
            if actual_filled <= 0:
                continue
            if math.isclose(quantity, actual_filled, rel_tol=1e-9, abs_tol=1e-12):
                if price is not None and not math.isclose(price, trade_price, rel_tol=1e-8, abs_tol=1e-12):
                    raise ValueError("partial-exit average disagrees with its trades")
                price = trade_price
            elif (quantity > actual_filled or
                  price is not None and quantity * trade_price >= actual_filled * price):
                raise ValueError("partial-exit trades contradict cumulative fill")
    return price


def sim_entry_contract_size(host, row: dict) -> float:
    """Use the contract size bound to the simulated opening when available."""
    if host.simulation:
        return FuturesPartialExitHelpers._safe_positive_float(row.get("entry_contract_size"), 0.0)
    return 0.0


def execute_futures_partial_tp(self, sym, d, curr, move_pct, pnl_pct_margin, entry, liq_price, margin, lev, pos_type, *, services=None) -> bool:
    'Sell PARTIAL_SELL_PCT% of the position at market.\n\n        On success:\n  Persist actual fill price, sold amount, fee\n  Compute partial PnL with proportional entry fee\n  Update state: partial_sold=True, break_even=True (arms trailing)\n  partial_profit_realized accumulated for total-PnL Telegram messages\n        '
    services = _resolve_services(services)
    if getattr(self, 'BOT_NAME', None) == 'FUTREND' and getattr(self, 'simulation', None) is False:
        from trading.futrend_close_policy import run_futrend_physical_partial_tp
        return run_futrend_physical_partial_tp(
            self, services, sym, d, curr, move_pct, liq_price, lev, pos_type)
    from trading.original_service_port_capture import invoke_original_port
    ApiCallReservation = services.global_value('ApiCallReservation')
    Decimal = services.global_value('Decimal')
    FuturesExitsMixin = services.exit_helpers
    ROUND_DOWN = services.global_value('ROUND_DOWN')
    _clear_futures_partial_exit_intent = services.private_helpers._clear_futures_partial_exit_intent
    _ensure_futures_partial_exit_intent = services.private_helpers._ensure_futures_partial_exit_intent
    _futures_exit_intent_schema_status = services.private_helpers._futures_exit_intent_schema_status
    _futures_partial_exit_lookup_since_ms = services.private_helpers._futures_partial_exit_lookup_since_ms
    _futures_partial_exit_order_is_terminal = services.private_helpers._futures_partial_exit_order_is_terminal
    _has_futures_partial_exit_intent = services.private_helpers._has_futures_partial_exit_intent
    _is_legacy_completed_partial_exit_tail = services.private_helpers._is_legacy_completed_partial_exit_tail
    _persist_futures_partial_accounting_wal = services.private_helpers._persist_futures_partial_accounting_wal
    _persist_futures_partial_exact_funding = services.private_helpers._persist_futures_partial_exact_funding
    _persist_futures_partial_fill_checkpoint = services.private_helpers._persist_futures_partial_fill_checkpoint
    _utc_now_str = services.global_value('_utc_now_str')
    calc_unrealized_pnl = services.global_value('calc_unrealized_pnl')
    math = services.global_value('math')
    order_id_text_or_none = services.global_value('order_id_text_or_none')
    record_api_error = services.global_value('record_api_error')
    safe_funding_scale = services.global_value('safe_funding_scale')
    safe_proportional_fee = services.global_value('safe_proportional_fee')
    time = services.global_value('time')
    try_consume_api_call = services.global_value('try_consume_api_call')
    log_event, send_telegram = services.resolve('core.logger', 'log_event', 'send_telegram')

    save_trade_db, = services.resolve('core.database', 'save_trade_db')

    reduce_only_params, = services.resolve('config.exchange_config', 'reduce_only_params')

    TELEGRAM_TOKEN, TELEGRAM_CHAT_ID = services.resolve('config.telegram_config', 'TELEGRAM_TOKEN', 'TELEGRAM_CHAT_ID')

    create_order_with_retry, extract_or_estimate_futures_fee, safe_remaining = services.resolve('bot_utils', 'create_order_with_retry', 'extract_or_estimate_futures_fee', 'safe_remaining')

    update_many_if_current, = services.resolve('bot_utils.trade_state', 'update_many_if_current')



    if not self.simulation:

        getter = getattr(self.state, "get", None)

        current = getter(sym) if callable(getter) else d

        if (

            _futures_exit_intent_schema_status(d, "full")[0]

            or _futures_exit_intent_schema_status(current, "full")[0]

        ):

            log_event(f"Partial-TP {sym}: pending full exit must recover first", "WARN")

            return False

    if (

        not self.simulation

        and _is_legacy_completed_partial_exit_tail(d)

    ):

        if not _clear_futures_partial_exit_intent(self.state, sym, d):

            log_event(

                f"Partial-TP {sym}: completed legacy intent residue "

                "could not be cleared durably",

                "ERROR",

            )

        else:

            log_event(

                f"Partial-TP {sym}: cleared completed legacy intent "

                "residue",

                "WARN",

            )

        return False



    pending_partial_intent = _has_futures_partial_exit_intent(d)

    if self.simulation and pending_partial_intent:

        log_event(

            f"{sym}: LIVE partial-TP intent present in SIM mode - "

            "manual recovery required",

            "ERROR",

        )

        return False

    partial_pct = FuturesExitsMixin._safe_finite_float(

        self.C("PARTIAL_SELL_PCT"), 0.0

    )

    if not pending_partial_intent:

        if partial_pct <= 0:

            return False

        if partial_pct > 1:

            partial_pct = 1.0

    symbol_full = f"{sym}/USDT:USDT"
    from trading.position_cash_runtime import (
        is_mexc_whole_position_cash, resolve_mexc_whole_position_cash,
        is_position_cash_candidate, resolve_position_cash_fragment,
    )
    position_cash_candidate = not self.simulation and is_position_cash_candidate(
        d, bot_name=self.BOT_NAME, symbol=sym, contract_size=d.get("entry_contract_size"))
    mexc_position_cash = not self.simulation and is_mexc_whole_position_cash(self.ex, d, bot_name=self.BOT_NAME)

    if (

        not self.simulation

        and not position_cash_candidate
        and not mexc_position_cash
        and d.get("entry_funding_window_unverified") is True

    ):

        fetch_realized_funding, = services.resolve('bot_utils.futures_funding', 'fetch_realized_funding')



        exact_funding = fetch_realized_funding(

            self.ex,

            symbol_full,

            d.get("buy_time"),

            notional_usdt=(margin * lev if margin > 0 and lev > 0 else None),

            _expected_position_type=pos_type,

        )

        if exact_funding is None:

            log_event(

                f"Partial-TP {sym}: exact recovered funding history "

                "unavailable; submit deferred",

                "ERROR",

            )

            return False

        try:

            funding_persisted = _persist_futures_partial_exact_funding(

                self.state, sym, d, exact_funding,

            )

        except Exception:

            funding_persisted = False

        if funding_persisted is not None and funding_persisted is not True:

            log_event(

                f"Partial-TP {sym}: exact recovered funding was not "

                "durable; submit deferred",

                "ERROR",

            )

            return False

        d = dict(d)

        d["funding_paid"] = exact_funding

    amount_total = FuturesExitsMixin._safe_nonnegative_amount(

        d.get("amount", 0))

    if amount_total <= 0:

        return False

    initial_entry_fee = FuturesExitsMixin._safe_finite_float(

        d.get("initial_entry_fee", d.get("fees_paid", 0.0)), None

    )

    original_amount = FuturesExitsMixin._safe_finite_float(

        d.get("original_amount", d.get("amount", 0)), None

    )

    if initial_entry_fee is None or original_amount is None:

        log_event(

            f"{sym}: partial-TP accounting state invalid before submit",

            "ERROR",

        )

        return False

    raw_partial = (

        FuturesExitsMixin._safe_nonnegative_amount(

            d.get(_PARTIAL_EXIT_AMOUNT)

        )

        if pending_partial_intent

        else amount_total * partial_pct

    )

    margin_mode = str(d.get("margin_mode") or self.C("MARGIN_MODE", "isolated") or "isolated").lower()



    # Include contract size in the notional computation. For typical Bitget

    # USDT-M perpetuals contract_size=1; for inverse/COIN-M or markets with

    # contract multipliers (Bybit inverse) it's the difference between TP

    # firing correctly and skipping erroneously.

    opening_contract_size = (
        FuturesExitsMixin._safe_positive_float(d.get("entry_contract_size"), 0.0)
        or FuturesExitsMixin._safe_positive_float(d.get("contract_size"), 0.0)
    )
    contract_size = opening_contract_size or FuturesExitsMixin._safe_positive_float(
        self._get_contract_size(symbol_full), 0.0,
    )

    remaining_after = amount_total - raw_partial
    fill_price = curr
    cross_partial_depth = None

    slice_notional = raw_partial * curr * contract_size

    rem_notional   = remaining_after * curr * contract_size

    # Min-notional pre-check against the REAL per-market floor

  # (limits.cost.min via the shared helper), not a hardcoded 5.0  some

    # perps floor at 1 USDT, others at 10. contract_size is folded into the

    # effective amount so the helper's amount*price equals our notional.

    _check_min_notional, = services.resolve('bot_utils.futures_exits', '_check_min_notional')

    ok_slice, ok_rem = True, True

    if not pending_partial_intent:

        ok_slice, _ = _check_min_notional(

            self.ex, symbol_full, raw_partial * contract_size, curr

        )

        ok_rem, _ = _check_min_notional(

            self.ex, symbol_full, remaining_after * contract_size, curr

        )

    if ok_slice and ok_rem and self.simulation and self.BOT_NAME == "CROSS":
        try:
            from trading.cross_sim_exit_depth import observe_partial_exit_depth

            cross_side = "sell" if pos_type == "LONG" else "buy"
            cross_amount = raw_partial * contract_size
            cross_partial_depth = observe_partial_exit_depth(self, symbol_full, cross_side, cross_amount)
        except Exception:
            pass  # The existing paper quote remains available for the close.
        current = self.state.get(sym)
        if (current is None or any(current.get(key) != d.get(key) for key in (
                "entry_id", "buy_time", "position_type", "amount", "partial_sold"))):
            return False
        if cross_partial_depth is not None:
            fill_price = cross_partial_depth[0]
            slice_notional = cross_amount * fill_price
            rem_notional = remaining_after * contract_size * fill_price
            ok_slice, _ = _check_min_notional(self.ex, symbol_full, cross_amount, fill_price)
            ok_rem, _ = _check_min_notional(self.ex, symbol_full, remaining_after * contract_size, fill_price)

    if not ok_slice or not ok_rem:

        persisted = update_many_if_current(self.state, sym, {

            "break_even": True,

            "partial_tp_blocked_min_notional": True,

            "partial_tp_blocked_min_notional_until": time.time() + 300.0,

        }, d)

        if not persisted:

            log_event(

                f"{sym}: partial-TP would violate min-notional "

                f"(slice={slice_notional:.2f} USDT, "

                f"remainder={rem_notional:.2f} USDT, "

                f"contract_size={contract_size}); restart-safe trailing "

                "transition is not durable and remains unconfirmed",

                "ERROR",

            )

            return False

        log_event(

            f"{sym}: partial-TP would violate min-notional "

            f"(slice={slice_notional:.2f} USDT, "

            f"remainder={rem_notional:.2f} USDT, "

            f"contract_size={contract_size}) - "

            "skipping, transitioned to trailing",

            "WARN"

        )

        return False



    booked_move_pct = move_pct
    if cross_partial_depth is not None:
        booked_move_pct = (fill_price / entry - 1.) * (100. if pos_type == "LONG" else -100.)
    exit_quote = None
    if self.simulation and getattr(self, "_futures_sim_close_build", None) is not None:
        try:
            from trading.futures_sim_close_build import capture_futures_sim_exit_quote

            exit_quote = capture_futures_sim_exit_quote(self, d, fill_price, is_partial=True)
        except Exception:
            pass  # Optional market evidence cannot veto an exit.

    fill_src = "simulation" if self.simulation else "initial"

    bind_fill_evidence = self.BOT_NAME == "FUTURES"

    partial_amount = raw_partial

    partial_fee = 0.0

    exch_oid = None  # real order id - unique trade-dedup key



    if self.simulation:

        taker_fee_rate, = services.resolve('bot_utils.fee_math', 'taker_fee_rate')

        simulated_fee_rate = taker_fee_rate(self.ex, symbol_full)
        partial_fee = raw_partial * contract_size * fill_price * simulated_fee_rate

    else:

        try:

            if not pending_partial_intent:

                try:

                    safe_amount_to_precision, = services.resolve('config.exchange_config', 'safe_amount_to_precision')

                    partial_amount = FuturesExitsMixin._precision_amount_or_none(

                        safe_amount_to_precision(

                            self.ex, symbol_full, raw_partial

                        )

                    )

                    if partial_amount is None:

                        log_event(

                            f"{sym}: partial amount precision invalid - skip",

                            "WARN",

                        )

                        return False

                except Exception:

                    try:

                        partial_amount = float(

                            Decimal(str(raw_partial)).quantize(

                                Decimal("0.0001"), rounding=ROUND_DOWN

                            )

                        )

                    except (TypeError, ValueError, ArithmeticError):

                        partial_amount = 0.0

            if partial_amount <= 0:

                log_event(f"{sym}: partial amount below exchange minimum - skip", "WARN")

                return False

            close_side = "sell" if pos_type == "LONG" else "buy"

            client_order_id, partial_amount, created_intent = (

                _ensure_futures_partial_exit_intent(

                    self.state,

                    sym,

                    d,

                    requested_amount=partial_amount,

                    position_side=pos_type,

                    bot_name=self.BOT_NAME,

                )

            )

            observed_filled = FuturesExitsMixin._safe_nonnegative_amount(

                d.get(_PARTIAL_EXIT_OBSERVED_FILLED)

            )

            order_params = reduce_only_params(

                position_side=(

                    "long" if pos_type == "LONG" else "short"

                ),

                margin_mode=margin_mode,

                leverage=max(1, int(math.ceil(lev))),

                client_order_id=client_order_id,

            )

            _exchange_id, _find_order_by_client_id, _order_confirmed_terminal_zero_fill, _order_landed, _order_refresh_conflicts, _requested_position_side = services.resolve('bot_utils.futures_order', '_exchange_id', '_find_order_by_client_id', '_order_confirmed_terminal_zero_fill', '_order_landed', '_order_refresh_conflicts', '_requested_position_side')

            requested_position_side = _requested_position_side(order_params)

            order = None

            if not created_intent:

                lookup_status = {}

                lookup_since_ms = _futures_partial_exit_lookup_since_ms(d)

                order = _find_order_by_client_id(

                    self.ex,

                    symbol_full,

                    client_order_id,

                    log_event=log_event,

                    lookup_status=lookup_status,

                    expected_amount=partial_amount,

                    expected_side=close_side,

                    expected_position_side=requested_position_side,

                    exchange_id=_exchange_id(self.ex),

                    expected_reduce_only=True,

                    lookup_since_ms=lookup_since_ms,

                )

                recovery_conflict = (

                    isinstance(order, dict)

                    and order.get("_bot_recovery_conflict") is True

                )

                if lookup_status.get("unavailable") or recovery_conflict:

                    log_event(

                        f"Partial-TP {sym}: pending order recovery "

                        "unavailable or conflicting - retry remains blocked",

                        "ERROR" if recovery_conflict else "WARN",

                    )

                    return False

                if (

                    order is None

                    and lookup_since_ms is not None

                    and lookup_status.get("complete_negative") is True

                ):

                    if observed_filled > 0:

                        log_event(

                            f"Partial-TP {sym}: complete negative order "

                            "evidence contradicts a durable earlier "

                            "partial fill - retry remains blocked",

                            "ERROR",

                        )

                        return False

                    # A failed fill checkpoint can leave only this CID.

                    # Later negative history cannot prove it never executed.

                    log_event(

                        f"Partial-TP {sym}: negative recovery cannot clear "

                        "a durable submit intent; recovery remains pending",

                        "WARN",

                    )

                    return False

                if _order_confirmed_terminal_zero_fill(order):

                    if observed_filled > 0:

                        log_event(

                            f"Partial-TP {sym}: terminal zero-fill "

                            "snapshot contradicts a durable earlier "

                            "partial fill - retry remains blocked",

                            "ERROR",

                        )

                        return False

                    log_event(

                        f"Partial-TP {sym}: later zero-fill recovery cannot "

                        "clear a durable submit intent",

                        "WARN",

                    )

                    return False

                if order is None or not _order_landed(order):

                    log_event(

                        f"Partial-TP {sym}: pending order not proven "

                        "terminal - retry remains blocked",

                        "WARN",

                    )

                    return False

            if order is None:

                registry_order_guard, = services.resolve('bot_utils.trade_state', 'registry_order_guard')

                with registry_order_guard(

                    self.state, sym, d

                ) as ownership_live:

                    if not isinstance(ownership_live, dict):

                        return False

                    if ownership_live.get("claim_conflict"):

                        log_event(

                            f"{sym}: partial-TP blocked by registry claim "

                            f"conflict",

                            "ERROR",

                        )

                        return False

                    if _futures_exit_intent_schema_status(ownership_live, "full")[0]:

                        return False

                    live_client_order_id = order_id_text_or_none(

                        ownership_live.get(_PARTIAL_EXIT_CLIENT_ID)

                    )

                    live_requested_amount = (

                        FuturesExitsMixin._safe_positive_float(

                            ownership_live.get(_PARTIAL_EXIT_AMOUNT), 0.0

                        )

                    )

                    amount_tolerance = max(1e-12, partial_amount * 1e-9)

                    if (

                        live_client_order_id != client_order_id

                        or abs(live_requested_amount - partial_amount)

                        > amount_tolerance

                        or ownership_live.get(_PARTIAL_EXIT_SIDE) != pos_type

                        or ownership_live.get(_PARTIAL_EXIT_MODE) != "LIVE"

                    ):

                        log_event(

                            f"{sym}: partial-TP durable intent changed "

                            "before submit",

                            "ERROR",

                        )

                        return False

                    order = create_order_with_retry(

                        self.ex,

                        symbol_full,

                        close_side,

                        partial_amount,

                        params=order_params,

                        shutdown_event=self._shutdown_event,

                        max_attempts=1,

                        action_label=f"partial-TP {sym}",

                        log_event=log_event,

                        **({"return_terminal_zero_fill": True} if self.BOT_NAME == "FUTURES" else {}),

                    )

            if created_intent and _order_confirmed_terminal_zero_fill(order):

                _clear_futures_partial_exit_intent(self.state, sym, d)

                return False

            exch_oid = (

                order_id_text_or_none(order.get("id"))

                or order_id_text_or_none(order.get("orderId"))

            )

            actual_filled = FuturesExitsMixin._safe_nonnegative_amount(

                order.get("filled") if isinstance(order, dict) else None)



            def resolve_order_price(snapshot):

                _resolve_fill_price, = services.resolve('bot_utils.futures_exits', '_resolve_fill_price')

                return _resolve_fill_price(

                    self.ex,

                    symbol_full,

                    snapshot,

                    curr,

                    log_event,

                    expected_side=close_side,

                    expected_position_side=pos_type,

                    expected_client_id=client_order_id,

                    expected_amount=partial_amount,

                    contract_size=opening_contract_size or None,

                )



            if not bind_fill_evidence:

                try:

                    fill_price, fill_src = resolve_order_price(order)

                    actual_filled = FuturesExitsMixin._safe_nonnegative_amount(order.get("filled"))

                except Exception:

                    fill_src = "fallback"

            else:

                _explicit_order_ids, _explicit_client_order_ids, _order_request_conflicts, _TradeRecoveryOrder = services.resolve(

                    'bot_utils.futures_order', '_explicit_order_ids', '_explicit_client_order_ids',

                    '_order_request_conflicts', '_TradeRecoveryOrder',

                )

                request = (symbol_full, close_side, pos_type, _exchange_id(self.ex))

                futures_contract_size_or_none, = services.resolve(

                    'bot_utils.futures_order', 'futures_contract_size_or_none',

                )

                expected_size = (

                    opening_contract_size or futures_contract_size_or_none(self.ex, symbol_full)

                )
                mexc_catalog_size = None
                if request[3] == 'mexc':
                    _mexc_close_catalog_size, = services.resolve('bot_utils.futures_exits', '_mexc_close_catalog_size')
                    mexc_catalog_size = _mexc_close_catalog_size(self.ex, symbol_full)

                order_ids = _explicit_order_ids(order)

                if (not order_ids and _explicit_client_order_ids(order) != {client_order_id}

                        or _order_request_conflicts(

                            order, *request, expected_reduce_only=True, allow_one_way_position_side=True,

                            expected_client_id=client_order_id, expected_amount=partial_amount,

                        )):

                    raise ValueError("partial fill conflicts with the durable order intent")

                exch_oid = next(iter(order_ids), None)

                qualified_price = _qualified_partial_order_price(

                    order, actual_filled, request, client_order_id, partial_amount,

                    expected_size, mexc_catalog_size=mexc_catalog_size, services=services,

                )

                if qualified_price is not None:

                    fill_price, fill_src = qualified_price, "order"

            needs_fill_refresh = actual_filled <= 0 or bind_fill_evidence and fill_src == "initial"

            if needs_fill_refresh and exch_oid:

                try:

                    _t = services.module('time')

                    for _att in range(2):

                        _t.sleep(0.35 * (1 + _att))

                        try:

                            reservation = try_consume_api_call(

                                "futures_partial_tp_fill_fetch_order",

                                critical=True,

                                return_reservation=True,

                            )

                        except Exception as budget_exc:

                            log_event(

                                f"Partial-TP {sym}: fill refresh skipped - "

                                f"API budget gate unavailable "

                                f"({type(budget_exc).__name__})",

                                "WARN",

                            )

                            break

                        if not reservation:

                            log_event(

                                f"Partial-TP {sym}: fill refresh skipped - "

                                f"API budget exhausted",

                                "WARN",

                            )

                            break

                        try:

                            refreshed = self.ex.fetch_order(

                                str(exch_oid), symbol_full

                            )

                        except Exception:

                            if isinstance(reservation, ApiCallReservation):

                                try:

                                    record_api_error(

                                        "futures_partial_tp_fill_fetch_order",

                                        reservation,

                                    )

                                except Exception:

                                    pass

                            raise

                        if not isinstance(refreshed, dict) or not refreshed:

                            if isinstance(reservation, ApiCallReservation):

                                try:

                                    record_api_error(

                                        "futures_partial_tp_fill_fetch_order",

                                        reservation,

                                    )

                                except Exception:

                                    pass

                            break

                        if refreshed and (

                            not isinstance(refreshed, dict)

                            or _order_refresh_conflicts(

                                order,

                                refreshed,

                                symbol_full,

                                close_side,

                                pos_type,

                                _exchange_id(self.ex),

                                expected_reduce_only=True,

                                allow_one_way_position_side=True,

                                expected_client_id=client_order_id,

                                expected_amount=partial_amount,

                            )

                        ):

                            log_event(

                                f"Partial-TP {sym}: fill refresh conflicts "

                                "with the durable close intent",

                                "ERROR",

                            )

                            if bind_fill_evidence:

                                return False

                            break

                        refreshed_filled = FuturesExitsMixin._safe_nonnegative_amount(refreshed.get("filled"))

                        if bind_fill_evidence:

                            qualified_price = _qualified_partial_order_price(

                                refreshed, refreshed_filled, request, client_order_id, partial_amount,

                                expected_size, mexc_catalog_size=mexc_catalog_size, services=services,

                            )

                            if refreshed_filled >= actual_filled and refreshed_filled > 0:

                                actual_filled, order = refreshed_filled, refreshed

                                if qualified_price is not None:

                                    fill_price, fill_src = qualified_price, "fetch_order"

                                break

                        else:

                            actual_filled = refreshed_filled

                            if actual_filled > 0:

                                futures_contract_size_or_none, = services.resolve('bot_utils.futures_order', 'futures_contract_size_or_none')

                                fallback_fill = FuturesExitsMixin._order_fill_price(

                                    refreshed, contract_size=(

                                        opening_contract_size or futures_contract_size_or_none(self.ex, symbol_full)))

                                if fallback_fill > 0:

                                    fill_price = fallback_fill

                                    fill_src = "fetch_order"

                                order = refreshed

                                break

                except ValueError:

                    if bind_fill_evidence:

                        raise

                    actual_filled = 0.0

                except Exception:

                    if not bind_fill_evidence:

                        actual_filled = 0.0

            order_status_observation = order

            if bind_fill_evidence and fill_src == "initial" and exch_oid:

                fetch_my_trades = getattr(self.ex, "fetch_my_trades", None)

                if callable(fetch_my_trades):

                    from trading.original_close_capture import invoke_native_close_leaf



                    endpoint = "futures_exit_fill_fetch_trades"

                    try:

                        reservation = try_consume_api_call(endpoint, critical=True, return_reservation=True)

                    except Exception:

                        reservation = None

                    if reservation:

                        try:

                            trades = invoke_native_close_leaf(

                                'exchange.fetch_my_trades', fetch_my_trades, (symbol_full,), {'limit': 10},

                            )

                        except Exception:

                            if isinstance(reservation, ApiCallReservation):

                                record_api_error(endpoint, reservation)

                        else:

                            known_quantity, aggregate = _bound_partial_trade_aggregate(

                                order, trades, request, client_order_id, partial_amount,

                                embedded=False, services=services,

                            )

                            if actual_filled > 0 and known_quantity > actual_filled and not math.isclose(

                                known_quantity, actual_filled, rel_tol=1e-9, abs_tol=1e-12,

                            ):

                                raise ValueError("partial-exit history quantity contradicts cumulative fill")

                            if aggregate is not None:

                                quantity = aggregate["filled"]

                                if math.isclose(quantity, actual_filled or partial_amount,

                                                rel_tol=1e-9, abs_tol=1e-12):

                                    aggregate_price = FuturesExitsMixin._order_fill_price(

                                        aggregate, contract_size=expected_size,

                                    )

                                    if aggregate_price > 0:

                                        fill_price, fill_src = aggregate_price, "trades"

                                        actual_filled, order = quantity, aggregate

            order_is_terminal = _futures_partial_exit_order_is_terminal(

                order_status_observation,

                requested_amount=partial_amount,

                filled_amount=actual_filled,

            )

            if bind_fill_evidence and isinstance(order_status_observation, _TradeRecoveryOrder):

                # The aggregate's synthetic "closed" status is not an order receipt.

                order_is_terminal = math.isclose(actual_filled, partial_amount, rel_tol=1e-9, abs_tol=1e-12)

            if not bind_fill_evidence and actual_filled <= 0 and order_is_terminal:

                try:

                    fetch_open_position, = services.resolve('bot_utils', 'fetch_open_position')

                    old_amount = float(d.get("amount", 0) or 0)

                    pos, unavailable = fetch_open_position(

                        self.ex,

                        symbol_full,

                        expected_position_side=pos_type,

                    )

                    if pos is not None:

                        _position_contracts_abs, = services.resolve('bot_utils.futures_order', '_position_contracts_abs')



                        remaining_live = _position_contracts_abs(pos)

                        if remaining_live is None:

                            raise ValueError(

                                "position quantity aliases conflict"

                            )

                        actual_filled = max(0.0, old_amount - remaining_live)

                    elif unavailable:

                        actual_filled = 0.0

                except Exception:

                    actual_filled = 0.0

            if actual_filled <= 0:

                log_event(f"Partial-TP {sym}: fill unverified - no PnL booked; "

                          f"state unchanged, retry next tick", "WARN")

                return False

            fill_tolerance = max(1e-12, partial_amount * 1e-9)

            if not order_is_terminal:

                if actual_filled > observed_filled + fill_tolerance:

                    try:

                        observed_persisted = (

                            _persist_futures_partial_fill_checkpoint(

                                self.state,

                                sym,

                                d,

                                actual_filled,

                            )

                        )

                    except Exception as e:

                        observed_persisted = False

                        log_event(

                            f"Partial-TP {sym}: open partial-fill "

                            f"checkpoint failed: {e}",

                            "ERROR",

                        )

                    if observed_persisted is None or observed_persisted is True:

                        d[_PARTIAL_EXIT_OBSERVED_FILLED] = actual_filled

                    else:

                        log_event(

                            f"Partial-TP {sym}: open partial-fill "

                            "checkpoint was not durable; in-memory "

                            "evidence unchanged",

                            "ERROR",

                        )

                log_event(

                    f"Partial-TP {sym}: order still nonterminal with "

                    f"cumulative fill {actual_filled:.12g}/"

                    f"{partial_amount:.12g} - accounting and further "

                    "additional partial submits remain blocked",

                    "WARN",

                )

                return False

            if actual_filled + fill_tolerance < observed_filled:

                log_event(

                    f"Partial-TP {sym}: terminal fill regressed below "

                    "durable cumulative evidence - retry remains blocked",

                    "ERROR",

                )

                return False

            if (

                fill_src not in {"order", "fetch_order", "trades"}

                or FuturesExitsMixin._safe_positive_price(fill_price) <= 0

            ):

                if actual_filled > observed_filled + fill_tolerance:

                    try:

                        _persist_futures_partial_fill_checkpoint(

                            self.state, sym, d, actual_filled,

                        )

                    except Exception as exc:

                        self._log_error(f"unpriced partial fill {sym}", exc)

                log_event(

                    f"Partial-TP {sym}: execution price unverified; "

                    "durable intent retained without accounting or shrink",

                    "WARN",

                )

                return False

            freeze_funding_close_time, = services.resolve('bot_utils.futures_funding', 'freeze_funding_close_time')

            partial_sell_time = freeze_funding_close_time(

                self.state, sym, d, _utc_now_str(), is_partial=True,

            )

            if partial_sell_time is None:

                return False

            if not position_cash_candidate and not mexc_position_cash and d.get("entry_funding_window_unverified") is True:

                exact_funding = fetch_realized_funding(

                    self.ex,

                    symbol_full,

                    d.get("buy_time"),

                    notional_usdt=(

                        margin * lev if margin > 0 and lev > 0 else None

                    ),

                    until_time_str=partial_sell_time,

                    _expected_position_type=pos_type,

                )

                exact_funding = FuturesExitsMixin._safe_finite_float(

                    exact_funding,

                    None,

                )

                if exact_funding is None:

                    log_event(

                        f"Partial-TP {sym}: physical fill retained for "

                        "recovery because exact post-fill funding history "

                        "is unavailable",

                        "ERROR",

                    )

                    return False

                d = dict(d)

                d["funding_paid"] = exact_funding

            partial_amount = min(

                partial_amount, max(actual_filled, observed_filled)

            )

            # Pass the real slice size + contractSize so the estimate is

            # correct even when the exchange returns the market-order

            # response with no fee AND filled=0 (else the exit fee books as

            # 0 and partial PnL is overstated).

            partial_fee = extract_or_estimate_futures_fee(

                self.ex, order, symbol_full, fill_price,

                amount=partial_amount, contract_size=contract_size,

            )

        except Exception as e:

            log_event(f"Partial-TP {sym} failed: {e}", "WARN")

            return False



    if self.simulation:

        # A cutoff alone records an attempt. The simulated fill still uses
        # this attempt's price until its accounting WAL is written.
        if d.get("funding_partial_close_time") is not None:
            d = dict(d)
            d.pop("funding_partial_close_time")
        freeze_funding_close_time, = services.resolve('bot_utils.futures_funding', 'freeze_funding_close_time')

        if cross_partial_depth is not None:
            from datetime import datetime, timezone

            fill_second = cross_partial_depth[4] // 1000
            close_time = datetime.fromtimestamp(fill_second, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        else:
            close_time = _utc_now_str()
        partial_sell_time = freeze_funding_close_time(

            self.state, sym, d, close_time, is_partial=True,
            **({"require_current_opening": True} if cross_partial_depth is not None else {}),

        )

        if partial_sell_time is None:

            return False



    if not self.simulation and d.get("entry_price_unverified") is True:

        # A physical SELL is allowed, but never finalize an estimated BUY.

        # This terminal receipt and residual quantity share one durable CAS.

        update_many_if_current, = services.resolve('bot_utils.trade_state', 'update_many_if_current')

        raw = d.get("entry_basis_pending_closes", [])

        if type(raw) is not list or not order_id_text_or_none(exch_oid):

            return False

        if any(item.get("client_order_id") == client_order_id for item in raw if isinstance(item, dict)):

            return False

        fragment = {

            "client_order_id": client_order_id, "order_id": exch_oid,

            "filled": partial_amount, "price": fill_price, "fee": partial_fee,

            "sell_time": partial_sell_time, "reason": "Partial Take-Profit",

            "funding_total": d.get("funding_paid", 0.0),

            "funding_window_unverified": d.get("entry_funding_window_unverified") is True,

        }

        updates = {

            "entry_basis_pending_closes": raw + [fragment],

            "amount": max(0.0, FuturesExitsMixin._safe_nonnegative_amount(d.get("amount")) - partial_amount),

            "partial_sold": True,

            _PARTIAL_EXIT_CLIENT_ID: None, _PARTIAL_EXIT_AMOUNT: None,

            _PARTIAL_EXIT_SIDE: None, _PARTIAL_EXIT_MODE: None,

            _PARTIAL_EXIT_OBSERVED_FILLED: None, _PARTIAL_EXIT_CREATED_AT: None,

        }

        try:

            return update_many_if_current(self.state, sym, updates, d) is True

        except Exception:

            return False



    # Realized PnL on the partial slice (proportional entry-fee).

    # notional MUST include contract_size: partial_amount is in CONTRACTS,

    # so for contract_size != 1 coins omitting it inflates notional by the

    # contract_size factor (wrong PnL + invested_usdt). Reuse the

    # contract_size fetched at the top so the whole method works from ONE

    # consistent number.

    notional_partial = partial_amount * contract_size * entry

    pnl_partial, _ = calc_unrealized_pnl(entry, fill_price,

                                          notional_partial / max(lev, 1),

                                          lev, pos_type)

  # Safe helpers  partial_sold=False because THIS IS the partial. They

    # defend against state corruption leaving original and amount = 0

    # (division crash).

    prop_entry_fee = safe_proportional_fee(

        initial_entry_fee, partial_amount, original_amount,

        partial_sold=False

    )

    funding_evidence = None
    funding_schedule = {} if self.simulation and self.BOT_NAME == "CROSS" else None

    if self.simulation:

        sim_fragment_funding, = services.resolve('bot_utils.futures_funding', 'sim_fragment_funding')

        funding_partial, funding_evidence = sim_fragment_funding(

            self.ex, bot_name=self.BOT_NAME, symbol=sym, row=d,

            sell_time=partial_sell_time, closed_amount=partial_amount,

            contract_size=contract_size, is_partial=True,

            exchange_order_id=exch_oid,
            **({"schedule_out": funding_schedule} if funding_schedule is not None else {}),

        )

    elif mexc_position_cash:
        from trading.position_activity import MEXC_TERMINAL_PARTIAL_FILL, MEXC_TERMINAL_REDUCTIONS, record_mexc_terminal_reduction

        try:
            reductions = record_mexc_terminal_reduction(d, order_id=exch_oid, client_order_id=client_order_id,
                filled_contracts=partial_amount, cumulative_contracts=original_amount - d['amount'] + partial_amount)
        except (ValueError, TypeError, OverflowError):
            log_event(f"Partial-TP {sym}: MEXC terminal fill does not match the original reduction inventory", "ERROR")
            return False
        checkpoint = {MEXC_TERMINAL_REDUCTIONS: reductions, _PARTIAL_EXIT_OBSERVED_FILLED: partial_amount,
            MEXC_TERMINAL_PARTIAL_FILL: dict(order_id=exch_oid, client_order_id=client_order_id,
                contracts=partial_amount, price=fill_price, fee=partial_fee)}
        if not _persist_futures_partial_accounting_wal(self.state, sym, d, checkpoint):
            return False
        d.update(checkpoint)
        cash_fragment = resolve_mexc_whole_position_cash(self.ex, bot_name=self.BOT_NAME, symbol=sym, row=d,
            sell_time=partial_sell_time, closed_amount=partial_amount, contract_size=contract_size,
            exchange_order_id=exch_oid, close_client_order_id=client_order_id, is_partial=True)
        if cash_fragment is None:
            log_event(f"Partial-TP {sym}: MEXC terminal fill retained pending position funding", "WARN")
            return False
        funding_partial, funding_evidence = cash_fragment
        partial_sell_time = funding_evidence['binding']['sell_time']
    elif position_cash_candidate:
        cash_fragment = resolve_position_cash_fragment(
            self.ex, bot_name=self.BOT_NAME, symbol=sym, row=d,
            sell_time=partial_sell_time, closed_amount=partial_amount,
            contract_size=contract_size, exchange_order_id=exch_oid, is_partial=True)
        if cash_fragment is None:
            log_event(f"Partial-TP {sym}: physical fill retained pending measured position cash", "WARN")
            return False
        funding_partial, funding_evidence = cash_fragment
    else:

        funding_partial = safe_funding_scale(

            float(d.get("funding_paid", 0.0)), partial_amount,

            original_amount, partial_sold=False,

        )

    profit_partial = round(pnl_partial - prop_entry_fee - partial_fee - funding_partial, 2)



    # DB row

    sell_time = partial_sell_time

    partial_trade = dict(

        bot_name=self.BOT_NAME,

        mode_is_sim=self.simulation,

        symbol=sym,

        buy_price=entry, sell_price=fill_price,

        buy_time=d.get("buy_time", ""),

        sell_time=sell_time,

        profit_pct=booked_move_pct, profit_usdt=profit_partial,

        invested_usdt=notional_partial / max(lev, 1),

        reason=("Partial Take-Profit"

                + (" [estimated fill price]" if fill_src == "fallback" else "")),

        rsi_15m=d.get("rsi_15m"), rsi_1h=d.get("rsi_1h"),

        rsi_4h=d.get("rsi_4h"), change_pct=d.get("change_pct"),

        btc_trend=d.get("btc_trend"), fear_greed=d.get("fear_greed"),

        is_futures=True, position_type=pos_type, leverage=lev,

        liquidation_price=liq_price,

        funding_paid=funding_partial,

        funding_evidence=funding_evidence,

        is_partial=True,

        fees_usdt=prop_entry_fee + partial_fee,

        exchange_order_id=exch_oid,

        entry_quality_score=d.get("entry_quality_score"),

        entry_quality_label=d.get("entry_quality_label"),

        entry_quality_reasons=d.get("entry_quality_reasons"),

        entry_id=d.get("entry_id"),

    )

    # Write the physical shrink and the exact accounting event durably

    # before committing PnL. This makes a crash/restart replay idempotent.

    new_amount = safe_remaining(

        FuturesExitsMixin._safe_nonnegative_amount(d.get("amount", 0)),

        partial_amount,

    )

    new_invested = max(0.0, margin - notional_partial / max(lev, 1))

    new_fees = (

        FuturesExitsMixin._safe_finite_float(d.get("fees_paid"), 0.0)

        + partial_fee

    )

    prev_realized = FuturesExitsMixin._safe_finite_float(

        d.get("partial_profit_realized"), 0.0)

    prev_funding_booked = FuturesExitsMixin._safe_finite_float(

        d.get("funding_booked_on_partials"), 0.0)

    updates = {

        "partial_sold": True,

        "break_even": True,

        "partial_tp_blocked_min_notional": False,

        "partial_tp_blocked_min_notional_until": 0.0,

        "amount": new_amount,

        "invested_usdt": new_invested,

        "fees_paid": new_fees,

        "partial_profit_realized": prev_realized + profit_partial,

        "funding_booked_on_partials": prev_funding_booked + funding_partial,

        "funding_booked_on_partials_known": True,

        "funding_partial_close_time": None,

        _PARTIAL_EXIT_CLIENT_ID: None,

        _PARTIAL_EXIT_AMOUNT: None,

        _PARTIAL_EXIT_SIDE: None,

        _PARTIAL_EXIT_MODE: None,

        _PARTIAL_EXIT_OBSERVED_FILLED: None,

        _PARTIAL_EXIT_CREATED_AT: None,

    }

    if self.simulation and self.BOT_NAME == "CROSS" and d.get("partial_sold") is not True:
        # Legacy SIM positions may have provided these operands through
        # fees_paid and amount. Preserve the values used for this booking
        # before those two fields are changed by the partial exit.
        updates["initial_entry_fee"] = initial_entry_fee
        updates["original_amount"] = original_amount

    if d.get("entry_funding_window_unverified") is True:

        updates["funding_paid"] = d["funding_paid"]

    normalize_pending_accounting_items, update_many_if_current = services.resolve('bot_utils.trade_state', 'normalize_pending_accounting_items', 'update_many_if_current')

    pending = normalize_pending_accounting_items(

        d.get("accounting_pending_partials"))

    pending.append(partial_trade)

    if not self.simulation and self.BOT_NAME == "FUTREND":

        # A terminal order is not a deal ID. Keep its exact cumulative

        # reservation alongside this original partial accounting WAL.

        try:

            from trading.futrend_original_order_coverage import FIELD, append_order

            updates[FIELD] = append_order(self, symbol_full, d, order,

                quantity=partial_amount, client_id=client_order_id,

                consumer_id="original-partial:" + client_order_id)

        except (ValueError, TypeError, AttributeError, OverflowError):

            pass  # Physical fill remains on the original recovery path.

    updates["accounting_pending_partials"] = pending
    frozen_schedule = None
    if self.simulation is True and self.BOT_NAME == "CROSS":
        from trading.cross_sim_funding_schedule import freeze_schedule, partial_schedule_wal_fields

        if funding_schedule:
            frozen_schedule = freeze_schedule(getattr(self.ex, "id", None), funding_evidence, funding_schedule)
        updates.update(partial_schedule_wal_fields(d, pending, fresh=frozen_schedule))
    if mexc_position_cash:
        updates[MEXC_TERMINAL_PARTIAL_FILL] = None

    try:

        state_persisted = invoke_original_port(self, 'service.persist_partial_accounting_wal',

                _persist_futures_partial_accounting_wal, (self.state, sym, d, updates), {})

    except Exception as e:

        state_persisted = False

        log_event(f"Partial-TP {sym}: state write-ahead failed: {e}", "ERROR")

    if state_persisted is not None and state_persisted is not True:

        log_event(

            f"{sym}: futures partial-TP state write-ahead failed - DB "

            f"booking deferred fail-closed",

            "ERROR",

        )

        return False



    try:

        if state_persisted is True and cross_partial_depth is not None:
            try:
                from trading.cross_sim_exit_depth import publish_exit_depth

                _, levels, opposite, receipt, observed_at = cross_partial_depth
                origin = publish_exit_depth(self, partial_trade, symbol=symbol_full, side=cross_side,
                                            amount=cross_amount, depth=levels, opposite=opposite, receipt=receipt,
                                            filled_ms=observed_at, entry_fee=prop_entry_fee, fee_rate=simulated_fee_rate)
                if origin is not None:
                    partial_trade["cross_sim_exit_origin"] = origin
            except Exception:
                pass  # Optional evidence cannot veto accounting.
        if state_persisted is True and getattr(self, "_futures_sim_close_build", None) is not None:
            try:
                from trading.futures_sim_close_build import publish_futures_sim_close_origin

                publish_futures_sim_close_origin(self, partial_trade, is_partial=True)
            except Exception:
                pass  # Optional process evidence cannot veto accounting.
        booking_trade = partial_trade
        if state_persisted is True and frozen_schedule is not None:
            booking_trade = dict(partial_trade, cross_sim_funding_schedule=frozen_schedule)
        accounting_ok = invoke_original_port(self, 'service.save_partial_trade', save_trade_db, (), booking_trade) is True

    except Exception as e:

        accounting_ok = False

        log_event(f"save_trade_db partial {sym} failed: {e}", "WARN")

    if accounting_ok:

        try:

            from trading.original_futures_state_capture import invoke_original_futures_state_update

            clear_updates = {"accounting_pending_partials": pending[:-1]}
            if self.simulation is True and self.BOT_NAME == "CROSS":
                clear_updates.update(partial_schedule_wal_fields(updates, pending[:-1]))
            cleared = invoke_original_futures_state_update(self, 'partial_clear',

                update_many_if_current, self.state, sym,

                clear_updates, d,

                port_role='state.clear_partial_accounting')

        except Exception as e:

            cleared = False

            log_event(

                f"Partial-TP {sym}: pending clear failed: {e}", "ERROR"

            )

        if cleared is not None and cleared is not True:

            log_event(

                f"{sym}: futures partial-TP booked but durable pending "

                f"clear failed; idempotent retry retained",

                "ERROR",

            )

    else:

        log_event(

            f"{sym}: futures partial-TP DB save failed - slice kept "

            f"for accounting retry", "WARN")



    log_event(

        f"[{self.BOT_NAME}] PARTIAL {int(partial_pct*100)}% of {sym} ({pos_type}) "

        f"at +{move_pct:.2f}% (+{profit_partial:.2f} USDT, fee {partial_fee:.3f}) - "

        f"Stop on Break-Even",

        "WIN"

    )

    try:

        if not self.simulation:

            send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,

                f"[{self.BOT_NAME}] PARTIAL {pos_type} {sym}\n"

                f"{int(partial_pct*100)}% @ {fill_price:.6f} "

                f"(+{move_pct:.2f}%, +{profit_partial:.2f} USDT)\n"

                f"Stop: Break-Even"

            )

    except Exception as e:

        log_event(f"Telegram failed: {e}", "WARN")

    return True



def bind_partial_helpers(services):
    """Bind the canonical private closure to the caller's original services."""
    return SimpleNamespace(**{name: partial(globals()[name], services=services)
                              for name in _PARTIAL_HELPER_NAMES})


def canonical_exit_helpers(services):
    """Normal bound helpers for offline callers, retaining the actual math."""
    names = ('_safe_positive_price', '_safe_nonnegative_amount', '_safe_finite_float',
             '_safe_positive_float', '_precision_amount_or_none')
    helpers = {name: getattr(FuturesPartialExitHelpers, name) for name in names}
    helpers['_order_fill_price'] = partial(FuturesPartialExitHelpers._order_fill_price,
                                          services=services)
    return SimpleNamespace(**helpers)

_PARTIAL_HELPER_NAMES = ('_futures_order_lookup_since_ms', '_futures_partial_exit_lookup_since_ms', '_has_futures_partial_exit_intent', '_is_legacy_completed_partial_exit_tail', '_futures_exit_intent_schema_status', '_futures_partial_exit_order_is_terminal', '_ensure_futures_partial_exit_intent', '_persist_futures_partial_fill_checkpoint', '_persist_futures_partial_accounting_wal', '_persist_futures_partial_exact_funding', '_clear_futures_partial_exit_intent', '_persist_full_exit_intent_generation', '_full_exit_priced_baseline')
