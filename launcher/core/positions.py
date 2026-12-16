"""
Position read + direct-close helpers used by the stop dialogs and the
emergency-close flow.

Two flavours:

* **Spot**  positions are stored in ``{log_dir}/trades.json``. Closing
  means market-selling the holding and writing the realized PnL to the
  ``trades`` DB table.

* **Futures**  positions are stored in the ``futures_state`` SQLite
  table (with ``trades.json`` as a fallback / metadata source). Closing
  means a reduceOnly market order in LIVE, or a pure DB update in SIM.

All "close" routines are designed to run inside a background thread.
They report progress through a ``log(severity, msg)`` callback supplied
by the caller  typically a thin wrapper around
``ObsidianApp._log_to_card`` that bounces back onto the Tk main thread
via ``app.after(0, )``.

Nothing here imports tkinter directly. Keep it that way.
"""

from __future__ import annotations

import json
import math
import os
from contextlib import ExitStack
from datetime import datetime, timezone

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.order_utils import explicit_trade_symbol_matches
from bot_utils.state_persist import (
    _normalized_entry_id_or_none,
    _valid_buy_time,
    is_canonical_position_symbol,
    position_boolean_rejection_field,
)
from bot_utils.trade_state import (
    validated_close_accounting_mode_or_none,
    validated_pending_partial_accounting_item,
)
from launcher.config.settings import BOT_META, PROJECT_ROOT
from sqlite_safety import SQLiteMigrationRequired
from trading.cross_close_evidence import FIELD as CROSS_CLOSE_FIELD


def _utc_now_str() -> str:
    """UTC timestamp in the format the bots use everywhere else.

    All bot writes use UTC, so the launcher's emergency-close paths must
    too  otherwise, for users in non-UTC timezones, launcher-closed trades
    would land on the wrong calendar day in dashboard aggregates and miss
    the "today" filter.
    """
    try:
        from core.clock import utc_now_str

        return utc_now_str()
    except Exception:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


_LIVE_RESIDUAL_DUST_USDT = 1.0
_POSITIONS_JSON_MAX_BYTES = 4 * 1024 * 1024


class _PositionJsonConstantError(ValueError):
    """A non-standard numeric token made position state ambiguous."""


def _unique_position_state_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate position state JSON key: {key}")
        result[key] = value
    return result


def _reject_position_json_constant(value: str):
    raise _PositionJsonConstantError(
        f"non-standard JSON constant: {value}"
    )


def _read_positions_json(path: str):
    with open(path, "rb") as stream:
        raw = stream.read(_POSITIONS_JSON_MAX_BYTES + 1)
    if len(raw) > _POSITIONS_JSON_MAX_BYTES:
        raise ValueError("position state JSON exceeds size limit")
    return json.loads(
        raw.decode("utf-8-sig"),
        object_pairs_hook=_unique_position_state_object,
        parse_constant=_reject_position_json_constant,
    )


def _close_exchange_quietly(exchange) -> None:
    """Best-effort close for a one-shot synchronous CCXT client."""
    if exchange is None:
        return
    try:
        close = getattr(exchange, "close", None)
        if callable(close):
            close()
            return
    except Exception:
        pass
    try:
        session = getattr(exchange, "session", None)
        close = getattr(session, "close", None)
        if callable(close):
            close()
    except Exception:
        pass


class _LauncherCloseBudgetUnavailable(RuntimeError):
    """A launcher close was not sent because its budget gate failed."""


def _create_futures_close_order_budgeted(ex, symbol_full: str, side: str,
                                         amount: float, params: dict):
    from bot_utils.futures_order import (
        _is_mexc_swap_symbol, _mexc_market_close_receiver, create_order_with_retry,
    )

    if _is_mexc_swap_symbol(ex, symbol_full) and _mexc_market_close_receiver(ex) is not None:
        return create_order_with_retry(
            ex, symbol_full, side, amount, params,
            shutdown_event=None, max_attempts=1, action_label='launcher_futures_close',
        )
    try:
        reservation = try_consume_api_call(
            "launcher_futures_close_create_order",
            critical=True,
            return_reservation=True,
        )
    except Exception as exc:
        raise _LauncherCloseBudgetUnavailable(
            "API budget gate unavailable before launcher futures close"
        ) from exc
    if not reservation:
        raise _LauncherCloseBudgetUnavailable(
            "API budget exhausted before launcher futures close"
        )
    try:
        return ex.create_order(
            symbol_full, "market", side, amount, params=params
        )
    except Exception:
        if isinstance(reservation, ApiCallReservation):
            try:
                record_api_error(
                    "launcher_futures_close_create_order",
                    reservation,
                )
            except Exception:
                pass
        raise


def _fetch_launcher_ticker_budgeted(
    ex,
    symbol: str,
    *,
    endpoint: str,
    critical: bool = False,
):
    try:
        reservation = try_consume_api_call(
            endpoint,
            critical=critical,
            return_reservation=True,
        )
    except Exception:
        return None
    if not reservation:
        return None
    try:
        ticker = ex.fetch_ticker(symbol)
        if not explicit_trade_symbol_matches(ticker, symbol):
            raise ValueError("launcher ticker returned a symbol mismatch")
        if _ticker_last_close_price(ticker) is None:
            raise ValueError("launcher ticker returned no positive price")
        return ticker
    except Exception:
        if isinstance(reservation, ApiCallReservation):
            try:
                record_api_error(endpoint, reservation)
            except Exception:
                pass
        return None


def _finite_float(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _positive_finite(value) -> float | None:
    parsed = _finite_float(value)
    return parsed if parsed is not None and parsed > 0 else None


def _normalized_futures_position_side(value) -> str | None:
    if not isinstance(value, str):
        return None
    normalized = value.strip().upper()
    return normalized if normalized in {"LONG", "SHORT"} else None


def normalize_futures_position_view_row(row) -> dict:
    """Return a render-safe futures row without mutating runtime state."""
    source = row if isinstance(row, dict) else {}
    normalized = dict(source)
    invalid_fields = []
    upstream_invalid = bool(source.get("invalid_state"))
    upstream_error = source.get("state_error")
    if not isinstance(upstream_error, str) or not upstream_error.strip():
        upstream_error = "upstream invalid futures state"

    raw_symbol = source.get("symbol")
    symbol = raw_symbol.strip() if isinstance(raw_symbol, str) else ""
    if not symbol:
        invalid_fields.append("symbol")

    side = _normalized_futures_position_side(source.get("position_type"))
    if side is None:
        invalid_fields.append("position_type")

    numeric = {
        "entry_price": _positive_finite(source.get("entry_price")),
        "current_price": _positive_finite(source.get("current_price")),
        "margin_usdt": _positive_finite(source.get("margin_usdt")),
        "leverage": _positive_finite(source.get("leverage")),
        "unrealized_pnl": _finite_float(source.get("unrealized_pnl", 0.0)),
        "unrealized_pct": _finite_float(source.get("unrealized_pct", 0.0)),
    }
    for key, value in numeric.items():
        if value is None:
            invalid_fields.append(key)

    normalized["symbol"] = symbol or "?"
    normalized["position_type"] = side or "?"
    for key, value in numeric.items():
        normalized[key] = value if value is not None else 0.0

    errors = []
    if upstream_invalid:
        errors.append(upstream_error)
    if invalid_fields:
        errors.append("invalid futures view fields: " + ", ".join(invalid_fields))
    if errors:
        normalized["invalid_state"] = True
        normalized["state_error"] = "; ".join(errors)
    else:
        normalized.pop("invalid_state", None)
        normalized.pop("state_error", None)
    return normalized


def normalize_spot_position_view_row(row) -> dict:
    """Return a render-safe spot row without mutating runtime state."""
    source = row if isinstance(row, dict) else {}
    normalized = dict(source)
    invalid_fields = []
    upstream_invalid = bool(source.get("invalid_state"))
    upstream_error = source.get("state_error")
    if not isinstance(upstream_error, str) or not upstream_error.strip():
        upstream_error = "upstream invalid spot state"

    raw_symbol = source.get("symbol")
    symbol = raw_symbol.strip() if isinstance(raw_symbol, str) else ""
    if not symbol:
        invalid_fields.append("symbol")

    numeric = {
        "buy_price": _positive_finite(source.get("buy_price")),
        "current_price": _positive_finite(source.get("current_price")),
        "invested_usdt": _positive_finite(source.get("invested_usdt")),
        "unrealized_pnl": _finite_float(source.get("unrealized_pnl", 0.0)),
        "unrealized_pct": _finite_float(source.get("unrealized_pct", 0.0)),
    }
    for key, value in numeric.items():
        if value is None:
            invalid_fields.append(key)

    normalized["symbol"] = symbol or "?"
    for key, value in numeric.items():
        normalized[key] = value if value is not None else 0.0

    errors = []
    if upstream_invalid:
        errors.append(upstream_error)
    if invalid_fields:
        errors.append("invalid spot view fields: " + ", ".join(invalid_fields))
    if errors:
        normalized["invalid_state"] = True
        normalized["state_error"] = "; ".join(errors)
    else:
        normalized.pop("invalid_state", None)
        normalized.pop("state_error", None)
    return normalized


def _pending_accounting_items_fail_closed(value) -> list:
    """Accept legacy single-dict state without dropping malformed evidence."""
    if not value:
        return []
    if isinstance(value, dict):
        return [dict(value)]
    if isinstance(value, list):
        return list(value)
    return [value]


def _launcher_spot_exit_client_order_id(row: dict, sym: str,
                                        bot_name: str) -> str:
    from bot_utils.order_utils import order_id_text_or_none

    existing = order_id_text_or_none(
        row.get("launcher_exit_client_order_id")
    )
    if existing and existing.isascii() and len(existing) <= 32:
        return existing

    from uuid import uuid4

    from trading.execution_quality import make_client_order_id

    entry_id = order_id_text_or_none(row.get("entry_id")) or "legacy"
    intent_id = f"{entry_id}:{uuid4().hex}"
    return make_client_order_id(
        intent_id, f"{bot_name}:{sym}:launcher-close", prefix="sx"
    )


def _atomic_save_json_confirmed(path: str, payload: dict) -> bool:
    from bot_utils.state_persist import atomic_save_json

    return atomic_save_json(path, payload) is True


def _persist_launcher_spot_exit_fields(trades_file: str, all_rows: dict,
                                       sym: str, row: dict,
                                       updates: dict, *, clear_fields=()) -> dict | None:
    from bot_utils.trade_state import same_position_generation

    try:
        latest = _read_close_json_positions(trades_file)
    except (OSError, ValueError):
        return None
    current = latest.get(sym)
    if not isinstance(current, dict) or (current != row and not same_position_generation(current, row)):
        return None
    missing = object()
    updated = dict(current)
    for key in set(updates) | set(clear_fields):
        expected = row.get(key, missing)
        observed = current.get(key, missing)
        value = updates.get(key, missing)
        if observed != expected and observed != value:
            return None
        if value is missing:
            updated.pop(key, None)
        else:
            updated[key] = value
    latest[sym] = updated
    if updated != current and not _atomic_save_json_confirmed(trades_file, latest):
        return None
    all_rows[sym] = updated
    return updated


def _checkpoint_launcher_entry_basis_claim(bot_name, symbol, row) -> bool:
    from bot_utils.trade_state import _claim_extra_fields_for, _normalize_position_row
    from core.database import open_position_claim_generation_conflicts, upsert_open_position
    is_futures = str(row.get("position_type") or "SPOT").upper() != "SPOT"
    normalized, rejection = _normalize_position_row(row, is_futures=is_futures)
    if normalized is None or rejection:
        return False
    if open_position_claim_generation_conflicts(
        bot_name, symbol, normalized.get("position_type", "SPOT"), normalized.get("entry_id")
    ) is not False:
        return False
    return upsert_open_position(
        bot_name=bot_name, symbol=symbol,
        buy_price=normalized.get("buy_price", normalized.get("buy")),
        buy_time=normalized.get("buy_time"), amount=normalized.get("amount"),
        invested_usdt=normalized.get("invested_usdt"),
        position_type=normalized.get("position_type", "SPOT"),
        leverage=normalized.get("leverage", 1.0), state="OPEN",
        extra={key: normalized[key] for key in _claim_extra_fields_for(bot_name, normalized) if key in normalized},
        preserve_existing_generation=True,
    ) is True


class _LauncherEntryBasisState:
    """Generation-bound adapter for the existing launcher JSON checkpoint."""

    def __init__(self, path, rows, bot_name):
        self.path, self.rows, self.bot_name = path, rows, bot_name

    def get(self, symbol):
        latest = _read_positions_json(self.path)
        if not isinstance(latest, dict):
            raise ValueError("launcher entry basis state is not an object")
        self.rows.clear()
        self.rows.update(latest)
        row = self.rows.get(symbol)
        return dict(row) if isinstance(row, dict) else None

    def update_many(self, symbol, fields, *, expected_row):
        from bot_utils.trade_state import same_position_generation
        current = self.get(symbol)
        if not isinstance(current, dict) or not same_position_generation(current, expected_row):
            return False
        original = dict(current)
        pending_fields = {**fields, "claim_registry_pending": True,
                          "claim_registry_pending_reason": "entry-basis-checkpoint"}
        updated = _persist_launcher_spot_exit_fields(self.path, self.rows, symbol, current, pending_fields)
        if updated is None:
            self.rows[symbol] = original
            return False
        try:
            confirmed = _checkpoint_launcher_entry_basis_claim(self.bot_name, symbol, updated)
        except Exception:
            confirmed = False
        if not confirmed:
            return False
        return _persist_launcher_spot_exit_fields(
            self.path, self.rows, symbol, updated, {},
            clear_fields=("claim_registry_pending", "claim_registry_pending_reason"),
        ) is not None


def _ticker_last_close_price(ticker: dict | None) -> float | None:
    if not isinstance(ticker, dict):
        return None
    for key in ("last", "close"):
        raw = ticker.get(key)
        if isinstance(raw, bool):
            continue
        price = _positive_finite(raw)
        if price is not None:
            return price
    return None


def _non_negative_finite(value) -> float | None:
    parsed = _finite_float(value)
    return parsed if parsed is not None and parsed >= 0 else None


def _state_value_prefer_key(row: dict, preferred: str, legacy: str):
    return row.get(preferred) if preferred in row else row.get(legacy)


def _causal_entry_id_or_none(value) -> str | None:
    if not isinstance(value, str):
        return None
    entry_id = value.strip()
    if (
        not entry_id
        or len(entry_id) > 64
        or any(ord(char) < 32 or ord(char) == 127 for char in entry_id)
    ):
        return None
    return entry_id


def _futures_dashboard_matches_json_generation(
    dashboard_row: dict,
    json_row: dict,
) -> bool:
    """Never combine dashboard prices/side with another local generation."""
    raw_local_id = json_row.get("entry_id")
    if raw_local_id is None:
        return True
    local_id = _causal_entry_id_or_none(raw_local_id)
    dashboard_id = _causal_entry_id_or_none(dashboard_row.get("entry_id"))
    buy_time = json_row.get("buy_time") or json_row.get("opened_at")
    local_side = json_row.get("position_type")
    dashboard_side = dashboard_row.get("position_type")
    if local_side in ("LONG", "SHORT") and dashboard_side in ("LONG", "SHORT") and local_side != dashboard_side:
        return False
    return (
        local_id is not None
        and dashboard_id == local_id
        and _valid_buy_time(buy_time)
        and dashboard_row.get("opened_at") == buy_time
    )


def _invalid_json_position_rows(state: dict) -> list:
    return [
        symbol
        for symbol, row in state.items()
        if not is_canonical_position_symbol(symbol)
        or not isinstance(row, dict)
        or position_boolean_rejection_field(row) is not None
    ]


def _invalid_spot_position_row(
    symbol: str,
    row: dict | None,
    detail: str,
    simulation: bool,
) -> dict:
    row = row or {}
    unverified = ("entry_price_unverified" in row
                  and row["entry_price_unverified"] is not False)
    pending = ("verified_flat_pending_accounting" in row
               and row["verified_flat_pending_accounting"] is not False)
    return {
        "symbol": symbol,
        "mode": "SIM" if bool(simulation) else "LIVE",
        "buy_price": 0.0,
        "current_price": 0.0,
        "amount": 0.0,
        "invested_usdt": 0.0,
        "buy_time": row.get("buy_time") or row.get("opened_at"),
        "unrealized_pnl": None if unverified or pending else 0.0,
        "unrealized_pct": None if unverified or pending else 0.0,
        "entry_price_unverified": unverified,
        "verified_flat_pending_accounting": pending,
        "invalid_state": True,
        "state_error": detail,
    }


def _verified_launcher_spot_fee(ex, order: dict, base: str,
                                fill_price: float, filled: float) -> float | None:
    """Resolve fee currency truth; an unpriced observed token is pending."""
    from trading.fee_utils import extract_fee_usdt_known, DEFAULT_TAKER_FEE
    if not isinstance(order, dict):
        return None
    normalized = {**order, "average": fill_price, "symbol": f"{base}/USDT"}
    fee, known = extract_fee_usdt_known(normalized, base_override=base)
    if known:
        return fee
    fees = order.get("fees")
    if not fees:
        single = order.get("fee")
        fees = [single] if single else []
    if not fees:
        return filled * fill_price * DEFAULT_TAKER_FEE
    if not isinstance(fees, list) or len(fees) > 16:
        return None
    total = 0.0
    rates = {}
    from trading.fee_utils import _fee_to_usdt_known
    for item in fees:
        if not isinstance(item, dict):
            return None
        converted, item_known = _fee_to_usdt_known(item, normalized, base)
        if item_known:
            total += converted
            continue
        currency = item.get("currency")
        cost = _finite_float(item.get("cost"))
        if (not isinstance(currency, str) or not currency.isalnum()
                or cost is None or cost < 0.0):
            return None
        currency = currency.upper()
        if currency not in rates:
            symbol = f"{currency}/USDT"
            reservation = try_consume_api_call(
                "launcher_spot_close_fee_conversion", critical=True,
                return_reservation=True,
            )
            if not reservation:
                return None
            try:
                ticker = ex.fetch_ticker(symbol)
                if not explicit_trade_symbol_matches(ticker, symbol):
                    raise ValueError("fee conversion ticker identity mismatch")
                rate = _ticker_last_close_price(ticker)
                if rate is None:
                    raise ValueError("fee conversion price unavailable")
                rates[currency] = rate
            except Exception:
                if isinstance(reservation, ApiCallReservation):
                    record_api_error("launcher_spot_close_fee_conversion", reservation)
                return None
        total += cost * rates[currency]
    return total if math.isfinite(total) else None


def _clamp_sim_cross_close_costs(
    *,
    bot_name: str,
    sim_only: bool,
    notional: float,
    taker_fee: float,
    entry_fee: float,
    exit_fee: float,
    funding_for_close: float,
) -> tuple[float, float, float]:
    """Keep CROSS SIM manual-close accounting on notional-based costs.

    CROSS SIM stores base-coin amounts in ``trades.sim.json``. The launcher
    close fallback also serves live futures bots where exchange contract size
    matters, so contract-size math stays untouched there. For CROSS SIM we
    clamp to the same notional-based envelope as the bot close path; otherwise
    low-price symbols can produce absurd fees when coin amount is interpreted
    like contracts.
    """
    if str(bot_name).upper() != "CROSS" or not sim_only or notional <= 0:
        return entry_fee, exit_fee, funding_for_close

    fee_rate = taker_fee if taker_fee > 0 else 0.001
    expected_side_fee = notional * fee_rate
    max_side_fee = max(expected_side_fee * 5.0, notional * 0.02)

    if entry_fee < 0 or entry_fee > max_side_fee:
        entry_fee = expected_side_fee
    if exit_fee < 0 or exit_fee > max_side_fee:
        exit_fee = expected_side_fee

    # Two individually plausible sides can exceed the DB's combined
    # limit. Apply the same SIM estimate before freezing the first WAL.
    if entry_fee + exit_fee > max(0.25, notional * 0.02):
        entry_fee = exit_fee = expected_side_fee

    max_funding = notional * 0.20
    if abs(funding_for_close) > max_funding:
        funding_for_close = 0.0

    return entry_fee, exit_fee, funding_for_close


def _launcher_futures_close_funding(
    ex, symbol_full: str, row: dict, *, amount: float,
    original_amount: float, notional: float, until_time: str,
    _resolution_evidence: dict | None = None,
    bot_name: str | None = None, exchange_order_id: str | None = None,
) -> float | None:
    """Resolve the complete close window before freezing realized accounting."""
    from bot_utils.futures_funding import (
        fetch_or_estimate_funding, fetch_realized_funding, has_pending_funding_scope_conflict,
    )
    from bot_utils.fee_math import safe_remaining_funding

    opened = row.get("opened_at") or row.get("buy_time")
    resolution = _resolution_evidence if isinstance(_resolution_evidence, dict) else {}
    resolution.clear()
    from trading.position_cash_runtime import (
        is_mexc_whole_position_cash, mexc_whole_close_client_id, resolve_mexc_whole_position_cash,
        is_position_cash_candidate, resolve_position_cash_fragment,
    )
    cash_size = _positive_finite(row.get("entry_contract_size"))
    native_row = dict(row)
    raw = row.get('_raw_json_state')
    native_row.setdefault("buy_time", opened)
    native_symbol = symbol_full.split('/')[0]
    mexc_row = {**native_row, **raw} if isinstance(raw, dict) else native_row
    if is_mexc_whole_position_cash(ex, mexc_row, bot_name=bot_name):
        resolved = resolve_mexc_whole_position_cash(ex, bot_name=bot_name, symbol=native_symbol,
            row=mexc_row, sell_time=until_time, closed_amount=amount,
            contract_size=_positive_finite(mexc_row.get('entry_contract_size'))
                          or _positive_finite(mexc_row.get('contract_size')),
            exchange_order_id=exchange_order_id, close_client_order_id=mexc_whole_close_client_id(mexc_row))
        if resolved is None:
            return None
        cost, evidence = resolved
        resolution.update(source='private_position_payments', position_cash_evidence=evidence,
                          mexc_close_execution_time=evidence['binding']['sell_time'])
        return cost
    if is_position_cash_candidate(native_row, bot_name=bot_name, symbol=native_symbol,
                                  contract_size=cash_size):
        resolved = resolve_position_cash_fragment(ex, bot_name=bot_name, symbol=native_symbol,
            row=native_row, sell_time=until_time, closed_amount=amount,
            contract_size=cash_size, exchange_order_id=exchange_order_id)
        if resolved is None:
            return None
        cost, evidence = resolved
        resolution.update(source='private_position_payments', position_cash_evidence=evidence)
        return cost
    if has_pending_funding_scope_conflict(row):
        return None
    full_notional = notional * original_amount / amount
    if not math.isfinite(full_notional) or full_notional <= 0:
        return None
    if (row.get("entry_funding_window_unverified") is True
            or row.get("accounting_pending_funding_unverified") is True):
        funding = fetch_realized_funding(
            ex, symbol_full, opened, until_time_str=until_time,
            notional_usdt=full_notional,
            _history_evidence=resolution,
            _expected_position_type=row.get("position_type"),
        )
    else:
        funding = fetch_or_estimate_funding(
            ex, symbol_full, opened, full_notional,
            row.get("position_type"),
            fallback_state_value=_finite_float(row.get("funding_paid")) or 0.0,
            until_time_str=until_time,
            _resolution_evidence=resolution,
        )
    funding = _finite_float(funding)
    if funding is None:
        return None
    if resolution.get("source") == "private_account_payments":
        from bot_utils.futures_funding import allocate_private_funding_remaining
        return allocate_private_funding_remaining(funding, row)
    return safe_remaining_funding(
        funding, amount, original_amount,
        partial_sold=bool(row.get("partial_sold")),
        booked_on_partials=_finite_float(row.get("funding_booked_on_partials")) or 0.0,
        booked_on_partials_known=row.get("funding_booked_on_partials_known") is True,
    )


def _repair_sim_cross_pending_costs(
    *,
    bot_name: str,
    sim_only: bool,
    notional: float,
    total_fees: float,
    funding_for_close: float,
) -> tuple[float, float]:
    """Repair only pending CROSS-SIM costs that the DB must reject.

    Legacy low-price paper positions could persist coin-scaled costs in an
    otherwise complete close marker.  The direct-close retry path must retain
    exact valid markers, but a value outside the database's notional sanity
    envelope can never be booked and is deterministically reconstructable for
    SIM.  LIVE markers never enter this repair path.
    """
    if str(bot_name).upper() != "CROSS" or not sim_only or notional <= 0:
        return total_fees, funding_for_close

    max_total_fee = max(0.25, notional * 0.02)
    if total_fees < 0 or total_fees > max_total_fee:
        total_fees = notional * 0.00055 * 2.0

    max_funding = max(0.25, notional * 0.20)
    if abs(funding_for_close) > max_funding:
        funding_for_close = 0.0

    return total_fees, funding_for_close


def _filled_base_amount(order, wrapper_sold, requested_amount: float) -> float:
    requested = _positive_finite(requested_amount) or 0.0
    if isinstance(order, dict):
        filled = _positive_finite(order.get("filled")) or 0.0
        if filled > 0:
            return min(requested, filled)
    sold = _positive_finite(wrapper_sold) or 0.0
    if sold > 0:
        return min(requested, sold)
    return 0.0


def _normalized_spot_pending_trade(
    item: dict, *, sim_only: bool
) -> dict | None:
    row = dict(item)
    buy_price = _positive_finite(row.get("buy_price"))
    sell_price = _positive_finite(row.get("sell_price"))
    profit_pct = _finite_float(row.get("profit_pct"))
    profit_usdt = _finite_float(row.get("profit_usdt"))
    invested_usdt = _positive_finite(row.get("invested_usdt"))
    fees_usdt = (_non_negative_finite if sim_only else _finite_float)(
        row.get("fees_usdt", 0.0)
    )
    if (
        buy_price is None
        or sell_price is None
        or profit_pct is None
        or profit_usdt is None
        or invested_usdt is None
        or fees_usdt is None
    ):
        return None
    row.update({
        "buy_price": buy_price,
        "sell_price": sell_price,
        "profit_pct": profit_pct,
        "profit_usdt": profit_usdt,
        "invested_usdt": invested_usdt,
        "fees_usdt": fees_usdt,
    })
    return row


def _normalized_futures_pending_trade(
    item: dict, *, sim_only: bool
) -> dict | None:
    row = dict(item)
    buy_price = _positive_finite(row.get("buy_price"))
    sell_price = _positive_finite(row.get("sell_price"))
    profit_pct = _finite_float(row.get("profit_pct"))
    profit_usdt = _finite_float(row.get("profit_usdt"))
    invested_usdt = _positive_finite(row.get("invested_usdt"))
    leverage = _positive_finite(row.get("leverage", 1.0))
    liquidation_price = _non_negative_finite(row.get("liquidation_price", 0.0))
    funding_paid = _finite_float(row.get("funding_paid", 0.0))
    fees_usdt = (_non_negative_finite if sim_only else _finite_float)(
        row.get("fees_usdt", 0.0)
    )
    if (
        buy_price is None
        or sell_price is None
        or profit_pct is None
        or profit_usdt is None
        or invested_usdt is None
        or leverage is None
        or liquidation_price is None
        or funding_paid is None
        or fees_usdt is None
    ):
        return None
    for optional_key in ("mfe_pct", "mae_pct", "giveback_pct"):
        if row.get(optional_key) is not None:
            optional_value = _finite_float(row.get(optional_key))
            if optional_value is None:
                return None
            row[optional_key] = optional_value
    row.update({
        "buy_price": buy_price,
        "sell_price": sell_price,
        "profit_pct": profit_pct,
        "profit_usdt": profit_usdt,
        "invested_usdt": invested_usdt,
        "leverage": leverage,
        "liquidation_price": liquidation_price,
        "funding_paid": funding_paid,
        "fees_usdt": fees_usdt,
    })
    return row


def _validated_launcher_pending_partial(
    item, *, parent: dict, symbol: str, bot_name: str,
    sim_only: bool, is_futures: bool,
) -> dict | None:
    """Bind a pending DB retry to this position and its entry generation."""
    if not isinstance(item, dict):
        return None
    candidate = dict(item)
    candidate.setdefault("is_futures", is_futures)
    try:
        candidate = validated_pending_partial_accounting_item(
            candidate,
            symbol=symbol,
            bot_name=bot_name,
            mode_is_sim=sim_only,
            is_futures=is_futures,
        )
        parent_entry = _normalized_entry_id_or_none(parent.get("entry_id"))
        item_entry = _normalized_entry_id_or_none(candidate.get("entry_id"))
    except (TypeError, ValueError):
        return None
    if parent_entry != item_entry:
        return None
    buy_time = (
        parent.get("opened_at") or parent.get("buy_time")
        if is_futures else parent.get("buy_time")
    )
    if not _valid_buy_time(buy_time) or candidate.get("buy_time") != buy_time:
        return None
    if is_futures and "position_type" in candidate:
        item_side = candidate.get("position_type")
        if (
            item_side not in ("LONG", "SHORT")
            or item_side != parent.get("position_type")
        ):
            return None
    if is_futures and sim_only and bot_name == "CROSS":
        from trading.cross_sim_funding_schedule import partial_schedule_from_wal

        raw_state = parent.get("_raw_json_state")
        schedule = partial_schedule_from_wal(raw_state if type(raw_state) is dict else parent, candidate)
        if schedule is not None:
            candidate["cross_sim_funding_schedule"] = schedule
    return candidate


def _state_path_for(bot_name: str, simulation: bool | None = None) -> str:
    """Mode-aware state-file path for a bot.

    SIM and LIVE use SEPARATE state files (trades.json vs trades.sim.json) so a
    mode toggle never mixes paper and real positions. The launcher must read the
    SAME file the bot writes, otherwise it would show/close the wrong set (e.g.
    miss a SIM bot's positions entirely).
    """
    base = f"{BOT_META[bot_name]['log_dir']}/trades.json"
    try:
        from bot_utils.sim_flag import read_simulation_flag, sim_state_path
        if simulation is None:
            simulation = read_simulation_flag(bot_name)
        if not isinstance(simulation, bool):
            raise ValueError("simulation mode must be boolean")
        return sim_state_path(base, simulation)
    except Exception as e:
        raise RuntimeError(
            f"{bot_name}: cannot resolve SIM/LIVE state path safely: {e}"
        ) from e


def _state_path_for_mode(bot_name: str, simulation: bool) -> str:
    try:
        return _state_path_for(bot_name, simulation)
    except TypeError:
        return _state_path_for(bot_name)


def _get_futures_state_for_mode(get_futures_state_fn, bot_name: str,
                                simulation: bool) -> list:
    # The runtime and release are manifest-bound and always ship the scoped DB
    # API together.  Retrying without ``mode_is_sim`` on an internal TypeError
    # can turn a failed SIM read into a LIVE read inside the direct-close path.
    return get_futures_state_fn(bot_name, mode_is_sim=simulation)


def _read_close_json_positions(path: str) -> dict:
    try:
        rows = _read_positions_json(path)
    except FileNotFoundError:
        return {}
    if rows is None:
        return {}
    if not isinstance(rows, dict) or _invalid_json_position_rows(rows):
        raise ValueError("invalid JSON position inventory")
    return rows


def _validate_futures_inventory_rows(futures_rows: list) -> None:
    if not isinstance(futures_rows, list) or any(
        not isinstance(row, dict) or not isinstance(row.get("symbol"), str)
        or not row["symbol"].strip() for row in futures_rows
    ):
        raise ValueError("invalid futures position inventory")


def _close_inventory(json_rows: dict, futures_rows: list) -> frozenset[tuple[str, tuple]]:
    from core.database import _base_symbol
    from bot_utils.shutdown_control import close_position_generation_key

    _validate_futures_inventory_rows(futures_rows)
    inventory = set()
    json_by_base = {_base_symbol(symbol): row for symbol, row in json_rows.items()}
    rows = list(json_rows.items())
    for row in futures_rows:
        local = json_by_base.get(_base_symbol(row["symbol"]))
        if local and not _futures_dashboard_matches_json_generation(row, local):
            continue
        basis = dict(row, buy_time=row.get("opened_at"), buy_price=row.get("entry_price"))
        if close_position_generation_key(basis) is None and row.get("entry_id") is None:
            if (local is not None and local.get("buy_time") == basis["buy_time"]
                    and local.get("buy_price", local.get("buy")) == basis["buy_price"]
                    and local.get("position_type") == basis.get("position_type")):
                basis = local
        rows.append((row["symbol"], basis))
    for symbol, row in rows:
        base = _base_symbol(symbol)
        generation = close_position_generation_key(row)
        if not base or generation is None:
            raise ValueError("position inventory lacks a verified generation")
        inventory.add((base, generation))
    return frozenset(inventory)


def _unrepresented_cross_live_claims(json_rows: dict, futures_rows: list, *,
                                     claims=None) -> dict[str, dict]:
    """Find active CROSS claims with no matching operational close source."""
    from bot_utils.shutdown_control import close_position_generation_key
    from core.database import _base_symbol, _strict_claim_extra_object, get_open_positions_db

    if claims is None:
        claims = get_open_positions_db("CROSS")
    if not claims:
        return {}
    unresolved = {}
    for claim in claims:
        base = _base_symbol(claim["symbol"])
        if not base:
            raise ValueError("CROSS claim lacks a symbol")
        extra = _strict_claim_extra_object(claim.get("extra_json"))
        identity = dict(claim, entry_id=extra.get("entry_id"),
                        original_amount=extra.get("original_amount")) if extra is not None else None
        generation = close_position_generation_key(identity) if identity is not None else None
        try:
            inventory = _close_inventory(
                {symbol: row for symbol, row in json_rows.items() if _base_symbol(symbol) == base},
                [row for row in futures_rows if _base_symbol(row["symbol"]) == base],
            )
        except ValueError:
            # A malformed opening only prevents matching its own claim.
            inventory = frozenset()
        if (base, generation) not in inventory:
            unresolved[base] = {
                "symbol": base, "bot_name": "CROSS", "position_type": claim.get("position_type"),
                "opened_at": claim.get("buy_time"), "claim_without_close_source": True,
            }
    return unresolved


def _same_close_opening(current: dict, expected: dict) -> bool:
    from bot_utils.shutdown_control import close_position_generation_key

    expected_generation = close_position_generation_key(expected)
    return current == expected or (
        current.get("buy_time") == expected.get("buy_time")
        and expected_generation is not None
        and close_position_generation_key(current) == expected_generation
    )


def read_close_position_inventory(
    bot_name: str, mode_is_sim: bool, *, is_futures: bool,
) -> frozenset[tuple[str, tuple]]:
    """Read the scoped inventory using the same sources as the fallback."""
    path = _state_path_for_mode(bot_name, mode_is_sim)
    json_rows = _read_close_json_positions(path)
    futures_rows = []
    if is_futures:
        from core.database import get_futures_state
        futures_rows = _get_futures_state_for_mode(get_futures_state, bot_name, mode_is_sim)
        if bot_name == "CROSS" and mode_is_sim is False and _unrepresented_cross_live_claims(
            json_rows, futures_rows,
        ):
            raise ValueError("CROSS claim lacks a matching close source")
    return _close_inventory(json_rows, futures_rows)


def _state_paths_for_all_modes(bot_name: str) -> list[tuple[str, str]]:
    base = os.path.join(PROJECT_ROOT, BOT_META[bot_name]["log_dir"], "trades.json")
    try:
        from bot_utils.sim_flag import sim_state_path
        return [("LIVE", sim_state_path(base, False)),
                ("SIM", sim_state_path(base, True))]
    except Exception:
        root, ext = os.path.splitext(base)
        return [("LIVE", base), ("SIM", f"{root}.sim{ext}")]


def _json_state_has_open_position(path: str) -> bool:
    if not os.path.exists(path):
        return False
    try:
        data = _read_positions_json(path)
    except Exception:
        return True
    if data is None:
        return False
    if not isinstance(data, dict):
        return True
    for row in data.values():
        if not isinstance(row, dict):
            return True
        if str(row.get("state", "OPEN")).strip().upper() in {
            "CLOSED",
            "FLAT",
        }:
            continue
        # Fail closed: a non-terminal state row is an open artifact even if
        # its amount is missing, zero, negative or malformed.
        return True
    return False


def mode_switch_blockers(bot_name: str) -> list[str]:
    """Open artifacts that make SIM/LIVE switching unsafe while stopped."""
    blockers: list[str] = []
    for mode, path in _state_paths_for_all_modes(bot_name):
        if _json_state_has_open_position(path):
            blockers.append(f"{mode} state file")

    try:
        from core.database import get_connection
        conn = get_connection()
        if bot_name == "CROSS":
            from trading.cross_rebalance_evidence import cross_epoch_local_blockers
            # CROSS-only namespaces, including recovery artifacts in either mode.
            blockers.extend(reason for reason in cross_epoch_local_blockers(conn, simulation=True)
                            if reason in {"entry_recovery", "reservations", "cross_operation"})
        rows = conn.execute(
            """SELECT COUNT(*) AS n FROM bot_open_positions
               WHERE bot_name=?
                 AND UPPER(TRIM(COALESCE(state, '')))
                     NOT IN ('CLOSED', 'FLAT')""",
            (bot_name,),
        ).fetchone()
        if rows and int(rows["n"] if hasattr(rows, "keys") else rows[0]) > 0:
            blockers.append("claim registry")
        sim_bot = f"{bot_name} (SIM)"
        for label, db_bot in (("LIVE", bot_name), ("SIM", sim_bot)):
            rows = conn.execute(
                "SELECT COUNT(*) AS n FROM futures_state WHERE bot_name=?",
                (db_bot,),
            ).fetchone()
            if rows and int(rows["n"] if hasattr(rows, "keys") else rows[0]) > 0:
                blockers.append(f"{label} futures_state")
    except SQLiteMigrationRequired:
        blockers.append("SQLite storage migration required")
    except Exception:
        blockers.append("state DB unavailable")
    return sorted(set(blockers))


#  Spot  read open positions 

def get_open_spot_positions(bot_name: str,
                            mode_is_sim: bool | None = None,
                            strict: bool = False) -> list:
    """Read open spot positions from ``{log_dir}/trades.json``.

    Returns a list of dicts with ``symbol``, ``buy_price``,
    ``current_price`` (best-effort), ``amount``, ``invested_usdt``,
    ``buy_time``.

    ``trades.json`` may contain TWO different schemas; we accept both and
    prefer the newer when both are present:

    1. Legacy bot schema: ``buy``, ``highest``, ``buy_time``
    2. StateManager (``Position.to_dict``): ``buy_price``,
       ``highest_price``, ``buy_time``, plus extras like ``position_type``,
       ``state``, ``leverage``, 
    """
    try:
        effective_sim = mode_is_sim
        if effective_sim is None:
            try:
                from bot_utils.sim_flag import read_simulation_flag
                effective_sim = bool(read_simulation_flag(bot_name))
            except Exception:
                effective_sim = True
        path = _state_path_for(bot_name, effective_sim)
        if not os.path.exists(path):
            return []
        loaded_state = _read_positions_json(path)
        if loaded_state is None:
            data = {}
        elif isinstance(loaded_state, dict):
            data = loaded_state
        else:
            detail = f"Spot state read failed: expected object in {path}"
            if strict:
                raise RuntimeError(detail)
            return [_invalid_spot_position_row(
                "STATE", {}, detail, bool(effective_sim))]
    except _PositionJsonConstantError as e:
        detail = f"invalid open spot state: {e}"
        if strict:
            raise RuntimeError(detail) from e
        return [_invalid_spot_position_row(
            "STATE", {}, detail, bool(effective_sim))]
    except Exception as e:
        if strict:
            raise
        detail = f"Spot state read failed: {e}"
        return [_invalid_spot_position_row(
            "STATE", {}, detail, bool(effective_sim))]

    positions: list = []
    for sym, d in data.items():
        if not isinstance(d, dict):
            detail = (
                f"invalid open spot state for {sym}: "
                f"expected object, got {type(d).__name__}"
            )
            if strict:
                raise RuntimeError(detail)
            positions.append(_invalid_spot_position_row(
                sym, {}, detail, bool(effective_sim)))
            continue
        # Skip entries explicitly marked terminal (StateManager schema)
        # so we don't show partial-TP residue or stale closed positions.
        if (str(d.get("state", "OPEN")).strip().upper() in {
            "CLOSED",
            "FLAT",
        } and not any(key in d and d[key] is not False for key in (
                "entry_price_unverified", "verified_flat_pending_accounting"))):
            continue
        # Prefer the new key, fall back to the old. Entries may have only
        # one or the other depending on which writer ran last.
        buy_raw = _state_value_prefer_key(d, "buy_price", "buy")
        buy_price = _positive_finite(buy_raw)
        amount = _positive_finite(d.get("amount"))
        invested = _positive_finite(d.get("invested_usdt"))
        if buy_price is None or amount is None or invested is None:
            detail = (
                f"invalid open spot state for {sym}: "
                f"buy={buy_raw!r}, "
                f"amount={d.get('amount')!r}, "
                f"invested={d.get('invested_usdt')!r}"
            )
            if strict:
                raise RuntimeError(detail)
            positions.append(_invalid_spot_position_row(
                sym, d, detail, bool(effective_sim)))
            continue
        # The high-water mark belongs to the trailing stop. Only a monitor
        # quote or a successful ticker refresh supplies the current value.
        current_price = _positive_finite(d.get("last_price"))
        unreal_pnl = unreal_pct = None
        if current_price is not None:
            unreal_pnl = amount * (current_price - buy_price)
            unreal_pct = (current_price - buy_price) / buy_price * 100.0
        unverified = ("entry_price_unverified" in d and
                      d["entry_price_unverified"] is not False)
        accounting_pending = ("verified_flat_pending_accounting" in d and
                              d["verified_flat_pending_accounting"] is not False)
        basis_unknown = unverified or accounting_pending
        positions.append({
            "symbol":         sym,
            "mode":           "SIM" if bool(effective_sim) else "LIVE",
            "buy_price":      buy_price,
            "current_price":  current_price,
            "amount":         amount,
            "invested_usdt":  invested,
            "buy_time":       d.get("buy_time") or d.get("opened_at"),
            "unrealized_pnl": None if basis_unknown else unreal_pnl,
            "unrealized_pct": None if basis_unknown else unreal_pct,
            "entry_price_unverified": unverified,
            "verified_flat_pending_accounting": accounting_pending,
            **({"invalid_state": True,
                "state_error": ("verified flat; accounting pending" if accounting_pending
                                else "entry execution basis is unverified")}
               if basis_unknown else {}),
        })
    return positions


def refresh_spot_positions_with_live_prices(positions: list) -> list:
    """Refresh spot positions' PnL from live ticker data.

    Recomputes from raw fields. If the exchange is unreachable, recomputes
    from the last stored price instead of silently returning stale or zero
    values.
    """
    if not positions:
        return positions

    ex = None
    try:
        from config.exchange_config import get_spot_exchange_connection  # type: ignore
        ex = get_spot_exchange_connection()
    except Exception as e:
        import logging
        logging.warning(
            "[StopDialog Spot] live-price refresh skipped "
            "(exchange unreachable: %s); PnL recomputed from last stored price.",
            type(e).__name__,
        )

    try:
        return _refresh_spot_positions_with_exchange(positions, ex)
    finally:
        _close_exchange_quietly(ex)


def _refresh_spot_positions_with_exchange(positions: list, ex) -> list:
    refreshed: list = []
    for p in positions:
        p2 = dict(p)
        p2.update(price_source="stored", price_stale=True, price_refreshed_at=None)
        try:
            sym       = p.get("symbol", "")
            buy_price = _positive_finite(p.get("buy_price"))
            margin = _positive_finite(p.get("invested_usdt"))
            amount = _positive_finite(p.get("amount"))
            stored_curr = _positive_finite(p.get("current_price"))

            # Prefer live, fall back to stored
            curr = stored_curr
            if ex is not None and sym:
                try:
                    ticker_reservation = try_consume_api_call(
                        "launcher_spot_position_refresh_ticker",
                        critical=False,
                        return_reservation=True,
                    )
                    if ticker_reservation:
                        try:
                            symbol = f"{sym}/USDT"
                            t = ex.fetch_ticker(symbol)
                            if not explicit_trade_symbol_matches(t, symbol):
                                raise ValueError(
                                    "launcher spot ticker returned a symbol "
                                    "mismatch"
                                )
                            if _ticker_last_close_price(t) is None:
                                raise ValueError(
                                    "launcher spot ticker returned no positive price"
                                )
                        except Exception:
                            if isinstance(
                                ticker_reservation,
                                ApiCallReservation,
                            ):
                                record_api_error(
                                    "launcher_spot_position_refresh_ticker",
                                    ticker_reservation,
                                )
                            raise
                        live = _ticker_last_close_price(t)
                        if live is not None:
                            curr = live
                            p2.update(price_source="live", price_stale=False,
                                      price_refreshed_at=datetime.now(timezone.utc).isoformat())
                except Exception as e:
                    import logging
                    logging.debug(
                        "[StopDialog Spot] %s: ticker failed (%s); using stored price.",
                        sym, type(e).__name__,
                    )

            invalid_fields = []
            if buy_price is None:
                invalid_fields.append("buy_price")
            if curr is None:
                invalid_fields.append("current_price")
            if margin is None:
                invalid_fields.append("invested_usdt")
            if amount is None:
                invalid_fields.append("amount")

            p2["buy_price"] = buy_price if buy_price is not None else 0.0
            p2["current_price"] = curr if curr is not None else 0.0
            p2["invested_usdt"] = margin if margin is not None else 0.0
            p2["amount"] = amount if amount is not None else 0.0
            if invalid_fields:
                p2["invalid_state"] = True
                p2["state_error"] = (
                    "invalid spot refresh numeric: "
                    + ", ".join(invalid_fields)
                )

            basis_unknown = any(key in p and p[key] is not False for key in (
                "entry_price_unverified", "verified_flat_pending_accounting"))
            if basis_unknown or invalid_fields or p.get("invalid_state"):
                p2["unrealized_pnl"] = None
                p2["unrealized_pct"] = None
                p2["invalid_state"] = True
                if basis_unknown:
                    p2["state_error"] = "entry basis or flat accounting is unverified"
            else:
                profit_pct  = (curr - buy_price) / buy_price * 100.0
                profit_usdt = round(amount * (curr - buy_price), 4)
                p2["unrealized_pct"] = profit_pct
                p2["unrealized_pnl"] = profit_usdt
        except Exception as e:
            import logging
            logging.warning(
                "[StopDialog Spot] row recompute failed for %s: %s: %s",
                p.get("symbol", "?"), type(e).__name__, e,
            )

        refreshed.append(p2)
    return refreshed


#  Futures  read open positions 

def get_open_futures_positions(bot_name: str = None,
                               mode_is_sim: bool | None = None,
                               strict: bool = False) -> list:
    """Read open futures positions from the ``futures_state`` table.

    Pass ``bot_name`` to scope to ONE bot  FUTURES and CROSS share this
    table, so an unscoped read mixes both bots' positions in the stop dialog.
    """
    try:
        from core.database import get_futures_state  # type: ignore
        rows = get_futures_state(bot_name, mode_is_sim=mode_is_sim)
        if type(mode_is_sim) is not bool:
            return rows
        _validate_futures_inventory_rows(rows)
        from core.database import _base_symbol
        json_rows = _read_close_json_positions(_state_path_for_mode(bot_name, mode_is_sim))
        unresolved = {}
        if bot_name == "CROSS" and not mode_is_sim:
            unresolved = _unrepresented_cross_live_claims(json_rows, rows)
            local_by_symbol = {_base_symbol(symbol): row for symbol, row in json_rows.items()}
            rows = [
                _cross_live_position_view(row, local_by_symbol.get(_base_symbol(row["symbol"])))
                for row in rows
                if _base_symbol(row["symbol"]) not in local_by_symbol
                or _futures_dashboard_matches_json_generation(
                    row, local_by_symbol[_base_symbol(row["symbol"])],
                )
            ]
        present = {_base_symbol(row["symbol"]) for row in rows}
        missing = [
            dict(row, symbol=symbol, opened_at=row.get("buy_time"),
                 entry_price=row.get("buy_price", row.get("buy")),
                 current_price=row.get("last_price"), margin_usdt=row.get("invested_usdt"))
            for symbol, row in json_rows.items() if _base_symbol(symbol) not in present
        ]
        if bot_name == "CROSS" and not mode_is_sim:
            missing = [_cross_live_position_view(row, row) for row in missing]
        return [
            row for row in rows + missing if _base_symbol(row["symbol"]) not in unresolved
        ] + [_cross_live_position_view(row, None) for row in unresolved.values()]
    except Exception as e:
        # silent_log = rate-limited stderr
        try:
            from bot_utils.silent_log import silent_log
            silent_log("Launcher get_futures_state", e)
        except Exception:
            import sys as _sys
            _sys.stderr.write(f"[Launcher] Couldn't load futures state: {e}\n")
        if strict:
            raise
        return []


def _cross_live_position_view(mirror: dict, local: dict | None) -> dict:
    from bot_utils.close_fragments import cross_remaining_exposure_fraction

    opening = (local.get("buy_time") or local.get("opened_at")) if local is not None else None
    remaining = (
        cross_remaining_exposure_fraction(local)
        if local is not None and _valid_buy_time(opening) and mirror.get("opened_at") == opening
        and local.get("entry_id") is not None
        and _futures_dashboard_matches_json_generation(mirror, local)
        else None
    )
    if remaining is not None:
        basis = _positive_finite(local.get("invested_usdt"))
        shown = _positive_finite(mirror.get("margin_usdt"))
        if basis is None or shown is None or not math.isclose(shown, basis * remaining, rel_tol=1e-9):
            remaining = None
    if remaining is None:
        return dict(mirror, remaining_exposure_unknown=True, invalid_state=True,
                    state_error="CROSS remaining exposure unconfirmed",
                    margin_usdt=None, position_size_usdt=None, unrealized_pnl=None, unrealized_pct=None)
    return mirror


def refresh_positions_with_live_prices(positions: list) -> list:
    """Recompute ``unrealized_pnl`` + ``unrealized_pct`` from raw fields
    (``entry_price``, ``current_price``, ``margin_usdt``, ``leverage``).

    Use a fresh quote from the configured exchange when available. A valid
    stored price is the fallback, and rows with unverified inputs stay unknown.

    For valid inputs, the reported PnL is margin × leverage × price move.
      * ``pnl_usdt``       = ``margin * leverage * price_move_fraction``
      * ``unrealized_pct`` = ``pnl_usdt / margin * 100``   (margin-leveraged %)
    """
    if not positions:
        return positions
    if all(row.get("remaining_exposure_unknown") is True for row in positions):
        return _refresh_futures_positions_with_exchange(positions, None)

    # Try once to grab a futures exchange handle so we can refresh prices.
    # If this fails (e.g. user in a blocked region), we still recompute
    # PnL from the DB-stored ``current_price``.
    ex = None
    try:
        from config.exchange_config import get_futures_exchange_connection  # type: ignore
        ex = get_futures_exchange_connection()
    except Exception as e:
        import logging
        logging.warning(
            "[StopDialog] live-price refresh skipped "
            "(exchange unreachable: %s); PnL is recomputed from last DB snapshot.",
            type(e).__name__,
        )

    try:
        return _refresh_futures_positions_with_exchange(positions, ex)
    finally:
        _close_exchange_quietly(ex)


def _refresh_futures_positions_with_exchange(positions: list, ex) -> list:
    refreshed: list = []
    for p in positions:
        p2 = dict(p)
        p2.update(price_source="stored", price_stale=True, price_refreshed_at=None)
        if p.get("remaining_exposure_unknown") is True:
            refreshed.append(p2)
            continue
        try:
            p2.pop("invalid_state", None)
            p2.pop("state_error", None)
            sym = p.get("symbol") or ""
            raw_pos_type = p.get("position_type")
            pos_type = _normalized_futures_position_side(raw_pos_type)
            entry = _positive_finite(p.get("entry_price"))
            margin = _positive_finite(p.get("margin_usdt"))
            lev = _positive_finite(p.get("leverage"))
            db_curr = _positive_finite(p.get("current_price"))

            invalid_fields = []
            if pos_type is None:
                invalid_fields.append("position_type")
            if entry is None:
                invalid_fields.append("entry_price")
            if margin is None:
                invalid_fields.append("margin_usdt")
            if lev is None:
                invalid_fields.append("leverage")

            # Try to refresh current price live; fall back to DB value.
            curr = db_curr
            if not invalid_fields and ex is not None and sym:
                try:
                    ticker_reservation = try_consume_api_call(
                        "launcher_futures_position_refresh_ticker",
                        critical=False,
                        return_reservation=True,
                    )
                    if ticker_reservation:
                        try:
                            symbol = f"{sym}/USDT:USDT"
                            t = ex.fetch_ticker(symbol)
                            if not explicit_trade_symbol_matches(t, symbol):
                                raise ValueError(
                                    "launcher futures ticker returned a symbol "
                                    "mismatch"
                                )
                            if _ticker_last_close_price(t) is None:
                                raise ValueError(
                                    "launcher futures ticker returned no positive price"
                                )
                        except Exception:
                            if isinstance(
                                ticker_reservation,
                                ApiCallReservation,
                            ):
                                record_api_error(
                                    "launcher_futures_position_refresh_ticker",
                                    ticker_reservation,
                                )
                            raise
                        live = _ticker_last_close_price(t)
                        if live is not None:
                            curr = live
                            p2.update(price_source="live", price_stale=False,
                                      price_refreshed_at=datetime.now(timezone.utc).isoformat())
                except Exception as e:
                    import logging
                    logging.debug(
                        "[StopDialog] %s: live ticker fetch failed (%s: %s); using DB price.",
                        sym, type(e).__name__, e,
                    )

            if curr is None:
                invalid_fields.append("current_price")

            p2["entry_price"] = entry if entry is not None else 0.0
            p2["current_price"] = curr if curr is not None else 0.0
            p2["margin_usdt"] = margin if margin is not None else 0.0
            p2["leverage"] = lev if lev is not None else 0.0

            # Recompute PnL from whatever price we ended up with.
            if not invalid_fields:
                if pos_type == "LONG":
                    price_move_pct = (curr - entry) / entry * 100.0
                else:
                    price_move_pct = (entry - curr) / entry * 100.0
                notional = margin * max(lev, 1.0)
                pnl_usdt = round(notional * (price_move_pct / 100.0), 4)
                pnl_pct_margin = (pnl_usdt / margin) * 100.0
                p2["current_price"]  = curr
                p2["unrealized_pnl"] = pnl_usdt
                p2["unrealized_pct"] = pnl_pct_margin
            else:
                p2["invalid_state"] = True
                p2["state_error"] = (
                    "invalid futures refresh fields: "
                    + ", ".join(invalid_fields)
                )
                import logging
                logging.warning(
                    "[StopDialog] %s: cannot recompute PnL; invalid fields: %s. "
                    "Keeping stored PnL values.",
                    sym,
                    ", ".join(invalid_fields),
                )
        except Exception as e:
            import logging
            logging.warning(
                "[StopDialog] row recompute failed for %s: %s: %s",
                p.get("symbol", "?"), type(e).__name__, e,
            )

        refreshed.append(p2)
    return refreshed


#  Futures  direct close (fallback when bot isn't running) 

def direct_close_remaining_futures(
    log,
    sim_only: bool,
    reason: str = "Manual Stop",
    bot_name: str = "FUTURES",
    *,
    authorized_inventory: frozenset[tuple[str, tuple]] | None = None,
) -> dict:
    """Keep standalone bot startup excluded through direct-close cleanup."""
    owned_exchanges: list = []
    with ExitStack() as stack:
        try:
            from bots._bootstrap import bot_instance_guard

            stack.enter_context(bot_instance_guard(bot_name))
        except (ImportError, RuntimeError, SystemExit, ValueError):
            log("error", f"{bot_name} direct close aborted because the bot instance lock is unavailable")
            return {"closed": 0, "failed": ["instance_lock"], "total_pnl": 0.0}
        try:
            return _direct_close_remaining_futures(
                log,
                sim_only,
                reason=reason,
                bot_name=bot_name,
                authorized_inventory=authorized_inventory,
                _owned_exchanges=owned_exchanges,
            )
        finally:
            for exchange in owned_exchanges:
                _close_exchange_quietly(exchange)


def _direct_close_remaining_futures(
    log,
    sim_only: bool,
    reason: str = "Manual Stop",
    bot_name: str = "FUTURES",
    *,
    _owned_exchanges: list,
    authorized_inventory: frozenset[tuple[str, tuple]] | None = None,
) -> dict:
    """Close anything still in ``futures_state`` / ``trades.json`` directly.

    SCOPED to ``bot_name`` (default FUTURES). futures_state is shared with the
    CROSS bot, so without scoping this closed CROSS's (SIM!) positions and
    mis-attributed them to FUTURES in the trades table.

    Behaviour is **identical** for SIM and LIVE:

    * Live current price via ``ccxt.fetch_ticker`` per position
    * PnL computed as ``margin  leverage  price_move%``
    * ``save_trade_db``  row shows up in "Realized Profit"
    * LIVE-only: ``reduceOnly`` market order on the exchange
    * State cleanup (``futures_state`` table + ``trades.json``)

    ``log(severity, msg)`` is called for each step; pass in a function
    that marshals onto the Tk main thread.
    """
    try:
        from core.database import (get_connection, get_futures_state,  # type: ignore
                                   remove_futures_state, save_trade_db,
                                   remove_open_position)
    except Exception as e:
        log("error", f"DB-Import fehlgeschlagen: {e}")
        return {"closed": 0, "failed": ["db_import"], "total_pnl": 0.0}
    from trading.position_cash_runtime import is_mexc_whole_position_cash

    # Per-bot margin mode (CROSS=cross, FUTURES=isolated). CROSS reduce-only
    # closes are rejected by MEXC if sent with the wrong margin mode.
    try:
        from bot_utils.config import read_bot_section
        _mm = read_bot_section(bot_name).get("MARGIN_MODE")
        margin_mode = str(_mm) if _mm else ("cross" if bot_name == "CROSS"
                                            else "isolated")
    except Exception:
        margin_mode = "cross" if bot_name == "CROSS" else "isolated"

    try:
        state_bot_name = f"{bot_name} (SIM)" if sim_only else bot_name
        positions = _get_futures_state_for_mode(
            get_futures_state, bot_name, sim_only)
    except Exception as e:
        log("error", f"futures_state nicht lesbar: {e}")
        return {"closed": 0, "failed": ["futures_state"], "total_pnl": 0.0}

    try:
        trades_file = _state_path_for_mode(bot_name, sim_only)
    except Exception as e:
        log("error", str(e))
        return {"closed": 0, "failed": ["state_path"], "total_pnl": 0.0}
    try:
        json_trades = _read_close_json_positions(trades_file)
    except Exception as e:
        log("error", f"Futures JSON state read failed: {e}")
        return {"closed": 0, "failed": ["state_file"], "total_pnl": 0.0}

    try:
        _validate_futures_inventory_rows(positions)
        if authorized_inventory is not None and not _close_inventory(json_trades, positions) <= authorized_inventory:
            log("error", "Futures inventory changed after close confirmation")
            return {"closed": 0, "failed": ["position_inventory"], "total_pnl": 0.0}
    except ValueError as e:
        log("error", f"Futures inventory read failed: {e}")
        return {"closed": 0, "failed": ["futures_state"], "total_pnl": 0.0}

    unresolved = {}
    cross_live = bot_name == "CROSS" and sim_only is False
    cross_sim = bot_name == "CROSS" and sim_only is True
    if cross_live:
        from core.database import _base_symbol, get_open_positions_db
        try:
            unresolved = _unrepresented_cross_live_claims(json_trades, positions)
        except Exception:
            log("error", "CROSS claim inventory read failed")
            return {"closed": 0, "failed": ["claim_registry"], "total_pnl": 0.0}
        if unresolved:
            log("error", "CROSS claims lack matching close sources: " + ", ".join(sorted(unresolved)))
            if authorized_inventory is not None:
                return {"closed": 0, "failed": sorted(unresolved), "total_pnl": 0.0}
            positions = [row for row in positions if _base_symbol(row["symbol"]) not in unresolved]
            json_trades = {symbol: row for symbol, row in json_trades.items()
                           if _base_symbol(symbol) not in unresolved}

    # Union: ``futures_state`` has CURRENT values (from the monitor
    # thread), JSON has original data (entry_price, amount). Combine both.
    symbols_to_close: dict = {}
    for p in positions:
        sym = p.get("symbol")
        if not sym:
            continue
        jt = json_trades.get(sym) or {}  # fee keys come from JSON, not from futures_state
        if jt and not _futures_dashboard_matches_json_generation(p, jt):
            log(
                "warn",
                f"{sym}: stale futures_state generation ignored; "
                "using authoritative JSON position",
            )
            continue
        jt_amount = _finite_float(jt.get("amount", 0))
        jt_original = _finite_float(jt.get("original_amount", jt.get("amount", 0)))
        symbols_to_close[sym] = {
            "symbol":        sym,
            "position_type": p.get("position_type", "LONG"),
            "entry_price":   _finite_float(p.get("entry_price", 0)),
            "current_price": _finite_float(p.get("current_price", 0)),
            # WICHTIG: the ``futures_state`` column is ``margin_usdt`` (not invested_usdt!)
            "margin_usdt":   _finite_float(p.get("margin_usdt", 0)),
            "leverage":      _finite_float(p.get("leverage", 3)),
            "unrealized_pnl": _finite_float(p.get("unrealized_pnl", 0)),
            "unrealized_pct": _finite_float(p.get("unrealized_pct", 0)),
            "liquidation_price": _finite_float(p.get("liquidation_price", 0)),
            "funding_paid":  _finite_float(p.get("funding_paid", 0.0)),
            "opened_at":     p.get("opened_at"),
            # amount + fee keys come from JSON  futures_state doesn't store them
            "amount":            jt_amount,
            "original_amount":   jt_original,
            "partial_sold":      bool(jt.get("partial_sold")),
            "funding_booked_on_partials": jt.get("funding_booked_on_partials"),
            "funding_booked_on_partials_known": (
                jt.get("funding_booked_on_partials_known") is True
            ),
            "entry_funding_window_unverified": (
                jt.get("entry_funding_window_unverified") is True
            ),
            "initial_entry_fee": jt.get("initial_entry_fee"),
            "fees_paid":         jt.get("fees_paid"),
            "entry_id":          jt.get("entry_id") or p.get("entry_id"),
            "claim_release_pending": bool(jt.get("claim_release_pending")),
            "accounting_already_booked": bool(jt.get("accounting_already_booked")),
            "accounting_pending": bool(jt.get("accounting_pending")),
            "accounting_pending_reason": jt.get("accounting_pending_reason"),
            "accounting_pending_sell_price": jt.get("accounting_pending_sell_price"),
            "accounting_pending_sell_time": jt.get("accounting_pending_sell_time"),
            "accounting_pending_profit_pct": jt.get("accounting_pending_profit_pct"),
            "accounting_pending_profit_usdt": jt.get("accounting_pending_profit_usdt"),
            "accounting_pending_fees_usdt": jt.get("accounting_pending_fees_usdt"),
            "accounting_pending_funding_paid": jt.get("accounting_pending_funding_paid"),
            "accounting_pending_funding_evidence": jt.get("accounting_pending_funding_evidence"),
            "funding_close_time": jt.get("funding_close_time"),
            "funding_partial_close_time": jt.get("funding_partial_close_time"),
            "accounting_pending_funding_unverified": (
                jt.get("accounting_pending_funding_unverified") is True
            ),
            "accounting_pending_exchange_order_id": jt.get("accounting_pending_exchange_order_id"),
            "accounting_pending_mfe_pct": jt.get("accounting_pending_mfe_pct"),
            "accounting_pending_mae_pct": jt.get("accounting_pending_mae_pct"),
            "accounting_pending_giveback_pct": jt.get("accounting_pending_giveback_pct"),
            "accounting_pending_partials": jt.get("accounting_pending_partials"),
            **{key: jt.get(key) for key in (
                "entry_price_unverified", "entry_basis_pending_closes", "entry_basis_remaining_amount",
                "futures_entry_client_order_id", "futures_entry_order_id",
                "futures_entry_observed_amount", "futures_entry_requested_amount", "entry_contract_size",
                "entry_position_identity_v1", "entry_position_submission_v1",
            ) if key in jt},
            "_state_source": "futures_state",
            "_raw_json_state": dict(jt) if jt else None,
        }

    def _project_json_futures_position(sym, j):
        # Accept legacy ("buy") or StateManager ("buy_price"). last_price
        # defaults to 0 when Monitor hasn't ticked yet.
        _buy = _finite_float(_state_value_prefer_key(j, "buy_price", "buy"))
        _last = _finite_float(j.get("last_price") or 0)
        _current = _last if (_last is not None and _last > 0) else _buy
        return {
            "symbol":        sym,
            "position_type": j.get("position_type", "LONG"),
            "entry_price":   _buy,
            "current_price": _current,
            "margin_usdt":   _finite_float(j.get("invested_usdt", 0)),
            "leverage":      _finite_float(j.get("leverage", 3)),
            "unrealized_pnl": 0.0,
            "unrealized_pct": 0.0,
            "liquidation_price": _finite_float(j.get("liquidation_price", 0)),
            "funding_paid":  _finite_float(j.get("funding_paid", 0.0)),
            "opened_at":     j.get("buy_time") or j.get("opened_at"),
            "amount":            _finite_float(j.get("amount", 0)),
            "original_amount":   _finite_float(
                j.get("original_amount", j.get("amount", 0))),
            "partial_sold":      bool(j.get("partial_sold")),
            "funding_booked_on_partials": j.get("funding_booked_on_partials"),
            "funding_booked_on_partials_known": (
                j.get("funding_booked_on_partials_known") is True
            ),
            "entry_funding_window_unverified": (
                j.get("entry_funding_window_unverified") is True
            ),
            "initial_entry_fee": j.get("initial_entry_fee"),
            "fees_paid":         j.get("fees_paid"),
            "entry_id":          j.get("entry_id"),
            "claim_release_pending": bool(j.get("claim_release_pending")),
            "accounting_already_booked": bool(j.get("accounting_already_booked")),
            "accounting_pending": bool(j.get("accounting_pending")),
            "accounting_pending_reason": j.get("accounting_pending_reason"),
            "accounting_pending_sell_price": j.get("accounting_pending_sell_price"),
            "accounting_pending_sell_time": j.get("accounting_pending_sell_time"),
            "accounting_pending_profit_pct": j.get("accounting_pending_profit_pct"),
            "accounting_pending_profit_usdt": j.get("accounting_pending_profit_usdt"),
            "accounting_pending_fees_usdt": j.get("accounting_pending_fees_usdt"),
            "accounting_pending_funding_paid": j.get("accounting_pending_funding_paid"),
            "accounting_pending_funding_evidence": j.get("accounting_pending_funding_evidence"),
            "funding_close_time": j.get("funding_close_time"),
            "funding_partial_close_time": j.get("funding_partial_close_time"),
            "accounting_pending_funding_unverified": (
                j.get("accounting_pending_funding_unverified") is True
            ),
            "accounting_pending_exchange_order_id": j.get("accounting_pending_exchange_order_id"),
            "accounting_pending_mfe_pct": j.get("accounting_pending_mfe_pct"),
            "accounting_pending_mae_pct": j.get("accounting_pending_mae_pct"),
            "accounting_pending_giveback_pct": j.get("accounting_pending_giveback_pct"),
            "accounting_pending_partials": j.get("accounting_pending_partials"),
            **{key: j.get(key) for key in (
                "entry_price_unverified", "entry_basis_pending_closes", "entry_basis_remaining_amount",
                "futures_entry_client_order_id", "futures_entry_order_id",
                "futures_entry_observed_amount", "futures_entry_requested_amount", "entry_contract_size",
                "entry_position_identity_v1", "entry_position_submission_v1",
            ) if key in j},
            "_state_source": "json",
            "_raw_json_state": dict(j),
        }

    for sym, j in json_trades.items():
        if sym not in symbols_to_close:
            symbols_to_close[sym] = _project_json_futures_position(sym, j)

    if not symbols_to_close:
        return {"closed": 0, "failed": sorted(unresolved), "total_pnl": 0.0}
    if bot_name == "FUTREND" and sim_only is False:
        log("error", "FUTREND LIVE close requires the native FUTREND position owner; launcher has kept the position state")
        return {"closed": 0, "failed": list(symbols_to_close), "total_pnl": 0.0}

    try:
        from core.symbol_locks import close_lock as _close_lock
        if not callable(_close_lock):
            raise TypeError("position lock is not callable")
    except Exception as e:
        log("error", f"Close lock unavailable: {e}")
        return {"closed": 0, "failed": [*sorted(unresolved), "close_lock"], "total_pnl": 0.0}

    def dashboard_matches_approved_opening(symbol, position):
        observed = _get_futures_state_for_mode(get_futures_state, bot_name, sim_only)
        _validate_futures_inventory_rows(observed)
        matching = [row for row in observed if row["symbol"] == symbol]
        expected = _close_inventory({}, [position])
        return (len(matching) == 1 and expected <= authorized_inventory
                and _close_inventory({}, matching) == expected)

    def _connect_close_exchange():
        try:
            from config.exchange_config import get_futures_exchange_connection  # type: ignore

            exchange = get_futures_exchange_connection()
            _owned_exchanges.append(exchange)
            return exchange
        except Exception as e:
            log("warn", f"Exchange nicht erreichbar  nutze gespeicherte Werte: {e}")
            return None

    needs_sim_exchange = sim_only is True and any(
        position.get("accounting_pending") is not True for position in symbols_to_close.values()
    )
    ex = None if sim_only is True else _connect_close_exchange()

    closed = 0
    total_pnl = 0.0
    failed_syms: list = sorted(unresolved)  # track close failures so we don't wipe their state
    skip_state_cleanup: set[str] = set()
    failed_position_updates: dict = {}

    # MEXC rate-limit guard: with multiple positions to close, sending the
    # market orders in tight sequence (<1s apart) triggers code 510
    # "Requests are too frequent"  leaving the later positions OPEN on the
    # exchange. We import time here only when actually needed.
    import time as _close_time
    _last_close_at = 0.0
    _MIN_CLOSE_SPACING_SEC = 0.6   # >500ms between MEXC orders is safe

    def _json_state_from_futures_row(row: dict) -> dict:
        entry = float(row.get("entry_price") or 0.0)
        current = float(row.get("current_price") or entry or 0.0)
        margin = float(row.get("margin_usdt") or 0.0)
        amount = float(row.get("amount") or 0.0)
        out = {
            "buy": entry,
            "buy_price": entry,
            "last_price": current,
            "highest": current,
            "amount": amount,
            "original_amount": float(row.get("original_amount") or amount or 0.0),
            "invested_usdt": margin,
            "position_type": row.get("position_type", "LONG"),
            "leverage": float(row.get("leverage") or 1.0),
            "liquidation_price": float(row.get("liquidation_price") or 0.0),
            "funding_paid": float(row.get("funding_paid") or 0.0),
            "buy_time": row.get("opened_at") or _utc_now_str(),
            "partial_sold": bool(row.get("partial_sold")),
            "closing_retry_pending": True,
            "closing_retry_reason": reason,
        }
        for key in ("initial_entry_fee", "fees_paid", "entry_id",
                    "funding_booked_on_partials",
                    "funding_booked_on_partials_known",
                    "entry_funding_window_unverified",
                    "accounting_pending_funding_unverified",
                    "accounting_pending_funding_evidence", "funding_close_time",
                    "funding_partial_close_time",
                    "accounting_pending_partials", "entry_price_unverified",
                    "entry_basis_pending_closes", "entry_basis_remaining_amount",
                    "futures_entry_client_order_id", "futures_entry_order_id",
                    "futures_entry_observed_amount", "futures_entry_requested_amount",
                    "entry_contract_size", "entry_position_identity_v1", "entry_position_submission_v1"):
            if row.get(key) is not None:
                out[key] = row.get(key)
        return out

    def _failed_futures_state(row: dict) -> dict:
        raw = row.get("_raw_json_state")
        if isinstance(raw, dict) and raw:
            return dict(raw)
        out = dict(row)
        out.pop("_raw_json_state", None)
        return out

    from contextlib import contextmanager

    confirmed_close_snapshots = {}

    class _LauncherCloseState:
        """Small JSON adapter; never initialize TradeState or resync claims."""

        def __init__(self, symbol, position):
            self.symbol = symbol
            self.position = position

        def get(self, symbol):
            latest = _read_positions_json(trades_file)
            if not isinstance(latest, dict):
                raise ValueError("manual futures state is not an object")
            row = latest.get(symbol)
            return dict(row) if isinstance(row, dict) else None

        def update_many(self, symbol, fields, *, expected_row=None,
                        seed_verified_cleanup=False, exact_expected=False,
                        require_unchanged_row=False, expected_fields=None):
            latest = _read_positions_json(trades_file)
            if not isinstance(latest, dict):
                return False
            current = latest.get(symbol)
            expected = expected_row or self.position.get("_raw_json_state")
            if (current is None and seed_verified_cleanup
                    and not target_generations.get(symbol)
                    and isinstance(expected, dict)):
                # DB-only rows have no quantity for an order. This seed is
                # restricted to the pre-existing verified-flat cleanup path.
                current = dict(expected)
            if not isinstance(current, dict) or not isinstance(expected, dict):
                return False
            if exact_expected or require_unchanged_row:
                same_opening = current == expected
            else:
                same_opening = _same_close_opening(current, expected)
            if not same_opening:
                return False
            if expected_fields is not None and any(
                key not in current or current[key] != value for key, value in expected_fields.items()
            ):
                return False
            updated = dict(current)
            updated.update(fields)
            basis_checkpoint = not sim_only and any(key in updated for key in (
                "entry_price_unverified", "entry_basis_pending_closes"))
            if basis_checkpoint:
                updated["claim_registry_pending"] = True
                updated["claim_registry_pending_reason"] = "entry-basis-checkpoint"
            latest[symbol] = updated
            if not _atomic_save_json_confirmed(trades_file, latest):
                return False
            json_trades.clear()
            json_trades.update(latest)
            self.position["_raw_json_state"] = dict(updated)
            confirmed_close_snapshots[symbol] = dict(updated)
            if basis_checkpoint:
                try:
                    confirmed = _checkpoint_launcher_entry_basis_claim(bot_name, symbol, updated)
                except Exception:
                    confirmed = False
                if not confirmed:
                    return False
                updated.pop("claim_registry_pending", None)
                updated.pop("claim_registry_pending_reason", None)
                if not _atomic_save_json_confirmed(trades_file, latest):
                    return False
                self.position["_raw_json_state"] = dict(updated)
            return True

        @contextmanager
        def registry_order_guard(self, symbol):
            from core.database import (
                is_claimed_by_other, open_position_claim_generation_conflicts,
            )

            current = self.get(symbol)
            if (not isinstance(current, dict) or current.get("claim_conflict")
                    or current.get("full_exit_mode") != "LIVE"
                    or is_claimed_by_other(symbol, bot_name, is_futures=True) is not False
                    or open_position_claim_generation_conflicts(
                        bot_name, symbol, current.get("position_type"),
                        current.get("entry_id"),
                    ) is not False):
                yield None
                return
            yield current

    def _submit_launcher_close(exchange, full, side, quantity, *, params, **_kwargs):
        nonlocal _last_close_at
        from bot_utils.network_retry import is_unambiguous_rate_limit_rejection

        since = _close_time.monotonic() - _last_close_at
        if _last_close_at > 0 and since < _MIN_CLOSE_SPACING_SEC:
            _close_time.sleep(_MIN_CLOSE_SPACING_SEC - since)
        for attempt in range(3):
            try:
                order = _create_futures_close_order_budgeted(
                    exchange, full, side, quantity, params,
                )
                _last_close_at = _close_time.monotonic()
                return order
            except Exception as exc:
                # Only explicit rate-limit rejection is safe to retry. A lost
                # response keeps this exact CID for the next recovery lookup.
                if not is_unambiguous_rate_limit_rejection(exc) or attempt == 2:
                    raise
                _close_time.sleep(2 ** attempt)

    def _trade_already_booked(sym: str, row: dict) -> bool | None:
        if bool(row.get("accounting_already_booked")):
            return True
        buy_time = str(row.get("opened_at") or row.get("buy_time") or "")
        if not buy_time:
            return False
        try:
            conn = get_connection()
            raw_entry_id = row.get("entry_id")
            from bot_utils.order_utils import order_id_text_or_none
            entry_id = order_id_text_or_none(raw_entry_id)
            if raw_entry_id is not None and (
                    entry_id is None
                    or len(entry_id) > 64
                    or any(ord(char) < 32 or ord(char) == 127
                           for char in entry_id)):
                return False
            if entry_id is not None:
                found = conn.execute("""
                    SELECT 1 FROM trades
                     WHERE bot_name=?
                       AND symbol=?
                       AND buy_time=?
                       AND entry_id=?
                       AND COALESCE(is_partial,0)=0
                       AND COALESCE(is_futures,0)=1
                     LIMIT 1
                """, (state_bot_name, sym, buy_time, entry_id)).fetchone()
                return bool(found)
            found = conn.execute("""
                SELECT 1 FROM trades
                 WHERE bot_name=?
                   AND symbol=?
                   AND buy_time=?
                   AND COALESCE(is_partial,0)=0
                   AND COALESCE(is_futures,0)=1
                 LIMIT 1
            """, (state_bot_name, sym, buy_time)).fetchone()
            return bool(found)
        except Exception as e:
            log("error", f"{sym}: accounting lookup failed: {e}")
            return None

    def _launcher_cooldown_fields(exit_reason, profit, sold_at):
        if sim_only or bot_name != "FUTURES":
            return {}
        from types import SimpleNamespace
        from bot_utils.config import get_live_value
        from trading.cooldown_utils import exit_cooldown_fields

        config = SimpleNamespace(C=lambda key, default: get_live_value(bot_name, key, default))
        return exit_cooldown_fields(config, exit_reason, profit, sold_at)

    def _booked_cooldown_fields(row):
        if bot_name != "FUTURES" or sim_only or "accounting_pending_cooldown_until" in row:
            return {}
        reason = row.get("accounting_pending_reason") or row.get("accounting_booked_reason")
        sold_at = row.get("accounting_pending_sell_time") or row.get("accounting_booked_sell_time")
        profit = _finite_float(row.get("accounting_pending_profit_usdt"))
        if isinstance(reason, str) and _valid_buy_time(sold_at) and profit is not None:
            return _launcher_cooldown_fields(reason, profit, sold_at)
        return {}

    def _cleanup_futures_state_then_claim(
            sym: str,
            row: dict,
            *,
            retry_state: dict | None = None,
    ) -> bool:
        """Delete bot-scoped recovery state before releasing the global claim."""

        def _retry_copy() -> dict:
            if retry_state is not None:
                copied = dict(retry_state)
            else:
                raw = row.get("_raw_json_state")
                copied = dict(raw) if isinstance(raw, dict) and raw else _json_state_from_futures_row(row)
            # The current operation already committed these partials to DB.
            # Keep the original raw snapshot intact for legacy CAS identity.
            if row.get("accounting_pending_partials") == []:
                copied["accounting_pending_partials"] = []
            return copied

        cleanup_row = _retry_copy()
        pending = _pending_accounting_items_fail_closed(cleanup_row.get("accounting_pending_partials"))
        if pending:
            remaining = []
            for item in pending:
                checked = _validated_launcher_pending_partial(
                    item, parent=row, symbol=sym, bot_name=bot_name,
                    sim_only=sim_only, is_futures=True,
                )
                try:
                    saved = checked is not None and save_trade_db(**checked) is True
                except Exception:
                    saved = False
                if not saved:
                    remaining.append(item)
            cleanup_row["accounting_pending_partials"] = remaining
            if remaining:
                cleanup_row["accounting_already_booked"] = True
                failed_syms.append(sym)
                failed_position_updates[sym] = cleanup_row
                if not sim_only:
                    _LauncherCloseState(sym, row).update_many(
                        sym, cleanup_row, expected_row=_failed_futures_state(row),
                    )
                log("error", f"{sym}: physical close booked; partial WAL and claim retained for replay")
                return False
            retry_state = cleanup_row

        if not sim_only:
            durable_retry = _retry_copy()
            durable_retry.update(_booked_cooldown_fields(durable_retry))
            durable_retry["closing_retry_pending"] = True
            durable_retry["closing_retry_reason"] = reason
            durable_retry["accounting_already_booked"] = True
            durable_retry["claim_release_pending"] = True
            cleanup_state = _LauncherCloseState(sym, row)
            expected_cleanup = row.get("_raw_json_state")
            if not isinstance(expected_cleanup, dict) or not expected_cleanup:
                expected_cleanup = dict(durable_retry)
            if not cleanup_state.update_many(
                sym, durable_retry, expected_row=expected_cleanup,
                seed_verified_cleanup=True,
            ):
                failed_syms.append(sym)
                failed_position_updates[sym] = durable_retry
                log(
                    "error",
                    f"{sym}: cleanup retry marker persistence failed - "
                    "state/claim kept for review",
                )
                return False
            cooldown_until = durable_retry.get("accounting_pending_cooldown_until")
            if bot_name == "FUTURES" and cooldown_until is not None:
                from trading.cooldown_utils import load_cooldown_state, set_cooldown_until

                cooldown_file = os.path.join(os.path.dirname(trades_file), "cooldown.json")
                try:
                    saved_cooldown = set_cooldown_until(
                        load_cooldown_state(cooldown_file), sym, cooldown_until, cooldown_file,
                    )
                except Exception:
                    saved_cooldown = False
                if not saved_cooldown:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = durable_retry
                    log("error", f"{sym}: stop cooldown could not be persisted; booked state and claim kept")
                    return False

        entry_id = _causal_entry_id_or_none(row.get("entry_id"))
        opened_at = row.get("opened_at") or row.get("buy_time")
        from bot_utils.shutdown_control import close_position_direction_guard
        direction_guard = close_position_direction_guard(dict(row, buy_time=opened_at))
        try:
            if entry_id is None:
                remove_futures_state(sym, bot_name, sim_only)
            else:
                remove_futures_state(
                    sym,
                    bot_name,
                    sim_only,
                    expected_opened_at=opened_at,
                    expected_entry_id=entry_id,
                    **direction_guard,
                )
        except Exception as e:
            keep = _retry_copy()
            keep["accounting_already_booked"] = True
            keep["futures_state_cleanup_pending"] = True
            if not sim_only:
                keep["claim_release_pending"] = True
            failed_syms.append(sym)
            failed_position_updates[sym] = keep
            log("error", f"{sym}: futures_state cleanup failed: {e}")
            return False

        if sim_only:
            if entry_id is None:
                return True
            try:
                remove_futures_state(
                    sym,
                    bot_name,
                    sim_only,
                    expected_opened_at=opened_at,
                    expected_entry_id=entry_id,
                    **direction_guard,
                )
            except Exception as e:
                log("error", f"{sym}: final futures_state cleanup failed: {e}")
            return True

        try:
            claim_guard = (
                {"expected_buy_time": opened_at}
                if entry_id is not None and _valid_buy_time(opened_at)
                else {}
            )
            claim_released = remove_open_position(
                bot_name,
                sym,
                expected_entry_id=entry_id,
                **claim_guard,
                **direction_guard,
            )
        except Exception as e:
            keep = _retry_copy()
            keep["accounting_already_booked"] = True
            keep["claim_release_pending"] = True
            keep.pop("futures_state_cleanup_pending", None)
            failed_syms.append(sym)
            failed_position_updates[sym] = keep
            log("error", f"{sym}: claim release raised: {e}")
            return False
        if claim_released is not True:
            keep = _retry_copy()
            keep["accounting_already_booked"] = True
            keep["claim_release_pending"] = True
            keep.pop("futures_state_cleanup_pending", None)
            failed_syms.append(sym)
            failed_position_updates[sym] = keep
            log("error", f"{sym}: claim release failed - state kept for review")
            return False
        if entry_id is None:
            return True
        try:
            remove_futures_state(
                sym,
                bot_name,
                sim_only,
                expected_opened_at=opened_at,
                expected_entry_id=entry_id,
                **direction_guard,
            )
        except Exception as e:
            log("error", f"{sym}: final futures_state cleanup failed: {e}")
        return True

    target_generations = {
        symbol: dict(position.get("_raw_json_state") or {})
        for symbol, position in symbols_to_close.items()
    }
    close_items = list(symbols_to_close.items())
    # Frozen terminal WALs can finish before fresh positions start I/O.
    local_replays = {
        symbol for symbol, position in close_items
        if sim_only and position.get("accounting_pending") is True
        and position.get("accounting_pending_sell_time")
    }
    if needs_sim_exchange:
        close_items.sort(key=lambda item: item[0] not in local_replays)
    for sym, p in close_items:
        close_reason = reason
        if needs_sim_exchange and sym not in local_replays:
            # The factory may sync the venue clock. Keep it outside all symbol close locks.
            needs_sim_exchange = False
            ex = _connect_close_exchange()
        _cl_ctx = _close_lock(sym, timeout=2.0, bot_name=bot_name)
        if not _cl_ctx.__enter__():
            log("warn", f"{sym}: close skipped  lock held by another process")
            failed_syms.append(sym)
            skip_state_cleanup.add(sym)
            _cl_ctx.__exit__(None, None, None)
            continue
        try:
            manual_state = _LauncherCloseState(sym, p)
            expected = p.get("_raw_json_state")
            current = None
            if sim_only or authorized_inventory is not None or isinstance(expected, dict):
                skip_state_cleanup.add(sym)
                current = (_read_close_json_positions(trades_file).get(sym)
                           if sim_only else manual_state.get(sym))
                if isinstance(expected, dict):
                    current_matches = isinstance(current, dict) and _same_close_opening(current, expected)
                else:
                    current_matches = current is None and (
                        authorized_inventory is None or dashboard_matches_approved_opening(sym, p)
                    )
                if not current_matches:
                    failed_syms.append(sym)
                    log("error", f"{sym}: manual close generation changed; state kept")
                    continue
                if (sim_only and isinstance(current, dict)
                        and (current != expected or current.get("accounting_pending"))):
                    p = _project_json_futures_position(sym, current)
                    manual_state.position = p
                skip_state_cleanup.discard(sym)
            if cross_live:
                skip_state_cleanup.add(sym)
                base = _base_symbol(sym)
                claims = [claim for claim in get_open_positions_db("CROSS")
                          if _base_symbol(claim["symbol"]) == base]
                if _unrepresented_cross_live_claims(
                    {sym: current} if isinstance(current, dict) else {},
                    [row for row in positions if _base_symbol(row["symbol"]) == base],
                    claims=claims,
                ):
                    failed_syms.append(sym)
                    log("error", f"{sym}: CROSS claim changed before close; state kept")
                    continue
                skip_state_cleanup.discard(sym)
            if not sim_only and isinstance(p.get("_raw_json_state"), dict):
                flat_accounting_replay = (
                    current.get("verified_flat_pending_accounting") is True
                    and current.get("accounting_pending") is True
                    and current.get("entry_price_unverified") is not True
                    and not current.get("entry_basis_pending_closes")
                    and not current.get("accounting_pending_partials")
                    and _valid_buy_time(current.get("buy_time"))
                    and _valid_buy_time(current.get("accounting_pending_sell_time"))
                    and is_mexc_whole_position_cash(ex, current, bot_name=bot_name)
                )
                stop_cleanup_replay = (
                    bot_name == "FUTURES" and current.get("claim_release_pending") is True
                    and current.get("accounting_already_booked") is True
                    and (current.get("accounting_pending_cooldown_until") is not None
                         or bool(_booked_cooldown_fields(current)))
                )
                if flat_accounting_replay or stop_cleanup_replay or (cross_live and any(current.get(field) is True for field in (
                    "verified_flat_pending_accounting", "accounting_pending", "claim_release_pending",
                ))):
                    from bot_utils.futures_order import verify_position_closed

                    try:
                        flat, _ = verify_position_closed(
                            ex, f"{sym}/USDT:USDT", timeout=5.0,
                            expected_position_side=_normalized_futures_position_side(
                                current.get("position_type")
                            ),
                        )
                    except Exception:
                        flat = False
                    if not flat:
                        failed_syms.append(sym)
                        skip_state_cleanup.add(sym)
                        log("error", f"{sym}: fresh flatness check failed; close state and claim kept")
                        continue
                p.update(current)
                p["_raw_json_state"] = dict(current)
                for target, source in (
                    ("entry_price", "buy_price" if "buy_price" in current else "buy"),
                    ("margin_usdt", "invested_usdt"),
                    ("opened_at", "buy_time"),
                    ("current_price", "last_price"),
                ):
                    if source in current:
                        p[target] = current[source]
                basis_recovery = (current.get("entry_price_unverified") is True
                                  or bool(current.get("entry_basis_pending_closes"))
                                  or ("entry_price_unverified" in current
                                      and not flat_accounting_replay
                                      and current.get("verified_flat_pending_accounting") is True
                                      and (current.get("pending_close_filled_amount")
                                           or current.get("accounting_pending")
                                           or current.get("claim_release_pending"))))
                if basis_recovery:
                    from types import SimpleNamespace
                    from core.futures_bot_reconcile import (
                        _heal_futures_entry_price_basis, _offline_accounting_retry_due,
                        FuturesReconcileMixin,
                    )
                    from core.futures_bot_exits import FuturesExitsMixin
                    owner = SimpleNamespace(
                        ex=ex, state=manual_state, BOT_NAME=bot_name, simulation=False,
                        _log_error=lambda *args: log("error", f"{sym}: basis recovery failed"),
                    )

                    def read_recovered_opening(expected):
                        latest = manual_state.get(sym)
                        if isinstance(latest, dict) and (
                            _same_close_opening(latest, expected) or latest == p.get("_raw_json_state")
                        ):
                            return latest
                        failed_syms.append(sym)
                        skip_state_cleanup.add(sym)
                        log("error", f"{sym}: close generation changed during basis recovery; state kept")
                        return None

                    healed = _heal_futures_entry_price_basis(owner, sym, current, already_locked=True)
                    current = read_recovered_opening(current)
                    if current is None:
                        continue
                    if healed and current.get("accounting_pending_partials"):
                        FuturesExitsMixin._retry_pending_partial_accounting(
                            owner, sym, current, already_locked=True)
                        current = read_recovered_opening(current)
                        if current is None:
                            continue
                    p.update(current)
                    p["_raw_json_state"] = dict(current)
                    p["entry_price"] = current.get("buy_price", current.get("buy"))
                    p["margin_usdt"] = current.get("invested_usdt")
                    if current.get("verified_flat_pending_accounting"):
                        already_booked = current.get("accounting_already_booked") is True
                        if (healed and not current.get("accounting_pending_partials")
                                and (already_booked
                                     or (_offline_accounting_retry_due(current)
                                         and FuturesReconcileMixin._record_offline_close(owner, sym, current)))):
                            fresh = read_recovered_opening(current)
                            if fresh is None:
                                continue
                            if _cleanup_futures_state_then_claim(sym, {**p, **fresh, "_raw_json_state": dict(fresh)}):
                                closed += 1
                                booked_profit = _finite_float(fresh.get("accounting_pending_profit_usdt"))
                                if booked_profit is not None:
                                    total_pnl += booked_profit
                            continue
                        fresh = read_recovered_opening(current)
                        if fresh is None:
                            continue
                        p.update(fresh)
                        p["_raw_json_state"] = dict(fresh)
                        failed_syms.append(sym)
                        failed_position_updates[sym] = _failed_futures_state(p)
                        continue
                    if current.get("entry_price_unverified") is True:
                        if current.get("accounting_pending") or current.get("accounting_pending_partials"):
                            failed_syms.append(sym)
                            failed_position_updates[sym] = _failed_futures_state(p)
                            continue
                        observed = _non_negative_finite(current.get("futures_entry_observed_amount"))
                        raw_receipts = current.get("entry_basis_pending_closes") or []
                        sold = sum(float(item["filled"]) for item in raw_receipts)
                        safe_qty = min(float(current.get("amount") or 0), (observed or 0) - sold)
                        if safe_qty <= 0:
                            failed_syms.append(sym)
                            failed_position_updates[sym] = _failed_futures_state(p)
                            continue
                        p["amount"] = safe_qty
                elif (current.get("verified_flat_pending_accounting")
                        and not (flat_accounting_replay or stop_cleanup_replay)):
                    failed_syms.append(sym)
                    log("error", f"{sym}: verified flat; waiting for complete fill accounting")
                    continue
            if p.get("claim_release_pending") and not sim_only:
                if not _cleanup_futures_state_then_claim(sym, p):
                    continue
                closed += 1
                log("win", f"{sym}: claim cleanup completed")
                continue

            raw_pos_type = p.get("position_type")
            pos_type = _normalized_futures_position_side(raw_pos_type)
            if pos_type is None:
                failed_syms.append(sym)
                failed_position_updates[sym] = _failed_futures_state(p)
                log(
                    "error",
                    f"{sym}: close skipped - invalid futures position side "
                    f"({raw_pos_type!r})",
                )
                continue
            symbol_full = f"{sym}/USDT:USDT"

            pending_amount = _positive_finite(p.get("amount"))
            if (p.get("accounting_pending")
                    or p.get("accounting_pending_partials")):
                if pending_amount is None:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = _failed_futures_state(p)
                    log("error",
                        f"{sym}: pending futures accounting skipped - "
                        f"invalid amount ({p.get('amount')!r})")
                    continue

            if p.get("accounting_pending"):
                from bot_utils.trade_state import validated_close_accounting_mode_or_none

                mode_row = dict(p)
                raw_mode_row = p.get("_raw_json_state")
                if (isinstance(raw_mode_row, dict)
                        and "accounting_pending_mode_is_sim" in raw_mode_row):
                    mode_row["accounting_pending_mode_is_sim"] = raw_mode_row[
                        "accounting_pending_mode_is_sim"
                    ]
                if validated_close_accounting_mode_or_none(mode_row, sim_only) is None:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = _failed_futures_state(p)
                    log("error", f"{sym}: pending futures accounting mode conflicts with runtime")
                    continue
                pending_sell_time = (
                    p.get("accounting_pending_sell_time") or _utc_now_str()
                )
                pending_buy_time = (
                    p.get("opened_at") or p.get("buy_time") or pending_sell_time
                )
                p = dict(p)
                manual_state.position = p
                p["opened_at"] = pending_buy_time
                pending_retry_state = _failed_futures_state(p)
                pending_retry_state["buy_time"] = pending_buy_time
                pending_retry_state["accounting_pending_sell_time"] = (
                    pending_sell_time
                )
                pending_entry = _positive_finite(
                    p.get("entry_price") or p.get("buy"))
                pending_sell = _positive_finite(
                    p.get("accounting_pending_sell_price"))
                pending_pct = _finite_float(
                    p.get("accounting_pending_profit_pct"))
                pending_pnl = _finite_float(
                    p.get("accounting_pending_profit_usdt"))
                pending_margin = _positive_finite(
                    p.get("margin_usdt") or p.get("invested_usdt"))
                pending_leverage = _positive_finite(p.get("leverage", 1.0))
                has_frozen_liq = ((bot_name == "FUTURES" and sim_only or cross_sim or cross_live)
                                  and "accounting_pending_liquidation_price" in pending_retry_state)
                frozen_liq = pending_retry_state.get("accounting_pending_liquidation_price")
                if has_frozen_liq and (cross_sim or cross_live):
                    if cross_sim and any(
                        type(pending_retry_state.get(key)) not in (int, float)
                        for key in ("accounting_pending_fees_usdt", "accounting_pending_funding_paid")
                    ):
                        failed_syms.append(sym)
                        failed_position_updates[sym] = pending_retry_state
                        log("error", f"{sym}: incomplete frozen CROSS SIM costs")
                        continue
                    if frozen_liq is not None and type(frozen_liq) not in (int, float):
                        failed_syms.append(sym)
                        failed_position_updates[sym] = pending_retry_state
                        log("error", f"{sym}: invalid frozen CROSS liquidation price")
                        continue
                    pending_liq = _non_negative_finite(frozen_liq)
                else:
                    pending_liq = (_finite_float(frozen_liq) if has_frozen_liq
                                   else _non_negative_finite(p.get("liquidation_price", 0.0)))
                pending_funding = _finite_float(
                    0.0 if p.get("accounting_pending_funding_paid") is None
                    else p.get("accounting_pending_funding_paid"))
                pending_fees = (_non_negative_finite if sim_only else _finite_float)(
                    0.0 if p.get("accounting_pending_fees_usdt") is None
                    else p.get("accounting_pending_fees_usdt"))
                pending_mfe = p.get("accounting_pending_mfe_pct")
                pending_mae = p.get("accounting_pending_mae_pct")
                pending_giveback = p.get("accounting_pending_giveback_pct")
                for _optional_pending in (
                    pending_mfe,
                    pending_mae,
                    pending_giveback,
                ):
                    if (_optional_pending is not None
                            and _finite_float(_optional_pending) is None):
                        pending_fees = None
                        break
                if pending_mfe is not None:
                    pending_mfe = _finite_float(pending_mfe)
                if pending_mae is not None:
                    pending_mae = _finite_float(pending_mae)
                if pending_giveback is not None:
                    pending_giveback = _finite_float(pending_giveback)
                from bot_utils.futures_funding import has_pending_funding_scope_conflict
                mexc_cash_replay = not sim_only and is_mexc_whole_position_cash(
                    ex, pending_retry_state, bot_name=bot_name,
                )
                if (
                    not sim_only
                    and (
                        p.get("entry_funding_window_unverified") is True
                        or p.get("accounting_pending_funding_unverified") is True
                        or has_pending_funding_scope_conflict(p)
                        or mexc_cash_replay
                    )
                ):
                    if pending_pnl is None or pending_funding is None:
                        failed_syms.append(sym)
                        skip_state_cleanup.add(sym)
                        log("error", f"{sym}: pending accounting has invalid prior profit or funding")
                        continue
                    from bot_utils.futures_funding import (
                        freeze_funding_close_time, live_close_funding_evidence,
                    )
                    # Recovery must use the captured execution window, never
                    # substitute NOW when a legacy/incomplete marker lacks it.
                    close_row = _failed_futures_state(p)
                    close_row.setdefault("buy_time", pending_buy_time)
                    raw_cutoff = p.get("accounting_pending_sell_time")
                    frozen = None
                    if (type(raw_cutoff) is str and raw_cutoff == pending_sell_time
                            and pending_margin is not None and pending_leverage is not None):
                        frozen = freeze_funding_close_time(
                            manual_state, sym, close_row, raw_cutoff,
                        )
                    if frozen is None or frozen != raw_cutoff:
                        failed_syms.append(sym)
                        failed_position_updates[sym] = pending_retry_state
                        log("error", f"{sym}: pending funding cutoff not durable or inconsistent")
                        continue
                    pending_retry_state["funding_close_time"] = frozen
                    p["funding_close_time"] = frozen
                    resolution = {}
                    try:
                        funding_row = {**p, "position_type": pos_type}
                        exact_funding = _launcher_futures_close_funding(
                            ex, symbol_full, funding_row, amount=pending_amount,
                            original_amount=_positive_finite(p.get("original_amount")) or pending_amount,
                            notional=pending_margin * pending_leverage,
                            until_time=frozen, _resolution_evidence=resolution,
                            bot_name=bot_name, exchange_order_id=p.get("accounting_pending_exchange_order_id"),
                        )
                    except Exception:
                        exact_funding = None
                    if exact_funding is None:
                        failed_syms.append(sym)
                        if mexc_cash_replay:
                            skip_state_cleanup.add(sym)
                            log("error", f"{sym}: pending MEXC cash binding is unavailable")
                            continue
                        pending_retry_state["accounting_pending_funding_unverified"] = True
                        if resolution.get("position_scope_conflict") is True:
                            evidence = live_close_funding_evidence(
                                bot_name=bot_name, symbol=sym, row=close_row, sell_time=frozen,
                                closed_amount=pending_amount, contract_size=None,
                                booked_cost=pending_funding or 0.0, resolution=resolution,
                                exchange_order_id=p.get("accounting_pending_exchange_order_id"),
                            )
                            fields = {"accounting_pending_funding_evidence": evidence,
                                      "accounting_pending_funding_unverified": True}
                            pending_retry_state.update(fields)
                            try:
                                conflict_durable = manual_state.update_many(
                                    sym, fields, expected_row=_failed_futures_state(p),
                                )
                            except Exception:
                                conflict_durable = False
                            if not conflict_durable:
                                log("error", f"{sym}: funding position conflict could not be persisted; retrying state write")
                        failed_position_updates[sym] = pending_retry_state
                        log("error", f"{sym}: exact pending funding or prior partial allocation unavailable")
                        continue
                    funding_cs = _positive_finite(p.get("entry_contract_size"))
                    if funding_cs is None:
                        funding_cs = _positive_finite(p.get("contract_size"))
                    if funding_cs is None:
                        market = (getattr(ex, "markets", {}) or {}).get(symbol_full) or {}
                        funding_cs = _positive_finite(market.get("contractSize"))
                    pending_retry_state["accounting_pending_funding_evidence"] = resolution.get("position_cash_evidence") if resolution.get("source") == "private_position_payments" else live_close_funding_evidence(
                        bot_name=bot_name, symbol=sym, row=close_row,
                        sell_time=frozen, closed_amount=pending_amount,
                        contract_size=funding_cs, booked_cost=exact_funding,
                        resolution=resolution,
                        exchange_order_id=p.get("accounting_pending_exchange_order_id"),
                    )
                    if 'mexc_close_execution_time' in resolution:
                        pending_sell_time = resolution['mexc_close_execution_time']
                        pending_retry_state.update(funding_close_time=pending_sell_time,
                            accounting_pending_sell_time=pending_sell_time)
                    if exact_funding != pending_funding:
                        pending_pnl = round(
                            pending_pnl + pending_funding - exact_funding, 4 if mexc_cash_replay else 2,
                        )
                    pending_funding = exact_funding
                    pending_retry_state[
                        "accounting_pending_funding_paid"
                    ] = exact_funding
                    pending_retry_state[
                        "accounting_pending_profit_usdt"
                    ] = pending_pnl
                    pending_retry_state["accounting_pending_funding_unverified"] = False
                    pending_retry_state["entry_funding_window_unverified"] = False
                if not sim_only and not mexc_cash_replay:
                    from trading.position_cash_runtime import (
                        is_position_cash_candidate, frozen_position_cash_fragment,
                    )
                    private_row = dict(pending_retry_state)
                    private_row.setdefault('amount', pending_amount)
                    private_size = _positive_finite(p.get('entry_contract_size'))
                    private_evidence = private_row.get('accounting_pending_funding_evidence')
                    if (is_position_cash_candidate(private_row, bot_name=bot_name,
                            symbol=sym, contract_size=private_size)
                            or type(private_evidence) is dict and private_evidence.get('schema_version') == 2):
                        frozen_private = frozen_position_cash_fragment(private_row,
                            bot_name=bot_name, symbol=sym, sell_time=pending_sell_time,
                            closed_amount=pending_amount, contract_size=private_size,
                            exchange_order_id=p.get('accounting_pending_exchange_order_id'))
                        if frozen_private is None:
                            failed_syms.append(sym)
                            failed_position_updates[sym] = pending_retry_state
                            log('error', f'{sym}: private position cash pending binding is unavailable')
                            continue
                        pending_funding, private_evidence = frozen_private
                        pending_retry_state['accounting_pending_funding_evidence'] = private_evidence
                if (
                    pending_entry is None
                    or pending_sell is None
                    or pending_pct is None
                    or pending_pnl is None
                    or pending_margin is None
                    or pending_leverage is None
                    or (pending_liq is None and (not has_frozen_liq or frozen_liq is not None))
                    or pending_funding is None
                    or pending_fees is None
                ):
                    failed_syms.append(sym)
                    failed_position_updates[sym] = pending_retry_state
                    log("error",
                        f"{sym}: pending futures accounting skipped - "
                        f"invalid pending values")
                    continue
                pending_notional = pending_margin * pending_leverage
                repaired_fees, repaired_funding = (
                    _repair_sim_cross_pending_costs(
                        bot_name=bot_name,
                        sim_only=sim_only,
                        notional=pending_notional,
                        total_fees=pending_fees,
                        funding_for_close=pending_funding,
                    )
                )
                if (
                    repaired_fees != pending_fees
                    or repaired_funding != pending_funding
                ):
                    if has_frozen_liq:
                        failed_syms.append(sym)
                        failed_position_updates[sym] = pending_retry_state
                        log("error", f"{sym}: invalid frozen CROSS SIM costs")
                        continue
                    log(
                        "warn",
                        f"{sym}: repaired rejected CROSS SIM pending costs "
                        f"(fees {pending_fees:.6g} -> {repaired_fees:.6g}, "
                        f"funding {pending_funding:.6g} -> "
                        f"{repaired_funding:.6g})",
                    )
                    pending_fees = repaired_fees
                    pending_funding = repaired_funding
                    pending_pnl = round(
                        pending_notional * (pending_pct / 100.0)
                        - pending_fees
                        - pending_funding,
                        2,
                    )
                    pending_retry_state.update({
                        "accounting_pending_fees_usdt": pending_fees,
                        "accounting_pending_funding_paid": pending_funding,
                        "accounting_pending_profit_usdt": pending_pnl,
                    })
                pending_kwargs = dict(
                    bot_name=bot_name,
                    symbol=sym,
                    buy_price=pending_entry,
                    sell_price=pending_sell,
                    buy_time=pending_buy_time,
                    sell_time=pending_sell_time,
                    profit_pct=pending_pct,
                    profit_usdt=pending_pnl,
                    invested_usdt=pending_margin,
                    reason=p.get("accounting_pending_reason") or close_reason,
                    is_futures=True,
                    position_type=p.get("position_type", "LONG"),
                    leverage=pending_leverage,
                    liquidation_price=pending_liq,
                    funding_paid=pending_funding,
                    funding_evidence=pending_retry_state.get("accounting_pending_funding_evidence"),
                    fees_usdt=pending_fees,
                    exchange_order_id=p.get("accounting_pending_exchange_order_id"),
                    entry_id=p.get("entry_id"),
                    mfe_pct=pending_mfe,
                    mae_pct=pending_mae,
                    giveback_pct=pending_giveback,
                    mode_is_sim=sim_only,
                )
                if cross_sim or cross_live:
                    for field in ("entry_quality_score", "entry_quality_label", "entry_quality_reasons"):
                        if "accounting_pending_" + field in pending_retry_state:
                            pending_kwargs[field] = pending_retry_state["accounting_pending_" + field]
                if cross_sim:
                    from trading.cross_sim_funding_schedule import PENDING_FIELD

                    if PENDING_FIELD in pending_retry_state:
                        pending_kwargs["cross_sim_funding_schedule"] = pending_retry_state[PENDING_FIELD]
                if CROSS_CLOSE_FIELD in p:
                    pending_kwargs["cross_close_evidence"] = p[CROSS_CLOSE_FIELD]
                if "accounting_pending_cooldown_until" not in pending_retry_state:
                    pending_retry_state.update(_launcher_cooldown_fields(
                        pending_kwargs["reason"], pending_pnl, pending_sell_time,
                    ))
                if not sim_only and not manual_state.update_many(
                    sym, pending_retry_state, expected_row=_failed_futures_state(p),
                ):
                    failed_syms.append(sym)
                    log("error", f"{sym}: pending accounting replay WAL not durable")
                    continue
                try:
                    saved_ok = save_trade_db(**pending_kwargs) is True
                except Exception as e:
                    saved_ok = False
                    log("error", f"{sym}: pending futures DB retry raised: {e}")
                if not saved_ok:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = pending_retry_state
                    continue
                if not _cleanup_futures_state_then_claim(
                        sym,
                        p,
                        retry_state=pending_retry_state if not sim_only else _json_state_from_futures_row(p),
                ):
                    continue
                closed += 1
                total_pnl += pending_kwargs["profit_usdt"]
                log("win",
                    f"{sym}: pending futures accounting booked "
                    f"({pending_kwargs['profit_usdt']:+.2f} USDT)")
                continue

            entry = _positive_finite(p.get("entry_price"))
            margin = _positive_finite(p.get("margin_usdt"))
            lev = _positive_finite(p.get("leverage"))
            amount_raw = _finite_float(p.get("amount"))
            if amount_raw is None:
                failed_syms.append(sym)
                failed_position_updates[sym] = _failed_futures_state(p)
                log("error",
                    f"{sym}: close skipped - invalid futures amount "
                    f"({p.get('amount')!r})")
                continue
            amount = abs(amount_raw)
            if entry is None or margin is None or lev is None:
                failed_syms.append(sym)
                failed_position_updates[sym] = _failed_futures_state(p)
                log("error",
                    f"{sym}: close skipped - invalid futures basis "
                    f"(entry={p.get('entry_price')!r}, "
                    f"margin={p.get('margin_usdt')!r}, "
                    f"leverage={p.get('leverage')!r})")
                continue
            original_amount = _positive_finite(p.get("original_amount")) or amount
            partial_sold = bool(p.get("partial_sold"))
            pending_partials = _pending_accounting_items_fail_closed(
                p.get("accounting_pending_partials")
            )
            if pending_partials:
                remaining_pending = []
                for item in pending_partials:
                    bound_item = _validated_launcher_pending_partial(
                        item, parent=p, symbol=sym, bot_name=bot_name,
                        sim_only=sim_only, is_futures=True,
                    )
                    retry_item = (
                        _normalized_futures_pending_trade(
                            bound_item, sim_only=sim_only,
                        ) if bound_item is not None else None
                    )
                    if retry_item is None:
                        remaining_pending.append(item)
                        log("error",
                            f"{sym}: pending futures partial accounting "
                            f"skipped - invalid pending values")
                        continue
                    retry_item.setdefault("mode_is_sim", sim_only)
                    retry_item.setdefault("is_futures", True)
                    try:
                        ok = save_trade_db(**retry_item) is True
                    except Exception as e:
                        ok = False
                        log("error", f"{sym}: pending futures partial DB retry raised: {e}")
                    if not ok:
                        remaining_pending.append(item)
                if remaining_pending:
                    keep = _json_state_from_futures_row(p)
                    keep["accounting_pending_partials"] = remaining_pending
                    from bot_utils.trade_state import partial_accounting_allows_protection
                    live = manual_state.get(sym)
                    if not partial_accounting_allows_protection(
                            manual_state, sym, live, bot_name=bot_name,
                            mode_is_sim=sim_only, is_futures=True):
                        failed_syms.append(sym)
                        failed_position_updates[sym] = keep
                        log("error", f"{sym}: partial WAL not verified durable; full close deferred")
                        continue
                    p = dict(p)
                    p["accounting_pending_partials"] = remaining_pending
                    log("warn", f"{sym}: priced partial WAL retained while closing verified remaining exposure")
                else:
                    p = dict(p)
                    p["accounting_pending_partials"] = []
            already_booked = _trade_already_booked(sym, p)
            if already_booked is None:
                failed_syms.append(sym)
                failed_position_updates[sym] = _failed_futures_state(p)
                continue
            if already_booked:
                if not sim_only:
                    try:
                        from bot_utils.futures_order import verify_position_closed
                        _closed, _remaining = verify_position_closed(
                            ex,
                            symbol_full,
                            timeout=5.0,
                            expected_position_side=pos_type,
                        )
                    except Exception as e:
                        failed_syms.append(sym)
                        failed_position_updates[sym] = _failed_futures_state(p)
                        log("error",
                            f"{sym}: trade already booked but flat check failed "
                            f"({e}) - state kept")
                        continue
                    if not _closed:
                        failed_syms.append(sym)
                        failed_position_updates[sym] = _failed_futures_state(p)
                        log("error",
                            f"{sym}: trade already booked but exchange still "
                            f"shows {_remaining} contracts - manual review")
                        continue
                if not _cleanup_futures_state_then_claim(sym, p):
                    continue
                log("win", f"{sym}: stale state cleaned (trade already booked)")
                closed += 1
                continue

            if sim_only and isinstance(current, dict):
                if current.get("verified_flat_pending_accounting"):
                    failed_syms.append(sym)
                    skip_state_cleanup.add(sym)
                    log("error", f"{sym}: verified flat; waiting for complete fill accounting")
                    continue
                if isinstance(expected, dict) and expected.get("accounting_pending") and ex is None:
                    failed_syms.append(sym)
                    skip_state_cleanup.add(sym)
                    log("warn", f"{sym}: close state changed from accounting recovery; retry close")
                    continue

            if not sim_only and ex is None:
                log("error",
                    f"{sym}: LIVE close skipped - exchange unavailable. "
                    f"Position KEPT; close manually if needed.")
                failed_syms.append(sym)
                continue

            # Live price for accurate PnL (same for SIM and LIVE)
            curr = _positive_finite(p.get("current_price")) or entry
            unverified_basis = False
            basis_row = None
            if cross_sim:
                from core.cross_bot import (
                    cross_sim_market_classification_available,
                    cross_sim_price_basis_unverified,
                )

                basis_row = manual_state.get(sym)
                if (isinstance(expected, dict) != isinstance(basis_row, dict)
                        or isinstance(expected, dict) and not _same_close_opening(basis_row, expected)):
                    failed_syms.append(sym)
                    skip_state_cleanup.add(sym)
                    log("error", f"{sym}: manual close generation changed; state kept")
                    continue
                unverified_basis = cross_sim_price_basis_unverified(ex, sym, basis_row or {})
            if ex is not None and not unverified_basis:
                try:
                    t = _fetch_launcher_ticker_budgeted(
                        ex,
                        symbol_full,
                        endpoint="launcher_futures_close_price_ticker",
                        critical=True,
                    )
                    if t is not None:
                        fresh = _ticker_last_close_price(t)
                        if fresh is not None:
                            curr = fresh
                except Exception:
                    pass
            # A cold SDK connection may have loaded its market catalog in fetch_ticker.
            if cross_sim and (
                unverified_basis or cross_sim_price_basis_unverified(ex, sym, basis_row or {})
            ):
                held = basis_row is not None and (
                    basis_row.get("cross_sim_price_basis_unverified") is True
                    or manual_state.update_many(
                        sym, {"cross_sim_price_basis_unverified": True},
                        expected_row=basis_row, exact_expected=True,
                    )
                )
                failed_syms.append(sym)
                skip_state_cleanup.add(sym)
                suffix = "" if held else "; hold persistence pending"
                log("warn", f"{sym}: SIM price basis unverified; state kept{suffix}")
                continue
            if cross_sim and not cross_sim_market_classification_available(ex, symbol_full):
                failed_syms.append(sym)
                skip_state_cleanup.add(sym)
                log("warn", f"{sym}: SIM market classification unavailable; retry close when available")
                continue
            if curr <= 0:
                curr = entry  # last resort

            # Defaults ALWAYS set so the else-branch + later save_trade_db
            # can never hit UnboundLocalError on these locals.
            taker_fee  = 0.00055
            notional   = margin * lev if (margin > 0 and lev > 0) else 0.0
            contract_size = (
                _positive_finite(p.get("entry_contract_size"))
                or _positive_finite(p.get("contract_size"))
            )
            try:
                from bot_utils import (futures_contract_size,
                                       safe_remaining_funding,
                                       safe_proportional_fee)
                if contract_size is None:
                    contract_size = (
                        _positive_finite(futures_contract_size(ex, symbol_full))
                        or 1.0
                    )
            except Exception:
                from bot_utils import safe_remaining_funding, safe_proportional_fee
                if contract_size is None:
                    contract_size = 1.0
            initial_entry_fee = (_non_negative_finite if sim_only else _finite_float)(
                p.get("initial_entry_fee")
            )
            if initial_entry_fee is None:
                initial_entry_fee = (_non_negative_finite if sim_only else _finite_float)(p.get("fees_paid"))
            if initial_entry_fee is None:
                initial_entry_fee = notional * taker_fee
            entry_fee = safe_proportional_fee(
                initial_entry_fee, amount, original_amount,
                partial_sold=partial_sold,
            )
            funding_for_close = safe_remaining_funding(
                _finite_float(p.get("funding_paid", 0.0)) or 0.0,
                amount, original_amount,
                partial_sold=partial_sold,
                booked_on_partials=(
                    _finite_float(p.get("funding_booked_on_partials"))
                    or 0.0
                ),
                booked_on_partials_known=(
                    p.get("funding_booked_on_partials_known") is True
                ),
            )
            if amount > 0 and curr > 0:
                # CROSS paper amounts already represent base coins.
                exit_fee = amount * (1.0 if cross_sim else contract_size) * curr * taker_fee
            else:
                exit_fee = notional * taker_fee
            entry_fee, exit_fee, funding_for_close = _clamp_sim_cross_close_costs(
                bot_name=bot_name,
                sim_only=sim_only,
                notional=notional,
                taker_fee=taker_fee,
                entry_fee=entry_fee,
                exit_fee=exit_fee,
                funding_for_close=funding_for_close,
            )
            price_move = 0.0
            pnl_usdt   = 0.0

            # Compute PnL
            if entry > 0 and margin > 0:
                if pos_type == "LONG":
                    price_move = (curr - entry) / entry * 100.0
                else:  # SHORT
                    price_move = (entry - curr) / entry * 100.0
                pnl_usdt = round(
                    notional * (price_move / 100.0)
                    - entry_fee - exit_fee
                    - funding_for_close,
                    2
                )
            else:
                # Fallback: pre-computed unrealized from the bot. Inputs
                # were not valid for live recalc (margin or entry was
                # 0/missing), so trust whatever the bot last stored.
                log("warn",
                    f"{sym}: cannot recompute close PnL "
                    f"(entry={entry}, margin={margin}, lev={lev})  "
                    f"using bot-recorded values")
                price_move = float(p.get("unrealized_pct") or 0.0)
                pnl_usdt   = round(float(p.get("unrealized_pnl") or 0.0), 2)

            exchange_order_id = None
            # LIVE-only: reuse the bot's durable CID and causal fill accounting.
            if not sim_only and ex is not None and amount > 0:
                from types import SimpleNamespace
                from bot_utils.close_fragments import pending_close_values
                from core.futures_bot_exits import (
                    _FULL_EXIT_AMOUNT,
                    _defer_verified_flat_close,
                    _recover_or_submit_futures_full_exit,
                    _verify_full_exit_coverage,
                )

                owner = SimpleNamespace(
                    BOT_NAME=bot_name, state=manual_state, ex=ex, simulation=False,
                    _shutdown_event=None,
                    _log_error=lambda context, exc: log("error", f"{context}: {exc}"),
                )
                def emit(message, level="INFO"):
                    log(level.lower(), message)

                close_row = manual_state.get(sym)
                if bot_name == "FUTURES" and isinstance(close_row, dict):
                    from trading.futures_partial_exit_policy import full_exit_reason

                    close_reason = full_exit_reason(close_row) or reason
                try:
                    prior_amount, prior_price, prior_fee, prior_oid = pending_close_values(close_row)
                    tolerance = max(1e-12, amount * 1e-9)
                    evidence = None
                    if ((prior_amount > 0 or close_row.get("pending_close_price"))
                            and not close_row.get("full_exit_client_order_id")):
                        from bot_utils.futures_order import verify_position_closed

                        flat, _remaining = verify_position_closed(
                            ex, symbol_full, timeout=5.0,
                            expected_position_side=pos_type,
                        )
                        if flat:
                            if (abs(prior_amount - amount) > tolerance or prior_price <= 0
                                    or close_row.get("unpriced_external_partials")):
                                _defer_verified_flat_close(owner, sym, close_row, close_reason, emit)
                                failed_syms.append(sym)
                                continue
                            evidence = (prior_amount, prior_price, prior_fee, prior_oid)
                            if bot_name == "FUTURES" and isinstance(close_row.get("pending_close_reason"), str):
                                close_reason = close_row["pending_close_reason"] or close_reason
                    if evidence is None:
                        close_side = "sell" if pos_type == "LONG" else "buy"
                        if close_row.get("full_exit_client_order_id"):
                            close_amt = _positive_finite(close_row.get(_FULL_EXIT_AMOUNT))
                        else:
                            residual = max(0.0, amount - prior_amount)
                            try:
                                close_amt = _positive_finite(ex.amount_to_precision(symbol_full, residual))
                            except Exception:
                                close_amt = residual
                        if close_amt is None or close_amt <= 0:
                            failed_syms.append(sym)
                            log("error", f"{sym}: invalid precision amount from exchange; state kept")
                            continue
                        order, close_amt, terminal = _recover_or_submit_futures_full_exit(
                            owner, sym, close_row, symbol_full=symbol_full,
                            requested_amount=close_amt, position_side=pos_type,
                            close_side=close_side, margin_mode=margin_mode,
                            leverage=max(1, int(math.ceil(lev))),
                            action_label=f"launcher close {sym}", log_event=emit,
                            submit_order=_submit_launcher_close,
                        )
                        if order is None:
                            failed_syms.append(sym)
                            continue
                        from bot_utils.futures_exits import _resolve_fill_price

                        fill_price, source = _resolve_fill_price(
                            ex, symbol_full, order, curr, emit,
                            expected_side=close_side, expected_position_side=pos_type,
                            expected_client_id=close_row.get("full_exit_client_order_id"),
                            expected_amount=close_amt,
                            contract_size=contract_size,
                        )
                        evidence = _verify_full_exit_coverage(
                            owner, sym, close_row, order, symbol_full=symbol_full,
                            close_amount=close_amt, close_price=fill_price,
                            price_known=source in {"order", "fetch_order", "trades"},
                            order_terminal=terminal, contract_size=contract_size,
                            position_side=pos_type, reason=close_reason, log_event=emit,
                        )
                        if evidence is None:
                            failed_syms.append(sym)
                            continue
                    _filled, curr, exit_fee, exchange_order_id = evidence
                    if not _valid_buy_time(p.get("opened_at") or p.get("buy_time")):
                        # The venue is flat and the priced fragment is already durable.
                        # Retain any unresolved exit intent while entry provenance is missing.
                        kept = manual_state.update_many(
                            sym,
                            {
                                "verified_flat_pending_accounting": True,
                                "verified_flat_reason": close_reason,
                                "verified_flat_at": close_row.get("verified_flat_at") or _utc_now_str(),
                            },
                            expected_row=close_row,
                            exact_expected=True,
                        )
                        failed_syms.append(sym)
                        if kept:
                            log("error", f"{sym}: verified flat; entry time unavailable for accounting")
                        else:
                            log("error", f"{sym}: verified-flat accounting marker could not be persisted")
                        continue
                    if cross_live and CROSS_CLOSE_FIELD in close_row:
                        p[CROSS_CLOSE_FIELD] = close_row[CROSS_CLOSE_FIELD]
                    price_move = ((curr - entry) if pos_type == "LONG" else (entry - curr)) / entry * 100.0
                    pnl_usdt = round(
                        notional * price_move / 100.0 - entry_fee - exit_fee - funding_for_close, 2,
                    )
                except Exception as exc:
                    from bot_utils.futures_order import is_no_position_error, verify_position_closed

                    if is_no_position_error(exc):
                        try:
                            flat, _remaining = verify_position_closed(
                                ex, symbol_full, timeout=5.0,
                                expected_position_side=pos_type,
                            )
                            if flat:
                                _defer_verified_flat_close(owner, sym, close_row, close_reason, emit)
                        except Exception as verify_error:
                            log("error", f"{sym}: flat verification unavailable: {verify_error}")
                    log("error", f"[LIVE] {sym}: close deferred: {exc}")
                    failed_syms.append(sym)
                    continue

            # LIVE safety (orphan prevention): if amount is unknown (0) we
            # could NOT have placed the reduce-only order above. Writing a
            # 'closed' DB row + wiping futures_state here would make the bot
            # forget a position that is STILL OPEN on the exchange. Keep it
            # in state and tell the user to close manually instead.
            if not sim_only and amount <= 0:
                try:
                    from bot_utils.futures_order import verify_position_closed
                    _closed, _remaining = verify_position_closed(
                        ex,
                        symbol_full,
                        timeout=5.0,
                        expected_position_side=pos_type,
                    )
                except Exception as e:
                    _closed, _remaining = False, -1.0
                    log("error",
                        f"{sym}: LIVE close skipped - amount unknown and flat "
                        f"check failed ({e}). Position KEPT; review manually.")
                if _closed:
                    if (p.get("_state_source") == "futures_state" and not p.get("_raw_json_state")
                            and p.get("entry_id") is not None):
                        failed_syms.append(sym)
                        skip_state_cleanup.add(sym)
                        log("error", f"{sym}: exchange is flat but the identified generation has no final booking; claim and mirror kept")
                        continue
                    if not _cleanup_futures_state_then_claim(
                            sym,
                            p,
                            retry_state=_json_state_from_futures_row(p),
                    ):
                        continue
                    closed += 1
                    log("win", f"{sym}: stale amount=0 state cleaned (flat)")
                    continue
                log("error",
                    f"{sym}: LIVE close skipped  position amount unknown (0). "
                    f"Exchange remaining={_remaining}; close MANUALLY!")
                failed_syms.append(sym)
                failed_position_updates[sym] = _json_state_from_futures_row(p)
                continue

            # Write to DB  shows up in "Realized Profit"
            buy_time = p.get("opened_at") or p.get("buy_time")
            if sim_only and not buy_time:
                buy_time = _utc_now_str()
            p = dict(p)
            manual_state.position = p
            p["opened_at"] = buy_time
            from bot_utils.futures_funding import freeze_funding_close_time
            close_row = _failed_futures_state(p)
            close_row.setdefault("buy_time", buy_time)
            close_row.setdefault("buy", entry)
            if sim_only:
                # A bare cutoff belongs to an earlier attempt, not this valuation.
                close_row.pop("funding_close_time", None)
            sell_time = freeze_funding_close_time(
                manual_state, sym, close_row, _utc_now_str(),
            )
            if sell_time is None:
                failed_syms.append(sym)
                log("error", f"{sym}: funding cutoff not durable; no DB booking")
                continue
            p["funding_close_time"] = sell_time
            funding_evidence = None
            manual_operands = {}
            if cross_sim or cross_live:
                # Preserve exactly the operands of the manual INSERT. NULL
                # and 0.0 are distinct in the generation's dedup payload.
                manual_operands.update(
                    accounting_pending_liquidation_price=p["liquidation_price"],
                    accounting_pending_entry_quality_score=None,
                    accounting_pending_entry_quality_label=None,
                    accounting_pending_entry_quality_reasons=None,
                )
            funding_resolution = {}
            if not sim_only:
                from bot_utils.futures_funding import live_close_funding_evidence
                try:
                    exact_funding = _launcher_futures_close_funding(
                        ex, symbol_full, p, amount=amount,
                        original_amount=original_amount, notional=notional,
                        until_time=sell_time,
                        _resolution_evidence=funding_resolution,
                        bot_name=bot_name, exchange_order_id=exchange_order_id,
                    )
                except Exception:
                    exact_funding = None
                if exact_funding is None:
                    retry_state = _failed_futures_state(p)
                    retry_state.update({
                        **manual_operands,
                        "accounting_pending": True,
                        "accounting_pending_funding_unverified": True,
                        "accounting_pending_reason": close_reason,
                        "accounting_pending_sell_price": curr,
                        "accounting_pending_sell_time": sell_time,
                        "accounting_pending_profit_pct": price_move,
                        "accounting_pending_profit_usdt": pnl_usdt,
                        "accounting_pending_fees_usdt": entry_fee + exit_fee,
                        "accounting_pending_funding_paid": funding_for_close,
                        "accounting_pending_exchange_order_id": exchange_order_id,
                        "accounting_pending_mode_is_sim": False,
                    })
                    if funding_resolution.get("position_scope_conflict") is True:
                        retry_state["accounting_pending_funding_evidence"] = live_close_funding_evidence(
                            bot_name=bot_name, symbol=sym, row=close_row, sell_time=sell_time,
                            closed_amount=amount, contract_size=contract_size,
                            booked_cost=funding_for_close, resolution=funding_resolution,
                            exchange_order_id=exchange_order_id,
                        )
                    try:
                        pending_durable = manual_state.update_many(
                            sym, retry_state, expected_row=_failed_futures_state(p),
                        )
                    except Exception:
                        pending_durable = False
                    failed_syms.append(sym)
                    failed_position_updates[sym] = retry_state
                    if pending_durable:
                        log(
                            "error",
                            f"{sym}: verified flat close kept for accounting "
                            "recovery because exact funding history is unavailable",
                        )
                    else:
                        log(
                            "error",
                            f"{sym}: verified flat close funding recovery marker "
                            "could not be persisted",
                        )
                    continue
                funding_for_close = exact_funding
                if 'mexc_close_execution_time' in funding_resolution:
                    sell_time = funding_resolution['mexc_close_execution_time']
                pnl_usdt = round(
                    notional * (price_move / 100.0)
                    - entry_fee
                    - exit_fee
                    - funding_for_close,
                    2,
                )
                p["entry_funding_window_unverified"] = False
                p["accounting_pending_funding_unverified"] = False
                funding_evidence = funding_resolution.get("position_cash_evidence") if funding_resolution.get("source") == "private_position_payments" else live_close_funding_evidence(
                    bot_name=bot_name, symbol=sym, row=close_row, sell_time=sell_time,
                    closed_amount=amount, contract_size=contract_size,
                    booked_cost=funding_for_close, resolution=funding_resolution,
                    exchange_order_id=exchange_order_id,
                )
            else:
                from bot_utils.futures_funding import sim_fragment_funding
                model_size = _positive_finite(p.get("entry_contract_size"))
                if str(bot_name).upper() == "CROSS":
                    model_size = 1.0  # CROSS paper amount is already base quantity.
                elif model_size is None:
                    market = getattr(ex, "markets", {}).get(symbol_full, {})
                    model_size = _positive_finite(market.get("contractSize"))
                funding_for_close, funding_evidence = sim_fragment_funding(
                    ex, bot_name=bot_name, symbol=sym, row=close_row,
                    sell_time=sell_time, closed_amount=amount, contract_size=model_size,
                    exchange_order_id=exchange_order_id,
                )
                pnl_usdt = round(notional * price_move / 100.0 - entry_fee - exit_fee - funding_for_close, 2)
            trade_wal = {
                **manual_operands,
                **_launcher_cooldown_fields(close_reason, pnl_usdt, sell_time),
                "accounting_pending": True,
                "accounting_pending_reason": close_reason,
                "accounting_pending_sell_price": curr,
                "accounting_pending_sell_time": sell_time,
                "accounting_pending_profit_pct": price_move,
                "accounting_pending_profit_usdt": pnl_usdt,
                "accounting_pending_fees_usdt": entry_fee + exit_fee,
                "accounting_pending_funding_paid": funding_for_close,
                "accounting_pending_funding_evidence": funding_evidence,
                "accounting_pending_exchange_order_id": exchange_order_id,
                "accounting_pending_mode_is_sim": sim_only,
            }
            accounting_wal = {
                **trade_wal,
                "buy_time": buy_time,
                "entry_funding_window_unverified": False,
                "accounting_pending_funding_unverified": False,
            }
            if 'mexc_close_execution_time' in funding_resolution:
                accounting_wal['funding_close_time'] = sell_time
            if not manual_state.update_many(
                sym, accounting_wal, expected_row=_failed_futures_state(p),
            ):
                failed_syms.append(sym)
                log("error", f"{sym}: accounting WAL not durable; no DB booking")
                continue
            saved_ok = save_trade_db(
                bot_name=bot_name, symbol=sym,
                buy_price=entry, sell_price=curr,
                buy_time=buy_time, sell_time=sell_time,
                profit_pct=price_move, profit_usdt=pnl_usdt,
                invested_usdt=margin,
                reason=close_reason,
                is_futures=True, position_type=pos_type,
                leverage=lev,
                liquidation_price=p["liquidation_price"],
                funding_paid=funding_for_close,
                funding_evidence=funding_evidence,
                fees_usdt=entry_fee + exit_fee,
                exchange_order_id=exchange_order_id,
                entry_id=p.get("entry_id"),
                mode_is_sim=sim_only,
                **({"cross_close_evidence": p[CROSS_CLOSE_FIELD]}
                   if cross_live and CROSS_CLOSE_FIELD in p else {}),
            )
            if saved_ok is not True:
                log("error",
                    f"{sym}: DB trade save failed - state/claim KEPT for review")
                failed_syms.append(sym)
                retry_state = (
                    _failed_futures_state(p) if not sim_only
                    else _json_state_from_futures_row(p)
                )
                retry_state.update(trade_wal)
                failed_position_updates[sym] = retry_state
                continue
            booked_state = None
            if not sim_only:
                booked_state = _failed_futures_state(p)
                booked_state.update({
                    "claim_release_pending": True,
                    "accounting_already_booked": True,
                    "accounting_booked_exchange_order_id": exchange_order_id,
                })
                if not manual_state.update_many(
                    sym, booked_state, expected_row=_failed_futures_state(p),
                ):
                    failed_syms.append(sym)
                    failed_position_updates[sym] = booked_state
                    log("error",
                        f"{sym}: booked-close marker persistence failed - "
                        f"claim/state KEPT for review")
                    continue
            if not _cleanup_futures_state_then_claim(
                    sym,
                    p,
                    retry_state=booked_state or _json_state_from_futures_row(p),
            ):
                continue

            closed += 1
            total_pnl += pnl_usdt
            log("win",
                f"Closed {sym} ({pos_type}): {pnl_usdt:+.2f} USDT ({price_move:+.2f}%)")
        except Exception as e:
            failed_syms.append(sym)
            log("error", f"Close {sym} failed: {e}")
        finally:
            if _cl_ctx is not None:
                try:
                    _cl_ctx.__exit__(None, None, None)
                except Exception:
                    pass
                _cl_ctx = None

    # Clean trades.json  but ONLY for positions we actually closed.
    # Wiping the whole file when some closes failed would mean those
    # positions stay open on the exchange while the bot loses all memory
    # of them  permanent orphans.
    state_cleanup_failed = False
    try:
        from contextlib import ExitStack

        with ExitStack() as held_locks:
            if authorized_inventory is not None:
                for symbol in sorted(symbols_to_close.keys() - skip_state_cleanup):
                    if held_locks.enter_context(_close_lock(symbol, timeout=2.0, bot_name=bot_name)) is not True:
                        skip_state_cleanup.add(symbol)
                        if symbol not in failed_syms:
                            failed_syms.append(symbol)
            latest = _read_close_json_positions(trades_file)
            remaining = dict(latest)
            missing = object()
            for symbol, position in symbols_to_close.items():
                if symbol in skip_state_cleanup:
                    continue
                expected = target_generations[symbol]
                current = remaining.get(symbol)
                same = (
                    isinstance(current, dict)
                    and (_same_close_opening(current, expected)
                         or current == confirmed_close_snapshots.get(symbol))
                )
                if symbol not in failed_syms:
                    if same:
                        remaining.pop(symbol, None)
                    continue
                candidate = failed_position_updates.get(symbol)
                if candidate is None:
                    if current is None and not expected:
                        remaining[symbol] = _json_state_from_futures_row(position)
                    continue
                if current is None:
                    if not expected:
                        if (authorized_inventory is not None
                                and not dashboard_matches_approved_opening(symbol, position)):
                            continue
                        reconstructed = _json_state_from_futures_row(position)
                        if candidate is not None:
                            reconstructed.update(candidate)
                        remaining[symbol] = reconstructed
                    continue
                if candidate is None:
                    continue
                if not same:
                    continue  # A successor generation is never this close's cleanup target.
                merged = dict(current)
                for key, value in candidate.items():
                    before = expected.get(key, missing)
                    now = current.get(key, missing)
                    if value != before and (now == before or now == value):
                        merged[key] = value
                remaining[symbol] = merged
            if remaining != latest and not _atomic_save_json_confirmed(trades_file, remaining):
                state_cleanup_failed = True
                log("error", "State cleanup write failed - stale positions may remain")
        if failed_syms:
            log("warn",
                f" Kept {len(failed_syms)} position(s) in state due to "
                f"close failures: {', '.join(failed_syms)}  manual review needed")
    except Exception as e:
        state_cleanup_failed = True
        log("error", f"State cleanup write raised: {e}")

    sev = "warn" if state_cleanup_failed or "Emergency" in reason else "system"
    log(sev,
        f" {closed} position(s) closed  Total realized: {total_pnl:+.2f} USDT")
    if state_cleanup_failed and not failed_syms:
        failed_syms.append("state_file")
    return {"closed": closed, "failed": list(failed_syms), "total_pnl": total_pnl}


#  Spot  direct close (fallback when bot's own handler couldn't) 

def direct_close_remaining_spot(
    bot_name: str,
    log,
    sim_only: bool,
    reason: str = "Manual Stop",
    *,
    authorized_inventory: frozenset[tuple[str, tuple]] | None = None,
) -> dict:
    """Run the spot fallback close and release its one-shot client."""
    owned_exchanges: list = []
    try:
        return _direct_close_remaining_spot(
            bot_name,
            log,
            sim_only,
            reason=reason,
            _owned_exchanges=owned_exchanges,
            authorized_inventory=authorized_inventory,
        )
    finally:
        for exchange in owned_exchanges:
            _close_exchange_quietly(exchange)


def _direct_close_remaining_spot(
    bot_name: str,
    log,
    sim_only: bool,
    reason: str = "Manual Stop",
    *,
    _owned_exchanges: list,
    authorized_inventory: frozenset[tuple[str, tuple]] | None = None,
) -> dict:
    """Spot equivalent of :func:`direct_close_remaining_futures`.

    Anything still in ``{log_dir}/trades.json`` after a graceful shutdown
    is closed here and persisted to the DB. Same SIM/LIVE code path.
    """
    try:
        trades_file = _state_path_for_mode(bot_name, sim_only)
    except Exception as e:
        log("error", str(e))
        return {"closed": 0, "failed": ["state_path"], "total_pnl": 0.0}
    try:
        from core.database import save_trade_db, remove_open_position  # type: ignore
    except Exception as e:
        log("error", f"DB import failed: {e}")
        return {"closed": 0, "failed": ["db_import"], "total_pnl": 0.0}

    try:
        json_trades = _read_close_json_positions(trades_file)
        if authorized_inventory is not None and not _close_inventory(json_trades, []) <= authorized_inventory:
            log("error", "Spot inventory changed after close confirmation")
            return {"closed": 0, "failed": ["position_inventory"], "total_pnl": 0.0}
    except Exception as e:
        log("error", f"Spot state read failed: {e}")
        return {"closed": 0, "failed": ["state_file"], "total_pnl": 0.0}


    if not json_trades:
        return {"closed": 0, "failed": [], "total_pnl": 0.0}

    ex = None
    exchange_attempted = False

    closed = 0
    total_pnl = 0.0
    failed_syms: list = []
    failed_position_updates: dict = {}

    try:
        from core.symbol_locks import close_lock as _close_lock_spot
        if not callable(_close_lock_spot):
            raise TypeError("position lock is not callable")
    except Exception as e:
        log("error", f"Close lock unavailable: {e}")
        return {"closed": 0, "failed": ["close_lock"], "total_pnl": 0.0}

    from bot_utils.trade_state import same_position_generation
    from bot_utils.state_persist import _normalized_entry_id_or_none

    def release_spot_claim(symbol, row):
        entry_id = _normalized_entry_id_or_none(row.get("entry_id"))
        if entry_id is None:
            expected = dict(row, position_type=row.get("position_type") or "SPOT")
            return remove_open_position(bot_name, symbol, expected_legacy_row=expected)
        claim_guard = {"expected_buy_time": row["buy_time"]} if _valid_buy_time(row.get("buy_time")) else {}
        return remove_open_position(bot_name, symbol, expected_entry_id=entry_id, **claim_guard)

    verified_cleanup_rows = {}
    for sym, d in list(json_trades.items()):
        _cl_ctx_s = _close_lock_spot(sym, timeout=2.0, bot_name=bot_name)
        if not _cl_ctx_s.__enter__():
            log("warn", f"{sym}: close skipped  lock held by another process")
            failed_syms.append(sym)
            _cl_ctx_s.__exit__(None, None, None)
            continue
        try:
            current = _read_close_json_positions(trades_file).get(sym)
            if not isinstance(current, dict) or not _same_close_opening(current, d):
                failed_syms.append(sym)
                log("error", f"{sym}: close generation changed while waiting for the lock")
                continue
            if authorized_inventory is not None and not _close_inventory({sym: current}, []) <= authorized_inventory:
                failed_syms.append(sym)
                log("error", f"{sym}: current close generation was not confirmed")
                continue
            d = dict(current)
            json_trades[sym] = d
            verified_cleanup_rows[sym] = dict(d)
            if (not sim_only
                    and d.get("claim_release_pending")
                    and d.get("accounting_already_booked")):
                try:
                    if release_spot_claim(sym, d) is not True:
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(d)
                        log("error",
                            f"{sym}: claim release still pending - state kept")
                        continue
                except Exception as e:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(d)
                    log("error", f"{sym}: claim release retry raised: {e}")
                    continue
                closed += 1
                log("win", f"{sym}: claim cleanup completed")
                continue

            # Accept legacy ("buy") or StateManager ("buy_price").
            buy_raw = _state_value_prefer_key(d, "buy_price", "buy")
            if not sim_only and (d.get("entry_price_unverified") or d.get("entry_basis_pending_closes")):
                from types import SimpleNamespace
                from bot_utils.spot_exits import (
                    recover_spot_entry_basis, _stage_spot_entry_basis_closes_locked,
                )
                if ex is None and not exchange_attempted:
                    exchange_attempted = True
                    try:
                        from config.exchange_config import get_spot_exchange_connection
                        ex = get_spot_exchange_connection()
                        _owned_exchanges.append(ex)
                    except Exception:
                        ex = None
                basis_state = _LauncherEntryBasisState(trades_file, json_trades, bot_name)
                owner = SimpleNamespace(ex=ex, state=basis_state, BOT_NAME=bot_name)
                if ex is not None:
                    recover_spot_entry_basis(owner, sym, d, already_locked=True)
                current_basis = basis_state.get(sym)
                if not isinstance(current_basis, dict) or not same_position_generation(current_basis, d):
                    failed_syms.append(sym)
                    continue
                basis_snapshot = dict(current_basis)
                d.clear()
                d.update(basis_snapshot)
                if d.get("claim_registry_pending") and basis_state.update_many(sym, {}, expected_row=d) is not True:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(basis_state.get(sym) or d)
                    continue
                if not d.get("entry_price_unverified"):
                    stage_ok = _stage_spot_entry_basis_closes_locked(basis_state, sym, d, bot_name)
                    current_basis = basis_state.get(sym)
                    if not isinstance(current_basis, dict) or not same_position_generation(current_basis, d):
                        failed_syms.append(sym)
                        continue
                    basis_snapshot = dict(current_basis)
                    d.clear()
                    d.update(basis_snapshot)
                    if stage_ok is not True or d.get("claim_registry_pending"):
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(d)
                        continue
                if d.get("entry_price_unverified") and d.get("accounting_pending"):
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(d)
                    continue
                buy_raw = d.get("buy", d.get("buy_price"))
            buy_price = _positive_finite(buy_raw)
            margin = _positive_finite(d.get("invested_usdt"))
            if margin is None and d.get("accounting_pending"):
                margin = _positive_finite(d.get("accounting_pending_invested_usdt"))
            amount = _positive_finite(d.get("amount"))
            if buy_price is None or margin is None:
                log("error",
                    f"{sym}: close skipped - invalid cost basis "
                    f"(buy={buy_raw!r}, "
                    f"invested={d.get('invested_usdt')!r})")
                failed_syms.append(sym)
                failed_position_updates[sym] = dict(d)
                continue
            if amount is None:
                log("error",
                    f"{sym}: close skipped - invalid amount "
                    f"({d.get('amount')!r}). Position KEPT.")
                failed_syms.append(sym)
                failed_position_updates[sym] = dict(d)
                continue
            if not sim_only and d.get("entry_price_unverified"):
                from bot_utils.spot_exits import spot_entry_close_amount
                amount = spot_entry_close_amount(d)
                if amount <= 0 or d.get("entry_basis_remaining_amount") == 0:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(d)
                    continue

            pending_partials = _pending_accounting_items_fail_closed(
                d.get("accounting_pending_partials")
            )
            if d.get("entry_price_unverified") and pending_partials:
                failed_syms.append(sym)
                failed_position_updates[sym] = dict(d)
                continue
            if pending_partials:
                remaining_pending = []
                for item in pending_partials:
                    bound_item = _validated_launcher_pending_partial(
                        item, parent=d, symbol=sym, bot_name=bot_name,
                        sim_only=sim_only, is_futures=False,
                    )
                    retry_item = (
                        _normalized_spot_pending_trade(
                            bound_item, sim_only=sim_only,
                        ) if bound_item is not None else None
                    )
                    if retry_item is None:
                        log("error",
                            f"{sym}: pending partial accounting skipped - "
                            f"invalid pending values")
                        remaining_pending.append(item)
                        continue
                    retry_item.setdefault("mode_is_sim", sim_only)
                    try:
                        ok = save_trade_db(**retry_item) is True
                    except Exception as e:
                        ok = False
                        log("error", f"{sym}: pending partial DB retry raised: {e}")
                    if not ok:
                        remaining_pending.append(item)
                if remaining_pending:
                    keep = dict(d)
                    keep["accounting_pending_partials"] = remaining_pending
                    failed_syms.append(sym)
                    failed_position_updates[sym] = keep
                    continue
                d = dict(d)
                d["accounting_pending_partials"] = []

            if (d.get("entry_basis_pending_closes") and not d.get("entry_price_unverified")
                    and not d.get("accounting_pending")
                    and d.get("entry_basis_remaining_amount") == 0):
                kept = _persist_launcher_spot_exit_fields(
                    trades_file, json_trades, sym, d,
                    {"accounting_already_booked": True, "accounting_pending_partials": []})
                if kept is None or (not sim_only and release_spot_claim(sym, kept) is not True):
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(kept or d)
                    continue
                closed += 1
                continue

            if d.get("accounting_pending"):
                if validated_close_accounting_mode_or_none(d, sim_only) is None:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(d)
                    log("error",
                        f"{sym}: pending full accounting skipped - "
                        "mode conflicts with runtime")
                    continue
                pending_sell_time = (
                    d.get("accounting_pending_sell_time") or _utc_now_str()
                )
                pending_buy_time = d.get("buy_time") or pending_sell_time
                d = dict(d)
                d["buy_time"] = pending_buy_time
                d["accounting_pending_sell_time"] = pending_sell_time
                pending_sell = _positive_finite(
                    d.get("accounting_pending_sell_price"))
                pending_pct = _finite_float(
                    d.get("accounting_pending_profit_pct"))
                pending_pnl = _finite_float(
                    d.get("accounting_pending_profit_usdt"))
                pending_fees = (_non_negative_finite if sim_only else _finite_float)(
                    d.get("accounting_pending_fees_usdt", 0.0))
                if (pending_sell is None
                        or pending_pct is None or pending_pnl is None
                        or pending_fees is None):
                    log("error",
                        f"{sym}: pending accounting skipped - invalid pending "
                        f"values")
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(d)
                    continue
                pending_kwargs = dict(
                    bot_name=bot_name, symbol=sym,
                    buy_price=buy_price,
                    sell_price=pending_sell,
                    buy_time=pending_buy_time,
                    sell_time=pending_sell_time,
                    profit_pct=pending_pct,
                    profit_usdt=pending_pnl,
                    invested_usdt=margin,
                    reason=d.get("accounting_pending_reason") or reason,
                    is_futures=False,
                    fees_usdt=pending_fees,
                    exchange_order_id=d.get(
                        "accounting_pending_exchange_order_id"
                    ),
                    entry_id=d.get("entry_id"),
                    mode_is_sim=sim_only,
                )
                try:
                    saved_ok = save_trade_db(**pending_kwargs) is True
                except Exception as e:
                    saved_ok = False
                    log("error", f"{sym}: pending full DB retry raised: {e}")
                if not saved_ok:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(d)
                    continue
                try:
                    if not sim_only and release_spot_claim(sym, d) is not True:
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(d)
                        log("error",
                            f"{sym}: claim release failed - state kept for review")
                        continue
                except Exception as e:
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(d)
                    log("error", f"{sym}: claim release raised: {e}")
                    continue
                closed += 1
                total_pnl += pending_kwargs["profit_usdt"]
                log("win",
                    f"Closed {sym}: {pending_kwargs['profit_usdt']:+.2f} USDT "
                    f"({pending_kwargs['profit_pct']:+.2f}%)")
                continue

            if not sim_only and ex is None and not exchange_attempted:
                exchange_attempted = True
                try:
                    from config.exchange_config import (  # type: ignore
                        get_spot_exchange_connection,
                    )

                    ex = get_spot_exchange_connection()
                    _owned_exchanges.append(ex)
                except Exception as e:
                    log(
                        "warn",
                        f"Exchange unreachable - using stored values: {e}",
                    )
            if not sim_only and ex is None:
                log("error",
                    f"{sym}: LIVE sell skipped - exchange unavailable. "
                    f"Position KEPT; sell manually if needed.")
                failed_syms.append(sym)
                continue
            if not sim_only and amount <= 0:
                log("error",
                    f"{sym}: LIVE sell skipped - amount unknown (0). "
                    f"Position KEPT; sell manually if needed.")
                failed_syms.append(sym)
                continue

            try:
                stored_price = (
                    _positive_finite(d.get("last_price"))
                    or _positive_finite(d.get("current_price"))
                    or 0.0
                )
            except (TypeError, ValueError):
                stored_price = 0.0
            if stored_price <= 0 and sim_only:
                try:
                    stored_price = (
                        _positive_finite(d.get("highest"))
                        or _positive_finite(d.get("highest_price"))
                        or 0.0
                    )
                except (TypeError, ValueError):
                    stored_price = 0.0
            curr = stored_price if stored_price > 0 else buy_price
            if ex is not None:
                try:
                    t = _fetch_launcher_ticker_budgeted(
                        ex,
                        f"{sym}/USDT",
                        endpoint="launcher_spot_close_price_ticker",
                        critical=True,
                    )
                    if t is not None:
                        fresh = _ticker_last_close_price(t)
                        if fresh is not None:
                            curr = fresh
                except Exception:
                    pass

            profit_pct  = ((curr - buy_price) / buy_price * 100) if buy_price > 0 else 0.0
            # Taker fee on entry AND exit (mirrors the bot logic)
            taker_fee   = 0.001   # Spot: 0.1% per side (standard taker)
            partial_sold = bool(d.get("partial_sold"))
            initial_entry_fee = _non_negative_finite(d.get(
                "initial_entry_fee",
                0.0 if partial_sold else d.get(
                    "fees_paid", margin * taker_fee
                ),
            )) or 0.0
            original_amount = _positive_finite(d.get("original_amount"))
            if original_amount is None and not partial_sold:
                original_amount = amount
            try:
                from bot_utils import safe_proportional_fee
                entry_fee = safe_proportional_fee(
                    initial_entry_fee,
                    amount,
                    original_amount,
                    partial_sold=partial_sold,
                )
            except Exception:
                entry_fee = initial_entry_fee if not partial_sold else 0.0
            exit_fee = (
                amount * curr * taker_fee
                if amount > 0 and curr > 0 else margin * taker_fee
            )
            profit_usdt = round(
                amount * (curr - buy_price) - entry_fee - exit_fee, 2
            ) if amount > 0 and buy_price > 0 else (
                round(margin * (profit_pct / 100) - entry_fee - exit_fee, 2)
                if margin > 0 else 0.0
            )

            # LIVE: market-sell the holding
            fill_price = curr        # default if order doesn't return fill
            close_fee  = 0.0
            partial_live_fill = False
            requested_amount = amount
            filled_amount = amount
            exchange_order_id = None
            if not sim_only and ex is not None and amount > 0:
                from bot_utils import spot_market_sell_safe
                from bot_utils.spot_exits import (
                    SpotSellOutcomeUnknown,
                    normalize_spot_order_status,
                    recover_spot_sell_by_client_id,
                    spot_sell_requires_terminal_recovery,
                    has_pending_spot_exit_for_other_leg,
                )
                try:
                    # Use the precision/lot-size-aware wrapper the BOT uses
                    # (spot_market_sell_safe) instead of a raw market sell:
                    # a raw create_market_sell_order rejects coins with batch
                    # lot sizes > 1 (many meme-coin listings). The wrapper
                    # rounds + retries across lot steps; on a genuine failure
                    # it still raises, so the except below keeps the position
                    # in state.
                    from bot_utils.order_utils import order_id_text_or_none
                    if has_pending_spot_exit_for_other_leg(d, "launcher"):
                        log("error", f"[LIVE] {sym}: another sell intent is pending - position KEPT")
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(d)
                        continue
                    persisted_client_order_id = order_id_text_or_none(
                        d.get("launcher_exit_client_order_id")
                    )
                    persisted_client_order_id_valid = bool(
                        persisted_client_order_id
                        and persisted_client_order_id.isascii()
                        and len(persisted_client_order_id) <= 32
                    )
                    if (d.get("launcher_exit_outcome_uncertain")
                            and not persisted_client_order_id_valid):
                        log("error",
                            f"[LIVE] {sym}: sell outcome barrier has no valid "
                            f"clientOrderId - position KEPT for manual recovery")
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(d)
                        continue
                    client_order_id = _launcher_spot_exit_client_order_id(
                        d, sym, bot_name
                    )
                    if d.get("launcher_exit_client_order_id") != client_order_id:
                        persisted = _persist_launcher_spot_exit_fields(
                            trades_file, json_trades, sym, d, {
                                "launcher_exit_client_order_id": client_order_id,
                                "launcher_exit_outcome_uncertain": False,
                            }
                        )
                        if persisted is None:
                            log("error",
                                f"[LIVE] {sym}: cannot persist sell intent - "
                                f"position KEPT")
                            failed_syms.append(sym)
                            failed_position_updates[sym] = json_trades[sym]
                            continue
                        d = persisted

                    order = None
                    if (
                        (
                            persisted_client_order_id_valid
                            and persisted_client_order_id == client_order_id
                        )
                        or d.get("launcher_exit_outcome_uncertain")
                    ):
                        try:
                            order = recover_spot_sell_by_client_id(
                                ex, f"{sym}/USDT", client_order_id,
                                expected_amount=requested_amount,
                                require_price=True,
                            )
                            if order is None:
                                log("error", f"[LIVE] {sym}: durable sell intent not found - retry blocked")
                                failed_syms.append(sym)
                                failed_position_updates[sym] = dict(d)
                                continue
                        except Exception as recovery_error:
                            log("error",
                                f"[LIVE] {sym}: sell outcome still unknown "
                                f"(clientOrderId={client_order_id}): "
                                f"{recovery_error}")
                            failed_syms.append(sym)
                            failed_position_updates[sym] = dict(d)
                            continue
                    if order is None:
                        order, _sold = spot_market_sell_safe(
                            ex, f"{sym}/USDT", amount,
                            client_order_id=client_order_id,
                        )
                    else:
                        _sold = amount
                    raw_status = (
                        order.get("status") if isinstance(order, dict) else None
                    )
                    normalized_status = normalize_spot_order_status(raw_status)
                    if spot_sell_requires_terminal_recovery(
                        order, requested_amount
                    ):
                        persisted = _persist_launcher_spot_exit_fields(
                            trades_file, json_trades, sym, d,
                            {"launcher_exit_outcome_uncertain": True},
                        )
                        if persisted is not None:
                            d = persisted
                        log("error",
                            f"[LIVE] {sym}: sell still "
                            f"{normalized_status or 'unresolved'} - "
                            f"terminal recovery deferred")
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(
                            d if persisted is not None else json_trades[sym]
                        )
                        continue
                    filled_amount = _filled_base_amount(order, _sold, amount)
                    # Phantom-fill guard, same as the bot's own exit paths.
                    # spot_market_sell_safe returns the order the instant it's
                    # accepted; MEXC can hand back a status=new/filled=0 order
                    # that never executed. On non-fill: keep the position and
                    # tell the user to sell manually, rather than booking a
                    # phantom sell while the coins stay in the wallet.
                    from bot_utils.order_utils import (
                        order_has_proven_zero_fill,
                        order_has_unquantified_fill_notional,
                        order_was_filled,
                    )
                    unquantified_fill = order_has_unquantified_fill_notional(order)
                    if (
                        unquantified_fill
                        or not order_was_filled(order, filled_amount)
                    ):
                        _st = order.get("status") if isinstance(order, dict) else "?"
                        normalized_status = (
                            _st.strip().lower() if isinstance(_st, str) else ""
                        )
                        if (
                            normalized_status in {
                            "canceled", "cancelled", "rejected", "expired",
                            }
                            and order_has_proven_zero_fill(order)
                        ):
                            updates = {
                                "launcher_exit_client_order_id": None,
                                "launcher_exit_outcome_uncertain": False,
                            }
                        else:
                            updates = {
                                "launcher_exit_outcome_uncertain": True,
                            }
                        persisted = _persist_launcher_spot_exit_fields(
                            trades_file, json_trades, sym, d, updates
                        )
                        if persisted is not None:
                            d = persisted
                        log("error",
                            f"[LIVE] {sym}: sell did NOT fill (status={_st})  "
                            f"position KEPT, sell manually on the exchange!")
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(
                            d if persisted is not None else json_trades[sym]
                        )
                        continue
                    # Capture real fill price + fee from the order response.
                    # Emergency closes often run during volatility where
                    # slippage is largest and the difference matters most
                    # for the DB row to be useful for performance analysis.
                    from bot_utils.order_utils import extract_fill_price
                    proven_fill_price = _positive_finite(extract_fill_price(order, 0.0))
                    if proven_fill_price is None:
                        persisted = _persist_launcher_spot_exit_fields(
                            trades_file, json_trades, sym, d,
                            {"launcher_exit_outcome_uncertain": True})
                        if persisted is not None:
                            d = persisted
                        log("error", f"[LIVE] {sym}: sell price unproven - accounting and retry deferred")
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(
                            d if persisted is not None else json_trades[sym])
                        continue
                    fill_price = proven_fill_price
                    if isinstance(order, dict):
                        from bot_utils.order_utils import order_id_text_or_none
                        exchange_order_id = (
                            order_id_text_or_none(order.get("id"))
                            or order_id_text_or_none(order.get("orderId"))
                        )
                        close_fee = _verified_launcher_spot_fee(
                            ex, order, sym, fill_price, filled_amount)
                        if close_fee is None:
                            persisted = _persist_launcher_spot_exit_fields(
                                trades_file, json_trades, sym, d,
                                {"launcher_exit_outcome_uncertain": True})
                            failed_syms.append(sym)
                            failed_position_updates[sym] = dict(persisted or d)
                            log("error", f"[LIVE] {sym}: observed fee currency cannot be priced; same-order recovery retained")
                            continue
                    if d.get("entry_price_unverified"):
                        from bot_utils.spot_exits import defer_spot_close_for_entry_basis
                        basis_state = _LauncherEntryBasisState(trades_file, json_trades, bot_name)
                        defer_spot_close_for_entry_basis(
                            basis_state, sym, d, leg="launcher", order=order,
                            filled=filled_amount, price=fill_price, fee=close_fee,
                            reason="Launcher Close")
                        failed_syms.append(sym)
                        from bot_utils.trade_state import same_position_generation
                        durable_basis = basis_state.get(sym)
                        if isinstance(durable_basis, dict) and same_position_generation(durable_basis, d):
                            failed_position_updates[sym] = dict(durable_basis)
                        continue
                    # Recompute PnL with real fill + real fee
                    residual_amount = max(0.0, requested_amount - filled_amount)
                    if residual_amount * fill_price > _LIVE_RESIDUAL_DUST_USDT:
                        partial_live_fill = True
                    if partial_live_fill:
                        sold_ratio = filled_amount / requested_amount if requested_amount > 0 else 0.0
                        margin = margin * sold_ratio
                        entry_fee = entry_fee * sold_ratio
                        amount = filled_amount
                    real_pct = ((fill_price - buy_price) / buy_price * 100
                                if buy_price > 0 else 0.0)
                    profit_pct = real_pct
                    profit_usdt = round(
                        filled_amount * (fill_price - buy_price) - entry_fee - close_fee, 2
                    )
                    log("win",
                        f"[LIVE] Sold {sym} @ {fill_price:.6f} "
                        f"(fee {close_fee:.4f})  {profit_usdt:+.2f} USDT")
                except SpotSellOutcomeUnknown as e:
                    persisted = _persist_launcher_spot_exit_fields(
                        trades_file, json_trades, sym, d,
                        {"launcher_exit_outcome_uncertain": True},
                    )
                    if persisted is not None:
                        d = persisted
                    log("error", f"[LIVE] {sym}: {e} - recovery deferred")
                    failed_syms.append(sym)
                    failed_position_updates[sym] = dict(
                        d if persisted is not None else json_trades[sym]
                    )
                    continue
                except Exception as e:
                    try:
                        from bot_utils.spot_exits import InsufficientSellBalance
                    except Exception:
                        InsufficientSellBalance = ()  # type: ignore
                    if InsufficientSellBalance and isinstance(e, InsufficientSellBalance):
                        # Free coins may all be locked. Neither this rejection
                        # nor the current ticker proves a historical close.
                        log("warn",
                            f"[LIVE] {sym}: sell unavailable ({e}); state/claim "
                            "KEPT for total-balance and fill reconciliation")
                        failed_syms.append(sym)
                        failed_position_updates[sym] = dict(d)
                        continue
                    else:
                        log("error",
                            f"[LIVE] {sym}: sell FAILED: {e}  sell manually!")
                        failed_syms.append(sym)
                        continue

            buy_time = d.get("buy_time") or _utc_now_str()
            sell_time = _utc_now_str()
            d = dict(d)
            d["buy_time"] = buy_time
            trade_kwargs = dict(
                bot_name=bot_name, symbol=sym,
                buy_price=buy_price, sell_price=fill_price,
                buy_time=buy_time, sell_time=sell_time,
                profit_pct=profit_pct, profit_usdt=profit_usdt,
                invested_usdt=margin,
                reason=(f"{reason} (partial fill)"
                        if partial_live_fill else reason),
                is_futures=False,
                is_partial=partial_live_fill,
                fees_usdt=entry_fee + (close_fee if not sim_only and amount > 0 else exit_fee),
                exchange_order_id=exchange_order_id,
                entry_id=d.get("entry_id"),
                mode_is_sim=sim_only,
            )
            try:
                saved_ok = save_trade_db(**trade_kwargs)
            except Exception as e:
                saved_ok = False
                log("error", f"{sym}: DB trade save raised after sell: {e}")
            if saved_ok is not True:
                log("error",
                    f"{sym}: DB trade save failed - state/claim KEPT for review")
                if partial_live_fill:
                    residual = dict(d)
                    residual["launcher_exit_client_order_id"] = None
                    residual["launcher_exit_outcome_uncertain"] = False
                    residual["amount"] = max(
                        0.0, (_positive_finite(d.get("amount")) or 0.0) - amount)
                    residual["invested_usdt"] = max(
                        0.0, (_positive_finite(d.get("invested_usdt")) or 0.0) - margin)
                    residual["fees_paid"] = (
                        (_non_negative_finite(d.get("fees_paid")) or 0.0)
                        + close_fee
                    )
                    pending = list(residual.get("accounting_pending_partials") or [])
                    pending.append(trade_kwargs)
                    residual["accounting_pending_partials"] = pending
                    failed_position_updates[sym] = residual
                elif not sim_only and amount > 0:
                    residual = dict(d)
                    residual.update({
                        "accounting_pending": True,
                        "accounting_pending_reason": reason,
                        "accounting_pending_sell_price": fill_price,
                        "accounting_pending_sell_time": sell_time,
                        "accounting_pending_profit_pct": profit_pct,
                        "accounting_pending_profit_usdt": profit_usdt,
                        "accounting_pending_fees_usdt": trade_kwargs["fees_usdt"],
                        "accounting_pending_exchange_order_id": (
                            exchange_order_id
                        ),
                    })
                    failed_position_updates[sym] = residual
                failed_syms.append(sym)
                continue
            if partial_live_fill:
                residual = dict(d)
                residual["launcher_exit_client_order_id"] = None
                residual["launcher_exit_outcome_uncertain"] = False
                residual["amount"] = max(
                    0.0, (_positive_finite(d.get("amount")) or 0.0) - amount)
                residual["invested_usdt"] = max(
                    0.0, (_positive_finite(d.get("invested_usdt")) or 0.0) - margin)
                residual["fees_paid"] = (
                    (_non_negative_finite(d.get("fees_paid")) or 0.0)
                    + close_fee
                )
                residual["last_partial_fill_reason"] = reason
                failed_position_updates[sym] = residual
                failed_syms.append(sym)
                total_pnl += profit_usdt
                log("warn",
                    f"{sym}: partial fill booked; residual position kept in state")
                continue
            booked_state = None
            if not sim_only:
                fields = {"accounting_already_booked": True, "claim_release_pending": True}
                booked_state = _persist_launcher_spot_exit_fields(trades_file, json_trades, sym, d, fields)
                if booked_state is None:
                    log("error",
                        f"{sym}: booked-close marker persistence failed - "
                        f"claim/state KEPT for review")
                    failed_syms.append(sym)
                    failed_position_updates[sym] = {**d, **fields}
                    continue
            try:
                # Release the shared multi-bot claim (launcher closes outside
                # TradeState  must clear bot_open_positions itself).
                if not sim_only and release_spot_claim(sym, booked_state) is not True:
                    log("error",
                        f"{sym}: claim release failed - state kept for review")
                    failed_syms.append(sym)
                    failed_position_updates[sym] = booked_state
                    continue
            except Exception as e:
                log("error", f"{sym}: claim release raised: {e}")
                failed_syms.append(sym)
                failed_position_updates[sym] = booked_state
                continue
            closed += 1
            total_pnl += profit_usdt
            log("win",
                f"Closed {sym}: {profit_usdt:+.2f} USDT ({profit_pct:+.2f}%)")
        except Exception as e:
            failed_syms.append(sym)
            log("error", f"Close {sym} failed: {e}")
        finally:
            if _cl_ctx_s is not None:
                try:
                    _cl_ctx_s.__exit__(None, None, None)
                except Exception:
                    pass
                _cl_ctx_s = None

    # Merge only this close's generations into a newly read inventory.
    state_cleanup_failed = False
    try:
        from contextlib import ExitStack

        with ExitStack() as held_locks:
            locked_rows = {}
            for sym in sorted(verified_cleanup_rows):
                if sym in failed_syms and sym not in failed_position_updates:
                    continue
                if held_locks.enter_context(_close_lock_spot(sym, timeout=2.0, bot_name=bot_name)) is not True:
                    if sym not in failed_syms:
                        failed_syms.append(sym)
                    continue
                locked_rows[sym] = verified_cleanup_rows[sym]
            latest = _read_close_json_positions(trades_file)
            remaining = dict(latest)
            missing = object()
            for sym, expected in locked_rows.items():
                current = remaining.get(sym)
                if current is None:
                    continue
                if not _same_close_opening(current, expected):
                    if sym not in failed_syms:
                        failed_syms.append(sym)
                    continue
                if sym not in failed_syms:
                    remaining.pop(sym)
                    continue
                candidate = failed_position_updates.get(sym)
                if candidate is None:
                    continue
                merged = dict(current)
                for key, value in candidate.items():
                    before = expected.get(key, missing)
                    now = current.get(key, missing)
                    if value != before and (now == before or now == value):
                        merged[key] = value
                remaining[sym] = merged
            if remaining != latest and not _atomic_save_json_confirmed(trades_file, remaining):
                state_cleanup_failed = True
                log("error", "State cleanup write failed - stale positions may remain")
        if failed_syms:
            log("warn",
                f" Kept {len(failed_syms)} position(s) in state due to "
                f"close failures: {', '.join(failed_syms)}  manual review needed")
    except Exception as e:
        state_cleanup_failed = True
        log("error", f"State cleanup write raised: {e}")

    sev = "warn" if state_cleanup_failed or "Emergency" in reason else "system"
    log(sev,
        f" {closed} position(s) closed  Total realized: {total_pnl:+.2f} USDT")
    if state_cleanup_failed and not failed_syms:
        failed_syms.append("state_file")
    return {"closed": closed, "failed": list(failed_syms), "total_pnl": total_pnl}
