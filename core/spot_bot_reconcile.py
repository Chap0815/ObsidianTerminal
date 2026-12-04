"""
core/spot_bot_reconcile.py  Reconciliation logic for SpotBot.

Contains:
  startup_reconciliation(bot)  boot-time exchangestate alignment
  ReconcileMixin  periodic reconcile-thread body

Both compare local trades.json against actual exchange holdings and
handle the four crash/manual-interaction scenarios:
  1. Local has it, exchange doesn't  remove (phantom position)
  2. Local has X, exchange has < X  adjust amount
  3. Local has X, exchange has > X  log warning (manual buy)
  4. SQLite has it, JSON doesn't  rehydrate (ghost recovery)
"""
from __future__ import annotations

import math
import time
from datetime import datetime, timezone

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.balance_resolver import effective_balance
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    order_id_text_or_none,
    strict_order_snapshot_equal,
)
from core.clock import now_utc
from core.constants import SPOT_NON_POSITION_ASSETS

_SPOT_ORPHAN_MAX_USDT = 1_000_000_000.0
_SPOT_ACCOUNTING_RETRY_BASE_SEC = 30.0
_SPOT_ACCOUNTING_RETRY_MAX_SEC = 300.0
_SPOT_BALANCE_METADATA_KEYS = frozenset({
    "info", "free", "used", "total", "timestamp", "datetime",
})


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


def _nonnegative_float_or_none(value) -> float | None:
    parsed = _finite_float_or_none(value)
    return parsed if parsed is not None and parsed >= 0 else None


def _spot_accounting_retry_due(
    row: dict,
    *,
    now_epoch: float | None = None,
) -> bool:
    if not isinstance(row, dict):
        return True
    retry_at = _finite_float_or_none(row.get("accounting_retry_next_at"))
    if retry_at is None:
        return True
    current = _finite_float_or_none(
        time.time() if now_epoch is None else now_epoch
    )
    if current is None:
        return True
    # Persisted deadlines are bounded by the writer's maximum backoff.  A
    # farther future value can only come from clock rollback or corrupt state;
    # never let it suppress idempotent accounting recovery indefinitely.
    if retry_at > current + _SPOT_ACCOUNTING_RETRY_MAX_SEC:
        return True
    return current >= retry_at


def _defer_spot_accounting_retry(bot, sym: str, row: dict) -> float:
    from bot_utils.trade_state import update_many_if_current

    attempts_raw = row.get("accounting_retry_attempts", 0)
    try:
        attempts = max(0, int(attempts_raw)) + 1
    except (TypeError, ValueError, OverflowError):
        attempts = 1
    delay = min(
        _SPOT_ACCOUNTING_RETRY_MAX_SEC,
        _SPOT_ACCOUNTING_RETRY_BASE_SEC * (2 ** min(attempts - 1, 8)),
    )
    retry_at = time.time() + delay
    try:
        update_many_if_current(
            bot.state,
            sym,
            {
                "accounting_retry_attempts": attempts,
                "accounting_retry_next_at": retry_at,
            },
            row,
        )
    except Exception:
        pass
    return delay


def _persist_spot_accounting_replay(
    state, sym: str, row: dict, fields: dict,
) -> bool:
    getter = getattr(state, "get", None)
    if callable(getter):
        from bot_utils.trade_state import (
            same_position_generation,
            update_many_if_current,
        )

        current = getter(sym)
        if not same_position_generation(current, row) and current != row:
            return False
        from trading.original_spot_state_capture import invoke_original_spot_state_replay_update
        if not invoke_original_spot_state_replay_update(update_many_if_current, state, sym, fields, row):
            return False
        current = getter(sym)
        if not same_position_generation(current, row) and current != {
            **row,
            **fields,
        }:
            return False
        return isinstance(current, dict) and all(
            key in current and current[key] == value
            for key, value in fields.items()
        )
    result = state.update_many(sym, fields)
    return result is None or result is True


def _is_true_bool(value) -> bool:
    return value is True


def _spot_balance_payload_unclear(info: dict) -> bool:
    if not isinstance(info, dict):
        return False
    for key in ("total", "free", "used"):
        raw = info.get(key)
        if raw is None:
            continue
        if isinstance(raw, bool):
            return True
        try:
            parsed = float(raw)
        except (TypeError, ValueError, OverflowError):
            return True
        if not math.isfinite(parsed) or parsed < 0:
            return True
    return False


def _spot_balance_snapshot_rows_valid(bal_data) -> bool:
    if not isinstance(bal_data, dict):
        return False
    return all(
        isinstance(symbol, str)
        and bool(symbol.strip())
        and isinstance(balance, dict)
        for symbol, balance in bal_data.items()
        if symbol not in _SPOT_BALANCE_METADATA_KEYS
    )


def _spot_effective_balance(bal_data: dict | None, sym: str) -> float:
    amount = _spot_effective_balance_or_none(bal_data, sym)
    return amount if amount is not None else 0.0


def _spot_effective_balance_or_none(bal_data: dict | None, sym: str) -> float | None:
    if not _spot_balance_snapshot_rows_valid(bal_data):
        return None
    coin_present = sym in bal_data
    coin = bal_data.get(sym) if coin_present else {}
    if not isinstance(coin, dict) or _spot_balance_payload_unclear(coin):
        return None

    maps = {}
    for field in ("free", "used", "total"):
        if field not in bal_data:
            continue
        mapping = bal_data[field]
        if not isinstance(mapping, dict):
            return None
        for asset, raw in mapping.items():
            value = _finite_float_or_none(raw)
            if (
                not isinstance(asset, str) or not asset.strip()
                or value is None or value < 0
            ):
                return None
        maps[field] = mapping

    # An omitted asset proves zero only in a complete, valid wallet view.
    # Empty/partial responses and present-but-incomplete rows remain unknown.
    if not coin_present and all(sym not in mapping for mapping in maps.values()):
        return 0.0 if len(maps) == 3 else None

    info = {}
    for field in ("free", "used", "total"):
        raw_coin = coin.get(field)
        raw_global = maps.get(field, {}).get(sym)
        coin_value = _finite_float_or_none(raw_coin) if raw_coin is not None else None
        global_value = _finite_float_or_none(raw_global) if raw_global is not None else None
        if coin_value is not None and global_value is not None and not math.isclose(
            coin_value, global_value, rel_tol=1e-9, abs_tol=1e-12,
        ):
            return None
        value = coin_value if coin_value is not None else global_value
        if value is not None:
            info[field] = value
    if "total" not in info and not {"free", "used"}.issubset(info):
        return None
    return effective_balance(info)


def _spot_balance_present_or_unclear(bal_data: dict | None, sym: str) -> bool:
    amount = _spot_effective_balance_or_none(bal_data, sym)
    return amount is None or amount > 1e-8


def _spot_state_amount_or_none(row: dict | None) -> float | None:
    if not isinstance(row, dict):
        return None
    return _positive_float_or_none(row.get("amount"))


def _trade_amount(t: dict) -> float:
    amount = _finite_float_or_none(t.get("amount"))
    if amount is None:
        return 0.0
    return amount if amount > 0 else 0.0


def _trade_side(t: dict) -> str:
    info = t.get("info", {}) or {}
    side = t.get("side")
    if not side and isinstance(info, dict):
        side = info.get("side")
    return str(side or "").strip().lower()


def _trade_fee_usdt(t: dict) -> float:
    fee, _known = _trade_fee_usdt_known(t)
    return fee


def _trade_fee_usdt_known(t: dict) -> tuple[float, bool]:
    fee = t.get("fee") or {}
    if not isinstance(fee, dict) or fee.get("cost") is None:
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


def _spot_ticker_price(
    ticker: dict | None,
    expected_symbol: str | None = None,
) -> float:
    if not isinstance(ticker, dict):
        return 0.0
    if (
        expected_symbol is not None
        and not explicit_trade_symbol_matches(ticker, expected_symbol)
    ):
        return 0.0
    for key in ("last", "close"):
        raw = ticker.get(key)
        if isinstance(raw, bool):
            continue
        try:
            price = float(raw)
        except (TypeError, ValueError, OverflowError):
            continue
        if math.isfinite(price) and price > 0:
            return price
    return 0.0


def _estimate_spot_close_fee_usdt(amount: float, close_price: float,
                                  fee_rate: float = 0.001) -> float:
    amt = _finite_float_or_none(amount)
    price = _finite_float_or_none(close_price)
    rate = _finite_float_or_none(fee_rate)
    if amt is None or price is None or rate is None:
        return 0.0
    if not all(v >= 0 for v in (amt, price, rate)):
        return 0.0
    try:
        fee = amt * price * rate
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
        current = now_utc()
        if current.tzinfo is None:
            return None
        milliseconds = int(
            current.astimezone(timezone.utc).timestamp() * 1000
        )
    except (AttributeError, OSError, OverflowError, TypeError, ValueError):
        return None
    return milliseconds + 60_000 if milliseconds > 0 else None


def _spot_consumed_sell_evidence(bot, pair: str, buy_time: str, state_row: dict | None):
    """Campaign-scoped quantities already consumed by DB or durable receipts.

    Synthetic external-partial IDs cannot identify a venue order; their booking
    time is a conservative cutoff. Ambiguous legacy evidence stays unpriced.
    """
    from core.database import get_connection, metrics_bot_name_for_mode

    mode = getattr(bot, "simulation", None)
    if not isinstance(mode, bool):
        raise ValueError("unknown reconciliation accounting mode")
    row = state_row or {}
    entry_id = row.get("entry_id")
    if entry_id is not None and order_id_text_or_none(entry_id) != entry_id:
        raise ValueError("invalid reconciliation entry identity")
    from trading.spot_acquisition_basis import runtime_entry_marker
    runtime_entry_marker(row,bot_name=bot.BOT_NAME,mode_is_sim=mode)
    db_bot = metrics_bot_name_for_mode(bot.BOT_NAME, mode)
    rows = get_connection().execute(
        """SELECT exchange_order_id, invested_usdt, buy_price, sell_time,sell_price,
                  CASE WHEN spot_acquisition_record_json IS NULL OR length(CAST(spot_acquisition_record_json AS BLOB))<=65536
                  THEN spot_acquisition_record_json ELSE char(0) END AS acquisition_json
           FROM trades WHERE bot_name=? AND symbol=? AND buy_time=?
             AND COALESCE(is_futures,0)=0 AND COALESCE(is_partial,0)=1
             AND COALESCE(entry_id,'')=? ORDER BY id LIMIT 1001""",
        (db_bot, pair.split("/", 1)[0], buy_time, entry_id or ""),
    ).fetchall()
    if len(rows) > 1000:
        raise ValueError("partial accounting evidence exceeds bounded window")
    consumed = {}
    cutoff = 0
    consumed_events = {}

    def add(oid, quantity, sell_time):
        nonlocal cutoff
        oid = order_id_text_or_none(oid)
        quantity = _positive_float_or_none(quantity)
        if quantity is None:
            raise ValueError("partial accounting quantity is unknown")
        if _entry_trade_boundary_ms(sell_time) is None:
            raise ValueError("partial accounting event time is unknown")
        if oid and not oid.startswith("external-partial:"):
            identity = (oid, sell_time)
            previous_event = consumed_events.get(identity)
            if previous_event is not None:
                if not math.isclose(previous_event, quantity, rel_tol=1e-9, abs_tol=1e-12):
                    raise ValueError("partial accounting event quantity conflicts")
                return
            consumed_events[identity] = quantity
            previous = consumed.get(oid, 0.0)
            consumed[oid] = previous + quantity
            if not math.isfinite(consumed[oid]):
                raise ValueError("partial accounting quantity overflow")
        else:
            timestamp = _entry_trade_boundary_ms(sell_time)
            if timestamp is None:
                raise ValueError("partial accounting execution identity is unknown")
            cutoff = max(cutoff, timestamp)

    for item in rows:
        basis = _positive_float_or_none(item["buy_price"])
        invested = _positive_float_or_none(item["invested_usdt"])
        if basis is None or invested is None:
            raise ValueError("partial accounting basis is unknown")
        quantity=invested/basis
        if "spot_acquisition_entry_v1"in row:
            import json
            from trading.spot_acquisition_basis import validate_journal_record
            payload=json.loads(item["acquisition_json"])
            validate_journal_record(payload,bot_name=db_bot,symbol=pair.split("/",1)[0],
                entry_id=entry_id,exchange_order_id=item["exchange_order_id"],mode_is_sim=mode,
                invested_usdt=invested,sell_price=item["sell_price"])
            quantity=float(payload["allocation"]["actual_sold_base"])
        add(item["exchange_order_id"], quantity, item["sell_time"])
    pending = row.get("accounting_pending_partials") or []
    if isinstance(pending, dict):
        pending = [pending]
    if not isinstance(pending, list):
        raise ValueError("partial accounting receipt container is invalid")
    for item in pending:
        if (not isinstance(item, dict) or item.get("entry_id") != entry_id
                or item.get("buy_time") != buy_time
                or item.get("symbol") != pair.split("/", 1)[0]
                or item.get("bot_name") != bot.BOT_NAME
                or item.get("mode_is_sim") is not mode):
            raise ValueError("partial accounting receipt belongs to another campaign")
        basis = _positive_float_or_none(item.get("buy_price"))
        invested = _positive_float_or_none(item.get("invested_usdt"))
        if basis is None or invested is None:
            raise ValueError("partial accounting receipt has no quantity basis")
        quantity=invested/basis
        payload=item.get("spot_acquisition_record")
        if "spot_acquisition_entry_v1"in row:
            from trading.spot_acquisition_basis import validate_journal_record
            validate_journal_record(payload,bot_name=db_bot,symbol=pair.split("/",1)[0],
                entry_id=entry_id,exchange_order_id=item.get("exchange_order_id"),mode_is_sim=mode,
                invested_usdt=invested,sell_price=item.get("sell_price"))
            quantity=float(payload["allocation"]["actual_sold_base"])
        add(item.get("exchange_order_id"), quantity, item.get("sell_time"))
    receipts = row.get("entry_basis_pending_closes") or []
    if not isinstance(receipts, list):
        raise ValueError("entry-basis close receipts are invalid")
    for receipt in receipts:
        if not isinstance(receipt, dict) or receipt.get("entry_id") != entry_id:
            raise ValueError("entry-basis close receipt campaign is invalid")
        add(receipt.get("exchange_order_id"), receipt.get("filled"), receipt.get("sell_time"))
    return consumed, cutoff


def _aggregate_spot_sell_trades(
    bot,
    pair: str,
    target_amount: float,
    buy_time: str,
    state_row: dict | None = None,
) -> tuple[float, float, str]:
    try:
        target = max(0.0, float(target_amount or 0.0))
    except (TypeError, ValueError, OverflowError):
        target = 0.0
    if not math.isfinite(target):
        target = 0.0
    boundary_ms = _entry_trade_boundary_ms(buy_time)
    future_ceiling_ms = _offline_trade_future_ceiling_ms()
    if (
        target <= 0
        or boundary_ms is None
        or future_ceiling_ms is None
        or not hasattr(bot.ex, "fetch_my_trades")
    ):
        return 0.0, 0.0, "unavailable"
    try:
        api_reservation = try_consume_api_call(
            "spot_reconcile_close_fetch_my_trades",
            return_reservation=True,
        )
        if not api_reservation:
            return 0.0, 0.0, "budget_unavailable"
    except Exception:
        return 0.0, 0.0, "budget_unavailable"

    def _record_fetch_error() -> None:
        if not isinstance(api_reservation, ApiCallReservation):
            return
        try:
            record_api_error(
                "spot_reconcile_close_fetch_my_trades",
                api_reservation,
            )
        except Exception:
            pass

    try:
        # The optional observer never opens another request or owns this budget.
        import sys
        from contextvars import ContextVar
        from types import ModuleType
        capture = sys.modules.get("trading.original_spot_recovery_read_capture")
        active = None
        if type(capture) is ModuleType:
            scope = vars(capture).get("_ACTIVE")
            if type(scope) is ContextVar:
                active = scope.get()
        if active is None:
            trades = bot.ex.fetch_my_trades(pair, limit=50)
        else:
            # Resolve the same original SDK method once before observation.
            method = bot.ex.fetch_my_trades
            invoke = None
            try:
                from trading.native_training_qualification import _origin
                candidate, _binding = _origin("trading.original_spot_recovery_read_capture",
                    "invoke_original_spot_recovery_fetch_my_trades")
                if vars(capture).get("invoke_original_spot_recovery_fetch_my_trades") is candidate:
                    invoke = candidate
            except Exception:
                pass
            trades = (method(pair, limit=50) if invoke is None else invoke(
                bot, method, pair=pair, target_amount=target, buy_time=buy_time,
                state_row=state_row, reservation=api_reservation))
    except Exception:
        _record_fetch_error()
        return 0.0, 0.0, "unavailable"
    if not isinstance(trades, list):
        _record_fetch_error()
        return 0.0, 0.0, "unavailable"
    eligible_trades = []
    seen_trade_ids: dict[str, dict] = {}
    unidentified_trades: list[dict] = []
    for trade in trades:
        if not isinstance(trade, dict):
            _record_fetch_error()
            return 0.0, 0.0, "unavailable"
        if not explicit_trade_symbol_matches(trade, pair):
            _record_fetch_error()
            return 0.0, 0.0, "unavailable"
        raw_trade_id = trade.get("id")
        if raw_trade_id is not None:
            trade_id = order_id_text_or_none(raw_trade_id)
            if trade_id is None:
                _record_fetch_error()
                return 0.0, 0.0, "unavailable"
            previous_trade = seen_trade_ids.get(trade_id)
            if previous_trade is not None:
                if not strict_order_snapshot_equal(previous_trade, trade):
                    _record_fetch_error()
                    return 0.0, 0.0, "unavailable"
                continue
            seen_trade_ids[trade_id] = trade
        else:
            if any(
                strict_order_snapshot_equal(previous_trade, trade)
                for previous_trade in unidentified_trades
            ):
                _record_fetch_error()
                return 0.0, 0.0, "unavailable"
            unidentified_trades.append(trade)
        timestamp_ms = _trade_timestamp_ms_or_none(trade)
        if timestamp_ms is None and _trade_side(trade) == "sell":
            _record_fetch_error()
            return 0.0, 0.0, "unavailable"
        if timestamp_ms is not None and timestamp_ms > future_ceiling_ms:
            _record_fetch_error()
            return 0.0, 0.0, "unavailable"
        if timestamp_ms is None or timestamp_ms < boundary_ms:
            continue
        eligible_trades.append((timestamp_ms, trade))
    try:
        consumed, consumed_cutoff = _spot_consumed_sell_evidence(
            bot, pair, buy_time, state_row,
        )
        # Consume oldest fills of an already booked order before selecting any
        # new residual. Missing prior fills cannot make a later cumulative
        # observation look like a completely new execution.
        from bot_utils.spot_exits import _spot_order_ids

        unconsumed = []
        needs_order_identity = bool(consumed)
        for timestamp, trade in sorted(eligible_trades, key=lambda item: item[0]):
            if _trade_side(trade) != "sell":
                continue
            if timestamp <= consumed_cutoff:
                continue
            ids = _spot_order_ids(trade, trade=True)
            if len(ids) > 1 or (needs_order_identity and len(ids) != 1):
                raise ValueError("external sell has no unique execution order")
            oid = next(iter(ids), "")
            amount = _trade_amount(trade)
            already = min(amount, consumed.get(oid, 0.0))
            consumed[oid] = max(0.0, consumed.get(oid, 0.0) - already)
            if amount > already:
                unconsumed.append((timestamp, trade, amount - already))
        if any(value > 1e-12 for oid, value in consumed.items()
               if any(oid in _spot_order_ids(t, trade=True) for _ts, t in eligible_trades)):
            raise ValueError("booked order's prior execution window is incomplete")
    except Exception:
        return 0.0, 0.0, "unavailable"
    unconsumed.sort(key=lambda item: item[0], reverse=True)

    qty = 0.0
    notional = 0.0
    fee_usdt = 0.0
    fees_known = True
    for _timestamp_ms, t, available_amount in unconsumed:
        if _trade_side(t) != "sell":
            continue
        amt = _trade_amount(t)
        price = _trade_price(t)
        if amt <= 0 or price <= 0:
            _record_fetch_error()
            return 0.0, 0.0, "unavailable"
        take = min(available_amount, max(0.0, target - qty))
        if take <= 0:
            break
        try:
            trade_notional = take * price
            trade_fee, fee_known = _trade_fee_usdt_known(t)
            fee_part = trade_fee * (take / amt)
        except (OverflowError, ZeroDivisionError):
            continue
        if not (math.isfinite(trade_notional) and math.isfinite(fee_part)):
            continue
        fees_known = fees_known and fee_known
        qty += take
        notional += trade_notional
        fee_usdt += fee_part
        if not (
            math.isfinite(qty)
            and math.isfinite(notional)
            and math.isfinite(fee_usdt)
        ):
            return 0.0, 0.0, "unavailable"
        if qty + 1e-12 >= target:
            break
    if qty + 1e-12 < target or qty <= 0:
        return 0.0, 0.0, "unavailable"
    vwap = notional / qty
    if not (math.isfinite(vwap) and math.isfinite(fee_usdt)):
        return 0.0, 0.0, "unavailable"
    source = "fetch_my_trades_vwap" if fees_known else "fetch_my_trades_vwap_fee_unknown"
    return vwap, fee_usdt, source


def _validated_aggregated_spot_replay(bot, sym: str, row: dict) -> bool:
    """Recognize the old offline WAL that durably staged the full slice."""
    from bot_utils.trade_state import normalize_pending_accounting_items
    from trading.spot_acquisition_basis import runtime_terminal_wal_subject

    if row.get("accounting_pending_reason") not in (
        "Offline close (fetch_my_trades_vwap)",
        "Offline close (fetch_my_trades_vwap_fee_unknown)",
    ):
        return False
    if any(_finite_float_or_none(row.get(field)) is None for field in (
        "accounting_pending_profit_usdt", "accounting_pending_profit_pct",
        "accounting_pending_fees_usdt", "accounting_pending_mfe_pct",
        "accounting_pending_mae_pct", "accounting_pending_giveback_pct",
    )):
        return False
    try:
        sell_time = row["accounting_pending_sell_time"]
        timestamp = datetime.strptime(sell_time, "%Y-%m-%d %H:%M:%S")
        if timestamp.strftime("%Y-%m-%d %H:%M:%S") != sell_time:
            return False
        partials = normalize_pending_accounting_items(row["unpriced_external_partials"])
        if not partials or any(
            item.get("symbol") != sym or item.get("buy_time") != row.get("buy_time")
            or _positive_float_or_none(item.get("sold_amount")) is None
            or _nonnegative_float_or_none(item.get("invested_usdt")) is None
            for item in partials
        ):
            return False
        subject = runtime_terminal_wal_subject(
            row, sym, bot_name=bot.BOT_NAME, mode_is_sim=bot.simulation,
        )
        allocation = subject["payload"]["allocation"]
        return allocation["actual_sold_base"] == allocation["net_base_before"]
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return False


def _record_spot_offline_close(bot, sym: str, state_row: dict, *, _basis_replay=False,
                               missing_claim: dict | None = None) -> bool:
    """Spot equivalent of FuturesReconcileMixin._record_offline_close.

    Called when reconciliation finds a coin in trades.json but no
    matching exchange balance  meaning the position was closed while
    the bot was offline (manual sell, hard SL via exchange OCO, or
    some other external action).

    Writes a trade record to the DB so the realized PnL shows up in
    dashboards. Uses ``fetch_my_trades`` to find the actual sell price.
    A later ticker is not execution evidence, so missing fill history keeps
    the state pending for a later retry.

    Returns True only after DB accounting succeeded or was already present.
    Reconcile must keep state on False so the next cycle can retry.
    """
    from core.logger import log_event, send_telegram
    from core.database import save_trade_db
    from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

    from trading.spot_acquisition_basis import (
        check_runtime_acquisition, has_unfinished_emergency_spot_accounting, runtime_entry_marker,
    )
    if has_unfinished_emergency_spot_accounting(state_row):
        return False
    try:runtime_entry_marker(state_row,bot_name=bot.BOT_NAME,mode_is_sim=bot.simulation)
    except ValueError:return False
    if (
        not _basis_replay
        and state_row.get("accounting_pending") is True
        and "spot_acquisition_entry_v1" in state_row
        and state_row.get("unpriced_external_partials")
    ):
        if not _validated_aggregated_spot_replay(bot, sym, state_row):
            return False
        state_row = dict(state_row, unpriced_external_partials=[])
    if not _basis_replay and (state_row.get("entry_price_unverified") or state_row.get("entry_basis_pending_closes")):
        from bot_utils.spot_exits import service_spot_entry_basis
        if not service_spot_entry_basis(bot, sym, state_row):
            return state_row.get("accounting_already_booked") is True

    try:
        from bot_utils.trade_state import (
            validated_close_accounting_mode_or_none,
        )
        accounting_mode_is_sim = validated_close_accounting_mode_or_none(
            state_row,
            getattr(bot, "simulation", None),
        )
        if accounting_mode_is_sim is None:
            log_event(
                f" {sym}: offline-close skipped - accounting mode conflicts "
                "with runtime",
                "ERROR",
            )
            return False
        check_runtime_acquisition(state_row,bot_name=bot.BOT_NAME,mode_is_sim=accounting_mode_is_sim)
        buy = _positive_float_or_none(state_row.get("buy"))
        amount = _positive_float_or_none(state_row.get("amount"))
        buy_time = state_row.get("buy_time", "")
        invested_raw = state_row.get("invested_usdt")
        invested = _nonnegative_float_or_none(invested_raw)
        entry_fee = _nonnegative_float_or_none(
            state_row.get("fees_paid", state_row.get("initial_entry_fee", 0))
        )
        if (
            invested is None
            and "invested_usdt" not in state_row
            and buy is not None
            and amount is not None
        ):
            invested = buy * amount
        if entry_fee is None:
            entry_fee = 0.0
        if buy is None or amount is None or invested is None:
            log_event(
                f" {sym}: offline-close skipped  invalid state "
                f"(buy={buy}, amount={amount})", "WARN"
            )
            return False

        close_price = 0.0
        close_fee_actual = 0.0
        close_source = "estimate"
        pending_accounting = bool(state_row.get("accounting_pending"))
        if pending_accounting:
            pending_price = _positive_float_or_none(
                state_row.get("accounting_pending_sell_price"))
            if pending_price is not None:
                close_price = pending_price
                close_source = "accounting_pending"

        if close_price <= 0:
            close_price, close_fee_actual, close_source = (
                _find_spot_external_close_price(
                    bot,
                    sym,
                    amount,
                    allow_ticker=False,
                    buy_time=buy_time,
                    state_row=state_row,
                )
            )

        if close_price <= 0:
            log_event(
                f" {sym}: cannot determine offline-close price  "
                f"skipping DB record. State kept for retry.", "WARN"
            )
            return False

        # Calculate net PnL: gross gain on amount minus fees
        from bot_utils import safe_proportional_fee
        close_fee = (
            close_fee_actual
            if (
                math.isfinite(close_fee_actual)
                and close_source == "fetch_my_trades_vwap"
            )
            else _estimate_spot_close_fee_usdt(amount, close_price)
        )
        initial_entry_fee = _finite_float_or_none(state_row.get(
            "initial_entry_fee", state_row.get("fees_paid", 0))) or 0.0
        partial_sold = _is_true_bool(state_row.get("partial_sold"))
        original_amount = _positive_float_or_none(state_row.get("original_amount"))
        if original_amount is None and partial_sold:
            log_event(
                f" {sym}: offline-close skipped  invalid original_amount "
                f"for partial position", "WARN")
            return False
        if original_amount is None:
            original_amount = amount
        entry_fee = safe_proportional_fee(
            initial_entry_fee, amount, original_amount,
            partial_sold=partial_sold,
        )
        gross = amount * (close_price - buy)
        net_pnl = round(gross - entry_fee - close_fee, 4)
        profit_pct = ((close_price - buy) / buy) * 100 if buy > 0 else 0.0

        from core.clock import now_utc
        sell_time = str(
            state_row.get("accounting_pending_sell_time")
            or now_utc().strftime("%Y-%m-%d %H:%M:%S"))
        reason = str(
            state_row.get("accounting_pending_reason")
            or f"Offline close ({close_source})")
        if pending_accounting:
            if "accounting_pending_invested_usdt" in state_row:
                pending_invested = _positive_float_or_none(
                    state_row.get("accounting_pending_invested_usdt")
                )
            elif reason.startswith("Emergency Close ("):
                try:
                    pending_invested = _positive_float_or_none(buy * amount)
                except OverflowError:
                    pending_invested = None
            else:
                pending_invested = _positive_float_or_none(invested)
            if pending_invested is None:
                log_event(
                    f" {sym}: offline-close skipped  invalid pending "
                    "invested_usdt",
                    "WARN",
                )
                return False
            invested = pending_invested
        if pending_accounting and close_source == "accounting_pending":
            pending_pnl = _finite_float_or_none(
                state_row.get("accounting_pending_profit_usdt"))
            if pending_pnl is not None:
                net_pnl = pending_pnl
            pending_pct = _finite_float_or_none(
                state_row.get("accounting_pending_profit_pct"))
            if pending_pct is not None:
                profit_pct = pending_pct
            fees_total = _finite_float_or_none(
                state_row.get("accounting_pending_fees_usdt"))
            if fees_total is not None:
                entry_fee = 0.0
                close_fee = fees_total

        from core.spot_bot_exits import _spot_excursion_metrics
        mfe_pct, mae_pct, giveback_pct = _spot_excursion_metrics(
            state_row, close_price)
        if pending_accounting:
            pending_mfe = _finite_float_or_none(
                state_row.get("accounting_pending_mfe_pct"))
            pending_mae = _finite_float_or_none(
                state_row.get("accounting_pending_mae_pct"))
            pending_giveback = _finite_float_or_none(
                state_row.get("accounting_pending_giveback_pct"))
            if pending_mfe is not None:
                mfe_pct = max(0.0, pending_mfe)
            if pending_mae is not None:
                mae_pct = min(0.0, pending_mae)
            if pending_giveback is not None:
                giveback_pct = max(0.0, pending_giveback)

        if not all(math.isfinite(v) for v in (
            buy, amount, close_price, invested, entry_fee, close_fee,
            net_pnl, profit_pct, mfe_pct, mae_pct, giveback_pct,
        )):
            log_event(
                f" {sym}: offline-close skipped  non-finite accounting value",
                "WARN")
            return False

        accounting_exchange_order_id = state_row.get(
            "accounting_pending_exchange_order_id"
        )
        from trading.spot_acquisition_basis import allocate_runtime_close,allocation_record,close_journal_record
        journal_record=state_row.get("accounting_pending_spot_acquisition_record")
        close_record=state_row.get("spot_close_acquisition_v1")
        from trading.spot_acquisition_basis import retry_close_journal_record
        journal_record=retry_close_journal_record(journal_record,close_record,
            bot_name=bot.BOT_NAME,symbol=sym,mode_is_sim=accounting_mode_is_sim)
        if not pending_accounting:
            allocation=allocate_runtime_close(state_row,amount,close_price)
            if allocation is not None:
                invested=float(allocation["sold_acquisition_quote"])
                close_record=allocation_record(state_row["entry_id"],allocation,accounting_exchange_order_id)
                journal_record=close_journal_record(close_record,bot_name=bot.BOT_NAME,
                    symbol=sym,mode_is_sim=accounting_mode_is_sim)
        elif "spot_acquisition_entry_v1"in state_row and journal_record is None:
            return False  # Marked replay cannot silently become a legacy NULL.
        replay_fields = {
            "accounting_pending": True,
            "accounting_pending_sell_price": close_price,
            "accounting_pending_sell_time": sell_time,
            "accounting_pending_reason": reason,
            "accounting_pending_profit_usdt": net_pnl,
            "accounting_pending_profit_pct": profit_pct,
            "accounting_pending_spot_acquisition_record": journal_record,
            "spot_close_acquisition_v1": close_record,
            "accounting_pending_invested_usdt": invested,
            "accounting_pending_fees_usdt": entry_fee + close_fee,
            "accounting_pending_mode_is_sim": accounting_mode_is_sim,
            "accounting_pending_exchange_order_id": accounting_exchange_order_id,
            "accounting_pending_mfe_pct": mfe_pct,
            "accounting_pending_mae_pct": mae_pct,
            "accounting_pending_giveback_pct": giveback_pct,
        }
        if "spot_acquisition_entry_v1"in state_row:
            replay_fields.update(amount=state_row["amount"],invested_usdt=state_row["invested_usdt"],
                spot_acquisition_basis_v1=state_row["spot_acquisition_basis_v1"])
            if state_row.get("unpriced_external_partials") == []:
                replay_fields["unpriced_external_partials"] = []
        try:
            if missing_claim is None:
                replay_durable = _persist_spot_accounting_replay(bot.state, sym, state_row, replay_fields)
            else:
                from bot_utils.trade_state import add_position_if_absent

                # The caller holds the symbol lock. Recheck the claim after
                # the history request before creating an accounting-only row.
                if not _spot_claim_is_current(bot, sym, missing_claim):
                    return False
                recovery = {**state_row, **replay_fields, "verified_flat_pending_accounting": True}
                replay_durable = add_position_if_absent(bot.state, sym, recovery)
        except Exception as exc:
            replay_durable = False
            try:
                bot._log_error(f"spot-offline-replay-persist {sym}", exc)
            except Exception:
                pass
        if replay_durable is not True:
            log_event(
                f" {sym}: offline-close accounting replay is not durable  "
                f"DB save deferred.",
                "ERROR",
            )
            return False

        saved = save_trade_db(
            bot_name=bot.BOT_NAME,
            mode_is_sim=accounting_mode_is_sim,
            symbol=sym,
            buy_price=buy, sell_price=close_price,
            buy_time=buy_time, sell_time=sell_time,
            profit_pct=profit_pct, profit_usdt=net_pnl,
            invested_usdt=invested,
            spot_acquisition_record=journal_record,
            reason=reason,
            is_futures=False,
            fees_usdt=entry_fee + close_fee,
            exchange_order_id=accounting_exchange_order_id,
            entry_quality_score=state_row.get("entry_quality_score"),
            entry_quality_label=state_row.get("entry_quality_label"),
            entry_quality_reasons=state_row.get("entry_quality_reasons"),
            entry_id=state_row.get("entry_id"),
            mfe_pct=mfe_pct,
            mae_pct=mae_pct,
            giveback_pct=giveback_pct,
        )
        if saved is not True:
            log_event(
                f" {sym}: offline-close DB save failed  state kept "
                f"for accounting retry.", "WARN")
            return False

        log_event(
            f" {sym}: offline-close recorded "
            f"({buy:.6f}  {close_price:.6f}, "
            f"PnL={net_pnl:+.2f} USDT, source={close_source})",
            "WARN"
        )
        try:
            if not bool(getattr(bot, "simulation", True)):
                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                    f" [{bot.BOT_NAME}] Offline close detected\n"
                    f"{sym}: {buy:.6f}  {close_price:.6f}\n"
                    f"PnL: {net_pnl:+.2f} USDT\n"
                    f"Source: {close_source}"
                )
        except Exception:
            pass
        return True
    except Exception as e:
        try:
            bot._log_error(f"spot-offline-close {sym}", e)
        except Exception:
            pass
        return False


def _find_spot_external_close_price(bot, sym: str, amount: float = 0.0,
                                    allow_ticker: bool = True,
                                    buy_time: str = "", state_row: dict | None = None) -> tuple[float, float, str]:
    pair = f"{sym}/USDT"
    price, fee, source = _aggregate_spot_sell_trades(
        bot, pair, amount, buy_time, state_row=state_row,
    )
    if price > 0:
        return price, fee, source
    if source == "budget_unavailable":
        return 0.0, 0.0, "unavailable"
    if not allow_ticker:
        return 0.0, 0.0, "unavailable"
    try:
        api_reservation = try_consume_api_call(
            "spot_reconcile_close_fetch_ticker",
            return_reservation=True,
        )
        if not api_reservation:
            return 0.0, 0.0, "unavailable"
        try:
            ticker = bot.ex.fetch_ticker(pair)
            price = _spot_ticker_price(ticker, pair)
            if price <= 0:
                raise ValueError(
                    "spot reconcile ticker returned no positive price"
                )
        except Exception:
            if isinstance(api_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "spot_reconcile_close_fetch_ticker",
                        api_reservation,
                    )
                except Exception:
                    pass
            return 0.0, 0.0, "unavailable"
        return price, 0.0, "current_ticker"
    except Exception:
        pass
    return 0.0, 0.0, "unavailable"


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


def _persist_spot_external_partial_state(
    bot,
    sym: str,
    state_row: dict,
    fields: dict,
) -> bool:
    """Persist the physical shrink and any accounting WAL atomically."""
    from core.logger import log_event

    try:
        durable = _persist_spot_accounting_replay(
            bot.state, sym, state_row, fields
        )
    except Exception as exc:
        durable = False
        try:
            bot._log_error(f"spot external partial write-ahead {sym}", exc)
        except Exception:
            pass
    if not durable:
        log_event(
            f" Spot reconciliation: {sym} partial state write-ahead "
            f"failed; DB booking deferred fail-closed",
            "ERROR",
        )
    return durable


def _clear_spot_external_partial_wal(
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
        return _persist_spot_accounting_replay(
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


def _state_from_spot_db_position(pos: dict, exch_amt: float,*,bot_name=None,mode_is_sim=None) -> dict | None:
    from core.database import _strict_claim_extra_object

    raw_state = pos.get("state")
    if raw_state is not None and (
        not isinstance(raw_state, str)
        or raw_state.strip().upper() != "OPEN"
    ):
        return None
    raw_position_type = pos.get("position_type")
    if raw_position_type is not None and (
        not isinstance(raw_position_type, str)
        or raw_position_type.strip().upper() != "SPOT"
    ):
        return None
    extra = _strict_claim_extra_object(pos.get("extra_json"))
    if extra is None:
        return None
    try:
        from trading.spot_acquisition_basis import validated_claim_entry_subject_data
        entry_subject=validated_claim_entry_subject_data(extra,bot_name=bot_name,
            symbol=pos.get('symbol'),mode_is_sim=mode_is_sim)
    except (ValueError,KeyError,TypeError,ArithmeticError):return None
    if entry_subject is not None and pos.get("bot_name")!=bot_name:return None
    if "spot_acquisition_entry_v1"in extra and(
            extra.get("accounting_pending")is True or extra.get("accounting_already_booked")is True):
        return _terminal_spot_claim_recovery_snapshot(pos,extra,bot_name=bot_name,mode_is_sim=mode_is_sim)
    from bot_utils.state_persist import _valid_entry_basis_close_fragments
    if ("entry_basis_pending_closes" in extra
            and not _valid_entry_basis_close_fragments(extra["entry_basis_pending_closes"])):
        return None
    if "entry_price_unverified" in extra and type(extra["entry_price_unverified"]) is not bool:
        return None
    if extra.get("claim_release_pending") is True:
        return None

    db_amount = _positive_float_or_none(pos.get("amount"))
    basis_pending = (extra.get("entry_price_unverified") is True
                     or bool(extra.get("entry_basis_pending_closes"))
                     or "spot_acquisition_entry_v1"in extra and extra.get("entry_fee_finalization_pending")is True)
    if "entry_price_unverified" in extra or "entry_basis_pending_closes" in extra:
        from trading.runtime_observability import claim_recovery_metadata
        metadata = next(iter(claim_recovery_metadata([pos]).values()), {})
        if metadata.get("claim_recovery_invalid") is True:
            return None
    exch_amount = _positive_float_or_none(exch_amt)
    if basis_pending and exch_amount is None:
        # This is an owned recovery generation, not orphan/flatness adoption.
        exch_amount = db_amount
    buy_price = _positive_float_or_none(entry_subject["buy_price"]if entry_subject is not None else pos.get("buy_price"))
    invested_total = (_nonnegative_float_or_none(pos.get("invested_usdt"))
                      if basis_pending else _positive_float_or_none(pos.get("invested_usdt")))
    if (
        db_amount is None
        or exch_amount is None
        or buy_price is None
        or invested_total is None
    ):
        return None

    adopted_amount = min(exch_amount, db_amount)
    if adopted_amount <= 0:
        return None
    invested_usdt = invested_total * (adopted_amount / db_amount)
    if not math.isfinite(invested_usdt) or invested_usdt < 0 or (invested_usdt == 0 and not basis_pending):
        return None

    original_amount = _positive_float_or_none(extra.get("original_amount"))
    if original_amount is None:
        original_amount = _positive_float_or_none(pos.get("original_amount"))
    if original_amount is None:
        original_amount = db_amount

    highest = _positive_float_or_none(pos.get("highest_price"))
    if highest is None:
        highest = buy_price
    initial_entry_fee = _finite_float_or_none(
        extra.get("initial_entry_fee"))
    if initial_entry_fee is None:
        initial_entry_fee = 0.0
    fees_paid = _finite_float_or_none(extra.get("fees_paid"))
    if fees_paid is None:
        fees_paid = 0.0

    restored = {
        "buy": buy_price,
        "buy_time": entry_subject["buy_time"]if entry_subject is not None else str(pos.get("buy_time") or ""),
        "amount": adopted_amount,
        "invested_usdt": invested_usdt,
        "original_amount": original_amount,
        "rsi_15m": pos.get("rsi_15m"),
        "rsi_1h": pos.get("rsi_1h"),
        "rsi_4h": pos.get("rsi_4h"),
        "change_pct": pos.get("change_pct"),
        "partial_sold": _is_true_bool(extra.get("partial_sold")),
        "break_even": _is_true_bool(extra.get("break_even")),
        "be_active": _is_true_bool(extra.get("be_active")),
        "highest": highest,
        "lowest": buy_price,
        "initial_entry_fee": initial_entry_fee,
        "fees_paid": fees_paid,
    }
    for key in (
        "entry_id", "entry_quality_score", "entry_quality_label",
        "entry_quality_reasons", "provisional", "adopted",
        "accounting_pending_partials", "unpriced_external_partials",
        "entry_price_unverified", "entry_basis_pending_closes", "entry_basis_remaining_amount",
        "spot_entry_client_order_id", "spot_entry_order_id", "spot_entry_observed_amount",
        "spot_entry_requested_amount", "spot_entry_quote_budget", "spot_entry_quote_first",
        "spot_entry_initial_invested_usdt",
        "spot_acquisition_entry_v1", "spot_acquisition_basis_v1", "spot_close_acquisition_v1",
        "accounting_pending_spot_acquisition_record",
        "entry_fee_finalization_pending",
        "verified_flat_pending_accounting", "verified_flat_reason", "verified_flat_time", "verified_flat_at",
        "accounting_pending", "accounting_already_booked", "accounting_pending_mode_is_sim",
        "accounting_pending_sell_price", "accounting_pending_sell_time",
        "accounting_pending_exchange_order_id", "accounting_pending_profit_pct",
        "accounting_pending_profit_usdt", "accounting_pending_invested_usdt",
        "accounting_pending_fees_usdt", "accounting_pending_reason",
        "accounting_pending_cooldown_until",
        "full_exit_client_order_id", "full_exit_requested_amount", "full_exit_outcome_uncertain",
        "partial_exit_client_order_id", "partial_exit_requested_amount", "partial_exit_outcome_uncertain",
        "emergency_exit_client_order_id", "emergency_exit_requested_amount", "emergency_exit_outcome_uncertain",
        "launcher_exit_client_order_id", "launcher_exit_requested_amount", "launcher_exit_outcome_uncertain",
    ):
        if key in extra:
            if key in (
                "accounting_pending_partials",
                "unpriced_external_partials",
                "entry_basis_pending_closes",
            ):
                from bot_utils.trade_state import (
                    normalize_pending_accounting_items,
                )
                restored[key] = normalize_pending_accounting_items(extra[key])
            else:
                restored[key] = extra[key]
    restore_acquisition=None
    if "spot_acquisition_entry_v1"in restored:
        from trading.spot_acquisition_basis import runtime_entry_marker,check_runtime_acquisition,allocate_runtime_close,bind_consumed_remainder,allocation_record
        original=dict(restored,amount=db_amount,invested_usdt=invested_total)
        try:
            if type(bot_name)is not str or type(mode_is_sim)is not bool:return None
            marker=runtime_entry_marker(original,bot_name=bot_name,mode_is_sim=mode_is_sim)
            if(marker["state"]=="pending"and original.get("spot_acquisition_basis_v1")is None
                    and original.get("entry_fee_finalization_pending")is True):
                pass  # Restore original pending controls; grant no allocation/SELL.
            else:check_runtime_acquisition(original,allow_pending=True,bot_name=bot_name,mode_is_sim=mode_is_sim)
            if adopted_amount<db_amount and not basis_pending and marker["state"]=="finalized":
                restore_acquisition=allocate_runtime_close(original,db_amount-adopted_amount,None)
                invested_usdt=float(restore_acquisition["residual_acquisition_quote"])
                restored["invested_usdt"]=invested_usdt
                restored["spot_acquisition_basis_v1"]=bind_consumed_remainder(restore_acquisition,adopted_amount,invested_usdt)
                restored["spot_close_acquisition_v1"]=allocation_record(restored["entry_id"],restore_acquisition)
        except ValueError:return None  # A marked claim is never silently adopted as legacy.
    if adopted_amount < db_amount and not basis_pending:
        from core.clock import now_utc
        from bot_utils.state_persist import is_canonical_position_symbol
        sym = pos.get("symbol")
        if not is_canonical_position_symbol(sym):
            return None
        restored["unpriced_external_partials"] = _append_unpriced_partial(
            restored,
            {
                "symbol": sym,
                "sold_amount": db_amount - adopted_amount,
                "remaining_amount": adopted_amount,
                "buy_price": buy_price,
                "buy_time": restored["buy_time"],
                "invested_usdt": invested_total - invested_usdt,
                "detected_at": now_utc().strftime("%Y-%m-%d %H:%M:%S"),
                "reason": "External balance shrink during state recovery (price unavailable)",
                "is_futures": False,
                "is_partial": True,
            },
        )
        restored["partial_sold"] = True
    return restored


def _record_spot_external_partial(bot, sym: str, state_row: dict,
                                  remaining_amount: float) -> tuple[bool, dict]:
    """Book a spot position shrink caused outside the bot.

    Returns ``(accounting_saved, persisted_fields)``. The reduced position and
    its pending accounting event are written durably before DB booking, so the
    caller must not persist the returned fields a second time.
    """
    from core.database import save_trade_db
    from core.logger import log_event
    from bot_utils import safe_proportional_fee

    local_amt = _positive_float_or_none(state_row.get("amount"))
    buy = _positive_float_or_none(
        state_row.get("buy_price") if state_row.get("buy_price") is not None
        else state_row.get("buy")
    )
    invested = _nonnegative_float_or_none(state_row.get("invested_usdt"))
    remaining_amount = _nonnegative_float_or_none(remaining_amount)
    if (
        invested is None
        and "invested_usdt" not in state_row
        and buy is not None
        and local_amt is not None
    ):
        invested = buy * local_amt
    if (
        local_amt is None
        or buy is None
        or invested is None
        or remaining_amount is None
    ):
        return False, {}
    sold_amount = max(0.0, local_amt - remaining_amount)
    if not all(math.isfinite(v) for v in (
        local_amt, buy, invested, remaining_amount, sold_amount,
    )):
        return False, {}
    if buy <= 0 or local_amt <= 0 or sold_amount <= 0 or remaining_amount <= 0:
        return False, {}

    ratio_sold = min(1.0, sold_amount / local_amt)
    invested_sold = round(invested * ratio_sold, 8)
    invested_remaining = max(0.0, invested - invested_sold)
    from trading.spot_acquisition_basis import allocate_runtime_close,bind_consumed_remainder,allocation_record,close_journal_record
    acquisition=allocate_runtime_close(state_row,sold_amount,None)
    if acquisition is not None:
        invested_sold=float(acquisition["sold_acquisition_quote"])
        invested_remaining=float(acquisition["residual_acquisition_quote"])
    partial_sold = _is_true_bool(state_row.get("partial_sold"))
    original_amount = _positive_float_or_none(state_row.get("original_amount"))
    repair_original_amount = original_amount is None
    if repair_original_amount and partial_sold:
        return False, {}
    if repair_original_amount:
        original_amount = local_amt
    if original_amount <= 0:
        return False, {}
    close_price, close_fee_actual, source = _find_spot_external_close_price(
        bot,
        sym,
        sold_amount,
        allow_ticker=False,
        buy_time=state_row.get("buy_time", ""),
        state_row=state_row,
    )
    if close_price <= 0:
        from core.clock import now_utc

        fields = {
            "amount": remaining_amount,
            "invested_usdt": invested_remaining,
            "partial_sold": True,
        }
        if acquisition is not None:
            fields["spot_acquisition_basis_v1"]=bind_consumed_remainder(acquisition,remaining_amount,invested_remaining)
            fields["spot_close_acquisition_v1"]=allocation_record(state_row["entry_id"],acquisition)
        if repair_original_amount:
            fields["original_amount"] = local_amt
        fields["unpriced_external_partials"] = _append_unpriced_partial(
            state_row,
            {
                "symbol": sym,
                "sold_amount": sold_amount,
                "remaining_amount": remaining_amount,
                "buy_price": buy,
                "buy_time": state_row.get("buy_time", ""),
                "invested_usdt": invested_sold,
                "detected_at": now_utc().strftime("%Y-%m-%d %H:%M:%S"),
                "reason": "External partial close (price unavailable)",
                "is_futures": False,
                "is_partial": True,
            },
        )
        log_event(
            f" Spot reconciliation: {sym} partial drift detected but "
            f"close price unavailable; state shrunk without PnL booking",
            "WARN")
        _persist_spot_external_partial_state(bot, sym, state_row, fields)
        return False, fields

    close_fee = (
        close_fee_actual
        if math.isfinite(close_fee_actual) and source == "fetch_my_trades_vwap"
        else _estimate_spot_close_fee_usdt(sold_amount, close_price)
    )
    initial_entry_fee = _finite_float_or_none(state_row.get(
        "initial_entry_fee", state_row.get("fees_paid", 0))) or 0.0
    entry_fee = safe_proportional_fee(
        initial_entry_fee, sold_amount, original_amount,
        partial_sold=partial_sold,
    )
    gross = sold_amount * (close_price - buy)
    profit_usdt = round(gross - entry_fee - close_fee, 4)
    profit_pct = ((close_price - buy) / buy) * 100 if buy > 0 else 0.0
    from core.spot_bot_exits import _spot_excursion_metrics
    mfe_pct, mae_pct, giveback_pct = _spot_excursion_metrics(
        state_row, close_price)
    if not all(math.isfinite(v) for v in (
        close_price, close_fee, entry_fee, gross, profit_usdt, profit_pct,
        invested_sold, invested_remaining, mfe_pct, mae_pct, giveback_pct,
    )):
        log_event(
            f" Spot reconciliation: {sym} external partial skipped  "
            f"non-finite accounting value",
            "WARN")
        return False, {}
    from core.clock import now_utc
    item = {
        "bot_name": bot.BOT_NAME,
        "mode_is_sim": getattr(bot, "simulation", None),
        "symbol": sym,
        "buy_price": buy,
        "sell_price": close_price,
        "buy_time": state_row.get("buy_time", ""),
        "sell_time": now_utc().strftime("%Y-%m-%d %H:%M:%S"),
        "profit_pct": profit_pct,
        "profit_usdt": profit_usdt,
        "invested_usdt": invested_sold,
        "reason": f"External partial close ({source})",
        "is_futures": False,
        "fees_usdt": entry_fee + close_fee,
        "is_partial": True,
        "exchange_order_id": (
            f"external-partial:{bot.BOT_NAME}:{sym}:"
            f"{state_row.get('buy_time', '')}:"
            f"{local_amt:.12g}->{remaining_amount:.12g}"
        ),
        "entry_quality_score": state_row.get("entry_quality_score"),
        "entry_quality_label": state_row.get("entry_quality_label"),
        "entry_quality_reasons": state_row.get("entry_quality_reasons"),
        "entry_id": state_row.get("entry_id"),
        "mfe_pct": mfe_pct,
        "mae_pct": mae_pct,
        "giveback_pct": giveback_pct,
    }
    fields = {
        "amount": remaining_amount,
        "invested_usdt": invested_remaining,
        "partial_sold": True,
    }
    if acquisition is not None:
        # Real fill history supplied close_price above; rebind only valuation.
        acquisition=allocate_runtime_close(state_row,sold_amount,close_price)
        record=allocation_record(state_row["entry_id"],acquisition,item["exchange_order_id"])
        item["spot_acquisition_record"]=close_journal_record(record,bot_name=bot.BOT_NAME,
            symbol=sym,mode_is_sim=getattr(bot,"simulation",False))
        fields["spot_acquisition_basis_v1"]=bind_consumed_remainder(acquisition,remaining_amount,invested_remaining)
        fields["spot_close_acquisition_v1"]=record
    if repair_original_amount:
        fields["original_amount"] = local_amt
    pending = _append_pending_partial(state_row, item)
    fields["accounting_pending_partials"] = pending
    if not _persist_spot_external_partial_state(
        bot, sym, state_row, fields
    ):
        return False, fields
    try:
        saved = save_trade_db(**item) is True
    except Exception as exc:
        saved = False
        try:
            bot._log_error(f"spot external partial accounting {sym}", exc)
        except Exception:
            pass
    if saved:
        try:
            cleared = _clear_spot_external_partial_wal(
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
                    f"spot external partial pending clear {sym}", exc
                )
            except Exception:
                pass
        if not cleared:
            log_event(
                f" Spot reconciliation: {sym} external partial booked but "
                f"durable pending clear failed; idempotent retry retained",
                "ERROR",
            )
        log_event(
            f" Spot reconciliation: {sym} external partial recorded "
            f"({sold_amount:.6f} sold, PnL={profit_usdt:+.2f} USDT)",
            "WARN")
    else:
        log_event(
            f" Spot reconciliation: {sym} external partial DB save failed; "
            f"durable accounting retry retained",
            "WARN",
        )
    return saved, fields


def _row_with_unpriced_spot_partials(state_row: dict) -> dict:
    """Rebuild the not-yet-booked spot slice for a later full offline close."""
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
        sold_amount = _nonnegative_float_or_none(item.get("sold_amount"))
        if sold_amount is None:
            return row
        amount += sold_amount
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
    if "spot_acquisition_entry_v1"in row:
        # Restore only the still-unbooked aggregate represented above; no
        # old source ACK or historical cash knownness is created by this.
        from trading.spot_acquisition_basis import _validate
        from trading.spot_acquisition_basis import runtime_entry_marker
        runtime_entry_marker(row)
        basis=_validate(row["spot_acquisition_basis_v1"],row.get("entry_id"))
        row["spot_acquisition_basis_v1"]=dict(basis,remaining_net_base_consumer=str(amount),
            remaining_quote_acquisition=str(invested))
    return row


def _is_fresh_position(state_row, max_age_s: float) -> bool:
    """True if the position was opened within max_age_s (M-7).

    A just-bought spot position's exchange balance may not have propagated yet
    (200ms2s on some venues), so a drift-shrink against the lagging balance
    would WRONGLY shrink a live position. Skipping the shrink for one reconcile
    interval lets the balance settle; a real external partial-sell is adjusted
    on the next cycle once the position is older. Missing/unparseable buy_time
    has unknown provenance and therefore keeps this destructive adjustment
    blocked until state integrity is repaired."""
    bt = state_row.get("buy_time", "")
    if not bt:
        return True
    from datetime import datetime, timezone
    try:
        opened = datetime.strptime(str(bt), "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return True
    try:
        from core.clock import now_utc

        age_seconds = (now_utc() - opened).total_seconds()
    except Exception:
        # Keep the propagation guard closed when the authoritative clock is
        # temporarily unavailable; the next reconcile can safely retry.
        return True
    return age_seconds < max_age_s


def _still_held_on_spot_exchange(bot, sym: str, dust_usdt: float = 1.0) -> bool:
    """Authoritative single-coin balance re-fetch before an irreversible
    offline-close (M-6 parity with the futures reconcile). Returns True if the
    coin is still held (removal must be DEFERRED). Fail-safe: any fetch error
    returns True  never book a close we couldn't confirm. Sub-dust holdings
    count as not-held (matches the $1 spot dust filter)."""
    try:
        balance_reservation = try_consume_api_call(
            "spot_reconcile_confirm_fetch_balance",
            critical=True,
            return_reservation=True,
        )
        if not balance_reservation:
            return True
        try:
            bal = bot.ex.fetch_balance()
            if not _spot_balance_snapshot_rows_valid(bal):
                raise TypeError(
                    "spot close confirmation returned malformed balance data"
                )
        except Exception:
            if isinstance(balance_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "spot_reconcile_confirm_fetch_balance",
                        balance_reservation,
                    )
                except Exception:
                    pass
            return True
        total = _spot_effective_balance_or_none(bal, sym)
    except Exception:
        return True
    if total is None:
        return True
    if total <= 0:
        return False
    try:
        ticker_reservation = try_consume_api_call(
            "spot_reconcile_confirm_fetch_ticker",
            critical=True,
            return_reservation=True,
        )
        if not ticker_reservation:
            return True
        try:
            symbol = f"{sym}/USDT"
            ticker = bot.ex.fetch_ticker(symbol)
            px = _spot_ticker_price(ticker, symbol)
            if px <= 0:
                raise ValueError(
                    "spot confirmation ticker returned no positive price"
                )
        except Exception:
            if isinstance(ticker_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "spot_reconcile_confirm_fetch_ticker",
                        ticker_reservation,
                    )
                except Exception:
                    pass
            return True
        if px > 0 and total * px < dust_usdt:
            return False
    except Exception:
        pass
    return True


def _fetch_spot_total(bot, sym: str) -> float | None:
    """Return confirmed wallet total for a coin, or None on unclear fetch."""
    try:
        api_reservation = try_consume_api_call(
            "spot_reconcile_confirm_fetch_balance",
            critical=True,
            return_reservation=True,
        )
        if not api_reservation:
            return None
        try:
            bal = bot.ex.fetch_balance()
            if not _spot_balance_snapshot_rows_valid(bal):
                raise TypeError(
                    "spot partial confirmation returned malformed balance data"
                )
        except Exception:
            if isinstance(api_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "spot_reconcile_confirm_fetch_balance",
                        api_reservation,
                    )
                except Exception:
                    pass
            return None
        return _spot_effective_balance_or_none(bal, sym)
    except Exception:
        return None


def _apply_spot_external_partial_if_confirmed(bot, sym: str, state_row: dict,
                                              observed_amount: float) -> bool:
    """Lock, re-read and re-fetch before booking an external spot shrink."""
    from core.logger import log_event
    from core.symbol_locks import close_lock
    from bot_utils.trade_state import same_position_generation

    with close_lock(sym, bot_name=bot.BOT_NAME) as got:
        if not got or not bot.state.has(sym):
            return False
        live_row = bot.state.get(sym)
        if not same_position_generation(live_row, state_row):
            return False
        live_amt = _spot_state_amount_or_none(live_row)
        observed = _nonnegative_float_or_none(observed_amount)
        if live_amt is None or observed is None:
            return False
        refetched_amt = _fetch_spot_total(bot, sym)
        if refetched_amt is None:
            log_event(
                f" Spot reconciliation: {sym} partial shrink not confirmed  "
                f"skipping this cycle",
                "WARN")
            return False
        if observed <= 0:
            return False
        mismatch = abs(refetched_amt - observed)
        tolerance = max(1e-8, max(refetched_amt, observed) * 0.01)
        if mismatch > tolerance:
            log_event(
                f" Spot reconciliation: {sym} partial shrink not confirmed  "
                f"observed={observed:.8f}, refetch={refetched_amt:.8f}",
                "WARN")
            return False
        remaining_source = observed
        remaining = min(remaining_source, refetched_amt)
        if (live_amt <= 0 or remaining <= 0 or remaining >= live_amt * 0.95
                or _is_fresh_position(live_row, bot.RECONCILE_INTERVAL_SEC)):
            return False
        _saved, fields = _record_spot_external_partial(
            bot, sym, dict(live_row), remaining)
        return bool(fields)


def _gate_missing_for_removal(bot, sym, state_row, strikes, threshold: int = 2) -> bool:
    """Strike-gated 'coin missing from exchange' decision, shared by BOTH the
    startup and the periodic spot reconcile so neither can drop a live position
    on a single transient/partial zero-balance read.

    Increments the consecutive-miss counter for ``sym``; only once it reaches
    ``threshold`` misses does it remove the position AND book the offline-close.
    Returns True iff it removed. A first miss merely seeds the counter (startup
    therefore defers to the next periodic cycle for confirmation).

    Mirrors the futures M-6 guards before the irreversible booking: take the
    per-symbol close_lock, re-check live state (the monitor may have closed+booked
    this leg meanwhile), and do an authoritative per-coin balance re-fetch  so a
    transient zero-balance read can't double-book the close or free a live claim.
    """
    strikes[sym] = strikes.get(sym, 0) + 1
    if strikes[sym] < threshold:
        return False
    from core.symbol_locks import close_lock
    from core.logger import log_event
    with close_lock(sym, bot_name=bot.BOT_NAME) as got:
        if not got:
            return False  # contended (monitor closing)  retry next cycle
        if not bot.state.has(sym):
            strikes.pop(sym, None)
            return False                      # monitor already booked + removed it
        try:
            live_row = bot.state.get(sym) or state_row
        except AttributeError:
            live_row = state_row
        from bot_utils.trade_state import same_position_generation
        if live_row != state_row and not same_position_generation(live_row, state_row):
            strikes.pop(sym, None)
            return False
        from trading.spot_acquisition_basis import has_unfinished_emergency_spot_accounting
        if has_unfinished_emergency_spot_accounting(live_row):
            return False
        if bool(live_row.get("accounting_already_booked")):
            from trading.spot_acquisition_basis import runtime_residual_record_ready
            if not runtime_residual_record_ready(bot.state,sym,live_row,bot_name=bot.BOT_NAME,mode_is_sim=bot.simulation):return False
            from bot_utils.trade_state import remove_with_restore_fields

            removed = remove_with_restore_fields(
                bot.state,
                sym,
                {"accounting_already_booked": True},
                expected_row=live_row,
            )
            if removed:
                strikes.pop(sym, None)
                return True
            try:
                from bot_utils.trade_state import update_many_if_current

                update_many_if_current(
                    bot.state,
                    sym,
                    {"accounting_already_booked": True},
                    live_row,
                )
            except Exception:
                pass
            return False
        if live_row.get("accounting_pending_partials"):
            log_event(
                f" Spot reconciliation: {sym} missing on exchange but "
                f"partial accounting is still pending  state kept for retry",
                "WARN")
            return False
        if _still_held_on_spot_exchange(bot, sym):
            strikes.pop(sym, None)
            log_event(
                f" Spot reconciliation: {sym} present on authoritative balance "
                f"re-fetch  NOT booking offline-close (transient zero read)",
                "WARN")
            return False
        strikes.pop(sym, None)
        close_row = live_row
        pending_versioned_close = (
            live_row.get("accounting_pending") is True
            and "spot_acquisition_entry_v1" in live_row
        )
        if live_row.get("unpriced_external_partials") and not pending_versioned_close:
            close_row = _row_with_unpriced_spot_partials(live_row)
            if close_row.get("unpriced_external_partials"):
                log_event(
                    f" Spot reconciliation: {sym} has invalid unpriced partial "
                    f"accounting evidence  state kept for recovery",
                    "ERROR",
                )
                return False
        if not _spot_accounting_retry_due(close_row):
            return False
        if not _record_spot_offline_close(bot, sym, close_row):
            _defer_spot_accounting_retry(bot, sym, close_row)
            log_event(
                f" Spot reconciliation: {sym} missing on exchange but "
                f"offline-close accounting failed  state kept for retry",
                "WARN")
            return False
        return _remove_booked_spot_offline_close(bot, sym, close_row)


def _remove_booked_spot_offline_close(bot, sym, close_row) -> bool:
    from core.logger import log_event
    from bot_utils.trade_state import same_position_generation
    try:
        latest_row = bot.state.get(sym)
        latest_is_authoritative = True
    except AttributeError:
        # Preserve compatibility with minimal legacy state adapters. The
        # production TradeState always provides the authoritative re-read.
        latest_row = close_row
        latest_is_authoritative = False
    if latest_row is None:
        return True
    if (
        latest_is_authoritative
        and not same_position_generation(latest_row, close_row)
    ):
        log_event(
            f" Spot reconciliation: {sym} generation changed after close "
            "accounting; replacement state kept",
            "ERROR",
        )
        return False
    try:
        from trading.spot_acquisition_basis import runtime_residual_record_ready
        if not runtime_residual_record_ready(bot.state,sym,latest_row,bot_name=bot.BOT_NAME,mode_is_sim=bot.simulation):return False
        from bot_utils.trade_state import remove_with_restore_fields
        removed = remove_with_restore_fields(
            bot.state,
            sym,
            {
                "accounting_already_booked": True,
                "accounting_booked_reason": "Spot offline reconcile",
            },
            expected_row=latest_row,
        )
    except Exception:
        removed = False
    if removed:
        return True
    try:
        from bot_utils.trade_state import update_many_if_current

        update_many_if_current(bot.state, sym, {
            "accounting_already_booked": True,
            "accounting_booked_reason": "Spot offline reconcile",
        }, latest_row)
    except Exception:
        pass
    log_event(
        f" Spot reconciliation: {sym} close accounting booked but "
        f"state remove failed  keeping booked marker to prevent double-book",
        "WARN")
    return False


def _adopt_spot_orphans(
    bot,
    bal_data: dict,
    skip_bases: set[str] | None = None,
) -> None:
    """Adopt exchange spot balances that are not in local state.

    Used by startup and periodic reconcile. Adoption is claim-gated and
    fail-closed when the shared registry is unavailable.
    """
    try:
        from core.database import (
            get_all_claimed_bases,
            _try_claim,
            _base_symbol,
            remove_open_position,
        )
        from core.symbol_locks import close_lock
        from core.logger import log_event, send_telegram
        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

        _SPOT_DUST_USDT = 1.0

        current_syms = set(bot.state.keys())
        skip_bases = set(skip_bases or set())
        claimed_spot = get_all_claimed_bases(is_futures=False, fail_closed=True)
        if claimed_spot is None:
            log_event(
                " Spot orphan adoption skipped: claim registry unavailable",
                "WARN",
            )
            return

        coins = dict.fromkeys(coin for coin in bal_data if coin not in _SPOT_BALANCE_METADATA_KEYS)
        for field in ("free", "used", "total"):
            balances = bal_data.get(field)
            if isinstance(balances, dict):
                coins.update(dict.fromkeys(balances))

        adopted, unadoptable = [], []
        for coin in coins:
            if str(coin).strip().upper() in SPOT_NON_POSITION_ASSETS:
                continue
            base = _base_symbol(coin)
            if not base or base in current_syms:
                continue
            if base in skip_bases:
                continue
            if base in claimed_spot:
                continue
            exch_amt = _spot_effective_balance_or_none(bal_data, coin)
            if exch_amt is None:
                unadoptable.append(base)
                continue
            if exch_amt <= 1e-8:
                continue
            try:
                ticker_reservation = try_consume_api_call(
                    "spot_reconcile_adopt_fetch_ticker",
                    critical=True,
                    return_reservation=True,
                )
            except Exception as exc:
                bot._log_error("spot orphan adoption ticker budget", exc)
                break
            if not ticker_reservation:
                log_event(
                    " Spot orphan adoption deferred: API budget exhausted",
                    "WARN",
                )
                break
            try:
                symbol = f"{base}/USDT"
                ticker = bot.ex.fetch_ticker(symbol)
                price = _spot_ticker_price(ticker, symbol)
                if not (math.isfinite(price) and price > 0):
                    raise ValueError(
                        "spot orphan ticker returned no positive price"
                    )
            except Exception:
                if isinstance(ticker_reservation, ApiCallReservation):
                    try:
                        record_api_error(
                            "spot_reconcile_adopt_fetch_ticker",
                            ticker_reservation,
                        )
                    except Exception:
                        pass
                price = 0.0
            if not (math.isfinite(price) and price > 0):
                unadoptable.append(base)
                continue
            value_usdt = exch_amt * price
            if (not math.isfinite(value_usdt)
                    or value_usdt > _SPOT_ORPHAN_MAX_USDT):
                unadoptable.append(base)
                continue
            if value_usdt < _SPOT_DUST_USDT:
                continue
            with close_lock(base, bot_name=bot.BOT_NAME) as got:
                if not got or base in bot.state.keys():
                    continue
                confirmed_amount = _fetch_spot_total(bot, base)
                if confirmed_amount is None or confirmed_amount <= 1e-8:
                    continue
                exch_amt = confirmed_amount
                value_usdt = exch_amt * price
                if not _SPOT_DUST_USDT <= value_usdt <= _SPOT_ORPHAN_MAX_USDT:
                    continue
                if _try_claim(bot.BOT_NAME, base, "SPOT", "ADOPTING") is not True:
                    continue
                adopted_state = None
                try:
                    from core.clock import now_utc as _now_utc
                    from bot_utils.trade_state import add_position_if_absent

                    adopted_state = {
                        "buy": price,
                        "buy_time": _now_utc().strftime("%Y-%m-%d %H:%M:%S"),
                        "amount": exch_amt,
                        "invested_usdt": value_usdt,
                        "original_amount": exch_amt,
                        "highest": price,
                        "initial_entry_fee": 0.0,
                        "fees_paid": 0.0,
                        "partial_sold": False,
                        "break_even": False,
                        "be_active": False,
                        "adopted": True,
                    }
                    added = add_position_if_absent(
                        bot.state, base, adopted_state
                    )
                    if added is None:
                        current_syms.add(base)
                        log_event(
                            f" Spot orphan adoption {base} was superseded by "
                            "current local state; replacement retained",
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
                        pending = promote_position_generation(
                            bot.state,
                            base,
                            pending_fields,
                            adopted_state,
                            create_fields=pending_row,
                        )
                        if pending is None:
                            current_syms.add(base)
                            log_event(
                                f" Spot orphan adoption {base} state failure "
                                "was superseded; replacement retained",
                                "WARN",
                            )
                            continue
                        if pending is False:
                            raise RuntimeError("state.add returned False")
                    current_syms.add(base)
                    adopted.append(base)
                except Exception as exc:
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
                            recovered = promote_position_generation(
                                bot.state,
                                base,
                                pending_fields,
                                adopted_state,
                                create_fields=pending_row,
                            )
                        except Exception as state_exc:
                            bot._log_error(
                                f"mark adopted claim pending {base}",
                                state_exc,
                            )
                    if recovered is True:
                        current_syms.add(base)
                        adopted.append(base)
                        bot._log_error(f"spot adopt orphan {base}", exc)
                        continue
                    if recovered is None and bot.state.has(base):
                        current_syms.add(base)
                        log_event(
                            f" Spot orphan adoption {base} failed after a "
                            "replacement generation won; replacement retained",
                            "WARN",
                        )
                        bot._log_error(f"spot adopt orphan {base}", exc)
                        continue
                    try:
                        claim_released = remove_open_position(bot.BOT_NAME, base)
                        if claim_released is not True:
                            raise RuntimeError(
                                "remove_open_position did not return True"
                            )
                    except Exception as release_exc:
                        bot._log_error(
                            f"spot release orphan claim {base}",
                            release_exc,
                        )
                    bot._log_error(f"spot adopt orphan {base}", exc)
                    unadoptable.append(base)

        if adopted:
            log_event(
                f" Spot reconciliation: ADOPTED {len(adopted)} untracked "
                f"balance(s)  now managed: {', '.join(sorted(adopted))}",
                "WARN")
            try:
                if not bool(getattr(bot, "simulation", True)):
                    send_telegram(
                        TELEGRAM_TOKEN,
                        TELEGRAM_CHAT_ID,
                        f" [{bot.BOT_NAME}] Adopted {len(adopted)} untracked "
                        f"spot balance(s):\n{', '.join(sorted(adopted))}\n"
                        f"Now managed (stop-loss + trailing).",
                    )
            except Exception:
                pass
        if unadoptable:
            log_event(
                f" Spot reconciliation: {len(unadoptable)} balance(s) "
                f"could NOT be adopted (no price)  review manually: "
                f"{', '.join(sorted(unadoptable))}",
                "WARN")
    except Exception as err:
        bot._log_error("spot orphan adoption", err)


# 
# Startup reconciliation (called once from SpotBot.run())
# 


def _emit_spot_position_integrity(
    bot,
    bal_data: dict,
    *,
    telemetry_phase: str,
    entry_recovery_generation: int | None = None,
) -> dict:
    """Audit State/Claim/Balance layers from an already-fetched snapshot."""
    from core.database import get_open_positions_db, _base_symbol
    from trading.runtime_observability import emit_startup_integrity

    state_rows = bot.state.get_all()
    managed = set(state_rows)
    try:
        claims = get_open_positions_db(bot.BOT_NAME)
    except Exception:
        claims = []
    for claim in claims:
        base = _base_symbol(claim.get("symbol", ""))
        if base:
            managed.add(base)
    exchange_layer = {}
    for base in managed:
        amount = _spot_effective_balance_or_none(bal_data, base)
        if amount is None:
            exchange_layer[base] = {"amount": None, "direction": "SPOT"}
        elif amount > 1e-8:
            exchange_layer[base] = {"amount": amount, "direction": "SPOT"}
    report = emit_startup_integrity(
        bot_name=bot.BOT_NAME,
        mode="LIVE",
        state_rows=state_rows,
        exchange_rows=exchange_layer,
        telemetry_phase=telemetry_phase,
    )
    record_integrity = getattr(bot, "_record_position_integrity_health", None)
    if callable(record_integrity):
        record_integrity(report, telemetry_phase=telemetry_phase)
    if (
        entry_recovery_generation is not None
        and report.get("ok") is True
        and report.get("claims_available") is True
        and report.get("metadata_complete") is True
    ):
        lock = getattr(bot, "_position_integrity_health_lock", None)

        def _complete() -> None:
            if any(row.get("entry_price_unverified") for row in bot.state.get_all().values()):
                return
            if int(getattr(bot, "_spot_entry_recovery_generation", 0)) == int(
                entry_recovery_generation
            ):
                bot._spot_entry_recovery_blocked = False

        if lock is None:
            _complete()
        else:
            with lock:
                _complete()
    return report


def _snapshot_spot_claims(bot) -> list[dict] | None:
    from core.database import get_open_positions_db

    try:
        return get_open_positions_db(bot.BOT_NAME)
    except Exception as error:
        bot._log_error("ghost position detection", error)
        return None


def _spot_claim_is_current(bot, base, expected):
    from core.database import get_open_positions_db, _base_symbol

    active = [claim for claim in get_open_positions_db(bot.BOT_NAME)
              if _base_symbol(claim.get("symbol")) == base]
    return active == [expected]


def _recover_spot_claim_only_close(bot, base, pos) -> bool:
    from bot_utils.trade_state import same_position_generation
    from core.symbol_locks import close_lock

    restored = _state_from_spot_db_position(
        pos, pos.get("amount"), bot_name=bot.BOT_NAME, mode_is_sim=bot.simulation,
    )
    if not same_position_generation(restored, restored) or any(restored.get(key) for key in (
        "accounting_pending", "accounting_already_booked", "accounting_pending_partials",
        "unpriced_external_partials", "entry_fee_finalization_pending",
    )):
        return False

    with close_lock(base, bot_name=bot.BOT_NAME) as got:
        if not got or bot.state.has(base) or not _spot_claim_is_current(bot, base, pos):
            return False
        if _fetch_spot_total(bot, base) != 0.0:
            return False
        if not _record_spot_offline_close(bot, base, restored, missing_claim=pos):
            return False
        return _remove_booked_spot_offline_close(bot, base, restored)


def _rehydrate_spot_claims(bot, bal_data: dict, claims: list[dict] | None) -> bool:
    """Restore missing local rows from owned SQLite claims before adoption."""
    from core.logger import log_event
    from core.symbol_locks import close_lock

    previous_missing = getattr(bot, "_spot_missing_claims", {})
    missing_claims = bot._spot_missing_claims = {}
    if claims is None:
        return False

    corrupt_ghost_syms = set(getattr(bot, "_spot_corrupt_ghost_bases", set()) or set())
    seen_ghost_bases = set()
    ghost_scan_completed = False
    unresolved_claim = False
    try:
        from core.database import _base_symbol
        rehydrated = []
        current_syms = set(bot.state.keys())
        for pos in claims:
            sym = pos.get("symbol", "")
            base = _base_symbol(sym)
            if not base:
                continue
            seen_ghost_bases.add(base)
            if base in current_syms:
                continue
            # Verify the coin actually exists on exchange
            exch_amt = _spot_effective_balance_or_none(bal_data, sym)
            if (exch_amt is None or exch_amt <= 1e-8) and base != sym:
                base_amt = _spot_effective_balance_or_none(bal_data, base)
                if base_amt is not None:
                    exch_amt = base_amt
            if exch_amt is None or exch_amt <= 1e-8:
                from core.database import _strict_claim_extra_object
                recovery_extra = _strict_claim_extra_object(pos.get("extra_json")) or {}
                terminal_snapshot=_terminal_spot_claim_recovery_snapshot(pos,recovery_extra,
                    bot_name=bot.BOT_NAME,mode_is_sim=bot.simulation)
                if not (recovery_extra.get("entry_price_unverified") is True
                        or recovery_extra.get("entry_basis_pending_closes")or terminal_snapshot is not None):
                    if (exch_amt == 0.0 and pos.get("bot_name") == bot.BOT_NAME
                            and pos.get("state") == "OPEN" and pos.get("position_type") == "SPOT"):
                        if previous_missing.get(base) == pos:
                            if _recover_spot_claim_only_close(bot, base, pos):
                                continue
                        else:
                            missing_claims[base] = pos
                    unresolved_claim = True
                    continue
            with close_lock(base, bot_name=bot.BOT_NAME) as got:
                if not got:
                    unresolved_claim = True
                    continue
                if base in bot.state.keys():
                    continue
                if not _spot_claim_is_current(bot, base, pos):
                    unresolved_claim = True
                    continue
                # Restore claim quantity first. A smaller wallet reading is only
                # an observation until the usual periodic partial-confirmation path.
                claim_amount = _positive_float_or_none(pos.get("amount"))
                confirmed_present = exch_amt is not None and exch_amt > 1e-8
                restore_amount = claim_amount if confirmed_present else exch_amt
                restored = _state_from_spot_db_position(
                    pos, restore_amount, bot_name=bot.BOT_NAME, mode_is_sim=bot.simulation,
                )
                if restored is None:
                    corrupt_ghost_syms.add(base)
                    log_event(
                        f" Crash recovery: skipped corrupt SQLite spot row for {sym}",
                        "WARN",
                    )
                    continue
                corrupt_ghost_syms.discard(base)
                from bot_utils.trade_state import (
                    add_position_if_absent,
                    promote_position_generation,
                )

                added = add_position_if_absent(bot.state, base, restored)
                if added is None:
                    current_syms.add(base)
                    log_event(
                        f" Crash recovery: {base} rehydrate was superseded by "
                        "current local state; replacement retained",
                        "WARN",
                    )
                    continue
                if added is False:
                    pending_fields = {
                        "claim_registry_pending": True,
                        "claim_registry_pending_reason": (
                            "rehydrate state.add returned False"
                        ),
                    }
                    pending_row = dict(restored)
                    pending_row.update(pending_fields)
                    pending = promote_position_generation(
                        bot.state,
                        base,
                        pending_fields,
                        restored,
                        create_fields=pending_row,
                    )
                    if pending is None:
                        current_syms.add(base)
                        log_event(
                            f" Crash recovery: {base} rehydrate state failure "
                            "was superseded; replacement retained",
                            "WARN",
                        )
                        continue
                    if pending is False:
                        raise RuntimeError(f"state.add returned False for {base}")
                current_syms.add(base)
                rehydrated.append(base)
        ghost_scan_completed = True
        if rehydrated:
            log_event(
                f" Crash recovery: re-hydrated {len(rehydrated)} "
                f"ghost position(s) from SQLite: {rehydrated}",
                "WARN"
            )
    except Exception as gh_err:
        bot._log_error("ghost position detection", gh_err)

    if ghost_scan_completed:
        corrupt_ghost_syms.intersection_update(seen_ghost_bases)
    bot._spot_corrupt_ghost_bases = corrupt_ghost_syms
    bot._spot_claim_rehydrate_pending = unresolved_claim or not ghost_scan_completed
    return ghost_scan_completed


def _reconcile_spot_claims_and_orphans(bot, bal_data, trades, claims, *, rehydrate):
    from core.database import _base_symbol

    if rehydrate and not _rehydrate_spot_claims(bot, bal_data, claims):
        return
    prior_claim_bases = {_base_symbol(claim.get("symbol")) for claim in claims or ()}
    _adopt_spot_orphans(
        bot, bal_data,
        skip_bases=set(trades) | prior_claim_bases | getattr(bot, "_spot_corrupt_ghost_bases", set()),
    )


def startup_reconciliation(bot) -> None:
    """Boot-time spot reconciliation.

    Cases handled (per balanced/aggressive original):
      Local says we hold X coins, exchange shows 0  phantom, remove.
      Local says we hold X, exchange shows < X  drift, adjust amount.
      Local says we hold X, exchange shows > X  manual buy, log only.
      SQLite has position, JSON doesn't  rehydrate (ghost recovery).
    """
    from core.logger import log_event

    bot._spot_claim_rehydrate_pending = True
    bot._spot_missing_claims = {}
    trades = bot.state.get_all()
    claims = _snapshot_spot_claims(bot)
    entry_recovery_generation = int(
        getattr(bot, "_spot_entry_recovery_generation", 0)
    )

    bal_data = None
    try:
        api_reservation = try_consume_api_call(
            "spot_reconcile_startup_fetch_balance",
            critical=True,
            return_reservation=True,
        )
        if not api_reservation:
            return
        try:
            bal_data = bot.ex.fetch_balance()
            if not _spot_balance_snapshot_rows_valid(bal_data):
                raise TypeError(
                    "spot startup balance returned malformed balance data"
                )
        except Exception:
            if isinstance(api_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "spot_reconcile_startup_fetch_balance",
                        api_reservation,
                    )
                except Exception:
                    pass
            raise
    except Exception as e:
        bot._log_error("startup reconciliation fetch_balance", e)
        return

    if trades:
        # Safety gate: if we hold positions but the balance read shows NONE of
        # them, treat it as an empty/partial fetch and skip removing anything.
        present = sum(1 for sym in trades
                      if _spot_balance_present_or_unclear(bal_data, sym))
        if present == 0:
            log_event(
                f" Spot reconciliation: fetch_balance shows none of "
                f"{len(trades)} held coin(s); verifying each missing coin "
                f"before any offline-close booking.", "WARN")

        strikes = getattr(bot, "_recon_missing_strikes", None)
        if strikes is None:
            strikes = bot._recon_missing_strikes = {}

        removed = []
        adjusted = []
        for sym, d in list(trades.items()):
            if d.get("entry_price_unverified") or d.get("entry_basis_pending_closes"):
                from bot_utils.spot_exits import service_spot_entry_basis
                if not service_spot_entry_basis(bot, sym, d):
                    strikes.pop(sym, None)
                    continue
            local_amt = _spot_state_amount_or_none(d)
            if local_amt is None:
                strikes.pop(sym, None)
                continue
            exch_amt = _spot_effective_balance_or_none(bal_data, sym)
            if exch_amt is None:
                strikes.pop(sym, None)
                continue
            if exch_amt >= 1e-8:
                strikes.pop(sym, None)
            if exch_amt < 1e-8:
                # Do NOT remove on a single startup read  it may be a
                # partial/transient balance fetch. Seed the shared strike
                # counter; the periodic reconcile confirms (2 consecutive
                # misses) before removing + booking the offline-close.
                if _gate_missing_for_removal(bot, sym, dict(d), strikes):
                    removed.append(sym)
            elif (exch_amt < local_amt * 0.95
                  and not _is_fresh_position(d, bot.RECONCILE_INTERVAL_SEC)):
                # Skip shrinking a just-opened position whose balance may
                # not have propagated yet (M-7).
                if _apply_spot_external_partial_if_confirmed(
                        bot, sym, dict(d), exch_amt):
                    adjusted.append(f"{sym}: {local_amt:.6f}{exch_amt:.6f}")
                continue

        if removed:
            log_event(
                f" Spot reconciliation: removed {len(removed)} "
                f"phantom position(s): {', '.join(removed)}", "WARN"
            )
        if adjusted:
            log_event(
                f" Spot reconciliation: adjusted amounts: "
                f"{', '.join(adjusted)}", "WARN"
            )
        if not removed and not adjusted:
            log_event(
                f" Spot reconciliation: {bot.state.count()} position(s) "
                f"in sync with exchange", "INFO"
            )

    _reconcile_spot_claims_and_orphans(bot, bal_data, trades, claims, rehydrate=True)
    try:
        _emit_spot_position_integrity(
            bot,
            bal_data,
            telemetry_phase="startup",
            entry_recovery_generation=entry_recovery_generation,
        )
    except Exception:
        pass


# 
# Reconcile-thread Mixin
# 

class ReconcileMixin:
    """Periodic reconciliation thread body  drift check between local
    state and exchange wallet."""

    def _reconcile_loop(self):
        """Thread body: every RECONCILE_INTERVAL_SEC, run an exchange drift
        check. Skipped in SIMULATION mode (no real wallet to compare against).
        """
        from config.exchange_config import refresh_exchange_clock
        from core.logger import log_event, send_telegram
        from core.symbol_locks import gc_idle_locks
        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

        if self.simulation:
            # SIM has no exchange wallet to reconcile. It can still carry a
            # durable post-state TCA WAL after a crash or transient DB fault.
            while not self._shutdown_event.is_set():
                self._shutdown_event.wait(timeout=self.GC_LOCKS_INTERVAL_SEC)
                if self._shutdown_event.is_set():
                    return
                refresh_exchange_clock(self.ex)
                try:
                    self._recover_simulated_entry_tca_pending()
                except Exception as e:
                    try:
                        self._log_error("SIM TCA recovery", e)
                    except Exception:
                        pass
                try:
                    reaped = self.ex.reap_dead_thread_clones()
                    if reaped:
                        log_event(
                            f"[maintenance] reaped {reaped} exchange clones",
                            "INFO",
                        )
                except (AttributeError, TypeError):
                    pass
                except Exception as e:
                    log_event(
                        f"[maintenance] exchange clone reaper failed: {e}",
                        "WARN",
                    )
                try:
                    n = gc_idle_locks()
                    if n:
                        log_event(f"[maintenance] dropped {n} idle locks", "INFO")
                except Exception as e:
                    log_event(f"[maintenance] gc_idle_locks failed: {e}", "WARN")
            return

        log_event(
            f"Reconcile thread started (interval: "
            f"{self.RECONCILE_INTERVAL_SEC}s)",
            "INFO"
        )

        last_gc = 0.0
        while not self._shutdown_event.is_set():
            # Sleep first  startup_reconciliation already ran
            if self._shutdown_event.wait(timeout=self.RECONCILE_INTERVAL_SEC):
                return

            refresh_exchange_clock(self.ex)

            # GC idle symbol locks
            now = time.monotonic()
            if now - last_gc >= self.GC_LOCKS_INTERVAL_SEC:
                last_gc = now
                try:
                    reaped = self.ex.reap_dead_thread_clones()
                    if reaped:
                        log_event(
                            f"[maintenance] reaped {reaped} exchange clones",
                            "INFO",
                        )
                except (AttributeError, TypeError):
                    pass
                except Exception as e:
                    log_event(
                        f"[maintenance] exchange clone reaper failed: {e}",
                        "WARN",
                    )
                try:
                    n = gc_idle_locks()
                    if n:
                        log_event(f"[maintenance] dropped {n} idle locks", "INFO")
                except Exception as e:
                    log_event(f"[maintenance] gc_idle_locks failed: {e}", "WARN")

            # Exchange drift check
            try:
                from core.spot_bot_scan import _retry_spot_unsubmitted_checkpoints
                for sym, proof in _retry_spot_unsubmitted_checkpoints(self):
                    proof.note_lifecycle(self, sym, cleanup=True)
                entry_recovery_generation = int(
                    getattr(self, "_spot_entry_recovery_generation", 0)
                )
                trades = self.state.get_all()
                retry_claims = getattr(self, "_spot_claim_rehydrate_pending", False)
                claims = _snapshot_spot_claims(self) if retry_claims else None
                api_reservation = try_consume_api_call(
                    "spot_reconcile_periodic_fetch_balance",
                    critical=True,
                    return_reservation=True,
                )
                if not api_reservation:
                    self._spot_missing_claims = {}
                    continue
                try:
                    bal_data = self.ex.fetch_balance()
                    if not _spot_balance_snapshot_rows_valid(bal_data):
                        raise TypeError(
                            "spot periodic balance returned malformed balance data"
                        )
                except Exception:
                    if isinstance(api_reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "spot_reconcile_periodic_fetch_balance",
                                api_reservation,
                            )
                        except Exception:
                            pass
                    raise
                phantoms = []
                adjusted = []
                present = sum(1 for sym in trades
                              if _spot_balance_present_or_unclear(bal_data, sym))
                if trades and present == 0:
                    log_event(
                        f"[{self.BOT_NAME}] reconcile balance shows none of "
                        f"{len(trades)} held coin(s); verifying per coin",
                        "WARN")
                strikes = getattr(self, "_recon_missing_strikes", None)
                if strikes is None:
                    strikes = self._recon_missing_strikes = {}
                for sym, d in list(trades.items()):
                    if d.get("entry_price_unverified") or d.get("entry_basis_pending_closes"):
                        from bot_utils.spot_exits import service_spot_entry_basis
                        if not service_spot_entry_basis(self, sym, d):
                            strikes.pop(sym, None)
                            continue
                    local_amt = _spot_state_amount_or_none(d)
                    if local_amt is None:
                        strikes.pop(sym, None)
                        continue
                    exch_amt = _spot_effective_balance_or_none(bal_data, sym)
                    if exch_amt is None:
                        strikes.pop(sym, None)
                        continue
                    if exch_amt >= 1e-8:
                        strikes.pop(sym, None)
                    if exch_amt < 1e-8:
                        # Shared strike gate: 2 consecutive misses before
                        # removing + booking the offline-close, so a single
                        # transient zero can't drop a live position.
                        if _gate_missing_for_removal(self, sym, d, strikes):
                            phantoms.append(sym)
                    elif (abs(local_amt - exch_amt) / local_amt > 0.05
                          and exch_amt < local_amt
                          and not _is_fresh_position(d, self.RECONCILE_INTERVAL_SEC)):
                        # Skip shrinking a just-opened position whose balance
                        # may not have propagated yet (M-7).
                        if _apply_spot_external_partial_if_confirmed(
                                self, sym, dict(d), exch_amt):
                            adjusted.append(f"{sym}: {local_amt:.6f}{exch_amt:.6f}")
                        continue
                if phantoms:
                    log_event(
                        f" Periodic reconciliation: removed "
                        f"{len(phantoms)} externally-closed: "
                        f"{', '.join(phantoms)}", "WARN"
                    )
                    try:
                        if not bool(getattr(self, "simulation", True)):
                            send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                                f" [{self.BOT_NAME}] Reconciliation: "
                                f"{len(phantoms)} position(s) closed externally:\n"
                                f"{', '.join(phantoms)}"
                            )
                    except Exception:
                        pass
                if adjusted:
                    log_event(
                        f" Periodic reconciliation: adjusted "
                        f"{len(adjusted)}: {', '.join(adjusted)}", "WARN"
                    )
                _reconcile_spot_claims_and_orphans(self, bal_data, trades, claims, rehydrate=retry_claims)
                _emit_spot_position_integrity(
                    self,
                    bal_data,
                    telemetry_phase="reconcile",
                    entry_recovery_generation=entry_recovery_generation,
                )
            except Exception as e:
                self._spot_missing_claims = {}
                # Transient network blips (DNS fail, SSL EOF, timeout) are not
                # bugs  log them compactly and retry next cycle instead of
                # spamming the error log with full tracebacks.
                try:
                    from bot_utils.network_retry import is_transient_network
                    _net = is_transient_network(e)
                except Exception:
                    _net = False
                if _net:
                    log_event(
                        f"[{self.BOT_NAME}] reconcile skipped  network "
                        f"unreachable, retry next cycle ({type(e).__name__})",
                        "WARN")
                else:
                    self._log_error("periodic reconciliation", e)


def _terminal_spot_claim_recovery_snapshot(pos,extra,*,bot_name,mode_is_sim):
    """Recover owned terminal DATA, without asserting fill/flatness or ACK."""
    try:
        from bot_utils.state_persist import is_canonical_position_symbol,_valid_entry_basis_close_fragments
        from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
        from trading.spot_acquisition_basis import runtime_terminal_wal_subject
        if(type(pos)is not dict or type(extra)is not dict or type(bot_name)is not str
                or type(mode_is_sim)is not bool or pos.get('bot_name')!=bot_name
                or pos.get('state')!='OPEN' or pos.get('position_type')!='SPOT'
                or not is_canonical_position_symbol(pos.get('symbol'))
                or 'spot_acquisition_entry_v1'not in extra
                or extra.get('claim_release_pending')is True
                or extra.get('adopted')is True or extra.get('provisional')is True
                or extra.get('entry_price_unverified')is True
                or extra.get('entry_fee_finalization_pending')is True
                or not(extra.get('accounting_pending')is True or extra.get('accounting_already_booked')is True)):
            return None
        for key in('accounting_pending','accounting_already_booked','entry_price_unverified',
                'entry_fee_finalization_pending','provisional','adopted','claim_release_pending',
                'verified_flat_pending_accounting'):
            if key in extra and type(extra[key])is not bool:return None
        if('entry_basis_pending_closes'in extra
                and not _valid_entry_basis_close_fragments(extra['entry_basis_pending_closes'])):return None
        import copy
        snapshot={k:copy.deepcopy(v)for k,v in extra.items()if k in _CLAIM_EXTRA_FIELDS}
        from trading.spot_acquisition_basis import validated_claim_entry_subject_data
        subject=validated_claim_entry_subject_data(extra,bot_name=bot_name,
            symbol=pos['symbol'],mode_is_sim=mode_is_sim)
        if subject is None:return None
        snapshot.update(buy=subject['buy_price'],buy_time=subject['buy_time'],
            amount=pos['amount'],invested_usdt=pos['invested_usdt'])
        if any(_positive_float_or_none(snapshot[k])is None for k in('buy','amount','invested_usdt')):
            return None
        from datetime import datetime
        for key in('buy_time','accounting_pending_sell_time'):
            value=snapshot[key]
            if(type(value)is not str or len(value)!=19
                    or datetime.strptime(value,'%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d %H:%M:%S')!=value):return None
        subject=runtime_terminal_wal_subject(snapshot,pos['symbol'],bot_name=bot_name,mode_is_sim=mode_is_sim)
        if subject is None:return None
        return snapshot
    except Exception:return None
