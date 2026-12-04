"""
Shared 3-hour LIVE Telegram status summary.

The SpotBot and FuturesBot heartbeats share this report. Position estimates
use the state's cached last_price without exchange API calls.
"""
from __future__ import annotations

import math
import time


_STATUS_RETRY_SECONDS = 60.0


def _log_status_report_error(context: str, exc: Exception) -> None:
    try:
        from bot_utils.silent_log import silent_log

        silent_log(context, exc)
    except Exception:
        pass


def _retry_timestamp(now: float, interval_sec: float) -> float:
    retry_delay = min(_STATUS_RETRY_SECONDS, interval_sec)
    marker = now - max(0.0, interval_sec - retry_delay)
    # ``0.0`` is the public "never sent" sentinel. Preserve a negative
    # monotonic marker during very early process uptime so the retry remains
    # due after ``retry_delay`` instead of immediately.
    return marker if marker != 0.0 else -1e-12


def _finite_float_or_none(value):
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _positive_float_or_none(value):
    parsed = _finite_float_or_none(value)
    return parsed if parsed is not None and parsed > 0 else None


def _positions_summary(snapshot: dict, is_futures: bool):
    """Return (lines, total_unrealized_usdt). Branches on spot vs leveraged
    math. % is leveraged (margin) for futures/cross  matching the UI  and a
    plain price move for spot."""
    from bot_utils.futures_math import calc_unrealized_pnl, price_move_pct

    rows = []   # (pnl, side, symbol, pct)
    total = 0.0
    for sym, d in snapshot.items():
        try:
            entry = _positive_float_or_none(d.get("buy"))
            last = _positive_float_or_none(d.get("last_price"))
            if entry is None or last is None:
                continue
            if is_futures:
                side = d.get("position_type", "LONG")
                margin = _positive_float_or_none(d.get("invested_usdt"))
                lev = _positive_float_or_none(d.get("leverage"))
                if margin is None or lev is None:
                    continue
                pnl, pct = calc_unrealized_pnl(entry, last, margin, lev, side)
            else:
                side = "SPOT"
                amount = _positive_float_or_none(d.get("amount"))
                if amount is None:
                    continue
                pnl = amount * (last - entry)
                pct = price_move_pct(entry, last, "LONG")
            if not (math.isfinite(pnl) and math.isfinite(pct)):
                continue
            total += pnl
            rows.append((pnl, side, sym, pct))
        except Exception:
            continue
    rows.sort(reverse=True)   # best PnL first
    lines = [f" {sym} {side} {pct:+.1f}% ({pnl:+.2f})"
             for pnl, side, sym, pct in rows]
    return lines, total


def _futrend_settlement_status(settlement_host):
    """Read the strict current DAY port; display only an amount or a public code."""
    try:
        if (settlement_host is None or getattr(settlement_host, "BOT_NAME", None) != "FUTREND"
                or getattr(settlement_host, "simulation", None) is not False):
            return None, "futrend_settlement_host_unavailable"
        from trading.futrend_risk_day_v4 import read_actual_futrend_risk_day
        value = read_actual_futrend_risk_day(settlement_host)
    except Exception:
        # Do not forward exception text, source details or caller-supplied data.
        return None, "futrend_settlement_reader_unavailable"
    invalid = (None, "futrend_settlement_result_invalid")
    if (type(value) is not dict or type(value.get("schema")) is not int or value["schema"] != 2
            or value.get("kind") != "actual_futrend_risk_day_snapshot_v2"
            or type(value.get("qualified")) is not bool):
        return invalid
    reasons = value.get("pending_reasons")
    if (type(reasons) is not list or len(reasons) > 128
            or any(type(reason) is not str or not 0 < len(reason) <= 128
                   or any(char not in "abcdefghijklmnopqrstuvwxyz0123456789_" for char in reason)
                   for reason in reasons)):
        return invalid
    amount = value.get("total_profit")
    if value["qualified"]:
        if type(amount) is not float or not math.isfinite(amount) or reasons:
            return invalid
        return amount, None
    if amount is not None or not reasons:
        return invalid
    # Never echo unknown text, even when it resembles a syntactically valid code.
    public_reasons = (
        "actual_complete_day_snapshot_unavailable",
        "actual_day_source_inventory_changed",
        "actual_day_calendar_policy_differs",
        "actual_historical_day_revision_frontier_unproven",
        "actual_native_event_window_completeness_unproven",
        "explicit_coverage_lag_policy_missing",
        "actual_risk_clock_unavailable",
        "day_not_available_at_risk_snapshot",
        "economic_coverage_cutoff_after_risk_snapshot",
        "economic_coverage_lag_exceeds_explicit_policy",
    )
    for reason in public_reasons:
        if reason in reasons:
            return None, reason
    return None, "futrend_settlement_unqualified"


def maybe_send_hourly_status(*, bot_name: str, is_futures: bool,
                             simulation: bool, state, last_sent: float,
                             interval_sec: int = 10800,
                             safe_mode_active: bool = False,
                             settlement_host=None) -> float:
    """If at least ``interval_sec`` elapsed since ``last_sent``, build + send the
    status summary and return the new timestamp; otherwise return ``last_sent``
    unchanged. Safe to call every heartbeat (it self-throttles).

    Default cadence is every 3h (10800s) for all bots."""
    # This marker is process-local and never serialized, so wall-clock time
    # would only make cadence vulnerable to NTP/manual clock rollback.
    now = time.monotonic()
    interval = _finite_float_or_none(interval_sec)
    if interval is None or interval < 0.0:
        interval = 10800.0
    previous = _finite_float_or_none(last_sent)
    if previous is None:
        previous = 0.0
    elif previous > now:
        # Compatibility with an epoch marker from a caller surviving this
        # process-local contract change, and fail-safe handling of corruption.
        previous = 0.0
    if simulation:
        return now
    if previous != 0.0 and now - previous < interval:
        return previous

    try:
        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
        from core.logger import send_telegram
        from core.database import get_today_pnl
        from bot_utils.trade_state import state_row_is_accounting_remainder
    except Exception as exc:
        _log_status_report_error("3h status imports", exc)
        return _retry_timestamp(now, interval)

    try:
        if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
            return now

        try:
            snapshot = state.get_all() if state is not None else None
        except Exception as exc:
            _log_status_report_error("3h status positions", exc)
            snapshot = None
        positions_available = isinstance(snapshot, dict) and all(
            isinstance(row, dict) for row in snapshot.values()
        )
        exposure = {}
        accounting_count = 0
        if positions_available:
            for symbol, row in snapshot.items():
                if (row.get("verified_flat_pending_accounting") is True
                        or state_row_is_accounting_remainder(row)):
                    accounting_count += 1
                else:
                    exposure[symbol] = row
        lines, unreal = _positions_summary(exposure, is_futures)
        open_count = str(len(exposure)) if positions_available else "unknown"
        unpriced_count = len(exposure) - len(lines)

        realized = None
        settlement_reason = None
        if bot_name == "FUTREND" and simulation is False:
            realized, settlement_reason = _futrend_settlement_status(settlement_host)
        else:
            try:
                pnl = get_today_pnl(bot_name, mode_is_sim=simulation)
                if pnl.get("profit_available") is True:
                    realized = _finite_float_or_none(pnl.get("total_profit"))
                    if realized is None:
                        raise ValueError("today PnL is not finite")
            except Exception as exc:
                _log_status_report_error("3h status realized PnL", exc)

        mode = "LIVE" if not simulation else "SIM"
        sm = "  SAFE_MODE" if safe_mode_active else ""
        realized_text = (
            f"{realized:+.2f} USDT" if realized is not None else "unknown"
        )
        if realized is None and settlement_reason is not None:
            realized_text += f" ({settlement_reason})"
        if not positions_available:
            unrealized_text = "unknown"
        elif unpriced_count:
            unrealized_text = (
                f"{unreal:+.2f} USDT (priced subset)" if lines else "unknown"
            )
        else:
            unrealized_text = f"{unreal:+.2f} USDT"
        header = (f" [{bot_name}] status 3h ({mode}){sm}\n"
                  f"Open: {open_count}  Realized today: {realized_text}\n"
                  f"Unrealized: {unrealized_text}")
        if accounting_count:
            header += f"\nAccounting remnants: {accounting_count}"
        # Cap the position list so a big book can't blow past Telegram's
        # message limit; the total still reflects ALL positions.
        MAX_LINES = 20
        body = "\n".join(lines[:MAX_LINES])
        if len(lines) > MAX_LINES:
            body += f"\n (+{len(lines) - MAX_LINES} more)"
        if unpriced_count:
            suffix = f"(open positions awaiting valid price: {unpriced_count})"
            body = f"{body}\n{suffix}" if body else suffix
        if body:
            header += "\n" + body
        elif positions_available:
            header += "\n(no open positions)"

        accepted = send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID, header)
        if accepted is False:
            raise RuntimeError("3h status Telegram message was not accepted")
    except Exception as exc:
        # Never let a status-report problem disturb the heartbeat loop.
        _log_status_report_error("3h status send", exc)
        return _retry_timestamp(now, interval)
    return now
