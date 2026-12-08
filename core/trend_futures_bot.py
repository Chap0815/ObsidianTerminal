"""
core/trend_futures_bot.py  Per-coin LEVERAGED trend-following futures bot.

A DIRECTIONAL long/flat trend-follower on perpetual futures  NOT market-neutral
(that's CrossBot). Reuses FuturesBot's whole lifecycle (connect, state, ticker
cache, safe-mode, daily killswitch, reconcile, emergency-close) and overrides
only the two trading loops:

  _scan_loop  TREND engine: every TREND_CHECK_MINUTES, fetch OHLCV for the
                    universe + every held coin, compute the SMA-ensemble signal
                    (trading/trend_signal.py), OPEN longs on a new trend, CLOSE on
                    trend-off (with hysteresis).
  _monitor_loop  fast safety net (~MONITOR_INTERVAL): per held position a
                    price-based hard stop (INITIAL_STOP_LOSS), a liquidation-buffer
                    guard (LIQ_SAFETY_PCT), and the inherited daily killswitch.

Historical research does not establish future returns or a loss bound.
Leverage amplifies exposure and losses. Effective leverage may be FRACTIONAL:
the bot sizes notional = margin * LEVERAGE and sends ceil(LEVERAGE)
to the exchange as the integer cap. Long-only by design. SIM-first.
"""
from __future__ import annotations

import math
import time
from contextlib import nullcontext
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from shared_limits import normalize_gate_mode
from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.safe_numeric import (
    parse_ohlcv_closes,
    safe_liq_safety_pct,
    safe_stop_loss_pct,
)
from bot_utils.state_persist import persisted_epoch_ttl_active
from bot_utils.trade_state import state_exposure_count
from core.futures_bot import FuturesBot
from core.cross_bot import _is_crypto_base   # shared crypto-only perp filter
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    order_id_text_or_none,
)
from trading.trend_signal import is_in_trend, params_from_cfg, has_full_history
from trading.entry_quality import EntryQuality, score_futrend_entry
from trading.vol_target import (realized_vol, vol_target_multiplier,
                                basket_median_vol)


def _liq_refresh_active(bot, base: str, row: dict, interval: float) -> bool:
    deadlines = getattr(bot, "_liq_refresh_deadlines", None)
    if not isinstance(deadlines, dict):
        deadlines = {}
        bot._liq_refresh_deadlines = deadlines
    return persisted_epoch_ttl_active(
        deadlines,
        base,
        enabled=True,
        expires_at=row.get("liq_next_check_at"),
        max_ttl_sec=interval,
    )


def _entry_inflight_active(bot, base: str, expires_at) -> bool:
    from core.clock import now_ms

    deadlines = getattr(bot, "_entry_inflight_deadlines", None)
    if not isinstance(deadlines, dict):
        deadlines = {}
        bot._entry_inflight_deadlines = deadlines
    return persisted_epoch_ttl_active(
        deadlines,
        base,
        enabled=True,
        expires_at=expires_at,
        max_ttl_sec=120.0,
        epoch_now=now_ms() / 1000.0,
    )


class TrendFuturesBot(FuturesBot):
    BOT_NAME = "FUTREND"
    BUY_PREFIX = "ftr"
    NEWS_MODULE_PATH = ""  # no LLM/news  see _news override

    #  No news/LLM: satisfy FuturesBot.run()'s `_ = self._news` probe 
    @property
    def _news(self):
        return None

    #  Config helpers 
    def _f(self, key, default):
        try:
            value = float(self.C(key, default))
        except Exception:
            return default
        return value if math.isfinite(value) else default

    def _i(self, key, default):
        try:
            return int(self._f(key, float(default)))
        except (TypeError, ValueError, OverflowError):
            return default

    def _entry_quality_min_score(self) -> float:
        from trading.futrend_entry_policy import futrend_entry_quality_min_score
        return futrend_entry_quality_min_score(self)

    def _entry_quality_filter_enabled(self) -> bool:
        from trading.futrend_entry_policy import futrend_entry_quality_filter_enabled
        return futrend_entry_quality_filter_enabled(self)

    def _timeframe(self) -> str:
        from trading.futrend_entry_policy import futrend_timeframe
        return futrend_timeframe(self)

    def _check_interval_sec(self) -> int:
        # How often to recompute the trend signal (one candle is the natural
        # cadence; keep the runtime boundary aligned with the UI contract.
        minutes = self._i("TREND_CHECK_MINUTES", 60)
        if not 5 <= minutes <= 240:
            minutes = 60
        return minutes * 60

    def _monitor_interval_sec(self) -> int:
        interval = self._i("MONITOR_INTERVAL", self.DEFAULT_MONITOR_INTERVAL)
        if not 5 <= interval <= 600:
            interval = self.DEFAULT_MONITOR_INTERVAL
        return interval

    def _bars_needed(self, p, *, services=None) -> int:
        from trading.futrend_flow_helpers import futrend_bars_needed
        return futrend_bars_needed(p)

    def _safe_float(self, value, default: float=0.0) -> float:
        from trading.futrend_close_policy import futrend_safe_float
        return futrend_safe_float(self, value, default)

    @staticmethod
    def _precision_amount_or_none(value):
        from trading.futrend_entry_policy import futrend_precision_amount_or_none
        return futrend_precision_amount_or_none(value)

    @staticmethod
    def _finite_float_or_none(value) -> float | None:
        from trading.futrend_close_policy import futrend_finite_float_or_none
        return futrend_finite_float_or_none(value)

    def _entry_contract_size(self, full: str, _fallback_reader) -> float:
        from trading.futrend_entry_policy import futrend_entry_contract_size
        return futrend_entry_contract_size(self, full, _fallback_reader)

    def _position_contract_size(self, full: str, row: dict, _fallback_reader, *, services=None) -> float:
        if services is None:
            services = _RuntimeFutrendCloseServices()
        from trading.futrend_close_policy import futrend_position_contract_size
        return futrend_position_contract_size(self, services, full, row, _fallback_reader)

    def _bool_cfg(self, key: str, default: bool = False) -> bool:
        value = self.C(key, default)
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        if isinstance(value, str):
            return value.strip().lower() in ("1", "true", "yes", "on")
        return bool(default)

    def _position_age_minutes(self, d: dict) -> Optional[float]:
        from trading.futrend_execution_policy import futrend_position_age_minutes

        def read_utc():
            from core.clock import now_utc
            return now_utc()
        return futrend_position_age_minutes(d, now_utc=read_utc)

    def _failed_entry_stop_hit(self, d: dict, move: float, high_move: float) -> bool:
        from trading.futrend_execution_policy import futrend_failed_entry_stop
        return futrend_failed_entry_stop(self, d, move, high_move)

    def _pre_activation_giveback_stop_hit(self, d: dict, move: float, high_move: float) -> bool:
        from trading.futrend_execution_policy import futrend_pre_activation_giveback_stop
        return futrend_pre_activation_giveback_stop(self, d, move, high_move)

    def _ticker_field(self, ticker: dict, *keys, default=None):
        from trading.futrend_entry_policy import futrend_ticker_field
        return futrend_ticker_field(self, ticker, *keys, default=default)

    def _entry_shadow_snapshot(self, base: str, full: str, ticker: dict, price: float, margin: float, eff_lev: float, entry_meta: Optional[dict]=None, *, services=None) -> dict:
        if services is None:
            services = _RuntimeFutrendEntryServices()
        from trading.futrend_entry_policy import futrend_entry_shadow_snapshot
        return futrend_entry_shadow_snapshot(self, services, base, full, ticker, price, margin, eff_lev, entry_meta)

    def _trailing_audit_log_interval_sec(self) -> float:
        try:
            interval = float(
                self.C("TRAILING_AUDIT_LOG_INTERVAL_SEC", 3_600) or 3_600
            )
        except Exception:
            interval = 3_600.0
        return max(30.0, interval) if math.isfinite(interval) else 3_600.0

    def _trailing_audit_signature(self, audit: dict) -> tuple:
        """Fields whose changes should be logged immediately.

        Price and move fields are still persisted to state; this signature only
        throttles high-volume structured telemetry.
        """
        return (
            bool(audit.get("trailing_enabled")),
            bool(audit.get("trailing_armed")),
            bool(audit.get("post_partial_trailing_active")),
            round(self._safe_float(audit.get("trailing_activation_pct")), 4),
            round(self._safe_float(audit.get("trailing_distance_pct")), 4),
            round(self._safe_float(audit.get("trailing_base_distance_pct")), 4),
        )

    def _trailing_audit_log_decision(
        self,
        base: str,
        audit: dict,
    ) -> dict | None:
        cache = getattr(self, "_trailing_audit_log_cache", None)
        if not isinstance(cache, dict):
            cache = {}
            self._trailing_audit_log_cache = cache
        sig = self._trailing_audit_signature(audit)
        now = time.monotonic()
        key = str(base)[:64]
        previous = cache.get(key)
        if not isinstance(previous, dict):
            reason = "initial"
            suppressed = 0
        else:
            last_seen = self._safe_float(previous.get("last_seen_at"), now)
            last_emit = self._safe_float(previous.get("last_emit_at"), now)
            suppressed = max(
                0, int(self._safe_float(previous.get("suppressed_count"), 0))
            )
            if now < last_seen:
                reason = "monotonic_reset"
            elif sig != previous.get("signature"):
                reason = "state_change"
            elif now - last_emit >= self._trailing_audit_log_interval_sec():
                reason = "reminder"
            else:
                previous["last_seen_at"] = now
                previous["suppressed_count"] = suppressed + 1
                cache.pop(key, None)
                cache[key] = previous
                return None
        cache.pop(key, None)
        cache[key] = {
            "signature": sig,
            "last_emit_at": now,
            "last_seen_at": now,
            "suppressed_count": 0,
        }
        while len(cache) > 64:
            cache.pop(next(iter(cache)))
        return {
            "emission_reason": reason,
            "suppressed_sample_count": suppressed,
        }

    def _should_log_trailing_audit(self, base: str, audit: dict) -> bool:
        """Compatibility wrapper for callers that only need a decision."""
        return self._trailing_audit_log_decision(base, audit) is not None

    #  Universe 
    def _is_in_cooldown(self, base: str) -> bool:
        try:
            from trading.cooldown_utils import check_in_cooldown
            return check_in_cooldown(getattr(self, "cool", None), base)
        except Exception:
            return True

    def _set_stop_cooldown(self, base: str, reason: str, profit_usdt: float,
                           log_event=None) -> None:
        try:
            from trading.cooldown_utils import should_cooldown_after_exit, set_cooldown
            if not should_cooldown_after_exit(reason, profit_usdt):
                return
            minutes = int(float(self.C("COOLDOWN_AFTER_SL", 120) or 0))
            if minutes <= 0:
                return
            with self._cooldown_lock:
                persisted = set_cooldown(
                    self.cool, base, minutes, self.COOLDOWN_FILE)
            if log_event:
                if persisted:
                    log_event(f"[{self.BOT_NAME}] {base}: cooldown "
                              f"{minutes}min after {reason}", "WAIT")
                else:
                    log_event(f"[{self.BOT_NAME}] {base}: cooldown active in "
                              f"memory but not persisted after {reason}",
                              "WARN")
        except Exception as e:
            try:
                self._log_error(
                    f"trend cooldown set {base}",
                    RuntimeError(type(e).__name__),
                )
            except Exception:
                pass

    def _post_partial_trailing(self, base_distance: float, d: dict) -> tuple[float, bool]:
        from trading.futrend_execution_policy import futrend_post_partial_trailing
        return futrend_post_partial_trailing(self, base_distance, d)

    def _handle_exit_recovery_gate(self, base: str, d: dict, *, services=None) -> bool:
        if services is None:
            services = _RuntimeFutrendFlowServices()
        from trading.futrend_flow_helpers import handle_futrend_exit_recovery_gate
        from trading.original_recovery_capture import observe_native_recovery_root
        return observe_native_recovery_root(
            self, handle_futrend_exit_recovery_gate, (self, services, base, d), {}
        )

    def _maybe_blacklist_bad_symbol(self, base: str, reason: str,
                                    profit_usdt: float, move_pct: float,
                                    log_event=None, recovery_row=None) -> bool:
        profit = self._finite_float_or_none(profit_usdt)
        if profit is None or profit >= 0:
            return True
        if str(self.C("BAD_SYMBOL_FILTER", True)).strip().lower() not in (
                "1", "true", "yes", "on"):
            return True
        try:
            from core.database import add_to_blacklist, get_recent_trades
            from bot_utils.trade_state import update_many_if_current

            def apply_decision(payload):
                if recovery_row is None:
                    add_to_blacklist(base, self.BOT_NAME, **payload)
                    return True
                import hashlib
                import json
                if recovery_row.get("accounting_pending_blacklist_checked") is True:
                    return True
                stored = recovery_row.get("accounting_pending_blacklist_decision")
                if stored is None:
                    identity = [self.BOT_NAME, base, self.simulation,
                                recovery_row.get("entry_id"), recovery_row.get("buy_time"),
                                recovery_row.get("accounting_pending_sell_time")]
                    stored = dict(payload, event_key=hashlib.sha256(
                        json.dumps(identity, separators=(",", ":")).encode("utf-8")).hexdigest())
                    if update_many_if_current(self.state, base,
                            {"accounting_pending_blacklist_decision": stored}, recovery_row) is not True:
                        return False
                if not isinstance(stored, dict):
                    return False
                add_to_blacklist(base, self.BOT_NAME, **stored)
                return update_many_if_current(self.state, base,
                    {"accounting_pending_blacklist_checked": True}, recovery_row) is True

            if recovery_row is not None:
                if recovery_row.get("accounting_pending_blacklist_checked") is True:
                    return True
                stored = recovery_row.get("accounting_pending_blacklist_decision")
                if stored is not None:
                    return apply_decision(stored)
            r = str(reason or "").lower()
            single_stop_pct = self._f("SINGLE_STOP_MIN_LOSS_PCT", 5.0)
            if not 0.0 <= single_stop_pct <= 99.0:
                single_stop_pct = 5.0
            single_stop_hours = self._i("SINGLE_STOP_BLACKLIST_HOURS", 4)
            if not 0 <= single_stop_hours <= 87_600:
                single_stop_hours = 4
            move = self._finite_float_or_none(move_pct)
            if (move is not None and "stop-loss" in r
                    and move <= -abs(single_stop_pct)
                    and single_stop_hours > 0):
                if not apply_decision(dict(loss_usdt=profit, hours=single_stop_hours,
                        reason=f"futrend single stop {move:.2f}%", incremental=True)):
                    return False
                if log_event:
                    log_event(f"[{self.BOT_NAME}] {base}: bad-symbol pause "
                              f"{single_stop_hours}h after {move:.2f}% stop",
                              "WARN")
                return True

            loss_count_min = max(1, self._i("BAD_SYMBOL_LOSS_COUNT", 2))
            lookback_days = max(1, self._i("BAD_SYMBOL_LOOKBACK_DAYS", 1))
            if not 1 <= loss_count_min <= 40:
                loss_count_min = 2
            if not 1 <= lookback_days <= 3650:
                lookback_days = 1
            total_loss_min = max(0.0, self._f("BAD_SYMBOL_MIN_TOTAL_LOSS_USDT", 6.0))
            hours = self._i("BAD_SYMBOL_BLACKLIST_HOURS", 24)
            if not 0 <= hours <= 87_600:
                hours = 24
            if hours <= 0:
                return True
            recent = get_recent_trades(self.BOT_NAME, limit=40, days=lookback_days,
                                       mode_is_sim=self.simulation)
            losses = []
            for t in recent:
                if str(t.get("symbol", "")).upper() != base.upper():
                    continue
                pnl = self._finite_float_or_none(t.get("profit_usdt"))
                if pnl is not None and pnl < 0:
                    losses.append(pnl)
            total_loss = abs(sum(losses))
            if len(losses) >= loss_count_min or total_loss >= total_loss_min:
                if not apply_decision(dict(
                    loss_usdt=total_loss or abs(profit), hours=hours,
                    reason=(f"futrend repeated damage: {len(losses)} losses, "
                            f"-{total_loss:.2f} USDT/{lookback_days}d"),
                    incremental=False,
                )):
                    return False
                if log_event:
                    log_event(f"[{self.BOT_NAME}] {base}: bad-symbol pause "
                              f"{hours}h ({len(losses)} losses, -{total_loss:.2f} "
                              f"USDT)", "WARN")
            return True
        except Exception as e:
            self._log_error(f"trend bad-symbol filter {base}", e)
            return False

    def _build_universe(self, *, services=None) -> Dict[str, str]:
        if services is None:
            services = _RuntimeFutrendFlowServices()
        from trading.futrend_flow_helpers import run_futrend_build_universe
        return run_futrend_build_universe(self, services)

    def _fetch_closes(self, full_symbol: str, need: int, *, services=None) -> Optional[List[float]]:
        if services is None:
            services = _RuntimeFutrendFlowServices()
        from trading.futrend_flow_helpers import fetch_futrend_closes
        from trading.original_runtime_capture import invoke_original
        return invoke_original(self, 'private_fetch_closes',
            lambda: {'symbol': full_symbol, 'need': need}, fetch_futrend_closes,
            (self, services, full_symbol, need))

    def _warn_short_history(self, base: str, got: int, need: int,
                            held: bool = False) -> None:
        from core.logger import log_event, log_struct
        seen = getattr(self, "_short_hist_warned", None)
        if seen is None:
            seen = self._short_hist_warned = set()
        if base in seen:
            return
        seen.add(base)
        action = "monitoring held position" if held else "symbol skipped"
        log_event(f"[{self.BOT_NAME}] {base}: insufficient {self._timeframe()} "
                  f"history ({got}/{need} closed bars); {action}", "INFO")
        try:
            log_struct("futrend_symbol_quality", bot=self.BOT_NAME, symbol=base,
                       timeframe=self._timeframe(), closed_bars=got,
                       needed_bars=need, held=held,
                       status="insufficient_history")
        except Exception:
            pass

    #  Trend engine (reuses the 'Scan' thread) 
    def _scan_loop(self):
        from core.logger import log_event
        iv = self._check_interval_sec()
        log_event(f"Trend-Futures engine started (tf={self._timeframe()}, "
                  f"check every {iv//60}min, long-only)", "INFO")
        last_check = time.monotonic() - iv
        while not self._shutdown_event.is_set():
            try:
                iv = self._check_interval_sec()
                now = time.monotonic()
                if now - last_check >= iv:
                    last_check = now
                    self._trend_tick()
            except Exception as e:
                log_event(f"Trend tick error: {e}", "WARN")
                self._log_error("trend tick", e)
            if self._shutdown_event.wait(timeout=min(iv, 30)):
                return

    def _trend_tick(self, *, services=None) -> None:
        from trading.futrend_execution_policy import run_futrend_scan
        from trading.original_runtime_capture import invoke_original
        return invoke_original(self, 'private_scan', lambda: {}, run_futrend_scan,
                               (self, _RuntimeFutrendServices() if services is None else services))

    #  Leverage helper (fractional effective  integer exchange cap) 
    def _effective_leverage(self) -> Tuple[float, int]:
        from trading.futrend_entry_policy import futrend_effective_leverage
        return futrend_effective_leverage(self)

    #  Open one leveraged LONG 
    def _open_position(self, base: str, full: str, size_mult: float=1.0, entry_meta: Optional[dict]=None, *, services=None) -> None:
        guard = getattr(self, "_launcher_native_entry_lock", None)
        with guard if guard is not None else nullcontext():
            if getattr(self, "_launcher_native_close_requested", False):
                return
            if services is None:
                services = _RuntimeFutrendEntryServices()
            from trading.futrend_entry_policy import run_futrend_open_position
            from trading.original_runtime_capture import invoke_original
            return invoke_original(self, 'private_entry',
                                   lambda: {'symbol': full, 'size_mult': size_mult, 'entry_meta': entry_meta},
                                   run_futrend_open_position, (self, services, base, full, size_mult, entry_meta))

    def _queue_native_signal_close(self, signum) -> bool:
        """Record a live signal without stopping the physical and cash workers."""
        import signal

        supported = (signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGBREAK", signal.SIGTERM))
        if (self.simulation is not False or signum not in supported
                or self._shutdown_event.is_set()):
            return False
        if not getattr(self, "_native_signal_close_requested", False):
            self._native_signal_close_generations = None
            self._launcher_native_close_retry_at = 0.0
        self._launcher_native_close_requested = True
        self._native_signal_close_requested = True
        return True

    def _advance_launcher_native_close(self, approved: frozenset[str] | None, *, new_request: bool) -> bool:
        """Close through the live native owner before stopping its accounting workers."""
        from bot_utils.shutdown_control import (
            close_generation_token, close_position_generation_key, is_approved_close_generation,
        )
        from core.logger import log_event

        if new_request:
            self._launcher_native_close_requested = True
            self._launcher_native_close_retry_at = 0.0
        if (not getattr(self, "_launcher_native_close_requested", False)
                or self._shutdown_event.is_set()):
            return False
        if approved is None and not getattr(self, "_native_signal_close_requested", False):
            return False

        guard = self._launcher_native_entry_lock
        if not guard.acquire(blocking=False):
            return False
        try:
            rows = self.state.get_all()
            if not isinstance(rows, dict):
                return False
            if not rows:
                return self._entry_recovery_allows_live_open()
            reason = "Launcher close request"
            if approved is None:
                reason = "Shutdown signal"
                approved = self._native_signal_close_generations
                if approved is None:
                    if not self._entry_recovery_allows_live_open():
                        return False
                    tokens = set()
                    for symbol, row in rows.items():
                        generation = close_position_generation_key(row)
                        if generation is None:
                            return False
                        tokens.add(close_generation_token(symbol, generation))
                    approved = self._native_signal_close_generations = frozenset(tokens)
            now = time.monotonic()
            if now < self._launcher_native_close_retry_at:
                return False
            self._launcher_native_close_retry_at = now + 2.0
            if any(not is_approved_close_generation(symbol, row, approved)
                   for symbol, row in rows.items()):
                log_event("[FUTREND] Position generation changed; confirm the current LIVE close scope", "WARN")
                return False
            for symbol, row in rows.items():
                if row.get("verified_flat_pending_accounting") or row.get("accounting_already_booked"):
                    continue
                self._close_position(symbol, row, reason=reason)
        except Exception as error:
            self._log_error("FUTREND launcher native close", error)
        finally:
            guard.release()
        return False

    def _verify_entry_fill(self, base: str, full: str, order: dict, requested_amount: float, fallback_fill: float, expected_client_id: str | None=None, *, services=None, entry_identity_out=None) -> tuple[float, float, bool, str]:
        if services is None:
            services = _RuntimeFutrendEntryServices()
        from trading.futrend_entry_policy import verify_futrend_entry_fill
        return verify_futrend_entry_fill(self, services, base, full, order, requested_amount, fallback_fill, expected_client_id, entry_identity_out=entry_identity_out)

    def _fetch_exchange_position(
        self,
        full: str,
        expected_position_side: str,
    ) -> tuple[dict | None, bool]:
        from bot_utils import fetch_open_position
        return fetch_open_position(
            self.ex,
            full,
            expected_position_side=expected_position_side,
        )

    def _cleanup_untracked_entry_state(self, base: str, reason: str, *, entry_id: str='', services=None) -> bool:
        if services is None:
            services = _RuntimeFutrendEntryServices()
        from trading.futrend_entry_policy import cleanup_futrend_untracked_entry_state
        return cleanup_futrend_untracked_entry_state(self, services, base, reason, entry_id=entry_id)

    def _record_open(self, base, fill, margin, eff_lev, amount, fees, provisional: bool=False, lev_cap=None, mm_rate: float=0.01, entry_shadow: Optional[dict]=None, entry_id: str='', margin_mode: str='isolated', entry_inflight: bool=False, sim_tca_pending: Optional[dict]=None, contract_size: Optional[float]=None, entry_basis_fields: Optional[dict]=None, *, services=None) -> Optional[bool]:
        if services is None:
            services = _RuntimeFutrendEntryServices()
        from trading.futrend_entry_policy import record_futrend_open
        return record_futrend_open(self, services, base, fill, margin, eff_lev, amount, fees, provisional, lev_cap, mm_rate, entry_shadow, entry_id, margin_mode, entry_inflight, sim_tca_pending, contract_size, entry_basis_fields)

    def _rollback_untracked_live_entry(self, base: str, full: str, amount: float, leverage: float, margin_mode: str, reason: str, *, entry_id: str='', services=None) -> bool:
        if services is None:
            services = _RuntimeFutrendEntryServices()
        from trading.futrend_entry_policy import rollback_futrend_untracked_live_entry
        return rollback_futrend_untracked_live_entry(self, services, base, full, amount, leverage, margin_mode, reason, entry_id=entry_id)

    #  Close one position (reduce-only, verify-before-book) 
    def _close_position(self, base: str, d: dict, reason: str, *, services=None,

                        protective_mark_deadline: float | None = None) -> None:
        if services is None:
            services = _RuntimeFutrendCloseServices()
        from trading.futrend_close_policy import run_futrend_close_position
        from trading.original_runtime_capture import invoke_original
        return invoke_original(self, 'private_close',
                               lambda: {'symbol': f'{base}/USDT:USDT', 'row': d, 'reason': reason},
                               run_futrend_close_position, (self, services, base, d, reason),

                               None if protective_mark_deadline is None else {

                                   'protective_mark_deadline': protective_mark_deadline,

                               })

    def _cleanup_accounted_close_state(self, base: str, d: dict, log_event=None, *, services=None) -> bool:
        if services is None:
            services = _RuntimeFutrendCloseServices()
        from trading.futrend_close_policy import cleanup_futrend_accounted_close_state
        return cleanup_futrend_accounted_close_state(self, services, base, d, log_event)

    def _close_inner(self, base, d, reason, calc_unrealized_pnl, price_move_pct, log_event, send_telegram, _utc, tg_token, tg_chat, *, services=None,

                     protective_mark_deadline: float | None = None) -> None:
        if services is None:
            services = _RuntimeFutrendCloseServices()
        from trading.futrend_close_policy import run_futrend_close_inner
        from trading.original_close_capture import observe_native_close_call
        return observe_native_close_call('policy.close_inner', run_futrend_close_inner,
            (self, services, base, d, reason, calc_unrealized_pnl, price_move_pct,
             log_event, send_telegram, _utc, tg_token, tg_chat),

            None if protective_mark_deadline is None else {

                'protective_mark_deadline': protective_mark_deadline,

            })

    #  Fast safety monitor (reuses the 'Monitor' thread) 
    def _monitor_loop(self):
        from trading.original_runtime_capture import invoke_original_monitor, invoke_original_monitor_row
        from core.logger import log_event
        interval = TrendFuturesBot._monitor_interval_sec(self)
        log_event(f"Trend-Futures safety monitor started "
                  f"(interval {interval}s)", "INFO")
        last_ks_monotonic = None
        while not self._shutdown_event.is_set():
            interval = TrendFuturesBot._monitor_interval_sec(self)
            try:
                trades = dict(self.state.get_all())
                now_wall = time.time()
                now_monotonic = time.monotonic()
                if (
                    last_ks_monotonic is None
                    or now_monotonic - last_ks_monotonic >= 60.0
                ):
                    try:
                        if invoke_original_monitor(self, 'killswitch', self._check_killswitch, (trades,)) is not False:
                            last_ks_monotonic = now_monotonic
                    except Exception as e:
                        self._log_error("trend killswitch", e)
                if trades:
                    invoke_original_monitor(self, 'funding', self._maybe_persist_funding_for_all, (trades, now_wall))
                    for base, d in trades.items():
                        if self._shutdown_event.is_set():
                            break
                        try:
                            if d.get("provisional") or d.get("entry_price_unverified") is True:
                                if not invoke_original_monitor_row(self, TrendFuturesBot._monitor_heal_position, (self, base, d)):
                                    continue
                                d = self.state.get(base) or d
                            self._check_safety(base, d)
                        except Exception as e:
                            self._log_error(f"trend safety {base}", e)
            except Exception as e:
                log_event(f"Trend monitor error: {e}", "WARN")
                self._log_error("trend monitor", e)
            if self._shutdown_event.wait(timeout=interval):
                return

    def _monitor_heal_position(self, base, d):
        """The original monitor's heal/protect branch; no scheduling or safety change."""
        from trading.original_runtime_capture import observe_original_monitor_row_call
        if not observe_original_monitor_row_call(self, 'host.heal_provisional_position',
                self._heal_provisional_position, (base, d)):
            if d.get('entry_price_unverified') is True:
                from core.futures_bot_exits import _protect_unpriced_futures_position
                observe_original_monitor_row_call(self, 'host.protect_unpriced_position',
                    _protect_unpriced_futures_position, (self, base, d))
            return False
        return True

    def _heal_provisional_position(self, base: str, d: dict) -> bool:
        """Resolve a provisional entry state after restart/API uncertainty."""
        from trading.original_runtime_capture import observe_original_monitor_row_call as _monitor_row_call
        if d.get("entry_price_unverified") is True:
            from core.futures_bot_reconcile import _heal_futures_entry_price_basis
            return _monitor_row_call(self, 'service.heal_entry_price_basis', _heal_futures_entry_price_basis, (self, base, d))
        from core.logger import log_event
        from bot_utils import calc_liquidation_price, distance_to_liquidation_pct

        full = f"{base}/USDT:USDT"
        inflight_active = _entry_inflight_active(
            self, base, d.get("entry_inflight_until")
        )
        recovery_blocked = (
            self._entry_recovery_runtime_health().get("ok") is False
        )
        pos, unavailable = _monitor_row_call(self, 'host.fetch_exchange_position', self._fetch_exchange_position, (full, 'LONG'))
        if pos is None:
            if inflight_active or recovery_blocked:
                return False
            if unavailable:
                return False
            log_event(f"[{self.BOT_NAME}] {base}: provisional state had no "
                      f"exchange position - removing stale claim", "WARN")
            try:
                from bot_utils.trade_state import remove_with_restore_fields

                _monitor_row_call(self, 'service.remove_with_restore_fields', remove_with_restore_fields, (self.state, base, {}), {'expected_row': d})
            except Exception:
                pass
            return False

        from bot_utils.futures_order import _position_contracts_abs

        contracts = _position_contracts_abs(pos)
        entry = 0.0
        for key in ("entryPrice", "entry_price"):
            entry = self._safe_float(pos.get(key), 0.0)
            if entry > 0:
                break
        if contracts is None or contracts <= 0 or entry <= 0:
            return False

        lev = self._safe_float(d.get("leverage"), 0.0)
        if lev <= 0:
            return False
        try:
            cs = TrendFuturesBot._position_contract_size(
                self, full, d,
                # Intended provisional margin is not evidence of contract size.
                # Allow only durable entry or explicit venue metadata here.
                lambda _ex, _symbol: 0.0,
            )
        except Exception:
            return False
        from bot_utils import filled_margin_usdt

        margin, margin_verified = filled_margin_usdt(contracts, cs, entry, lev)
        if not margin_verified:
            return False
        mm = self._safe_float(d.get("maintenance_margin_rate"), 0.01) or 0.01
        try:
            liq = self._safe_float(pos.get("liquidationPrice"), 0.0)
        except Exception:
            liq = 0.0
        if liq <= 0:
            liq = calc_liquidation_price(entry, math.ceil(lev), "LONG", mm)
        fields = {
            "buy": entry,
            "highest": max(self._safe_float(d.get("highest"), entry), entry),
            "last_price": entry,
            "amount": contracts,
            "original_amount": contracts,
            "invested_usdt": margin,
            "entry_contract_size": cs,
            "provisional": False,
            "liquidation_price": liq,
            "initial_liq_distance": distance_to_liquidation_pct(entry, liq, "LONG"),
        }
        from bot_utils.trade_state import (
            _same_position_generation,
            update_many_if_current,
        )

        persisted = _monitor_row_call(self, 'service.update_many_if_current', update_many_if_current, (self.state, base, fields, d))
        if persisted is not True:
            log_event(
                f"[{self.BOT_NAME}] {base}: exchange position verified, but "
                "durable provisional-state healing failed",
                "ERROR",
            )
            return False
        getter = getattr(self.state, "get", None)
        if callable(getter):
            current = _monitor_row_call(self, 'state.get', getter, (base,))
            if not _same_position_generation(current, d):
                return False
        log_event(f"[{self.BOT_NAME}] {base}: provisional entry verified "
                  f"from exchange position ({contracts:g} contracts)", "WARN")
        return True

    def _recover_pending_partial_exit(self, base: str, snapshot: dict, curr: float, *, services=None) -> bool:
        if services is None:
            services = _RuntimeFutrendCloseServices()
        from trading.futrend_close_policy import recover_futrend_pending_partial_exit
        from trading.original_runtime_capture import invoke_original
        return invoke_original(self, 'private_partial_recovery',
                               lambda: {'symbol': f'{base}/USDT:USDT', 'row': snapshot, 'curr': curr},
                               recover_futrend_pending_partial_exit, (self, services, base, snapshot, curr))

    def _check_safety(self, base: str, d: dict, *, services=None) -> None:
        from trading.futrend_execution_policy import run_futrend_safety
        from trading.original_runtime_capture import invoke_original
        return invoke_original(self, 'private_safety',
                               lambda: {'symbol': f'{base}/USDT:USDT', 'row': d}, run_futrend_safety,
                               (self, _RuntimeFutrendServices() if services is None else services, base, d))


class _RuntimeFutrendServices:
    """Original runtime bindings, imported only at their original use points."""

    @staticmethod
    def scan_base_order(bases):
        return bases

    @property
    def breakeven_stop_hit(self):
        from trading.futures_math import breakeven_stop_hit
        return breakeven_stop_hit

    @property
    def calc_liquidation_price(self):
        from trading.futures_math import calc_liquidation_price
        return calc_liquidation_price

    @property
    def calc_unrealized_pnl(self):
        from trading.futures_math import calc_unrealized_pnl
        return calc_unrealized_pnl

    @property
    def close_lock(self):
        from core.symbol_locks import close_lock
        return close_lock

    @property
    def distance_to_liquidation_pct(self):
        from trading.futures_math import distance_to_liquidation_pct
        return distance_to_liquidation_pct

    @property
    def fee_buffered_breakeven(self):
        from trading.futures_math import fee_buffered_breakeven
        return fee_buffered_breakeven

    @property
    def futures_contract_size_or_none(self):
        from bot_utils import futures_contract_size_or_none
        return futures_contract_size_or_none

    @property
    def get_exchange_liq_price(self):
        from bot_utils import get_exchange_liq_price
        return get_exchange_liq_price

    @property
    def get_maintenance_margin_rate(self):
        from bot_utils import get_maintenance_margin_rate
        return get_maintenance_margin_rate

    @property
    def is_blacklisted(self):
        from core.database import is_blacklisted
        return is_blacklisted

    @property
    def is_bot_paused(self):
        from trading.risk_manager import is_bot_paused
        return is_bot_paused

    @property
    def liq_buffer_consumed_pct(self):
        from trading.futures_math import liq_buffer_consumed_pct
        return liq_buffer_consumed_pct

    @property
    def log_event(self):
        from core.logger import log_event
        return log_event

    @property
    def log_struct(self):
        from core.logger import log_struct
        return log_struct

    @property
    def persist_breakeven_transition(self):
        from bot_utils.trade_state import persist_breakeven_transition
        return persist_breakeven_transition

    @property
    def position_age_minutes(self):
        from trading.profit_experiments import position_age_minutes
        return position_age_minutes

    @property
    def price_move_pct(self):
        from trading.futures_math import price_move_pct
        return price_move_pct

    @property
    def same_position_generation(self):
        from bot_utils.trade_state import same_position_generation
        return same_position_generation

    @property
    def time_decay_decision(self):
        from trading.profit_experiments import time_decay_decision
        return time_decay_decision

    @property
    def trailing_stop_hit(self):
        from trading.futures_math import trailing_stop_hit
        return trailing_stop_hit

    @property
    def update_many_if_current(self):
        from bot_utils.trade_state import update_many_if_current
        return update_many_if_current

    @property
    def upsert_futures_state(self):
        from core.database import upsert_futures_state
        return upsert_futures_state

    @property
    def safe_stop_loss_pct(self):
        from bot_utils.safe_numeric import safe_stop_loss_pct
        return safe_stop_loss_pct

    @property
    def safe_liq_safety_pct(self):
        from bot_utils.safe_numeric import safe_liq_safety_pct
        return safe_liq_safety_pct

    @property
    def is_crypto_base(self):
        return _is_crypto_base

    @property
    def state_exposure_count(self):
        return state_exposure_count

    @staticmethod
    def wall_time():
        return time.time()

    @staticmethod
    def liq_refresh_active(host, base, row, interval):
        return _liq_refresh_active(host, base, row, interval)

    @staticmethod
    def position_contract_size(host, full, row, fallback_reader):
        return TrendFuturesBot._position_contract_size(host, full, row, fallback_reader)


class _RuntimeFutrendEntryServices:
    """Resolve original entry dependencies at their original lazy call sites."""

    @property
    def FuturesOrderNotSubmitted(self):
        from bot_utils import FuturesOrderNotSubmitted
        return FuturesOrderNotSubmitted

    @property
    def FuturesOrderOutcomeUnknown(self):
        from bot_utils import FuturesOrderOutcomeUnknown
        return FuturesOrderOutcomeUnknown

    @property
    def LeverageNotSetError(self):
        from config.exchange_config import LeverageNotSetError
        return LeverageNotSetError

    @property
    def MakerFirstConfig(self):
        from trading.entry_executor import MakerFirstConfig
        return MakerFirstConfig

    @property
    def TELEGRAM_CHAT_ID(self):
        from config.telegram_config import TELEGRAM_CHAT_ID
        return TELEGRAM_CHAT_ID

    @property
    def TELEGRAM_TOKEN(self):
        from config.telegram_config import TELEGRAM_TOKEN
        return TELEGRAM_TOKEN

    @property
    def _OrderSnapshotConflict(self):
        from trading.entry_executor import _OrderSnapshotConflict
        return _OrderSnapshotConflict

    @property
    def _exchange_id(self):
        from bot_utils.futures_order import _exchange_id
        return _exchange_id

    @property
    def _find_order_by_client_id(self):
        from bot_utils.futures_order import _find_order_by_client_id
        return _find_order_by_client_id

    @property
    def _order_confirmed_terminal_zero_fill(self):
        from bot_utils.futures_order import _order_confirmed_terminal_zero_fill
        return _order_confirmed_terminal_zero_fill

    @property
    def _order_landed(self):
        from bot_utils.futures_order import _order_landed
        return _order_landed

    @property
    def _order_refresh_conflicts(self):
        from bot_utils.futures_order import _order_refresh_conflicts
        return _order_refresh_conflicts

    @property
    def _position_contracts_abs(self):
        from bot_utils.futures_order import _position_contracts_abs
        return _position_contracts_abs

    @property
    def _requested_position_side(self):
        from bot_utils.futures_order import _requested_position_side
        return _requested_position_side

    @property
    def calc_liquidation_price(self):
        from bot_utils import calc_liquidation_price
        return calc_liquidation_price

    @property
    def claim_symbol_for_entry(self):
        from core.database import claim_symbol_for_entry
        return claim_symbol_for_entry

    @property
    def create_order_with_retry(self):
        from bot_utils import create_order_with_retry
        return create_order_with_retry

    @property
    def distance_to_liquidation_pct(self):
        from bot_utils import distance_to_liquidation_pct
        return distance_to_liquidation_pct

    @property
    def emit_entry_lifecycle(self):
        from trading.entry_lifecycle import emit_entry_lifecycle
        return emit_entry_lifecycle

    @property
    def emit_expectancy_candidate(self):
        from trading.expectancy_telemetry import emit_expectancy_candidate
        return emit_expectancy_candidate

    @property
    def entry_params(self):
        from config.exchange_config import entry_params
        return entry_params

    @property
    def evaluate_entry_admission(self):
        from trading.entry_admission import evaluate_entry_admission
        return evaluate_entry_admission

    @property
    def execute_entry_order(self):
        from trading.entry_executor import execute_entry_order
        return execute_entry_order

    @property
    def expectancy_feature_bps(self):
        from trading.expectancy_telemetry import expectancy_feature_bps
        return expectancy_feature_bps

    @property
    def expectancy_feature_value(self):
        from trading.expectancy_telemetry import expectancy_feature_value
        return expectancy_feature_value

    @property
    def extract_or_estimate_futures_fee(self):
        from bot_utils import extract_or_estimate_futures_fee
        return extract_or_estimate_futures_fee

    @property
    def filled_margin_usdt(self):
        from bot_utils import filled_margin_usdt
        return filled_margin_usdt

    @property
    def futures_contract_size(self):
        from bot_utils import futures_contract_size
        return futures_contract_size

    @property
    def get_maintenance_margin_rate(self):
        from bot_utils import get_maintenance_margin_rate
        return get_maintenance_margin_rate

    @property
    def is_blacklisted(self):
        from core.database import is_blacklisted
        return is_blacklisted

    @property
    def is_claimed_by_other(self):
        from core.database import is_claimed_by_other
        return is_claimed_by_other

    @property
    def log_event(self):
        from core.logger import log_event
        return log_event

    @property
    def log_struct(self):
        from core.logger import log_struct
        return log_struct

    @property
    def make_client_order_id(self):
        from trading.execution_quality import make_client_order_id
        return make_client_order_id

    @property
    def must_set_leverage(self):
        from config.exchange_config import must_set_leverage
        return must_set_leverage

    @property
    def new_entry_id(self):
        from trading.entry_lifecycle import new_entry_id
        return new_entry_id

    @property
    def now_ms(self):
        from core.clock import now_ms
        return now_ms

    @property
    def portfolio_limits_from_config(self):
        from trading.portfolio_risk import portfolio_limits_from_config
        return portfolio_limits_from_config

    @property
    def promote_position_generation(self):
        from bot_utils.trade_state import promote_position_generation
        return promote_position_generation

    @property
    def reduce_only_params(self):
        from config.exchange_config import reduce_only_params
        return reduce_only_params

    @property
    def release_claim_if_absent_for_generation(self):
        from bot_utils.trade_state import release_claim_if_absent_for_generation
        return release_claim_if_absent_for_generation

    @property
    def release_portfolio_reservation(self):
        from core.database import release_portfolio_reservation
        return release_portfolio_reservation

    @property
    def remove_with_restore_fields(self):
        from bot_utils.trade_state import remove_with_restore_fields
        return remove_with_restore_fields

    @property
    def safe_amount_to_precision(self):
        from config.exchange_config import safe_amount_to_precision
        return safe_amount_to_precision

    @property
    def safe_fetch_balance_usdt(self):
        from bot_utils.balance import safe_fetch_balance_usdt
        return safe_fetch_balance_usdt

    @property
    def safe_set_margin_mode(self):
        from config.exchange_config import safe_set_margin_mode
        return safe_set_margin_mode

    @property
    def send_telegram(self):
        from core.logger import send_telegram
        return send_telegram

    @property
    def taker_fee_rate(self):
        from bot_utils.fee_math import taker_fee_rate
        return taker_fee_rate

    @property
    def update_many_if_current(self):
        from bot_utils.trade_state import update_many_if_current
        return update_many_if_current

    @property
    def utc_time_str(self):
        from core.logger import _date
        return _date

    @property
    def verify_position_closed(self):
        from bot_utils import verify_position_closed
        return verify_position_closed

    @property
    def ApiCallReservation(self):
        return ApiCallReservation

    @property
    def EntryQuality(self):
        return EntryQuality

    @property
    def explicit_trade_symbol_matches(self):
        return explicit_trade_symbol_matches

    @property
    def normalize_gate_mode(self):
        return normalize_gate_mode

    @property
    def order_id_text_or_none(self):
        return order_id_text_or_none

    @property
    def record_api_error(self):
        return record_api_error

    @property
    def score_futrend_entry(self):
        return score_futrend_entry

    @property
    def try_consume_api_call(self):
        return try_consume_api_call

    @staticmethod
    def sleep(seconds):
        return time.sleep(seconds)

    @staticmethod
    def entry_recovery_allows_live_open(host):
        return TrendFuturesBot._entry_recovery_allows_live_open(host)

    @staticmethod
    def precision_amount_or_none(value):
        return TrendFuturesBot._precision_amount_or_none(value)


class _RuntimeFutrendCloseServices:
    """Resolve original close dependencies at their original lazy call sites."""

    @property
    def FuturesExitsMixin(self):
        from core.futures_bot_exits import FuturesExitsMixin
        return FuturesExitsMixin

    @property
    def TELEGRAM_CHAT_ID(self):
        from config.telegram_config import TELEGRAM_CHAT_ID
        return TELEGRAM_CHAT_ID

    @property
    def TELEGRAM_TOKEN(self):
        from config.telegram_config import TELEGRAM_TOKEN
        return TELEGRAM_TOKEN

    @property
    def _defer_offline_accounting_retry(self):
        from core.futures_bot_reconcile import _defer_offline_accounting_retry
        return _defer_offline_accounting_retry

    @property
    def _defer_verified_flat_close(self):
        from core.futures_bot_exits import _defer_verified_flat_close
        return _defer_verified_flat_close

    @property
    def _futures_full_exit_clear_fields(self):
        from core.futures_bot_exits import _futures_full_exit_clear_fields
        return _futures_full_exit_clear_fields

    @property
    def _has_futures_partial_exit_intent(self):
        from core.futures_bot_exits import _has_futures_partial_exit_intent
        return _has_futures_partial_exit_intent

    @property
    def _offline_accounting_retry_due(self):
        from core.futures_bot_reconcile import _offline_accounting_retry_due
        return _offline_accounting_retry_due

    @property
    def _recover_or_submit_futures_full_exit(self):
        from core.futures_bot_exits import _recover_or_submit_futures_full_exit
        return _recover_or_submit_futures_full_exit

    @property
    def _resolve_fill_price(self):
        from bot_utils.futures_exits import _resolve_fill_price
        return _resolve_fill_price

    @property
    def _verify_full_exit_coverage(self):
        from core.futures_bot_exits import _verify_full_exit_coverage
        return _verify_full_exit_coverage

    @property
    def allocate_private_funding_remaining(self):
        from bot_utils.futures_funding import allocate_private_funding_remaining
        return allocate_private_funding_remaining

    @property
    def calc_liquidation_price(self):
        from bot_utils import calc_liquidation_price
        return calc_liquidation_price

    @property
    def calc_unrealized_pnl(self):
        from bot_utils import calc_unrealized_pnl
        return calc_unrealized_pnl

    @property
    def close_lock(self):
        from core.symbol_locks import close_lock
        return close_lock

    @property
    def exit_cooldown_fields(self):
        from trading.cooldown_utils import exit_cooldown_fields
        return exit_cooldown_fields

    @property
    def fetch_or_estimate_funding(self):
        from bot_utils.futures_funding import fetch_or_estimate_funding
        return fetch_or_estimate_funding

    @property
    def fetch_realized_funding(self):
        from bot_utils.futures_funding import fetch_realized_funding
        return fetch_realized_funding

    @property
    def freeze_funding_close_time(self):
        from bot_utils.futures_funding import freeze_funding_close_time
        return freeze_funding_close_time

    @property
    def futures_contract_size_or_none(self):
        from bot_utils import futures_contract_size_or_none
        return futures_contract_size_or_none

    @property
    def get_maintenance_margin_rate(self):
        from bot_utils import get_maintenance_margin_rate
        return get_maintenance_margin_rate

    @property
    def is_no_position_error(self):
        from bot_utils import is_no_position_error
        return is_no_position_error

    @property
    def live_close_funding_evidence(self):
        from bot_utils.futures_funding import live_close_funding_evidence
        return live_close_funding_evidence

    @property
    def log_event(self):
        from core.logger import log_event
        return log_event

    @property
    def log_struct(self):
        from core.logger import log_struct
        return log_struct

    @property
    def math_calc_unrealized_pnl(self):
        from bot_utils.futures_math import calc_unrealized_pnl
        return calc_unrealized_pnl

    @property
    def math_price_move_pct(self):
        from bot_utils.futures_math import price_move_pct
        return price_move_pct

    @property
    def pending_close_values(self):
        from bot_utils.close_fragments import pending_close_values
        return pending_close_values

    @property
    def price_move_pct(self):
        from bot_utils import price_move_pct
        return price_move_pct

    @property
    def remove_futures_state(self):
        from core.database import remove_futures_state
        return remove_futures_state

    @property
    def remove_with_restore_fields(self):
        from bot_utils.trade_state import remove_with_restore_fields
        return remove_with_restore_fields

    @property
    def replay_exit_cooldown(self):
        from trading.cooldown_utils import replay_exit_cooldown
        return replay_exit_cooldown

    @property
    def safe_amount_to_precision(self):
        from config.exchange_config import safe_amount_to_precision
        return safe_amount_to_precision

    @property
    def safe_proportional_fee(self):
        from bot_utils import safe_proportional_fee
        return safe_proportional_fee

    @property
    def safe_remaining_funding(self):
        from bot_utils import safe_remaining_funding
        return safe_remaining_funding

    @property
    def same_position_generation(self):
        from bot_utils.trade_state import same_position_generation
        return same_position_generation

    @property
    def save_trade_db(self):
        from core.database import save_trade_db
        return save_trade_db

    @property
    def send_telegram(self):
        from core.logger import send_telegram
        return send_telegram

    @property
    def sim_fragment_funding(self):
        from bot_utils.futures_funding import sim_fragment_funding
        return sim_fragment_funding

    @property
    def taker_fee_rate(self):
        from bot_utils.fee_math import taker_fee_rate
        return taker_fee_rate

    @property
    def update_many_if_current(self):
        from bot_utils.trade_state import update_many_if_current
        return update_many_if_current

    @property
    def utc_time_str(self):
        from core.logger import _date
        return _date

    @property
    def validated_close_accounting_mode_or_none(self):
        from bot_utils.trade_state import validated_close_accounting_mode_or_none
        return validated_close_accounting_mode_or_none

    @property
    def verify_position_closed(self):
        from bot_utils import verify_position_closed
        return verify_position_closed

    @property
    def order_id_text_or_none(self):
        return order_id_text_or_none

    @property
    def cleanup_accounted_close_state(self):
        return TrendFuturesBot._cleanup_accounted_close_state

    @property
    def position_contract_size(self):
        return TrendFuturesBot._position_contract_size

    @property
    def finite_float_or_none(self):
        return TrendFuturesBot._finite_float_or_none

    @property
    def safe_float(self):
        return TrendFuturesBot._safe_float


class _RuntimeFutrendFlowServices:
    """Lazy original bindings for the four canonical flow helpers."""

    @property
    def _offline_accounting_retry_due(self):
        from core.futures_bot_reconcile import _offline_accounting_retry_due
        return _offline_accounting_retry_due

    @property
    def close_lock(self):
        from core.symbol_locks import close_lock
        return close_lock

    @property
    def is_blacklisted(self):
        from core.database import is_blacklisted
        return is_blacklisted

    @property
    def is_claimed_by_other(self):
        from core.database import is_claimed_by_other
        return is_claimed_by_other

    @property
    def log_event(self):
        from core.logger import log_event
        return log_event

    @property
    def now_ms(self):
        from core.clock import now_ms
        return now_ms

    @property
    def partial_accounting_allows_protection(self):
        from bot_utils.trade_state import partial_accounting_allows_protection
        return partial_accounting_allows_protection

    @property
    def same_position_generation(self):
        from bot_utils.trade_state import same_position_generation
        return same_position_generation

    @property
    def update_many_if_current(self):
        from bot_utils.trade_state import update_many_if_current
        return update_many_if_current

    @property
    def with_network_retry(self):
        from bot_utils.network_retry import with_network_retry
        return with_network_retry

    @property
    def ApiCallReservation(self):
        return ApiCallReservation

    @property
    def is_crypto_base(self):
        return _is_crypto_base

    @property
    def explicit_trade_symbol_matches(self):
        return explicit_trade_symbol_matches

    @property
    def record_api_error(self):
        return record_api_error

    @property
    def try_consume_api_call(self):
        return try_consume_api_call

    @staticmethod
    def cleanup_accounted_close_state(host, base, row):
        return TrendFuturesBot._cleanup_accounted_close_state(host, base, row)
