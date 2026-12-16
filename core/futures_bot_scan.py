"""
core/futures_bot_scan.py  Scan thread + LONG/SHORT entry logic.

Runs at SCAN_INTERVAL (~150s) and ONLY opens new entries:
  Risk gates (paused / bad hour / max trades / safe mode / can_buy_now)
  Screener fetch
  Per-candidate:
      Cooldown / blacklist / market-exists check
      Funding rate + OI snapshot
      LLM analysis (with funding context)
      Direction-aware quality filters:
          LONG : block all-TF overbought, weak multi-TF + non-HIGH conf,
                 historical low winrate, funding too crowded
          SHORT: block all-TF oversold, weak multi-TF + non-HIGH conf,
                 historical low winrate, funding crowded-short (squeeze)
      Spread check (block on wide bid/ask)
      Balance pre-check
      Set leverage + isolated margin (hard fail)
      Place market order with reduce-only off, idempotent clientOrderId
      Provisional state write IMMEDIATELY on fill (zombie-protection)
      Slippage tracking  may trigger SAFE_MODE
      Final state write with real fill price + actual margin
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from functools import partial
from types import ModuleType
from core.logger import _date as _utc_now_str

import math
import os
import sys
import time

from ccxt import RequestTimeout

from shared_limits import normalize_gate_mode
from bot_utils import (
    FuturesOrderNotSubmitted,
    FuturesOrderOutcomeUnknown,
    budget_exhausted,
    get_funding_info,
    funding_oi_filter,
    calc_liquidation_price,
    distance_to_liquidation_pct,
    check_spread_ok,
    extract_valid_top_of_book,
    has_valid_spread_quotes,
    record_slippage,
    create_order_with_retry,
    extract_or_estimate_futures_fee,
    filled_margin_usdt,
    get_maintenance_margin_rate,
)
from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.order_utils import explicit_trade_symbol_matches
from bot_utils.trade_state import state_exposure_count
from trading.entry_quality import EntryQuality, score_futures_entry
from trading.futures_market_observation import (
    OriginalFuturesSpreadBookDeadlineExpired, active_futures_market_capture,
)

_FUTURES_SCAN_BUDGET_SECONDS = 120.0
_TICKER_TIMEOUT_ORIGINS = ('wait_budget', 'worker_timeout', 'post_fetch_deadline', 'unknown')
_TICKER_TIMEOUT_WORKER_STAGES = (
    'unobserved', 'pending_cancelled', 'worker_pre', 'public_pre', 'fetch_selected',
    'capture_pre', 'capture_pre_veto', 'public_dispatch', 'fetch_call', 'capture_post', 'public_post',
    'worker_post', 'finalize', 'handoff',
)
_futures_scan_metrics = ContextVar("futures_scan_metrics", default=None)


@contextmanager
def _observe_futures_scan(bot):
    metrics = {
        "outcome": "returned",
        "scan_deadline_phase": None,
        "candidate_attempts": 0,
        "candidate_entries_persisted": 0,
        "first_candidate_block": None,
        "candidate_blocks": {},
        "quotes": {},
    }
    started = time.monotonic()
    token = _futures_scan_metrics.set(metrics)
    try:
        yield
    except BaseException:
        metrics["outcome"] = "exception"
        raise
    finally:
        _futures_scan_metrics.reset(token)
        from core.logger import log_struct

        log_struct("futures_scan_metrics", bot=bot.BOT_NAME,
                   mode="SIM" if bot.simulation else "LIVE", pid=os.getpid(),
                   scan_ms=round((time.monotonic() - started) * 1000, 3),
                   **metrics)


def _record_futures_candidate_block(reason):
    metrics = _futures_scan_metrics.get()
    if metrics is not None:
        if metrics["first_candidate_block"] is None:
            metrics["first_candidate_block"] = reason
        blocks = metrics["candidate_blocks"]
        blocks[reason] = blocks.get(reason, 0) + 1


@contextmanager
def _observe_futures_quote(source):
    metrics = _futures_scan_metrics.get()
    if metrics is None:
        yield
        return
    quote = metrics["quotes"].setdefault(source, {
        "calls": 0, "timeouts": 0, "max_ms": 0.0, "max_age_at_use_ms": None,
        "https_submit_checks": 0, "https_deadline_vetoes": 0,
        "max_age_at_https_submit_check_ms": None, "max_age_at_https_deadline_veto_ms": None,
    })
    quote["calls"] += 1
    started = time.monotonic()
    try:
        yield
    except (TimeoutError, RequestTimeout) as error:
        quote["timeouts"] += 1
        if source == "live_ticker":
            origin = "unknown"
            stage = "unobserved"
            if type(error) is TimeoutError:
                recorded_origin = getattr(error, 'ticker_timeout_origin', None)
                if type(recorded_origin) is str and recorded_origin in _TICKER_TIMEOUT_ORIGINS:
                    origin = recorded_origin
                worker = getattr(error, 'ticker_timeout_worker', None)
                if (type(worker) is tuple and len(worker) == 6 and type(worker[0]) is str
                        and worker[0] in _TICKER_TIMEOUT_WORKER_STAGES):
                    stage = worker[0]
            for field, value in (("timeout_origins", origin), ("timeout_worker_stages", stage)):
                counts = quote.setdefault(field, {})
                counts[value] = counts.get(value, 0) + 1
        raise
    finally:
        elapsed_ms = round((time.monotonic() - started) * 1000, 3)
        quote["max_ms"] = max(quote["max_ms"], elapsed_ms)


def _record_futures_quote_age(source, elapsed_ms):
    metrics = _futures_scan_metrics.get()
    if metrics is not None and math.isfinite(elapsed_ms) and elapsed_ms >= 0.0:
        quote = metrics["quotes"][source]
        quote["max_age_at_use_ms"] = max(quote["max_age_at_use_ms"] or 0.0,
                                        round(elapsed_ms, 3))


@contextmanager
def _observe_futures_https_entry(source, quote_received_at):
    metrics = _futures_scan_metrics.get()
    if metrics is None:
        yield
        return
    from config.native_tls_policy import observe_entry_order_timing

    quote = metrics["quotes"][source]
    with observe_entry_order_timing() as observations:
        try:
            yield
        finally:
            for event, checked_at in observations:
                count = "https_submit_checks" if event == "submit_check" else "https_deadline_vetoes"
                age = f"max_age_at_https_{event}_ms"
                quote[count] += 1
                age_ms = round((checked_at - quote_received_at) * 1000, 3)
                quote[age] = max(quote[age] or 0.0, age_ms)


def _checkpoint_futures_entry_basis(state, sym: str, row: dict) -> bool:
    from bot_utils.trade_state import promote_position_generation
    return promote_position_generation(
        state, sym, row, {"entry_id": row["entry_id"]},
    ) is True


class FuturesScanMixin:

    def _entry_ticker(
        self,
        symbol_full: str,
        *,
        timeout: float,
        total_timeout: bool = False,
        deadline_monotonic: float | None = None,
        quote_timing: dict | None = None,
    ) -> dict:
        """Fetch an entry quote within the earlier applicable deadline."""
        deadline = deadline_monotonic
        if total_timeout:
            ticker_deadline = time.monotonic() + timeout
            deadline = ticker_deadline if deadline is None else min(deadline, ticker_deadline)
        # A live source deadline can already be in force even when the optional
        # market observer has no active scan. Do not import capture on this path.
        qualification = sys.modules.get("trading.native_training_qualification")
        inherited_scope = (vars(qualification).get("_ORIGINAL_QUOTE_SOURCE_DEADLINE")
                           if type(qualification) is ModuleType else None)
        if type(inherited_scope) is ContextVar:
            inherited = inherited_scope.get()
            if type(inherited) in (int, float) and math.isfinite(inherited):
                deadline = inherited if deadline is None else min(deadline, inherited)
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError(f"entry ticker deadline expired for {symbol_full}")
        timing_options = {} if quote_timing is None else {"quote_timing": quote_timing}
        capture = active_futures_market_capture()
        if capture is not None:
            ticker = capture.invoke_original_futures_ticker_cache(
                self, symbol_full, timeout=timeout, deadline_monotonic=deadline,
                **timing_options,
            )
        else:
            if deadline is not None:
                timing_options["deadline_monotonic"] = deadline
            ticker = self.ticker_cache.get(
                self.ex, symbol_full, timeout=timeout, critical=False,
                allow_extended_rate_limit_stale=False, **timing_options,
            )
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError(f"entry ticker deadline expired for {symbol_full}")
        return ticker

    @staticmethod
    def _bool_cfg_value(value, default: bool = False) -> bool:
        if value is None:
            return bool(default)
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in ("1", "true", "yes", "on")

    def _new_entries_enabled(self) -> bool:
        """Return the FUTURES-only hot-reloaded admission gate."""
        if str(getattr(self, "BOT_NAME", "")).upper() != "FUTURES":
            return True
        return self._bool_cfg_value(
            self.C("NEW_ENTRIES_ENABLED", True), True
        )

    def _entry_admission_runtime_fields(self) -> dict[str, object]:
        if str(getattr(self, "BOT_NAME", "")).upper() != "FUTURES":
            return {}
        enabled = self._new_entries_enabled()
        return {
            "new_entries_enabled": enabled,
            "entry_admission_state": (
                "enabled" if enabled else "disabled_by_config"
            ),
        }

    def _entry_admission_disabled_by_config(self) -> bool:
        """Return True when scans must stop, logging only state transitions."""
        enabled = self._new_entries_enabled()
        previous = getattr(self, "_new_entries_enabled_last", None)
        self._new_entries_enabled_last = enabled
        transition = (previous is None and not enabled) or (
            previous is False and enabled
        )
        if transition:
            try:
                from core.logger import log_event, log_struct

                if enabled:
                    log_event(
                        f"[{self.BOT_NAME}] New entries enabled by config",
                        "OK",
                    )
                else:
                    log_event(
                        f"[{self.BOT_NAME}] New entries disabled by config; "
                        "existing positions remain monitored",
                        "INFO",
                    )
                log_struct(
                    "entry_admission_gate",
                    bot=self.BOT_NAME,
                    mode="SIM" if self.simulation else "LIVE",
                    enabled=enabled,
                    source="config_hot_reload",
                    exits_supervised=True,
                )
            except Exception:
                pass
        return not enabled

    def _entry_integrity_allowed(self) -> bool:
        """Require a fresh reconciliation snapshot before a LIVE submit."""
        if getattr(self, "simulation", False):
            return True
        integrity_reader = getattr(self, "_position_integrity_runtime_health", None)
        try:
            integrity = integrity_reader() if callable(integrity_reader) else {}
        except Exception:
            integrity = {}
        if not isinstance(integrity, dict) or integrity.get("runtime_ok") is not True:
            from core.logger import log_event

            reason = (
                str(integrity.get("reason") or "unavailable")[:96]
                if isinstance(integrity, dict) else "unavailable"
            )
            log_event(
                "Position integrity is not runtime-safe "
                f"({reason}) - skipping LIVE futures entry submit",
                "WAIT",
            )
            return False
        return True

    def _entry_pre_submit_allowed(self, *, deadline_monotonic=None) -> bool:
        """Revalidate operator and runtime safety gates at venue submit."""
        shutdown_event = getattr(self, "_shutdown_event", None)
        if shutdown_event is None or shutdown_event.is_set() is not False:
            return False
        if self._entry_admission_disabled_by_config():
            return False
        safe_mode = getattr(self, "safe_mode", None)
        if safe_mode is None:
            return False
        if not isinstance(getattr(self, "simulation", None), bool):
            return False
        try:
            from trading.risk_manager import is_bot_paused

            no_send_admission = None
            if self.BOT_NAME == 'FUTREND' and getattr(self, 'simulation', None) is False:
                import sys
                no_send_owner = sys.modules.get('core.futrend_episode_intent_v1')
                if no_send_owner is not None:
                    no_send_admission = no_send_owner.get_actual_no_send_guard_admission(self)
            paused, _reason = is_bot_paused(
                self.BOT_NAME, exchange=None,
                simulation=getattr(self, "simulation", None), settlement_host=self,
                **({'_no_send_admission': no_send_admission} if no_send_admission is not None else {}),
                **({'btc_deadline_monotonic': deadline_monotonic} if deadline_monotonic is not None else {}),
            )
            if (paused is not False or (deadline_monotonic is not None
                    and time.monotonic() >= deadline_monotonic)):
                return False
        except Exception:
            return False
        return (
            safe_mode.is_active() is False
            and FuturesScanMixin._entry_integrity_allowed(self)
        )

    @staticmethod
    def _finite_float(value, default: float = 0.0) -> float:
        if isinstance(value, bool):
            return float(default)
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            return float(default)
        if not math.isfinite(parsed):
            return float(default)
        return parsed

    @staticmethod
    def _positive_float(value, default: float = 0.0) -> float:
        parsed = FuturesScanMixin._finite_float(value, default)
        if parsed <= 0:
            return float(default)
        return parsed

    def _oversize_notional_ceiling(self, leverage: float) -> float:
        safe_leverage = self._positive_float(leverage, 1.0)
        max_margin = self._finite_float(
            self.C("POSITION_SIZE_MAX", 50.0), 50.0
        )
        derived = max(1.0, max_margin) * safe_leverage * 3.0
        configured = self._positive_float(
            os.getenv("FUT_MAX_NOTIONAL_USDT"), 0.0
        )
        return configured if configured > 0.0 else derived

    def _entry_quality_min_score(self) -> float:
        raw = self._finite_float(self.C("ENTRY_QUALITY_MIN_SCORE", 75.0), 75.0)
        return max(0.0, min(100.0, raw))

    def _entry_quality_filter_enabled(self) -> bool:
        return self._bool_cfg_value(
            self.C("ENTRY_QUALITY_FILTER_ENABLED", True), True)

    def _entry_quality_shadow_enabled(self) -> bool:
        return (
            str(getattr(self, "BOT_NAME", "")).upper() == "FUTURES"
            and self._bool_cfg_value(
                self.C("ENTRY_QUALITY_SHADOW_ENABLED", False), False
            )
        )

    def _entry_quality_shadow_min_score(self) -> float:
        raw = self._finite_float(
            self.C("ENTRY_QUALITY_SHADOW_MIN_SCORE", 85.0), 85.0
        )
        return max(0.0, min(100.0, raw))

    def _record_entry_quality_shadow(
        self, *, quality: EntryQuality, entry_id: str, symbol: str,
        direction: str,
    ) -> None:
        """Log an alternative score policy without changing admission."""
        if not self._entry_quality_shadow_enabled():
            return
        try:
            from core.logger import log_struct
            from trading.entry_score_shadow import evaluate_entry_score_shadow

            score_error = "score_error" in quality.reasons
            decision = evaluate_entry_score_shadow(
                score=quality.score,
                min_score=self._entry_quality_shadow_min_score(),
                score_error=score_error,
            )
            actual_min_score = self._entry_quality_min_score()
            actual_filter_enabled = self._entry_quality_filter_enabled()
            actual_would_block = (
                not self.simulation
                and actual_filter_enabled
                and (score_error or quality.score < actual_min_score)
            )
            log_struct(
                "futures_entry_score_shadow",
                bot=self.BOT_NAME,
                entry_id=entry_id,
                symbol=symbol,
                direction=direction,
                mode="SIM" if self.simulation else "LIVE",
                entry_quality_label=quality.label,
                entry_quality_reasons=list(quality.reasons),
                actual_filter_enabled=actual_filter_enabled,
                actual_min_score=actual_min_score,
                actual_would_block=actual_would_block,
                **decision,
            )
        except Exception as exc:
            if not getattr(self, "_entry_score_shadow_error_logged", False):
                self._entry_score_shadow_error_logged = True
                try:
                    self._log_error(
                        f"futures entry score shadow {symbol}", exc
                    )
                except Exception:
                    pass

    @staticmethod
    def _spread_pct_from_ticker(ticker: dict | None) -> float | None:
        if not has_valid_spread_quotes(ticker):
            return None
        bid = float(ticker["bid"])
        ask = float(ticker["ask"])
        mid = (bid + ask) / 2.0
        if not math.isfinite(mid) or mid <= 0.0:
            return None
        spread_pct = (ask - bid) / mid * 100.0
        return spread_pct if math.isfinite(spread_pct) else None

    @staticmethod
    def _adverse_chase_pct(
        signal_price: float,
        ticker: dict | None,
        direction: str,
    ) -> float | None:
        """Return adverse drift from signal to the executable book side."""
        signal = FuturesScanMixin._positive_float(signal_price)
        if signal <= 0 or not isinstance(ticker, dict):
            return None
        bid = FuturesScanMixin._positive_float(ticker.get("bid"))
        ask = FuturesScanMixin._positive_float(ticker.get("ask"))
        side = str(direction or "").upper()
        if side == "LONG" and ask > 0:
            drift = (ask - signal) / signal * 100.0
        elif side == "SHORT" and bid > 0:
            drift = (signal - bid) / signal * 100.0
        else:
            return None
        return drift if math.isfinite(drift) else None

    def _cleanup_rolled_back_futures_entry_state(
        self,
        sym: str,
        reason: str,
        *,
        entry_id: str = "",
    ) -> bool:
        restore = {
            "provisional": True,
            "entry_aborted": True,
            "entry_abort_reason": reason,
            "claim_release_pending": True,
        }
        expected_row = (
            {"entry_id": entry_id.strip()}
            if isinstance(entry_id, str) and entry_id.strip()
            else None
        )
        try:
            from bot_utils.trade_state import remove_with_restore_fields

            removed = remove_with_restore_fields(
                self.state,
                sym,
                restore,
                expected_row=expected_row,
            )
        except Exception as exc:
            self._log_error(f"cleanup rolled-back futures entry {sym}", exc)
            removed = False
        if removed:
            return True
        try:
            if expected_row is None:
                result = self.state.release_claim_if_absent(sym)
                return result is None or result is True
            from bot_utils.trade_state import (
                release_claim_if_absent_for_generation,
            )

            return release_claim_if_absent_for_generation(
                self.state,
                sym,
                expected_row,
            )
        except Exception as exc:
            self._log_error(f"retry rolled-back futures entry cleanup {sym}", exc)
            return False

    def _complete_verified_futures_entry_rollback(
        self,
        sym: str,
        *,
        entry_id: str,
        direction: str,
        reason: str,
    ) -> bool:
        """Close rollback recovery only after durable state/claim cleanup."""
        cleaned = self._cleanup_rolled_back_futures_entry_state(
            sym,
            reason,
            entry_id=entry_id,
        )
        if cleaned is not True:
            return False
        try:
            from trading.entry_lifecycle import emit_entry_lifecycle

            emit_entry_lifecycle(
                entry_id,
                bot=self.BOT_NAME,
                symbol=sym,
                stage="aborted",
                mode="LIVE",
                reason="state_write_rollback_verified",
                direction=direction,
            )
        except Exception:
            pass
        return True

    def _release_untracked_futures_entry_claim(
        self,
        sym: str,
        reason: str,
        *,
        entry_id: str = "",
    ) -> bool:
        from core.logger import log_event
        from bot_utils.trade_state import release_claim_if_absent_for_generation

        try:
            if isinstance(entry_id, str) and entry_id.strip():
                released = release_claim_if_absent_for_generation(
                    self.state,
                    sym,
                    {"entry_id": entry_id.strip()},
                )
            else:
                result = self.state.release_claim_if_absent(sym)
                released = result is None or result is True
        except Exception as exc:
            self._log_error(f"release untracked futures entry claim {sym}", exc)
            released = False
        if not released:
            log_event(
                f"{sym}: claim cleanup deferred after {reason}; current "
                "state/claim kept fail-closed",
                "WARN",
            )
        return released

    def _mark_futures_entry_recovery_pending(self, *, dispatch_rejection_intent: str | None = None) -> None:
        pending_health = {
            "ok": False,
            "component": "entry_recovery",
            "state": "blocked",
            "reason": "new_uncertain_entry",
            "unresolved_count": 1,
            "next_retry_seconds": 0.0,
        }
        lock = getattr(self, "_entry_recovery_lock", None)
        with lock if lock is not None else nullcontext():
            self._entry_recovery_generation = (
                int(getattr(self, "_entry_recovery_generation", 0)) + 1
            )
            self._entry_recovery_blocked = True
            self._entry_recovery_health = pending_health
            if dispatch_rejection_intent is not None:
                proofs = getattr(self, "_futures_dispatch_rejections", None)
                if proofs is None:
                    proofs = self._futures_dispatch_rejections = {}
                proofs[dispatch_rejection_intent] = None
        wakeup = getattr(self, "_reconcile_wakeup_event", None)
        setter = getattr(wakeup, "set", None)
        if callable(setter):
            setter()

    def _scan_loop(self):
        from core.logger import log_event, send_telegram
        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

        scan_interval = int(self.C("SCAN_INTERVAL"))
        log_event(f"Scan-Loop started (interval: {scan_interval}s)", "INFO")

        cb_failures = 0
        cb_backoff = self.CB_INITIAL_BACKOFF

        while not self._shutdown_event.is_set():
            try:
                observation = (_observe_futures_scan(self)
                               if self.BOT_NAME == "FUTURES" else nullcontext())
                with observation:
                    self._scan_tick()
                if getattr(self, "_futures_scan_circuit_health", None):
                    self._futures_scan_circuit_health = {}
                if cb_failures > 0:
                    if cb_failures >= self.CB_FAILURE_THRESHOLD:
                        log_event(" Circuit breaker reset after recovery", "INFO")
                    cb_failures = 0
                    cb_backoff = self.CB_INITIAL_BACKOFF
            except Exception as e:
                cb_failures += 1
                if cb_failures >= self.CB_FAILURE_THRESHOLD:
                    self._futures_scan_circuit_health = {
                        "ok": False,
                        "component": "futures_scan",
                        "state": "circuit_open",
                        "reason": "scan_circuit_breaker",
                        "consecutive_errors": cb_failures,
                        "backoff_seconds": cb_backoff,
                    }
                log_event(f"Scan tick error: {e}", "WARN")
                self._log_error("Scan loop", e)
                if cb_failures >= self.CB_FAILURE_THRESHOLD:
                    log_event(
                        f"  Circuit breaker: {cb_failures} consecutive failures  "
                        f"backing off {cb_backoff:.0f}s", "WARN"
                    )
                    if cb_failures == self.CB_FAILURE_THRESHOLD:
                        try:
                            if not self.simulation:
                                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                                    f" [{self.BOT_NAME}] Circuit breaker tripped\n"
                                    f"{cb_failures} consecutive errors. "
                                    f"Check error_log.txt."
                                )
                        except Exception:
                            pass
                    if self._shutdown_event.wait(timeout=cb_backoff):
                        return
                    cb_backoff = min(cb_backoff * 2, self.CB_MAX_BACKOFF)
                    continue

            scan_interval = int(self.C("SCAN_INTERVAL"))
            if self._shutdown_event.wait(timeout=scan_interval):
                return

    #  One scan tick 

    def _scan_tick(self, *, deadline_monotonic=None) -> None:
        metrics = _futures_scan_metrics.get()

        def outcome(reason, phase=None):
            if metrics is not None:
                metrics["outcome"] = reason
                metrics["scan_deadline_phase"] = phase

        def deadline_reached(phase):
            if time.monotonic() < deadline_monotonic:
                return False
            outcome("scan_deadline", phase)
            return True

        started = time.monotonic()
        if deadline_monotonic is None:
            deadline_monotonic = started + _FUTURES_SCAN_BUDGET_SECONDS
        elif started >= deadline_monotonic:
            outcome("scan_deadline", "start")
            return

        from core.logger import log_event
        from trading.market_filters import (MarketRegimeDeadlineExpired, can_buy_now, get_market_regime)
        from trading.risk_manager import _get_local_hour, is_bot_paused, is_bad_hour
        from trading.screener import get_top_momentum_coins

        # Operator admission gate: stop only the entry scan. Monitor,
        # reconcile, recovery, capture and all exit paths keep running.
        if self._entry_admission_disabled_by_config():
            outcome("entries_disabled")
            return

        # Do not spend shared exchange/API capacity on a new-entry-only scan
        # while durable order recovery is unresolved.  Reconcile and monitor
        # threads remain active and retain priority for resolving the intent.
        if not self._entry_recovery_allows_live_open():
            outcome("entry_recovery")
            log_event(
                f"[{self.BOT_NAME}] entry scan deferred - order recovery "
                "unresolved",
                "WAIT",
            )
            return

        # SAFE_MODE: stop opening new entries
        if self.safe_mode.is_active():
            outcome("safe_mode")
            log_event(
                f"[{self.BOT_NAME}] SAFE_MODE: {self.safe_mode.reason()}  "
                f"new entries disabled",
                "WAIT"
            )
            return

        # API budget guard
        exhausted = budget_exhausted(deadline_monotonic=deadline_monotonic)
        if deadline_reached("api_budget"):
            return
        if exhausted:
            outcome("api_budget")
            log_event(
                "[Scan] API budget exhausted  skipping this cycle",
                "WAIT"
            )
            return
        max_trades = int(self.C("MAX_OPEN_TRADES"))
        min_pump = float(self.C("MIN_PUMP"))

        # Risk gates
        if deadline_reached("scan_risk"):
            return
        paused, pause_reason = is_bot_paused(
            self.BOT_NAME, exchange=self.ex, simulation=self.simulation, settlement_host=self,
            btc_deadline_monotonic=deadline_monotonic)
        if deadline_reached("scan_risk"):
            return
        if paused:
            outcome("risk_pause")
            log_event(f"[{self.BOT_NAME}] Pausiert: {pause_reason}", "WAIT")
            return
        if state_exposure_count(self.state) >= max_trades:
            outcome("position_limit")
            log_event(f"Max. Trades erreicht ({max_trades})", "WAIT")
            return
        try:
            bad_hour = is_bad_hour(self.BOT_NAME, deadline_monotonic=deadline_monotonic)
            if bad_hour:
                hour = _get_local_hour(deadline_monotonic=deadline_monotonic)
        except TimeoutError:
            outcome("scan_deadline", "trading_hours")
            return
        if deadline_reached("trading_hours"):
            return
        if bad_hour:
            outcome("trading_hours")
            import os as _os
            tz = _os.getenv("BOT_TIMEZONE", "UTC")
            log_event(f"[{self.BOT_NAME}] Bad hour ({hour}:xx {tz})", "WAIT")
            return

        open_syms = self.state.keys()
        # allow_shorts=True: the futures bot can trade SHORT positions, so
        # BEAR market regime and moderate BTC dumps must NOT block the entire
        # scan. The direction-specific quality filters (_quality_filters, RSI
        # gates, funding/OI checks) decide whether to go LONG or SHORT per
        # candidate  that asymmetric logic is already in place. Without
        # allow_shorts=True, a BEAR regime silently blocked ALL futures
        # entries even though BEAR is exactly when shorts should be active.
        deadline_options = {"deadline_monotonic": deadline_monotonic}
        if deadline_reached("market_filter"):
            return
        from trading.native_training_qualification import (
            OriginalQuoteSourceDeadlineExpired,
            original_quote_source_deadline,
        )

        capture = active_futures_market_capture()
        try:
            with original_quote_source_deadline(deadline_monotonic):
                allowed, reason = can_buy_now(
                    self.ex, bot_name=self.BOT_NAME, open_symbols=open_syms,
                    allow_shorts=True, **deadline_options,
                )
        except OriginalQuoteSourceDeadlineExpired:
            outcome("scan_deadline", "market_filter")
            return
        if deadline_reached("market_filter"):
            return
        if not allowed:
            outcome("market_filter")
            log_event(f"[{self.BOT_NAME}] Markt-Filter: {reason}", "WAIT")
            return
        try:
            with original_quote_source_deadline(deadline_monotonic):
                regime = get_market_regime(self.ex, **deadline_options)
        except MarketRegimeDeadlineExpired:
            outcome("scan_deadline", "market_regime")
            return
        except OriginalQuoteSourceDeadlineExpired:
            outcome("scan_deadline", "market_capture")
            return
        if deadline_reached("market_regime"):
            return
        if capture is not None:
            capture.record_original_futures_regime(self.ex, regime)
        if deadline_reached("market_capture"):
            return
        log_event(
            f"Scanning | Pump {min_pump}% | Phase: {regime['regime']} | "
            f"F&G: {regime['fear_greed']}",
            "SCAN"
        )
        # Detect quiet market for adaptive vol_surge threshold.
        # Same logic as spot bots: NEUTRAL + BTC 24h in 3% range.
        _btc24 = float(regime.get("btc_24h", 0.0))
        _is_quiet = (regime.get("regime") == "NEUTRAL"
                      and -3.0 <= _btc24 <= 3.0)

        if deadline_reached("screener"):
            return
        try:
            cand = get_top_momentum_coins(
                exchange=self.ex, min_pump=min_pump,
                limit=30,
                bot_name=self.BOT_NAME,
                direction="both",
                quiet_market=_is_quiet,
                deadline_monotonic=deadline_monotonic,
            )
        except Exception as e:
            if not deadline_reached("screener"):
                outcome("screener_error")
            log_event(f"Screener error: {e}", "WARN")
            return

        if deadline_reached("screener"):
            return
        if cand is None or cand.empty:
            outcome("no_candidates")
            return

        # LLM compute budget for THIS scan tick. The screener returns up to 30
        # candidates ranked by momentum; each survivor triggers a blocking
        # local-LLM inference (~3-6s). Evaluating all 30 sequentially can
        # exceed SCAN_INTERVAL, so the loop never finishes and later candidates
        # never get a chance. This is a COMPUTE cap, not a trade filter: the
        # best (highest-ranked) candidates are evaluated first, the loop already
        # breaks at MAX_OPEN_TRADES, so a budget comfortably above that never
        # reduces real fills  it only kills the pathological full-scan stall.
        self._llm_calls_this_tick = 0
        outcome("candidates_evaluated")

        for _, r in cand.iterrows():
            if deadline_reached("candidate_iteration"):
                return
            if self._shutdown_event.is_set():
                outcome("shutdown")
                return
            if self._entry_admission_disabled_by_config():
                outcome("entries_disabled")
                return
            if state_exposure_count(self.state) >= max_trades:
                outcome("position_limit")
                break
            if self.safe_mode.is_active():
                outcome("safe_mode")
                return
            # Re-check the daily-loss / kill-switch per candidate (M-3 parity
            # with spot): a concurrent close mid-scan can push realized PnL past
            # the cap; without this the remaining candidates would still fire.
            # No exchange arg  cheap DB read, doesn't repeat the per-cycle
            # BTC-crash API call from the pre-loop gate.
            _paused, _pr = is_bot_paused(
                self.BOT_NAME, simulation=self.simulation, settlement_host=self,
                btc_deadline_monotonic=deadline_monotonic)
            if deadline_reached("candidate_risk"):
                return
            if _paused:
                outcome("risk_pause")
                log_event(f"[{self.BOT_NAME}] Kill-switch mid-scan ({_pr})  "
                          f"stopping further entries this cycle", "WAIT")
                break
            try:
                if metrics is not None:
                    metrics["candidate_attempts"] += 1
                if capture is not None:
                    capture.invoke_original_futures_scan_entry(self, r, regime, **deadline_options)
                elif deadline_monotonic is None:
                    self._try_open_trade(r, regime)
                else:
                    self._try_open_trade(r, regime, **deadline_options)
            except Exception as e:
                _record_futures_candidate_block("candidate_exception")
                log_event(f"Open-trade {r['symbol']} failed: {e}", "WARN")
                self._log_error(f"_try_open_trade {r['symbol']}", e)
            if deadline_reached("candidate_entry"):
                return

    #  Cooldown 

    def _is_in_cooldown(self, sym: str) -> bool:
        try:
            from trading.cooldown_utils import check_in_cooldown
            return check_in_cooldown(self.cool, sym)
        except ImportError:
            return False

    #  One candidate 

    def _try_open_trade(self, r, regime: dict, *, deadline_monotonic: float | None = None) -> None:
        """Analyze one screener candidate and place a LONG/SHORT order
        if all quality + risk filters pass."""
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            _record_futures_candidate_block("scan_deadline")
            return

        from core.logger import log_event, log_buy, send_telegram, log_struct
        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
        from trading.risk_manager import (check_blacklist, get_position_size)
        from trading.market_filters import get_btc_change, get_fear_greed
        from config.exchange_config import (must_set_leverage,
                                              LeverageNotSetError,
                                              safe_set_margin_mode,
                                              entry_params)

        consumed_regime = None
        try:
            regime_witness_scope = bool(self.simulation) and self.BOT_NAME == "FUTURES" and type(regime) is dict
            if regime_witness_scope:
                # Bind the same local, flat producer DTO throughout this pass;
                # a later cache refresh must not substitute its gate operands.
                regime = regime.copy()
        except Exception:
            regime_witness_scope = False

        if getattr(self, "_entry_recovery_blocked", False):
            _record_futures_candidate_block("entry_recovery")
            log_event(
                f"[{self.BOT_NAME}] new entries blocked by unresolved order intent",
                "WAIT",
            )
            return

        sym = r["symbol"].split("/")[0]
        symbol_full = f"{sym}/USDT:USDT"

        # Pre-checks
        if self._is_in_cooldown(sym):
            _record_futures_candidate_block("cooldown")
            return
        if check_blacklist(sym, self.BOT_NAME):
            _record_futures_candidate_block("blacklist")
            log_event(f"{sym} auf Blacklist", "WAIT")
            return
        # COEXISTENCE: skip a coin another bot on this account already holds
        # (exclusive symbol claims  two futures bots would net on one perp).
        try:
            from core.database import is_claimed_by_other
            if is_claimed_by_other(sym, self.BOT_NAME, is_futures=True):
                _record_futures_candidate_block("symbol_claimed")
                log_event(f"{sym} held by another bot  skipping (coexistence)", "WAIT")
                return
        except Exception as exc:
            _record_futures_candidate_block("claim_lookup_error")
            log_event(
                f"{sym} entry skipped: claim registry unavailable "
                f"({type(exc).__name__})",
                "WARN",
            )
            return
        if self.state.has(sym):
            _record_futures_candidate_block("position_exists")
            return
        if symbol_full not in self.ex.markets:
            _record_futures_candidate_block("market_unavailable")
            return

        # Per-coin tradability gate. Futures calls can_buy_now() without a
        # candidate_symbol, so the STOCK/illiquid/innovation filter inside
        # can_buy_now never fires for futures  check the concrete symbol here,
        # before any analysis.
        try:
            from trading.market_filters import (
                check_correlation_exposure,
                check_tradability,
            )
            _ok, _why = check_tradability(self.ex, symbol_full)
            if not _ok:
                _record_futures_candidate_block("tradability")
                log_event(f"{sym}: {_why}", "WAIT")
                return
            state_keys = getattr(self.state, "keys", None)
            open_symbols = list(state_keys()) if callable(state_keys) else []
            _ok, _why = check_correlation_exposure(
                open_symbols,
                symbol_full,
            )
            if not _ok:
                _record_futures_candidate_block("correlation")
                log_event(f"{sym}: {_why}", "WAIT")
                return
        except Exception as _te:
            _record_futures_candidate_block("tradability_error")
            log_event(
                f"{sym}: tradability gate error "
                f"({type(_te).__name__}: {_te})  entry skipped fail-closed",
                "WARN",
            )
            return

        entry_price = self._positive_float(r.get("price"))
        if entry_price <= 0:
            _record_futures_candidate_block("invalid_signal_price")
            log_event(
                f"{sym}: skipped  invalid screener price "
                f"{r.get('price')!r}",
                "WARN"
            )
            return

        # LLM budget only applies when the strategy is explicitly configured to
        # use LLM analysis. With USE_LLM=false: no news, no model call, no veto.
        use_llm = self._bool_cfg_value(self.C("USE_LLM", False), False)
        if use_llm:
            try:
                _llm_budget = int(os.getenv("FUT_LLM_BUDGET_PER_SCAN", "0"))
            except (ValueError, TypeError):
                _llm_budget = 0
            if (_llm_budget > 0
                    and getattr(self, "_llm_calls_this_tick", 0) >= _llm_budget):
                _record_futures_candidate_block("llm_budget")
                log_event(
                    f"{sym}: LLM budget ({_llm_budget}/scan) reached - "
                    f"deferring to next scan tick", "INFO")
                return
            self._llm_calls_this_tick = (
                getattr(self, "_llm_calls_this_tick", 0) + 1)

        log_event(
            f"{'Analyzing' if use_llm else 'Signal check'} {sym} (Futures) ...",
            "INFO")
        # Funding + OI
        from trading.native_training_qualification import (
            OriginalQuoteSourceDeadlineExpired,
            original_quote_source_deadline,
        )
        from config.exchange_config import FuturesScanFundingDeadlineExpired
        try:
            with original_quote_source_deadline(deadline_monotonic):
                from trading.original_futures_runtime_capture import invoke_original_futures_funding

                funding_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
                funding = invoke_original_futures_funding(
                    self, get_funding_info, self.ex, symbol_full, **funding_options,
                )
        except (FuturesScanFundingDeadlineExpired, OriginalQuoteSourceDeadlineExpired):
            _record_futures_candidate_block("funding_deadline")
            return
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            _record_futures_candidate_block("scan_deadline")
            return
        funding_rate, oi_usdt, oi_change = funding

        # screener_direction is "LONG" or "SHORT" based on which pipeline
        # found this candidate. Pass it to the LLM as a bias hint so the
        # model doesn't have to infer direction from scratch. When the
        # screener found a SHORT candidate (coin dumping + MACD < 0), the
        # LLM should start with that context instead of defaulting to LONG.
        screener_dir = str(r.get("screener_direction", "LONG")).upper()

        # FUT_LLM_VETO_ONLY only matters when USE_LLM=true. With USE_LLM=false,
        # hard price/screener signals decide and the LLM is never touched.
        veto_only = True
        if use_llm:
            veto_only = os.getenv("FUT_LLM_VETO_ONLY", "1").strip().lower() \
                not in ("0", "false", "no", "off")
        # BTC 24h move for the relative-strength gate (#3), from the regime
        # snapshot already computed this tick - NO extra API call.
        btc_change_input_present = "btc_24h" in regime
        btc_change_input_raw = regime.get("btc_24h", 0.0)
        btc_chg = float(btc_change_input_raw)

        ans = None
        news = ""
        llm_dir, llm_conf = "", "LOW"
        analysis_is_keyword = False

        if use_llm:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return
            # LLM analysis: in veto-only mode a failure must NOT block the trade.
            try:
                news_brain = self._news
                if deadline_monotonic is None:
                    news = news_brain.get_latest_news(sym)
                elif getattr(news_brain, "SUPPORTS_NEWS_SCAN_DEADLINE", False) is True:
                    news = news_brain.get_latest_news(sym, deadline_monotonic=deadline_monotonic)
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    return
                analysis_options = {}
                if (deadline_monotonic is not None
                        and getattr(news_brain, "SUPPORTS_SCAN_DEADLINE", False) is True):
                    analysis_options["deadline_monotonic"] = deadline_monotonic
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    return
                try:
                    ans = news_brain.analyze_sentiment(
                        sym, r["change_percent"],
                        r["rsi_15m"], r["rsi_1h"], r["rsi_4h"], news,
                        market_regime=regime, price=entry_price,
                        leverage=int(self.C("LEVERAGE")),
                        funding_rate=funding_rate,
                        open_interest_usdt=oi_usdt, oi_change=oi_change,
                        screener_direction=screener_dir,
                        **analysis_options,
                    )
                except TypeError:
                    # Older news_brain without the screener_direction kwarg.
                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                        return
                    ans = news_brain.analyze_sentiment(
                        sym, r["change_percent"],
                        r["rsi_15m"], r["rsi_1h"], r["rsi_4h"], news,
                        market_regime=regime, price=entry_price,
                        leverage=int(self.C("LEVERAGE")),
                        funding_rate=funding_rate,
                        open_interest_usdt=oi_usdt, oi_change=oi_change,
                        **analysis_options,
                    )
            except Exception as e:
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    return
                if not veto_only:
                    log_event(f"Analysis {sym} failed: {e}", "WARN")
                    self._log_error(f"Analyze {sym}", e)
                    return
                log_event(f"{sym}: LLM unavailable ({type(e).__name__}) - "
                          f"proceeding on price signal", "INFO")

            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return
            # Parse the LLM verdict (best-effort).
            analysis_is_keyword = "[keyword fallback" in str(ans or "").lower()
            try:
                if ans is not None:
                    llm_dir, llm_conf = (
                        self._news.parse_direction_and_confidence(ans))
            except Exception as e:
                if not veto_only:
                    log_event(f"parse_direction {sym} failed: {e}", "WARN")
                    return
                llm_dir, llm_conf = "", "LOW"
        if veto_only:
            # LLM = veto only: it can force a skip (WAIT), not choose direction.
            if use_llm:
                llm_vote = str(llm_dir or "").upper()
                source = "Keyword fallback" if analysis_is_keyword else "LLM veto"
                if llm_vote == "WAIT":
                    _record_futures_candidate_block("llm_veto")
                    log_event(f"{sym}: {source} (WAIT) - skipped", "WAIT")
                    return
                if (llm_vote in ("LONG", "SHORT")
                        and screener_dir in ("LONG", "SHORT")
                        and llm_vote != screener_dir):
                    _record_futures_candidate_block("llm_direction_conflict")
                    log_event(
                        f"{sym}: {source} ({llm_vote}) conflicts with "
                        f"screener ({screener_dir}) - skipped", "WAIT")
                    return
            direction = screener_dir
            ok_sig, confidence, sig_why = self._assess_entry_signal(
                r, direction, funding_rate, btc_chg)
            if not ok_sig:
                _record_futures_candidate_block("signal")
                log_event(f"{sym}: {direction} blocked  {sig_why}", "WAIT")
                return
        else:
            direction, confidence = llm_dir, llm_conf
            if direction == "WAIT":
                _record_futures_candidate_block("llm_veto")
                source = "Keyword fallback" if analysis_is_keyword else "AI"
                log_event(f"{sym}: {source} says WAIT - skipped", "WAIT")
                return
            # Screener-direction override on conflict (LLM LONG-bias).
            # The screener's direction is grounded in hard price action; the
            # LLM's is not. FUT_DIRECTION_CONFLICT = screener (default) | skip | llm
            if direction != screener_dir and screener_dir in ("LONG", "SHORT"):
                mode = os.getenv("FUT_DIRECTION_CONFLICT", "screener").strip().lower()
                if mode == "llm":
                    log_event(
                        f"{sym}: screener={screener_dir}, LLM={direction} "
                        f"(LLM override  proceeding with {direction})", "INFO")
                elif mode == "skip":
                    _record_futures_candidate_block("llm_direction_conflict")
                    log_event(
                        f"{sym}: screener={screener_dir} vs LLM={direction} "
                        f"conflict  skipping (FUT_DIRECTION_CONFLICT=skip)", "WAIT")
                    return
                else:  # 'screener' (default)
                    log_event(
                        f"{sym}: screener={screener_dir} vs LLM={direction} "
                        f"conflict  following screener ({screener_dir}), "
                        f"LLM bias overridden", "INFO")
                    direction = screener_dir
            # Apply the hard-signal gates (#2-#5) in legacy mode too.
            ok_sig, _conf_hs, sig_why = self._assess_entry_signal(
                r, direction, funding_rate, btc_chg)
            if not ok_sig:
                _record_futures_candidate_block("signal")
                log_event(f"{sym}: {direction} blocked  {sig_why}", "WAIT")
                return

        #  Regime-adaptive direction gate 
        # Trading against the regime needs a much stronger signal. In a clear
        # BEAR, only allow LONG on HIGH confidence (and vice-versa in a clear
        # BULL for SHORT). NEUTRAL lets both through. Disable via
        # FUT_REGIME_DIRECTION_GATE=0.
        try:
            _gate_on = os.getenv("FUT_REGIME_DIRECTION_GATE", "1").strip() \
                not in ("0", "false", "no", "off")
        except Exception:
            _gate_on = True
        if _gate_on:
            _reg = regime["regime"]
            _btc7 = float(regime.get("btc_7d", 0.0))
            _conf = str(confidence).upper()
            from core.constants import FUT_REGIME_BEAR_7D, FUT_REGIME_BULL_7D
            _bear_7d = FUT_REGIME_BEAR_7D
            _bull_7d = FUT_REGIME_BULL_7D
            from trading.mechanical_entry_signal import FuturesRegimePolicy, assess_futures_regime_gate
            _regime_policy = FuturesRegimePolicy(_gate_on, _bear_7d, _bull_7d)
            _allowed_regime, _blocked_regime = assess_futures_regime_gate(
                direction, _conf, _reg, _btc7, _regime_policy)
            if not _allowed_regime and _blocked_regime == "BEAR":
                _record_futures_candidate_block("regime")
                log_event(
                    f"{sym}: LONG blocked  BEAR regime (BTC 7d {_btc7:+.1f}%), "
                    f"counter-trend needs HIGH conf (got {_conf})", "WAIT")
                return
            if not _allowed_regime and _blocked_regime == "BULL":
                _record_futures_candidate_block("regime")
                log_event(
                    f"{sym}: SHORT blocked  BULL regime (BTC 7d {_btc7:+.1f}%), "
                    f"counter-trend needs HIGH conf (got {_conf})", "WAIT")
                return

        if regime_witness_scope:
            try:
                from trading.candidate_feature_evidence import normalize_consumed_regime_snapshot
                # These are observations of the already-frozen producer DTO.
                # In particular an inactive gate gains no mandatory float()
                # conversion or new trading prerequisite from telemetry.
                if any(type(regime.get(key)) not in (int, float) for key in ("btc_24h", "btc_7d")):
                    raise ValueError("regime witness numeric operands unavailable")
                if not _gate_on:
                    from core.constants import FUT_REGIME_BEAR_7D, FUT_REGIME_BULL_7D
                    _bear_7d, _bull_7d = FUT_REGIME_BEAR_7D, FUT_REGIME_BULL_7D
                consumed_regime = normalize_consumed_regime_snapshot({
                    "schema_version": 1, "policy_version": "futures_regime_direction_gate_v1",
                    "observation_basis": "actual_runtime_gate_operands", "regime": regime["regime"],
                    "btc_24h": btc_chg, "btc_7d": _btc7 if _gate_on else regime["btc_7d"],
                    "confidence": _conf if _gate_on else str(confidence).upper(),
                    "gate_enabled": _gate_on, "bear_7d_threshold": _bear_7d,
                    "bull_7d_threshold": _bull_7d,
                })
            except Exception:
                consumed_regime = None

        # Quality filters
        allow, why = self._quality_filters(sym, r, direction, confidence,
                                             funding_rate, oi_change)
        if not allow:
            _record_futures_candidate_block("quality_filters")
            log_event(f"{sym}: {direction} blocked  {why}", "WAIT")
            return

        # Spread check (live only)
        entry_spread_pct = None
        entry_submit_until = deadline_monotonic
        if not self.simulation:
            try:
                _entry_spread_stage = "ticker_call"
                deadline_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
                quote_timing = {}
                quote_source = "live_ticker"
                with _observe_futures_quote(quote_source):
                    entry_ticker = self._entry_ticker(
                        symbol_full,
                        timeout=4.0,
                        total_timeout=True,
                        quote_timing=quote_timing,
                        **deadline_options,
                    )
                _entry_spread_stage = "ticker_quote_validation"
                quote_received_at = (
                    quote_timing.get("received_at") if quote_timing.get("result") is entry_ticker else None
                )
                from core.constants import TICKER_STALE_MAX_SEC

                if not has_valid_spread_quotes(entry_ticker):
                    error_options = (
                        {} if deadline_monotonic is None
                        else {"reservation_deadline_monotonic": deadline_monotonic}
                    )
                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                        return
                    _entry_spread_stage = "spread_book_budget"
                    spread_book_reservation = try_consume_api_call(
                        "futures_entry_fetch_spread_book",
                        return_reservation=True,
                        **deadline_options,
                    )
                    if not spread_book_reservation:
                        _record_futures_candidate_block("spread_book_budget")
                        log_event(
                            f"{sym}: {direction} blocked  API budget "
                            "exhausted before spread order book",
                            "WAIT",
                        )
                        return
                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                        return
                    from trading.screener import owned_public_transport_timeout

                    _entry_spread_stage = "order_book_call"
                    book_dispatched = False
                    try:
                        original_book_fetch = self.ex.fetch_order_book
                        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                            return
                        capture = active_futures_market_capture()
                        observer = (nullcontext() if capture is None else
                                    capture.observe_original_futures_public_call(
                                        self.ex, "fetch_order_book", original_book_fetch))
                        with observer as native_trace:
                            if getattr(native_trace, "pre_dispatch_aborted", False) is True:
                                transport = nullcontext(False)
                            else:
                                transport = owned_public_transport_timeout(
                                    self.ex, original_book_fetch, deadline_monotonic,
                                )
                            with transport as within_budget:
                                if (not within_budget
                                        or (deadline_monotonic is not None and time.monotonic() >= deadline_monotonic)):
                                    veto = OriginalFuturesSpreadBookDeadlineExpired()
                                    if native_trace is not None:
                                        native_trace.scan_dispatch_veto = veto
                                    raise veto
                                book_dispatched = True
                                quote_source = "live_spread_book"
                                with _observe_futures_quote(quote_source):
                                    ob = original_book_fetch(symbol_full, limit=5)
                                    book_received_at = time.monotonic()
                                if native_trace is not None:
                                    native_trace.spread_book_post_deadline = book_received_at + TICKER_STALE_MAX_SEC
                        _entry_spread_stage = "order_book_symbol_validation"
                        if not explicit_trade_symbol_matches(ob, symbol_full):
                            raise ValueError(
                                "futures entry spread book changed requested symbol"
                            )
                    except OriginalFuturesSpreadBookDeadlineExpired:
                        _record_futures_candidate_block("spread_book_deadline")
                        return
                    except Exception:
                        if book_dispatched and isinstance(
                            spread_book_reservation, ApiCallReservation
                        ):
                            try:
                                record_api_error(
                                    "futures_entry_fetch_spread_book",
                                    spread_book_reservation,
                                    **error_options,
                                )
                            except Exception:
                                pass
                        raise
                    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                        return
                    _entry_spread_stage = "order_book_quote_validation"
                    top = extract_valid_top_of_book(ob)
                    if top is None:
                        _record_futures_candidate_block("invalid_spread_book")
                        if isinstance(
                            spread_book_reservation, ApiCallReservation
                        ):
                            try:
                                record_api_error(
                                    "futures_entry_fetch_spread_book",
                                    spread_book_reservation,
                                    **error_options,
                                )
                            except Exception:
                                pass
                        log_event(
                            f"{sym}: {direction} blocked  invalid spread "
                            "order book",
                            "WAIT",
                        )
                        return
                    entry_ticker = (
                        dict(entry_ticker)
                        if isinstance(entry_ticker, dict)
                        else {}
                    )
                    entry_ticker["bid"], entry_ticker["ask"] = top
                    quote_received_at = book_received_at

                _entry_spread_stage = "quote_freshness"
                now = time.monotonic()
                if (
                    type(quote_received_at) is not float
                    or not math.isfinite(quote_received_at)
                    or not 0 <= quote_received_at <= now
                ):
                    raise ValueError("entry quote receive time unavailable")
                quote_until = quote_received_at + TICKER_STALE_MAX_SEC
                _record_futures_quote_age(quote_source, (now - quote_received_at) * 1000)
                if now >= quote_until:
                    raise TimeoutError("entry quote freshness expired before spread validation")
                if entry_submit_until is None or quote_until < entry_submit_until:
                    entry_submit_until = quote_until
                _entry_spread_stage = "spread_validation"
                entry_spread_pct = self._spread_pct_from_ticker(entry_ticker)
                if not check_spread_ok(entry_ticker, log_event=log_event,
                                       symbol=sym, missing_ok=False):
                    _record_futures_candidate_block("wide_spread")
                    log_event(f"{sym}: {direction} blocked  spread too wide", "WAIT")
                    return
                _entry_spread_stage = "chase_validation"
                from core.constants import FUT_MAX_CHASE_PCT
                chase_pct = self._adverse_chase_pct(
                    entry_price,
                    entry_ticker,
                    direction,
                )
                if chase_pct is None:
                    _record_futures_candidate_block("executable_price_unavailable")
                    log_event(
                        f"{sym}: {direction} blocked  executable price "
                        "unavailable for chase guard",
                        "WAIT",
                    )
                    return
                if chase_pct > FUT_MAX_CHASE_PCT:
                    _record_futures_candidate_block("price_chase")
                    log_event(
                        f"{sym}: {direction} blocked  price chased "
                        f"{chase_pct:.2f}% from signal "
                        f"(max {FUT_MAX_CHASE_PCT:.2f}%)",
                        "WAIT",
                    )
                    return
            except Exception as e:
                _record_futures_candidate_block(_entry_spread_stage)
                suffix = ""
                try:
                    if type(e) is TimeoutError:
                        origin = getattr(e, 'ticker_timeout_origin', None)
                        if type(origin) is str and origin in _TICKER_TIMEOUT_ORIGINS:
                            suffix = f' timeout_origin={origin}'
                        worker = getattr(e, 'ticker_timeout_worker', None)
                        if type(worker) is tuple and len(worker) == 6:
                            stage, relation, delta_before, delta_after, returned, seen = worker
                            if (type(stage) is str and stage in _TICKER_TIMEOUT_WORKER_STAGES
                                    and type(relation) is str and relation in (
                                        'unproven', 'clock_before_nominal_wait_boundary')
                                    and type(returned) is bool and type(seen) is bool
                                    and ((delta_before is None and delta_after is None) or (
                                        type(delta_before) is int and type(delta_after) is int
                                        and -2**63 < delta_before <= delta_after < 2**63))):
                                suffix += (f' worker_stage={stage} clock_relation={relation}'
                                           f' worker_mark_clock_delta_ms={delta_before}:{delta_after}'
                                           f' fetch_returned={returned}'
                                           f' worker_seen_before_wait={seen}')
                        join = getattr(e, 'ticker_timeout_join_v1', None)
                        if type(join) is tuple and len(join) == 3:
                            future_id, wait_timeout, caught_after = join
                            if (type(future_id) is int and 0 < future_id < 2**64
                                    and (type(wait_timeout) is int or type(wait_timeout) is float)
                                    and 0 <= wait_timeout < 2**31
                                    and type(caught_after) is int
                                    and 0 <= caught_after < 2**63):
                                suffix += (f' ticker_future_id={future_id}'
                                           f' ticker_wait_timeout_s={wait_timeout!r}'
                                           f' ticker_caught_after_ns={caught_after}')
                except Exception:
                    pass
                log_event(
                    f"{sym}: {direction} blocked  spread check unavailable "
                    f"({type(e).__name__}) stage={_entry_spread_stage}{suffix}",
                    "WAIT",
                )
                return

        from trading.entry_lifecycle import (emit_entry_lifecycle, record_entry_abort_locally,
                                             new_entry_id)
        entry_mode = "SIM" if self.simulation else "LIVE"
        entry_id = new_entry_id(
            bot=self.BOT_NAME, symbol=sym, mode=entry_mode,
            direction=direction)

        def abort_if_entry_expired() -> bool:
            if entry_submit_until is not None and time.monotonic() >= entry_submit_until:
                _record_futures_candidate_block("entry_deadline")
                record_entry_abort_locally(entry_id, bot=self.BOT_NAME, symbol=sym)
                return True
            return False

        if abort_if_entry_expired():
            return
        from trading.original_futures_runtime_capture import (
            begin_original_futures_features,finish_original_futures_features,
            invoke_original_futures_expectancy,record_original_futures_entry,
        )
        from trading.native_training_qualification import original_quote_source_deadline

        with original_quote_source_deadline(entry_submit_until):
            futures_feature_pending = begin_original_futures_features(
                self, entry_id=entry_id, symbol=symbol_full, direction=direction,
                raw_features={"spread_bps":entry_spread_pct,"funding_rate_pct":funding_rate,
                    "oi_change_pct":oi_change,"change_pct":r.get("change_percent"),
                    "btc_change_pct":btc_change_input_raw if btc_change_input_present else None},
            )
        try:
            quality = score_futures_entry(
                direction=direction,
                confidence=confidence,
                rsi_15m=r.get("rsi_15m"),
                rsi_1h=r.get("rsi_1h"),
                rsi_4h=r.get("rsi_4h"),
                change_pct=r.get("change_percent"),
                btc_change_pct=btc_chg,
                funding_rate_pct=funding_rate,
                oi_change_pct=oi_change,
                spread_pct=entry_spread_pct,
                regime=regime.get("regime"),
            )
        except Exception:
            quality = EntryQuality(
                score=0, label="LOW", reasons=("score_error",),
                components={})
        quality_fields = quality.as_log_fields()
        quality_fields.update({
            "bot": self.BOT_NAME,
            "symbol": sym,
            "full_symbol": symbol_full,
            "stage": "candidate_pre_order",
            "mode": "SIM" if self.simulation else "LIVE",
            "direction": direction,
            "confidence": confidence,
            "spread_pct": entry_spread_pct,
            "funding_rate_pct": funding_rate,
            "oi_change_pct": oi_change,
            "entry_quality_min_score": self._entry_quality_min_score(),
            "entry_id": entry_id,
        })
        try:
            log_struct("futures_entry_quality", **quality_fields)
        except Exception:
            pass
        FuturesScanMixin._record_entry_quality_shadow(
            self,
            quality=quality,
            entry_id=entry_id,
            symbol=sym,
            direction=direction,
        )
        from trading.expectancy_telemetry import (
            expectancy_feature_bps,
            expectancy_feature_value,
        )

        expectancy_features = {
            "score": float(quality.score),
            "spread_bps": expectancy_feature_bps(entry_spread_pct),
            "funding_rate_pct": expectancy_feature_value(funding_rate),
            "oi_change_pct": expectancy_feature_value(oi_change),
            "change_pct": expectancy_feature_value(r.get("change_percent")),
            "btc_change_pct": expectancy_feature_value(btc_chg),
        }
        with original_quote_source_deadline(entry_submit_until):
            futures_feature_observation = finish_original_futures_features(
                self, futures_feature_pending, features=expectancy_features, raw_score=quality.score,
            )
        if abort_if_entry_expired():
            return
        from trading.expectancy_telemetry import emit_expectancy_candidate

        feature_receipt_out = {}
        feature_fact_context = None
        if self.simulation and self.BOT_NAME == "FUTURES":
            try:
                from trading.candidate_microstructure import _simulated_execution_scope
                from trading.candidate_feature_evidence import (
                    FEATURE_POLICY_VERSION_V2, FEATURE_POLICY_VERSION_V3, normalize_feature_context,
                )
                from trading.futures_sim_entry_build import observe_futures_sim_entry_build
                if consumed_regime is None:
                    raise ValueError("actual consumed regime witness unavailable")
                scope = _simulated_execution_scope(self.ex, symbol_full)
                entry_build = observe_futures_sim_entry_build(self, "open_trade")
                feature_fact_context = normalize_feature_context({
                    "schema_version": 3 if entry_build is not None else 2, "bot_name": "FUTURES", "mode": "SIM",
                    "symbol": sym, "venue_symbol": symbol_full, "venue": scope["venue"],
                    "market_type": scope["market_type"], "direction": direction,
                    "feature_policy_version": FEATURE_POLICY_VERSION_V3 if entry_build is not None else FEATURE_POLICY_VERSION_V2,
                    **({"entry_process_build": entry_build} if entry_build is not None else {}),
                    "consumed_regime": consumed_regime})
            except Exception:
                feature_fact_context = None
        emit_expectancy_candidate(
            bot=self.BOT_NAME,
            entry_id=entry_id,
            symbol=sym,
            mode=entry_mode,
            direction=direction,
            features=expectancy_features,
            venue_symbol=symbol_full,
            **({"deadline_monotonic": entry_submit_until} if entry_submit_until is not None else {}),
            **({"feature_fact_context": feature_fact_context, "feature_receipt_out": feature_receipt_out}
               if feature_fact_context is not None else {}),
            quality_decision={
                "score": float(quality.score),
                "minimum_score": float(self._entry_quality_min_score()),
                "label": quality.label,
                "reasons": list(quality.reasons),
                "would_block": bool(
                    "score_error" in quality.reasons
                    or quality.score < self._entry_quality_min_score()
                ),
            },
        )

        if abort_if_entry_expired():
            return

        if (not self.simulation and self._entry_quality_filter_enabled()
                and ("score_error" in quality.reasons
                     or quality.score < self._entry_quality_min_score())):
            _record_futures_candidate_block("entry_quality")
            log_event(
                f"{sym}: {direction} blocked  entry quality "
                f"{quality.score} < {self._entry_quality_min_score():.0f} "
                f"({quality.label}; {','.join(quality.reasons) or 'no_reason'})",
                "WAIT")
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="blocked", mode=entry_mode, reason="entry_quality")
            return

        from trading.expectancy_runtime import evaluate_runtime_expectancy

        expectancy_mode = normalize_gate_mode(
            self.C("NET_EXPECTANCY_MODE", "shadow")
        )
        from trading.entry_model_pin import (
            prepare_entry_model_context, entry_model_decision_scope, entry_model_protocol_ready,
        )
        try:
            model_context = prepare_entry_model_context(self, entry_id=entry_id,
                symbol=symbol_full, direction=direction, execution_mode=entry_mode)
        except (ValueError, TypeError):
            _record_futures_candidate_block("entry_model_pin")
            emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="blocked", mode=entry_mode, reason="entry_model_pin_unavailable", direction=direction)
            return
        with entry_model_decision_scope(model_context):
            expectancy = invoke_original_futures_expectancy(
                self, futures_feature_observation, evaluate_runtime_expectancy,
                bot_name=self.BOT_NAME,
                mode=expectancy_mode,
                features=expectancy_features,
            )
        try:
            log_struct(
                "net_expectancy_decision",
                bot=self.BOT_NAME,
                entry_id=entry_id,
                symbol=sym,
                mode=expectancy_mode,
                allowed=expectancy.allowed,
                shadow_allowed=expectancy.shadow_allowed,
                expected_net_bps=expectancy.expected_net_bps,
                probability_positive=expectancy.probability_positive,
                model_version=expectancy.model_version,
                reason=expectancy.reason,
            )
        except Exception:
            pass
        if not entry_model_protocol_ready(model_context):
            _record_futures_candidate_block("entry_model_pin")
            emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="blocked", mode=entry_mode, reason="entry_model_pin_unavailable", direction=direction)
            return
        if not expectancy.allowed:
            _record_futures_candidate_block("net_expectancy")
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="blocked", mode=entry_mode,
                reason="net_expectancy", direction=direction,
            )
            log_event(
                f"{sym}: net expectancy blocked entry ({expectancy.reason})",
                "WAIT",
            )
            return

        if abort_if_entry_expired():
            return
        #  Bull/Bear devil's-advocate veto (2nd LLM call, ~3-4s) 
        # Skipped in veto-only mode by default: direction is already price-based
        # and the hard-signal filters (#2-#5) gate quality, so a second LLM veto
        # just doubles inference time for little gain. Force it with
        # FUT_BULL_BEAR_IN_VETO=1; in LLM-led mode it always runs.
        _do_challenge = (not veto_only) or os.getenv(
            "FUT_BULL_BEAR_IN_VETO", "0").strip().lower() in ("1", "true", "yes", "on")
        if _do_challenge and ans is not None:
            try:
                news_brain = self._news
                challenge = getattr(news_brain, "futures_bull_bear_challenge", None)
                if callable(challenge):
                    challenge_options = {}
                    if (entry_submit_until is not None
                            and getattr(news_brain, "SUPPORTS_CHALLENGE_SCAN_DEADLINE", False) is True):
                        challenge_options["deadline_monotonic"] = entry_submit_until
                    if abort_if_entry_expired():
                        return
                    verdict = challenge(sym, direction, ans,
                                        context_brief=(news or "")[:300], **challenge_options)
                    if abort_if_entry_expired():
                        return
                    if verdict == "OVERRIDE_WAIT":
                        log_event(
                            f"{sym}: Bull/Bear-Veto  {direction} verworfen "
                            f"(Risiken berwiegen)", "WAIT"
                        )
                        emit_entry_lifecycle(
                            entry_id, bot=self.BOT_NAME, symbol=sym,
                            stage="blocked", mode=entry_mode,
                            reason="bull_bear_veto")
                        return
            except Exception as e:
                if abort_if_entry_expired():
                    return
                # Veto ist best-effort; ein Fehler darf den Trade nicht hart
                # blockieren (auer fail-closed greift bereits in der Fn).
                log_event(f"{sym}: Bull/Bear-Veto uebersprungen "
                          f"({type(e).__name__})", "INFO")

        if abort_if_entry_expired():
            return
        # Position sizing
        margin_usdt = get_position_size(self.BOT_NAME)
        try:
            margin_usdt = float(margin_usdt)
        except (TypeError, ValueError, OverflowError):
            margin_usdt = 0.0
        if not math.isfinite(margin_usdt) or margin_usdt <= 0:
            log_event(
                f"{sym}: {direction} skipped  invalid margin "
                f"{margin_usdt!r}",
                "WARN",
            )
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="aborted", mode=entry_mode, reason="invalid_size")
            return
        if regime["regime"] == "BEAR" and direction == "LONG":
            margin_usdt = max(5.0, margin_usdt * 0.5)
            log_event(f"BEAR phase + LONG: margin halved to {margin_usdt} USDT", "INFO")
        elif regime["regime"] == "NEUTRAL":
            margin_usdt = max(5.0, margin_usdt * 0.75)
            log_event(f"NEUTRAL phase: margin reduced to {margin_usdt} USDT", "INFO")

        # Additional BTC-7d headwind check (independent of regime).
        # Even if the regime is NEUTRAL, a sustained negative BTC trend
        # (~-5% over 7 days) is a real headwind for LONGs. Adds a soft margin
        # damping for LONGs in negative-trend NEUTRAL markets without blocking
        # them entirely.
        btc_7d = regime.get("btc_7d", 0.0)
        btc_24h = regime.get("btc_24h", 0.0)
        if direction == "LONG" and btc_7d < -3.0 and regime["regime"] == "NEUTRAL":
            old_margin = margin_usdt
            margin_usdt = max(5.0, margin_usdt * 0.75)
            log_event(
                f"NEUTRAL + BTC 7d {btc_7d:+.1f}% headwind: LONG margin "
                f"reduced {old_margin:.1f} -> {margin_usdt:.1f} USDT", "INFO"
            )

        # SHORT in NEUTRAL with sideways BTC is risky: when BTC is flat
        # (~1.5% in 24h), shorts are often catching falling knives that bounce
        # immediately. Reduce margin similarly.
        if (direction == "SHORT" and regime["regime"] == "NEUTRAL"
                and -1.5 <= btc_24h <= 1.5):
            old_margin = margin_usdt
            margin_usdt = max(5.0, margin_usdt * 0.75)
            log_event(
                f"NEUTRAL + flat BTC ({btc_24h:+.1f}%): SHORT margin "
                f"reduced {old_margin:.1f} -> {margin_usdt:.1f} USDT", "INFO"
            )

        # Balance pre-check (live only)  avoid InsufficientBalance retry spam
        if not self.simulation:
            if abort_if_entry_expired():
                return
            try:
                from bot_utils.balance import safe_fetch_balance_usdt
                available = safe_fetch_balance_usdt(
                    self.ex, error_logger=self._log_error,
                    deadline_monotonic=entry_submit_until,
                )
            except Exception as exc:
                if abort_if_entry_expired():
                    return
                self._log_error(f"{sym} balance precheck", exc)
                available = None
            if abort_if_entry_expired():
                return
            if available is None:
                _record_futures_candidate_block("balance_unavailable")
                log_event(
                    f"{sym}: skipping {direction}  free USDT balance "
                    f"unavailable", "WARN"
                )
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="blocked", mode=entry_mode,
                    reason="balance_unavailable")
                return
            required = margin_usdt * 1.05
            if required > available:
                _record_futures_candidate_block("insufficient_balance")
                log_event(
                    f"{sym}: skipping {direction}  need {required:.2f} USDT "
                    f"but only {available:.2f} USDT free", "WARN"
                )
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="blocked", mode=entry_mode,
                    reason="insufficient_balance")
                return

        #  Order placement 
        leverage = int(self.C("LEVERAGE"))
        # Real maintenance-margin TIER (not the flat 0.01 default) for BOTH SIM
        # and LIVE (M-1) so the liq price isn't optimistic on high-MM small-caps.
        # The tier is market metadata  available without a live position  so
        # SIM gets the same liq accuracy the exits path already uses.
        try:
            mm_rate = get_maintenance_margin_rate(self.ex, symbol_full)
        except Exception:
            mm_rate = 0.01
        liq_price = calc_liquidation_price(entry_price, leverage, direction, mm_rate)

        amount = 0.0
        fill_price = entry_price
        fees_paid = 0.0
        entry_verified = bool(self.simulation)
        if self.simulation and entry_submit_until is not None:
            from core.clock import utc_now_str

            try:
                entry_time = utc_now_str(deadline_monotonic=entry_submit_until)
            except TimeoutError:
                abort_if_entry_expired()
                return
        else:
            entry_time = _utc_now_str()
        sim_tca_pending = None
        sim_arrival_book = None
        sim_arrival_received_at_ms = None

        if self.simulation:
            # Capture the current-process receipt and interval BEFORE actual
            # SIM notional/contracts/fee calculations, not after the fill.
            feature_prefill = None
            if feature_fact_context is not None:
                from trading.expectancy_telemetry import capture_prefill_feature_observation
                entry_build = feature_fact_context.get("entry_process_build")
                if entry_build is None or observe_futures_sim_entry_build(self, "open_trade") == entry_build:
                    feature_prefill = capture_prefill_feature_observation(
                        entry_id=entry_id, receipt=feature_receipt_out.get("receipt"),
                        context=feature_fact_context,
                        **({"deadline_monotonic": entry_submit_until} if entry_submit_until is not None else {}))
            if abort_if_entry_expired():
                return
            try:
                notional = float(margin_usdt) * float(leverage)
                contract_size = max(self._get_contract_size(symbol_full), 1e-9)
                coins = (notional / entry_price) if entry_price > 0 else 0.0
                amount = coins / contract_size
                from bot_utils.fee_math import taker_fee_rate
                fee_rate = taker_fee_rate(self.ex, symbol_full)
                fees_paid = notional * fee_rate
            except (TypeError, ValueError, ZeroDivisionError):
                amount = 0.0
                fees_paid = 0.0
            if amount <= 0:
                _record_futures_candidate_block("invalid_sim_amount")
                log_event(f"{sym}: SIM {direction} amount=0  skip", "WARN")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="aborted", mode=entry_mode,
                    reason="invalid_sim_amount")
                return
            if abort_if_entry_expired():
                return
            # Finish bounded metadata reads before freezing the SIM fill.
            from trading.market_filters import MarketRegimeDeadlineExpired

            sim_deadline_options = ({} if entry_submit_until is None else
                                    {"deadline_monotonic": entry_submit_until})
            try:
                sim_btc_trend = get_btc_change(self.ex, hours=1, **sim_deadline_options)
                if abort_if_entry_expired():
                    return
                sim_fear_greed = get_fear_greed(**sim_deadline_options)
            except MarketRegimeDeadlineExpired:
                if abort_if_entry_expired():
                    return
                raise
            if abort_if_entry_expired():
                return
            # Capture the actual public book before freezing this SIM fill.
            # Its quantities and the position amount are both CONTRACTS.
            try:
                from trading.candidate_microstructure import prepare_simulated_entry_book

                unavailable_reason = "capture_contract_size_unavailable"
                if (not isinstance(contract_size, bool)
                        and isinstance(contract_size, (int, float))
                        and math.isfinite(contract_size) and contract_size > 0):
                    with _observe_futures_quote("sim_arrival_book"):
                        prepared = prepare_simulated_entry_book(
                            exchange=self.ex, symbol=symbol_full,
                            side="buy" if direction == "LONG" else "sell", amount=amount,
                            contract_size=contract_size,
                            depth_levels=int(self.C("TCA_DEPTH_LEVELS", 20)),
                            **sim_deadline_options,
                        )
                    unavailable_reason = "entry_orderbook_unavailable"
                    if prepared is not None:
                        sim_arrival_book, sim_arrival_received_at_ms = prepared
                        unavailable_reason = None
                if abort_if_entry_expired():
                    return
                from datetime import datetime, timezone
                from core.clock import now_ms

                fill_time_ms = float(now_ms(**sim_deadline_options))
                if not math.isfinite(fill_time_ms) or fill_time_ms <= 0:
                    raise ValueError("SIM fill time is invalid")
                if sim_arrival_received_at_ms is not None:
                    _record_futures_quote_age("sim_arrival_book", fill_time_ms - sim_arrival_received_at_ms)
                entry_time = datetime.fromtimestamp(
                    fill_time_ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                capture_anchor = datetime.fromtimestamp(
                    math.ceil(fill_time_ms / 1000), timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                feature_capsule = None
                if feature_prefill is not None:
                    try:
                        from trading.candidate_feature_evidence import bind_prefill_observation
                        feature_capsule = bind_prefill_observation(feature_prefill, fill_time_ms=fill_time_ms)
                    except Exception:
                        pass
                sim_tca_pending = self._new_simulated_entry_tca_pending(
                    entry_id=entry_id, symbol=symbol_full,
                    side="buy" if direction == "LONG" else "sell", amount=amount,
                    fill_price=fill_price, fee_rate=fee_rate,
                    notional_usdt=amount * contract_size * fill_price,
                    filled_at=capture_anchor, fill_time_ms=fill_time_ms,
                    arrival_unavailable_reason=unavailable_reason,
                    **({"feature_capsule": feature_capsule} if feature_capsule is not None else {}),
                )
            except Exception as capture_exc:
                if abort_if_entry_expired():
                    return
                from bot_utils.silent_log import silent_log

                silent_log("FUTURES SIM entry arrival preparation", capture_exc)
            if abort_if_entry_expired():
                return
            if getattr(self, "_research_entry_cost_filter", False):
                from trading.futures_entry_cost_research import research_entry_cost_decision

                reason, spread = research_entry_cost_decision(
                    sim_arrival_book, receipt_ms=sim_arrival_received_at_ms,
                    would_fill_ms=fill_time_ms if sim_tca_pending is not None else None,
                    side="buy" if direction == "LONG" else "sell", amount=amount,
                )
                if abort_if_entry_expired():
                    return
                if reason is not None:
                    _record_futures_candidate_block(reason)
                    emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym, stage="aborted",
                                         mode=entry_mode, reason=reason, arrival_spread_bps=spread)
                    return
        else:
            # mm_rate + liq_price already computed above with the real tier.
            margin_mode = str(self.C("MARGIN_MODE", "isolated") or "isolated").lower()
            entry_claim_attempted = False
            entry_submission_attempted = False
            entry_basis_checkpoint_attempted = False
            try:
                notional = margin_usdt * leverage
                amount_coins = notional / entry_price
                # MEXC swap contracts have a contractSize (e.g. MEME=100). The
                # order `amount` must be in CONTRACTS, not raw coins:
                #   contracts = coins / contractSize
                raw_contract_size = self._get_contract_size(symbol_full)
                if isinstance(raw_contract_size, bool):
                    contract_size = 0.0
                else:
                    contract_size = self._positive_float(raw_contract_size)
                if contract_size <= 0.0:
                    log_event(f"{sym}: invalid contract size - skipping", "WARN")
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="aborted", mode=entry_mode,
                        reason="invalid_contract_size", direction=direction)
                    return
                amount_contracts = amount_coins / contract_size

                # MIN-AMOUNT GATE: some markets (e.g. KAS) require a minimum
                # order amount / integer step. With halved BEAR-LONG margin the
                # computed contracts can fall below that floor; the exchange
                # rejects with "must be greater than minimum amount precision".
                # Skip cleanly instead of failing the order 3x in a row.
                min_contracts = 0.0
                try:
                    _mkt = (getattr(self.ex, "markets", {}) or {}).get(symbol_full, {})
                    _min_amt = (((_mkt.get("limits") or {}).get("amount") or {}).get("min"))
                    min_contracts = self._positive_float(_min_amt)
                    if min_contracts > 0.0 and amount_contracts < min_contracts:
                        log_event(
                            f"{sym}: order amount {amount_contracts:g} < exchange "
                            f"min {min_contracts:g} (margin too small for this "
                            f"contract) - skipping", "INFO")
                        emit_entry_lifecycle(
                            entry_id, bot=self.BOT_NAME, symbol=sym,
                            stage="blocked", mode=entry_mode,
                            reason="below_min_amount", direction=direction)
                        return
                except Exception:
                    pass

                try:
                    from config.exchange_config import safe_amount_to_precision
                    raw_contracts = safe_amount_to_precision(
                        self.ex, symbol_full, amount_contracts)
                    amount_contracts = (
                        0.0 if isinstance(raw_contracts, bool)
                        else float(raw_contracts)
                    )
                except Exception:
                    raw_contracts = amount_contracts
                    amount_contracts = 0.0
                if (not math.isfinite(amount_contracts)
                        or amount_contracts <= 0):
                    log_event(
                        f"Order {sym}: invalid amount {raw_contracts!r} "
                        f"after precision - skip", "WARN")
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="aborted", mode=entry_mode,
                        reason="invalid_precision_amount", direction=direction)
                    return
                if min_contracts > 0.0 and amount_contracts < min_contracts:
                    log_event(
                        f"{sym}: precision amount {amount_contracts:g} < "
                        f"exchange min {min_contracts:g} - skipping", "INFO")
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="blocked", mode=entry_mode,
                        reason="precision_below_min_amount", direction=direction)
                    return

                # SAFETY GATE: never let the real cost exceed the intended
                # notional by more than a small tolerance. Catches any
                # contract_size / sizing regression BEFORE it hits the exchange.
                est_cost = amount_contracts * contract_size * entry_price
                if est_cost > notional * 1.5:
                    log_event(
                        f"{sym}: SIZING ABORT - est cost {est_cost:.2f} >> "
                        f"intended notional {notional:.2f} "
                        f"(contract_size={contract_size}); refusing order",
                        "ERROR")
                    log_struct("futures_open_aborted", symbol=sym,
                               reason="sizing_safety_gate",
                               est_cost=est_cost, notional=notional)
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="aborted", mode=entry_mode,
                        reason="sizing_safety_gate", direction=direction)
                    return

                from trading.portfolio_guard import evaluate_exchange_entry
                from trading.portfolio_risk import portfolio_limits_from_config
                portfolio_mode = normalize_gate_mode(
                    self.C("PORTFOLIO_RISK_MODE", "shadow")
                )
                portfolio_decision = evaluate_exchange_entry(
                    exchange=self.ex,
                    intent_id=entry_id,
                    bot_name=self.BOT_NAME,
                    symbol=sym,
                    side=direction,
                    requested_notional=notional,
                    mode=portfolio_mode,
                    limits=portfolio_limits_from_config(self.C),
                )
                try:
                    log_struct(
                        "portfolio_entry_decision",
                        bot=self.BOT_NAME,
                        entry_id=entry_id,
                        symbol=sym,
                        mode=portfolio_mode,
                        allowed=portfolio_decision.allowed,
                        shadow_allowed=portfolio_decision.shadow_allowed,
                        reasons=list(portfolio_decision.reasons),
                        gross_after=portfolio_decision.gross_after,
                        net_after=portfolio_decision.net_after,
                    )
                except Exception:
                    pass
                if not portfolio_decision.allowed:
                    _record_futures_candidate_block("portfolio_risk")
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="blocked", mode=entry_mode,
                        reason="portfolio_risk", direction=direction,
                    )
                    log_event(
                        f"{sym}: portfolio risk blocked entry: "
                        f"{', '.join(portfolio_decision.reasons)}",
                        "WAIT",
                    )
                    return

                side = "buy" if direction == "LONG" else "sell"
                try:
                    _lev_int = int(leverage)
                except (ValueError, TypeError):
                    _lev_int = leverage
                from trading.execution_quality import make_client_order_id
                _cid = make_client_order_id(entry_id, "entry", self.BUY_PREFIX)

                def _entry_order_params(order_client_id):
                    return entry_params(
                        position_side=(
                            "long" if direction == "LONG" else "short"
                        ),
                        margin_mode=margin_mode,
                        leverage=_lev_int,
                        client_order_id=order_client_id,
                    )

                maker_order_params = _entry_order_params(_cid)

                def _submit_market_entry(
                    order_amount=amount_contracts,
                    order_client_id=_cid,
                ):
                    return create_order_with_retry(
                        self.ex,
                        symbol_full,
                        side,
                        order_amount,
                        params=_entry_order_params(order_client_id),
                        shutdown_event=self._shutdown_event,
                        action_label=f"open {sym}",
                        log_event=log_event,
                        log_struct=log_struct,
                        **({"entry_deadline_monotonic": entry_submit_until}
                           if entry_submit_until is not None else {}),
                    )

                from trading.entry_executor import (
                    MakerFirstConfig,
                    execute_entry_order,
                )
                maker_config = MakerFirstConfig(
                    mode=str(
                        self.C("MAKER_FIRST_MODE", "disabled") or "disabled"
                    ).strip().lower(),
                    ttl_seconds=float(
                        self.C("MAKER_FIRST_TTL_SECONDS", 3.0)
                    ),
                    market_fallback=self._bool_cfg_value(
                        self.C("MAKER_FIRST_MARKET_FALLBACK", False), False
                    ),
                    depth_levels=int(self.C("TCA_DEPTH_LEVELS", 20)),
                )

                # Claim before changing exchange-side leverage/margin state.
                # The initial coexistence read is not atomic; another bot can
                # win the symbol between that read and this commit boundary.
                def require_entry_budget():
                    if (entry_submit_until is not None
                            and time.monotonic() >= entry_submit_until):
                        raise FuturesOrderNotSubmitted("entry scan deadline expired before submit")

                entry_notional_ceiling = self._oversize_notional_ceiling(
                    leverage
                )
                from core.database import claim_symbol_for_entry
                require_entry_budget()
                entry_claim_attempted = True
                if not claim_symbol_for_entry(
                    self.BOT_NAME,
                    sym,
                    direction,
                    intent_id=entry_id,
                    notional_usdt=notional,
                    mode=entry_mode,
                    contract_size=contract_size,
                    oversize_notional_ceiling=entry_notional_ceiling,
                    reservation_ceiling_usdt=(
                        portfolio_decision.reservation_ceiling_usdt
                        if portfolio_mode == "enforce" else None
                    ),
                ):
                    log_event(f"{sym} claimed by another bot  skip "
                              f"(coexistence)", "WAIT")
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="blocked", mode=entry_mode,
                        reason="claim_conflict")
                    return

                # must_set_leverage raises on failure  ABORT trade. Do this
                # only after all local sizing/precision gates and the atomic
                # ownership claim have passed.
                admin_deadline_options = (
                    {"deadline_monotonic": entry_submit_until}
                    if entry_submit_until is not None else {}
                )
                require_entry_budget()
                try:
                    must_set_leverage(self.ex, leverage, symbol_full,
                                      direction=direction, margin_mode=margin_mode,
                                      shutdown_event=self._shutdown_event,
                                      **admin_deadline_options)
                except LeverageNotSetError as lev_e:
                    log_event(
                        f"set_leverage failed for {sym} at {leverage}x  "
                        f"ABORTING trade ({lev_e})", "WARN"
                    )
                    log_struct("futures_open_aborted",
                                symbol=sym, leverage=leverage,
                                reason="set_leverage_failed")
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="aborted", mode=entry_mode,
                        reason="set_leverage_failed")
                    released = self._release_untracked_futures_entry_claim(
                        sym,
                        "set leverage failure",
                        entry_id=entry_id,
                    )
                    if released:
                        try:
                            from core.database import release_portfolio_reservation

                            release_portfolio_reservation(entry_id)
                        except Exception as cleanup_exc:
                            self._log_error(
                                f"release leverage-failed reservation {sym}",
                                cleanup_exc,
                            )
                    return
                require_entry_budget()
                safe_set_margin_mode(self.ex, margin_mode, symbol_full,
                                     leverage=leverage, direction=direction,
                                     shutdown_event=self._shutdown_event,
                                     **admin_deadline_options)
                require_entry_budget()
                entry_basis_checkpoint_attempted = True
                if not _checkpoint_futures_entry_basis(
                    self.state, sym, {
                        "entry_id": entry_id, "position_type": direction,
                        "buy": entry_price, "highest": entry_price,
                        "buy_time": entry_time, "amount": amount_contracts,
                        "original_amount": amount_contracts,
                        "invested_usdt": margin_usdt, "leverage": leverage,
                        "entry_contract_size": contract_size,
                        "provisional": True, "entry_price_unverified": True,
                        "futures_entry_client_order_id": _cid,
                        "futures_entry_requested_amount": amount_contracts,
                        "futures_entry_observed_amount": 0.0,
                    },
                ):
                    raise RuntimeError("entry basis checkpoint failed before submit")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="order_attempt", mode=entry_mode,
                    direction=direction)
                require_entry_budget()
                entry_submission_attempted = True
                pre_submit_guard = self._entry_pre_submit_allowed
                if self.BOT_NAME == 'FUTURES' and entry_submit_until is not None:
                    pre_submit_guard = partial(pre_submit_guard, deadline_monotonic=entry_submit_until)
                with _observe_futures_https_entry(quote_source, quote_received_at):
                    order = execute_entry_order(
                        exchange=self.ex,
                        symbol=symbol_full,
                        side=side,
                        amount=amount_contracts,
                        intent_id=entry_id,
                        client_order_id=_cid,
                        bot_name=self.BOT_NAME,
                        mode=entry_mode,
                        reference_price=entry_price,
                        market_order=_submit_market_entry,
                        maker_order_params=maker_order_params,
                        pre_submit_guard=pre_submit_guard,
                        config=maker_config,
                        **({"deadline_monotonic": entry_submit_until}
                           if entry_submit_until is not None else {}),
                    )
                # Preserve the original native result before later refreshes.
                # Optional capture keeps full maker/fallback legs out of _order.
                entry_fill_source_order = order
                # Prefer the ACTUAL filled amount. Bitget often returns
                # filled=0/None on the initial market-order response (the fill
                # settles ~200-500ms later); on a missing filled, briefly
                # reload via fetch_order so Monitor/PnL/Funding use the real
                # size instead of the requested one.
                filled_raw = order.get("filled")
                amount = self._positive_float(filled_raw)
                entry_verified = amount > 0
                verified_fill_price = False
                latest_order = order
                latest_order_identity_conflict = False
                if amount <= 0:
                    from bot_utils.futures_order import (
                        _exchange_id,
                        _explicit_order_ids,
                        _order_request_conflicts,
                        _requested_position_side,
                    )
                    from bot_utils.order_utils import order_id_text_or_none

                    original_order_ids = _explicit_order_ids(order)
                    expected_position_side = _requested_position_side(
                        _entry_order_params(_cid)
                    )
                    oid = (
                        order_id_text_or_none(order.get("id"))
                        or order_id_text_or_none(order.get("orderId"))
                    )
                    if oid:
                        import time as _t
                        for _att in range(2):
                            _t.sleep(0.4 * (1 + _att))
                            try:
                                reservation = try_consume_api_call(
                                    "futures_entry_fill_fetch_order",
                                    critical=True,
                                    return_reservation=True,
                                )
                            except Exception as budget_exc:
                                log_event(
                                    f"{sym}: entry fill refresh skipped - API "
                                    f"budget gate unavailable "
                                    f"({type(budget_exc).__name__})",
                                    "WARN",
                                )
                                break
                            if not reservation:
                                log_event(
                                    f"{sym}: entry fill refresh skipped - API "
                                    f"budget exhausted",
                                    "WARN",
                                )
                                break
                            try:
                                try:
                                    refreshed = self.ex.fetch_order(
                                        str(oid), symbol_full
                                    )
                                except Exception:
                                    if isinstance(
                                        reservation, ApiCallReservation
                                    ):
                                        try:
                                            record_api_error(
                                                "futures_entry_fill_fetch_order",
                                                reservation,
                                            )
                                        except Exception:
                                            pass
                                    raise
                                if not isinstance(refreshed, dict) or not refreshed:
                                    if isinstance(
                                        reservation, ApiCallReservation
                                    ):
                                        try:
                                            record_api_error(
                                                "futures_entry_fill_fetch_order",
                                                reservation,
                                            )
                                        except Exception:
                                            pass
                                    continue
                                if isinstance(refreshed, dict) and refreshed:
                                    refreshed_ids = _explicit_order_ids(refreshed)
                                    identity_conflict = (
                                        bool(original_order_ids)
                                        and bool(refreshed_ids)
                                        and refreshed_ids != original_order_ids
                                    ) or _order_request_conflicts(
                                        refreshed,
                                        symbol_full,
                                        side,
                                        expected_position_side,
                                        _exchange_id(self.ex),
                                        expected_reduce_only=False,
                                        allow_one_way_position_side=True,
                                        expected_client_id=_cid,
                                        expected_amount=amount_contracts,
                                    )
                                    if identity_conflict:
                                        latest_order_identity_conflict = True
                                        log_event(
                                            f"{sym}: entry fill refresh identity "
                                            "conflict; claim kept pending recovery",
                                            "ERROR",
                                        )
                                        continue
                                    latest_order = refreshed
                                rf = self._positive_float(refreshed.get("filled"))
                                if rf > 0:
                                    amount = rf
                                    entry_verified = True
                                    # Realen Fill-Preis gleich mitnehmen
                                    for _k in ("average", "price"):
                                        _v = refreshed.get(_k)
                                        if _v:
                                            try:
                                                _fv = float(_v)
                                                if math.isfinite(_fv) and _fv > 0:
                                                    fill_price = _fv
                                                    break
                                            except (ValueError, TypeError, OverflowError):
                                                pass
                                    break
                            except Exception:
                                continue
                if amount <= 0:
                    positions_verified = False
                    positions_unavailable = False
                    try:
                        from bot_utils import fetch_open_position
                        pos, positions_unavailable = fetch_open_position(
                            self.ex,
                            symbol_full,
                            expected_position_side=direction,
                        )
                        if pos is not None:
                            from bot_utils.futures_order import (
                                _position_contracts_abs,
                            )

                            real_amt = _position_contracts_abs(pos)
                            if real_amt is None:
                                positions_unavailable = True
                            elif real_amt > 0:
                                amount = real_amt
                                positions_verified = True
                                for _k in ("entryPrice", "entry_price"):
                                    _v = pos.get(_k)
                                    if _v:
                                        try:
                                            _fv = float(_v)
                                            if math.isfinite(_fv) and _fv > 0:
                                                fill_price = _fv
                                                verified_fill_price = True
                                                break
                                        except (ValueError, TypeError, OverflowError):
                                            pass
                    except Exception:
                        positions_unavailable = True
                    if amount <= 0 and not positions_unavailable:
                        from bot_utils.futures_order import (
                            _order_confirmed_terminal_zero_fill,
                        )

                        if (
                            latest_order_identity_conflict
                            or _order_request_conflicts(
                                latest_order,
                                symbol_full,
                                side,
                                expected_position_side,
                                _exchange_id(self.ex),
                                expected_reduce_only=False,
                                allow_one_way_position_side=True,
                                expected_client_id=_cid,
                                expected_amount=amount_contracts,
                            )
                            or not _order_confirmed_terminal_zero_fill(latest_order)
                        ):
                            self._mark_futures_entry_recovery_pending()
                            emit_entry_lifecycle(
                                entry_id,
                                bot=self.BOT_NAME,
                                symbol=sym,
                                stage="order_unknown",
                                mode=entry_mode,
                                reason="entry_order_not_terminal",
                                direction=direction,
                            )
                            log_event(
                                f"{sym}: order has no verified fill or position "
                                "but is not proven terminal; claim kept pending "
                                "reconciliation",
                                "ERROR",
                            )
                            return
                        emit_entry_lifecycle(
                            entry_id, bot=self.BOT_NAME, symbol=sym,
                            stage="order_failed", mode=entry_mode,
                            reason="no_verified_fill", direction=direction)
                        log_event(
                            f"{sym}: order returned no fill and no exchange "
                            f"position was found  aborting state write",
                            "WARN")
                        self._cleanup_rolled_back_futures_entry_state(
                            sym,
                            "terminal zero-fill futures entry",
                            entry_id=entry_id,
                        )
                        return
                    if amount > 0 and positions_verified:
                        entry_verified = True
                        log_event(f"{sym}: entry amount verified from exchange "
                                  f"position ({amount:g} contracts)", "INFO")
                if amount <= 0:
                    # Nothing could be reloaded. If the positions API is
                    # unavailable, track the requested amount provisionally so a
                    # possible live position is not left unmanaged.
                    amount = float(amount_contracts)
                    entry_verified = False

                # Normalize the actual fill before any post-open branch. The
                # oversize rollback is a real round trip and therefore needs
                # the same entry price, margin and fee evidence as a normal
                # position before a close can be attempted safely.
                quantity_verified = entry_verified
                submitted_order = order
                order = latest_order
                entry_price_verified = verified_fill_price
                for key in ("average",):
                    value = order.get(key)
                    if value and not isinstance(value, bool):
                        try:
                            parsed = float(value)
                            if math.isfinite(parsed) and parsed > 0:
                                fill_price = parsed
                                entry_price_verified = True
                                break
                        except (ValueError, TypeError, OverflowError):
                            continue
                entry_verified = entry_verified and entry_price_verified
                try:
                    fees_paid = extract_or_estimate_futures_fee(
                        self.ex,
                        order,
                        symbol_full,
                        fill_price,
                        amount=amount,
                        contract_size=contract_size,
                    )
                except Exception as fee_error:
                    fees_paid = 0.0
                    log_event(
                        f"{sym}: entry fee extraction failed "
                        f"({type(fee_error).__name__})  recorded 0",
                        "INFO",
                    )

                liq_price = calc_liquidation_price(
                    fill_price, leverage, direction, mm_rate
                )
                raw_margin, margin_from_fill = filled_margin_usdt(
                    amount,
                    contract_size,
                    fill_price,
                    leverage,
                    margin_usdt,
                )
                actual_margin = round(float(raw_margin), 6)

                # Check the physical fill against the intended exposure before
                # persisting state, so the forced rollback intent is part of
                # the very first restart-visible row.
                intended_notional = float(margin_usdt) * float(leverage)
                try:
                    real_notional = (
                        float(amount) * float(contract_size) * float(fill_price)
                    )
                except (ValueError, TypeError):
                    real_notional = 0.0
                ratio = real_notional / max(intended_notional, 1e-9)
                oversized = (
                    real_notional > 0
                    and (
                        ratio > 2.0
                        or intended_notional > entry_notional_ceiling
                    )
                )

                entry_time = _utc_now_str()
                provisional_data = {
                    "position_type": direction,
                    "buy": fill_price,
                    "highest": fill_price,
                    "buy_time": entry_time,
                    "invested_usdt": actual_margin,
                    "leverage": leverage,
                    "margin_mode": margin_mode,
                    "liquidation_price": liq_price,
                    "initial_liq_distance": distance_to_liquidation_pct(
                        fill_price, liq_price, direction
                    ),
                    "amount": amount,
                    "original_amount": amount,
                    "rsi_15m": r["rsi_15m"],
                    "rsi_1h": r["rsi_1h"],
                    "rsi_4h": r["rsi_4h"],
                    "change_pct": r["change_percent"],
                    "funding_paid": 0.0,
                    "entry_id": entry_id,
                    "entry_intended_notional": intended_notional,
                    "entry_contract_size": contract_size,
                    "entry_oversize_notional_ceiling": (
                        entry_notional_ceiling
                    ),
                    "entry_quality_score": quality.score,
                    "entry_quality_label": quality.label,
                    "entry_quality_reasons": ",".join(quality.reasons),
                    "initial_entry_fee": fees_paid,
                    "fees_paid": fees_paid,
                    "partial_sold": False,
                    "break_even": False,
                    "be_active": False,
                    "provisional": True,
                    "entry_price_unverified": not entry_price_verified,
                    "futures_entry_client_order_id": _cid,
                    "futures_entry_order_id": order.get("id") or order.get("orderId"),
                    "futures_entry_requested_amount": amount_contracts,
                    "futures_entry_observed_amount": amount if quantity_verified else 0.0,
                }
                from trading.original_position_identity import record_mexc_entry_position_observation
                if self.BOT_NAME == "FUTURES" and not latest_order_identity_conflict:
                    record_mexc_entry_position_observation(self.ex, symbol_full, order, provisional_data,
                        original_order=submitted_order if order is not submitted_order else None)
                if oversized:
                    provisional_data.update({
                        "oversize_rollback_pending": True,
                        "oversize_rollback_reason": "Oversized Entry Rollback",
                        "oversize_intended_notional": intended_notional,
                        "oversize_real_notional": real_notional,
                    })
                try:
                    from bot_utils.trade_state import (
                        promote_position_generation,
                    )

                    provisional_ok = promote_position_generation(
                        self.state,
                        sym,
                        provisional_data,
                        {"entry_id": entry_id},
                    )
                except Exception as state_error:
                    provisional_ok = False
                    self._log_error(
                        f"durable futures entry state {sym}", state_error
                    )
                if provisional_ok is None:
                    log_event(
                        f"{sym}: provisional futures state was superseded by "
                        "another entry generation; no rollback was sent",
                        "ERROR",
                    )
                    return
                if provisional_ok is False:
                    log_event(
                        f"{sym}: provisional state-write returned False; "
                        f"claim retained until recovery is durable",
                        "ERROR",
                    )
                state_getter = getattr(self.state, "get", None)
                try:
                    managed_row = (
                        state_getter(sym)
                        if callable(state_getter)
                        else (
                            provisional_data
                            if provisional_ok is not False
                            else None
                        )
                    )
                except Exception as state_error:
                    managed_row = None
                    try:
                        self._log_error(
                            f"read durable futures entry state {sym}",
                            state_error,
                        )
                    except Exception:
                        pass
                managed_close_available = (
                    isinstance(managed_row, dict)
                    and managed_row.get("entry_id") == entry_id
                )
                if provisional_ok is False and managed_close_available:
                    log_event(
                        f"{sym}: state add reported undurable but the matching "
                        f"generation remains managed; using durable close "
                        f"recovery pipeline",
                        "WARN",
                    )
                try:
                    record_slippage(
                        entry_price,
                        fill_price,
                        symbol=sym,
                        side="sell" if direction == "SHORT" else "buy",
                        trigger_safe_mode=self.safe_mode.trigger,
                        log_event=log_event,
                    )
                except Exception as slippage_error:
                    log_event(
                        f"{sym}: slippage telemetry failed "
                        f"({type(slippage_error).__name__}); entry recovery "
                        f"continues from durable state",
                        "WARN",
                    )
                    try:
                        self._log_error(
                            f"futures entry slippage {sym}", slippage_error
                        )
                    except Exception:
                        pass

                #  POST-OPEN VERIFICATION
                # Check against REALITY: after the fill, compute the true
                # notional from the actual filled amount and contractSize, and
                # compare to what we intended (margin * leverage). If the real
                # position is wildly larger (contract_size bug), the order was
                # mis-sized: emergency-close it immediately and abort. Measures
                # the real order rather than trusting the formula.
                #  Oversize detection  RATIO-FIRST, never on healthy size 
                # A position whose REAL notional matches what we INTENDED
                # (ratio ~1.0x) is correctly sized by definition and is never
                # emergency-closed, no matter how large in absolute USDT.
                #
                # Only two things are genuine sizing problems:
                #   1. real >> intended (ratio > 2): the contract_size-bug
                #  signature  the real order is a MULTIPLE of what we sized
                #      for. Reliable detector; cannot trip at ratio 1.0.
                #   2. intended itself is absurd (corrupted margin/leverage).
                #      Bound it by the most the bot could ever legitimately
                #      deploy = POSITION_SIZE_MAX * leverage, with 3x headroom
                #      for config drift / Kelly growth. Checks INTENDED (not
                #      real), so a correctly-sized position can never trip it.
                #      Env FUT_MAX_NOTIONAL_USDT overrides the derived ceiling.
                if oversized:
                    rollback_complete = False
                    log_event(
                        f" {sym}: POSITION OVERSIZED  real notional "
                        f"{real_notional:.0f} USDT vs intended "
                        f"{intended_notional:.0f} USDT "
                        f"({real_notional/intended_notional:.1f}x, "
                        f"contract_size={contract_size}). EMERGENCY CLOSING.",
                        "ERROR")
                    log_struct("futures_oversized_emergency_close",
                               symbol=sym, real_notional=real_notional,
                               intended_notional=intended_notional,
                               contract_size=contract_size,
                               ratio=real_notional / max(intended_notional, 1))
                    if managed_close_available:
                        try:
                            from core.symbol_locks import close_lock

                            with close_lock(
                                sym, bot_name=self.BOT_NAME
                            ) as acquired:
                                if not acquired:
                                    log_event(
                                        f" {sym}: oversize rollback close lock "
                                        f"unavailable; state and claim retained",
                                        "ERROR",
                                    )
                                else:
                                    live = self.state.get(sym)
                                    live_entry_id = (
                                        live.get("entry_id")
                                        if isinstance(live, dict)
                                        else None
                                    )
                                    if live is None or live_entry_id != entry_id:
                                        rollback_complete = True
                                        log_event(
                                            f"{sym}: oversize rollback generation "
                                            f"already changed; stale close skipped",
                                            "WARN",
                                        )
                                    else:
                                        self._execute_full_close(
                                            sym,
                                            live,
                                            fill_price,
                                            0.0,
                                            0.0,
                                            fill_price,
                                            liq_price,
                                            actual_margin,
                                            leverage,
                                            direction,
                                            reason="Oversized Entry Rollback",
                                        )
                                        after = self.state.get(sym)
                                        rollback_complete = (
                                            not isinstance(after, dict)
                                            or after.get("entry_id") != entry_id
                                        )
                        except Exception as close_error:
                            self._log_error(
                                f"durable oversized-entry rollback {sym}",
                                close_error,
                            )
                            log_event(
                                f" {sym}: durable emergency close failed "
                                f"({close_error}); state and claim retained",
                                "ERROR",
                            )
                    else:
                        # Risk reduction still takes precedence when the local
                        # write-ahead store is unavailable. Never release the
                        # claim after this fallback: exact accounting and
                        # restart recovery are not durable.
                        self._mark_futures_entry_recovery_pending()
                        try:
                            from bot_utils import verify_position_closed
                            from config.exchange_config import reduce_only_params
                            from core.symbol_locks import close_lock

                            close_side = "sell" if direction == "LONG" else "buy"
                            close_params = reduce_only_params(
                                position_side=(
                                    "long" if direction == "LONG" else "short"
                                ),
                                margin_mode=margin_mode,
                                leverage=_lev_int,
                            )
                            with close_lock(
                                sym,
                                bot_name=self.BOT_NAME,
                                fail_open=True,
                            ) as acquired:
                                if not acquired:
                                    raise RuntimeError(
                                        "oversize fallback close lock unavailable"
                                    )
                                create_order_with_retry(
                                    self.ex,
                                    symbol_full,
                                    close_side,
                                    amount,
                                    params=close_params,
                                    shutdown_event=self._shutdown_event,
                                    action_label=f"oversize-close {sym}",
                                    log_event=log_event,
                                    log_struct=log_struct,
                                )
                                closed, remaining = verify_position_closed(
                                    self.ex,
                                    symbol_full,
                                    expected_position_side=direction,
                                )
                            level = "ERROR"
                            if closed:
                                detail = "verified flat but accounting is undurable"
                            else:
                                detail = f"{remaining:.6f} contracts remain"
                            log_event(
                                f" {sym}: oversize fallback close {detail}; "
                                f"claim retained for manual recovery",
                                level,
                            )
                        except Exception as close_error:
                            exchange_name = (
                                getattr(self.ex, "name", None) or "the exchange"
                            )
                            log_event(
                                f" {sym}: EMERGENCY CLOSE FAILED ({close_error})  "
                                f"CLOSE MANUALLY ON {exchange_name} NOW!",
                                "ERROR",
                            )
                            log_struct(
                                "futures_emergency_close_failed",
                                symbol=sym,
                                error=str(close_error),
                            )
                    # Cooldown so we don't immediately re-open the same trap.
                    try:
                        from trading.cooldown_utils import set_cooldown
                        _cdfile = getattr(self, "COOLDOWN_FILE", None)
                        _lock = getattr(self, "_cooldown_lock", None)
                        if _lock is not None:
                            with _lock:
                                set_cooldown(self.cool, sym, 120, _cdfile)
                        else:
                            set_cooldown(self.cool, sym, 120, _cdfile)
                    except Exception as _cde:
                        log_event(f"{sym}: cooldown set failed ({_cde})", "WARN")
                    if managed_close_available and rollback_complete:
                        emit_entry_lifecycle(
                            entry_id, bot=self.BOT_NAME, symbol=sym,
                            stage="aborted", mode=entry_mode,
                            reason="oversized_entry_rolled_back",
                            direction=direction)
                    elif managed_close_available:
                        emit_entry_lifecycle(
                            entry_id, bot=self.BOT_NAME, symbol=sym,
                            stage="opened", mode=entry_mode,
                            reason="oversized_rollback_recovery_managed",
                            direction=direction, provisional=True)
                    else:
                        emit_entry_lifecycle(
                            entry_id, bot=self.BOT_NAME, symbol=sym,
                            stage="state_failed", mode=entry_mode,
                            reason="oversized_residual_untracked",
                            direction=direction)
                    return
            except Exception as e:
                from trading.entry_executor import _OrderSnapshotConflict

                _not_submitted = isinstance(
                    e, FuturesOrderNotSubmitted)
                _outcome_unknown = isinstance(
                    e, FuturesOrderOutcomeUnknown)
                deferred_rejection = (
                    _not_submitted and self.BOT_NAME == "FUTURES" and entry_mode == "LIVE"
                    and entry_submit_until is not None
                    and (getattr(e, "intent_finalization_failed", False)
                         or getattr(e, "unprepared_reservation_released", False))
                )
                if deferred_rejection:
                    # Recovery needs the original intent and provisional generation together.
                    if getattr(e, "dispatch_rejection_intent", None) == entry_id:
                        self._mark_futures_entry_recovery_pending(dispatch_rejection_intent=entry_id)
                    else:
                        self._mark_futures_entry_recovery_pending()
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="order_failed", mode=entry_mode,
                    persist_durable=not deferred_rejection,
                    reason=type(e).__name__, direction=direction)
                log_event(f"Order {sym} failed: {e}", "WARN")
                try:
                    self._log_error(f"Open {sym}", e)
                except Exception:
                    pass
                if not entry_submission_attempted:
                    # No order call has occurred. Only an attempted claim for
                    # this generation can need release; never reconcile a CID
                    # or remove another generation's state at this phase.
                    if entry_claim_attempted:
                        try:
                            cleanup = (self._cleanup_rolled_back_futures_entry_state
                                       if entry_basis_checkpoint_attempted
                                       else self._release_untracked_futures_entry_claim)
                            released = cleanup(sym, "pre-submit entry failure", entry_id=entry_id)
                            if released is True:
                                from core.database import release_portfolio_reservation

                                release_portfolio_reservation(entry_id)
                            else:
                                self._mark_futures_entry_recovery_pending()
                        except Exception:
                            self._mark_futures_entry_recovery_pending()
                    return
                if isinstance(e, _OrderSnapshotConflict):
                    # A fresh response already contradicted stronger durable
                    # fill evidence. A CID lookup must not overwrite that
                    # evidence or release its claim on a stale zero-fill row.
                    self._mark_futures_entry_recovery_pending()
                    log_event(
                        f"{sym}: conflicting entry snapshots; claim kept "
                        "pending durable intent reconciliation",
                        "ERROR",
                    )
                    return
                if _not_submitted:
                    if deferred_rejection:
                        return
                    cleaned = self._cleanup_rolled_back_futures_entry_state(
                        sym,
                        "futures entry was not submitted",
                        entry_id=entry_id,
                    )
                    if cleaned is not True:
                        self._mark_futures_entry_recovery_pending()
                        log_event(
                            f"{sym}: order was not submitted but durable "
                            "claim/state cleanup is incomplete",
                            "ERROR",
                        )
                    return
                _landed = False
                _recovery_resolved = False
                _recovery_cid = _cid
                if _outcome_unknown:
                    exception_cid = str(
                        getattr(e, "client_order_id", "") or ""
                    ).strip()
                    if exception_cid and exception_cid != "[invalid]":
                        _recovery_cid = exception_cid
                if _outcome_unknown and _recovery_cid != _cid:
                    # Maker-first execution uses a distinct ID and residual
                    # amount for its market fallback.  This caller has neither
                    # the maker fill nor the persisted fallback residual, so it
                    # must not promote a fallback-only fill or let maker-zero
                    # evidence release the claim.  Durable intent recovery has
                    # both generations and performs the exact aggregation.
                    self._mark_futures_entry_recovery_pending()
                    log_event(
                        f"{sym}: fallback entry outcome unknown; claim kept "
                        "pending durable intent reconciliation",
                        "ERROR",
                    )
                    return
                # ORPHAN PREVENTION: create_order can RAISE after the order
                # actually LANDED (lost response on the final retry). Check by
                # clientOrderId  if it filled, TRACK it (provisional) instead of
                # leaving an untracked orphan. Reconcile-adoption is the backstop;
                # this closes the window at the source.
                try:
                    from bot_utils.futures_order import (
                        _exchange_id,
                        _find_order_by_client_id,
                        _order_confirmed_terminal_zero_fill,
                        _order_landed,
                        _requested_position_side,
                    )
                    lookup_status = {}
                    landed = _find_order_by_client_id(
                        self.ex,
                        symbol_full,
                        _recovery_cid,
                        expected_amount=amount_contracts,
                        expected_side=side,
                        expected_position_side=_requested_position_side(
                            _entry_order_params(_recovery_cid)
                        ),
                        exchange_id=_exchange_id(self.ex),
                        expected_reduce_only=False,
                        lookup_status=lookup_status,
                    )
                    recovery_conflict = (
                        landed is not None
                        and landed.get("_bot_recovery_conflict") is True
                    )
                    _landed_amt = self._positive_float((landed or {}).get("filled"))
                    recovery_unavailable = bool(
                        lookup_status.get("unavailable")
                    )
                    if recovery_unavailable:
                        _outcome_unknown = True
                    elif landed is None:
                        _outcome_unknown = True
                    elif (
                        landed is not None
                        and not recovery_conflict
                        and _order_confirmed_terminal_zero_fill(landed)
                    ):
                        _outcome_unknown = False
                    elif recovery_conflict or (
                        landed is not None
                        and _order_landed(landed)
                        and _landed_amt <= 0
                    ):
                        _outcome_unknown = True
                    if (
                        landed is not None
                        and not recovery_conflict
                        and _landed_amt > 0
                    ):
                        _amt = _landed_amt or float(amount_contracts)
                        landed_state = {
                            "position_type": direction, "buy": entry_price,
                            "highest": entry_price, "buy_time": _utc_now_str(),
                            "invested_usdt": margin_usdt, "leverage": leverage,
                            "margin_mode": margin_mode,
                            "liquidation_price": liq_price,
                            "initial_liq_distance": distance_to_liquidation_pct(
                                entry_price, liq_price, direction),
                            "amount": _amt, "original_amount": _amt,
                            "funding_paid": 0.0, "initial_entry_fee": 0.0,
                            "entry_id": entry_id,
                            "entry_quality_score": quality.score,
                            "entry_quality_label": quality.label,
                            "entry_quality_reasons": ",".join(quality.reasons),
                            "fees_paid": 0.0, "partial_sold": False,
                            "break_even": False, "be_active": False,
                            "provisional": True,
                            "entry_price_unverified": True,
                            "entry_contract_size": contract_size,
                            "futures_entry_client_order_id": _recovery_cid,
                            "futures_entry_order_id": landed.get("id") or landed.get("orderId"),
                            "futures_entry_requested_amount": amount_contracts,
                            "futures_entry_observed_amount": _amt,
                        }
                        from trading.original_position_identity import record_mexc_entry_position_observation
                        if self.BOT_NAME == "FUTURES":
                            record_mexc_entry_position_observation(self.ex, symbol_full, landed, landed_state,
                                                                   lookup_status=lookup_status)
                        from bot_utils.trade_state import (
                            promote_position_generation,
                        )

                        added = promote_position_generation(
                            self.state,
                            sym,
                            landed_state,
                            {"entry_id": entry_id},
                        )
                        if added is None:
                            log_event(
                                f" {sym}: landed-order recovery was "
                                "superseded by another entry generation; "
                                "no rollback was sent",
                                "ERROR",
                            )
                            return
                        if added is False:
                            try:
                                from config.exchange_config import reduce_only_params
                                params = reduce_only_params(
                                    ex_name=getattr(self.ex, "id", None),
                                    position_side=("long" if direction == "LONG" else "short"),
                                    margin_mode=margin_mode,
                                    leverage=int(leverage),
                                    hedge_mode=bool(self.C("HEDGE_MODE", False)),
                                )
                                create_order_with_retry(
                                    self.ex, symbol_full,
                                    "sell" if direction == "LONG" else "buy",
                                    _amt, params, self._shutdown_event,
                                    action_label=f"rollback close {sym}",
                                    log_event=log_event,
                                )
                                from bot_utils import verify_position_closed
                                closed, remaining = verify_position_closed(
                                    self.ex,
                                    symbol_full,
                                    expected_position_side=direction,
                                )
                                if closed:
                                    _recovery_resolved = True
                                    completed = (
                                        self._complete_verified_futures_entry_rollback(
                                            sym,
                                            entry_id=entry_id,
                                            direction=direction,
                                            reason=(
                                                "landed order rolled back after "
                                                "state failure"
                                            ),
                                        )
                                    )
                                    if completed:
                                        log_event(
                                            f" {sym}: landed order rollback "
                                            "and cleanup completed after "
                                            "state-write failure",
                                            "WARN",
                                        )
                                    else:
                                        self._mark_futures_entry_recovery_pending()
                                        log_event(
                                            f" {sym}: landed order rollback "
                                            "verified flat but durable "
                                            "claim/state cleanup is incomplete",
                                            "ERROR",
                                        )
                                else:
                                    _landed = True
                                    log_event(
                                        f" {sym}: rollback close not verified "
                                        f"({remaining:.6f} left); claim kept",
                                        "ERROR")
                            except Exception as rb_exc:
                                _landed = True
                                log_event(
                                    f" {sym}: CRITICAL untracked live futures "
                                    f"position risk; rollback failed ({rb_exc})",
                                    "WARN")
                                self._log_error(
                                    f"futures landed rollback after state failure {sym}",
                                    rb_exc)
                        else:
                            _landed = True
                            emit_entry_lifecycle(
                                entry_id, bot=self.BOT_NAME, symbol=sym,
                                stage="opened", mode=entry_mode,
                                fill_price=entry_price,
                                margin_usdt=float(margin_usdt),
                                direction=direction,
                                recovered_after_error=True)
                            log_event(f" {sym}: order landed despite error  "
                                      f"tracked provisionally", "WARN")
                except Exception as recovery_exc:
                    _outcome_unknown = True
                    try:
                        self._log_error(
                            f"Recover futures entry {sym}", recovery_exc
                        )
                    except Exception:
                        pass
                if _recovery_resolved:
                    pass
                elif not _landed and _outcome_unknown:
                    self._mark_futures_entry_recovery_pending()
                    log_event(
                        f"{sym}: entry outcome unknown; claim kept pending "
                        f"clientOrderId reconciliation",
                        "ERROR",
                    )
                elif not _landed:
                    cleaned = self._cleanup_rolled_back_futures_entry_state(
                        sym,
                        "futures entry failed before durable state",
                        entry_id=entry_id,
                    )
                    if cleaned is not True:
                        self._mark_futures_entry_recovery_pending()
                        log_event(
                            f"{sym}: entry has confirmed zero fill but "
                            "durable claim/state cleanup is incomplete",
                            "ERROR",
                        )
                return

        def publish_buy_log():
            try:
                log_buy(
                    self.BOT_NAME, f"{sym} [{direction}@{leverage}x]",
                    fill_price, margin_usdt,
                    (r["rsi_15m"], r["rsi_1h"], r["rsi_4h"]),
                    news, ans,
                )
            except Exception as log_exc:
                try:
                    log_event(f"{sym}: buy log failed ({type(log_exc).__name__})", "WARN")
                except Exception:
                    pass
                try:
                    self._log_error(f"futures buy log {sym}", log_exc)
                except Exception:
                    pass

        if not self.simulation:
            # The LIVE exchange fill may already exist in provisional state.
            publish_buy_log()

        # Actual margin from the filled position. A partial entry fill must not
        # keep the intended margin, otherwise open PnL and risk gates scale too
        # high. ContractSize matters for MEXC-style swap contracts.
        _csize = contract_size  # Also read by the original entry observer.
        if self.simulation:
            raw_margin, margin_from_fill = filled_margin_usdt(
                amount, _csize, fill_price, leverage, margin_usdt
            )
            actual_margin = round(float(raw_margin), 6)
        try:
            if margin_from_fill and margin_usdt and margin_usdt > 0:
                fill_ratio = actual_margin / max(float(margin_usdt), 1e-9)
                if fill_ratio < 0.90 or fill_ratio > 1.10:
                    log_event(
                        f"{sym}: entry margin adjusted from fill "
                        f"{margin_usdt:.2f} -> {actual_margin:.2f} USDT "
                        f"(filled={amount:g}, contract_size={_csize})",
                        "INFO")
        except Exception:
            pass

        trade_data = {
            "position_type": direction,
            "buy": fill_price,
            "highest": fill_price,
            "buy_time": entry_time,
            "invested_usdt": actual_margin,
            "leverage": leverage,
            "liquidation_price": liq_price,
            "initial_liq_distance": distance_to_liquidation_pct(
                fill_price, liq_price, direction),
            "amount": amount,
            "original_amount": amount,
            "rsi_15m": r["rsi_15m"],
            "rsi_1h": r["rsi_1h"],
            "rsi_4h": r["rsi_4h"],
            "change_pct": r["change_percent"],
            "btc_trend": sim_btc_trend if self.simulation else get_btc_change(self.ex, hours=1),
            "fear_greed": sim_fear_greed if self.simulation else get_fear_greed(),
            "funding_paid": 0.0,
            "initial_entry_fee": fees_paid,
            "fees_paid": fees_paid,
            "entry_quality_score": quality.score,
            "entry_quality_label": quality.label,
            "entry_quality_reasons": ",".join(quality.reasons),
            "entry_id": entry_id,
            "partial_sold": False,
            "break_even": False,
            "be_active": False,
            "provisional": not entry_verified,
            "entry_price_unverified": not entry_verified,
        }
        if self.simulation:
            trade_data["entry_contract_size"] = _csize
        if sim_tca_pending is not None:
            trade_data[self._SIM_TCA_PENDING_FIELD] = sim_tca_pending
        # Merge instead of replace: update_many keeps monitor-set fields that
        # the Monitor-Thread may have written between the provisional add and
        # this point (a plain state.add would wipe them).
        from bot_utils.trade_state import promote_position_generation
        if self.simulation and abort_if_entry_expired():
            return
        record_original_futures_entry(self)
        from trading.original_futures_state_capture import invoke_original_futures_state_promotion
        if self.simulation and abort_if_entry_expired():
            return
        state_ok = invoke_original_futures_state_promotion(
            self,
            promote_position_generation,
            self.state,
            sym,
            trade_data,
            {"entry_id": entry_id},
            finalize_entry=True,
            create_if_absent=self.simulation,
        )
        metrics = _futures_scan_metrics.get()
        if metrics is not None and state_ok is True:
            metrics["candidate_entries_persisted"] += 1
        if state_ok is None:
            log_event(
                f"{sym}: final futures state promotion was superseded by "
                "another entry generation; no rollback was sent",
                "ERROR",
            )
            return
        if state_ok is False and not self.simulation:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="state_failed", mode=entry_mode,
                reason="post_fill_state_write")
            log_event(
                f"{sym}: state write failed after LIVE entry  attempting "
                f"immediate reduce-only rollback", "WARN")
            try:
                from config.exchange_config import reduce_only_params
                params = reduce_only_params(
                    ex_name=getattr(self.ex, "id", None),
                    position_side=("long" if direction == "LONG" else "short"),
                    margin_mode=margin_mode,
                    leverage=int(leverage),
                    hedge_mode=bool(self.C("HEDGE_MODE", False)),
                )
                create_order_with_retry(
                    self.ex, symbol_full,
                    "sell" if direction == "LONG" else "buy",
                    amount, params, self._shutdown_event,
                    action_label=f"rollback close {sym}",
                    log_event=log_event,
                )
                from bot_utils import verify_position_closed
                closed, remaining = verify_position_closed(
                    self.ex,
                    symbol_full,
                    expected_position_side=direction,
                )
                if closed:
                    completed = (
                        self._complete_verified_futures_entry_rollback(
                            sym,
                            entry_id=entry_id,
                            direction=direction,
                            reason=(
                                "state write failed after live futures entry"
                            ),
                        )
                    )
                    if completed:
                        log_event(
                            f"{sym}: rollback close and cleanup completed "
                            "after state failure",
                            "WARN",
                        )
                    else:
                        log_event(
                            f"{sym}: rollback verified flat but durable "
                            "claim/state cleanup is incomplete",
                            "ERROR",
                        )
                else:
                    log_event(
                        f"{sym}: CRITICAL rollback close not verified "
                        f"({remaining:.6f} left); claim kept", "ERROR")
            except Exception as rb_exc:
                log_event(
                    f"{sym}: CRITICAL untracked live futures position risk "
                    f"after state failure; rollback failed ({rb_exc})", "WARN")
                self._log_error(f"futures rollback after state failure {sym}", rb_exc)
            return

        if state_ok is False:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="state_failed", mode=entry_mode,
                reason="post_fill_state_write")
        if state_ok is not False:
            if self.simulation:
                publish_buy_log()
            if sim_tca_pending is not None:
                self._finalize_simulated_entry_tca(
                    sym, sim_tca_pending, arrival_book=sim_arrival_book,
                    arrival_received_at_ms=sim_arrival_received_at_ms,
                )
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="opened", mode=entry_mode, fill_price=fill_price,
                margin_usdt=float(actual_margin), direction=direction)

        try:
            from core.logger import log_struct
            from news.news_brain_core import parse_rationale
            event_name = (
                "keyword_decision" if analysis_is_keyword
                else ("llm_decision" if use_llm else "signal_decision")
            )
            log_struct(
                event_name,
                bot=self.BOT_NAME, symbol=sym, action=direction,
                direction=direction, confidence=confidence,
                screener_direction=screener_dir,
                llm_direction=llm_dir, llm_confidence=llm_conf,
                source=("keyword" if analysis_is_keyword
                        else ("signal" if veto_only else "llm")),
                fallback=bool(analysis_is_keyword or (veto_only and ans is None)),
                rationale=parse_rationale(ans) if ans is not None else "",
                leverage=int(leverage), entry=float(fill_price),
                margin_usdt=float(actual_margin),
                intended_margin_usdt=float(margin_usdt),
                sim=bool(self.simulation),
                mode=entry_mode,
                entry_quality_score=quality.score,
                entry_quality_label=quality.label,
                entry_quality_reasons=",".join(quality.reasons),
                entry_id=entry_id,
            )
        except Exception:
            pass

        try:
            if not self.simulation:
                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                    f"[{self.BOT_NAME}] {direction} {sym} @ {leverage}x\n"
                    f"Entry: {fill_price:.6f} USDT\n"
                    f"Margin: {actual_margin:.2f} USDT "
                    f"(Notional: {actual_margin*leverage:.2f})\n"
                    f"Liq: {liq_price:.6f} (Buffer: {self.C('LIQ_SAFETY_PCT')}%)\n"
                    f"BE-Trigger: +{self.C('BREAKEVEN_TRIGGER')}% | "
                    f"RSI: 15m {r['rsi_15m']:.1f}|1h {r['rsi_1h']:.1f}|4h {r['rsi_4h']:.1f}"
                )
        except Exception as e:
            log_event(f"Telegram failed: {e}", "WARN")

    #  Quality filters (direction-aware) 

    def _quality_filters(self, sym, r, direction, confidence,
                          funding_pct, oi_change_pct: float | None):
        """Returns (allow, reason).

        Asymmetric for LONG vs SHORT: different RSI overbought/oversold,
        different funding/OI rules. See bot_utils.futures_math.funding_oi_filter
        for the funding/OI gates.
        """
        # 1. Confidence
        if confidence == "LOW":
            return False, "LOW confidence"

        rsi_15, rsi_h, rsi_4 = r["rsi_15m"], r["rsi_1h"], r["rsi_4h"]

        # 2. RSI direction-specific block
        if direction == "LONG":
            if rsi_15 > 80 and rsi_h > 75 and rsi_4 > 70:
                return False, (f"RSI overbought on all TFs "
                                f"(15m={rsi_15:.0f}, 1h={rsi_h:.0f}, 4h={rsi_4:.0f})")
            tf_score = sum(1 for v in (rsi_15, rsi_h, rsi_4) if 50 <= v <= 75)
        else:  # SHORT
            if rsi_15 < 20 and rsi_h < 25 and rsi_4 < 30:
                return False, "RSI oversold on all TFs"
            tf_score = sum(1 for v in (rsi_15, rsi_h, rsi_4) if 25 <= v <= 50)

        # 3. Weak multi-TF + non-HIGH conf
        if tf_score < 2 and confidence != "HIGH":
            return False, (f"weak multi-TF ({tf_score}/3) + {confidence} confidence")

        # 4. Funding / OI filter
        ok, reason = funding_oi_filter(direction, funding_pct, oi_change_pct, confidence)
        if not ok:
            return False, reason

        # 5. Historical winrate (direction-filtered)
        try:
            from core.database import get_historical_winrate_for_setup
            rsi_bucket = (0 if rsi_h < 40 else 1 if rsi_h < 55
                          else 2 if rsi_h < 70 else 3 if rsi_h < 85 else 4)
            chg_abs = abs(r["change_percent"])
            chg_bucket = (0 if chg_abs < 3 else 1 if chg_abs < 8
                          else 2 if chg_abs < 15 else 3 if chg_abs < 25 else 4)
            hist = get_historical_winrate_for_setup(
                self.BOT_NAME, rsi_bucket, chg_bucket, min_sample=8,
                direction=direction,   # NEW: LONG vs SHORT history
            )
            if (hist["winrate"] is not None
                    and hist["winrate"] < 0.30
                    and confidence != "HIGH"):
                return False, (f"historical winrate {hist['winrate']*100:.0f}% "
                                f"over {hist['trade_count']} trades")
        except Exception as e:
            self._log_error(f"historical winrate lookup {sym}", e)

        return True, ""

    def _assess_entry_signal(self, r, direction, funding_rate, btc_chg):
        """Hard-signal entry assessment (#2-#5)  price-grounded, no LLM, no
        extra API calls (uses screener-computed ema_ratio / vol_surge and the
        regime's BTC move). Returns (proceed, confidence, reason).

        Each sub-check is individually toggleable via env and defaults are
        LENIENT: they mostly raise/lower a confidence score and only HARD-block
        on clear extremes, so normal trade flow is preserved. The resulting
        confidence ("HIGH"/"MEDIUM"/"LOW") feeds the regime gate + quality
        filters exactly like the LLM's used to.

        Toggles:  FUT_EXT_FILTER (#2)  FUT_VOL_FILTER (#5) 
                  FUT_RS_FILTER (#3)  FUT_FUNDING_EDGE (#4)
        """
        def _on(flag):
            return os.getenv(flag, "1").strip().lower() not in ("0","false","no","off")
        def _f(flag, default):
            try:
                parsed = float(os.getenv(flag, str(default)))
                return parsed if math.isfinite(parsed) else default
            except (ValueError, TypeError, OverflowError):
                return default

        from trading.mechanical_entry_signal import FuturesSignalPolicy, assess_futures_entry_signal

        policy = FuturesSignalPolicy(
            ext_filter=_on("FUT_EXT_FILTER"), max_ext_pct=_f("FUT_MAX_EXT_PCT", 18.0),
            vol_filter=_on("FUT_VOL_FILTER"), min_vol_surge=_f("FUT_MIN_VOL_SURGE", 1.0),
            rs_filter=_on("FUT_RS_FILTER"), min_rs_pct=_f("FUT_MIN_RS_PCT", -2.0),
            funding_edge=_on("FUT_FUNDING_EDGE"),
        )
        return assess_futures_entry_signal(r, direction, funding_rate, btc_chg, policy)
