"""
core/spot_bot_scan.py  Scan-thread + new-entry logic for SpotBot.

ScanMixin runs at SCAN_INTERVAL (~150s) and handles ONLY new entries.
Exits are handled by ExitsMixin's monitor thread (every ~20s).

Flow per tick:
  1. Risk gates (paused / bad-hour / max-trades / can_buy_now)
  2. Screener fetch
  3. Per-candidate:
     cooldown / blacklist / correlation check
     LLM analysis via self._news.analyze_sentiment
     Quality filters (confidence, RSI, historical winrate, quality score)
     Position-size scaling (regime + quality)
     Balance pre-check
     Place market buy with clientOrderId
     Record fill price, deduct base-currency fee from recorded amount
     Persist position
"""
from __future__ import annotations

import math
import time
from contextlib import nullcontext
from dataclasses import dataclass

from bot_utils import (
    safe_fetch_balance_usdt,
    budget_exhausted,
)
from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.network_retry import RetryForbiddenError
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    strict_order_snapshot_equal,
)
from bot_utils.silent_log import silent_log


class _SpotBuyBudgetUnavailable(RuntimeError):
    """A SPOT buy was not sent because its atomic budget gate failed."""


class _SpotBuyResult(tuple):
    """Keep the five-value contract while carrying actual BUY-basis evidence."""

    def __new__(cls, values, *, basis_verified):
        result = super().__new__(cls, values)
        result.basis_verified = basis_verified
        return result


class SpotBuyOutcomeUnknown(RetryForbiddenError):
    """A SPOT buy may exist, so its claim must remain reserved."""

    def __init__(self, client_order_id: str):
        self.client_order_id = client_order_id
        super().__init__(
            "spot buy outcome unknown "
            f"(intentClientOrderId={client_order_id})"
        )


@dataclass
class _UnsubmittedSpotCheckpoint:
    state: object
    entry_id: str
    cid: str
    unknown_reported: bool = False
    removal_confirmed: bool = False

    def note_lifecycle(self, bot, sym, *, cleanup):
        with bot._position_integrity_health_lock:
            if cleanup:
                if self.removal_confirmed:
                    return
                self.removal_confirmed = True
            else:
                if self.unknown_reported:
                    return
                self.unknown_reported = True
            if not (self.unknown_reported and self.removal_confirmed):
                return
        from trading.entry_lifecycle import emit_entry_lifecycle

        emit_entry_lifecycle(
            self.entry_id, bot=bot.BOT_NAME, symbol=sym, stage="aborted",
            mode="LIVE", reason="unsubmitted_checkpoint_cleanup_confirmed",
        )


class _SpotBuyUnsubmittedCleanupPending(SpotBuyOutcomeUnknown):
    """No new submit was attempted, but the durable checkpoint still needs recovery."""

    def __init__(self, client_order_id, *, checkpoint=None):
        super().__init__(client_order_id)
        self.checkpoint = checkpoint


def _note_spot_order_unknown(bot, sym, error):
    if type(error) is _SpotBuyUnsubmittedCleanupPending and error.checkpoint is not None:
        error.checkpoint.note_lifecycle(bot, sym, cleanup=False)


def _remove_unsubmitted_spot_checkpoint(state, sym, entry_id, cid, *, snapshot=None):
    return state.remove(
        sym,
        {"entry_aborted": True, "entry_abort_reason": "runtime_veto_before_submit"},
        expected_row={"entry_id": entry_id} if snapshot is None else snapshot,
        expected_fields={
            "provisional": True,
            "entry_price_unverified": True,
            "spot_entry_client_order_id": cid,
            "spot_entry_observed_amount": 0.0,
        },
        **({"require_unchanged_row": True} if snapshot is not None else {}),
    )


def _retry_spot_unsubmitted_checkpoints(bot, *, during_shutdown=False, lock_deadline=None):
    pending = getattr(bot, "_spot_unsubmitted_checkpoints", None)
    if not pending or bot.simulation is not False:
        return ()
    from bot_utils.spot_exits import has_pending_spot_exit_for_other_leg
    from core.symbol_locks import close_lock

    entries_lock = bot._position_integrity_health_lock
    with entries_lock:
        entries = tuple(pending.items())
    completed = []
    for sym, proof in entries:
        state, entry_id, cid = proof.state, proof.entry_id, proof.cid
        try:
            lock_timeout = 0.1
            if lock_deadline is not None:
                lock_timeout = lock_deadline - time.monotonic()
                if lock_timeout <= 0:
                    break
            with close_lock(sym, timeout=lock_timeout, bot_name=bot.BOT_NAME) as acquired:
                if acquired is not True or (not during_shutdown and bot._shutdown_event.is_set()):
                    continue
                if lock_deadline is not None and time.monotonic() >= lock_deadline:
                    break
                with entries_lock:
                    if pending.get(sym) is not proof:
                        continue
                    if bot.state is not state:
                        pending.pop(sym)
                        continue
                current = state.get(sym)
                if (not isinstance(current, dict) or current.get("entry_id") != entry_id
                        or current.get("spot_entry_client_order_id") != cid):
                    with entries_lock:
                        if pending.get(sym) is proof:
                            pending.pop(sym)
                    continue
                observed = current.get("spot_entry_observed_amount")
                if (current.get("provisional") is not True
                        or current.get("entry_price_unverified") is not True
                        or type(observed) not in (float, int) or observed != 0
                        or current.get("spot_entry_order_id") is not None
                        or has_pending_spot_exit_for_other_leg(current, "")
                        or any(current.get(key) for key in (
                            "accounting_pending", "accounting_already_booked", "accounting_pending_partials",
                            "entry_basis_pending_closes", "verified_flat_pending_accounting",
                        ))):
                    with entries_lock:
                        if pending.get(sym) is proof:
                            pending.pop(sym)
                    continue
                if lock_deadline is not None and time.monotonic() >= lock_deadline:
                    break
                if _remove_unsubmitted_spot_checkpoint(state, sym, entry_id, cid, snapshot=current) is True:
                    with entries_lock:
                        if pending.get(sym) is proof:
                            pending.pop(sym)
                    completed.append((sym, proof))
        except Exception as exc:
            silent_log("retry SPOT unsubmitted checkpoint cleanup", exc)
    return completed


def _create_market_buy_budgeted(ex, symbol_pair: str, amount: float,
                                *, params=None, before_submit=None, after_checkpoint=None,
                                checkpoint_gate=None):
    valid_symbol = (
        isinstance(symbol_pair, str)
        and symbol_pair.count("/") == 1
        and all(part.strip() for part in symbol_pair.split("/", 1))
    )
    try:
        parsed_amount = float(amount)
    except (TypeError, ValueError, OverflowError):
        parsed_amount = 0.0
    if (
        not valid_symbol
        or isinstance(amount, bool)
        or not math.isfinite(parsed_amount)
        or parsed_amount <= 0.0
        or (params is not None and not isinstance(params, dict))
    ):
        raise ValueError("invalid SPOT market buy request")
    try:
        reservation = try_consume_api_call(
            "spot_entry_create_market_buy",
            return_reservation=True,
        )
    except Exception as exc:
        raise _SpotBuyBudgetUnavailable(
            "API budget gate unavailable before SPOT market buy"
        ) from exc
    if not reservation:
        raise _SpotBuyBudgetUnavailable(
            "API budget exhausted before SPOT market buy"
        )
    with checkpoint_gate if checkpoint_gate is not None else nullcontext():
        if before_submit is not None:
            before_submit()
        if after_checkpoint is not None:
            after_checkpoint()
    try:
        if params is None:
            return ex.create_market_buy_order(symbol_pair, amount)
        return ex.create_market_buy_order(symbol_pair, amount, params=params)
    except Exception:
        if isinstance(reservation, ApiCallReservation):
            try:
                record_api_error("spot_entry_create_market_buy", reservation)
            except Exception:
                pass
        raise


def _client_order_id_parameter_rejected(exc: Exception) -> bool:
    """True only for explicit evidence that the parameter is unsupported."""
    try:
        text = " ".join(str(exc).lower().split())
    except Exception:
        return False
    if "clientorderid" not in text:
        return False
    if type(exc).__name__.lower() == "notsupported":
        return True
    return any(
        phrase in text
        for phrase in (
            "clientorderid unsupported",
            "clientorderid is unsupported",
            "clientorderid not supported",
            "clientorderid is not supported",
            "parameter clientorderid is unsupported",
            "parameter clientorderid not supported",
            "does not support clientorderid",
            "unsupported parameter clientorderid",
            "unknown parameter clientorderid",
            "unrecognized parameter clientorderid",
        )
    )


class ScanMixin:
    """Scan thread + new-entry decision logic."""
    @staticmethod
    def _bool_cfg_value(value, default: bool = False) -> bool:
        if value is None:
            return bool(default)
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in ("1", "true", "yes", "on")

    @staticmethod
    def _positive_float(value, default: float = 0.0) -> float:
        if isinstance(value, bool):
            return float(default)
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            return float(default)
        return parsed if math.isfinite(parsed) and parsed > 0 else float(default)

    @staticmethod
    def _finite_float(value) -> float | None:
        if isinstance(value, bool):
            return None
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return parsed if math.isfinite(parsed) else None

    def _report_failed_reservation_release(self, symbol: str, exc: Exception) -> None:
        """Keep failed-entry cleanup observable without masking its outcome."""
        try:
            self._log_error(
                f"release failed {str(self.BOT_NAME).lower()} reservation {symbol}",
                exc,
            )
        except Exception:
            pass

    def _entry_integrity_allowed(self) -> bool:
        """Check the fresh LIVE reconciliation snapshot without running recovery."""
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
                f"({reason}) - skipping LIVE buy-side this cycle",
                "WAIT",
            )
            return False
        return True

    def _entry_pre_submit_allowed(self) -> bool:
        """Revalidate runtime safety gates immediately before a buy."""
        shutdown_event = getattr(self, "_shutdown_event", None)
        if shutdown_event is None or shutdown_event.is_set() is not False:
            return False
        safe_mode = getattr(self, "safe_mode", None)
        if safe_mode is None:
            return False
        if not isinstance(getattr(self, "simulation", None), bool):
            return False
        try:
            from trading.risk_manager import is_bot_paused

            paused, _reason = is_bot_paused(
                self.BOT_NAME, exchange=None,
                simulation=getattr(self, "simulation", None),
            )
            if paused is not False:
                return False
        except Exception:
            return False
        return (
            safe_mode.is_active() is False
            and ScanMixin._entry_integrity_allowed(self)
        )

    def _place_buy_order_with_runtime_guard(
        self,
        sym: str,
        row,
        trade_usdt: float,
        *,
        entry_id: str,
    ):
        """Arm the base submit guard without changing override signatures."""
        missing = object()
        previous = getattr(self, "_active_entry_pre_submit_guard", missing)
        self._active_entry_pre_submit_guard = self._entry_pre_submit_allowed
        try:
            return self._place_buy_order(
                sym,
                row,
                trade_usdt,
                entry_id=entry_id,
            )
        finally:
            if previous is missing:
                try:
                    delattr(self, "_active_entry_pre_submit_guard")
                except AttributeError:
                    pass
            else:
                self._active_entry_pre_submit_guard = previous

    def _rsi_triplet(self, row) -> tuple[float, float, float] | None:
        values = tuple(
            self._finite_float(row.get(key))
            for key in ("rsi_15m", "rsi_1h", "rsi_4h")
        )
        if any(value is None for value in values):
            return None
        return values

    def _entry_quality_min_score(self) -> float:
        try:
            raw = float(self.C("ENTRY_QUALITY_MIN_SCORE", 75.0))
        except (TypeError, ValueError, OverflowError):
            raw = 75.0
        return max(0.0, min(100.0, raw)) if math.isfinite(raw) else 75.0

    def _entry_quality_filter_enabled(self) -> bool:
        return self._bool_cfg_value(
            self.C("ENTRY_QUALITY_FILTER_ENABLED", True), True)

    def _remember_spot_setup_history(self, sym: str, hist: dict) -> None:
        try:
            cache = getattr(self, "_spot_entry_quality_history", None)
            if not isinstance(cache, dict):
                cache = {}
                setattr(self, "_spot_entry_quality_history", cache)
            cache[str(sym).upper()] = dict(hist or {})
            from trading.spot_upstream_capture import record_original_spot_history_use
            record_original_spot_history_use(self,sym,hist)
        except Exception:
            pass

    def _score_spot_entry_quality(self, sym: str, r: dict, regime: dict,
                                  confidence: str, entry_id: str = ""):
        from trading.entry_quality import EntryQuality, score_spot_entry
        from trading.spot_upstream_capture import begin_spot_computation,finish_spot_computation
        upstream_quality=begin_spot_computation(self,'quality')

        try:
            hist = getattr(self, "_spot_entry_quality_history", {}).get(
                str(sym).upper(), {})
            quality = score_spot_entry(
                confidence=confidence,
                rsi_15m=r.get("rsi_15m"),
                rsi_1h=r.get("rsi_1h"),
                rsi_4h=r.get("rsi_4h"),
                change_pct=r.get("change_percent"),
                btc_change_pct=(regime or {}).get("btc_24h"),
                regime=(regime or {}).get("regime"),
                vol_surge=r.get("vol_surge"),
                body_ratio=r.get("body_ratio"),
                macd_hist=r.get("macd_hist"),
                historical_winrate=hist.get("winrate"),
                spread_pct=None,
            )
        except Exception:
            quality = EntryQuality(
                score=0, label="LOW", reasons=("score_error",),
                components={})

        try:
            from core.logger import log_struct
            fields = quality.as_log_fields()
            fields.update({
                "bot": self.BOT_NAME,
                "symbol": sym,
                "stage": "candidate_pre_sizing",
                "mode": "SIM" if self.simulation else "LIVE",
                "confidence": confidence,
                "regime": (regime or {}).get("regime"),
                "btc_change_pct": (regime or {}).get("btc_24h"),
                "entry_quality_min_score": self._entry_quality_min_score(),
                "entry_id": entry_id,
            })
            log_struct("spot_entry_quality", **fields)
        except Exception:
            pass
        finish_spot_computation(upstream_quality,self,quality)
        return quality

    @staticmethod
    def _spot_buy_fill_evidence(
        order,
        intended_amount: float,
        *,
        quote_first_buy: bool,
        max_quote_cost: float,
        expected_price: float,
    ) -> tuple[float, float, float]:
        """Resolve amount, price, and quote cost from one coherent snapshot."""
        intended = ScanMixin._positive_float(intended_amount)
        expected = ScanMixin._positive_float(expected_price)
        authorized_cost = ScanMixin._positive_float(max_quote_cost)
        default_cost = authorized_cost or (intended * expected)
        payload = order if isinstance(order, dict) else {}
        filled = ScanMixin._positive_float(payload.get("filled"))
        cost = ScanMixin._positive_float(payload.get("cost"))
        average = ScanMixin._positive_float(payload.get("average"))

        def _plausible_price(value: float) -> bool:
            if value <= 0 or expected <= 0:
                return False
            ratio = value / expected
            return math.isfinite(ratio) and 0.1 <= ratio <= 10.0

        average_ok = _plausible_price(average)
        if quote_first_buy:
            cost_ok = cost > 0 and (
                authorized_cost <= 0 or cost <= authorized_cost * 1.05
            )
            if cost_ok and average_ok:
                derived = cost / average
                if math.isfinite(derived) and derived > 0:
                    return derived, average, cost
            if cost_ok and filled > 0:
                implied_price = cost / filled
                if _plausible_price(implied_price):
                    return filled, implied_price, cost
            if cost_ok and expected > 0:
                return cost / expected, expected, cost
            if average_ok and filled > 0:
                derived_cost = filled * average
                if (
                    math.isfinite(derived_cost)
                    and derived_cost > 0
                    and (
                        authorized_cost <= 0
                        or derived_cost <= authorized_cost * 1.05
                    )
                ):
                    return filled, average, derived_cost
            if average_ok and default_cost > 0:
                derived = default_cost / average
                if math.isfinite(derived) and derived > 0:
                    return derived, average, default_cost
            if filled > 0 and expected > 0:
                derived_cost = filled * expected
                if (
                    math.isfinite(derived_cost)
                    and derived_cost > 0
                    and (
                        authorized_cost <= 0
                        or derived_cost <= authorized_cost * 1.05
                    )
                ):
                    return filled, expected, derived_cost
            if default_cost > 0 and expected > 0:
                return default_cost / expected, expected, default_cost
            return intended, expected, intended * expected

        amount = filled or intended
        price = average if average_ok else expected
        derived_cost = amount * price
        if cost > 0 and derived_cost > 0:
            cost_ratio = cost / derived_cost
            if math.isfinite(cost_ratio) and 0.95 <= cost_ratio <= 1.05:
                return amount, price, cost
            if not average_ok and amount > 0:
                implied_price = cost / amount
                if _plausible_price(implied_price):
                    return amount, implied_price, cost
        return amount, price, derived_cost

    def _release_entry_claim_if_untracked(
        self,
        sym: str,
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
            log_event(
                f"{sym}: entry claim cleanup failed ({exc}) - keeping "
                "portfolio reservation fail-closed",
                "WARN",
            )
            return False
        if not released:
            log_event(
                f"{sym}: state exists or entry claim cleanup failed - "
                "keeping claim/reservation for recovery",
                "WARN",
            )
        return released

    def _cleanup_rolled_back_entry_state(
        self,
        sym: str,
        reason: str,
        *,
        entry_id: str = "",
    ) -> bool:
        """Remove a state row after a verified rollback sell.

        ``TradeState.add`` can return False after already mutating memory/JSON.
        If rollback flattens the exchange position, we must not only release
        the claim; we must remove or mark any phantom state row too.
        """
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
            self._log_error(f"cleanup rolled-back entry {sym}", exc)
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
            self._log_error(f"retry rolled-back entry cleanup {sym}", exc)
            return False

    def _complete_verified_spot_entry_rollback(
        self,
        sym: str,
        *,
        entry_id: str,
        reason: str,
    ) -> bool:
        """Close rollback recovery only after durable state/claim cleanup."""
        cleaned = self._cleanup_rolled_back_entry_state(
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
                direction="BUY",
            )
        except Exception:
            pass
        return True

    def _assess_spot_entry_signal(self, r, regime: dict):
        from trading.mechanical_entry_signal import assess_spot_entry_signal

        from trading.spot_upstream_capture import begin_spot_computation,finish_spot_computation
        pending=begin_spot_computation(self,'confidence')
        _confidence_result=assess_spot_entry_signal(r)
        finish_spot_computation(pending,self,_confidence_result)
        return _confidence_result

    #  Scan-thread body

    def _scan_loop(self):
        from core.logger import log_event, send_telegram
        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

        scan_interval = int(self.C("SCAN_INTERVAL"))
        log_event(f"Scan-Loop started (interval: {scan_interval}s)", "INFO")

        cb_failures = 0
        cb_backoff = self.CB_INITIAL_BACKOFF

        while not self._shutdown_event.is_set():
            try:
                self._scan_tick()
                if cb_failures > 0:
                    if cb_failures >= self.CB_FAILURE_THRESHOLD:
                        log_event(" Circuit breaker reset after recovery", "INFO")
                    cb_failures = 0
                    cb_backoff = self.CB_INITIAL_BACKOFF
            except Exception as e:
                log_event(f"Scan tick error: {e}", "WARN")
                self._log_error("Scan loop", e)
                cb_failures += 1
                if cb_failures >= self.CB_FAILURE_THRESHOLD:
                    log_event(
                        f" Circuit breaker: {cb_failures} consecutive failures  "
                        f"backing off {cb_backoff:.0f}s",
                        "WARN"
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

    def _mark_spot_entry_recovery_pending(self, client_order_id: str) -> None:
        """Block LIVE entries until a later complete reconciliation."""
        lock = getattr(self, "_position_integrity_health_lock", None)

        def _mark() -> None:
            self._spot_entry_recovery_generation = int(
                getattr(self, "_spot_entry_recovery_generation", 0)
            ) + 1
            self._spot_entry_recovery_blocked = True

        if lock is None:
            _mark()
        else:
            with lock:
                _mark()

        record_integrity = getattr(
            self, "_record_position_integrity_health", None
        )
        if callable(record_integrity):
            try:
                record_integrity(
                    {
                        "ok": False,
                        "claims_available": True,
                        "metadata_complete": False,
                        "money_issues": [
                            "entry_outcome_unknown:"
                            f"{str(client_order_id)[:96]}"
                        ],
                    },
                    telemetry_phase="reconcile",
                )
            except Exception:
                pass

    def _scan_tick(self) -> None:
        from trading.spot_upstream_capture import original_spot_scan_data
        with original_spot_scan_data(self):
            from core.logger import log_event
            from trading.market_filters import can_buy_now, get_market_regime
            from trading.risk_manager import is_bot_paused, is_bad_hour
            from trading.screener import get_top_momentum_coins

            # A LIVE buy-side scan is unsafe until State/Claim/Exchange recovery
            # has produced a complete, fresh money-integrity snapshot.  Startup
            # balance failures and stalled periodic reconciliation must therefore
            # block new entries while the monitor remains free to manage exits.
            if not ScanMixin._entry_integrity_allowed(self):
                return

            # API budget check  shared rate guard across all 3 bots so one bot
            # can't burn the quota and earn a 429 IP-ban for all.
            if budget_exhausted():
                log_event("API budget exhausted  skipping scan cycle", "WAIT")
                return

            # SAFE_MODE check (daily-loss killswitch tripped)  skip buys but
            # don't return error. Monitor still runs and closes existing
            # positions normally.
            if self.safe_mode is not None and self.safe_mode.is_active():
                log_event(
                    f" SAFE_MODE active ({self.safe_mode.reason()})  "
                    f"no new entries this cycle",
                    "WAIT"
                )
                return

            max_trades = int(self.C("MAX_OPEN_TRADES"))
            min_pump = float(self.C("MIN_PUMP"))

            # Dynamic min_pump adjustment for quiet markets: in NEUTRAL regime with
            # sideways/mildly-trending BTC (3%), few coins reach the configured
            # pump threshold, so lower the bar by 0.5% to surface legitimate setups
            # for the LLM to assess.
            _is_quiet = False
            try:
                from trading.market_filters import get_market_regime as _gmr
                _early_regime = _gmr(self.ex)
                _btc24 = float(_early_regime.get("btc_24h", 0.0))
                _is_quiet = (_early_regime.get("regime") == "NEUTRAL"
                              and -3.0 <= _btc24 <= 3.0)
                if _is_quiet and min_pump >= 1.5:
                    adj_min_pump = max(1.0, min_pump - 0.5)
                    if adj_min_pump < min_pump:
                        log_event(
                            f"Quiet market (NEUTRAL, BTC 24h {_btc24:+.1f}%)  "
                            f"min_pump adjusted {min_pump}% -> {adj_min_pump}% "
                            f"to find more candidates", "INFO"
                        )
                        min_pump = adj_min_pump
            except Exception:
                pass

            # Balance check (live only)
            if self.simulation:
                balance = 1000.0
            else:
                balance = safe_fetch_balance_usdt(
                    self.ex, error_logger=self._log_error
                )
                if balance is None:
                    log_event(
                        "Balance unavailable  skipping buy-side this cycle",
                        "WAIT"
                    )
                    return

            # Risk gates
            paused, pause_reason = is_bot_paused(
                self.BOT_NAME, exchange=self.ex, simulation=self.simulation)
            if paused:
                log_event(f"[{self.BOT_NAME}] Pausiert: {pause_reason}", "WAIT")
                return
            if self.state.count() >= max_trades:
                log_event(f"Max. Trades erreicht ({max_trades})", "WAIT")
                return
            if is_bad_hour(self.BOT_NAME):
                from trading.risk_manager import _get_local_hour
                import os as _os
                hour = _get_local_hour()
                tz = _os.getenv("BOT_TIMEZONE", "UTC")
                log_event(
                    f"[{self.BOT_NAME}] Bad hour ({hour}:xx {tz})", "WAIT"
                )
                return

            open_syms = self.state.keys()
            allowed, reason = can_buy_now(
                self.ex, bot_name=self.BOT_NAME, open_symbols=open_syms
            )
            if not allowed:
                log_event(f"[{self.BOT_NAME}] Markt-Filter: {reason}", "WAIT")
                return

            # Regime + screener
            regime = get_market_regime(self.ex)
            log_event(
                f"Scanning | Pump {min_pump}% | "
                f"Phase: {regime['regime']} | F&G: {regime['fear_greed']}",
                "SCAN"
            )
            try:
                cand = get_top_momentum_coins(
                    exchange=self.ex,
                    min_pump=min_pump,
                    limit=min(12, max(6, max_trades)),
                    bot_name=self.BOT_NAME,
                    quiet_market=_is_quiet,
                )
            except Exception as e:
                log_event(f"Screener error: {e}", "WARN")
                return

            if cand is None or cand.empty:
                return

            from trading.risk_manager import get_rsi_max, check_blacklist
            rsi_max = get_rsi_max(self.BOT_NAME)

            for _, r in cand.iterrows():
                if self._shutdown_event.is_set():
                    return
                if self.state.count() >= max_trades:
                    break
                # M-3: re-check the daily-loss / kill-switch per candidate, not just
                # once per scan. An earlier fill THIS cycle can push realized PnL
                # past the cap; without this the remaining candidates would still
                # fire (overshoot). Cheap DB read  no exchange arg, so the
                # per-cycle BTC-crash API call (pre-loop gate above) isn't repeated.
                _paused, _pr = is_bot_paused(
                    self.BOT_NAME, simulation=self.simulation)
                if _paused:
                    log_event(f"[{self.BOT_NAME}] Kill-switch mid-scan ({_pr})  "
                              f"stopping further entries this cycle", "WAIT")
                    break
                sym = r["symbol"].split("/")[0]

                # Quick pre-checks
                if self._is_in_cooldown(sym):
                    continue
                if check_blacklist(sym, self.BOT_NAME):
                    log_event(f"{sym} auf Blacklist", "WAIT")
                    continue
                # COEXISTENCE: skip a coin another bot on this account already holds.
                try:
                    from core.database import is_claimed_by_other
                    if is_claimed_by_other(sym, self.BOT_NAME, is_futures=False):
                        log_event(f"{sym} held by another bot  skipping (coexistence)", "WAIT")
                        continue
                except Exception as exc:
                    log_event(
                        f"{sym} entry scan aborted: claim registry unavailable "
                        f"({type(exc).__name__})",
                        "WARN",
                    )
                    return
                if self.state.has(sym):
                    continue

                # Per-candidate correlation + price check
                try:
                    ok, reason = can_buy_now(
                        self.ex, bot_name=self.BOT_NAME,
                        open_symbols=self.state.keys(),
                        candidate_symbol=f"{sym}/USDT",
                        known_price=self._positive_float(r.get("price")) or None,
                    )
                    if not ok:
                        log_event(f"{sym} skipped  {reason}", "WAIT")
                        continue
                except Exception as _filt_err:
                    # Normal feed/API failures are handled inside can_buy_now().
                    # Anything escaping that safety boundary means the gate itself
                    # is unavailable, so a new money-bearing entry must not proceed.
                    log_event(f"{sym} filter check error "
                              f"({type(_filt_err).__name__}: {_filt_err})  "
                              f"entry skipped fail-closed", "WARN")
                    continue

                # Multi-RSI gate
                rsi_values = self._rsi_triplet(r)
                if rsi_values is None:
                    log_event(f"{sym} skipped  invalid RSI payload", "WARN")
                    continue
                rsi_too_high = sum(1 for v in rsi_values if v > rsi_max)
                if rsi_too_high >= 2:
                    log_event(
                        f"{sym} skipped  {rsi_too_high}/3 RSIs > {rsi_max:.0f}",
                        "WAIT"
                    )
                    continue

                # Try the entry  encapsulates LLM, quality filters, order
                try:
                    from trading.spot_upstream_capture import _SCAN,_original_main_scan_root,invoke_original_spot_scan_entry
                    if _original_main_scan_root(_SCAN.get()):
                        opened_usdt=invoke_original_spot_scan_entry(self,self._try_open_trade,(r,regime,balance))
                    else:
                        from trading.original_trend_worker_capture import invoke_original_spot_worker_entry
                        opened_usdt=invoke_original_spot_worker_entry(self,self._try_open_trade,(r,regime,balance))
                    if opened_usdt is not None and not self.simulation and balance is not None:
                        balance = max(0.0, balance - float(opened_usdt))
                except SpotBuyOutcomeUnknown as e:
                    self._mark_spot_entry_recovery_pending(e.client_order_id)
                    log_event(
                        f"{sym}: buy outcome unknown; stopping LIVE admission "
                        "until complete reconciliation",
                        "ERROR",
                    )
                    self._log_error(f"_try_open_trade {sym}", e)
                    return
                except Exception as e:
                    log_event(f"Open-trade {sym} failed: {e}", "WARN")
                    self._log_error(f"_try_open_trade {sym}", e)

    #  Cooldown helpers

    def _is_in_cooldown(self, sym: str) -> bool:
        """Read-only cooldown check (doesn't write to disk)."""
        try:
            from trading.cooldown_utils import check_in_cooldown
            return check_in_cooldown(self.cool, sym)
        except ImportError:
            return False

    #  Try opening one trade (per candidate)

    def _try_open_trade(self, r, regime: dict, balance: float) -> float | None:
        """Run LLM analysis + quality filters + place order if everything
        passes. Mutates self.state on success and returns reserved USDT."""
        from core.logger import log_event, log_buy, log_struct, send_telegram
        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID

        sym = r["symbol"].split("/")[0]
        from bot_utils.state_persist import is_canonical_position_symbol

        if not is_canonical_position_symbol(sym):
            log_event(
                f"{sym}: spot entry blocked: invalid_position_symbol",
                "WARN",
            )
            return None
        signal_price = self._positive_float(r.get("price"))
        if signal_price <= 0:
            log_event(
                f"{sym}: spot entry skipped  invalid screener price "
                f"{r.get('price')!r}",
                "WARN",
            )
            return None

        use_llm = self._bool_cfg_value(self.C("USE_LLM", False), False)
        news = ""
        ans = None
        analysis_is_keyword = False
        direction = "BUY"
        if use_llm:
            log_event(f"Analyzing {sym} ...", "INFO")
            try:
                news = self._news.get_latest_news(sym)
                try:
                    position = self.state.get(sym)
                except Exception:
                    current_position = None
                else:
                    if position is None:
                        current_position = 0.0
                    elif isinstance(position, dict):
                        from bot_utils.trade_state import state_row_is_accounting_remainder

                        if (position.get("verified_flat_pending_accounting") is True
                                or state_row_is_accounting_remainder(position)):
                            current_position = 0.0
                        else:
                            current_position = position.get("amount")
                    else:
                        current_position = None
                ans = self._news.analyze_sentiment(
                    sym, r["change_percent"],
                    r["rsi_15m"], r["rsi_1h"], r["rsi_4h"], news,
                    market_regime=regime,
                    vol_24h_usdt=r.get("volume"), vol_ratio=r.get("vol_surge"),
                    current_position=current_position,
                )
            except Exception as e:
                log_event(f"Analysis {sym} failed: {e}", "WARN")
                return None

            analysis_is_keyword = "[keyword fallback" in str(ans or "").lower()
            try:
                direction, confidence = (
                    self._news.parse_direction_and_confidence(ans))
            except Exception as e:
                log_event(f"parse_direction {sym} failed: {e}", "WARN")
                return None
            if direction != "BUY":
                source = "Keyword fallback" if analysis_is_keyword else "AI"
                log_event(f"{sym}: {source} says {direction} - skipped", "WAIT")
                return None
        else:
            log_event(f"Signal check {sym} (Spot) ...", "INFO")
            confidence = self._assess_spot_entry_signal(r, regime)

        allow, size_mult, why = self._quality_filters(
            sym, r, ans, regime,
            confidence_override=None if use_llm else confidence)
        if not allow:
            log_event(f"{sym}: {why}", "WAIT")
            return None

        from trading.entry_lifecycle import (emit_entry_lifecycle,
                                             new_entry_id)
        entry_mode = "SIM" if self.simulation else "LIVE"
        entry_id = new_entry_id(
            bot=self.BOT_NAME, symbol=sym, mode=entry_mode, direction="BUY")
        from trading.original_spot_runtime_capture import (
            begin_original_spot_features,finish_original_spot_features,invoke_original_spot_admission,
        )
        spot_feature_pending=begin_original_spot_features(self,entry_id=entry_id,symbol=f"{sym}/USDT",
            raw_features={"confidence":confidence,"change_pct":r.get("change_percent"),
                "rsi_15m":r.get("rsi_15m"),"rsi_1h":r.get("rsi_1h"),"rsi_4h":r.get("rsi_4h")})
        quality = self._score_spot_entry_quality(
            sym, r, regime, confidence, entry_id)
        from trading.expectancy_telemetry import expectancy_feature_value

        expectancy_features = {
            "score": float(quality.score),
            "confidence": {
                "LOW": 0.0, "MEDIUM": 0.5, "HIGH": 1.0,
            }.get(str(confidence).strip().upper(), 0.0),
            "change_pct": expectancy_feature_value(r.get("change_percent")),
            "rsi_15m": expectancy_feature_value(r.get("rsi_15m")),
            "rsi_1h": expectancy_feature_value(r.get("rsi_1h")),
            "rsi_4h": expectancy_feature_value(r.get("rsi_4h")),
        }
        spot_feature_observation=finish_original_spot_features(self,spot_feature_pending,
            features=expectancy_features,raw_score=quality.score)
        from trading.expectancy_telemetry import emit_expectancy_candidate

        emit_expectancy_candidate(
            bot=self.BOT_NAME,
            entry_id=entry_id,
            symbol=sym,
            mode=entry_mode,
            direction="LONG",
            features=expectancy_features,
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

        if (not self.simulation and self._entry_quality_filter_enabled()
                and ("score_error" in quality.reasons
                     or quality.score < self._entry_quality_min_score())):
            log_event(
                f"{sym}: BUY blocked  entry quality "
                f"{quality.score} < {self._entry_quality_min_score():.0f} "
                f"({quality.label}; {','.join(quality.reasons) or 'no_reason'})",
                "WAIT")
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="blocked", mode=entry_mode, reason="entry_quality")
            return None

        # Bull/Bear devil's-advocate veto is handled inside
        # news_brain.analyze_sentiment() when direction=="BUY" (it has full
        # prompt context); if it vetoes, direction is "WAIT" and we already
        # returned above. Nothing to do here.

        # Position sizing
        from trading.risk_manager import get_position_size
        trade_usdt = get_position_size(self.BOT_NAME) * size_mult
        try:
            trade_usdt = float(trade_usdt)
        except (TypeError, ValueError, OverflowError):
            trade_usdt = 0.0
        if not math.isfinite(trade_usdt) or trade_usdt <= 0:
            log_event(
                f"{sym}: spot entry skipped  invalid trade size "
                f"{trade_usdt!r}",
                "WARN",
            )
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="aborted", mode=entry_mode, reason="invalid_size")
            return None
        if regime["regime"] == "BEAR":
            trade_usdt = max(5.0, trade_usdt * 0.5)
            log_event(f"BEAR phase: position halved to {trade_usdt} USDT", "INFO")
        elif regime["regime"] == "NEUTRAL":
            trade_usdt = max(5.0, trade_usdt * 0.75)
            log_event(f"NEUTRAL phase: position reduced to {trade_usdt} USDT", "INFO")

        # Balance pre-check (5% safety margin)
        if not self.simulation and balance is not None:
            required = trade_usdt * 1.05
            if required > balance:
                log_event(
                    f"Skipping {sym}: need ~{required:.2f} USDT "
                    f"(trade {trade_usdt:.2f} + 5% buffer) but "
                    f"only {balance:.2f} USDT free.",
                    "WARN"
                )
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="blocked", mode=entry_mode,
                    reason="insufficient_balance")
                return None

        if not self.simulation:
            from trading.entry_admission import evaluate_entry_admission
            from trading.portfolio_risk import portfolio_limits_from_config

            from shared_limits import normalize_gate_mode
            portfolio_mode = normalize_gate_mode(
                self.C("PORTFOLIO_RISK_MODE", "shadow")
            )
            expectancy_mode = normalize_gate_mode(
                self.C("NET_EXPECTANCY_MODE", "shadow")
            )
            from trading.entry_model_pin import (
                prepare_entry_model_context, entry_model_decision_scope, entry_model_protocol_ready,
            )
            try:
                model_context = prepare_entry_model_context(self, entry_id=entry_id,
                    symbol=f"{sym}/USDT", direction="LONG", execution_mode=entry_mode)
            except (ValueError, TypeError):
                emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="blocked", mode=entry_mode, reason="entry_model_pin_unavailable")
                return None
            with entry_model_decision_scope(model_context):
                admission = invoke_original_spot_admission(self,spot_feature_observation,evaluate_entry_admission,
                    exchange=self.ex,
                    intent_id=entry_id,
                    bot_name=self.BOT_NAME,
                    symbol=f"{sym}/USDT",
                    side="LONG",
                    requested_notional=trade_usdt,
                    portfolio_mode=portfolio_mode,
                    expectancy_mode=expectancy_mode,
                    account_type="spot",
                    features=expectancy_features,
                    limits=portfolio_limits_from_config(
                        self.C, max_net_default=100.0, max_beta_default=100.0
                    ),
                )
            log_struct(
                "entry_admission",
                bot=self.BOT_NAME,
                entry_id=entry_id,
                symbol=sym,
                portfolio_mode=portfolio_mode,
                portfolio_allowed=admission.portfolio.allowed,
                portfolio_shadow_allowed=admission.portfolio.shadow_allowed,
                portfolio_reasons=list(admission.portfolio.reasons),
                expectancy_mode=expectancy_mode,
                expectancy_allowed=admission.expectancy.allowed,
                expectancy_shadow_allowed=admission.expectancy.shadow_allowed,
                expected_net_bps=admission.expectancy.expected_net_bps,
                model_version=admission.expectancy.model_version,
            )
            if not entry_model_protocol_ready(model_context):
                emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="blocked", mode=entry_mode, reason="entry_model_pin_unavailable")
                return None
            if not admission.allowed:
                emit_entry_lifecycle(
                    entry_id,
                    bot=self.BOT_NAME,
                    symbol=sym,
                    stage="blocked",
                    mode=entry_mode,
                    reason="entry_admission",
                )
                return None

        log_buy(
            self.BOT_NAME, sym, signal_price, trade_usdt,
            (r["rsi_15m"], r["rsi_1h"], r["rsi_4h"]),
            news, "" if analysis_is_keyword else ans
        )

        # Candidate analysis/admission can take long enough for the monitor to
        # stop this same symbol meanwhile. Import the claim function first,
        # then keep the final in-memory check directly adjacent to the atomic
        # claim so a newly armed stop cooldown wins the race.

        if self.simulation and getattr(getattr(self,'_entry_model_pin_session',None),'source',None)=='active':
            # Explicit DEV research only; no simulated trade/risk outcome is replaced.
            try:
                from trading.entry_model_pin import evaluate_original_spot_sim_shadow_entry
                sim_model_context=evaluate_original_spot_sim_shadow_entry(self,entry_id=entry_id,
                    symbol=f'{sym}/USDT',features=expectancy_features)
            except Exception as sim_model_error:
                try:self._log_error('SIM entry model research',sim_model_error)
                except Exception:pass
        if not self.simulation:
            from core.database import claim_symbol_for_entry
        if self._is_in_cooldown(sym):
            log_event(f"{sym}: entry blocked by fresh cooldown", "WAIT")
            emit_entry_lifecycle(
                entry_id,
                bot=self.BOT_NAME,
                symbol=sym,
                stage="blocked",
                mode=entry_mode,
                reason="cooldown_recheck",
            )
            return None

        # Place the order (or simulate)
        if not self.simulation:
            if not claim_symbol_for_entry(
                self.BOT_NAME,
                sym,
                "SPOT",
                intent_id=entry_id,
                notional_usdt=trade_usdt,
                mode=entry_mode,
                reservation_ceiling_usdt=(
                    admission.portfolio.reservation_ceiling_usdt
                    if portfolio_mode == "enforce" else None
                ),
            ):
                log_event(f"{sym} claimed by another bot  skip "
                          f"(coexistence)", "WAIT")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=sym,
                    stage="blocked", mode=entry_mode,
                    reason="claim_conflict")
                return None

        _claimed = not self.simulation
        emit_entry_lifecycle(
            entry_id, bot=self.BOT_NAME, symbol=sym,
            stage="order_attempt", mode=entry_mode)
        try:
            entry = self._place_buy_order_with_runtime_guard(
                sym,
                r,
                trade_usdt,
                entry_id=entry_id,
            )
        except SpotBuyOutcomeUnknown as _buy_exc:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="order_unknown", mode=entry_mode,
                reason=type(_buy_exc).__name__)
            _note_spot_order_unknown(self, sym, _buy_exc)
            raise
        except Exception as _buy_exc:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="order_failed", mode=entry_mode,
                reason=type(_buy_exc).__name__)
            if _claimed:
                released = self._release_entry_claim_if_untracked(
                    sym,
                    entry_id=entry_id,
                )
                if released:
                    from core.database import release_portfolio_reservation

                    try:
                        release_portfolio_reservation(entry_id)
                    except Exception as reservation_exc:
                        self._report_failed_reservation_release(
                            sym, reservation_exc
                        )
            raise _buy_exc
        if entry is None:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="order_failed", mode=entry_mode,
                reason="no_verified_fill")
            if _claimed:
                released = self._release_entry_claim_if_untracked(
                    sym,
                    entry_id=entry_id,
                )
                if released:
                    from core.database import release_portfolio_reservation

                    try:
                        release_portfolio_reservation(entry_id)
                    except Exception as reservation_exc:
                        self._report_failed_reservation_release(
                            sym, reservation_exc
                        )
            return None  # buy failed  already logged

        amount, fill_price, gross_amount, invested_usdt, entry_fee = entry
        sim_tca_pending = None
        if self.simulation:
            sim_tca_pending = self._new_simulated_entry_tca_pending(
                entry_id=entry_id,
                symbol=f"{sym}/USDT",
                amount=amount,
                fill_price=fill_price,
                fee_rate=(entry_fee / invested_usdt),
                notional_usdt=invested_usdt,
            )

        # Persist the final position. _place_buy_order already wrote a
        # PROVISIONAL row (zombie protection) before the slow fee refetches, so
        # patch that row in place with the corrected NET amount + fees +
        # metadata instead of a second full add  one row identity, one claim
        # refresh (now carrying the net amount). Fall back to add() only if the
        # provisional write didn't land.
        from trading.market_filters import get_btc_change, get_fear_greed
        from core.logger import _date as _utc_now_str   # UTC timestamps
        from trading.spot_acquisition_basis import entry_policy_marker,final_entry_acquisition
        verified = getattr(entry,"basis_verified",True) is True
        position_fields = {
            "spot_acquisition_entry_v1": entry_policy_marker(entry_id,self.BOT_NAME,self.simulation,finalized=verified),
            "spot_acquisition_basis_v1": final_entry_acquisition(entry_id,invested_usdt,gross_amount,amount,entry_fee,verified=verified),
            "buy": fill_price,
            "highest": fill_price,
            "lowest": fill_price,
            "invested_usdt": invested_usdt,
            "amount": amount,
            "original_amount": amount,
            "rsi_15m": r["rsi_15m"],
            "rsi_1h": r["rsi_1h"],
            "rsi_4h": r["rsi_4h"],
            "change_pct": r["change_percent"],
            "btc_trend": get_btc_change(self.ex, hours=1),
            "fear_greed": get_fear_greed(),
            "partial_sold": False,
            "be_active": False,
            "break_even": False,
            "initial_entry_fee": entry_fee,
            "fees_paid": entry_fee,
            "entry_quality_score": quality.score,
            "entry_quality_label": quality.label,
            "entry_quality_reasons": ",".join(quality.reasons),
            "entry_id": entry_id,
            "provisional": not getattr(entry, "basis_verified", True),
            "entry_price_unverified": not getattr(entry, "basis_verified", True),
            "entry_fee_finalization_pending": False,
        }
        if sim_tca_pending is not None:
            position_fields[self._SIM_TCA_PENDING_FIELD] = sim_tca_pending
        from bot_utils.trade_state import promote_position_generation

        create_fields = dict(position_fields)
        create_fields["buy_time"] = _utc_now_str()
        from trading.original_spot_state_capture import invoke_original_spot_state_promotion
        state_ok = invoke_original_spot_state_promotion(
            self,
            promote_position_generation,
            self.state,
            sym,
            position_fields,
            {"entry_id": entry_id},
            create_fields=create_fields,
            finalize_entry=True,
            create_if_absent=self.simulation,
        )
        if state_ok is None:
            log_event(
                f"Buy {sym}: final state promotion was superseded by another "
                "entry generation; no rollback was sent",
                "ERROR",
            )
            return
        if state_ok is True and not getattr(entry, "basis_verified", True):
            self._mark_spot_entry_recovery_pending("unverified-buy-basis")
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym, stage="order_unknown",
                mode=entry_mode, reason="entry_basis_unverified")
            return
        if state_ok is False and not getattr(entry, "basis_verified", True):
            self._mark_spot_entry_recovery_pending("unverified-buy-basis")
            return
        if state_ok is False and not self.simulation:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="state_failed", mode=entry_mode,
                reason="post_fill_state_write")
            log_event(
                f"Buy {sym}: state write failed after LIVE fill  "
                f"attempting immediate rollback sell", "WARN")
            try:
                from bot_utils.spot_exits import (
                    rollback_spot_entry_after_state_failure,
                    spot_entry_rollback_was_fully_filled,
                )
                order, sold_amount = rollback_spot_entry_after_state_failure(
                    self.ex,
                    f"{sym}/USDT",
                    amount,
                    entry_id=entry_id,
                    bot_name=self.BOT_NAME,
                )
                if spot_entry_rollback_was_fully_filled(order, sold_amount):
                    completed = self._complete_verified_spot_entry_rollback(
                        sym,
                        entry_id=entry_id,
                        reason="state write failed after live buy",
                    )
                    if completed:
                        log_event(
                            f"Buy {sym}: rollback sell and cleanup completed "
                            "after state failure",
                            "WARN",
                        )
                    else:
                        log_event(
                            f"Buy {sym}: rollback sell verified flat but "
                            "durable claim/state cleanup is incomplete",
                            "ERROR",
                        )
                else:
                    log_event(
                        f"Buy {sym}: CRITICAL rollback sell not verified "
                        f"after state failure; claim kept for manual recovery",
                        "ERROR")
            except Exception as rb_exc:
                log_event(
                    f"Buy {sym}: CRITICAL untracked live position risk after "
                    f"state failure; rollback sell failed ({rb_exc})", "WARN")
                self._log_error(f"spot rollback after state failure {sym}", rb_exc)
            return

        if state_ok is False:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="state_failed", mode=entry_mode,
                reason="post_fill_state_write")
        else:
            if sim_tca_pending is not None:
                self._finalize_simulated_entry_tca(sym, sim_tca_pending)
            if not self.simulation:
                from core.database import release_portfolio_reservation

                try:
                    release_portfolio_reservation(entry_id, status="CONSUMED")
                except Exception as reservation_exc:
                    try:
                        log_event(
                            f"Buy {sym}: portfolio reservation consume failed; "
                            "reservation remains ACTIVE fail-closed",
                            "ERROR",
                        )
                    except Exception:
                        pass
                    try:
                        self._log_error(
                            f"consume portfolio reservation {sym}",
                            reservation_exc,
                        )
                    except Exception:
                        pass
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=sym,
                stage="opened", mode=entry_mode, fill_price=fill_price,
                size_usdt=float(trade_usdt))

        try:
            from core.logger import log_struct
            from news.news_brain_core import parse_rationale
            event_name = (
                "keyword_decision" if analysis_is_keyword
                else ("llm_decision" if use_llm else "signal_decision")
            )
            log_struct(
                event_name,
                bot=self.BOT_NAME, symbol=sym, action="BUY",
                direction=direction, confidence=confidence,
                source=("keyword" if analysis_is_keyword
                        else ("llm" if use_llm else "signal")),
                fallback=bool(analysis_is_keyword),
                rationale=parse_rationale(ans) if ans is not None else "",
                price=signal_price, size_usdt=float(trade_usdt),
                sim=bool(self.simulation),
                mode=entry_mode, entry_id=entry_id,
            )
        except Exception:
            pass

        try:
            if not self.simulation:
                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                    f" [{self.BOT_NAME}] KAUF {sym}\n"
                    f"Preis: {signal_price:.6f} USDT\n"
                    f"Einsatz: {trade_usdt:.2f} USDT (Kelly)\n"
                    f"RSI: 15m {r['rsi_15m']:.1f}|1h {r['rsi_1h']:.1f}|4h {r['rsi_4h']:.1f}\n"
                    f"Pump: {r['change_percent']:.1f}% | Phase: {regime['regime']}"
                )
        except Exception as e:
            log_event(f"Telegram failed: {e}", "WARN")
        return float(trade_usdt)

    #  Quality filters

    def _quality_filters(self, sym: str, r, ans: str, regime: dict,
                         confidence_override: str = None):
        """Run all quality gates. Returns (allow, size_mult, reason).

        Subclasses can override this to plug in/out individual checks.
        Default implementation matches balanced + aggressive (identical).
        """
        from core.logger import log_event
        # 1. Confidence. With USE_LLM=false this is a mechanical signal score,
        # not an AI verdict; do not touch self._news on that path.
        if confidence_override is None:
            confidence = self._news.parse_confidence(ans)
            low_reason = "AI says BUY but LOW confidence - skipped"
        else:
            confidence = str(confidence_override).upper()
            low_reason = "Signal confidence LOW - skipped"
        if confidence == "LOW":
            return False, 0.0, low_reason
        rsi_15, rsi_h, rsi_4 = r["rsi_15m"], r["rsi_1h"], r["rsi_4h"]
        tf_score = sum(1 for v in (rsi_15, rsi_h, rsi_4) if 50 <= v <= 75)

        # 2. RSI overbought-on-all-TFs block
        if rsi_15 > 80 and rsi_h > 75 and rsi_4 > 70:
            return False, 0.0, (
                f"BUY blocked  RSI overbought on all TFs "
                f"(15m={rsi_15:.0f}, 1h={rsi_h:.0f}, 4h={rsi_4:.0f})"
            )

        # 3. Weak multi-TF + non-HIGH conf
        if tf_score < 2 and confidence != "HIGH":
            return False, 0.0, (
                f"BUY blocked  weak multi-TF ({tf_score}/3) + "
                f"{confidence} confidence"
            )

        # 4. Historical setup winrate
        try:
            from core.database import get_historical_winrate_for_setup
            rsi_bucket = (0 if rsi_h < 40
                          else 1 if rsi_h < 55
                          else 2 if rsi_h < 70
                          else 3 if rsi_h < 85
                          else 4)
            chg = r["change_percent"]
            chg_bucket = (0 if chg < 3
                          else 1 if chg < 8
                          else 2 if chg < 15
                          else 3 if chg < 25
                          else 4)
            from trading.spot_upstream_capture import begin_original_spot_history_consumer
            begin_original_spot_history_consumer(self,sym)
            hist = get_historical_winrate_for_setup(
                self.BOT_NAME, rsi_bucket, chg_bucket, min_sample=8
            )
            self._remember_spot_setup_history(sym, hist)
            if (hist["winrate"] is not None
                    and hist["winrate"] < 0.30
                    and confidence != "HIGH"):
                return False, 0.0, (
                    f"BUY blocked  historical winrate "
                    f"{hist['winrate']*100:.0f}% over "
                    f"{hist['trade_count']} trades"
                )
        except Exception as e:
            self._log_error(f"historical winrate lookup {sym}", e)

        # 5. Quality score
        size_mult = 1.0
        try:
            from trading.risk_manager import score_trade_quality
            q = score_trade_quality(
                symbol=sym, bot_name=self.BOT_NAME,
                rsi_1h=r["rsi_1h"],
                atr_pct=r.get("atr_pct", 0),
                vol_surge=r.get("vol_surge", 1.0),
                body_ratio=r.get("body_ratio", 1.0),
                macd_hist=r.get("macd_hist", 0),
                change_pct=r["change_percent"],
                fear_greed=regime.get("fear_greed", 50),
                regime=regime.get("regime", "NEUTRAL"),
                price=r["price"],
            )
            if q.get("verdict") == "SKIP":
                return False, 0.0, (
                    f"Quality-Score {q.get('score', 0):.0f}/100 (SKIP)  "
                    f"{q.get('reason', '')}"
                )
            if q.get("verdict") == "WARN":
                size_mult = float(q.get("size_multiplier", 0.5))
                log_event(
                    f"{sym}: Quality {q.get('score', 0):.0f}/100 (WARN)  "
                    f"size  {size_mult:.2f}", "INFO"
                )
            else:
                log_event(
                    f"{sym}: Quality {q.get('score', 0):.0f}/100 (PASS)",
                    "INFO"
                )
        except Exception as e:
            self._log_error(f"score_trade_quality {sym}", e)

        return True, size_mult, ""

    #  Order placement

    def _find_order_by_cid(
        self,
        symbol_pair: str,
        cid: str,
        expected_amount=None,
        max_quote_cost=None,
        require_basis=False,
        quote_first_buy=False,
    ):
        """Locate an order by OUR clientOrderId (open orders first, then recent
        history). Used to recover from a lost-response timeout so a retry doesn't
        place a SECOND live buy. Returns ``None`` only when every supported
        lookup completed successfully and proved absence; uncertainty raises.
        """
        from bot_utils.spot_exits import (
            _validated_expected_spot_amount,
            spot_recovery_terminal_disposition,
            validate_spot_recovery_candidate,
        )
        expected_amount = _validated_expected_spot_amount(expected_amount)

        try:
            from bot_utils.futures_order import _order_client_id_matches
        except Exception:
            def _order_client_id_matches(o, c):
                return o.get("clientOrderId") == c

        has = getattr(self.ex, "has", {}) or {}
        if not isinstance(has, dict):
            has = {}
        attempted = False
        uncertain = False
        deferred_terminal = None
        terminal_fill_unresolved = False
        bound_order_id = None
        selected_basis_order = None

        def _basis_ready(candidate):
            nonlocal selected_basis_order
            if not require_basis:
                return True
            from bot_utils.spot_exits import spot_buy_basis
            selected_basis_order = candidate
            return spot_buy_basis(candidate, quote_first=quote_first_buy, exchange=self.ex) is not None

        def _query(endpoint, fetch):
            nonlocal attempted, uncertain
            try:
                reservation = try_consume_api_call(
                    endpoint,
                    critical=True,
                    return_reservation=True,
                )
            except Exception as exc:
                raise RuntimeError(
                    f"order reconciliation unavailable: {endpoint}"
                ) from exc
            if not reservation:
                raise RuntimeError(
                    f"order reconciliation unavailable: {endpoint}"
                )
            attempted = True
            try:
                rows = fetch()
                if not isinstance(rows, list):
                    raise TypeError(
                        "spot order reconciliation returned no order list"
                    )
                if any(not isinstance(row, dict) for row in rows):
                    raise TypeError(
                        "spot order reconciliation returned a malformed row"
                    )
            except Exception as exc:
                if isinstance(reservation, ApiCallReservation):
                    try:
                        record_api_error(endpoint, reservation)
                    except Exception:
                        pass
                uncertain = True
                try:
                    self._log_error(f"spot cid reconcile {endpoint}", exc)
                except Exception:
                    pass
                return []
            return rows

        def _select_batch(rows, *, source_open: bool = False):
            nonlocal bound_order_id, deferred_terminal
            nonlocal terminal_fill_unresolved
            selected = None
            open_unresolved = False
            for order in rows:
                if not _order_client_id_matches(order, cid):
                    continue
                bound_order_id = validate_spot_recovery_candidate(
                    order,
                    symbol_pair=symbol_pair,
                    expected_side="buy",
                    client_order_id=cid,
                    bound_order_id=bound_order_id,
                    expected_amount=expected_amount,
                    max_quote_cost=max_quote_cost,
                )
                raw_status = order.get("status")
                normalized_status = (
                    raw_status.strip().lower().replace("-", "_")
                    if isinstance(raw_status, str) else ""
                )
                if source_open and normalized_status not in {
                    "closed",
                    "filled",
                    "canceled",
                    "cancelled",
                    "expired",
                    "rejected",
                }:
                    open_unresolved = True
                    terminal_fill_unresolved = True
                    deferred_terminal = deferred_terminal or order
                    if selected is None:
                        selected = order
                    elif not strict_order_snapshot_equal(selected, order):
                        raise RuntimeError(
                            "spot order recovery duplicate snapshot conflict"
                        )
                    continue
                disposition = spot_recovery_terminal_disposition(order)
                if disposition in {"zero", "unresolved"}:
                    deferred_terminal = deferred_terminal or order
                    terminal_fill_unresolved |= disposition == "unresolved"
                elif selected is None:
                    selected = order
                elif not strict_order_snapshot_equal(selected, order):
                    raise RuntimeError(
                        "spot order recovery duplicate snapshot conflict"
                    )
            return None if source_open and open_unresolved else selected

        fetch_open = getattr(self.ex, "fetch_open_orders", None)
        if callable(fetch_open) and has.get("fetchOpenOrders") is not False:
            selected = _select_batch(
                _query(
                    "spot_reconcile_fetch_open_orders",
                    lambda: fetch_open(symbol_pair),
                ),
                source_open=True,
            )
            if selected is not None and _basis_ready(selected):
                return selected

        fetch_orders = getattr(self.ex, "fetch_orders", None)
        if has.get("fetchOrders") and callable(fetch_orders):
            selected = _select_batch(_query(
                "spot_reconcile_fetch_orders",
                lambda: fetch_orders(symbol_pair, limit=20),
            ))
            if selected is not None and _basis_ready(selected):
                return selected
        # A just-filled MARKET buy isn't "open", and several venues (bitget  the
        # default  okx, bybit, kucoin, gate) lack unified fetchOrders; the fill
        # shows in closed orders / my-trades. Consult those before giving up so a
        # lost-response retry can't place a SECOND live buy.
        fetch_closed = getattr(self.ex, "fetch_closed_orders", None)
        if has.get("fetchClosedOrders") and callable(fetch_closed):
            selected = _select_batch(_query(
                "spot_reconcile_fetch_closed_orders",
                lambda: fetch_closed(symbol_pair, limit=20),
            ))
            if selected is not None and _basis_ready(selected):
                return selected

        fetch_trades = getattr(self.ex, "fetch_my_trades", None)
        if has.get("fetchMyTrades") and callable(fetch_trades):
            matching_trades = [
                trade for trade in _query(
                    "spot_reconcile_fetch_my_trades",
                    lambda: fetch_trades(symbol_pair, limit=20),
                )
                if _order_client_id_matches(trade, cid)
            ]
            if matching_trades:
                from bot_utils.spot_exits import aggregate_spot_order_trades

                recovered = aggregate_spot_order_trades(
                    matching_trades,
                    cid,
                    symbol_pair=symbol_pair,
                    expected_side="buy",
                    expected_amount=expected_amount,
                )
                validate_spot_recovery_candidate(
                    recovered,
                    symbol_pair=symbol_pair,
                    expected_side="buy",
                    client_order_id=cid,
                    bound_order_id=bound_order_id,
                    expected_amount=expected_amount,
                    max_quote_cost=max_quote_cost,
                )
                if require_basis and selected_basis_order is not None:
                    selected_qty = ScanMixin._positive_float(selected_basis_order.get("filled"))
                    trade_qty = ScanMixin._positive_float(recovered.get("filled"))
                    if selected_qty > 0 and abs(selected_qty - trade_qty) > max(1e-10, selected_qty * 1e-8):
                        raise RuntimeError("spot BUY order/trade quantity conflict")
                    if "status" in selected_basis_order:
                        recovered["status"] = selected_basis_order["status"]
                return recovered
        if not attempted or uncertain:
            raise RuntimeError("order reconciliation unavailable")
        if terminal_fill_unresolved:
            raise RuntimeError("spot terminal fill amount unavailable")
        return selected_basis_order if require_basis else deferred_terminal

    def _execution_quality_gate(self, sym: str, pair: str) -> bool:
        """Pre-trade spread gate for SPOT entries.

        A market buy into a blown-out or vacuum order book fills at the far side
        of the spread. ``check_spread_ok`` aborts on an abnormal spread AND
        records the bad reading against the shared SafeMode circuit breaker.

        When the exchange returns a ticker WITHOUT bid/ask (common for thin
        micro-caps on MEXC), we fall back to the ORDER BOOK for the real
        top-of-book spread and fail CLOSED on a missing/illiquid book. A
        ticker-fetch error fails CLOSED in LIVE so we never place a naked
        market buy without a verified executable quote; SIM stays tolerant
        so paper data collection can continue through transient quote gaps.
        """
        from core.logger import log_event
        try:
            from bot_utils import (
                check_spread_ok,
                extract_valid_top_of_book,
                has_valid_spread_quotes,
            )
        except Exception as e:
            self._log_error("exec-quality import", e)
            return bool(self.simulation)
        try:
            ticker_reservation = try_consume_api_call(
                "spot_entry_fetch_ticker",
                return_reservation=True,
            )
        except Exception as exc:
            try:
                self._log_error("spot entry ticker API budget", exc)
            except Exception:
                pass
            return False
        if not ticker_reservation:
            log_event(
                f"{sym}: spread gate blocked - API budget exhausted",
                "WAIT",
            )
            return False
        try:
            ticker = self.ex.fetch_ticker(pair)
            if isinstance(ticker, dict) and not explicit_trade_symbol_matches(
                ticker, pair
            ):
                raise ValueError("spot entry ticker changed requested symbol")
        except Exception as e:
            if isinstance(ticker_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "spot_entry_fetch_ticker", ticker_reservation
                    )
                except Exception:
                    pass
            log_event(f"{sym}: spread gate skipped  ticker fetch failed ({e})",
                      "WARN")
            return bool(self.simulation)
        if not isinstance(ticker, dict):
            if isinstance(ticker_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "spot_entry_fetch_ticker", ticker_reservation
                    )
                except Exception:
                    pass
            ticker = {}
        # Order-book fallback when the exchange didn't populate bid/ask. Without
        # this, check_spread_ok returns True on missing quotes  illiquid coins
        # slip ~5% on entry. Fail-CLOSED: no readable book = skip the trade.
        ob_derived = False
        if not self.simulation and not has_valid_spread_quotes(ticker):
            try:
                book_reservation = try_consume_api_call(
                    "spot_entry_fetch_spread_book",
                    return_reservation=True,
                )
            except Exception as exc:
                try:
                    self._log_error("spot entry spread-book API budget", exc)
                except Exception:
                    pass
                return False
            if not book_reservation:
                log_event(
                    f"{sym}: order-book spread check blocked - "
                    "API budget exhausted",
                    "WAIT",
                )
                return False
            try:
                try:
                    ob = self.ex.fetch_order_book(pair, limit=5)
                    if not explicit_trade_symbol_matches(ob, pair):
                        raise ValueError(
                            "spot entry spread book changed requested symbol"
                        )
                except Exception:
                    if isinstance(book_reservation, ApiCallReservation):
                        record_api_error(
                            "spot_entry_fetch_spread_book",
                            book_reservation,
                        )
                    raise
                top = extract_valid_top_of_book(ob)
                if top is None:
                    if isinstance(book_reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "spot_entry_fetch_spread_book",
                                book_reservation,
                            )
                        except Exception:
                            pass
                    log_event(
                        f"{sym}: invalid or empty order book  blocking entry "
                        f"(illiquid, fail-closed)",
                        "WARN",
                    )
                    return False
                ticker = dict(ticker if isinstance(ticker, dict) else {})
                ticker["bid"], ticker["ask"] = top
                ob_derived = True
            except Exception as e:
                log_event(f"{sym}: order-book spread check failed ({e})  "
                          f"blocking entry (fail-closed)", "WARN")
                return False
        try:
            # A chronically illiquid micro-cap (order-book-derived wide spread)
            # must be SKIPPED quietly  it must NOT feed the flash-crash circuit
            # breaker, else routine illiquid picks would trip SAFE_MODE and pause
            # ALL entries. The breaker only fires on EXCHANGE-QUOTED spreads
            # (a genuine flash-crash signal on a coin the venue actively quotes).
            from core.constants import MAX_SPREAD_PCT_SPOT
            return bool(check_spread_ok(
                ticker, log_event=log_event, symbol=sym,
                max_spread_pct=MAX_SPREAD_PCT_SPOT,
                safe_mode_instance=(None if ob_derived else self.safe_mode)))
        except Exception as e:
            self._log_error(f"spread gate {sym}", e)
            return bool(self.simulation)

    def _record_entry_slippage(self, sym: str, expected_price: float,
                               fill_price: float) -> None:
        """Feed the slippage circuit breaker after a SPOT fill (recording, not
        blocking  the buy already happened). Repeated abnormal fills trip
        SAFE_MODE. Never raises  telemetry must not break the trade path."""
        try:
            if not getattr(self, "safe_mode", None):
                return
            if expected_price <= 0 or fill_price <= 0:
                return
            self.safe_mode.record_slippage(
                expected_price=expected_price, actual_fill=fill_price,
                symbol=sym, side="buy")
        except Exception as e:
            self._log_error(f"record entry slippage {sym}", e)

    def _place_buy_order(
        self,
        sym: str,
        r,
        trade_usdt: float,
        *,
        entry_id: str | None = None,
        pre_submit_guard=None,
    ):
        """Place a market buy. Returns (amount, fill_price, gross_amount,
        invested_usdt, entry_fee) on success, None on failure.

        Validates r["price"] > 0 before division (illiquid coins sometimes
        return price=0) and fill_price > 0 from the exchange (a malformed order
        response would otherwise save buy=0 while the LIVE order is already on
        the exchange  orphan position).
        """
        from core.logger import log_event
        from trading.original_spot_entry_capture import (
            begin_original_spot_entry_order, finish_original_spot_entry_order,
        )
        entry_capture_pending = begin_original_spot_entry_order(
            self, entry_id=entry_id, symbol=sym,
        )

        if pre_submit_guard is None:
            pre_submit_guard = getattr(
                self,
                "_active_entry_pre_submit_guard",
                None,
            )

        def _submit_allowed() -> bool:
            if pre_submit_guard is None:
                return True
            try:
                return pre_submit_guard() is True
            except Exception as exc:
                try:
                    self._log_error(f"spot entry pre-submit guard {sym}", exc)
                except Exception:
                    pass
                return False

        # defensive price validation
        price = ScanMixin._positive_float(r.get("price"))
        if price <= 0:
            log_event(f"Buy {sym}: invalid screener price {r.get('price')!r}  skip", "WARN")
            return None
        try:
            trade_usdt = float(trade_usdt)
        except (TypeError, ValueError, OverflowError):
            trade_usdt = 0.0
        if not math.isfinite(trade_usdt) or trade_usdt <= 0:
            log_event(
                f"Buy {sym}: invalid trade size {trade_usdt!r}  skip",
                "WARN",
            )
            return None

        if self.simulation:
            # Apply realistic adverse slippage in SIM too (same default as
            # core.constants.BACKTEST_SLIPPAGE_PER_SIDE) so SIM fills aren't
            # systematically better than LIVE.
            try:
                from core.constants import BACKTEST_SLIPPAGE_PER_SIDE as _SLP
            except Exception:
                _SLP = 0.001
            sim_fill_price = price * (1.0 + _SLP)  # buy side  adverse = higher
            amount = trade_usdt / sim_fill_price
            invested_usdt = amount * sim_fill_price
            try:
                from core.constants import DEFAULT_TAKER_FEE as _TKR
            except Exception:
                _TKR = 0.001
            entry_fee = invested_usdt * _TKR
            if not _submit_allowed():
                log_event(
                    f"Buy {sym}: blocked by runtime safety gate before simulated fill",
                    "WAIT",
                )
                return None
            entry_result = (amount, sim_fill_price, amount, invested_usdt, entry_fee)
            finish_original_spot_entry_order(
                self, entry_capture_pending, result=entry_result, order=None, base_fee=None,
            )
            return entry_result

        # Pre-trade spread gate: refuse a market buy into a blown-out/vacuum
        # book; repeated abnormal spreads also trip SAFE_MODE.
        if not self._execution_quality_gate(sym, f"{sym}/USDT"):
            log_event(
                f"Buy {sym}: ABORT  spread too wide / liquidity vacuum "
                f"(execution-quality gate)  refusing naked market buy", "WARN")
            return None

        # Ask guard: the bot decides on the ticker 'last' price, but a naked
        # market buy fills at the EXECUTABLE ASK. On a fast-pumping coin 'last'
        # lags the book (stale-low) while the ask is already higher. Compare the
        # signal price against the live ORDER-BOOK ASK and abort if the ask ran
        # past SPOT_MAX_CHASE_PCT; otherwise adopt the ask as the buy basis so
        # amount/slippage math reflect what we actually pay.
        from core.constants import SPOT_MAX_CHASE_PCT
        _chase_max = SPOT_MAX_CHASE_PCT
        try:
            chase_reservation = try_consume_api_call(
                "spot_entry_fetch_chase_book",
                return_reservation=True,
            )
        except Exception as exc:
            try:
                self._log_error("spot entry chase-book API budget", exc)
            except Exception:
                pass
            return None
        if not chase_reservation:
            log_event(
                f"Buy {sym}: ABORT - API budget exhausted before "
                "order-book ask",
                "WAIT",
            )
            return None
        try:
            try:
                _pair = f"{sym}/USDT"
                _ob = self.ex.fetch_order_book(_pair, limit=5)
                if not explicit_trade_symbol_matches(_ob, _pair):
                    raise ValueError(
                        "spot entry chase book changed requested symbol"
                    )
                _asks = (_ob or {}).get("asks") or []
                raw_ask = _asks[0][0] if _asks else None
                if isinstance(raw_ask, bool):
                    raise ValueError("chase order book returned an invalid ask")
                _ask = float(raw_ask)
                if not math.isfinite(_ask) or _ask <= 0:
                    raise ValueError("chase order book returned an invalid ask")
            except Exception:
                if isinstance(chase_reservation, ApiCallReservation):
                    record_api_error(
                        "spot_entry_fetch_chase_book",
                        chase_reservation,
                    )
                raise
            if _ask > 0 and price > 0:
                _run_pct = (_ask / price - 1.0) * 100.0
                if _run_pct > _chase_max:
                    log_event(
                        f"Buy {sym}: ABORT  ask ran +{_run_pct:.1f}% above signal "
                        f"({price:.6f} -> ask {_ask:.6f}, max {_chase_max:g}%)  "
                        f"not buying into a pumped/illiquid book", "WAIT")
                    return None
                price = _ask  # buy basis = executable ask  honest slippage math
        except Exception as e:
            log_event(
                f"Buy {sym}: ABORT  order-book ask unavailable ({e}) "
                f"(execution-quality gate)", "WARN")
            return None

        try:
            # CRITICAL: CCXT amount is BASE currency, NOT quote.
            amount_coins = trade_usdt / price
            raw_amount_coins = amount_coins
            try:
                raw_precision_amount = self.ex.amount_to_precision(
                    f"{sym}/USDT", amount_coins)
                amount_coins = (
                    0.0 if isinstance(raw_precision_amount, bool)
                    else float(raw_precision_amount)
                )
                if amount_coins > raw_amount_coins:
                    amount_coins = 0.0
            except Exception:
                try:
                    from config.exchange_config import safe_amount_to_precision
                    amount_coins = safe_amount_to_precision(
                        self.ex, f"{sym}/USDT", raw_amount_coins
                    )
                except Exception:
                    amount_coins = 0.0
            if not math.isfinite(amount_coins) or amount_coins <= 0:
                log_event(
                    f"Buy {sym}: invalid amount after precision  skip",
                    "WARN")
                return None
            try:
                _mkt = (getattr(self.ex, "markets", {}) or {}).get(f"{sym}/USDT", {})
                _min_amount = ((_mkt.get("limits") or {}).get("amount") or {}).get("min")
                if isinstance(_min_amount, bool):
                    _min_amount = 0.0
                else:
                    _min_amount = float(_min_amount or 0.0)
                if (math.isfinite(_min_amount) and _min_amount > 0.0
                        and amount_coins < _min_amount):
                    log_event(
                        f"Buy {sym}: precision amount {amount_coins:g} < "
                        f"exchange min {_min_amount:g}  skip", "INFO")
                    return None
            except Exception:
                pass
            if amount_coins <= 0:
                log_event(f"Buy {sym}: computed amount is 0  skip", "WARN")
                return None

            # Stable per-intent clientOrderId: the DB claim and lifecycle use
            # this same entry_id, so retries/recovery remain identical across
            # time buckets while different entry intents can never collide.
            from bot_utils.order_utils import order_id_text_or_none
            from trading.execution_quality import make_client_order_id

            stable_entry_id = order_id_text_or_none(entry_id)
            if not stable_entry_id:
                log_event(
                    f"Buy {sym}: missing stable entry_id - refusing LIVE order",
                    "ERROR",
                )
                return None
            cid = make_client_order_id(
                stable_entry_id,
                f"{self.BOT_NAME}:{sym}:entry",
                prefix=self.BUY_PREFIX,
            )

            # On MEXC/Binance spot, CCXT interprets the `amount` arg of a market
            # buy as USDT COST (quote), not COIN QUANTITY (base). Detect via
            # ex.id and pass the USDT cost (with createMarketBuyOrderRequiresPrice
            # disabled). Bitget also requires an explicit quote cost. Other
            # exchanges (Kraken/Kucoin) use standard
            # coin-amount semantics.
            ex_id = (getattr(self.ex, "id", "") or "").lower()
            quote_first_buy = ex_id in ("mexc", "bitget", "binance", "binanceusdm",
                                          "binancecoinm")
            entry_checkpoint_written = False
            retry_checkpoint_cleanup = True

            checkpoint_state = None
            checkpoint_gate = getattr(self, "_spot_checkpoint_cleanup_gate", None)

            def _remember_unsubmitted_checkpoint(state):
                pending = getattr(self, "_spot_unsubmitted_checkpoints", None)
                if (pending is not None and self.simulation is False and retry_checkpoint_cleanup
                        and state is checkpoint_state and self.state is state):
                    proof = _UnsubmittedSpotCheckpoint(state, entry_id, cid)
                    with self._position_integrity_health_lock:
                        pending[sym] = proof
                    return proof
                return None

            def _require_current_submit_guard():
                if (checkpoint_gate is None or not self._shutdown_event.is_set()) and _submit_allowed():
                    return
                if entry_checkpoint_written:
                    try:
                        state = self.state
                        removed = _remove_unsubmitted_spot_checkpoint(state, sym, entry_id, cid)
                        # The first submit has not reached the SDK.
                        # A fallback after an SDK error keeps its existing path.
                        if removed is False and retry_checkpoint_cleanup and self.state is state:
                            removed = _remove_unsubmitted_spot_checkpoint(state, sym, entry_id, cid)
                    except Exception as exc:
                        raise _SpotBuyUnsubmittedCleanupPending(cid) from exc
                    if removed is not True:
                        proof = _remember_unsubmitted_checkpoint(state) if removed is False else None
                        raise _SpotBuyUnsubmittedCleanupPending(cid, checkpoint=proof)
                raise _SpotBuyBudgetUnavailable("runtime safety gate blocked venue submit")

            def _checkpoint_entry_before_submit():
                nonlocal checkpoint_state, entry_checkpoint_written
                _require_current_submit_guard()
                if entry_checkpoint_written:
                    return
                from bot_utils.trade_state import promote_position_generation
                from core.logger import _date
                getter = getattr(self.state, "get", None)
                current = getter(sym) if callable(getter) else None
                if isinstance(current, dict) and current.get("spot_entry_client_order_id"):
                    raise SpotBuyOutcomeUnknown(cid)
                from trading.spot_acquisition_basis import entry_policy_marker
                fields = {
                    "spot_acquisition_entry_v1": entry_policy_marker(entry_id,self.BOT_NAME,self.simulation),
                    "entry_id": entry_id, "buy_time": _date(),
                    "buy": price, "highest": price, "lowest": price,
                    "amount": amount_coins, "original_amount": amount_coins,
                    "invested_usdt": trade_usdt, "provisional": True,
                    "entry_price_unverified": True,
                    "spot_entry_client_order_id": cid,
                    "spot_entry_requested_amount": amount_coins,
                    "spot_entry_quote_budget": trade_usdt,
                    "spot_entry_quote_first": quote_first_buy,
                    "spot_entry_observed_amount": 0.0,
                    "initial_entry_fee": 0.0, "fees_paid": 0.0,
                }
                checkpoint_state = self.state
                if promote_position_generation(
                    checkpoint_state, sym, fields, {"entry_id": entry_id}
                ) is not True:
                    raise _SpotBuyBudgetUnavailable("entry checkpoint not durable; buy not submitted")
                entry_checkpoint_written = True

            direct_submit_ack = False
            direct_ack_client_order_id = cid
            try:
                if not _submit_allowed():
                    log_event(
                        f"Buy {sym}: blocked by runtime safety gate before "
                        "venue submit",
                        "WAIT",
                    )
                    return None
                if quote_first_buy:
                    # Disable the price-requirement check so we can pass
                    # cost directly. Some ccxt versions need this opt-in.
                    try:
                        self.ex.options["createMarketBuyOrderRequiresPrice"] = False
                    except Exception:
                        pass
                    # On MEXC/Binance: the FIRST positional arg becomes
                    # the USDT cost when this option is False. We also
                    # send 'cost' in params as belt-and-suspenders for
                    # ccxt versions that read it from params.
                    order = _create_market_buy_budgeted(
                        self.ex,
                        f"{sym}/USDT", trade_usdt,
                        params={"clientOrderId": cid, "cost": trade_usdt},
                        before_submit=_checkpoint_entry_before_submit,
                        after_checkpoint=_require_current_submit_guard,
                        checkpoint_gate=checkpoint_gate,
                    )
                else:
                    # Kraken/etc: standard coin-amount semantics
                    order = _create_market_buy_budgeted(
                        self.ex,
                        f"{sym}/USDT", amount_coins,
                        params={"clientOrderId": cid},
                        before_submit=_checkpoint_entry_before_submit,
                        after_checkpoint=_require_current_submit_guard,
                        checkpoint_gate=checkpoint_gate,
                    )
                direct_submit_ack = True
            except _SpotBuyBudgetUnavailable as _budget_err:
                log_event(f"Buy {sym}: {_budget_err}", "WAIT")
                return None
            except _SpotBuyUnsubmittedCleanupPending:
                raise
            except Exception as _place_err:
                retry_checkpoint_cleanup = False
                # A placement exception does NOT prove the order never reached
                # the exchange  it may be a lost-response timeout AFTER a fill.
                # Reconcile by our stable clientOrderId first; only re-fire when
                # we can prove no order exists AND the failure was the exchange
                # rejecting the param itself (avoids a double-buy).
                try:
                    recovered = self._find_order_by_cid(
                        f"{sym}/USDT",
                        cid,
                        expected_amount=(
                            None if quote_first_buy else amount_coins
                        ),
                        max_quote_cost=(
                            trade_usdt if quote_first_buy else None
                        ),
                    )
                except Exception as _recovery_err:
                    raise SpotBuyOutcomeUnknown(cid) from _recovery_err
                if recovered is not None:
                    # An order carrying our clientOrderId EXISTS on the exchange
                    # (filled OR still resting)  adopt it; NEVER re-fire, that
                    # would double-buy. The fill guard below books only what
                    # actually filled. (Previously this required filled>0, so an
                    # accepted-but-not-yet-filled order fell through to a re-fire.)
                    order = recovered
                elif _client_order_id_parameter_rejected(_place_err):
                    # Param rejected  first call never placed an order; safe
                    # to retry once WITHOUT the clientOrderId param.
                    try:
                        _require_current_submit_guard()
                        if quote_first_buy:
                            order = _create_market_buy_budgeted(
                                self.ex,
                                f"{sym}/USDT",
                                trade_usdt,
                                params={"cost": trade_usdt},
                                before_submit=_checkpoint_entry_before_submit,
                                after_checkpoint=_require_current_submit_guard,
                            )
                        else:
                            order = _create_market_buy_budgeted(
                                self.ex,
                                f"{sym}/USDT",
                                amount_coins,
                                before_submit=_checkpoint_entry_before_submit,
                                after_checkpoint=_require_current_submit_guard,
                            )
                        direct_submit_ack = True
                        direct_ack_client_order_id = None
                    except _SpotBuyBudgetUnavailable as _budget_err:
                        log_event(f"Buy {sym}: {_budget_err}", "WAIT")
                        return None
                    except _SpotBuyUnsubmittedCleanupPending:
                        raise
                    except Exception as _fallback_err:
                        raise SpotBuyOutcomeUnknown(cid) from _fallback_err
                else:
                    # Unknown failure and no confirmable fill. Do NOT re-fire
                    # (double-buy risk). Skip; if an order DID land, the
                    # exchange-reconcile path will flag it as an orphan.
                    log_event(
                        f"Buy {sym}: placement failed ({_place_err}) and no "
                        f"order found for cid={cid}  skipping (no blind "
                        f"retry, to avoid a duplicate position)", "WARN")
                    raise SpotBuyOutcomeUnknown(cid) from _place_err

            if direct_submit_ack:
                from bot_utils.spot_exits import validate_spot_submit_ack

                try:
                    validate_spot_submit_ack(
                        order,
                        symbol_pair=f"{sym}/USDT",
                        client_order_id=direct_ack_client_order_id,
                        expected_amount=(
                            None if quote_first_buy else amount_coins
                        ),
                        expected_side="buy",
                        max_quote_cost=(
                            trade_usdt if quote_first_buy else None
                        ),
                    )
                except Exception as _ack_error:
                    if direct_ack_client_order_id:
                        try:
                            recovered = self._find_order_by_cid(
                                f"{sym}/USDT",
                                cid,
                                expected_amount=(
                                    None if quote_first_buy else amount_coins
                                ),
                                max_quote_cost=(
                                    trade_usdt if quote_first_buy else None
                                ),
                            )
                        except Exception as _recovery_err:
                            raise SpotBuyOutcomeUnknown(
                                cid
                            ) from _recovery_err
                        if recovered is not None:
                            order = recovered
                        else:
                            raise SpotBuyOutcomeUnknown(cid) from _ack_error
                    else:
                        raise SpotBuyOutcomeUnknown(cid) from _ack_error

            raw_order_status = (
                order.get("status") if isinstance(order, dict) else None
            )
            order_status = (
                raw_order_status.strip().lower().replace("-", "_")
                if isinstance(raw_order_status, str) else ""
            )
            if order_status in (
                "new",
                "open",
                "pending",
                "partially_filled",
                "partiallyfilled",
            ):
                raise SpotBuyOutcomeUnknown(cid)

            # Symmetric to the sell path's order_was_filled guard: never book an
            # unfilled buy as an open position. An accepted order with no
            # fill/cost data is MEXC's normal minimal response and DID execute
            # (treated as filled); a truly empty response (no id, no fill, no
            # cost) or an explicit rejection is a phantom  skip it so a later
            # sell can't loop on 30005 oversold. min_fill_ratio0 keeps real
            # partial fills (handled just below), rejecting only nothing-filled.
            from bot_utils.order_utils import order_was_filled
            if not order_was_filled(
                order,
                amount_coins,
                min_fill_ratio=1e-9,
                trust_terminal_status_with_bad_numbers=True,
            ):
                log_event(
                    f"Buy {sym}: order returned but NOT filled "
                    f"(order={order!r})  skipping, no position booked", "WARN")
                return None

            (
                resolved_gross_amount,
                resolved_fill_price,
                resolved_invested_usdt,
            ) = ScanMixin._spot_buy_fill_evidence(
                order,
                amount_coins,
                quote_first_buy=quote_first_buy,
                max_quote_cost=trade_usdt,
                expected_price=price,
            )
            from bot_utils.spot_exits import spot_buy_basis
            actual_basis = spot_buy_basis(order, quote_first=quote_first_buy, exchange=self.ex)
            basis_verified = actual_basis is not None
            if basis_verified:
                resolved_gross_amount, resolved_fill_price, resolved_invested_usdt = actual_basis
            provisional_written = False
            provisional_fill_price = resolved_fill_price
            if (not math.isfinite(provisional_fill_price)
                    or provisional_fill_price <= 0):
                provisional_fill_price = price
            provisional_amount = resolved_gross_amount
            try:
                from core.logger import _date as _utc_now_str_inner
                from bot_utils.trade_state import promote_position_generation

                provisional_invested_usdt = resolved_invested_usdt
                provisional_row = {
                    "buy": provisional_fill_price,
                    "highest": provisional_fill_price,
                    "lowest": provisional_fill_price,
                    "buy_time": _utc_now_str_inner(),
                    "invested_usdt": provisional_invested_usdt,
                    "amount": provisional_amount,
                    "original_amount": provisional_amount,
                    "partial_sold": False,
                    "be_active": False,
                    "break_even": False,
                    "initial_entry_fee": 0.0,
                    "fees_paid": 0.0,
                    "entry_id": entry_id,
                    "provisional": True,
                    "entry_price_unverified": not basis_verified,
                    "entry_fee_finalization_pending": True,
                    "spot_entry_client_order_id": cid,
                    "spot_entry_order_id": order_id_text_or_none(order.get("id")),
                    "spot_entry_requested_amount": amount_coins,
                    "spot_entry_quote_budget": trade_usdt,
                    "spot_entry_quote_first": quote_first_buy,
                    "spot_entry_observed_amount": ScanMixin._positive_float(order.get("filled")),
                }
                provisional_ok = promote_position_generation(
                    self.state,
                    sym,
                    provisional_row,
                    {"entry_id": entry_id},
                )
                if provisional_ok is None:
                    log_event(
                        f"Buy {sym}: provisional state was superseded by "
                        "another entry generation; no rollback was sent",
                        "ERROR",
                    )
                    return None
                provisional_written = provisional_ok is not False
                if provisional_ok is False:
                    log_event(
                        f"Buy {sym}: early provisional state-write returned "
                        f"False; final state write must recover before claim "
                        f"release",
                        "WARN")
            except Exception as _prov_e:
                log_event(
                    f"Buy {sym}: early provisional state-write failed "
                    f"({_prov_e})  relying on final write", "WARN")

            amount = resolved_gross_amount
            if (
                isinstance(order, dict)
                and order.get("filled") is not None
                and ScanMixin._finite_float(order.get("filled")) is None
            ):
                log_event(
                    f"Buy {sym}: filled amount malformed after accepted order; "
                    f"using resolved amount {amount:.8f} for tracking", "WARN")
            # detect partial fill
            if amount < amount_coins * 0.95:
                log_event(
                    f"Buy {sym}: PARTIAL FILL "
                    f"{amount:.6f}/{amount_coins:.6f} "
                    f"({100*amount/amount_coins:.1f}%)  using filled amount",
                    "WARN"
                )

            fill_price = resolved_fill_price

            # Record realized entry slippage so repeated bad fills trip
            # SAFE_MODE (no-op when fill_price<=0; handled by the screener-price
            # recovery just below).
            if basis_verified:
                self._record_entry_slippage(sym, expected_price=price,
                                            fill_price=fill_price)

            # fill_price validation
            if not math.isfinite(fill_price) or fill_price <= 0:
                # Rather than leave an orphan on the exchange, persist a
                # provisional state with the screener price as the entry
                # estimate so the monitor tracks the position from the next
                # tick (slight PnL-accounting drift, but never an untracked
                # position).
                log_event(
                    f"Buy {sym}: fill_price=0 returned by exchange  "
                    f"recovering by using screener price ({price:.6f}) "
                    f"as entry estimate so monitor tracks the position",
                    "WARN"
                )
                self._log_error(
                    f"recovered orphan candidate {sym}",
                    Exception(f"clientOrderId={cid}, order={order!r}")
                )
                fill_price = price

            invested_usdt = resolved_invested_usdt

            # Zombie protection  write a PROVISIONAL state row immediately
            # after the order returns, BEFORE the slow fee refetches (~1.8s). If
            # the bot is SIGKILLed in that window, the position would otherwise
            # be on the exchange with no state-tracking  no SL/TP  orphan.
            # Final fees + amount adjustment happen further down (the final
            # state.add corrects the provisional values).
            try:
                from core.logger import _date as _utc_now_str_inner
                if not provisional_written:
                    from bot_utils.trade_state import (
                        promote_position_generation,
                    )

                    provisional_row = {
                        "buy": fill_price,
                        "highest": fill_price,
                        "lowest": fill_price,
                        "buy_time": _utc_now_str_inner(),
                        "invested_usdt": invested_usdt,
                        "amount": amount,
                        "original_amount": amount,
                        "partial_sold": False,
                        "be_active": False,
                        "break_even": False,
                        "initial_entry_fee": 0.0,
                        "fees_paid": 0.0,
                        "entry_id": entry_id,
                        "provisional": True,
                    }
                    provisional_ok = promote_position_generation(
                        self.state,
                        sym,
                        provisional_row,
                        {"entry_id": entry_id},
                    )
                    if provisional_ok is None:
                        log_event(
                            f"Buy {sym}: provisional state retry was "
                            "superseded by another entry generation; no "
                            "rollback was sent",
                            "ERROR",
                        )
                        return None
                    if provisional_ok is False:
                        log_event(
                            f"Buy {sym}: provisional state-write returned "
                            f"False; final state write must recover before "
                            f"claim release",
                            "WARN")
            except Exception as _prov_e:
                # State write failure is non-fatal here  the final state.add
                # below will retry. We just log.
                log_event(
                    f"Buy {sym}: provisional state-write failed "
                    f"({_prov_e})  relying on final write", "INFO"
                )

            # Entry fee. Once a live buy has filled, fee extraction must not
            # turn the whole entry into "failed"; otherwise the provisional
            # state remains rough and the final net amount is never written.
            try:
                from trading.fee_utils import extract_or_estimate_with_refetch
                entry_fee = extract_or_estimate_with_refetch(
                    self.ex, order, f"{sym}/USDT", fill_price,
                    base_override=sym
                )
            except Exception as fee_exc:
                try:
                    from bot_utils.order_utils import extract_order_fee as _eof
                    entry_fee = _eof(order)
                except Exception:
                    entry_fee = max(0.0, amount * fill_price * 0.001)
                log_event(
                    f"Buy {sym}: entry-fee lookup failed "
                    f"({type(fee_exc).__name__}); using fallback fee "
                    f"{entry_fee:.6f} USDT",
                    "WARN",
                )

            # Async-aware base-fee resolution: the fee-in-base may not be
            # settled in the initial order response (200-500ms async delay on
            # Bitget/Binance). If unaccounted, the recorded amount would exceed
            # the real wallet balance and the later sell would hit
            # InsufficientBalance. This helper refetches up to 3 and falls back
            # to a taker-rate estimate.
            gross_amount = amount
            try:
                from bot_utils.spot_fee_settle import extract_or_estimate_base_fee
                base_fee = extract_or_estimate_base_fee(
                    self.ex, order, f"{sym}/USDT", sym,
                    max_attempts=3,
                    retry_delay=0.3,
                    fallback_filled=gross_amount,
                    log_event=log_event,
                    shutdown_event=getattr(self, "_shutdown_event", None),
                )
            except Exception as base_fee_exc:
                base_fee = max(0.0, gross_amount * 0.001)
                try:
                    from bot_utils.spot_fee_settle import SPOT_DEFAULT_TAKER_FEE
                    base_fee = max(0.0, gross_amount * SPOT_DEFAULT_TAKER_FEE)
                except Exception:
                    pass
                log_event(
                    f"Buy {sym}: base-fee lookup failed "
                    f"({type(base_fee_exc).__name__}); using fallback "
                    f"{base_fee:.8f} {sym} so the entry is still tracked",
                    "WARN",
                )
            try:
                raw_base_fee = base_fee
                if isinstance(raw_base_fee, bool):
                    raise ValueError("boolean base fee")
                base_fee = float(raw_base_fee)
                max_plausible_base_fee = gross_amount * 0.05
                if (not math.isfinite(base_fee)
                        or base_fee < 0.0
                        or base_fee > max_plausible_base_fee):
                    raise ValueError("invalid base fee")
            except (TypeError, ValueError, OverflowError):
                try:
                    from bot_utils.spot_fee_settle import SPOT_DEFAULT_TAKER_FEE
                    fee_rate = float(SPOT_DEFAULT_TAKER_FEE)
                except Exception:
                    fee_rate = 0.001
                if not math.isfinite(fee_rate) or fee_rate < 0.0 or fee_rate >= 1.0:
                    fee_rate = 0.001
                base_fee = max(0.0, gross_amount * fee_rate)
                log_event(
                    f"Buy {sym}: base-fee lookup returned invalid "
                    f"{raw_base_fee!r}; using fallback {base_fee:.8f} {sym}",
                    "WARN",
                )
            if base_fee > 0:
                amount = max(0.0, amount - base_fee)

            entry_result = _SpotBuyResult(
                (amount, fill_price, gross_amount, invested_usdt, entry_fee),
                basis_verified=basis_verified,
            )
            finish_original_spot_entry_order(
                self, entry_capture_pending, result=entry_result, order=order, base_fee=base_fee,
            )
            return entry_result

        except SpotBuyOutcomeUnknown:
            raise
        except Exception as e:
            log_event(f"Buy order {sym} failed: {e}", "WARN")
            return None
    _SIM_TCA_PENDING_FIELD = "sim_tca_pending_v1"

    def _new_simulated_entry_tca_pending(
        self,
        *,
        entry_id: str,
        symbol: str,
        amount: float,
        fill_price: float,
        fee_rate: float,
        notional_usdt: float,
    ) -> dict:
        """Build the bounded evidence WAL stored with the final SIM position."""
        from core.clock import utc_now_str

        return {
            "version": 1,
            "entry_id": str(entry_id),
            "bot_name": str(self.BOT_NAME).upper(),
            "symbol": str(symbol),
            "side": "buy",
            "amount": float(amount),
            "fill_price": float(fill_price),
            "fee_rate": float(fee_rate),
            "notional_usdt": float(notional_usdt),
            "filled_at": utc_now_str(),
        }

    def _finalize_simulated_entry_tca(
        self,
        sym: str,
        pending: dict,
        *,
        restart_recovery: bool = False,
    ) -> bool:
        """Persist post-state SIM evidence; retain the WAL until it is durable."""
        context = f"{self.BOT_NAME} {sym} SIM TCA durable finalize"
        try:
            if not isinstance(pending, dict) or pending.get("version") != 1:
                raise ValueError("invalid SIM TCA pending schema")
            row = self.state.get(sym)
            if (
                not isinstance(row, dict)
                or row.get("entry_id") != pending.get("entry_id")
                or row.get(self._SIM_TCA_PENDING_FIELD) != pending
                or pending.get("bot_name") != str(self.BOT_NAME).upper()
                or pending.get("symbol") != f"{sym}/USDT"
                or pending.get("side") != "buy"
            ):
                raise ValueError("SIM TCA pending evidence conflicts with state")

            from core.database import has_durable_simulated_entry_tca

            evidence_durable = has_durable_simulated_entry_tca(
                pending["entry_id"], pending["bot_name"]
            )
            if not evidence_durable and restart_recovery:
                from core.database import (
                    persist_simulated_entry_tca_unavailable_bundle,
                )

                persist_simulated_entry_tca_unavailable_bundle(
                    pending["entry_id"],
                    bot_name=pending["bot_name"],
                    symbol=pending["symbol"],
                    side=pending["side"],
                    reference_price=pending["fill_price"],
                    measured_at=pending["filled_at"],
                    reason="restart_recovery_without_arrival_book",
                    error_type="ArrivalBookNotRecoverable",
                )
            elif not evidence_durable:
                from trading.candidate_microstructure import (
                    capture_simulated_entry_tca,
                )

                capture_simulated_entry_tca(
                    exchange=self.ex,
                    entry_id=pending["entry_id"],
                    bot_name=pending["bot_name"],
                    mode="SIM",
                    symbol=pending["symbol"],
                    side=pending["side"],
                    amount=pending["amount"],
                    fill_price=pending["fill_price"],
                    fee_rate=pending["fee_rate"],
                    notional_usdt=pending["notional_usdt"],
                    filled_at=pending["filled_at"],
                    depth_levels=int(self.C("TCA_DEPTH_LEVELS", 20)),
                )

            if not has_durable_simulated_entry_tca(
                pending["entry_id"], pending["bot_name"]
            ):
                raise RuntimeError("SIM TCA evidence is not durable")
            latest = self.state.get(sym)
            if (
                not isinstance(latest, dict)
                or latest.get("entry_id") != pending["entry_id"]
                or latest.get(self._SIM_TCA_PENDING_FIELD) != pending
            ):
                raise RuntimeError("SIM TCA state changed before WAL clear")
            from bot_utils.trade_state import (
                same_position_generation,
                update_many_if_current,
            )

            clear_fields = {self._SIM_TCA_PENDING_FIELD: None}
            cleared = update_many_if_current(
                self.state, sym, clear_fields, latest,
            )
            if cleared is not None and cleared is not True:
                raise RuntimeError("SIM TCA WAL clear was not durable")
            current = self.state.get(sym)
            if not (
                isinstance(current, dict)
                and (
                    same_position_generation(current, latest)
                    or current == {**latest, **clear_fields}
                )
                and current.get(self._SIM_TCA_PENDING_FIELD) is None
            ):
                raise RuntimeError("SIM TCA WAL clear was not durable")
            return True
        except Exception as exc:
            silent_log(context, exc)
            return False

    def _recover_simulated_entry_tca_pending(self) -> int:
        """Close restart-surviving SIM evidence WALs without false book data."""
        if not self.simulation:
            return 0
        recovered = 0
        for sym, row in self.state.get_all().items():
            pending = (
                row.get(self._SIM_TCA_PENDING_FIELD)
                if isinstance(row, dict)
                else None
            )
            if isinstance(pending, dict) and self._finalize_simulated_entry_tca(
                sym, pending, restart_recovery=True
            ):
                recovered += 1
        return recovered
