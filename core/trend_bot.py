"""
core/trend_bot.py  Majors trend-following bot (the repurposed "Trend" slot).

Design: reuse the whole SpotBot lifecycle (state, SIM accounting, killswitch,
shutdown, reconcile, UI state) and ONLY swap the two decision loops:

  SCAN loop  buy each major that has turned IN-trend and isn't held
  MONITOR loop sell each held major that has fallen OUT of trend, + a simple
                  daily-loss killswitch

Both decisions come from trading.trend_signal (pure, unit-tested). The buy path
reuses ScanMixin._place_buy_order; the sell path reuses
ExitsMixin._execute_full_exit  so order placement, fills, fees, PnL, SIM and
state removal are exactly the proven spot machinery.

Trend signals use TREND_CHECK_HOURS (default 12h). Recovery, the disaster
brake and daily-loss protection run on the existing fast monitor cadence.
"""
from __future__ import annotations

import math
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event
import time as _time
from typing import Optional, Tuple, Dict, List

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.order_utils import explicit_trade_symbol_matches
from core.spot_bot import SpotBot
from bot_utils.safe_numeric import (
    parse_ohlcv_closes,
    safe_daily_loss_limit,
    safe_positive_float,
    safe_stop_loss_pct,
)
from trading.trend_signal import (is_in_trend, params_from_cfg, TrendParams,
                                   has_full_history, bars_required)
from trading.vol_target import (realized_vol, vol_target_multiplier,
                                basket_median_vol)


class _TrendDailyWork:
    def __init__(self, executor: ThreadPoolExecutor):
        self.executor = executor
        self.future: Future | None = None
        self.last_attempt: float | None = None
        self.last_completed: float | None = None


class TrendBot(SpotBot):
    """Long/flat ensemble trend-following over a fixed basket of majors."""

    # Purely mechanical strategy  no news, no LLM. USES_LLM=False makes
    # run() skip the eager news-module import entirely (see SpotBot.run).
    USES_LLM = False

    DAILY_CACHE_TTL_SEC = 3600        # re-fetch daily candles at most hourly

    #  Config helpers 

    def _trend_universe(self) -> List[str]:
        raw = str(self.C("TREND_UNIVERSE", "BTC,ETH,BNB,XRP,SOL"))
        symbols = (s.strip().upper() for s in raw.split(","))
        return list(dict.fromkeys(symbol for symbol in symbols if symbol))

    def _trend_params(self) -> TrendParams:
        return params_from_cfg(self.C)

    def _check_interval_sec(self) -> int:
        try:
            hours = float(self.C("TREND_CHECK_HOURS", 12))
        except (TypeError, ValueError, OverflowError):
            hours = 12.0
        if (
            not math.isfinite(hours)
            or not hours.is_integer()
            or not 1.0 <= hours <= 24.0
        ):
            hours = 12.0
        return int(hours) * 3600

    def _monitor_interval_sec(self) -> int:
        # Match Spot's existing runtime scheduler bounds; strategy candle
        # cadence remains independently controlled by TREND_CHECK_HOURS.
        try:
            raw = self.C("MONITOR_INTERVAL", self.DEFAULT_MONITOR_INTERVAL)
            if isinstance(raw, bool):
                return self.DEFAULT_MONITOR_INTERVAL
            interval = float(raw)
            if math.isfinite(interval) and interval.is_integer() and 5 <= interval <= 600:
                return int(interval)
        except Exception:
            pass
        return self.DEFAULT_MONITOR_INTERVAL

    def _is_in_cooldown(self, sym: str) -> bool:
        try:
            from trading.cooldown_utils import check_in_cooldown
            return check_in_cooldown(getattr(self, "cool", None), sym)
        except Exception:
            return True

    def _place_buy_order_with_runtime_guard(self, sym, row, trade_usdt, *, entry_id):
        # The order engine invokes this guard at its actual submit boundary,
        # after quote/admission work may have raced a freshly completed stop.
        missing = object()
        previous = getattr(self, "_active_entry_pre_submit_guard", missing)
        self._active_entry_pre_submit_guard = lambda: (
            self._entry_pre_submit_allowed() is True
            and self._is_in_cooldown(sym) is False
        )
        try:
            return self._place_buy_order(sym, row, trade_usdt, entry_id=entry_id)
        finally:
            if previous is missing:
                try:
                    del self._active_entry_pre_submit_guard
                except AttributeError:
                    pass
            else:
                self._active_entry_pre_submit_guard = previous

    #  Market data 

    def _get_daily_closes(self, sym: str, need: int) -> List[float]:
        """Daily closes for `sym`, cached ~1h (signal only moves on new bars)."""
        from trading.spot_upstream_capture import begin_trend_daily,remember_daily_hit,remember_daily_return,observe_public_call
        upstream_daily=begin_trend_daily(self,sym,need)
        cache_now = _time.monotonic()
        cache = getattr(self, "_dc_cache", None)
        if cache is None:
            cache = self._dc_cache = {}
        ent = cache.get(sym)
        cache_age = cache_now - ent[0] if ent else None
        if (
            ent
            and len(ent) == 3
            and cache_age is not None
            and 0 <= cache_age < self.DAILY_CACHE_TTL_SEC
            and len(ent[1]) >= need
        ):
            try:
                from core.clock import now_ms as _clock_now_ms
                current_bucket = int(_clock_now_ms()) // 86_400_000
            except Exception as exc:
                self._log_error(f"trend cached candle clock {sym}", exc)
                return []
            # The latest completed daily candle changes at UTC midnight even
            # when this process's monotonic cache TTL has not expired yet.
            if ent[2] == current_bucket:
                remember_daily_hit(upstream_daily,self,ent)
                return ent[1]
        try:
            reservation = try_consume_api_call(
                "trend_fetch_ohlcv",
                return_reservation=True,
            )
            if not reservation:
                return []
        except Exception:
            return []
        try:
            try:
                with observe_public_call(upstream_daily,self.ex,"fetch_ohlcv") as upstream_call:
                    bars = self.ex.fetch_ohlcv(
                        f"{sym}/USDT", "1d", limit=need + 6
                    )
                if not isinstance(bars, list):
                    raise TypeError("trend OHLCV returned no candle list")
                if any(
                    not isinstance(bar, (list, tuple)) or len(bar) < 5
                    for bar in bars
                ):
                    raise TypeError("trend OHLCV returned a malformed candle row")
            except Exception:
                if isinstance(reservation, ApiCallReservation):
                    try:
                        record_api_error("trend_fetch_ohlcv", reservation)
                    except Exception:
                        pass
                raise
            # Drop the still-FORMING current-day candle so the signal is based
            # on COMPLETED daily closes  exactly like the validated backtest
            # (which acted on closed candles). Without this the live bot reacts
            # to an intraday partial close and whipsaws more than tested.
            try:
                from core.clock import now_ms as _clock_now_ms
                current_time_ms = int(_clock_now_ms())
            except Exception as exc:
                raise RuntimeError(
                    "exchange clock unavailable for closed-candle gate"
                ) from exc
            closes = parse_ohlcv_closes(
                bars,
                expected_interval_ms=86_400_000,
                now_ms=current_time_ms,
            )
            if closes is None:
                if isinstance(reservation, ApiCallReservation):
                    try:
                        record_api_error("trend_fetch_ohlcv", reservation)
                    except Exception:
                        pass
                raise ValueError("invalid OHLCV close snapshot")
        except Exception as e:
            self._log_error(f"trend fetch_ohlcv {sym}", e)
            return []
        cache[sym] = (cache_now, closes, current_time_ms // 86_400_000)
        remember_daily_return(upstream_daily,self,cache[sym],bars,closes,current_time_ms,upstream_call)
        return closes

    def _current_price(self, sym: str) -> float:
        try:
            reservation = try_consume_api_call(
                "trend_fetch_ticker",
                return_reservation=True,
            )
            if not reservation:
                return 0.0
        except Exception:
            return 0.0
        try:
            try:
                symbol = f"{sym}/USDT"
                t = self.ex.fetch_ticker(symbol)
                if not explicit_trade_symbol_matches(t, symbol):
                    raise ValueError(
                        "trend ticker returned a symbol mismatch"
                    )
                price = safe_positive_float(t.get("last"), 0.0)
                if price <= 0:
                    price = safe_positive_float(t.get("close"), 0.0)
                if price <= 0:
                    raise ValueError(
                        "trend ticker returned no positive price"
                    )
            except Exception:
                if isinstance(reservation, ApiCallReservation):
                    try:
                        record_api_error("trend_fetch_ticker", reservation)
                    except Exception:
                        pass
                raise
            return price
        except Exception:
            return 0.0

    def _handle_exit_recovery_gate(self, sym: str, d: dict) -> bool:
        """Handle pending accounting/conflict state before TREND exits."""
        if d.get("accounting_pending_partials") and (
                d.get("accounting_pending") or d.get("accounting_already_booked")):
            self._retry_pending_partial_accounting(sym, d)
            fresh = self.state.get(sym)
            from bot_utils.trade_state import same_position_generation
            if not isinstance(fresh, dict) or not same_position_generation(fresh, d):
                return True
            d = fresh
        from bot_utils.spot_exits import (
            service_spot_entry_basis, spot_entry_close_amount, has_pending_spot_exit_for_other_leg,
        )
        if not service_spot_entry_basis(self, sym, d):
            from bot_utils.trade_state import same_position_generation
            fresh = self.state.get(sym)
            if (not isinstance(fresh, dict) or not same_position_generation(fresh, d)
                    or fresh.get("entry_price_unverified") is not True
                    or fresh.get("verified_flat_pending_accounting")
                    or fresh.get("accounting_pending") or fresh.get("accounting_pending_partials")
                    or fresh.get("entry_basis_pending_closes")
                    or has_pending_spot_exit_for_other_leg(fresh, "entry")
                    or spot_entry_close_amount(fresh) <= 0):
                return True
            snapshot = dict(fresh)
            d.clear()
            d.update(snapshot)
        if d.get("accounting_already_booked"):
            from core.spot_bot_exits import ExitsMixin
            ExitsMixin._cleanup_accounted_close_state(self, sym, d)
            return True
        if d.get("accounting_pending"):
            from core.spot_bot_reconcile import (
                _defer_spot_accounting_retry,
                _record_spot_offline_close,
                _spot_accounting_retry_due,
            )
            if not _spot_accounting_retry_due(d):
                return True
            try:
                if _record_spot_offline_close(self, sym, d):
                    booked = dict(d)
                    booked.update({
                        "accounting_already_booked": True,
                        "accounting_booked_sell_time": (
                            d.get("accounting_pending_sell_time")),
                        "accounting_booked_exchange_order_id": (
                            d.get("accounting_pending_exchange_order_id")),
                        "accounting_booked_reason": (
                            d.get("accounting_pending_reason")
                            or "Trend offline close"),
                    })
                    from core.spot_bot_exits import ExitsMixin
                    ExitsMixin._cleanup_accounted_close_state(self, sym, booked)
                else:
                    _defer_spot_accounting_retry(self, sym, d)
            except Exception as exc:
                self._log_error(f"trend pending accounting retry {sym}", exc)
                _defer_spot_accounting_retry(self, sym, d)
            return True
        if d.get("verified_flat_pending_accounting") is True:
            return True
        if d.get("claim_conflict"):
            try:
                from core.logger import log_event
                warned = getattr(self, "_claim_conflict_warned", set())
                if sym not in warned:
                    log_event(
                        f"[{self.BOT_NAME}] {sym}: registry claim conflict - "
                        f"monitor skipped fail-closed; run claim/state repair",
                        "ERROR",
                    )
                    warned.add(sym)
                    self._claim_conflict_warned = warned
            except Exception:
                pass
            return True
        self._retry_pending_partial_accounting(sym, d)
        d_live = self.state.get(sym) or d
        if not d_live.get("accounting_pending_partials"):
            return False
        from bot_utils.trade_state import partial_accounting_allows_protection
        return not partial_accounting_allows_protection(
            self.state, sym, d_live, bot_name=self.BOT_NAME,
            mode_is_sim=self.simulation, is_futures=False,
        )

    def _evaluate(self, sym: str, held: bool,
                  p: Optional[TrendParams] = None) -> Tuple[bool, int, Dict[str, bool]]:
        """Return (in_trend, votes, detail). On insufficient data, do NOT act:
        keep a held position held and a flat coin flat."""
        if p is None:
            p = self._trend_params()
        need = bars_required(p)
        closes = self._get_daily_closes(sym, need)
        if not has_full_history(closes, p):
            self._warn_short_history(sym, len(closes), need)
            return held, 0, {}
        from trading.spot_upstream_capture import begin_trend_computation,record_trend_signal
        upstream_signal=begin_trend_computation(self,'signal')
        _trend_result=is_in_trend(closes,p,currently_held=held)
        record_trend_signal(upstream_signal,self,sym,closes,p,held,_trend_result)
        return _trend_result

    def _warn_short_history(self, sym: str, got: int, need: int) -> None:
        from core.logger import log_event
        seen = getattr(self, "_short_hist_warned", None)
        if seen is None:
            seen = self._short_hist_warned = set()
        if sym in seen:
            return
        seen.add(sym)
        log_event(f"Trend {sym}: insufficient daily history "
                  f"({got}/{need} closed bars); symbol skipped", "INFO")

    #  SCAN loop: enter coins that turned in-trend 

    def _scan_loop(self):
        from core.logger import log_event
        interval = self._check_interval_sec()
        log_event(f"Trend scan-loop started (every {interval/3600:.1f}h)", "INFO")
        while not self._shutdown_event.is_set():
            interval = self._check_interval_sec()
            try:
                from trading.original_trend_worker_capture import invoke_original_trend_worker_entry
                invoke_original_trend_worker_entry(self, self._trend_buy_pass)
            except Exception as e:
                log_event(f"Trend scan error: {e}", "WARN")
                self._log_error("trend scan", e)
            if self._shutdown_event.wait(timeout=interval):
                return

    def _trend_buy_pass(self):
        from core.logger import log_event, log_struct
        if not self._entry_integrity_allowed():
            return
        if self.safe_mode is not None and self.safe_mode.is_active():
            return
        try:
            from trading.risk_manager import is_bot_paused
            paused, why = is_bot_paused(
                self.BOT_NAME, exchange=self.ex, simulation=self.simulation)
        except Exception as e:
            log_event(f"Trend pause check failed ({type(e).__name__}) - "
                      f"blocking new entries", "WARN")
            self._log_error("trend pause check", e)
            return
        if paused:
            log_event(f"Trend paused: {why}", "WAIT")
            return
        p = self._trend_params()
        size = float(self.C("POSITION_SIZE", 20.0))
        try:
            max_trades = int(float(self.C("MAX_OPEN_TRADES", 5)))
        except (TypeError, ValueError):
            max_trades = 5

        # Inverse-vol sizing (opt-in): scale each coin's size by the basket's
        # median vol / its own  calm coins bigger, wild coins smaller, total
        # ~unchanged. Vols come from the daily closes already cached for the
        # signal, so no extra fetches.
        vt_on = str(self.C("TREND_VOL_TARGET", 0)).strip().lower() in (
            "1", "true", "yes", "on")
        universe = self._trend_universe()
        vols, med = {}, None
        if vt_on:
            _lb = int(float(self.C("TREND_VOL_TARGET_LOOKBACK", 30)))
            _need = max(bars_required(p), _lb + 1)
            for _s in universe:
                from trading.spot_upstream_capture import begin_trend_computation,record_trend_vol,record_trend_basket
                _vol_closes=self._get_daily_closes(_s,_need)
                upstream_vol=begin_trend_computation(self,'vol')
                _v=realized_vol(_vol_closes,_lb)
                record_trend_vol(upstream_vol,self,_s,_vol_closes,_lb,_v)
                if _v:
                    vols[_s] = _v
            from trading.spot_upstream_capture import begin_trend_computation,record_trend_basket
            upstream_basket=begin_trend_computation(self,'basket')
            med = basket_median_vol(list(vols.values()))
            record_trend_basket(upstream_basket,self,universe,vols,med)
            if med is None:
                seen = getattr(self, "_vol_target_warned", False)
                if not seen:
                    self._vol_target_warned = True
                    log_event("Trend vol-targeting unavailable "
                              "(insufficient volatility history); using flat "
                              "position size", "INFO")

        free = None
        if not self.simulation:
            try:
                from bot_utils import safe_fetch_balance_usdt
                free = safe_fetch_balance_usdt(self.ex)
            except Exception:
                free = None
            if free is None:
                log_event(
                    "Trend live balance unavailable - blocking buy-side "
                    "fail-closed",
                    "WAIT",
                )
                return

        opened = 0
        parts = []                                        # per-coin vote summary
        regime_refresh_attempted = False
        try:
            size_cap = float(self.C("POSITION_SIZE_MAX", 0.0) or 0.0)
        except (TypeError, ValueError, OverflowError):
            size_cap = 0.0
        for sym in universe:
            if self._shutdown_event.is_set():
                return
            if self._is_in_cooldown(sym):
                parts.append(f"{sym} cooldown")
                continue
            held = self.state.has(sym)
            in_trend, votes, detail = self._evaluate(sym, held=held, p=p)
            # Leeres detail = _evaluate hat den Insufficient-Data-Guard getroffen
            # (zu wenige Kerzen) und sich enthalten  NICHT dasselbe wie ein
            # echtes 0/3 "kein Aufwrtstrend". Als 'n/a' ausweisen, damit eine
            # Datenlcke nicht wie ein klares No-Trend aussieht.
            vote_str = "n/a" if not detail else f"{votes}/3"
            parts.append(f"{sym} {vote_str}" + ("(held)" if held else ""))
            if held:
                continue                                  # already long this coin
            if not in_trend:
                continue  # not in an uptrend  stay flat
            # COEXISTENCE: skip a coin another bot on this account already holds.
            try:
                from core.database import is_claimed_by_other
                if is_claimed_by_other(sym, self.BOT_NAME, is_futures=False):
                    continue
            except Exception as exc:
                log_event(
                    f"Trend entry scan aborted: claim registry unavailable "
                    f"({type(exc).__name__})",
                    "WARN",
                )
                return
            if self.state.count() >= max_trades:
                continue                                  # at Max Open Trades
            coin_size = size * (vol_target_multiplier(vols.get(sym), med)
                                if vt_on else 1.0)
            if size_cap > 0:
                coin_size = min(coin_size, size_cap)
            if not self.simulation and free is not None and free < coin_size:
                log_event(f"Trend: skip {sym}  need {coin_size:.0f} USDT, "
                          f"have {free:.0f}", "INFO")
                continue
            price = self._current_price(sym)
            if price <= 0:
                continue
            try:
                paused, why = is_bot_paused(
                    self.BOT_NAME,
                    exchange=self.ex,
                    simulation=self.simulation,
                )
            except Exception as e:
                log_event(f"Trend pause recheck failed ({type(e).__name__}) - "
                          f"blocking new entries", "WARN")
                self._log_error("trend pause recheck", e)
                return
            if paused:
                log_event(f"Trend paused before {sym}: {why}", "WAIT")
                return
            # Defense-in-depth: re-check we still don't hold this coin right
            # before committing capital  closes any has()->add() window.
            if self.state.has(sym):
                continue
            from trading.entry_lifecycle import (emit_entry_lifecycle,
                                                 new_entry_id)

            entry_mode = "SIM" if self.simulation else "LIVE"
            entry_id = new_entry_id(
                bot=self.BOT_NAME,
                symbol=sym,
                mode=entry_mode,
                direction="BUY",
            )
            from trading.expectancy_telemetry import expectancy_feature_value
            from trading.original_spot_runtime_capture import (
                begin_original_spot_features,finish_original_spot_features,invoke_original_spot_admission,
            )
            spot_feature_pending=begin_original_spot_features(self,entry_id=entry_id,symbol=f"{sym}/USDT",
                raw_features={"trend_votes":votes,"realized_vol":vols.get(sym)},
                producer_inputs={"vol_target_enabled":vt_on,"basket_median_vol":med})
            from trading.spot_upstream_capture import begin_trend_computation,record_trend_size
            upstream_size=begin_trend_computation(self,'size')
            raw_size_multiplier=(vol_target_multiplier(vols.get(sym),med) if vt_on else 1.0)
            record_trend_size(upstream_size,self,sym,vt_on,vols.get(sym),med,raw_size_multiplier)

            expectancy_features = {
                "trend_votes": expectancy_feature_value(votes),
                "realized_vol": expectancy_feature_value(vols.get(sym)),
                "size_multiplier": float(raw_size_multiplier),
            }
            spot_feature_observation=finish_original_spot_features(self,spot_feature_pending,
                features=expectancy_features,raw_size_multiplier=raw_size_multiplier)
            if not regime_refresh_attempted:
                regime_refresh_attempted = True
                try:
                    # TREND scans only about twice per day and otherwise never
                    # calls the shared regime reader.  Refresh once immediately
                    # before the first Candidate so the atomic Candidate bundle
                    # can bind fresh evidence.  The result is telemetry only:
                    # it must not alter this strategy's signal or entry outcome.
                    from trading.market_filters import get_market_regime

                    get_market_regime(self.ex)
                except Exception as exc:
                    self._log_error("trend candidate regime refresh", exc)
            from trading.expectancy_telemetry import emit_expectancy_candidate

            emit_expectancy_candidate(
                bot=self.BOT_NAME,
                entry_id=entry_id,
                symbol=sym,
                mode=entry_mode,
                direction="LONG",
                features=expectancy_features,
            )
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
                    continue
                with entry_model_decision_scope(model_context):
                    admission = invoke_original_spot_admission(self,spot_feature_observation,evaluate_entry_admission,
                        exchange=self.ex,
                        intent_id=entry_id,
                        bot_name=self.BOT_NAME,
                        symbol=f"{sym}/USDT",
                        side="LONG",
                        requested_notional=coin_size,
                        portfolio_mode=portfolio_mode,
                        expectancy_mode=expectancy_mode,
                        account_type="spot",
                        features=expectancy_features,
                        limits=portfolio_limits_from_config(
                            self.C, max_net_default=100.0,
                            max_beta_default=100.0,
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
                    continue
                if not admission.allowed:
                    emit_entry_lifecycle(
                        entry_id,
                        bot=self.BOT_NAME,
                        symbol=sym,
                        stage="blocked",
                        mode=entry_mode,
                        reason="entry_admission",
                    )
                    continue

            if self.simulation and getattr(getattr(self,'_entry_model_pin_session',None),'source',None)=='active':
                # Explicit DEV research only; no simulated trade/risk outcome is replaced.
                try:
                    from trading.entry_model_pin import evaluate_original_spot_sim_shadow_entry
                    sim_model_context=evaluate_original_spot_sim_shadow_entry(self,entry_id=entry_id,
                        symbol=f'{sym}/USDT',features=expectancy_features)
                except Exception as sim_model_error:
                    try:self._log_error('SIM entry model research',sim_model_error)
                    except Exception:pass
            if self._is_in_cooldown(sym):
                emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                                     stage="blocked", mode=entry_mode,
                                     reason="cooldown_recheck")
                continue
            if not self.simulation:
                from core.database import claim_symbol_for_entry
                if not claim_symbol_for_entry(
                    self.BOT_NAME,
                    sym,
                    "SPOT",
                    intent_id=entry_id,
                    notional_usdt=coin_size,
                    mode=entry_mode,
                    reservation_ceiling_usdt=(
                        admission.portfolio.reservation_ceiling_usdt
                        if portfolio_mode == "enforce" else None
                    ),
                ):
                    from core.logger import log_event as _lev
                    _lev(f"Trend: {sym} claimed by another bot  skip "
                         f"(coexistence)", "WAIT")
                    emit_entry_lifecycle(
                        entry_id,
                        bot=self.BOT_NAME,
                        symbol=sym,
                        stage="blocked",
                        mode=entry_mode,
                        reason="claim_conflict",
                    )
                    continue
            _trend_claimed = not self.simulation
            from core.spot_bot_scan import SpotBuyOutcomeUnknown, _note_spot_order_unknown

            blocked_by_cooldown = False
            try:
                if self._is_in_cooldown(sym):
                    blocked_by_cooldown = True
                    entry = None
                    emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                                         stage="blocked", mode=entry_mode,
                                         reason="cooldown_recheck")
                else:
                    emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                                         stage="order_attempt", mode=entry_mode)
                    entry = self._place_buy_order_with_runtime_guard(
                        sym, {"price": price}, coin_size, entry_id=entry_id,
                    )
            except SpotBuyOutcomeUnknown as _buy_exc:
                self._mark_spot_entry_recovery_pending(_buy_exc.client_order_id)
                emit_entry_lifecycle(
                    entry_id,
                    bot=self.BOT_NAME,
                    symbol=sym,
                    stage="order_unknown",
                    mode=entry_mode,
                    reason=type(_buy_exc).__name__,
                )
                _note_spot_order_unknown(self, sym, _buy_exc)
                raise
            except Exception as _buy_exc:
                emit_entry_lifecycle(
                    entry_id,
                    bot=self.BOT_NAME,
                    symbol=sym,
                    stage="order_failed",
                    mode=entry_mode,
                    reason=type(_buy_exc).__name__,
                )
                clean_failure = not self.state.has(sym)
                released = not _trend_claimed
                if _trend_claimed:
                    released = self._release_entry_claim_if_untracked(
                        sym,
                        entry_id=entry_id,
                    )
                    if released:
                        from core.database import release_portfolio_reservation

                        try:
                            release_portfolio_reservation(entry_id)
                        except Exception as reservation_exc:
                            released = False
                            self._report_failed_reservation_release(
                                sym, reservation_exc
                            )
                if clean_failure and released:
                    log_event(
                        f"Trend entry {sym} failed "
                        f"({type(_buy_exc).__name__}); continuing candidate scan",
                        "WARN",
                    )
                    self._log_error(f"trend entry {sym}", _buy_exc)
                    continue
                # A provisional row or unreleased ownership means the failure
                # is no longer clean. Abort the pass so no later entry can race
                # unresolved post-submit recovery.
                raise
            if entry is None:
                if not blocked_by_cooldown:
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=sym,
                        stage="order_failed", mode=entry_mode,
                        reason="no_verified_fill",
                    )
                if _trend_claimed:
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
                continue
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
            state_ok = self._add_trend_state(
                sym, fill_price, amount, gross_amount, invested_usdt,
                entry_fee, votes, entry_id,
                sim_tca_pending=sim_tca_pending,
                basis_verified=getattr(entry, "basis_verified", True),
            )
            if state_ok is None:
                log_event(
                    f"Trend BUY {sym}: final state promotion was superseded "
                    "by another entry generation; no rollback was sent",
                    "ERROR",
                )
                continue
            if state_ok is True and not getattr(entry, "basis_verified", True):
                self._mark_spot_entry_recovery_pending("unverified-buy-basis")
                emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=sym,
                                     stage="order_unknown", mode=entry_mode,
                                     reason="entry_basis_unverified")
                raise SpotBuyOutcomeUnknown("unverified-buy-basis")
            if state_ok is False:
                emit_entry_lifecycle(
                    entry_id,
                    bot=self.BOT_NAME,
                    symbol=sym,
                    stage="state_failed",
                    mode=entry_mode,
                    reason="post_fill_state_write",
                )
            if state_ok is False and not getattr(entry, "basis_verified", True):
                self._mark_spot_entry_recovery_pending("unverified-buy-basis")
                raise RuntimeError("unverified BUY basis state promotion failed")
            if state_ok is False and not self.simulation:
                log_event(
                    f"Trend BUY {sym}: state write failed after LIVE fill - "
                    f"attempting immediate rollback sell",
                    "ERROR",
                )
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
                    if spot_entry_rollback_was_fully_filled(
                            order, sold_amount):
                        completed = (
                            self._complete_verified_spot_entry_rollback(
                                sym,
                                entry_id=entry_id,
                                reason=(
                                    "trend state write failed after live buy"
                                ),
                            )
                        )
                        if completed:
                            log_event(
                                f"Trend BUY {sym}: rollback sell and cleanup "
                                "completed after state failure",
                                "WARN",
                            )
                        else:
                            log_event(
                                f"Trend BUY {sym}: rollback sell verified "
                                "flat but durable claim/state cleanup is "
                                "incomplete",
                                "ERROR",
                            )
                    else:
                        log_event(
                            f"Trend BUY {sym}: CRITICAL rollback sell not "
                            f"verified after state failure; claim kept for "
                            f"manual recovery",
                            "ERROR",
                        )
                except Exception as rb_exc:
                    log_event(
                        f"Trend BUY {sym}: CRITICAL untracked live position "
                        f"risk after state failure; rollback sell failed "
                        f"({rb_exc})",
                        "ERROR",
                    )
                    self._log_error(
                        f"trend rollback after state failure {sym}", rb_exc)
                continue
            if state_ok is False:
                # SIM has no exchange position to roll back. Do not report an
                # opened position when its state was not persisted.
                continue
            if sim_tca_pending is not None:
                self._finalize_simulated_entry_tca(sym, sim_tca_pending)
            if not self.simulation:
                from core.database import release_portfolio_reservation

                try:
                    release_portfolio_reservation(entry_id, status="CONSUMED")
                except Exception as reservation_exc:
                    try:
                        log_event(
                            f"Trend BUY {sym}: portfolio reservation consume "
                            "failed; reservation remains ACTIVE fail-closed",
                            "ERROR",
                        )
                    except Exception:
                        pass
                    try:
                        self._log_error(
                            f"consume trend portfolio reservation {sym}",
                            reservation_exc,
                        )
                    except Exception:
                        pass
            emit_entry_lifecycle(
                entry_id,
                bot=self.BOT_NAME,
                symbol=sym,
                stage="opened",
                mode=entry_mode,
                fill_price=fill_price,
                size_usdt=float(coin_size),
            )
            if free is not None:
                free = max(0.0, free - coin_size)
            opened += 1
            log_event(f" Trend BUY {sym} @ {fill_price:.6f}  "
                      f"({votes}/3 votes, {coin_size:.0f} USDT)", "INFO")

        # Visibility: ALWAYS report what the bot saw, so a 'no trade' scan is
        # clearly 'working, just no uptrend' rather than looking dead.
        log_event(f"Trend scan: {'  '.join(parts)}  opened {opened}, "
                  f"holding {self.state.count()}/{max_trades}", "SCAN")

    def _add_trend_state(self, sym, fill_price, amount, gross_amount,
                         invested_usdt, entry_fee, votes, entry_id,
                         *, sim_tca_pending=None, basis_verified=True):
        # _place_buy_order already wrote a PROVISIONAL row (zombie protection);
        # patch it in place with the corrected NET amount + fees instead of a
        # second full add. Fall back to add() if the provisional didn't land.
        from core.logger import _date as _utc_now_str
        from trading.spot_acquisition_basis import entry_policy_marker,final_entry_acquisition
        fields = {
            "spot_acquisition_entry_v1": entry_policy_marker(entry_id,self.BOT_NAME,self.simulation,finalized=basis_verified),
            "buy": fill_price,
            "highest": fill_price,
            "invested_usdt": invested_usdt,
            "amount": amount,
            "original_amount": amount,
            "partial_sold": False,
            "be_active": False,
            "break_even": False,
            "initial_entry_fee": entry_fee,
            "spot_acquisition_basis_v1": final_entry_acquisition(entry_id,invested_usdt,gross_amount,amount,entry_fee,verified=basis_verified),
            "fees_paid": entry_fee,
            "strategy": "trend",
            "entry_votes": votes,
            "entry_id": entry_id,
            "provisional": not basis_verified,
            "entry_price_unverified": not basis_verified,
            "entry_fee_finalization_pending": False,
        }
        if sim_tca_pending is not None:
            fields[self._SIM_TCA_PENDING_FIELD] = sim_tca_pending
        from bot_utils.trade_state import promote_position_generation

        create_fields = dict(fields)
        create_fields["buy_time"] = _utc_now_str()
        from trading.original_spot_state_capture import invoke_original_spot_state_promotion
        return invoke_original_spot_state_promotion(
            self,
            promote_position_generation,
            self.state,
            sym,
            fields,
            {"entry_id": entry_id},
            create_fields=create_fields,
            finalize_entry=True,
            create_if_absent=self.simulation,
        )

    #  MONITOR loop: exit coins that fell out of trend, + killswitch 

    def _monitor_loop(self):
        from core.logger import log_event
        interval = self._monitor_interval_sec()
        log_event(f"Trend safety monitor started (every {interval}s)",
                  "INFO")
        # Keep the monitor alive at shutdown until its read-only worker exits.
        # The original finalizer uses that liveness to retain exchange resources.
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="trend-daily") as executor:
            daily = _TrendDailyWork(executor)
            last_killswitch_check = None
            while not self._shutdown_event.is_set():
                interval = self._monitor_interval_sec()
                now = None
                evaluate_trend = False
                try:
                    current = _time.monotonic()
                    if isinstance(current, bool) or not math.isfinite(current):
                        raise ValueError("invalid monotonic scheduler clock")
                    now = current
                    trend_interval = self._check_interval_sec()
                    evaluate_trend = daily.future is None and (
                        daily.last_completed is None or now < daily.last_completed
                        or now - daily.last_completed >= trend_interval
                    )
                    # Unknown daily evidence must not consume the strategy slot,
                    # but retrying every fast safety tick would waste API budget.
                    if (evaluate_trend and daily.last_attempt is not None
                            and now >= daily.last_attempt
                            and now - daily.last_attempt < 60.0):
                        evaluate_trend = False
                except Exception as e:
                    self._log_error("trend candle scheduler", e)
                if (now is None or last_killswitch_check is None
                        or now < last_killswitch_check or now - last_killswitch_check >= 60):
                    try:
                        self._trend_killswitch()
                        last_killswitch_check = now
                    except Exception as e:
                        self._log_error("trend killswitch", e)
                try:
                    from trading.original_trend_worker_capture import invoke_original_trend_worker_safety
                    invoke_original_trend_worker_safety(
                        self, self._trend_exit_pass, evaluate_trend=evaluate_trend,
                        daily_work=daily, now=now,
                    )
                except Exception as e:
                    self._log_error("trend safety monitor", e)
                if self._shutdown_event.wait(timeout=interval):
                    if daily.future is not None:
                        daily.future.cancel()
                    return

    def _trend_exit_pass(
        self, *, evaluate_trend: bool = True,
        daily_work: _TrendDailyWork | None = None, now: float | None = None,
    ) -> bool:
        from core.logger import log_event
        completed = True
        daily_candidates = []
        collect_daily = evaluate_trend or (daily_work is not None and daily_work.future is not None)
        try:
            raw_disaster = self.C("INITIAL_STOP_LOSS", -30.0)
        except Exception as e:
            raw_disaster = -30.0
            self._log_error("trend disaster-stop config", e)
        disaster = safe_stop_loss_pct(raw_disaster, -30.0)
        symbols = list(self.state.keys())
        self._prune_spot_price_unavailable(dict.fromkeys(symbols))
        for sym in symbols:
            if self._shutdown_event.is_set():
                return False
            try:
                result = self._trend_exit_one(
                    sym, None, disaster, evaluate_trend=collect_daily,
                    daily_candidates=daily_candidates,
                )
                if result is not True:
                    completed = False
            except Exception as e:
                completed = False
                log_event(
                    f"Trend exit {sym} failed: {type(e).__name__}",
                    "WARN",
                )
                self._log_error(f"trend exit {sym}", e)
        if daily_work is not None:
            self._complete_trend_daily_work(daily_work, disaster, daily_candidates)
            if evaluate_trend and daily_work.future is None and not self._shutdown_event.is_set():
                daily_work.last_attempt = now
                self._start_trend_daily_work(daily_work, daily_candidates, completed)
            return completed
        if not evaluate_trend:
            return completed
        try:
            p = self._trend_params()
        except Exception as e:
            self._log_error("trend signal parameters", e)
            return False
        for sym, row, price in daily_candidates:
            try:
                if not self._trend_daily_exit(sym, row, price, p, disaster=disaster):
                    completed = False
            except Exception as e:
                completed = False
                log_event(f"Trend exit {sym} failed: {type(e).__name__}", "WARN")
                self._log_error(f"trend exit {sym}", e)
        return completed

    def _start_trend_daily_work(self, work: _TrendDailyWork, candidates, completed) -> None:
        published = Event()
        admitted = False

        def collect():
            published.wait()
            if admitted:
                return self._collect_trend_daily_signals(candidates, completed)
            return None, (), False

        # submit can enqueue before starting its first thread. An orphan job
        # from a failed submit must never issue I/O on a subsequent retry.
        try:
            work.future = work.executor.submit(collect)
            admitted = True
        finally:
            published.set()

    def _collect_trend_daily_signals(self, candidates, completed):
        """Read daily inputs and compute signals without placing orders."""
        from core.clock import now_ms
        from core.database import close_thread_local_conn

        if self._shutdown_event.is_set():
            return None, (), False
        try:
            day = int(now_ms()) // 86_400_000
            try:
                params = self._trend_params()
            except Exception as e:
                self._log_error("trend signal parameters", e)
                return day, (), False
            signals = []
            for sym, row, price in candidates:
                if self._shutdown_event.is_set():
                    return day, (), False
                try:
                    signal = self._evaluate(sym, held=True, p=params)
                    signals.append((sym, row, price, signal))
                except Exception as e:
                    completed = False
                    self._log_error(f"trend signal {sym}", e)
            return day, signals, completed
        finally:
            try:
                if close_thread_local_conn() is not True:
                    self._log_error("trend daily database cleanup", RuntimeError("connection still open"))
            finally:
                close_clone = getattr(getattr(self, "ex", None), "close_current_thread_clone", None)
                if callable(close_clone) and close_clone() is not True:
                    self._log_error("trend daily exchange cleanup", RuntimeError("clone still open"))

    def _complete_trend_daily_work(
        self, work: _TrendDailyWork, disaster: float, current_candidates,
    ) -> None:
        from core.clock import now_ms

        if work.future is None or not work.future.done():
            return
        future = work.future
        work.future = None
        day, signals, completed = future.result()
        if self._shutdown_event.is_set() or int(now_ms()) // 86_400_000 != day:
            return
        protected = {sym for sym, _row, _price in current_candidates}
        for sym, row, price, signal in signals:
            try:
                if sym not in protected:
                    if self.state.get(sym) is not None:
                        completed = False
                    continue
                if not self._trend_daily_exit(
                    sym, row, price, None, disaster=disaster, signal=signal, signal_day=day,
                ):
                    completed = False
            except Exception as e:
                completed = False
                self._log_error(f"trend exit {sym}", e)
        if completed:
            work.last_completed = work.last_attempt

    def _trend_exit_one(
        self, sym: str, p, disaster: float, *, evaluate_trend: bool = True,
        daily_candidates: list[tuple[str, dict, float]] | None = None,
    ) -> bool:
        from core.logger import log_event
        from bot_utils.trade_state import same_position_generation

        if self._shutdown_event.is_set():
            return False
        d = self.state.get(sym)
        if not d:
            return True
        d = dict(d)
        if self._handle_exit_recovery_gate(sym, d):
            return False
        fresh = self.state.get(sym)
        if (self._shutdown_event.is_set() or not isinstance(fresh, dict)
                or not (same_position_generation(fresh, d) or fresh == d)):
            return False
        d = dict(fresh)
        # Held-position protection reuses the existing Spot exit-critical quote
        # policy. Entry prices and daily candles retain normal budget admission.
        curr = self._get_current_price(sym, {}, position=d)
        fresh = self.state.get(sym)
        if (self._shutdown_event.is_set() or not isinstance(fresh, dict)
                or not (same_position_generation(fresh, d) or fresh == d)):
            return False
        if curr <= 0:
            self._note_spot_price_unavailable(sym, log_event)
            return False
        self._clear_spot_price_unavailable(sym, log_event)
        if TrendBot._trend_disaster_exit(self, sym, d, curr, disaster):
            return not bool(self.state.get(sym))

        if not evaluate_trend:
            return True
        if daily_candidates is not None:
            # Finish protection for every position before a daily fetch can wait.
            daily_candidates.append((sym, d, curr))
            return True
        return TrendBot._trend_daily_exit(self, sym, d, curr, p)

    def _trend_disaster_exit(self, sym: str, row: dict, price: float, disaster: float) -> bool:
        from core.logger import log_event

        buy = float(row.get("buy", 0) or 0)
        if row.get("entry_price_unverified") or price <= 0 or buy <= 0:
            return False
        loss_pct = (price / buy - 1.0) * 100.0
        if not (loss_pct <= disaster):
            return False
        log_event(f" Trend disaster-stop {sym}: {loss_pct:.1f}% <= {disaster:.0f}%", "WARN")
        self._execute_full_exit(sym, row, price, "Disaster stop")
        return True

    def _trend_daily_exit_current(self, sym: str, row: dict) -> dict | None:
        from bot_utils.trade_state import same_position_generation

        fresh = self.state.get(sym)
        if (
            not self._shutdown_event.is_set()
            and isinstance(fresh, dict)
            and (same_position_generation(fresh, row) or fresh == row)
            and not any(fresh.get(key) for key in (
                "accounting_pending", "accounting_already_booked",
                "verified_flat_pending_accounting", "claim_conflict", "claim_registry_pending",
            ))
        ):
            return fresh
        return None

    def _trend_daily_exit(
        self, sym: str, row: dict, price: float, p, *, disaster: float | None = None,
        signal: tuple | None = None, signal_day: int | None = None,
    ) -> bool:
        from core.clock import now_ms
        from core.logger import log_event

        if self._shutdown_event.is_set() or TrendBot._trend_daily_exit_current(self, sym, row) is None:
            return False
        in_trend, votes, detail = self._evaluate(sym, held=True, p=p) if signal is None else signal
        if self._shutdown_event.is_set() or not detail:
            return False
        if in_trend:
            return True
        current = TrendBot._trend_daily_exit_current(self, sym, row)
        if current is None:
            return False
        if disaster is not None:
            # A deferred daily signal can outlive the first protection quote.
            # Refresh before selling and keep disaster priority at that price.
            price = self._get_current_price(sym, {}, position=current)
            current = TrendBot._trend_daily_exit_current(self, sym, row)
            if current is None:
                return False
            if price <= 0:
                self._note_spot_price_unavailable(sym, log_event)
                return False
            self._clear_spot_price_unavailable(sym, log_event)
            if TrendBot._trend_disaster_exit(self, sym, current, price, disaster):
                return not bool(self.state.get(sym))
        if signal_day is not None and int(now_ms()) // 86_400_000 != signal_day:
            return False
        log_event(f" Trend EXIT {sym}  out of trend ({votes}/3 votes)", "INFO")
        self._execute_full_exit(sym, current, price, f"Trend exit ({votes}/3 votes)")
        return not bool(self.state.get(sym))

    def _trend_killswitch(self):
        """Simple daily-loss killswitch (spot, no leverage  no liquidation, so
        a soft SAFE_MODE stop on new buys is sufficient)."""
        try:
            from core.database import get_today_pnl, pause_bot_today
            from core.logger import log_event
            if self.safe_mode is None or self.safe_mode.is_active():
                return
            info = get_today_pnl(self.BOT_NAME, mode_is_sim=self.simulation)
            if info.get("profit_available", True) is not True:
                return
            today = info.get("total_profit", 0.0)
            max_loss = safe_daily_loss_limit(
                self.C("MAX_DAILY_LOSS", -50.0), -50.0
            )
            if today <= max_loss:
                log_event(f" KILLSWITCH (Trend): daily {today:+.2f} USDT "
                          f"<= {max_loss}  SAFE_MODE, no new buys", "WARN")
                self.safe_mode.trigger(
                    f"daily-loss killswitch ({today:+.2f} USDT)")
                try:
                    pause_bot_today(
                        self.BOT_NAME,
                        f"Daily loss {today:+.2f} USDT reached",
                        mode_is_sim=self.simulation,
                    )
                except Exception as exc:
                    self._log_error("persist trend daily-loss pause", exc)
        except Exception as e:
            self._log_error("trend killswitch", e)
