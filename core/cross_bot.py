"""
core/cross_bot.py - Cross-sectional momentum bot (market-neutral, cross-margin).

A 4th bot that is FUNDAMENTALLY different from the per-coin scanners (Spot/
Futures): it rebalances a dollar-neutral PORTFOLIO - long the strongest K coins
/ short the weakest K by lookback return - every REBALANCE_HOURS, with an
own-momentum crash filter. Pure ranking lives in trading/xsec_signal.py.

Reuses ALL of FuturesBot's lifecycle (connect, TradeState, SafeMode, shutdown,
heartbeat, emergency-close, the coexistence-aware reconcile). We only override
the two trading loops:

  _scan_loop  -> REBALANCE loop  (every REBALANCE_HOURS, anchored)
  _monitor_loop -> CROSS monitor  (per-leg disaster stop, killswitch,
                                     liq-buffer, live-state for the UI)

Status: SIM-first. Live-capable (cross margin), but the strategy is regime-
dependent (net-negative over 365d in research) - keep in SIMULATION until it
proves out over weeks of paper trading.
"""
from __future__ import annotations

import base64
import json
import math
import struct
import sys
import time
import uuid
from collections.abc import Mapping
from contextlib import ExitStack, closing
from dataclasses import dataclass
from decimal import Context, Decimal, localcontext
from typing import Dict, List, Optional, Tuple

from shared_limits import normalize_gate_mode
from core.futures_bot import FuturesBot
from bot_utils.config import parse_explicit_bool
from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    order_id_text_or_none,
)
from bot_utils.safe_numeric import (
    parse_ohlcv_closes,
    safe_daily_loss_limit,
    safe_liq_safety_pct,
)
from bot_utils.silent_log import silent_log
from bot_utils.state_persist import persisted_epoch_ttl_active
from core.constants import NONCRYPTO_BASES, STOCK_TOKEN_BASES
from trading.xsec_signal import (
    XSecParams,
    advance_crash_history,
    compute_target_book,
    lookback_return,
)
from trading.cross_rebalance_evidence import (
    read_closed_trade_evidence, risk_scope, validate_risk_evidence,
)


_REBALANCE_STATE_PARAM = "REBALANCE_STATE_V2"
_REBALANCE_STATE_SCHEMA = 1
_MAX_BASE_CAPITAL_USDT = 100_000.0
_CROSS_ENTRY_PREFLIGHT_MAX_AGE_SECONDS = 1.0
_CROSS_ENTRY_BOOK_MAX_SOURCE_AGE_MS = 30_000
# The shared durable ledger rounds its inclusive two-second window to whole
# seconds, so a full window can remain occupied for almost three seconds.
_CROSS_ENTRY_BOOK_BUDGET_WAIT_SECONDS = 3.25


@dataclass(frozen=True)
class _CrossPreparedEntry:
    exchange: object
    symbol: str
    side: str
    notional: float
    book: dict
    receipt_monotonic: float
    actual_cost: float
    source_clock_sample: tuple[int | float, int | float] | None = None


@dataclass
class _CrossApplyAttempt:
    """Evidence local to one exact rebalance call, never stored on the bot."""

    before_state: str | None
    mutation_possible: bool = False
    preflight_veto: bool = False
    authority: _CrossApplyAuthority | None = None


@dataclass
class _CrossApplyAuthority:
    """Fresh journal/kernel admission; persisted DATA alone is no authority."""

    owner: object
    operation_id: str
    target_payload: str
    owner_nonce: str = ""
    revision: int = -1
    active: bool = True
    entry_identity_conflict: bool = False


def _cross_apply_claim_check():
    from core.database import is_claimed_by_other
    return is_claimed_by_other


def _cross_apply_balance_reader():
    from bot_utils.balance import safe_fetch_balance_usdt
    return safe_fetch_balance_usdt


def _cross_apply_services():
    from types import SimpleNamespace
    from core.logger import log_event
    from trading.original_cross_runtime_capture import observe_original_cross_apply_policy
    return SimpleNamespace(cross_type=CrossBot, attempt_type=_CrossApplyAttempt,
        log_event=log_event, load_claim_check=_cross_apply_claim_check,
        load_balance_reader=_cross_apply_balance_reader, observe_apply=observe_original_cross_apply_policy)


def _cross_topup_services():
    """Runtime bindings, loaded lazily at the original topup call sites."""
    from types import SimpleNamespace
    def owner_scope():
        from trading.cross_rebalance_journal import owner_scope as value
        return value
    def logger():
        from core.logger import log_event
        return log_event
    def claim_check():
        from core.database import is_claimed_by_other
        return is_claimed_by_other
    def paused_check():
        from trading.risk_manager import is_bot_paused
        return is_bot_paused
    def frozen_inputs():
        from trading.cross_rebalance_recovery import frozen_inputs as value
        return value
    def connection():
        from core.database import get_connection
        return get_connection
    def journal():
        from trading import cross_rebalance_journal
        return cross_rebalance_journal
    def begin_capture():
        from trading.original_cross_runtime_capture import begin_original_cross_topup
        return begin_original_cross_topup
    def finish_capture():
        from trading.original_cross_runtime_capture import finish_original_cross_topup
        return finish_original_cross_topup
    return SimpleNamespace(cross_type=CrossBot, owner_scope=owner_scope, logger=logger,
        claim_check=claim_check, paused_check=paused_check, frozen_inputs=frozen_inputs,
        connection=connection, journal=journal, begin_capture=begin_capture,
        finish_capture=finish_capture, rebalance_now_sec=_rebalance_now_sec,
        compute_target_book=compute_target_book, encode_rebalance_state=_encode_rebalance_state)


def _rebalance_now_sec() -> float:
    """Return exchange-anchored epoch seconds for the fixed cadence grid."""
    from core.clock import now_ms

    value = float(now_ms()) / 1000.0
    if not math.isfinite(value) or value < 0.0:
        raise ValueError("invalid exchange-anchored rebalance time")
    return value


def _force_rebalance_token(value) -> Optional[float]:
    if isinstance(value, bool):
        return None
    try:
        generation = float(value or 0)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(generation) or generation < 0:
        return None
    return generation
_MONITOR_TICKER_BATCH_SIZE = 20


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


def _funding_refresh_active(bot, base: str, expires_at: float) -> bool:
    deadlines = getattr(bot, "_funding_refresh_deadlines", None)
    if not isinstance(deadlines, dict):
        deadlines = {}
        bot._funding_refresh_deadlines = deadlines
    interval = CrossBot._safe_float(
        bot,
        getattr(bot, "_FUNDING_REFRESH_INTERVAL_SEC", 4 * 3600),
        4 * 3600,
    )
    if interval <= 0:
        interval = 4 * 3600
    return persisted_epoch_ttl_active(
        deadlines,
        base,
        enabled=True,
        expires_at=expires_at,
        max_ttl_sec=interval,
    )


def _encode_rebalance_state(slot: int, recent_returns, crash_flat: bool,
                            applied_manual_token: Optional[float] = None,
                            *, risk_evidence: dict | None = None, risk_schema: int = 2) -> str:
    if isinstance(slot, bool) or not isinstance(slot, int) or not -1 <= slot <= (1 << 63) - 1:
        raise ValueError("rebalance slot must be an integer >= -1")
    if not isinstance(recent_returns, list) or len(recent_returns) > 50:
        raise ValueError("recent_returns must be a bounded list")
    history = advance_crash_history(
        recent_returns,
        None,
        was_crash_flat=False,
        slot_advanced=False,
    )
    if not isinstance(crash_flat, bool):
        raise ValueError("crash_flat must be boolean")
    payload = {
            "crash_flat": crash_flat,
            "history_b64": base64.b64encode(
                struct.pack(f">{len(history)}d", *history),
            ).decode("ascii"),
            "history_count": len(history),
            "schema": _REBALANCE_STATE_SCHEMA,
            "slot": slot,
        }
    if applied_manual_token is not None:
        rebalance_token = _force_rebalance_token(applied_manual_token)
        if rebalance_token is None:
            raise ValueError("invalid applied manual rebalance token")
        payload["applied_manual_token"] = rebalance_token
    if risk_evidence is not None:
        if type(risk_schema) is not int or risk_schema not in (2,3):
            raise ValueError("explicit supported risk schema required")
        payload["schema"] = risk_schema
        payload["risk"] = validate_risk_evidence(risk_evidence)
        if (payload["risk"]["reentry_slot"] is not None
                and payload["risk"]["reentry_slot"] != slot):
            raise ValueError("reentry authorization must match committed slot")
        if crash_flat and payload["risk"]["reentry_slot"] is not None:
            raise ValueError("flat state cannot carry an invested-slot authorization")
    encoded = json.dumps(
        payload,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    if len(encoded) > (2048 if payload["schema"]==3 else 1024):
        raise ValueError("rebalance state exceeds parameter size limit")
    return encoded


def _unique_rebalance_state_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate rebalance state key: {key}")
        result[key] = value
    return result


def _decode_rebalance_state(raw: str) -> tuple[int, List[float], bool]:
    if not isinstance(raw, str) or not raw.strip() or len(raw) > 2048:
        raise ValueError("rebalance state must be non-empty text")
    try:
        payload = json.loads(
            raw,
            object_pairs_hook=_unique_rebalance_state_object,
        )
    except json.JSONDecodeError as exc:
        raise ValueError("rebalance state is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise ValueError("rebalance state has an invalid shape")
    schema = payload.get("schema")
    extras = {"applied_manual_token"} | ({"risk"} if schema in (2,3) else set())
    if (set(payload) - extras) != {
        "crash_flat", "history_b64", "history_count", "schema", "slot",
    }:
        raise ValueError("rebalance state has an invalid shape")
    if "applied_manual_token" in payload and _force_rebalance_token(payload["applied_manual_token"]) is None:
        raise ValueError("rebalance state manual token is invalid")
    if (
        isinstance(payload["schema"], bool)
        or type(payload["schema"]) is not int
        or payload["schema"] not in (_REBALANCE_STATE_SCHEMA, 2, 3)
    ):
        raise ValueError("rebalance state schema is unsupported")
    if payload["schema"] in (2,3):
        risk = validate_risk_evidence(payload.get("risk"))
        if payload["schema"]==2 and len(raw)>1024:
            raise ValueError("legacy risk payload exceeds its bound")
        pending=risk["pending"]
        if pending is not None and ((payload["schema"]==3) != ("plan_sha256" in pending)):
            raise ValueError("risk schema/pending plan binding differs")
        if risk["reentry_slot"] is not None and risk["reentry_slot"] != payload["slot"]:
            raise ValueError("reentry authorization must match committed slot")
        if payload["crash_flat"] is True and risk["reentry_slot"] is not None:
            raise ValueError("flat state cannot carry an invested-slot authorization")
        if risk["pending"] is not None and risk["pending"]["slot"] < payload["slot"]:
            raise ValueError("pending operation precedes committed slot")
    slot = payload["slot"]
    crash_flat = payload["crash_flat"]
    if isinstance(slot, bool) or not isinstance(slot, int) or not -1 <= slot <= (1 << 63) - 1:
        raise ValueError("rebalance state slot is invalid")
    if not isinstance(crash_flat, bool):
        raise ValueError("rebalance state crash flag is invalid")
    history_count = payload["history_count"]
    history_b64 = payload["history_b64"]
    if (
        isinstance(history_count, bool)
        or not isinstance(history_count, int)
        or not 0 <= history_count <= 50
        or not isinstance(history_b64, str)
    ):
        raise ValueError("rebalance state history is invalid")
    try:
        packed = base64.b64decode(history_b64, validate=True)
    except (ValueError, TypeError) as exc:
        raise ValueError("rebalance state history encoding is invalid") from exc
    if len(packed) != history_count * 8:
        raise ValueError("rebalance state history length is invalid")
    raw_recent = list(
        struct.unpack(f">{history_count}d", packed) if history_count else (),
    )
    recent = advance_crash_history(
        raw_recent,
        None,
        was_crash_flat=False,
        slot_advanced=False,
    )
    return slot, recent, crash_flat


#  Crypto-only universe filter 
# MEXC also lists NON-crypto USDT perps (oil, metals, indices, forex, stocks).
# CROSS trades CRYPTO ONLY - these are excluded from the ranking universe so the
# market-neutral book never longs/shorts e.g. USOIL/UKOIL. Exact bases only (no
# bare "OIL"/"GAS"/"GOLD" which collide with real crypto tickers). Extend via
# env CROSS_EXCLUDE_BASES="FOO,BAR".
_NONCRYPTO_BASES = set(NONCRYPTO_BASES)   # shared list; CROSS adds its env extension
_STOCK_TOKEN_BASES = set(STOCK_TOKEN_BASES)
try:
    import os as _os
    _NONCRYPTO_BASES |= {b.strip().upper()
                         for b in _os.getenv("CROSS_EXCLUDE_BASES", "").split(",")
                         if b.strip()}
except Exception:
    pass


def _cross_market_info(exchange, symbol: str) -> dict | None:
    markets = getattr(exchange, "markets", None)
    market = markets.get(symbol) if isinstance(markets, dict) else None
    info = market.get("info") if isinstance(market, dict) else None
    return info if isinstance(info, dict) else None


def _cross_noncrypto_market(exchange, symbol: str) -> bool:
    info = _cross_market_info(exchange, symbol)
    if info is None:
        return False
    venue = getattr(exchange, "id", None)
    if venue == "bitget":
        return info.get("isRwa") == "YES"
    if venue != "mexc":
        return False
    if type(info.get("typeLabel")) is int and info["typeLabel"] in (1, 2):
        return True
    tags = info.get("conceptPlate")
    return isinstance(tags, (list, tuple)) and any(
        isinstance(tag, str) and tag.lower() in {
            "mc-trade-zone-stock", "mc-trade-zone-stockindex",
            "mc-trade-zone-etf", "mc-trade-zone-tradfi",
        }
        for tag in tags
    )


def _is_crypto_base(base: str, *, market_noncrypto: bool = False) -> bool:
    """True unless the base is a known non-crypto perp (oil/metal/index/forex)
    or a stock perp (MEXC names those *STOCK, e.g. SKHYNIXSTOCK)."""
    b = (base or "").upper()
    if market_noncrypto or b in _NONCRYPTO_BASES:
        return False
    if b in _STOCK_TOKEN_BASES:
        return False
    if "STOCK" in b:
        return False
    return True


def cross_sim_price_basis_unverified(exchange, base: str, row: dict) -> bool:
    """A persisted hold survives market catalog changes and restarts."""
    return row.get("cross_sim_price_basis_unverified") is True or not _is_crypto_base(
        base, market_noncrypto=_cross_noncrypto_market(exchange, f"{base}/USDT:USDT"),
    )


def cross_sim_market_classification_available(exchange, symbol: str) -> bool:
    """Bitget and MEXC need the instrument catalog for RWA classification."""
    return exchange is not None and (
        getattr(exchange, "id", None) not in {"bitget", "mexc"}
        or bool(_cross_market_info(exchange, symbol))
    )


class CrossBot(FuturesBot):
    BOT_NAME = "CROSS"
    BUY_PREFIX = "xmom"
    NEWS_MODULE_PATH = ""          # no LLM - overridden _news below

    def __init__(self, simulation: bool = True, *, retention_buffer3: bool = False,
                 record_slot_boundaries: bool = False):
        if type(retention_buffer3) is not bool or type(record_slot_boundaries) is not bool:
            raise ValueError("CROSS research options must be explicit booleans")
        if retention_buffer3 or record_slot_boundaries:
            from core.paths import PROJECT_ROOT
            from research_runtime import research_runtime_paths

            if simulation is not True or research_runtime_paths(PROJECT_ROOT) is None:
                raise ValueError("CROSS research options require an isolated SIM runtime")
        super().__init__(simulation=simulation)
        self._cross_retention_buffer3 = retention_buffer3
        self._cross_record_slot_boundaries = record_slot_boundaries
        # New legs remain blocked until the monitor has produced one complete
        # current-price account-risk decision for this process generation.
        self._cross_risk_snapshot_ok = False
        self._cross_monitor_tick_in_progress = False

    @staticmethod
    def _uses_research_slot_evidence(host):
        return host.simulation is True and (
            getattr(host, "_cross_retention_buffer3", False) is True
            or getattr(host, "_cross_record_slot_boundaries", False) is True
        )

    @staticmethod
    def _sim_selection_options(host, active_legs=None):
        if host.simulation is not True:
            return {}
        options = {"retain_sim_ranking": True}
        if getattr(host, "_cross_retention_buffer3", False):
            if active_legs is None:
                active_legs = CrossBot._active_legs(host)
            sides = {"LONG": 1.0, "SHORT": -1.0}
            options["retention_previous_weights"] = {
                base: sides[row["position_type"]] for base, row in active_legs.items()
            }
        return options

    #  No news/LLM: satisfy FuturesBot.run()'s `_ = self._news` check 
    @property
    def _news(self):
        return None

    def C(self, key: str, default=None):
        # The cross bot's position count is driven by XSEC_K (2xK total: K long +
        # K short), NOT MAX_OPEN_TRADES. Make the inherited heartbeat/banner
        # denominator track 2xK so "Open: 8/8" (not a misleading "8/12") for K=4.
        if key == "MAX_OPEN_TRADES":
            try:
                raw_k = float(super().C("XSEC_K", 6))
                if not math.isfinite(raw_k):
                    raise ValueError("XSEC_K must be finite")
                return 2 * int(raw_k)
            except (TypeError, ValueError, OverflowError):
                return 12
        return super().C(key, default)

    #  Cross-bot params (read live via self.C) 
    def _xsec_params(self) -> XSecParams:
        def _i(k, d):
            try:
                value = float(self.C(k, d))
                if not math.isfinite(value):
                    return d
                return int(value)
            except (TypeError, ValueError, OverflowError):
                return d
        def _b(k, d):
            v = self.C(k, d)
            parsed = parse_explicit_bool(v)
            return d if parsed is None else parsed
        return XSecParams(
            lookback_hours=_i("XSEC_LOOKBACK_HOURS", 24),
            k_per_side=_i("XSEC_K", 6),
            crash_filter=_b("CRASH_FILTER", True),
            crash_window=_i("CRASH_WINDOW", 4),
        )

    def _f(self, key, default):
        try:
            value = float(self.C(key, default))
        except (TypeError, ValueError, OverflowError):
            return default
        return value if math.isfinite(value) else default

    def _entry_quality_min_score(self) -> float:
        raw = self._f("ENTRY_QUALITY_MIN_SCORE", 75.0)
        return max(0.0, min(100.0, raw)) if math.isfinite(raw) else 75.0

    def _entry_quality_filter_enabled(self) -> bool:
        try:
            value = self.C("ENTRY_QUALITY_FILTER_ENABLED", True)
        except Exception:
            value = self._f("ENTRY_QUALITY_FILTER_ENABLED", 1.0)
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() not in ("0", "false", "no", "off")

    @staticmethod
    def _cross_market_structure(
        book,
        prices: Dict[str, List[float]],
        quote_volumes: Dict[str, float] | None = None,
        funding_rates_pct: Dict[str, float] | None = None,
    ) -> dict:
        """Derive telemetry from the already-loaded, closed-bar universe."""
        import statistics

        returns: Dict[str, float] = {}
        for base, series in (prices or {}).items():
            try:
                first = float(series[0])
                last = float(series[-1])
                value = (last / first - 1.0) * 100.0
            except (IndexError, TypeError, ValueError, ZeroDivisionError):
                continue
            if first > 0 and last > 0 and math.isfinite(value):
                returns[str(base).upper()] = value

        values = list(returns.values())
        dispersion = statistics.pstdev(values) if len(values) >= 2 else None
        median_return = statistics.median(values) if values else None
        breadth = (
            sum(1 for value in values if value > 0) / len(values) * 100.0
            if values else None
        )
        long_values = [returns[base] for base in getattr(book, "longs", [])
                       if base in returns]
        short_values = [returns[base] for base in getattr(book, "shorts", [])
                        if base in returns]
        separation = (
            statistics.fmean(long_values) - statistics.fmean(short_values)
            if long_values and short_values else None
        )
        separation_ratio = (
            separation / dispersion
            if separation is not None and dispersion is not None and dispersion > 0
            else None
        )

        btc_series = (prices or {}).get("BTC") or []
        btc_return = returns.get("BTC")
        btc_hourly_returns = []
        for previous, current in zip(btc_series, btc_series[1:]):
            try:
                move = (float(current) / float(previous) - 1.0) * 100.0
            except (TypeError, ValueError, ZeroDivisionError):
                continue
            if float(previous) > 0 and math.isfinite(move):
                btc_hourly_returns.append(move)
        btc_vol = (
            statistics.pstdev(btc_hourly_returns) * math.sqrt(24.0)
            if len(btc_hourly_returns) >= 2 else None
        )
        histories = {}
        for base, series in (prices or {}).items():
            moves = []
            for previous, current in zip(series, series[1:]):
                try:
                    previous_value = float(previous)
                    current_value = float(current)
                    move = current_value / previous_value - 1.0
                except (TypeError, ValueError, ZeroDivisionError):
                    continue
                if previous_value > 0.0 and math.isfinite(move):
                    moves.append(move)
            if len(moves) >= 3:
                histories[str(base).upper()] = moves
        correlations = []
        bases = sorted(histories)
        for index, left in enumerate(bases):
            for right in bases[index + 1:]:
                length = min(len(histories[left]), len(histories[right]))
                if length < 3:
                    continue
                try:
                    correlation = statistics.correlation(
                        histories[left][-length:], histories[right][-length:]
                    )
                except (statistics.StatisticsError, ValueError):
                    continue
                if math.isfinite(correlation):
                    correlations.append(correlation)
        average_correlation = (
            statistics.fmean(correlations) if correlations else None
        )
        volumes = []
        for base, value in (quote_volumes or {}).items():
            if str(base).upper() not in returns or isinstance(value, bool):
                continue
            try:
                parsed_volume = float(value)
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(parsed_volume) and parsed_volume > 0.0:
                volumes.append(parsed_volume)
        liquidity_concentration = (
            max(volumes) / sum(volumes) if volumes and sum(volumes) > 0.0 else None
        )
        funding_carry = []
        funding = funding_rates_pct or {}
        for base in getattr(book, "longs", []):
            try:
                rate = float(funding[base])
            except (KeyError, TypeError, ValueError):
                continue
            if math.isfinite(rate):
                funding_carry.append(-rate)
        for base in getattr(book, "shorts", []):
            try:
                rate = float(funding[base])
            except (KeyError, TypeError, ValueError):
                continue
            if math.isfinite(rate):
                funding_carry.append(rate)
        return {
            "universe_count": len(values),
            "universe_median_return_pct": median_return,
            "universe_dispersion_pct": dispersion,
            "market_breadth_positive_pct": breadth,
            "long_short_separation_pct": separation,
            "separation_to_dispersion": separation_ratio,
            "btc_return_pct": btc_return,
            "btc_realized_vol_24h_pct": btc_vol,
            "average_pairwise_correlation": average_correlation,
            "correlation_pair_count": len(correlations),
            "liquidity_max_symbol_share": liquidity_concentration,
            "expected_funding_carry_8h_pct": (
                statistics.fmean(funding_carry) if funding_carry else None
            ),
            "funding_coverage": (
                len(funding_carry)
                / max(1, len(getattr(book, "longs", [])) + len(getattr(book, "shorts", [])))
            ),
        }

    @staticmethod
    def _cross_shadow_hypotheses(context: dict, quality) -> tuple[str, ...]:
        """Research-only flags. Callers must never use these as trade gates."""
        reasons = []
        quality_reasons = set(getattr(quality, "reasons", ()) or ())
        if "pays_funding" in quality_reasons:
            reasons.append("pays_funding")
        if context.get("rank_position") == 2:
            reasons.append("rank_2")
        ratio = context.get("separation_to_dispersion")
        try:
            if math.isfinite(float(ratio)) and float(ratio) < 1.0:
                reasons.append("narrow_separation")
        except (TypeError, ValueError):
            pass
        return tuple(reasons)

    def _cross_entry_quality_context(self, base: str, side: str, book,
                                     prices: Dict[str, List[float]],
                                     target_side_count: int,
                                     lookback_hours: int | None = None) -> dict:
        ranked = list(book.longs if side == "LONG" else book.shorts)
        try:
            rank_position = ranked.index(base) + 1
        except ValueError:
            rank_position = None
        series = prices.get(base) or []
        return_pct = None
        try:
            if lookback_hours is None:
                lookback_hours = CrossBot._xsec_params(self).lookback_hours
            if (isinstance(lookback_hours, int)
                    and not isinstance(lookback_hours, bool)
                    and lookback_hours > 0):
                value = lookback_return(series, lookback_hours)
                if value is not None:
                    percent = value * 100.0
                    if math.isfinite(percent):
                        return_pct = percent
        except Exception:
            pass
        funding_cache = getattr(self, "_cross_funding_pct", {})
        context = {
            "rank_position": rank_position,
            "rank_count": len(ranked),
            "return_pct": return_pct,
            "funding_rate_pct": funding_cache.get(base),
            "book_side_count": len(ranked),
            "target_side_count": target_side_count,
        }
        try:
            cached = getattr(self, "_cross_regime_snapshot", None)
            context.update(
                cached
                if isinstance(cached, dict)
                else CrossBot._cross_market_structure(
                    book,
                    prices,
                    getattr(self, "_cross_quote_volumes", {}),
                    funding_cache,
                )
            )
        except Exception:
            pass
        from trading.original_cross_runtime_capture import record_original_cross_market_context
        return record_original_cross_market_context(self, context)

    def _open_leg_with_quality(self, base: str, full: str, side: str,
                               notional: float, price: float, lev: float,
                               book, prices: Dict[str, List[float]],
                               target_side_count: int,
                               lookback_hours: int | None = None,
                               *, prepared_entry: _CrossPreparedEntry | None = None,
                               authority: _CrossApplyAuthority | None = None) -> None:
        if not CrossBot._cross_risk_entry_allowed(self, authority):
            return
        if not CrossBot._entry_recovery_allows_live_open(self):
            from core.logger import log_event

            log_event(
                f"[{self.BOT_NAME}] {base}: entry recovery unresolved - "
                "new cross leg blocked",
                "WAIT",
            )
            return
        context = CrossBot._cross_entry_quality_context(
            self, base, side, book, prices, target_side_count, lookback_hours)
        try:
            import inspect
            sig = inspect.signature(self._open_leg)
            accepts_quality = (
                "quality_context" in sig.parameters
                or any(p.kind == inspect.Parameter.VAR_KEYWORD
                       for p in sig.parameters.values())
            )
            accepts_prepared = (
                "prepared_entry" in sig.parameters
                or any(p.kind == inspect.Parameter.VAR_KEYWORD
                       for p in sig.parameters.values())
            )
            accepts_authority = (
                "authority" in sig.parameters
                or any(p.kind == inspect.Parameter.VAR_KEYWORD
                       for p in sig.parameters.values())
            )
        except Exception:
            accepts_quality = True
            accepts_prepared = False
            accepts_authority = False
        try:
            if accepts_quality:
                kwargs = {"quality_context": context}
                if prepared_entry is not None and accepts_prepared:
                    kwargs["prepared_entry"] = prepared_entry
                if accepts_authority:
                    kwargs["authority"] = authority
                return self._open_leg(base, full, side, notional, price, lev, **kwargs)
            return self._open_leg(base, full, side, notional, price, lev)
        finally:
            primary = sys.exception()
            try:
                from trading.original_cross_runtime_capture import finish_original_cross_private_leg
                finish_original_cross_private_leg(self)
            except Exception:
                pass
            except BaseException as cleanup:
                if primary is None:
                    raise
                primary.add_note('CROSS private leg cleanup: '+type(cleanup).__name__)

    def _calculate_cross_entry_quality(self, side: str, quality_context: dict | None,
                                       spread_pct: float | None,
                                       max_spread_pct: float):
        from trading.entry_quality import EntryQuality, score_cross_leg_entry

        ctx = dict(quality_context or {})
        try:
            cross_market_funding_limit = self._f("XSEC_MAX_FUNDING_PCT", 0.1)
            quality = score_cross_leg_entry(
                side=side,
                rank_position=ctx.get("rank_position"),
                rank_count=ctx.get("rank_count"),
                return_pct=ctx.get("return_pct"),
                spread_pct=spread_pct,
                max_spread_pct=max_spread_pct,
                funding_rate_pct=ctx.get("funding_rate_pct"),
                max_funding_pct=cross_market_funding_limit,
                book_side_count=ctx.get("book_side_count"),
                target_side_count=ctx.get("target_side_count"),
                is_claimed=ctx.get("is_claimed", False),
            )
        except Exception:
            quality = EntryQuality(
                score=0, label="LOW", reasons=("score_error",),
                components={})
        from trading.original_cross_runtime_capture import record_original_cross_market_quality
        return record_original_cross_market_quality(self, quality)

    def _quality_openable_candidates(self, bases, side, book, prices,
                                     target_side_count, lookback_hours: int | None = None):
        """Exclude known quality failures before planning balanced LIVE pairs.

        Zero spread gives this scorer its maximum spread component. Passing is
        only provisional: the real orderbook and all entry gates are rechecked
        by _open_leg. It makes no exchange calls or trading-state writes.
        """
        if self.simulation or not CrossBot._entry_quality_filter_enabled(self):
            return bases
        minimum = CrossBot._entry_quality_min_score(self)
        max_spread = self._f("XSEC_MAX_SPREAD_PCT", 0.5)
        eligible = []
        for base in bases:
            context = CrossBot._cross_entry_quality_context(
                self, base, side, book, prices, target_side_count, lookback_hours)
            quality = CrossBot._calculate_cross_entry_quality(
                self, side, context, 0.0, max_spread)
            if "score_error" not in quality.reasons and quality.score >= minimum:
                eligible.append(base)
        if len(eligible) != len(bases):
            from core.logger import log_event

            log_event(
                f"[{self.BOT_NAME}] {side} quality preflight: "
                f"{len(eligible)}/{len(bases)} candidates eligible for pair planning",
                "WAIT",
            )
        return eligible

    def _score_cross_entry_quality(self, base: str, full: str, side: str,
                                   quality_context: dict | None,
                                   spread_pct: float | None,
                                   max_spread_pct: float,
                                   entry_id: str = ""):
        ctx = dict(quality_context or {})
        quality = CrossBot._calculate_cross_entry_quality(
            self, side, ctx, spread_pct, max_spread_pct)
        try:
            from core.logger import log_struct
            fields = quality.as_log_fields()
            shadow_reasons = CrossBot._cross_shadow_hypotheses(ctx, quality)
            fields.update({
                "bot": self.BOT_NAME,
                "symbol": base,
                "full_symbol": full,
                "stage": "candidate_pre_order",
                "mode": "SIM" if self.simulation else "LIVE",
                "direction": side,
                "spread_pct": spread_pct,
                "entry_quality_min_score": self._entry_quality_min_score(),
                "entry_id": entry_id,
                "strategy_shadow_version": "xsec_regime_v2",
                "strategy_shadow_would_veto": bool(shadow_reasons),
                "strategy_shadow_reasons": ",".join(shadow_reasons),
                **ctx,
            })
            log_struct("cross_entry_quality", **fields)
        except Exception:
            pass
        return quality

    def _get_contract_size(self, symbol_full: str) -> float:
        # Cross paper amounts are BASE quantities, including inherited partial
        # exits. Only LIVE amounts use the venue's contract multiplier.
        return 1.0 if self.simulation else super()._get_contract_size(symbol_full)

    def _leverage(self) -> float:
        # Enforce the cross-margin ceiling even for hand-edited configuration.
        return max(1.0, min(3.0, self._f("LEVERAGE", 1.0)))

    def _notional_from_state(self, d: dict) -> float:
        try:
            raw_margin = d.get("invested_usdt")
            raw_lev = d.get("leverage")
            if isinstance(raw_margin, bool) or isinstance(raw_lev, bool):
                return 0.0
            margin = float(raw_margin)
            lev = float(raw_lev)
            if (
                not math.isfinite(margin) or margin <= 0
                or not math.isfinite(lev) or lev <= 0
            ):
                return 0.0
            notional = margin * lev
            return notional if math.isfinite(notional) and notional > 0 else 0.0
        except (TypeError, ValueError, OverflowError):
            return 0.0

    @staticmethod
    def _is_active_leg(d: dict) -> bool:
        return not (
            d.get("provisional")
            or d.get("entry_price_unverified") is True
            or d.get("claim_conflict")
            or d.get("verified_flat_pending_accounting")
            or d.get("accounting_pending")
            or d.get("accounting_already_booked")
        )

    @staticmethod
    def _can_recover_full_exit(row: dict) -> bool:
        # A flatness marker suppresses exposure and new closes, but the saved
        # full-exit identity can still be used to recover the original fill.
        if row.get("verified_flat_pending_accounting") is not True:
            return CrossBot._is_active_leg(row)
        return (not (row.get("claim_registry_pending") or row.get("accounting_pending_partials"))
                and CrossBot._is_active_leg({**row, "verified_flat_pending_accounting": False}))

    @staticmethod
    def _has_disaster_close_fragment(row: dict) -> bool:
        if row.get("pending_close_reason") != "disaster-stop":
            return False
        from bot_utils.close_fragments import pending_close_values

        try:
            filled, _, _, order_id = pending_close_values(row)
        except (TypeError, ValueError, OverflowError):
            return False
        return filled > 0 and bool(order_id)

    def _active_legs(self, rows: dict | None = None) -> dict:
        rows = self.state.get_all() if rows is None else rows
        return {base: d for base, d in rows.items()
                if CrossBot._is_active_leg(d)}

    def _sim_price_basis_unverified(self, base: str, row: dict) -> bool:
        if getattr(self, "simulation", False) is not True:
            return False
        return cross_sim_price_basis_unverified(getattr(self, "ex", None), base, row)

    def _mark_sim_price_basis_unverified(self, base: str, row: dict) -> None:
        from bot_utils.trade_state import update_many_if_current

        if row.get("cross_sim_price_basis_unverified") is True:
            return
        update_many_if_current(
            self.state, base, {"cross_sim_price_basis_unverified": True}, row,
            expected_fields={field: row.get(field) for field in ("buy_time", "position_type", "buy")},
        )

    def _safe_float(self, value, default: float = 0.0) -> float:
        if isinstance(value, bool):
            return default
        try:
            out = float(value)
            return out if math.isfinite(out) else default
        except (TypeError, ValueError, OverflowError):
            return default

    @staticmethod
    def _safe_exchange_text(value) -> str:
        try:
            return str(value).strip().lower()
        except Exception:
            return ""

    @staticmethod
    def _precision_amount_or_none(value):
        if isinstance(value, bool):
            return None
        try:
            amount = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return amount if math.isfinite(amount) else None

    @staticmethod
    def _safe_positive_price(value) -> float:
        if isinstance(value, bool):
            return 0.0
        try:
            price = float(value)
        except (TypeError, ValueError, OverflowError):
            return 0.0
        return price if math.isfinite(price) and price > 0 else 0.0

    @classmethod
    def _ticker_price(cls, ticker: dict) -> float:
        if not isinstance(ticker, dict):
            return 0.0
        price = cls._safe_positive_price(ticker.get("last"))
        if price <= 0:
            price = cls._safe_positive_price(ticker.get("close"))
        return price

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

    def _cleanup_untracked_entry_state(
        self,
        base: str,
        reason: str,
        *,
        entry_id: str = "",
    ) -> bool:
        from bot_utils.trade_state import (
            release_claim_if_absent_for_generation,
            remove_with_restore_fields,
            update_many_if_current,
        )

        expected_row = (
            {"entry_id": entry_id.strip()}
            if isinstance(entry_id, str) and entry_id.strip()
            else None
        )
        restore = {
            "provisional": True,
            "entry_inflight_until": 0.0,
            "entry_aborted": True,
            "entry_abort_reason": reason,
            "claim_release_pending": True,
        }
        remove_raised = False
        try:
            removed = remove_with_restore_fields(
                self.state,
                base,
                restore,
                expected_row=expected_row,
            )
        except Exception as exc:
            self._log_error(f"cross cleanup untracked state {base}", exc)
            removed = False
            remove_raised = True
        if removed:
            return True
        try:
            state_exists = self.state.has(base)
        except Exception as exc:
            self._log_error(f"cross inspect untracked cleanup {base}", exc)
            return False
        if state_exists:
            try:
                if expected_row is None:
                    self.state.update_many(base, restore)
                else:
                    update_many_if_current(
                        self.state,
                        base,
                        restore,
                        expected_row,
                    )
            except Exception as exc:
                self._log_error(
                    f"cross mark untracked cleanup pending {base}", exc
                )
            return False
        if remove_raised:
            return False
        try:
            if expected_row is None:
                result = self.state.release_claim_if_absent(base)
                return result is None or result is True
            return release_claim_if_absent_for_generation(
                self.state,
                base,
                expected_row,
            )
        except Exception as exc:
            self._log_error(f"cross retry untracked claim cleanup {base}", exc)
            return False

    def _exchange_position_type(self, pos: dict) -> str:
        info = pos.get("info") if isinstance(pos.get("info"), dict) else {}
        for key in ("side", "positionSide", "posSide", "holdSide", "direction"):
            for raw_value in (pos.get(key), info.get(key)):
                value = CrossBot._safe_exchange_text(raw_value)
                if value in {"long", "buy"}:
                    return "LONG"
                if value in {"short", "sell"}:
                    return "SHORT"
        raw = 0.0
        for field in ("contracts", "size"):
            parsed = CrossBot._safe_float(self, pos.get(field), 0.0)
            if parsed != 0.0:
                raw = parsed
                break
        if raw < 0:
            return "SHORT"
        return ""

    def _verify_entry_fill(
        self,
        full: str,
        order: dict,
        fallback_fill: float,
        expected_position_side: str,
        requested_amount: float | None = None,
        expected_client_id: str | None = None,
        refreshed_entry_order: list | None = None,
    ) -> tuple[float, float, bool, str]:
        def _private_choice(source, kind):
            try:
                from trading.original_cross_runtime_capture import record_original_cross_private_fill_choice
                record_original_cross_private_fill_choice(self, source, kind)
            except Exception:
                pass

        amount = self._safe_float((order or {}).get("filled"), 0.0)
        fill = fallback_fill
        price_verified = False
        for key in ("average",):
            fv = self._safe_float((order or {}).get(key), 0.0)
            if fv > 0:
                fill = fv
                price_verified = True
                break
        if amount > 0:
            _private_choice(order, 'order')
            return amount, fill, False, "order" if price_verified else "order_unpriced"

        oid = (
            order_id_text_or_none((order or {}).get("id"))
            or order_id_text_or_none((order or {}).get("orderId"))
        )
        latest_order = order
        refresh_conflict = False
        if oid:
            from bot_utils.futures_order import (
                _exchange_id,
                _order_confirmed_terminal_zero_fill,
                _order_refresh_conflicts,
            )

            expected_order_side = {
                "LONG": "buy",
                "SHORT": "sell",
            }.get(str(expected_position_side).strip().upper(), "")
            if not expected_order_side:
                refresh_conflict = True
            for attempt in range(2):
                if refresh_conflict:
                    break
                time.sleep(0.4 * (1 + attempt))
                try:
                    reservation = try_consume_api_call(
                        "cross_entry_fetch_order",
                        critical=True,
                        return_reservation=True,
                    )
                except Exception:
                    reservation = False
                if not reservation:
                    continue
                try:
                    try:
                        from trading.original_cross_runtime_capture import invoke_original_cross_private_direct
                    except Exception:
                        refreshed = self.ex.fetch_order(oid, full)
                    else:
                        refreshed = invoke_original_cross_private_direct(
                            'cross.verify.fetch_order', self.ex.fetch_order, (oid, full))
                except Exception:
                    if isinstance(reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "cross_entry_fetch_order", reservation
                            )
                        except Exception:
                            pass
                    continue
                if not isinstance(refreshed, dict) or not refreshed:
                    if isinstance(reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "cross_entry_fetch_order", reservation
                            )
                        except Exception:
                            pass
                    continue
                if _order_refresh_conflicts(
                    order,
                    refreshed,
                    full,
                    expected_order_side,
                    expected_position_side,
                    _exchange_id(self.ex),
                    expected_reduce_only=False,
                    allow_one_way_position_side=True,
                    expected_client_id=expected_client_id,
                    expected_amount=requested_amount,
                ):
                    refresh_conflict = True
                    break
                if refreshed:
                    latest_order = refreshed
                rf = self._safe_float(refreshed.get("filled"), 0.0)
                if rf > 0:
                    price_verified = False
                    for key in ("average",):
                        fv = self._safe_float(refreshed.get(key), 0.0)
                        if fv > 0:
                            fill = fv
                            price_verified = True
                            break
                    _private_choice(refreshed, 'order_refresh')
                    if refreshed_entry_order is not None:
                        refreshed_entry_order.append(refreshed)
                    return rf, fill, False, (
                        "order_refresh" if price_verified else "order_refresh_unpriced"
                    )
        if refresh_conflict:
            try:
                from core.logger import log_event

                log_event(
                    f"[{self.BOT_NAME}] {full}: entry order refresh conflict; "
                    "ignoring refresh and using position-only recovery",
                    "ERROR",
                )
            except Exception:
                pass

        pos, unavailable = self._fetch_exchange_position(
            full,
            expected_position_side,
        )
        if pos:
            from bot_utils.futures_order import _position_contracts_abs

            contracts = _position_contracts_abs(pos)
            if contracts is None:
                _private_choice(pos, 'position')
                return 0.0, fill, True, "position_quantity_unverified"
            price_verified = False
            for key in ("entryPrice", "entry_price"):
                fv = self._safe_float(pos.get(key), 0.0)
                if fv > 0:
                    fill = fv
                    price_verified = True
                    break
            _private_choice(pos, 'position')
            return contracts, fill, False, "position" if price_verified else "position_unpriced"
        if refresh_conflict:
            return 0.0, fill, True, "order_refresh_conflict"
        if oid and not _order_confirmed_terminal_zero_fill(latest_order):
            return 0.0, fill, True, "order_status_unknown"
        return 0.0, fill, unavailable, "none"

    def _rollback_untracked_live_entry(
        self,
        base: str,
        full: str,
        side: str,
        amount: float,
        leverage: float,
        reason: str,
        *,
        entry_id: str = "",
    ) -> bool:
        """Close a live leg when durable state could not be written."""
        from core.logger import log_event
        from bot_utils import create_order_with_retry, verify_position_closed
        from config.exchange_config import reduce_only_params, safe_amount_to_precision

        try:
            amt = CrossBot._precision_amount_or_none(
                safe_amount_to_precision(self.ex, full, amount)
            )
            if amt is None:
                log_event(
                    f"[{self.BOT_NAME}] {base}: cannot rollback untracked "
                    f"{side} leg ({reason}) - invalid precision amount",
                    "ERROR",
                )
                return False
        except Exception:
            amt = CrossBot._precision_amount_or_none(amount)
            if amt is None:
                log_event(
                    f"[{self.BOT_NAME}] {base}: cannot rollback untracked "
                    f"{side} leg ({reason}) - invalid raw amount",
                    "ERROR",
                )
                return False
        if amt <= 0:
            log_event(
                f"[{self.BOT_NAME}] {base}: cannot rollback untracked "
                f"{side} leg ({reason}) - invalid amount",
                "ERROR",
            )
            return False
        pos_side = "long" if side == "LONG" else "short"
        close_side = "sell" if side == "LONG" else "buy"
        lev_int = max(1, int(math.ceil(float(leverage or 1.0))))
        try:
            create_order_with_retry(
                self.ex,
                full,
                close_side,
                amt,
                params=reduce_only_params(
                    position_side=pos_side,
                    margin_mode="cross",
                    leverage=lev_int,
                ),
                shutdown_event=self._shutdown_event,
                action_label=f"cross rollback untracked {base}",
                log_event=log_event,
            )
            closed, remaining = verify_position_closed(
                self.ex,
                full,
                expected_position_side=side,
            )
            if closed:
                cleaned = self._cleanup_untracked_entry_state(
                    base,
                    reason,
                    entry_id=entry_id,
                )
                if cleaned is not True:
                    log_event(
                        f"[{self.BOT_NAME}] {base}: rollback verified flat "
                        "but durable claim/state cleanup is incomplete",
                        "ERROR",
                    )
                    return False
                log_event(
                    f"[{self.BOT_NAME}] {base}: untracked {side} leg "
                    f"rollback verified flat ({reason})",
                    "WARN",
                )
                if entry_id:
                    try:
                        from trading.entry_lifecycle import emit_entry_lifecycle

                        emit_entry_lifecycle(
                            entry_id,
                            bot=self.BOT_NAME,
                            symbol=base,
                            stage="aborted",
                            mode="LIVE",
                            reason="state_write_rollback_verified",
                            direction=side,
                        )
                    except Exception:
                        pass
                return True
            log_event(
                f"[{self.BOT_NAME}] {base}: rollback close not verified "
                f"(remaining {remaining:g}) - claim kept for reconcile",
                "ERROR",
            )
            return False
        except Exception as exc:
            self._log_error(f"cross rollback untracked {base}", exc)
            log_event(
                f"[{self.BOT_NAME}] {base}: rollback close failed after "
                f"state write failure - claim kept for reconcile: {exc}",
                "ERROR",
            )
            return False

    def _heal_provisional_leg(self, base: str, d: dict) -> bool:
        if d.get("entry_price_unverified") is True:
            from core.futures_bot_reconcile import _heal_futures_entry_price_basis
            return _heal_futures_entry_price_basis(self, base, d)
        from core.logger import log_event

        full = f"{base}/USDT:USDT"
        inflight_active = _entry_inflight_active(
            self, base, d.get("entry_inflight_until")
        )
        recovery_blocked = (
            self._entry_recovery_runtime_health().get("ok") is False
        )
        expected_side = CrossBot._safe_exchange_text(
            d.get("position_type")
        ).upper()
        pos, unavailable = self._fetch_exchange_position(full, expected_side)
        if pos is None:
            if inflight_active or recovery_blocked:
                return False
            if unavailable:
                return False
            log_event(f"[{self.BOT_NAME}] {base}: provisional leg had no "
                      f"exchange position - removing stale claim", "WARN")
            try:
                from bot_utils.trade_state import remove_with_restore_fields

                remove_with_restore_fields(
                    self.state,
                    base,
                    {},
                    expected_row=d,
                )
            except Exception:
                pass
            return False

        actual_side = self._exchange_position_type(pos)
        if expected_side in {"LONG", "SHORT"}:
            if not actual_side:
                log_event(
                    f"[{self.BOT_NAME}] {base}: provisional leg side could "
                    f"not be verified from exchange - kept fail-closed",
                    "WARN",
                )
                return False
            if actual_side != expected_side:
                log_event(
                    f"[{self.BOT_NAME}] {base}: provisional side mismatch "
                    f"(state {expected_side}, exchange {actual_side}) - "
                    f"kept fail-closed for reconcile/manual review",
                    "ERROR",
                )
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
        try:
            from bot_utils import futures_contract_size_or_none

            cs = futures_contract_size_or_none(self.ex, full)
        except Exception:
            cs = self._safe_float(d.get("contract_size"), 0.0)
        cs = self._safe_float(cs, 0.0)
        leverage = self._safe_float(d.get("leverage"), 0.0)
        if cs <= 0.0 or leverage <= 0.0:
            log_event(
                f"[{self.BOT_NAME}] {base}: provisional leg money metadata "
                "could not be verified - kept fail-closed",
                "ERROR",
            )
            return False

        from bot_utils import filled_margin_usdt

        margin, margin_verified = filled_margin_usdt(contracts, cs, entry, leverage)
        if margin_verified is not True or self._safe_float(margin, 0.0) <= 0.0:
            return False

        from bot_utils.trade_state import (
            _same_position_generation,
            update_many_if_current,
        )

        persisted = update_many_if_current(
            self.state,
            base,
            {
                "buy": entry,
                "highest": max(self._safe_float(d.get("highest"), entry), entry),
                "last_price": entry,
                "amount": contracts,
                "original_amount": contracts,
                "contract_size": cs,
                "invested_usdt": margin,
                "provisional": False,
            },
            d,
        )
        if persisted is not True:
            log_event(
                f"[{self.BOT_NAME}] {base}: exchange position verified, but "
                "durable provisional-state healing failed",
                "ERROR",
            )
            return False
        getter = getattr(self.state, "get", None)
        if callable(getter):
            current = getter(base)
            if not _same_position_generation(current, d):
                return False
        log_event(f"[{self.BOT_NAME}] {base}: provisional leg verified "
                  f"from exchange position ({contracts:g} contracts)", "WARN")
        return True

    def _cross_sim_roundtrip_fee(self, full_symbol: str, notional: float) -> float:
        if notional <= 0:
            return 0.0
        try:
            from bot_utils.fee_math import taker_fee_rate
            rate = taker_fee_rate(self.ex, full_symbol)
        except Exception:
            rate = 0.001
        return round(max(0.0, notional * rate * 2.0), 6)

    def _telegram_enabled(self) -> bool:
        return not bool(getattr(self, "simulation", True))

    def _cross_sim_base_depth(self, full_symbol: str, book: dict, side: str) -> list[tuple[float, float]]:
        """Read up to five verified venue levels in base units for paper fills."""
        from bot_utils import futures_contract_size_or_none

        venue = getattr(self.ex, "id", None)
        if venue not in ("mexc", "bitget", "binance", "binanceusdm"):
            return []
        contract_size = futures_contract_size_or_none(self.ex, full_symbol)
        if contract_size is None or (contract_size != 1.0 and venue != "mexc"):
            return []
        levels = (book or {}).get("bids" if side == "sell" else "asks") or []
        depth = []
        for level in levels[:5]:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                return []
            price = CrossBot._safe_positive_price(level[0])
            amount = CrossBot._safe_positive_price(level[1]) * contract_size
            if price <= 0 or not math.isfinite(amount) or amount <= 0:
                return []
            if depth and (price < depth[-1][0] if side == "buy" else price > depth[-1][0]):
                return []
            depth.append((price, amount))
        return depth

    def _clamp_cross_sim_costs(self, full_symbol: str, d: dict,
                               close_fee: float, funding: float,
                               log_event=None) -> tuple[float, float]:
        """Cross SIM stores amount in coins, while inherited futures helpers
        treat amount as contracts. Low-price coins can therefore inflate costs
        by contract_size. Keep paper costs tied to the actual leg notional."""
        if not self.simulation:
            return close_fee, funding
        notional = self._notional_from_state(d)
        if notional <= 0:
            return 0.0, 0.0
        expected_fee = self._cross_sim_roundtrip_fee(full_symbol, notional)
        fee_cap = max(expected_fee * 5.0, notional * 0.02)
        funding_cap = notional * 0.20
        def _cost(value) -> float:
            if isinstance(value, bool):
                return 0.0
            try:
                parsed = float(value or 0.0)
            except (TypeError, ValueError, OverflowError):
                return 0.0
            return parsed if math.isfinite(parsed) else 0.0

        fee = _cost(close_fee)
        fund = _cost(funding)
        if fee < 0 or fee > fee_cap:
            if log_event:
                log_event(f"[{self.BOT_NAME}] SIM cost clamp {full_symbol}: "
                          f"fee {fee:.4f} -> {expected_fee:.4f}", "WARN")
            fee = expected_fee
        if abs(fund) > funding_cap:
            if log_event:
                log_event(f"[{self.BOT_NAME}] SIM cost clamp {full_symbol}: "
                          f"funding {fund:.4f} -> 0.0000", "WARN")
            fund = 0.0
        return fee, fund

    def _prepare_cross_sim_pending_accounting(
        self,
        base: str,
        row: dict,
        *,
        log_event,
    ) -> dict | None:
        """Make a legacy CROSS-SIM full-close marker replayable.

        Older/failed shutdown accounting can leave only
        ``accounting_pending`` plus the original paper-position fields.  SIM
        has no physical exchange exposure, so its stored last/entry price is
        sufficient deterministic close evidence.  LIVE remains fail-closed
        and never enters this recovery path.
        """
        if not self.simulation or row.get("accounting_pending") is not True:
            return None
        from bot_utils.trade_state import validated_close_accounting_mode_or_none

        if validated_close_accounting_mode_or_none(row, self.simulation) is not True:
            log_event(
                f"[{self.BOT_NAME}] {base}: pending accounting mode mismatch; "
                "state kept for recovery",
                "ERROR",
            )
            return None

        def _finite_pending_number(key: str, *, minimum=None) -> bool:
            value = row.get(key)
            if isinstance(value, bool):
                return False
            try:
                parsed = float(value)
            except (TypeError, ValueError, OverflowError):
                return False
            return math.isfinite(parsed) and (
                minimum is None or parsed >= minimum
            )

        marker_financials_valid = (
            CrossBot._safe_positive_price(
                row.get("accounting_pending_sell_price")
            ) > 0
            and row.get("accounting_pending_funding_unverified") is not True
            and row.get("entry_funding_window_unverified") is not True
            and _finite_pending_number("accounting_pending_profit_pct")
            and _finite_pending_number("accounting_pending_profit_usdt")
            and _finite_pending_number(
                "accounting_pending_fees_usdt", minimum=0.0
            )
            and _finite_pending_number("accounting_pending_funding_paid")
        )
        marker_sanity_reason = "invalid marker financials"
        if marker_financials_valid:
            try:
                from core.database import trade_pnl_sanity_reason

                marker_sanity_reason = trade_pnl_sanity_reason(
                    profit_pct=row.get("accounting_pending_profit_pct"),
                    profit_usdt=row.get("accounting_pending_profit_usdt"),
                    invested_usdt=row.get("invested_usdt"),
                    is_futures=True,
                    leverage=row.get("leverage"),
                    fees_usdt=row.get("accounting_pending_fees_usdt"),
                    funding_paid=row.get("accounting_pending_funding_paid"),
                )
            except Exception:
                marker_sanity_reason = "marker sanity unavailable"
        if marker_financials_valid and marker_sanity_reason is None:
            # A complete write-ahead marker is the authoritative close
            # evidence.  Replaying it must not replace exact values with a
            # reconstruction from the surviving position snapshot. Ancillary
            # MFE/MAE fields may be filled by the normal replay path.
            return dict(row)

        if "accounting_pending_liquidation_price" in row:
            log_event(f"[{self.BOT_NAME}] {base}: invalid frozen close accounting; "
                      "state kept for recovery", "ERROR")
            return None

        close_price = (
            CrossBot._safe_positive_price(
                row.get("accounting_pending_sell_price")
            )
            or CrossBot._safe_positive_price(row.get("last_price"))
            or CrossBot._safe_positive_price(row.get("buy"))
        )
        entry = CrossBot._safe_positive_price(row.get("buy"))
        margin = CrossBot._safe_float(
            self, row.get("invested_usdt"), 0.0
        )
        leverage = CrossBot._safe_float(self, row.get("leverage"), 1.0)
        position_type = CrossBot._safe_exchange_text(
            row.get("position_type")
        ).upper()
        if (
            close_price <= 0
            or entry <= 0
            or margin <= 0
            or leverage <= 0
            or position_type not in {"LONG", "SHORT"}
        ):
            log_event(
                f"[{self.BOT_NAME}] {base}: incomplete SIM accounting marker "
                "has invalid recovery inputs; state kept fail-closed",
                "ERROR",
            )
            return None

        from bot_utils.futures_math import calc_unrealized_pnl, price_move_pct
        from core.logger import _date as _utc

        gross_pnl, _ = calc_unrealized_pnl(
            entry, close_price, margin, leverage, position_type
        )
        move_pct = price_move_pct(
            entry, close_price, position_type
        )
        full_symbol = f"{base}/USDT:USDT"
        notional = self._notional_from_state(row)
        total_fees = self._cross_sim_roundtrip_fee(full_symbol, notional)
        funding = CrossBot._safe_float(
            self, row.get("funding_paid"), 0.0
        )
        total_fees, funding = self._clamp_cross_sim_costs(
            full_symbol,
            row,
            total_fees,
            funding,
            log_event=log_event,
        )
        net_pnl = round(gross_pnl - total_fees - funding, 4)
        mfe_pct = max(
            CrossBot._safe_float(
                self, row.get("max_profit_pct"), move_pct
            ),
            move_pct,
        )
        mae_pct = min(
            CrossBot._safe_float(
                self, row.get("min_profit_pct"), move_pct
            ),
            move_pct,
        )
        pending_fields = {
            "accounting_pending": True,
            "accounting_pending_reason": (
                row.get("accounting_pending_reason")
                or "Cross SIM legacy close recovery"
            ),
            "accounting_pending_sell_price": close_price,
            "accounting_pending_sell_time": (
                row.get("accounting_pending_sell_time") or _utc()
            ),
            "accounting_pending_profit_pct": move_pct,
            "accounting_pending_profit_usdt": net_pnl,
            "accounting_pending_fees_usdt": total_fees,
            "accounting_pending_funding_paid": funding,
            "accounting_pending_exchange_order_id": row.get(
                "accounting_pending_exchange_order_id"
            ),
            "accounting_pending_mfe_pct": mfe_pct,
            "accounting_pending_mae_pct": mae_pct,
            "accounting_pending_giveback_pct": max(0.0, mfe_pct - move_pct),
            "accounting_pending_entry_quality_score": row.get(
                "entry_quality_score"
            ),
            "accounting_pending_entry_quality_label": row.get(
                "entry_quality_label"
            ),
            "accounting_pending_entry_quality_reasons": row.get(
                "entry_quality_reasons"
            ),
            "accounting_pending_funding_unverified": False,
            "entry_funding_window_unverified": False,
        }
        try:
            from bot_utils.trade_state import (
                same_position_generation,
                update_many_if_current,
            )

            persisted = update_many_if_current(
                self.state, base, pending_fields, row,
                require_unchanged_row=True,
            )
            getter = getattr(self.state, "get", None)
            current = getter(base) if persisted and callable(getter) else None
            persisted = (
                isinstance(current, dict)
                and validated_close_accounting_mode_or_none(current, self.simulation) is True
                and current.get("buy_time") == row.get("buy_time")
                and (same_position_generation(current, row) or current == {**row, **pending_fields})
                and all(current.get(key) == value for key, value in pending_fields.items())
            )
        except Exception as exc:
            persisted = False
            self._log_error(
                f"cross SIM pending-accounting repair {base}", exc
            )
        if persisted is not True:
            log_event(
                f"[{self.BOT_NAME}] {base}: repaired SIM accounting marker "
                "was not durable; state kept fail-closed",
                "ERROR",
            )
            return None
        return current

    def _retry_cross_sim_pending_accounting(
        self,
        base: str,
        row: dict,
        *,
        log_event,
    ) -> bool:
        if not self.simulation or row.get("accounting_pending") is not True:
            return False
        from core.futures_bot_reconcile import (
            _defer_offline_accounting_retry,
            _offline_accounting_retry_due,
        )

        if not _offline_accounting_retry_due(row):
            return False
        expected_fields = {"buy_time": row.get("buy_time"), "accounting_pending": True}
        prepared = CrossBot._prepare_cross_sim_pending_accounting(
            self,
            base,
            row,
            log_event=log_event,
        )
        if prepared is None:
            _defer_offline_accounting_retry(self, base, row, expected_fields=expected_fields)
            return False
        self._close_leg(base, prepared, reason="pending accounting retry")
        recovered = not self.state.has(base)
        if not recovered:
            current = self.state.get(base)
            from bot_utils.trade_state import same_position_generation

            if same_position_generation(current, prepared):
                _defer_offline_accounting_retry(self, base, current, expected_fields=expected_fields)
        return recovered

    def _maybe_persist_funding_for_all(self, trades: dict,
                                       now_epoch: float) -> None:
        if not self.simulation:
            return super()._maybe_persist_funding_for_all(trades, now_epoch)
        try:
            from bot_utils.futures_funding import estimate_funding_paid
            from bot_utils.trade_state import update_many_if_current
        except Exception:
            return

        def _finite_money(value):
            if isinstance(value, bool):
                return None
            try:
                parsed = float(value)
            except (TypeError, ValueError, OverflowError):
                return None
            return parsed if math.isfinite(parsed) else None

        for base, d in (trades or {}).items():
            try:
                next_check = CrossBot._safe_float(
                    self, d.get("funding_next_check_at"), 0.0)
                if _funding_refresh_active(self, base, next_check):
                    continue

                current_raw = d.get("funding_paid")
                current = _finite_money(current_raw)
                update = {
                    "funding_next_check_at": (
                        now_epoch + self._FUNDING_REFRESH_INTERVAL_SEC
                    )
                }

                full = f"{base}/USDT:USDT"
                notional = self._notional_from_state(d)
                realized = None
                if notional > 0:
                    realized = _finite_money(estimate_funding_paid(
                        self.ex, full, d.get("buy_time", ""), notional, d.get("position_type", "LONG"),
                    ))
                    if realized is not None:
                        _fee, realized = self._clamp_cross_sim_costs(full, d, 0.0, realized)
                        realized = _finite_money(realized)
                if realized is None:
                    if current is None:
                        update["funding_paid"] = 0.0
                elif current is None or realized != current:
                    update["funding_paid"] = realized
                # Both monitor and rebalance may refresh the same leg. A newer
                # write or a changed position makes this calculation obsolete.
                update_many_if_current(self.state, base, update, d, require_unchanged_row=True)
            except Exception as e:
                try:
                    self._log_error(f"cross sim funding-refresh {base}", e)
                except Exception:
                    pass

    def _funding_ok(self, full_symbol: str, max_pct: float) -> bool:
        """Keep the market-neutral book out of extreme-funding coins (which bleed
        funding on BOTH legs and wreck the thin edge). Unknown funding is not a
        valid new-entry signal; skip the coin and let the screener pick another."""
        if max_pct <= 0:
            return True
        try:
            from config.exchange_config import safe_fetch_funding_rate
            from trading.original_cross_runtime_capture import invoke_original_cross_market_funding
            fr = invoke_original_cross_market_funding(
                self, safe_fetch_funding_rate, (self.ex, full_symbol),
                dict(endpoint="cross_fetch_funding_rate"))
            if not isinstance(fr, dict) or "fundingRate" not in fr:
                return False
            raw_rate = fr.get("fundingRate")
            if raw_rate is None or isinstance(raw_rate, bool):
                return False
            rate = float(raw_rate)
            if not math.isfinite(rate):
                return False
            try:
                base = full_symbol.split("/")[0].upper()
                cache = getattr(self, "_cross_funding_pct", None)
                if not isinstance(cache, dict):
                    cache = {}
                    setattr(self, "_cross_funding_pct", cache)
                from trading.original_cross_runtime_capture import record_original_cross_funding_write
                cache[base] = rate * 100.0
                record_original_cross_funding_write(self)
            except Exception:
                pass
            return abs(rate) * 100.0 <= max_pct
        except Exception:
            return False

    #  Rebalance cadence (anchored, not per-restart) 
    def _rebalance_interval_sec(self) -> int:
        try:
            hours = float(self.C("XSEC_REBALANCE_HOURS", 48))
        except (TypeError, ValueError, OverflowError):
            hours = 48.0
        if (
            not math.isfinite(hours)
            or not hours.is_integer()
            or not 6.0 <= hours <= 336.0
        ):
            hours = 48.0
        return int(hours) * 3600

    def _cross_risk_scope(self) -> str:
        return risk_scope(simulation=self.simulation,
                          exchange_id=getattr(self.ex, "id", None),
                          api_key_identifier=getattr(self.ex, "apiKey", None))

    def _install_cross_risk_payload(self, raw: str) -> None:
        slot, recent, crash_flat = _decode_rebalance_state(raw)
        payload = json.loads(raw)
        if payload["schema"] != 3:
            raise ValueError("risk migration required")
        risk = validate_risk_evidence(payload["risk"])
        if risk["scope"] != CrossBot._cross_risk_scope(self):
            raise ValueError("risk scope mismatch")
        self._cross_risk_raw=raw
        self._last_rebalance_slot = slot
        self._recent_rebalance_returns = recent
        self._cross_crash_flat = crash_flat
        self._force_token_applied = payload.get("applied_manual_token")
        self._cross_risk_evidence = risk
        self._cross_risk_migration_state = (
            "pending_apply_recovery" if risk["pending"] is not None else "verified"
        )
        self._rebalance_state_loaded = True
        self._rebalance_state_load_error = ""


    def _cross_reconcile_entries(self, owner, operation_id, *, phase, startup_cutoff=None,
                                 last_reconciliation=None):
        from core.logger import log_event

        close_generation = owner.close_mutation_generation
        terminal_entries = {}
        recovery_ok, generation = self._refresh_entry_recovery_barrier(
            log_event, context="periodic" if phase == "reconcile" else phase,
            terminal_entries=terminal_entries,
        )
        reconciled = None
        if (recovery_ok or terminal_entries or last_reconciliation is None
                or time.monotonic() - last_reconciliation >= float(self.RECONCILE_INTERVAL_SEC)):
            if phase == "shutdown":
                reconciled = self._startup_reconciliation(
                    telemetry_phase="reconcile", during_shutdown=True,
                )
            else:
                reconciled = self._startup_reconciliation(telemetry_phase=phase)
        if reconciled:
            if terminal_entries:
                from trading.cross_rebalance_recovery import finalize_closed_entries

                finalize_closed_entries(self, operation_id, generation, close_generation, terminal_entries)
            recovery_ok = self._finalize_qualified_zero_fill_recoveries(log_event, reconciliation_ok=True)
            if startup_cutoff is not None:
                self._finalize_interrupted_candidates(log_event, reconciliation_ok=True,
                                                     startup_cutoff=startup_cutoff)
        complete = self._complete_entry_recovery_barrier(
            generation, recovery_ok=recovery_ok, reconciliation_ok=bool(reconciled),
        )
        return reconciled, complete, generation

    def _cross_reconcile_runtime_entries(self, *, phase, startup_cutoff=None, last_reconciliation=None):
        from contextlib import ExitStack
        from portalocker.exceptions import AlreadyLocked
        from trading.cross_rebalance_journal import RecoveryConflict, owner_scope

        with ExitStack() as stack:
            try:
                owner = stack.enter_context(owner_scope(self))
            except (RecoveryConflict, AlreadyLocked):
                if phase == "startup":
                    self._store_entry_recovery_health({
                        "ok": False, "component": "entry_recovery", "state": "blocked",
                        "reason": "cross_owner_busy", "next_retry_seconds": 0.0,
                    }, True)
                    self._reconcile_wakeup_event.set()
                return None
            pending = self._cross_pending_operation()
            operation_id = pending["operation_id"] if pending is not None else None
            reconciled, complete, _ = self._cross_reconcile_entries(
                owner, operation_id, phase=phase, startup_cutoff=startup_cutoff,
                last_reconciliation=last_reconciliation,
            )
            return complete if phase == "shutdown" else reconciled is not None

    def _reconcile_shutdown_entries(self) -> bool | None:
        return self._cross_reconcile_runtime_entries(phase="shutdown")

    def _cross_refresh_owner_snapshot(self,operation_id=None,*,close_only=False)->bool:
        from trading import cross_rebalance_journal as journal
        from core.logger import log_event
        from core.clock import now_utc
        owner=journal.current_owner(self)
        owner.snapshot_verified=False;owner.snapshot_reconciled=False
        close_generation=owner.close_mutation_generation
        self._cross_risk_snapshot_ok=False
        cutoff=now_utc().strftime('%Y-%m-%d %H:%M:%S')
        if self.simulation:
            recovery_ok, generation = self._refresh_entry_recovery_barrier(log_event, context='cross_operation')
            reconciled = True
            complete = self._complete_entry_recovery_barrier(
                generation, recovery_ok=recovery_ok, reconciliation_ok=reconciled,
            )
        else:
            reconciled, complete, generation = CrossBot._cross_reconcile_entries(
                self, owner, operation_id, phase='cross_operation', startup_cutoff=cutoff,
            )
        if not reconciled:return False
        owner.check(self)
        owner.snapshot_operation_id=operation_id;owner.snapshot_generation=generation
        owner.snapshot_reconciled=True
        self._monitor_tick()  # Earn a current original account-risk decision.
        verified=(complete and self._cross_risk_snapshot_ok is True
            and generation==getattr(self,'_entry_recovery_generation',None)
            and close_generation==owner.close_mutation_generation)
        owner.snapshot_verified=bool(verified)
        owner.snapshot_close_generation=close_generation if verified else -1
        # A known pending exit may keep entry barriers closed. Only its old
        # generation/CID close recovery is permitted until a fresh full gate.
        return bool(verified or close_only)

    def _cross_risk_apply_allowed(self,authority=None)->bool:
        from trading import cross_rebalance_journal as journal
        try:
            if type(authority) is not _CrossApplyAuthority or authority.owner is not self or authority.active is not True:
                return False
            owner=journal.current_owner(self)
            if owner.authority is not authority or owner.nonce!=authority.owner_nonce:return False
            from core.database import get_connection
            row=journal._row(get_connection(),owner,authority.operation_id,authority.revision)
            return row['target_risk']==authority.target_payload
        except Exception:return False

    def _cross_pending_operation(self):
        try:
            from core.database import get_connection
            from trading import cross_rebalance_journal as journal
            connection=get_connection();raw=journal._raw_risk(connection);payload=journal._risk(raw)
            pending=payload['risk']['pending']
            if pending is None:return None
            row=journal.read_operation(connection,pending['id'])
            if (row is None or row['scope']!=CrossBot._cross_risk_scope(self)
                    or row['pending_risk']!=raw or row['phase'] not in journal._ACTIVE):return None
            from trading.cross_rebalance_recovery import frozen_inputs
            book, _ = frozen_inputs(row)
            if row['plan']['kind'] == 'rebalance' and CrossBot._unrankable_rebalance(book):
                self._rebalance_deferred_reason = "unrankable_pending_universe"
                return None
            return row

        except Exception as error:
            self._rebalance_deferred_reason='pending_operation_'+type(error).__name__
            return None

    def _cross_claim_operation(self,row):
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        owner=journal.current_owner(self);connection=get_connection()
        committed=journal.claim(connection,owner,operation_id=row['operation_id'],expected_revision=row['revision'])
        current=journal.read_operation(connection,row['operation_id'])
        CrossBot._install_cross_risk_payload(self,current['pending_risk'])
        authority=_CrossApplyAuthority(self,row['operation_id'],row['target_risk'],
            owner_nonce=owner.nonce,revision=committed.revision)
        owner.authority=authority
        owner.snapshot_operation_id=row['operation_id']
        return authority

    def _cross_resume_pending_closes(self, row) -> None:
        """Continue only the old closing generations of a frozen rebalance."""
        if row['phase'] != 'CLOSES' or row['plan']['kind'] != 'rebalance':
            return
        active = CrossBot._active_legs(self)
        closes = []
        for leg in row['plan']['closes']:
            base = leg['base']
            current = active.get(base)
            if (current is not None and current.get('entry_id') == leg['entry_id']
                    and current.get('position_type') == leg['side']
                    and current.get('buy_time') == leg['buy_time']):
                closes.append((base, current))
        if (not closes or self._shutdown_event.is_set()
                or (self.safe_mode is not None and self.safe_mode.is_active())):
            return

        from core.database import get_connection
        from trading.cross_rebalance_recovery import plan_has_unopened_entry_conflict

        if plan_has_unopened_entry_conflict(get_connection(), row['plan'], active, before_closes=True):
            # The monitor continues recovery of previously submitted closes and accounting.
            return
        authority = CrossBot._cross_claim_operation(self, row)
        if authority is None:
            return
        self._rebalance_in_progress = True
        try:
            for base, current in closes:
                if (self._shutdown_event.is_set()
                        or (self.safe_mode is not None and self.safe_mode.is_active())):
                    return
                self._close_leg(base, current, reason="rebalance-out")
        finally:
            self._rebalance_in_progress = False
            authority.active = False

    def _cross_after_closes(self,authority):
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        from trading.cross_rebalance_recovery import close_generations_complete
        if not CrossBot._cross_risk_apply_allowed(self,authority):return False
        owner=journal.current_owner(self)
        if (not owner.snapshot_verified or self._cross_risk_snapshot_ok is not True
                or owner.snapshot_close_generation!=owner.close_mutation_generation):
            if not CrossBot._cross_refresh_owner_snapshot(self,authority.operation_id):return False
        return close_generations_complete(self,journal.read_operation(get_connection(),authority.operation_id))

    def _cross_apply_gross_cap(self,authority,gross):
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        if not CrossBot._cross_risk_apply_allowed(self,authority):return 0.0
        row=journal.read_operation(get_connection(),authority.operation_id)
        if row['open_budget_json'] is not None:
            gross=min(gross,json.loads(row['open_budget_json'])['gross_ceiling'])
        return gross

    def _cross_apply_notional_cap(self,authority,notional):
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        owner=journal.current_owner(self)
        row=journal._row(get_connection(),owner,authority.operation_id,authority.revision)
        if row['open_budget_json'] is not None:
            notional=min(notional,json.loads(row['open_budget_json'])['notional_ceiling'])
        return notional

    def _cross_prepare_open_phase(self,authority,planned,notional,gross):
        from trading.cross_rebalance_recovery import open_budget
        return open_budget(self,authority,planned=planned,notional=notional,gross_cap=gross)

    def _cross_topup_generations_match(self, journal, connection, scope):
        from trading.cross_slot_returns import matches_slot_generations

        basis = journal.read_committed_slot_basis(connection, scope, self._cross_risk_raw)
        return matches_slot_generations(basis, CrossBot._active_legs(self))

    def _cross_opening_has_booked_identity(self, authority, planned):
        from trading.cross_rebalance_recovery import opening_has_booked_identity

        return opening_has_booked_identity(self, authority, planned)

    def _cross_count_topup_attempt(self,authority):
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        owner=journal.current_owner(self);connection=get_connection()
        row=journal._row(connection,owner,authority.operation_id,authority.revision)
        progress=journal._progress(row['progress_json'])
        if 'topup_attempt' not in progress['legs']:
            progress['legs']['topup_attempt']=dict(counted=True)
            phase='APPLYING' if row['phase']=='OPEN_READY' else row['phase']
            committed=journal.record_progress(connection,owner,operation_id=authority.operation_id,
                revision=authority.revision,phase=phase,progress=progress)
            authority.revision=committed.revision
        self._topup_attempts=journal.topup_attempts(connection,owner.scope,json.loads(row['target_risk'])['slot'])
        return self._topup_attempts

    def _cross_ready_commit(self,authority):
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        # Complete/resolve NEW entries with a current original snapshot too;
        # the pre-close/flat admission snapshot is not a post-open decision.
        if not CrossBot._cross_refresh_owner_snapshot(self,authority.operation_id):return False
        if not CrossBot._cross_after_closes(self,authority):return False
        proof=CrossBot._cross_rebalance_state_proof(self)
        if proof is None:return False
        sides=[row.get('position_type') for row in CrossBot._active_legs(self).values()]
        if any(side not in ('LONG','SHORT') for side in sides) or sides.count('LONG')!=sides.count('SHORT'):
            return False
        owner=journal.current_owner(self);connection=get_connection()
        row=journal.read_operation(connection,authority.operation_id)
        if self.simulation:
            from trading.cross_execution_policy import _marked_cross_book_is_neutral
            from trading.cross_rebalance_recovery import entries_have_booked_identity

            unopened = (leg for leg in row['plan']['entries'] if not self.state.has(leg['base']))
            if (entries_have_booked_identity(connection, unopened)
                    and not _marked_cross_book_is_neutral(self, CrossBot)):
                self._neutrality_settle_until = 0.0
                self._last_neutrality_check = 0.0
                return False
        progress=journal._progress(row['progress_json'])
        progress['legs']['completion:'+owner.nonce]=dict(state_sha256=journal._digest(proof),claims_sha256=journal.claims_digest(connection))
        if row['phase']=='CLOSES':
            committed=journal.seal_open_budget(connection,owner,operation_id=authority.operation_id,
                revision=authority.revision,budget=dict(notional_ceiling=0.0,gross_ceiling=0.0,legs=[]))
            authority.revision=committed.revision
        committed=journal.record_progress(connection,owner,operation_id=authority.operation_id,
            revision=authority.revision,phase='READY_COMMIT',progress=progress)
        authority.revision=committed.revision
        return True

    def _cross_risk_state_ready(self) -> bool:
        try:
            if getattr(self, "_rebalance_state_loaded", False) is not True:
                return False
            risk = validate_risk_evidence(getattr(self, "_cross_risk_evidence", None))
            return (
                risk["scope"] == CrossBot._cross_risk_scope(self)
                and risk["pending"] is None
                and getattr(self, "_rebalance_state_persist_pending", None) is None
                and not getattr(self, "_rebalance_state_load_error", "")
            )
        except Exception:
            return False

    def _cross_risk_entry_allowed(self,authority=None)->bool:
        if CrossBot._cross_account_opening_restricted(self):
            return False
        if not CrossBot._cross_risk_apply_allowed(self,authority):return False
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        row=journal.read_operation(get_connection(),authority.operation_id)
        owner=journal.current_owner(self)
        return (row['phase'] in ('OPEN_READY','APPLYING') and owner.snapshot_verified is True
            and owner.snapshot_operation_id==authority.operation_id
            and owner.snapshot_close_generation==owner.close_mutation_generation
            and owner.snapshot_generation==getattr(self,'_entry_recovery_generation',None)
            and self._cross_risk_snapshot_ok is True and CrossBot._entry_recovery_allows_live_open(self)
            and journal.current_entry_close_basis_complete(self))

    def _cross_account_opening_restricted(self) -> bool:
        blocked_exchange = getattr(self, "_cross_opening_restricted_exchange", None)
        return blocked_exchange is not None and blocked_exchange is self.ex and not self.simulation

    def _cross_restore_opening_restriction(self, pending) -> bool:
        """Stop a resumed basket if its frozen generation already met 6009."""
        if CrossBot._cross_account_opening_restricted(self):
            return True
        if self.simulation or pending is None or pending['phase'] != 'APPLYING':
            return False
        from bot_utils.futures_order import _exchange_id
        from core.database import get_order_intent
        from trading.cross_rebalance_recovery import matches_mexc_opening_rejection

        if _exchange_id(self.ex) != "mexc":
            return False
        for leg in pending['plan']['entries']:
            if matches_mexc_opening_rejection(get_order_intent(leg['entry_id']), leg):
                self._cross_opening_restricted_exchange = self.ex
                return True
        return False

    def _cross_retire_restricted_apply(self, pending, *, resolved_zero_fill=False) -> bool:
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal

        if pending['phase'] != 'APPLYING' or self._shutdown_event.is_set():
            return False
        operation_id = pending['operation_id']
        state = None
        if not resolved_zero_fill:
            if not CrossBot._cross_refresh_owner_snapshot(self, operation_id):
                return False
            state = CrossBot._cross_rebalance_state_proof(self)
            if state is None:
                return False
        owner = journal.current_owner(self)
        retired = journal.supersede_for_opening_restriction(
            get_connection(), owner, operation_id=operation_id,
            expected_revision=pending['revision'], state_proof=state, resolved_zero_fill=resolved_zero_fill,
        )
        if retired is None:
            return False
        CrossBot._install_cross_risk_payload(self, pending['before_risk'])
        return True

    def _cross_handle_resolved_zero_fill(self, pending) -> bool:
        from bot_utils.futures_order import _exchange_id
        from core.database import get_connection
        from trading.cross_rebalance_recovery import has_resolved_zero_fill_candidate

        if (pending is None or self.simulation or _exchange_id(self.ex) != "mexc"
                or not has_resolved_zero_fill_candidate(get_connection(), pending)):
            return False
        retired = CrossBot._cross_retire_restricted_apply(self, pending, resolved_zero_fill=True)
        self._rebalance_outcome = "deferred"
        self._rebalance_deferred_reason = (
            "resolved_zero_fill_basket_retired" if retired else "resolved_zero_fill_proof_required"
        )
        return True

    def _discard_rejected_cross_provisional(self, base: str, row: dict) -> bool:
        from bot_utils.futures_order import FuturesAccountOpeningRestricted, _exchange_id
        from bot_utils.trade_state import remove_with_restore_fields
        from core.database import get_order_intent
        from core.futures_bot_reconcile import _matches_unsubmitted_provisional_row
        from trading.entry_executor import is_persisted_mexc_cross_opening_rejection

        entry_id = row.get("entry_id")
        if _exchange_id(self.ex) != "mexc" or not isinstance(entry_id, str) or not entry_id:
            return False
        intent = get_order_intent(entry_id)
        if not is_persisted_mexc_cross_opening_rejection(intent) or intent["status"] != "FINALIZED":
            return False
        symbol = f"{base}/USDT:USDT"
        side = intent["direction"]
        reason = FuturesAccountOpeningRestricted.reason
        if (intent["symbol"] != symbol
                or not _matches_unsubmitted_provisional_row(
                    row, entry_id, intent["client_order_id"], side, retry_abort_reason=reason,
                )):
            return False
        position, unavailable = self._fetch_exchange_position(symbol, "")
        if position is not None or unavailable:
            return False
        return remove_with_restore_fields(self.state, base, {
            "entry_aborted": True, "entry_abort_reason": reason,
        }, expected_row=row, require_unchanged_row=True)

    def _begin_cross_risk_apply(self,kind,slot,target_payload,through,*,book=None,params=None,
                                sym_map=None,prices=None,planned=None,selection_state_proof=None,
                                selection_interval_seconds=None):
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        from trading.cross_rebalance_recovery import make_plan
        owner=journal.current_owner(self);connection=get_connection()
        before=journal._raw_risk(connection);old=journal._risk(before)
        target=journal._risk(target_payload)
        if (old['risk']['pending'] is not None or old['risk']['scope']!=owner.scope
                or target['risk']['scope']!=owner.scope or target['risk']['pending'] is not None
                or target['risk']['cursor']!=through or through<old['risk']['cursor']
                or target['slot']!=slot or slot<old['slot']):return None
        operation_id=uuid.uuid4().hex
        plan=make_plan(self,operation_id=operation_id,kind=kind,target_payload=target_payload,
            book=book,params=params,sym_map=sym_map,prices=prices,planned=planned)
        if self.simulation:
            observed = owner.sim_rank_observation
            owner.sim_rank_observation = (operation_id, *observed[1:]) if observed and observed[0] is book else None
            if CrossBot._uses_research_slot_evidence(self):
                from trading.cross_sim_boundary_marks import freeze_boundary_marks, validate_boundary_marks
                from trading.cross_sim_slot_ranking import RETENTION_BUFFER3, encode_slot_ranking

                if (selection_state_proof is None
                        or plan["before_state_sha256"] != journal._digest(selection_state_proof)):
                    return None
                rank_json = None
                if not book.is_flat:
                    if owner.sim_rank_observation is None:
                        return None
                    try:
                        rank_json = encode_slot_ranking(owner.sim_rank_observation[1], plan)
                    except ValueError:
                        return None
                plan["version"] = 3
                strategy = RETENTION_BUFFER3 if self._cross_retention_buffer3 else "baseline"
                plan["sim_retention"] = {"strategy": strategy, "rank_json": rank_json,
                                         "schedule_seconds": selection_interval_seconds,
                                         "receipt_floor_required": True}
                if kind == "rebalance" and rank_json is not None and owner.sim_rank_observation[2] is not None:
                    plan["sim_retention"]["rank_process_build"] = owner.sim_rank_observation[2]
                boundary_marks = freeze_boundary_marks(owner.sim_boundary_observation, prices, sym_map, plan, slot)
                if boundary_marks is not None:
                    plan["sim_retention"]["boundary_marks"] = boundary_marks
                    try:
                        validate_boundary_marks(plan, slot)
                    except ValueError:
                        del plan["sim_retention"]["boundary_marks"]
        try:
            plan_raw = journal._plain(plan, limit=journal._MAX_PLAN)
        except ValueError:
            if plan.get("sim_retention", {}).pop("boundary_marks", None) is None:
                raise
            plan_raw = journal._plain(plan, limit=journal._MAX_PLAN)
        plan_sha = journal._digest(plan_raw)
        pending_risk={**old['risk'],'pending':dict(id=operation_id,kind=kind,slot=slot,
            through=through,target_sha256=journal._digest(target_payload),plan_sha256=plan_sha,journal_revision=0)}
        raw=_encode_rebalance_state(old['slot'],_decode_rebalance_state(before)[1],old['crash_flat'],
            old.get('applied_manual_token'),risk_evidence=pending_risk,risk_schema=3)
        try:
            committed=journal.begin(connection,owner,before_risk=before,pending_risk=raw,
                target_risk=target_payload,plan=plan)
        except Exception:
            self._rebalance_state_persist_pending=dict(kind='begin',operation_id=operation_id,
                expected=before,target=raw)
            self._cross_risk_migration_state='pending_commit_readback'
            return None
        CrossBot._install_cross_risk_payload(self,raw)
        authority=_CrossApplyAuthority(self,operation_id,target_payload,
            owner_nonce=owner.nonce,revision=committed.revision)
        owner.authority=authority
        owner.snapshot_operation_id=operation_id
        return authority

    def _finish_cross_risk_apply(self,authority,*,unchanged=False,preflight_attempt=None)->bool:
        if not CrossBot._cross_risk_apply_allowed(self,authority):return False
        from core.database import get_connection
        from trading import cross_rebalance_journal as journal
        owner=journal.current_owner(self);connection=get_connection()
        row=journal.read_operation(connection,authority.operation_id)
        try:
            committed=journal.finish(connection,owner,operation_id=authority.operation_id,
                revision=authority.revision,unchanged=unchanged,preflight_attempt=preflight_attempt)
        except Exception:
            self._rebalance_state_persist_pending=dict(kind='finish',operation_id=authority.operation_id,
                expected=row['pending_risk'],target=row['before_risk'] if unchanged else row['target_risk'])
            return False
        authority.revision=committed.revision
        CrossBot._install_cross_risk_payload(self,row['before_risk'] if unchanged else row['target_risk'])
        self._rebalance_state_persist_pending=None
        return True

    def _completed_cross_flat_slot(self, slot: int) -> bool:
        if type(slot) is not int or slot < 0:
            return False
        if not CrossBot._cross_risk_state_ready(self):
            return False
        risk = self._cross_risk_evidence
        return bool(
            (self._cross_crash_flat is True and slot > self._last_rebalance_slot)
            or (slot == self._last_rebalance_slot == risk["reentry_slot"])
        )

    def _load_rebalance_state(self) -> bool:
        try:
            from trading.cross_rebalance_journal import owner_scope
            with owner_scope(self):
                """Load the crash-filter and cadence state once, failing closed."""
                try:
                    from core.database import bootstrap_cross_sim_epoch, get_connection
                    from trading.cross_rebalance_journal import (
                        RecoveryConflict, _raw_risk, has_committed_risk_target,
                    )
                    connection = get_connection()
                    try:
                        raw = _raw_risk(connection)
                    except RecoveryConflict:
                        self._cross_risk_migration_state = "migration_required"
                        if self.simulation is not True:
                            raise
                        current_slot = int(_rebalance_now_sec()) // self._rebalance_interval_sec()
                        if not bootstrap_cross_sim_epoch(
                            CrossBot._cross_risk_scope(self), current_slot
                        ):
                            raise
                        raw = _raw_risk(connection)
                    if raw:
                        slot, recent, crash_flat = _decode_rebalance_state(raw)
                        payload = json.loads(raw)
                        if payload["schema"] != 3:
                            self._cross_risk_migration_state = "migration_required"
                            raise ValueError("legacy risk evidence requires migration")
                        CrossBot._install_cross_risk_payload(self, raw)
                        if self._cross_risk_evidence["pending"] is not None:
                            return False
                    else:
                        self._cross_risk_migration_state = "migration_required"
                        raise ValueError("risk seed requires migration")
                except Exception as exc:
                    self._rebalance_state_load_error = type(exc).__name__
                    return False
                try:
                    current_slot = (
                        int(_rebalance_now_sec())
                        // self._rebalance_interval_sec()
                    )
                except Exception as exc:
                    self._rebalance_state_load_error = type(exc).__name__
                    return False
                if self.simulation is True and slot == current_slot and not recent and not crash_flat:
                    from core.database import repair_cross_sim_genesis_slot

                    if repair_cross_sim_genesis_slot(self._cross_risk_evidence["scope"], current_slot):
                        CrossBot._install_cross_risk_payload(self, _raw_risk(connection))
                        slot = self._last_rebalance_slot
                repair_future_slot = slot > current_slot and not has_committed_risk_target(
                    connection, self._cross_risk_evidence["scope"], raw,
                )
                if repair_future_slot:
                    # An uncommitted legacy marker can contain an OS-clock jump.
                    # A completed journal slot stays binding across rollback.
                    slot = current_slot
                    self._cross_risk_evidence["reentry_slot"] = None
                self._last_rebalance_slot = slot
                self._recent_rebalance_returns = recent
                self._cross_crash_flat = crash_flat
                self._rebalance_state_load_error = ""
                self._rebalance_state_loaded = True
                if repair_future_slot and not CrossBot._persist_rebalance_state(
                    self,
                    slot,
                ):
                    return False
                return True
        except Exception as error:
            self._rebalance_state_load_error=type(error).__name__
            self._cross_risk_migration_state=getattr(self,'_cross_risk_migration_state','migration_required')
            return False

    def _persist_rebalance_state(self,slot:int)->bool:
        from trading.cross_rebalance_journal import owner_scope
        with owner_scope(self):
            from core.database import get_connection
            from trading import cross_rebalance_journal as journal
            connection=get_connection();owner=journal.current_owner(self)
            expected=getattr(self,'_cross_risk_raw',None)
            if type(expected) is not str:return False
            payload=_encode_rebalance_state(slot,getattr(self,'_recent_rebalance_returns',[]),
                getattr(self,'_cross_crash_flat',False),getattr(self,'_force_token_applied',None),
                risk_evidence=validate_risk_evidence(self._cross_risk_evidence),risk_schema=3)
            try:
                if journal._raw_risk(connection)!=expected:
                    self._rebalance_state_load_error='stale standalone risk writer refused'
                    return False
                journal.persist_without_operation(connection,owner,expected_risk=expected,target_risk=payload)
            except Exception:
                self._rebalance_state_persist_pending=dict(kind='persist',operation_id=None,expected=expected,target=payload)
                return False
            CrossBot._install_cross_risk_payload(self,payload)
            self._rebalance_state_persist_pending=None
            return True

    def _retry_rebalance_state_persistence(self)->None:
        from trading.cross_rebalance_journal import owner_scope
        with owner_scope(self):
            pending=getattr(self,'_rebalance_state_persist_pending',None)
            if pending is None:return
            from core.database import get_connection
            from trading import cross_rebalance_journal as journal
            connection=get_connection();owner=journal.current_owner(self)
            raw=journal._raw_risk(connection)
            if raw==pending['target']:
                # Exact durable readback is DATA; no old COMMIT ACK is reconstructed.
                CrossBot._install_cross_risk_payload(self,raw)
                self._rebalance_state_persist_pending=None
                return
            if raw!=pending['expected']:
                self._rebalance_state_load_error='stale persistence retry refused'
                return
            if pending['kind']=='persist':
                journal.persist_without_operation(connection,owner,expected_risk=raw,target_risk=pending['target'])
                CrossBot._install_cross_risk_payload(self,pending['target'])
            elif pending['kind']=='begin':
                if journal.read_operation(connection,pending['operation_id']) is not None:
                    self._rebalance_state_load_error='ambiguous original operation remains blocked'
                    return
            # Pending finish is resumed through the original rebalance/apply caller;
            # retry never writes a stale target or replays a trading action itself.
            self._rebalance_state_persist_pending=None

    def _due_for_rebalance(self) -> bool:
        """Anchored to a fixed epoch grid AND PERSISTED across restarts.

        The consumed slot is persisted (bot_params), so a relaunch inside the
        same slot RESUMES the existing book instead of re-opening one (which
        would stack a second, unbalanced book on top). A rebalance is due only
        when the slot actually advances; a fresh DB has no marker (-1) -> the
        first run establishes the book once.
        """
        if not CrossBot._load_rebalance_state(self):
            pending=CrossBot._cross_pending_operation(self)
            return pending is not None and pending['plan']['kind']=='rebalance'
        iv = self._rebalance_interval_sec()
        slot = int(_rebalance_now_sec()) // iv
        CrossBot._retry_rebalance_state_persistence(self)
        state_unavailable = not CrossBot._load_rebalance_state(self)
        # Rebalance when the slot advances OR when we currently hold NOTHING.
        # The empty-book case cannot accumulate (nothing to stack onto), so
        # (re)establishing a book after a restart - or after the crash-filter /
        # disaster-stops emptied it - is safe and expected. A restart with a
        # HELD book in the same slot still resumes WITHOUT re-rebalancing.
        try:
            empty = (len(CrossBot._active_legs(self)) == 0)
        except Exception:
            empty = False
        if state_unavailable:
            return False
        if getattr(self, "_rebalance_state_persist_pending", None) is not None:
            return False
        if bool(getattr(self, "_cross_crash_flat", False)):
            return slot > self._last_rebalance_slot
        return slot > self._last_rebalance_slot or empty

    def _mark_rebalanced(self) -> None:
        """Persist the current slot as consumed - called only AFTER a rebalance
        actually applied a book, so an interrupted/failed rebalance retries on
        the next loop instead of being skipped until the next slot."""
        iv = self._rebalance_interval_sec()
        observed_slot = int(_rebalance_now_sec()) // iv
        previous_slot = getattr(self, "_last_rebalance_slot", -1)
        if (
            isinstance(previous_slot, bool)
            or not isinstance(previous_slot, int)
        ):
            previous_slot = -1
        # A wall-clock correction must never move the durable cadence marker
        # backwards. Otherwise the corrected clock re-enters the already
        # consumed slot and applies a second portfolio rebalance.
        slot = max(observed_slot, previous_slot)
        self._last_rebalance_slot = slot
        if not CrossBot._persist_rebalance_state(self, slot):
            exc = RuntimeError("rebalance state persistence failed")
            try:
                from core.logger import log_event
                log_event(
                    f"[{self.BOT_NAME}] rebalance state persistence failed "
                    "- retry pending",
                    "ERROR",
                )
            except Exception:
                pass
            try:
                log_error = getattr(self, "_log_error", None)
                if callable(log_error):
                    log_error("cross persist rebalance slot", exc)
            except Exception:
                pass

    def _should_topup(self) -> bool:
        """True when we hold a partial book (some legs, but UNDER target K/side)
        and the per-slot budget isn't spent. Independent of whether a rebalance
        ran THIS session - so a restart that adopted a partial book also fills."""
        if not CrossBot._load_rebalance_state(self):
            pending=CrossBot._cross_pending_operation(self)
            return pending is not None and pending['plan']['kind']=='topup'
        if CrossBot._cross_account_opening_restricted(self):
            return False
        if not CrossBot._load_rebalance_state(self):
            return False
        if self.safe_mode is not None and self.safe_mode.is_active():
            return False
        try:
            from trading.risk_manager import is_bot_paused
            paused, _why = is_bot_paused(
                self.BOT_NAME, exchange=self.ex, simulation=self.simulation)
            if paused:
                return False
        except Exception:
            # Opening missing legs is optional; if the risk layer is unavailable
            # the only safe choice is to leave the current book untouched.
            return False
        if self._topup_attempts >= self._topup_max:
            return False
        try:
            k = int(self._xsec_params().k_per_side)
        except Exception:
            return False
        active_count = len(CrossBot._active_legs(self))
        return 0 < active_count < 2 * k

    @staticmethod
    def _topup_counts(held_l, held_s, k, n_cand_l, n_cand_s):
        """How many legs to add per side to fill toward K/side without ever
        worsening neutrality: first close a one-sided gap (bring the lagging
        side up to the leading side), then add balanced pairs. Bounded by K and
        available candidates. Returns (add_long, add_short)."""
        from trading.cross_execution_policy import cross_topup_counts
        return cross_topup_counts(held_l, held_s, k, n_cand_l, n_cand_s)

    def _topup_tick(self) -> bool:
        """Run the original topup through its shared policy flow."""
        from trading.cross_execution_policy import run_cross_topup
        services = _cross_topup_services()
        return run_cross_topup(self, services=services)

    #  REBALANCE loop (reuses the 'Scan' thread) 
    def _strategy_runtime_health(self) -> dict:
        errors = max(0, int(getattr(
            self, "_cross_scan_consecutive_errors", 0) or 0))
        slot_persist_pending = (
            getattr(self, "_rebalance_slot_persist_pending", None) is not None
        )
        state_persist_pending = (
            getattr(self, "_rebalance_state_persist_pending", None) is not None
        )
        state_load_error = str(
            getattr(self, "_rebalance_state_load_error", "") or ""
        )
        crash_flat = bool(getattr(self, "_cross_crash_flat", False))
        risk_snapshot_ok = (
            getattr(self, "_cross_risk_snapshot_ok", True) is True
        )
        risk_state_ready = CrossBot._cross_risk_state_ready(self)
        rebalance_outcome = str(getattr(self, "_rebalance_outcome", "") or "")
        reason = next((code for blocked, code in (
            (CrossBot._cross_account_opening_restricted(self), "mexc_account_opening_restricted"),
            (errors > 0, "cross_scan_error"),
            (slot_persist_pending, "rebalance_slot_persist_pending"),
            (state_persist_pending, "rebalance_state_persist_pending"),
            (bool(state_load_error), "rebalance_state_load_error"),
            (not risk_snapshot_ok, "account_risk_snapshot_unavailable"),
            (not risk_state_ready, "risk_history_unready"),
            (rebalance_outcome == "deferred", "rebalance_deferred"),
        ) if blocked), "")
        raw_last_slot = getattr(self, "_last_rebalance_slot", None)
        last_slot = (
            raw_last_slot
            if isinstance(raw_last_slot, int)
            and not isinstance(raw_last_slot, bool)
            and raw_last_slot >= 0
            else None
        )
        current_slot = None
        next_rebalance_wall_ts = None
        seconds_to_next_rebalance = None
        try:
            interval = self._rebalance_interval_sec()
            now = _rebalance_now_sec()
            if (
                isinstance(interval, bool)
                or not isinstance(interval, int)
                or interval <= 0
                or not math.isfinite(now)
            ):
                raise ValueError("invalid rebalance schedule")
            current_slot = int(now) // interval
            if last_slot is not None:
                next_rebalance_wall_ts = float((last_slot + 1) * interval)
                seconds_to_next_rebalance = max(
                    0.0,
                    next_rebalance_wall_ts - now,
                )
        except Exception:
            current_slot = None
            next_rebalance_wall_ts = None
            seconds_to_next_rebalance = None
        crash_reentry_ready = bool(
            risk_state_ready
            and crash_flat
            and last_slot is not None
            and current_slot is not None
            and current_slot > last_slot
        )
        return {
            "ok": not reason,
            "reason": reason,
            "component": "cross_scan",
            "consecutive_errors": errors,
            "rebalance_slot_persist_pending": slot_persist_pending,
            "rebalance_state_persist_pending": state_persist_pending,
            "rebalance_state_load_error": state_load_error,
            "crash_flat": crash_flat,
            "account_risk_snapshot_ok": risk_snapshot_ok,
            "risk_history_ready": risk_state_ready,
            "risk_history_state": str(getattr(
                self, "_cross_risk_migration_state", "migration_required")),
            "last_rebalance_slot": last_slot,
            "current_rebalance_slot": current_slot,
            "next_rebalance_wall_ts": next_rebalance_wall_ts,
            "seconds_to_next_rebalance": seconds_to_next_rebalance,
            "crash_reentry_ready": crash_reentry_ready,
            "last_operation": str(getattr(
                self, "_cross_scan_last_operation", "") or ""),
            "rebalance_outcome": rebalance_outcome,
            "rebalance_deferred_reason": str(getattr(self, "_rebalance_deferred_reason", "") or ""),
            "manual_rebalance_pending": getattr(self, "_force_token_pending", None) is not None,
            "last_error": str(getattr(
                self, "_cross_scan_last_error", "") or ""),
            "last_error_wall_ts": getattr(
                self, "_cross_scan_last_error_wall_ts", None),
            "last_success_wall_ts": getattr(
                self, "_cross_scan_last_success_wall_ts", None),
        }

    def _record_cross_scan_success(self, operation: str) -> None:
        self._cross_scan_consecutive_errors = 0
        self._cross_scan_last_operation = operation
        self._cross_scan_last_error = ""
        self._cross_scan_last_error_wall_ts = None
        self._cross_scan_last_success_wall_ts = time.time()

    def _record_cross_scan_failure(
        self,
        operation: str,
        exc: Exception,
        *,
        redact,
    ) -> None:
        try:
            previous = max(0, int(getattr(
                self, "_cross_scan_consecutive_errors", 0) or 0))
        except (TypeError, ValueError, OverflowError):
            previous = 0
        self._cross_scan_last_operation = operation
        self._cross_scan_consecutive_errors = previous + 1
        try:
            error_text = redact(f"{type(exc).__name__}: {exc}")[:300]
        except Exception:
            error_text = type(exc).__name__
        self._cross_scan_last_error = error_text
        self._cross_scan_last_error_wall_ts = time.time()

    def _scan_loop(self):
        from core.logger import log_event, redact
        log_event("Cross rebalance-loop started "
                  f"(every {self._rebalance_interval_sec()//3600}h, anchored)", "INFO")
        # init crash-filter history + slot marker
        if not hasattr(self, "_recent_rebalance_returns"):
            self._recent_rebalance_returns: List[float] = []
        self._cross_crash_flat = False
        self._rebalance_state_loaded = False
        self._rebalance_state_load_error = ""
        self._rebalance_state_persist_pending = None
        self._rebalance_slot_persist_pending = None
        self._last_rebalance_slot = None
        CrossBot._load_rebalance_state(self)
        # Suppress the monitor's neutrality-guard while a rebalance is mid-flight
        # (the book is transiently one-sided during the sequential opens) and for
        # a short settle window afterwards.
        self._rebalance_in_progress = False
        self._neutrality_settle_until = 0.0
        self._last_rebalance_attempt = float("-inf")
        self._last_topup_attempt = float("-inf")
        self._cross_scan_consecutive_errors = 0
        self._cross_scan_last_operation = ""
        self._cross_scan_last_error = ""
        self._cross_scan_last_error_wall_ts = None
        self._cross_scan_last_success_wall_ts = None
        # Top-up: re-attempt filling missing balanced pairs within a slot when
        # the book is under target (coins claimed by other bots / partial adopt).
        self._topup_attempts = 0
        try:
            self._topup_max = int(float(self.C("XSEC_TOPUP_MAX_ATTEMPTS", 12)))
        except (TypeError, ValueError, OverflowError):
            self._topup_max = 12
        if not 1 <= self._topup_max <= 100:
            self._topup_max = 12
        # Seed the manual-force token with the CURRENT stored value so a stale
        # button press from a PREVIOUS run doesn't fire a rebalance on boot.
        self._force_token_scoped = None
        try:
            from core.database import get_param as _gp, get_param_text
            self._force_token_seen = _force_rebalance_token(
                _gp(self.BOT_NAME, "FORCE_REBALANCE", 0)
            )
            pending = get_param_text(self.BOT_NAME, "FORCE_REBALANCE_PENDING", "")
            self._force_token_pending = (
                _force_rebalance_token(pending) if pending != "" else None
            )
        except Exception:
            self._force_token_seen = None
            self._force_token_pending = None
        POLL_SEC = 30
        waiting_epoch_schedule = None
        deferred_retry = None
        retried_deferrals = set()
        while not self._shutdown_event.is_set():
            operation = "poll"
            try:
                forced = self._consume_force_rebalance()
                if forced and not CrossBot._load_rebalance_state(self):
                    if CrossBot._cross_pending_operation(self) is None:
                        raise RuntimeError("cross rebalance state unavailable")
                    # Retain the manual token, but resume the already durable
                    # operation through its own caller before any new request.
                    forced=False
                now = time.monotonic()
                rebal_ready = (
                    getattr(self, "_force_token_new", False)
                    or (now - self._last_rebalance_attempt) >= 290.0
                )
                # The audited empty epoch made no trading attempt. Give
                # its first new slot one normal poll without the old timer.
                epoch_bypass = False
                if not rebal_ready and waiting_epoch_schedule is not None:
                    wait_slot, wait_interval = waiting_epoch_schedule
                    epoch_bypass = (self._rebalance_interval_sec() == wait_interval
                        and int(_rebalance_now_sec()) // wait_interval > wait_slot)
                early_retry = (
                    deferred_retry is not None
                    and not self._cross_monitor_tick_in_progress
                    and self._cross_risk_snapshot_ok is True
                )
                if (forced or self._due_for_rebalance()) and (rebal_ready or epoch_bypass or early_retry):
                    if rebal_ready or epoch_bypass:
                        retried_deferrals.clear()
                    else:
                        retried_deferrals.add(deferred_retry)
                    # Manual force runs immediately; automatic (slot/empty)
                    # attempts are throttled so a crash-flat empty book doesn't
                    # re-fetch the whole universe on every 30s poll.
                    self._last_rebalance_attempt = now
                    self._force_token_new = False
                    waiting_epoch_schedule = None
                    deferred_retry = None
                    if forced:
                        log_event(f"[{self.BOT_NAME}] manual rebalance requested "
                                  f"- rebalancing now", "SCAN")
                    operation = "rebalance"
                    completed = self._rebalance_tick()
                    outcome = getattr(self, "_rebalance_outcome", "")
                    if completed is not True and outcome == "waiting_epoch_slot":
                        if not epoch_bypass:
                            waiting_epoch_schedule = self._rebalance_epoch_wait
                        self._cross_scan_last_operation = "waiting_epoch_slot"
                    elif completed is not True and outcome == "deferred":
                        self._cross_scan_last_operation = "rebalance_deferred"
                        # Each transient condition earns one regular poll per
                        # throttle window, even if the other occurred first.
                        reason = self._rebalance_deferred_reason
                        if (reason in ("monitor_snapshot_in_progress", "resolved_zero_fill_basket_retired")
                                and reason not in retried_deferrals):
                            deferred_retry = reason
                    elif completed is not True:
                        self._record_cross_scan_failure(
                            operation,
                            RuntimeError("rebalance incomplete"),
                            redact=redact,
                        )
                    else:
                        if forced:
                            CrossBot._ack_force_rebalance(self)
                        self._rebalance_outcome = "applied"
                        self._record_cross_scan_success(operation)
                elif (self._should_topup()
                      and (now - self._last_topup_attempt) >= 290.0):
                    # Own throttle so a rebalance-due-but-throttled partial book
                    # still gets filled instead of waiting out the rebalance gap.
                    self._last_topup_attempt = now
                    log_event(f"[{self.BOT_NAME}] top-up check: book has "
                              f"{len(CrossBot._active_legs(self))} "
                              f"leg(s) under target - filling balanced pairs", "SCAN")
                    operation = "topup"
                    topup_capture = getattr(self, '_original_cross_topup_scan_capture', None)
                    if topup_capture is None:
                        completed = self._topup_tick()
                    else:
                        try:
                            from core.original_cross_capture_service import (
                                OriginalCrossCaptureService, invoke_topup_capture_or_original,
                            )
                            if type(topup_capture) is not OriginalCrossCaptureService:
                                raise ValueError('original CROSS topup scan capture changed')
                            topup_deadline = topup_capture._topup_scan_deadline
                        except Exception:
                            completed = self._topup_tick()
                        else:
                            completed = invoke_topup_capture_or_original(
                                topup_capture, self._topup_tick,
                                deadline=topup_deadline)
                    if completed is not True:
                        self._record_cross_scan_failure(
                            operation,
                            RuntimeError("topup incomplete"),
                            redact=redact,
                        )
                    else:
                        self._record_cross_scan_success(operation)
            except Exception as e:
                self._record_cross_scan_failure(operation, e, redact=redact)
                log_event(f"Cross rebalance error: {e}", "WARN")
                self._log_error("cross rebalance", e)
            if self._shutdown_event.wait(timeout=POLL_SEC):
                return

    def _consume_force_rebalance(self) -> bool:
        """Keep a manual request pending until its rebalance completes.

        Compare identity rather than ordering: the launcher currently uses an
        epoch timestamp, and an OS clock correction must not make every later
        button press invisible until the old high-water mark is reached.
        """
        scoped = CrossBot._consume_scoped_force_rebalance(self)
        if scoped is not None:
            return scoped
        try:
            from core.database import get_param
            generation = _force_rebalance_token(
                get_param(self.BOT_NAME, "FORCE_REBALANCE", 0)
            )
        except Exception:
            return False
        if generation is None:
            return False
        pending = getattr(self, "_force_token_pending", None)
        if pending is not None and pending == getattr(self, "_force_token_applied", None):
            CrossBot._retry_rebalance_state_persistence(self)
            if getattr(self, "_rebalance_state_persist_pending", None) is None:
                CrossBot._ack_force_rebalance(self)
            return False
        seen = getattr(self, "_force_token_seen", None)
        if seen is None:
            self._force_token_seen = generation
            return False
        if generation != seen and generation != pending:
            from core.database import set_param
            set_param(self.BOT_NAME, "FORCE_REBALANCE_PENDING", generation,
                      reason="manual rebalance pending")
            self._force_token_pending = generation
            self._force_token_new = True
        return getattr(self, "_force_token_pending", None) is not None

    def _consume_scoped_force_rebalance(self) -> bool | None:
        import os

        from trading.cross_manual_rebalance import CrossRebalanceRequest, read_scoped_requests

        previous = getattr(self, "_force_token_scoped", None)
        if previous is None and getattr(self, "_force_token_pending", None) is not None:
            return None
        pid, run_id = os.getpid(), os.getenv("BOT_RUN_ID")
        simulation = getattr(self, "simulation", None)
        try:
            raw, acknowledged_raw = read_scoped_requests()
            request = CrossRebalanceRequest.decode(raw)
            if (request is None or not request.matches(pid, run_id, simulation)
                    or acknowledged_raw == raw):
                request = None
        except Exception:
            request = None
        if request is None:
            if previous is not None:
                self._force_token_scoped = None
                self._force_token_pending = None
                self._force_token_new = False
            return None
        if request != previous:
            self._force_token_scoped = request
            self._force_token_pending = request.token
            self._force_token_new = True
        if request.token == getattr(self, "_force_token_applied", None):
            CrossBot._retry_rebalance_state_persistence(self)
            if getattr(self, "_rebalance_state_persist_pending", None) is None:
                CrossBot._ack_force_rebalance(self)
            return False
        return True

    def _ack_force_rebalance(self) -> None:
        from core.database import set_param

        pending = getattr(self, "_force_token_pending", None)
        if pending is None:
            return
        scoped = getattr(self, "_force_token_scoped", None)
        if scoped is None:
            set_param(self.BOT_NAME, "FORCE_REBALANCE_PENDING", "",
                      reason="manual rebalance applied")
            self._force_token_seen = pending
        else:
            from trading.cross_manual_rebalance import ACK_PARAM

            set_param(self.BOT_NAME, ACK_PARAM, scoped.encode(),
                      reason="manual UI rebalance applied")
            self._force_token_scoped = None
        self._force_token_pending = None

    @staticmethod
    def _unrankable_rebalance(book) -> bool:
        return book.exposure_mult > 0.0 and (not book.longs or not book.shorts)

    def _rebalance_tick(self) -> bool:
        from trading.cross_rebalance_journal import owner_scope
        with owner_scope(self) as owner:
            from core.logger import log_event, log_struct
            from trading.risk_manager import is_bot_paused

            self._rebalance_outcome = "incomplete"
            self._rebalance_deferred_reason = ""

            resume_row=None
            loaded=CrossBot._load_rebalance_state(self)
            if not loaded:
                resume_row=CrossBot._cross_pending_operation(self)
            if not loaded and resume_row is None:
                self._rebalance_outcome = "deferred"
                if not self._rebalance_deferred_reason:
                    self._rebalance_deferred_reason = getattr(
                        self, "_cross_risk_migration_state", "migration_required")
                return False

            if CrossBot._cross_restore_opening_restriction(self, resume_row):
                self._rebalance_outcome = "deferred"
                self._rebalance_deferred_reason = "mexc_account_opening_restricted"
                if resume_row is not None:
                    if resume_row['phase'] == 'APPLYING':
                        CrossBot._cross_retire_restricted_apply(self, resume_row)
                    else:
                        CrossBot._cross_resume_pending_closes(self, resume_row)
                return False

            if self.safe_mode is not None and self.safe_mode.is_active():
                log_event(f"[{self.BOT_NAME}] SAFE_MODE - rebalance skipped "
                          f"({self.safe_mode.reason()})", "WAIT")
                self._rebalance_outcome = "deferred"
                self._rebalance_deferred_reason = "safe_mode"
                return False
            if CrossBot._cross_handle_resolved_zero_fill(self, resume_row):
                return False
            if not CrossBot._cross_refresh_owner_snapshot(
                self, None if resume_row is None else resume_row["operation_id"],
                close_only=resume_row is not None and resume_row["phase"] == "CLOSES",
            ):
                CrossBot._note_rebalance_monitor_overlap(self)
                return False
            if (getattr(self, "_cross_risk_snapshot_ok", True) is not True
                    and not (resume_row is not None and resume_row['phase']=='CLOSES')):
                CrossBot._note_rebalance_monitor_overlap(self)
                log_event(
                    f"[{self.BOT_NAME}] rebalance skipped - account risk snapshot "
                    "is unavailable",
                    "WAIT",
                )
                return False
            # The ordinary refresh can itself finalize a qualified zero fill.
            if CrossBot._cross_handle_resolved_zero_fill(self, resume_row):
                return False
            paused, why = is_bot_paused(
                self.BOT_NAME, exchange=self.ex, simulation=self.simulation)
            if paused:
                log_event(f"[{self.BOT_NAME}] paused: {why}", "WAIT")
                self._rebalance_outcome = "deferred"
                self._rebalance_deferred_reason = str(why or "risk_pause")[:300]
                if resume_row is not None:
                    CrossBot._cross_resume_pending_closes(self, resume_row)
                return False

            if resume_row is None:
                params=self._xsec_params()
            else:
                from trading.cross_rebalance_recovery import frozen_inputs
                book,params=frozen_inputs(resume_row)
                if resume_row['plan']['kind']!='rebalance':return False
                if self._shutdown_event.is_set():
                    self._rebalance_outcome = "deferred"
                    self._rebalance_deferred_reason = "shutdown"
                    return False
                if resume_row['phase'] == 'READY_COMMIT':
                    authority = CrossBot._cross_claim_operation(self, resume_row)
                    return CrossBot._commit_rebalance(self, authority, book, None, log_event)
            from trading.original_cross_runtime_capture import invoke_original_cross_universe
            prices, sym_map = invoke_original_cross_universe(
                self, self._fetch_universe_prices, (params.lookback_hours,))
            if self._shutdown_event.is_set():
                self._rebalance_outcome = "deferred"
                self._rebalance_deferred_reason = "shutdown"
                return False
            if not prices:
                if resume_row is not None:
                    CrossBot._cross_resume_pending_closes(self, resume_row)
                log_event(f"[{self.BOT_NAME}] no universe data - rebalance skipped "
                          f"(no new entries)", "WARN")
                return False

            from trading.original_cross_runtime_capture import invoke_original_cross_market_derive
            if resume_row is not None:
                from trading import cross_rebalance_journal as journal
                if any(sym_map.get(base) != full or base not in prices
                       for base, full in resume_row['plan']['symbol_map'].items()):
                    CrossBot._cross_resume_pending_closes(self, resume_row)
                    return False
                before_read=CrossBot._cross_rebalance_state_proof(self)
                staged_returns=_decode_rebalance_state(resume_row['target_risk'])[1]
                realized=None;crash_reentry=False
                current_slot=json.loads(resume_row['target_risk'])['slot']
            else:
                # 1. realize the PnL of the CURRENT book for the crash-filter signal,
                #    BEFORE we change it (so the filter learns from what just happened).
                before_read = CrossBot._cross_rebalance_state_proof(self)
                if before_read is None:
                    CrossBot._note_rebalance_monitor_overlap(self)
                    self._neutrality_settle_until = 0.0
                    self._last_neutrality_check = 0.0
                    self._neutrality_guard(force=True)
                    return False
                last_slot = getattr(self, "_last_rebalance_slot", None)
                interval = CrossBot._rebalance_interval_sec(self)
                current_slot = int(_rebalance_now_sec()) // interval
                if current_slot < last_slot:
                    return False
                slot_advanced = current_slot > last_slot
                cursor = self._cross_risk_evidence["cursor"]
                through_id = cursor
                realized = None
                active_legs = CrossBot._active_legs(self)
                try:
                    from core.database import get_connection
                    from trading.cross_rebalance_journal import (
                        all_moves_from_superseded_openings, is_waiting_live_epoch, read_committed_slot_basis,
                    )
                    from trading.cross_slot_returns import matches_slot_generations

                    connection = get_connection()
                    scope = self._cross_risk_evidence["scope"]
                    basis = read_committed_slot_basis(connection, scope, self._cross_risk_raw)
                    waiting_live_epoch = (
                        not self.simulation and basis is None and not slot_advanced and not active_legs
                        and is_waiting_live_epoch(connection, scope, self._cross_risk_raw)
                    )
                    closed = None
                    if slot_advanced:
                        closed = read_closed_trade_evidence(cursor, simulation=self.simulation)
                        through_id = closed.through_id
                        realized = self._book_return_since_last(
                            basis=basis, active=active_legs, closed_legs=closed.full_closes, prices=prices,
                        )
                    unexplained_moves = closed.moves if closed is not None else ()
                    if (unexplained_moves and basis == {} and not active_legs and not self.simulation
                            and len(closed.early_close_ids) == len(unexplained_moves)
                            and all_moves_from_superseded_openings(connection, scope, closed.early_close_ids)):
                        unexplained_moves = ()
                except Exception as exc:
                    self._rebalance_outcome = "deferred"
                    self._rebalance_deferred_reason = "closed_trade_evidence_" + type(exc).__name__
                    return False
                if before_read != CrossBot._cross_rebalance_state_proof(self):
                    CrossBot._note_rebalance_monitor_overlap(self)
                    return False
                if waiting_live_epoch:
                    self._rebalance_epoch_wait = (current_slot, interval)
                    self._rebalance_outcome = "waiting_epoch_slot"
                    return False
                if ((basis is None and not slot_advanced)
                        or (active_legs and not matches_slot_generations(basis, active_legs))
                        or (slot_advanced and realized is None and (basis or active_legs or unexplained_moves))):
                    self._rebalance_outcome = "deferred"
                    self._rebalance_deferred_reason = "slot_return_basis_unknown"
                    return False
                was_crash_flat = bool(getattr(self, "_cross_crash_flat", False))
                staged_returns = advance_crash_history(
                    list(self._recent_rebalance_returns),
                    realized,
                    was_crash_flat=was_crash_flat,
                    slot_advanced=slot_advanced,
                )
                crash_reentry = CrossBot._completed_cross_flat_slot(self, current_slot)

                # 2. target book from the pure signal module
                book = invoke_original_cross_market_derive(
                    self, 'target', compute_target_book, (prices, staged_returns, params),
                    dict(completed_crash_flat_slot=crash_reentry,
                         **CrossBot._sim_selection_options(self, active_legs)))
                if CrossBot._unrankable_rebalance(book):
                    self._rebalance_outcome = "deferred"
                    self._rebalance_deferred_reason = "unrankable_universe"
                    log_event(
                        f"[{self.BOT_NAME}] rebalance deferred - no rankable long/short pair",
                        "WAIT",
                    )
                    return False
            self._cross_regime_snapshot = invoke_original_cross_market_derive(
                self, 'macro', CrossBot._cross_market_structure,
                (book, prices, getattr(self, "_cross_quote_volumes", {}),
                 getattr(self, "_cross_funding_pct", {})))
            log_event(
                f"[{self.BOT_NAME}] Rebalance | exposure x{book.exposure_mult:.0f} | "
                f"long {book.longs} | short {book.shorts}", "SCAN")
            log_struct("cross_rebalance", longs=book.longs, shorts=book.shorts,
                       exposure_mult=book.exposure_mult,
                       crash_reentry=crash_reentry,
                       recent_returns=staged_returns[-params.crash_window:],
                       strategy_shadow_version="xsec_regime_v2",
                       **self._cross_regime_snapshot)

            # 3. diff target vs current and execute. Suppress the monitor's
            #    neutrality-guard for the duration + a short settle window: during
            #    the sequential opens the book is TRANSIENTLY one-sided, and the
            #    guard would otherwise trim legs the rebalance is still opening.
            #    _apply_target_book runs its OWN count-based _enforce_neutrality at
            #    the end; the monitor guard is only for drift BETWEEN rebalances.
            if resume_row is None:
                target_risk = {
                    **self._cross_risk_evidence, "cursor": through_id,
                    "pending": None,
                    "reentry_slot": current_slot if crash_reentry and not book.is_flat else None,
                }
                target_payload = _encode_rebalance_state(
                    current_slot, staged_returns, bool(book.exposure_mult <= 0.0),
                    getattr(self, "_force_token_pending", None), risk_evidence=target_risk,risk_schema=3,
                )
                authority = CrossBot._begin_cross_risk_apply(
                    self, "rebalance", current_slot, target_payload, through_id,
                    book=book,params=params,sym_map=sym_map,prices=prices,
                    selection_state_proof=before_read,
                        selection_interval_seconds=interval,
                )
            else:
                authority=CrossBot._cross_claim_operation(self,resume_row)
            if authority is None:
                return False
            if self.simulation is True and resume_row is None:
                owner.sim_slot_schedule = (authority.operation_id, interval)
            self._rebalance_in_progress = True
            completed = False
            apply_raised = False
            attempt = None
            try:
                attempt = _CrossApplyAttempt(
                    before_read, authority=authority,
                )
                if resume_row is None and before_read != CrossBot._cross_rebalance_state_proof(self):
                    return False
                from trading.original_cross_runtime_capture import invoke_original_cross_apply
                completed = invoke_original_cross_apply(
                    self, self._apply_target_book, book, params, sym_map, prices, attempt,
                )
            except BaseException:
                apply_raised = True
                raise
            finally:
                self._rebalance_in_progress = False
                authority.active = False
                if not completed:
                    unchanged_deferral = (
                        not apply_raised and type(attempt) is _CrossApplyAttempt
                        and attempt.preflight_veto and not attempt.mutation_possible
                        and attempt.before_state is not None
                        and attempt.before_state == CrossBot._cross_rebalance_state_proof(self)
                    )
                    if unchanged_deferral:
                        # No trading action was even attempted and the complete,
                        # generation-bound state is unchanged. Keep the ordinary
                        # guard's cadence; this public-data veto is no emergency.
                        self._rebalance_outcome = "deferred"
                        self._rebalance_deferred_reason = "entry_preflight"
                        authority.active = True
                        try:
                            CrossBot._finish_cross_risk_apply(self, authority, unchanged=True,preflight_attempt=attempt)
                        finally:
                            authority.active = False
                    else:
                        # A stop or exception can land after one sequential close/open.
                        # Do not persist a partial slot or suppress the notional guard.
                        try:
                            self._neutrality_settle_until = 0.0
                            self._last_neutrality_check = 0.0
                            self._neutrality_guard(force=True)
                        except Exception as recovery_error:
                            if not apply_raised:
                                raise
                            # Preserve the primary apply failure while keeping an
                            # independent recovery failure operator-visible.
                            try:
                                log_event(
                                    f"[{self.BOT_NAME}] partial-rebalance neutrality "
                                    f"recovery failed "
                                    f"({type(recovery_error).__name__})",
                                    "ERROR",
                                )
                            except Exception:
                                pass
                            try:
                                self._log_error(
                                    "cross partial-rebalance neutrality recovery",
                                    recovery_error,
                                )
                            except Exception:
                                pass
            if not completed:
                if CrossBot._cross_account_opening_restricted(self):
                    self._rebalance_outcome = "deferred"
                    self._rebalance_deferred_reason = "mexc_account_opening_restricted"
                log_event(
                    f"[{self.BOT_NAME}] rebalance apply incomplete - "
                    f"slot remains due",
                    "WARN",
                )
                return False
            return CrossBot._commit_rebalance(self, authority, book, realized, log_event)

    def _note_rebalance_monitor_overlap(self) -> None:
        if (getattr(self, "_cross_monitor_tick_in_progress", False)
                and getattr(self, "_cross_risk_snapshot_ok", False) is not True):
            self._rebalance_outcome = "deferred"
            self._rebalance_deferred_reason = "monitor_snapshot_in_progress"

    def _commit_rebalance(self, authority, book, realized, log_event) -> bool:
        if authority is None:
            return False
        # Trading has finished, but the durable operation remains the only
        # authority until its exact cursor/history/slot commit is acknowledged.
        authority.active = True
        try:
            if not CrossBot._cross_ready_commit(self, authority):
                CrossBot._note_rebalance_monitor_overlap(self)
                return False
            committed = CrossBot._finish_cross_risk_apply(self, authority)
        finally:
            authority.active = False
        if not committed:
            return False
        # Only a committed real rebalance starts a new settle period and
        # resets the in-slot top-up budget.
        self._topup_attempts = 0
        self._neutrality_settle_until = time.monotonic() + 120.0

        # 4. Telegram summary - ONE message per rebalance (not per leg: a 12-leg
        #    book would otherwise fire 12 opens + N closes = spam). CROSS sent
        #    nothing to Telegram before this.
        try:
            if self._telegram_enabled():
                from core.logger import send_telegram
                from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
                prev = (f"Prev book return: {realized * 100:+.2f}%\n"
                        if realized is not None else "")
                # Report the ACTUAL book that ended up open (read from state
                # AFTER execution), not the target. Some legs may have been
                # skipped and neutrality may trim the excess side.
                _cur = CrossBot._active_legs(self)
                act_l = sorted(b for b, d in _cur.items()
                               if d.get("position_type") == "LONG")
                act_s = sorted(b for b, d in _cur.items()
                               if d.get("position_type") == "SHORT")
                if book.is_flat or (not act_l and not act_s):
                    body = (f"[{self.BOT_NAME}] REBALANCE -> FLAT (LIVE)\n"
                            f"{prev}Crash filter active (own momentum negative) - "
                            f"all legs closed, holding cash until it recovers.")
                else:
                    tgt = ""
                    if len(act_l) < len(book.longs) or len(act_s) < len(book.shorts):
                        tgt = (f"(target {len(book.longs)}/{len(book.shorts)} - some "
                               f"legs skipped: below exchange min size / illiquid)\n")
                    body = (f"[{self.BOT_NAME}] REBALANCE (LIVE) x{book.exposure_mult:.0f}\n"
                            f"{prev}{tgt}"
                            f"LONG ({len(act_l)}): {', '.join(act_l) or '-'}\n"
                            f"SHORT ({len(act_s)}): {', '.join(act_s) or '-'}")
                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID, body)
        except Exception as _te:
            if self._telegram_enabled():
                log_event(f"[{self.BOT_NAME}] telegram rebalance summary failed: {_te}",
                          "WARN")
        return True

    #  Universe + prices 
    def _fetch_universe_prices(self, lookback: int) -> Tuple[Dict[str, List[float]], Dict[str, str]]:
        """Return ({base: [hourly closes]}, {base: full_symbol}) for the top-N
        liquid perps by volume, excluding coins claimed by ANOTHER bot."""
        from core.logger import log_event
        from core.database import is_claimed_by_other
        boundary_owner = boundary_requested = None
        if CrossBot._uses_research_slot_evidence(self):
            from trading.cross_rebalance_journal import _ACTIVE_OWNER
            from trading.cross_sim_slot_time import sample_slot_clock

            boundary_owner = _ACTIVE_OWNER.get()
            if boundary_owner is not None:
                boundary_owner.check(self)
                boundary_owner.sim_boundary_observation = None
                boundary_requested = sample_slot_clock()
        try:
            n = int(float(self.C("XSEC_UNIVERSE_SIZE", 40)))
        except (TypeError, ValueError):
            n = 40
        min_vol = self._f("MIN_VOLUME", 5_000_000.0)
        try:
            ticker_reservation = try_consume_api_call(
                "cross_fetch_tickers",
                return_reservation=True,
            )
            if not ticker_reservation:
                log_event(f"[{self.BOT_NAME}] universe scan skipped "
                          f"(API budget exhausted)", "WARN")
                return {}, {}
        except Exception as exc:
            log_event(
                f"[{self.BOT_NAME}] universe scan skipped "
                f"(API budget gate unavailable: {type(exc).__name__})",
                "WARN",
            )
            return {}, {}
        try:
            from trading.original_cross_runtime_capture import (
                begin_original_cross_market_sdk, finish_original_cross_market_sdk,invoke_original_cross_market_sdk,
                invoke_original_cross_market_guard, record_original_cross_market_active_cache,
                invoke_original_cross_market_symbol_check, invoke_original_cross_market_parse,
            )
            cross_market_ticker_target = self.ex.fetch_tickers
            cross_market_ticker_ticket = begin_original_cross_market_sdk(
                self, 'tickers', cross_market_ticker_target, ())
            tickers = invoke_original_cross_market_sdk(self,cross_market_ticker_ticket,cross_market_ticker_target)
            if not isinstance(tickers, dict) or any(
                not isinstance(symbol, str)
                or not isinstance(ticker, dict)
                or not invoke_original_cross_market_symbol_check(self, explicit_trade_symbol_matches, (ticker, symbol))
                for symbol, ticker in tickers.items()
            ):
                raise TypeError("cross ticker universe returned no ticker map")
            finish_original_cross_market_sdk(self, cross_market_ticker_ticket, tickers)
        except Exception as e:
            if isinstance(ticker_reservation, ApiCallReservation):
                try:
                    record_api_error(
                        "cross_fetch_tickers", ticker_reservation
                    )
                except Exception:
                    pass
            log_event(f"[{self.BOT_NAME}] ticker fetch failed: {e}", "WARN")
            return {}, {}
        cands = []
        for sym, t in tickers.items():
            if not sym.endswith(":USDT"):
                continue
            base = sym.split("/")[0].upper()
            # Crypto-only: skip oil/metal/index/forex/stock perps.
            if not invoke_original_cross_market_guard(
                self, _is_crypto_base, (base,),
                {"market_noncrypto": _cross_noncrypto_market(self.ex, sym)},
            ):
                continue
            # Skip markets the exchange marks inactive/suspended/delisted - opening
            # there fails (MEXC 8823) and then neutrality trims the other side,
            # shrinking the book. ccxt's `active` flag catches fully-delisted ones
            # (a "delisting-soon" perp may still read active -> the 8823 skip in
            # _open_leg remains the backstop).
            try:
                _mkt = (getattr(self.ex, "markets", {}) or {}).get(sym) or {}
                cross_market_active = _mkt.get("active")
                record_original_cross_market_active_cache(self)
                if cross_market_active is False:
                    continue
            except Exception:
                pass
            # Skip coins we marked untradeable after a delisting open-failure
            # (MEXC 8823) - a "delisting-soon" perp can still read active=True,
            # so this session/persisted exclusion is what actually keeps it out
            # and lets a replacement fill the slot.
            try:
                from core.database import is_blacklisted
                if invoke_original_cross_market_guard(self, is_blacklisted, (base, self.BOT_NAME)):
                    continue
            except Exception as exc:
                log_event(
                    f"[{self.BOT_NAME}] universe scan aborted: blacklist "
                    f"registry unavailable ({type(exc).__name__})",
                    "WARN",
                )
                return {}, {}
            raw_qv = t.get("quoteVolume")
            try:
                qv = 0.0 if isinstance(raw_qv, bool) else float(raw_qv)
            except (TypeError, ValueError, OverflowError):
                qv = 0.0
            if not math.isfinite(qv) or qv <= 0 or qv < min_vol:
                continue
            # coexistence: don't trade a coin another bot already holds
            if invoke_original_cross_market_guard(self, is_claimed_by_other,
                    (sym, self.BOT_NAME), dict(is_futures=True)):
                continue
            cands.append((qv, sym, base))
        cands.sort(reverse=True)
        cands = cands[:n]

        need = lookback + 6
        max_fund = self._f("XSEC_MAX_FUNDING_PCT", 0.1)
        skipped_fund = []
        prices: Dict[str, List[float]] = {}
        sym_map: Dict[str, str] = {}
        candle_interval_ms = 3_600_000
        accepted_candle_hour = None
        missing_funding_cache = object()
        funding_cache_before = getattr(
            self, "_cross_funding_pct", missing_funding_cache
        )
        if isinstance(funding_cache_before, dict):
            funding_cache_before = dict(funding_cache_before)
        from trading.original_cross_runtime_capture import (
            checkpoint_original_cross_universe_cache, invoke_original_cross_market_discard,
            record_original_cross_market_parse, record_original_cross_market_universe,
            invoke_original_cross_market_funding_guard,
        )
        checkpoint_original_cross_universe_cache(self)

        def discard_partial_snapshot():
            if funding_cache_before is missing_funding_cache:
                try:
                    delattr(self, "_cross_funding_pct")
                except AttributeError:
                    pass
            else:
                self._cross_funding_pct = funding_cache_before
            return {}, {}

        for _qv, sym, base in cands:
            if self._shutdown_event.is_set():
                log_event(
                    f"[{self.BOT_NAME}] partial universe discarded (shutdown)",
                    "INFO",
                )
                return invoke_original_cross_market_discard(self, discard_partial_snapshot)
            try:
                try:
                    ohlcv_reservation = try_consume_api_call(
                        "cross_fetch_ohlcv",
                        return_reservation=True,
                    )
                    if not ohlcv_reservation:
                        log_event(
                            f"[{self.BOT_NAME}] partial universe discarded "
                            f"(API budget exhausted)",
                            "WARN",
                        )
                        return invoke_original_cross_market_discard(self, discard_partial_snapshot)
                except Exception as exc:
                    log_event(
                        f"[{self.BOT_NAME}] partial universe discarded "
                        f"(API budget gate unavailable: {type(exc).__name__})",
                        "WARN",
                    )
                    return invoke_original_cross_market_discard(self, discard_partial_snapshot)
                try:
                    cross_market_bar_target = self.ex.fetch_ohlcv
                    cross_market_bar_ticket = begin_original_cross_market_sdk(
                        self, 'ohlcv', cross_market_bar_target, (sym,),
                        dict(timeframe="1h", limit=need))
                    bars = invoke_original_cross_market_sdk(self,cross_market_bar_ticket,cross_market_bar_target,(sym,),dict(timeframe="1h",limit=need))
                    if not isinstance(bars, list):
                        raise TypeError(
                            "cross OHLCV returned no candle list"
                        )
                    if any(
                        not isinstance(bar, (list, tuple)) or len(bar) < 5
                        for bar in bars
                    ):
                        raise TypeError(
                            "cross OHLCV returned a malformed candle row"
                        )
                    for bar in bars:
                        if isinstance(bar[4], bool):
                            raise ValueError(
                                "cross OHLCV returned a boolean close"
                            )
                        try:
                            close = float(bar[4])
                        except (TypeError, ValueError, OverflowError) as exc:
                            raise ValueError(
                                "cross OHLCV returned a nonnumeric close"
                            ) from exc
                        if not math.isfinite(close) or close <= 0:
                            raise ValueError(
                                "cross OHLCV returned an invalid close"
                            )
                except Exception:
                    if isinstance(ohlcv_reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "cross_fetch_ohlcv", ohlcv_reservation
                            )
                        except Exception:
                            pass
                    raise
                try:
                    from core.clock import now_ms as _clock_now_ms
                    current_time_ms = int(_clock_now_ms())
                except Exception:
                    continue
                closes = invoke_original_cross_market_parse(
                    self, parse_ohlcv_closes, (bars,),
                    dict(expected_interval_ms=candle_interval_ms, now_ms=current_time_ms))
                finish_original_cross_market_sdk(self, cross_market_bar_ticket, bars)
                record_original_cross_market_parse(
                    self, cross_market_bar_ticket, bars, closes, candle_interval_ms, current_time_ms)
                if closes is None:
                    if isinstance(ohlcv_reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "cross_fetch_ohlcv", ohlcv_reservation
                            )
                        except Exception:
                            pass
                    continue
                if len(closes) >= lookback + 1:
                    if not invoke_original_cross_market_funding_guard(
                            self, self._funding_ok, (sym, max_fund)):
                        skipped_fund.append(base)
                        continue
                    # The parser only accepts a history ending at the latest
                    # closed hour for this clock sample.
                    candle_hour = current_time_ms // candle_interval_ms
                    if accepted_candle_hour is not None and candle_hour != accepted_candle_hour:
                        log_event(f"[{self.BOT_NAME}] partial universe discarded (candle hour changed)", "WARN")
                        return invoke_original_cross_market_discard(self, discard_partial_snapshot)
                    accepted_candle_hour = candle_hour
                    prices[base] = closes
                    sym_map[base] = sym
            except Exception:
                continue
        if skipped_fund:
            log_event(f"[{self.BOT_NAME}] funding filter excluded "
                      f"{len(skipped_fund)} coin(s) > {max_fund:g}%/8h: "
                      f"{', '.join(skipped_fund[:8])}", "INFO")
        accepted = set(prices)
        self._cross_quote_volumes = {
            base: qv for qv, _symbol, base in cands if base in accepted
        }
        if boundary_requested is not None and accepted_candle_hour is not None:
            boundary_observed = sample_slot_clock()
            boundary = accepted_candle_hour * candle_interval_ms
            if (boundary_observed is not None
                    and 0 < boundary <= boundary_requested[0] <= boundary_observed[1] < boundary + candle_interval_ms):
                marks = {base: {"symbol": sym_map[base], "price": closes[-1]}
                         for base, closes in prices.items() if sym_map[base] == f"{base}/USDT:USDT"}
                boundary_owner.sim_boundary_observation = (
                    prices, sym_map, boundary, boundary_requested[0], boundary_observed[1], marks,
                )
        return record_original_cross_market_universe(self, (prices, sym_map))

    #  Equity + sizing 
    def _equity(self) -> float:
        cap = self._f("BASE_CAPITAL_USDT", 0.0)
        if cap < 0.0:
            try:
                from core.logger import log_event

                log_event(
                    f"[{self.BOT_NAME}] invalid negative BASE_CAPITAL_USDT; "
                    "skip sizing fail-closed",
                    "WARN",
                )
            except Exception:
                pass
            return 0.0
        if cap > _MAX_BASE_CAPITAL_USDT:
            try:
                from core.logger import log_event

                log_event(
                    f"[{self.BOT_NAME}] BASE_CAPITAL_USDT exceeds configured "
                    f"maximum; capped at {_MAX_BASE_CAPITAL_USDT:.0f}",
                    "WARN",
                )
            except Exception:
                pass
            cap = _MAX_BASE_CAPITAL_USDT
        if self.simulation:
            return cap if cap > 0 else 1000.0
        bal = None
        try:
            from bot_utils.balance import safe_fetch_balance_usdt
            bal = safe_fetch_balance_usdt(self.ex, error_logger=self._log_error)
        except Exception:
            bal = None
        try:
            bal = float(bal) if bal is not None else 0.0
        except (TypeError, ValueError):
            bal = 0.0
        if bal <= 0:
            try:
                from core.logger import log_event
                log_event(f"[{self.BOT_NAME}] live balance unavailable - "
                          "skip sizing fail-closed", "WARN")
            except Exception:
                pass
            return 0.0
        # Per-bot capital allocation: never size off more than the configured
        # BASE_CAPITAL_USDT, so CROSS uses only ITS share of a shared account
        # (you set 250 -> it deploys 250, not the whole wallet). 0 = use full free.
        if cap > 0:
            bal = min(bal, cap)
        return bal

    def _remaining_exposure_fraction(self, row, *, allow_unresolved_exit=False):
        if getattr(self, "simulation", False):
            return 1.0
        from bot_utils.close_fragments import cross_remaining_exposure_fraction

        return cross_remaining_exposure_fraction(row, allow_unresolved_exit=allow_unresolved_exit)

    def _snapshot_cross_legs(
        self,
        trades,
        ticker_snapshot=None,
        failed_ticker_symbols=None,
    ) -> dict:
        """{base: (entry, qty_signed, mm_rate, mark)} for the equity-aware cross
        liq. Marks from the ticker cache, mm from the exchange tier (0.01 if
        unavailable). Legs with bad/missing data are skipped - they simply don't
        contribute to the other legs' liq estimate."""
        if any(CrossBot._sim_price_basis_unverified(self, base, row)
               for base, row in trades.items()):
            return {}
        snap: Dict[str, tuple] = {}
        if failed_ticker_symbols is None:
            failed_ticker_symbols = getattr(
                self,
                "_monitor_failed_ticker_symbols",
                (),
            )
        try:
            from bot_utils import get_maintenance_margin_rate
        except Exception:
            get_maintenance_margin_rate = None
        try:
            from bot_utils import futures_contract_size_or_none
        except Exception:
            futures_contract_size_or_none = None
        for base, d in trades.items():
            try:
                entry = CrossBot._safe_positive_price(d.get("buy"))
                raw_amt = d.get("amount")
                if isinstance(raw_amt, bool):
                    continue
                amt = float(raw_amt)
                if not math.isfinite(amt):
                    continue
                remaining = CrossBot._remaining_exposure_fraction(self, d)
                if entry <= 0 or amt <= 0 or remaining is None:
                    continue
                full = f"{base}/USDT:USDT"
                tk = (
                    ticker_snapshot.get(full)
                    if isinstance(ticker_snapshot, dict)
                    else None
                )
                mark = CrossBot._ticker_price(tk)
                if mark <= 0 and full not in failed_ticker_symbols:
                    tk = self.ticker_cache.get(self.ex, full, timeout=5.0)
                    mark = CrossBot._ticker_price(tk)
                if mark <= 0:
                    continue
                # LIVE state amount is in CONTRACTS; SIM state amount is already
                # in coins because no exchange contract order exists.
                is_sim = getattr(self, "simulation", False)
                cs = 1.0
                if not is_sim:
                    raw_cs = d.get("contract_size")
                    parsed_cs = (
                        0.0
                        if isinstance(raw_cs, bool)
                        else CrossBot._safe_float(self, raw_cs, 0.0)
                    )
                    if (
                        not math.isfinite(parsed_cs)
                        or parsed_cs <= 0
                    ):
                        if futures_contract_size_or_none is None:
                            continue
                        raw_cs = futures_contract_size_or_none(self.ex, full)
                    try:
                        if isinstance(raw_cs, bool):
                            continue
                        parsed_cs = float(raw_cs)
                        if not math.isfinite(parsed_cs) or parsed_cs <= 0:
                            continue
                        cs = parsed_cs
                    except Exception:
                        continue
                coins = amt * remaining * cs
                if not math.isfinite(coins) or coins <= 0:
                    continue
                position_type = d.get("position_type", "LONG")
                if position_type not in {"LONG", "SHORT"}:
                    continue
                qty = coins if position_type == "LONG" else -coins
                mm = 0.01
                if get_maintenance_margin_rate is not None:
                    try:
                        raw_r = get_maintenance_margin_rate(self.ex, full)
                        if isinstance(raw_r, bool):
                            raw_r = 0.0
                        r = float(raw_r or 0.0)
                        if math.isfinite(r) and r > 0:
                            mm = r
                    except Exception:
                        pass
                snap[base] = (entry, qty, mm, mark)
            except Exception:
                continue
        return snap

    def _cross_rebalance_state_proof(self) -> str | None:
        """Prove a fully known generation without mutating trading state."""
        from bot_utils.trade_state import same_position_generation

        try:
            if getattr(self, "_cross_risk_snapshot_ok", False) is not True:
                return None
            if not CrossBot._entry_recovery_allows_live_open(self):
                return None
            rows = self.state.get_all()
            if not CrossBot._cross_close_basis_complete(self, rows):
                return None
            exit_health = self._exit_recovery_runtime_health(state_rows=rows)
            if not isinstance(exit_health, dict) or (
                exit_health and exit_health.get("ok") is not True
            ):
                return None
            if any(
                not isinstance(row, dict)
                or not CrossBot._is_active_leg(row)
                or not same_position_generation(row, row)
                for row in rows.values()
            ):
                return None
            return json.dumps(rows, allow_nan=False, sort_keys=True, separators=(",", ":"))
        except Exception:
            return None

    #  Diff target vs current and execute opens/closes
    def _cross_known_marked_book(self, rows):
        """Use the monitor guard's marked basis, without inventing quote age.

        These are known monitor-state marks, not freshly authenticated prices.
        Unknown marks cannot fund optional new exposure via an entry-price
        fallback. The complete state proof binds them across public preflight.
        """
        marked = {}
        for base, row in rows.items():
            if CrossBot._sim_price_basis_unverified(self, base, row):
                return None
            side = CrossBot._safe_exchange_text(row.get("position_type")).upper()
            entry = CrossBot._safe_positive_price(row.get("buy"))
            last = CrossBot._safe_positive_price(row.get("last_price"))
            margin = row.get("invested_usdt")
            lev = row.get("leverage")
            if side not in {"LONG", "SHORT"} or isinstance(margin, bool) or isinstance(lev, bool):
                return None
            try:
                margin, lev = float(margin), float(lev)
                cost = margin * lev * (last / entry) if entry > 0 else 0.0
            except (TypeError, ValueError, OverflowError):
                return None
            if (last <= 0 or not math.isfinite(margin) or margin <= 0
                    or not math.isfinite(lev) or lev <= 0
                    or not math.isfinite(cost) or cost <= 0):
                return None
            marked[base] = (side, cost)
        try:
            math.fsum(cost for _side, cost in marked.values())
        except (ValueError, OverflowError):
            return None
        return marked

    def _cross_projected_book_allows_entries(self, marked, planned, prepared,
                                            notional, gross_cap):
        """Reject known cap/drift violations before the first optional order.

        LIVE uses precision-rounded executable quote costs. SIM retains its
        notional fill model with no additional public reads. Per-leg freshness,
        limits and recovery still apply when executing the sequential plan.
        """
        if not planned:
            return True
        costs = list(marked.values())
        for base, side in planned:
            if base in marked or side not in {"LONG", "SHORT"}:
                return False
            if self.simulation:
                cost = notional
            else:
                leg = prepared.get(base)
                if type(leg) is not _CrossPreparedEntry or leg.side != side:
                    return False
                cost = leg.actual_cost
            if isinstance(cost, bool) or not math.isfinite(cost) or cost <= 0:
                return False
            costs.append((side, cost))
        try:
            gross = math.fsum(cost for _side, cost in costs)
            net = math.fsum(cost if side == "LONG" else -cost for side, cost in costs)
            tol = max(0.0, self._f("CROSS_NEUTRALITY_TOL_PCT", 15.0)) / 100.0
            allowed = (math.isfinite(gross) and math.isfinite(net)
                       and math.isfinite(gross_cap) and gross > 0
                       and gross <= gross_cap and abs(net) / gross <= tol)
        except (TypeError, ValueError, OverflowError):
            allowed = False
        if not allowed:
            from core.logger import log_event
            log_event(
                f"[{self.BOT_NAME}] known marked-book projection exceeds "
                "gross cap or neutrality tolerance - no new legs opened", "WAIT",
            )
        return allowed

    def _apply_target_book(self, book, params: XSecParams,
                           sym_map: Dict[str, str],
                           prices: Dict[str, List[float]],
                           attempt: _CrossApplyAttempt | None = None) -> bool:
        """Keep the original runtime caller; share its complete apply flow."""
        from trading.cross_execution_policy import run_cross_apply
        services = _cross_apply_services()
        return run_cross_apply(self, book, params, sym_map, prices, attempt, services=services)

    def _enforce_neutrality(self, book) -> None:
        """Use the shared original excess-leg ordering and close caller."""
        from trading.cross_execution_policy import run_cross_neutrality
        return run_cross_neutrality(self, book, services=_cross_apply_services())

    #  Leg execution (SIM-first; live uses the proven futures helpers) 
    def _cross_prepared_entry_fresh(self, prepared, full, side, notional) -> bool:
        if type(prepared) is not _CrossPreparedEntry:
            return False
        if (
            prepared.exchange is not self.ex
            or prepared.symbol != full or prepared.side != side
            or type(prepared.notional) not in (int, float)
            or type(notional) not in (int, float)
            or not math.isfinite(prepared.notional)
            or not math.isfinite(notional)
            or prepared.notional != notional or notional <= 0
            or type(prepared.receipt_monotonic) not in (int, float)
            or not math.isfinite(prepared.receipt_monotonic)
        ):
            return False
        age = time.monotonic() - prepared.receipt_monotonic
        return (
            math.isfinite(age)
            and 0.0 <= age <= _CROSS_ENTRY_PREFLIGHT_MAX_AGE_SECONDS
        )

    def _reserve_cross_entry_book(self):
        if self.simulation:
            return try_consume_api_call(
                "cross_entry_fetch_order_book", return_reservation=True,
            )
        try:
            started = time.monotonic()
            if not math.isfinite(started):
                return False
            deadline = started + _CROSS_ENTRY_BOOK_BUDGET_WAIT_SECONDS
            previous = started
            while not self._shutdown_event.is_set():
                now = time.monotonic()
                if not math.isfinite(now) or now < previous or now > deadline:
                    return False
                reservation = try_consume_api_call(
                    "cross_entry_fetch_order_book", return_reservation=True,
                    deadline_monotonic=deadline,
                )
                checked = time.monotonic()
                if not math.isfinite(checked) or not now <= checked <= deadline:
                    return False
                if reservation:
                    return reservation
                remaining = deadline - checked
                if remaining <= 0:
                    return False
                wait = getattr(self._shutdown_event, "wait", None)
                if not callable(wait) or wait(min(0.1, remaining)):
                    return False
                advanced = time.monotonic()
                if not math.isfinite(advanced) or advanced <= checked:
                    return False
                previous = advanced
            return False
        except Exception:
            return False

    @staticmethod
    def _cross_sim_book_receipt(book, symbol):
        """Optional source and receipt clocks for the book actually fetched."""
        try:
            from core.clock import try_exchange_observation_ms
            received = try_exchange_observation_ms()
            stamp = book.get("timestamp")
            if (book.get("symbol") == symbol and type(stamp) in (int, float)
                    and received is not None and stamp > 0 and float(stamp).is_integer()
                    and 0 <= received - stamp <= _CROSS_ENTRY_BOOK_MAX_SOURCE_AGE_MS):
                return stamp, received
        except Exception:
            pass
        return None

    def _cross_book_timestamp_observation(self, book):
        if self.simulation or book.get("timestamp") is None:
            # Legacy adapters may omit timestamp. Local cache age remains
            # bounded; absence is not evidence of venue-source freshness.
            return True, None
        from core.clock import now_ms
        from trading.execution_quality import _BOOK_CLOCK_FUTURE_TOLERANCE_MS

        try:
            stamp = book["timestamp"]
            now = now_ms()
            if (
                type(stamp) not in (int, float)
                or type(now) not in (int, float)
                or not math.isfinite(stamp) or stamp <= 0
                or not math.isfinite(now) or now <= 0
            ):
                return False, None
            return (
                -_BOOK_CLOCK_FUTURE_TOLERANCE_MS <= now - stamp
                <= _CROSS_ENTRY_BOOK_MAX_SOURCE_AGE_MS,
                (stamp, now),
            )
        except Exception:
            return False, None

    def _cross_entry_limits_veto(self, full, amount, cost, *, check_maximum=True,
                                 execution_terms=None) -> str:
        try:
            market = (getattr(self.ex, "markets", {}) or {}).get(full) or {}
            limits = market.get("limits")
            if limits is None:
                return ""
            if not isinstance(limits, Mapping):
                return "invalid_market_limits"
            maximum_veto = ""
            for dimension, value, reason in (
                ("amount", amount, "contract_amount"),
                ("cost", cost, "notional"),
            ):
                field = limits.get(dimension)
                if field is None:
                    continue
                if not isinstance(field, Mapping):
                    return "invalid_market_limits"
                exact_cost = dimension == "cost" and execution_terms is not None
                if exact_cost:
                    # Three float-normalized decimal operands need at most 51
                    # significant digits. Compare before any rounding to float.
                    contract_size, execution_price = execution_terms
                    with localcontext(Context(prec=60)):
                        value = (
                            Decimal(str(amount)) * Decimal(str(contract_size))
                            * Decimal(str(execution_price))
                        )
                bounds = [field.get("min"), field.get("max")]
                for index, bound in enumerate(bounds):
                    if bound is None:
                        continue
                    if isinstance(bound, bool):
                        return "invalid_market_limits"
                    numeric = float(bound)
                    if not math.isfinite(numeric) or numeric < 0:
                        return "invalid_market_limits"
                    if exact_cost:
                        # Keep published decimal-string precision. Other
                        # legacy numeric inputs retain their float conversion.
                        text = bound if type(bound) in (int, float, str, Decimal) else numeric
                        numeric = Decimal(str(text))
                        if numeric < 0:
                            return "invalid_market_limits"
                    bounds[index] = numeric

                minimum, maximum = bounds
                if minimum is not None and maximum is not None and minimum > maximum:
                    return "invalid_market_limits"
                if minimum is not None and value < minimum:
                    return f"min_{reason}"
                if check_maximum and maximum is not None and value > maximum and not maximum_veto:
                    maximum_veto = f"max_{reason}"
            return maximum_veto
        except Exception:
            return "invalid_market_limits"

    def _cross_entry_book(self, base, full, side, notional, entry_price,
                          prepared_entry=None, *, source_clock_samples=None):
        from core.logger import log_event

        #  Realistic execution + liquidity gate 
        # Use the ORDER-BOOK price you'd actually CROSS (ask for LONG, bid for
        # SHORT) so SIM reflects real slippage, not the mid/signal price. A wide
        # spread = an illiquid junk perp -> skip the leg entirely. LIVE must not
        # open without a fresh bid/ask; SIM may fall back to the signal price.
        exec_price = entry_price
        receipt_monotonic = 0.0
        sim_sample = None
        cross_market_book_ticket = None
        from trading.original_cross_runtime_capture import (
            begin_original_cross_market_sdk, finish_original_cross_market_sdk,invoke_original_cross_market_sdk,
            record_original_cross_market_book, invoke_original_cross_market_symbol_check,
        )
        book_ok = False
        arrival_book = None
        arrival_book_unavailable = False
        spread_pct = None
        max_spread = self._f("XSEC_MAX_SPREAD_PCT", 0.5)
        try:
            entry_book_reservation = None
            reuse_prepared = CrossBot._cross_prepared_entry_fresh(
                self, prepared_entry, full, side, notional,
            )
            if reuse_prepared:
                ob = prepared_entry.book
                receipt_monotonic = prepared_entry.receipt_monotonic
                if not invoke_original_cross_market_symbol_check(self, explicit_trade_symbol_matches, (ob, full)):
                    raise ValueError("prepared cross order book changed requested symbol")
                timestamp_valid, sample = CrossBot._cross_book_timestamp_observation(self, ob)
                previous = prepared_entry.source_clock_sample
                stamp = sample[0] if sample is not None else None
                previous_stamp = previous[0] if previous is not None else None
                if stamp != previous_stamp:
                    raise ValueError("prepared cross order book changed source timestamp")
                if not timestamp_valid:
                    # Refresh only the previously observed timestamp after
                    # ordinary aging within the existing cache lifetime.
                    if not (
                        previous is not None and sample is not None
                        and sample[1] - sample[0] > _CROSS_ENTRY_BOOK_MAX_SOURCE_AGE_MS
                        and 0.0 <= sample[1] - previous[1] <= _CROSS_ENTRY_PREFLIGHT_MAX_AGE_SECONDS * 1000
                    ):
                        raise ValueError("cross order book has an invalid or stale timestamp")
                    reuse_prepared = False
            if not reuse_prepared:
                entry_book_reservation = CrossBot._reserve_cross_entry_book(self)
                if not entry_book_reservation:
                    raise RuntimeError("API budget denied")
                try:
                    cross_market_book_target = self.ex.fetch_order_book
                    cross_market_book_ticket = begin_original_cross_market_sdk(
                        self, 'book', cross_market_book_target, (full,), dict(limit=5))
                    ob = invoke_original_cross_market_sdk(self,cross_market_book_ticket,cross_market_book_target,(full,),dict(limit=5))
                    receipt_monotonic = time.monotonic()
                    if self.simulation:
                        sim_sample = CrossBot._cross_sim_book_receipt(ob, full)
                    if not self.simulation and not math.isfinite(receipt_monotonic):
                        raise ValueError("invalid cross book receipt clock")
                    if not invoke_original_cross_market_symbol_check(self, explicit_trade_symbol_matches, (ob, full)):
                        raise ValueError(
                            "cross entry order book changed requested symbol"
                        )
                except Exception:
                    if isinstance(
                        entry_book_reservation, ApiCallReservation
                    ):
                        try:
                            record_api_error(
                                "cross_entry_fetch_order_book",
                                entry_book_reservation,
                            )
                        except Exception:
                            pass
                    raise
                if not invoke_original_cross_market_symbol_check(self, explicit_trade_symbol_matches, (ob, full)):
                    raise ValueError("cross order book changed requested symbol")
                timestamp_valid, sample = CrossBot._cross_book_timestamp_observation(self, ob)
            if not timestamp_valid:
                if isinstance(entry_book_reservation, ApiCallReservation):
                    try:
                        record_api_error("cross_entry_fetch_order_book", entry_book_reservation)
                    except Exception:
                        pass
                raise ValueError("cross order book has an invalid or stale timestamp")
            arrival_book = ob
            try:
                bids = (ob or {}).get("bids") or []
                asks = (ob or {}).get("asks") or []
                if bids and asks:
                    bid = CrossBot._safe_positive_price(bids[0][0])
                    ask = CrossBot._safe_positive_price(asks[0][0])
                    if bid > 0 and ask > 0:
                        if ask < bid:
                            if isinstance(
                                entry_book_reservation, ApiCallReservation
                            ):
                                try:
                                    record_api_error(
                                        "cross_entry_fetch_order_book",
                                        entry_book_reservation,
                                    )
                                except Exception:
                                    pass
                            log_event(
                                f"[{self.BOT_NAME}] {base}: invalid orderbook "
                                f"(bid {bid:.8g} > ask {ask:.8g}) - skip leg",
                                "WARN",
                            )
                            return
                        spread_pct = (
                            (ask - bid) / ((ask + bid) / 2.0) * 100.0
                        )
                        if spread_pct > max_spread:
                            log_event(
                                f"[{self.BOT_NAME}] {base}: spread "
                                f"{spread_pct:.2f}% > {max_spread:g}% - skip "
                                "leg (illiquid)",
                                "WAIT",
                            )
                            return
                        exec_price = ask if side == "LONG" else bid
                        book_ok = True
            except Exception:
                if isinstance(entry_book_reservation, ApiCallReservation):
                    try:
                        record_api_error(
                            "cross_entry_fetch_order_book",
                            entry_book_reservation,
                        )
                    except Exception:
                        pass
                raise
            if (
                not book_ok
                and isinstance(entry_book_reservation, ApiCallReservation)
            ):
                try:
                    record_api_error(
                        "cross_entry_fetch_order_book",
                        entry_book_reservation,
                    )
                except Exception:
                    pass
        except Exception as exc:
            if not self.simulation:
                log_event(f"[{self.BOT_NAME}] {base}: orderbook unavailable "
                          f"({type(exc).__name__}) - skip live leg", "WARN")
                return
            arrival_book_unavailable = True
        if not book_ok and not self.simulation:
            log_event(f"[{self.BOT_NAME}] {base}: orderbook empty - skip live leg",
                      "WARN")
            return
        if CrossBot._safe_positive_price(exec_price) <= 0:
            log_event(
                f"[{self.BOT_NAME}] {base}: invalid executable price "
                f"{exec_price!r} - skip leg",
                "WARN",
            )
            return

        if source_clock_samples is not None:
            # Bind the accepted sample before capture finalization can delay the caller.
            source_clock_samples.append(sim_sample if self.simulation else sample)
        if cross_market_book_ticket is not None:
            finish_original_cross_market_sdk(self, cross_market_book_ticket, arrival_book)
        return record_original_cross_market_book(self, (
            exec_price, arrival_book, spread_pct,
            arrival_book_unavailable, receipt_monotonic,
        ))

    def _prepare_cross_live_entries(self, planned, notional, book, prices,
                                    sym_map, target_side_count, lookback_hours):
        """Veto known unexecutable additions before any new LIVE entry.

        Public reads and local sizing only: no entry IDs, claims, reservations
        of trading capital, exchange settings or trading-state writes. Final
        per-leg checks and recovery remain authoritative after preparation.
        """
        exchange = getattr(self, "ex", None)
        if any(not _is_crypto_base(
                base, market_noncrypto=_cross_noncrypto_market(exchange, sym_map[base]),
        ) for base, _side in planned):
            return None
        if self.simulation:
            return {}
        from bot_utils import futures_contract_size_or_none
        from config.exchange_config import safe_amount_to_precision
        from core.logger import log_event

        prepared = {}
        for base, side in planned:
            if self._shutdown_event.is_set():
                return None
            if not CrossBot._entry_recovery_allows_live_open(self):
                return None
            full = sym_map[base]
            from trading.original_cross_runtime_capture import invoke_original_cross_entry_book
            source_clock_samples = []
            quote = invoke_original_cross_entry_book(self, CrossBot._cross_entry_book,
                self, base, full, side, notional, prices[base][-1],
                source_clock_samples=source_clock_samples,
            )
            if quote is None:
                return None
            exec_price, arrival_book, spread, _unavailable, received = quote
            source_clock_sample, = source_clock_samples
            reason = ""
            try:
                cs = futures_contract_size_or_none(self.ex, full)
                if (
                    isinstance(cs, bool) or cs is None
                    or not math.isfinite(float(cs)) or float(cs) <= 0
                ):
                    reason = "invalid_contract_size"
                else:
                    contracts = notional / exec_price / float(cs)
                    if not math.isfinite(contracts) or contracts <= 0:
                        reason = "invalid_contract_amount"
                    else:
                        reason = CrossBot._cross_entry_limits_veto(
                            self, full, contracts, notional, check_maximum=False,
                        )
                        if not reason:
                            amount = safe_amount_to_precision(self.ex, full, contracts)
                            if (
                                isinstance(amount, bool)
                                or not math.isfinite(float(amount)) or float(amount) <= 0
                            ):
                                reason = "precision_amount"
                            else:
                                actual_cost = float(amount) * float(cs) * exec_price
                                if not math.isfinite(actual_cost) or actual_cost <= 0:
                                    reason = "invalid_contract_amount"
                                else:
                                    reason = CrossBot._cross_entry_limits_veto(
                                        self, full, float(amount), actual_cost,
                                        execution_terms=(cs, exec_price),
                                    )
            except Exception:
                reason = "entry_amount_unavailable"
            if not reason and CrossBot._entry_quality_filter_enabled(self):
                context = CrossBot._cross_entry_quality_context(
                    self, base, side, book, prices, target_side_count, lookback_hours,
                )
                quality = CrossBot._calculate_cross_entry_quality(
                    self, side, context, spread, self._f("XSEC_MAX_SPREAD_PCT", 0.5),
                )
                if (
                    "score_error" in quality.reasons
                    or quality.score < CrossBot._entry_quality_min_score(self)
                ):
                    reason = "entry_quality"
            if reason:
                log_event(
                    f"[{self.BOT_NAME}] {base}: LIVE book preparation veto "
                    f"({reason}) - no new legs opened", "WAIT",
                )
                return None
            prepared[base] = _CrossPreparedEntry(
                self.ex, full, side, notional, arrival_book, received, actual_cost,
                source_clock_sample,
            )
        return prepared

    def _open_leg(self, base: str, full: str, side: str, notional: float,
                  price: float, lev: float,
                  quality_context: dict | None = None,
                  prepared_entry: _CrossPreparedEntry | None = None,
                  authority: _CrossApplyAuthority | None = None) -> None:
        from core.clock import now_ms
        from core.logger import log_event, log_struct, _date as _utc
        from core.database import is_claimed_by_other, claim_symbol_for_entry
        if not CrossBot._cross_risk_entry_allowed(self, authority):
            return
        if not _is_crypto_base(base, market_noncrypto=_cross_noncrypto_market(self.ex, full)):
            log_event(f"[{self.BOT_NAME}] {base}: non-crypto contract - skip entry", "WAIT")
            return
        # Re-check the claim right before opening (race with another bot).
        if is_claimed_by_other(full, self.BOT_NAME, is_futures=True):
            log_event(f"[{self.BOT_NAME}] {base} claimed by another bot - skip", "WAIT")
            return
        entry_price = CrossBot._safe_positive_price(price)
        if entry_price <= 0:
            log_event(
                f"[{self.BOT_NAME}] {base}: invalid entry price "
                f"{price!r} - skip leg",
                "WARN",
            )
            return
        if isinstance(notional, bool):
            leg_notional = 0.0
        else:
            leg_notional = CrossBot._safe_float(self, notional, 0.0)
        if leg_notional <= 0:
            log_event(
                f"[{self.BOT_NAME}] {base}: invalid notional "
                f"{notional!r} - skip leg",
                "WARN",
            )
            return
        if isinstance(lev, bool):
            eff_lev = 0.0
        else:
            eff_lev = CrossBot._safe_float(self, lev, 0.0)
        if eff_lev <= 0:
            log_event(
                f"[{self.BOT_NAME}] {base}: invalid leverage "
                f"{lev!r} - skip leg",
                "WARN",
            )
            return
        notional = leg_notional
        lev = eff_lev
        margin = notional / max(lev, 1.0)
        fees = 0.0
        provisional = False
        cs = 1.0

        from trading.original_cross_runtime_capture import invoke_original_cross_entry_book
        source_clock_samples = [] if self.simulation else None
        quote = invoke_original_cross_entry_book(self, CrossBot._cross_entry_book,
            self, base, full, side, notional, entry_price, prepared_entry,
            source_clock_samples=source_clock_samples,
        )
        if quote is None:
            return
        exec_price, arrival_book, spread_pct, arrival_book_unavailable, _received = quote
        max_spread = self._f("XSEC_MAX_SPREAD_PCT", 0.5)

        from trading.entry_lifecycle import emit_entry_lifecycle
        entry_mode = "SIM" if self.simulation else "LIVE"
        from trading.cross_rebalance_recovery import EntryIdentityConflict, planned_entry
        try:
            planned_identity = planned_entry(self, authority, base, full, side)
        except EntryIdentityConflict:
            if authority is not None:
                authority.entry_identity_conflict = True
            return
        except Exception:
            return
        entry_id=planned_identity['entry_id']
        emit_entry_lifecycle(
            entry_id, bot=self.BOT_NAME, symbol=base, stage="candidate",
            mode=entry_mode, direction=side, persist_durable=False,
        )
        from trading.original_cross_runtime_capture import begin_original_cross_feature_observation
        cross_feature_phase = begin_original_cross_feature_observation(self)
        quality = self._score_cross_entry_quality(
            base, full, side, quality_context, spread_pct, max_spread,
            entry_id)
        from trading.expectancy_telemetry import (
            expectancy_feature_bps,
            expectancy_feature_value,
        )

        expectancy_features = {
            "score": float(quality.score),
            "spread_bps": expectancy_feature_bps(spread_pct),
            "side_sign": 1.0 if side == "LONG" else -1.0,
            "target_side_count": expectancy_feature_value(
                (quality_context or {}).get("target_side_count")
            ),
        }
        for feature_name in (
            "rank_position", "rank_count", "return_pct", "funding_rate_pct",
            "universe_count", "universe_median_return_pct",
            "universe_dispersion_pct", "market_breadth_positive_pct",
            "long_short_separation_pct", "separation_to_dispersion",
            "btc_return_pct", "btc_realized_vol_24h_pct",
            "average_pairwise_correlation", "correlation_pair_count",
            "liquidity_max_symbol_share", "expected_funding_carry_8h_pct",
            "funding_coverage",
        ):
            expectancy_features[feature_name] = (quality_context or {}).get(
                feature_name
            )
        from trading.original_cross_runtime_capture import record_original_cross_feature_observation
        record_original_cross_feature_observation(self, cross_feature_phase)
        from trading.expectancy_telemetry import emit_expectancy_candidate

        feature_options = {}
        if self.simulation and getattr(self, "_cross_sim_entry_build", None) is not None:
            try:
                from trading.candidate_feature_evidence import CROSS_FEATURE_POLICY
                from trading.candidate_microstructure import _simulated_execution_scope
                from trading.futures_sim_entry_build import observe_futures_sim_entry_build

                build = observe_futures_sim_entry_build(self, "open_trade")
                scope = _simulated_execution_scope(self.ex, full)
                if build and scope["market_type"] == "swap":
                    feature_options = dict(feature_receipt_out={}, feature_fact_context=dict(
                        schema_version=4, bot_name="CROSS", mode="SIM", symbol=base, venue_symbol=full,
                        venue=scope["venue"], market_type="swap", direction=side,
                        feature_policy_version=CROSS_FEATURE_POLICY, entry_process_build=build))
            except Exception:
                pass  # Optional provenance is not an entry condition.
        emit_expectancy_candidate(
            bot=self.BOT_NAME,
            entry_id=entry_id,
            symbol=base,
            mode=entry_mode,
            direction=side,
            features=expectancy_features,
            venue_symbol=full,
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
            **feature_options,
        )

        if (quality_context is not None
                and not self.simulation and self._entry_quality_filter_enabled()
                and ("score_error" in quality.reasons
                     or quality.score < self._entry_quality_min_score())):
            log_event(
                f"[{self.BOT_NAME}] {base}: {side} blocked  entry quality "
                f"{quality.score} < {self._entry_quality_min_score():.0f} "
                f"({quality.label}; {','.join(quality.reasons) or 'no_reason'})",
                "WAIT")
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=base,
                stage="blocked", mode=entry_mode, reason="entry_quality",
                direction=side)
            return

        sim_fill_price = exec_price
        feature_prefill = None
        if feature_options and "receipt" in feature_options["feature_receipt_out"]:
            try:
                from trading.expectancy_telemetry import capture_prefill_feature_observation
                feature_prefill = capture_prefill_feature_observation(
                    entry_id=entry_id, receipt=feature_options["feature_receipt_out"]["receipt"],
                    context=feature_options["feature_fact_context"])
            except Exception:
                pass
        sim_arrival_unavailable_reason = (
            "entry_orderbook_unavailable" if arrival_book_unavailable
            else "entry_orderbook_depth_unqualified"
        )
        if self.simulation and not arrival_book_unavailable and spread_pct is not None:
            sim_order_side = "buy" if side == "LONG" else "sell"
            depth = self._cross_sim_base_depth(full, arrival_book, sim_order_side)
            if depth:
                remaining = notional
                filled_coins = 0.0
                for price, available in depth:
                    quote_filled = min(remaining, price * available)
                    filled_coins += quote_filled / price
                    remaining -= quote_filled
                    if remaining == 0.0:
                        break
                if remaining > notional * 1e-12:
                    emit_entry_lifecycle(
                        entry_id, bot=self.BOT_NAME, symbol=base, stage="blocked",
                        mode=entry_mode, direction=side, reason="insufficient_sim_book_depth",
                    )
                    return
                if math.isfinite(filled_coins) and filled_coins > 0:
                    sim_fill_price = notional / filled_coins
                    sim_arrival_unavailable_reason = None
        from trading.original_cross_runtime_capture import record_original_cross_entry_begin
        record_original_cross_entry_begin(self)
        sim_tca_pending = None
        sim_buy_time = None
        if self.simulation:
            fill = sim_fill_price
            receipt_ms = fill_time_ms = capture_anchor = None
            if sim_arrival_unavailable_reason is None:
                from datetime import datetime, timezone
                from core.clock import try_exchange_observation_ms
                try:
                    sample, = source_clock_samples
                    if (sample is None or arrival_book.get("symbol") != full
                            or sample[0] != arrival_book.get("timestamp")):
                        raise ValueError("unverified CROSS arrival")
                    filled = try_exchange_observation_ms()
                    if (filled is None or not 0 <= filled - sample[1] <= 1000
                            or not 0 <= time.monotonic() - _received <= 1.0):
                        raise ValueError("unverified CROSS fill time")
                    capture_anchor = datetime.fromtimestamp(
                        math.ceil(filled / 1000), timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    sim_buy_time = datetime.fromtimestamp(
                        math.floor(filled / 1000), timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    receipt_ms, fill_time_ms = sample[1], filled
                except Exception:
                    sim_arrival_unavailable_reason = "entry_orderbook_time_unverified"
            # SIM `amount` is in COINS (not exchange CONTRACTS - there is no real
            # order). It only feeds the paper fee below; PnL/neutrality work off
            # marginxleverage, so the coins-vs-contracts distinction is moot here.
            amount = notional / fill
            if not math.isfinite(amount) or amount <= 0:
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="aborted", mode=entry_mode,
                    reason="invalid_sim_amount", direction=side)
                return
            from bot_utils.fee_math import taker_fee_rate
            fee_rate = taker_fee_rate(self.ex, full)
            fees = amount * fill * fee_rate
            capsule = None
            if feature_prefill is not None and fill_time_ms is not None:
                try:
                    from trading.candidate_feature_evidence import bind_prefill_observation
                    capsule = bind_prefill_observation(feature_prefill, fill_time_ms=fill_time_ms)
                except Exception:
                    pass
            try:
                from bot_utils import futures_contract_size

                contract_size = futures_contract_size(self.ex, full)
                if not math.isfinite(contract_size) or contract_size <= 0:
                    raise ValueError("invalid contract size")
                tca_amount = notional / (fill * contract_size)
                sim_tca_pending = self._new_simulated_entry_tca_pending(
                    entry_id=entry_id,
                    symbol=full,
                    side="buy" if side == "LONG" else "sell",
                    amount=tca_amount,
                    fill_price=fill,
                    fee_rate=fee_rate,
                    notional_usdt=notional,
                    arrival_unavailable_reason=sim_arrival_unavailable_reason,
                    filled_at=capture_anchor,
                    fill_time_ms=fill_time_ms,
                    **({"feature_capsule": capsule} if capsule is not None else {}),
                )
            except Exception as exc:
                silent_log(
                    f"{self.BOT_NAME} {base} SIM TCA contract size {entry_id}",
                    exc,
                )
                sim_tca_pending = self._new_simulated_entry_tca_pending(
                    entry_id=entry_id,
                    symbol=full,
                    side="buy" if side == "LONG" else "sell",
                    amount=amount,
                    fill_price=fill,
                    fee_rate=fee_rate,
                    notional_usdt=notional,
                    arrival_unavailable_reason=(
                        "capture_contract_size_unavailable"
                    ),
                )
        else:
            #  LIVE: cross-margin market order 
            from bot_utils import (FuturesOrderNotSubmitted,
                                   create_order_with_retry,
                                   extract_or_estimate_futures_fee,
                                   futures_contract_size_or_none)
            from config.exchange_config import (must_set_leverage,
                                                LeverageNotSetError,
                                                safe_set_margin_mode,
                                                safe_amount_to_precision,
                                                entry_params)
            raw_cs = futures_contract_size_or_none(self.ex, full)
            cs = 0.0 if isinstance(raw_cs, bool) else self._safe_float(raw_cs, 0.0)
            if not math.isfinite(cs) or cs <= 0.0:
                log_event(f"[{self.BOT_NAME}] {base}: invalid contract size "
                          f"{raw_cs!r} - skip leg", "WARN")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="aborted", mode=entry_mode,
                    reason="invalid_contract_size", direction=side)
                return
            contracts = (notional / exec_price) / cs
            if not math.isfinite(contracts) or contracts <= 0.0:
                log_event(f"[{self.BOT_NAME}] {base}: invalid contracts "
                          f"{contracts!r} before precision - skip leg", "WARN")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="aborted", mode=entry_mode,
                    reason="invalid_contract_amount", direction=side)
                return
            limit_veto = CrossBot._cross_entry_limits_veto(
                self, full, contracts, notional, check_maximum=False,
            )
            if limit_veto:
                log_event(f"[{self.BOT_NAME}] {base}: {limit_veto} - skip leg", "WAIT")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="blocked", mode=entry_mode,
                    reason=limit_veto, direction=side)
                return
            try:
                raw_contracts = safe_amount_to_precision(self.ex, full, contracts)
                contracts = 0.0 if isinstance(raw_contracts, bool) else float(raw_contracts)
            except Exception:
                raw_contracts = contracts
                contracts = 0.0
            if not math.isfinite(contracts) or contracts <= 0.0:
                log_event(f"[{self.BOT_NAME}] {base}: invalid contracts "
                          f"{raw_contracts!r} after precision - skip leg", "WARN")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="aborted", mode=entry_mode,
                    reason="precision_amount", direction=side)
                return
            actual_cost = contracts * cs * exec_price
            if not math.isfinite(actual_cost) or actual_cost <= 0.0:
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="aborted", mode=entry_mode,
                    reason="invalid_contract_amount", direction=side)
                return
            limit_veto = CrossBot._cross_entry_limits_veto(
                self, full, contracts, actual_cost, execution_terms=(cs, exec_price),
            )
            if limit_veto:
                log_event(f"[{self.BOT_NAME}] {base}: {limit_veto} - skip leg", "WAIT")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="blocked", mode=entry_mode,
                    reason=limit_veto, direction=side)
                return
            from trading.entry_admission import evaluate_entry_admission
            from trading.portfolio_risk import portfolio_limits_from_config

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
                    symbol=full, direction=side, execution_mode=entry_mode)
            except (ValueError, TypeError):
                emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="blocked", mode=entry_mode, reason="entry_model_pin_unavailable", direction=side)
                return
            with entry_model_decision_scope(model_context):
                from trading.original_cross_runtime_capture import invoke_original_cross_admission
                admission = invoke_original_cross_admission(self, evaluate_entry_admission,
                    exchange=self.ex,
                    intent_id=entry_id,
                    bot_name=self.BOT_NAME,
                    symbol=full,
                    side=side,
                    requested_notional=notional,
                    portfolio_mode=portfolio_mode,
                    expectancy_mode=expectancy_mode,
                    features=expectancy_features,
                    limits=portfolio_limits_from_config(self.C),
                )
            try:
                log_struct(
                    "entry_admission",
                    bot=self.BOT_NAME,
                    entry_id=entry_id,
                    symbol=base,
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
            except Exception:
                pass
            if not entry_model_protocol_ready(model_context):
                emit_entry_lifecycle(entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="blocked", mode=entry_mode, reason="entry_model_pin_unavailable", direction=side)
                return
            if not admission.allowed:
                emit_entry_lifecycle(
                    entry_id,
                    bot=self.BOT_NAME,
                    symbol=base,
                    stage="blocked",
                    mode=entry_mode,
                    reason="entry_admission",
                    direction=side,
                )
                return
            lev_int = max(1, int(__import__("math").ceil(lev)))
            order_side = "buy" if side == "LONG" else "sell"
            from trading.execution_quality import make_client_order_id
            _cid=planned_identity['client_order_id']
            if _cid!=make_client_order_id(entry_id,"entry",self.BUY_PREFIX):return
            params = entry_params(
                position_side="long" if side == "LONG" else "short",
                margin_mode="cross",
                leverage=lev_int,
                client_order_id=_cid,
            )
            occupied_entry_ids: list[str] = []
            if not claim_symbol_for_entry(
                self.BOT_NAME,
                full,
                side,
                intent_id=entry_id,
                notional_usdt=float(margin) * float(lev),
                mode=entry_mode,
                reservation_ceiling_usdt=(
                    admission.portfolio.reservation_ceiling_usdt
                    if portfolio_mode == "enforce" else None
                ),
                occupied_entry_ids=occupied_entry_ids,
            ):
                reason = "entry_identity_conflict" if occupied_entry_ids else "claim_conflict"
                if occupied_entry_ids and authority is not None:
                    authority.entry_identity_conflict = True
                log_event(f"[{self.BOT_NAME}] {base}: entry blocked ({reason})", "WAIT")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="blocked", mode=entry_mode,
                    reason=reason, direction=side)
                return
            # CROSS margin + leverage. HARD fail -> skip the leg; NEVER open at
            # the account-default leverage (could be 20x -> instant liquidation).
            try:
                must_set_leverage(self.ex, lev_int, full, direction=side,
                                  margin_mode="cross", shutdown_event=self._shutdown_event)
            except LeverageNotSetError as e:
                log_event(f"[{self.BOT_NAME}] {base}: set_leverage failed "
                          f"({e}) - skipping leg", "WARN")
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="aborted", mode=entry_mode,
                    reason="set_leverage_failed", direction=side)
                cleaned = self._cleanup_untracked_entry_state(
                    base,
                    "set leverage failed before entry",
                    entry_id=entry_id,
                )
                if cleaned:
                    try:
                        from core.database import release_portfolio_reservation

                        release_portfolio_reservation(entry_id)
                    except Exception as cleanup_exc:
                        self._log_error(
                            f"release leverage-failed reservation {base}",
                            cleanup_exc,
                        )
                return
            safe_set_margin_mode(self.ex, "cross", full, leverage=lev_int,
                                 direction=side.upper(), shutdown_event=self._shutdown_event)
            provisional_row = {
                "position_type": side,
                "buy": exec_price,
                "highest": exec_price,
                "last_price": exec_price,
                "buy_time": _utc(),
                "invested_usdt": margin,
                "leverage": lev,
                "amount": contracts,
                "original_amount": contracts,
                "funding_paid": 0.0,
                "fees_paid": 0.0,
                "initial_entry_fee": 0.0,
                "strategy": "xsec",
                "contract_size": cs,
                "entry_quality_score": quality.score,
                "entry_quality_label": quality.label,
                "entry_quality_reasons": ",".join(quality.reasons),
                "entry_id": entry_id,
                "provisional": True,
                "entry_inflight_until": now_ms() / 1000.0 + 120.0,
                "entry_price_unverified": True,
                "futures_entry_client_order_id": _cid,
                "futures_entry_requested_amount": contracts,
                "futures_entry_observed_amount": 0.0,
            }
            from bot_utils.trade_state import promote_position_generation

            from trading.original_cross_state_capture import invoke_original_cross_state_promotion
            provisional_added = invoke_original_cross_state_promotion(
                self, promote_position_generation,
                self.state,
                base,
                provisional_row,
                {"entry_id": entry_id},
            )
            if provisional_added is None:
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="blocked", mode=entry_mode,
                    reason="position_generation_superseded", direction=side)
                log_event(
                    f"[{self.BOT_NAME}] {base}: pre-order state belongs to "
                    "another entry generation - aborting open",
                    "ERROR",
                )
                return
            if provisional_added is False:
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="state_failed", mode=entry_mode,
                    reason="pre_order_state_write", direction=side)
                log_event(
                    f"[{self.BOT_NAME}] {base}: state write failed before "
                    f"LIVE {side} entry - aborting open",
                    "ERROR",
                )
                cleaned = self._cleanup_untracked_entry_state(
                    base,
                    "state write failed before entry",
                    entry_id=entry_id,
                )
                if cleaned is not True:
                    log_event(
                        f"[{self.BOT_NAME}] {base}: pre-order entry "
                        f"claim/state cleanup incomplete; kept for retry",
                        "ERROR",
                    )
                return
            try:
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="order_attempt", mode=entry_mode,
                    direction=side)
                from trading.entry_executor import (
                    MakerFirstConfig,
                    execute_entry_order,
                )
                from core.database import get_connection
                from core.futures_bot_reconcile import _matches_unsubmitted_provisional_row
                from trading.cross_rebalance_recovery import _has_booked_entry_id, unsubmitted_open_claim

                prepared_state = self.state.get(base)
                prepared_claim = unsubmitted_open_claim(get_connection(), base, entry_id, _cid, side)

                def entry_identity_available():
                    if _has_booked_entry_id(get_connection(), entry_id):
                        authority.entry_identity_conflict = True
                        return False
                    return True

                def entry_allowed():
                    return (CrossBot._cross_risk_entry_allowed(self, authority)
                            and self._entry_pre_submit_allowed()
                            and entry_identity_available())

                order = execute_entry_order(
                    exchange=self.ex,
                    symbol=full,
                    side=order_side,
                    amount=contracts,
                    intent_id=entry_id,
                    client_order_id=_cid,
                    bot_name=self.BOT_NAME,
                    mode=entry_mode,
                    reference_price=exec_price,
                    market_order=lambda: create_order_with_retry(
                        self.ex, full, order_side, contracts, params=params,
                        shutdown_event=self._shutdown_event,
                        action_label=f"cross open {base}",
                        log_event=log_event, log_struct=log_struct,
                        admit_entry_submission=entry_identity_available,
                    ),
                    pre_submit_guard=entry_allowed,
                    config=MakerFirstConfig(mode="disabled"),
                )
            except Exception as e:
                from trading.entry_executor import _OrderSnapshotConflict

                if isinstance(e, _OrderSnapshotConflict):
                    self._mark_futures_entry_recovery_pending()
                    return
                _not_submitted = isinstance(
                    e, FuturesOrderNotSubmitted)
                from bot_utils.futures_order import (
                    FuturesAccountOpeningRestricted, FuturesEntryDispatchNotAdmitted,
                    FuturesOpeningRestricted,
                )

                if isinstance(e, FuturesAccountOpeningRestricted):
                    self._cross_opening_restricted_exchange = self.ex
                if isinstance(e, FuturesOpeningRestricted):
                    try:
                        from core.database import add_to_blacklist

                        add_to_blacklist(
                            base, self.BOT_NAME, 0.0, hours=24,
                            reason=str(e),
                        )
                    except Exception as restriction_error:
                        try:
                            self._log_error(
                                f"cross opening restriction persistence {base}",
                                restriction_error,
                            )
                        except Exception:
                            pass
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="order_failed", mode=entry_mode,
                    reason=type(e).__name__, direction=side)
                log_event(f"[{self.BOT_NAME}] {base}: open failed ({e})", "WARN")
                if (
                    not _not_submitted
                    or getattr(e, "intent_finalization_failed", False)
                    or (
                        e.__cause__ is not None
                        and not isinstance(e, (FuturesAccountOpeningRestricted, FuturesOpeningRestricted))
                    )
                ):
                    try:
                        self._log_error(f"cross open {base}", e)
                    except Exception:
                        pass
                if _not_submitted:
                    if authority.entry_identity_conflict:
                        from trading.cross_rebalance_recovery import (
                            release_booked_unsubmitted_claim, unfunded_cross_opening_time,
                        )

                        retired = False
                        try:
                            if (not getattr(e, "intent_finalization_failed", False)
                                    and prepared_claim is not None
                                    and _matches_unsubmitted_provisional_row(prepared_state, entry_id, _cid, side)
                                    and prepared_claim["buy_time"] == unfunded_cross_opening_time(prepared_state)
                                    and prepared_claim["amount"] == prepared_state.get("amount")
                                    and prepared_claim["invested_usdt"] == prepared_state.get("invested_usdt")):
                                retired = self.state._retire_no_fill_state(base, prepared_state,
                                    lambda: release_booked_unsubmitted_claim(
                                        get_connection(), base, full, side, entry_id, _cid, prepared_claim))
                        except Exception as cleanup_error:
                            self._log_error(f"retire colliding unsubmitted CROSS entry {base}", cleanup_error)
                        if not retired:
                            self._mark_futures_entry_recovery_pending()
                        return
                    if isinstance(e, FuturesEntryDispatchNotAdmitted):
                        self._mark_futures_entry_recovery_pending()
                        return
                    if isinstance(e, FuturesAccountOpeningRestricted) and getattr(e, "intent_finalization_failed", False):
                        self._mark_futures_entry_recovery_pending()
                        return
                    cleaned = self._cleanup_untracked_entry_state(
                        base,
                        "cross entry was not submitted",
                        entry_id=entry_id,
                    )
                    if cleaned is not True:
                        log_event(
                            f"[{self.BOT_NAME}] {base}: not-submitted entry "
                            f"claim/state cleanup incomplete; kept for retry",
                            "ERROR",
                        )
                    return
                _landed = False
                terminal_zero = False
                # Delisting / permanently-untradeable pair (MEXC 8823): exclude it
                # from the universe so the NEXT rebalance picks a tradeable
                # replacement instead of repeatedly selecting it and ending the
                # book short. Bot-scoped, auto-expiring blacklist.
                _es = str(e).lower()
                if "8823" in _es or "delist" in _es or "cannot be opened" in _es:
                    try:
                        from core.database import add_to_blacklist
                        add_to_blacklist(base, self.BOT_NAME, 0.0, hours=720,
                                         reason="delisting/untradeable (MEXC 8823)")
                        log_event(f"[{self.BOT_NAME}] {base}: excluded from universe "
                                  f"(delisting) - replacement picked next rebalance",
                                  "WARN")
                    except Exception:
                        pass
                # ORPHAN PREVENTION: create_order can RAISE after the order
                # actually LANDED (lost response on the final retry). Check by
                # clientOrderId - if it filled, TRACK it (provisional) instead of
                # leaving an untracked orphan. Reconcile-adoption is the backstop;
                # this closes the window at the source.
                try:
                    from bot_utils.futures_order import (
                        _explicit_order_ids,
                        _exchange_id,
                        _find_order_by_client_id,
                        _order_confirmed_terminal_zero_fill,
                        _requested_position_side,
                    )
                    lookup_status = {}
                    landed = _find_order_by_client_id(
                        self.ex,
                        full,
                        _cid,
                        expected_amount=contracts,
                        expected_side=order_side,
                        expected_position_side=_requested_position_side(params),
                        exchange_id=_exchange_id(self.ex),
                        expected_reduce_only=False,
                        lookup_status=lookup_status,
                    )
                    recovery_conflict = (
                        landed is not None
                        and landed.get("_bot_recovery_conflict") is True
                    )
                    _amt = self._safe_float((landed or {}).get("filled"), 0.0)
                    recovery_unavailable = bool(
                        lookup_status.get("unavailable")
                    )
                    terminal_zero = (
                        landed is not None
                        and not recovery_conflict
                        and not recovery_unavailable
                        and len(_explicit_order_ids(landed)) == 1
                        and _order_confirmed_terminal_zero_fill(landed)
                    )
                    if (
                        landed is not None
                        and not recovery_conflict
                        and _amt > 0
                    ):
                        try:
                            from bot_utils import filled_margin_usdt
                            _filled_margin, _ = filled_margin_usdt(
                                _amt, cs, exec_price, lev, margin)
                        except Exception:
                            _filled_margin = margin
                        landed_row = {
                            "position_type": side, "buy": exec_price,
                            "highest": exec_price, "last_price": exec_price,
                            "buy_time": _utc(), "invested_usdt": _filled_margin,
                            "leverage": lev, "amount": _amt,
                            "original_amount": _amt, "funding_paid": 0.0,
                            "fees_paid": 0.0, "strategy": "xsec",
                            "initial_entry_fee": 0.0,
                            "contract_size": cs,
                            "entry_quality_score": quality.score,
                            "entry_quality_label": quality.label,
                            "entry_quality_reasons": ",".join(quality.reasons),
                            "entry_id": entry_id,
                            "provisional": True,
                            "entry_price_unverified": True,
                            "futures_entry_client_order_id": _cid,
                            "futures_entry_order_id": landed.get("id") or landed.get("orderId"),
                            "futures_entry_requested_amount": contracts,
                            "futures_entry_observed_amount": _amt,
                        }
                        from trading.original_position_identity import record_mexc_entry_position_observation
                        record_mexc_entry_position_observation(self.ex, full, landed, landed_row,
                                                               lookup_status=lookup_status)
                        from bot_utils.trade_state import (
                            promote_position_generation,
                        )

                        from trading.original_cross_state_capture import invoke_original_cross_state_promotion
                        landed_added = invoke_original_cross_state_promotion(
                            self, promote_position_generation,
                            self.state,
                            base,
                            landed_row,
                            {"entry_id": entry_id},
                            stage="entry_recovery_promotion",
                        )
                        if landed_added is None:
                            log_event(
                                f"[{self.BOT_NAME}] {base}: landed-order "
                                "recovery was superseded by another entry "
                                "generation; no rollback was sent",
                                "ERROR",
                            )
                            return
                        if landed_added is False:
                            self._rollback_untracked_live_entry(
                                base, full, side, _amt, lev,
                                "landed order after open error",
                                entry_id=entry_id,
                            )
                            return
                        _landed = True
                        emit_entry_lifecycle(
                            entry_id, bot=self.BOT_NAME, symbol=base,
                            stage="opened", mode=entry_mode,
                            reason="recovered_after_order_error",
                            direction=side, provisional=True,
                            recovered_after_error=True)
                        log_event(f"[{self.BOT_NAME}] {base}: order landed "
                                  f"despite error - tracked provisionally", "WARN")
                except Exception as recovery_exc:
                    terminal_zero = False
                    try:
                        self._log_error(
                            f"cross reconcile failed open {base}", recovery_exc
                        )
                    except Exception:
                        pass
                if not _landed and not terminal_zero:
                    self._mark_futures_entry_recovery_pending()
                    log_event(
                        f"[{self.BOT_NAME}] {base}: entry outcome unknown; "
                        f"provisional state and claim kept pending "
                        f"clientOrderId reconciliation",
                        "ERROR",
                    )
                elif not _landed:
                    cleaned = self._cleanup_untracked_entry_state(
                        base,
                        "terminal-zero entry after cross open error",
                        entry_id=entry_id,
                    )
                    if cleaned is not True:
                        log_event(
                            f"[{self.BOT_NAME}] {base}: terminal-zero entry "
                            f"claim/state cleanup incomplete; kept for retry",
                            "ERROR",
                        )
                return
            refreshed_entry_order = []
            amount, fill, positions_unavailable, verified_source = (
                self._verify_entry_fill(
                    full,
                    order,
                    exec_price,
                    side,
                    requested_amount=contracts,
                    expected_client_id=_cid,
                    **({'refreshed_entry_order': refreshed_entry_order} if getattr(self.ex, 'id', None) == 'mexc' else {}),
                )
            )
            provisional = verified_source in {
                "order_unpriced", "order_refresh_unpriced", "position_unpriced",
            }
            if amount <= 0 and not positions_unavailable:
                emit_entry_lifecycle(
                    entry_id, bot=self.BOT_NAME, symbol=base,
                    stage="order_failed", mode=entry_mode,
                    reason="no_verified_fill", direction=side)
                log_event(
                    f"[{self.BOT_NAME}] {base}: order returned no fill and "
                    f"no exchange position was found - aborting state write",
                    "WARN")
                cleaned = self._cleanup_untracked_entry_state(
                    base,
                    "verified zero-fill entry after cross open",
                    entry_id=entry_id,
                )
                if cleaned is not True:
                    log_event(
                        f"[{self.BOT_NAME}] {base}: verified zero-fill entry "
                        f"claim/state cleanup incomplete; kept for retry",
                        "ERROR",
                    )
                return
            if amount <= 0:
                amount = contracts
                provisional = True
                log_event(
                    f"[{self.BOT_NAME}] {base}: entry fill not yet verified "
                    f"(positions unavailable) - tracking provisionally", "WARN")
            elif verified_source == "position":
                log_event(f"[{self.BOT_NAME}] {base}: entry amount verified "
                          f"from exchange position ({amount:g} contracts)",
                          "INFO")
            try:
                fees = extract_or_estimate_futures_fee(
                    self.ex, order, full, fill, amount=amount, contract_size=cs)
            except Exception:
                fees = 0.0
        try:
            from bot_utils import filled_margin_usdt
            stored_margin, _margin_verified = filled_margin_usdt(
                amount, cs, fill, lev, margin)
        except Exception:
            stored_margin = margin
        try:
            stored_notional = float(stored_margin) * float(lev)
        except Exception:
            stored_notional = notional

        state_row = {
            "position_type": side,
            "buy": fill,
            "highest": fill,
            "last_price": fill,
            "buy_time": sim_buy_time or _utc(),
            "invested_usdt": stored_margin,
            "leverage": lev,
            "amount": amount,
            "original_amount": amount,
            "funding_paid": 0.0,
            "fees_paid": fees,
            "initial_entry_fee": fees,
            "strategy": "xsec",
            "contract_size": cs,
            "entry_quality_score": quality.score,
            "entry_quality_label": quality.label,
            "entry_quality_reasons": ",".join(quality.reasons),
            "entry_id": entry_id,
            "provisional": provisional,
            "entry_price_unverified": bool(provisional and not self.simulation),
        }
        if not self.simulation:
            state_row.update({
                "futures_entry_client_order_id": _cid,
                "futures_entry_order_id": order.get("id") or order.get("orderId"),
                "futures_entry_requested_amount": contracts,
                "futures_entry_observed_amount": self._safe_float(order.get("filled"), 0.0),
            })
            from trading.original_position_identity import record_mexc_entry_position_observation
            if refreshed_entry_order:
                record_mexc_entry_position_observation(self.ex, full, refreshed_entry_order[0], state_row,
                                                       original_order=order)
            else:
                record_mexc_entry_position_observation(self.ex, full, order, state_row)
        if sim_tca_pending is not None:
            state_row[self._SIM_TCA_PENDING_FIELD] = sim_tca_pending
        if self.simulation:
            try:
                if planned_entry(self, authority, base, full, side) != planned_identity:
                    return
            except EntryIdentityConflict:
                authority.entry_identity_conflict = True
                return
            except Exception:
                return
        from bot_utils.trade_state import promote_position_generation

        from trading.original_cross_state_capture import invoke_original_cross_state_promotion
        tracked = invoke_original_cross_state_promotion(
            self, promote_position_generation,
            self.state,
            base,
            state_row,
            {"entry_id": entry_id},
            finalize_entry=True,
            create_if_absent=self.simulation,
        )
        if tracked is None:
            log_event(
                f"[{self.BOT_NAME}] {base}: final state promotion was "
                "superseded by another entry generation; no rollback was sent",
                "ERROR",
            )
            return
        if tracked is False:
            emit_entry_lifecycle(
                entry_id, bot=self.BOT_NAME, symbol=base,
                stage="state_failed", mode=entry_mode,
                reason="post_fill_state_write", direction=side)
            log_event(
                f"[{self.BOT_NAME}] {base}: state write failed after "
                f"{'LIVE' if not self.simulation else 'SIM'} {side} entry",
                "ERROR",
            )
            if not self.simulation:
                self._rollback_untracked_live_entry(
                    base, full, side, amount, lev,
                    "state write failed after entry",
                    entry_id=entry_id,
                )
            else:
                self._cleanup_untracked_entry_state(
                    base,
                    "sim state write failed after entry",
                    entry_id=entry_id,
                )
            return
        if sim_tca_pending is not None:
            self._finalize_simulated_entry_tca(
                base,
                sim_tca_pending,
                arrival_book=arrival_book,
                arrival_received_at_ms=receipt_ms,
            )
        emit_entry_lifecycle(
            entry_id, bot=self.BOT_NAME, symbol=base,
            stage="opened", mode=entry_mode, fill_price=fill,
            margin_usdt=float(stored_margin), direction=side)
        if not provisional:
            log_event(f"[{self.BOT_NAME}] OPEN {side} {base} @ {fill:.6f} "
                      f"(notional {stored_notional:.1f}, margin {stored_margin:.1f}, fee {fees:.4f})", "INFO")
            try:
                # Same format + symbol as the FUTURES open notification.
                if self._telegram_enabled():
                    from core.logger import send_telegram
                    from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
                    send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                        f"[{self.BOT_NAME}] {side} {base} @ {lev:g}x\n"
                        f"Entry: {fill:.6f} USDT\n"
                        f"Margin: {stored_margin:.2f} USDT (Notional: {stored_notional:.2f})")
            except Exception:
                pass

    def _recover_shutdown_accounting(self) -> bool:
        """Settle already-submitted CROSS closes after the monitor has stopped."""
        if self.simulation is not False:
            return True
        generation = self._emergency_close_generation
        if generation is None:
            return True
        if not generation["done"].is_set():
            return False

        from bot_utils.shutdown_control import is_approved_close_generation
        from bot_utils.trade_state import same_position_generation
        from core.futures_bot_exits import _futures_exit_intent_schema_status
        from core.futures_bot_reconcile import (
            _defer_offline_accounting_retry, _offline_accounting_retry_due,
        )
        from trading.cross_close_evidence import FIELD as close_evidence_field

        pending = False
        recovered = False
        authorized = generation.get("launcher_generations")
        for base, row in self.state.get_all().items():
            present, valid = _futures_exit_intent_schema_status(row, "full")
            accounting_pending = (
                row.get("accounting_pending") is True
                or row.get("accounting_already_booked") is True
                or row.get("verified_flat_pending_accounting") is True
            )
            if not present and not accounting_pending:
                continue
            pending = True
            if authorized is not None and not is_approved_close_generation(base, row, authorized):
                continue
            if not _offline_accounting_retry_due(row):
                continue
            recover_full = present and valid and CrossBot._can_recover_full_exit(row)
            recover_wal = row.get("accounting_already_booked") is True or (
                row.get("accounting_pending") is True and row.get(close_evidence_field) is not None
            )
            recover_offline = (not present and not recover_wal
                               and row.get("verified_flat_pending_accounting") is True)
            if not (recover_full or recover_wal or recover_offline):
                continue
            if recover_offline:
                self._recover_shutdown_flat_close(base, row)
            else:
                self._close_leg(base, row, "Pending close during shutdown",
                                recover_full_exit=recover_full, recover_accounting=recover_wal)
            live = self.state.get(base)
            if live is None:
                recovered = True
            elif (same_position_generation(live, row)
                    and live.get("buy_time") == row.get("buy_time")
                    and live.get("position_type") == row.get("position_type")
                    and _offline_accounting_retry_due(live)):
                if recover_full and live.get("full_exit_client_order_id") == row["full_exit_client_order_id"]:
                    expected = {"full_exit_client_order_id": row["full_exit_client_order_id"]}
                elif recover_wal and live.get("accounting_pending") is True:
                    expected = {"accounting_pending": True}
                elif (recover_offline and live.get("verified_flat_pending_accounting") is True
                      and not _futures_exit_intent_schema_status(live, "full")[0]):
                    expected = {"verified_flat_pending_accounting": True,
                                "full_exit_client_order_id": None}
                else:
                    continue
                _defer_offline_accounting_retry(self, base, live,
                                                expected_fields={**expected, "buy_time": row.get("buy_time")})

        if recovered and self.state.count() == 0:
            with self._shutdown_lock:
                self._emergency_closed = True
            return True
        return not pending

    def _recover_shutdown_flat_close(self, base: str, snapshot: dict) -> None:
        from bot_utils.trade_state import same_position_generation
        from core.futures_bot_exits import FuturesExitsMixin, _futures_exit_intent_schema_status
        from core.symbol_locks import close_lock

        with close_lock(base, timeout=0.0, bot_name=self.BOT_NAME) as acquired:
            if not acquired:
                return
            live = self.state.get(base)
            # The finalizer approved this snapshot before requesting the lock.
            if live != snapshot:
                return
            side = live.get("position_type")
            if (side not in {"LONG", "SHORT"}
                    or live.get("accounting_pending_partials")
                    or _futures_exit_intent_schema_status(live, "partial")[0]):
                return
            if self._still_open_on_exchange(base, side) or self.state.get(base) != live:
                return
            if not self._record_offline_close(base, live):
                return
            latest = self.state.get(base)
            if (not same_position_generation(latest, live)
                    or latest.get("buy_time") != live.get("buy_time")
                    or latest.get("position_type") != side):
                return
            booked = {
                **latest,
                "accounting_already_booked": True,
                "accounting_booked_reason": "Offline reconcile",
                "accounting_booked_sell_time": latest.get("accounting_pending_sell_time"),
                "accounting_booked_exchange_order_id": latest.get("accounting_pending_exchange_order_id"),
            }
            FuturesExitsMixin._cleanup_accounted_close_state(self, base, booked)

    def _close_leg(
        self, base: str, d: dict, reason: str, *,
        neutrality_rows: dict | None = None, recover_full_exit: bool = False,
        recover_accounting: bool = False,
    ) -> bool | None:
        """Request a close. False asks the neutrality caller to refresh its book."""
        from bot_utils.close_fragments import UNPRICED_PROTECTION_REASON, matches_unpriced_protection_snapshot
        from trading.cross_rebalance_journal import before_close
        before_close(self)
        # Serialize closes per coin: monitor (disaster/killswitch) and scan
        # (rebalance/neutrality) threads can target the same leg at once. The
        # lock + state re-check prevents two reduce-only orders -> double-booked PnL.
        from core.symbol_locks import close_lock
        lock_options = {"timeout": 0.0} if recover_full_exit or recover_accounting else {}
        with close_lock(base, bot_name=self.BOT_NAME, **lock_options) as got:
            if not got:
                return
            if not self.state.has(base):
                return
            getter = getattr(self.state, "get", None)
            live = getter(base) if callable(getter) else d
            from bot_utils.trade_state import cross_sim_margin_stop_pending, same_position_generation

            if not isinstance(live, dict):
                return
            if not same_position_generation(live, d) and live != d:
                return
            # Bind independent closes to the opening observed by the caller.
            if live.get("buy_time") != d.get("buy_time"):
                return
            recover_flat_full_exit = False
            if recover_full_exit:
                from core.futures_bot_reconcile import _offline_accounting_retry_due

                cid = d.get("full_exit_client_order_id")
                recover_flat_full_exit = live.get("verified_flat_pending_accounting") is True
                if (self.simulation is not False
                        or live.get("full_exit_client_order_id") != cid
                        or live.get("position_type") != d.get("position_type")
                        or recover_flat_full_exit != (d.get("verified_flat_pending_accounting") is True)
                        or not CrossBot._can_recover_full_exit(live)
                        or not _offline_accounting_retry_due(live)):
                    return
                if not cid and (recover_flat_full_exit or live != d
                                or not CrossBot._has_disaster_close_fragment(live)):
                    return
            if recover_accounting:
                from bot_utils.trade_state import validated_close_accounting_mode_or_none
                from trading.cross_close_evidence import FIELD
                # Cleanup may retain the accounting mode after clearing the pending flag.
                if (self.simulation is not False
                        or validated_close_accounting_mode_or_none(
                            {**live, "accounting_pending": True}, self.simulation,
                        ) is not False
                        or live.get("claim_conflict")
                        or live.get("claim_registry_pending") or live.get("accounting_pending_partials")):
                    return
                if not (
                    live.get("accounting_already_booked") is True
                    or (live.get("accounting_pending") is True and live.get(FIELD) is not None)
                ):
                    return
            if reason == UNPRICED_PROTECTION_REASON and not matches_unpriced_protection_snapshot(live, d):
                return
            # A strategy close can carry a snapshot taken before the paper
            # margin stop was armed. Let the bound protection close own it.
            if (self.simulation is True and reason in {"rebalance-out", "neutrality", "neutrality-guard"}
                    and cross_sim_margin_stop_pending(live)):
                return
            from trading.cross_rebalance_recovery import plan_close_admitted
            if not plan_close_admitted(self,base,live):return
            if recover_accounting:
                return self._close_leg_inner(base, live, reason, recover_accounting=True)
            if recover_flat_full_exit:
                return self._close_leg_inner(base, live, reason, recover_flat_full_exit=True)
            if neutrality_rows is not None:
                # The candidate lock does not protect its peer exposure.
                if not CrossBot._neutrality_book_matches(
                    self, neutrality_rows, within_rebalance=reason == "neutrality",
                ):
                    return False
                return self._close_leg_inner(base, live, reason, neutrality_rows=neutrality_rows)
            self._close_leg_inner(base, live if live else d, reason)

    def _cleanup_accounted_close_state(self, base: str, d: dict,
                                       log_event=None) -> bool:
        if log_event is None:
            from core.logger import log_event as _log_event
            log_event = _log_event
        from core.database import remove_futures_state
        from bot_utils.trade_state import (
            remove_with_restore_fields,
            update_many_if_current,
        )
        from core.futures_bot_reconcile import (
            _defer_offline_accounting_retry,
            _offline_accounting_retry_due,
        )

        if not _offline_accounting_retry_due(d):
            return False

        from bot_utils.shutdown_control import close_position_direction_guard

        expected_fields = {"buy_time": d.get("buy_time")} if self.simulation is True or d.get("buy_time") else {}
        if d.get("position_type") in ("LONG", "SHORT"):
            expected_fields["position_type"] = d["position_type"]
        expected_fields = expected_fields or None
        direction_guard = close_position_direction_guard(d)
        restore = {
            "accounting_already_booked": True,
            "accounting_booked_sell_time": d.get("accounting_booked_sell_time")
                                      or d.get("sell_time"),
            "accounting_booked_exchange_order_id": (
                d.get("accounting_booked_exchange_order_id")
                or d.get("exchange_order_id")
            ),
            "accounting_booked_reason": (
                d.get("accounting_booked_reason")
                or d.get("accounting_pending_reason")
                or d.get("reason")
                or "Cross close"
            ),
        }
        try:
            remove_futures_state(
                base, self.BOT_NAME,
                mode_is_sim=getattr(self, "simulation", None),
                expected_opened_at=d.get("buy_time"),
                expected_entry_id=d.get("entry_id"),
                **direction_guard,
            )
        except Exception as exc:
            self._log_error(f"cross remove_futures_state accounted {base}", exc)
            try:
                keep = dict(restore)
                keep["futures_state_cleanup_pending"] = True
                from trading.original_cross_state_capture import invoke_original_cross_state_update
                invoke_original_cross_state_update(
                    self, 'cleanup_pending', update_many_if_current, self.state, base, keep, d,
                    expected_fields=expected_fields,
                )
            except Exception as state_exc:
                self._log_error(f"cross mark cleanup pending {base}", state_exc)
            retry_delay = _defer_offline_accounting_retry(self, base, d, expected_fields=expected_fields)
            log_event(
                f"[{self.BOT_NAME}] {base}: close already booked, but "
                f"futures_state cleanup failed; state kept for retry in "
                f"{retry_delay:.0f}s",
                "WARN",
            )
            return False

        try:
            from trading.original_cross_state_capture import invoke_original_cross_state_remove
            ok = invoke_original_cross_state_remove(
                self, remove_with_restore_fields, self.state, base, restore, expected_row=d,
                expected_fields=expected_fields,
            )
        except Exception as exc:
            ok = False
            self._log_error(f"cross remove accounted state {base}", exc)
        if not ok:
            retry_delay = _defer_offline_accounting_retry(self, base, d, expected_fields=expected_fields)
            log_event(
                f"[{self.BOT_NAME}] {base}: close already booked, but "
                f"claim/state cleanup failed; state kept for retry in "
                f"{retry_delay:.0f}s",
                "WARN",
            )
            return False
        entry_id = d.get("entry_id")
        if isinstance(entry_id, str) and entry_id.strip():
            try:
                remove_futures_state(
                    base, self.BOT_NAME,
                    mode_is_sim=getattr(self, "simulation", None),
                    expected_opened_at=d.get("buy_time"),
                    expected_entry_id=entry_id,
                    **direction_guard,
                )
            except Exception as exc:
                self._log_error(
                    f"cross finalize futures_state cleanup {base}", exc
                )
        return True

    def _close_leg_inner(
        self, base: str, d: dict, reason: str, *, neutrality_rows: dict | None = None,
        recover_accounting: bool = False, shutdown_close: bool = False, recover_flat_full_exit: bool = False,
    ) -> bool | float | None:
        from core.logger import log_event, _date as _utc
        from core.futures_bot_exits import (
            _futures_full_exit_clear_fields,
        )
        from bot_utils.futures_math import calc_unrealized_pnl, price_move_pct
        full = f"{base}/USDT:USDT"
        blocked_fragments = getattr(
            self, "_close_fragment_recovery_blocked", None
        )
        if isinstance(blocked_fragments, set) and base in blocked_fragments:
            log_event(
                f"[{self.BOT_NAME}] {base}: close blocked pending restart "
                f"reconciliation of an undurable verified fill fragment",
                "ERROR",
            )
            return
        pos_type = CrossBot._safe_exchange_text(
            d.get("position_type"),
        ).upper()
        entry = CrossBot._safe_positive_price(d.get("buy"))
        if d.get("accounting_already_booked"):
            CrossBot._cleanup_accounted_close_state(
                self, base, d, log_event=log_event)
            return
        if (not d.get("accounting_pending")
                and CrossBot._sim_price_basis_unverified(self, base, d)):
            log_event(f"[{self.BOT_NAME}] {base}: SIM close needs verified price basis", "WAIT")
            return
        if d.get("verified_flat_pending_accounting") and not (
            (recover_accounting and d.get("accounting_pending") is True)
            or (recover_flat_full_exit and d.get("full_exit_client_order_id"))
        ):
            log_event(
                f"[{self.BOT_NAME}] {base}: position already verified flat; "
                f"waiting for reconcile/offline accounting",
                            "WARN",
            )
            return
        if pos_type not in {"LONG", "SHORT"}:
            log_event(
                f"[{self.BOT_NAME}] {base}: invalid position side "
                f"{d.get('position_type')!r} - close blocked, state kept",
                "ERROR",
            )
            return
        margin = CrossBot._safe_float(self, d.get("invested_usdt"), 0.0)
        lev = CrossBot._safe_float(self, d.get("leverage"), 1.0)
        amt = CrossBot._safe_float(self, d.get("amount"), 0.0)
        entry_fee = CrossBot._safe_float(self, d.get("fees_paid"), 0.0)
        if self.simulation and shutdown_close:
            from bot_utils import safe_proportional_fee

            initial_fee = CrossBot._safe_float(self, d.get("initial_entry_fee", entry_fee), 0.0)
            original_amount = CrossBot._safe_positive_price(d.get("original_amount")) or amt
            entry_fee = safe_proportional_fee(
                initial_fee, amt, original_amount, partial_sold=d.get("partial_sold", False),
            )
        elif self.simulation and d.get("partial_sold") is True:
            # The partial booking already charged its share of the original
            # entry fee and its own exit fee. fees_paid includes that exit fee.
            initial_fee = CrossBot._safe_float(self, d.get("initial_entry_fee"), None)
            original_amount = CrossBot._safe_float(self, d.get("original_amount"), None)
            if (initial_fee is not None and initial_fee >= 0
                    and original_amount is not None and 0 < amt < original_amount):
                from bot_utils import safe_proportional_fee

                entry_fee = safe_proportional_fee(initial_fee, amt, original_amount, partial_sold=True)
        contract_size = 1.0 if self.simulation else (
            CrossBot._safe_positive_price(d.get("entry_contract_size"))
            or CrossBot._safe_positive_price(d.get("contract_size"))
        )
        close_fee = 0.0
        close_fee_is_total = False
        fill_price_known = False
        close_price = CrossBot._safe_positive_price(d.get("last_price")) or entry
        exch_oid = None
        profit_usdt = 0.0
        live_close_already_verified = False
        pending_accounting = bool(d.get("accounting_pending"))
        neutrality_wal = neutrality_rows is not None and self.simulation is True and not pending_accounting
        within_rebalance = reason == "neutrality"
        pending_oid = d.get("pending_close_order_id")
        disaster_fragment_amount = 0.0
        disaster_hours = None
        if self.simulation is False and not pending_accounting:
            from trading.cross_close_evidence import DISASTER_CLOSE_INTENT, disaster_close_hours

            close_cid = d.get("full_exit_client_order_id")
            if close_cid:
                disaster_hours = disaster_close_hours(d, DISASTER_CLOSE_INTENT, close_cid)
                if disaster_hours is not None:
                    reason = "disaster-stop"
        if not self.simulation and any(
            key in d
            for key in (
                "pending_close_filled_amount",
                "pending_close_notional_sum",
                "pending_close_price",
                "pending_close_fee",
            )
        ):
            try:
                from bot_utils.close_fragments import pending_close_values

                filled, _, _, fragment_oid = pending_close_values(d)
                # A confirmed disaster-stop fragment keeps its protection reason
                # when another close caller finishes the same opening.
                if (not pending_accounting and filled > 0 and fragment_oid
                        and d.get("pending_close_reason") == "disaster-stop"):
                    reason = "disaster-stop"
                    disaster_fragment_amount = filled
                    if disaster_hours is None:
                        from trading.cross_close_evidence import DISASTER_CLOSE_FILL, disaster_close_hours

                        disaster_hours = disaster_close_hours(d, DISASTER_CLOSE_FILL)
            except (TypeError, ValueError, OverflowError):
                log_event(
                    f"[{self.BOT_NAME}] {base}: invalid pending close fragment - "
                    "state kept for reconcile/offline accounting",
                    "WARN",
                )
                return

        def _pending_fragment_is_complete(
            fragment_amount: float,
            fragment_price: float,
            fragment_fee: float,
            fragment_state: dict | None = None,
        ) -> bool:
            if fragment_state is not None:
                raw_fee = fragment_state.get("pending_close_fee")
                if raw_fee is not None:
                    if isinstance(raw_fee, bool):
                        return False
                    try:
                        if not math.isfinite(float(raw_fee)):
                            return False
                    except (TypeError, ValueError, OverflowError):
                        return False
            if (
                not math.isfinite(fragment_amount)
                or not math.isfinite(fragment_price)
                or not math.isfinite(fragment_fee)
            ):
                return False
            if fragment_amount <= 0 or fragment_price <= 0 or amt <= 0:
                return False
            tolerance = max(1e-12, abs(amt) * 1e-9)
            return abs(fragment_amount - amt) <= tolerance

        def _finite_non_bool_number(value) -> bool:
            if isinstance(value, bool):
                return False
            try:
                return math.isfinite(float(value))
            except (TypeError, ValueError, OverflowError):
                return False

        def _log_invalid_pending_fragment() -> None:
            from core.futures_bot_exits import _defer_verified_flat_close

            _defer_verified_flat_close(self, base, d, reason, log_event)
            log_event(
                f"[{self.BOT_NAME}] {base}: invalid pending close "
                f"fragment - state kept for reconcile/offline accounting",
                "WARN",
            )

        if d.get("claim_conflict") and not pending_accounting:
            warned = getattr(self, "_claim_conflict_warned", set())
            if base not in warned:
                log_event(
                    f"[{self.BOT_NAME}] {base}: registry claim conflict - "
                    f"close skipped fail-closed; run claim/state repair",
                    "ERROR",
                )
                warned.add(base)
                self._claim_conflict_warned = warned
            return

        if pending_accounting:
            pending_price = (
                CrossBot._safe_positive_price(d.get("accounting_pending_sell_price"))
                or CrossBot._safe_positive_price(d.get("pending_close_price"))
            )
            if pending_price <= 0:
                log_event(
                    f"[{self.BOT_NAME}] {base}: invalid accounting_pending "
                    f"close price - state kept for reconcile/offline accounting",
                    "WARN",
                )
                return
            close_price = pending_price
            if d.get("accounting_pending_fees_usdt") is not None:
                if not _finite_non_bool_number(
                    d.get("accounting_pending_fees_usdt")
                ):
                    log_event(
                        f"[{self.BOT_NAME}] {base}: invalid accounting_pending "
                        f"fees - state kept for reconcile/offline accounting",
                        "WARN",
                    )
                    return
                close_fee = CrossBot._safe_float(
                    self, d.get("accounting_pending_fees_usdt"), close_fee)
                close_fee_is_total = True
            else:
                close_fee = max(0.0, CrossBot._safe_float(
                    self, d.get("pending_close_fee"), close_fee))
            exch_oid = (
                d.get("accounting_pending_exchange_order_id")
                or d.get("pending_close_order_id")
                or exch_oid
            )
            live_close_already_verified = True

        has_pending_close_fragment = any(
            d.get(k) is not None
            for k in (
                "pending_close_price",
                "pending_close_filled_amount",
                "pending_close_notional_sum",
                "pending_close_fee",
                "pending_close_order_id",
            )
        )
        if (not self.simulation and has_pending_close_fragment
                and (pending_accounting or not d.get("full_exit_client_order_id"))):
            _closed = False
            try:
                from bot_utils import verify_position_closed
                from bot_utils.close_fragments import pending_close_values
                _closed, _remaining = verify_position_closed(
                    self.ex,
                    full,
                    expected_position_side=pos_type,
                )
                if _closed:
                    _amt, _price, _fee, _oid = pending_close_values(d)
                    if not _pending_fragment_is_complete(_amt, _price, _fee, d):
                        _log_invalid_pending_fragment()
                        return
                    if _price > 0:
                        close_price = _price
                    close_fee = _fee
                    close_fee_is_total = False
                    exch_oid = _oid or exch_oid
                    live_close_already_verified = True
                elif disaster_fragment_amount > 0.0 and (
                    _remaining <= 0.0 or not math.isclose(_remaining, amt - disaster_fragment_amount, rel_tol=1e-9)
                ):
                    log_event(f"[{self.BOT_NAME}] {base}: disaster-stop residual could not be verified", "WARN")
                    return
            except Exception:
                if _closed:
                    _log_invalid_pending_fragment()
                    return
                if disaster_fragment_amount > 0.0:
                    return

        exit_observation = None
        if self.simulation and not pending_accounting:
            used_book_price = False
            # Realistic exit: cross the spread (long -> sell into the bid, short ->
            # buy at the ask) so SIM pays the round-trip spread, not the mid.
            try:
                # Optional depth must leave time for the original emergency
                # ticker and the shutdown accounting path.
                depth_deadline = time.monotonic() + 1.0 if shutdown_close else None
                exit_book_reservation = try_consume_api_call(
                    "cross_exit_fetch_order_book",
                    return_reservation=True,
                    deadline_monotonic=depth_deadline,
                )
                if exit_book_reservation:
                    try:
                        ob = (self._cross_sim_shutdown_book(full, depth_deadline) if shutdown_close
                              else self.ex.fetch_order_book(full, limit=5))
                        if not explicit_trade_symbol_matches(ob, full):
                            raise ValueError(
                                "cross exit order book changed requested symbol"
                            )
                    except Exception:
                        if isinstance(
                            exit_book_reservation, ApiCallReservation
                        ):
                            try:
                                record_api_error(
                                    "cross_exit_fetch_order_book",
                                    exit_book_reservation,
                                    reservation_deadline_monotonic=depth_deadline,
                                )
                            except Exception:
                                pass
                        raise
                    try:
                        exit_receipt = CrossBot._cross_sim_book_receipt(ob, full)
                    except Exception:
                        exit_receipt = None
                    try:
                        exit_side = "sell" if pos_type == "LONG" else "buy"
                        levels = (ob or {}).get("bids" if exit_side == "sell" else "asks") or []
                        exit_book_price = CrossBot._safe_positive_price(levels[0][0]) if levels else 0.0
                        if exit_book_price > 0 and amt > 0:
                            from trading.execution_quality import depth_vwap

                            depth = self._cross_sim_base_depth(full, ob, exit_side)
                            try:
                                estimate = depth_vwap(depth, amount=amt, side=exit_side)
                            except ValueError:
                                pass  # Keep the paper quote if depth arithmetic is unusable.
                            else:
                                if estimate.vwap is not None and math.isclose(estimate.coverage, 1.0, rel_tol=1e-12):
                                    exit_book_price = estimate.vwap
                                    if exit_receipt is not None:
                                        try:
                                            from core.clock import try_exchange_observation_ms
                                            opposite = ob["asks" if exit_side == "sell" else "bids"][0]
                                            opposite_touch = tuple(opposite[:2])
                                            exit_observation = try_exchange_observation_ms()
                                        except Exception:
                                            pass
                    except Exception:
                        if isinstance(
                            exit_book_reservation, ApiCallReservation
                        ):
                            try:
                                record_api_error(
                                    "cross_exit_fetch_order_book",
                                    exit_book_reservation,
                                    reservation_deadline_monotonic=depth_deadline,
                                )
                            except Exception:
                                pass
                        raise
                    if exit_book_price > 0:
                        close_price = exit_book_price
                        used_book_price = True
                    elif isinstance(
                        exit_book_reservation, ApiCallReservation
                    ):
                        try:
                            record_api_error(
                                "cross_exit_fetch_order_book",
                                exit_book_reservation,
                                reservation_deadline_monotonic=depth_deadline,
                            )
                        except Exception:
                            pass
            except Exception:
                pass
            if shutdown_close and not used_book_price:
                from bot_utils.futures_exits import _emergency_ticker_price

                ticker_price = _emergency_ticker_price(self.ex, base, full, self.ticker_cache, log_event)
                if ticker_price > 0:
                    close_price = ticker_price
                elif not CrossBot._safe_positive_price(d.get("last_price")):
                    log_event(f"  {base}: NO market price available - using entry as "
                              "approximation. PnL may be unreliable.", "WARN")
            from bot_utils.fee_math import taker_fee_rate
            exit_rate = taker_fee_rate(self.ex, full)
            close_fee = amt * (contract_size or 1.0) * close_price * exit_rate
            if neutrality_rows is not None and not CrossBot._neutrality_book_matches(
                self, neutrality_rows, within_rebalance=within_rebalance,
            ):
                return False
        elif amt > 0 and not live_close_already_verified:
            #  LIVE: reduce-only market close 
            from bot_utils import (futures_contract_size,
                                   is_no_position_error,
                                   verify_position_closed)
            from config.exchange_config import safe_amount_to_precision
            lev_int = max(1, int(__import__("math").ceil(lev)))
            try:
                from bot_utils.close_fragments import pending_close_values

                prior_filled, _px, _fee, _oid = pending_close_values(d)
            except Exception:
                prior_filled = 0.0
            if d.get("full_exit_client_order_id"):
                close_amount = CrossBot._safe_positive_price(d.get("full_exit_requested_amount"))
            else:
                close_amount = max(0.0, amt - prior_filled)
                try:
                    rounded_amt = CrossBot._precision_amount_or_none(
                        safe_amount_to_precision(self.ex, full, close_amount)
                    )
                    if rounded_amt is None:
                        log_event(
                            f"[{self.BOT_NAME}] {base}: close precision amount "
                            "invalid - keeping state for retry",
                            "ERROR",
                        )
                        return
                    close_amount = rounded_amt
                except Exception:
                    pass
            if close_amount <= 0:
                log_event(f"[{self.BOT_NAME}] {base}: close amount rounded to 0 "
                          f"- keeping state for retry", "WARN")
                return
            close_side = "sell" if pos_type == "LONG" else "buy"
            try:
                from core.futures_bot_exits import (
                    _recover_or_submit_futures_full_exit,
                )

                submit_options = {}
                if reason == "disaster-stop":
                    if disaster_hours is None:
                        disaster_hours = CrossBot._disaster_blacklist_hours(self)
                    submit_options["cross_disaster_blacklist_hours"] = disaster_hours
                stale_at_submit = False
                if shutdown_close:
                    submit_options["shutdown_close"] = True
                if neutrality_rows is not None:
                    def admit_neutrality_submission():
                        nonlocal stale_at_submit
                        # The full-exit helper has added its verified intent to d.
                        stale_at_submit = not CrossBot._neutrality_book_matches(
                            self, {**neutrality_rows, base: d}, within_rebalance=within_rebalance,
                        )
                        return not stale_at_submit

                    submit_options["new_submission_admitted"] = admit_neutrality_submission

                (
                    order,
                    close_amount,
                    full_exit_order_terminal,
                ) = _recover_or_submit_futures_full_exit(
                    self,
                    base,
                    d,
                    symbol_full=full,
                    requested_amount=close_amount,
                    position_side=pos_type,
                    close_side=close_side,
                    margin_mode="cross",
                    leverage=lev_int,
                    action_label=f"cross close {base}",
                    log_event=log_event,
                    **submit_options,
                )
                if stale_at_submit:
                    # No SDK call was made. Undo only our new intent, never a
                    # prior submission or a candidate that changed meanwhile.
                    if not neutrality_rows[base].get("full_exit_client_order_id"):
                        from bot_utils.trade_state import update_many_if_current

                        cleared = _futures_full_exit_clear_fields(d)
                        expected_intent = {key: d.get(key) for key in cleared}
                        expected_intent["buy_time"] = d.get("buy_time")
                        if not update_many_if_current(
                            self.state, base, cleared, d, expected_fields=expected_intent,
                        ):
                            log_event(
                                f"[{self.BOT_NAME}] {base}: unsent neutrality exit intent "
                                "could not be cleared durably; recovery remains required",
                                "WARN",
                            )
                    return False
                if order is None:
                    return
            except Exception as e:
                if recover_flat_full_exit:
                    self._log_error(f"cross flat close recovery {base}", e)
                    return
                if is_no_position_error(e):
                    try:
                        _closed, _remaining = verify_position_closed(
                            self.ex,
                            full,
                            expected_position_side=pos_type,
                        )
                    except Exception as ve:
                        self._log_error(f"cross verify-close-after-error {base}", ve)
                        log_event(
                            f"[{self.BOT_NAME}] {base}: close error looked flat "
                            f"but verification failed - kept for reconcile",
                            "WARN",
                        )
                        return
                    if _closed:
                        if not d.get("pending_close_order_id"):
                            from core.futures_bot_exits import _defer_verified_flat_close

                            _defer_verified_flat_close(
                                self, base, d, reason, log_event,
                            )
                            log_event(
                                f"[{self.BOT_NAME}] {base}: position already "
                                f"flat on exchange ({str(e)[:80]}) - keeping "
                                f"state for reconcile/offline accounting",
                                "WARN",
                            )
                            return
                        log_event(
                            f"[{self.BOT_NAME}] {base}: position already flat "
                            f"on exchange ({str(e)[:80]}) after our close "
                            f"order - booking pending close",
                            "WARN",
                        )
                        try:
                            from bot_utils.close_fragments import pending_close_values
                            _amt, _price, _fee, _oid = pending_close_values(d)
                            if not _pending_fragment_is_complete(_amt, _price, _fee, d):
                                _log_invalid_pending_fragment()
                                return
                            if _price > 0:
                                close_price = _price
                            close_fee = _fee
                            close_fee_is_total = False
                            exch_oid = _oid or pending_oid or exch_oid
                        except Exception:
                            _log_invalid_pending_fragment()
                            return
                        live_close_already_verified = True
                    else:
                        log_event(
                            f"[{self.BOT_NAME}] {base}: close error but "
                            f"{_remaining:.6f} contracts remain - kept for retry",
                            "WARN",
                        )
                        return
                else:
                    log_event(f"[{self.BOT_NAME}] {base}: close FAILED ({e}) - "
                              f"position KEPT for retry; close MANUALLY if it persists",
                              "ERROR")
                    self._log_error(f"cross close {base}", e)
                    return   # keep state -> monitor / next rebalance retries
            if live_close_already_verified:
                order = {}
            else:
                exch_oid = (
                    order_id_text_or_none(order.get("id"))
                    or order_id_text_or_none(order.get("orderId"))
                )
                try:
                    from bot_utils.futures_exits import _resolve_fill_price
                    close_price, _fill_src = _resolve_fill_price(
                        self.ex,
                        full,
                        order,
                        close_price,
                        log_event,
                        expected_side=close_side,
                        expected_position_side=pos_type,
                        expected_client_id=d.get("full_exit_client_order_id"),
                        expected_amount=close_amount,
                        contract_size=contract_size or None,
                    )
                    fill_price_known = _fill_src in {"order", "fetch_order", "trades"}
                except Exception:
                    fill_price_known = False
                if not contract_size:
                    try:
                        contract_size = CrossBot._safe_positive_price(futures_contract_size(self.ex, full))
                    except Exception:
                        contract_size = 1.0
                if not contract_size:
                    log_event(
                        f"[{self.BOT_NAME}] {base}: full close contract size "
                        "unavailable - accounting deferred",
                        "ERROR",
                    )
                    return

                from core.futures_bot_exits import _verify_full_exit_coverage

                evidence = _verify_full_exit_coverage(
                    self, base, d, order, symbol_full=full,
                    close_amount=close_amount, close_price=close_price,
                    price_known=fill_price_known,
                    order_terminal=full_exit_order_terminal, contract_size=contract_size,
                    position_side=pos_type, reason=reason, log_event=log_event,
                )
                if evidence is None:
                    return
                _amount, close_price, close_fee, exch_oid = evidence
                close_fee_is_total = False

        if not self.simulation and (d.get("unpriced_external_partials")
                                    or d.get("entry_price_unverified") is True):
            from core.futures_bot_exits import _defer_verified_flat_close

            _defer_verified_flat_close(self, base, d, reason, log_event)
            return

        #  Record REALIZED PnL (so get_today_pnl / metrics / killswitch work) 
        if entry > 0 and close_price > 0 and margin > 0 and amt > 0:
            pnl_usdt, _ = calc_unrealized_pnl(entry, close_price, margin, lev, pos_type)
            funding_resolution_pending = False
            funding_history_resolved = False
            funding_requires_history = (
                d.get("entry_funding_window_unverified") is True
                or d.get("accounting_pending_funding_unverified") is True
            )
            from bot_utils.futures_funding import has_pending_funding_scope_conflict
            from trading.position_cash_runtime import (
                MEXC_CLOSE_CID_FIELD, is_mexc_whole_position_cash, mexc_whole_close_client_id,
                resolve_mexc_whole_position_cash,
            )
            mexc_whole_cash = not self.simulation and is_mexc_whole_position_cash(self.ex, d, bot_name=self.BOT_NAME)
            mexc_close_cid = mexc_whole_close_client_id(d) if mexc_whole_cash else None
            funding_scope_conflict = not self.simulation and has_pending_funding_scope_conflict(d)
            frozen_accounting = (pending_accounting and not funding_requires_history
                                 and not funding_scope_conflict and not mexc_whole_cash)
            if frozen_accounting:
                # A complete WAL already binds its execution time and exact
                # numeric costs. Legacy evidence remains absent/unknown; never
                # reprice this fragment at today's rate or wall clock.
                sell_time = d.get("accounting_pending_sell_time")
                if type(sell_time) is not str or len(sell_time) != 19:
                    log_event(f"[{self.BOT_NAME}] {base}: frozen close time "
                              "missing - accounting kept for recovery", "ERROR")
                    return
                funding_evidence = d.get("accounting_pending_funding_evidence")
            else:
                from bot_utils.futures_funding import freeze_funding_close_time, select_funding_close_time
                candidate_time = d.get("accounting_pending_sell_time") if pending_accounting else _utc()
                if neutrality_wal:
                    # A SIM trim has no physical fill. Its cutoff belongs to
                    # the guarded accounting write, after funding is computed.
                    sell_time = select_funding_close_time(d, candidate_time)
                else:
                    if (shutdown_close and self.simulation and not pending_accounting
                            and d.get("funding_close_time") is not None):
                        # The fresh SIM valuation supersedes a cutoff without a close WAL.
                        d = dict(d, funding_close_time=None)
                    sell_time = freeze_funding_close_time(
                        self.state, base, d, candidate_time, require_current_opening=True,
                    )
                if sell_time is None or (pending_accounting and sell_time != candidate_time):
                    log_event(f"[{self.BOT_NAME}] {base}: close funding cutoff "
                              "not durable - accounting deferred", "ERROR")
                    return
                funding_evidence = None
            funding_schedule = {}
            funding = CrossBot._safe_float(self, d.get("funding_paid"), 0.0)
            if frozen_accounting:
                funding = CrossBot._safe_float(
                    self, d.get("accounting_pending_funding_paid"), funding,
                )
            elif self.simulation:
                from bot_utils.futures_funding import sim_fragment_funding
                funding, funding_evidence = sim_fragment_funding(
                    self.ex, bot_name=self.BOT_NAME, symbol=base, row=d,
                    sell_time=sell_time, closed_amount=amt, contract_size=contract_size or 1.0,
                    exchange_order_id=exch_oid, schedule_out=funding_schedule,
                )
            elif mexc_whole_cash:
                cash_fragment = resolve_mexc_whole_position_cash(self.ex, bot_name=self.BOT_NAME, symbol=base,
                    row=d, sell_time=sell_time, closed_amount=amt, contract_size=contract_size,
                    exchange_order_id=exch_oid, close_client_order_id=mexc_close_cid)
                funding_resolution_pending = cash_fragment is None
                if cash_fragment is not None:
                    funding, funding_evidence = cash_fragment
                    sell_time = funding_evidence['binding']['sell_time']
                    funding_history_resolved = True
            elif funding_scope_conflict:
                funding_evidence = d["accounting_pending_funding_evidence"]
                funding_resolution_pending = True
            else:
                resolution = {}
                partial_sold = bool(d.get("partial_sold"))
                original_amount = CrossBot._safe_float(self, d.get("original_amount"), amt)
                notional_for_history = margin * lev
                if partial_sold and original_amount > 0 and 0 < amt < original_amount:
                    notional_for_history /= amt / original_amount
                try:
                    if funding_requires_history:
                        from bot_utils.futures_funding import fetch_realized_funding
                        realized = fetch_realized_funding(
                            self.ex, full, d.get("buy_time"),
                            notional_usdt=notional_for_history,
                            until_time_str=sell_time, _history_evidence=resolution,
                            _expected_position_type=pos_type,
                        )
                    else:
                        from bot_utils import fetch_or_estimate_funding
                        realized = fetch_or_estimate_funding(
                            self.ex, full, d.get("buy_time"),
                            notional_usdt=notional_for_history, pos_type=pos_type,
                            fallback_state_value=funding, until_time_str=sell_time,
                            _resolution_evidence=resolution,
                        )
                    parsed_funding = CrossBot._safe_float(self, realized, None)
                    if parsed_funding is not None:
                        if resolution.get("source") == "private_account_payments":
                            from bot_utils.futures_funding import allocate_private_funding_remaining
                            parsed_funding = allocate_private_funding_remaining(parsed_funding, d)
                        elif partial_sold:
                            from bot_utils import safe_remaining_funding
                            parsed_funding = safe_remaining_funding(
                                parsed_funding, amt, original_amount, partial_sold=True,
                                booked_on_partials=CrossBot._safe_float(
                                    self, d.get("funding_booked_on_partials"), 0.0),
                                booked_on_partials_known=d.get("funding_booked_on_partials_known") is True,
                            )
                    funding_resolution_pending = parsed_funding is None
                    if funding_requires_history:
                        funding_history_resolved = parsed_funding is not None
                    if parsed_funding is not None:
                        funding = parsed_funding
                except Exception:
                    funding_resolution_pending = True
                from bot_utils.futures_funding import live_close_funding_evidence
                funding_evidence = live_close_funding_evidence(
                    bot_name=self.BOT_NAME, symbol=base, row=d, sell_time=sell_time,
                    closed_amount=amt,
                    contract_size=contract_size or 1.0,
                    booked_cost=funding, resolution=resolution, exchange_order_id=exch_oid,
                )
            total_fees = close_fee if close_fee_is_total else entry_fee + close_fee
            if not frozen_accounting:
                modeled_funding = funding
                total_fees, funding = self._clamp_cross_sim_costs(
                    full, d, total_fees, funding, log_event=log_event)
                if funding != modeled_funding:
                    # A rejected model cannot certify the accounting placeholder.
                    funding_evidence = None
            profit_usdt = round(pnl_usdt - total_fees - funding, 4)
            profit_pct = price_move_pct(entry, close_price, pos_type)
            try:
                mfe_pct = max(CrossBot._safe_float(
                    self, d.get("max_profit_pct"), profit_pct), profit_pct)
            except Exception:
                mfe_pct = profit_pct
            try:
                mae_pct = min(CrossBot._safe_float(
                    self, d.get("min_profit_pct"), profit_pct), profit_pct)
            except Exception:
                mae_pct = profit_pct
            giveback_pct = max(0.0, mfe_pct - profit_pct)
            reason_for_db = f"Cross {reason}"
            if pending_accounting:
                if not funding_requires_history and not mexc_whole_cash:
                    try:
                        profit_usdt = CrossBot._safe_float(
                            self,
                            d.get("accounting_pending_profit_usdt"),
                            profit_usdt,
                        )
                    except Exception:
                        pass
                try:
                    profit_pct = CrossBot._safe_float(
                        self, d.get("accounting_pending_profit_pct"), profit_pct)
                except Exception:
                    pass
                if not funding_requires_history and not mexc_whole_cash:
                    try:
                        funding = CrossBot._safe_float(
                            self,
                            d.get("accounting_pending_funding_paid"),
                            funding,
                        )
                    except Exception:
                        pass
                try:
                    mfe_pct = CrossBot._safe_float(
                        self, d.get("accounting_pending_mfe_pct"), mfe_pct)
                except Exception:
                    pass
                try:
                    mae_pct = CrossBot._safe_float(
                        self, d.get("accounting_pending_mae_pct"), mae_pct)
                except Exception:
                    pass
                try:
                    giveback_pct = CrossBot._safe_float(
                        self, d.get("accounting_pending_giveback_pct"), giveback_pct)
                except Exception:
                    pass
                sell_time = d.get("accounting_pending_sell_time") or sell_time
                reason_for_db = d.get("accounting_pending_reason") or reason_for_db
            from bot_utils.trade_state import (
                validated_close_accounting_mode_or_none,
            )
            accounting_mode_is_sim = validated_close_accounting_mode_or_none(
                d, self.simulation
            )
            if accounting_mode_is_sim is None:
                log_event(
                    f"[{self.BOT_NAME}] {base}: close accounting mode "
                    "conflicts with runtime; state kept for recovery",
                    "ERROR",
                )
                return
            entry_quality_score = d.get("entry_quality_score")
            entry_quality_label = d.get("entry_quality_label")
            entry_quality_reasons = d.get("entry_quality_reasons")
            # Ordinary CROSS closes omit this operand (SQL NULL). The
            # launcher may instead have frozen an actual numeric value.
            trade_liquidation_price = None
            if pending_accounting:
                trade_liquidation_price = d.get("accounting_pending_liquidation_price")
                if trade_liquidation_price is not None and (
                        type(trade_liquidation_price) not in (int, float)
                        or not math.isfinite(trade_liquidation_price) or trade_liquidation_price < 0):
                    log_event(f"[{self.BOT_NAME}] {base}: invalid pending liquidation price", "ERROR")
                    return
                entry_quality_score = d.get(
                    "accounting_pending_entry_quality_score",
                    entry_quality_score,
                )
                entry_quality_label = d.get(
                    "accounting_pending_entry_quality_label",
                    entry_quality_label,
                )
                entry_quality_reasons = d.get(
                    "accounting_pending_entry_quality_reasons",
                    entry_quality_reasons,
                )
            pending_close = {
                "accounting_pending": True,
                "accounting_pending_reason": reason_for_db,
                "accounting_pending_sell_price": close_price,
                "accounting_pending_sell_time": sell_time,
                "accounting_pending_profit_pct": profit_pct,
                "accounting_pending_profit_usdt": profit_usdt,
                "accounting_pending_mode_is_sim": accounting_mode_is_sim,
                "accounting_pending_fees_usdt": total_fees,
                "accounting_pending_funding_paid": funding,
                "accounting_pending_funding_evidence": funding_evidence,
                "accounting_pending_exchange_order_id": exch_oid,
                "accounting_pending_mfe_pct": mfe_pct,
                "accounting_pending_mae_pct": mae_pct,
                "accounting_pending_giveback_pct": giveback_pct,
                "accounting_pending_entry_quality_score": entry_quality_score,
                "accounting_pending_entry_quality_label": entry_quality_label,
                "accounting_pending_entry_quality_reasons": entry_quality_reasons,
            }
            blacklist_field = "accounting_pending_cross_disaster_blacklist_hours"
            blacklist_hours = d.get(blacklist_field) if pending_accounting else None
            if not pending_accounting and not accounting_mode_is_sim and reason_for_db == "Cross disaster-stop":
                blacklist_hours = disaster_hours if disaster_hours is not None else CrossBot._disaster_blacklist_hours(self)
            if blacklist_hours is not None:
                pending_close[blacklist_field] = blacklist_hours
            frozen_funding_schedule = None
            if accounting_mode_is_sim:
                from trading.cross_sim_funding_schedule import PENDING_FIELD, freeze_schedule

                if frozen_accounting:
                    frozen_funding_schedule = d.get(PENDING_FIELD)
                elif funding_schedule:
                    frozen_funding_schedule = freeze_schedule(
                        getattr(self.ex, "id", None), funding_evidence, funding_schedule)
                if frozen_funding_schedule is not None:
                    pending_close[PENDING_FIELD] = frozen_funding_schedule
            # Never assign a new origin to a legacy pending journal.
            if not pending_accounting or "accounting_pending_liquidation_price" in d:
                pending_close["accounting_pending_liquidation_price"] = trade_liquidation_price
            if funding_resolution_pending:
                pending_close["accounting_pending_funding_unverified"] = True
            elif funding_history_resolved:
                pending_close["entry_funding_window_unverified"] = False
                pending_close["accounting_pending_funding_unverified"] = False
            if not self.simulation:
                pending_close.update(_futures_full_exit_clear_fields(d))
                if mexc_whole_cash and mexc_close_cid is not None:
                    pending_close[MEXC_CLOSE_CID_FIELD] = mexc_close_cid
                    if funding_history_resolved:
                        pending_close['funding_close_time'] = sell_time
            book_guard = {}
            if neutrality_wal:
                if not within_rebalance and getattr(self, "_rebalance_in_progress", False):
                    return False
                from bot_utils.trade_state import trade_state_book_sha256

                pending_close["funding_close_time"] = sell_time
                try:
                    book_guard["expected_book_sha256"] = trade_state_book_sha256(neutrality_rows)
                except (TypeError, ValueError):
                    return False
            confirmed_wal = False
            try:
                from bot_utils.trade_state import (
                    same_position_generation,
                    update_many_if_current,
                )

                from trading.original_cross_state_capture import invoke_original_cross_state_update
                expected_fields = {"buy_time": d.get("buy_time")}
                if d.get("position_type") in ("LONG", "SHORT"):
                    expected_fields["position_type"] = d["position_type"]
                pending_persisted = invoke_original_cross_state_update(
                    self, 'terminal_recovery_wal' if pending_accounting else 'terminal_wal',
                    update_many_if_current, self.state, base, pending_close, d,
                    expected_fields=expected_fields, **book_guard,
                )
                getter = getattr(self.state, "get", None)
                if pending_persisted and callable(getter):
                    current = getter(base)
                    pending_persisted = bool(
                        same_position_generation(current, d)
                        and all(current.get(key) == value for key, value in expected_fields.items())
                        and all(
                            key in current and current[key] == value
                            for key, value in pending_close.items()
                        )
                    )
                    confirmed_wal = pending_persisted
            except Exception as state_err:
                pending_persisted = False
                self._log_error(
                    f"cross full accounting write-ahead {base}", state_err)
            if pending_persisted is not None and pending_persisted is not True:
                if neutrality_wal and not CrossBot._neutrality_book_matches(
                    self, neutrality_rows, within_rebalance=within_rebalance,
                ):
                    return False
                log_event(
                    f"[{self.BOT_NAME}] {base}: verified flat close was not "
                    f"booked because its accounting recovery marker was not "
                    f"durable",
                    "ERROR",
                )
                return
            if funding_resolution_pending:
                log_event(
                    f"[{self.BOT_NAME}] {base}: verified flat close kept for "
                    "accounting recovery because exact funding history is "
                    "unavailable",
                    "ERROR",
                )
                return
            try:
                from core.database import save_trade_db
                from trading.cross_close_evidence import FIELD as cross_close_field, validate_close_evidence

                close_evidence = d.get(cross_close_field)
                if close_evidence is not None:
                    validate_close_evidence(close_evidence, symbol=base, entry_id=d.get("entry_id"),
                        buy_time=d.get("buy_time"), position_side=pos_type, contracts=amt,
                        exchange_order_id=exch_oid, scope=CrossBot._cross_risk_scope(self), market=full)
                trade_row = dict(
                    bot_name=self.BOT_NAME, mode_is_sim=accounting_mode_is_sim, symbol=base,
                    buy_price=entry, sell_price=close_price,
                    buy_time=d.get("buy_time", ""), sell_time=sell_time,
                    profit_pct=profit_pct, profit_usdt=profit_usdt,
                    invested_usdt=margin, reason=reason_for_db,
                    is_futures=True, position_type=pos_type, leverage=lev,
                    liquidation_price=trade_liquidation_price,
                    funding_paid=funding, funding_evidence=funding_evidence, fees_usdt=total_fees,
                    exchange_order_id=exch_oid,
                    mfe_pct=mfe_pct, mae_pct=mae_pct,
                    giveback_pct=giveback_pct,
                    entry_quality_score=entry_quality_score,
                    entry_quality_label=entry_quality_label,
                    entry_quality_reasons=entry_quality_reasons,
                    entry_id=d.get("entry_id"),
                    **({"cross_close_evidence": close_evidence} if close_evidence is not None else {}))
                if blacklist_hours is not None:
                    trade_row["cross_disaster_blacklist_hours"] = blacklist_hours
                if exit_observation is not None and confirmed_wal and accounting_mode_is_sim:
                    try:
                        from trading.cross_sim_exit_depth import publish_exit_depth
                        origin = publish_exit_depth(self, trade_row, symbol=full, side=exit_side, amount=amt,
                                                    depth=depth, opposite=opposite_touch, receipt=exit_receipt,
                                                    filled_ms=exit_observation, entry_fee=entry_fee, fee_rate=exit_rate)
                        if origin is not None:
                            trade_row["cross_sim_exit_origin"] = origin
                    except Exception:
                        pass  # Optional evidence never authorizes or blocks accounting.
                if confirmed_wal and frozen_funding_schedule is not None:
                    trade_row["cross_sim_funding_schedule"] = frozen_funding_schedule
                saved_ok = save_trade_db(**trade_row) is True
                if not saved_ok:
                    raise RuntimeError("save_trade_db did not return True")
            except Exception as e:
                self._log_error(f"cross save_trade {base}", e)
                log_event(
                    f"[{self.BOT_NAME}] {base}: DB accounting failed after "
                    f"verified close ({e}) - state kept for recovery", "WARN")
                return
        else:
            log_event(
                f"[{self.BOT_NAME}] {base}: close accounting skipped due to "
                f"invalid state - state kept for review", "WARN")
            return

        # The successfully booked trade is the durable crash-filter event.
        # Rebalance consumes it by its stable trade id, including after restart.
        if self.simulation and reason == "disaster-stop" and profit_usdt < 0.0:
            self._blacklist_disaster_symbol(base, profit_usdt)

        cleanup_row = dict(d)
        cleanup_row.update({
            "accounting_already_booked": True,
            "accounting_booked_sell_time": sell_time,
            "accounting_booked_exchange_order_id": exch_oid,
            "accounting_booked_reason": reason_for_db,
        })
        cleaned = CrossBot._cleanup_accounted_close_state(
            self, base, cleanup_row, log_event=log_event)
        log_event(f"[{self.BOT_NAME}] CLOSE {pos_type} {base} @ {close_price:.6f} "
                  f"({reason}, PnL {profit_usdt:+.2f})"
                  if entry > 0 else
                  f"[{self.BOT_NAME}] CLOSE {pos_type} {base} ({reason})", "INFO")
        try:
            # Same format + symbols as the FUTURES close notification (WIN/LOSS).
            if self._telegram_enabled():
                from core.logger import send_telegram
                from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
                _move = price_move_pct(entry, close_price, pos_type) if entry > 0 else 0.0
                send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                    f"{'WIN' if profit_usdt >= 0 else 'LOSS'} [{self.BOT_NAME}] "
                    f"{pos_type} CLOSE {base}\n"
                    f"Move: {_move:+.2f}% ({profit_usdt:+.2f} USDT auf "
                    f"{margin:.0f} Margin @ {lev:g}x)\n"
                    f"Reason: {reason}")
        except Exception:
            pass

        if shutdown_close and cleaned:
            return profit_usdt

    def _cross_sim_shutdown_book(self, symbol: str, deadline: float) -> dict:
        from bot_utils.funding_schedule import _native_receiver

        fetch_book = self.ex.fetch_order_book
        receiver, local, generation = _native_receiver(self.ex)
        if local is None or getattr(fetch_book, "__self__", None) is not receiver:
            raise ValueError("shutdown depth requires an isolated exchange receiver")
        timeout = receiver.timeout
        remaining_ms = int((deadline - time.monotonic()) * 1000)
        if remaining_ms <= 0 or type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
            raise TimeoutError("shutdown depth request budget unavailable")
        receiver.timeout = min(timeout, remaining_ms)
        try:
            book = fetch_book(symbol, limit=5, params={"maxRetriesOnFailure": 0})
        finally:
            receiver.timeout = timeout
        current, current_local, current_generation = _native_receiver(self.ex)
        if current is not receiver or current_local is not local or current_generation != generation:
            raise ValueError("shutdown depth receiver changed during request")
        if time.monotonic() >= deadline:
            raise TimeoutError("shutdown depth request expired")
        return book

    def _emergency_close_all(self, reason: str = "Shutdown") -> dict:
        return super()._emergency_close_all(
            reason, close_block_reason=self._shutdown_sim_price_basis_block
            if self.simulation is True else None,
        )

    def _shutdown_sim_price_basis_block(self, base: str, live: dict) -> str | None:
        if not self._sim_price_basis_unverified(base, live):
            return None
        from bot_utils.trade_state import same_position_generation

        self._mark_sim_price_basis_unverified(base, live)
        current = self.state.get(base)
        if (
            not same_position_generation(current, live)
            or current.get("buy_time") != live.get("buy_time")
            or current.get("cross_sim_price_basis_unverified") is not True
            or not self.state.flush_pending()
        ):
            return "SIM price basis unverified; hold persistence pending"
        return "SIM price basis unverified"

    def _close_shutdown_position_locked(self, sym: str, live: dict, reason: str) -> float | None:
        from trading.cross_rebalance_journal import before_close
        from trading.cross_rebalance_recovery import plan_close_admitted

        before_close(self)
        if not plan_close_admitted(self, sym, live):
            return None
        return self._close_leg_inner(sym, live, reason, shutdown_close=True)

    #  Crash-filter signal: return of the held book since last rebalance 
    def _disaster_blacklist_hours(self) -> int:
        try:
            hours = int(float(self.C("CROSS_DISASTER_BLACKLIST_HOURS", 72)))
        except (TypeError, ValueError, OverflowError):
            hours = 72
        return hours if 0 <= hours <= 87_600 else 72

    def _blacklist_disaster_symbol(self, base: str, loss_usdt: float) -> None:
        """Temporarily exclude a symbol after a simulated CROSS disaster stop."""
        hours = CrossBot._disaster_blacklist_hours(self)
        if hours <= 0:
            return
        try:
            from core.database import add_to_blacklist
            from core.logger import log_event
            add_to_blacklist(
                base,
                self.BOT_NAME,
                loss_usdt,
                hours=hours,
                reason="cross disaster-stop",
            )
            log_event(
                f"[{self.BOT_NAME}] {base}: disaster-stop blacklist for "
                f"{hours}h",
                "WARN",
            )
        except Exception as e:
            self._log_error(f"cross disaster blacklist {base}", e)

    def _book_return_since_last(self, *, basis=None, active=None, closed_legs=(), prices=None):
        """Return gross movement of the frozen committed slot generation."""
        from trading.cross_slot_returns import slot_return

        if active is None:
            active = CrossBot._active_legs(self)
        return slot_return(basis, active, closed_legs, prices or {})

    #  CROSS monitor (reuses the 'Monitor' thread) 
    def _monitor_interval_sec(self) -> int:
        try:
            interval = int(float(self.C(
                "MONITOR_INTERVAL",
                self.DEFAULT_MONITOR_INTERVAL,
            )))
        except (TypeError, ValueError, OverflowError):
            interval = self.DEFAULT_MONITOR_INTERVAL
        if not 5 <= interval <= 600:
            interval = self.DEFAULT_MONITOR_INTERVAL
        return interval

    def _monitor_loop(self):
        from core.logger import log_event
        interval = CrossBot._monitor_interval_sec(self)
        log_event(f"Cross monitor-loop started (interval: {interval}s)", "INFO")
        while not self._shutdown_event.is_set():
            interval = CrossBot._monitor_interval_sec(self)
            self._cross_monitor_tick_in_progress = True
            try:
                self._monitor_tick()
            except Exception as e:
                log_event(f"Cross monitor error: {e}", "WARN")
                self._log_error("cross monitor", e)
            finally:
                self._cross_monitor_tick_in_progress = False
            if self._shutdown_event.wait(timeout=interval):
                return

    def _monitor_ticker_snapshot(
        self,
        trades: dict,
    ) -> tuple[dict, frozenset[str]]:
        """Fetch all active-leg prices in bounded bulk requests.

        Symbols omitted by a healthy bulk response may use the bounded direct
        fallback. A failed whole chunk must not fan out into one critical REST
        request per open leg and amplify the same transport/rate-limit fault.
        """
        symbols = [f"{base}/USDT:USDT" for base in trades]
        snapshot = {}
        failed_symbols = set()
        if not symbols or not callable(getattr(self.ex, "fetch_tickers", None)):
            return snapshot, frozenset()
        try:
            from bot_utils.api_budget import record_api_error
        except ImportError:
            record_api_error = None
        for index in range(0, len(symbols), _MONITOR_TICKER_BATCH_SIZE):
            chunk = symbols[index:index + _MONITOR_TICKER_BATCH_SIZE]
            try:
                reservation = try_consume_api_call(
                    "cross_monitor_fetch_tickers",
                    critical=True,
                    return_reservation=True,
                )
            except Exception:
                reservation = None
            if not reservation:
                failed_symbols.update(chunk)
                continue
            try:
                rows = self.ex.fetch_tickers(chunk)
            except Exception:
                failed_symbols.update(chunk)
                if callable(record_api_error):
                    try:
                        record_api_error(
                            endpoint="cross_monitor_fetch_tickers",
                            reservation=reservation,
                        )
                    except Exception:
                        pass
                continue
            if not isinstance(rows, dict):
                failed_symbols.update(chunk)
                if callable(record_api_error):
                    try:
                        record_api_error(
                            endpoint="cross_monitor_fetch_tickers",
                            reservation=reservation,
                        )
                    except Exception:
                        pass
                continue
            invalid_payload = False
            for symbol in chunk:
                ticker = rows.get(symbol)
                if (
                    ticker is not None
                    and not explicit_trade_symbol_matches(ticker, symbol)
                ):
                    failed_symbols.add(symbol)
                    invalid_payload = True
                    continue
                if CrossBot._ticker_price(ticker) > 0:
                    snapshot[symbol] = ticker
            if invalid_payload and callable(record_api_error):
                try:
                    record_api_error(
                        endpoint="cross_monitor_fetch_tickers",
                        reservation=reservation,
                    )
                except Exception:
                    pass
        return snapshot, frozenset(failed_symbols)

    def _cross_close_basis_complete(self, rows: dict) -> bool:
        """Check whether pending closes can invalidate the booked and open PnL."""
        from bot_utils.close_fragments import pending_close_values

        if not isinstance(rows, dict):
            return False
        try:
            for row in rows.values():
                if not isinstance(row, dict) or any(row.get(key) for key in (
                    "accounting_pending_partials", "accounting_pending",
                    "verified_flat_pending_accounting", "accounting_already_booked",
                )):
                    return False
                if not self.simulation and (
                    row.get("full_exit_client_order_id") or row.get("unpriced_external_partials")
                    or pending_close_values(row)[0] > 0.0
                ):
                    return False
        except ValueError:
            return False
        return True

    def _check_daily_killswitch(self, trades: dict, observed_state: dict | None = None) -> bool:
        """Flatten the book + SAFE_MODE when today's realized+unrealized PnL
        breaches MAX_DAILY_LOSS. Reuse the booked PnL for up to 60 seconds
        while the day, exposure and ledger revision are stable and no breach is indicated."""
        now = time.monotonic()
        try:
            from core.database import get_connection, get_local_today_str, get_today_pnl, pause_bot_today
            from bot_utils.futures_math import calc_unrealized_pnl
            from core.logger import log_event
            validated = []
            invalid_bases = []
            for base, d in trades.items():
                if not self._is_active_leg(d):
                    invalid_bases.append(base)
                    continue
                side = CrossBot._safe_exchange_text(
                    d.get("position_type"),
                ).upper()
                entry = CrossBot._safe_positive_price(d.get("buy"))
                last = CrossBot._safe_positive_price(d.get("last_price"))
                raw_margin = d.get("invested_usdt")
                raw_lev = d.get("leverage")
                if (
                    side not in {"LONG", "SHORT"}
                    or isinstance(raw_margin, bool)
                    or isinstance(raw_lev, bool)
                ):
                    invalid_bases.append(base)
                    continue
                try:
                    margin = float(raw_margin)
                    lev = float(raw_lev)
                except (TypeError, ValueError, OverflowError):
                    invalid_bases.append(base)
                    continue
                if (
                    entry <= 0 or last <= 0
                    or not math.isfinite(margin) or margin <= 0
                    or not math.isfinite(lev) or lev <= 0
                ):
                    invalid_bases.append(base)
                    continue
                validated.append((base, d, side, entry, last, margin, lev))
            if invalid_bases:
                self._last_ks_check = 0.0
                log_event(
                    f"[{self.BOT_NAME}] daily killswitch invalid active-leg "
                    f"snapshot for {sorted(invalid_bases)} - decision skipped",
                    "ERROR",
                )
                return False
            # The close WAL cannot tie direct fills to the local trading day
            # or prove which external partials the SQL total already includes.
            if not CrossBot._cross_close_basis_complete(self, trades):
                self._last_ks_check = 0.0
                return False
            unreal = 0.0
            for _base, _d, side, entry, last, margin, lev in validated:
                u, _ = calc_unrealized_pnl(entry, last, margin, lev, side)
                unreal += u - (margin * lev * 0.001)   # conservative exit fee
            if not math.isfinite(unreal):
                self._last_ks_check = 0.0
                return False
            max_loss = safe_daily_loss_limit(
                self._f("MAX_DAILY_LOSS", -50.0), -50.0,
            )
            day = get_local_today_str()
            exposure = tuple(sorted(
                (base, d.get("entry_id"), d.get("buy_time"), side, entry, margin, lev, d.get("amount"))
                for base, d, side, entry, _last, margin, lev in validated
            ))
            previous = CrossBot._safe_float(
                self, getattr(self, "_last_ks_check", None), 0.0,
            )
            cached = getattr(self, "_last_ks_booked_pnl", None)
            ledger = get_connection()
            if ledger.in_transaction:
                self._last_ks_check = 0.0
                return False

            def ledger_revision():
                with closing(ledger.execute("PRAGMA main.data_version")) as cursor:
                    version, = cursor.fetchone()
                # SQLite only increments data_version for writes from other
                # connections. Account for writes on the monitor connection too.
                return ledger, version, ledger.total_changes

            revision = ledger_revision()
            reuse_cache = False
            if (
                cached is not None and cached[:2] == (day, exposure)
                and previous == cached[3] and previous > 0.0 and 0.0 <= now - previous < 60.0
                and cached[4:] == (self.simulation, revision)
            ):
                cached_total = cached[2] + unreal
                reuse_cache = math.isfinite(cached_total) and (max_loss >= 0 or cached_total > max_loss)

            # A new exposure, day, ledger revision or possible breach needs a
            # fresh booked PnL read even when the positions have not changed.
            if reuse_cache:
                realized = cached[2]
            else:
                today = get_today_pnl(self.BOT_NAME, mode_is_sim=self.simulation)
                realized = None
                if today.get("profit_available", True) is True:
                    realized = CrossBot._safe_float(self, today.get("total_profit"), None)
            # A concurrent close can move PnL into the ledger while the old
            # exposure is still included in unrealized PnL for this tick.
            if (realized is None
                    or (observed_state is not None and self.state.get_all() != observed_state)
                    or get_local_today_str() != day):
                self._last_ks_check = 0.0
                return False
            # data_version also changes for unrelated writers. An unchanged
            # booked PnL read can be confirmed once within a short read budget.
            if revision != ledger_revision():
                self._last_ks_booked_pnl = None
                self._last_ks_check = 0.0
                if reuse_cache:
                    return False
                revision = ledger_revision()
                confirmed = get_today_pnl(
                    self.BOT_NAME, mode_is_sim=self.simulation,
                    deadline_monotonic=time.monotonic() + 0.025,
                )
                if (confirmed != today
                        or (observed_state is not None and self.state.get_all() != observed_state)
                        or get_local_today_str() != day or revision != ledger_revision()):
                    return False
            if reuse_cache:
                return True
            total = realized + unreal
            if not math.isfinite(total):
                self._last_ks_check = 0.0
                return False
            self._last_ks_booked_pnl = (day, exposure, realized, now, self.simulation, revision)
            self._last_ks_check = now
            if max_loss < 0 and total <= max_loss:
                log_event(f"[{self.BOT_NAME}] DAILY-LOSS KILLSWITCH "
                          f"{total:+.2f} <= {max_loss:.0f} USDT - flattening book "
                          f"+ SAFE_MODE", "ERROR")
                try:
                    if self._telegram_enabled():
                        from core.logger import send_telegram
                        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
                        send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                            f"[{self.BOT_NAME}] DAILY-LOSS KILLSWITCH\n"
                            f"Today {total:+.2f} USDT <= limit {max_loss:.0f} USDT.\n"
                            f"Flattening the whole book + SAFE_MODE (no new entries).")
                except Exception:
                    pass
                if self.safe_mode is not None and not self.safe_mode.is_active():
                    self.safe_mode.trigger(f"daily-loss killswitch ({total:+.2f} USDT)")
                try:
                    pause_bot_today(
                        self.BOT_NAME,
                        f"Daily loss {total:+.2f} USDT reached",
                        mode_is_sim=self.simulation,
                    )
                except Exception as exc:
                    self._log_error("persist cross daily-loss pause", exc)
                for base, _d, _side, _entry, _last, _margin, _lev in validated:
                    if self.state.has(base):
                        self._close_leg(base, trades[base], reason="daily-loss killswitch")
                if self.state.get_all():
                    self._last_ks_check = 0.0
                    return False
            return True
        except Exception as e:
            self._last_ks_check = 0.0
            self._log_error("cross daily killswitch", e)
            return False

    def _log_recovery_coverage(self, excluded_bases, log_event) -> None:
        """Report transitions immediately; retain a bounded unresolved reminder."""
        key = tuple(sorted(excluded_bases))
        previous = getattr(self, "_recovery_coverage_log_key", ())
        now = time.monotonic()
        last = getattr(self, "_recovery_coverage_log_at", 0.0)
        self._recovery_coverage_log_key = key
        if not key:
            if previous:
                log_event(
                    f"[{self.BOT_NAME}] recovery rows cleared; "
                    "account-risk checks continue", "INFO",
                )
            return
        if key != previous or now - last >= 300.0 or now < last:
            self._recovery_coverage_log_at = now
            log_event(
                f"[{self.BOT_NAME}] incomplete account-risk coverage for "
                f"{list(key)} - recovery rows remain unresolved; "
                "new rebalance/top-up blocked",
                "ERROR" if key != previous else "WARN",
            )

    def _monitor_tick(self) -> None:
        # Every tick must earn a fresh account-risk proof.  If any unexpected
        # monitor exception escapes before normal price/killswitch evaluation,
        # rebalance and top-up remain fail-closed on the previous blind state.
        self._cross_risk_snapshot_ok = False
        from core.database import get_futures_state, upsert_futures_state
        from core.logger import log_event, log_struct, try_log_struct
        from bot_utils.trade_state import (
            cross_sim_margin_stop_pending,
            same_position_generation,
            update_many_if_current,
        )
        from bot_utils.futures_math import price_move_pct, calc_unrealized_pnl

        def matches_opening(current, snapshot):
            return (
                isinstance(current, dict)
                and current.get("buy_time") == snapshot.get("buy_time")
                and (same_position_generation(current, snapshot) or current == snapshot)
            )

        raw_trades = self.state.get_all()
        if self.simulation:
            for base, row in list(raw_trades.items()):
                if row.get("accounting_pending") is True:
                    CrossBot._retry_cross_sim_pending_accounting(
                        self,
                        base,
                        row,
                        log_event=log_event,
                    )
            raw_trades = self.state.get_all()
        if not raw_trades:
            CrossBot._log_recovery_coverage(self, (), log_event)
            self._cross_risk_snapshot_ok = True
            return
        failed_recovery = set()
        resumed_full_exits = {}
        for base, d in list(raw_trades.items()):
            try:
                if d.get("provisional") or d.get("entry_price_unverified") is True:
                    if self.simulation:
                        # An unresolved paper leg remains outside risk coverage.
                        # Private position evidence cannot heal or close it.
                        continue
                    if d.get("entry_price_unverified") is True and self._discard_rejected_cross_provisional(base, d):
                        raw_trades.pop(base, None)
                        continue
                    if self._heal_provisional_leg(base, d):
                        healed = self.state.get(base)
                        if healed:
                            raw_trades[base] = healed
                    elif d.get("entry_price_unverified") is True:
                        from core.futures_bot_exits import _protect_unpriced_futures_position
                        _protect_unpriced_futures_position(self, base, d)
            except Exception as exc:
                # Keep the full state/exposure unresolved while independent
                # positions still receive their original protective checks.
                failed_recovery.add(base)
                self._log_error(f"cross provisional safety {base}", exc)
        from core.symbol_locks import close_lock
        for base, d in list(raw_trades.items()):
            if d.get("accounting_already_booked"):
                try:
                    with close_lock(
                        base,
                        timeout=2.0,
                        bot_name=self.BOT_NAME,
                    ) as acquired:
                        if not acquired:
                            continue
                        live = self.state.get(base)
                        if not isinstance(live, dict):
                            raw_trades.pop(base, None)
                            continue
                        if live.get("accounting_already_booked") is True:
                            CrossBot._cleanup_accounted_close_state(
                                self, base, live, log_event=log_event)
                            live = self.state.get(base)
                        if isinstance(live, dict):
                            raw_trades[base] = live
                        else:
                            raw_trades.pop(base, None)
                except Exception as exc:
                    self._log_error(
                        f"cross accounted cleanup lock {base}", exc
                    )
            elif (self.simulation is False and CrossBot._can_recover_full_exit(d)
                    and (d.get("full_exit_client_order_id")
                         or (d.get("verified_flat_pending_accounting") is not True
                             and CrossBot._has_disaster_close_fragment(d)))):
                from core.futures_bot_reconcile import (
                    _defer_offline_accounting_retry, _offline_accounting_retry_due,
                )

                resumed_full_exits[base] = d
                if not _offline_accounting_retry_due(d):
                    continue
                verified_flat = d.get("verified_flat_pending_accounting") is True
                try:
                    if not self._shutdown_event.is_set():
                        self._close_leg(
                            base, d, reason="pending full close recovery", recover_full_exit=True,
                        )
                        if verified_flat:
                            live = self.state.get(base)
                            expected = {
                                key: d.get(key) for key in (
                                    "buy_time", "position_type", "full_exit_client_order_id",
                                    "verified_flat_pending_accounting",
                                )
                            }
                            if (matches_opening(live, d)
                                    and all(live.get(key) == value for key, value in expected.items())
                                    and _offline_accounting_retry_due(live)):
                                if "accounting_retry_next_at" in live:
                                    expected["accounting_retry_next_at"] = live["accounting_retry_next_at"]
                                _defer_offline_accounting_retry(self, base, live, expected_fields=expected)
                except Exception as exc:
                    failed_recovery.add(base)
                    self._log_error(f"cross pending full close recovery {base}", exc)
        # Healing may return False after removing a stale row. Re-read the
        # complete state instead of retaining ghosts or forgetting unresolved
        # exposure while constructing the active per-leg monitoring subset.
        raw_trades = self.state.get_all()
        deferred_full_exits = set()
        if self.simulation is False:
            for base, live in raw_trades.items():
                resumed = resumed_full_exits.get(base)
                if (CrossBot._is_active_leg(live) and (
                        live.get("full_exit_client_order_id")
                        or (resumed is not None and matches_opening(live, resumed)))):
                    # The same still-open leg must wait a tick before a fresh
                    # strategy or basket close, even if recovery cleared its CID.
                    deferred_full_exits.add(base)
            failed_recovery.update(deferred_full_exits)
        basis_holds = {
            base for base, row in CrossBot._active_legs(self, raw_trades).items()
            if CrossBot._sim_price_basis_unverified(self, base, row)
        }
        if basis_holds:
            # A later catalogue refresh cannot make this opening's price basis
            # valid again. Bind the hold to the observed opening.
            for base in basis_holds:
                try:
                    CrossBot._mark_sim_price_basis_unverified(self, base, raw_trades[base])
                except Exception as exc:
                    self._log_error(f"cross persist SIM price basis hold {base}", exc)
            # A failed save can leave the marker in RAM. Retry the durable
            # snapshot even when those rows no longer need a state update.
            try:
                if not self.state.flush_pending():
                    log_event(f"[{self.BOT_NAME}] SIM price basis hold persistence pending", "WARN")
            except Exception as exc:
                self._log_error("cross flush SIM price basis hold", exc)
            failed_recovery.update(basis_holds)
        sim_margin_pending = self.simulation is True and not basis_holds and any(
            cross_sim_margin_stop_pending(row) for row in raw_trades.values()
        )
        if sim_margin_pending and not self.state.flush_pending():
            return
        excluded_bases = [
            base for base, row in raw_trades.items()
            if not CrossBot._is_active_leg(row)
        ]
        coverage_complete = not excluded_bases and not failed_recovery
        CrossBot._log_recovery_coverage(self, set(excluded_bases) | failed_recovery, log_event)
        if not coverage_complete:
            self._last_ks_check = 0.0
        trades = CrossBot._active_legs(self, raw_trades)
        if not trades:
            self._cross_risk_snapshot_ok = not bool(raw_trades) and not failed_recovery
            return
        monitored_trades = {}
        invalid_sides = []
        for base, row in trades.items():
            side = CrossBot._safe_exchange_text(
                row.get("position_type"),
            ).upper()
            if side not in {"LONG", "SHORT"}:
                invalid_sides.append(base)
                continue
            normalized = dict(row)
            normalized["position_type"] = side
            monitored_trades[base] = normalized
        if invalid_sides:
            self._cross_risk_snapshot_ok = False
            self._last_ks_check = 0.0
            log_event(
                f"[{self.BOT_NAME}] monitor invalid active-leg sides "
                f"{sorted(invalid_sides)} - unsafe portfolio math skipped",
                "ERROR",
            )
        if not monitored_trades:
            return
        ticker_snapshot, failed_ticker_symbols = (
            CrossBot._monitor_ticker_snapshot(
            self,
            monitored_trades,
            )
        )
        self._monitor_failed_ticker_symbols = failed_ticker_symbols
        # Resolve every leg price exactly once.  The account killswitch and
        # per-leg exits must consume the same current-tick evidence; previously
        # the bulk snapshot was fetched here but the killswitch still read the
        # preceding tick's ``last_price`` from state.
        monitor_prices = {}
        monitor_price_sources = {}
        for base in monitored_trades:
            if base in basis_holds:
                monitor_prices[base] = 0.0
                continue
            full = f"{base}/USDT:USDT"
            curr = CrossBot._ticker_price(ticker_snapshot.get(full))
            price_source = "bulk_ticker"
            if curr <= 0 and full not in failed_ticker_symbols:
                price_source = "ticker_cache"
                try:
                    tk = self.ticker_cache.get(
                        self.ex,
                        full,
                        timeout=5.0,
                        critical=True,
                    )
                    curr = CrossBot._ticker_price(tk)
                except Exception:
                    curr = 0.0
            if curr <= 0 and full not in failed_ticker_symbols:
                price_source = "fallback_mark"
                try:
                    curr = CrossBot._safe_positive_price(
                        self._fallback_mark_price(full)
                    )
                except Exception:
                    curr = 0.0
            monitor_prices[base] = curr
            if curr > 0:
                monitor_price_sources[base] = price_source
                ticker_snapshot[full] = {"last": curr}

        risk_trades = {
            base: dict(row) for base, row in monitored_trades.items()
        }
        for base, curr in monitor_prices.items():
            if curr > 0:
                risk_trades[base]["last_price"] = curr
        # Account-level daily-loss killswitch (flatten + SAFE_MODE). Without
        # this, only the next rebalance (up to REBALANCE_HOURS away) would stop
        # new entries - a bleeding book would run unprotected between rebalances.
        prices_complete = all(
            price > 0 for price in monitor_prices.values()
        )
        risk_check_ok = False
        if coverage_complete and not invalid_sides and prices_complete and not sim_margin_pending:
            risk_check_ok = (
                CrossBot._check_daily_killswitch(self, risk_trades, raw_trades) is True
            )
        else:
            # Retry immediately when evidence returns instead of honoring an
            # earlier successful throttle timestamp.
            self._last_ks_check = 0.0
        exposure_known = all(
            CrossBot._remaining_exposure_fraction(self, row) is not None
            for row in monitored_trades.values()
        )
        self._cross_risk_snapshot_ok = risk_check_ok and exposure_known
        if self.simulation is not True:
            self._maybe_persist_funding_for_all(monitored_trades, time.time())
        disaster = self._f("PER_LEG_DISASTER_STOP", -25.0)
        liq_safety = safe_liq_safety_pct(
            self._f("LIQ_SAFETY_PCT", 20.0), 20.0, maximum=95.0
        )
        def shared_liquidation_basis(rows):
            try:
                collateral = self._equity()
                legs = self._snapshot_cross_legs(rows, ticker_snapshot)
                if isinstance(legs, dict) and set(legs) == set(rows):
                    return collateral, legs
            except Exception:
                pass
            return 0.0, {}

        # Shared liquidation depends on the other legs' uPnL and maintenance margin.
        shared_coverage = coverage_complete and not invalid_sides
        refresh_shared_liquidation = False
        if shared_coverage and not risk_check_ok:
            try:
                refresh_shared_liquidation = self.state.get_all() != raw_trades
            except Exception:
                refresh_shared_liquidation = True
        _collateral, _legs = (
            shared_liquidation_basis(monitored_trades)
            if shared_coverage and not refresh_shared_liquidation else (0.0, {})
        )
        shared_exposure_unavailable = bool(basis_holds) or not exposure_known or refresh_shared_liquidation
        if self.simulation is True and not sim_margin_pending and prices_complete and _legs:
            from trading.futures_math import cross_margin_headroom

            headroom = cross_margin_headroom(_legs.values(), _collateral)
            close_basis_complete = all(
                CrossBot._safe_float(self, row.get("leverage"), 0.0) > 0.0
                and CrossBot._safe_float(self, row.get("invested_usdt"), 0.0) > 0.0
                for row in monitored_trades.values()
            )
            if headroom is not None and headroom <= 0.0:
                self._cross_risk_snapshot_ok = False
                self._last_ks_check = 0.0
                if close_basis_complete:
                    # Serialize arming against the local close readers. The
                    # actual close will acquire its normal external lease.
                    with ExitStack() as closing:
                        if not all(closing.enter_context(close_lock(base, timeout=0.0))
                                   for base in sorted(raw_trades)):
                            return
                        if not self.state.arm_cross_sim_margin_stop(raw_trades):
                            return
                    sim_margin_pending = True
                    log_event(f"[{self.BOT_NAME}] SIM equity reached maintenance margin "
                              f"({headroom:+.4f} USDT headroom) - closing the observed book", "WARN")
        if self.simulation is True:
            self._maybe_persist_funding_for_all(
                {base: row for base, row in monitored_trades.items() if base not in basis_holds},
                time.time(),
            )
        disaster_stop_triggers = []
        sim_mirror_generations = None
        for base, d in monitored_trades.items():
            if self._shutdown_event.is_set():
                return
            if base in deferred_full_exits or base in basis_holds:
                continue
            if d.get("claim_conflict"):
                warned = getattr(self, "_claim_conflict_warned", set())
                if base not in warned:
                    log_event(
                        f"[{self.BOT_NAME}] {base}: registry claim conflict - "
                        f"monitor skipped fail-closed; run claim/state repair",
                        "ERROR",
                    )
                    warned.add(base)
                    self._claim_conflict_warned = warned
                continue
            getter = getattr(self.state, "get", None)
            live = getter(base) if callable(getter) else d
            if not matches_opening(live, d):
                self._cross_risk_snapshot_ok = False
                continue
            d = live
            mark_guards = {}
            if "buy_time" in d and d.get("entry_id"):
                mark_guards["expected_fields"] = {
                    "entry_id": d["entry_id"], "buy_time": d["buy_time"],
                }
            elif self.simulation is True:
                mark_guards["require_unchanged_row"] = True
            sim_margin_breached = sim_margin_pending and cross_sim_margin_stop_pending(d)
            full = f"{base}/USDT:USDT"
            curr = monitor_prices.get(base, 0.0)
            if d.get("entry_price_unverified") is True:
                # No profit/BE/trailing decision may use the displayed estimate.
                # Explicit/emergency closes still use their durable close intent.
                continue
            if curr <= 0:
                try:
                    self._note_price_unavailable(base)
                except Exception:
                    pass
                continue
            try:
                self._clear_price_unavailable(base)
            except Exception:
                pass
            pos_type = d.get("position_type", "LONG")
            entry = CrossBot._safe_positive_price(d.get("buy"))
            if entry <= 0:
                update_many_if_current(
                    self.state, base, {"last_price": curr}, d, **mark_guards,
                )
                continue
            raw_lev = d.get("leverage")
            lev_state = None
            if not isinstance(raw_lev, bool):
                try:
                    parsed_lev = float(raw_lev)
                    if math.isfinite(parsed_lev) and parsed_lev > 0:
                        lev_state = parsed_lev
                except (TypeError, ValueError, OverflowError):
                    lev_state = None
            margin_state = CrossBot._safe_float(
                self, d.get("invested_usdt"), 0.0)
            if lev_state is None or margin_state <= 0:
                update_many_if_current(
                    self.state, base, {"last_price": curr}, d, **mark_guards,
                )
                continue
            remaining_fraction = CrossBot._remaining_exposure_fraction(self, d)
            if remaining_fraction is None:
                self._cross_risk_snapshot_ok = False
                shared_exposure_unavailable = True
                _collateral, _legs = 0.0, {}
            move = price_move_pct(entry, curr, pos_type)
            prev_mfe = CrossBot._safe_float(
                self, d.get("max_profit_pct"), move)
            prev_mae = CrossBot._safe_float(
                self, d.get("min_profit_pct"), move)
            mfe_pct = max(prev_mfe, move)
            mae_pct = min(prev_mae, move)
            telemetry = {
                "last_price": curr,
                "max_profit_pct": mfe_pct,
                "min_profit_pct": mae_pct,
                "giveback_pct": max(0.0, mfe_pct - move),
            }
            if str(pos_type).upper() == "LONG":
                highest = CrossBot._safe_positive_price(d.get("highest")) or curr
                telemetry["highest"] = max(highest, curr)
            mark_saved = False
            try:
                mark_saved = update_many_if_current(
                    self.state, base, telemetry, d, **mark_guards,
                )
            except Exception:
                pass
            if mark_guards and not mark_saved and callable(getter):
                if not matches_opening(getter(base), d):
                    self._cross_risk_snapshot_ok = False
                    continue
            liq_price = 0.0
            liq_dist = 0.0
            liq_source = None
            try:
                if not self.simulation:
                    interval = CrossBot._safe_float(
                        self,
                        getattr(self, "LIQ_REFRESH_INTERVAL_SEC", 90.0),
                        90.0,
                    )
                    if interval <= 0:
                        interval = 90.0
                    if not _liq_refresh_active(self, base, d, interval):
                        now_ts = time.time()
                        try:
                            from bot_utils import get_exchange_liq_price
                            liq_price = CrossBot._safe_positive_price(
                                get_exchange_liq_price(
                                    self.ex,
                                    full,
                                    expected_position_side=pos_type,
                                ))
                            if liq_price > 0:
                                liq_source = "exchange_liquidation"
                        except Exception:
                            liq_price = 0.0
                        upd = {"liq_next_check_at": now_ts + interval}
                        if liq_price > 0:
                            upd["liquidation_price"] = liq_price
                        liq_saved = False
                        try:
                            liq_saved = update_many_if_current(
                                self.state, base, upd, d, **mark_guards,
                            )
                        except Exception:
                            pass
                        if mark_guards and not liq_saved and callable(getter):
                            if not matches_opening(getter(base), d):
                                self._cross_risk_snapshot_ok = False
                                continue
                    else:
                        liq_price = CrossBot._safe_positive_price(
                            d.get("liquidation_price"))
                        if liq_price > 0:
                            liq_source = "cached_exchange_liquidation"
                if liq_price <= 0 and not sim_margin_breached:
                    try:
                        from bot_utils.futures_math import cross_liquidation_price
                        if refresh_shared_liquidation:
                            refresh_shared_liquidation = False
                            shared_exposure_unavailable = True
                            _collateral, _legs = 0.0, {}
                            current_book = self.state.get_all()
                            remaining = {}
                            for symbol, row in current_book.items():
                                original = monitored_trades.get(symbol)
                                side = CrossBot._safe_exchange_text(row.get("position_type")).upper()
                                if (
                                    original is None
                                    or not matches_opening(row, original)
                                    or not CrossBot._is_active_leg(row)
                                    or side not in {"LONG", "SHORT"}
                                    or monitor_prices.get(symbol, 0.0) <= 0.0
                                ):
                                    break
                                remaining[symbol] = dict(row, position_type=side)
                            _collateral, _legs = (
                                shared_liquidation_basis(remaining)
                                if remaining and len(remaining) == len(current_book)
                                else (0.0, {})
                            )
                            shared_exposure_unavailable = not _legs
                        tgt = _legs.get(base)
                        if tgt is not None:
                            others = [v for b, v in _legs.items() if b != base]
                            cp = cross_liquidation_price(tgt[0], tgt[1], tgt[2],
                                                         tgt[3], others, _collateral)
                            liq_price = CrossBot._safe_positive_price(cp)
                            if liq_price > 0:
                                liq_source = "shared_liquidation"
                    except Exception:
                        liq_price = 0.0
                if liq_price > 0 and curr > 0:
                    try:
                        from bot_utils import distance_to_liquidation_pct
                        liq_dist = distance_to_liquidation_pct(curr, liq_price,
                                                               pos_type)
                    except Exception:
                        liq_dist = 0.0
            except Exception:
                liq_price = 0.0
                liq_dist = 0.0
            # Per-leg disaster stop, leverage-aware: take whichever fires EARLIER
            # - the user's flat stop OR a liq-safety stop that sits LIQ_SAFETY_PCT
            # before the best available liquidation estimate. Prefer exchange /
            # cross-margin liquidation; fall back to isolated ~100/lev unless
            # an unresolved close or an incomplete refresh obscures exposure.
            # Shared collateral can put liquidation at or on the profitable
            # side of entry. The buffer always moves away from liquidation.
            eff_stop = disaster
            threshold_source = "configured"
            if liq_price > 0 or (remaining_fraction is not None and not shared_exposure_unavailable):
                liq_move = (
                    price_move_pct(entry, liq_price, pos_type)
                    if liq_price > 0
                    else -100.0 / max(lev_state, 1.0)
                )
                liquidation_stop = liq_move + abs(liq_move) * (liq_safety / 100.0)
                if liquidation_stop > disaster:
                    eff_stop = liquidation_stop
                    threshold_source = liq_source or "isolated_leverage"
            if sim_margin_breached or move <= eff_stop:
                self._cross_risk_snapshot_ok = False
                stop_detail = ("SIM maintenance margin reached" if sim_margin_breached
                               else f"{move:.1f}% <= {eff_stop:.1f}%")
                log_event(f"[{self.BOT_NAME}] disaster-stop {base} ({pos_type}) "
                          f"{stop_detail} (lev {lev_state:g}x)", "WARN")
                disaster_stop_triggers.append(dict(
                    bot=self.BOT_NAME, trigger_wall_ts=time.time(),
                    mode="SIM" if self.simulation else "LIVE", symbol=base,
                    entry_id=d.get("entry_id"), buy_time=d.get("buy_time"), position_type=pos_type,
                    entry_price=entry, trigger_price=curr, price_source=monitor_price_sources[base],
                    price_move_pct=move, configured_stop_pct=disaster, effective_stop_pct=eff_stop,
                    threshold_source=threshold_source, sim_maintenance_breach=sim_margin_breached,
                    liquidation_price=liq_price or None, liquidation_source=liq_source if liq_price else None,
                    leverage=lev_state, remaining_exposure_fraction=remaining_fraction,
                    invested_margin_usdt=margin_state,
                ))
                try:
                    if self._telegram_enabled():
                        from core.logger import send_telegram
                        from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
                        send_telegram(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                            f"[{self.BOT_NAME}] DISASTER-STOP {base} ({pos_type})\n"
                            f"{stop_detail} - closing early.")
                except Exception:
                    pass
                self._close_leg(base, d, reason="disaster-stop")
                self._neutrality_settle_until = 0.0
                self._last_neutrality_check = 0.0
                if not failed_recovery and not sim_margin_pending:
                    self._neutrality_guard(force=True)
                # A close or the trim can change the basket before the next
                # leg. Reuse this tick's marks, but re-read exposure before
                # consuming the local liquidation estimate again.
                refresh_shared_liquidation = shared_coverage
                continue
            # CROSS keeps time-decay observational: a unilateral expiry would
            # break the dollar-neutral basket. Promotion requires a paired
            # rebalance experiment, not an isolated live leg close.
            try:
                from trading.profit_experiments import (
                    position_age_minutes,
                    time_decay_decision,
                )

                age_minutes = position_age_minutes(d.get("buy_time"))
                if age_minutes is not None:
                    decay = time_decay_decision(
                        age_minutes=age_minutes,
                        max_age_minutes=self._f(
                            "TIME_DECAY_MAX_AGE_MINUTES", 360.0
                        ),
                        mfe_pct=mfe_pct,
                        min_mfe_pct=self._f("TIME_DECAY_MIN_MFE_PCT", 0.5),
                        mode="shadow",
                    )
                    if (
                        decay.shadow_should_exit
                        and not d.get("time_decay_shadow_seen")
                    ):
                        saved = update_many_if_current(
                            self.state,
                            base,
                            {"time_decay_shadow_seen": True},
                            d,
                            **mark_guards,
                        )
                        if saved or not mark_guards:
                            log_struct(
                                "time_decay_decision",
                                bot=self.BOT_NAME,
                                symbol=base,
                                mode="shadow_cross_pair_required",
                                configured_mode=str(
                                    self.C("TIME_DECAY_MODE", "shadow")
                                ),
                                age_minutes=age_minutes,
                                mfe_pct=mfe_pct,
                                should_exit=False,
                            )
            except Exception:
                pass
            # Live-state for the UI (reuse futures_state, keyed by bot_name).
            if remaining_fraction is None:
                continue
            try:
                lev = lev_state
                margin = margin_state * remaining_fraction
                u, upct = calc_unrealized_pnl(entry, curr, margin, lev, pos_type)
                mirror_guard = {}
                if self.simulation is True:
                    if sim_mirror_generations is None:
                        sim_mirror_generations = {
                            row["symbol"]: (row["entry_id"], row["opened_at"], row["entry_price"], row["position_type"])
                            for row in get_futures_state(self.BOT_NAME, mode_is_sim=True)
                        }
                    if callable(getter) and not matches_opening(getter(base), d):
                        self._cross_risk_snapshot_ok = False
                        continue
                    mirror_guard["expected_mirror"] = sim_mirror_generations.get(base, ())
                elif self.simulation is False and d.get("entry_id"):
                    mirror_guard["expected_claim_exposure"] = (d.get("amount"), margin_state, remaining_fraction)
                # Liquidation price for dashboard and disaster-stop. LIVE:
                # prefer the exchange's OWN liq price - the real account is
                # cross-margined across ALL bots, so only it is authoritative.
                # Fallback (and SIM primary): the equity-aware CROSS estimate
                # over THIS bot's legs, which is exact in SIM (the bot is alone
                # with its collateral) and accounts for the correlated-drawdown
                # danger the old isolated formula hid (CR-1).
                published = upsert_futures_state(
                    symbol=base, bot_name=self.BOT_NAME, mode_is_sim=self.simulation, position_type=pos_type,
                    entry_price=entry, current_price=curr, leverage=lev,
                    margin_usdt=margin, position_size_usdt=margin * lev,
                    unrealized_pnl=u, unrealized_pct=upct,
                    liquidation_price=liq_price, liq_distance_pct=liq_dist,
                    funding_paid=d.get("funding_paid", 0.0),
                    opened_at=d.get("buy_time", ""), entry_id=d.get("entry_id"), **mirror_guard)
                if published is False:
                    self._cross_risk_snapshot_ok = False
            except Exception as exc:
                self._log_error(f"cross dashboard state {base}", exc)

        # Continuous dollar-neutrality guard (throttled). Runs EVERY monitor
        # tick window, not just at the 72h rebalance, so a book that turned
        # net-directional between rebalances - a disaster-stopped leg, an
        # interrupted rebalance, an open that was skipped - is rebalanced back
        # toward neutral within minutes instead of staying directional for up
        # to REBALANCE_HOURS.
        # A failed heal cannot certify whole-basket neutrality from the active
        # subset; retain its exposure rather than trimming other legs as flat.
        if not failed_recovery and not sim_margin_pending:
            self._neutrality_guard()
        for trigger in disaster_stop_triggers:
            try_log_struct("cross_disaster_stop_trigger", **trigger)

    def _neutrality_guard(self, force: bool = False) -> None:
        """Trim the heavier side back to dollar-neutral by NOTIONAL.

        Equal leg COUNT only equals dollar-neutral when every leg carries the
        same notional - which stops being true after a single-leg close or a
        partially-applied rebalance. This guard measures real net notional
        (margin x leverage per leg) and, when |net|/gross exceeds the tolerance,
        closes the worst-performing legs on the heavy side (keep the winners,
        cut the laggards) until the book is back inside the band.
        """
        # Never run while a rebalance is opening/closing legs (book is
        # intentionally transient then) or during the post-rebalance settle
        # window - the rebalance does its own neutrality pass.
        if getattr(self, "_rebalance_in_progress", False):
            return
        # Both deadlines are process-local relative durations.  A Windows wall
        # clock correction must neither suppress neutrality checks for hours
        # nor bypass the post-rebalance settle window.
        now = time.monotonic()
        if not force and now < getattr(self, "_neutrality_settle_until", 0.0):
            return
        if not force and now - getattr(self, "_last_neutrality_check", 0.0) < 180.0:
            return
        self._last_neutrality_check = now

        try:
            completed = CrossBot._neutrality_guard_once(self)
        except Exception:
            self._last_neutrality_check = 0.0
            raise
        if not completed:
            self._last_neutrality_check = 0.0

    def _neutrality_book_matches(self, observed: dict, *, within_rebalance: bool = False) -> bool:
        return (
            (within_rebalance or not getattr(self, "_rebalance_in_progress", False))
            and self.state.get_all() == observed
        )

    def _neutrality_book_legs(self, rows: dict) -> dict | None:
        trades = CrossBot._active_legs(self, rows)
        if any(CrossBot._sim_price_basis_unverified(self, base, row)
               for base, row in trades.items()):
            return None
        # A recovery row can still hedge the active legs. Only a confirmed
        # flat or already booked close can be omitted from the exposure sum.
        if any(
            row.get("claim_conflict") or (
                base not in trades
                and row.get("verified_flat_pending_accounting") is not True
                and row.get("accounting_already_booked") is not True
            )
            for base, row in rows.items()
        ):
            return None
        return trades

    def _neutrality_guard_once(self) -> bool:
        """Run one trim and report whether the neutrality check completed."""

        from core.logger import log_event
        from bot_utils.futures_math import calc_unrealized_pnl
        from bot_utils.trade_state import same_position_generation

        rows = self.state.get_all()
        trades = CrossBot._neutrality_book_legs(self, rows)
        if trades is None:
            return False
        if not trades:
            return True
        tol = max(0.0, self._f("CROSS_NEUTRALITY_TOL_PCT", 15.0)) / 100.0

        legs = []
        invalid_bases = []
        gross = 0.0
        net = 0.0  # +long  short notional
        for base, d in trades.items():
            side = CrossBot._safe_exchange_text(
                d.get("position_type"),
            ).upper()
            if side not in {"LONG", "SHORT"}:
                invalid_bases.append(base)
                continue
            entry = CrossBot._safe_positive_price(d.get("buy"))
            last = CrossBot._safe_positive_price(d.get("last_price"))
            raw_margin = d.get("invested_usdt")
            raw_lev = d.get("leverage")
            if isinstance(raw_margin, bool) or isinstance(raw_lev, bool):
                invalid_bases.append(base)
                continue
            try:
                margin = float(raw_margin)
                lev = float(raw_lev)
            except (TypeError, ValueError, OverflowError):
                invalid_bases.append(base)
                continue
            if (
                entry <= 0 or last <= 0
                or not math.isfinite(margin) or margin <= 0
                or not math.isfinite(lev) or lev <= 0
            ):
                invalid_bases.append(base)
                continue
            # Dollar-neutrality is a CURRENT exposure invariant.  ``margin *
            # leverage`` is the entry notional and stays constant while prices
            # diverge; scale it by the marked price ratio so the guard sees the
            # actual linear-contract exposure of the remaining leg.
            # A pending order may only be recovered on its own leg below.
            fraction = CrossBot._remaining_exposure_fraction(self, d, allow_unresolved_exit=True)
            if fraction is None:
                invalid_bases.append(base)
                continue
            notional = margin * lev * (last / entry) * fraction
            if not math.isfinite(notional) or notional <= 0:
                invalid_bases.append(base)
                continue
            upnl, _ = calc_unrealized_pnl(entry, last, margin, lev, side)
            legs.append((base, side, notional, upnl * fraction, fraction, d))
            gross += notional
            net += notional if side == "LONG" else -notional

        if invalid_bases:
            log_event(
                f"[{self.BOT_NAME}] neutrality-guard invalid active-leg "
                f"snapshot for {sorted(invalid_bases)} - no trim attempted",
                "ERROR",
            )
            return False
        if not math.isfinite(gross) or not math.isfinite(net):
            return False
        if gross <= 0 or abs(net) / gross <= tol:
            return True

        # Cut the worst-performing leg on the CURRENT heavy side first. A
        # whole-leg close can overshoot through zero. Update the heavy side
        # after every confirmed reduction, including a retained close fragment.
        candidates = sorted(legs, key=lambda leg: leg[3])
        pending = {base for base, _, _, _, _, row in legs
                   if not self.simulation and row.get("full_exit_client_order_id")}
        log_event(f"[{self.BOT_NAME}] neutrality-guard: net notional "
                  f"{net:+.1f}/{gross:.1f} ({abs(net)/gross*100:.0f}% > "
                  f"{tol*100:.0f}%) - trimming dynamically", "WARN")
        while gross > 0 and abs(net) / gross > tol:
            heavy = "LONG" if net > 0 else "SHORT"
            candidate_idx = next(
                (idx for idx, leg in enumerate(candidates)
                 if leg[1] == heavy and (not pending or leg[0] in pending)),
                None,
            )
            if candidate_idx is None:
                break
            base, side, notional, _upnl, fraction, d = candidates.pop(candidate_idx)
            if not self.state.has(base):
                return False
            if self._close_leg(base, d, reason="neutrality-guard", neutrality_rows=rows) is False:
                return False
            reduction = notional
            unresolved = False
            if self.state.has(base):
                if self.simulation:
                    continue
                current = self.state.get(base)
                if (not same_position_generation(current, d)
                        or not CrossBot._is_active_leg(current)
                        or any(current.get(field) != d.get(field) for field in (
                            "buy_time", "position_type", "amount", "buy", "last_price",
                            "invested_usdt", "leverage"))):
                    return False
                remaining_fraction = CrossBot._remaining_exposure_fraction(
                    self, current, allow_unresolved_exit=True,
                )
                if remaining_fraction is None or remaining_fraction > fraction:
                    return False
                reduction = notional * (fraction - remaining_fraction) / fraction
                unresolved = bool(current.get("full_exit_client_order_id"))
                rows[base] = current
            else:
                rows.pop(base)
            pending.discard(base)
            net += -reduction if side == "LONG" else reduction
            gross -= reduction
            if unresolved:
                # The existing reduce-only order may have executed beyond the
                # last known fill. A second leg cannot resolve that exposure.
                break
        if gross > 0 and abs(net) / gross > tol:
            log_event(
                f"[{self.BOT_NAME}] neutrality-guard incomplete: net notional "
                f"{net:+.1f}/{gross:.1f} ({abs(net)/gross*100:.0f}% > "
                f"{tol*100:.0f}%)",
                "ERROR",
            )
            return False
        return True
