"""
risk_manager.py  AI-powered risk management.

Config validation, Kelly/volatility position sizing, RSI-threshold and
bad-hour learning, per-coin blacklisting, self-diagnosis, and the kill-switch
pipeline (loss streak, API error rate, BTC crash).
"""
import math
import os
import statistics
import threading
import time as _time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import core.constants as C
from bot_utils.config import (
    _INT_FIELDS,
    _clamp,
    _finite_integral_or_none,
    _read_config_json,
    parse_explicit_bool,
)
from core.constants import MarketRegime
from core.database import (
    get_recent_trades, get_param, get_param_text, set_param,
    is_blacklisted, add_to_blacklist, log_learning,
    get_today_pnl, metrics_bot_name_for_mode, pause_bot_today,
)
from core.logger import log_event


def _finite_float_or_none(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except Exception:
        return None
    return parsed if math.isfinite(parsed) else None


def _require_finite_float(value, field_name: str) -> float:
    parsed = _finite_float_or_none(value)
    if parsed is None:
        raise ValueError(f"{field_name} must be a finite number")
    return parsed


def _fatal_exit(code: int = 1) -> None:
    """Terminate the PROCESS deterministically.

    ``sys.exit`` raises ``SystemExit``, which only terminates when raised on the
    MAIN thread; on a worker thread it's swallowed and the bot would keep running
    with invalid risk config. Using os._exit() on non-main threads guarantees the
    process dies regardless of caller thread.
    """
    import os
    import sys
    import threading
    # os._exit() bypasses atexit/finally  so make a best-effort attempt to
    # release the thread-local SQLite connection (flushing the WAL header
    # tracker) before we pull the trigger. We deliberately do NOT try to flush
    # position state here: validate_config_or_die runs at startup before any
    # position exists. Open-position truth is the JSON store, persisted on every
    # add/update via atomic_save_json.
    try:
        from core.database import close_thread_local_conn
        close_thread_local_conn()
    except Exception:
        pass
    if threading.current_thread() is threading.main_thread():
        sys.exit(code)
    os._exit(code)


MIN_TRADES_FOR_LEARNING  = C.MIN_TRADES_FOR_LEARNING
KELLY_FRACTION           = C.KELLY_FRACTION
MIN_POSITION_USDT        = C.MIN_POSITION_USDT
MAX_POSITION_USDT        = C.MAX_POSITION_USDT
DEFAULT_POSITION_USDT    = C.DEFAULT_POSITION_USDT
DEFAULT_BASE_CAPITAL     = C.BASE_CAPITAL_USDT

POSITION_LIMIT_BY_BOT = {
    "SPOT": 500.0,
    "FUTURES": 500.0,
    "CROSS": 500.0,
    "TREND": 2500.0,
    "FUTREND": 2500.0,
}

LEVERAGE_LIMIT_BY_BOT = {
    "FUTURES": (1.0, 10.0),
    "FUTREND": (1.0, 6.0),
    "CROSS": (1.0, 3.0),
}

RSI_STEP_DOWN  = C.RSI_STEP_DOWN
RSI_STEP_UP    = C.RSI_STEP_UP
RSI_MIN_LIMIT  = C.RSI_MIN_LIMIT
RSI_MAX_LIMIT  = C.RSI_MAX_LIMIT

BLACKLIST_LOSS_COUNT    = C.BLACKLIST_LOSS_COUNT
BLACKLIST_LOSS_USDT     = C.BLACKLIST_LOSS_USDT
BLACKLIST_HOURS_DEFAULT = C.BLACKLIST_HOURS_DEFAULT
BLACKLIST_HOURS_SEVERE  = C.BLACKLIST_HOURS_SEVERE

MIN_TRADES_PER_HOUR = C.MIN_TRADES_PER_HOUR
BAD_HOUR_WIN_RATE   = C.BAD_HOUR_WIN_RATE
BAD_HOUR_AVG_PROFIT = C.BAD_HOUR_AVG_PROFIT

MAX_DAILY_LOSS_USDT = C.MAX_DAILY_LOSS_USDT_FALLBACK
MAX_DAILY_LOSSES    = C.MAX_DAILY_LOSSES

RECENT_TRADES_DAYS  = C.RECENT_TRADES_DAYS
RECENT_TRADES_LIMIT = C.RECENT_TRADES_LIMIT


class _UnavailableBotConfig(dict):
    """Empty mapping that preserves a failed/missing config read."""


_CONFIG_CACHE: dict       = {}
_CONFIG_CACHE_TTL         = 60.0
_CONFIG_LOCK              = threading.RLock()

_ADAPT_LAST_RUN: dict     = {}
_ADAPT_LOCK               = threading.Lock()
_ADAPT_RUNNING: set[str]  = set()
_ADAPT_FAILURE_RETRY_UNTIL: dict[str, float] = {}
# 10 min  bei vielen aufeinanderfolgenden SL soll wieder adaptiert werden
_ADAPT_MIN_INTERVAL       = 600.0
_ADAPT_FAILURE_RETRY_SEC  = 60.0

_reflection_cache: dict   = {}
_REFLECTION_LOCK          = threading.RLock()
_REFLECTION_INTERVAL_SEC  = 7200
_REFLECTION_SL_THRESHOLD  = 3
_REFLECTION_TRADE_WINDOW  = 20

_KILL_SWITCH_CACHE: dict  = {}
_KILL_SWITCH_LOCK         = threading.RLock()

_DIAG_CACHE: dict         = {}
_DIAG_LOCK                = threading.RLock()
_DIAG_TTL_SEC             = 1800
_DIAG_FAILURE_MULTIPLIER  = 0.5


def _load_bot_config(bot_name: str) -> dict:
    now = _time.monotonic()
    with _CONFIG_LOCK:
        cached = _CONFIG_CACHE.get(bot_name)
        if cached and (now - cached[1]) < _CONFIG_CACHE_TTL:
            return cached[0]
    result: dict = _UnavailableBotConfig()
    # Use the absolute path from core.paths so the file is found regardless of
    # which cwd the bot was started from.
    try:
        from core.paths import BOT_CONFIG as _BOT_CONFIG_PATH
        config_path = str(_BOT_CONFIG_PATH)
    except Exception:
        config_path = "bot_config.json"   # fallback
    try:
        if os.path.exists(config_path):
            config = _read_config_json(config_path)
            if isinstance(config, dict):
                section = config.get(bot_name)
                if isinstance(section, dict):
                    result = section
        else:
            # Surface the path in the warn message so the user knows
            # exactly where the bot looked for the file
            log_event(
                f"[{bot_name}] bot_config.json not found at {config_path} "
                f" required keys check will fail. Copy your bot_config.json "
                f"to the project root.", "WARN")
    except Exception as exc:
        log_event(f"[{bot_name}] bot_config.json read error ({config_path}): {exc}", "WARN")
    with _CONFIG_LOCK:
        current = _CONFIG_CACHE.get(bot_name)
        if current and current[1] > now:
            return current[0]
        if isinstance(result, _UnavailableBotConfig) and current:
            last_good = current[0]
            if not isinstance(last_good, _UnavailableBotConfig):
                _CONFIG_CACHE[bot_name] = (last_good, now)
                return last_good
        if not isinstance(result, _UnavailableBotConfig) and current:
            previous = current[0]
            previous_limit = (
                _finite_float_or_none(previous.get("MAX_DAILY_LOSS"))
                if isinstance(previous, dict)
                else None
            )
            current_limit = _finite_float_or_none(
                result.get("MAX_DAILY_LOSS")
            )
            if (
                previous_limit is not None
                and previous_limit != 0.0
                and abs(previous_limit) <= 1000.0
                and (
                    current_limit is None
                    or current_limit == 0.0
                    or abs(current_limit) > 1000.0
                )
            ):
                result = dict(result)
                result["MAX_DAILY_LOSS"] = previous_limit
        _CONFIG_CACHE[bot_name] = (result, now)
    return result


def get_base_capital(bot_name: str) -> float:
    """Per-bot BASE_CAPITAL override aus bot_config.json."""
    try:
        cfg = _load_bot_config(bot_name)
        value = _finite_float_or_none(cfg.get("BASE_CAPITAL_USDT"))
        if value is not None:
            return float(_clamp("BASE_CAPITAL_USDT", value))
    except Exception:
        pass
    return DEFAULT_BASE_CAPITAL


def _max_position_limit(bot_name: str) -> float:
    return max(MAX_POSITION_USDT * 2, POSITION_LIMIT_BY_BOT.get(bot_name.upper(), MAX_POSITION_USDT * 2))


def _leverage_limits(bot_name: str) -> tuple[float, float] | None:
    return LEVERAGE_LIMIT_BY_BOT.get(bot_name.upper())


def validate_config_or_die(bot_name: str) -> dict:
    cfg = _load_bot_config(bot_name)
    required = ["MAX_DAILY_LOSS", "POSITION_SIZE", "MAX_OPEN_TRADES",
                "INITIAL_STOP_LOSS"]
    missing = [k for k in required if k not in cfg]
    if missing:
        log_event(
            f"[{bot_name}] FATAL: bot_config.json missing required keys: "
            f"{missing}. Refusing to start.", "WARN")
        _fatal_exit(1)
    try:
        for key in sorted(_INT_FIELDS):
            if key in cfg and _finite_integral_or_none(cfg[key]) is None:
                log_event(
                    f"[{bot_name}] FATAL: {key} must be a finite whole "
                    f"number. Refusing to start.",
                    "WARN",
                )
                _fatal_exit(1)
        if (
            bot_name.upper() == "FUTREND"
            and "TREND_TIMEFRAME" in cfg
            and str(cfg["TREND_TIMEFRAME"]).strip().lower()
            not in {"1h", "4h", "1d"}
        ):
            log_event(
                f"[{bot_name}] FATAL: TREND_TIMEFRAME must be 1h, 4h, or "
                f"1d. Refusing to start.",
                "WARN",
            )
            _fatal_exit(1)
        for fast_key, slow_key in (
            ("TREND_SMA_FAST", "TREND_SMA_SLOW"),
            ("TREND_CROSS_FAST", "TREND_CROSS_SLOW"),
        ):
            if fast_key not in cfg or slow_key not in cfg:
                continue
            fast = _finite_integral_or_none(cfg[fast_key])
            slow = _finite_integral_or_none(cfg[slow_key])
            if fast is not None and slow is not None and fast >= slow:
                log_event(
                    f"[{bot_name}] FATAL: {fast_key}={fast} must be below "
                    f"{slow_key}={slow}. Refusing to start.",
                    "WARN",
                )
                _fatal_exit(1)
        mdl = _require_finite_float(cfg["MAX_DAILY_LOSS"], "MAX_DAILY_LOSS")
        if mdl >= 0 or mdl < -1000:
            log_event(f"[{bot_name}] FATAL: MAX_DAILY_LOSS={mdl} out of safe range", "WARN")
            _fatal_exit(1)
        ps = _require_finite_float(cfg["POSITION_SIZE"], "POSITION_SIZE")
        max_position_limit = _max_position_limit(bot_name)
        if ps <= 0 or ps > max_position_limit:
            log_event(
                f"[{bot_name}] FATAL: POSITION_SIZE={ps} out of safe range "
                f"(max {max_position_limit})", "WARN")
            _fatal_exit(1)
        if "POSITION_SIZE_MAX" in cfg:
            ps_max = _require_finite_float(
                cfg["POSITION_SIZE_MAX"], "POSITION_SIZE_MAX"
            )
            if ps_max <= 0 or ps_max > max_position_limit:
                log_event(
                    f"[{bot_name}] FATAL: POSITION_SIZE_MAX={ps_max} "
                    f"out of safe range (max {max_position_limit})", "WARN")
                _fatal_exit(1)
            if ps > ps_max:
                log_event(
                    f"[{bot_name}] FATAL: POSITION_SIZE={ps} exceeds "
                    f"POSITION_SIZE_MAX={ps_max}", "WARN")
                _fatal_exit(1)
        lev_limits = _leverage_limits(bot_name)
        if lev_limits and "LEVERAGE" in cfg:
            lev = _require_finite_float(cfg["LEVERAGE"], "LEVERAGE")
            lo, hi = lev_limits
            if not (lo <= lev <= hi):
                log_event(
                    f"[{bot_name}] FATAL: LEVERAGE={lev} out of safe range "
                    f"({lo}-{hi})", "WARN")
                _fatal_exit(1)
            if bot_name.upper() == "FUTURES" and abs(lev - round(lev)) > 1e-9:
                log_event(
                    f"[{bot_name}] FATAL: LEVERAGE={lev} must be a whole "
                    f"number for the regular futures bot. Use FUTREND for "
                    f"fractional effective leverage.", "WARN")
                _fatal_exit(1)
        # INITIAL_STOP_LOSS must be strictly negative and in a sane range. A
        # positive value (e.g. user types 3.5 instead of -3.5) makes the exit
        # check `profit_pct <= initial_sl` true immediately  every trade stops
        # out at entry.
        isl = _require_finite_float(
            cfg["INITIAL_STOP_LOSS"], "INITIAL_STOP_LOSS"
        )
        if not (-100.0 < isl < 0.0):
            log_event(
                f"[{bot_name}] FATAL: INITIAL_STOP_LOSS={isl} must be "
                f"negative and > -100 (e.g. -3.5 for a 3.5% stop). "
                f"Refusing to start to prevent instant stop-out.", "WARN")
            _fatal_exit(1)
        # INITIAL_STOP_LOSS is interpreted as a PRICE move % (unleveraged) in
        # the futures exit path (futures_bot_exits._evaluate_futures_exit:
        # ``move_pct <= initial_sl``). At leverage L a position liquidates near
        # a price move of ~-100/L %. If |INITIAL_STOP_LOSS| >= ~100/L the "stop"
        # sits AT or BEYOND liquidation and can never fire. Guard: require the
        # price-stop to sit at most 90% of the way to liquidation. Only applies
        # when a real leverage (>1) is configured; unleveraged spot/trend bots
        # are unaffected (L=1  bound -90).
        lev = _require_finite_float(cfg.get("LEVERAGE", 1), "LEVERAGE")
        if lev > 1.0:
            liq_move_pct = 100.0 / lev          # approx price move to liquidation
            safe_floor = -(liq_move_pct * 0.9)  # 90% of the way, still negative
            if isl <= safe_floor:
                log_event(
                    f"[{bot_name}] FATAL: INITIAL_STOP_LOSS={isl}% (a PRICE "
                    f"move) at {lev:g}x leverage sits at/beyond liquidation "
                    f"(~{-liq_move_pct:.1f}% price = liq). The stop could never "
                    f"fire before the position is liquidated. Use a tighter "
                    f"stop (e.g. > {safe_floor:.1f}%)  INITIAL_STOP_LOSS is a "
                    f"PRICE %, NOT a margin %. Refusing to start.", "WARN")
                _fatal_exit(1)
        # PER_LEG_DISASTER_STOP (CROSS) is a negative price-move stop like
        # INITIAL_STOP_LOSS; a positive value stops every leg out at entry.
        if "PER_LEG_DISASTER_STOP" in cfg:
            pds = _require_finite_float(
                cfg["PER_LEG_DISASTER_STOP"], "PER_LEG_DISASTER_STOP"
            )
            if pds >= 0.0:
                log_event(f"[{bot_name}] FATAL: PER_LEG_DISASTER_STOP={pds} must be "
                          f"negative (e.g. -25). Refusing to start.", "WARN")
                _fatal_exit(1)
        if ("ACTIVATION_PROFIT" in cfg and "TRAILING_DISTANCE" in cfg):
            _ap = _require_finite_float(
                cfg["ACTIVATION_PROFIT"], "ACTIVATION_PROFIT"
            )
            _td = _require_finite_float(
                cfg["TRAILING_DISTANCE"], "TRAILING_DISTANCE"
            )
            if 0.0 < _ap <= 0.25:
                log_event(
                    f"[{bot_name}] FATAL: ACTIVATION_PROFIT={_ap} must be 0 "
                    f"(disabled) or above the 0.25% trailing floor. Refusing "
                    f"to start.", "WARN")
                _fatal_exit(1)
            if _ap > 0 and _td >= _ap:
                log_event(
                    f"[{bot_name}] FATAL: TRAILING_DISTANCE={_td} >= "
                    f"ACTIVATION_PROFIT={_ap} -> trailing stop would sit "
                    f"at/below entry on activation. Refusing to start.", "WARN")
                _fatal_exit(1)
            if "POST_PARTIAL_TRAILING_DISTANCE" in cfg:
                _ptd = _require_finite_float(
                    cfg["POST_PARTIAL_TRAILING_DISTANCE"],
                    "POST_PARTIAL_TRAILING_DISTANCE",
                )
                if _ptd <= 0.0:
                    log_event(
                        f"[{bot_name}] FATAL: POST_PARTIAL_TRAILING_DISTANCE="
                        f"{_ptd} must be > 0. Refusing to start.", "WARN")
                    _fatal_exit(1)
                if _ap > 0 and _ptd >= _ap:
                    log_event(
                        f"[{bot_name}] FATAL: POST_PARTIAL_TRAILING_DISTANCE="
                        f"{_ptd} >= ACTIVATION_PROFIT={_ap} -> post-partial "
                        f"trailing stop would sit at/below entry. Refusing to "
                        f"start.", "WARN")
                    _fatal_exit(1)
        if (bot_name.upper() == "FUTURES"
                and "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED" in cfg):
            from trading.futures_peak_trail import validate_peak_trail_config

            _peak_config, peak_error = validate_peak_trail_config(
                enabled=cfg.get("PRE_ACTIVATION_GIVEBACK_STOP_ENABLED"),
                activation_mfe_pct=cfg.get("PRE_ACTIVATION_MIN_MFE_PCT"),
                giveback_pct=cfg.get("PRE_ACTIVATION_GIVEBACK_PCT"),
            )
            if peak_error:
                log_event(
                    f"[FUTURES] FATAL: invalid peak trail config: "
                    f"{peak_error}. Refusing to start.", "WARN")
                _fatal_exit(1)
        if (bot_name.upper() == "FUTURES"
                and "MFE_FALLBACK_STOP_ENABLED" in cfg):
            from trading.futures_mfe_fallback import (
                validate_mfe_fallback_config,
            )

            _fallback_config, fallback_error = validate_mfe_fallback_config(
                enabled=cfg.get("MFE_FALLBACK_STOP_ENABLED"),
                min_age_minutes=cfg.get("MFE_FALLBACK_MIN_AGE_MINUTES"),
                min_mfe_pct=cfg.get("MFE_FALLBACK_MIN_MFE_PCT"),
                exit_move_pct=cfg.get("MFE_FALLBACK_EXIT_MOVE_PCT"),
                initial_stop_loss_pct=cfg.get("INITIAL_STOP_LOSS"),
            )
            if fallback_error:
                log_event(
                    f"[FUTURES] FATAL: invalid MFE fallback config: "
                    f"{fallback_error}. Refusing to start.", "WARN")
                _fatal_exit(1)
        for mode_key in (
            "PORTFOLIO_RISK_MODE",
            "NET_EXPECTANCY_MODE",
            "TIME_DECAY_MODE",
            "DEPTH_GATE_MODE",
            "MAKER_FIRST_MODE",
        ):
            if mode_key in cfg and str(cfg[mode_key]).strip().lower() not in {
                "disabled",
                "shadow",
                "enforce",
            }:
                log_event(
                    f"[{bot_name}] FATAL: {mode_key} has invalid mode "
                    f"{cfg[mode_key]!r}. Refusing to start.",
                    "WARN",
                )
                _fatal_exit(1)
        if (
            "VENUE_RECORDER_MODE" in cfg
            and str(cfg["VENUE_RECORDER_MODE"]).strip().lower()
            not in {"disabled", "enabled"}
        ):
            log_event(
                f"[{bot_name}] FATAL: invalid VENUE_RECORDER_MODE. "
                "Refusing to start.",
                "WARN",
            )
            _fatal_exit(1)
        if (
            "VENUE_L2_MODE" in cfg
            and str(cfg["VENUE_L2_MODE"]).strip().lower()
            not in {"disabled", "shadow"}
        ):
            log_event(
                f"[{bot_name}] FATAL: invalid VENUE_L2_MODE. "
                "Only disabled or shadow is allowed. Refusing to start.",
                "WARN",
            )
            _fatal_exit(1)
        for bool_key in (
            "LEARNING_DISABLED",
            "ENTRY_QUALITY_FILTER_ENABLED",
            "NEW_ENTRIES_ENABLED",
            "ENTRY_QUALITY_SHADOW_ENABLED",
            "SPOT_EXIT_SHADOW_ENABLED",
            "OWN_MOMENTUM_FILTER",
            "CRASH_FILTER",
            "FAILED_ENTRY_STOP_ENABLED",
            "PRE_ACTIVATION_GIVEBACK_STOP_ENABLED",
            "MFE_FALLBACK_STOP_ENABLED",
        ):
            if (
                bool_key in cfg
                and parse_explicit_bool(cfg[bool_key]) is None
            ):
                log_event(
                    f"[{bot_name}] FATAL: {bool_key} must be an explicit "
                    "boolean. Refusing to start.",
                    "WARN",
                )
                _fatal_exit(1)
        _checks = (
            ("SCAN_INTERVAL", 30, 600),
            ("MONITOR_INTERVAL", 5, 120),
            ("COOLDOWN_AFTER_SL", 0, 1440),
            ("MAX_OPEN_TRADES", 1, 30),
            ("MAX_DAILY_LOSS_HARD_MULT", 1.0, 5.0),
            ("FUT_FLATTEN_BTC_CRASH_PCT", -100.0, 0.0),
            ("LIQ_SAFETY_PCT", 5.0, 50.0),
            ("MIN_VOLUME", 1_000_000.0, 1_000_000_000.0),
            ("BASE_CAPITAL_USDT", 50.0, 100_000.0),
            ("MAX_GROSS_EXPOSURE_PCT", 0.0, 200.0),
            ("TREND_VOTE_MIN", 1, 3),
            ("TREND_EXIT_VOTE", 1, 3),
            ("TREND_SMA_FAST", 10, 1000),
            ("TREND_SMA_SLOW", 20, 2000),
            ("TREND_CROSS_FAST", 1, 5000),
            ("TREND_CROSS_SLOW", 1, 5000),
            ("TREND_VOL_TARGET", 0, 1),
            ("TREND_VOL_TARGET_LOOKBACK", 10, 200),
            ("TREND_EXIT_STALE_LIMIT", 1, 10),
            ("MAX_NEW_TRADES_PER_TICK", 0, 10),
            ("OWN_MOMENTUM_WINDOW", 3, 50),
            ("OWN_MOMENTUM_MIN_LOSS_PCT", 0, 50),
            ("FAILED_ENTRY_MAX_AGE_MIN", 15, 360),
            ("FAILED_ENTRY_MIN_MFE_PCT", 0.0, 5.0),
            ("FAILED_ENTRY_LOSS_PCT", -10.0, -0.5),
            ("PRE_ACTIVATION_MIN_MFE_PCT", 0.0, 10.0),
            ("PRE_ACTIVATION_GIVEBACK_PCT", 0.25, 10.0),
            ("ACTIVATION_PROFIT", 0.0, 20.0),
            ("TRAILING_DISTANCE", 0.0, 10.0),
            ("POST_PARTIAL_TRAILING_DISTANCE", 0.25, 10.0),
            ("INITIAL_STOP_LOSS", -90.0, -0.5),
            ("PER_LEG_DISASTER_STOP", -90.0, -5.0),
            ("BREAKEVEN_TRIGGER", 0.0, 10.0),
            ("RSI_MAX", 40.0, 90.0),
            ("MIN_PUMP", 0.5, 20.0),
            ("XSEC_K", 1, 15),
            ("XSEC_MAX_FUNDING_PCT", 0, 5),
            ("XSEC_LOOKBACK_HOURS", 6, 336),
            ("XSEC_REBALANCE_HOURS", 6, 336),
            ("XSEC_UNIVERSE_SIZE", 10, 100),
            ("XSEC_TOPUP_MAX_ATTEMPTS", 1, 100),
            ("CROSS_DISASTER_BLACKLIST_HOURS", 0, 87_600),
            ("SINGLE_STOP_BLACKLIST_HOURS", 0, 87_600),
            ("BAD_SYMBOL_BLACKLIST_HOURS", 0, 87_600),
            ("BAD_SYMBOL_LOSS_COUNT", 1, 40),
            ("BAD_SYMBOL_LOOKBACK_DAYS", 1, 3650),
            ("SINGLE_STOP_MIN_LOSS_PCT", 0.0, 99.0),
            ("TREND_CHECK_MINUTES", 5, 240),
            ("TREND_UNIVERSE_SIZE", 10, 100),
            ("TREND_CHECK_HOURS", 1, 24),
            ("CRASH_WINDOW", 1, 50),
            ("XSEC_MAX_SPREAD_PCT", 0.01, 3.0),
            ("TIME_DECAY_MAX_AGE_MINUTES", 5, 10080),
            ("TIME_DECAY_MIN_MFE_PCT", 0, 20),
            ("MAKER_FIRST_TTL_SECONDS", 0, 30),
            ("TCA_DEPTH_LEVELS", 5, 100),
            ("VENUE_RECORDER_MAX_SYMBOLS", 1, 50),
            ("VENUE_RECORDER_MICRO_INTERVAL_SECONDS", 1, 600),
            ("VENUE_RECORDER_OVERVIEW_INTERVAL_SECONDS", 5, 3600),
            ("VENUE_RECORDER_DEPTH_LEVELS", 5, 100),
            ("VENUE_RECORDER_RETENTION_DAYS", 1, 3650),
            ("VENUE_RECORDER_MAX_STORAGE_GIB", 0.1, 1000),
            ("VENUE_L2_SAMPLE_INTERVAL_SECONDS", 0.25, 60),
            ("VENUE_L2_STALE_AFTER_MS", 250, 60000),
            ("PORTFOLIO_MAX_GROSS_PCT", 0.0, 1000.0),
            ("PORTFOLIO_MAX_NET_PCT", 0.0, 1000.0),
            ("PORTFOLIO_MIN_FREE_PCT", 0.0, 100.0),
            ("PORTFOLIO_MAX_CLUSTER_PCT", 0.0, 1000.0),
            ("PORTFOLIO_MAX_BETA_PCT", 0.0, 1000.0),
            ("ENTRY_QUALITY_MIN_SCORE", 0.0, 100.0),
            ("ENTRY_QUALITY_SHADOW_MIN_SCORE", 0.0, 100.0),
        )
        for _key, _lo, _hi in _checks:
            if _key in cfg:
                _v = _require_finite_float(cfg[_key], _key)
                if not (_lo <= _v <= _hi):
                    log_event(
                        f"[{bot_name}] FATAL: {_key}={cfg[_key]} out of "
                        f"safe range [{_lo}, {_hi}]. Refusing to start.", "WARN")
                    _fatal_exit(1)
    except (TypeError, ValueError) as exc:
        log_event(f"[{bot_name}] FATAL: bot_config.json non-numeric: {exc}", "WARN")
        # Use _fatal_exit, not a bare sys.exit: this path can run on a worker
        # thread, where SystemExit is swallowed and the bot would keep running
        # with un-validated risk config. _fatal_exit guarantees process death
        # regardless of thread.
        _fatal_exit(1)
    return cfg


def get_max_daily_loss(bot_name: str) -> float:
    try:
        cfg = _load_bot_config(bot_name)
        if "MAX_DAILY_LOSS" in cfg:
            value = _finite_float_or_none(cfg["MAX_DAILY_LOSS"])
            if value is not None and value != 0.0 and abs(value) <= 1000.0:
                return -abs(value)
    except Exception:
        pass
    return MAX_DAILY_LOSS_USDT


def _read_position_config(bot_name: str) -> tuple:
    try:
        cfg  = _load_bot_config(bot_name)
        base = _finite_float_or_none(
            cfg.get("POSITION_SIZE", DEFAULT_POSITION_USDT)
        )
        maxv = _finite_float_or_none(
            cfg.get("POSITION_SIZE_MAX", MAX_POSITION_USDT)
        )
        if base is None or maxv is None or base <= 0.0 or maxv <= 0.0:
            raise ValueError("position sizing config must be finite and positive")
        hard_limit = _max_position_limit(bot_name)
        base = min(base, hard_limit)
        maxv = min(maxv, hard_limit)
        minv = max(1.0, base * 0.5)
        minv = min(minv, maxv)
        return base, minv, maxv
    except Exception:
        return DEFAULT_POSITION_USDT, MIN_POSITION_USDT, MAX_POSITION_USDT


def get_position_size(bot_name: str) -> float:
    base, min_size, max_size = _read_position_config(bot_name)
    kelly_size = _finite_float_or_none(
        get_param(bot_name, "position_size", None)
    )
    if kelly_size is None:
        return round(min(base, max_size), 2)
    return round(max(min_size, min(max_size, kelly_size)), 2)


def get_rsi_max(bot_name: str) -> float:
    default = 65.0
    try:
        cfg = _load_bot_config(bot_name)
        if "RSI_MAX" in cfg:
            configured = _finite_float_or_none(cfg["RSI_MAX"])
            if configured is not None:
                return float(_clamp("RSI_MAX", configured))
    except Exception:
        pass
    learned = _finite_float_or_none(get_param(bot_name, "rsi_max", default))
    return float(_clamp("RSI_MAX", learned if learned is not None else default))


def check_blacklist(symbol: str, bot_name: str) -> bool:
    return is_blacklisted(symbol, bot_name)


def _get_local_hour(utc_dt=None, *, deadline_monotonic=None) -> int:
    """Return the current hour in the user's configured timezone.

    Reads BOT_TIMEZONE from .env (e.g. 'Asia/Shanghai', 'Europe/Berlin').
    Falls back to UTC if the variable is missing or pytz/zoneinfo unavailable.
    """
    import os as _os
    tz_name = _os.getenv("BOT_TIMEZONE", "UTC").strip()
    if utc_dt is None:
        # Exchange-anchored now, so the live bad-hour check and the learned
        # bad-hours (database._local_hour_dow) share one time base.
        try:
            from core.clock import now_utc as _now_utc
            deadline_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
            utc_dt = _now_utc(**deadline_options)
        except Exception as exc:
            if deadline_monotonic is not None and isinstance(exc, TimeoutError):
                raise
            from datetime import datetime, timezone
            utc_dt = datetime.now(timezone.utc)
    if tz_name == "UTC":
        return utc_dt.hour
    try:
        # Python 3.9+ has zoneinfo in stdlib
        from zoneinfo import ZoneInfo
        local_dt = utc_dt.astimezone(ZoneInfo(tz_name))
        return local_dt.hour
    except Exception:
        try:
            import pytz
            local_dt = utc_dt.astimezone(pytz.timezone(tz_name))
            return local_dt.hour
        except Exception:
            return utc_dt.hour


def is_bad_hour(bot_name: str, *, deadline_monotonic=None) -> bool:
    deadline_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    raw = get_param_text(bot_name, "bad_hours", "", **deadline_options)
    if not raw:
        return False
    try:
        tokens = [token.strip() for token in raw.split(",")]
        if not tokens or any(not token for token in tokens):
            return True
        bad_hours = [int(token) for token in tokens]
        if any(hour < 0 or hour > 23 for hour in bad_hours):
            return True
        return _get_local_hour(**deadline_options) in bad_hours
    except Exception as exc:
        if deadline_monotonic is not None and isinstance(exc, TimeoutError):
            raise
        # Corrupt adaptive-risk evidence must not silently re-enable entries.
        return True


def own_momentum_blocked(bot_name: str, mode_is_sim=None, *, deadline_monotonic: float | None = None) -> tuple:
    """Own-momentum crash overlay (OPT-IN)  block NEW entries when the bot's
    own recent realized PnL is net-negative over a window.

    The CROSS bot's own-momentum crash filter (go flat when the strategy's last
    N rebalances are net-negative) was the one robustly drawdown-reducing
    overlay in research. This is the SPOT/FUTURES analog on realized trades:
    when the last OWN_MOMENTUM_WINDOW closed trades sum to a loss, pause new
    entries until the rolling window turns net-positive again. Existing
    positions keep being managed (this only gates opens). Recomputed each scan,
    so it lifts automatically on recovery  no persisted pause.

    Off by default (OWN_MOMENTUM_FILTER); enabling it can only ADD pauses, so it
    never silently widens trade frequency. Distinct from self_diagnose (which
    only shrinks SIZE): this goes fully flat.
    """
    try:
        cfg = _load_bot_config(bot_name)
        on = parse_explicit_bool(cfg.get("OWN_MOMENTUM_FILTER", False))
        if on is None:
            return True, "Own-momentum config invalid - pausing new entries"
        if not on:
            return False, ""
        window = _finite_integral_or_none(cfg.get("OWN_MOMENTUM_WINDOW", 8))
        min_loss_pct = _finite_float_or_none(
            cfg.get("OWN_MOMENTUM_MIN_LOSS_PCT", 0.5)
        )
        if (
            window is None
            or not 3 <= window <= 50
            or min_loss_pct is None
            or not 0.0 <= min_loss_pct <= 50.0
        ):
            return True, "Own-momentum config invalid - pausing new entries"
        # get_recent_trades returns complete positions with a terminal close.
        deadline_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
        trades = get_recent_trades(
            bot_name,
            limit=window,
            days=RECENT_TRADES_DAYS,
            mode_is_sim=mode_is_sim,
            **deadline_options,
        )
        if len(trades) < window:
            return False, ""  # warmup  not enough history, stay open
        net = 0.0
        total_inv = 0.0
        for t in trades[:window]:
            pnl = _finite_float_or_none(t.get("profit_usdt"))
            invested = _finite_float_or_none(t.get("invested_usdt"))
            if pnl is None or invested is None or invested <= 0.0:
                return (
                    True,
                    "Own-momentum history unavailable - pausing new entries",
                )
            net += pnl
            total_inv += invested
        # Deadband: only pause on a MEANINGFUL net loss, not fee/rounding noise.
        # The loss must exceed OWN_MOMENTUM_MIN_LOSS_PCT % of the capital deployed
        # across the window (default 0.5%). Without this a net of e.g. -0.02 USDT
        # (effectively breakeven) would pause all entries.
        threshold = -(min_loss_pct / 100.0) * total_inv if total_inv > 0 else 0.0
        if net < threshold:
            _pct = (net / total_inv * 100.0) if total_inv > 0 else 0.0
            return True, (f"Own-momentum filter: last {window} trades net "
                          f"{net:+.2f} USDT ({_pct:+.2f}% of {total_inv:.0f} invested) "
                          f" pausing new entries until recovery")
        return False, ""
    except Exception:
        # Once this optional protection is enabled, unavailable history must
        # not silently disable it and authorize a new entry. Existing
        # positions remain managed; only the entry gate pauses until the
        # evidence can be read again.
        return True, "Own-momentum history unavailable - pausing new entries"


def is_bot_paused(bot_name: str, exchange=None, simulation: bool = True, *, settlement_host=None,
                  _no_send_admission=None, btc_deadline_monotonic: float | None = None) -> tuple:
    try:
        btc_options = {} if btc_deadline_monotonic is None else {"btc_deadline_monotonic": btc_deadline_monotonic}
        killed, reason = check_kill_switches(
            bot_name, exchange=exchange, simulation=simulation, **btc_options)
        if killed:
            return True, reason
    except Exception:
        return _cache_entry_telemetry_pause(
            bot_name,
            _time.monotonic(),
            "Kill-switch evaluation unavailable",
        )

    deadline_options = {} if btc_deadline_monotonic is None else {"deadline_monotonic": btc_deadline_monotonic}
    if bot_name == 'FUTREND' and simulation is False:
        try:
            from trading.futrend_risk_day_v4 import read_actual_futrend_risk_day
            if (settlement_host is None or getattr(settlement_host, 'BOT_NAME', None) != bot_name
                    or getattr(settlement_host, 'simulation', None) is not False
                    or (exchange is not None and getattr(settlement_host, 'ex', None) is not exchange)):
                raise ValueError('actual FUTREND LIVE risk host required')
            pnl = read_actual_futrend_risk_day(settlement_host,
                **({'_no_send_admission': _no_send_admission} if _no_send_admission is not None else {}))
        except Exception:
            return True, 'Qualified daily settlement unavailable'
        if pnl['qualified'] is not True:
            reasons = pnl.get('pending_reasons', ())
            if 'explicit_coverage_lag_policy_missing' in reasons:
                return True, ('Set the maximum lag for confirmed daily data in FUTREND parameters; '
                              'applies at next start')
            if 'economic_coverage_lag_exceeds_explicit_policy' in reasons:
                return True, 'Confirmed daily settlement exceeds the configured lag; new entries blocked'
            return True, 'Daily settlement incomplete; new entries blocked'
    else:
        pnl = get_today_pnl(bot_name, mode_is_sim=simulation, **deadline_options)
    if btc_deadline_monotonic is not None and _time.monotonic() >= btc_deadline_monotonic:
        return True, "Daily risk scan deadline expired"
    if pnl["is_paused"]:
        return True, f"Bot paused today (P&L: {pnl['total_profit']:.2f} USDT)"

    max_loss = get_max_daily_loss(bot_name)
    if pnl["total_profit"] <= max_loss:
        try:
            pause_bot_today(
                bot_name,
                f"Daily loss {pnl['total_profit']:.2f} USDT reached",
                mode_is_sim=simulation,
                **deadline_options,
            )
        except Exception:
            if btc_deadline_monotonic is not None and _time.monotonic() >= btc_deadline_monotonic:
                return True, "Daily pause write deadline expired"
            raise
        _reason = (f"Daily drawdown limit reached: {pnl['total_profit']:.2f} "
                   f"USDT (limit {max_loss} USDT)")
        log_event(f"[{bot_name}] BOT PAUSED  {_reason}", "WARN")
        # Alert on the daily-loss transition too. pause_bot_today persists the
        # pause and the is_paused fast-path above short-circuits subsequent
        # calls, so this fires once per day.
        _alert_kill_switch(
            bot_name, f"STOP: {_reason}", telegram_enabled=not simulation)
        return True, f"Drawdown limit reached ({pnl['total_profit']:.2f} USDT)"

    blocked, om_reason = own_momentum_blocked(
        bot_name, mode_is_sim=simulation, **deadline_options
    )
    if blocked:
        return True, om_reason

    return False, "OK"


def get_reflection_context(bot_name: str) -> str:
    now = _time.monotonic()
    with _REFLECTION_LOCK:
        cached = _reflection_cache.get(bot_name)
        if cached is not None:
            ts, text = cached
            if now - ts < _REFLECTION_INTERVAL_SEC:
                return text
    try:
        trades = get_recent_trades(
            bot_name, limit=_REFLECTION_TRADE_WINDOW, days=RECENT_TRADES_DAYS)
        sl_trades = [t for t in trades if t.get("is_win", 1) == 0]
        if len(sl_trades) < _REFLECTION_SL_THRESHOLD:
            with _REFLECTION_LOCK:
                _reflection_cache[bot_name] = (now, "")
            return ""
        lines = [
            f"REFLECTION ({len(sl_trades)} stop-losses in last "
            f"{_REFLECTION_TRADE_WINDOW} trades  apply extra caution):"
        ]
        rsi_vals = [t["rsi_1h"] for t in sl_trades if t.get("rsi_1h") is not None]
        if rsi_vals:
            avg_rsi = statistics.mean(rsi_vals)
            if avg_rsi > 65:
                lines.append(
                    f"- Losses clustered at avg RSI 1h = {avg_rsi:.0f}. "
                    "Require RSI below 65 or stronger confluence.")
            else:
                lines.append(
                    f"- RSI at entry was normal ({avg_rsi:.0f})  losses likely "
                    "macro/news-driven. Weight BTC trend heavily.")
        chg_vals = [t["change_pct"] for t in sl_trades if t.get("change_pct") is not None]
        if chg_vals:
            avg_chg = statistics.mean(chg_vals)
            if avg_chg > 8:
                lines.append(
                    f"- Entries after avg {avg_chg:.1f}% pump  exhausted moves.")
        btc_vals = [t.get("btc_trend", 0) for t in sl_trades if t.get("btc_trend") is not None]
        if btc_vals:
            neg_count = sum(1 for v in btc_vals if v < -1.0)
            if neg_count >= len(btc_vals) // 2:
                lines.append(
                    "- Losses correlated with BTC weakness. "
                    "Require neutral/positive BTC 1h before entry.")
        fg_vals = [t.get("fear_greed") for t in sl_trades if t.get("fear_greed") is not None]
        if fg_vals:
            avg_fg = statistics.mean(fg_vals)
            if avg_fg > 70:
                lines.append(f"- Market was Greedy (avg F&G={avg_fg:.0f}) at entry.")
        lines.append("Consider these patterns before making a decision.\n")
        text = "\n".join(lines)
        log_event(
            f"[{bot_name}] Reflection: {len(sl_trades)} recent losses  context injected",
            "WARN")
        with _REFLECTION_LOCK:
            _reflection_cache[bot_name] = (now, text)
        return text
    except Exception as exc:
        log_event(f"[{bot_name}] Reflection analysis error: {exc}", "WARN")
        with _REFLECTION_LOCK:
            _reflection_cache[bot_name] = (now, "")
        return ""


def analyze_and_adapt(bot_name: str, force: bool = False):
    started = _time.monotonic()
    with _ADAPT_LOCK:
        if bot_name in _ADAPT_RUNNING:
            return
        if not force and started < _ADAPT_FAILURE_RETRY_UNTIL.get(bot_name, 0.0):
            return
        last = _ADAPT_LAST_RUN.get(bot_name)
        if (not force and last is not None
                and (started - last) < _ADAPT_MIN_INTERVAL):
            return
        _ADAPT_RUNNING.add(bot_name)

    completed = False
    try:
        _analyze_and_adapt_once(bot_name)
        completed = True
    finally:
        finished = _time.monotonic()
        with _ADAPT_LOCK:
            _ADAPT_RUNNING.discard(bot_name)
            if completed:
                _ADAPT_LAST_RUN[bot_name] = finished
                _ADAPT_FAILURE_RETRY_UNTIL.pop(bot_name, None)
            else:
                _ADAPT_FAILURE_RETRY_UNTIL[bot_name] = (
                    finished + _ADAPT_FAILURE_RETRY_SEC
                )


def _analyze_and_adapt_once(bot_name: str) -> None:

    # Opt-out for strategies that don't use Kelly / RSI-threshold / blacklist /
    # bad-hours learning  e.g. the trend bot, which sizes from POSITION_SIZE
    # directly and trades a FIXED majors basket. Without this it would, after
    # MIN_TRADES_FOR_LEARNING, "blacklist BTC/ETH" and adjust params it never
    # reads. Transparent to bots that don't set LEARNING_DISABLED.
    try:
        bot_config = _load_bot_config(bot_name)
        if isinstance(bot_config, _UnavailableBotConfig):
            return
        learning_disabled = parse_explicit_bool(
            bot_config.get("LEARNING_DISABLED", False)
        )
        if learning_disabled is None or learning_disabled:
            return
    except Exception:
        return

    trades = [
        trade
        for trade in get_recent_trades(
            bot_name, limit=RECENT_TRADES_LIMIT, days=RECENT_TRADES_DAYS
        )
        if not _is_manual_close(trade)
    ]
    n = len(trades)
    if n < MIN_TRADES_FOR_LEARNING:
        log_event(
            f"[{bot_name}] Learning mode: {n}/{MIN_TRADES_FOR_LEARNING} trades collected",
            "WAIT")
        return

    log_event(f"[{bot_name}] === Learning analysis ({n} trades) ===", "SCAN")
    _adapt_position_size(bot_name, trades)
    _adapt_rsi_threshold(bot_name, trades)
    _check_coin_patterns(bot_name, trades)
    _analyze_time_patterns(bot_name, trades)
    log_event(f"[{bot_name}] Learning analysis complete", "INFO")


def _adapt_position_size(bot_name: str, trades: list):
    wins   = [t for t in trades if t["is_win"] == 1]
    losses = [t for t in trades if t["is_win"] == 0]
    if len(wins) < 3 or len(losses) < 3:
        return
    all_pcts = [t["profit_pct"] for t in trades]
    try:
        p99 = sorted(all_pcts)[int(len(all_pcts) * 0.99)]
        p01 = sorted(all_pcts)[int(len(all_pcts) * 0.01)]
        wins_pcts   = [min(t["profit_pct"], p99) for t in wins]
        losses_pcts = [max(t["profit_pct"], p01) for t in losses]
    except Exception:
        wins_pcts   = [t["profit_pct"] for t in wins]
        losses_pcts = [t["profit_pct"] for t in losses]

    win_rate = len(wins) / len(trades)
    avg_win  = statistics.mean(wins_pcts)
    avg_loss = abs(statistics.mean(losses_pcts))
    if avg_loss < 0.01:
        return

    # Breakeven trades are classified as wins by the accounting contract.
    # A nonpositive winning return cannot support a positive Kelly allocation.
    kelly_full = 0.0
    if avg_win > 0.0:
        payoff_ratio = avg_win / avg_loss
        kelly_full = (win_rate * payoff_ratio - (1 - win_rate)) / payoff_ratio

    n = len(trades)
    span     = max(1, MIN_TRADES_FOR_LEARNING)
    progress = (n - MIN_TRADES_FOR_LEARNING) / span
    confidence_scale = min(1.0, max(0.1, progress * 0.9 + 0.1))

    kelly_full *= confidence_scale
    kelly_frac  = kelly_full * KELLY_FRACTION

    if kelly_full <= 0:
        _, _, max_size = _read_position_config(bot_name)
        min_size = min(MIN_POSITION_USDT, max_size) if max_size > 0 else MIN_POSITION_USDT
        old_size = get_param(bot_name, "position_size", DEFAULT_POSITION_USDT)
        reason = f"Kelly={kelly_full:.3f} <= 0  throttling to min_size={min_size}"
        log_event(f"[{bot_name}] Kelly negative  forcing min size ({min_size} USDT)", "WARN")
        log_learning(bot_name, "KELLY_NEGATIVE_EDGE", "position_size",
                     old_size, min_size, reason, len(trades))
        if old_size != min_size:
            set_param(bot_name, "position_size", min_size, reason)
        return

    # per-bot base capital
    base_cap = get_base_capital(bot_name)
    raw_size = kelly_frac * base_cap
    _, min_size, max_size = _read_position_config(bot_name)
    new_size = round(max(min_size, min(max_size, raw_size)), 2)
    old_size = get_param(bot_name, "position_size", DEFAULT_POSITION_USDT)

    if abs(new_size - old_size) < 0.50:
        return

    direction = "UP" if new_size > old_size else "DOWN"
    reason    = (
        f"Kelly={kelly_full:.3f} | Fract={kelly_frac:.3f} | "
        f"WR={win_rate:.0%} | AvgW={avg_win:.1f}% | AvgL={avg_loss:.1f}% | "
        f"Conf={confidence_scale:.2f} | Base={base_cap} | "
        f"Limits: {min_size:.0f}-{max_size:.0f} USDT"
    )
    set_param(bot_name, "position_size", new_size, reason)
    log_learning(bot_name, "POSITION_SIZE_ADJUSTED", "position_size",
                 old_size, new_size, reason, len(trades))
    log_event(
        f"[{bot_name}] {direction} Position size: {old_size} -> {new_size} USDT "
        f"(WR={win_rate:.0%}, Kelly={kelly_full:.2f})", "WARN")


def _adapt_rsi_threshold(bot_name: str, trades: list):
    rsi_trades = [t for t in trades if t.get("rsi_1h") is not None]
    if len(rsi_trades) < 8:
        return
    current_max = get_rsi_max(bot_name)
    zone_start  = current_max - 5.0
    danger_zone = [t for t in rsi_trades if t["rsi_1h"] >= zone_start]
    safe_zone   = [t for t in rsi_trades if t["rsi_1h"] <  zone_start]
    if len(danger_zone) < 4:
        return
    danger_wr = sum(1 for t in danger_zone if t["is_win"]) / len(danger_zone)
    safe_wr   = (sum(1 for t in safe_zone if t["is_win"]) / len(safe_zone)
                 if safe_zone else 0.5)
    new_max = current_max
    if danger_wr < 0.35:
        new_max   = round(max(RSI_MIN_LIMIT, current_max - RSI_STEP_DOWN), 1)
        direction = "lowered"
    elif danger_wr > 0.65 and len(danger_zone) >= 5:
        new_max   = round(min(RSI_MAX_LIMIT, current_max + RSI_STEP_UP), 1)
        direction = "raised"
    else:
        return
    if new_max == current_max:
        return
    reason = (f"Danger-zone WR={danger_wr:.0%} ({len(danger_zone)}) | "
              f"Safe-zone WR={safe_wr:.0%} ({len(safe_zone)})")
    set_param(bot_name, "rsi_max", new_max, reason)
    log_learning(bot_name, "RSI_THRESHOLD_ADJUSTED", "rsi_max",
                 current_max, new_max, reason, len(rsi_trades))
    log_event(
        f"[{bot_name}] RSI threshold {direction}: {current_max} -> {new_max}",
        "WARN")


def _check_coin_patterns(bot_name: str, trades: list):
    coin_map = defaultdict(list)
    for t in trades:
        coin_map[t["symbol"]].append(t)
    for symbol, ctrades in coin_map.items():
        if len(ctrades) < 2:
            continue
        recent = sorted(ctrades, key=lambda x: x["sell_time"], reverse=True)[:5]
        losses = [t for t in recent if t["is_win"] == 0]
        if not losses:
            continue
        loss_count = len(losses)
        total_loss = sum(abs(t["profit_usdt"]) for t in losses)
        if loss_count >= BLACKLIST_LOSS_COUNT or total_loss >= BLACKLIST_LOSS_USDT:
            if is_blacklisted(symbol, bot_name):
                continue
            hours = BLACKLIST_HOURS_SEVERE if loss_count >= 3 else BLACKLIST_HOURS_DEFAULT
            reason = f"{loss_count} losses, total -{total_loss:.2f} USDT"
            # incremental=False weil total_loss bereits die Summe ist
            add_to_blacklist(symbol, bot_name, total_loss, hours, reason,
                             incremental=False)
            log_learning(bot_name, "COIN_BLACKLISTED", "blacklist",
                         None, hours, f"{symbol}: {reason}", len(ctrades))
            log_event(f"[{bot_name}] {symbol} blacklisted for {hours}h  {reason}", "WARN")


def _is_manual_close(trade: dict) -> bool:
    """Detect trades that were closed by the user, not by the bot.

    These shouldn't influence learning analysis: a manual close says
    nothing about whether the entry was good or the time-of-day was bad.
    """
    reason = str(trade.get("reason", "")).lower()
    return any(marker in reason for marker in
               ("manual", "user", "emergency", "manually"))


def _analyze_time_patterns(bot_name: str, trades: list):
    """Find hours with consistently bad performance and block them.

    Uses the user's local timezone (BOT_TIMEZONE in .env) so that
    blocked hours make sense in local time  not UTC.
    Manually closed trades are excluded from this analysis.
    """
    from datetime import datetime, timezone
    # Filter out manual closes  they don't reflect the bot's strategy
    auto_trades = [t for t in trades if not _is_manual_close(t)]
    if len(auto_trades) < MIN_TRADES_FOR_LEARNING:
        return  # too few bot-decided trades to draw conclusions

    hour_data = defaultdict(list)
    for t in auto_trades:
        h = t.get("hour_of_day")
        if h is None:
            try:
                bt = t.get("buy_time", "")
                if bt:
                    parsed_dt = datetime.fromisoformat(bt)
                    utc_dt = (
                        parsed_dt.replace(tzinfo=timezone.utc)
                        if parsed_dt.tzinfo is None
                        else parsed_dt.astimezone(timezone.utc)
                    )
                    h = _get_local_hour(utc_dt)
            except Exception:
                continue
        if h is not None:
            hour_data[int(h)].append(t["profit_pct"])
    if len(hour_data) < 6:
        return
    bad_hours = []
    for hour, profits in hour_data.items():
        if len(profits) < MIN_TRADES_PER_HOUR:
            continue
        avg_p = statistics.mean(profits)
        wr    = sum(1 for p in profits if p >= 0) / len(profits)
        if avg_p < BAD_HOUR_AVG_PROFIT and wr < BAD_HOUR_WIN_RATE:
            bad_hours.append(hour)

    tz_name = __import__("os").getenv("BOT_TIMEZONE", "UTC")
    bad_hours_str = ",".join(map(str, sorted(bad_hours)))
    old_raw       = get_param_text(bot_name, "bad_hours", "")

    if bad_hours_str == old_raw:
        return  # keine nderung

    # bad_hours can be empty here  that means previously-blocked hours
    # have recovered in the recent trade window and should be unblocked.
    # We always write back (including empty string) so the bot adapts
    # as market conditions change over time.
    set_param(bot_name, "bad_hours", bad_hours_str,
              f"Historically bad hours (local {tz_name}): {bad_hours_str or 'none'}")
    log_learning(bot_name, "BAD_HOURS_UPDATED", "bad_hours",
                 old_raw or "none", bad_hours_str or "none (all cleared)",
                 f"Bad entry hours: {bad_hours_str or 'none'} local ({tz_name})",
                 len(auto_trades))
    if bad_hours:
        log_event(
            f"[{bot_name}] Bad trading hours updated: {bad_hours_str} "
            f"(local time, TZ={tz_name})", "WARN")
    else:
        log_event(
            f"[{bot_name}] Bad trading hours CLEARED  all hours performing "
            f"acceptably in recent {len(auto_trades)} trades", "INFO")


NEUTRAL_ATR_PCT  = C.NEUTRAL_ATR_PCT
MAX_SIZE_SCALE   = C.MAX_SIZE_SCALE
MIN_SIZE_SCALE   = C.MIN_SIZE_SCALE
ILLIQUID_ATR_PCT = 0.1


def get_volatility_adjusted_size(bot_name: str, atr_pct: float) -> float:
    base = get_position_size(bot_name)
    _, min_s, max_s = _read_position_config(bot_name)
    atr_value = _finite_float_or_none(atr_pct)
    if atr_value is None or atr_value <= 0:
        return base
    if atr_value < ILLIQUID_ATR_PCT:
        log_event(
            f"[{bot_name}] ATR={atr_value:.3f}% < {ILLIQUID_ATR_PCT}%  illiquid, "
            f"capping at min_size={min_s}", "WAIT")
        return round(min_s, 2)
    scale = NEUTRAL_ATR_PCT / atr_value
    scale = max(MIN_SIZE_SCALE, min(MAX_SIZE_SCALE, scale))
    return round(max(min_s, min(max_s, base * scale)), 2)


def self_diagnose(bot_name: str) -> dict:
    now = _time.monotonic()
    with _DIAG_LOCK:
        cached = _DIAG_CACHE.get(bot_name)
        if cached and (now - cached[0]) < _DIAG_TTL_SEC:
            return cached[1]
    try:
        from core.database import get_performance_metrics
        m30 = get_performance_metrics(bot_name, days=30)
        m7  = get_performance_metrics(bot_name, days=7)
        if m7["trade_count"] < 5 or m30["trade_count"] < 10:
            result = {"healthy": True, "multiplier": 1.0,
                      "reason": f"Insufficient sample ({m7['trade_count']} trades / 7d)",
                      "metrics": {"7d": m7, "30d": m30}}
            with _DIAG_LOCK:
                _DIAG_CACHE[bot_name] = (now, result)
            return result
        wr_30    = m30["win_rate"] or 0.5
        wr_7     = m7["win_rate"]  or 0.0
        exp_7    = m7["expectancy_usdt"] or 0.0
        wr_ratio = wr_7 / wr_30 if wr_30 > 0 else 1.0
        recent = get_recent_trades(bot_name, limit=20, days=RECENT_TRADES_DAYS)
        streak = 0
        for t in recent:
            if t.get("is_win") == 0:
                streak += 1
            else:
                break
        if streak >= 4:
            multiplier, healthy = 0.3, False
            reason = f"STOP: {streak} consecutive losses  minimum sizing"
        elif wr_ratio < 0.50 or exp_7 < 0:
            multiplier, healthy = 0.5, False
            reason = f"Strategy degraded: WR ratio {wr_ratio:.0%}, exp {exp_7:+.2f}"
        elif wr_ratio < 0.70:
            multiplier, healthy = 0.7, False
            reason = f"Mild underperformance: WR ratio {wr_ratio:.0%}"
        else:
            multiplier, healthy = 1.0, True
            reason = f"Healthy: WR ratio {wr_ratio:.0%}, exp {exp_7:+.2f} USDT/trade"
        result = {"healthy": healthy, "multiplier": multiplier, "reason": reason,
                  "metrics": {"7d": m7, "30d": m30, "streak": streak}}
        if not healthy:
            log_event(f"[{bot_name}] Self-Diagnosis: {reason}", "WARN")
        with _DIAG_LOCK:
            _DIAG_CACHE[bot_name] = (now, result)
        return result
    except Exception as exc:
        log_event(f"[{bot_name}] self_diagnose error: {exc}", "WARN")
        fallback = {
            "healthy": False,
            "multiplier": _DIAG_FAILURE_MULTIPLIER,
            "reason": "diagnosis unavailable - conservative sizing",
            "metrics": {},
        }
        with _DIAG_LOCK:
            _DIAG_CACHE[bot_name] = (now, fallback)
        return fallback


def get_combined_position_size(bot_name: str, atr_pct: float = 0.0) -> float:
    base   = get_volatility_adjusted_size(bot_name, atr_pct)
    diag   = self_diagnose(bot_name)
    result = round(base * diag["multiplier"], 2)
    _, min_s, max_s = _read_position_config(bot_name)
    # When the health diagnosis is actively de-risking (multiplier < 1), honor
    # the reduction down to the ABSOLUTE minimum order size  otherwise the
    # base*0.5 floor silently clamps a STOP-level 0.3x cut back up to 0.5x base
    # and the de-risk never takes effect.
    floor = MIN_POSITION_USDT if diag["multiplier"] < 1.0 else min_s
    floor = min(max_s, floor)
    return max(floor, min(max_s, result))


def get_adaptive_stop(position_profit_pct: float, atr_pct: float,
                       current_regime: str = "NEUTRAL",
                       base_trail_pct: float = 2.0) -> dict:
    if atr_pct > 4.0:
        trail = atr_pct * 2.5
    elif atr_pct < 1.0:
        trail = atr_pct * 0.8
    else:
        trail = base_trail_pct
    regime_str = (current_regime.value if isinstance(current_regime, MarketRegime)
                  else str(current_regime).upper())
    if regime_str == MarketRegime.BULL.value:
        trail *= 1.3
        tp     = 18.0
    elif regime_str == MarketRegime.BEAR.value:
        trail *= 0.7
        tp     = 6.0
    else:
        tp = 12.0
    if position_profit_pct >= 15.0:
        profit_lock = position_profit_pct * 0.30
        if profit_lock < trail:
            trail     = profit_lock
            rationale = (f"Profit lock: trail tightened to {trail:.1f}% "
                         f"(30% of +{position_profit_pct:.0f}%)")
        else:
            rationale = f"ATR-based: trail={trail:.1f}%, TP={tp:.0f}%"
    else:
        rationale = (f"ATR={atr_pct:.1f}%: trail={trail:.1f}%, "
                     f"TP={tp:.0f}% [{regime_str}]")
    return {
        "trail_pct": round(max(0.5, trail), 2),
        "tp_pct":    round(tp, 1),
        "rationale": rationale,
    }


def score_trade_quality(
    symbol: str, bot_name: str,
    rsi_1h: float = 50.0, atr_pct: float = 2.0,
    vol_surge: float = 1.0, body_ratio: float = 1.0,
    macd_hist: float = 0.0, change_pct: float = 0.0,
    fear_greed: int = 50, regime: str = "NEUTRAL",
    price: float = 0.0,
) -> dict:
    """Score 0-100. PASS>=60, WARN 35-59, SKIP<35.
    Multipliziert Position-Size mit size_multiplier."""
    numeric_inputs = (
        rsi_1h,
        atr_pct,
        vol_surge,
        body_ratio,
        macd_hist,
        change_pct,
        fear_greed,
        price,
    )
    parsed_inputs = tuple(_finite_float_or_none(value) for value in numeric_inputs)
    regime_str = (regime.value if isinstance(regime, MarketRegime)
                  else str(regime).upper())
    if any(value is None for value in parsed_inputs):
        return {
            "score": 0.0,
            "verdict": "SKIP",
            "size_multiplier": 0.0,
            "symbol": symbol,
            "regime": regime_str,
            "reason": "non-finite quality input",
        }
    (
        rsi_1h,
        atr_pct,
        vol_surge,
        body_ratio,
        macd_hist,
        change_pct,
        fear_greed,
        price,
    ) = parsed_inputs
    score = 0.0

    if 45 <= rsi_1h <= 65:
        score += 20
    elif 35 <= rsi_1h < 45:
        score += 14
    elif 65 < rsi_1h <= 75:
        score += 10

    if vol_surge >= 3.0:
        score += 25
    elif vol_surge >= 2.0:
        score += 18
    elif vol_surge >= 1.5:
        score += 12
    elif vol_surge >= 1.2:
        score += 6

    if body_ratio >= 0.7:
        score += 15
    elif body_ratio >= 0.5:
        score += 10
    elif body_ratio >= 0.3:
        score += 5

    if macd_hist > 0 and price > 0:
        macd_pct = (macd_hist / price) * 100.0
        if macd_pct >= 0.5:
            score += 15
        elif macd_pct >= 0.2:
            score += 10
        elif macd_pct >= 0.05:
            score += 5
    elif macd_hist > 0:
        score += min(15.0, macd_hist * 1000.0)

    if regime_str == MarketRegime.BULL.value:
        score += 15
    elif regime_str == MarketRegime.NEUTRAL.value:
        score += 8
    elif regime_str == MarketRegime.BEAR.value:
        score -= 10

    # F&G context
    if 30 <= fear_greed <= 60:
        score += 3
    elif fear_greed > 80:
        score -= 5

    # Chase penalty
    if change_pct > 20:
        score -= 8
    elif change_pct > 12:
        score -= 3

    try:
        from core.database import get_symbol_winrates
        wr_map  = get_symbol_winrates(bot_name, [symbol], days=30)
        hist_wr = wr_map.get(symbol, 0.5)
        score  += int(hist_wr * 10)
    except Exception:
        score += 5

    score = max(0.0, min(100.0, score))
    if score >= 60:
        verdict, size_mult = "PASS", 1.0
    elif score >= 35:
        verdict, size_mult = "WARN", 0.6
    else:
        verdict, size_mult = "SKIP", 0.0

    return {
        "score": round(score, 1), "verdict": verdict,
        "size_multiplier": size_mult, "symbol": symbol, "regime": regime_str,
    }


def _alert_kill_switch(bot_name: str, reason: str,
                       telegram_enabled: bool = False) -> None:
    """Cross-process alert when a HARD kill condition trips.

    Bots run as SEPARATE processes, so the in-process event bus cannot reach
    the launcher UI. The channels that DO cross the process boundary are
    Telegram (sent directly here, non-blocking) and the shared log file (the
    launcher's logging panel tails it  every caller already log_event(WARN)s
    the same reason, which is what drives the UI).

    By design (Alert + manual) we deliberately do NOT auto-flatten open
    positions  dumping into a crashing/thin book would only deepen the loss.
    We alert; the human decides. Each hard-kill branch sets the kill-switch
    cache BEFORE its return, and the cached fast-path returns earlier without
    re-entering the branch, so this fires once per kill window (no spam).
    """
    if telegram_enabled:
        try:
            from config.telegram_config import TELEGRAM_TOKEN, TELEGRAM_CHAT_ID
            from core.logger import send_telegram
            send_telegram(
                TELEGRAM_TOKEN, TELEGRAM_CHAT_ID,
                f" [{bot_name}] KILL-SWITCH\n{reason}\n"
                f"New entries are PAUSED. Open positions are still managed by their "
                f"own stops  review and CLOSE MANUALLY if you want out of the move."
            )
        except Exception:
            pass
    try:
        from core.event_bus import get_bus
        get_bus().emit("KILL_SWITCH_TRIPPED",
                       {"bot_name": bot_name, "reason": reason})
    except Exception:
        pass


def _cache_entry_telemetry_pause(
    bot_name: str,
    now: float,
    reason: str,
) -> tuple[bool, str]:
    """Pause new entries briefly when a kill-switch input is unavailable."""
    with _KILL_SWITCH_LOCK:
        cached = _KILL_SWITCH_CACHE.get(bot_name)
        try:
            cached_until = float(cached.get("until", 0.0)) if cached else 0.0
            cached_reason = str(cached.get("reason") or "") if cached else ""
        except (AttributeError, TypeError, ValueError, OverflowError):
            cached_until = 0.0
            cached_reason = ""
        if cached_until > now and cached_reason:
            return True, cached_reason
        _KILL_SWITCH_CACHE[bot_name] = {
            "until": now + 60.0,
            "reason": reason,
        }
    try:
        log_event(
            f"[{bot_name}] {reason} - pausing entries 60s",
            "WARN",
        )
    except Exception:
        pass
    return True, reason


def _read_kill_switch_telemetry(statement, parameters, *, deadline, one=False):
    from core.database import _idle_tight_connection, _read_risk_telemetry, get_connection

    connection = (get_connection() if deadline is None else
                  _idle_tight_connection(deadline=deadline, operation="kill-switch telemetry read"))
    return _read_risk_telemetry(connection, statement, parameters, deadline=deadline, one=one)


def check_kill_switches(bot_name: str, exchange=None,
                        simulation: bool = True, *, btc_deadline_monotonic: float | None = None) -> tuple:
    now = _time.monotonic()
    with _KILL_SWITCH_LOCK:
        cached = _KILL_SWITCH_CACHE.get(bot_name)
        if cached and cached["until"] > now:
            return True, cached["reason"]
    try:
        # Streak counting must INCLUDE partials: any winning trade (full OR
        # partial) breaks the streak. A +$0.50 Partial-TP between two -$2
        # Stop-Losses means the run is a mixed run, not 2-in-a-row losses.
        # (get_recent_trades' public default filters is_partial=0, which would
        # hide a partial-TP between two SLs, so we query the raw events here.)
        try:
            from core.clock import now_utc as _now_utc
            streak_now = _now_utc().replace(tzinfo=None)
        except Exception:
            streak_now = datetime.now(timezone.utc).replace(tzinfo=None)
        streak_cutoff = streak_now - timedelta(hours=4)
        # Pull ALL recent trade events (including partials) ordered newest first.
        # The four-hour wall-clock window makes the pause self-expiring: once
        # the triggering run ages out it cannot immediately pause the bot again.
        # Exclude manual closes before applying the bounded event cap.  If the
        # cap were applied first, a burst of manual closes could hide an older
        # but still-current five-loss streak from the entry kill-switch.
        # SIM/LIVE is namespaced like every other read.
        sql_rows = _read_kill_switch_telemetry("""
            SELECT reason, is_win, profit_usdt, sell_time
            FROM trades
            WHERE bot_name = ? AND sell_time >= ? AND sell_time <= ?
              AND LOWER(COALESCE(reason, '')) NOT LIKE '%manual%'
            ORDER BY sell_time DESC, id DESC
            LIMIT 50
        """, (
            metrics_bot_name_for_mode(bot_name, simulation),
            streak_cutoff.strftime("%Y-%m-%d %H:%M:%S"),
            streak_now.strftime("%Y-%m-%d %H:%M:%S"),
        ), deadline=btc_deadline_monotonic)
        recent_all = [dict(r) for r in sql_rows] if sql_rows else []
        streak = 0
        newest_loss_time = None
        for t in recent_all:
            # Classify by the NUMERIC outcome, not a reason-string prefix: a
            # trade is a loss only when it actually lost money (so losing
            # "Trailing-Stop"/"Break-Even Stop" closes still count). Manual
            # closes are excluded; any non-loss (real win OR partial-TP win)
            # breaks the streak.
            reason = str(t.get("reason") or "").lower()
            if "manual" in reason:
                continue
            profit = _finite_float_or_none(t.get("profit_usdt"))
            if profit is None:
                if (
                    t.get("is_win") == 1
                    and not isinstance(t.get("is_win"), bool)
                ):
                    break
                if t.get("is_win") != 0 or isinstance(t.get("is_win"), bool):
                    break
                continue
            is_loss = (
                t.get("is_win") == 0
                and not isinstance(t.get("is_win"), bool)
                and profit < 0
            )
            if not is_loss:
                break
            if newest_loss_time is None:
                try:
                    newest_loss_time = datetime.strptime(
                        str(t.get("sell_time")), "%Y-%m-%d %H:%M:%S"
                    )
                except (TypeError, ValueError):
                    newest_loss_time = streak_now
            streak += 1
        if streak >= 5:
            reason = f"STOP: Kill-Switch: {streak} consecutive losing closes"
            remaining = max(
                0.0,
                ((newest_loss_time or streak_now) + timedelta(hours=4)
                 - streak_now).total_seconds(),
            )
            if remaining <= 0.0:
                return False, "OK"
            with _KILL_SWITCH_LOCK:
                _KILL_SWITCH_CACHE[bot_name] = {
                    "until": now + remaining,
                    "reason": reason,
                }
            log_event(
                f"[{bot_name}] {reason}  pausing "
                f"{remaining / 3600:.1f} hours",
                "WARN",
            )
            _alert_kill_switch(
                bot_name, reason, telegram_enabled=not simulation)
            return True, reason
    except Exception:
        if btc_deadline_monotonic is not None and _time.monotonic() >= btc_deadline_monotonic:
            return True, "Kill-switch telemetry scan deadline expired"
        return _cache_entry_telemetry_pause(
            bot_name,
            now,
            "STOP: Kill-Switch: loss-streak telemetry unavailable",
        )

    try:
        # Read the window with the SAME exchange-anchored clock the rows were
        # written with (core.database writes called_at via core.clock).
        try:
            from core.clock import now_utc as _now_utc
            _win_now = _now_utc().replace(tzinfo=None)
        except Exception:
            _win_now = datetime.now(timezone.utc).replace(tzinfo=None)
        one_hour_ago = (_win_now - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
        latest_recent = (
            _win_now
            + timedelta(
                seconds=C.API_LEDGER_CLOCK_ROLLBACK_TOLERANCE_SECONDS
            )
        ).strftime("%Y-%m-%d %H:%M:%S")
        row = _read_kill_switch_telemetry("""
            SELECT COUNT(*) AS total,
                   SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END) AS errors
            FROM api_rate_global
            WHERE called_at >= ? AND called_at <= ? AND ok IN (0, 1)
        """, (one_hour_ago, latest_recent), deadline=btc_deadline_monotonic, one=True)
        if row and row[0] and row[0] > 10:
            err_rate = (row[1] or 0) / row[0]
            # Threshold read from constants.py (editable in one place).
            if err_rate > C.API_ERROR_RATE_THRESHOLD:
                reason = f"STOP: Kill-Switch: API error rate {err_rate:.0%} last hour"
                with _KILL_SWITCH_LOCK:
                    _KILL_SWITCH_CACHE[bot_name] = {"until": now + 1800, "reason": reason}
                log_event(f"[{bot_name}] {reason}  pausing 30 min", "WARN")
                _alert_kill_switch(
                    bot_name, reason, telegram_enabled=not simulation)
                return True, reason
    except Exception:
        if btc_deadline_monotonic is not None and _time.monotonic() >= btc_deadline_monotonic:
            return True, "Kill-switch telemetry scan deadline expired"
        return _cache_entry_telemetry_pause(
            bot_name,
            now,
            "STOP: Kill-Switch: API risk telemetry unavailable",
        )

    if exchange is not None:
        try:
            from trading.market_filters import get_btc_change, BTCPriceUnavailable, MarketRegimeDeadlineExpired
            btc_options = {} if btc_deadline_monotonic is None else {"deadline_monotonic": btc_deadline_monotonic}
            try:
                btc_4h = _finite_float_or_none(
                    get_btc_change(
                        exchange,
                        hours=4,
                        raise_on_failure=True,
                        closed_only=True,
                        **btc_options,
                    )
                )
                if btc_4h is None:
                    raise ValueError("invalid BTC risk telemetry")
            except MarketRegimeDeadlineExpired:
                if btc_deadline_monotonic is None:
                    raise
                return True, "BTC risk scan deadline expired"
            except BTCPriceUnavailable:
                reason = "STOP: Kill-Switch: BTC price unavailable  fail-closed"
                with _KILL_SWITCH_LOCK:
                    _KILL_SWITCH_CACHE[bot_name] = {"until": now + 600, "reason": reason}
                log_event(f"[{bot_name}] {reason}  pausing 10 min", "WARN")
                _alert_kill_switch(
                    bot_name, reason, telegram_enabled=not simulation)
                return True, reason
            if btc_4h <= -8.0:
                reason = f"STOP: Kill-Switch: BTC crashed {btc_4h:.1f}% in 4h"
                with _KILL_SWITCH_LOCK:
                    _KILL_SWITCH_CACHE[bot_name] = {"until": now + 7200, "reason": reason}
                log_event(f"[{bot_name}] {reason}  pausing 2 hours", "WARN")
                _alert_kill_switch(
                    bot_name, reason, telegram_enabled=not simulation)
                return True, reason
        except Exception:
            return _cache_entry_telemetry_pause(
                bot_name,
                now,
                "STOP: Kill-Switch: BTC risk telemetry unavailable",
            )

    return False, "OK"


def clear_kill_switch(bot_name: str) -> None:
    with _KILL_SWITCH_LOCK:
        _KILL_SWITCH_CACHE.pop(bot_name, None)
    log_event(f"[{bot_name}] Kill-switch manually cleared", "INFO")
