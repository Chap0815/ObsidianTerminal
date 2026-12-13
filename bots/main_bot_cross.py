"""
bots/main_bot_cross.py  -  Cross-sectional momentum bot (slim subclass).

Market-neutral: long the strongest K / short the weakest K liquid perps by
lookback return, rebalanced every XSEC_REBALANCE_HOURS, cross-margin, with an
own-momentum crash filter. All logic in core/cross_bot.py + trading/xsec_signal.py.

Status: SIM-first (regime-dependent edge  -  keep paper until proven).
Start:  python -m bots.main_bot_cross
"""
from __future__ import annotations

try:
    from bots._bootstrap import (bot_instance_guard, guard_pre_start,
                                 prepare_entrypoint, require_portalocker)
except ModuleNotFoundError:
    from _bootstrap import (bot_instance_guard, guard_pre_start,
                            prepare_entrypoint, require_portalocker)

prepare_entrypoint(__file__, __name__)

require_portalocker(exit_on_missing=True)

from core.cross_bot import CrossBot  # noqa: E402
from core.paths import LOG_DIR_CROSS  # noqa: E402
from config.exchange_config import get_futures_exchange_connection  # noqa: E402


class CrossMomentumBot(CrossBot):
    # Exchange-agnostic: the connection reads EXCHANGE from .env (MEXC, Bitget,
    # Binance, ...) via EXCHANGE_FACTORY below  -  NOT hardcoded to any venue.
    BOT_NAME = "CROSS"
    BOT_COLOR = "\033[96m"
    LOG_DIR = str(LOG_DIR_CROSS)
    DB_FILE = f"{LOG_DIR}/trades.json"
    COOLDOWN_FILE = f"{LOG_DIR}/cooldown.json"
    BUY_PREFIX = "xmom"
    BACKTEST_NOTE = (
        "Cross-sectional momentum: long top-K / short bottom-K, market-neutral, "
        "cross-margin, own-momentum crash filter. Experimental  -  SIM first."
    )

    DEFAULTS = {
        # -- Cross-sectional strategy --
        "XSEC_LOOKBACK_HOURS":   24,
        "XSEC_REBALANCE_HOURS":  48.0,
        "XSEC_K":                2.0,
        "XSEC_UNIVERSE_SIZE":    30.0,
        "CRASH_FILTER":          1,
        "CRASH_WINDOW":          4,
        "CROSS_NEUTRALITY_TOL_PCT": 15.0,  # trim book if |net|/gross notional > this
        "PER_LEG_DISASTER_STOP": -8.0,
        "CROSS_DISASTER_BLACKLIST_HOURS": 72,
        "MIN_VOLUME":            10_000_000.0,  # liquid perps only
        "XSEC_MAX_SPREAD_PCT":   0.5,    # skip a leg if its book spread is wider
        "BASE_CAPITAL_USDT":     150.0,
        # -- Risk / margin --
        "LEVERAGE":              1.0,
        "MARGIN_MODE":           "cross",
        "MAX_GROSS_EXPOSURE_PCT": 100.0, # cap deployed notional vs equity
        "MAX_DAILY_LOSS":        -50.0,  # account killswitch
        "MONITOR_INTERVAL":      30,
        # -- Keys required by validate_config_or_die / the shared banner --
        "POSITION_SIZE":         10.0,   # equity-based sizing is used; fallback
        "MAX_OPEN_TRADES":       12,
        "INITIAL_STOP_LOSS":     -25.0,
        "ACTIVATION_PROFIT":     0.0,    # n/a (no per-trade TP)  -  banner only
        "TRAILING_DISTANCE":     0.0,    # n/a  -  banner only
        "LIQ_SAFETY_PCT":        20.0,
        "BREAKEVEN_TRIGGER":     0.0,
        "COOLDOWN_AFTER_SL":     0,
        "SCAN_INTERVAL":         300,    # banner only (rebalance uses XSEC_*)
        "SIMULATION":            True,
        "ENTRY_QUALITY_FILTER_ENABLED": True,
        "ENTRY_QUALITY_MIN_SCORE": 75.0,
        "PORTFOLIO_RISK_MODE": "shadow",
        "NET_EXPECTANCY_MODE": "shadow",
        "TIME_DECAY_MODE": "shadow",
        "TIME_DECAY_MAX_AGE_MINUTES": 720,
        "TIME_DECAY_MIN_MFE_PCT": 0.5,
        "TCA_ENABLED": True,
        "TCA_DEPTH_LEVELS": 20,
        "DEPTH_GATE_MODE": "shadow",
    }

    def EXCHANGE_FACTORY(self):
        exchange = get_futures_exchange_connection()
        if self.simulation:
            return exchange
        try:
            from core.pre_start_check import _check_cross_risk_start, has_errors
            from trading.cross_rebalance_evidence import risk_scope
            actual = risk_scope(simulation=False, exchange_id=exchange.id,
                                api_key_identifier=exchange.apiKey)
            # The entrypoint has checked whether recovery is needed. Recheck
            # its durable account binding with the actual client before use.
            if has_errors(_check_cross_risk_start(False, recovery=True, client_scope=actual)):
                raise RuntimeError("CROSS LIVE account changed before reconciliation")
            return exchange
        except Exception:
            exchange.close()
            raise


def run_bot():
    with bot_instance_guard("CROSS"):
        simulation = guard_pre_start("CROSS")
        if type(simulation) is not bool:
            raise SystemExit("CROSS: startup mode was not verified")
        CrossMomentumBot(simulation=simulation).run()


if __name__ == "__main__":
    run_bot()
