"""Pure post-exit cooldown policy, independent of runtime persistence."""

import math


# Stop-type exit reasons emitted by the spot/futures exit evaluators. A LOSING
# close on ANY of these should arm the post-stop re-entry cooldown  not just a
# hard "Stop-Loss"  otherwise a coin chopping through the trailing/break-even
# stop can be re-bought on the very next scan tick (fee-bleed re-entry spam).
_STOP_EXIT_REASONS = ("Stop-Loss", "Trailing Stop",
                      "Break-Even Stop", "Breakeven-Stop",
                      "Pre-Activation Giveback Stop",
                      "Aged MFE Fallback Stop")


def should_cooldown_after_exit(reason: str, profit_usdt: float) -> bool:
    """True if a closed trade should arm the post-stop re-entry cooldown.

    Gated on OUTCOME, not just the reason string: a liquidation-protection exit
    always cools down; any other protective stop cools down only when it closed
    at a loss. Time-based exits (e.g. "Max Hold Time") never arm it. Shared by
    the spot and futures exit paths so both stay in sync (no per-site drift).
    """
    r = str(reason or "")
    if "Liq" in r:
        return True
    legacy_stop = any(s in r for s in _STOP_EXIT_REASONS)
    if any(label in r for label in ("Failed-Entry Stop", "Disaster stop")) and not legacy_stop:
        # These additional protective exits pause only on a known realized
        # loss. Existing stop-family protection retains priority.
        if isinstance(profit_usdt, bool):
            return False
        try:
            profit = float(profit_usdt)
        except Exception:
            return False
        return math.isfinite(profit) and profit < 0.0
    if not legacy_stop:
        return False
    if isinstance(profit_usdt, bool):
        return True
    try:
        profit = float(profit_usdt)
    except Exception:
        return True
    return not math.isfinite(profit) or profit < 0.0


