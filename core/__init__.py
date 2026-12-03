"""Trading-bot classes; path-only imports do not initialize bot backends.

The public SpotBot and FuturesBot exports resolve to their original classes.
"""

from __future__ import annotations

__all__ = ["SpotBot", "FuturesBot"]


def __getattr__(name: str):
    if name == "SpotBot":
        from core.spot_bot import SpotBot as exported
    elif name == "FuturesBot":
        from core.futures_bot import FuturesBot as exported
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = exported
    return exported


def __dir__():
    return sorted(set(globals()) | set(__all__))
