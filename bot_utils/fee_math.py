"""Compatibility exports for the shared pure numeric policy."""
from __future__ import annotations

from trading.fee_math import (
    math,
    Any,
    DEFAULT_TAKER_FEE_RATE,
    _MAX_NUMERIC_TEXT_CHARS,
    _finite_number,
    taker_fee_rate,
    safe_proportional_fee,
    safe_funding_scale,
    safe_remaining_funding,
)
