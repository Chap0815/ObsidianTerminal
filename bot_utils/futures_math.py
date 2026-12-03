"""Compatibility exports; canonical I/O-free mathematics live in trading.futures_math."""
from __future__ import annotations

from trading.futures_math import (
    math as math,
    Tuple as Tuple,
    _MAX_NUMERIC_TEXT_CHARS as _MAX_NUMERIC_TEXT_CHARS,
    _finite_float as _finite_float,
    _valid_position_type as _valid_position_type,
    futrend_failed_entry_stop_hit as futrend_failed_entry_stop_hit,
    futrend_pre_activation_giveback_stop_hit as futrend_pre_activation_giveback_stop_hit,
    futrend_post_partial_trailing_distance as futrend_post_partial_trailing_distance,
    calc_liquidation_price as calc_liquidation_price,
    cross_liquidation_price as cross_liquidation_price,
    distance_to_liquidation_pct as distance_to_liquidation_pct,
    liq_buffer_consumed_pct as liq_buffer_consumed_pct,
    calc_unrealized_pnl as calc_unrealized_pnl,
    price_move_pct as price_move_pct,
    is_new_high as is_new_high,
    trailing_stop_hit as trailing_stop_hit,
    breakeven_stop_hit as breakeven_stop_hit,
    funding_oi_filter as funding_oi_filter,
    fee_buffered_breakeven as fee_buffered_breakeven,
)
