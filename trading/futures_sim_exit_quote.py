"""Quoted costs for a simulated fill against the original exit ticker."""

from datetime import datetime, timezone
import math


_MAX_QUOTE_AGE_MS = 3000
_FIELDS = frozenset(("source", "symbol", "bid", "ask", "fill_price", "venue_ms",
                     "fill_lower_ms", "fill_upper_ms", "receive_age_ms"))


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _valid_values(quote):
    if (type(quote) is not dict or set(quote) != _FIELDS
            or quote["source"] != "mexc_swap_ticker"
            or not all(_number(quote[key]) for key in _FIELDS - {"source", "symbol"})):
        return False
    bid, ask, fill = (quote[key] for key in ("bid", "ask", "fill_price"))
    venue, lower, upper = (quote[key] for key in ("venue_ms", "fill_lower_ms", "fill_upper_ms"))
    return (0 < bid <= ask and fill > 0 and 0 < venue <= lower <= upper
            and upper - venue <= _MAX_QUOTE_AGE_MS and 0 <= quote["receive_age_ms"] <= _MAX_QUOTE_AGE_MS)


def make_futures_sim_exit_quote(symbol, ticker, timing, fill_price):
    """Use the returned ticker and its measured receipt without another exchange call."""
    import time

    from core.clock import availability_time_interval_ms

    if type(ticker) is not dict or ticker.get("symbol") != symbol or type(timing) is not dict:
        return None
    received_at = timing.get("received_at")
    if timing.get("result") is not ticker or not _number(received_at):
        return None
    before = time.monotonic()
    interval = availability_time_interval_ms(deadline_monotonic=before + .005)
    if interval is None:
        return None
    after = time.monotonic()
    if not received_at <= before <= after:
        return None
    lower, upper = interval
    quote = dict(source="mexc_swap_ticker", symbol=symbol, bid=ticker.get("bid"),
                 ask=ticker.get("ask"), venue_ms=ticker.get("timestamp"), fill_price=fill_price,
                 fill_lower_ms=lower, fill_upper_ms=upper, receive_age_ms=(after - received_at) * 1000.0)
    return quote if _valid_values(quote) else None


def project_futures_sim_exit_quote(quote, trade):
    """Check quote and booking scope, then calculate signed SIM reference costs."""
    if (not _valid_values(quote) or quote["symbol"] != f'{trade["symbol"]}/USDT:USDT'
            or quote["fill_price"] != trade["sell_price"]):
        raise ValueError("invalid_futures_sim_exit_quote")
    opened, closed = (datetime.strptime(trade[key], "%Y-%m-%d %H:%M:%S")
                      .replace(tzinfo=timezone.utc).timestamp() * 1000 for key in ("buy_time", "sell_time"))
    if not opened <= quote["venue_ms"] or not quote["fill_lower_ms"] < closed + 1000:
        raise ValueError("invalid_futures_sim_exit_quote_time")
    bid, ask, fill = (quote[key] for key in ("bid", "ask", "fill_price"))
    mid = bid / 2 + ask / 2
    sign, touch = {"LONG": (-1, bid), "SHORT": (1, ask)}[trade["position_type"]]
    costs = dict(spread_bps=(ask - bid) / mid * 10_000,
                 simulated_shortfall_vs_mid_bps=sign * (fill - mid) / mid * 10_000,
                 simulated_shortfall_vs_touch_bps=sign * (fill - touch) / touch * 10_000)
    if not all(_number(value) for value in costs.values()):
        raise ValueError("invalid_futures_sim_exit_quote_cost")
    return {**quote, **costs}
