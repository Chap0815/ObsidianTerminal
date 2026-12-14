"""Access the optional FUTURES market observer without importing it on a trade path."""

from contextvars import ContextVar
import sys


_SCAN = ContextVar("original_futures_market_scan_data", default=None)
_TASK = ContextVar("original_futures_market_pool_data", default=None)
_TICKER_TASK = ContextVar("original_futures_market_ticker_data", default=None)
_CAPTURE_MODULE = "trading.original_futures_market_capture"
_capture_owner = None


class OriginalFuturesOhlcvDeadlineExpired(TimeoutError):
    """The original screener's scan expired before this OHLCV call."""


class OriginalFuturesSpreadBookDeadlineExpired(TimeoutError):
    """The FUTURES entry spread fallback expired before order-book dispatch."""


def _register_futures_market_capture(owner):
    global _capture_owner
    if owner is None or owner is not sys.modules.get(_CAPTURE_MODULE) or (
        _capture_owner is not None and owner is not _capture_owner
    ):
        raise RuntimeError("original FUTURES market observer owner changed")
    _capture_owner = owner


def active_futures_market_capture():
    if _SCAN.get() is None and _TASK.get() is None and _TICKER_TASK.get() is None:
        return None
    capture = sys.modules.get(_CAPTURE_MODULE)
    if (capture is None or capture is not _capture_owner
            or getattr(capture, "_SCAN", None) is not _SCAN
            or getattr(capture, "_TASK", None) is not _TASK
            or getattr(capture, "_TICKER_TASK", None) is not _TICKER_TASK):
        raise RuntimeError("active original FUTURES market observer is unavailable")
    return capture
