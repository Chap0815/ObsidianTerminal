"""Private short-lived evidence of actual original funding collector returns."""
import inspect
import threading

_LOCAL = threading.local()


def _original_caller(frame):
    from trading.native_training_qualification import _origin
    for module, name in (
            ('trading.futrend_open_funding_source', 'collect_open_private_funding'),
            ('trading.futrend_open_funding_legacy', 'collect_open_legacy_funding')):
        function, binding = _origin(module, name)
        if (frame.f_code is function.__code__ and frame.f_globals is function.__globals__
                and binding.matches(function)):
            return function, binding
    raise ValueError('actual source-bound OPEN collector required')


def begin_original_collector():
    frame = inspect.currentframe().f_back
    try:
        _LOCAL.evidence = None
        _LOCAL.pre = None
        try:
            function, binding = _original_caller(frame)
        except Exception:
            return
        _LOCAL.pre = (function, binding, id(frame))
    finally:
        del frame


def finish_original_collector(host, symbol, row, snapshot, source_value):
    from trading.position_funding import _raw
    frame = inspect.currentframe().f_back
    try:
        try:
            function, binding = _original_caller(frame)
        except Exception:
            _LOCAL.pre = None
            _LOCAL.evidence = None
            return source_value
        pre = getattr(_LOCAL, 'pre', None)
        _LOCAL.pre = None
        values = frame.f_locals
        if (type(pre) is not tuple or len(pre) != 3 or pre[0] is not function
                or pre[2] != id(frame) or not pre[1].matches(function)
                or not binding.matches(function) or values.get('host') is not host
                or values.get('symbol') != symbol or values.get('row') is not row
                or values.get('snapshot') is not snapshot
                or values.get('source_value') is not source_value):
            _LOCAL.evidence = None
            return source_value
        try:
            raw = _raw(source_value, 8 * 1024 * 1024)
        except (ValueError, TypeError, OverflowError):
            _LOCAL.evidence = None
            return source_value
        _LOCAL.evidence = (host, symbol, row, snapshot, source_value, raw, function, binding)
        return source_value
    finally:
        del frame

def consume_original_collector(host, symbol, row, snapshot, source_value):
    from trading.position_funding import _raw
    evidence = getattr(_LOCAL, 'evidence', None)
    _LOCAL.evidence = None
    if (type(evidence) is not tuple or len(evidence) != 8
            or evidence[0] is not host or evidence[1] != symbol
            or evidence[2] is not row or evidence[3] is not snapshot
            or evidence[4] is not source_value
            or evidence[5] != _raw(source_value, 8 * 1024 * 1024)
            or not evidence[7].matches(evidence[6])):
        raise ValueError('actual unmodified original collector return unavailable')
    return evidence[6], evidence[7]
