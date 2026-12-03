"""Recorder-independent, original CCXT bindings for regular OPEN funding."""
from types import MethodType


def _bindings(host, worker, operation, target):
    from trading.native_training_qualification import _origin
    from trading.original_close_capture import _position_request_target
    from trading.futrend_cash_sources import _require_idle_thread_database
    from trading.futrend_cash_worker import require_current_worker_request
    if operation not in ('request', 'fetch_funding_history', 'fetch_funding_rate'):
        raise ValueError('unsupported OPEN funding SDK operation')
    require_current_worker_request(host, worker)
    _require_idle_thread_database()
    position_target, position_binding = _origin('trading.original_close_capture', '_position_request_target')
    if position_target is not _position_request_target or not position_binding.matches(position_target):
        raise ValueError('original OPEN funding receiver validator required')
    request, request_binding = _origin('ccxt.base.exchange', 'Exchange.request')
    function, function_binding = ((request, request_binding) if operation == 'request'
        else _origin('ccxt.mexc', 'mexc.' + operation))
    request_method = worker.client.request
    if (type(request_method) is not MethodType or request_method.__self__ is not worker.client
            or request_method.__func__ is not request or not _position_request_target(host, request_method)
            or type(target) is not MethodType or target.__self__ is not worker.client
            or target.__func__ is not function or not request_binding.matches(request)
            or not function_binding.matches(function)):
        raise ValueError('OPEN funding requires original CCXT request and MEXC method')
    return request, request_binding, function, function_binding, position_target, position_binding


def before_native_open_funding(host, worker, operation, target):
    return _bindings(host, worker, operation, target)


def after_native_open_funding(host, worker, operation, target, before):
    if type(before) is not tuple or len(before) != 6:
        raise ValueError('original OPEN SDK pre-binding required')
    after = _bindings(host, worker, operation, target)
    if (after[0] is not before[0] or after[2] is not before[2]
            or after[4] is not before[4] or not before[5].matches(before[4])
            or not before[1].matches(before[0]) or not before[3].matches(before[2])):
        raise ValueError('OPEN funding SDK binding changed during the request')
