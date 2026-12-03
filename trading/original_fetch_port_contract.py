"""Closed original FUTREND fetch operands, responses and retained event ledger.

This codec executes no targets and grants no persistence, source or account
authority. Native modules are looked up only when already loaded.
"""
from __future__ import annotations

import inspect
import math
import re
import sys
import threading
from types import FunctionType, MethodType, ModuleType


FETCH_KIND = 'original_fetch_port_event_v1'
FETCH_SERVICE = 'host.fetch_closes'
FETCH_SERVICES = frozenset((FETCH_SERVICE, 'host._timeframe',
    'service.try_consume_api_call', 'service.record_api_error',
    'exchange.fetch_ohlcv', 'service.now_ms'))
MAX_FETCH_RECORDS = 10_000
_FULL = re.compile(r'[A-Z0-9]{1,24}/USDT:USDT\Z')
_ENDPOINT = 'futrend_fetch_ohlcv'
_TIMEFRAMES = ('1h', '4h', '1d')
_MAX_NEED = 10_000


def _freeze(value):
    from trading.original_service_port_contract import _freeze as freeze
    return freeze(value)


def _shape(value, fields):
    if (type(value) is not dict or len(value) != len(fields)
            or any(type(key) is not str for key in value) or set(value) != set(fields)):
        raise ValueError('invalid original fetch shape')


def _service(service):
    if type(service) is not str or service not in FETCH_SERVICES:
        raise ValueError('unsupported original fetch service')


def _symbol(value):
    if type(value) is not str or len(value) > 34 or _FULL.fullmatch(value) is None:
        raise ValueError('invalid original fetch symbol')


def _need(value):
    if type(value) is not int or not 1 <= value <= _MAX_NEED:
        raise ValueError('invalid original fetch bars needed')


def _marker(value, label):
    _shape(value, {'reference'})
    if type(value['reference']) is not str or value['reference'] != label:
        raise ValueError('invalid original fetch reference role')


def _invocation_operands(binding):
    binding = _freeze(binding)
    if (type(binding) is not dict or binding.get('caller_kind') != 'private_fetch_closes'
            or type(binding.get('caller_facts')) is not dict):
        raise ValueError('original fetch needs its original invocation operands')
    facts = binding['caller_facts']
    _shape(facts, {'symbol', 'need'})
    _symbol(facts['symbol'])
    _need(facts['need'])
    symbols = binding.get('symbols')
    if (type(symbols) is not list or len(symbols) != 1
            or type(symbols[0]) is not str or symbols[0] != facts['symbol']):
        raise ValueError('original fetch invocation roster differs from its operands')
    return facts['symbol'], facts['need']


def _wire_operands(service, args, kwargs, bound=None):
    _service(service)
    if type(args) is not list or type(kwargs) is not dict:
        raise ValueError('original fetch needs wire list and keyword mapping')
    if service == FETCH_SERVICE:
        if len(args) != 4 or kwargs:
            raise ValueError('invalid original fetch root call')
        _marker(args[0], 'host')
        _marker(args[1], 'flow_services')
        _symbol(args[2])
        _need(args[3])
        if bound is not None and (args[2], args[3]) != bound:
            raise ValueError('original fetch root differs from its invocation')
    elif service in ('host._timeframe', 'service.now_ms'):
        if args or kwargs:
            raise ValueError('original fetch leaf takes no operands')
    elif service == 'service.try_consume_api_call':
        if len(args) != 1 or args[0] != _ENDPOINT:
            raise ValueError('invalid original fetch budget endpoint')
        _shape(kwargs, {'return_reservation'})
        if kwargs['return_reservation'] is not True:
            raise ValueError('original fetch requires its native reservation return')
    elif service == 'service.record_api_error':
        if len(args) != 2 or args[0] != _ENDPOINT or kwargs:
            raise ValueError('invalid original fetch API-error operands')
        from trading.original_service_dto import validate_service_argument
        validate_service_argument(args[1], kind='api_call_reservation')
    elif service == 'exchange.fetch_ohlcv':
        if len(args) != 2:
            raise ValueError('invalid original exchange fetch call')
        _shape(kwargs, {'limit'})
        _symbol(args[0])
        if type(args[1]) is not str or args[1] not in _TIMEFRAMES:
            raise ValueError('invalid original fetch timeframe')
        if type(kwargs['limit']) is not int or not 3 <= kwargs['limit'] <= _MAX_NEED + 2:
            raise ValueError('invalid original fetch limit')
        if bound is not None and (args[0] != bound[0] or kwargs['limit'] != bound[1] + 2):
            raise ValueError('original exchange fetch differs from its invocation')


def validate_fetch_operands(service, args, kwargs, invocation_binding):
    """Bind wire operands to the unmodified invocation, returning no generation.

    The enclosing event contract additionally validates the full invocation
    shape, loaded-caller identity, digest, process and scope binding.
    """
    bound = _invocation_operands(invocation_binding)
    frozen = _freeze({'args': args, 'kwargs': kwargs})
    _wire_operands(service, frozen['args'], frozen['kwargs'], bound)
    return None


def _loaded_namespace(module_name):
    module = sys.modules.get(module_name)
    if type(module) is not ModuleType:
        raise ValueError('original fetch defining module is not loaded')
    return module.__dict__


def _flow_services(value):
    namespace = _loaded_namespace('core.trend_futures_bot')
    klass = namespace.get('_RuntimeFutrendFlowServices')
    if type(klass) is not type or type(value) is not klass:
        raise ValueError('original fetch requires its exact native flow services')


def _bound_target(owner, function, name):
    if type(function) is not MethodType or function.__self__ is not owner:
        return False
    original = inspect.getattr_static(owner, name, None)
    if type(original) is MethodType:
        return original.__self__ is owner and original.__func__ is function.__func__
    return type(original) is FunctionType and original is function.__func__


def _exchange_target(exchange, function):
    # The real runtime wrapper resolves a native method on its CURRENT thread's
    # clone before entering the observer. Never resolve it again here: doing so
    # could create a clone or change the request's native target.
    module = sys.modules.get('bot_utils.thread_exchange')
    klass = module.__dict__.get('ThreadLocalExchange') if type(module) is ModuleType else None
    if type(klass) is not type or type(exchange) is not klass:
        return _bound_target(exchange, function, 'fetch_ohlcv')
    tls = inspect.getattr_static(exchange, '_tls', None)
    generation = inspect.getattr_static(exchange, '_clone_generation', None)
    if (type(tls) is not threading.local or type(generation) is not int
            or generation < 0 or inspect.getattr_static(exchange, '_closed', None) is not False):
        return False
    # Exact threading.local lookup reads only this thread's existing dictionary;
    # it cannot invoke ThreadLocalExchange.__getattr__ or _get_clone.
    local = threading.local.__getattribute__(tls, '__dict__')
    clone = local.get('clone')
    local_generation = local.get('clone_generation')
    if (clone is None or type(local_generation) is not int
            or local_generation != generation
            or not _bound_target(clone, function, 'fetch_ohlcv')):
        return False
    return (inspect.getattr_static(exchange, '_closed', None) is False
            and inspect.getattr_static(exchange, '_clone_generation', None) == generation
            and local.get('clone') is clone and local.get('clone_generation') == generation)


def validate_fetch_target(owner, service, function):
    """Check a fixed native target without invoking a descriptor or callback."""
    _service(service)
    if owner is None:
        raise ValueError('original fetch requires its native owner')
    if service == 'host._timeframe':
        if not _bound_target(owner, function, '_timeframe'):
            raise ValueError('original fetch timeframe target belongs to another owner')
        return None
    if service == 'exchange.fetch_ohlcv':
        exchange = inspect.getattr_static(owner, 'ex', None)
        if exchange is None or not _exchange_target(exchange, function):
            raise ValueError('original exchange fetch target belongs to another exchange')
        return None
    module, name = {
        FETCH_SERVICE: ('trading.futrend_flow_helpers', 'fetch_futrend_closes'),
        'service.try_consume_api_call': ('bot_utils.api_budget', 'try_consume_api_call'),
        'service.record_api_error': ('bot_utils.api_budget', 'record_api_error'),
        'service.now_ms': ('core.clock', 'now_ms'),
    }[service]
    namespace = _loaded_namespace(module)
    if (type(function) is not FunctionType or function is not namespace.get(name)
            or function.__globals__ is not namespace or type(function.__module__) is not str
            or function.__module__ != module or function.__qualname__ != name):
        raise ValueError('original fetch target differs from its loaded native function')
    return None


def encode_fetch_operands(owner, service, args, kwargs):
    """Replace only the explicitly identified original references/DTO slot."""
    _service(service)
    if owner is None or type(args) not in (tuple, list) or type(kwargs) is not dict:
        raise ValueError('invalid original fetch native operands')
    values, options = list(args), dict(kwargs)
    if service == FETCH_SERVICE:
        if len(values) != 4 or values[0] is not owner:
            raise ValueError('original fetch cannot borrow another host')
        _flow_services(values[1])
        values[0], values[1] = {'reference': 'host'}, {'reference': 'flow_services'}
    elif service == 'service.record_api_error':
        if len(values) != 2:
            raise ValueError('invalid original fetch API-error call')
        from trading.original_service_dto import encode_service_argument
        converted = encode_service_argument(values[1])
        if converted is NotImplemented:
            raise ValueError('original fetch API error requires its known reservation DTO')
        values[1] = converted
    frozen = _freeze({'args': values, 'kwargs': options})
    _wire_operands(service, frozen['args'], frozen['kwargs'])
    return frozen['args'], frozen['kwargs'], None


def validate_fetch_response(service, packet):
    """Validate a response without reconstructing a native object or a fill."""
    _service(service)
    packet = _freeze(packet)
    if service == 'service.try_consume_api_call':
        from trading.original_service_dto import validate_service_response_packet
        return validate_service_response_packet(service, packet, {'return_reservation': True})
    _shape(packet, {'type', 'value'})
    if type(packet['type']) is not str or packet['type'] != 'value':
        raise ValueError('invalid original fetch response packet')
    value = packet['value']
    if service == FETCH_SERVICE:
        if value is not None and (type(value) is not list or len(value) < 2
                or any(type(number) is not float or not math.isfinite(number) or number <= 0
                       for number in value)):
            raise ValueError('original fetch must return None or its parsed positive float closes')
    elif service == 'host._timeframe':
        if type(value) is not str or value not in _TIMEFRAMES:
            raise ValueError('invalid original native timeframe return')
    elif service == 'service.record_api_error':
        if value is not None:
            raise ValueError('original API-error recorder must return None')
    elif service == 'service.now_ms':
        if (type(value) not in (int, float) or not 0 <= value < 2**63
                or not math.isfinite(value)):
            raise ValueError('original clock must return its exact finite native milliseconds')
    # exchange.fetch_ohlcv deliberately retains ANY bounded plain JSON value.
    return packet


def encode_fetch_response(service, value):
    _service(service)
    if service == 'service.try_consume_api_call':
        from trading.original_service_dto import encode_service_response
        packet = encode_service_response(service, value)
    else:
        packet = {'type': 'value', 'value': value}
    return validate_fetch_response(service, packet)


def _hex(value, length):
    return (type(value) is str and len(value) == length
            and all(char in '0123456789abcdef' for char in value))


def validate_fetch_records(event):
    """Validate only ledger shape; graph completeness is a reader obligation."""
    event = _freeze(event)
    if (type(event) is not dict or type(event.get('schema_version')) is not int
            or event['schema_version'] != 4 or event.get('kind') != FETCH_KIND
            or event.get('phase') not in ('request', 'completion')
            or type(event.get('request')) is not dict):
        raise ValueError('invalid original fetch event ledger')
    service = event['request'].get('service')
    _service(service)
    records = event.get('fetch_records')
    if type(records) is not list or len(records) > MAX_FETCH_RECORDS:
        raise ValueError('original fetch event ledger exceeds its record budget')
    if event['phase'] != 'completion' or service != FETCH_SERVICE:
        if records:
            raise ValueError('only original root-fetch completion can declare observed events')
        return None
    if not _hex(event.get('record_id'), 32) or not _hex(event.get('request_event_id'), 32):
        raise ValueError('invalid original fetch root identity')
    identities = {event['record_id'], event['request_event_id']}
    for record in records:
        _shape(record, {'record_id', 'record_sha256', 'queued'})
        if (not _hex(record['record_id'], 32) or record['record_id'] in identities
                or not _hex(record['record_sha256'], 64) or type(record['queued']) is not bool):
            raise ValueError('invalid or repeated original fetch event declaration')
        identities.add(record['record_id'])
    return None
