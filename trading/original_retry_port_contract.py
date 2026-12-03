"""Closed native OHLCV retry observations, without retry classification replay.

Only the actual FUTREND fetch-closes callback is covered. Native exception
messages, transport internals, backoff decisions and account truth are absent.
"""
from __future__ import annotations

import sys
from types import ModuleType

from trading.original_persistence_receipts import canonical, digest

RETRY_KIND = 'original_retry_port_event_v1'
RETRY_SERVICE = 'service.with_network_retry'
OPERATION_SERVICE = RETRY_SERVICE + '.operation'
RETRY_SERVICES = frozenset((RETRY_SERVICE, OPERATION_SERVICE))
_ERRORS = {'RuntimeError', 'ValueError', 'TransportError', 'TimeoutError',
           'ConnectionError', 'RetryForbiddenError', 'RateLimitExceeded',
           'DDoSProtection', 'NetworkError', 'RequestTimeout', 'ExchangeError',
           'InvalidOrder', 'InsufficientFunds', 'KeyboardInterrupt', 'SystemExit'}


def encode_retry_error(error):
    native = {RuntimeError: 'RuntimeError', ValueError: 'ValueError',
              OSError: 'TransportError', TimeoutError: 'TimeoutError',
              ConnectionError: 'ConnectionError', KeyboardInterrupt: 'KeyboardInterrupt',
              SystemExit: 'SystemExit'}
    tag = native.get(type(error))
    if tag is not None:
        return tag
    for module_name, names in (
        ('bot_utils.network_retry', ('RetryForbiddenError',)),
        ('ccxt.base.errors', ('RateLimitExceeded', 'DDoSProtection', 'NetworkError',
                              'RequestTimeout', 'ExchangeError', 'InvalidOrder',
                              'InsufficientFunds')),
    ):
        module = sys.modules.get(module_name)
        if type(module) is ModuleType:
            for name in names:
                if type(error) is module.__dict__.get(name):
                    return name
    return None


def _shape(value, fields, label):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('invalid native retry ' + label)


def _hex(value, length):
    return (type(value) is str and len(value) == length
            and all(char in '0123456789abcdef' for char in value))


def validate_retry_operands(service, args, kwargs, retry):
    from trading.original_retry_callback_identity import validate_callback_manifest
    _shape(retry, ('role', 'attempt', 'max_attempts'), 'binding')
    if type(retry['max_attempts']) is not int or retry['max_attempts'] != 2:
        raise ValueError('unsupported native retry attempt limit')
    if type(args) is not list or args or type(kwargs) is not dict:
        raise ValueError('native fetch retry requires its original keyword call')
    if service == RETRY_SERVICE:
        if retry['role'] != 'boundary' or retry['attempt'] is not None:
            raise ValueError('invalid native retry boundary role')
        _shape(kwargs, ('operation', 'action_label', 'max_attempts', 'base_delay', 'shutdown_event'), 'operands')
        marker = kwargs['operation']
        _shape(marker, ('callback', 'binding', 'binding_sha256'), 'callback reference')
        manifest = validate_callback_manifest(marker['binding'])
        if marker['callback'] != 'operation' or marker['binding_sha256'] != digest(manifest):
            raise ValueError('native retry callback fingerprint differs')
        # The callback codec binds the exact raw symbol, timeframe and need.
        symbol = manifest['operands']['full_symbol']
        if (kwargs['action_label'] != 'ohlcv ' + symbol
                or type(kwargs['max_attempts']) is not int or kwargs['max_attempts'] != 2
                or type(kwargs['base_delay']) is not float or kwargs['base_delay'] != 0.5
                or kwargs['shutdown_event'] != {'reference': 'shutdown'}):
            raise ValueError('native retry policy differs from fetch-closes')
    elif service == OPERATION_SERVICE:
        if (retry['role'] != 'operation' or type(retry['attempt']) is not int
                or not 1 <= retry['attempt'] <= 2 or kwargs):
            raise ValueError('invalid native operation call')
    else:
        raise ValueError('unsupported native retry service')
    return None


def validate_retry_response(packet):
    from trading.original_service_port_contract import _freeze
    _shape(packet, ('type', 'value'), 'return')
    if packet['type'] != 'value':
        raise ValueError('unsupported native retry response')
    # The callback returns bars or None, preserving the actual native JSON
    # container/number types. Unknown objects are unsupported observations.
    value = packet['value']
    if value is not None and type(value) is not list:
        raise ValueError('native fetch retry must return bars or None')
    _freeze(value)


def encode_retry_response(value):
    packet = {'type': 'value', 'value': value}
    validate_retry_response(packet)
    return packet


def validate_retry_outcome(outcome):
    _shape(outcome, ('status', 'response'), 'outcome')
    status, response = outcome['status'], outcome['response']
    if status == 'returned':
        validate_retry_response(response)
    elif status == 'raised':
        _shape(response, ('type', 'error'), 'exception')
        if response['type'] != 'error' or type(response['error']) is not str or response['error'] not in _ERRORS:
            raise ValueError('unsupported native retry exception')
    elif status not in ('unsupported_return', 'unsupported_error') or response is not None:
        raise ValueError('invalid native retry outcome')


def validate_attempt_records(event):
    records = event['retry_attempt_records']
    count = event['retry_attempt_count']
    if type(count) is not int or not 0 <= count <= 2:
        raise ValueError('invalid actual native callback attempt count')
    if type(records) is not list or len(records) > 2:
        raise ValueError('native retry attempt record budget exceeded')
    if event['phase'] == 'request' or event['retry']['role'] == 'operation':
        if records or count != 0:
            raise ValueError('only retry completion can declare attempts')
        return
    ids = {event['record_id'], event['request_event_id']}
    previous = 0
    for index, record in enumerate(records, 1):
        _shape(record, ('attempt', 'request_event_id', 'request_sha256',
                       'completion_event_id', 'completion_sha256', 'queued'), 'attempt record')
        if (type(record['attempt']) is not int or not previous < record['attempt'] <= count
                or (event['leaf_capture_failures'] == 0 and record['attempt'] != index)
                or not _hex(record['request_event_id'], 32) or record['request_event_id'] in ids
                or not _hex(record['request_sha256'], 64) or type(record['queued']) is not bool):
            raise ValueError('invalid native retry attempt request')
        ids.add(record['request_event_id'])
        previous = record['attempt']
        identity, fingerprint = record['completion_event_id'], record['completion_sha256']
        if identity is None:
            if fingerprint is not None or record['queued'] is not False:
                raise ValueError('missing native callback completion cannot be queued')
        elif not _hex(identity, 32) or identity in ids or not _hex(fingerprint, 64):
            raise ValueError('invalid native retry attempt completion')
        else:
            ids.add(identity)
    control = (event['outcome']['status'] == 'raised'
               and event['outcome']['response']['error'] in {'KeyboardInterrupt', 'SystemExit'})
    if event['leaf_capture_failures'] == 0 and count != len(records):
        raise ValueError('native retry attempt count differs from its complete ledger')
    if not records and event['leaf_capture_failures'] == 0 and not control:
        raise ValueError('native retry completion omits its observed attempts')


def retry_context(invocation_sha256, parent_request_sha256, target_loaded_sha256, retry):
    return digest({'invocation_sha256': invocation_sha256,
                   'parent_request_sha256': parent_request_sha256,
                   'target_loaded_sha256': target_loaded_sha256, 'retry': retry})
