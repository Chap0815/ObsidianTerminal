"""Closed operands for nine original FUTREND entry service boundaries.

Native references are admitted only at their declared positions. This codec
neither invokes a service/callback nor infers account or persistence authority.
"""
from __future__ import annotations

import inspect
import math
import re
from types import FunctionType, MethodType


ENTRY_PORTS = frozenset('service.' + name for name in (
    'entry_recovery_allows_live_open', 'is_claimed_by_other', 'is_blacklisted',
    'claim_symbol_for_entry', 'evaluate_entry_admission',
    'portfolio_limits_from_config', 'safe_fetch_balance_usdt',
    'try_consume_api_call', 'record_api_error'))
_BASE = re.compile(r'[A-Z0-9]{1,24}\Z')
_FULL = re.compile(r'[A-Z0-9]{1,24}/USDT:USDT\Z')
_ENDPOINTS = frozenset(('futrend_shadow_fetch_order_book', 'futrend_entry_fetch_order',
    'futrend_entry_position_identity'))
_FEATURES = frozenset(('score', 'spread_bps', 'funding_rate_pct', 'trend_votes', 'realized_vol'))
_MODES = frozenset(('disabled', 'shadow', 'enforce'))


def _freeze(value):
    # Lazy to keep this module importable while the parent event contract uses
    # its operand validators. The shared bounded JSON codec has no native scan.
    from trading.original_service_port_contract import _freeze as freeze
    return freeze(value)


def _shape(args, kwargs, length, keys):
    if len(args) != length or set(kwargs) != keys:
        raise ValueError('invalid original entry port operand shape')


def _text(value, pattern):
    return type(value) is str and pattern.fullmatch(value) is not None


def _number(value, *, positive=False):
    try:
        return (type(value) in (int, float) and math.isfinite(value)
                and (value > 0 if positive else value >= 0))
    except OverflowError:
        return False


def _generation(value):
    if (type(value) is not str or not 0 < len(value) <= 256 or value != value.strip()
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
        raise ValueError('invalid original entry port generation')
    return value


def _marker(value, key, label):
    return type(value) is dict and value == {key: label}


def _bound_owner_callable(owner, value, name):
    if type(value) is not MethodType or value.__self__ is not owner:
        return False
    actual = inspect.getattr_static(owner, name, None)
    if type(actual) is MethodType:
        return actual.__self__ is owner and value.__func__ is actual.__func__
    return type(actual) is FunctionType and value.__func__ is actual


def _owner_exchange(owner, value):
    actual = inspect.getattr_static(owner, 'ex', None)
    return actual is not None and value is actual


def validate_entry_port_operands(service, args, kwargs):
    """Validate bounded wire operands without resolving any native objects."""
    if type(service) is not str or service not in ENTRY_PORTS:
        raise ValueError('unsupported original entry port')
    frozen = _freeze({'args': args, 'kwargs': kwargs})
    args, kwargs = frozen['args'], frozen['kwargs']
    if type(args) is not list or type(kwargs) is not dict:
        raise ValueError('original entry port needs wire list and mapping')
    generation = None
    if service == 'service.entry_recovery_allows_live_open':
        _shape(args, kwargs, 1, set())
        if not _marker(args[0], 'reference', 'host'):
            raise ValueError('original recovery requires its host reference')
    elif service == 'service.is_claimed_by_other':
        _shape(args, kwargs, 2, {'is_futures'})
        if not _text(args[0], _FULL) or args[1] != 'FUTREND' or kwargs['is_futures'] is not True:
            raise ValueError('invalid original entry claim guard')
    elif service == 'service.is_blacklisted':
        _shape(args, kwargs, 2, set())
        if not _text(args[0], _BASE) or args[1] != 'FUTREND':
            raise ValueError('invalid original entry blacklist guard')
    elif service == 'service.claim_symbol_for_entry':
        _shape(args, kwargs, 3, {'intent_id', 'notional_usdt', 'mode', 'reservation_ceiling_usdt'})
        ceiling = kwargs['reservation_ceiling_usdt']
        if (args[0] != 'FUTREND' or not _text(args[1], _FULL) or args[2] != 'LONG'
                or kwargs['mode'] != 'LIVE' or not _number(kwargs['notional_usdt'], positive=True)
                or (ceiling is not None and not _number(ceiling))):
            raise ValueError('invalid original entry claim operands')
        generation = _generation(kwargs['intent_id'])
    elif service == 'service.portfolio_limits_from_config':
        _shape(args, kwargs, 1, set())
        if not _marker(args[0], 'callback', 'host.C'):
            raise ValueError('original portfolio limits require the owner config reader')
    elif service == 'service.evaluate_entry_admission':
        _shape(args, kwargs, 0, {'exchange', 'intent_id', 'bot_name', 'symbol', 'side',
            'requested_notional', 'portfolio_mode', 'expectancy_mode', 'features', 'limits'})
        if (not _marker(kwargs['exchange'], 'reference', 'exchange')
                or kwargs['bot_name'] != 'FUTREND' or not _text(kwargs['symbol'], _FULL)
                or kwargs['side'] != 'LONG' or not _number(kwargs['requested_notional'], positive=True)
                or type(kwargs['portfolio_mode']) is not str or kwargs['portfolio_mode'] not in _MODES
                or type(kwargs['expectancy_mode']) is not str or kwargs['expectancy_mode'] not in _MODES
                or type(kwargs['features']) is not dict or set(kwargs['features']) != _FEATURES):
            raise ValueError('invalid original entry admission operands')
        from trading.original_service_dto import validate_service_argument
        validate_service_argument(kwargs['limits'], kind='portfolio_limits')
        generation = _generation(kwargs['intent_id'])
    elif service == 'service.safe_fetch_balance_usdt':
        _shape(args, kwargs, 1, {'error_logger'})
        if (not _marker(args[0], 'reference', 'exchange')
                or not _marker(kwargs['error_logger'], 'callback', 'host._log_error')):
            raise ValueError('original balance requires owner exchange and error logger')
    elif service == 'service.try_consume_api_call':
        if len(args) != 1 or set(kwargs) not in ({'return_reservation'}, {'return_reservation', 'critical'}):
            raise ValueError('invalid original entry budget shape')
        if (type(args[0]) is not str or args[0] not in _ENDPOINTS
                or kwargs['return_reservation'] is not True
                or ('critical' in kwargs and (kwargs['critical'] is not True
                    or args[0] != 'futrend_entry_fetch_order'))):
            raise ValueError('invalid original entry budget operands')
    elif service == 'service.record_api_error':
        _shape(args, kwargs, 2, set())
        if type(args[0]) is not str or args[0] not in _ENDPOINTS:
            raise ValueError('invalid original entry API error endpoint')
        from trading.original_service_dto import validate_service_argument
        validate_service_argument(args[1], kind='api_call_reservation')
    return generation


def encode_entry_port_operands(owner, service, args, kwargs):
    """Freeze original operands; replace only explicit, identity-checked refs."""
    if type(service) is not str or service not in ENTRY_PORTS:
        raise ValueError('unsupported original entry port')
    if type(args) not in (tuple, list) or type(kwargs) is not dict:
        raise ValueError('invalid original entry native operands')
    values, options = list(args), dict(kwargs)
    if service == 'service.entry_recovery_allows_live_open':
        if len(values) != 1 or values[0] is not owner:
            raise ValueError('original recovery cannot borrow another host')
        values[0] = {'reference': 'host'}
    elif service == 'service.portfolio_limits_from_config':
        if len(values) != 1 or not _bound_owner_callable(owner, values[0], 'C'):
            raise ValueError('original limits cannot borrow another config reader')
        values[0] = {'callback': 'host.C'}
    elif service == 'service.safe_fetch_balance_usdt':
        if (len(values) != 1 or not _owner_exchange(owner, values[0])
                or not _bound_owner_callable(owner, options.get('error_logger'), '_log_error')):
            raise ValueError('original balance cannot borrow another exchange or logger')
        values[0] = {'reference': 'exchange'}
        options['error_logger'] = {'callback': 'host._log_error'}
    elif service == 'service.evaluate_entry_admission':
        if 'exchange' not in options or not _owner_exchange(owner, options['exchange']):
            raise ValueError('original admission cannot borrow another exchange')
        options['exchange'] = {'reference': 'exchange'}
        from trading.original_service_dto import encode_service_argument
        converted = encode_service_argument(options.get('limits'))
        if converted is NotImplemented:
            raise ValueError('original admission needs its known native limits DTO')
        options['limits'] = converted
    elif service == 'service.record_api_error':
        if len(values) != 2:
            raise ValueError('invalid original API error native operands')
        from trading.original_service_dto import encode_service_argument
        converted = encode_service_argument(values[1])
        if converted is NotImplemented:
            raise ValueError('original API error needs its known native reservation DTO')
        values[1] = converted
    frozen = _freeze({'args': values, 'kwargs': options})
    generation = validate_entry_port_operands(service, frozen['args'], frozen['kwargs'])
    return frozen['args'], frozen['kwargs'], generation
