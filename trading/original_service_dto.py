"""Explicit native admission DTOs and their existing replay wire forms.

Only already-loaded, exact defining classes are accepted. Importing or using
the wire validators never bootstraps runtime modules or reconstructs a DTO.
"""
from __future__ import annotations

import math
import sys
from types import ModuleType

from trading.futrend_io_contract import encode_response

_ADMISSION = 'service.evaluate_entry_admission'
_LIMITS_SERVICE = 'service.portfolio_limits_from_config'
_BUDGET = 'service.try_consume_api_call'
_LIMITS = {'max_gross_pct', 'max_net_pct', 'min_free_pct', 'max_cluster_pct',
           'max_beta_pct', 'snapshot_max_age_seconds'}
_PORTFOLIO = {'allowed', 'shadow_allowed', 'reasons', 'requested_notional',
              'approved_notional', 'size_multiplier', 'gross_after', 'net_after',
              'reservation_ceiling_usdt'}
_EXPECTANCY = {'allowed', 'shadow_allowed', 'expected_net_bps',
               'probability_positive', 'model_version', 'reason'}
_RESERVATION = {'allowed', 'row_id', 'ledger_endpoint'}


def _freeze(value):
    # Shared strict JSON/resource checks, loaded only when the encoder is used.
    from trading.original_service_port_contract import _freeze as freeze
    return freeze(value)


def _exact(value, module_name, name):
    module = sys.modules.get(module_name)
    return (type(module) is ModuleType
            and type(value) is module.__dict__.get(name))


def _shape(value, fields):
    if type(value) is not dict or set(value) != fields:
        raise ValueError('unsupported service DTO wire shape')


def _bool(value):
    if type(value) is not bool:
        raise ValueError('service DTO flag must be a native bool')


def _finite(value, *, nullable=False):
    if value is None and nullable:
        return
    if type(value) not in (int, float):
        raise ValueError('service DTO number must be finite')
    if type(value) is int and not -2**63 <= value < 2**63:
        raise ValueError('service DTO integer exceeds the existing wire bound')
    try:
        valid = math.isfinite(value)
    except (OverflowError, ValueError):
        valid = False
    if not valid:
        raise ValueError('service DTO number must be finite')


def _text(value, limit):
    if type(value) is not str or len(value) > limit:
        raise ValueError('service DTO text exceeds its closed bound')


def _reservation(values):
    _shape(values, _RESERVATION)
    _bool(values['allowed'])
    row, endpoint = values['row_id'], values['ledger_endpoint']
    if (row is not None and (type(row) is not int or not 0 < row < 2**63)
            or not values['allowed'] and row is not None):
        raise ValueError('invalid native service reservation identity')
    if endpoint is not None:
        _text(endpoint, 256)
        if any(ord(char) < 32 or ord(char) == 127 for char in endpoint):
            raise ValueError('invalid native service reservation endpoint')


def _native_reservation(value):
    values = {'allowed': value.allowed, 'row_id': value.row_id,
              'ledger_endpoint': value.ledger_endpoint}
    _reservation(values)
    return values


def _native_limits(value):
    # Raw config is intentionally retained, including malformed JSON values.
    return _freeze({'max_gross_pct': value.max_gross_pct, 'max_net_pct': value.max_net_pct,
        'min_free_pct': value.min_free_pct, 'max_cluster_pct': value.max_cluster_pct,
        'max_beta_pct': value.max_beta_pct,
        'snapshot_max_age_seconds': value.snapshot_max_age_seconds})


def _value(packet):
    _shape(packet, {'type', 'value'})
    if packet['type'] != 'value':
        raise ValueError('service DTO field requires its original value packet')
    return packet['value']


def _record(packet, fields):
    _shape(packet, {'type', 'fields'})
    if packet['type'] != 'record':
        raise ValueError('service DTO needs an explicit record packet')
    _shape(packet['fields'], fields)
    return packet['fields']


def _portfolio_packet(packet):
    fields = _record(packet, _PORTFOLIO)
    _bool(_value(fields['allowed']))
    _bool(_value(fields['shadow_allowed']))
    for name in ('requested_notional', 'approved_notional', 'size_multiplier',
                 'gross_after', 'net_after', 'reservation_ceiling_usdt'):
        _finite(_value(fields[name]))
    reasons = fields['reasons']
    _shape(reasons, {'type', 'items'})
    if reasons['type'] != 'tuple' or type(reasons['items']) is not list or len(reasons['items']) > 64:
        raise ValueError('service portfolio reasons need their bounded native tuple')
    for item in reasons['items']:
        _text(_value(item), 1024)


def _expectancy_packet(packet):
    fields = _record(packet, _EXPECTANCY)
    _bool(_value(fields['allowed']))
    _bool(_value(fields['shadow_allowed']))
    _finite(_value(fields['expected_net_bps']), nullable=True)
    _finite(_value(fields['probability_positive']), nullable=True)
    _text(_value(fields['model_version']), 256)
    _text(_value(fields['reason']), 1024)


def _native_portfolio(value):
    if not _exact(value, 'trading.portfolio_risk', 'PortfolioDecision'):
        raise ValueError('unsupported native portfolio decision type')
    if type(value.reasons) is not tuple or len(value.reasons) > 64:
        raise ValueError('native portfolio reasons must be a bounded tuple')
    for reason in value.reasons:
        _text(reason, 1024)
    _bool(value.allowed)
    _bool(value.shadow_allowed)
    for number in (value.requested_notional, value.approved_notional, value.size_multiplier,
                   value.gross_after, value.net_after, value.reservation_ceiling_usdt):
        _finite(number)
    packet = {'type': 'record', 'fields': {
        'allowed': encode_response(value.allowed), 'shadow_allowed': encode_response(value.shadow_allowed),
        'reasons': encode_response(value.reasons),
        'requested_notional': encode_response(value.requested_notional),
        'approved_notional': encode_response(value.approved_notional),
        'size_multiplier': encode_response(value.size_multiplier),
        'gross_after': encode_response(value.gross_after), 'net_after': encode_response(value.net_after),
        'reservation_ceiling_usdt': encode_response(value.reservation_ceiling_usdt)}}
    _portfolio_packet(packet)
    return packet


def _native_expectancy(value):
    if not _exact(value, 'trading.profit_experiments', 'ExpectancyDecision'):
        raise ValueError('unsupported native expectancy decision type')
    _text(value.model_version, 256)
    _text(value.reason, 1024)
    _bool(value.allowed)
    _bool(value.shadow_allowed)
    _finite(value.expected_net_bps, nullable=True)
    _finite(value.probability_positive, nullable=True)
    packet = {'type': 'record', 'fields': {
        'allowed': encode_response(value.allowed), 'shadow_allowed': encode_response(value.shadow_allowed),
        'expected_net_bps': encode_response(value.expected_net_bps),
        'probability_positive': encode_response(value.probability_positive),
        'model_version': encode_response(value.model_version), 'reason': encode_response(value.reason)}}
    _expectancy_packet(packet)
    return packet


def encode_service_argument(value):
    """Return an existing argument marker, or NotImplemented for other types."""
    if _exact(value, 'trading.portfolio_risk', 'PortfolioLimits'):
        return {'record': _native_limits(value)}
    if _exact(value, 'bot_utils.api_budget', 'ApiCallReservation'):
        return {'budget_reservation': _native_reservation(value)}
    return NotImplemented


def validate_service_argument(wire, *, kind):
    """Validate a known slot without importing or constructing a native DTO."""
    wire = _freeze(wire)
    if kind == 'portfolio_limits':
        _shape(wire, {'record'})
        _shape(wire['record'], _LIMITS)
    elif kind == 'api_call_reservation':
        _shape(wire, {'budget_reservation'})
        _reservation(wire['budget_reservation'])
    else:
        raise ValueError('unsupported service DTO argument slot')
    return wire


def encode_service_response(service, value):
    """Encode exact native types without altering or reconstructing a return."""
    if service == _ADMISSION:
        if not _exact(value, 'trading.entry_admission', 'EntryAdmission'):
            raise ValueError('unsupported native entry admission type')
        _bool(value.allowed)
        packet = {'type': 'record', 'fields': {'allowed': encode_response(value.allowed),
            'portfolio': _native_portfolio(value.portfolio),
            'expectancy': _native_expectancy(value.expectancy)}}
    elif service == _LIMITS_SERVICE:
        if not _exact(value, 'trading.portfolio_risk', 'PortfolioLimits'):
            raise ValueError('unsupported native portfolio limits type')
        fields = _native_limits(value)
        packet = {'type': 'record', 'fields': {
            'max_gross_pct': encode_response(fields['max_gross_pct']),
            'max_net_pct': encode_response(fields['max_net_pct']),
            'min_free_pct': encode_response(fields['min_free_pct']),
            'max_cluster_pct': encode_response(fields['max_cluster_pct']),
            'max_beta_pct': encode_response(fields['max_beta_pct']),
            'snapshot_max_age_seconds': encode_response(fields['snapshot_max_age_seconds'])}}
    elif service == _BUDGET:
        if type(value) is bool:
            packet = encode_response(value)
        elif _exact(value, 'bot_utils.api_budget', 'ApiCallReservation'):
            packet = {'type': 'budget_reservation', **_native_reservation(value)}
        else:
            raise ValueError('unsupported native budget result type')
    else:
        raise ValueError('unsupported service DTO response port')
    return validate_service_response_packet(service, packet)


def validate_service_response_packet(service, packet, kwargs=None):
    """Pure wire validation; optional request kwargs bind the budget return mode."""
    packet = _freeze(packet)
    if service == _ADMISSION:
        fields = _record(packet, {'allowed', 'portfolio', 'expectancy'})
        _bool(_value(fields['allowed']))
        _portfolio_packet(fields['portfolio'])
        _expectancy_packet(fields['expectancy'])
    elif service == _LIMITS_SERVICE:
        fields = _record(packet, _LIMITS)
        for name in _LIMITS:
            # Retain raw JSON, within the same primitive wire bounds used by
            # the native response encoder; no numeric/config normalization.
            encode_response(_value(fields[name]))
    elif service == _BUDGET:
        reservation = type(packet) is dict and packet.get('type') == 'budget_reservation'
        if reservation:
            _shape(packet, {'type', *_RESERVATION})
            _reservation({'allowed': packet['allowed'], 'row_id': packet['row_id'],
                          'ledger_endpoint': packet['ledger_endpoint']})
        else:
            _bool(_value(packet))
        if kwargs is not None:
            kwargs = _freeze(kwargs)
            if type(kwargs) is not dict:
                raise ValueError('service DTO budget kwargs must be plain JSON')
            requested = kwargs.get('return_reservation', False)
            _bool(requested)
            if reservation != requested:
                raise ValueError('service DTO budget result differs from its requested native mode')
    else:
        raise ValueError('unsupported service DTO response port')
    return packet
