"""Shared canonical FUTREND I/O encoding; no execution or evidence authority.

Adapters are fixed program code, never selected by trace contents. They return
an existing wire marker/response packet, or NotImplemented for other values.
Native runtime objects must be mapped explicitly; no repr/vars fallback exists.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from functools import partial
import hashlib
from uuid import UUID

from trading.strategy_event_contract import canonical_json


def _utc_text(value):
    if value.tzinfo is None or value.utcoffset() != timezone.utc.utcoffset(value):
        raise ValueError('private datetime must preserve an aware UTC value')
    return value.isoformat()


def encode_argument(value, *, special_adapter=None):
    """Preserve the existing argument markers, including tuple-as-array.

SimpleNamespace and runtime references deliberately require an explicit
adapter. The replay adapter retains its original SimpleNamespace behavior.
"""
    if isinstance(value, datetime):
        return {'utc_datetime': _utc_text(value)}
    if isinstance(value, UUID):
        return {'uuid': value.hex}
    if special_adapter is not None:
        converted = special_adapter(value)
        if converted is not NotImplemented:
            return converted
    encode = lambda item: encode_argument(item, special_adapter=special_adapter)
    if isinstance(value, partial):
        return {'partial': {'function': encode(value.func), 'args': encode(value.args),
                            'kwargs': encode(value.keywords)}}
    if callable(value):
        return {'callback': value.__module__ + ':' + value.__qualname__}
    if type(value) in (list, tuple):
        return [encode(item) for item in value]
    if type(value) is dict:
        if any(type(key) is not str for key in value):
            raise ValueError('private I/O mapping keys must be strings')
        return {key: encode(item) for key, item in value.items()}
    if value is None or type(value) in (str, int, float, bool):
        canonical_json(value)
        return value
    if isinstance(value, BaseException):
        return {'exception_type': type(value).__name__}
    raise ValueError('unsupported private I/O argument type')


def _json_value(value):
    if type(value) is list:
        return [_json_value(item) for item in value]
    if type(value) is dict:
        if any(type(key) is not str for key in value):
            raise ValueError('private response mapping keys must be strings')
        return {key: _json_value(item) for key, item in value.items()}
    if value is None or type(value) in (str, int, float, bool):
        canonical_json(value)
        return value
    raise ValueError('private response needs a known native adapter')


def encode_response(value, *, known_native_adapter=None):
    """Encode native returns into the existing explicit response grammar.

Unlike arguments, native tuples keep their type. Known record/reservation/
exception classes need a trusted adapter producing the existing packet form;
the consumer's unchanged decoder remains the grammar validator.
"""
    if isinstance(value, datetime):
        return {'type': 'utc_datetime', 'value': _utc_text(value)}
    if isinstance(value, UUID):
        return {'type': 'uuid', 'hex': value.hex}
    if known_native_adapter is not None:
        converted = known_native_adapter(value)
        if converted is not NotImplemented:
            if (type(converted) is not dict or converted.get('type') not in {
                    'value', 'tuple', 'record', 'utc_datetime', 'uuid',
                    'budget_reservation', 'error', 'call_result', 'invoke_callback'}):
                raise ValueError('known native adapter must return an existing response packet')
            canonical_json(converted)
            return deepcopy(converted)
    if type(value) is tuple:
        return {'type': 'tuple', 'items': [encode_response(item,
            known_native_adapter=known_native_adapter) for item in value]}
    return {'type': 'value', 'value': _json_value(value)}


def build_request(*, service, args, kwargs, decision_event_id, ordinal,
                  decision_sha256, context_sha256, continuation_sha256,
                  process_id, state_generation):
    """Build precisely the existing request identity from encoded operands.

The caller owns ordering and supplies its already-bound decision/context.
Copying arguments here prevents later native in/out mutation from rewriting
the request that preceded the original invocation.
"""
    payload = {'service': service, 'args': deepcopy(args), 'kwargs': deepcopy(kwargs),
        'decision_event_id': decision_event_id, 'ordinal': ordinal,
        'decision_sha256': decision_sha256, 'context_sha256': context_sha256,
        'continuation_sha256': continuation_sha256, 'process_id': process_id,
        'state_generation': state_generation}
    fingerprint = hashlib.sha256(canonical_json(payload)).hexdigest()
    return {'request_id': 'private.' + fingerprint[:32], 'sha256': fingerprint, **payload}
