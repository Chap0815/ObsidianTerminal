"""Bounded, deterministic common research trace validation.

This module performs no execution or I/O. Valid syntax, declared clock kinds,
hashes and ``input_kind='observed'`` confer no account, source, PIT or fill
authority. Bot adapters must validate their own facts and apply effects once.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import math
import re

MAX_TRACE_BYTES = 16 * 1024 * 1024
MAX_EVENTS = 10_000
MAX_SYMBOLS = 32
MAX_SOURCES = 64
MAX_JSON_DEPTH = 16
MAX_JSON_NODES = 200_000
MAX_STRING_BYTES = 4096
MAX_ID_CHARS = 128
MAX_INTEGER = 2**63 - 1

_BOTS = {'TREND': 'spot', 'SPOT': 'spot', 'FUTREND': 'swap',
         'FUTURES': 'swap', 'CROSS': 'swap'}
_KINDS = {'observation', 'decision', 'order', 'fill', 'state_receipt',
          'accounting_receipt', 'process', 'policy'}
_TOKEN = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:@/\-]*\Z')
_HASH = re.compile(r'[0-9a-f]{64}\Z')
_VENUE = re.compile(r'[a-z][a-z0-9_\-]{0,31}\Z')
_SYMBOL = re.compile(r'[A-Z0-9]{1,24}/USDT(?::USDT)?\Z')


def _shape(value, fields, label):
    if type(value) is not dict or set(value) != set(fields.split()):
        raise ValueError(f'invalid {label} fields')


def _choice(value, choices, label):
    if type(value) is not str or value not in choices:
        raise ValueError(f'invalid {label}')
    return value


def _token(value, label, *, nullable=False):
    if nullable and value is None:
        return None
    if (type(value) is not str or not 1 <= len(value) <= MAX_ID_CHARS
            or _TOKEN.fullmatch(value) is None):
        raise ValueError(f'invalid {label}')
    return value


def _hash(value, label):
    if type(value) is not str or _HASH.fullmatch(value) is None:
        raise ValueError(f'invalid {label}')
    return value


def _integer(value, label, *, positive=False, nullable=False):
    if nullable and value is None:
        return None
    if type(value) is not int or not (int(positive) <= value <= MAX_INTEGER):
        raise ValueError(f'invalid {label}')
    return value


def _number(value, label, *, positive=False, nonnegative=False, nullable=False):
    if nullable and value is None:
        return None
    if (type(value) not in (int, float) or not math.isfinite(value)
            or (positive and value <= 0) or (nonnegative and value < 0)):
        raise ValueError(f'invalid {label}')
    return value


def _string_bytes(value):
    try:
        raw = value.encode('utf-8')
    except UnicodeError as exc:
        raise ValueError('invalid Unicode in JSON string') from exc
    if len(raw) > MAX_STRING_BYTES:
        raise ValueError('JSON string byte budget exceeded')
    return len(json.dumps(value, ensure_ascii=False).encode('utf-8'))


def _value_budget(value):
    # Validate and estimate exact compact UTF-8 bytes BEFORE serialization.
    stack = [(value, 0, ())]
    nodes = size = 0
    while stack:
        item, depth, ancestors = stack.pop()
        nodes += 1
        if nodes > MAX_JSON_NODES or depth > MAX_JSON_DEPTH:
            raise ValueError('JSON node/depth budget exceeded')
        kind = type(item)
        if kind in (dict, list):
            if id(item) in ancestors:
                raise ValueError('cyclic JSON value')
            parents = (*ancestors, id(item))
            if len(item) > MAX_JSON_NODES - nodes:
                raise ValueError('JSON node budget exceeded')
            size += 2 + max(0, len(item) - 1)
            if kind is dict:
                size += len(item)  # colons
                for key, child in item.items():
                    if type(key) is not str:
                        raise ValueError('JSON object keys must be strings')
                    nodes += 1
                    size += _string_bytes(key)
                    stack.append((child, depth + 1, parents))
            else:
                stack.extend((child, depth + 1, parents) for child in item)
        elif kind is str:
            size += _string_bytes(item)
        elif kind is bool or item is None:
            size += len(json.dumps(item))
        elif kind is int:
            if not -MAX_INTEGER - 1 <= item <= MAX_INTEGER:
                raise ValueError('JSON integer exceeds int64')
            size += len(str(item))
        elif kind is float and math.isfinite(item):
            size += len(json.dumps(item, allow_nan=False))
        else:
            raise ValueError('unsupported or nonfinite JSON value')
        if nodes > MAX_JSON_NODES or size > MAX_TRACE_BYTES:
            raise ValueError('JSON node/byte budget exceeded')


def canonical_json(value) -> bytes:
    """Canonical bounded JSON bytes; this is an identity, never an attestation."""
    try:
        _value_budget(value)
        raw = json.dumps(value, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=False, allow_nan=False).encode('utf-8')
    except (RuntimeError, RecursionError, UnicodeError) as exc:
        raise ValueError('invalid or changing JSON value') from exc
    if len(raw) > MAX_TRACE_BYTES:
        raise ValueError('JSON byte budget exceeded')
    return raw


def _digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def _raw_budget(raw):
    # A lexical prepass bounds allocations in json.loads, including nesting and
    # huge arrays of tiny values. Actual JSON syntax is checked by json.loads.
    depth = nodes = 0
    quoted = escaped = primitive = False
    for ch in raw:
        if quoted:
            if escaped:
                escaped = False
            elif ch == '\\':
                escaped = True
            elif ch == '"':
                quoted = False
            continue
        if ch == '"':
            quoted = True
            primitive = False
            nodes += 1
        elif ch in '{[':
            depth += 1
            nodes += 1
            primitive = False
            if depth - 1 > MAX_JSON_DEPTH:
                raise ValueError('JSON depth budget exceeded')
        elif ch in '}]':
            depth -= 1
            primitive = False
        elif ch in ' \r\n\t,:':
            primitive = False
        elif not primitive:
            primitive = True
            nodes += 1
        if nodes > MAX_JSON_NODES:
            raise ValueError('JSON node budget exceeded')


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON object key')
        result[key] = value
    return result


def _invalid_constant(_value):
    raise ValueError('nonfinite JSON number')


def _parse_integer(value):
    if len(value.lstrip('-')) > 19:
        raise ValueError('JSON integer exceeds int64')
    parsed = int(value)
    if not -MAX_INTEGER - 1 <= parsed <= MAX_INTEGER:
        raise ValueError('JSON integer exceeds int64')
    return parsed


def _decode(raw):
    if type(raw) is str:
        if len(raw) > MAX_TRACE_BYTES:
            raise ValueError('JSON byte budget exceeded')
        try:
            encoded = raw.encode('utf-8')
        except UnicodeError as exc:
            raise ValueError('invalid Unicode JSON') from exc
    elif type(raw) is bytes:
        encoded = raw
    else:
        raise ValueError('trace input must be UTF-8 bytes or text')
    if len(encoded) > MAX_TRACE_BYTES:
        raise ValueError('JSON byte budget exceeded')
    try:
        text = encoded.decode('utf-8')
        _raw_budget(text)
        return json.loads(text, object_pairs_hook=_pairs,
                          parse_constant=_invalid_constant, parse_int=_parse_integer)
    except (UnicodeError, RecursionError, json.JSONDecodeError) as exc:
        raise ValueError('invalid UTF-8 JSON trace') from exc


@dataclass(frozen=True)
class ValidatedTrace:
    """Immutable common-contract result, without any evidence authority grant."""
    canonical_bytes: bytes
    sha256: str

    def __init__(self, canonical_bytes: bytes, sha256: str) -> None:
        object.__setattr__(self, 'canonical_bytes', canonical_bytes)
        object.__setattr__(self, 'sha256', sha256)

    def to_dict(self) -> dict:
        """Return a new tree; mutations never alter the validated byte identity."""
        return json.loads(self.canonical_bytes)


def _wrapper(value, label):
    _shape(value, 'id data sha256', label)
    _token(value['id'], f'{label} id')
    if type(value['data']) is not dict:
        raise ValueError(f'{label} data must be an object')
    if _hash(value['sha256'], f'{label} hash') != _digest(value['data']):
        raise ValueError(f'{label} data hash mismatch')


def _time(value):
    _shape(value, 'event_ms utc_interval_ms clock_kind process_monotonic', 'event time')
    now = _integer(value['event_ms'], 'event time')
    kind = _choice(value['clock_kind'],
                   {'synthetic', 'exchange_rtt_interval_v1', 'unverified'}, 'clock kind')
    interval = value['utc_interval_ms']
    if interval is not None:
        if type(interval) is not list or len(interval) != 2:
            raise ValueError('invalid UTC interval')
        low, high = (_integer(v, 'UTC interval') for v in interval)
        if low > high or kind == 'unverified':
            raise ValueError('invalid or unverified UTC interval')
    elif kind == 'exchange_rtt_interval_v1':
        raise ValueError('declared interval clock requires an interval')
    _number(value['process_monotonic'], 'monotonic time', nonnegative=True, nullable=True)
    return now


def _symbol(value, symbols):
    if type(value) is not str or value not in symbols:
        raise ValueError('event symbol outside declared scope')


def _duplicate(known, identity, value, label):
    raw = canonical_json(value)
    if identity in known and known[identity] != raw:
        raise ValueError(f'conflicting {label} identity')
    known[identity] = raw


def _common_event(event, *, trace, known, payload_digests, intents, fills, receipts):
    _shape(event, 'event_id sequence kind causation_id process_id state_generation time payload', 'event')
    identity = _token(event['event_id'], 'event id')
    if identity in known:
        raise ValueError('duplicate event id')
    sequence = _integer(event['sequence'], 'event sequence', positive=True)
    _token(event['process_id'], 'process id')
    _token(event['state_generation'], 'state generation')
    cause = _token(event['causation_id'], 'causation id', nullable=True)
    if cause is not None and cause not in known:
        raise ValueError('causation must reference an earlier event')
    kind = _choice(event['kind'], _KINDS, 'event kind')
    now = _time(event['time'])
    p = event['payload']
    if kind == 'observation':
        _shape(p, 'observation_type status source_ms received_ms read_ms facts', 'observation')
        _token(p['observation_type'], 'observation type')
        _choice(p['status'], {'known', 'unknown', 'unavailable', 'error', 'budget_denied'}, 'observation status')
        _integer(p['source_ms'], 'source time', nullable=True)
        received = _integer(p['received_ms'], 'receipt time', nullable=True)
        read = _integer(p['read_ms'], 'read time', nullable=True)
        if ((received is not None and received > now) or (read is not None and read > now)
                or (received is not None and read is not None and received > read)):
            raise ValueError('observation local chronology is invalid')
    elif kind == 'decision':
        _shape(p, 'decision_type input_event_ids facts', 'decision')
        _token(p['decision_type'], 'decision type')
        refs = p['input_event_ids']
        if type(refs) is not list or len(refs) > MAX_EVENTS:
            raise ValueError('invalid decision observation references')
        for ref in refs:
            _token(ref, 'decision observation id')
            if ref not in known or known[ref]['kind'] != 'observation':
                raise ValueError('decision inputs require earlier observations')
        if len(set(refs)) != len(refs):
            raise ValueError('duplicate decision observation reference')
    elif kind in {'order', 'fill'}:
        if kind == 'order':
            _shape(p, 'intent_id order_id entry_id symbol side position_side reduce_only quantity_unit status facts', 'order')
            if type(p['reduce_only']) is not bool:
                raise ValueError('reduce_only must be boolean')
            _choice(p['status'], {'submitted', 'open', 'not_submitted', 'rejected', 'canceled',
                                  'outcome_unknown', 'partially_filled', 'filled'}, 'order status')
            _token(p['order_id'], 'order id', nullable=True)
        else:
            _shape(p, 'intent_id order_id fill_id entry_id symbol side position_side quantity_unit amount contract_size price fee basis model_id facts', 'fill')
            _token(p['order_id'], 'order id')
            _token(p['fill_id'], 'fill id')
            _number(p['amount'], 'fill amount', positive=True)
            _number(p['contract_size'], 'contract size', positive=True, nullable=True)
            _number(p['price'], 'fill price', positive=True, nullable=True)
            _shape(p['fee'], 'amount currency', 'fee')
            _number(p['fee']['amount'], 'fee amount', nullable=True)
            _token(p['fee']['currency'], 'fee currency', nullable=True)
            _choice(p['basis'], {'observed_execution', 'declared_model'}, 'fill basis')
            model = _token(p['model_id'], 'fill model id', nullable=True)
            if ((p['basis'] == 'observed_execution' and model is not None)
                    or (p['basis'] == 'declared_model' and model != trace['execution_model']['id'])):
                raise ValueError('fill model identity mismatch')
        _token(p['intent_id'], 'intent id')
        _token(p['entry_id'], 'entry id')
        _symbol(p['symbol'], trace['symbols'])
        _choice(p['side'], {'BUY', 'SELL'}, 'order side')
        _choice(p['position_side'], {'LONG', 'SHORT'}, 'position side')
        _choice(p['quantity_unit'], {'base', 'contracts'}, 'quantity unit')
        if trace['scope']['market_type'] == 'spot' and p['quantity_unit'] != 'base':
            raise ValueError('spot quantities must use base units')
        if kind == 'fill' and p['quantity_unit'] == 'base' and p['contract_size'] is not None:
            raise ValueError('base quantities must not multiply contract size')
        fields = ('entry_id', 'symbol', 'side', 'position_side', 'quantity_unit')
        old = intents.get(p['intent_id'])
        if old is None:
            if kind == 'fill':
                raise ValueError('fill requires an earlier order intent')
            intents[p['intent_id']] = {k: p[k] for k in (*fields, 'order_id', 'reduce_only')}
        else:
            if any(old[k] != p[k] for k in fields):
                raise ValueError('order intent scope changed')
            if kind == 'order' and old['reduce_only'] != p['reduce_only']:
                raise ValueError('order intent reduce_only changed')
            if old['order_id'] is not None and p['order_id'] is not None and old['order_id'] != p['order_id']:
                raise ValueError('order identity changed for intent')
            if p['order_id'] is not None:
                old['order_id'] = p['order_id']
        if kind == 'fill':
            _duplicate(fills, p['fill_id'], p, 'fill')
    elif kind in {'state_receipt', 'accounting_receipt'}:
        _shape(p, 'receipt_id for_event_id for_payload_sha256 state available_by_ms clock_bound_kind facts', 'receipt')
        _token(p['receipt_id'], 'receipt id')
        ref = _token(p['for_event_id'], 'receipt event id')
        if ref not in known:
            raise ValueError('receipt original payload mismatch')
        expected_digest = _hash(p['for_payload_sha256'], 'receipt payload hash')
        if ref not in payload_digests:
            payload_digests[ref] = _digest(known[ref]['payload'])
        if expected_digest != payload_digests[ref]:
            raise ValueError('receipt original payload mismatch')
        state = _choice(p['state'], {'PENDING', 'ACKED', 'CONFLICT'}, 'receipt state')
        available = _integer(p['available_by_ms'], 'receipt availability', nullable=True)
        bound = p['clock_bound_kind']
        if state != 'ACKED' and (available is not None or bound is not None):
            raise ValueError('non-ACK receipt cannot declare availability')
        if state == 'ACKED':
            if ((available is None) != (bound is None)
                    or (bound is not None and bound != 'exchange_rtt_upper_v1')
                    or (available is not None and available < known[ref]['time']['event_ms'])):
                raise ValueError('invalid receipt availability declaration')
        _duplicate(receipts, p['receipt_id'], p, 'receipt')
    elif kind == 'process':
        _shape(p, 'action previous_process_id checkpoint_id facts', 'process')
        _choice(p['action'], {'restart'}, 'process action')
        _token(p['previous_process_id'], 'previous process id')
        _token(p['checkpoint_id'], 'checkpoint id', nullable=True)
    else:
        _shape(p, 'policy_id policy_sha256 facts', 'policy')
        _token(p['policy_id'], 'policy id')
        _hash(p['policy_sha256'], 'policy hash')
    if type(p['facts']) is not dict:
        raise ValueError('event facts must be an object')
    return sequence, now


def validate_trace(trace: dict, *, expected_bot: str) -> ValidatedTrace:
    """Validate only the common contract; adapters retain all business gates."""
    _choice(expected_bot, _BOTS, 'expected bot')
    # Freeze caller data before reference/digest checks. No mutable validated tree.
    frozen = canonical_json(trace)
    data = json.loads(frozen)
    _shape(data, 'schema_version input_kind scope symbols policy execution_model initial_state inputs source_sha256 events', 'trace')
    if type(data['schema_version']) is not int or data['schema_version'] != 1:
        raise ValueError('unsupported trace schema')
    _choice(data['input_kind'], {'synthetic', 'observed'}, 'input kind')
    scope = data['scope']
    _shape(scope, 'bot mode venue market_type account_scope', 'scope')
    if scope['bot'] != expected_bot or scope['market_type'] != _BOTS[expected_bot]:
        raise ValueError('bot or market scope mismatch')
    _choice(scope['mode'], {'SIM', 'LIVE'}, 'mode')
    if type(scope['venue']) is not str or not _VENUE.fullmatch(scope['venue']):
        raise ValueError('invalid venue')
    _token(scope['account_scope'], 'declared account scope')
    symbols = data['symbols']
    if type(symbols) is not list or not 1 <= len(symbols) <= MAX_SYMBOLS:
        raise ValueError('invalid symbol count')
    for symbol in symbols:
        if (type(symbol) is not str or not _SYMBOL.fullmatch(symbol)
                or symbol.endswith(':USDT') != (scope['market_type'] == 'swap')):
            raise ValueError('invalid symbol market identity')
    if len(set(symbols)) != len(symbols):
        raise ValueError('duplicate symbol identity')
    for name in ('policy', 'execution_model', 'initial_state', 'inputs'):
        _wrapper(data[name], name)
    sources = data['source_sha256']
    if type(sources) is not dict or not 1 <= len(sources) <= MAX_SOURCES:
        raise ValueError('invalid source count')
    for name, digest in sources.items():
        if (not 1 <= len(name) <= 256 or name.startswith('/') or '\\' in name or ':' in name
                or any(part in {'', '.', '..'} for part in name.split('/'))):
            raise ValueError('invalid relative source path')
        _hash(digest, 'source hash')
    events = data['events']
    if type(events) is not list or not 1 <= len(events) <= MAX_EVENTS:
        raise ValueError('event count budget exceeded')
    known, payload_digests, intents, fills, receipts, monotonic = {}, {}, {}, {}, {}, {}
    active = None
    processes = set()
    sequence, now = 0, -1
    for event in events:
        seq, stamp = _common_event(event, trace=data, known=known,
                                   payload_digests=payload_digests, intents=intents,
                                   fills=fills, receipts=receipts)
        if seq <= sequence or stamp < now:
            raise ValueError('event sequence or time moved backwards')
        process = event['process_id']
        if event['kind'] == 'process':
            if (active is None or event['payload']['previous_process_id'] != active
                    or process in processes):
                raise ValueError('restart process reference is invalid')
            active = process
        elif active is None:
            active = process
        elif process != active:
            raise ValueError('process change requires an explicit restart')
        processes.add(process)
        clock = event['time']['process_monotonic']
        if clock is not None:
            if process in monotonic and clock < monotonic[process]:
                raise ValueError('process monotonic clock moved backwards')
            monotonic[process] = clock
        known[event['event_id']] = event
        sequence, now = seq, stamp
    return ValidatedTrace(frozen, hashlib.sha256(frozen).hexdigest())


def decode_trace(raw: bytes | str, *, expected_bot: str) -> ValidatedTrace:
    """Strict bounded UTF-8 JSON decoding followed by common validation."""
    return validate_trace(_decode(raw), expected_bot=expected_bot)
