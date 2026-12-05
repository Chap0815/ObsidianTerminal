"""Original persistence observations; no authority from a public bool return.

Only the original storage hooks call the acknowledgement functions. A scoped
operation must already exist before that write. Capturing is optional and must
never alter financial return values. Receipts are private runtime data.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import hashlib
import json
from itertools import islice
import re
import sys
from queue import Queue, Full, Empty
import threading
import time
from types import MappingProxyType
from uuid import uuid4

SCHEMA_VERSION = 1
MAX_FACT_BYTES = 2 * 1024 * 1024
CLOCK_KIND = 'exchange_rtt_upper_v1'
_PROCESS_ID = uuid4().hex
_ACTIVE = ContextVar('original_persistence_operation', default=None)
_RUNTIME = ContextVar('original_runtime_invocation', default=None)
ACCOUNTING_RECOVERY_PAYLOAD_FIELDS = (
    'buy_price', 'sell_price', 'profit_pct', 'profit_usdt', 'invested_usdt',
    'is_partial', 'is_futures', 'position_type', 'leverage', 'liquidation_price',
    'funding_paid', 'fees_usdt', 'is_sim', 'entry_id', 'funding_evidence_json',
)
_ACCOUNTING_RECOVERY_LOOKUPS = frozenset({
    'partial_exchange_order', 'final_exchange_order', 'final_entry_id',
    'final_buy_time', 'insert_ignore_recovery',
    'futrend_cash_wal_exact_payload',
})


def canonical(value):
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                     allow_nan=False).encode('utf-8')
    if len(raw) > MAX_FACT_BYTES:
        raise ValueError('original persistence facts exceed their byte budget')
    return raw


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _token(value, *, nullable=False):
    if value is None and nullable:
        return value
    if (type(value) is not str or not 1 <= len(value) <= 256 or value != value.strip()
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
        raise ValueError('invalid original persistence identity')
    return value


def _hash(value):
    if type(value) is not str or len(value) != 64 or any(char not in '0123456789abcdef' for char in value):
        raise ValueError('invalid original persistence digest')
    return value


@contextmanager
def receipt_admission_lock(lock, deadline_monotonic):
    if deadline_monotonic is None:
        with lock:
            yield True
        return
    remaining = deadline_monotonic - time.monotonic()
    acquired = remaining > 0 and lock.acquire(timeout=min(remaining, threading.TIMEOUT_MAX))
    try:
        yield acquired and time.monotonic() < deadline_monotonic
    finally:
        if acquired:
            lock.release()


class ReceiptQueue:
    """Bounded enqueue only. Consumers perform all SQLite I/O after dequeue."""
    def __init__(self, *, max_items=256, max_bytes=32 * 1024 * 1024):
        if type(max_items) is not int or not 1 <= max_items <= 10000:
            raise ValueError('invalid receipt queue capacity')
        if type(max_bytes) is not int or not 1 <= max_bytes <= 64 * 1024 * 1024:
            raise ValueError('invalid receipt queue byte capacity')
        self._queue = Queue(maxsize=max_items)
        self._lock = threading.Lock()
        self._maximum_bytes, self._bytes = max_bytes, 0
        self._closed, self._accepted, self._dropped = False, 0, 0

    def submit(self, record, *, deadline_monotonic=None):
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return False
        try:
            raw = canonical(record)
        except Exception:
            with receipt_admission_lock(self._lock, deadline_monotonic) as acquired:
                if acquired:
                    self._dropped += 1
            return False
        with receipt_admission_lock(self._lock, deadline_monotonic) as acquired:
            if not acquired:
                return False
            if self._closed or len(raw) + self._bytes > self._maximum_bytes:
                self._dropped += 1
                return False
            if deadline_monotonic is None:
                try:
                    self._queue.put_nowait(raw)
                except Full:
                    self._dropped += 1
                    return False
            else:
                # Queue.put_nowait still waits for its own mutex. Keep the
                # standard Queue enqueue and unfinished-task protocol under
                # that mutex, with the same absolute bound as the byte ledger.
                queue = self._queue
                if type(queue) is not Queue:
                    return False
                with receipt_admission_lock(queue.mutex, deadline_monotonic) as ready:
                    if (not ready or queue._qsize() >= queue.maxsize
                            or time.monotonic() >= deadline_monotonic):
                        self._dropped += 1
                        return False
                    queue._put(raw)
                    queue.unfinished_tasks += 1
                    queue.not_empty.notify()
            self._bytes += len(raw)
            self._accepted += 1
            return True

    def take(self, *, timeout=0.1):
        raw = self._queue.get(timeout=timeout)
        with self._lock:
            self._bytes -= len(raw)
        return raw

    def _peek(self, limit):
        # Only the writer consumes. A peek leaves the FIFO and byte charge intact.
        with self._queue.mutex:
            return tuple(islice(self._queue.queue, limit))

    def task_done(self):
        self._queue.task_done()

    def close(self):
        with self._lock:
            self._closed = True

    def health(self):
        with self._lock:
            return {'accepted': self._accepted, 'dropped': self._dropped,
                    'queued_bytes': self._bytes, 'queued': self._queue.qsize(), 'closed': self._closed}


@dataclass(frozen=True)
class ClockSample:
    monotonic_ns: int
    upper_ms: int | None

    def __post_init__(self):
        if type(self.monotonic_ns) is not int or self.monotonic_ns < 0:
            raise ValueError('invalid original monotonic observation')
        if self.upper_ms is not None and (type(self.upper_ms) is not int or not 0 < self.upper_ms < 2**63):
            raise ValueError('invalid original availability bound')


def runtime_clock_sample():
    from core.clock import availability_upper_bound_ms
    start = time.monotonic_ns()
    upper = availability_upper_bound_ms()
    end = time.monotonic_ns()
    if end < start:
        return ClockSample(end, None)
    # The clock's own sample is between start and end. Extend its upper bound
    # to cover our later latch without assuming these two calls are atomic.
    if upper is not None:
        upper += (end - start + 999999) // 1000000
    return ClockSample(end, upper)



_CREDENTIAL_SCOPE_KEYS = frozenset(('scope_version', 'bot', 'mode', 'venue', 'market_type', 'account_scope'))
_CREDENTIAL_VENUE = re.compile(r'[a-z][a-z0-9_]{0,31}\Z')
_CREDENTIAL_HASH = re.compile(r'[0-9a-f]{64}\Z')


def _credential_scope_current(policy):
    """Fresh role/alias/primitive check on independently source-born policy."""
    native_type, native_len, error = policy['native_type'], policy['native_len'], policy['native_error']
    for name, native in policy['builtins']:
        if policy['builtins_module'].__dict__.get(name) is not native:
            raise error('original credential scalar builtin changed')
        for namespace in policy['builtin_namespaces']:
            if namespace.get(name, native) is not native:
                raise error('original credential scalar dispatch changed')
    for module_name, module, namespace, name, function, code, defaults, kwdefaults, kwitems in policy['roles']:
        # Every metadata operand is exact native before dictionary lookup/Eq.
        if native_type(module) is not policy['module_type']:
            raise error('original credential module type changed')
        actual_module_name = module.__name__
        if native_type(actual_module_name) is not str or actual_module_name != module_name:
            raise error('original credential module metadata changed')
        if (policy['sys'].modules.get(module_name) is not module or module.__dict__ is not namespace
                or namespace.get(name) is not function or native_type(function) is not policy['function_type']):
            raise error('original credential role alias changed')
        module_meta, qualname_meta = function.__module__, function.__qualname__
        if (native_type(module_meta) is not str or native_type(qualname_meta) is not str
                or module_meta != module_name or qualname_meta != name
                or function.__code__ is not code or function.__globals__ is not namespace
                or function.__defaults__ is not defaults or function.__kwdefaults__ is not kwdefaults
                or function.__closure__ is not None):
            raise error('held original credential role changed')
        if kwdefaults is not None:
            if native_type(kwdefaults) is not policy['native_dict'] or native_len(kwdefaults) != native_len(kwitems):
                raise error('held credential keyword defaults changed')
            for key in kwdefaults:
                if native_type(key) is not str:
                    raise error('exact native credential keyword keys required')
            for key, item in kwitems:
                if key not in kwdefaults or kwdefaults[key] is not item:
                    raise error('held credential keyword default changed')
    for namespace, name, native in policy['dispatch']:
        if namespace.get(name) is not native:
            raise error('original credential transitive dispatch changed')
    if (_CredentialCleanupRole is not policy['cleanup_class']
            or _CREDENTIAL_CLEANUP_ROLES is not policy['cleanup_registry']
            or _CREDENTIAL_CLEANUP_SPECS is not policy['cleanup_specs']
            or _CredentialCleanupRole.__bases__ != (object,)
            or _CredentialCleanupRole.__new__ is not object.__new__
            or _CredentialCleanupRole.__getattribute__ is not object.__getattribute__
            or _CredentialCleanupRole.__hash__ is not object.__hash__ or _CredentialCleanupRole.__eq__ is not object.__eq__):
        raise error('original cleanup identity registry changed')
    if (_CREDENTIAL_SCOPE_KEYS is not policy['keys'] or _CREDENTIAL_VENUE is not policy['venue_pattern']
            or _CREDENTIAL_HASH is not policy['hash_pattern']):
        raise error('original credential shape policy changed')


def _validate_credential_capture_scope(policy, value, *, native=False):
    """Explicit V2 DATA shape; never authenticated owner or UID authority."""
    extra = {'symbol', 'entry_id', 'direction'} if native else set()
    if (type(value) is not dict or set(value) != _CREDENTIAL_SCOPE_KEYS | extra
            or type(value['scope_version']) is not int or value['scope_version'] != 2
            or type(value['bot']) is not str or value['bot'] != 'FUTREND'
            or type(value['mode']) is not str or value['mode'] != 'LIVE'
            or type(value['market_type']) is not str or value['market_type'] != 'swap'):
        raise ValueError('explicit FUTREND LIVE credential scope2 required')
    venue = value['venue']; account = value['account_scope']
    if (type(venue) is not str or _CREDENTIAL_VENUE.fullmatch(venue) is None
            or type(account) is not str or _CREDENTIAL_HASH.fullmatch(account) is None):
        raise ValueError('canonical credential-domain scope2 required')
    if native:
        if (type(value['symbol']) is not str or not 0 < len(value['symbol']) <= 64
                or value['entry_id'] is not None and (type(value['entry_id']) is not str or not 0 < len(value['entry_id']) <= 64)):
            raise ValueError('bounded native credential subject required')
        _token(value['symbol']); _token(value['entry_id'], nullable=True)
        if value['direction'] not in ('LONG', 'SHORT', None):
            raise ValueError('native credential scope direction required')
    return value


def _credential_capture_scope(policy, owner):
    """Configured original connected domain, never a trade-row or UID grant."""
    exchange = getattr(owner, 'ex', None)
    scope = dict(policy['runtime_scope'](owner), market_type='swap', scope_version=2)
    policy['functions']['_validate_credential_capture_scope'](policy, scope)
    native_getattr, native_type = policy['native_getattr'], policy['native_type']
    # Each actual postread value is held and exact-native BEFORE comparison.
    venue = native_getattr(exchange, 'id', None)
    policy['text'](venue, 32)
    bot = native_getattr(owner, 'BOT_NAME', None)
    simulation = native_getattr(owner, 'simulation', None)
    actual_exchange = native_getattr(owner, 'ex', None)
    if (native_type(bot) is not policy['native_str'] or bot != 'FUTREND'
            or native_type(simulation) is not policy['native_bool'] or simulation is not False
            or actual_exchange is not exchange or venue != scope['venue']):
        raise ValueError('credential capture owner changed while binding')
    return scope


def _require_credential_capture_binding(policy, owner, scope, exchange, *, receiver=None):
    """Fresh permission, separate from already-owned resource cleanup."""
    policy['functions']['_validate_credential_capture_scope'](policy, dict(scope))
    current = policy['functions']['_credential_capture_scope'](policy, owner)
    if (getattr(owner, 'ex', None) is not exchange
            or any(current[key] != scope[key] for key in _CREDENTIAL_SCOPE_KEYS)):
        raise ValueError('credential capture owner/domain changed')
    text = policy['text']
    native_getattr, native_type = policy['native_getattr'], policy['native_type']
    receiver_values = None
    if receiver is not None:
        venue, key = native_getattr(receiver, 'id', None), native_getattr(receiver, 'apiKey', None)
        text(venue, 32); text(key, 4096)
        receiver_values = (venue, key)
    # Read AFTER receiver accessors, then type-check each actual operand before
    # hashing/comparison. Never compare against a later unqualified key read.
    owner_venue, owner_key = native_getattr(exchange, 'id', None), native_getattr(exchange, 'apiKey', None)
    text(owner_venue, 32); text(owner_key, 4096)
    fingerprint = policy['sha256']((owner_venue+'\0'+owner_key).encode('utf8')).hexdigest()
    if (owner_venue != current['venue'] or _CREDENTIAL_VENUE.fullmatch(owner_venue) is None
            or fingerprint != current['account_scope']):
        raise ValueError('credential owner snapshot changed')
    if receiver_values is not None:
        venue, key = receiver_values
        receiver_fingerprint = policy['sha256']((venue+'\0'+key).encode('utf8')).hexdigest()
        if (venue != owner_venue or _CREDENTIAL_VENUE.fullmatch(venue) is None
                or receiver_fingerprint != fingerprint):
            raise ValueError('native receiver left its configured credential domain')
    # Final accepted owner snapshot: last key/receiver getters may have changed
    # mode/BOT while returning exact native credentials. No fresh untyped Eq.
    final_bot = native_getattr(owner, 'BOT_NAME', None)
    final_simulation = native_getattr(owner, 'simulation', None)
    final_exchange = native_getattr(owner, 'ex', None)
    if (native_type(final_bot) is not policy['native_str'] or final_bot != 'FUTREND'
            or native_type(final_simulation) is not policy['native_bool'] or final_simulation is not False
            or final_exchange is not exchange):
        raise ValueError('credential final owner snapshot changed')


def validate_credential_capture_scope(value, *, native=False):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
    if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
            or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
            or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
            or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
            or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
        raise _native_error('owned credential lifecycle gateway changed')
    return _gateway()['validate_credential_capture_scope'](value, native=native)


def credential_capture_scope(owner):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
    if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
            or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
            or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
            or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
            or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
        raise _native_error('owned credential lifecycle gateway changed')
    return _gateway()['credential_capture_scope'](owner)


def require_credential_capture_binding(owner, scope, exchange, *, receiver=None):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
    if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
            or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
            or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
            or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
            or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
        raise _native_error('owned credential lifecycle gateway changed')
    return _gateway()['require_credential_capture_binding'](owner, scope, exchange, receiver=receiver)


def register_credential_cleanup_role(module_name, name):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
    if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
            or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
            or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
            or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
            or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
        raise _native_error('owned credential lifecycle gateway changed')
    return _gateway()['register_credential_cleanup_role'](module_name, name)


def invoke_credential_cleanup(token, *args, **kwargs):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
    if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
            or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
            or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
            or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
            or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
        raise _native_error('owned credential lifecycle gateway changed')
    return _gateway()['invoke_credential_cleanup'](token, *args, **kwargs)


@dataclass(frozen=True)
class OperationContext:
    operation_id: str
    invocation_id: str
    request_sha256: str
    source_policy_sha256: str
    scope: object
    generation: str | None
    sink: object = field(repr=False, compare=False)
    clock: object = field(default=runtime_clock_sample, repr=False, compare=False)
    producer_id: str = field(default_factory=lambda: uuid4().hex)
    binding_evidence: bytes | None = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        (_native_type, _native_len, _native_any, _native_zip, _native_error,
         _native_getattr, _native_str, _native_bool, _native_entries,
         _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
        for _native_name, _native_value in _native_entries:
            if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                    or _native_builtin_namespace.get(_native_name) is not _native_value):
                raise _native_error('actual credential caller scalar dispatch changed')
        for name in ('operation_id', 'invocation_id', 'producer_id'):
            _token(getattr(self, name))
        _token(self.generation, nullable=True)
        _hash(self.request_sha256)
        _hash(self.source_policy_sha256)
        scope = dict(self.scope)
        if 'scope_version' in scope:
            (_native_type, _native_len, _native_any, _native_zip, _native_error,
             _native_getattr, _native_str, _native_bool, _native_entries,
             _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
            for _native_name, _native_value in _native_entries:
                if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                        or _native_builtin_namespace.get(_native_name) is not _native_value):
                    raise _native_error('actual credential caller scalar dispatch changed')
            _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
            if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
                    or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
                    or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
                    or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
                    or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
                raise _native_error('owned credential lifecycle gateway changed')
            _gateway()['validate_credential_capture_scope'](scope)
        else:
            if set(scope) != {'bot', 'mode', 'venue', 'market_type', 'account_scope'}:
                raise ValueError('original persistence needs an explicit complete scope')
            if (scope['bot'] not in {'FUTREND', 'FUTURES', 'CROSS', 'SPOT', 'TREND'}
                    or scope['mode'] not in {'SIM', 'LIVE'} or scope['market_type'] not in {'spot', 'swap'}):
                raise ValueError('invalid original persistence scope')
            _token(scope['venue'])
            _token(scope['account_scope'], nullable=True)
            if scope['venue'] != scope['venue'].lower():
                raise ValueError('original venue must be canonical')
        if type(self.sink) is not ReceiptQueue or not callable(self.clock):
            raise ValueError('original persistence requires explicit sink and clock')
        if self.binding_evidence is not None:
            if (type(self.binding_evidence) is not bytes or not 0 < len(self.binding_evidence) <= MAX_FACT_BYTES
                    or canonical(json.loads(self.binding_evidence)) != self.binding_evidence):
                raise ValueError('original binding evidence needs bounded canonical frozen bytes')
        object.__setattr__(self, 'scope', MappingProxyType(scope))


@contextmanager
def original_operation(context):
    if type(context) is not OperationContext:
        raise TypeError('expected an immutable original operation context')
    token = _ACTIVE.set(_Activation(context, uuid4().hex))
    try:
        yield context
    finally:
        _ACTIVE.reset(token)


@dataclass(frozen=True)
class _Activation:
    context: OperationContext
    identity: str


@dataclass(frozen=True)
class _Prepared:
    context: OperationContext
    kind: str
    record_id: str
    writer_id: str
    fact_bytes: bytes
    before: ClockSample | None
    thread_id: int
    activation_id: str
    runtime_binding: object = field(default=None, repr=False, compare=False)
    used: object = field(default_factory=threading.Event, repr=False, compare=False)


class _RecoveryReadReplayError(BaseException):
    """An isolated replay mismatch must bypass optional runtime observers."""


@dataclass(frozen=True)
class _RecoveryReadReplay:
    session: object
    token: object
    connection: object
    frame: object
    thread_id: int


def _recovery_read_replay():
    # A live receipt hook must never import or initialize an offline engine.
    module = sys.modules.get('trading.original_close_capture')
    session = module._CLOSE.get() if module is not None else None
    if session is None or getattr(session, 'replay_mode', False) is not True:
        return None
    if getattr(session, 'family', None) != 'recovery':
        return None
    if not session.current():
        raise _RecoveryReadReplayError('accounting read left its isolated recovery')
    return session


def _sample(context):
    try:
        value = context.clock()
        return value if type(value) is ClockSample else None
    except Exception:
        return None


def _prepare(context, kind, writer_id, facts, runtime_binding=None):
    raw = canonical(facts)
    return _Prepared(context, kind, uuid4().hex, writer_id, raw,
                     _sample(context), threading.get_ident(),
                     runtime_binding.activation_id if runtime_binding is not None else _ACTIVE.get().identity,
                     runtime_binding)


def prepare_state_write(writer, revision, snapshot):
    active = _ACTIVE.get()
    runtime = _RUNTIME.get() if active is None else None
    if active is None and runtime is None:
        return None
    try:
        binding = None
        if runtime is not None:
            from trading.original_runtime_capture import bind_state_write
            binding = bind_state_write(runtime, writer, revision, snapshot, sys._getframe(1))
            if binding is None:
                return None
        context = active.context if binding is None else binding.context
        if type(revision) is not int or revision < 0 or type(snapshot) is not dict:
            return None
        if (type(getattr(writer, '_is_futures', None)) is not bool
                or writer._is_futures != (context.scope['market_type'] == 'swap')
                or getattr(writer, '_bot_name', None) not in (
                    (None, context.scope['bot'], context.scope['bot'] + ' (SIM)')
                    if context.scope['mode'] == 'SIM' else (None, context.scope['bot']))):
            return None
        writer_id = getattr(writer, '_original_receipt_writer_nonce', None)
        if writer_id is None:
            writer_id = uuid4().hex
            writer._original_receipt_writer_nonce = writer_id
        return _prepare(context, 'state_file_write_ack', writer_id,
            {'revision': revision, 'snapshot': snapshot, 'snapshot_sha256': digest(snapshot),
             'durability': 'atomic_save_json_file_and_parent_flush_ack'}, binding)
    except Exception:
        if runtime is not None:
            from trading.original_runtime_capture import capture_failed
            capture_failed(runtime)
        return None


def prepare_accounting_commit(connection, trade_id):
    active = _ACTIVE.get()
    runtime = _RUNTIME.get() if active is None else None
    if active is None and runtime is None:
        return None
    try:
        from trading.sim_trade_fragment_availability import TRADE_FIELDS
        if type(trade_id) is not int or trade_id <= 0 or not connection.in_transaction:
            return None
        lengths = [f'COALESCE(length(CAST({name} AS BLOB)),0)' for name in TRADE_FIELDS]
        sql = ('SELECT ' + ','.join(TRADE_FIELDS) + ' FROM trades WHERE id=? AND ('
               + '+'.join(lengths) + ')<=? LIMIT 2')
        rows = connection.execute(sql, (trade_id, MAX_FACT_BYTES)).fetchmany(2)
        if len(rows) != 1:
            return None
        row = dict(zip(TRADE_FIELDS, rows[0]))
        binding = None
        if runtime is not None:
            from trading.original_runtime_capture import bind_accounting_commit
            binding = bind_accounting_commit(runtime, connection, trade_id, row, sys._getframe(1))
            if binding is None:
                return None
        context = active.context if binding is None else binding.context
        scope = context.scope
        expected_bot = scope['bot'] + (' (SIM)' if scope['mode'] == 'SIM' else '')
        if (row['bot_name'] != expected_bot or type(row['is_sim']) is not int
                or row['is_sim'] != (scope['mode'] == 'SIM')
                or row['is_futures'] != (scope['market_type'] == 'swap')
                or (context.generation is not None and row['entry_id'] != context.generation)):
            return None
        synchronous = connection.execute('PRAGMA synchronous').fetchone()[0]
        return _prepare(context, 'accounting_insert_commit_ack', context.producer_id,
            {'trade_id': trade_id, 'trade': row, 'trade_sha256': digest(row),
             'durability': 'sqlite_commit_ack', 'sqlite_synchronous': synchronous,
             'database_generation_verified': False}, binding)
    except Exception:
        if runtime is not None:
            from trading.original_runtime_capture import capture_failed
            capture_failed(runtime)
        return None


def validate_accounting_recovery_facts(facts):
    """Validate a later native read; it never certifies the original insert ACK."""
    from trading.sim_trade_fragment_availability import TRADE_FIELDS
    fields = {'trade_id', 'trade', 'trade_sha256', 'durability', 'sqlite_synchronous',
              'database_generation_verified', 'dedup_read'}
    if (type(facts) is not dict or set(facts) != fields
            or type(facts['trade_id']) is not int or facts['trade_id'] <= 0
            or type(facts['trade']) is not dict or set(facts['trade']) != set(TRADE_FIELDS)
            or type(facts['trade']['id']) is not int
            or facts['trade']['id'] != facts['trade_id']
            or digest(facts['trade']) != facts['trade_sha256']
            or facts['durability'] != 'sqlite_existing_trade_read_ack'
            or type(facts['sqlite_synchronous']) is not int
            or facts['sqlite_synchronous'] not in (0, 1, 2, 3)
            or facts['database_generation_verified'] is not False):
        raise ValueError('invalid original accounting recovery read facts')
    evidence = facts['dedup_read']
    fields = {'schema_version', 'lookup_kind', 'payload_fields', 'observed_payload',
              'requested_payload', 'observed_payload_sha256', 'requested_payload_sha256',
              'payload_match', 'original_insert_ack_verified'}
    if (type(evidence) is not dict or set(evidence) != fields
            or type(evidence['schema_version']) is not int or evidence['schema_version'] != 1
            or type(evidence['lookup_kind']) is not str
            or evidence['lookup_kind'] not in _ACCOUNTING_RECOVERY_LOOKUPS
            or type(evidence['payload_fields']) is not list
            or any(type(name) is not str for name in evidence['payload_fields'])
            or evidence['payload_fields'] != list(ACCOUNTING_RECOVERY_PAYLOAD_FIELDS)
            or evidence['payload_match'] is not True
            or evidence['original_insert_ack_verified'] is not False):
        raise ValueError('invalid original accounting recovery comparison')
    for name in ('observed_payload', 'requested_payload'):
        values = evidence[name]
        if (type(values) is not list or len(values) != len(ACCOUNTING_RECOVERY_PAYLOAD_FIELDS)
                or any(type(value) not in (type(None), str, int, float, bool) for value in values)
                or digest(values) != evidence[name + '_sha256']):
            raise ValueError('invalid original accounting recovery payload')
    # Match exactly the existing SQL projection and its native tuple predicate.
    projected = [0 if name in ('is_partial', 'is_futures') and facts['trade'][name] is None
                 else facts['trade'][name] for name in ACCOUNTING_RECOVERY_PAYLOAD_FIELDS]
    if (tuple(projected) != tuple(evidence['observed_payload'])
            or tuple(evidence['observed_payload']) != tuple(evidence['requested_payload'])):
        raise ValueError('original recovery read differs from its consumed trade')
    canonical(facts)
    return facts


def prepare_accounting_recovery_read(connection, trade_id, observed_payload,
                                     requested_payload, lookup_kind):
    """Prepare only inside the actual schema-6 recovery accounting transaction."""
    runtime = _RUNTIME.get() if _ACTIVE.get() is None else None
    replay = _recovery_read_replay() if runtime is None and _ACTIVE.get() is None else None
    if runtime is None and replay is None:
        return None
    try:
        if runtime is not None:
            from trading.original_runtime_capture import _Invocation, bind_accounting_recovery_read
            if (type(runtime) is not _Invocation or not runtime.current()
                    or not runtime.recorder.recovery_ports
                    or json.loads(runtime.payload)['caller_kind'] != 'private_exit_recovery'):
                return None
        from trading.sim_trade_fragment_availability import TRADE_FIELDS
        if (type(trade_id) is not int or trade_id <= 0 or not connection.in_transaction
                or type(observed_payload) is not tuple or type(requested_payload) is not tuple):
            raise ValueError('original recovery read lacks its active native transaction')
        # Read the same row while the original IMMEDIATE transaction still owns
        # it. This observer never commits, rolls back, or changes financial data.
        lengths = [f'COALESCE(length(CAST({name} AS BLOB)),0)' for name in TRADE_FIELDS]
        sql = ('SELECT ' + ','.join(TRADE_FIELDS) + ' FROM trades WHERE id=? AND ('
               + '+'.join(lengths) + ')<=? LIMIT 2')
        rows = connection.execute(sql, (trade_id, MAX_FACT_BYTES)).fetchmany(2)
        if len(rows) != 1 or not connection.in_transaction:
            raise ValueError('original recovery row or transaction changed')
        row = dict(zip(TRADE_FIELDS, rows[0]))
        evidence = dict(schema_version=1, lookup_kind=lookup_kind,
            payload_fields=list(ACCOUNTING_RECOVERY_PAYLOAD_FIELDS),
            observed_payload=list(observed_payload), requested_payload=list(requested_payload),
            observed_payload_sha256=digest(list(observed_payload)),
            requested_payload_sha256=digest(list(requested_payload)),
            payload_match=True, original_insert_ack_verified=False)
        facts = dict(trade_id=trade_id, trade=row, trade_sha256=digest(row),
            durability='sqlite_existing_trade_read_ack',
            sqlite_synchronous=connection.execute('PRAGMA synchronous').fetchone()[0],
            database_generation_verified=False, dedup_read=evidence)
        validate_accounting_recovery_facts(facts)
        if replay is not None:
            frame = sys._getframe(1)
            token = replay.prepare_accounting_recovery_read(facts, caller_frame=frame)
            return _RecoveryReadReplay(replay, token, connection, frame, threading.get_ident())
        binding = bind_accounting_recovery_read(runtime, connection, trade_id, row,
                                                evidence, sys._getframe(1))
        if binding is None:
            raise ValueError('original recovery read has no native parent binding')
        scope = binding.context.scope
        expected_bot = scope['bot'] + (' (SIM)' if scope['mode'] == 'SIM' else '')
        if (row['bot_name'] != expected_bot or type(row['is_sim']) is not int
                or row['is_sim'] != (scope['mode'] == 'SIM')
                or row['is_futures'] != (scope['market_type'] == 'swap')
                or (binding.context.generation is not None
                    and row['entry_id'] != binding.context.generation)):
            raise ValueError('original recovery row leaves its native scope')
        return _prepare(binding.context, 'accounting_existing_trade_read_ack',
                        binding.context.producer_id, facts, binding)
    except Exception:
        if replay is not None:
            raise _RecoveryReadReplayError('isolated accounting recovery read failed')
        from trading.original_runtime_capture import capture_failed
        capture_failed(runtime)
        return None


def _acknowledge(prepared, kind):
    if prepared is None or type(prepared) is not _Prepared or prepared.kind != kind:
        return
    try:
        # The original hook and its context must still be executing on the
        # creating thread. A queued/replayed token cannot mint another ACK.
        active = _ACTIVE.get()
        if threading.get_ident() != prepared.thread_id:
            return
        if prepared.runtime_binding is not None:
            from trading.original_runtime_capture import RuntimeBinding
            if (active is not None or type(prepared.runtime_binding) is not RuntimeBinding
                    or not prepared.runtime_binding.current(sys._getframe(2))
                    or prepared.runtime_binding.activation_id != prepared.activation_id):
                return
        elif (active is None or active.context is not prepared.context or active.identity != prepared.activation_id):
            return
        if prepared.used.is_set():
            return
        prepared.used.set()
        context = prepared.context
        after = _sample(context)
        continuous = (prepared.before is not None and after is not None
                      and after.monotonic_ns >= prepared.before.monotonic_ns)
        upper = after.upper_ms if continuous else None
        record = {'schema_version': SCHEMA_VERSION, 'record_id': prepared.record_id,
            'kind': kind, 'producer_id': context.producer_id, 'process_id': _PROCESS_ID,
            'writer_id': prepared.writer_id, 'operation_id': context.operation_id,
            'activation_id': prepared.activation_id,
            'invocation_id': context.invocation_id, 'request_sha256': context.request_sha256,
            'source_policy_sha256': context.source_policy_sha256, 'scope': dict(context.scope),
            'generation': context.generation, 'facts': json.loads(prepared.fact_bytes),
            'generation_binding': 'declared_operation_context',
            'facts_sha256': hashlib.sha256(prepared.fact_bytes).hexdigest(),
            'original_ack_monotonic_ns': after.monotonic_ns if after is not None else None,
            'original_ack_upper_ms': upper, 'original_clock_bound_kind': CLOCK_KIND if upper is not None else None,
            'account_truth_verified': False}
        if context.binding_evidence is not None:
            record.update(schema_version=2, binding_evidence=json.loads(context.binding_evidence),
                binding_evidence_sha256=hashlib.sha256(context.binding_evidence).hexdigest())
        canonical(record)
        submitted = ReceiptQueue.submit(context.sink, record)
        if prepared.runtime_binding is not None:
            prepared.runtime_binding.delivered(submitted, record['record_id'], digest(record))
    except Exception:
        # Capture failure leaves the original successful write unchanged.
        if prepared.runtime_binding is not None:
            try:
                from trading.original_runtime_capture import capture_failed
                capture_failed(prepared.runtime_binding.invocation)
            except Exception:
                pass
        return


def acknowledge_state_write(prepared):
    _acknowledge(prepared, 'state_file_write_ack')


def acknowledge_accounting_commit(prepared):
    _acknowledge(prepared, 'accounting_insert_commit_ack')


@dataclass(frozen=True)
class _CashEventPrepared:
    token: object
    connection: object = field(repr=False, compare=False)
    writer_frame: object = field(repr=False, compare=False)


@dataclass(frozen=True)
class _CashTradePrepared:
    token: object
    connection: object = field(repr=False, compare=False)
    writer_frame: object = field(repr=False, compare=False)

    @property
    def record_id(self):
        return self.token.record_id


@dataclass(frozen=True)
class _CashRecoveryPrepared:
    token: object
    kind: str
    connection: object = field(repr=False, compare=False)
    reader_frame: object = field(repr=False, compare=False)


def prepare_futrend_cash_recovery_reads(connection):
    """Actual later SQL reads only, independently of original insert availability."""
    runtime = _RUNTIME.get()
    if _ACTIVE.get() is not None or runtime is None:
        return None
    try:
        import sqlite3
        from trading.original_cash_persistence_capture import _actual_cash_database_frame
        from trading.original_runtime_capture import bind_cash_trade_read, bind_cash_event_read
        from trading.sim_trade_fragment_availability import TRADE_FIELDS
        from trading.futrend_cash_event_schema import RECORD_FIELDS, validate_event_record
        from trading.futrend_cash_receipt_schema import READ_KIND, validate_cash_event_persistence_facts
        from core.database import _read_futrend_cash_descriptor_plan_db
        caller_frame = sys._getframe(1)
        if type(connection) is not sqlite3.Connection or not connection.in_transaction:
            return None
        _actual_cash_database_frame(runtime, connection, caller_frame, reader=True)
        local, prepared = caller_frame.f_locals, []
        synchronous = connection.execute('PRAGMA synchronous').fetchone()[0]
        if local['trade'] is not None:
            trade_id = local['trade']['id']
            lengths = '+'.join(f'COALESCE(length(CAST({key} AS BLOB)),0)' for key in TRADE_FIELDS)
            rows = connection.execute('SELECT ' + ','.join(TRADE_FIELDS)
                + ' FROM trades WHERE id=? AND (' + lengths + ')<=16384 LIMIT 2', (trade_id,)).fetchmany(2)
            if len(rows) != 1:
                raise ValueError('actual retained trade vanished during its read snapshot')
            trade = dict(zip(TRADE_FIELDS, rows[0]))
            observed = [trade[key] for key in ACCOUNTING_RECOVERY_PAYLOAD_FIELDS]
            requested = [local['ready']['payload'][key] for key in ACCOUNTING_RECOVERY_PAYLOAD_FIELDS]
            dedup = dict(schema_version=1, lookup_kind='futrend_cash_wal_exact_payload',
                payload_fields=list(ACCOUNTING_RECOVERY_PAYLOAD_FIELDS), observed_payload=observed,
                requested_payload=requested, observed_payload_sha256=digest(observed),
                requested_payload_sha256=digest(requested), payload_match=True, original_insert_ack_verified=False)
            facts = validate_accounting_recovery_facts(dict(trade_id=trade_id, trade=trade,
                trade_sha256=digest(trade), durability='sqlite_existing_trade_read_ack',
                sqlite_synchronous=synchronous, database_generation_verified=False, dedup_read=dedup))
            binding = bind_cash_trade_read(runtime, connection, trade_id, trade, dedup, caller_frame)
            if binding is None:
                raise ValueError('actual retained trade lacks its original reader binding')
            token = _prepare(binding.context, 'accounting_existing_trade_read_ack',
                binding.context.producer_id, facts, binding)
            prepared.append(_CashRecoveryPrepared(token, 'accounting_existing_trade_read_ack', connection, caller_frame))
        associated = local['associated']
        if type(associated) is not list or len(associated) > 500:
            raise ValueError('bounded actual retained cash event inventory required')
        columns = tuple(sorted(RECORD_FIELDS))
        lengths = '+'.join(f'COALESCE(length(CAST({key} AS BLOB)),0)' for key in columns)
        descriptors = {}
        for original in associated:
            record_id = original['committed_record_id']
            rows = connection.execute('SELECT ' + ','.join(columns)
                + ' FROM futrend_position_cash_events_v1 WHERE committed_record_id=? AND ('
                + lengths + ')<=4096 LIMIT 2', (record_id,)).fetchmany(2)
            if len(rows) != 1:
                raise ValueError('actual retained event vanished during its read snapshot')
            event = validate_event_record(dict(zip(columns, rows[0])))
            if event['batch_sha256'] not in descriptors:
                descriptor, _ = _read_futrend_cash_descriptor_plan_db(connection, event['batch_sha256'])
                descriptors[event['batch_sha256']] = descriptor
            facts = validate_cash_event_persistence_facts(dict(committed_record_id=record_id,
                event=event, event_sha256=digest(event), durable_ref=descriptors[event['batch_sha256']]['durable_ref'],
                durability='sqlite_existing_cash_event_read_ack', sqlite_synchronous=synchronous,
                database_generation_verified=False), recovery_read=True)
            binding = bind_cash_event_read(runtime, connection, record_id, event, caller_frame)
            if binding is None:
                raise ValueError('actual retained event lacks its original reader binding')
            token = _prepare(binding.context, READ_KIND, binding.context.producer_id, facts, binding)
            prepared.append(_CashRecoveryPrepared(token, READ_KIND, connection, caller_frame))
        return tuple(prepared)
    except Exception:
        from trading.original_runtime_capture import capture_failed
        capture_failed(runtime)
        return None


def acknowledge_futrend_cash_recovery_read(prepared):
    """Observe this ended read transaction; never reconstruct an old insert ACK."""
    if type(prepared) is not _CashRecoveryPrepared:
        return
    try:
        if prepared.connection.in_transaction or prepared.reader_frame is not sys._getframe(1):
            return
    except Exception:
        return
    _acknowledge(prepared.token, prepared.kind)


@dataclass(frozen=True)
class _ClosedCashPrepared:
    token: object
    kind: str
    connection: object = field(repr=False, compare=False)
    frame: object = field(repr=False, compare=False)


def prepare_futrend_closed_cash_event_observations(connection, *, recovery_read=False):
    """Observe actual new INSERTs or actual later READs under distinct frames."""
    runtime = _RUNTIME.get()
    if _ACTIVE.get() is not None or runtime is None:
        return None
    try:
        from trading.original_closed_cash_persistence_capture import actual_closed_cash_database_frame
        from trading.original_runtime_capture import bind_closed_cash_event_observation
        from trading.futrend_cash_event_schema import RECORD_FIELDS, validate_event_record
        from trading.futrend_cash_receipt_schema import INSERT_KIND, READ_KIND, validate_cash_event_persistence_facts
        from core.database import _read_futrend_closed_cash_plan_rows_db
        frame = sys._getframe(1)
        actual_closed_cash_database_frame(runtime, connection, frame, recovery_read=recovery_read)
        local = frame.f_locals
        records = local.get('records')
        if type(records) is not list or not 1 <= len(records) <= 500:
            raise ValueError('bounded actual closed operation inventory required')
        selected = _read_futrend_closed_cash_plan_rows_db(connection, anchor=local['anchor'],
            batch_sha256=local['batch_sha256'])
        if selected is None:
            raise ValueError('actual closed operation descriptor disappeared')
        reference = selected['descriptor']['durable_ref']
        columns = tuple(sorted(RECORD_FIELDS))
        lengths = '+'.join(f'COALESCE(length(CAST({key} AS BLOB)),0)' for key in columns)
        synchronous = connection.execute('PRAGMA synchronous').fetchone()[0]
        kind = READ_KIND if recovery_read else INSERT_KIND
        prepared = []
        for original in records:
            record_id = original['committed_record_id']
            rows = connection.execute('SELECT ' + ','.join(columns)
                + ' FROM futrend_position_cash_events_v1 WHERE committed_record_id=? AND ('
                + lengths + ')<=4096 LIMIT 2', (record_id,)).fetchmany(2)
            if len(rows) != 1:
                raise ValueError('actual closed operation record disappeared')
            event = validate_event_record(dict(zip(columns, rows[0])))
            if event['batch_sha256'] != local['batch_sha256']:
                raise ValueError('actual closed operation record belongs to another batch')
            binding = bind_closed_cash_event_observation(runtime, connection, record_id, event,
                frame, recovery_read=recovery_read)
            if binding is None:
                raise ValueError('actual closed persistence parent unavailable')
            facts = validate_cash_event_persistence_facts(dict(committed_record_id=record_id,
                event=event, event_sha256=digest(event), durable_ref=reference,
                durability='sqlite_existing_cash_event_read_ack' if recovery_read else 'sqlite_commit_ack',
                sqlite_synchronous=synchronous, database_generation_verified=False), recovery_read=recovery_read)
            token = _prepare(binding.context, kind, binding.context.producer_id, facts, binding)
            prepared.append(_ClosedCashPrepared(token, kind, connection, frame))
        return tuple(prepared)
    except Exception:
        from trading.original_runtime_capture import capture_failed
        capture_failed(runtime)
        return None


def acknowledge_futrend_closed_cash_event_observation(prepared):
    if type(prepared) is not _ClosedCashPrepared:
        return
    try:
        if prepared.connection.in_transaction or prepared.frame is not sys._getframe(1):
            return
    except Exception:
        return
    _acknowledge(prepared.token, prepared.kind)


def prepare_futrend_cash_trade_commit(connection, trade_id):
    """Existing trade receipt facts, requiring the actual native cash caller."""
    runtime = _RUNTIME.get()
    if _ACTIVE.get() is not None or runtime is None:
        return None
    try:
        import sqlite3
        from trading.sim_trade_fragment_availability import TRADE_FIELDS
        from trading.original_runtime_capture import bind_accounting_commit
        if (not isinstance(connection, sqlite3.Connection) or not connection.in_transaction
                or type(trade_id) is not int or trade_id <= 0):
            return None
        lengths = '+'.join(f'COALESCE(length(CAST({name} AS BLOB)),0)' for name in TRADE_FIELDS)
        rows = connection.execute('SELECT ' + ','.join(TRADE_FIELDS)
            + ' FROM trades WHERE id=? AND (' + lengths + ')<=? LIMIT 2',
            (trade_id, MAX_FACT_BYTES)).fetchmany(2)
        if len(rows) != 1:
            return None
        row = dict(zip(TRADE_FIELDS, rows[0]))
        binding = bind_accounting_commit(runtime, connection, trade_id, row, sys._getframe(1))
        if binding is None:
            return None
        context = binding.context
        if (context.scope['bot'] != 'FUTREND' or context.scope['mode'] != 'LIVE'
                or context.scope['market_type'] != 'swap' or row['bot_name'] != 'FUTREND'
                or type(row['is_sim']) is not int or row['is_sim'] != 0
                or type(row['is_futures']) is not int or row['is_futures'] != 1
                or context.generation != row['entry_id']):
            return None
        synchronous = connection.execute('PRAGMA synchronous').fetchone()[0]
        token = _prepare(context, 'accounting_insert_commit_ack', context.producer_id,
            dict(trade_id=trade_id, trade=row, trade_sha256=digest(row), durability='sqlite_commit_ack',
                sqlite_synchronous=synchronous, database_generation_verified=False), binding)
        return _CashTradePrepared(token, connection, sys._getframe(1))
    except Exception:
        from trading.original_runtime_capture import capture_failed
        capture_failed(runtime)
        return None


def acknowledge_futrend_cash_trade_commit(prepared):
    """Only the actual cash writer may acknowledge its completed transaction."""
    if type(prepared) is not _CashTradePrepared:
        return
    try:
        if prepared.connection.in_transaction or prepared.writer_frame is not sys._getframe(1):
            return
    except Exception:
        return
    _acknowledge(prepared.token, 'accounting_insert_commit_ack')


def prepare_cash_event_commits(connection, committed_record_ids):
    """Prepare actual inserted event records in the original writer transaction.

    A public OperationContext cannot substitute for the new source-bound live
    cash invocation. Missing actual runtime binder therefore fails closed.
    """
    runtime = _RUNTIME.get()
    if _ACTIVE.get() is not None or runtime is None:
        return None
    try:
        import sqlite3
        from trading.futrend_cash_event_schema import RECORD_FIELDS, validate_event_record
        from trading.futrend_cash_receipt_schema import INSERT_KIND, validate_cash_event_persistence_facts
        from trading.original_runtime_capture import bind_cash_event_commit
        from core.database import _read_futrend_cash_descriptor_plan_db
        if (not isinstance(connection, sqlite3.Connection) or not connection.in_transaction
                or type(committed_record_ids) not in (list, tuple) or not 1 <= len(committed_record_ids) <= 500
                or any(type(i) is not int or i <= 0 for i in committed_record_ids)
                or len(set(committed_record_ids)) != len(committed_record_ids)):
            return None
        caller_frame = sys._getframe(1)
        columns = tuple(sorted(RECORD_FIELDS))
        lengths = '+'.join(f'COALESCE(length(CAST({name} AS BLOB)),0)' for name in columns)
        query = ('SELECT ' + ','.join(columns) + ' FROM futrend_position_cash_events_v1 '
            + 'WHERE committed_record_id=? AND (' + lengths + ')<=4096 LIMIT 2')
        synchronous = connection.execute('PRAGMA synchronous').fetchone()[0]
        cached_descriptors, prepared = {}, []
        for record_id in committed_record_ids:
            rows = connection.execute(query, (record_id,)).fetchmany(2)
            if len(rows) != 1:
                return None
            event = validate_event_record(dict(zip(columns, rows[0])))
            batch_key = event['batch_sha256']
            if batch_key not in cached_descriptors:
                descriptor, _ = _read_futrend_cash_descriptor_plan_db(connection, batch_key)
                cached_descriptors[batch_key] = descriptor
            descriptor = cached_descriptors[batch_key]
            binding = bind_cash_event_commit(runtime, connection, record_id, event, caller_frame)
            if binding is None:
                return None
            context = binding.context
            scope = dict(context.scope)
            if (scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE' or scope['market_type'] != 'swap'
                    or scope['venue'] != event['venue'] or context.generation != event['entry_id']
                    or digest({k: scope[k] for k in ('bot', 'mode', 'venue', 'account_scope')}) != event['scope_sha256']):
                return None
            facts = validate_cash_event_persistence_facts(dict(committed_record_id=record_id,
                event=event, event_sha256=digest(event), durable_ref=descriptor['durable_ref'],
                durability='sqlite_commit_ack', sqlite_synchronous=synchronous,
                database_generation_verified=False))
            token = _prepare(context, INSERT_KIND, context.producer_id, facts, binding)
            prepared.append(_CashEventPrepared(token, connection, caller_frame))
        return tuple(prepared)
    except Exception:
        from trading.original_runtime_capture import capture_failed
        capture_failed(runtime)
        return None


def acknowledge_cash_event_commit(prepared):
    """Only after the real original SQLite COMMIT, on the original writer frame."""
    if type(prepared) is not _CashEventPrepared:
        return
    try:
        if prepared.connection.in_transaction or prepared.writer_frame is not sys._getframe(1):
            return
    except Exception:
        return
    from trading.futrend_cash_receipt_schema import INSERT_KIND
    _acknowledge(prepared.token, INSERT_KIND)


def acknowledge_accounting_recovery_read(prepared):
    if type(prepared) is _RecoveryReadReplay:
        if (prepared.session is not _recovery_read_replay()
                or prepared.thread_id != threading.get_ident()
                or prepared.frame is not sys._getframe(1)
                or prepared.connection.in_transaction):
            raise _RecoveryReadReplayError('isolated recovery read has no matching committed transaction')
        prepared.session.acknowledge_accounting_recovery_read(
            prepared.token, caller_frame=sys._getframe(1))
        return
    _acknowledge(prepared, 'accounting_existing_trade_read_ack')


class _CredentialCleanupRole:
    __slots__ = ('__weakref__',)


from weakref import WeakKeyDictionary as _CredentialWeakKeyDictionary
_CREDENTIAL_CLEANUP_ROLES = _CredentialWeakKeyDictionary()
_CREDENTIAL_CLEANUP_SPECS = frozenset((
    ('trading.native_finance_capture', 'release_native_finance_capture'),
    ('trading.native_finance_journal', 'release_native_finance_request_frame'),
    ('trading.native_finance_owner_checkpoint', 'release_native_finance_owner_checkpoint'),
    ('trading.native_owner_write_capture', 'release_native_owner_capture'),
    ('trading.native_owner_write_journal', 'release_native_owner_claim_frame')))


def _register_credential_cleanup_role(policy, module_name, name):
    """Issue an opaque held original release identity during its owning lifecycle."""
    if type(module_name) is not str or type(name) is not str or (module_name, name) not in _CREDENTIAL_CLEANUP_SPECS:
        raise ValueError('closed original cleanup role required')
    module = policy['sys'].modules[module_name]
    if (type(module) is not policy['module_type'] or type(module.__name__) is not str
            or module.__name__ != module_name):
        raise ValueError('exact original cleanup module metadata required')
    candidate = module.__dict__.get(name)
    if (type(candidate) is not policy['function_type'] or type(candidate.__module__) is not str
            or type(candidate.__qualname__) is not str or candidate.__module__ != module_name
            or candidate.__qualname__ != name or candidate.__defaults__ is not None
            or candidate.__kwdefaults__ is not None or candidate.__closure__ is not None):
        raise ValueError('exact original cleanup function metadata required')
    function, binding = policy['origin'](module_name, name)
    if function is not candidate:
        raise ValueError('original cleanup source changed at registration')
    if (function.__defaults__ is not None or function.__kwdefaults__ is not None
            or function.__closure__ is not None or module.__dict__.get(name) is not function):
        raise ValueError('original cleanup function shape required')
    token = object.__new__(_CredentialCleanupRole)
    _CREDENTIAL_CLEANUP_ROLES[token] = (function, function.__code__, function.__globals__, module, name)
    return token


def _invoke_credential_cleanup(policy, token, *args, **kwargs):
    """Invoke only a held original release role; never check or grant a current domain."""
    if type(token) is not _CredentialCleanupRole or token not in _CREDENTIAL_CLEANUP_ROLES:
        raise ValueError('registered original cleanup identity required')
    function, code, namespace, module, name = _CREDENTIAL_CLEANUP_ROLES[token]
    if (type(module) is not policy['module_type'] or type(module.__name__) is not str
            or type(function) is not policy['function_type']
            or type(function.__module__) is not str or type(function.__qualname__) is not str
            or policy['sys'].modules.get(module.__name__) is not module
            or module.__dict__ is not namespace or namespace.get(name) is not function
            or function.__code__ is not code or function.__globals__ is not namespace
            or function.__module__ != module.__name__ or function.__qualname__ != name
            or function.__defaults__ is not None or function.__kwdefaults__ is not None
            or function.__closure__ is not None):
        raise ValueError('held original cleanup role changed')
    return function(*args, **kwargs)


def _create_credential_scope_lifecycle():
    """Existing NativeOrigin bootstrap -> private source-born held-role lifecycle."""
    import builtins, sys, _hashlib
    from types import FunctionType, ModuleType, MappingProxyType
    from trading.native_training_qualification import _origin
    from trading import futures_reduce_fill_ledger as _credential_ledger_dependency
    source_module = 'trading.original_persistence_receipts'
    names = ('_credential_scope_current', '_validate_credential_capture_scope', '_credential_capture_scope',
        '_require_credential_capture_binding', '_register_credential_cleanup_role', '_invoke_credential_cleanup',
        'validate_credential_capture_scope', 'credential_capture_scope', 'require_credential_capture_binding',
        'register_credential_cleanup_role', 'invoke_credential_cleanup', '_token', '_create_credential_scope_lifecycle')
    specs = [(source_module, name) for name in names]
    specs += [('trading.futures_reduce_fill_ledger', 'runtime_scope'),
              ('trading.futures_reduce_fill_ledger', '_text'), ('trading.native_training_qualification', '_origin')]
    roles=[]; functions={}; compiled={}
    for module_name, name in specs:
        module = (_credential_ledger_dependency if module_name == 'trading.futures_reduce_fill_ledger'
                  else sys.modules[module_name])
        if type(module) is not ModuleType or type(module.__name__) is not str or module.__name__ != module_name:
            raise ValueError('exact original credential module metadata required')
        namespace = vars(module); candidate=namespace.get(name)
        if (type(candidate) is not FunctionType or type(candidate.__module__) is not str
                or type(candidate.__qualname__) is not str or candidate.__module__ != module_name
                or candidate.__qualname__ != name or candidate.__closure__ is not None):
            raise ValueError('exact original credential function metadata required')
        kw=candidate.__kwdefaults__
        if kw is not None:
            if type(kw) is not dict or any(type(key) is not str for key in kw):
                raise ValueError('exact native credential keyword keys required')
        function, binding = _origin(module_name, name, compiled=compiled)
        if function is not candidate or function.__globals__ is not namespace:
            raise ValueError('original credential role changed at bootstrap')
        functions[name]=function
        kw=function.__kwdefaults__
        roles.append((module_name,module,namespace,name,function,function.__code__,function.__defaults__,kw,
                      () if kw is None else tuple(kw.items())))
    ledger=sys.modules['trading.futures_reduce_fill_ledger']
    if hashlib.sha256 is not _hashlib.openssl_sha256 or ledger.hashlib is not hashlib:
        raise ValueError('original native credential SHA256 required')
    native_names=('type','dict','set','frozenset','str','int','bool','len','any','ord','getattr','globals','object','zip','vars','tuple','callable','ValueError')
    natives=tuple((name,getattr(builtins,name)) for name in native_names)
    current=functions['_credential_scope_current']
    policy=MappingProxyType(dict(roles=tuple(roles),functions=MappingProxyType(functions),
        current=current,current_head=(current.__code__,current.__globals__),runtime_scope=functions['runtime_scope'],
        text=functions['_text'],origin=functions['_origin'],sha256=_hashlib.openssl_sha256,
        dispatch=((vars(ledger),'_text',functions['_text']),(vars(ledger),'hashlib',hashlib),
                  (vars(hashlib),'sha256',_hashlib.openssl_sha256)),
        builtins=natives,builtins_module=builtins,sys=sys,native_type=type,native_dict=dict,native_len=len,native_error=ValueError,
        native_getattr=getattr,native_str=str,native_bool=bool,
        builtin_namespaces=(globals(),vars(ledger)),module_type=ModuleType,function_type=FunctionType,
        cleanup_class=_CredentialCleanupRole,cleanup_registry=_CREDENTIAL_CLEANUP_ROLES,cleanup_specs=_CREDENTIAL_CLEANUP_SPECS,
        keys=_CREDENTIAL_SCOPE_KEYS,venue_pattern=_CREDENTIAL_VENUE,hash_pattern=_CREDENTIAL_HASH))
    # Factory-proven closure code and its own birth references are held by the
    # actual caller. Public HEAD/POLICY globals are never read or accepted.
    bound={}; heads={}
    def bind(function):
        def call(*args, **kwargs):
            checker=policy['current']; head=policy['current_head']
            if (checker.__code__ is not head[0] or checker.__globals__ is not head[1]
                    or checker.__defaults__ is not None or checker.__kwdefaults__ is not None or checker.__closure__ is not None):
                raise ValueError('original credential role checker changed')
            checker(policy)
            return function(policy, *args, **kwargs)
        return call
    for name in ('validate_credential_capture_scope','credential_capture_scope','require_credential_capture_binding',
                 'register_credential_cleanup_role','invoke_credential_cleanup'):
        call=bind(functions['_'+name]);bound[name]=call
        heads[name]=(call.__code__,call.__globals__,tuple(cell.cell_contents for cell in call.__closure__))
    bound=MappingProxyType(bound);heads=MappingProxyType(heads)
    def gateway():
        checker=policy['current'];head=policy['current_head']
        if (checker.__code__ is not head[0] or checker.__globals__ is not head[1]
                or checker.__defaults__ is not None or checker.__kwdefaults__ is not None or checker.__closure__ is not None):
            raise ValueError('original credential role checker changed')
        checker(policy)
        for name,call in bound.items():
            code,namespace,cells=heads[name]
            if (type(call) is not FunctionType or call.__code__ is not code or call.__globals__ is not namespace
                    or call.__defaults__ is not None or call.__kwdefaults__ is not None or call.__closure__ is None
                    or len(call.__closure__) != len(cells)
                    or any(cell.cell_contents is not expected for cell,expected in zip(call.__closure__,cells))):
                raise ValueError('owned credential function closure changed')
        return bound
    return gateway


# Original source-born credential lifecycle. No lazy/reentrant fallback and no
# per-event source reads. Private birth references have the existing Cap/Recorder
# trust boundary; this is not an all-private-state hostile-Python sandbox.
import sys as _credential_sys
from types import FunctionType as _CredentialFunctionType, CodeType as _CredentialCodeType, ModuleType as _CredentialModuleType
from trading.native_training_qualification import _origin as _credential_origin
import builtins as _credential_builtins
_credential_native_entries = (
    ('type',_credential_builtins.type),('len',_credential_builtins.len),
    ('any',_credential_builtins.any),('zip',_credential_builtins.zip),
    ('ValueError',_credential_builtins.ValueError),('getattr',_credential_builtins.getattr),
    ('str',_credential_builtins.str),('bool',_credential_builtins.bool),
    ('vars',_credential_builtins.vars),('tuple',_credential_builtins.tuple),
    ('globals',_credential_builtins.globals),('dict',_credential_builtins.dict),
    ('set',_credential_builtins.set),('object',_credential_builtins.object),
    ('callable',_credential_builtins.callable))
_CREDENTIAL_CALLER_NATIVE = (_credential_builtins.type,_credential_builtins.len,
    _credential_builtins.any,_credential_builtins.zip,_credential_builtins.ValueError,
    _credential_builtins.getattr,_credential_builtins.str,_credential_builtins.bool,
    _credential_native_entries,_credential_builtins.globals(),_credential_builtins.__dict__,
    _CredentialFunctionType)
(_native_type,_native_len,_native_any,_native_zip,_native_error,
 _native_getattr,_native_str,_native_bool,_native_entries,
 _native_caller_namespace,_native_builtin_namespace,_native_function_type) = _CREDENTIAL_CALLER_NATIVE
for _native_name,_native_value in _native_entries:
    if (_native_caller_namespace.get(_native_name,_native_value) is not _native_value
            or _native_builtin_namespace.get(_native_name) is not _native_value):
        raise _native_error('actual credential caller scalar dispatch changed at lifecycle birth')
_credential_source_module = _credential_sys.modules['trading.original_persistence_receipts']
if _native_type(_credential_source_module) is not _CredentialModuleType:
    raise _native_error('original credential lifecycle module type required')
_credential_factory_candidate = _credential_builtins.vars(_credential_source_module).get('_create_credential_scope_lifecycle')
if (_native_type(_credential_source_module.__name__) is not str
        or _credential_source_module.__name__ != 'trading.original_persistence_receipts'
        or _native_type(_credential_source_module.__file__) is not str
        or _native_type(_credential_factory_candidate) is not _CredentialFunctionType
        or _native_type(_credential_factory_candidate.__module__) is not str
        or _native_type(_credential_factory_candidate.__qualname__) is not str
        or _credential_factory_candidate.__module__ != 'trading.original_persistence_receipts'
        or _credential_factory_candidate.__qualname__ != '_create_credential_scope_lifecycle'
        or _credential_factory_candidate.__defaults__ is not None
        or _credential_factory_candidate.__kwdefaults__ is not None
        or _credential_factory_candidate.__closure__ is not None):
    raise _native_error('original credential lifecycle factory metadata required')
_credential_factory, _credential_factory_source = _credential_origin(
    'trading.original_persistence_receipts', '_create_credential_scope_lifecycle')
if _credential_factory is not _credential_factory_candidate:
    raise _native_error('original credential lifecycle factory alias changed')
_credential_factory_code = _credential_factory.__code__
_credential_factory_globals = _credential_factory.__globals__
_credential_generated_codes = _credential_builtins.tuple(code for code in _credential_factory_code.co_consts
    if _native_type(code) is _CredentialCodeType and code.co_name == 'gateway')
if _native_len(_credential_generated_codes) != 1:
    raise _native_error('original credential lifecycle gateway code required')
_credential_gateway = _credential_factory()
_credential_factory_post, _credential_factory_post_source = _credential_origin(
    'trading.original_persistence_receipts', '_create_credential_scope_lifecycle')
if (_credential_factory_post is not _credential_factory
        or _credential_factory.__code__ is not _credential_factory_code
        or _credential_factory.__globals__ is not _credential_factory_globals
        or _credential_factory.__defaults__ is not None or _credential_factory.__kwdefaults__ is not None
        or _credential_factory.__closure__ is not None
        or _credential_factory_post_source.sha256 != _credential_factory_source.sha256
        or _native_type(_credential_gateway) is not _CredentialFunctionType
        or _credential_gateway.__code__ is not _credential_generated_codes[0]
        or _credential_gateway.__globals__ is not _credential_factory_globals
        or _credential_gateway.__defaults__ is not None or _credential_gateway.__kwdefaults__ is not None
        or _credential_gateway.__closure__ is None):
    raise _native_error('original credential lifecycle factory/gateway changed')
_CREDENTIAL_SOURCE_LIFECYCLE = (_credential_gateway, _credential_gateway.__code__,
    _credential_gateway.__globals__, _credential_builtins.tuple(cell.cell_contents for cell in _credential_gateway.__closure__))
