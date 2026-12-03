"""Native current claim/intent observations, without account/source authority.

An idle caller connection is read in an owned snapshot. Existing transactions
are never adopted. Historical insert ACKs and original caller coverage are not
inferred from a current database read, including a database seeded by tests.
"""
from dataclasses import dataclass
import hashlib
import json
import os
import threading
import time
from weakref import WeakKeyDictionary

_SEAL = object()
_CHECKPOINTS = WeakKeyDictionary()
_SCOPE = {'bot', 'venue', 'mode', 'market_type', 'account_scope'}
_FALSE = dict(source_authority_verified=False, account_truth_verified=False,
    original_caller_link_verified=False, original_first_ack_verified=False,
    original_owner_write_verified=False, cash_label_qualified=False, serving_authorized=False)


def _bytes(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False, allow_nan=False).encode('utf8')


def _hash(value):
    return hashlib.sha256(_bytes(value)).hexdigest()


def _text(value, limit=160):
    if (type(value) is not str or not 1 <= len(value) <= limit
            or value != value.strip() or any(ord(c) < 33 or ord(c) == 127 for c in value)):
        raise ValueError('bounded native owner text required')
    return value


class NativeFinanceOwnerCheckpoint:
    __slots__ = ('__weakref__',)

    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('native owner checkpoints cannot be reconstructed')
        return super().__new__(cls)

    @property
    def state(self):
        return 'observed'

    def __copy__(self):
        raise TypeError('native owner checkpoints cannot be copied')

    def __deepcopy__(self, memo):
        raise TypeError('native owner checkpoints cannot be copied')

    def __reduce__(self):
        raise TypeError('native owner checkpoints cannot be serialized')


@dataclass(frozen=True, slots=True)
class NativeFinanceOwnerUnavailable:
    reason_code: str
    state: str = 'unavailable'

    def to_native(self):
        return dict(state=self.state, reason_code=self.reason_code, verification_flags=dict(_FALSE))


@dataclass(frozen=True, slots=True)
class NativeFinanceOwnerFacts:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def _journal(capability, connection):
    from trading.native_finance_journal import inspect_native_finance_journal
    return inspect_native_finance_journal(capability, connection=connection).to_native()


def _host(host, scope, entry_id, symbol):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    state = getattr(host, 'state', None)
    exchange = getattr(host, 'ex', None)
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
        _credential_functions = _gateway()
        require_credential_capture_binding = _credential_functions['require_credential_capture_binding']
        require_credential_capture_binding(host, scope, exchange)
        venue = _native_getattr(exchange, 'id', None)
        bot = _native_getattr(host, 'BOT_NAME', None)
        mode = _native_getattr(host, 'simulation', None)
        state_bot = _native_getattr(state, '_bot_name', None)
        state_futures = _native_getattr(state, '_is_futures', None)
        if (_native_type(venue) is not _native_str or venue != scope['venue']
                or _native_type(bot) is not _native_str or bot != scope['bot']
                or _native_type(mode) is not _native_bool or mode is not False
                or _native_getattr(host, 'ex', None) is not exchange
                or _native_type(state_futures) is not _native_bool
                or state_futures is not True
                or _native_type(state_bot) is not _native_str
                or state_bot != scope['bot']):
            raise _native_error('native owner host scope differs')
        row = state.get(symbol)
        if _native_type(row) is not _native_type({}) or row.get('entry_id') != entry_id:
            raise _native_error('native current entry generation unavailable')
        return state, exchange
    if (getattr(host, 'BOT_NAME', None) != scope['bot']
            or type(getattr(host, 'simulation', None)) is not bool
            or host.simulation != (scope['mode'] == 'SIM')
            or getattr(exchange, 'id', None) != scope['venue']
            or type(getattr(state, '_is_futures', None)) is not bool
            or state._is_futures != (scope['market_type'] == 'swap')
            or getattr(state, '_bot_name', None) != scope['bot']):
        raise ValueError('native owner host scope differs')
    row = state.get(symbol)
    if type(row) is not dict or row.get('entry_id') != entry_id:
        raise ValueError('native current entry generation unavailable')
    return state, exchange


def _host_still_bound(host, scope, entry_id, symbol, state, exchange):
    current_state, current_exchange = _host(host, scope, entry_id, symbol)
    return current_state is state and current_exchange is exchange


def _claim_intent(connection, deadline, scope, entry_id, symbol, direction):
    from trading import expectancy_artifact_store as store
    from core import database
    from trading.native_training_qualification import _origin
    function = database._portfolio_claim_matches_intent_db
    native, binding = _origin(function.__module__, function.__qualname__, {})
    if function is not native:
        raise ValueError('original claim policy unavailable')
    claims = store._sql(connection, deadline,
        "SELECT bot_name,symbol,position_type,state,CASE WHEN length(extra_json)<=65536 "
        "THEN extra_json END FROM main.bot_open_positions WHERE bot_name=? AND symbol=? LIMIT 2",
        (scope['bot'], symbol)).fetchall()
    if len(claims) != 1:
        raise ValueError('current native claim unavailable')
    claim = dict(zip(('bot_name', 'symbol', 'position_type', 'state', 'extra_json'), claims[0]))
    if not function(claim, intent_id=entry_id, bot_name=scope['bot'], symbol=symbol, direction=direction):
        raise ValueError('original claim and entry generation differ')
    fields = ('intent_id', 'bot_name', 'mode', 'symbol', 'direction', 'client_order_id',
              'exchange_order_id', 'status', 'created_at', 'updated_at')
    rows = store._sql(connection, deadline, 'SELECT '+','.join(fields)+
        ' FROM main.order_intents WHERE intent_id=? LIMIT 2', (entry_id,)).fetchall()
    if len(rows) != 1:
        raise ValueError('original entry intent unavailable')
    intent = dict(zip(fields, rows[0]))
    if (intent['intent_id'] != entry_id or intent['bot_name'] != scope['bot']
            or intent['mode'] != 'LIVE' or database._base_symbol(intent['symbol']) != symbol
            or intent['direction'] != direction):
        raise ValueError('native intent scope differs')
    for key in ('client_order_id', 'status'):
        _text(intent[key])
    for key in ('created_at', 'updated_at'):
        timestamp, _ = database._trade_timestamp_db(intent[key], 'native intent '+key)
        if timestamp != intent[key]:
            raise ValueError('native intent timestamp is not canonical')
    if intent['exchange_order_id'] is not None:
        _text(intent['exchange_order_id'])
    # extra_json can contain unrelated state. Retain only its digest and the
    # original policy's exact generation match, never the arbitrary object.
    claim_ref = {key: claim[key] for key in ('bot_name', 'symbol', 'position_type', 'state')}
    claim_ref.update(entry_id=entry_id, extra_json_sha256=hashlib.sha256(claim['extra_json'].encode()).hexdigest())
    return claim_ref, intent, binding.sha256


def observe_native_finance_owner_checkpoint(host, *, connection, journal_capability,
        expected_scope, entry_id, symbol, direction, deadline, transaction_guard=None):
    """Return a sealed read observation or an explicit local unavailable value."""
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    from trading import expectancy_artifact_store as store
    from core import database
    if (type(deadline) not in (int, float) or not time.monotonic() < deadline < float('inf')):
        raise ValueError('finite future native owner deadline required')
    if type(expected_scope) is dict and 'scope_version' in expected_scope:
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
        _credential_functions = _gateway()
        validate_credential_capture_scope = _credential_functions['validate_credential_capture_scope']
        scope = json.loads(_bytes(expected_scope))
        validate_credential_capture_scope(scope)
    else:
        if type(expected_scope) is not dict or set(expected_scope) != _SCOPE:
            raise ValueError('closed native owner scope required')
        scope = json.loads(_bytes(expected_scope))
        for key in _SCOPE - {'account_scope'}:
            _text(scope[key], 32)
        if scope['account_scope'] is not None:
            _text(scope['account_scope'])
    _text(entry_id, 64); _text(symbol, 64)
    if (scope['bot'] not in ('SPOT', 'TREND', 'FUTREND', 'FUTURES', 'CROSS')
            or scope['market_type'] not in ('spot', 'swap') or scope['mode'] not in ('LIVE', 'SIM')
            or direction not in ('LONG', 'SHORT') or database._base_symbol(symbol) != symbol):
        raise ValueError('canonical native owner request required')
    if scope['mode'] != 'LIVE':
        return NativeFinanceOwnerUnavailable('sim_native_owner_checkpoint_not_implemented')
    try:
        state, exchange = _host(host, scope, entry_id, symbol)
        journal = _journal(journal_capability, connection)
    except (ValueError, TypeError):
        return NativeFinanceOwnerUnavailable('native_owner_scope_or_journal_unavailable')
    borrowed = connection.in_transaction
    if borrowed:
        try:
            _request_frame(transaction_guard, connection, journal_capability)
        except (ValueError, TypeError):
            return NativeFinanceOwnerUnavailable('foreign_transaction_or_cursor_owner')
    if id(connection) in store._OWNERS:
        return NativeFinanceOwnerUnavailable('foreign_transaction_or_cursor_owner')
    owner = store._new_owner(connection)
    primary = None
    unavailable = None
    try:
        before = time.monotonic_ns()
        if not borrowed:
            owner['transaction_owned'] = True
            store._sql(connection, deadline, 'BEGIN')
        claim, intent, policy_sha = _claim_intent(connection, deadline, scope, entry_id, symbol, direction)
        if not _host_still_bound(host, scope, entry_id, symbol, state, exchange):
            raise ValueError('native owner identity changed')
        if _journal(journal_capability, connection)['generation_id'] != journal['generation_id']:
            raise ValueError('native finance generation changed')
        if borrowed:
            _request_frame(transaction_guard, connection, journal_capability)
        from trading.original_feature_observation import _sample
        clock = _sample()[0]
        after = time.monotonic_ns()
        if time.monotonic() >= deadline:
            raise ValueError('native owner deadline elapsed')
        facts = dict(schema_version=1, kind='native_finance_owner_checkpoint_v1', scope=scope,
            entry_id=entry_id, symbol=symbol, direction=direction, generation_id=journal['generation_id'],
            journal_registration_ref=journal['registration_ref'], database_identity=journal['database_identity'],
            claim=claim, intent=intent, claim_policy_loaded_sha256=policy_sha,
            observation=dict(monotonic_before_ns=before, monotonic_after_ns=after, clock=clock,
                first_ack_verified=False, snapshot_kind='original_save_trade_db_transaction' if borrowed else 'owned_read_snapshot'),
            verification_flags=dict(current_claim_read_verified=True, **_FALSE))
        facts['owner_checkpoint_sha256'] = _hash(facts)
    except (ValueError, TypeError):
        unavailable = NativeFinanceOwnerUnavailable('native_claim_intent_unavailable')
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            store._cleanup_owned(connection, owner)
        except BaseException as cleanup:
            owner['retained'] = True
            if primary is not None:
                primary.add_note('Native finance owner cleanup retained: '+type(cleanup).__name__)
            else:
                raise
        else:
            store._OWNERS.pop(id(connection), None)
    if unavailable is not None:
        return unavailable
    if len(_CHECKPOINTS) >= 512:
        return NativeFinanceOwnerUnavailable('native_owner_registry_full')
    checkpoint = NativeFinanceOwnerCheckpoint(_SEAL)
    _CHECKPOINTS[checkpoint] = (os.getpid(), threading.get_ident(), host, state, exchange,
        connection, journal_capability, _bytes(facts), deadline, transaction_guard if borrowed else None)
    return checkpoint


def inspect_native_finance_owner_checkpoint(checkpoint, *, connection=None, generation_id=None, transaction_guard=None):
    if type(checkpoint) is not NativeFinanceOwnerCheckpoint or checkpoint not in _CHECKPOINTS:
        raise ValueError('registered native owner checkpoint required')
    pid, thread, host, state, exchange, actual, journal_capability, raw, deadline, guard = _CHECKPOINTS[checkpoint]
    facts = json.loads(raw)
    if (pid != os.getpid() or thread != threading.get_ident() or time.monotonic() >= deadline
            or (connection is not None and connection is not actual)
            or (generation_id is not None and generation_id != facts['generation_id'])
            or (transaction_guard is not None and transaction_guard is not guard)
            or not _host_still_bound(host, facts['scope'], facts['entry_id'], facts['symbol'], state, exchange)
            or _journal(journal_capability, actual)['generation_id'] != facts['generation_id']):
        raise ValueError('native owner checkpoint binding changed')
    if guard is not None:
        _request_frame(guard, actual, journal_capability)
    return NativeFinanceOwnerFacts(raw)


def _request_frame(guard, connection, capability):
    from trading.native_finance_journal import inspect_native_finance_request_frame
    return inspect_native_finance_request_frame(guard, connection=connection, journal_capability=capability)


def release_native_finance_owner_checkpoint(checkpoint):
    """Release only this process/thread's token; never touch SQL or transactions."""
    if type(checkpoint) is not NativeFinanceOwnerCheckpoint:
        raise ValueError('native owner checkpoint required')
    registered = _CHECKPOINTS.get(checkpoint)
    if registered is None:
        return False
    if registered[0] != os.getpid() or registered[1] != threading.get_ident():
        raise ValueError('native owner checkpoint belongs to another process or thread')
    del _CHECKPOINTS[checkpoint]
    return True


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
