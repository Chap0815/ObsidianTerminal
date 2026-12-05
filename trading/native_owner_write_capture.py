"""Explicit DEV observation of the original LIVE claim/reservation transaction."""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import math
import os
import sys
import threading
import time
from weakref import WeakKeyDictionary, ref

from trading.native_finance_journal import FinanceJournalFacts

_SEAL = object()
_ACTIVE = ContextVar('native_owner_write_capture', default=None)
_SESSIONS, _TICKETS = WeakKeyDictionary(), WeakKeyDictionary()


class _Token:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('original owner observation identity required')
        return super().__new__(cls)
    def __copy__(self):
        raise TypeError('owner observation identities cannot be copied')
    def __deepcopy__(self, memo):
        raise TypeError('owner observation identities cannot be copied')
    def __reduce_ex__(self, protocol):
        raise TypeError('owner observation identities cannot be serialized')


class NativeOwnerWriteSession(_Token):
    pass


class NativeOwnerCaptureTicket(_Token):
    pass


def _raw(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def _state(session):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if type(session) is not NativeOwnerWriteSession or session not in _SESSIONS:
        raise ValueError('registered native owner session required')
    state = _SESSIONS[session]
    if (state['pid'], state['thread']) != (os.getpid(), threading.get_ident()):
        raise ValueError('native owner session left its process or thread')
    return state


def _host(state):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    host, scope = state['host'], state['scope']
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
        require_credential_capture_binding(host, scope, state['exchange'])
        venue = _native_getattr(state['exchange'], 'id', None)
        bot = _native_getattr(host, 'BOT_NAME', None)
        mode = _native_getattr(host, 'simulation', None)
        state_bot = _native_getattr(state['position_state'], '_bot_name', None)
        state_futures = _native_getattr(state['position_state'], '_is_futures', None)
        if (_native_type(venue) is not _native_str or venue != scope['venue']
                or _native_type(bot) is not _native_str or bot != scope['bot']
                or _native_type(mode) is not _native_bool or mode is not False
                or _native_getattr(host, 'ex', None) is not state['exchange']
                or _native_getattr(host, 'state', None) is not state['position_state']
                or _native_type(state_bot) is not _native_str
                or state_bot != scope['bot']
                or _native_type(state_futures) is not _native_bool
                or state_futures is not True):
            raise _native_error('native owner host scope changed')
        return
    if (getattr(host, 'BOT_NAME', None) != scope['bot']
            or type(getattr(host, 'simulation', None)) is not bool
            or host.simulation != (scope['mode'] == 'SIM')
            or getattr(host, 'ex', None) is not state['exchange']
            or getattr(state['exchange'], 'id', None) != scope['venue']
            or getattr(host, 'state', None) is not state['position_state']
            or getattr(state['position_state'], '_bot_name', None) != scope['bot']
            or type(getattr(state['position_state'], '_is_futures', None)) is not bool
            or state['position_state']._is_futures != (scope['market_type'] == 'swap')):
        raise ValueError('native owner host scope changed')


def _event(state, phase, detail=None):
    if len(state['events']) >= 1024:
        state['overflow'] = True
        return
    state['events'].append(dict(phase=phase, monotonic_ns=time.monotonic_ns(),
                                detail={} if detail is None else detail))


def _current(state):
    _host(state)
    if time.monotonic() >= state['deadline']:
        raise ValueError('native owner observation deadline elapsed')


@contextmanager
def native_owner_write_session(host, *, connection, journal_capability,
        owner_journal_capability, expected_scope, entry_id, symbol, direction,
        deadline, receipt_context=None, admission_deadline_monotonic=None):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if _ACTIVE.get() is not None or connection.in_transaction:
        raise ValueError('native owner session needs one idle original connection')
    if (type(deadline) not in (int, float) or not math.isfinite(deadline)
            or deadline <= time.monotonic()):
        raise ValueError('finite future native owner deadline required')
    options = {}
    if admission_deadline_monotonic is not None:
        from sqlite_safety import remaining_sqlite_timeout

        remaining_sqlite_timeout(admission_deadline_monotonic)
        options['deadline_monotonic'] = min(deadline, admission_deadline_monotonic)
    from trading.native_finance_receipt_contract import _scope, _text
    if type(expected_scope) is not dict:
        raise ValueError('explicit native owner scope required')
    scope = json.loads(_raw(expected_scope)); _scope(scope)
    _text(entry_id, 64); _text(symbol, 64)
    if direction not in ('LONG', 'SHORT', None):
        raise ValueError('native owner direction required')
    cleanup_releases = {}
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
        register_cleanup = _gateway()['register_credential_cleanup_role']
        for label, module_name, name in (('release_self', 'trading.native_owner_write_capture', 'release_native_owner_capture'), ('release_frame', 'trading.native_owner_write_journal', 'release_native_owner_claim_frame')):
            cleanup_releases[label] = register_cleanup(module_name, name)
    state = dict(cleanup_releases=cleanup_releases, pid=os.getpid(), thread=threading.get_ident(), host=host,
        exchange=getattr(host, 'ex', None), position_state=getattr(host, 'state', None),
        connection=connection, capability=owner_journal_capability, scope=scope,
        native_scope=dict(**scope, entry_id=entry_id, symbol=symbol, direction=direction),
        deadline=deadline, closed=False, overflow=False, tickets=[], events=[],
        observations=[], receipt_binding=None)
    _host(state)
    from trading.native_finance_journal import inspect_native_finance_journal
    from trading.native_owner_write_journal import inspect_native_owner_write_journal
    base = inspect_native_finance_journal(journal_capability, connection=connection, **options).to_native()
    own = inspect_native_owner_write_journal(owner_journal_capability, connection=connection, **options).to_native()
    # Both capabilities must identify this same original physical generation.
    registration = own['generation_registration']
    for key in ('generation_id', 'registration_ref', 'registry_namespace_sha256',
                'database_identity', 'registry_identity'):
        if registration.get(key) != base[key]:
            raise ValueError('native owner and financial generations differ')
    if receipt_context is not None:
        from trading.native_finance_receipt_producer import bind_native_finance_receipts
        state['receipt_binding'] = bind_native_finance_receipts(receipt_context,
            journal_capability=journal_capability, finance_connection=connection, **options)
    if options:
        remaining_sqlite_timeout(options['deadline_monotonic'])
    session = NativeOwnerWriteSession(_SEAL); _SESSIONS[session] = state
    active = _ACTIVE.set(session)
    try:
        yield session
    finally:
        primary = sys.exception(); interruption = None
        try:
            for ticket in tuple(state['tickets']):
                try:
                    if 'scope_version' in state['scope']:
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
                        _gateway()['invoke_credential_cleanup'](state['cleanup_releases']['release_self'], ticket)
                    else:
                        release_native_owner_capture(ticket)
                except BaseException as error:
                    _event(state, 'unavailable', dict(stage='release', error_type=type(error).__name__))
                    if primary is not None:
                        primary.add_note('Native owner capture release: '+type(error).__name__)
                    elif not isinstance(error, Exception) and interruption is None:
                        interruption = error
        finally:
            state['closed'] = True; _ACTIVE.reset(active)
        if interruption is not None:
            raise interruption


def inspect_native_owner_write_session(session):
    state = _state(session)
    return FinanceJournalFacts(_raw(dict(kind='native_owner_write_session_v1', schema_version=1,
        closed=state['closed'], overflow=state['overflow'], retained_cleanup=bool(state['tickets']),
        events=state['events'])))


def native_owner_write_observations(session):
    return tuple(_state(session)['observations'])


def native_owner_write_receipt_binding(session):
    return _state(session)['receipt_binding']


def _ticket(ticket):
    if type(ticket) is not NativeOwnerCaptureTicket or ticket not in _TICKETS:
        raise ValueError('registered native owner capture ticket required')
    value = _TICKETS[ticket]; session = value['session'](); state = _state(session)
    if state['closed'] or _ACTIVE.get() is not session:
        raise ValueError('native owner capture session no longer active')
    return value, state


def prepare_native_owner_capture(connection, actual_claim_params):
    session = _ACTIVE.get()
    if session is None:
        return None
    state = _state(session)
    if state['overflow'] or state['scope']['mode'] != 'LIVE':
        return None
    ticket = NativeOwnerCaptureTicket(_SEAL)
    value = dict(session=ref(session), guard=None, native_ticket=None, reservation_prepared=False,
                 attached=False)
    _TICKETS[ticket] = value; state['tickets'].append(ticket)
    try:
        if state['connection'] is not connection or time.monotonic() >= state['deadline']:
            raise ValueError('native owner capture connection or deadline differs')
        _current(state)
        from trading.native_owner_write_journal import bind_native_owner_claim_frame, prepare_native_owner_claim
        value['guard'] = bind_native_owner_claim_frame(connection, state['capability'], actual_claim_params)
        if state['receipt_binding'] is not None:
            from trading.native_finance_receipt_producer import prepare_native_owner_write_receipt
            prepare_native_owner_write_receipt(state['receipt_binding'], value['guard'], actual_claim_params,
                owner_journal_capability=state['capability'])
        value['native_ticket'] = prepare_native_owner_claim(value['guard'], state['native_scope'])
        _event(state, 'claim_prepared')
        return ticket
    except Exception as error:
        _event(state, 'unavailable', dict(stage='prepare', error_type=type(error).__name__))
        try:
            if 'scope_version' in state['scope']:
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
                _gateway()['invoke_credential_cleanup'](state['cleanup_releases']['release_self'], ticket)
            else:
                release_native_owner_capture(ticket)
        except Exception as cleanup:
            _event(state, 'unavailable', dict(stage='release', error_type=type(cleanup).__name__))
        return None
    except BaseException as primary:
        try:
            if 'scope_version' in state['scope']:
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
                _gateway()['invoke_credential_cleanup'](state['cleanup_releases']['release_self'], ticket)
            else:
                release_native_owner_capture(ticket)
        except BaseException as cleanup:
            primary.add_note('Native owner capture release: '+type(cleanup).__name__)
        raise


def prepare_native_owner_reservation_capture(ticket, actual_reservation_params):
    value, state = _ticket(ticket)
    _current(state)
    from trading.native_owner_write_journal import prepare_native_owner_reservation
    prepare_native_owner_reservation(value['native_ticket'], actual_reservation_params)
    value['reservation_prepared'] = True
    _event(state, 'reservation_prepared')


def attach_native_owner_capture(ticket, claim_cursor, reservation_cursor):
    value, state = _ticket(ticket)
    _current(state)
    from trading.native_owner_write_journal import attach_native_owner_effects
    facts = attach_native_owner_effects(value['native_ticket'], claim_cursor, reservation_cursor)
    value['attached'] = True; _event(state, 'attached', facts.to_native())


def begin_native_owner_capture_commit(ticket):
    value, state = _ticket(ticket)
    _current(state)
    if value['attached']:
        from trading.native_owner_write_journal import begin_native_owner_commit
        begin_native_owner_commit(value['native_ticket'])


def acknowledge_native_owner_capture(ticket):
    value, state = _ticket(ticket)
    _current(state)
    if not value['attached']:
        return
    from trading.native_owner_write_journal import acknowledge_native_owner_commit, inspect_native_owner_write_observation
    observation = acknowledge_native_owner_commit(value['native_ticket'])
    _current(state)
    facts = inspect_native_owner_write_observation(observation).to_native()
    state['observations'].append(observation); _event(state, 'acknowledged', facts)
    if state['receipt_binding'] is not None:
        from trading.native_finance_receipt_producer import enqueue_native_owner_write_observation
        result = enqueue_native_owner_write_observation(state['receipt_binding'], observation)
        _event(state, 'receipt_queued', result.to_native())


def release_native_owner_capture(ticket):
    if type(ticket) is not NativeOwnerCaptureTicket or ticket not in _TICKETS:
        return
    value = _TICKETS[ticket]; state = _state(value['session']())
    if value['guard'] is not None:
        if 'scope_version' in state['scope']:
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
            _gateway()['invoke_credential_cleanup'](state['cleanup_releases']['release_frame'], value['guard'])
        else:
            from trading.native_owner_write_journal import release_native_owner_claim_frame
            release_native_owner_claim_frame(value['guard'])
    state['tickets'].remove(ticket); del _TICKETS[ticket]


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
