"""Explicit DEV observation of the original financial transaction.

The observer never commits, rolls back, retries a trade, or grants account or
serving authority. Its exported records are observations, not capabilities.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import json
import math
import os
import sys
import threading
import time
from weakref import WeakKeyDictionary, ref


_SEAL = object()
_ACTIVE = ContextVar('native_finance_capture_session', default=None)
_SESSIONS = WeakKeyDictionary()
_TICKETS = WeakKeyDictionary()


def _bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


class _Token:
    __slots__ = ('__weakref__',)

    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('original finance capture identity required')
        return super().__new__(cls)

    def __copy__(self):
        raise TypeError('finance capture identities cannot be copied')

    def __deepcopy__(self, memo):
        raise TypeError('finance capture identities cannot be copied')

    def __reduce_ex__(self, protocol):
        raise TypeError('finance capture identities cannot be serialized')


class NativeFinanceCaptureSession(_Token):
    pass


class NativeFinanceCaptureTicket(_Token):
    pass


@dataclass(frozen=True, slots=True)
class NativeFinanceCaptureFacts:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def _state(session, *, cleanup=False):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if type(cleanup) is not bool:
        raise ValueError('explicit finance cleanup mode required')
    if type(session) is not NativeFinanceCaptureSession or session not in _SESSIONS:
        raise ValueError('registered native finance capture session required')
    state = _SESSIONS[session]
    if (state['pid'], state['thread']) != (os.getpid(), threading.get_ident()):
        raise ValueError('native finance capture left its process or thread')
    if not cleanup and 'scope_version' in state['scope']:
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
        require_credential_capture_binding(state['host'], state['scope'], state['credential_exchange'])
    return state


def _event(state, phase, detail=None):
    # A finite session cannot accumulate unbounded observations. Saturation is
    # explicit and must not change the original financial result.
    if len(state['events']) >= 1024:
        state['overflow'] = True
        return
    state['events'].append(dict(phase=phase, monotonic_ns=time.monotonic_ns(),
                                detail={} if detail is None else detail))


@contextmanager
def native_finance_capture_session(host, *, connection, journal_capability,
                                   expected_scope, deadline, receipt_context=None,
                                   spot_owner_observations=(), spot_owner_journal_capability=None,
                                   futures_owner_observations=(), futures_owner_journal_capability=None,
                                   cross_owner_observations=(), cross_owner_journal_capability=None,
                                   futures_cost_callback=None, setup_deadline_monotonic=None):
    """Observe only this explicitly registered connection on its owner thread."""
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if _ACTIVE.get() is not None:
        raise ValueError('nested native finance capture sessions are unavailable')
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError('finite future native finance capture deadline required')
    now = time.monotonic()
    setup_options = {}
    if setup_deadline_monotonic is not None:
        setup_deadline = min(setup_deadline_monotonic, deadline)
        if setup_deadline <= now:
            raise TimeoutError('original finance session setup deadline expired')
        setup_options['deadline_monotonic'] = setup_deadline
    elif deadline <= now:
        raise ValueError('finite future native finance capture deadline required')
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
        require_credential_capture_binding = _credential_functions['require_credential_capture_binding']
        scope = json.loads(_bytes(expected_scope))
        validate_credential_capture_scope(scope)
        require_credential_capture_binding(host, scope, host.ex)
    else:
        keys = {'bot', 'mode', 'venue', 'market_type', 'account_scope'}
        if type(expected_scope) is not dict or set(expected_scope) != keys:
            raise ValueError('closed native finance capture scope required')
        scope = json.loads(_bytes(expected_scope))
        if (scope['bot'] not in ('SPOT', 'TREND', 'FUTREND', 'FUTURES', 'CROSS')
                or scope['mode'] not in ('SIM', 'LIVE')
                or scope['market_type'] not in ('spot', 'swap')
                or type(scope['venue']) is not str or not 0 < len(scope['venue']) <= 32
                or scope['account_scope'] is not None and (
                    type(scope['account_scope']) is not str or not 0 < len(scope['account_scope']) <= 160)):
            raise ValueError('canonical native finance capture scope required')
    from trading.native_finance_journal import inspect_native_finance_journal
    inspect_native_finance_journal(journal_capability, connection=connection, **setup_options)
    if type(spot_owner_observations) is not tuple or len(spot_owner_observations)>128:
        raise ValueError('bounded explicit original spot owner observations required')
    if spot_owner_observations and (scope['bot'] not in ('SPOT','TREND')
            or scope['mode']!='LIVE' or scope['market_type']!='spot'
            or spot_owner_journal_capability is None):
        raise ValueError('original spot owner basis requires its live native journal')
    if type(futures_owner_observations) is not tuple or len(futures_owner_observations)>128:
        raise ValueError('bounded explicit original FUTURES owner observations required')
    if futures_owner_observations and (scope['bot']!='FUTURES' or scope['mode']!='LIVE'
            or scope['market_type']!='swap' or futures_owner_journal_capability is None):
        raise ValueError('original FUTURES owner basis requires its live native journal')
    if type(cross_owner_observations) is not tuple or len(cross_owner_observations)>128:
        raise ValueError('bounded explicit original CROSS owner observations required')
    if cross_owner_observations and (scope['bot']!='CROSS' or scope['mode']!='LIVE'
            or scope['market_type']!='swap' or cross_owner_journal_capability is None):
        raise ValueError('original CROSS owner basis requires its own live native journal')
    if futures_cost_callback is not None:
        from types import MethodType
        from trading.native_training_qualification import _origin
        native_callback,_=_origin('core.original_futures_capture_service',
            'OriginalFuturesCaptureService._on_fragment_cost_observation')
        receiver=getattr(futures_cost_callback,'__self__',None)
        if (scope['bot']!='FUTURES' or scope['market_type']!='swap' or receipt_context is None
                or type(futures_cost_callback) is not MethodType
                or futures_cost_callback.__func__ is not native_callback
                or receiver.host is not host or receiver.connection is not connection
                or receiver.journal_capability is not journal_capability):
            raise ValueError('explicit original FUTURES service cost callback required')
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
        for label, module_name, name in (('release_self', 'trading.native_finance_capture', 'release_native_finance_capture'), ('release_frame', 'trading.native_finance_journal', 'release_native_finance_request_frame'), ('release_checkpoint', 'trading.native_finance_owner_checkpoint', 'release_native_finance_owner_checkpoint')):
            cleanup_releases[label] = register_cleanup(module_name, name)
    receipt_binding = None
    if receipt_context is not None:
        from trading.native_finance_receipt_producer import bind_native_finance_receipts
        receipt_binding = bind_native_finance_receipts(receipt_context,
            journal_capability=journal_capability, finance_connection=connection, **setup_options)
    session = NativeFinanceCaptureSession(_SEAL)
    state = dict(pid=os.getpid(), thread=threading.get_ident(), host=host,
                 connection=connection, capability=journal_capability, scope=scope,
                 credential_exchange=host.ex if 'scope_version' in scope else None, cleanup_releases=cleanup_releases,
                 deadline=deadline, closed=False, events=[], tickets=[], overflow=False,
                 receipt_binding=receipt_binding, commit_observations=[],
                 spot_owner_observations=spot_owner_observations,
                 spot_owner_capability=spot_owner_journal_capability,
                 futures_owner_observations=futures_owner_observations,
                 futures_owner_capability=futures_owner_journal_capability,
                 cross_owner_observations=cross_owner_observations,
                 cross_owner_capability=cross_owner_journal_capability,
                 futures_cost_callback=futures_cost_callback,receipt_context=receipt_context,
                 futures_cost_records=0,futures_cost_bytes=0)
    _SESSIONS[session] = state
    active = _ACTIVE.set(session)
    try:
        yield session
    finally:
        primary = sys.exception()
        interruption = None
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
                        release_native_finance_capture(ticket)
                except BaseException as error:
                    _event(state, 'unavailable', {'stage': 'release',
                                                'error_type': type(error).__name__})
                    if primary is not None:
                        primary.add_note('Native finance capture release: '+type(error).__name__)
                    elif not isinstance(error, Exception) and interruption is None:
                        interruption = error
        finally:
            state['closed'] = True
            _ACTIVE.reset(active)
        if interruption is not None:
            raise interruption


def inspect_native_finance_capture_session(session):
    state = _state(session)
    return NativeFinanceCaptureFacts(_bytes(dict(
        kind='native_finance_capture_session_v1', schema_version=1,
        closed=state['closed'], overflow=state['overflow'],
        retained_cleanup=bool(state['tickets']), events=state['events'])))


def native_finance_capture_observations(session):
    """Original issued objects; exporting session JSON cannot replace them."""
    return tuple(_state(session)['commit_observations'])


def native_finance_capture_receipt_binding(session):
    return _state(session)['receipt_binding']


def _ticket(ticket):
    if type(ticket) is not NativeFinanceCaptureTicket or ticket not in _TICKETS:
        raise ValueError('registered original native finance ticket required')
    value = _TICKETS[ticket]
    session = value['session']()
    state = _state(session)
    if state['closed'] or _ACTIVE.get() is not session:
        raise ValueError('original native finance session is no longer active')
    return value, state


def prepare_native_finance_capture(connection, actual_params):
    session = _ACTIVE.get()
    if session is None:
        return None
    state = _state(session)
    if state['overflow']:
        return None
    if state['connection'] is not connection:
        _event(state, 'unavailable', {'stage': 'prepare', 'reason': 'different_connection'})
        return None
    ticket = NativeFinanceCaptureTicket(_SEAL)
    value = dict(session=ref(session), guard=None, checkpoint=None, native_ticket=None,
                 attached=False)
    _TICKETS[ticket] = value
    state['tickets'].append(ticket)
    try:
        if state['closed'] or time.monotonic() >= state['deadline']:
            raise ValueError('native finance capture deadline elapsed')
        from trading.native_finance_journal import (
            bind_native_finance_request_frame, prepare_native_trade_request, TRADE_COLUMNS)
        value['guard'] = bind_native_finance_request_frame(
            connection, state['capability'], actual_params)
        if state['receipt_binding'] is not None:
            from trading.native_finance_receipt_producer import prepare_native_finance_receipt
            prepare_native_finance_receipt(state['receipt_binding'], value['guard'], actual_params)
        # Optional, isolated DEV source observation. Never financial SQL/ACK.
        if state['futures_cost_callback'] is not None:
            try:
                if state['futures_cost_records']>=1024 or state['futures_cost_bytes']+65536>32*1024*1024:
                    raise ValueError('original FUTURES cost capture lifetime budget exhausted')
                from types import MethodType
                from trading.native_training_qualification import _origin
                callback=state['futures_cost_callback']
                native_callback,_=_origin('core.original_futures_capture_service',
                    'OriginalFuturesCaptureService._on_fragment_cost_observation')
                if type(callback) is not MethodType or callback.__func__ is not native_callback:
                    raise ValueError('original FUTURES service cost callback changed')
                source,_=_origin('trading.original_futures_runtime_capture',
                    'observe_original_futures_fragment_cost')
                observation=source(state['host'],connection=connection,
                    journal_capability=state['capability'],transaction_guard=value['guard'],
                    actual_params=actual_params,expected_scope=state['scope'],
                    context=state['receipt_context'],deadline=state['deadline'])
                inspect_cost,_=_origin('trading.original_futures_runtime_capture',
                    'inspect_original_futures_observation')
                raw=inspect_cost(observation).canonical_bytes
                state['futures_cost_records']+=1;state['futures_cost_bytes']+=len(raw)
                callback(observation)
                post,_=_origin('core.original_futures_capture_service',
                    'OriginalFuturesCaptureService._on_fragment_cost_observation')
                if post is not callback.__func__:
                    raise ValueError('original FUTURES service cost callback changed after publication')
            except Exception as capture_error:
                _event(state,'unavailable',dict(stage='futures_fragment_cost',
                    error_type=type(capture_error).__name__))
        values = dict(zip(TRADE_COLUMNS, actual_params))
        from trading.native_finance_owner_checkpoint import observe_native_finance_owner_checkpoint
        direction = values['position_type']
        if direction not in ('LONG', 'SHORT') and values['is_futures'] == 0:
            direction = 'LONG'
        if state['cross_owner_observations']:
            from trading.native_training_qualification import _origin
            inspect_owner,_=_origin('trading.native_owner_write_journal',
                'inspect_native_owner_write_observation')
            base_symbol,_=_origin('core.database','_base_symbol')
            matches=[]
            for observation in state['cross_owner_observations']:
                owner=inspect_owner(observation).to_native()
                subject=owner['native_scope']
                # The actual CROSS claim argument is FULL; _try_claim's exact
                # SQL operand is already BASE. Neither string alone is an ID.
                if (all(_bytes(subject[key])==_bytes(state['scope'][key])
                        for key in ('bot','mode','venue','market_type','account_scope'))
                        and subject['entry_id']==values['entry_id']
                        and subject['direction']==direction
                        and type(subject['symbol']) is str
                        and base_symbol(subject['symbol'])==values['symbol']
                        and owner['actual_claim_params'][1]==values['symbol']
                        and owner['claim_effect']['symbol']==values['symbol']):
                    matches.append(observation)
            if len(matches)!=1:
                raise ValueError('one exact original CROSS owner epoch required')
            observe_cross,_=_origin('trading.native_cross_owner_checkpoint',
                'observe_native_cross_owner_checkpoint')
            checkpoint=observe_cross(state['host'],connection=connection,
                journal_capability=state['capability'],owner_journal_capability=state['cross_owner_capability'],
                owner_observation=matches[0],expected_scope=state['scope'],entry_id=values['entry_id'],
                symbol=values['symbol'],direction=direction,deadline=state['deadline'],
                transaction_guard=value['guard'],actual_params=actual_params)
        elif state['futures_owner_observations']:
            from trading.native_owner_write_journal import inspect_native_owner_write_observation
            matches=[]
            for observation in state['futures_owner_observations']:
                owner=inspect_native_owner_write_observation(observation).to_native()
                subject=owner['native_scope']
                if (subject['entry_id']==values['entry_id'] and subject['symbol']==values['symbol']
                        and subject['bot']=='FUTURES' and subject['direction']==direction):
                    matches.append(observation)
            if len(matches)!=1:raise ValueError('one exact original FUTURES owner epoch required')
            from trading.native_futures_owner_checkpoint import observe_native_futures_owner_checkpoint
            checkpoint=observe_native_futures_owner_checkpoint(state['host'],connection=connection,
                journal_capability=state['capability'],owner_journal_capability=state['futures_owner_capability'],
                owner_observation=matches[0],expected_scope=state['scope'],entry_id=values['entry_id'],
                symbol=values['symbol'],direction=direction,deadline=state['deadline'],
                transaction_guard=value['guard'],actual_params=actual_params)
        elif state['spot_owner_observations']:
            from trading.native_owner_write_journal import inspect_native_owner_write_observation
            matches=[]
            for observation in state['spot_owner_observations']:
                owner=inspect_native_owner_write_observation(observation).to_native()
                subject=owner['native_scope']
                if (subject['entry_id']==values['entry_id'] and subject['symbol']==values['symbol']
                        and subject['bot']==state['scope']['bot']):
                    matches.append(observation)
            if len(matches)!=1:raise ValueError('one exact original spot owner epoch required')
            from trading.native_spot_owner_checkpoint import observe_native_spot_owner_checkpoint
            checkpoint=observe_native_spot_owner_checkpoint(state['host'],connection=connection,
                journal_capability=state['capability'],owner_journal_capability=state['spot_owner_capability'],
                owner_observation=matches[0],expected_scope=state['scope'],entry_id=values['entry_id'],
                symbol=values['symbol'],direction=direction,deadline=state['deadline'],
                transaction_guard=value['guard'],actual_params=actual_params)
        else:
            checkpoint = observe_native_finance_owner_checkpoint(
                state['host'], connection=connection, journal_capability=state['capability'],
                expected_scope=state['scope'], entry_id=values['entry_id'],
                symbol=values['symbol'], direction=direction, deadline=state['deadline'],
                transaction_guard=value['guard'])
        owner_state = checkpoint.state
        if owner_state == 'observed':
            value['checkpoint'] = checkpoint
        value['native_ticket'] = prepare_native_trade_request(
            connection, state['capability'], actual_params, value['checkpoint'],
            receipt_binding=state['receipt_binding'])
        _event(state, 'prepared', {'owner_checkpoint_state': owner_state})
        if 'scope_version' in state['scope']:
            _state(value['session']())
        return ticket
    except Exception as error:
        _event(state, 'unavailable', {'stage': 'prepare', 'error_type': type(error).__name__})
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
                release_native_finance_capture(ticket)
        except Exception as cleanup:
            _event(state, 'unavailable', {'stage': 'release', 'error_type': type(cleanup).__name__})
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
                release_native_finance_capture(ticket)
        except BaseException as cleanup:
            primary.add_note('Native finance capture release: '+type(cleanup).__name__)
        raise


def attach_native_finance_capture(ticket, actual_trade_id):
    value, state = _ticket(ticket)
    try:
        from trading.native_finance_journal import attach_native_insert_result
        facts = attach_native_insert_result(value['native_ticket'], actual_trade_id)
        value['attached'] = True
        if 'scope_version' in state['scope']:
            _state(value['session']())
        _event(state, 'attached', facts.to_native())
    except Exception as error:
        _event(state, 'unavailable', {'stage': 'attach', 'error_type': type(error).__name__})
        raise


def begin_native_finance_capture_commit(ticket):
    value, state = _ticket(ticket)
    if not value['attached']:
        return
    try:
        from trading.native_finance_journal import begin_native_finance_commit
        begin_native_finance_commit(value['native_ticket'])
        if 'scope_version' in state['scope']:
            _state(value['session']())
    except Exception as error:
        _event(state, 'unavailable', {'stage': 'begin_commit', 'error_type': type(error).__name__})
        raise


def acknowledge_native_finance_capture(ticket):
    value, state = _ticket(ticket)
    if not value['attached']:
        return
    try:
        from trading.native_finance_journal import (
            acknowledge_native_commit, take_native_finance_commit_observation)
        facts = acknowledge_native_commit(value['native_ticket'])
        _event(state, 'acknowledged', facts.to_native())
        observation = take_native_finance_commit_observation(value['native_ticket'])
        if 'scope_version' in state['scope']:
            _state(value['session']())
        if observation is not None:
            state['commit_observations'].append(observation)
            if state['receipt_binding'] is not None:
                from trading.native_finance_receipt_producer import enqueue_native_finance_observation
                emission = enqueue_native_finance_observation(state['receipt_binding'], observation)
                _event(state, 'receipt_queued', emission.to_native())
    except Exception as error:
        _event(state, 'unavailable', {'stage': 'acknowledge', 'error_type': type(error).__name__})
        raise


def release_native_finance_capture(ticket):
    """Drop process-local observations; never alter the financial transaction."""
    if type(ticket) is not NativeFinanceCaptureTicket or ticket not in _TICKETS:
        return
    value = _TICKETS[ticket]
    state = _state(value['session'](), cleanup=True)
    errors = []
    try:
        if value['checkpoint'] is not None and 'scope_version' in state['scope']:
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
            _gateway()['invoke_credential_cleanup'](state['cleanup_releases']['release_checkpoint'], value['checkpoint'])
            value['checkpoint'] = None
        if value['checkpoint'] is not None:
            from trading.native_spot_owner_checkpoint import NativeSpotOwnerCheckpoint,release_native_spot_owner_checkpoint
            from trading.native_futures_owner_checkpoint import NativeFuturesOwnerCheckpoint,release_native_futures_owner_checkpoint
            from trading.native_cross_owner_checkpoint import NativeCrossOwnerCheckpoint
            if type(value['checkpoint']) is NativeCrossOwnerCheckpoint:
                from trading.native_training_qualification import _origin
                release_cross,_=_origin('trading.native_cross_owner_checkpoint','release_native_cross_owner_checkpoint')
                release_cross(value['checkpoint'])
            elif type(value['checkpoint']) is NativeFuturesOwnerCheckpoint:
                release_native_futures_owner_checkpoint(value['checkpoint'])
            elif type(value['checkpoint']) is NativeSpotOwnerCheckpoint:
                release_native_spot_owner_checkpoint(value['checkpoint'])
            else:
                from trading.native_finance_owner_checkpoint import release_native_finance_owner_checkpoint
                release_native_finance_owner_checkpoint(value['checkpoint'])
            value['checkpoint'] = None
    except BaseException as error:
        errors.append(error)
    try:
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
                from trading.native_finance_journal import release_native_finance_request_frame
                release_native_finance_request_frame(value['guard'])
            value['guard'] = value['native_ticket'] = None
    except BaseException as error:
        errors.append(error)
    if not errors:
        state['tickets'].remove(ticket)
        del _TICKETS[ticket]
    else:
        primary = next((error for error in errors if not isinstance(error, Exception)), errors[0])
        for error in errors:
            if error is not primary:
                primary.add_note('Additional native finance release: '+type(error).__name__)
        raise primary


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
