"""Observe native close calls; recorded external leaves never execute in replay.

Documents describe this invocation only. They confer no exchange, namespace,
source, persistence-ACK or whole-day authority. Disabled observation calls the
supplied operation directly, without inspecting its operands.
"""
from contextvars import ContextVar
from hashlib import sha256
import json
import inspect
import os
import sys
import threading
import time
from types import FunctionType, MethodType, TracebackType, ModuleType
from uuid import UUID, uuid4

from trading.original_persistence_receipts import _RUNTIME, canonical, digest

_CLOSE = ContextVar('original_close_graph', default=None)
_MAX_RECORDS = 10000


def _native_getattr(owner, name, *default):
    return getattr(owner, name, *default)


def _active():
    session = _CLOSE.get()
    if session is None:
        return None
    if type(session) is NativeCloseSession:
        try:
            if session.current():
                return session
        except Exception:
            pass
        try:
            session.loss()
        except Exception:
            pass
        return None
    # Only explicit offline replay installs another session type. Its scope
    # failure must never fall through into an exchange or other native effect.
    if session.replay_mode is not True or not session.current():
        raise ValueError('offline close left its bound execution scope')
    return session


def close_notification_view(role, args, kwargs):
    """Project only known notification text slots; native operands stay intact."""
    position = {'service.log_event': 0, 'service.send_telegram': 2,
                'host._log_error': 0}.get(role)
    if position is None:
        return args, kwargs
    if type(args) is not tuple or len(args) <= position:
        raise ValueError('native notification text slot is missing')
    value = args[position]
    if type(value) is not str or len(value) > 1048576:
        raise ValueError('unsupported native notification text')
    encoded = value.encode('utf-8')
    if len(encoded) > 1048576:
        raise ValueError('native notification text exceeds its byte budget')
    items = list(args)
    items[position] = {'native_text_sha256': sha256(encoded).hexdigest(),
                       'native_text_bytes': len(encoded)}
    return tuple(items), kwargs


NATIVE_CALL_NOT_DISPATCHED = object()


def invoke_native_close_leaf(
    role, native_function, args, kwargs=None, *, before_native=None, admit_native=None,
):
    if admit_native is not None and (
        role != 'exchange.create_order' or before_native is not None or _active() is not None
    ):
        raise ValueError('dispatch admission requires a standalone native order')
    options = {} if kwargs is None else kwargs
    journal = sys.modules.get('trading.cross_rebalance_journal')
    if journal is not None:
        journal.before_mutation(role, args, options)
    session = _active()
    if session is None:
        # Opt-in selector only: no import, Sourceguard or foreign ContextVar
        # read on the ordinary FUTREND/CROSS/no-capture path.
        futures_ticket = None
        futures_finish = None
        futures_finish_binding = None
        if type(role) is str and role in ('exchange.set_leverage', 'exchange.set_margin_mode',
                'exchange.contractPrivatePostPositionChangeLeverage'):
            module = sys.modules.get('trading.original_futures_runtime_capture')
            if type(module) is ModuleType:
                namespace = vars(module)
                marker = namespace.get('_ADMIN_ACTIVE')
                if type(marker) is threading.local:
                    marked = threading.local.__getattribute__(marker, '__dict__').get('capture')
                    if (marked is not None and type(marked) is namespace.get('OriginalFuturesRuntimeCapture')
                            and vars(marked).get('entry_admin_enabled') is True):
                        try:
                            from trading.native_training_qualification import _origin
                            matcher, _matcher_binding = _origin('trading.loaded_code_identity', 'FrozenFunction.matches')
                            matcher_code = matcher.__code__; matcher_globals = matcher.__globals__
                            matcher_class = matcher_globals.get('FrozenFunction')
                            matcher_module = sys.modules.get('trading.loaded_code_identity')
                            matcher_defaults = matcher.__defaults__; matcher_kwdefaults = matcher.__kwdefaults__
                            if (matcher_module is None or vars(matcher_module) is not matcher_globals
                                    or type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
                                    or matcher_defaults is not None or matcher_kwdefaults is not None or matcher.__closure__ is not None):
                                raise ValueError('original admin matcher source/metadata required')
                            def futures_match(binding, target):
                                if (sys.modules.get('trading.loaded_code_identity') is not matcher_module
                                        or vars(matcher_module) is not matcher_globals or matcher_globals.get('FrozenFunction') is not matcher_class
                                        or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
                                        or matcher.__globals__ is not matcher_globals or matcher.__defaults__ is not matcher_defaults
                                        or matcher.__kwdefaults__ is not matcher_kwdefaults or matcher.__closure__ is not None
                                        or type(binding) is not matcher_class):
                                    raise ValueError('held original admin matcher changed before invocation')
                                return matcher(binding, target)
                            begin, begin_binding = _origin(module.__name__, 'begin_original_futures_entry_admin_call')
                            futures_finish, futures_finish_binding = _origin(module.__name__, 'finish_original_futures_entry_admin_call')
                            if (namespace.get('begin_original_futures_entry_admin_call') is not begin
                                    or namespace.get('finish_original_futures_entry_admin_call') is not futures_finish
                                    or not futures_match(begin_binding, begin) or not futures_match(futures_finish_binding, futures_finish)):
                                raise ValueError('original FUTURES admin dispatch changed')
                            futures_ticket = begin(role, native_function, args, options, inspect.currentframe().f_back)
                            if not futures_match(begin_binding, begin):
                                futures_ticket = None
                        except Exception:
                            futures_ticket = None
        # FUTREND path is reachable only after explicit owner opt-in loaded
        # this module; normal callers incur no new import or SDK access.
        ftr_ticket = None; ftr_finish = None; ftr_match = None; ftr_finish_binding = None
        ftr_module = sys.modules.get('trading.original_futrend_admin_capture')
        ftr_selected=False
        if (futures_ticket is None and type(ftr_module) is ModuleType and type(role) is str
                and role in ('exchange.set_leverage','exchange.contractPrivatePostPositionChangeLeverage')):
            try:
                persistence=sys.modules.get('trading.original_persistence_receipts')
                current=globals().get('_RUNTIME')
                if (type(persistence) is ModuleType and type(current) is ContextVar
                        and vars(persistence).get('_RUNTIME') is current):
                    invocation=ContextVar.get(current)
                    runtime_module=sys.modules.get('trading.original_runtime_capture') if invocation is not None else None
                    invocation_type=vars(runtime_module).get('_Invocation') if type(runtime_module) is ModuleType else None
                    runtime_type=vars(runtime_module).get('RuntimeCapture') if type(runtime_module) is ModuleType else None
                    ftr_selected=(type(invocation_type) is type and type(invocation) is invocation_type
                        and type(runtime_type) is type and type(invocation.recorder) is runtime_type
                        and vars(invocation.recorder).get('_entry_owner_recorder') is not None)
            except Exception:
                ftr_selected=False
        if ftr_selected:
            try:
                from trading.native_training_qualification import _origin
                matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
                matcher_code=matcher.__code__; matcher_globals=matcher.__globals__
                matcher_class=matcher_globals.get('FrozenFunction'); matcher_module=sys.modules.get('trading.loaded_code_identity')
                if (type(matcher_module) is not ModuleType or vars(matcher_module) is not matcher_globals
                        or type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
                        or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
                    raise ValueError('original FUTREND matcher required')
                def ftr_match(binding,target):
                    if (sys.modules.get('trading.loaded_code_identity') is not matcher_module
                            or vars(matcher_module) is not matcher_globals or matcher_globals.get('FrozenFunction') is not matcher_class
                            or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
                            or matcher.__globals__ is not matcher_globals or matcher.__defaults__ is not None
                            or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None or type(binding) is not matcher_class):
                        raise ValueError('held FUTREND admin matcher changed')
                    return matcher(binding,target)
                ftr_match_code=ftr_match.__code__;ftr_match_globals=ftr_match.__globals__
                ftr_match_cells=tuple(c.cell_contents for c in ftr_match.__closure__)
                begin,begin_binding=_origin(ftr_module.__name__,'begin_original_futrend_admin_call')
                ftr_finish,ftr_finish_binding=_origin(ftr_module.__name__,'finish_original_futrend_admin_call')
                if (ftr_match.__code__ is not ftr_match_code or ftr_match.__globals__ is not ftr_match_globals
                        or ftr_match.__defaults__ is not None or ftr_match.__kwdefaults__ is not None
                        or ftr_match.__closure__ is None or len(ftr_match.__closure__)!=len(ftr_match_cells)
                        or any(c.cell_contents is not v for c,v in zip(ftr_match.__closure__,ftr_match_cells,strict=True))
                        or vars(ftr_module).get('begin_original_futrend_admin_call') is not begin
                        or vars(ftr_module).get('finish_original_futrend_admin_call') is not ftr_finish
                        or not ftr_match(begin_binding,begin) or not ftr_match(ftr_finish_binding,ftr_finish)):
                    raise ValueError('original FUTREND admin dispatch changed')
                ftr_ticket=begin(role,native_function,args,options,inspect.currentframe().f_back)
                if (ftr_match.__code__ is not ftr_match_code or ftr_match.__globals__ is not ftr_match_globals
                        or ftr_match.__closure__ is None or len(ftr_match.__closure__)!=len(ftr_match_cells)
                        or any(c.cell_contents is not v for c,v in zip(ftr_match.__closure__,ftr_match_cells,strict=True))
                        or not ftr_match(begin_binding,begin)):ftr_ticket=None
            except Exception:
                ftr_ticket=None
        ticket = None
        try:
            from trading.original_cross_runtime_capture import begin_original_cross_private_call
            ticket = begin_original_cross_private_call(role, native_function, args, options, inspect.currentframe().f_back)
        except Exception:
            pass
        if ticket is not None:
            futures_ticket = None  # Never choose a second owner for one native call.
            ftr_ticket = None
        if admit_native is not None:
            admitted = False
            try:
                admitted = admit_native() is True
            finally:
                if not admitted and ticket is not None:
                    from trading.original_cross_runtime_capture import cancel_original_cross_private_call

                    cancel_original_cross_private_call(ticket)
            if not admitted:
                return NATIVE_CALL_NOT_DISPATCHED
        try:
            if before_native is not None:
                before_native()
            result = native_function(*args, **options)
        except BaseException as primary:
            try:
                from trading.original_cross_runtime_capture import finish_original_cross_private_call
                finish_original_cross_private_call(ticket, error=primary)
            except Exception:
                pass
            except BaseException as cleanup:
                primary.add_note('CROSS private call capture: ' + type(cleanup).__name__)
            try:
                if futures_ticket is not None:
                    if not futures_match(futures_finish_binding, futures_finish):
                        raise ValueError('held FUTURES admin finisher changed before call')
                    futures_finish(futures_ticket, error=primary)
            except Exception:
                pass
            except BaseException as cleanup:
                try:
                    BaseException.add_note(primary, 'FUTURES admin call capture: ' + type(cleanup).__name__)
                except BaseException:
                    pass
            try:
                if ftr_ticket is not None:
                    if (ftr_match.__code__ is not ftr_match_code or ftr_match.__globals__ is not ftr_match_globals
                            or ftr_match.__defaults__ is not None or ftr_match.__kwdefaults__ is not None
                            or ftr_match.__closure__ is None or len(ftr_match.__closure__)!=len(ftr_match_cells)
                            or any(c.cell_contents is not v for c,v in zip(ftr_match.__closure__,ftr_match_cells,strict=True))
                            or not ftr_match(ftr_finish_binding,ftr_finish)):
                        raise ValueError('held FUTREND admin finisher changed')
                    ftr_finish(ftr_ticket,error=primary)
            except Exception:
                pass
            except BaseException as cleanup:
                try: BaseException.add_note(primary,'FUTREND admin capture: '+type(cleanup).__name__)
                except BaseException: pass
            raise
        try:
            from trading.original_cross_runtime_capture import finish_original_cross_private_call
            finish_original_cross_private_call(ticket, result=result)
        except Exception:
            pass
        if (type(role) is str and role == 'exchange.create_order' and type(options) is dict
                and type(options.get('params')) is dict and options['params'].get('reduceOnly') is True):
            cross_state = sys.modules.get('trading.original_cross_state_capture')
            if type(cross_state) is ModuleType:
                try:
                    cross_state.record_original_cross_fragment_submit(native_function, args, options, result)
                except Exception:
                    pass
        if type(role) is str and role in ('exchange.fetch_orders', 'exchange.fetch_closed_orders',
                'exchange.fetch_canceled_orders'):
            cross_state = sys.modules.get('trading.original_cross_state_capture')
            if type(cross_state) is ModuleType:
                try:
                    cross_state.record_original_cross_fragment_history(role, native_function, args, options, result)
                except Exception:
                    pass
        try:
            if futures_ticket is not None:
                if not futures_match(futures_finish_binding, futures_finish):
                    raise ValueError('held FUTURES admin finisher changed before call')
                futures_finish(futures_ticket, result=result)
        except Exception:
            pass
        try:
            if ftr_ticket is not None:
                if (ftr_match.__code__ is not ftr_match_code or ftr_match.__globals__ is not ftr_match_globals
                            or ftr_match.__defaults__ is not None or ftr_match.__kwdefaults__ is not None
                            or ftr_match.__closure__ is None or len(ftr_match.__closure__)!=len(ftr_match_cells)
                            or any(c.cell_contents is not v for c,v in zip(ftr_match.__closure__,ftr_match_cells,strict=True))
                            or not ftr_match(ftr_finish_binding,ftr_finish)):
                        raise ValueError('held FUTREND admin finisher changed')
                ftr_finish(ftr_ticket,result=result)
        except Exception:
            pass
        return result
    if before_native is None:
        return session.invoke(role, native_function, args, options, external=True)
    if type(session) is NativeCloseSession:
        return session.invoke(role, native_function, args, options, external=True, before_native=before_native)
    if (role == 'exchange.fetch_mexc_fair_price' and session.family == 'monitor_row'
            and getattr(session, 'protective_monitor_replay', False) is True):
        return session.invoke_fair_price_dispatch(native_function, args, options, before_native)
    if (role == 'exchange.create_order' and session.family == 'close'
            and getattr(session, 'protective_create_replay', False) is True):
        return session.observe_protective_create_request(native_function, args, options, before_native)
    raise ValueError('deadline-bound native call needs original live execution')


def replay_protective_create_clock():

    session = _CLOSE.get()

    if session is None or getattr(session, 'protective_create_execution', False) is not True:

        return None

    return _active().protective_create_clock()


def uses_recorded_mexc_close_wire() -> bool:
    """Select the native wire for LIVE and the exact recorded wire for replay."""
    session = _active()
    return (session is None or session.replay_mode is not True
            or getattr(session, 'mexc_native_close_replay', False) is True)


def observes_mexc_close_recovery_budget() -> bool:
    session = _active()
    if session is None:
        return False
    if session.family == 'physical_partial_recovery':
        return (session.replay_mode is not True
                or getattr(session, 'mexc_recovery_budget_replay', False) is True)
    return session.family == 'physical_partial' and getattr(session, 'mexc_close_submit_seen', False) is True





def observe_native_close_call(role, native_function, args, kwargs=None):
    """Internal helpers always execute; their observations cannot replace them."""
    options = {} if kwargs is None else kwargs
    session = _active()
    if session is None:
        return native_function(*args, **options)
    return session.invoke(role, native_function, args, options, external=False)


def resolve_native_close_attribute(role, owner, name, *default):
    session = _active()
    if session is None:
        return getattr(owner, name, *default)
    try:
        session.reference_owner(role, owner)
    except Exception:
        if session.replay_mode:
            raise
        session.loss()
        return getattr(owner, name, *default)
    return session.invoke(role, _native_getattr, (owner, name, *default), {}, external=role in {
        'resolve.service.TELEGRAM_TOKEN', 'resolve.service.TELEGRAM_CHAT_ID'})


def observe_native_close_context(factory, args, kwargs=None, *, role, owner=None):
    options = {} if kwargs is None else kwargs
    session = _active()
    if session is None:
        return factory(*args, **options)
    return session.context(factory, args, options, role=role, owner=owner)


class _SecretSlot:
    __slots__ = ('present',)

    def __init__(self, present):
        self.present = present

    def __bool__(self):
        return self.present


def _is_exception(value):
    return any(item is BaseException for item in type.__dict__['__mro__'].__get__(type(value)))


def _position_request_target(host, function):
    """Observe only the exact SDK receiver already returned by native lookup."""
    from trading.original_fetch_port_contract import _bound_target
    module = sys.modules.get('ccxt.base.exchange')
    exchange_class = module.__dict__.get('Exchange') if type(module) is ModuleType else None
    native = vars(exchange_class).get('request') if type(exchange_class) is type else None
    if type(function) is not MethodType or function.__func__ is not native:
        return False
    exchange = inspect.getattr_static(host, 'ex', None)
    wrapper = sys.modules.get('bot_utils.thread_exchange')
    wrapper_class = wrapper.__dict__.get('ThreadLocalExchange') if type(wrapper) is ModuleType else None
    if type(wrapper_class) is not type or type(exchange) is not wrapper_class:
        return _bound_target(exchange, function, 'request')
    tls = inspect.getattr_static(exchange, '_tls', None)
    generation = inspect.getattr_static(exchange, '_clone_generation', None)
    if (type(tls) is not threading.local or type(generation) is not int or generation < 0
            or inspect.getattr_static(exchange, '_closed', None) is not False):
        return False
    local = threading.local.__getattribute__(tls, '__dict__')
    clone = local.get('clone')
    if (clone is None or type(local.get('clone_generation')) is not int
            or local['clone_generation'] != generation or not _bound_target(clone, function, 'request')):
        return False
    return (inspect.getattr_static(exchange, '_closed', None) is False
        and inspect.getattr_static(exchange, '_clone_generation', None) == generation
        and local.get('clone') is clone and local.get('clone_generation') == generation)


def _funding_interval_target(host, function, symbol):
    """Bind the original SDK wrapper AND its virtual Binance provider.

    Inspect only an existing direct receiver/current TLS clone. Never construct
    a client or resolve a proxy method while establishing this observation.
    """
    from trading.native_training_qualification import _origin
    from trading.original_fetch_port_contract import _bound_target
    native, _ = _origin('ccxt.base.exchange', 'Exchange.fetch_funding_interval')
    provider, _ = _origin('ccxt.binance', 'binance.fetch_funding_intervals')
    if type(function) is not MethodType or function.__func__ is not native:
        return False
    exchange = inspect.getattr_static(host, 'ex', None)
    wrapper = sys.modules.get('bot_utils.thread_exchange')
    wrapper_class = wrapper.__dict__.get('ThreadLocalExchange') if type(wrapper) is ModuleType else None
    local, generation = None, None
    if type(wrapper_class) is type and type(exchange) is wrapper_class:
        tls = inspect.getattr_static(exchange, '_tls', None)
        generation = inspect.getattr_static(exchange, '_clone_generation', None)
        if (type(tls) is not threading.local or type(generation) is not int or generation < 0
                or inspect.getattr_static(exchange, '_closed', None) is not False):
            return False
        local = threading.local.__getattribute__(tls, '__dict__')
        receiver = local.get('clone')
        if local.get('clone_generation') != generation:
            return False
    else:
        receiver = exchange
    if (receiver is None or function.__self__ is not receiver
            or not _bound_target(receiver, function, 'fetch_funding_interval')
            or inspect.getattr_static(receiver, 'fetch_funding_intervals', None) is not provider
            or inspect.getattr_static(receiver, 'id', None) != 'binanceusdm'):
        return False
    markets = inspect.getattr_static(receiver, 'markets', None)
    market = markets.get(symbol) if type(markets) is dict and type(symbol) is str else None
    if (type(market) is not dict or market.get('symbol') != symbol or market.get('swap') is not True
            or market.get('linear') is not True or market.get('inverse') is not False
            or market.get('quote') != 'USDT' or market.get('settle') != 'USDT'):
        return False
    return local is None or (inspect.getattr_static(exchange, '_closed', None) is False
        and inspect.getattr_static(exchange, '_clone_generation', None) == generation
        and local.get('clone') is receiver and local.get('clone_generation') == generation)


def _public_funding_response_target(host, function, args, kwargs):
    """The exact original join caller reads only its immediately selected info."""
    from trading.native_training_qualification import _origin
    native, _ = _origin('bot_utils.funding_schedule', '_raw_interval_response')
    caller, _ = _origin('bot_utils.funding_schedule', 'complete_public_funding_schedule')
    if function is not native or type(args) is not tuple or len(args) != 3 or kwargs:
        raise ValueError('original public funding source target or operands differ')
    frame = inspect.currentframe().f_back
    try:
        for _ in range(8):
            if frame is None:
                break
            if frame.f_code is caller.__code__ and frame.f_globals is caller.__globals__:
                values = frame.f_locals
                bindings = values.get('rate_bindings')
                receiver = values.get('receiver')
                market = values.get('market')
                if (values.get('ex') is not inspect.getattr_static(host, 'ex', None)
                        or type(bindings) is not dict or bindings.get('receiver') is not receiver
                        or args[0] is not receiver or type(market) is not dict
                        or args[1] != market.get('id') or args[2] is not values.get('interval_payload')
                        or type(values.get('interval_row')) is not dict
                        or canonical(args[2]) != canonical(values['interval_row'].get('info'))):
                    raise ValueError('public funding source differs from its original join frame')
                verify, _ = _origin('bot_utils.funding_schedule', '_current_bindings')
                verify(values['ex'], bindings)
                if not _funding_interval_target(host, bindings['targets']['interval'][1], values['symbol']):
                    raise ValueError('public funding source lost its native SDK receiver')
                return True
            frame = frame.f_back
        raise ValueError('original public funding join caller is absent')
    finally:
        del frame



def _bitget_funding_rate_target(host,function,symbol):
    from trading.native_training_qualification import _origin
    bind,_=_origin('bot_utils.funding_schedule','_bitget_funding_bindings')
    verify,_=_origin('bot_utils.funding_schedule','_bitget_current')
    ex=inspect.getattr_static(host,'ex',None)
    bindings=bind(ex);verify(ex,bindings)
    expected=bindings['targets']['rate'][1]
    if (type(function)is not MethodType or function.__self__ is not expected.__self__
            or function.__func__ is not expected.__func__):
        raise ValueError('actual original Bitget rate SDK target required')
    markets=inspect.getattr_static(bindings['receiver'],'markets',None)
    market=markets.get(symbol) if type(markets)is dict else None
    if (type(market)is not dict or market.get('symbol')!=symbol or market.get('linear')is not True
            or market.get('inverse')is not False or market.get('type')!='swap'
            or market.get('settle')!='USDT' or market.get('quote')!='USDT'):
        raise ValueError('actual original Bitget rate market differs')
    return True


def _bitget_public_funding_response_target(host,function,args,kwargs):
    from trading.native_training_qualification import _origin
    native,_=_origin('bot_utils.funding_schedule','_bitget_raw_rate_response')
    caller,_=_origin('bot_utils.funding_schedule','read_bitget_public_funding_rate')
    verify,_=_origin('bot_utils.funding_schedule','_bitget_current')
    if function is not native or type(args)is not tuple or len(args)!=3 or kwargs:
        raise ValueError('original Bitget public source target/args differ')
    frame=inspect.currentframe().f_back
    try:
        for _ in range(10):
            if frame is None:break
            if frame.f_code is caller.__code__ and frame.f_globals is caller.__globals__:
                v=frame.f_locals;b=v.get('rate_bindings');row=v.get('row');market=v.get('market')
                if (v.get('ex')is not inspect.getattr_static(host,'ex',None) or type(b)is not dict
                        or b.get('receiver')is not args[0] or v.get('receiver')is not args[0]
                        or type(row)is not dict or type(market)is not dict or market.get('id')!=args[1]
                        or args[2]is not v.get('payload') or canonical(args[2])!=canonical(row.get('info'))):
                    raise ValueError('Bitget source differs from original native caller frame')
                verify(v['ex'],b)
                _bitget_funding_rate_target(host,b['targets']['rate'][1],v['symbol'])
                return True
            frame=frame.f_back
        raise ValueError('original Bitget rate/source caller is absent')
    finally:
        del frame


class _PositionClockBinding:
    def __init__(self, function, *, protective_close=False):
        from types import BuiltinFunctionType
        from trading.loaded_code_identity import _python_identity
        name = 'monotonic' if protective_close else 'monotonic_ns'
        original = time.monotonic if protective_close else time.monotonic_ns
        if (type(function) is not BuiltinFunctionType or function is not original
                or function.__module__ != 'time' or function.__name__ != name):
            raise ValueError('unsupported native position clock target')
        self.function = function
        self.protective_close = protective_close
        self.manifest = {'schema_version': 1,
            'kind': 'native_protective_close_clock_source_v1' if protective_close else 'native_position_cash_clock_source_v1',
            'binding_kind': 'function', 'callable_role': {'module': 'time', 'qualname': name},
            'python': _python_identity(), 'source_authority_verified': False}
        self.sha256 = digest(self.manifest)

    def matches(self, function):
        original = time.monotonic if self.protective_close else time.monotonic_ns

        return function is self.function and function is original


class _MexcExternalOrderBinding:
    """Identity of one original generated Entry, never transport authority."""
    def __init__(self, session, function):
        (_native_type, _native_len, _native_any, _native_zip, _native_error,
         _native_getattr, _native_str, _native_bool, _native_entries,
         _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
        for name, original in _native_entries:
            if (_native_caller_namespace.get(name, original) is not original
                    or _native_builtin_namespace.get(name) is not original):
                raise _native_error('actual credential caller scalar dispatch changed')
        if session.family=='monitor_row':
            birth=session.invocation.monitor_row_frame.roles['_entry_birth']
            if birth is None:raise ValueError('original monitor MEXC Entry birth unavailable')
            self._session,self.function=session,function
            self._thread,self._process=threading.get_ident(),os.getpid()
            self._row_birth=birth
            self._before=self._monitor_snapshot(function)
            self.manifest=dict(birth['manifest'])
            self.sha256=digest(self.manifest)
            return
        from trading.loaded_code_identity import _python_identity
        from importlib import import_module
        before = self._raw_head('trading.loaded_code_identity', 'FrozenFunction.matches')
        matcher, _ = _credential_origin('trading.loaded_code_identity', 'FrozenFunction.matches')
        after = self._raw_head('trading.loaded_code_identity', 'FrozenFunction.matches')
        if matcher is not before[2] or _native_any(a is not b for a, b in _native_zip(before, after)):
            raise _native_error('original generated-target matcher head changed')
        codec = sys.modules.get('trading.loaded_code_identity')
        if _native_type(codec) is not ModuleType:
            raise ValueError('original generated-target matcher module required')
        klass = codec.__dict__.get('FrozenFunction')
        if (_native_type(klass) is not _native_type or klass.__dict__.get('matches') is not matcher
                or matcher.__globals__ is not codec.__dict__ or matcher.__defaults__ is not None
                or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
            raise ValueError('original generated-target matcher required')
        self._matcher_head = matcher, matcher.__code__, matcher.__globals__, codec, klass
        self._helpers = {}
        for key, module_name, name in (
                ('descriptor', 'trading.original_futrend_mexc_admin_descriptor', 'inspect_mexc_admin_descriptor'),
                ('receiver', 'trading.original_futures_public_capture', '_source_receiver'),
                ('router', 'trading.spot_cash_native_collect', '_receiver'),
                ('same_lease', 'trading.spot_cash_native_collect', '_same_lease')):
            import_module(module_name)  # Same import that _origin would perform.
            before = self._raw_head(module_name, name)
            native, binding = _credential_origin(module_name, name)
            after = self._raw_head(module_name, name)
            module = sys.modules.get(module_name)
            if (native is not before[2] or _native_any(a is not b for a, b in _native_zip(before, after))
                    or _native_type(module) is not ModuleType or module.__dict__.get(name) is not native
                    or not self._checked(binding, native)):
                raise ValueError('original generated-target helper required')
            self._helpers[key] = native, binding, module, module_name, name
        # These helpers qualify further original heads internally. Fence and
        # retain those actual aliases before entering their _origin calls too.
        self._origin_dependencies = {}
        for key, roles in (
                ('receiver', (('bot_utils.funding_schedule', '_native_receiver'),)),
                ('router', (('bot_utils.thread_exchange', 'ThreadLocalExchange._get_clone'),
                            ('bot_utils.thread_exchange', 'ThreadLocalExchange.__getattr__')))):
            rows = []
            for module_name, path in roles:
                import_module(module_name)
                rows.append((module_name, path, self._raw_head(module_name, path)))
            self._origin_dependencies[key] = tuple(rows)
        self._session, self.function = session, function
        self._thread, self._process = threading.get_ident(), os.getpid()
        self._before = self._inspect(function)
        data = self._before['descriptor']
        self.manifest = {'schema_version': 1, 'kind': 'native_mexc_external_order_entry_binding_v1',
            'binding_kind': 'bound_method', 'callable_role': {'module': 'ccxt.base.types',
                'qualname': 'Entry.__init__.<locals>.unbound_method'}, 'python': _python_identity(),
            'route': ['order/external/{symbol}/{external_oid}', ['contract', 'private'], 'GET', {'cost': 2}],
            'entry_source_sha256': data['source_sha256'], 'entry_init_sha256': data['entry_init_sha256'],
            'entry_get_sha256': data['entry_get_sha256'], 'closure': 'original_single_entry_descriptor',
            'global_dependencies_verified': False, 'owner_state_verified': False,
            'source_authority_verified': False, 'code_location_bound': False}
        self.sha256 = digest(self.manifest)
        if not self.matches(function):
            raise ValueError('original generated target changed during binding')

    def _raw_head(self, module_name, path):
        native_type, native_len, native_str, native_error = (_CREDENTIAL_CALLER_NATIVE[0],
            _CREDENTIAL_CALLER_NATIVE[1], _CREDENTIAL_CALLER_NATIVE[6], _CREDENTIAL_CALLER_NATIVE[4])
        module = sys.modules.get(module_name)
        if (native_type(module) is not _CredentialModuleType
                or native_type(module.__dict__.get('__name__')) is not native_str
                or native_type(module.__dict__.get('__file__')) is not native_str
                or module.__dict__['__name__'] != module_name):
            raise native_error('native generated-target source module required')
        namespace = module.__dict__
        parts = path.split('.')
        owner = namespace if native_len(parts) == 1 else namespace.get(parts[0])
        if native_len(parts) == 2:
            if (native_type(owner) is not native_type
                    or native_type(owner.__dict__.get('__module__')) is not native_str
                    or native_type(owner.__name__) is not native_str or native_type(owner.__qualname__) is not native_str
                    or owner.__dict__['__module__'] != module_name
                    or owner.__name__ != parts[0] or owner.__qualname__ != parts[0]):
                raise native_error('native generated-target source class required')
            slot = owner.__dict__
        elif native_len(parts) == 1:
            slot = namespace
        else:
            raise native_error('unsupported generated-target source path')
        function = slot.get(parts[-1])
        if (native_type(function) is not _CREDENTIAL_CALLER_NATIVE[11]
                or native_type(function.__module__) is not native_str
                or native_type(function.__qualname__) is not native_str
                or native_type(function.__name__) is not native_str
                or native_type(function.__code__.co_filename) is not native_str
                or function.__module__ != module_name or function.__qualname__ != path
                or function.__name__ != parts[-1] or function.__globals__ is not namespace
                or (function.__defaults__ is not None and native_type(function.__defaults__) is not tuple)
                or (function.__kwdefaults__ is not None and (native_type(function.__kwdefaults__) is not dict
                    or _CREDENTIAL_CALLER_NATIVE[2](native_type(key) is not native_str for key in function.__kwdefaults__)))):
            raise native_error('native generated-target function metadata required')
        return (module, owner, function, function.__code__, namespace,
                function.__defaults__, function.__kwdefaults__, function.__closure__)

    def _checked(self, binding, function):
        matcher, code, namespace, module, klass = self._matcher_head
        raw = self._raw_head('trading.loaded_code_identity', 'FrozenFunction.matches')
        if (raw[2] is not matcher or sys.modules.get('trading.loaded_code_identity') is not module
                or module.__dict__ is not namespace or namespace.get('FrozenFunction') is not klass
                or klass.__dict__.get('matches') is not matcher or matcher.__code__ is not code
                or matcher.__globals__ is not namespace or matcher.__defaults__ is not None
                or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
                or _CREDENTIAL_CALLER_NATIVE[0](binding) is not klass):
            raise ValueError('original generated-target matcher changed')
        return matcher(binding, function)

    def _call(self, key, *args):
        function, binding, module, module_name, name = self._helpers[key]
        raw = self._raw_head(module_name, name)
        if (raw[2] is not function or sys.modules.get(module_name) is not module or module.__dict__.get(name) is not function
                or function.__globals__ is not module.__dict__ or not self._checked(binding, function)):
            raise ValueError('original generated-target helper changed')
        for source_module, path, before in self._origin_dependencies.get(key, ()):
            after = self._raw_head(source_module, path)
            if _CREDENTIAL_CALLER_NATIVE[2](a is not b for a, b in _CREDENTIAL_CALLER_NATIVE[3](before, after)):
                raise ValueError('original generated-target dependency head changed')
        return function(*args)

    def _monitor_snapshot(self,function):
        nt,nf,ns=_CREDENTIAL_CALLER_NATIVE[0],_CREDENTIAL_CALLER_NATIVE[11],_CREDENTIAL_CALLER_NATIVE[6]
        birth=self._row_birth;session=self._session
        if (not session.current() or (threading.get_ident(),os.getpid())!=(self._thread,self._process)
                or nt(function) is not MethodType):
            raise ValueError('actual monitor generated target context required')
        entry=session.invocation.monitor_row_frame.roles['entry_shape'].function(birth,function)
        exchange=inspect.getattr_static(session.host,'ex',None)
        if exchange is not session.invocation.monitor_row_frame.exchange or nt(exchange) is not birth['wrapper_type']:
            raise ValueError('generated monitor target has another router')
        local=inspect.getattr_static(exchange,'_tls',None)
        generation=inspect.getattr_static(exchange,'_clone_generation',None)
        if (nt(local) is not threading.local or nt(generation) is not int
                or inspect.getattr_static(exchange,'_closed',None) is not False
                or inspect.getattr_static(exchange,'_base',None) is not birth['base']):
            raise ValueError('monitor router lease unavailable')
        slots=threading.local.__getattribute__(local,'__dict__')
        receiver=slots.get('clone');current=slots.get('clone_generation')
        if (nt(current) is not int or current!=generation or receiver is not function.__self__
                or nt(receiver) is not birth['sdk_type']):
            raise ValueError('generated monitor target is not its current SDK clone')
        lease=inspect.getattr_static(receiver,'session',None)
        if nt(lease) is not birth['session_type'] or lease.trust_env is not False:
            raise ValueError('original monitor TLS session identity required')
        return exchange,receiver,local,slots,birth['base'],entry,lease,generation

    def _invocation_current(self):
        session = self._session
        if session.replay_mode is True:
            module = sys.modules.get('tools.original_close_graph_replay')
            return (type(module) is ModuleType
                    and type(session) in (module._PhysicalPartialRecoverySession, module._PhysicalPartialSubmitSession)
                    and session.current())
        return session.invocation.current()

    def _inspect(self, function):
        if self._session.family=='monitor_row':return self._monitor_snapshot(function)
        session = self._session
        if (session.family not in ('monitor_row','physical_partial', 'physical_partial_recovery', 'physical_offline')
                or not session.current() or not self._invocation_current()
                or (threading.get_ident(), os.getpid()) != (self._thread, self._process)
                or _CREDENTIAL_CALLER_NATIVE[0](function) is not MethodType):
            raise ValueError('original physical generated target context required')
        exchange = inspect.getattr_static(session.host, 'ex', None)
        wrapper = sys.modules.get('bot_utils.thread_exchange')
        wrapper_class = (wrapper.__dict__.get('ThreadLocalExchange')
                         if _CREDENTIAL_CALLER_NATIVE[0](wrapper) is ModuleType else None)
        if (_CREDENTIAL_CALLER_NATIVE[0](wrapper_class) is not _CREDENTIAL_CALLER_NATIVE[0]
                or _CREDENTIAL_CALLER_NATIVE[0](exchange) is not wrapper_class):
            raise ValueError('original owned TLE required for generated MEXC target')
        receiver, local, generation, receiver_fn, receiver_sha = self._call('receiver', exchange)
        current, lease, profiles = self._call('router', exchange)
        if current is not receiver or local is None or function.__self__ is not receiver:
            raise ValueError('generated target is not the current owned SDK receiver')
        inspected = self._call('descriptor', receiver, function,
                               'exchange.contractPrivateGetOrderExternalSymbolExternalOid')
        if (_CREDENTIAL_CALLER_NATIVE[0](inspected) is not tuple
                or _CREDENTIAL_CALLER_NATIVE[1](inspected) != 2):
            raise ValueError('original MEXC Entry identity tuple required')
        data, entry = inspected
        if (_CREDENTIAL_CALLER_NATIVE[0](data) is not dict
                or _CREDENTIAL_CALLER_NATIVE[0](data.get('kind')) is not _CREDENTIAL_CALLER_NATIVE[6]
                or data['kind'] != 'futrend_mexc_external_order_descriptor_data_v1'
                or inspect.getattr_static(session.host, 'ex', None) is not exchange
                or not self._invocation_current()):
            raise ValueError('generated target left its original owner')
        return {'exchange': exchange, 'receiver': receiver, 'local': local, 'generation': generation,
                'receiver_fn': receiver_fn, 'receiver_sha': receiver_sha,
                'lease': lease, 'profiles': profiles, 'descriptor': data, 'entry': entry}

    def matches(self, function):
        try:
            (_native_type, _native_len, _native_any, _native_zip, _native_error,
             _native_getattr, _native_str, _native_bool, _native_entries,
             _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
            for name, original in _native_entries:
                if (_native_caller_namespace.get(name, original) is not original
                        or _native_builtin_namespace.get(name) is not original):
                    raise _native_error('actual credential caller scalar dispatch changed')
            klass = _MEXC_EXTERNAL_ORDER_CLASS
            if (_native_type(self) is not klass or _MexcExternalOrderBinding is not klass
                    or _native_len(klass.__bases__) != 1 or klass.__bases__[0] is not object
                    or _native_len(klass.__dict__) != _native_len(_MEXC_EXTERNAL_ORDER_NAMESPACE)
                    or _native_any(klass.__dict__.get(name) is not value for name, value in _MEXC_EXTERNAL_ORDER_NAMESPACE)
                    or klass.__new__ is not object.__new__
                    or klass.__getattribute__ is not object.__getattribute__
                    or klass.__setattr__ is not object.__setattr__):
                return False
            for name, head, code, namespace in _MEXC_EXTERNAL_ORDER_HEADS:
                if (klass.__dict__.get(name) is not head or _native_type(head) is not _native_function_type
                        or head.__code__ is not code or head.__globals__ is not namespace
                        or head.__defaults__ is not None or head.__kwdefaults__ is not None
                        or head.__closure__ is not None):
                    return False
            if (_native_type(function) is not MethodType or function.__self__ is not self.function.__self__
                    or function.__func__ is not self.function.__func__):
                return False
            now, before = self._inspect(function), self._before
            if self._session.family=='monitor_row':
                return (all(a is b for a,b in zip(now[:-1],before[:-1]))
                    and type(now[-1]) is int and now[-1]==before[-1]
                    and digest(self.manifest)==self.sha256)
            return (not _native_any(now[name] is not before[name] for name in ('exchange', 'receiver', 'local', 'receiver_fn', 'entry'))
                and now['generation'] == before['generation'] and now['receiver_sha'] == before['receiver_sha']
                and now['profiles'] == before['profiles'] and now['descriptor'] == before['descriptor']
                and self._call('same_lease', before['lease'], now['lease'])
                and digest(self.manifest) == self.sha256)
        except (ValueError, TypeError, RuntimeError, OverflowError, RecursionError):
            return False


_MEXC_EXTERNAL_ORDER_CLASS = _MexcExternalOrderBinding
_MEXC_EXTERNAL_ORDER_NAMESPACE = tuple(_MexcExternalOrderBinding.__dict__.items())
_MEXC_EXTERNAL_ORDER_HEADS = tuple((name, function, function.__code__, function.__globals__)
    for name, function in _MexcExternalOrderBinding.__dict__.items()
    if name in ('__init__', '_raw_head', '_checked', '_call', '_invocation_current', '_inspect', 'matches'))


def freeze_position_clock_target(function):
    return _PositionClockBinding(function)


class NativeCloseSession:
    """One native invocation's bounded, thread-confined observation ledger."""
    replay_mode = False

    def __init__(self, invocation, host, *, family='close'):
        if family == 'cash_worker':
            from trading.original_cash_worker_capture import current_cash_stream_invocation_frame_current
            if current_cash_stream_invocation_frame_current(invocation):
                family = 'current_cash_stream_worker'
        if family == 'closed_cash_worker':
            from trading.original_closed_cash_worker_capture import native_closed_cash_invocation_frame_current
            if native_closed_cash_invocation_frame_current(invocation):
                family = 'native_closed_cash_worker'
        if family not in ('monitor_row', 'startup', 'close', 'recovery', 'physical_partial', 'physical_partial_recovery', 'physical_offline', 'cash_worker', 'current_cash_stream_worker', 'closed_cash_worker', 'native_closed_cash_worker', 'open_funding_worker'):
            raise ValueError('unsupported native graph family')
        self.family = family
        if (family.startswith('physical_') or family in ('monitor_row','startup','cash_worker','current_cash_stream_worker','closed_cash_worker','native_closed_cash_worker','open_funding_worker')) and not _physical_invocation_frame_current(invocation, family):
            raise ValueError('physical graph lacks its actual original wrapper frame')
        from trading.original_document_graph import NativeDocumentPool
        self.invocation, self.host = invocation, host
        self.binding = json.loads(invocation.payload)
        facts=self.binding['caller_facts']
        self.generation=(None if family=='startup' else facts['anchor']['entry_id'] if family in ('closed_cash_worker','native_closed_cash_worker') else facts['row'].get('entry_id'))
        self.thread, self.process = threading.get_ident(), os.getpid()
        self.pool = NativeDocumentPool()
        self.references = {}
        self.secrets = {}
        self.reservation_views = {}
        self.records = []
        self._last_funding_interval = None
        self._last_bitget_rate = None
        self._mexc_close_mode = None
        self.mexc_close_submit_seen = False
        self.failures = 0
        self.root_request_id = None
        self.protective_deadline = None
        self.prepare_nodes = 0
        self.prepare_seconds = 0.
        self.reference(host, 'host')
        if family=='monitor_row':
            self.reference(host.state, 'state')
            self.reference(inspect.getattr_static(host,'ex'), 'exchange')
        if family=='startup':
            self.reference(host.state, 'state')
            self.reference(host.ex, 'exchange')
            event=getattr(host,'_shutdown_event',None)
            if event is not None:self.reference(event,'shutdown_event')
        if (getattr(host, 'BOT_NAME', None) == 'FUTREND'
                and getattr(host, 'simulation', None) is False):
            self.reference(host.state, 'state')

    def current(self):
        return (_CLOSE.get() is self and _RUNTIME.get() is self.invocation
                and self.invocation.recorder.owner is self.host
                and (threading.get_ident(), os.getpid()) == (self.thread, self.process)
                and _physical_invocation_frame_current(self.invocation, self.family))

    def loss(self):
        try:
            from trading.original_runtime_capture import _note
            self.failures = min(_MAX_RECORDS, self.failures + 1)
            _note(self.invocation.recorder, 'capture_failures')
            _note(self.invocation.recorder, 'port_capture_failures')
        except Exception:
            pass

    def reference(self, value, kind, *, role=None):
        previous = self.references.get(id(value))
        if previous is not None:
            if previous[0] is not value or previous[1]['kind'] != kind:
                raise ValueError('native close reference changed kind or identity')
            return previous[1]
        descriptor = self.pool.register_native(value, kind=kind,
            role=role if role is not None else 'native#' + str(len(self.references) + 1))
        self.references[id(value)] = value, descriptor
        return descriptor

    def reference_owner(self, role, owner):
        if role.startswith('resolve.service.'):
            self.reference(owner, 'services')
        elif role.startswith('resolve.host.'):
            if owner is not self.host:
                raise ValueError('close attribute belongs to another host')
            self.reference(owner, 'host')
        elif self.family in ('recovery','monitor_row') and role.startswith('resolve.state.'):
            self.reference(owner, 'state')
        else:
            raise ValueError('unsupported native close attribute role')

    def _prepare(self, value, active=None, depth=0, seen=None):
        outer = active is None
        if outer:
            active, seen = set(), set()
            started = time.monotonic()
            self.prepare_started = started
        else:
            started = None
        try:
            return self._prepare_one(value, active, depth, seen)
        finally:
            if outer:
                self.prepare_seconds += time.monotonic() - started

    def _prepare_one(self, value, active, depth, seen):
        self.prepare_nodes += 1
        if (depth > 64 or self.prepare_nodes > 200000
                or self.prepare_seconds + time.monotonic() - self.prepare_started >= 5.):
            raise ValueError('native close operand preparation budget exceeded')
        typ = type(value)
        if value is None or typ in (str, int, float, bool):
            return
        previous = self.references.get(id(value))
        if previous is not None and previous[0] is value:
            return
        if typ in (FunctionType, MethodType):
            self.reference(value, 'callable')
            return
        if typ is TracebackType:
            self.reference(value, 'traceback')
            return
        if _is_exception(value):
            self.reference(value, 'exception')
            return
        if typ is type and any(item is BaseException for item in type.__dict__['__mro__'].__get__(value)):
            self.reference(value, 'exception_type')
            return
        mapping = sys.modules.get('bot_utils.futures_order')
        known = mapping.__dict__.get('_TradeRecoveryOrder') if type(mapping) is ModuleType else None
        if typ in (dict, list, tuple) or typ is known:
            if id(value) in active:
                raise ValueError('native close operands contain a cycle')
            if id(value) in seen:
                return
            if len(value) > 200000 - self.prepare_nodes:
                raise ValueError('native close operand container exceeds its budget')
            seen.add(id(value))
            active.add(id(value))
            children = dict.values(value) if typ is dict or typ is known else iter(value)
            for child in children:
                self._prepare(child, active, depth + 1, seen)
            active.remove(id(value))

    def _secret(self, name, value):
        if value is not None and type(value) is not str:
            raise ValueError('unsupported native secret slot')
        present = bool(value)
        key = name, present
        if key not in self.secrets:
            marker = _SecretSlot(present)
            self.secrets[key] = marker
            self.reference(marker, 'secret', role=name + (':present' if present else ':absent'))
        return self.secrets[key]

    def _view(self, service, args, kwargs):
        # Only these semantic positions contain credential/config references.
        # Native primitive strings are never globally registered by value.
        if service in ('host.close_position', 'host.handle_exit_recovery_gate'):
            self.reference(args[1], 'services')
        elif service == 'policy.close_inner':
            self.reference(args[1], 'services')
        positions = {'host._close_inner': (8, 9), 'policy.close_inner': (10, 11),
                     'service.send_telegram': (0, 1)}.get(service)
        if positions is not None:
            items = list(args)
            for index, label in zip(positions, ('telegram_token', 'telegram_chat_id')):
                items[index] = self._secret(label, items[index])
            args = tuple(items)
        if service == 'host.physical_partial_tp' and kwargs.get('services') is not None:
            self.reference(kwargs['services'], 'services')
        if service == 'host.physical_partial_recovery':
            self.reference(args[1], 'services')
        if self.family=='startup':
            from trading.original_startup_capture import startup_operands_view
            args,kwargs=startup_operands_view(service,args,kwargs)
        args, kwargs = close_notification_view(service, args, kwargs)
        if service == 'service.record_api_error':
            from trading.original_recovery_capture import reservation_view
            args = tuple(reservation_view(self, value) for value in args)
        self._prepare((args, kwargs))
        return args, kwargs

    def _result_view(self, service, result):
        if self.family=='startup':
            from trading.original_startup_capture import startup_result_view
            result=startup_result_view(service,result)
        if service == 'service.try_consume_api_call':
            from trading.original_recovery_capture import reservation_view
            return reservation_view(self, result)
        if self.family == 'recovery' and service == 'source.telegram_credentials':
            if type(result) is not tuple or len(result) != 2:
                raise ValueError('native recovery credentials changed shape')
            return tuple(self._secret(label, value) for label, value in zip(
                ('telegram_token', 'telegram_chat_id'), result))
        if self.family in ('recovery','startup') and service == 'source.now_utc':
            from datetime import datetime
            if type(result) is not datetime:
                raise ValueError('native recovery clock changed type')
            return {'utc_datetime': result.isoformat()}
        if service == 'resolve.service.TELEGRAM_TOKEN':
            return self._secret('telegram_token', result)
        if service == 'resolve.service.TELEGRAM_CHAT_ID':
            return self._secret('telegram_chat_id', result)
        if service == 'resolve.host.state':
            self.reference(result, 'state')
        elif service == 'resolve.host.ex':
            self.reference(result, 'exchange')
        elif service == 'context.factory':
            self.reference(result, 'context')
        elif service == 'source.uuid4':
            if type(result) is not UUID:
                raise ValueError('native UUID source changed result type')
            return {'uuid': result.hex}
        self._prepare(result)
        return result

    def begin(self, service, function, args, kwargs, *, graph_role='call', context=None,
              binding=None):
        from trading.loaded_code_identity import freeze_function
        from trading.original_close_graph_contract import (build_close_graph_request,
            validate_close_graph_event, CLOSE_GRAPH_KIND, MEXC_CLOSE_SERVICES, PROTECTIVE_CLOSE_CLOCKS)
        if self.family=='monitor_row':
            from trading.original_recovery_graph_contract import monitor_row_family,validate_monitor_row_graph_event
            family=monitor_row_family()
            validate_close_graph_event,CLOSE_GRAPH_KIND=validate_monitor_row_graph_event,family['kind']
        if self.family == 'recovery':
            from trading.original_recovery_graph_contract import (build_recovery_graph_request as build_close_graph_request,
                validate_recovery_graph_event as validate_close_graph_event, RECOVERY_GRAPH_KIND as CLOSE_GRAPH_KIND)
        if self.family=='startup':
            from trading.original_startup_capture import FAMILY as family, validate_startup_graph_event
            validate_close_graph_event,CLOSE_GRAPH_KIND=validate_startup_graph_event,family['kind']
        physical = self.family.startswith('physical_')
        if self.family=='open_funding_worker':
            from trading.original_open_funding_graph_contract import FAMILY as family, validate_open_funding_graph_event
            validate_close_graph_event,CLOSE_GRAPH_KIND=validate_open_funding_graph_event,family['kind']
        if self.family=='native_closed_cash_worker':
            from trading.original_recovery_graph_contract import native_closed_cash_family,validate_native_closed_cash_graph_event
            family=native_closed_cash_family()
            validate_close_graph_event,CLOSE_GRAPH_KIND=validate_native_closed_cash_graph_event,family['kind']
        if self.family=='closed_cash_worker':
            from trading.original_recovery_graph_contract import closed_cash_family,validate_closed_cash_graph_event
            family=closed_cash_family()
            validate_close_graph_event,CLOSE_GRAPH_KIND=validate_closed_cash_graph_event,family['kind']
        if self.family=='current_cash_stream_worker':
            from trading.original_recovery_graph_contract import current_cash_stream_family,validate_current_cash_stream_graph_event
            family=current_cash_stream_family()
            validate_close_graph_event,CLOSE_GRAPH_KIND=validate_current_cash_stream_graph_event,family['kind']
        if self.family=='cash_worker':
            from trading.original_recovery_graph_contract import cash_family,validate_cash_graph_event
            family=cash_family()
            validate_close_graph_event,CLOSE_GRAPH_KIND=validate_cash_graph_event,family['kind']
        if physical:
            from trading.original_recovery_graph_contract import (physical_family, validate_physical_graph_event)
            family = physical_family(self.family)
            validate_close_graph_event, CLOSE_GRAPH_KIND = validate_physical_graph_event, family['kind']
        from trading.original_service_port_capture import _PortActivation, current_port, _observation, _submit, _count
        if not self.current():
            raise ValueError('native close observer left its invocation')
        if service in MEXC_CLOSE_SERVICES:
            import ccxt
            from bot_utils.funding_schedule import _native_receiver
            from config.native_tls_policy import _PinnedSession

            receiver, _, _ = _native_receiver(self.host.ex)
            if (self.family not in ('close', 'physical_partial') or type(function) is not MethodType
                    or type(receiver) is not ccxt.mexc or function.__self__ is not receiver
                    or function.__func__ is not ccxt.mexc.fetch2 or type(receiver.session) is not _PinnedSession
                    or 'scope_version' not in self.invocation.recorder.scope):
                raise ValueError('MEXC close requires its current owned SDK receiver and credential scope')
            prior = self._mexc_close_mode
            self._mexc_close_mode = None
            if service == 'exchange.mexc_close_market_order':
                if (prior is None or prior[0] is not receiver or prior[1] is not receiver.session
                        or prior[2] != args[3].get('positionMode')):
                    raise ValueError('MEXC close order lacks its own authenticated position mode')
                if self.family == 'physical_partial':
                    base = self.binding['caller_facts']['symbol'].split('/')[0]
                    row = self.host.state.get(base)
                    if (type(row) is not dict or row.get('entry_id') != self.generation
                            or row.get('partial_exit_client_order_id') != args[3].get('externalOid')
                            or row.get('partial_exit_requested_amount') != args[3].get('vol')
                            or self.host.state._registry_order_inflight.get(base) != 1):
                        raise ValueError('MEXC native order lacks its durable partial intent and order guard')
                    self.mexc_close_submit_seen = True
        monitor_sdk_snapshot=None
        if self.family=='monitor_row':
            from trading.original_runtime_capture import qualify_monitor_row_target
            monitor_sdk_snapshot=qualify_monitor_row_target(self,service,function,graph_role,context,args,kwargs)
        bitget_predecessor=self._last_bitget_rate
        self._last_bitget_rate=None
        predecessor = self._last_funding_interval
        self._last_funding_interval = None
        if service=='source.bitget_public_funding_rate_response':
            if bitget_predecessor is None:
                raise ValueError('Bitget source has no unconsumed immediate native rate result')
            _bitget_public_funding_response_target(self.host,function,args,kwargs)
        if service == 'source.public_funding_interval_response':
            if predecessor is None:
                raise ValueError('public funding source has no unconsumed immediate SDK result')
            _public_funding_response_target(self.host, function, args, kwargs)
        if service == 'clock.monotonic_ns' and binding is None:
            bound = freeze_position_clock_target(function)
        elif service == 'clock.mexc_fair_price_final_monotonic' and self.family == 'monitor_row' and binding is None:

            bound = _PositionClockBinding(function, protective_close=True)

        elif service in PROTECTIVE_CLOSE_CLOCKS and binding is None:
            from trading.original_close_graph_contract import ROOT_SERVICE, protective_deadline
            parent = current_port(self.invocation)
            request = None if parent is None else parent.request_event()
            parent_role = ROOT_SERVICE if service == 'clock.protective_close_monotonic' else 'policy.close_inner'
            if (self.family != 'close' or request is None or request['request']['service'] != parent_role
                    or self.protective_deadline is None or protective_deadline(request) != self.protective_deadline):
                raise ValueError('protective clock requires its actual deadline-bound Close call')
            bound = _PositionClockBinding(function, protective_close=True)
        elif ((physical or self.family=='monitor_row') and _CREDENTIAL_CALLER_NATIVE[0](service) is _CREDENTIAL_CALLER_NATIVE[6]
                and service == 'exchange.contractPrivateGetOrderExternalSymbolExternalOid' and binding is None):
            (_native_type, _native_len, _native_any, _native_zip, _native_error,
             _native_getattr, _native_str, _native_bool, _native_entries,
             _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
            for name, original in _native_entries:
                if (_native_caller_namespace.get(name, original) is not original
                        or _native_builtin_namespace.get(name) is not original):
                    raise _native_error('actual credential caller scalar dispatch changed')
            klass = _MEXC_EXTERNAL_ORDER_CLASS
            if (_native_type(klass) is not _native_type or _MexcExternalOrderBinding is not klass
                    or _native_len(klass.__bases__) != 1 or klass.__bases__[0] is not object
                    or _native_len(klass.__dict__) != _native_len(_MEXC_EXTERNAL_ORDER_NAMESPACE)
                    or _native_any(klass.__dict__.get(name) is not value for name, value in _MEXC_EXTERNAL_ORDER_NAMESPACE)
                    or klass.__new__ is not object.__new__
                    or klass.__getattribute__ is not object.__getattribute__
                    or klass.__setattr__ is not object.__setattr__):
                raise ValueError('original generated-target class changed')
            for name, head, code, namespace in _MEXC_EXTERNAL_ORDER_HEADS:
                if (klass.__dict__.get(name) is not head or _native_type(head) is not _native_function_type
                        or head.__code__ is not code or head.__globals__ is not namespace
                        or head.__defaults__ is not None or head.__kwdefaults__ is not None
                        or head.__closure__ is not None):
                    raise ValueError('original generated-target method changed')
            bound = klass(self, function)
        elif self.family == 'recovery' and binding is None:
            from trading.original_recovery_capture import freeze_recovery_target
            bound = freeze_recovery_target(service, function)
        else:
            bound = freeze_function(function) if binding is None else binding
        open_funding_port=None
        if self.family=='open_funding_worker' and service!='host.advance_open_funding_row':
            from trading.original_open_funding_capture import _OpenFundingPortFrame, SERVICES
            if service not in SERVICES:
                raise ValueError('unsupported concrete regular OPEN funding leaf')
            open_funding_port=_OpenFundingPortFrame(self,service,function,args,kwargs)
        cash_port=None
        if self.family in ('cash_worker','current_cash_stream_worker','closed_cash_worker','native_closed_cash_worker') and service in (
                'service.try_consume_api_call','service.record_api_error',
                'exchange.request_position_activity','exchange.request_position_funding',
                'clock.availability_time_interval_ms'):
            from trading.original_cash_worker_capture import _CashPortFrame
            if self.family=='current_cash_stream_worker':
                from trading.original_cash_worker_capture import _CurrentCashStreamPortFrame
                cash_port=_CurrentCashStreamPortFrame(self,service,function,args,kwargs)
            elif self.family=='native_closed_cash_worker':
                from trading.original_closed_cash_worker_capture import _NativeClosedCashPortFrame
                cash_port=_NativeClosedCashPortFrame(self,service,function,args,kwargs)
            elif self.family=='closed_cash_worker':
                from trading.original_closed_cash_worker_capture import _ClosedCashPortFrame
                cash_port=_ClosedCashPortFrame(self,service,function,args,kwargs)
            else:
                cash_port=_CashPortFrame(self,service,function,args,kwargs)
        if 'scope_version' in self.invocation.recorder.scope and service.startswith('exchange.') and type(function) is MethodType:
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
            require_credential_capture_binding(self.host, self.invocation.recorder.scope,
                self.invocation.recorder._credential_exchange, receiver=function.__self__)
        receiver = None
        from trading.original_close_graph_contract import PHYSICAL_STATE_SERVICES
        if service in PHYSICAL_STATE_SERVICES:
            from bot_utils.trade_state import TradeState
            if (type(function) is not MethodType or function.__self__ is not self.host.state
                    or type(self.host.state) is not TradeState):
                raise ValueError('physical CAS has another native State owner')
        protective = (_ProtectivePositionFrame(self.host, function)
                      if service == 'exchange.request_protective_positions' else None)
        if service in ('exchange.request_position_funding', 'exchange.request_position_activity', 'exchange.request_protective_positions'):
            if not _position_request_target(self.host, function):
                raise ValueError('position cash request belongs to another native exchange')
        if service == 'exchange.fetch_funding_interval' and (type(args) is not tuple or len(args) != 1 or kwargs
                or not _funding_interval_target(self.host, function, args[0])):
            raise ValueError('funding interval requires its original Binance SDK provider')
        if (service=='exchange.fetch_funding_rate' and type(function)is MethodType
                and inspect.getattr_static(function.__self__,'id',None)=='bitget'):
            if type(args)is not tuple or len(args)!=1 or kwargs:
                raise ValueError('Bitget original rate requires one symbol')
            _bitget_funding_rate_target(self.host,function,args[0])
        if type(function) is MethodType:
            owner = function.__self__
            previous = self.references.get(id(owner))
            if previous is None or previous[0] is not owner:
                if not service.startswith('exchange.'):
                    raise ValueError('native close method receiver was not observed')
                # A native proxy lookup may just have returned its existing
                # thread-local client's method. Observe that actual Self;
                # never probe the proxy or construct/configure another client.
                self.reference(owner, 'exchange')
                previous = self.references[id(owner)]
            receiver = dict(previous[1])
        # Select with held native type/str before any new operand inspection.
        if ((physical or self.family=='monitor_row') and _CREDENTIAL_CALLER_NATIVE[0](service) is _CREDENTIAL_CALLER_NATIVE[6]
                and service == 'service._find_order_by_client_id'):
            (_native_type, _native_len, _native_any, _native_zip, _native_error,
             _native_getattr, _native_str, _native_bool, _native_entries,
             _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
            for _native_name, _native_value in _native_entries:
                if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                        or _native_builtin_namespace.get(_native_name) is not _native_value):
                    raise _native_error('actual credential caller scalar dispatch changed')
            if _native_type(args) is tuple and _native_len(args) == 3:
                # This helper receives the owned proxy as an operand, whereas
                # exchange.* ports already register the actual SDK method Self.
                exchange = inspect.getattr_static(self.host, 'ex', None)
                if args[0] is exchange:
                    wrapper = sys.modules.get('bot_utils.thread_exchange')
                    wrapper_class = (wrapper.__dict__.get('ThreadLocalExchange')
                                     if _native_type(wrapper) is ModuleType else None)
                    if (_native_type(wrapper_class) is _native_type
                            and _native_type(exchange) is wrapper_class
                            and self.invocation.current()
                            and inspect.getattr_static(self.host, 'ex', None) is exchange):
                        self.reference(exchange, 'exchange')
        view_args, view_kwargs = self._view(service, args, kwargs)
        if self.family == 'startup' and receiver is not None:
            # Schema 14 records the actual bound Self explicitly. Registration
            # alone does not publish a native reference in a document snapshot.
            # Only the view gains Self; the original native call keeps args.
            view_args = (owner, *view_args)
        before = self.pool.snapshot((view_args, view_kwargs))
        parent = current_port(self.invocation)
        parent_sha = parent.request_event()['request']['sha256'] if parent is not None else None
        self.invocation.port_ordinal += 1
        if self.invocation.port_ordinal > 5000:
            raise ValueError('native close port budget exceeded')
        request = build_close_graph_request(service=service, before=before,
            invocation_sha256=self.invocation.fingerprint, parent_request_sha256=parent_sha,
            target_loaded_sha256=bound.sha256, decision_event_id=self.invocation.identity,
            ordinal=self.invocation.port_ordinal, process_id=self.binding['capture_process_id'],
            state_generation=self.generation, receiver=receiver)
        identity = uuid4().hex
        event = dict(schema_version=family['schema'] if physical or self.family in ('monitor_row','startup','cash_worker','current_cash_stream_worker','closed_cash_worker','native_closed_cash_worker','open_funding_worker') else 6 if self.family == 'recovery' else 5, kind=CLOSE_GRAPH_KIND, phase='request',
            record_id=identity, request_event_id=identity,
            producer_id=self.invocation.recorder.producer_id,
            process_id=request['process_id'], scope=dict(self.invocation.recorder.scope),
            invocation_id=self.invocation.identity, invocation_sha256=self.invocation.fingerprint,
            parent_request_sha256=parent_sha, order_domain='per_native_invocation_port_ordinal_v1',
            request=request, target_loaded=bound.manifest, target_loaded_sha256=bound.sha256,
            receiver=receiver,
            observation=_observation(self.invocation.recorder), outcome=None,
            leaf_records=[], leaf_capture_failures=0, close_invocation=self.binding,
            graph_role=graph_role, context=context, document_before=before,
            document_before_sha256=digest(before), document_after=None, document_after_sha256=None,
            close_records=[], graph_capture_failures=0,
            full_private_io_coverage_verified=False, source_authority_verified=False,
            account_truth_verified=False, original_first_ack_verified=False)
        if service == 'source.public_funding_interval_response':
            from trading.original_close_graph_contract import validate_public_funding_interval_link
            validate_public_funding_interval_link(*predecessor, event)
        if service=='source.bitget_public_funding_rate_response':
            from trading.original_close_graph_contract import validate_bitget_public_funding_rate_link
            validate_bitget_public_funding_rate_link(*bitget_predecessor,event)
        raw = canonical(validate_close_graph_event(event))
        if graph_role == 'root':
            self.root_request_id = identity
        if not _submit(self.invocation.recorder, event):
            self.loss()
            return None
        port = _PortActivation(self.invocation, bound, raw, self.thread)
        port.close_view = view_args, view_kwargs
        port.protective_position_frame = protective
        port.monitor_sdk_snapshot=monitor_sdk_snapshot
        port.cash_port_frame=cash_port
        port.open_funding_port_frame=open_funding_port
        if open_funding_port is not None and not open_funding_port.matches():
            raise ValueError('OPEN funding source changed before dispatch')
        if protective is not None and not protective.matches():
            raise ValueError('protective native request lost its original caller before dispatch')
        port.bitget_predecessor=bitget_predecessor if service=='source.bitget_public_funding_rate_response' else None
        _count(self.invocation.recorder, 'port_started')
        return port

    def finish(self, port, result, error, *, protective_dispatch=None, fair_dispatch=None):
        from trading.original_close_graph_contract import validate_close_graph_event
        if self.family=='monitor_row':
            from trading.original_recovery_graph_contract import validate_monitor_row_graph_event as validate_close_graph_event
        if self.family=='startup':
            from trading.original_startup_capture import validate_startup_graph_event as validate_close_graph_event
        if self.family == 'recovery':
            from trading.original_recovery_graph_contract import validate_recovery_graph_event as validate_close_graph_event
        if self.family=='open_funding_worker':
            from trading.original_open_funding_graph_contract import validate_open_funding_graph_event as validate_close_graph_event
        if self.family=='native_closed_cash_worker':
            from trading.original_recovery_graph_contract import validate_native_closed_cash_graph_event as validate_close_graph_event
        if self.family=='closed_cash_worker':
            from trading.original_recovery_graph_contract import validate_closed_cash_graph_event as validate_close_graph_event
        if self.family=='current_cash_stream_worker':
            from trading.original_recovery_graph_contract import validate_current_cash_stream_graph_event as validate_close_graph_event
        if self.family=='cash_worker':
            from trading.original_recovery_graph_contract import validate_cash_graph_event as validate_close_graph_event
        if self.family.startswith('physical_'):
            from trading.original_recovery_graph_contract import validate_physical_graph_event as validate_close_graph_event
        from trading.original_service_port_capture import _observation, _submit, _count
        if not self.current() or not port.target.matches(port.target.function):
            raise ValueError('native close target changed before completion')
        if self.family=='monitor_row' and port.monitor_sdk_snapshot is not None:
            current=self.invocation.monitor_row_frame.roles['sdk_snapshot'].function(self,port.request_event()['request']['service'],port.target.function)
            previous=port.monitor_sdk_snapshot
            if(any(a is not b for a,b in zip(current[:-1],previous[:-1]))
                    or type(current[-1])is not int or type(previous[-1])is not int or current[-1]!=previous[-1]):
                raise ValueError('ordinary monitor SDK alias/TLS generation/session changed after call')
        if 'scope_version' in self.invocation.recorder.scope and port.request_event()['request']['service'].startswith('exchange.') and type(port.target.function) is MethodType:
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
            require_credential_capture_binding(self.host, self.invocation.recorder.scope,
                self.invocation.recorder._credential_exchange, receiver=port.target.function.__self__)
        event = port.request_event()
        request_event = port.request_event()
        open_funding_guard=getattr(port,'open_funding_port_frame',None)
        if open_funding_guard is not None and not open_funding_guard.matches():
            raise ValueError('OPEN funding source changed before completion')
        cash_guard=getattr(port,'cash_port_frame',None)
        if cash_guard is not None and not cash_guard.matches():
            raise ValueError('cash source adapter/collector/worker binding changed before completion')
        if event['request']['service'] == 'exchange.request_protective_positions':
            guard = getattr(port, 'protective_position_frame', None)
            if guard is None or not guard.matches():
                raise ValueError('protective native request lost its original caller/receiver before completion')
        if (event['request']['service'] == 'exchange.fetch_funding_interval'
                and not _funding_interval_target(self.host, port.target.function, port.close_view[0][0])):
            raise ValueError('native funding interval provider changed before completion')
        if event['request']['service'] == 'source.public_funding_interval_response':
            _public_funding_response_target(self.host, port.target.function, *port.close_view)
        if event['request']['service']=='source.bitget_public_funding_rate_response':
            _bitget_public_funding_response_target(self.host,port.target.function,*port.close_view)
        if (event['request']['service']=='exchange.fetch_funding_rate' and type(port.target.function)is MethodType
                and inspect.getattr_static(port.target.function.__self__,'id',None)=='bitget'):
            _bitget_funding_rate_target(self.host,port.target.function,port.close_view[0][0])
        args, kwargs = port.close_view
        status, tag = 'returned', None
        try:
            value = self._result_view(event['request']['service'], result) if error is None else error
            if error is not None:
                from trading.original_retry_port_contract import encode_retry_error
                tag = encode_retry_error(error)
                if protective_dispatch is not None and not protective_dispatch['sdk_attempted']:
                    tag = 'FuturesOrderDeadlineExpired'
                if self.family == 'startup' and type(error) is TypeError:
                    tag = 'TypeError'
                if tag is None:
                    raise ValueError('unsupported original close error type')
                status = 'raised'
            self._prepare(value)
            after = self.pool.snapshot((args, kwargs, value))
        except Exception:
            self.loss()
            after, tag = None, None
            status = 'unsupported_return' if error is None else 'unsupported_error'
        if self.family=='monitor_row':
            self.failures=max(self.failures,getattr(self.invocation,'monitor_losses',0))
        event.update(phase='completion', record_id=uuid4().hex,
            observation=_observation(self.invocation.recorder),
            outcome={'status': status, 'error_tag': tag}, document_after=after,
            document_after_sha256=None if after is None else digest(after),
            leaf_records=list(port.leaves), leaf_capture_failures=port.leaf_capture_failures,
            close_records=list(self.records) if event['graph_role'] == 'root' else [],
            graph_capture_failures=self.failures)
        if protective_dispatch is not None:
            event['protective_dispatch'] = protective_dispatch
        if fair_dispatch is not None:
            event['fair_dispatch'] = fair_dispatch
        validated = validate_close_graph_event(event)
        if event['request']['service']=='source.bitget_public_funding_rate_response' and status=='returned':
            from trading.original_close_graph_contract import validate_bitget_public_funding_rate_completion
            validate_bitget_public_funding_rate_completion(*port.bitget_predecessor,request_event,validated)
        accepted=_submit(self.invocation.recorder, validated)
        if accepted and event['request']['service'] == 'exchange.mexc_close_position_mode' and status == 'returned':
            from bot_utils.funding_schedule import _native_receiver
            from config.exchange_config import _mexc_admin_acknowledged

            receiver, _, _ = _native_receiver(self.host.ex)
            mode = result.get('data') if _mexc_admin_acknowledged(result) else None
            if type(mode) is str and mode in ('1', '2'):
                mode = int(mode)
            if port.target.function.__self__ is receiver and type(mode) is int and mode in (1, 2):
                self._mexc_close_mode = (receiver, receiver.session, mode)
        if (open_funding_guard is not None and status=='returned' and accepted):
            open_funding_guard.complete(result)
        if event['request']['service'] == 'exchange.fetch_funding_interval' and status == 'returned':
            self._last_funding_interval = (request_event, validated)
        if (event['request']['service']=='exchange.fetch_funding_rate' and status=='returned'
                and type(port.target.function)is MethodType
                and inspect.getattr_static(port.target.function.__self__,'id',None)=='bitget'):
            self._last_bitget_rate=(request_event,validated)
        _count(self.invocation.recorder, 'port_finished')

    def invoke(self, service, function, args, kwargs, *, external=False, graph_role='call',

               before_native=None):
        from trading.original_service_port_capture import _PORT
        port = None
        try:
            port = self.begin(service, function, args, kwargs, graph_role=graph_role)
        except Exception:
            self.loss()
        if port is not None and self.family == 'close' and graph_role == 'root':
            self.protective_deadline = kwargs.get('protective_mark_deadline')
        observe_dispatch = (port is not None and self.protective_deadline is not None
                            and service == 'exchange.create_order' and before_native is not None)
        observe_fair = (port is not None and self.family == 'monitor_row'
                        and service == 'exchange.fetch_mexc_fair_price' and before_native is not None)
        dispatch_sample = None

        def dispatch_packet(sample, attempted):
            from bot_utils.futures_order import create_order_with_retry
            if (type(before_native) is not FunctionType
                    or before_native.__globals__ is not create_order_with_retry.__globals__
                    or before_native.__code__.co_name != 'approve_native'
                    or not any(code is before_native.__code__ for code in create_order_with_retry.__code__.co_consts)):
                raise ValueError('protective dispatch requires the original SDK approval callback')
            observed, deadline = sample
            if deadline != self.protective_deadline:
                raise ValueError('actual SDK approval has a different protective deadline')
            return {'sample_monotonic': observed, 'deadline_monotonic': deadline, 'sdk_attempted': attempted}

        def fair_dispatch_packet(sample):
            reader = self.invocation.monitor_row_frame.roles['service.fetch_mexc_liquidation_mark'].function
            if (type(before_native) is not FunctionType or before_native.__globals__ is not reader.__globals__
                    or before_native.__code__.co_name != 'bound_timeout'
                    or not any(code is before_native.__code__ for code in reader.__code__.co_consts)):
                raise ValueError('Fair-Price dispatch requires the original SDK timeout callback')
            sampled_at, deadline, original_timeout, effective_timeout = sample
            return dict(sample_monotonic=sampled_at, deadline_monotonic=deadline,
                        original_timeout=original_timeout, effective_timeout=effective_timeout)

        def finish_sdk(result, error):
            dispatch = dispatch_packet(dispatch_sample, True) if observe_dispatch else None
            fair = fair_dispatch_packet(dispatch_sample) if observe_fair else None
            self.finish(port, result, error, protective_dispatch=dispatch, fair_dispatch=fair)

        token = _PORT.set(port)
        try:
            if before_native is not None:
                try:
                    dispatch_sample = before_native()
                except BaseException as error:
                    try:
                        if observe_dispatch:
                            from bot_utils.futures_order import FuturesOrderDeadlineExpired
                            if type(error) is FuturesOrderDeadlineExpired and hasattr(error, '_protective_dispatch_sample'):
                                packet = dispatch_packet(error._protective_dispatch_sample, False)
                                self.finish(port, None, error, protective_dispatch=packet)
                            else:
                                self.loss()
                        elif observe_fair and type(error) is TimeoutError and hasattr(error, '_fair_dispatch_sample'):
                            self.finish(port, None, error, fair_dispatch=fair_dispatch_packet(error._fair_dispatch_sample))
                        else:
                            self.loss()
                    except BaseException as capture_error:
                        try:
                            self.loss()
                            error.add_note('Protective dispatch capture failed: ' + type(capture_error).__name__)
                        except BaseException:
                            pass
                    raise
            try:
                result = function(*args, **kwargs)
            except BaseException as error:
                if port is not None:
                    try:
                        finish_sdk(None, error)
                    except Exception:
                        self.loss()
                raise
            if port is not None:
                try:
                    finish_sdk(result, None)
                except Exception:
                    self.loss()
            return result
        finally:
            _PORT.reset(token)

    def context(self, factory, args, kwargs, *, role, owner):
        try:
            from trading.original_context_capture import NativeContextHooks, observe_native_context
            from trading.original_service_port_capture import _PORT
            identity = uuid4().hex
        except Exception:
            self.loss()
            return factory(*args, **kwargs)
        links = {'factory': None, 'enter': None}

        def before(phase, actual_role, binding, target, operands, options):
            context = {'context_id': identity, 'role': actual_role,
                'factory_request_sha256': links['factory'] if phase != 'factory' else None,
                'enter_request_sha256': links['enter'] if phase == 'exit' else None}
            try:
                port = self.begin('context.' + phase, target, operands, options,
                    graph_role='context_' + phase, context=context,
                    binding=binding if phase == 'factory' else None)
                if port is not None and phase in links:
                    links[phase] = port.request_event()['request']['sha256']
            except Exception:
                self.loss()
                port = None
            return port, _PORT.set(port)

        def after(token, phase, actual_role, binding, target, operands, options, result, error):
            port, active = token
            try:
                if port is not None:
                    try:
                        self.finish(port, result, error)
                    except Exception:
                        self.loss()
            finally:
                _PORT.reset(active)

        return observe_native_context(factory, args, kwargs, role=role, owner=owner,
            hooks=NativeContextHooks(before, after, lambda *ignored: self.loss()))


def _published(recorder, event, accepted):
    session = _CLOSE.get()
    if (type(session) is not NativeCloseSession or not session.current()
            or session.invocation.recorder is not recorder):
        return
    if event.get('invocation_id') != session.invocation.identity:
        return
    if event.get('request_event_id') == session.root_request_id:
        return
    if event.get('kind') not in {'original_close_graph_event_v1', 'original_recovery_graph_event_v1',
            'original_futrend_monitor_row_graph_event_v1',
            'original_futrend_physical_partial_graph_event_v1',
            'original_futrend_physical_partial_recovery_graph_event_v1',
            'original_futrend_physical_offline_graph_event_v1', 'original_futrend_cash_maintenance_graph_event_v1', 'original_futrend_closed_cash_maintenance_graph_event_v1', 'original_futrend_native_closed_cash_maintenance_graph_event_v1', 'original_futrend_current_cash_stream_graph_event_v1', 'original_private_port_event_v1',
            'original_futrend_open_funding_graph_event_v1', 'original_futrend_startup_graph_event_v1',
            'original_service_port_event_v2', 'original_retry_port_event_v1', 'original_fetch_port_event_v1'}:
        return
    if len(session.records) >= _MAX_RECORDS:
        session.loss()
        return
    session.records.append({'record_id': event['record_id'], 'record_sha256': digest(event),
                            'queued': accepted})


def _capture_failed(recorder):
    session = _CLOSE.get()
    if type(session) is NativeCloseSession and session.current() and session.invocation.recorder is recorder:
        session.failures = min(_MAX_RECORDS, session.failures + 1)


def invoke_original_close(host, function, args, kwargs=None, *, family='close'):
    """Start the actual close graph after its original runtime invocation exists."""
    options = {} if kwargs is None else kwargs
    invocation = _RUNTIME.get()
    if invocation is None or not getattr(invocation.recorder, 'private_ports' if family == 'monitor_row' else 'recovery_ports' if family == 'recovery' else 'close_ports'):
        return function(*args, **options)
    try:
        session = NativeCloseSession(invocation, host, family=family)
    except Exception:
        from trading.original_runtime_capture import _note
        _note(invocation.recorder, 'capture_failures')
        return function(*args, **options)
    token = _CLOSE.set(session)
    try:
        return session.invoke(_native_root_role(session.family),
                              function, args, options, graph_role='root')
    finally:
        _CLOSE.reset(token)


def _replay_original_close(host, function, args, kwargs):
    """Loaded-only hook for the real Core bridge in an explicit offline scope."""
    session = _CLOSE.get()
    if session is None or not session.replay_mode:
        return False, None
    if not session.current() or session.host is not host:
        raise ValueError('offline close Core bridge left its bound owner')
    return True, session.invoke('host.close_position', function, args, kwargs, graph_role='root')


def _native_root_role(family):
    if family=='monitor_row':return 'host.monitor_row'
    if family=='open_funding_worker':
        from trading.original_open_funding_graph_contract import ROOT
        return ROOT
    if family=='native_closed_cash_worker':
        from trading.original_recovery_graph_contract import native_closed_cash_family
        return native_closed_cash_family()['root']
    if family=='closed_cash_worker':
        from trading.original_recovery_graph_contract import closed_cash_family
        return closed_cash_family()['root']
    if family=='current_cash_stream_worker':
        from trading.original_recovery_graph_contract import current_cash_stream_family
        return current_cash_stream_family()['root']
    if family=='cash_worker':
        from trading.original_recovery_graph_contract import cash_family
        return cash_family()['root']
    if family in ('physical_partial', 'physical_partial_recovery', 'physical_offline'):
        from trading.original_recovery_graph_contract import physical_family
        return physical_family(family)['root']
    if family == 'recovery':
        return 'host.handle_exit_recovery_gate'
    if family == 'close':
        return 'host.close_position'
    raise ValueError('unsupported original root family')


class _ProtectivePositionFrame:
    """Retain the real existing protective-reader frame for exact PRE/POST checks."""
    def __init__(self, host, function):
        from types import CodeType
        from trading.native_training_qualification import _origin
        caller, binding = _origin('trading.futrend_close_policy', '_fresh_physical_remaining')
        nested = [code for code in caller.__code__.co_consts
                  if type(code) is CodeType and code.co_name == 'read']
        if len(nested) != 1:
            raise ValueError('protective reader lacks its single actual read leaf')
        frame = inspect.currentframe()
        found = None
        try:
            for _ in range(20):
                frame = frame.f_back
                if frame is None:
                    break
                if frame.f_code is nested[0] and frame.f_globals is caller.__globals__:
                    if found is not None:
                        raise ValueError('protective reader frame is ambiguous')
                    found = frame
        finally:
            del frame
        if found is None:
            raise ValueError('protective request was not issued by its actual read leaf')
        self.frame, self.caller, self.binding = found, caller, binding
        self.host, self.function = host, function
        self.thread, self.process = threading.get_ident(), os.getpid()
        self.client = function.__self__ if type(function) is MethodType else None
        self.session = getattr(self.client, 'session', None)
        self.base_client = found.f_locals.get('base_client')
        self.base_session = found.f_locals.get('base_session')
        self.settings = found.f_locals.get('settings')
        self.endpoint = found.f_locals.get('endpoint')
        self.capture_session = _active()
        self.reservation = found.f_locals.get('reservation')
        if not self.matches():
            raise ValueError('protective request caller, scope, session or budget endpoint differs')

    def matches(self):
        from bot_utils.thread_exchange import ThreadLocalExchange
        from bot_utils.api_budget import ApiCallReservation
        from trading.futrend_cash_worker import _settings
        local = self.frame.f_locals
        active = _active()
        cached = (active.reservation_views.get(id(self.reservation))
                  if active is not None else None)
        ex = getattr(self.host, 'ex', None)
        return ((threading.get_ident(), os.getpid()) == (self.thread, self.process)
            and getattr(self.host, 'BOT_NAME', None) == 'FUTREND'
            and getattr(self.host, 'simulation', None) is False
            and type(ex) is ThreadLocalExchange and ex.id == 'mexc'
            and active is self.capture_session and active.current()
            and type(self.reservation) is ApiCallReservation and self.reservation.allowed is True
            and local.get('reservation') is self.reservation
            and cached is not None and cached[0] is self.reservation
            and cached[1].get('type') == 'budget_reservation' and cached[1].get('allowed') is True
            and self.endpoint in ('fetch_positions:scoped', 'fetch_positions:global')
            and local.get('endpoint') == self.endpoint and local.get('host') is self.host
            and local.get('client') is self.client and self.client.session is self.session
            and local.get('wrapper') is ex and ex.base is self.base_client
            and self.base_client.session is self.base_session
            and _settings(self.base_client) == self.settings and _settings(self.client) == self.settings
            and self.session is not None and self.session is not self.base_session
            and self.binding.matches(self.caller)
            and self.frame.f_globals is self.caller.__globals__
            and _position_request_target(self.host, self.function))


def _physical_invocation_frame_current(invocation, family):
    if family=='monitor_row':
        from trading.original_runtime_capture import _MonitorRowFrame
        frame=getattr(invocation,'monitor_row_frame',None)
        return type(frame) is _MonitorRowFrame and frame.matches()
    if family=='startup':
        from trading.original_startup_capture import startup_invocation_current
        return startup_invocation_current(invocation)
    if family=='open_funding_worker':
        from trading.original_runtime_capture import _open_funding_invocation_frame_current
        return _open_funding_invocation_frame_current(invocation)
    if family=='native_closed_cash_worker':
        from trading.original_closed_cash_worker_capture import native_closed_cash_invocation_frame_current
        return native_closed_cash_invocation_frame_current(invocation)
    if family=='closed_cash_worker':
        from trading.original_runtime_capture import _closed_cash_invocation_frame_current
        return (_closed_cash_invocation_frame_current(invocation)
            and invocation.closed_cash_worker_frame.native is False)
    if family=='current_cash_stream_worker':
        from trading.original_cash_worker_capture import current_cash_stream_invocation_frame_current
        return current_cash_stream_invocation_frame_current(invocation)
    if family=='cash_worker':
        from trading.original_runtime_capture import _cash_invocation_frame_current
        return _cash_invocation_frame_current(invocation)
    from trading.original_runtime_capture import _PhysicalCallerFrame
    guard=getattr(invocation,'physical_caller_frame',None)
    if guard is None:
        return family in ('close', 'recovery')
    return type(guard) is _PhysicalCallerFrame and guard.matches()


# Original source-born credential lifecycle. No lazy/reentrant fallback and no
# per-event source reads. Private birth references have the existing Cap/Recorder
# trust boundary; this is not an all-private-state hostile-Python sandbox.
def _monitor_entry_shape(birth,function):
    """Original READ shape only; never a session/caller/transport authority."""
    (nt,_len,_any,_zip,error,_getattr,ns,_bool,entries,namespace,builtins,nf)=_CREDENTIAL_CALLER_NATIVE
    for name,value in entries:
        if namespace.get(name,value)is not value or builtins.get(name)is not value:
            raise error('monitor entry native dispatch changed')
    if nt(function) is not MethodType:raise ValueError('actual MEXC bound method required')
    raw=function.__func__
    if (nt(raw) is not nf or nt(raw.__module__) is not ns or nt(raw.__qualname__) is not ns
            or nt(raw.__name__) is not ns or raw.__module__!='ccxt.base.types'
            or raw.__qualname__!='Entry.__init__.<locals>.unbound_method'
            or raw.__name__!='unbound_method' or raw is not birth['function']
            or raw.__code__ is not birth['code'] or raw.__globals__ is not birth['globals']
            or nt(raw.__defaults__) is not tuple or len(raw.__defaults__)!=1
            or nt(raw.__defaults__[0]) is not dict or len(raw.__defaults__[0])!=0
            or raw.__defaults__ is not birth['defaults'] or raw.__kwdefaults__ is not None
            or nt(raw.__closure__) is not tuple or raw.__closure__ is not birth['cells'] or len(raw.__closure__)!=1
            or raw.__closure__[0].cell_contents is not birth['entry']):
        raise ValueError('original monitor generated Entry function changed')
    entry=birth['entry'];klass=birth['entry_type']
    if (nt(entry) is not klass or len(klass.__dict__)!=len(birth['entry_namespace'])
            or any(klass.__dict__.get(k) is not v for k,v in birth['entry_namespace'])):
        raise ValueError('original monitor Entry class changed')
    for path,head,proof in birth['entry_heads']:
        if (nt(head) is not nf or nt(head.__name__) is not ns or nt(head.__module__) is not ns
                or nt(head.__qualname__) is not ns or klass.__dict__.get(path.split('.')[-1]) is not head
                or not proof.matches(head)):
            raise ValueError('original monitor Entry constructor/getter changed')
    fields=object.__getattribute__(entry,'__dict__')
    if nt(fields) is not dict or any(nt(key) is not ns for key in fields):
        raise ValueError('native Entry fields required')
    path,api,method,config=(fields.get(key)for key in ('path','api','method','config'))
    if (nt(path) is not ns or nt(api) is not list or len(api)!=2
            or any(nt(v) is not ns for v in api) or nt(method) is not ns or nt(config) is not dict
            or len(config)!=1 or any(nt(key) is not ns for key in config)
            or nt(config.get('cost')) is not int
            or path!='order/external/{symbol}/{external_oid}' or api!=['contract','private']
            or method!='GET' or config['cost']!=2):
        raise ValueError('original monitor external-order READ route changed')
    import sys
    abstract=birth['abstract_module'];owner=birth['abstract_owner'];receiver=function.__self__
    snake,camel=birth['aliases']
    if (sys.modules.get('ccxt.abstract.mexc')is not abstract
            or abstract.__dict__.get('ImplicitAPI')is not owner
            or owner.__dict__.get(snake)is not entry or owner.__dict__.get(camel)is not entry
            or nt(receiver)is not birth['sdk_type']or nt(receiver).__dict__.get(camel)is not raw
            or inspect.getattr_static(receiver,camel,None)is not raw
            or inspect.getattr_static(receiver,snake,None)is not entry):
        raise ValueError('original abstract/installed/bound MEXC identity differs')
    return entry


def _monitor_entry_birth(base):
    """Qualify the one generated READ descriptor before the monitor starts."""
    from trading.native_training_qualification import _origin
    from trading.loaded_code_identity import _python_identity
    nt,nf,ns=_CREDENTIAL_CALLER_NATIVE[0],_CREDENTIAL_CALLER_NATIVE[11],_CREDENTIAL_CALLER_NATIVE[6]
    references={};proofs=[]
    from importlib import import_module
    for module_name,path in (
            ('ccxt.base.types','Entry.__init__'),('ccxt.base.types','Entry.__get__'),
            ('trading.original_futrend_mexc_admin_descriptor','inspect_mexc_admin_descriptor')):
        import_module(module_name)
        before=_MexcExternalOrderBinding._raw_head(None,module_name,path)
        function,proof=_origin(module_name,path)
        after=_MexcExternalOrderBinding._raw_head(None,module_name,path)
        if function is not before[2] or any(a is not b for a,b in zip(before,after)) or not proof.matches(function):
            raise ValueError('monitor Entry birth source changed')
        references[path]=function
        proofs.append((path,function,proof))
    sdk_type=nt(base);aliases=('contract_private_get_order_external_symbol_external_oid',
        'contractPrivateGetOrderExternalSymbolExternalOid')
    method=getattr(base,aliases[1])
    data,entry=references['inspect_mexc_admin_descriptor'](base,method,
        'exchange.contractPrivateGetOrderExternalSymbolExternalOid')
    if nt(method) is not MethodType or method.__self__ is not base:
        raise ValueError('original monitor generated Entry birth required')
    raw=method.__func__;entry_type=nt(entry)
    from types import ModuleType
    import sys
    abstract=sys.modules.get('ccxt.abstract.mexc')
    if nt(abstract) is not ModuleType:raise ValueError('original abstract MEXC module required')
    owner=abstract.__dict__.get('ImplicitAPI')
    if (nt(owner) is not type or abstract.__dict__.get('Entry') is not entry_type
            or owner.__dict__.get(aliases[0]) is not entry or owner.__dict__.get(aliases[1]) is not entry
            or sdk_type.__dict__.get(aliases[1]) is not raw
            or inspect.getattr_static(base,aliases[1],None) is not raw
            or inspect.getattr_static(base,aliases[0],None) is not entry):
        raise ValueError('original abstract/concrete MEXC aliases differ')
    from config.native_tls_policy import _PinnedSession
    from bot_utils.thread_exchange import ThreadLocalExchange
    manifest={'schema_version':1,'kind':'native_mexc_external_order_entry_binding_v1',
        'binding_kind':'bound_method','callable_role':{'module':'ccxt.base.types',
            'qualname':'Entry.__init__.<locals>.unbound_method'},'python':_python_identity(),
        'route':['order/external/{symbol}/{external_oid}',['contract','private'],'GET',{'cost':2}],
        'entry_source_sha256':data['source_sha256'],'entry_init_sha256':data['entry_init_sha256'],
        'entry_get_sha256':data['entry_get_sha256'],'closure':'original_single_entry_descriptor',
        'global_dependencies_verified':False,'owner_state_verified':False,
        'source_authority_verified':False,'code_location_bound':False}
    return {'entry':entry,'entry_type':entry_type,'entry_namespace':tuple(entry_type.__dict__.items()),'entry_heads':tuple(proofs[:2]),
        'function':raw,'code':raw.__code__,'globals':raw.__globals__,'defaults':raw.__defaults__,
        'kwdefaults':raw.__kwdefaults__,'cells':raw.__closure__,'base':base,'sdk_type':sdk_type,
        'wrapper_type':ThreadLocalExchange,'session_type':_PinnedSession,'aliases':aliases,
        'abstract_module':abstract,'abstract_owner':owner,'manifest':manifest}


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
 _credential_bootstrap_getattr,_native_str,_native_bool,_native_entries,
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
