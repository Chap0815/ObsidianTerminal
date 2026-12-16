"""Observe a new native recovery invocation; never infer startup continuity.

Recovery-only hooks are inert in the older close family. An explicitly active
offline recovery scope remains fail-closed rather than calling an external API.
"""
class _ClockBinding:
    """Retain only the native time.time builtin, without calling it to qualify."""
    def __init__(self, function):
        import time
        from types import BuiltinFunctionType
        from trading.loaded_code_identity import _python_identity
        from trading.original_persistence_receipts import digest
        if (type(function) is not BuiltinFunctionType or function is not time.time
                or function.__module__ != 'time' or function.__name__ != 'time'):
            raise ValueError('unsupported native recovery clock target')
        self.function = function
        self.manifest = {'schema_version': 1, 'kind': 'native_recovery_clock_source_v1',
            'binding_kind': 'function', 'callable_role': {'module': 'time', 'qualname': 'time'},
            'python': _python_identity(), 'source_authority_verified': False}
        self.sha256 = digest(self.manifest)

    def matches(self, function):
        import time
        return function is self.function and function is time.time


def freeze_recovery_target(service, function):
    if service == 'source.time_time':
        return _ClockBinding(function)
    from trading.loaded_code_identity import freeze_function
    return freeze_function(function)


def _recovery_active():
    from trading.original_close_capture import _active
    session = _active()
    return session if session is not None and getattr(session, 'family', None) == 'recovery' else None


def _monitor_row_session():
    from trading.original_close_capture import _CLOSE
    from trading.original_persistence_receipts import _RUNTIME

    if _RUNTIME.get() is None and _CLOSE.get() is None:
        # A normal protective exit has no observer to resolve. Importing the
        # qualification module here would make it wait on source inspection.
        return None
    from trading.original_runtime_capture import monitor_row_session
    return monitor_row_session()


def observe_native_recovery_call(role, function, args, kwargs=None):
    options = {} if kwargs is None else kwargs
    row = _monitor_row_session()
    if row is not None:return row.invoke(role, function, args, options)
    session = _recovery_active()
    return function(*args, **options) if session is None else session.invoke(role, function, args, options)


def invoke_native_recovery_leaf(role, function, args, kwargs=None):
    options = {} if kwargs is None else kwargs
    row = _monitor_row_session()
    if row is not None:return row.invoke(role, function, args, options, external=True)
    session = _recovery_active()
    return (function(*args, **options) if session is None else
            session.invoke(role, function, args, options, external=True))


def resolve_native_recovery_attribute(role, owner, name, *default):
    from trading.original_close_capture import _native_getattr
    session = _monitor_row_session()
    if session is None:session = _recovery_active()
    if session is None:
        return getattr(owner, name, *default)
    try:
        session.reference_owner(role, owner)
    except Exception:
        if session.replay_mode:
            raise
        session.loss()
        return getattr(owner, name, *default)
    return session.invoke(role, _native_getattr, (owner, name, *default), {})


def observe_native_recovery_context(factory, args, kwargs=None, *, role, owner=None):
    options = {} if kwargs is None else kwargs
    session = _monitor_row_session()
    if session is not None and not session.replay_mode:
        from trading.original_runtime_capture import qualify_monitor_row_context
        try:
            qualify_monitor_row_context(session,factory,args,options,role,owner)
        except Exception:
            session.loss()
            return factory(*args,**options)
    if session is None:session = _recovery_active()
    return (factory(*args, **options) if session is None else
            session.context(factory, args, options, role=role, owner=owner))


def _native_imports(module_name, names):
    module = __import__(module_name, fromlist=names)
    return tuple(getattr(module, name) for name in names)


def resolve_native_recovery_imports(role, module_name, names):
    if (role != 'source.telegram_credentials' or module_name != 'config.telegram_config'
            or names != ('TELEGRAM_TOKEN', 'TELEGRAM_CHAT_ID')):
        raise ValueError('unsupported recovery import boundary')
    return invoke_native_recovery_leaf(role, _native_imports, (module_name, names), {})


def observe_native_recovery_root(host, function, args, kwargs=None):
    from trading.original_runtime_capture import invoke_original
    return invoke_original(host, 'private_exit_recovery',
        lambda: {'symbol': args[2] + '/USDT:USDT', 'row': args[3]}, function, args, kwargs)


def invoke_original_recovery(host, function, args, kwargs=None):
    from trading.original_close_capture import invoke_original_close
    return invoke_original_close(host, function, args, kwargs, family='recovery')


def _replay_original_recovery(host, function, args, kwargs):
    from trading.original_close_capture import _CLOSE
    session = _CLOSE.get()
    if session is None or not session.replay_mode:
        return False, None
    if session.family != 'recovery' or not session.current() or session.host is not host:
        raise ValueError('offline recovery Core bridge left its bound owner')
    return True, session.invoke('host.handle_exit_recovery_gate', function, args, kwargs, graph_role='root')


def reservation_view(session, value):
    """Project only the already loaded exact immutable native budget DTO."""
    import sys
    from types import ModuleType
    module = sys.modules.get('bot_utils.api_budget')
    if type(module) is not ModuleType or type(value) is not module.__dict__.get('ApiCallReservation'):
        return value
    from trading.original_service_dto import encode_service_response
    packet = encode_service_response('service.try_consume_api_call', value)
    cache = session.reservation_views
    previous = cache.get(id(value))
    if previous is not None:
        if previous[0] is not value or previous[1] != packet:
            raise ValueError('native recovery budget reservation changed')
        return previous[1]
    cache[id(value)] = value, packet
    return packet
