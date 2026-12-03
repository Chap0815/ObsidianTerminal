"""Optional observation of three native generator-context factories.

Notifications never execute the native operation. Unknown contexts are returned
unchanged. This binding identifies loaded code, not its globals, account state,
source authenticity, or a persistence acknowledgement.
"""
import contextlib
from dataclasses import dataclass, field
import hashlib
import json
import sys
from types import CellType, CodeType, FunctionType, GeneratorType, MethodType, ModuleType

from trading.loaded_code_identity import _Encoder, _canonical, _python_identity


_ROLES = {
    'core.symbol_locks.close_lock': ('core.symbol_locks', None, 'close_lock'),
    'bot_utils.trade_state.registry_order_guard': (
        'bot_utils.trade_state', None, 'registry_order_guard'),
    'bot_utils.trade_state.TradeState.registry_order_guard': (
        'bot_utils.trade_state', 'TradeState', 'registry_order_guard'),
}
_GCM = contextlib._GeneratorContextManager
_ENTER = _GCM.__dict__['__enter__']
_EXIT = _GCM.__dict__['__exit__']
_TYPE_DICT = type.__dict__['__dict__']
_TYPE_MRO = type.__dict__['__mro__']
_MISSING = object()


def _raw_slot(klass, name):
    for base in _TYPE_MRO.__get__(klass):
        mapping = _TYPE_DICT.__get__(base)
        if name in mapping:
            return mapping[name]
    return _MISSING


# Retain the original C descriptor; observer reads never go through a later
# native-instance __getattribute__, property, or replacement __dict__ slot.
_INSTANCE_DICT = _raw_slot(_GCM, '__dict__')


def _native_data(native):
    return _INSTANCE_DICT.__get__(native, _GCM)


def _bind_special(descriptor, instance, owner):
    """Bind one native special descriptor without instance/metaclass getters.

    CPython 3.12 slot_tp_descr_get calls the raw type-MRO __get__ with three
    arguments. It does not bind that __get__ a second time; a classmethod there
    consequently raises its native TypeError. No arbitrary object lookup runs.
    """
    getter = _raw_slot(type(descriptor), '__get__')
    if getter is _MISSING:
        return descriptor
    return getter(descriptor, instance, owner)
_HELPER_CODE = next(code for code in contextlib.contextmanager.__code__.co_consts
                    if type(code) is CodeType and code.co_name == 'helper')


def _fail():
    raise ValueError('unsupported native context factory binding')


def _digests(function, encoder):
    return {
        'code_sha256': encoder.digest(function.__code__, code=True).hex(),
        'defaults_sha256': encoder.digest(function.__defaults__).hex(),
        'kwdefaults_sha256': encoder.digest(function.__kwdefaults__).hex(),
    }


def _describe(factory, role, owner):
    if type(role) is not str or role not in _ROLES:
        _fail()
    module_name, class_name, name = _ROLES[role]
    module = sys.modules.get(module_name)
    if type(module) is not ModuleType:
        _fail()
    namespace = module.__dict__
    if class_name is None:
        if owner is not None or type(factory) is not FunctionType:
            _fail()
        helper = factory
        if namespace.get(name) is not helper:
            _fail()
    else:
        klass = namespace.get(class_name)
        if (type(klass) is not type or type(owner) is not klass
                or type(factory) is not MethodType or factory.__self__ is not owner):
            _fail()
        helper = factory.__func__
        if klass.__dict__.get(name) is not helper:
            _fail()
    qualname = name if class_name is None else class_name + '.' + name
    if (type(helper) is not FunctionType or helper.__code__ is not _HELPER_CODE
            or helper.__globals__ is not contextlib.__dict__
            or helper.__module__ != module_name or helper.__qualname__ != qualname
            or helper.__code__.co_freevars != ('func',)):
        _fail()
    cells = helper.__closure__
    if type(cells) is not tuple or len(cells) != 1 or type(cells[0]) is not CellType:
        _fail()
    generator = cells[0].cell_contents
    if (type(generator) is not FunctionType or generator.__closure__ is not None
            or generator.__globals__ is not namespace
            or generator.__module__ != module_name or generator.__qualname__ != qualname
            or not generator.__code__.co_flags & 0x20):
        _fail()
    encoder = _Encoder()
    manifest = {
        'schema_version': 1, 'kind': 'native_generator_context_factory_v1',
        'role': role, 'binding_kind': 'bound_method' if class_name else 'function',
        'python': _python_identity(), 'helper': _digests(helper, encoder),
        'generator': _digests(generator, encoder),
        'closure': ['native_generator_function'],
        'global_dependencies_verified': False, 'owner_state_verified': False,
        'source_authority_verified': False,
    }
    return helper, cells[0], generator, _canonical(manifest)


@dataclass(frozen=True, slots=True)
class ContextFactoryBinding:
    _function: object = field(repr=False)
    _role: str
    _owner: object = field(repr=False)
    _helper: object = field(repr=False)
    _cell: object = field(repr=False)
    _generator: object = field(repr=False)
    _generator_code: object = field(repr=False)
    _raw: bytes = field(repr=False)
    sha256: str

    @property
    def function(self):
        return self._function

    @property
    def manifest(self):
        return json.loads(self._raw)

    def matches(self, factory):
        try:
            helper, cell, generator, raw = _describe(factory, self._role, self._owner)
            return (helper is self._helper and cell is self._cell
                    and generator is self._generator
                    and generator.__code__ is self._generator_code and raw == self._raw)
        except Exception:
            return False


def describe_context_factory(factory, *, role, owner=None):
    """Freeze a named, already loaded contextlib helper without unwrapping.

    A bound TradeState method requires its actual owner. No module is imported
    to establish a role, and no lock, property, or context factory is invoked.
    """
    try:
        helper, cell, generator, raw = _describe(factory, role, owner)
        binding = ContextFactoryBinding(factory, role, owner, helper, cell,
                                        generator, generator.__code__, raw,
                                        hashlib.sha256(raw).hexdigest())
        if not binding.matches(factory):
            _fail()
        return binding
    except Exception as error:
        raise ValueError('unsupported native context factory binding') from error


@dataclass(frozen=True, slots=True)
class NativeContextHooks:
    before: object
    after: object
    loss: object

    def __post_init__(self):
        if not all(callable(callback) for callback in (self.before, self.after, self.loss)):
            raise ValueError('context hooks must be callable notifications')


def _loss(hooks, phase, role, error):
    try:
        hooks.loss(phase, role, error)
    except Exception:
        pass


def _before(hooks, phase, role, binding, target, args, kwargs):
    try:
        return hooks.before(phase, role, binding, target, args, kwargs)
    except Exception as error:
        _loss(hooks, phase, role, error)
        return None


def _after(hooks, token, phase, role, binding, target, args, kwargs, result, error):
    try:
        hooks.after(token, phase, role, binding, target, args, kwargs, result, error)
    except Exception as hook_error:
        _loss(hooks, phase, role, hook_error)


def _check(binding, hooks, phase, role):
    if not binding.matches(binding.function):
        _loss(hooks, phase, role, 'factory_binding_changed')


def _call(binding, hooks, phase, role, target, args, kwargs, *,
          before_check=None, before_control_cleanup=None,
          success_check=None, observer_control_cleanup=None):
    # Hook control exceptions are deliberately outside the native catch.
    try:
        if before_check is not None:
            before_check()
        token = _before(hooks, phase, role, binding, target, args, kwargs)
        _check(binding, hooks, phase, role)
    except BaseException as control:
        if before_control_cleanup is not None:
            before_control_cleanup(control)
        raise
    try:
        result = target(*args, **kwargs)
    except BaseException as error:
        _check(binding, hooks, phase, role)
        _after(hooks, token, phase, role, binding, target, args, kwargs, None, error)
        raise
    try:
        _check(binding, hooks, phase, role)
        _after(hooks, token, phase, role, binding, target, args, kwargs, result, None)
        _check(binding, hooks, phase, role)
        if success_check is not None:
            success_check()
    except BaseException as control:
        if observer_control_cleanup is not None:
            observer_control_cleanup(control)
        raise
    return result


class _ObservedContext:
    __slots__ = ('_native', '_binding', '_hooks', '_role', '_protocol', '_stack', '_gen')

    def __init__(self, native, binding, hooks, role, generator):
        self._native, self._binding, self._hooks, self._role = native, binding, hooks, role
        self._protocol, self._stack, self._gen = None, [], generator

    @property
    def _enter(self):
        return self._protocol[0]

    @property
    def _exit(self):
        return self._protocol[1]

    def _load_protocol(self):
        targets, prefixes, digests = [], [], []
        # The actual with boundary, never the earlier factory boundary. Bind
        # Enter before looking up Exit: a descriptor may itself mutate Exit.
        for name in ('__enter__', '__exit__'):
            raw = _raw_slot(type(self._native), name)
            if raw is _MISSING:
                raise TypeError('native context manager protocol is incomplete')
            if type(raw) is FunctionType:
                target, prefix = raw, (self._native,)
                try:
                    digest = _digests(raw, _Encoder())
                except Exception as error:
                    digest = None
                    _loss(self._hooks, 'enter', self._role, error)
            else:
                # A late descriptor cannot be unwrapped after we returned the
                # adapter. Preserve its native lookup/call, but grant no proof.
                _loss(self._hooks, 'enter', self._role, 'unsupported_context_protocol')
                target, prefix, digest = _bind_special(raw, self._native, type(self._native)), (), None
            targets.append(target)
            prefixes.append(prefix)
            digests.append(digest)
        return (*targets, *prefixes, *digests)

    def _method_check(self, phase, target, digest):
        try:
            current_generator = _native_data(self._native).get('gen')
            valid = ((digest is None or _digests(target, _Encoder()) == digest)
                     and current_generator is self._gen
                     and type(current_generator) is GeneratorType
                     and current_generator.gi_code is self._binding._generator.__code__)
        except Exception:
            valid = False
        if not valid:
            _loss(self._hooks, phase, self._role, 'context_target_changed')

    def __enter__(self):
        protocol = self._load_protocol()
        previous = self._protocol
        self._protocol = protocol
        try:
            self._method_check('enter', self._enter, protocol[4])
            result = _call(self._binding, self._hooks, 'enter', self._role,
                           self._enter, protocol[2], {},
                           success_check=self._entered_check,
                           observer_control_cleanup=self._abort_entered_observer)
        except BaseException:
            self._protocol = previous
            raise
        self._stack.append(previous)
        return result

    def _entered_check(self):
        self._method_check('enter', self._enter, self._protocol[4])

    def _abort_entered_observer(self, control):
        # This is observer abortion, not a native Enter failure. The outer with
        # cannot run Exit when its Enter raises, so release the acquired native
        # context ourselves. Never interpret suppression as permission to run
        # the body with a context that has already been closed.
        self._abort_observer(control, 'enter', 'observer_control_after_enter')

    def _abort_exiting_observer(self, control):
        self._abort_observer(control, 'exit', 'observer_control_before_exit')

    def _abort_observer(self, control, phase, reason):
        triple = (type(control), control, control.__traceback__)
        try:
            _loss(self._hooks, phase, self._role, reason)
        finally:
            # No more optional callbacks on this critical cleanup path. Native
            # Exit errors take precedence with the observer error as context.
            self._exit(*self._protocol[3], *triple)

    def __exit__(self, typ, value, traceback):
        # Return the native object; Python alone decides suppression. Control
        # abortion before native Exit still has to release the acquired lease.
        previous = self._stack.pop()
        try:
            return _call(self._binding, self._hooks, 'exit', self._role,
                         self._exit, (*self._protocol[3], typ, value, traceback), {},
                         before_check=self._exited_check,
                         before_control_cleanup=self._abort_exiting_observer,
                         success_check=self._exited_check)
        finally:
            self._protocol = previous

    def _exited_check(self):
        self._method_check('exit', self._exit, self._protocol[5])


def observe_native_context(factory, args, kwargs=None, *, role, owner=None, hooks=None):
    """Call the factory once and optionally observe its exact native protocol.

    Ordinary notification failures do not change native results. Notification
    BaseExceptions remain their own control flow, never labelled native errors.
    Unknown factories or context types run unchanged with a loss notification.
    """
    kwargs = {} if kwargs is None else kwargs
    if hooks is None or type(hooks) is not NativeContextHooks:
        return factory(*args, **kwargs)
    try:
        binding = describe_context_factory(factory, role=role, owner=owner)
    except Exception as error:
        _loss(hooks, 'factory', role, error)
        return factory(*args, **kwargs)
    native = _call(binding, hooks, 'factory', role, factory, args, kwargs)
    try:
        # Exact type plus static plain-function slots: no descriptor probes.
        if (type(native) is not _GCM or not binding.matches(factory)
                or type(_raw_slot(_GCM, '__enter__')) is not FunctionType
                or type(_raw_slot(_GCM, '__exit__')) is not FunctionType):
            raise ValueError('unsupported native context type or protocol')
        data = _native_data(native)
        generator = data.get('gen')
        if (type(generator) is not GeneratorType
                or generator.gi_code is not binding._generator.__code__
                or data.get('func') is not binding._generator):
            raise ValueError('native context generator does not match factory')
        return _ObservedContext(native, binding, hooks, role, generator)
    except Exception as error:
        _loss(hooks, 'factory', role, error)
        return native
