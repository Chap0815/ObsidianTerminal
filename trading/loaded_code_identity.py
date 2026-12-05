"""Bounded identity of loaded Python callables, without reading their source.

This is a process-local identity check, not source authenticity, a globals
snapshot, or an assertion about the state of a bound method's owner.
"""

from dataclasses import dataclass, field
import builtins
from collections import OrderedDict
from contextlib import contextmanager
from _thread import RLock as _PREFIX_RLOCK_TYPE, TIMEOUT_MAX as _LOCK_TIMEOUT_MAX
from datetime import timedelta
import hashlib
import json
import math
import struct
import sys
from time import monotonic as _lock_monotonic
from types import CodeType, FunctionType, MethodType

from trading.native_training_qualification import (
    OriginalQuoteSourceDeadlineExpired,
    _ORIGINAL_QUOTE_SOURCE_DEADLINE,
)

MAX_BYTES = 2 * 1024 * 1024
MAX_NODES = 20_000
MAX_DEPTH = 64
MAX_ITEMS = 10_000
MAX_INTEGER_BITS = 16_384


@contextmanager
def _bounded_raw_cache_lock(lock, deadline):
    remaining = deadline - _lock_monotonic()
    if remaining <= 0 or not lock.acquire(timeout=min(remaining, _LOCK_TIMEOUT_MAX)):
        raise OriginalQuoteSourceDeadlineExpired('original loaded code cache deadline expired')
    try:
        if _lock_monotonic() >= deadline:
            raise OriginalQuoteSourceDeadlineExpired('original loaded code cache deadline expired')
        yield
    finally:
        lock.release()


def _cache_lock(lock):
    if lock is _RAW_CODE_LOCK:
        deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        if deadline is not None:
            factory, wrapper_code, cell, generator, generator_code = _CACHE_LOCK_FACTORY
            closure = factory.__closure__
            if (_bounded_raw_cache_lock is not factory or factory.__code__ is not wrapper_code
                    or closure is None or len(closure) != 1 or closure[0] is not cell
                    or cell.cell_contents is not generator or factory.__wrapped__ is not generator
                    or generator.__code__ is not generator_code or generator.__defaults__ is not None
                    or generator.__kwdefaults__ is not None):
                raise LoadedCodeIdentityUnavailable('original loaded code cache lock factory changed')
            return _bounded_raw_cache_lock(lock, deadline)
    return lock


class LoadedCodeIdentityUnavailable(ValueError):
    """The callable cannot be qualified by this deliberately narrow codec."""


def _python_identity():
    return {
        'implementation': sys.implementation.name,
        'cache_tag': sys.implementation.cache_tag,
        'version': list(sys.version_info),
        'implementation_version': list(sys.implementation.version),
    }


def _canonical(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True,
                      separators=(',', ':'), allow_nan=False).encode('ascii')


class _Encoder:
    def __init__(self):
        self.nodes = 0
        self.bytes = 0
        self.active = set()
        self.mutable_seen = {}

    def _charge(self, size):
        self.bytes += size
        if self.bytes > MAX_BYTES:
            raise LoadedCodeIdentityUnavailable('loaded identity byte limit')

    def digest(self, value, depth=0, *, code=False):
        self.nodes += 1
        if self.nodes > MAX_NODES or depth > MAX_DEPTH:
            raise LoadedCodeIdentityUnavailable('loaded identity traversal limit')
        kind = type(value)
        if value is None:
            tag, payload = b'none', b''
        elif value is Ellipsis:
            tag, payload = b'ellipsis', b''
        elif kind is bool:
            tag, payload = b'bool', b'1' if value else b'0'
        elif kind is int:
            if value.bit_length() > MAX_INTEGER_BITS:
                raise LoadedCodeIdentityUnavailable('loaded identity integer limit')
            tag = b'int'
            payload = (b'-' if value < 0 else b'+') + abs(value).to_bytes(
                max(1, (value.bit_length() + 7) // 8), 'big')
        elif kind is float:
            if not math.isfinite(value):
                raise LoadedCodeIdentityUnavailable('nonfinite loaded identity value')
            tag, payload = b'float', struct.pack('!d', value)
        elif kind is complex:
            if not math.isfinite(value.real) or not math.isfinite(value.imag):
                raise LoadedCodeIdentityUnavailable('nonfinite loaded identity value')
            tag, payload = b'complex', struct.pack('!dd', value.real, value.imag)
        elif kind is str:
            if len(value) > MAX_BYTES - self.bytes:
                raise LoadedCodeIdentityUnavailable('loaded identity string limit')
            tag, payload = b'str', value.encode('utf-8', errors='surrogatepass')
        elif kind is bytes:
            tag, payload = b'bytes', value
        elif kind is timedelta:
            # Exact immutable native duration only. Never call user __reduce__,
            # repr, float or a subclass property to qualify a callable default.
            tag, payload = b'timedelta', struct.pack('!qii', value.days, value.seconds, value.microseconds)
        elif (any(kind is allowed for allowed in (tuple, list, dict, set, frozenset))
              or (code and kind is CodeType)):
            identity = id(value)
            if identity in self.active:
                raise LoadedCodeIdentityUnavailable('cyclic loaded identity value')
            if kind in (list, dict, set) and identity in self.mutable_seen:
                ordinal = self.mutable_seen[identity][1]
                self._charge(32)
                return hashlib.sha256(b'mutable_alias:' + str(ordinal).encode('ascii')).digest()
            self.active.add(identity)
            try:
                return self._container(value, depth, code=code)
            finally:
                self.active.remove(identity)
        else:
            raise LoadedCodeIdentityUnavailable('unsupported loaded identity value')
        self._charge(len(tag) + len(payload) + 16)
        return hashlib.sha256(tag + b':' + str(len(payload)).encode('ascii')
                              + b':' + payload).digest()

    def _container(self, value, depth, *, code):
        kind = type(value)
        if kind is CodeType:
            # File paths, first line and line tables are deliberately excluded.
            # Exception tables and nested executable code remain bound.
            values = (
                value.co_argcount, value.co_posonlyargcount, value.co_kwonlyargcount,
                value.co_nlocals, value.co_stacksize, value.co_flags, value.co_code,
                value.co_exceptiontable, value.co_consts, value.co_names,
                value.co_varnames, value.co_freevars, value.co_cellvars,
                value.co_name, value.co_qualname,
            )
            tag = b'code'
        else:
            if len(value) > MAX_ITEMS:
                raise LoadedCodeIdentityUnavailable('loaded identity item limit')
            tag = kind.__name__.encode('ascii')
            if kind in (list, dict, set):
                ordinal = len(self.mutable_seen)
                self.mutable_seen[id(value)] = (value, ordinal)
                tag += b'@' + str(ordinal).encode('ascii')
            if kind is dict:
                # Preserve insertion order: it can affect actual Python behavior.
                values = tuple(item for pair in value.items() for item in pair)
            else:
                values = value
        self._charge(len(tag) + 16)
        children = [self.digest(item, depth + 1, code=code) for item in values]
        if kind in (set, frozenset):
            children.sort()
        digest = hashlib.sha256(tag + b':' + str(len(children)).encode('ascii') + b':')
        for child in children:
            digest.update(child)
        return digest.digest()


def _target(function):
    if type(function) is FunctionType:
        return function, None, 'function'
    if type(function) is MethodType and type(function.__func__) is FunctionType:
        return function.__func__, function.__self__, 'bound_method'
    raise LoadedCodeIdentityUnavailable('expected an actual Python function or method')


def _immutable_code_prefix_charge(code):
    """Bound retained exact-immutable DATA; never qualify a callable or default."""
    seen = {}; nodes = 0; retained = 0
    def visit(value, depth):
        nonlocal nodes, retained
        nodes += 1
        if nodes > 20_000 or depth > 64:
            return False
        kind = type(value)
        any_fn = any
        allowed_types = (type(None), type(Ellipsis), bool, int, float, complex, str, bytes,
                         timedelta, tuple, frozenset, CodeType)
        if any_fn is _PREFIX_ORIGINAL_ANY:
            admitted = False
            for allowed in allowed_types:
                if kind is allowed:
                    admitted = True
                    break
            del allowed
        else:
            admitted = any_fn(kind is allowed for allowed in allowed_types)
        del allowed_types
        if not admitted:
            del admitted
            return False
        del admitted
        identity = id(value)
        if identity in seen:
            return seen[identity] is value
        seen[identity] = value
        retained += _PREFIX_GETSIZEOF(value)
        if retained > 65_536:
            return False
        if kind is CodeType:
            # Include non-coded retained metadata too; CodeType.replace can
            # introduce arbitrary mutable constants despite immutable code.
            values = (value.co_code, value.co_consts, value.co_names,
                value.co_varnames, value.co_freevars, value.co_cellvars,
                value.co_name, value.co_qualname, value.co_filename,
                value.co_linetable, value.co_exceptiontable)
        elif kind is tuple or kind is frozenset:
            values = value
        else:
            return True
        all_fn = all
        if all_fn is not _PREFIX_ORIGINAL_ALL:
            return all_fn(visit(item, depth + 1) for item in values)
        for item in values:
            try:
                admitted = visit(item, depth + 1)
            except _PREFIX_STOP_ITERATION as exc:
                raise _PREFIX_RUNTIME_ERROR('generator raised StopIteration') from exc
            # all() tests yielded values outside the generator body.
            if not admitted:
                del admitted
                return False
            del admitted
        return True
    return retained if type(code) is CodeType and visit(code, 0) else None


def _immutable_raw_code_charge(code):
    """Dedicated 256KiB raw-entry graph; conservative 2MiB scratch DATA model."""
    seen = {}; nodes = 0; retained = 0
    def visit(value, depth):
        nonlocal nodes, retained
        nodes += 1
        if nodes > 20_000 or depth > 64:
            return False
        kind = type(value)
        any_fn = any
        allowed_types = (type(None), type(Ellipsis), bool, int, float, complex, str, bytes,
                         timedelta, tuple, frozenset, CodeType)
        if any_fn is _PREFIX_ORIGINAL_ANY:
            admitted = False
            for allowed in allowed_types:
                if kind is allowed:
                    admitted = True
                    break
            del allowed
        else:
            admitted = any_fn(kind is allowed for allowed in allowed_types)
        del allowed_types
        if not admitted:
            del admitted
            return False
        del admitted
        identity = id(value)
        if identity in seen:
            return seen[identity] is value
        # Model dictionary references/recursion before retaining another item.
        if 4096 + 128 * (len(seen) + 1) + 256 * (depth + 1) > 2 * 1024 * 1024:
            return False
        seen[identity] = value
        retained += _PREFIX_GETSIZEOF(value)
        if retained > 256 * 1024:
            return False
        if kind is CodeType:
            # Include non-coded retained metadata too; CodeType.replace can
            # introduce arbitrary mutable constants despite immutable code.
            values = (value.co_code, value.co_consts, value.co_names,
                value.co_varnames, value.co_freevars, value.co_cellvars,
                value.co_name, value.co_qualname, value.co_filename,
                value.co_linetable, value.co_exceptiontable)
        elif kind is tuple or kind is frozenset:
            values = value
        else:
            return True
        all_fn = all
        if all_fn is not _PREFIX_ORIGINAL_ALL:
            return all_fn(visit(item, depth + 1) for item in values)
        for item in values:
            try:
                admitted = visit(item, depth + 1)
            except _PREFIX_STOP_ITERATION as exc:
                raise _PREFIX_RUNTIME_ERROR('generator raised StopIteration') from exc
            # all() tests yielded values outside the generator body.
            if not admitted:
                del admitted
                return False
            del admitted
        return True
    return retained if type(code) is CodeType and visit(code, 0) else None

def _raw_payload_new(cls, code, result, nodes, size, charge):
    """Closed immutable issuance after the actual original raw digest return."""
    frame = sys._getframe(1)
    try:
        head = _RAW_CODE_HEAD
        local = frame.f_locals
        if (cls is not _RAW_PAYLOAD_CLASS or frame.f_code is not head[1]
                or frame.f_globals is not head[2]
                or local.get('code') is not code or local.get('result') is not result
                or local.get('charge') != charge or local.get('encoder') is None
                or local['encoder'].nodes != nodes or local['encoder'].bytes != size):
            raise TypeError('original raw digest output frame required')
        return tuple.__new__(cls, (code, result, nodes, size, charge, _RAW_CODE_GENERATION))
    finally:
        del frame


class _RawCodePayload(tuple):
    __slots__ = ()
    __new__ = _raw_payload_new


def _raw_code_digest(method, code):
    """Reuse sealed immutable raw CodeType DATA, never function/default validity."""
    check = _PREFIX_CHECK
    if (_prefix_codec_matches is not check[0] or check[0].__code__ is not check[1]
            or check[0].__globals__ is not check[2] or check[0].__defaults__ is not None
            or check[0].__kwdefaults__ is not None or check[0].__closure__ is not None):
        return method(code, code=True)
    if not check[0]():
        return method(code, code=True)
    if (type(method) is not MethodType or method.__func__ is not _PREFIX_ENCODER.digest
            or type(method.__self__) is not _PREFIX_ENCODER or type(code) is not CodeType):
        return method(code, code=True)
    encoder = method.__self__; state = vars(encoder)
    if (set(state) != {'nodes', 'bytes', 'active', 'mutable_seen'}
            or type(encoder.nodes) is not int or encoder.nodes != 0
            or type(encoder.bytes) is not int or encoder.bytes != 0
            or type(encoder.active) is not set or encoder.active
            or type(encoder.mutable_seen) is not dict or encoder.mutable_seen):
        return method(code, code=True)
    cache = _RAW_CODE_CACHE; issued = _RAW_CODE_ISSUED; key = id(code)
    with _cache_lock(_RAW_CODE_LOCK):
        # No caller tuple or token can claim issuance. Both live maps must hold
        # the identical sealed payload returned through the original frame.
        valid = len(cache) == len(issued); seen_payloads = set()
        if valid:
            for row in cache.values():
                if ((type(row) is not _RAW_PAYLOAD_CLASS and type(row) is not _ROLE_PAYLOAD_CLASS)
                        or id(row) in seen_payloads or issued.get(id(row)) is not row
                        or len(row) != 6 or row[5] is not _RAW_CODE_GENERATION):
                    valid = False; break
                seen_payloads.add(id(row))
        if not valid:
            cache.clear(); issued.clear()
        row = cache.get(key)
        if type(row) is _RAW_PAYLOAD_CLASS and row[0] is code:
            encoder.nodes, encoder.bytes = row[2], row[3]
            cache.move_to_end(key)
            return row[1]
    # Preserve every original codec error before optional retention proof.
    result = method(code, code=True)
    if encoder.active or encoder.mutable_seen:
        return result
    if (_prefix_codec_matches is not check[0] or check[0].__code__ is not check[1]
            or check[0].__globals__ is not check[2] or check[0].__defaults__ is not None
            or check[0].__kwdefaults__ is not None or check[0].__closure__ is not None
            or not check[0]()):
        return result
    charge = _immutable_raw_code_charge(code)
    if charge is None:
        return result
    # Graph + sealed tuple/digest + map/reference overhead; DATA, not RSS.
    charge += 2048 + _PREFIX_GETSIZEOF(result)
    if charge > 256 * 1024:
        return result
    # Recheck original bodies/defaults/budgets/aliases before issuance.
    if (_prefix_codec_matches is not check[0] or check[0].__code__ is not check[1]
            or check[0].__globals__ is not check[2] or check[0].__defaults__ is not None
            or check[0].__kwdefaults__ is not None or check[0].__closure__ is not None
            or not check[0]()):
        return result
    with _cache_lock(_RAW_CODE_LOCK):
        payload = _RAW_PAYLOAD_CLASS(code, result, encoder.nodes, encoder.bytes, charge)
        previous = cache.get(key)
        try:
            issued[id(payload)] = payload
            cache[key] = payload; cache.move_to_end(key)
        except BaseException:
            issued.pop(id(payload), None)
            if cache.get(key) is payload:
                if previous is None: cache.pop(key)
                else: cache[key] = previous
            raise
        if previous is not None: issued.pop(id(previous), None)
        while (len(cache) > 1024 or sum([row[4] for row in cache.values()])
                + _PREFIX_GETSIZEOF(cache) + _PREFIX_GETSIZEOF(issued) > 8 * 1024 * 1024):
            _, retired = cache.popitem(last=False)
            issued.pop(id(retired), None)
    return result


def _role_payload_new(cls, code, retained_key, retained_row, charge):
    """Seal only DATA returned through the actual original role-prefix call."""
    frame = sys._getframe(1)
    try:
        head = _ROLE_CODE_HEAD; local = frame.f_locals
        if (cls is not _ROLE_PAYLOAD_CLASS or frame.f_code is not head[1]
                or frame.f_globals is not head[2] or local.get('code') is not code
                or local.get('retained_key') is not retained_key
                or local.get('retained_row') is not retained_row or local.get('charge') != charge
                or local.get('temporary') is None or len(local['temporary']) != 1
                or local['temporary'].get(retained_key) is not retained_row
                or retained_row[0] is not code or retained_row[3] != local.get('result')
                or retained_row[2] != (local['encoder'].nodes, local['encoder'].bytes)):
            raise TypeError('original role-prefix output frame required')
        return tuple.__new__(cls, (code, retained_key, retained_row, None, charge, _RAW_CODE_GENERATION))
    finally:
        del frame


class _RoleCodePayload(tuple):
    __slots__ = ()
    __new__ = _role_payload_new


def _role_code_digest(encoder, base, role, python):
    """Private immutable DATA bridge to the unchanged original role-prefix codec."""
    # This private function is also callable directly: a genuine output frame
    # alone cannot turn a foreign encoder/digest into original CODE DATA.
    check = _PREFIX_CHECK
    if (_prefix_codec_matches is not check[0] or check[0].__code__ is not check[1]
            or check[0].__globals__ is not check[2] or check[0].__defaults__ is not None
            or check[0].__kwdefaults__ is not None or check[0].__closure__ is not None
            or not check[0]()):
        return encoder.digest(base.__code__, code=True).hex()
    if (type(encoder) is not _PREFIX_ENCODER
            or set(vars(encoder)) != {'nodes', 'bytes', 'active', 'mutable_seen'}):
        return encoder.digest(base.__code__, code=True).hex()
    method = encoder.digest
    if (type(method) is not MethodType or method.__self__ is not encoder
            or method.__func__ is not _PREFIX_ENCODER.digest):
        return method(base.__code__, code=True).hex()
    if (type(encoder.nodes) is not int or encoder.nodes < 0
            or type(encoder.bytes) is not int or encoder.bytes < 0
            or type(encoder.active) is not set or encoder.active
            or type(encoder.mutable_seen) is not dict or len(encoder.mutable_seen) != 1
            or type(role) is not dict or len(role) != 2):
        return method(base.__code__, code=True).hex()
    for name in role:
        if type(name) is not str or name not in ('module', 'qualname'):
            return method(base.__code__, code=True).hex()
    if type(role.get('module')) is not str or type(role.get('qualname')) is not str:
        return method(base.__code__, code=True).hex()
    seen_key = next(iter(encoder.mutable_seen))
    if type(seen_key) is not int or seen_key != id(role):
        return method(base.__code__, code=True).hex()
    seen_row = encoder.mutable_seen[seen_key]
    if (type(seen_row) is not tuple or len(seen_row) != 2 or seen_row[0] is not role
            or type(seen_row[1]) is not int or seen_row[1] != 0):
        return method(base.__code__, code=True).hex()
    code = base.__code__; cache = _RAW_CODE_CACHE; issued = _RAW_CODE_ISSUED
    key = ('role', id(code), role['module'], role['qualname'])
    temporary = OrderedDict(); candidate = None
    with _cache_lock(_RAW_CODE_LOCK):
        valid = len(cache) == len(issued); seen_payloads = set()
        if valid:
            for row in cache.values():
                if ((type(row) is not _RAW_PAYLOAD_CLASS and type(row) is not _ROLE_PAYLOAD_CLASS)
                        or id(row) in seen_payloads or issued.get(id(row)) is not row or len(row) != 6
                        or row[5] is not _RAW_CODE_GENERATION):
                    valid = False; break
                seen_payloads.add(id(row))
        if not valid:
            cache.clear(); issued.clear()
        candidate = cache.get(key)
        if type(candidate) is _ROLE_PAYLOAD_CLASS and candidate[0] is code:
            temporary[candidate[1]] = candidate[2]
    # This exact original helper checks role-only mutable_seen ordinal zero,
    # current Python/key, exact starting counters, codec budgets and both65KiB
    # bounds itself. No held default/manifest/function result enters the seed.
    head = _ROLE_PREFIX_HEAD
    if (_code_prefix_digest is not head[0] or head[0].__code__ is not head[1]
            or head[0].__globals__ is not head[2] or head[0].__defaults__ is not None
            or head[0].__kwdefaults__ is not None or head[0].__closure__ is not None):
        return encoder.digest(code, code=True).hex()
    result = head[0](encoder, base, role, python, (temporary, _RAW_CODE_LOCK))
    if len(temporary) != 1:
        return result
    retained_key, retained_row = next(iter(temporary.items()))
    if (retained_row[0] is not code or retained_row[3] != result
            or retained_row[2] != (encoder.nodes, encoder.bytes)):
        return result
    charge = retained_row[4] + 2048
    if charge > 65_536:
        return result
    check = _PREFIX_CHECK
    if (_prefix_codec_matches is not check[0] or check[0].__code__ is not check[1]
            or check[0].__globals__ is not check[2] or check[0].__defaults__ is not None
            or check[0].__kwdefaults__ is not None or check[0].__closure__ is not None
            or not check[0]()):
        return result
    with _cache_lock(_RAW_CODE_LOCK):
        if (cache.get(key) is candidate and type(candidate) is _ROLE_PAYLOAD_CLASS
                and candidate[1] is retained_key and candidate[2] is retained_row
                and issued.get(id(candidate)) is candidate):
            cache.move_to_end(key)
            return result
        payload = _ROLE_PAYLOAD_CLASS(code, retained_key, retained_row, charge)
        previous = cache.get(key)
        try:
            issued[id(payload)] = payload
            cache[key] = payload; cache.move_to_end(key)
        except BaseException:
            issued.pop(id(payload), None)
            if cache.get(key) is payload:
                if previous is None: cache.pop(key)
                else: cache[key] = previous
            raise
        if previous is not None: issued.pop(id(previous), None)
        while (len(cache) > 1024 or sum([row[4] for row in cache.values()])
                + _PREFIX_GETSIZEOF(cache) + _PREFIX_GETSIZEOF(issued) > 8 * 1024 * 1024):
            _, retired = cache.popitem(last=False)
            issued.pop(id(retired), None)
    return result


def _prefix_codec_matches():
    namespace = _PREFIX_NAMESPACE
    # Check codec builtin dispatch before using any builtin selector below.
    for name, value in _PREFIX_BUILTINS:
        if (namespace.get(name, value) is not value
                or _PREFIX_BUILTINS_MODULE.__dict__.get(name) is not value):
            return False
    if (namespace.get('_Encoder') is not _PREFIX_ENCODER
            or _PREFIX_ENCODER.__bases__ != (object,)
            or _PREFIX_ENCODER.__new__ is not object.__new__
            or _PREFIX_ENCODER.__getattribute__ is not object.__getattribute__
            or _PREFIX_ENCODER.__setattr__ is not object.__setattr__):
        return False
    # The original constructor uses instance fields, never class descriptors.
    # A forwarding property still changes digest getter/setter dispatch; retain
    # the full original call before reading any instance metadata in that case.
    for name in ('nodes', 'bytes', 'active', 'mutable_seen'):
        # Retain the original callable/operand lookup order and read a fresh
        # native view here; no namespace or successful check crosses a row.
        _vars_call = vars
        _vars_owner = _PREFIX_ENCODER
        try:
            _vars_type = type
            _vars_native = (_vars_call is _PREFIX_NATIVE_VARS
                and _vars_type is _RAW_CODE_TYPE
                and (_vars_type(_vars_owner) is _vars_type
                    or (_vars_type(_vars_owner) is _PREFIX_NATIVE_MODULE_TYPE
                        and _PREFIX_NATIVE_MODULE_TYPE is _vars_type(sys))))
        except NameError:
            _vars_native = False  # Optional selection only; not the actual getter.
        _vars_namespace = _vars_owner.__dict__ if _vars_native else _vars_call(_vars_owner)
        if name in _vars_namespace:
            return False
    if (namespace.get('_RawCodePayload') is not _RAW_PAYLOAD_CLASS
            or type(_RAW_PAYLOAD_CLASS) is not type or _RAW_PAYLOAD_CLASS.__bases__ != (tuple,)
            or _RAW_PAYLOAD_CLASS.__new__ is not _raw_payload_new
            or _RAW_PAYLOAD_CLASS.__init__ is not tuple.__init__
            or _RAW_PAYLOAD_CLASS.__getattribute__ is not tuple.__getattribute__
            or _RAW_PAYLOAD_CLASS.__setattr__ is not tuple.__setattr__
            or _RAW_PAYLOAD_CLASS.__getitem__ is not tuple.__getitem__
            or _RAW_PAYLOAD_CLASS.__len__ is not tuple.__len__
            or _RAW_PAYLOAD_CLASS.__iter__ is not tuple.__iter__
            or type(_RAW_PAYLOAD_CLASS.__slots__) is not tuple
            or _RAW_PAYLOAD_CLASS.__slots__ != ()):
        return False
    if (namespace.get('_RoleCodePayload') is not _ROLE_PAYLOAD_CLASS
            or type(_ROLE_PAYLOAD_CLASS) is not type or _ROLE_PAYLOAD_CLASS.__bases__ != (tuple,)
            or _ROLE_PAYLOAD_CLASS.__new__ is not _role_payload_new
            or _ROLE_PAYLOAD_CLASS.__init__ is not tuple.__init__
            or _ROLE_PAYLOAD_CLASS.__getattribute__ is not tuple.__getattribute__
            or _ROLE_PAYLOAD_CLASS.__setattr__ is not tuple.__setattr__
            or _ROLE_PAYLOAD_CLASS.__getitem__ is not tuple.__getitem__
            or _ROLE_PAYLOAD_CLASS.__len__ is not tuple.__len__
            or _ROLE_PAYLOAD_CLASS.__iter__ is not tuple.__iter__
            or type(_ROLE_PAYLOAD_CLASS.__slots__) is not tuple
            or _ROLE_PAYLOAD_CLASS.__slots__ != ()):
        return False
    for owner, name, fn, code, ns, module, qualname in _PREFIX_FUNCTIONS:
        _vars_call = vars
        _vars_owner = owner
        try:
            _vars_type = type
            _vars_native = (_vars_call is _PREFIX_NATIVE_VARS
                and _vars_type is _RAW_CODE_TYPE
                and (_vars_type(_vars_owner) is _vars_type
                    or (_vars_type(_vars_owner) is _PREFIX_NATIVE_MODULE_TYPE
                        and _PREFIX_NATIVE_MODULE_TYPE is _vars_type(sys))))
        except NameError:
            _vars_native = False
        _vars_namespace = _vars_owner.__dict__ if _vars_native else _vars_call(_vars_owner)
        if (_vars_namespace.get(name) is not fn or type(fn) is not FunctionType
                or fn.__code__ is not code or fn.__globals__ is not ns
                or fn.__closure__ is not None or type(fn.__module__) is not str
                or type(fn.__qualname__) is not str or fn.__module__ != module
                or fn.__qualname__ != qualname):
            return False
        defaults = fn.__defaults__; kw = fn.__kwdefaults__
        if name == 'digest':
            if (type(defaults) is not tuple or len(defaults) != 1
                    or type(defaults[0]) is not int or defaults[0] != 0
                    or type(kw) is not dict or len(kw) != 1):
                return False
            key = next(iter(kw))
            if type(key) is not str or key != 'code' or kw[key] is not False:
                return False
        elif name == '_describe':
            if (type(defaults) is not tuple or len(defaults) != 1
                    or defaults[0] is not None or kw is not None):
                return False
        elif name == 'freeze_function':
            if defaults is not None or type(kw) is not dict or len(kw) != 1:
                return False
            key = next(iter(kw))
            if type(key) is not str or key != '_code_prefixes' or kw[key] is not None:
                return False
        elif defaults is not None or kw is not None:
            return False
    if _PREFIX_LIMITS is _PREFIX_FACTORY_LIMITS:
        _prefix_seen=False
        for _prefix_row in _PREFIX_FACTORY_LIMITS:
            try:
                _prefix_key, _prefix_value = _prefix_row
                del _prefix_row
                _prefix_seen=True
                _prefix_condition = type(namespace.get(_prefix_key)) is not int or namespace[_prefix_key] != _prefix_value
            except StopIteration as exc:
                raise RuntimeError('generator raised StopIteration') from exc
            # any() applies predicate truth outside the original generator body.
            if _prefix_condition:
                return False
            del _prefix_condition
        if _prefix_seen:
            del _prefix_key, _prefix_value
    else:
        if any(type(namespace.get(k)) is not int or namespace[k] != v
               for k, v in _PREFIX_LIMITS):
            return False
    if _PREFIX_GLOBALS is _PREFIX_FACTORY_GLOBALS:
        _prefix_seen=False
        for _prefix_row in _PREFIX_FACTORY_GLOBALS:
            try:
                _prefix_key, _prefix_value = _prefix_row
                del _prefix_row
                _prefix_seen=True
                _prefix_condition = namespace.get(_prefix_key) is not _prefix_value
            except StopIteration as exc:
                raise RuntimeError('generator raised StopIteration') from exc
            if _prefix_condition:
                return False
            del _prefix_condition
        if _prefix_seen:
            del _prefix_key, _prefix_value
    else:
        if any(namespace.get(k) is not v for k, v in _PREFIX_GLOBALS):
            return False
    if _PREFIX_DISPATCH is _PREFIX_FACTORY_DISPATCH:
        _prefix_seen=False
        for _prefix_row in _PREFIX_FACTORY_DISPATCH:
            try:
                _prefix_owner, _prefix_name, _prefix_value = _prefix_row
                del _prefix_row
                _prefix_seen=True
                _prefix_condition = getattr(_prefix_owner, _prefix_name, None) is _prefix_value
            except StopIteration as exc:
                raise RuntimeError('generator raised StopIteration') from exc
            # all() also applies predicate truth after the original yield.
            if not _prefix_condition:
                return False
            del _prefix_condition
        if _prefix_seen:
            del _prefix_owner, _prefix_name, _prefix_value
    else:
        return all(getattr(owner, name, None) is value
                   for owner, name, value in _PREFIX_DISPATCH)
    return True


def _code_prefix_digest(encoder, base, role, python, prefixes):
    """Reuse only original-code traversal DATA; all other fields stay fresh."""
    if (type(prefixes) is not tuple or len(prefixes) != 2
            or type(prefixes[0]) is not OrderedDict
            or type(prefixes[1]) is not _PREFIX_RLOCK_TYPE):
        return encoder.digest(base.__code__, code=True).hex()
    cache, lock = prefixes; code = base.__code__
    # Verify the actual codec contract: role is the ONLY mutable object seen,
    # at ordinal zero. Never adopt other temporary mutable traversal entries.
    if (encoder.active or len(encoder.mutable_seen) != 1
            or encoder.mutable_seen.get(id(role), (None, -1))[0] is not role
            or encoder.mutable_seen[id(role)][1] != 0):
        return encoder.digest(code, code=True).hex()
    # No additional serializer call: JSON dispatch can have user-visible
    # side effects. Qualify only _python_identity's exact primitive form.
    names = ('implementation', 'cache_tag', 'version', 'implementation_version')
    if (type(python) is not dict or len(python) != 4
            or any(type(name) is not str or name not in names for name in python)):
        return encoder.digest(code, code=True).hex()
    implementation = python['implementation']; cache_tag = python['cache_tag']
    versions = (python['version'], python['implementation_version'])
    if (type(implementation) is not str or len(implementation) > 64
            or not (cache_tag is None or type(cache_tag) is str and len(cache_tag) <= 128)):
        return encoder.digest(code, code=True).hex()
    for version in versions:
        if (type(version) is not list or len(version) != 5
                or any(type(version[index]) is not int
                       or version[index].bit_length() > 64 for index in (0, 1, 2, 4))
                or type(version[3]) is not str or len(version[3]) > 32):
            return encoder.digest(code, code=True).hex()
    python_key = (implementation, cache_tag, tuple(versions[0]), tuple(versions[1]))
    # Only this pinned CPython 3.12.10 primitive key has the ASCII envelope.
    # Even allowing 80-byte str headers, 32-byte GC headers and 36-byte ints,
    # its 3 tuples + 4 strings + 8 ints charge at most 944 bytes (< 2048).
    # No retained entry charge is trusted; unknown/foreign inputs stay legacy.
    charge_previewed = False
    try:
        canonical_hit = (type is _RAW_CODE_TYPE and len is _RAW_CODE_LEN
            and tuple is type(()) and dict is type({})
            and str is type('') and int is type(0)
            and builtins is _PREFIX_BUILTINS_MODULE
            and sum is _PREFIX_ORIGINAL_SUM and builtins.sum is _PREFIX_ORIGINAL_SUM
            and _PREFIX_GETSIZEOF is _PREFIX_ORIGINAL_GETSIZEOF
            and sys.getsizeof is _PREFIX_ORIGINAL_GETSIZEOF
            and id is builtins.id and type(id) is type(_PREFIX_ORIGINAL_GETSIZEOF)
            and id.__module__ == 'builtins' and id.__name__ == 'id'
            and type(code) is CodeType and type(role) is dict and len(role) == 2
            and type(python_key) is tuple and len(python_key) == 4
            and type(python_key[0]) is str and type(python_key[1]) is str
            and type(python_key[2]) is tuple and len(python_key[2]) == 5
            and type(python_key[3]) is tuple and len(python_key[3]) == 5
            and type(python_key[2][0]) is int and type(python_key[2][1]) is int
            and type(python_key[2][2]) is int and type(python_key[2][3]) is str
            and type(python_key[2][4]) is int
            and type(python_key[3][0]) is int and type(python_key[3][1]) is int
            and type(python_key[3][2]) is int and type(python_key[3][3]) is str
            and type(python_key[3][4]) is int
            and python_key == ('cpython', 'cpython-312',
                (3, 12, 10, 'final', 0), (3, 12, 10, 'final', 0))
            and python_key[0].isascii() and python_key[1].isascii()
            and python_key[2][3].isascii() and python_key[3][3].isascii())
    except NameError:
        canonical_hit = False
    if canonical_hit:
        for role_key in role:
            if type(role_key) is not str or role_key not in ('module', 'qualname'):
                canonical_hit = False
                break
        if canonical_hit:
            canonical_hit = type(role['module']) is str and type(role['qualname']) is str
    if canonical_hit:
        # Capture the pre-lookup native charge dispatch. A foreign cache-key
        # equality can change aliases; legacy charge already ran before it.
        charge_sizeof = _PREFIX_GETSIZEOF; charge_sum = sum
        charge_previewed = True
        key = (id(code), role['module'], role['qualname'], python_key)
        before = (encoder.nodes, encoder.bytes)
        with _cache_lock(lock):
            entry = cache.get(key)
            if (type(entry) is tuple and len(entry) == 6 and entry[5] is _PREFIX_GENERATION
                    and entry[0] is code and entry[1] == before):
                encoder.nodes, encoder.bytes = entry[2]
                cache.move_to_end(key)
                return entry[3]
    # MISS still computes the complete original native charge, with the same
    # pre-lookup callables. Never perform a second foreign key lookup.
    # Count nested retained tuples and primitives, conservatively including
    # shared values repeatedly. This is DATA charge, not an exact heap claim.
    # On the original builtin dispatch these operands are exact immutable
    # primitives/tuples. PEP 709 inlines the comprehensions and avoids
    # generator resume events while computing the same fresh byte charge.
    # Foreign dispatch keeps the original lazy evaluation and error order.
    if charge_previewed:
        python_charge = (charge_sizeof(python_key)
            + charge_sum([charge_sizeof(value) for value in python_key[:2]])
            + charge_sum([charge_sizeof(version)
                  + charge_sum([charge_sizeof(value) for value in version])
                  for version in python_key[2:]]))
    elif (sum is _PREFIX_ORIGINAL_SUM and builtins.sum is _PREFIX_ORIGINAL_SUM
            and _PREFIX_GETSIZEOF is _PREFIX_ORIGINAL_GETSIZEOF
            and sys.getsizeof is _PREFIX_ORIGINAL_GETSIZEOF):
        python_charge = (_PREFIX_GETSIZEOF(python_key)
            + sum([_PREFIX_GETSIZEOF(value) for value in python_key[:2]])
            + sum([_PREFIX_GETSIZEOF(version)
                  + sum([_PREFIX_GETSIZEOF(value) for value in version])
                  for version in python_key[2:]]))
    else:
        python_charge = (_PREFIX_GETSIZEOF(python_key)
            + sum(_PREFIX_GETSIZEOF(value) for value in python_key[:2])
            + sum(_PREFIX_GETSIZEOF(version)
                  + sum(_PREFIX_GETSIZEOF(value) for value in version)
                  for version in python_key[2:]))
    if python_charge > 2048:
        return encoder.digest(code, code=True).hex()
    if not charge_previewed:
        key = (id(code), role['module'], role['qualname'], python_key)
        before = (encoder.nodes, encoder.bytes)
        with _cache_lock(lock):
            entry = cache.get(key)
            if (type(entry) is tuple and len(entry) == 6 and entry[5] is _PREFIX_GENERATION
                    and entry[0] is code and entry[1] == before):
                encoder.nodes, encoder.bytes = entry[2]
                cache.move_to_end(key)
                return entry[3]
    digest = encoder.digest(code, code=True).hex()
    if (encoder.active or len(encoder.mutable_seen) != 1
            or encoder.mutable_seen.get(id(role), (None, -1))[0] is not role
            or encoder.mutable_seen[id(role)][1] != 0):
        return digest
    charge = _immutable_code_prefix_charge(code)
    if charge is None:
        return digest
    # Conservative exposed-Python-DATA charge, including non-coded metadata
    # and per-entry overhead; not a claim about the interpreter's exact heap.
    charge += sum(_PREFIX_GETSIZEOF(value) for value in key[:3]) + python_charge + 512
    if charge > 65_536:
        return digest
    entry = (code, before, (encoder.nodes, encoder.bytes), digest, charge, _PREFIX_GENERATION)
    with _cache_lock(lock):
        cache[key] = entry; cache.move_to_end(key)
        # PEP709 inlines these list comprehensions: factory DATA avoids
        # per-row generator resume/yield profile events while holding the lock.
        # Foreign/defective rows retain the old lazy effect/error ordering.
        while len(cache) > 1024 or (
                sum([row[4] for row in cache.values()])
                if all([type(row) is tuple and len(row) == 6 and type(row[4]) is int
                        for row in cache.values()])
                else sum(row[4] for row in cache.values())) > 8 * 1024 * 1024:
            cache.popitem(last=False)
    return digest


def _describe(function, _code_prefixes=None):
    base, owner, binding = _target(function)
    if base.__closure__:
        raise LoadedCodeIdentityUnavailable('closure values are not qualified')
    encoder = _Encoder()
    role = {'module': base.__module__, 'qualname': base.__qualname__}
    if type(role['module']) is not str or type(role['qualname']) is not str:
        raise LoadedCodeIdentityUnavailable('invalid callable role')
    encoder.digest(role)
    python = _python_identity()
    check = _PREFIX_CHECK
    if (_code_prefixes is not None and _prefix_codec_matches is check[0]
            and check[0].__code__ is check[1] and check[0].__globals__ is check[2]
            and check[0].__defaults__ is None and check[0].__kwdefaults__ is None
            and check[0]()):
        if _code_prefixes is _MATCH_ROLE_CONTEXT:
            # Source/alias/body/default fences precede the new private callee.
            head = _ROLE_CODE_HEAD
            if (_role_code_digest is head[0] and head[0].__code__ is head[1]
                    and head[0].__globals__ is head[2] and head[0].__defaults__ is None
                    and head[0].__kwdefaults__ is None and head[0].__closure__ is None):
                code_sha256 = head[0](encoder, base, role, python)
            else:
                code_sha256 = encoder.digest(base.__code__, code=True).hex()
        else:
            code_sha256 = _code_prefix_digest(encoder, base, role, python, _code_prefixes)
    else:
        code_sha256 = encoder.digest(base.__code__, code=True).hex()
    manifest = {
        'schema_version': 1,
        'kind': 'loaded_python_function_v1',
        'binding_kind': binding,
        'callable_role': role,
        'python': python,
        'code_sha256': code_sha256,
        'defaults_sha256': encoder.digest(base.__defaults__).hex(),
        'kwdefaults_sha256': encoder.digest(base.__kwdefaults__).hex(),
        'closure': 'absent',
        'global_dependencies_verified': False,
        'owner_state_verified': False,
        'source_authority_verified': False,
        'code_location_bound': False,
    }
    return base, owner, _canonical(manifest)


@dataclass(frozen=True, slots=True)
class FrozenFunction:
    _function: object = field(repr=False)
    _base: object = field(repr=False)
    _owner: object = field(repr=False)
    _manifest: bytes = field(repr=False)
    sha256: str

    @property
    def function(self):
        """The exact original callable to invoke, without another module lookup."""
        return self._function

    @property
    def manifest(self):
        """Fresh metadata, never executable constants or default values."""
        return json.loads(self._manifest)

    def matches(self, current_callable):
        try:
            # Foreign/default-mutated dispatch retains the exact old unary call.
            describe = _describe
            try:
                head = _MATCH_DESCRIBE_HEAD; context = _MATCH_ROLE_CONTEXT
                eligible = (type is _RAW_CODE_TYPE and len is _RAW_CODE_LEN
                    and type(head) is tuple and len(head) == 3 and describe is head[0]
                    and describe.__code__ is head[1] and describe.__globals__ is head[2]
                    and type(describe.__defaults__) is tuple and len(describe.__defaults__) == 1
                    and describe.__defaults__[0] is None and describe.__kwdefaults__ is None
                    and describe.__closure__ is None)
            except NameError:
                eligible = False  # Only optional selection; never catch the actual call.
            if eligible:
                base, owner, manifest = describe(current_callable, context)
            else:
                base, owner, manifest = describe(current_callable)
            return (base is self._base and owner is self._owner
                    and manifest == self._manifest)
        except (LoadedCodeIdentityUnavailable, ValueError, TypeError, RuntimeError,
                OverflowError, RecursionError):
            return False


def freeze_function(function, *, _code_prefixes=None):
    """Freeze an actual target; unsupported values fail without qualification.

    This performs no source reads or imports of the callable's defining module.
    Repeated checks detect ordinary mutation, not hostile mutate-and-restore or
    an atomic snapshot of arbitrary process globals.
    """
    try:
        base, owner, manifest = _describe(function, _code_prefixes)
        again_base, again_owner, again_manifest = _describe(function, _code_prefixes)
        if base is not again_base or owner is not again_owner or manifest != again_manifest:
            raise LoadedCodeIdentityUnavailable('callable changed during qualification')
        return FrozenFunction(function, base, owner, manifest,
                              hashlib.sha256(manifest).hexdigest())
    except LoadedCodeIdentityUnavailable:
        raise
    except (ValueError, TypeError, RuntimeError, OverflowError, RecursionError) as exc:
        raise LoadedCodeIdentityUnavailable('loaded identity could not be frozen') from exc


# A prefix hit is valid only under this exact original codec body/default/
# dispatch state. Changes fall back to the public full codec, never to a prior
# success. The caller's cache contains no callable/binding/default results.
# Raw state is module-owned; there is deliberately no caller-supplied store.
_RAW_CODE_CACHE = OrderedDict()
_RAW_CODE_ISSUED = {}
_RAW_CODE_LOCK = _PREFIX_RLOCK_TYPE()
_CACHE_LOCK_FACTORY = (_bounded_raw_cache_lock, _bounded_raw_cache_lock.__code__, _bounded_raw_cache_lock.__closure__[0],
                       _bounded_raw_cache_lock.__wrapped__, _bounded_raw_cache_lock.__wrapped__.__code__)
_RAW_CODE_GENERATION = object()
_RAW_PAYLOAD_CLASS = _RawCodePayload
_RAW_CODE_HEAD = (_raw_code_digest, _raw_code_digest.__code__, globals())
_ROLE_PAYLOAD_CLASS = _RoleCodePayload
_ROLE_CODE_HEAD = (_role_code_digest, _role_code_digest.__code__, globals())
_MATCH_ROLE_CONTEXT = object()
_MATCH_DESCRIBE_HEAD = (_describe, _describe.__code__, globals())
_ROLE_PREFIX_HEAD = (_code_prefix_digest, _code_prefix_digest.__code__, globals())
_RAW_CODE_TYPE = type
# Optional native-dispatch DATA; these are never invoked as callables. Missing
# or different references select the original vars expression at its callsite.
_PREFIX_NATIVE_VARS = vars
_PREFIX_NATIVE_MODULE_TYPE = type(sys)
_RAW_CODE_LEN = len
_PREFIX_NAMESPACE = globals()
# Prefix DATA from another module/codec generation must never be reused.
_PREFIX_GENERATION = object()
_PREFIX_BUILTINS_MODULE = builtins
_PREFIX_ORIGINAL_ANY = builtins.any
_PREFIX_ORIGINAL_SUM = builtins.sum
_PREFIX_ORIGINAL_GETSIZEOF = sys.getsizeof
_PREFIX_ORIGINAL_ALL = builtins.all
_PREFIX_STOP_ITERATION = StopIteration
_PREFIX_RUNTIME_ERROR = RuntimeError
_PREFIX_BUILTINS = tuple((name, vars(builtins)[name]) for name in (
    'type', 'id', 'len', 'any', 'all', 'sum', 'vars', 'getattr', 'globals',
    'object', 'bool', 'int', 'float', 'complex', 'str', 'bytes', 'tuple',
    'list', 'dict', 'set', 'frozenset', 'next', 'iter', 'max', 'abs', 'StopIteration', 'RuntimeError'))
_PREFIX_ENCODER = _Encoder
_PREFIX_GETSIZEOF = sys.getsizeof
_PREFIX_CHECK = (_prefix_codec_matches, _prefix_codec_matches.__code__, globals())
_PREFIX_LIMITS = (('MAX_BYTES', 2097152), ('MAX_NODES', 20000), ('MAX_DEPTH', 64),
                  ('MAX_ITEMS', 10000), ('MAX_INTEGER_BITS', 16384))
_PREFIX_GLOBALS = tuple((name, globals()[name]) for name in (
    'CodeType', 'FunctionType', 'MethodType', 'timedelta', 'LoadedCodeIdentityUnavailable',
    'hashlib', 'math', 'struct', 'sys', 'OrderedDict', '_PREFIX_RLOCK_TYPE', '_PREFIX_GETSIZEOF',
    'builtins', '_PREFIX_BUILTINS_MODULE', '_PREFIX_GENERATION',
    '_PREFIX_ORIGINAL_ANY', '_PREFIX_ORIGINAL_SUM', '_PREFIX_ORIGINAL_GETSIZEOF',
    '_PREFIX_ORIGINAL_ALL', '_PREFIX_STOP_ITERATION', '_PREFIX_RUNTIME_ERROR',
    '_RAW_CODE_CACHE', '_RAW_CODE_ISSUED', '_RAW_CODE_LOCK', '_RAW_CODE_GENERATION',
    '_RAW_PAYLOAD_CLASS', '_RAW_CODE_HEAD', '_RAW_CODE_TYPE', '_RAW_CODE_LEN',
    '_ROLE_PAYLOAD_CLASS', '_ROLE_CODE_HEAD', '_MATCH_ROLE_CONTEXT', '_ROLE_PREFIX_HEAD',
    '_MATCH_DESCRIBE_HEAD', '_cache_lock', '_bounded_raw_cache_lock', '_CACHE_LOCK_FACTORY', '_lock_monotonic',
    '_LOCK_TIMEOUT_MAX', '_ORIGINAL_QUOTE_SOURCE_DEADLINE', 'OriginalQuoteSourceDeadlineExpired'))
_PREFIX_DISPATCH = ((hashlib, 'sha256', hashlib.sha256),
                    (math, 'isfinite', math.isfinite), (struct, 'pack', struct.pack),
                    (sys, 'getsizeof', sys.getsizeof), (sys, '_getframe', sys._getframe))
_PREFIX_FUNCTIONS = tuple((owner, name, fn, fn.__code__, fn.__globals__, fn.__module__, fn.__qualname__)
    for owner, names in ((_Encoder, ('__init__', '_charge', 'digest', '_container')),
        (sys.modules[__name__], ('_python_identity', '_canonical', '_target', '_describe',
            'freeze_function', '_immutable_code_prefix_charge', '_code_prefix_digest', '_prefix_codec_matches',
            '_immutable_raw_code_charge', '_raw_payload_new', '_raw_code_digest',
            '_role_payload_new', '_role_code_digest', '_cache_lock')))
    for name in names for fn in (vars(owner)[name],))

# Original immutable factory row tuples; never successful-check results.
_PREFIX_FACTORY_LIMITS = _PREFIX_LIMITS
_PREFIX_FACTORY_GLOBALS = _PREFIX_GLOBALS
_PREFIX_FACTORY_DISPATCH = _PREFIX_DISPATCH
