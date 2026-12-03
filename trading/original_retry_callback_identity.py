"""Bounded loaded identity for the one original FUTREND OHLCV callback.

This is a process-local binding observation, never source, owner-state or
execution authority. Defining runtime modules must already be loaded.
"""
from dataclasses import dataclass, field
import hashlib
import json
import re
import sys
from types import CellType, CodeType, FunctionType, ModuleType

from trading.loaded_code_identity import (
    LoadedCodeIdentityUnavailable, _Encoder, _canonical, _python_identity,
)

_MODULE = 'trading.futrend_flow_helpers'
_OUTER = 'fetch_futrend_closes'
_QUALNAME = 'fetch_futrend_closes.<locals>._fetch_once'
_BUDGET_MODULE = 'bot_utils.api_budget'
_FREEVARS = ('ApiCallReservation', 'full_symbol', 'host', 'need',
             'record_api_error', 'tf', 'try_consume_api_call')
_SERVICES = ('record_api_error', 'try_consume_api_call')
_FULL_SYMBOL = re.compile(r'[A-Z0-9]{1,24}/USDT:USDT\Z')
_SHA = re.compile(r'[0-9a-f]{64}\Z')
MAX_NEED = 10_000
MAX_MANIFEST_BYTES = 16 * 1024
_DIGEST_FIELDS = {'code_sha256', 'defaults_sha256', 'kwdefaults_sha256'}
_FIELDS = {'schema_version', 'kind', 'callable_role', 'python',
           'code_sha256', 'defaults_sha256', 'kwdefaults_sha256',
           'freevars', 'bindings', 'operands', 'global_dependencies_verified',
           'owner_state_verified', 'source_authority_verified', 'code_location_bound'}


def _fail():
    raise LoadedCodeIdentityUnavailable('unsupported original retry callback identity')


def _shape(value, fields):
    if (type(value) is not dict or len(value) != len(fields)
            or any(type(key) is not str for key in value) or set(value) != fields):
        _fail()


def _sha(value):
    if type(value) is not str or len(value) != 64 or _SHA.fullmatch(value) is None:
        _fail()


def _scalars(bindings):
    symbol, tf, need = bindings['full_symbol'], bindings['tf'], bindings['need']
    if (type(symbol) is not str or len(symbol) > 34
            or _FULL_SYMBOL.fullmatch(symbol) is None
            or type(tf) is not str or tf not in ('1h', '4h', '1d')
            or type(need) is not int or not 1 <= need <= MAX_NEED):
        _fail()


def _validate_python(value):
    _shape(value, {'implementation', 'cache_tag', 'version', 'implementation_version'})
    for name in ('implementation', 'cache_tag'):
        text = value[name]
        if name == 'cache_tag' and text is None:
            continue
        if (type(text) is not str or not 0 < len(text) <= 128
                or any(ord(char) < 32 or ord(char) > 126 for char in text)):
            _fail()
    for name in ('version', 'implementation_version'):
        parts = value[name]
        if type(parts) is not list or len(parts) != 5:
            _fail()
        if any(type(parts[index]) is not int or not 0 <= parts[index] <= 100_000
               for index in (0, 1, 2, 4)):
            _fail()
        if type(parts[3]) is not str or parts[3] not in ('alpha', 'beta', 'candidate', 'final'):
            _fail()


def validate_callback_manifest(value):
    """Return fresh closed metadata, without resolving or importing natives."""
    _shape(value, _FIELDS)
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or type(value['kind']) is not str
            or value['kind'] != 'original_futrend_fetch_callback_v1'):
        _fail()
    role = value['callable_role']
    _shape(role, {'module', 'qualname'})
    if (type(role['module']) is not str or role['module'] != _MODULE
            or type(role['qualname']) is not str or role['qualname'] != _QUALNAME):
        _fail()
    _validate_python(value['python'])
    for name in _DIGEST_FIELDS:
        _sha(value[name])
    freevars = value['freevars']
    if (type(freevars) is not list or len(freevars) != len(_FREEVARS)
            or any(type(name) is not str for name in freevars)
            or tuple(freevars) != _FREEVARS):
        _fail()
    bindings = value['bindings']
    _shape(bindings, {'ApiCallReservation', 'host', *_SERVICES})
    _shape(value['operands'], {'full_symbol', 'tf', 'need'})
    _scalars(value['operands'])
    host = bindings['host']
    _shape(host, {'reference'})
    if type(host['reference']) is not str or host['reference'] != 'host':
        _fail()
    klass = bindings['ApiCallReservation']
    _shape(klass, {'kind', 'module', 'name'})
    if any(type(klass[key]) is not str or klass[key] != expected for key, expected in (
            ('kind', 'class'), ('module', _BUDGET_MODULE), ('name', 'ApiCallReservation'))):
        _fail()
    for name in _SERVICES:
        service = bindings[name]
        _shape(service, {'kind', 'module', 'name'} | _DIGEST_FIELDS)
        if any(type(service[key]) is not str or service[key] != expected
               for key, expected in (('kind', 'function'), ('module', _BUDGET_MODULE),
                                     ('name', name))):
            _fail()
        for key in _DIGEST_FIELDS:
            _sha(service[key])
    for name in ('global_dependencies_verified', 'owner_state_verified',
                 'source_authority_verified', 'code_location_bound'):
        if value[name] is not False:
            _fail()
    raw = _canonical(value)
    if len(raw) > MAX_MANIFEST_BYTES:
        _fail()
    return json.loads(raw)


def _loaded(name):
    module = sys.modules.get(name)
    if type(module) is not ModuleType:
        _fail()
    return module.__dict__


def _code_digests(function, encoder):
    return {'code_sha256': encoder.digest(function.__code__, code=True).hex(),
            'defaults_sha256': encoder.digest(function.__defaults__).hex(),
            'kwdefaults_sha256': encoder.digest(function.__kwdefaults__).hex()}


def _describe(owner, operation, bindings):
    _shape(bindings, set(_FREEVARS))
    _scalars(bindings)
    if owner is None or type(operation) is not FunctionType or bindings['host'] is not owner:
        _fail()
    namespace, budget = _loaded(_MODULE), _loaded(_BUDGET_MODULE)
    outer = namespace.get(_OUTER)
    if (type(outer) is not FunctionType or outer.__globals__ is not namespace
            or type(outer.__module__) is not str
            or outer.__module__ != _MODULE or outer.__qualname__ != _OUTER
            or operation.__globals__ is not namespace
            or type(operation.__module__) is not str
            or operation.__module__ != _MODULE or operation.__qualname__ != _QUALNAME):
        _fail()
    codes = tuple(code for code in outer.__code__.co_consts
                  if type(code) is CodeType and code.co_name == '_fetch_once')
    if len(codes) != 1 or operation.__code__ is not codes[0]:
        _fail()
    if operation.__code__.co_freevars != _FREEVARS:
        _fail()
    cells = operation.__closure__
    if type(cells) is not tuple or len(cells) != len(_FREEVARS):
        _fail()
    for name, cell in zip(_FREEVARS, cells):
        if type(cell) is not CellType or cell.cell_contents is not bindings[name]:
            _fail()
    klass = bindings['ApiCallReservation']
    if (type(klass) is not type or klass is not budget.get('ApiCallReservation')
            or type(klass.__module__) is not str or klass.__module__ != _BUDGET_MODULE
            or klass.__qualname__ != 'ApiCallReservation'):
        _fail()
    encoder = _Encoder()
    roles = {'ApiCallReservation': {'kind': 'class', 'module': _BUDGET_MODULE,
                                  'name': 'ApiCallReservation'},
             'host': {'reference': 'host'}}
    for name in _SERVICES:
        service = bindings[name]
        if (type(service) is not FunctionType or service is not budget.get(name)
                or service.__globals__ is not budget or service.__closure__ is not None
                or type(service.__module__) is not str
                or service.__module__ != _BUDGET_MODULE or service.__qualname__ != name):
            _fail()
        roles[name] = {'kind': 'function', 'module': _BUDGET_MODULE, 'name': name,
                       **_code_digests(service, encoder)}
    manifest = {'schema_version': 1, 'kind': 'original_futrend_fetch_callback_v1',
                'callable_role': {'module': _MODULE, 'qualname': _QUALNAME},
                'python': _python_identity(), **_code_digests(operation, encoder),
                'freevars': list(_FREEVARS), 'bindings': roles,
                'operands': {name: bindings[name] for name in ('full_symbol', 'tf', 'need')},
                'global_dependencies_verified': False, 'owner_state_verified': False,
                'source_authority_verified': False, 'code_location_bound': False}
    return outer, cells, _canonical(validate_callback_manifest(manifest))


@dataclass(frozen=True, slots=True)
class FrozenKnownCallback:
    _function: object = field(repr=False)
    _owner: object = field(repr=False)
    _outer: object = field(repr=False)
    _cells: tuple = field(repr=False)
    _values: tuple = field(repr=False)
    _manifest: bytes = field(repr=False)
    sha256: str

    @property
    def function(self):
        return self._function

    @property
    def manifest(self):
        return json.loads(self._manifest)

    def matches(self, operation):
        try:
            if operation is not self._function:
                return False
            bindings = dict(zip(_FREEVARS, self._values))
            outer, cells, manifest = _describe(self._owner, operation, bindings)
            return (outer is self._outer and len(cells) == len(self._cells)
                    and all(now is before for now, before in zip(cells, self._cells))
                    and manifest == self._manifest)
        except (ValueError, TypeError, RuntimeError, OverflowError, RecursionError):
            return False


def freeze_known_callback(owner, operation, bindings):
    """Observe exact known cells twice; no callback or service is executed.

    Identity checks detect ordinary changes, not hostile mutate-and-restore or
    an atomic snapshot of arbitrary runtime globals or owner state.
    """
    try:
        outer, cells, manifest = _describe(owner, operation, bindings)
        values = tuple(bindings[name] for name in _FREEVARS)
        again_outer, again_cells, again_manifest = _describe(
            owner, operation, dict(zip(_FREEVARS, values)))
        if (outer is not again_outer or manifest != again_manifest
                or any(left is not right for left, right in zip(cells, again_cells))):
            _fail()
        return FrozenKnownCallback(operation, owner, outer, cells, values, manifest,
                                   hashlib.sha256(manifest).hexdigest())
    except LoadedCodeIdentityUnavailable:
        raise
    except (ValueError, TypeError, RuntimeError, OverflowError, RecursionError) as exc:
        raise LoadedCodeIdentityUnavailable('original retry callback could not be frozen') from exc
