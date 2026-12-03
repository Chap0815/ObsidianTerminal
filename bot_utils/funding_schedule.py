"""Bounded current public funding schedule join; never a paid-cash witness.

Binance separates premiumIndex (rate/anchor) from fundingInfo (interval).
Unknown clock bounds stay unknown. A current read cannot attest an historical
schedule, even when the model applies it to an earlier holding window.
"""
from __future__ import annotations

import math
import inspect
import json
import sys
import threading
import time
from types import MethodType
from urllib.parse import urlsplit

from trading.loaded_code_identity import freeze_function
from trading.original_close_capture import invoke_native_close_leaf
from trading.original_persistence_receipts import canonical

MAX_SOURCE_BYTES = 65536


def _finite(value):
    if type(value) not in (int, float, str) or (type(value) is str and len(value) > 128):
        return None
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, OverflowError):
        return None


def _sample():
    from core.clock import availability_time_interval_ms
    before = invoke_native_close_leaf('clock.monotonic_ns', time.monotonic_ns, ())
    value = invoke_native_close_leaf('clock.availability_time_interval_ms', availability_time_interval_ms, ())
    after = invoke_native_close_leaf('clock.monotonic_ns', time.monotonic_ns, ())
    interval = None
    if (type(value) is tuple and len(value) == 2
            and all(type(v) is int for v in value) and 0 < value[0] <= value[1] < 2**63):
        interval = list(value)
    if type(before) is not int or type(after) is not int or not 0 <= before <= after:
        raise ValueError('funding observation monotonic order')
    return dict(monotonic_before_ns=before, monotonic_after_ns=after, utc_interval_ms=interval)


def begin_public_funding_schedule(deadline_seconds):
    if type(deadline_seconds) not in (int, float) or not math.isfinite(deadline_seconds) or not 0 < deadline_seconds <= 30:
        raise ValueError('funding schedule deadline')
    before = _sample()
    return before, before['monotonic_before_ns'] + int(deadline_seconds * 1_000_000_000)


def _check_deadline(deadline):
    now = invoke_native_close_leaf('clock.monotonic_ns', time.monotonic_ns, ())
    if type(now) is not int or now >= deadline:
        raise TimeoutError('funding schedule deadline expired')
    return (deadline - now) / 1_000_000


def _native_receiver(ex):
    module = sys.modules.get('bot_utils.thread_exchange')
    wrapper = None if module is None else vars(module).get('ThreadLocalExchange')
    if type(wrapper) is type and type(ex) is wrapper:
        tls = inspect.getattr_static(ex, '_tls', None)
        generation = inspect.getattr_static(ex, '_clone_generation', None)
        if (type(tls) is not threading.local or type(generation) is not int
                or generation < 0 or inspect.getattr_static(ex, '_closed', None) is not False):
            raise ValueError('funding TLS receiver is unavailable')
        local = threading.local.__getattribute__(tls, '__dict__')
        receiver = local.get('clone')
        if receiver is None or local.get('clone_generation') != generation:
            raise ValueError('funding requires an existing current TLS receiver')
        return receiver, local, generation
    return ex, None, None


def _native_bindings(ex):
    from trading.native_training_qualification import _origin
    receiver, local, generation = _native_receiver(ex)
    if inspect.getattr_static(receiver, 'id', None) != 'binanceusdm':
        raise ValueError('funding schedule requires Binance UM')
    targets = {'rate': ('fetch_funding_rate', 'ccxt.binance', 'binance.fetch_funding_rate'),
               'interval': ('fetch_funding_interval', 'ccxt.base.exchange', 'Exchange.fetch_funding_interval'),
               'intervals': ('fetch_funding_intervals', 'ccxt.binance', 'binance.fetch_funding_intervals')}
    compiled, bindings = {}, {}
    for key, (name, module, qualname) in targets.items():
        original, _ = _origin(module, qualname, compiled)
        actual = getattr(receiver, name, None)
        if type(actual) is not MethodType or actual.__self__ is not receiver or actual.__func__ is not original:
            raise ValueError('funding schedule requires native SDK methods')
        bindings[key] = (name, actual, freeze_function(actual), module, qualname)
    result = dict(receiver=receiver, local=local, generation=generation, targets=bindings, compiled=compiled)
    _current_bindings(ex, result)
    return result


def _binance_current_bindings(ex, bindings):
    from trading.native_training_qualification import _origin
    receiver, local, generation = _native_receiver(ex)
    if receiver is not bindings['receiver'] or local is not bindings['local'] or generation != bindings['generation']:
        raise ValueError('funding current receiver changed')
    options = inspect.getattr_static(receiver, 'options', None)
    if type(options) is not dict:
        raise ValueError('funding SDK options unavailable')
    for route in ('premiumIndex', 'fundingInfo'):
        route_options = options.get(route, {})
        if type(route_options) is not dict:
            raise ValueError('funding SDK route options')
        retries = next((mapping[key] for mapping in (route_options, options)
                        for key in ('maxRetriesOnFailure', 'defaultMaxRetriesOnFailure')
                        if mapping.get(key) is not None), 0)
        if type(retries) is not int or retries != 0:
            raise ValueError('funding schedule requires zero SDK retries')
    for name, actual, binding, module, qualname in bindings['targets'].values():
        original, _ = _origin(module, qualname, bindings['compiled'])
        current = getattr(receiver, name, None)
        if (type(current) is not MethodType or current.__self__ is not receiver
                or current.__func__ is not original or current.__func__ is not actual.__func__ or not binding.matches(current)):
            raise ValueError('funding SDK binding changed')


def _source_payload(row):
    payload = row.get('info')
    if type(payload) is not dict or len(canonical(payload)) > MAX_SOURCE_BYTES:
        raise ValueError('funding public source payload')
    # A fresh primitive copy; never add the interval to the original SDK row.
    return json.loads(canonical(payload))


def _raw_interval_response(receiver, native_symbol, selected):
    """Consistency of mutable SDK diagnostics, not independent source authority."""
    from hashlib import sha256
    raw = inspect.getattr_static(receiver, 'last_http_response', None)
    url = inspect.getattr_static(receiver, 'last_request_url', None)
    if (type(raw) is not str or not 0 < len(raw) <= MAX_SOURCE_BYTES
            or type(url) is not str or not 0 < len(url) <= 2048):
        raise ValueError('funding raw response is unavailable')
    encoded = raw.encode('utf-8')
    if len(encoded) > MAX_SOURCE_BYTES:
        raise ValueError('funding raw response exceeds budget')
    route = urlsplit(url)
    if (route.scheme not in ('http', 'https') or route.username is not None or route.password is not None
            or route.path != '/fapi/v1/fundingInfo' or route.query or route.fragment):
        raise ValueError('funding raw response route differs')
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('duplicate funding response key')
            result[key] = value
        return result
    def invalid_constant(value):
        raise ValueError('nonfinite funding response')
    # CCXT4.5.64 preserves native JSON numbers as strings in these payloads.
    rows = json.loads(raw, object_pairs_hook=pairs, parse_int=str, parse_float=str,
                      parse_constant=invalid_constant)
    if type(rows) is not list or len(rows) > 1024 or any(type(row) is not dict for row in rows):
        raise ValueError('funding raw response list')
    matches = [row for row in rows if row.get('symbol') == native_symbol]
    if len(matches) != 1 or canonical(matches[0]) != canonical(selected):
        raise ValueError('funding raw symbol row is not unique and identical')
    return dict(sha256=sha256(encoded).hexdigest(), byte_count=len(encoded), row_count=len(rows),
                matching_symbol_rows=1, consistency_only=True)


def complete_public_funding_schedule(ex, symbol, row, *, before, deadline, rate_bindings):
    """Return a copied joined row, or fail closed; caller preserves unknown."""
    from config.exchange_config import _safe_fetch_reservation
    from bot_utils.api_budget import ApiCallReservation, record_api_error

    after = _sample()
    _check_deadline(deadline)
    if rate_bindings:
        _current_bindings(ex, rate_bindings)
    # Explicit values, including invalid ones, must never be overwritten.
    if row.get('interval') is not None:
        return row
    if not rate_bindings:
        return row
    receiver = rate_bindings['receiver']
    markets = inspect.getattr_static(receiver, 'markets', None)
    market = markets.get(symbol) if type(markets) is dict else None
    if (type(market) is not dict or market.get('symbol') != symbol
            or market.get('linear') is not True or market.get('swap') is not True
            or market.get('inverse') is not False or market.get('type') != 'swap'
            or market.get('contract') is not True or market.get('quote') != 'USDT'
            or market.get('settle') != 'USDT' or type(market.get('id')) is not str):
        raise ValueError('funding schedule market scope')
    _current_bindings(ex, rate_bindings)
    if row.get('symbol') != symbol:
        raise ValueError('funding rate symbol')
    rate_payload = _source_payload(row)
    if rate_payload.get('symbol') != market['id']:
        raise ValueError('funding rate native symbol')
    stamp = _finite(row.get('timestamp'))
    anchor = _finite(row.get('fundingTimestamp'))
    if (stamp is None or anchor is None or not 0 < stamp <= anchor < 2**63
            or not stamp.is_integer() or not anchor.is_integer() or anchor - stamp > 86400000
            or _finite(row.get('fundingRate')) is None):
        raise ValueError('funding public timestamp/rate')
    if (stamp != _finite(rate_payload.get('time'))
            or anchor != _finite(rate_payload.get('nextFundingTime'))
            or _finite(row.get('fundingRate')) != _finite(rate_payload.get('lastFundingRate'))):
        raise ValueError('funding rate native projection mismatch')
    if (before['utc_interval_ms'] is not None and after['utc_interval_ms'] is not None
            and not before['utc_interval_ms'][0] <= stamp <= after['utc_interval_ms'][1]):
        raise ValueError('funding rate outside current measured interval')
    endpoint = 'funding_schedule_interval'
    reservation = _safe_fetch_reservation(endpoint, critical=False)
    if not reservation:
        raise ValueError('funding schedule budget unavailable')
    try:
        remaining = _check_deadline(deadline)
        timeout = _finite(getattr(receiver, 'timeout', None))
        delay = _finite(getattr(receiver, 'rateLimit', None)) if getattr(receiver, 'enableRateLimit', False) else 0.0
        if timeout is None or timeout <= 0 or delay is None or delay < 0 or timeout + delay >= remaining:
            raise TimeoutError('funding SDK request exceeds remaining deadline')
        interval_before = _sample()
        remaining = _check_deadline(deadline)
        if timeout + delay >= remaining:
            raise TimeoutError('funding SDK request exceeds remaining deadline after observation')
        interval_row = invoke_native_close_leaf('exchange.fetch_funding_interval', rate_bindings['targets']['interval'][1], (symbol,))
        interval_payload = _source_payload(interval_row) if type(interval_row) is dict else None
        raw_response = invoke_native_close_leaf('source.public_funding_interval_response',
            _raw_interval_response, (receiver, market['id'], interval_payload))
        interval_after = _sample()
        _check_deadline(deadline)
        _current_bindings(ex, rate_bindings)
        if type(interval_row) is not dict or interval_row.get('symbol') != symbol:
            raise ValueError('funding interval symbol')
        hours = _finite(interval_payload.get('fundingIntervalHours'))
        if (interval_payload.get('symbol') != market['id'] or hours is None
                or not hours.is_integer() or not 1 <= hours <= 24
                or interval_row.get('interval') != str(int(hours)) + 'h'):
            raise ValueError('funding interval native source')
        observation = dict(kind='public_current_funding_schedule_join_v1', symbol=symbol,
            native_symbol=market['id'], exchange_id=receiver.id, rate_payload=rate_payload,
            interval_payload=interval_payload, rate_observation=dict(before=before, after=after),
            interval_observation=dict(before=interval_before, after=interval_after),
            source_bindings={key: value[2].sha256 for key, value in rate_bindings['targets'].items()},
            interval_raw_response=raw_response,
            policy='current_public_model_only_v1', historical_schedule_verified=False,
            private_cash_verified=False)
        return dict(row, interval=interval_row['interval'], publicCurrentScheduleObservation=observation)
    except Exception:
        if isinstance(reservation, ApiCallReservation):
            try:
                record_api_error(endpoint, reservation)
            except Exception:
                pass
        raise



import ast
from pathlib import Path
from contextlib import contextmanager
from weakref import ref
from hashlib import sha256
from types import FunctionType
from urllib.parse import parse_qsl
from trading.original_persistence_receipts import digest
from trading.native_training_qualification import _origin

_BITGET_ROLES = {
    'rate': ('fetch_funding_rate', 'ccxt.bitget', 'bitget.fetch_funding_rate'),
    'parser': ('parse_funding_rate', 'ccxt.bitget', 'bitget.parse_funding_rate'),
    'product': ('handle_product_type_and_params', 'ccxt.bitget', 'bitget.handle_product_type_and_params'),
    'options': ('handle_option_and_params', 'ccxt.base.exchange', 'Exchange.handle_option_and_params'),
    'request': ('request', 'ccxt.base.exchange', 'Exchange.request'),
    'fetch2': ('fetch2', 'ccxt.base.exchange', 'Exchange.fetch2'),
    'fetch': ('fetch', 'ccxt.base.exchange', 'Exchange.fetch'),
    'json': ('parse_json', 'ccxt.base.exchange', 'Exchange.parse_json'),
    'rest_hook': ('on_rest_response', 'ccxt.base.exchange', 'Exchange.on_rest_response'),
    'json_hook': ('on_json_response', 'ccxt.base.exchange', 'Exchange.on_json_response'),
    'sign': ('sign', 'ccxt.bitget', 'bitget.sign'),
    'errors': ('handle_errors', 'ccxt.bitget', 'bitget.handle_errors'),
}

def _bitget_entry():
    """Original API literal and descriptor; constructor aliases remain supported."""
    from ccxt.base.types import Entry
    module = sys.modules.get('ccxt.abstract.bitget')
    if module is None:
        raise ValueError('Bitget original implicit API unavailable')
    raw = Path(module.__file__).read_bytes()
    if len(raw) > 2 * 1024 * 1024:
        raise ValueError('Bitget implicit API source bound')
    tree = ast.parse(raw)
    name = 'public_mix_get_v2_mix_market_current_fund_rate'
    classes = [n for n in tree.body if type(n) is ast.ClassDef and n.name == 'ImplicitAPI']
    if len(classes) != 1:
        raise ValueError('Bitget implicit API class')
    matches = [n for n in classes[0].body if type(n) is ast.Assign
               and any(type(t) is ast.Name and t.id == name for t in n.targets)]
    if len(matches) != 1:
        raise ValueError('Bitget current funding API declaration')
    call = matches[0].value
    if (type(call) is not ast.Call or type(call.func) is not ast.Name
            or call.func.id != 'Entry' or call.keywords or len(call.args) != 4):
        raise ValueError('Bitget current funding API expression')
    literal = tuple(ast.literal_eval(a) for a in call.args)
    expected = ('v2/mix/market/current-fund-rate', ['public', 'mix'], 'GET', {'cost': 1})
    cls = vars(module).get('ImplicitAPI')
    entry = vars(cls).get(name) if type(cls) is type else None
    if (literal != expected or type(entry) is not Entry
            or (entry.path, entry.api, entry.method, entry.config) != expected):
        raise ValueError('Bitget current funding API differs')
    return entry

def _bitget_actual_method(receiver, name, original, compiled):
    actual = getattr(receiver, name, None)
    if name == 'fetch2' and type(actual) is FunctionType:
        installer, _ = _origin('config.exchange_config', '_install_nonce_selfheal', compiled)
        if (actual.__globals__ is not installer.__globals__
                or actual.__module__ != installer.__module__
                or actual.__qualname__ != '_install_nonce_selfheal.<locals>._fetch2_selfheal'
                or not any(code is actual.__code__ for code in installer.__code__.co_consts)
                or actual.__code__.co_freevars != ('ex', 'orig_fetch2')
                or actual.__closure__ is None or len(actual.__closure__) != 2
                or inspect.getattr_static(receiver, '_nonce_selfheal_installed', None) is not True):
            raise ValueError('Bitget native selfheal closure differs')
        cells = dict(zip(actual.__code__.co_freevars,
                         (cell.cell_contents for cell in actual.__closure__)))
        if cells['ex'] is not receiver:
            raise ValueError('Bitget selfheal receiver differs')
        native = cells['orig_fetch2']
    else:
        native = actual
    if (type(native) is not MethodType or native.__self__ is not receiver
            or native.__func__ is not original):
        raise ValueError('Bitget source-loaded SDK method differs')
    return actual, native


_BITGET_HELPER_ROLES = ('_bitget_entry','_bitget_actual_method','_bitget_transport',
    '_bitget_transport_role','_bitget_current','_bitget_funding_bindings','_bitget_uint','_bitget_raw_rate_response',
    '_bitget_trace_frame','_bitget_rpc_trace','_bitget_rpc_source_proof','read_bitget_public_funding_rate')

_BITGET_TRANSPORT_ROLES = (
    ('requests.sessions','Session.request'),('requests.sessions','Session.send'),
    ('requests.sessions','Session.get_adapter'),('requests.adapters','HTTPAdapter.send'),
    ('config.native_tls_policy','_PinnedSession.send'),
    ('config.native_tls_policy','_PinnedAdapter.send'),
)


def _bitget_transport_role(module_name,qualname,*, compiled=None):
    # Closed genuine class-cell roles only. All other sources retain _origin's
    # closure refusal; neither arbitrary callbacks nor SDK code are changed.
    fixed_sdk=(module_name,qualname)in(('ccxt.binanceusdm','binanceusdm.describe'),('ccxt.binance','binance.describe'),('ccxt.binance','binance.safe_market'))
    if module_name!='config.native_tls_policy'and not fixed_sdk:
        function,binding=(_origin(module_name,qualname)if compiled is None else _origin(module_name,qualname,compiled=compiled))
        return function,binding.sha256
    from types import CodeType,ModuleType
    from trading.loaded_code_identity import _Encoder
    import requests
    module=sys.modules.get(module_name)
    if module_name=='config.native_tls_policy':
        allowed={'_PinnedSession.send':('_PinnedSession',(requests.Session,),'send'),
                 '_PinnedAdapter.send':('_PinnedAdapter',(requests.adapters.HTTPAdapter,),'send'),
                 '_PinnedAdapter.proxy_manager_for':('_PinnedAdapter',(requests.adapters.HTTPAdapter,),'proxy_manager_for'),
                 '_PinnedAdapter.build_connection_pool_key_attributes':('_PinnedAdapter',(requests.adapters.HTTPAdapter,),'build_connection_pool_key_attributes'),
                 '_PinnedAdapter.get_connection_with_tls_context':('_PinnedAdapter',(requests.adapters.HTTPAdapter,),'get_connection_with_tls_context')}
        family='TLS';profile_kind='fixed_native_tls_classcell_source_v1'
    else:
        sdk=sys.modules.get('ccxt');binance_module=sys.modules.get('ccxt.binance')
        base_module=sys.modules.get('ccxt.base.exchange')
        abstract_binance=sys.modules.get('ccxt.abstract.binance')
        abstract_um=sys.modules.get('ccxt.abstract.binanceusdm')
        if (any(type(value)is not ModuleType for value in(module,sdk,binance_module,base_module,abstract_binance,abstract_um))
                or vars(sdk).get('__version__')!='4.5.64'):
            raise ValueError('pinned native SDK class modules unavailable')
        binance_class=vars(binance_module).get('binance');exchange_class=vars(base_module).get('Exchange')
        implicit_binance=vars(abstract_binance).get('ImplicitAPI');implicit_um=vars(abstract_um).get('ImplicitAPI')
        if (any(type(value)is not type for value in(binance_class,exchange_class,implicit_binance,implicit_um))
                or vars(sdk).get('binance')is not binance_class
                or vars(binance_module).get('Exchange')is not exchange_class
                or vars(binance_module).get('ImplicitAPI')is not implicit_binance):
            raise ValueError('native SDK parent/base aliases differ')
        if module_name=='ccxt.binanceusdm':
            if (vars(module).get('binance')is not binance_class or vars(module).get('ImplicitAPI')is not implicit_um
                    or vars(sdk).get('binanceusdm')is not vars(module).get('binanceusdm')):
                raise ValueError('native UM class/base aliases differ')
            allowed={'binanceusdm.describe':('binanceusdm',(binance_class,implicit_um),'describe')}
        else:allowed={'binance.describe':('binance',(exchange_class,implicit_binance),'describe'),
            'binance.safe_market':('binance',(exchange_class,implicit_binance),'safe_market')}
        family='SDK';profile_kind='fixed_native_sdk_classcell_source_v1'
    if type(module)is not ModuleType or qualname not in allowed:
        raise ValueError('unsupported native '+family+' source role')
    class_name,parents,attribute=allowed[qualname];cls=vars(module).get(class_name)
    function=vars(cls).get(attribute) if type(cls)is type else None
    if (type(cls)is not type or cls.__bases__!=parents or type(function)is not FunctionType
            or function.__module__!=module_name or function.__qualname__!=qualname
            or function.__globals__ is not vars(module) or function.__code__.co_freevars!=('__class__',)
            or function.__closure__ is None or len(function.__closure__)!=1
            or function.__closure__[0].cell_contents is not cls):
        raise ValueError('original '+family+' class-cell target differs')
    source_path=Path(module.__file__).resolve(strict=True)
    if Path(function.__code__.co_filename).resolve(strict=True)!=source_path:
        raise ValueError('native '+family+' code source differs')
    raw=source_path.read_bytes()
    if len(raw)>2*1024*1024:raise ValueError('native '+family+' source bound')
    if compiled is not None and type(compiled)is not dict:
        raise ValueError('one local native source map required')
    from trading import native_training_qualification as qualification
    if (type(qualification)is not ModuleType
            or sys.modules.get('trading.native_training_qualification')is not qualification):
        raise ValueError('original native source compile module required')
    namespace=vars(qualification);source_compile=namespace.get('_ORIGIN_SOURCE_COMPILE')
    if (type(source_compile)is not FunctionType
            or namespace.get('_origin_source_compile')is not source_compile
            or source_compile.__code__ is not namespace.get('_ORIGIN_SOURCE_COMPILE_CODE')
            or source_compile.__globals__ is not namespace.get('_ORIGIN_SOURCE_COMPILE_GLOBALS')
            or source_compile.__globals__ is not namespace
            or source_compile.__defaults__ is not None or source_compile.__kwdefaults__ is not None
            or source_compile.__closure__ is not None):
        raise ValueError('original native source compile helper changed')
    source_key=None
    compiler=compile
    if (compiler is namespace.get('_ORIGIN_SOURCE_COMPILE_BUILTIN')
            and namespace.get('compile',compiler)is compiler):
        source_key,code=source_compile(source_path,raw,{} if compiled is None else compiled)
    else:
        # A distinct dispatch cannot qualify an already populated local map.
        # Legacy would not invoke that compiler here; do not run a new body.
        if compiled is not None and source_path in compiled:
            raise ValueError('original native populated source map requires original compiler dispatch')
        # With no prior root, preserve the actual funding compile call/error.
        code=compiler(raw,str(source_path),'exec',dont_inherit=True,optimize=sys.flags.optimize)
        if compiled is not None:
            if source_path in compiled and (type(compiled[source_path])is not CodeType or compiled[source_path]!=code):
                raise ValueError('native training source changed within compiled snapshot')
            compiled[source_path]=code
    # Share only source-hash/root-bound immutable occurrence DATA. A distinct
    # compiler or foreign index-only dispatch retains this role's old walk.
    builtins_namespace=namespace.get('__builtins__')
    index_dispatch=source_key is not None
    if index_dispatch:
        # The old role walk resolves its own type/len. Never skip foreign
        # operand-sensitive effects, or call them on new guard operands.
        for name,original in namespace['_ORIGIN_OCCURRENCE_DISPATCH']:
            if ((name=='type' and type is not original)
                    or (name=='len' and len is not original)):
                index_dispatch=False
                break
    if index_dispatch and type(builtins_namespace)is not dict:index_dispatch=False
    if index_dispatch:
        for name,original in namespace['_ORIGIN_OCCURRENCE_DISPATCH']:
            if namespace.get(name,builtins_namespace.get(name)) is not original:
                index_dispatch=False
                break
    if index_dispatch:
        source_occurrences=namespace.get('_ORIGIN_SOURCE_OCCURRENCES')
        if (type(source_occurrences)is not FunctionType
                or namespace.get('_origin_source_occurrences')is not source_occurrences
                or source_occurrences.__code__ is not namespace.get('_ORIGIN_SOURCE_OCCURRENCES_CODE')
                or source_occurrences.__globals__ is not namespace.get('_ORIGIN_SOURCE_OCCURRENCES_GLOBALS')
                or source_occurrences.__globals__ is not namespace
                or source_occurrences.__defaults__ is not None or source_occurrences.__kwdefaults__ is not None
                or source_occurrences.__closure__ is not None):
            raise ValueError('original native source occurrence helper changed')
        matches=source_occurrences(source_key,code,qualname)
    else:
        # Full preorder preserves repeated code occurrences and the exact type test.
        # Avoid recursive generator resume/yield events inside worker source PRE.
        source_root=code
        matches=[source_root] if source_root.co_qualname==qualname else []
        pending=[(source_root,0)]
        while pending:
            current,index=pending[-1]
            if index==len(current.co_consts):
                pending.pop()
                continue
            pending[-1]=(current,index+1)
            value=current.co_consts[index]
            if type(value)is CodeType:
                if value.co_qualname==qualname:matches.append(value)
                pending.append((value,0))
    def raw_digest(method, value):
        # The original constructor AND bound-digest lookup occurred before the
        # original CodeType operand. Changed codec/helper dispatch falls back
        # to exactly that held original call, with no probe encoder instance.
        # Use the canonical already loaded module, never a package attribute's
        # potentially foreign __dict__ getter or an extra foreign type call.
        if type is not ModuleType.__class__ or type(sys.modules)is not dict:
            return method(value,code=True)
        codec=sys.modules.get('trading.loaded_code_identity')
        if type(codec)is not ModuleType:
            return method(value,code=True)
        namespace=codec.__dict__;head=namespace.get('_RAW_CODE_HEAD')
        if type is not namespace.get('_RAW_CODE_TYPE') or len is not namespace.get('_RAW_CODE_LEN'):
            return method(value,code=True)
        helper=namespace.get('_raw_code_digest')
        if (type(head)is tuple and len(head)==3 and helper is head[0]
                and type(helper)is FunctionType and helper.__code__ is head[1]
                and helper.__globals__ is head[2] and head[2]is namespace
                and helper.__defaults__ is None and helper.__kwdefaults__ is None
                and helper.__closure__ is None):
            return helper(method,value)
        return method(value,code=True)
    actual=raw_digest(_Encoder().digest,function.__code__).hex()
    if len(matches)!=1 or raw_digest(_Encoder().digest,matches[0]).hex()!=actual:
        raise ValueError('native '+family+' loaded body differs from original source')
    if (sys.modules.get(module_name)is not module or vars(module).get(class_name)is not cls
            or vars(cls).get(attribute)is not function or cls.__bases__!=parents
            or function.__module__!=module_name or function.__qualname__!=qualname
            or function.__globals__ is not vars(module) or function.__code__.co_freevars!=('__class__',)
            or function.__closure__ is None or len(function.__closure__)!=1
            or function.__closure__[0].cell_contents is not cls
            or raw_digest(_Encoder().digest,function.__code__).hex()!=actual
            or source_path.read_bytes()!=raw):
        raise ValueError('native '+family+' class-cell/source changed after inspection')
    if family=='SDK':
        if (sys.modules.get('ccxt')is not sdk or vars(sdk).get('__version__')!='4.5.64'
                or vars(sdk).get(class_name)is not cls
                or sys.modules.get('ccxt.binance')is not binance_module
                or sys.modules.get('ccxt.base.exchange')is not base_module
                or sys.modules.get('ccxt.abstract.binance')is not abstract_binance
                or sys.modules.get('ccxt.abstract.binanceusdm')is not abstract_um
                or vars(binance_module).get('binance')is not binance_class
                or vars(base_module).get('Exchange')is not exchange_class
                or vars(abstract_binance).get('ImplicitAPI')is not implicit_binance
                or vars(abstract_um).get('ImplicitAPI')is not implicit_um
                or vars(module).get('ImplicitAPI')is not parents[1]
                or vars(module).get('binance'if module_name=='ccxt.binanceusdm'else'Exchange')is not parents[0]):
            raise ValueError('native SDK class/base aliases changed after inspection')
    return function,digest(dict(kind=profile_kind,module=module_name,
        qualname=qualname,source_sha256=sha256(raw).hexdigest(),code_sha256=actual,
        class_name=class_name,cell='exact_current_source_class',
        defaults_sha256=_Encoder().digest(function.__defaults__).hex(),
        kwdefaults_sha256=_Encoder().digest(function.__kwdefaults__).hex()))


def _bitget_transport(receiver, previous=None):
    """Inspect existing native HTTPS transport; never create/remount a session."""
    import requests
    from collections import OrderedDict
    from config import native_tls_policy as tls
    session=inspect.getattr_static(receiver,'session',None)
    if type(session) is not tls._PinnedSession:
        raise ValueError('supported native HTTPS session required')
    roles={}
    for module,qualname in _BITGET_TRANSPORT_ROLES:
        function,manifest_sha=_bitget_transport_role(module,qualname)
        roles[module+'.'+qualname]=(function,manifest_sha)
    for name,role in [('request','requests.sessions.Session.request'),
                      ('get_adapter','requests.sessions.Session.get_adapter'),
                      ('send','config.native_tls_policy._PinnedSession.send')]:
        actual=getattr(session,name,None)
        if type(actual) is not MethodType or actual.__self__ is not session or actual.__func__ is not roles[role][0]:
            raise ValueError('native requests session function differs')
    if (requests.Session.send is not roles['requests.sessions.Session.send'][0]
            or requests.adapters.HTTPAdapter.send is not roles['requests.adapters.HTTPAdapter.send'][0]):
        raise ValueError('native requests superclass changed')
    adapters=inspect.getattr_static(session,'adapters',None)
    if type(adapters) is not OrderedDict:
        raise ValueError('native requests adapter mapping differs')
    adapter=adapters.get('https://')
    if type(adapter) is not tls._PinnedAdapter:
        raise ValueError('native HTTPS adapter required')
    actual=getattr(adapter,'send',None)
    if type(actual) is not MethodType or actual.__self__ is not adapter or actual.__func__ is not roles['config.native_tls_policy._PinnedAdapter.send'][0]:
        raise ValueError('native HTTPS adapter function differs')
    retries=inspect.getattr_static(adapter,'max_retries',None)
    if (getattr(retries,'total',None)!=0 or type(getattr(retries,'total',None)) is not int
            or any(getattr(retries,key,None) not in (None,0,False) for key in ('connect','read','redirect','status','other'))):
        raise ValueError('native transport retries are not disabled')
    if previous is not None:
        if session is not previous['session'] or adapter is not previous['adapter'] or roles!=previous['roles']:
            raise ValueError('native HTTPS receiver/role changed')
    return dict(session=session,adapter=adapter,roles=roles)


def _bitget_current(ex, bindings):
    for name,(function,manifest_sha) in bindings['helper_roles'].items():
        current,binding=_origin('bot_utils.funding_schedule',name,bindings['compiled'])
        if globals().get(name)is not function or current is not function or binding.sha256!=manifest_sha:
            raise ValueError('Bitget native source helper changed')
    receiver, local, generation = _native_receiver(ex)
    if (receiver is not bindings['receiver'] or local is not bindings['local']
            or generation != bindings['generation']):
        raise ValueError('Bitget existing receiver changed')
    if inspect.getattr_static(receiver, 'id', None) != 'bitget':
        raise ValueError('Bitget receiver scope differs')
    options = inspect.getattr_static(receiver, 'options', None)
    route = options.get('fetchFundingRate', {}) if type(options) is dict else None
    if type(route) is not dict:
        raise ValueError('Bitget funding options unavailable')
    if (route.get('uta', options.get('uta', False)) is not False
            or route.get('method', options.get('method', 'publicMixGetV2MixMarketCurrentFundRate'))
               != 'publicMixGetV2MixMarketCurrentFundRate'):
        raise ValueError('Bitget only Classic V2 current rate supported')
    for mapping in (options, route):
        for key in ('maxRetriesOnFailure', 'defaultMaxRetriesOnFailure'):
            if mapping.get(key) is not None and (type(mapping[key]) is not int or mapping[key] != 0):
                raise ValueError('Bitget funding requires zero SDK retries')
    for key, (name, actual, frozen, module, qualname) in bindings['targets'].items():
        original, _ = _origin(module, qualname, bindings['compiled'])
        current, native = _bitget_actual_method(receiver, name, original, bindings['compiled'])
        if current is not actual and not (type(current) is MethodType and type(actual) is MethodType
                and current.__self__ is actual.__self__ and current.__func__ is actual.__func__):
            raise ValueError('Bitget bound method changed')
        if not frozen.matches(native):
            raise ValueError('Bitget loaded SDK identity changed')
    entry = _bitget_entry()
    if entry is not bindings['entry']:
        raise ValueError('Bitget Entry changed')
    descriptor = inspect.getattr_static(receiver, 'publicMixGetV2MixMarketCurrentFundRate', None)
    if descriptor is not entry and descriptor is not entry.unbound_method:
        raise ValueError('Bitget current funding alias differs')
    json_module = sys.modules.get('ccxt.base.exchange')
    decoder = (inspect.getattr_static(receiver, 'quoteJsonNumbers', None),
               vars(json_module).get('orjson'))
    if decoder[0] is not bindings['decoder'][0] or decoder[1] is not bindings['decoder'][1]:
        raise ValueError('Bitget decoder policy changed')
    urls = inspect.getattr_static(receiver, 'urls', None)
    api = urls.get('api') if type(urls) is dict else None
    mix = api.get('mix') if type(api) is dict else None
    if type(mix) is not str or canonical(mix) != bindings['route_bytes']:
        raise ValueError('Bitget native Mix origin changed')
    _bitget_transport(receiver,bindings['transport'])
    if canonical(options) != bindings['options_bytes']:
        raise ValueError('Bitget rate options changed')
    return receiver

def _bitget_funding_bindings(ex):
    import ccxt
    if ccxt.__version__ != '4.5.64':
        raise ValueError('Bitget SDK pin differs')
    receiver, local, generation = _native_receiver(ex)
    if inspect.getattr_static(receiver, 'id', None) != 'bitget':
        raise ValueError('Bitget receiver unavailable')
    compiled, targets = {}, {}
    for key, (name, module, qualname) in _BITGET_ROLES.items():
        original, _ = _origin(module, qualname, compiled)
        actual, native = _bitget_actual_method(receiver, name, original, compiled)
        targets[key] = (name, actual, freeze_function(native), module, qualname)
    helper_roles={}
    for name in _BITGET_HELPER_ROLES:
        function,binding=_origin('bot_utils.funding_schedule',name,compiled)
        if globals().get(name)is not function:
            raise ValueError('Bitget source helper origin differs')
        helper_roles[name]=(function,binding.sha256)
    json_module = sys.modules['ccxt.base.exchange']
    bindings = dict(receiver=receiver, local=local, generation=generation,
                    targets=targets, compiled=compiled, helper_roles=helper_roles,entry=_bitget_entry(),
                    decoder=(inspect.getattr_static(receiver, 'quoteJsonNumbers', None),
                             vars(json_module).get('orjson')),
                    options_bytes=canonical(inspect.getattr_static(receiver, 'options', None)),
                    route_bytes=canonical(receiver.urls['api']['mix']),
                    provider='bitget_classic_current_funding_v1',transport=_bitget_transport(receiver))
    _bitget_current(ex, bindings)
    return bindings

def _bitget_uint(value):
    if type(value) is int and 0 < value < 2**63:
        return value
    if (type(value) is str and 0 < len(value) <= 19 and value.isascii()
            and value.isdecimal() and value[0] != '0' and int(value) < 2**63):
        return int(value)
    raise ValueError('Bitget positive native integer required')

def _bitget_raw_rate_response(receiver, native_symbol, selected):
    """Closed consistency DTO only; mutable diagnostics confer no authority."""
    raw = inspect.getattr_static(receiver, 'last_http_response', None)
    url = inspect.getattr_static(receiver, 'last_request_url', None)
    if type(raw) is not str or not 0 < len(raw) <= MAX_SOURCE_BYTES:
        raise ValueError('Bitget raw response unavailable')
    encoded = raw.encode('utf-8')
    if len(encoded) > MAX_SOURCE_BYTES or type(url) is not str or len(url) > 2048:
        raise ValueError('Bitget response bound')
    route = urlsplit(url)
    if (route.scheme != 'https' or route.username is not None or route.password is not None
            or route.fragment or route.path != '/api/v2/mix/market/current-fund-rate'):
        raise ValueError('Bitget current rate route differs')
    items = parse_qsl(route.query, keep_blank_values=True, strict_parsing=True)
    if len(items) != 2 or len(dict(items)) != 2 or dict(items) != {
            'symbol': native_symbol, 'productType': 'USDT-FUTURES'}:
        raise ValueError('Bitget current rate request scope differs')
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('Bitget duplicate JSON key')
            result[key] = value
        return result
    def invalid(value):
        raise ValueError('Bitget nonfinite JSON number')
    # Match the CURRENT unchanged pinned decoder policy. No decoder is replaced.
    base_module = sys.modules['ccxt.base.exchange']
    quote = inspect.getattr_static(receiver, 'quoteJsonNumbers', None)
    if type(quote) is not bool:
        raise ValueError('Bitget decoder policy unknown')
    preserve = quote and vars(base_module).get('orjson') is None
    document = json.loads(raw, object_pairs_hook=pairs,
                          parse_int=str if preserve else int,
                          parse_float=str if preserve else float, parse_constant=invalid)
    if type(document) is not dict or document.get('code') != '00000':
        raise ValueError('Bitget response status differs')
    _bitget_uint(document.get('requestTime'))
    rows = document.get('data')
    if type(rows) is not list or len(rows) != 1 or type(rows[0]) is not dict:
        raise ValueError('Bitget current response is not a single selected row')
    if rows[0].get('symbol') != native_symbol or canonical(rows[0]) != canonical(selected):
        raise ValueError('Bitget selected native info differs')
    proof, admission = _bitget_rpc_source_proof(receiver, native_symbol, selected, document, encoded)
    return dict(sha256=sha256(encoded).hexdigest(), byte_count=len(encoded),
                row_count=1, matching_symbol_rows=1, consistency_only=True, single_rpc=proof, admission=admission)



class PublicFundingScheduleUnavailable(ValueError):
    """The actual rate may have returned; this optional source proof is unknown."""


def _bitget_trace_frame(code, globals_identity):
    frame = inspect.currentframe()
    try:
        for _ in range(16):
            if frame is None:
                break
            if frame.f_code is code and frame.f_globals is globals_identity:
                return frame.f_locals
            frame = frame.f_back
        raise ValueError('native Bitget SDK monitoring frame absent')
    finally:
        del frame


def _bitget_rpc_trace(bindings, native_symbol):
    """Own a FREE CPython3.12 monitoring tool only; never replace another tool.

    No profile hook, global event reset, SDK override or RPC suppression. On
    genuine graph replay only, external leaves supply historical recorded data;
    neither SDK nor raw consistency body runs and no live RPC is asserted.
    """
    from trading.original_close_capture import _active
    active = _active()
    if active is not None and active.replay_mode is True:
        yield None
        return
    monitoring = getattr(sys, 'monitoring', None)
    if monitoring is None:
        raise PublicFundingScheduleUnavailable('native monitoring unavailable')
    receiver = bindings['receiver']
    request = dict(path='v2/mix/market/current-fund-rate', api=['public','mix'],
                   method='GET', params=dict(symbol=native_symbol, productType='USDT-FUTURES'))
    specs = {}
    for key in ('rate','fetch2','fetch'):
        name, actual, frozen, module, qualname = bindings['targets'][key]
        original, _ = _origin(module, qualname, bindings['compiled'])
        specs[original.__code__] = (key, original.__globals__)
    transport=bindings['transport']
    for key,role in [('session_send','requests.sessions.Session.send'),('adapter_send','requests.adapters.HTTPAdapter.send')]:
        function=transport['roles'][role][0]
        specs[function.__code__]=(key,function.__globals__)
    receiver_refs={key:ref(receiver) for key in ('rate','fetch2','fetch')}
    receiver_refs.update(session_send=ref(transport['session']),adapter_send=ref(transport['adapter']))
    holder = dict(enabled=False, receiver=ref(receiver), owners=receiver_refs,specs=specs, request=request,
                  starts={k:0 for k in receiver_refs},returns={k:0 for k in receiver_refs},failed=False,
                  rate_return_sha256=None,response_document_sha256=None,raw_sha256=None,
                  transport_body_sha256=None)
    tool = None; label = 'bitget-public-schedule-' + str(id(holder)); local_codes=[]
    primary = None
    def start(code, offset):
        if not holder.get('enabled') or code not in holder.get('specs', {}):
            return
        try:
            key, native_globals = holder['specs'][code]
            local = _bitget_trace_frame(code, native_globals)
            if local.get('self') is not holder['owners'][key]():
                # Calls by another receiver do not belong to this request.
                return
            holder['starts'][key] = min(3, holder['starts'][key]+1)
            if key == 'rate':
                if local.get('symbol') != symbol_for_rate:
                    holder['failed'] = True
            elif key == 'fetch2':
                selected = {k:local.get(k) for k in ('path','api','method','params')}
                if canonical(selected) != canonical(holder['request']):
                    holder['failed'] = True
        except Exception:
            holder['failed'] = True
    def returned(code, offset, result):
        if not holder.get('enabled') or code not in holder.get('specs', {}):
            return
        try:
            key, native_globals = holder['specs'][code]
            local = _bitget_trace_frame(code, native_globals)
            if local.get('self') is not holder['owners'][key]():
                return
            holder['returns'][key] = min(3, holder['returns'][key]+1)
            if key in ('rate','fetch'):
                if type(result) is not dict:
                    raise ValueError('native SDK public response not a dict')
                raw = canonical(result)
                if len(raw) > MAX_SOURCE_BYTES:
                    raise ValueError('native SDK public response bound')
                holder['rate_return_sha256' if key=='rate' else 'response_document_sha256'] = sha256(raw).hexdigest()
            if key == 'session_send':
                body=inspect.getattr_static(result,'_content',None)
                if type(body) is not bytes or not 0<len(body)<=MAX_SOURCE_BYTES:
                    raise ValueError('completed native response body unavailable')
                holder['transport_body_sha256']=sha256(body).hexdigest()
            if key == 'fetch':
                native_raw = inspect.getattr_static(holder['receiver'](), 'last_http_response', None)
                if type(native_raw) is not str or len(native_raw) > MAX_SOURCE_BYTES:
                    raise ValueError('native HTTP raw response absent')
                encoded = native_raw.encode('utf-8')
                if len(encoded)>MAX_SOURCE_BYTES:
                    raise ValueError('native HTTP response bound')
                holder['raw_sha256'] = sha256(encoded).hexdigest()
        except Exception:
            holder['failed'] = True
    symbol_for_rate = bindings['symbol']
    try:
        # From the FIRST acquired tool onward, every setup failure is cleaned.
        for candidate in range(6):
            if monitoring.get_tool(candidate) is not None:
                continue
            try:
                monitoring.use_tool_id(candidate, label)
                tool = candidate
                break
            except ValueError:
                continue
        if tool is None:
            raise PublicFundingScheduleUnavailable('all monitoring tools busy')
        monitoring.register_callback(tool, monitoring.events.PY_START, start)
        monitoring.register_callback(tool, monitoring.events.PY_RETURN, returned)
        holder['enabled'] = True
        for code in specs:
            local_codes.append(code)
            monitoring.set_local_events(tool, code, monitoring.events.PY_START | monitoring.events.PY_RETURN)
        yield holder
    except BaseException as error:
        primary = error
        raise
    finally:
        holder['enabled'] = False
        cleanup = []
        if tool is not None:
            if monitoring.get_tool(tool) != label:
                cleanup.append(ValueError('monitoring tool ownership changed'))
            else:
                for code in local_codes:
                    try: monitoring.set_local_events(tool, code, 0)
                    except BaseException as error: cleanup.append(error)
                for event in (monitoring.events.PY_START, monitoring.events.PY_RETURN):
                    try: monitoring.register_callback(tool,event,None)
                    except BaseException as error: cleanup.append(error)
                if not cleanup:
                    try: monitoring.free_tool_id(tool)
                    except BaseException as error: cleanup.append(error)
        # A retained callback can no longer collect or retain host/response data.
        holder.clear(); specs.clear()
        if cleanup:
            if primary is not None:
                for error in cleanup:
                    primary.add_note('Bitget schedule monitor cleanup: '+type(error).__name__)
            else:
                exceptional = next((e for e in cleanup if not isinstance(e,Exception)),None)
                if exceptional is not None: raise exceptional
                raise PublicFundingScheduleUnavailable('monitor cleanup unconfirmed')


def _bitget_rpc_source_proof(receiver, native_symbol, selected, document, encoded):
    # This body executes only on LIVE reads; replay injects its RECORDED DTO.
    function, _ = _origin('bot_utils.funding_schedule','read_bitget_public_funding_rate')
    frame = inspect.currentframe(); caller = None
    try:
        for _ in range(12):
            if frame is None: break
            if frame.f_code is function.__code__ and frame.f_globals is function.__globals__:
                local=frame.f_locals; trace=local.get('trace'); row=local.get('row')
                if (type(trace)is not dict or not trace.get('enabled') or trace.get('failed')
                        or trace.get('receiver')() is not receiver or type(row)is not dict
                        or canonical(row.get('info')) != canonical(selected)
                        or any(trace['starts'].get(k)!=1 or trace['returns'].get(k)!=1 for k in ('rate','fetch2','fetch','session_send','adapter_send'))
                        or trace.get('rate_return_sha256')!=digest(row)
                        or trace.get('response_document_sha256')!=digest(document)
                        or trace.get('raw_sha256')!=sha256(encoded).hexdigest()
                        or trace.get('transport_body_sha256')!=sha256(encoded).hexdigest()):
                    raise ValueError('exact one native Bitget rate RPC/response not observed')
                # Freeze audit metadata at THIS genuine native read, not from
                # a later replay budget row. The live reservation still has to
                # belong to the exact original safe-wrapper/receiver/operation.
                from bot_utils.api_budget import ApiCallReservation
                safe, _ = _origin('config.exchange_config', 'safe_fetch_funding_rate')
                caller = frame.f_back
                admission = local.get('rate_admission')
                endpoint = local.get('rate_endpoint')
                current = None if caller is None else caller.f_locals
                state = None if current is None else current.get('schedule_state')
                if (caller is None or caller.f_code is not safe.__code__
                        or caller.f_globals is not safe.__globals__
                        or type(admission) is not ApiCallReservation or admission.allowed is not True
                        or current.get('reservation') is not admission
                        or current.get('endpoint') != endpoint or current.get('ex') is not local.get('ex')
                        or current.get('symbol') != local.get('symbol') or current.get('require_schedule') is not True
                        or type(state) is not tuple or len(state) != 3
                        or state[2] is not local.get('rate_bindings') or state[0] is not local.get('before')
                        or state[1] != local.get('deadline') or local['rate_bindings']['receiver'] is not receiver):
                    raise ValueError('native Bitget source admission differs from original wrapper frame')
                saved_admission = dict(endpoint=endpoint, ledger_endpoint=admission.ledger_endpoint,
                    row_id=admission.row_id, durable_row_observed=False)
                proof = dict(fetch2_calls=1,http_calls=1,http_returns=1,http_response_sha256=sha256(encoded).hexdigest(),
                    request_sha256=digest(trace['request']), rate_return_sha256=digest(row),
                    response_document_sha256=digest(document),
                    native_roles_sha256=digest(dict(sdk={k:v[2].sha256 for k,v in local['rate_bindings']['targets'].items()},
                        transport={k:v[1] for k,v in local['rate_bindings']['transport']['roles'].items()},
                        helpers={k:v[1] for k,v in local['rate_bindings']['helper_roles'].items()})))
                return proof, saved_admission
            frame=frame.f_back
        raise ValueError('original observed Bitget rate caller absent')
    finally:
        del frame, caller


def read_bitget_public_funding_rate(ex, symbol, *, rate_bindings, before, deadline,
                                     rate_admission, rate_endpoint):
    """Original native rate -> immediate dedicated source port -> observation.

    Numeric projection is the SAME original SDK result; no second HTTP call.
    This is a technical current public cost model, never private paid funding.
    """
    from bot_utils.api_budget import ApiCallReservation
    if type(rate_admission)is not ApiCallReservation or rate_admission.allowed is not True:
        raise PublicFundingScheduleUnavailable('actual original rate admission missing')
    # Public ApiCallReservation is NOT an authority. Require the exact original
    # safe wrapper's live local admission, endpoint and BEFORE/DEADLINE/bindings.
    safe,_=_origin('config.exchange_config','safe_fetch_funding_rate')
    frame=inspect.currentframe().f_back
    try:
        local=frame.f_locals
        state=local.get('schedule_state')
        if (frame.f_code is not safe.__code__ or frame.f_globals is not safe.__globals__
                or local.get('reservation')is not rate_admission or local.get('ex')is not ex
                or local.get('symbol')!=symbol or local.get('endpoint')!=rate_endpoint
                or type(state)is not tuple or len(state)!=3 or state[2]is not rate_bindings
                or state[0]is not before or state[1]!=deadline or local.get('require_schedule')is not True):
            raise PublicFundingScheduleUnavailable('original rate admission/caller absent')
    finally:
        del frame
    receiver=_bitget_current(ex,rate_bindings)
    markets=inspect.getattr_static(receiver,'markets',None)
    market=markets.get(symbol) if type(markets)is dict else None
    if (type(market)is not dict or market.get('symbol')!=symbol or market.get('type')!='swap'
            or market.get('swap')is not True or market.get('linear')is not True or market.get('inverse')is not False
            or market.get('contract')is not True or market.get('quote')!='USDT' or market.get('settle')!='USDT'
            or type(market.get('id'))is not str):
        raise PublicFundingScheduleUnavailable('exact native linear USDT market required')
    # Do not mutate native bindings/options/timeout or create a TLS clone.
    operation_bindings=dict(rate_bindings,symbol=symbol)
    timeout=_finite(inspect.getattr_static(receiver,'timeout',None))
    wait=_finite(inspect.getattr_static(receiver,'rateLimit',None)) if inspect.getattr_static(receiver,'enableRateLimit',False) else 0.
    if timeout is None or timeout<=0 or wait is None or wait<0:
        raise PublicFundingScheduleUnavailable('native SDK timeout/wait budget missing')
    rate_returned=False;rate_started=False
    manager,_=_origin('contextlib','contextmanager')
    try:
        with manager(_bitget_rpc_trace)(operation_bindings,market['id']) as trace:
            if timeout+wait>=_check_deadline(deadline):
                raise PublicFundingScheduleUnavailable('rate timeout/wait exceeds remaining deadline')
            rate_started=True
            row=invoke_native_close_leaf('exchange.fetch_funding_rate',rate_bindings['targets']['rate'][1],(symbol,))
            rate_returned=True
            if type(row)is not dict or row.get('symbol')!=symbol:
                raise PublicFundingScheduleUnavailable('native SDK rate symbol/shape differs')
            payload=_source_payload(row)
            # NO other port may occur between RATE and this SOURCE read.
            raw_response=invoke_native_close_leaf('source.bitget_public_funding_rate_response',
                _bitget_raw_rate_response,(receiver,market['id'],payload))
            # The just-performed/current replay admission was independently
            # required above. Recorded audit data NEVER authorizes a new call.
            from trading.original_close_graph_contract import validate_bitget_public_funding_rate_response
            validate_bitget_public_funding_rate_response(raw_response)
            if 'admission' not in raw_response:
                raise PublicFundingScheduleUnavailable('recorded native rate admission metadata unavailable')
            saved_admission = json.loads(canonical(raw_response['admission']))
            after=_sample();_check_deadline(deadline);_bitget_current(ex,rate_bindings)
            hours=_bitget_uint(payload.get('fundingRateInterval'));anchor=_bitget_uint(payload.get('nextUpdate'))
            rate=_finite(payload.get('fundingRate'))
            if (hours not in (1,2,4,8) or rate is None or type(payload.get('fundingRate'))is not str
                    or type(row.get('fundingRate'))not in (int,float) or rate!=row['fundingRate']
                    or row.get('interval')!=str(hours)+'h' or type(row.get('fundingTimestamp'))is not int
                    or row['fundingTimestamp']!=anchor or payload.get('symbol')!=market['id']):
                raise PublicFundingScheduleUnavailable('native Bitget schedule projection differs')
            if before['utc_interval_ms']is not None and after['utc_interval_ms']is not None:
                if not before['utc_interval_ms'][0]<=anchor<=after['utc_interval_ms'][1]+hours*3600000:
                    raise PublicFundingScheduleUnavailable('next anchor inconsistent with current read')
            observation=dict(kind='public_current_bitget_funding_schedule_v1',exchange_id='bitget',symbol=symbol,
                native_symbol=market['id'],rate_payload=payload,rate_observation=dict(before=before,after=after),
                raw_response=raw_response,source_bindings=dict(sdk={k:v[2].sha256 for k,v in rate_bindings['targets'].items()},
                    transport={k:v[1] for k,v in rate_bindings['transport']['roles'].items()},
                    helpers={k:v[1] for k,v in rate_bindings['helper_roles'].items()}),
                admission=saved_admission,
                policy='current_public_model_only_v1',historical_schedule_verified=False,private_cash_verified=False,
                source_authority_verified=False,account_truth_verified=False,serving_authorized=False)
            result=dict(row,publicCurrentScheduleObservation=observation)
        return result
    except PublicFundingScheduleUnavailable:
        raise
    except Exception as error:
        if rate_returned or not rate_started:
            raise PublicFundingScheduleUnavailable('successful rate lacks current source proof') from error
        raise


def _current_bindings(ex,bindings):
    if bindings.get('provider')=='bitget_classic_current_funding_v1':
        return _bitget_current(ex,bindings)
    return _binance_current_bindings(ex,bindings)


def public_funding_rate_bindings(ex):
    receiver,_,_=_native_receiver(ex)
    if inspect.getattr_static(receiver,'id',None)=='bitget':
        return _bitget_funding_bindings(ex)
    return _native_bindings(ex)
