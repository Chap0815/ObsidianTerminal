"""Diagnose or explicitly start a NEW CROSS risk epoch after verified recovery.

No order placement/cancellation, automatic migration or historical-return
reconstruction. LIVE coverage includes every Unix-era trigger-order window;
retention, pagination, authentication or budget uncertainty vetoes the reset.
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import inspect
import json
import math
import os
import sys
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from types import SimpleNamespace
from types import FunctionType, MethodType
from urllib.parse import parse_qsl, urlsplit

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from trading.cross_rebalance_evidence import (  # noqa: E402
    CROSS_LIVE_EPOCH_EVIDENCE_MAX_AGE_SECONDS,
    cross_epoch_local_blockers, read_empty_cross_state_evidence, risk_scope,
)

MAX_WINDOWS = 512
MAX_PRIVATE_CALLS = MAX_WINDOWS + 16
MAX_WINDOW_MS = 90 * 24 * 3600 * 1000
# The administrative MEXC scan is sequential and covers every required plan
# window. The final position/order reread and database freshness checks still
# apply immediately before the epoch can commit.
TOTAL_TIMEOUT_SECONDS = 240.0
PRIVATE_CALL_SPACING_SECONDS = 0.125  # <=16 calls/2s, below venue's20/2s
MEXC_BUDGET_WAIT_SECONDS = 62  # The shared 60 s gate uses inclusive, whole-second timestamps.

# Classic Bitget's pending APIs default to three months. Never treat that
# implicit subset as account-wide absence of old GTC/trigger orders. Twelve
# weeks are shorter than any three calendar months. MEXC limits stay unchanged.
BITGET_WINDOW_MS = 84 * 24 * 3600 * 1000
BITGET_MAX_PRIVATE_CALLS = 15 * MAX_WINDOWS + 64
BITGET_TIMEOUT_SECONDS = 1800.0
BITGET_CALL_SPACING_SECONDS = 0.21  # also below all-position's 5/sec/UID
_BITGET_PRODUCTS = ('USDT-FUTURES', 'COIN-FUTURES', 'USDC-FUTURES')
_BITGET_PLANS = ('normal_plan', 'track_plan', 'profit_loss')
_BITGET_ENDPOINTS = {
    'privateMixGetV2MixPositionAllPosition': ('v2/mix/position/all-position', 4),
    'privateMixGetV2MixOrderOrdersPending': ('v2/mix/order/orders-pending', 2),
    'privateMixGetV2MixOrderOrdersPlanPending': ('v2/mix/order/orders-plan-pending', 2),
}
_BITGET_ROLES = (
    ('request', 'ccxt.base.exchange', 'Exchange.request'),
    ('fetch2', 'ccxt.base.exchange', 'Exchange.fetch2'),
    ('fetch', 'ccxt.base.exchange', 'Exchange.fetch'),
    ('parse_json', 'ccxt.base.exchange', 'Exchange.parse_json'),
    ('on_rest_response', 'ccxt.base.exchange', 'Exchange.on_rest_response'),
    ('on_json_response', 'ccxt.base.exchange', 'Exchange.on_json_response'),
    ('sign', 'ccxt.bitget', 'bitget.sign'),
    ('handle_errors', 'ccxt.bitget', 'bitget.handle_errors'),
)


class ResetVeto(ValueError):
    """Constant diagnostic reason; never echoes private API response text."""


def _windows(start: int, end: int):
    if type(start) is not int or type(end) is not int or not 0 <= start <= end:
        raise ResetVeto("invalid_epoch_clock")
    count = 0
    while True:
        count += 1
        if count > MAX_WINDOWS:
            raise ResetVeto("plan_window_bound")
        stop = min(end, start + MAX_WINDOW_MS)
        yield start, stop
        if stop == end:
            return
        # Shared millisecond boundary avoids assuming undocumented exclusive
        # endpoint semantics; no history interval can fall between windows.
        start = stop


def _require_empty_native(response):
    if (type(response) is not dict or response.get("success") is not True
            or type(response.get("code")) not in (int, str)
            or response["code"] not in (0, "0")):
        raise ResetVeto("native_response_unverified")
    if set(response) - {"success", "code", "data", "message", "msg"}:
        raise ResetVeto("native_pagination_unverified")
    data = response.get("data")
    if type(data) is dict:
        if set(data) - {"resultList", "totalCount", "totalPage", "currentPage", "pageSize"}:
            raise ResetVeto("native_pagination_unverified")
        if not {"resultList", "totalCount", "totalPage", "currentPage"} <= set(data):
            raise ResetVeto("native_pagination_unverified")
        if (type(data["totalCount"]) is not int or data["totalCount"] != 0
                or type(data["totalPage"]) is not int or data["totalPage"] not in (0, 1)
                or type(data["currentPage"]) is not int or data["currentPage"] != 1):
            raise ResetVeto("native_orders_or_pagination_present")
        data = data["resultList"]
    if type(data) is not list:
        raise ResetVeto("native_rows_unverified")
    # This administrative reset accepts only a genuinely empty result. A
    # nonempty first page is already a veto; no truncation is treated as flat.
    if data:
        raise ResetVeto("native_positions_or_orders_present")


class _NativeProbe:
    def __init__(self, exchange, *, monotonic=time.monotonic, sleep=time.sleep,
                 budget=None):
        if getattr(exchange, "id", None) != "mexc":
            raise ResetVeto("native_venue_unsupported")
        self.exchange = exchange
        self.scope = risk_scope(simulation=False, exchange_id=exchange.id,
                                api_key_identifier=getattr(exchange, "apiKey", None))
        self.monotonic = monotonic
        self.sleep = sleep
        self.budget = budget
        self.started = self._now()
        self.last_clock = self.started
        self.deadline = self.started + TOTAL_TIMEOUT_SECONDS
        self.last_call = None
        self.calls = 0

    def _now(self):
        value = self.monotonic()
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ResetVeto("invalid_monotonic_clock")
        return value

    def _check(self):
        value = self._now()
        if value < self.last_clock or value >= self.deadline:
            raise ResetVeto("native_scan_deadline_or_clock")
        self.last_clock = value
        if risk_scope(simulation=False, exchange_id=self.exchange.id,
                      api_key_identifier=getattr(self.exchange, "apiKey", None)) != self.scope:
            raise ResetVeto("credential_scope_changed")
        return value

    def _reserve_call(self):
        if self.budget is not None:
            if not self.budget():
                raise ResetVeto("native_api_budget_denied")
            return

        from bot_utils.api_budget import try_consume_api_call

        wait_until = min(self.deadline, self._check() + MEXC_BUDGET_WAIT_SECONDS)
        # A diagnosis and its immediately following apply share the same
        # minute ledger. Wait without dispatching and admit the call only
        # through the original atomic gate.
        for _ in range(MEXC_BUDGET_WAIT_SECONDS + 1):
            try:
                reservation = try_consume_api_call(
                    "cross_epoch_native_read", return_reservation=True, deadline_monotonic=self.deadline)
            except TimeoutError as exc:
                raise ResetVeto("native_api_budget_denied") from exc
            if reservation:
                return
            now = self._check()
            if now + 1.0 >= wait_until:
                break
            self.sleep(1.0)
            if self._check() <= now:
                raise ResetVeto("native_pacing_clock_unverified")
        raise ResetVeto("native_api_budget_denied")

    def empty(self, method, params):
        now = self._check()
        if self.calls >= MAX_PRIVATE_CALLS:
            raise ResetVeto("native_call_bound")
        if self.last_call is not None:
            delay = PRIVATE_CALL_SPACING_SECONDS - (now - self.last_call)
            if delay > 0:
                self.sleep(delay)
                if self._check() - self.last_call < PRIVATE_CALL_SPACING_SECONDS - 1e-9:
                    raise ResetVeto("native_pacing_clock_unverified")
        self._reserve_call()
        self._check()
        function = getattr(self.exchange, method, None)
        if not callable(function):
            raise ResetVeto("native_endpoint_unavailable")
        self.calls += 1
        self.last_call = self._check()
        try:
            response = function(params)
        except Exception as exc:
            # API retention/range errors are never empty historical evidence.
            raise ResetVeto("native_endpoint_or_retention_unverified") from exc
        self._check()
        _require_empty_native(response)


def _bitget_candidate(exchange):
    """Select without asking a TLS proxy to create a clone."""
    if inspect.getattr_static(exchange, 'id', None) == 'bitget':
        return True
    module = sys.modules.get('bot_utils.thread_exchange')
    wrapper = None if module is None else vars(module).get('ThreadLocalExchange')
    if type(wrapper) is type and type(exchange) is wrapper:
        base = inspect.getattr_static(exchange, '_base', None)
        return inspect.getattr_static(base, 'id', None) == 'bitget'
    return False


def _bitget_windows(start, end):
    if type(start) is not int or type(end) is not int or not 0 <= start <= end:
        raise ResetVeto('invalid_epoch_clock')
    for _ in range(MAX_WINDOWS):
        stop = min(end, start + BITGET_WINDOW_MS)
        yield start, stop
        if stop == end:
            return
        start = stop  # shared boundary; no undocumented exclusivity assumption
    raise ResetVeto('bitget_window_bound')


def _strict_native_json(raw, *, quote_numbers=False):
    if type(raw) is not str or not 0 < len(raw.encode('utf-8')) <= 65536:
        raise ResetVeto('bitget_native_response_bound')
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ResetVeto('bitget_duplicate_native_key')
            value[key] = item
        return value
    def constant(_value):
        raise ResetVeto('bitget_nonfinite_native_value')
    try:
        return json.loads(raw, object_pairs_hook=unique, parse_constant=constant,
                          **({'parse_int': str, 'parse_float': str} if quote_numbers else {}))
    except (TypeError, ValueError, RecursionError) as error:
        if isinstance(error, ResetVeto):
            raise
        raise ResetVeto('bitget_native_json_unverified') from error


def _require_empty_bitget(response, *, positions):
    request_time = response.get('requestTime') if type(response) is dict else None
    if type(request_time) is str:
        if (not 1 <= len(request_time) <= 19 or request_time[0] == '0'
                or not all('0' <= char <= '9' for char in request_time)):
            raise ResetVeto('bitget_native_response_unverified')
        request_time = int(request_time)
    if (type(response) is not dict or response.get('code') != '00000'
            or type(response.get('code')) is not str
            or set(response) - {'code', 'msg', 'requestTime', 'data'}
            or type(request_time) is not int or not 0 < request_time < 2**63
            or 'msg' in response and type(response['msg']) is not str):
        raise ResetVeto('bitget_native_response_unverified')
    data = response.get('data')
    if not positions:
        if type(data) is not dict or set(data) != {'entrustedList', 'endId'}:
            raise ResetVeto('bitget_native_pagination_unverified')
        if data['endId'] is not None and (type(data['endId']) is not str or data['endId'] != ''):
            raise ResetVeto('bitget_native_pagination_unverified')
        data = data['entrustedList']
    if type(data) is not list:
        raise ResetVeto('bitget_native_rows_unverified')
    if data:
        # Any row is a veto, including malformed/zero/unpriced position rows.
        raise ResetVeto('native_positions_or_orders_present')


def _bitget_sdk_aliases(sdk_class):
    """Mirror only the original Exchange constructor's inherited aliases.

    The constructor copies functions onto type(self); Entry.__get__(None)
    yields its exact unbound_method. This does not authorize new overrides.
    """
    from ccxt.base.types import Entry
    aliases = {}
    exceptions = {'ohlcv': 'OHLCV', 'le': 'LE', 'be': 'BE', 'adl': 'ADL'}
    for name in dir(sdk_class):
        if name.startswith('_') or name.endswith('_') or '_' not in name:
            continue
        value = inspect.getattr_static(sdk_class, name)
        if type(value) is Entry:
            value = value.unbound_method
        elif type(value) is not FunctionType:
            continue
        parts = name.split('_')
        alias = parts[0] + ''.join(exceptions.get(part, part[:1].upper() + part[1:])
                                  for part in parts[1:])
        aliases[alias] = value
    return aliases


def _bitget_source_entries():
    """Resolve the three original descriptors against their literal SDK API."""
    from ccxt.abstract.bitget import ImplicitAPI
    from ccxt.base.types import Entry
    module = sys.modules.get('ccxt.abstract.bitget')
    if module is None or vars(module).get('ImplicitAPI') is not ImplicitAPI:
        raise ResetVeto('bitget_native_api_source_unverified')
    raw = Path(module.__file__).read_bytes()
    if len(raw) > 2 * 1024 * 1024:
        raise ResetVeto('bitget_native_api_source_bound')
    tree = ast.parse(raw, filename=module.__file__)
    classes = [node for node in tree.body if type(node) is ast.ClassDef and node.name == 'ImplicitAPI']
    if len(classes) != 1:
        raise ResetVeto('bitget_native_api_source_unverified')
    entries = {}
    for node in classes[0].body:
        if type(node) is not ast.Assign:
            continue
        for target in node.targets:
            if type(target) is not ast.Name or target.id not in _BITGET_ENDPOINTS:
                continue
            call = node.value
            if (type(call) is not ast.Call or type(call.func) is not ast.Name
                    or call.func.id != 'Entry' or call.keywords or len(call.args) != 4):
                raise ResetVeto('bitget_native_api_source_unverified')
            path, api, method, config = (ast.literal_eval(arg) for arg in call.args)
            expected_path, cost = _BITGET_ENDPOINTS[target.id]
            descriptor = vars(ImplicitAPI).get(target.id)
            if (target.id in entries or type(descriptor) is not Entry
                    or (path, api, method, config) != (expected_path, ['private', 'mix'], 'GET', {'cost': cost})
                    or (descriptor.path, descriptor.api, descriptor.method, descriptor.config) != (path, api, method, config)):
                raise ResetVeto('bitget_native_api_source_unverified')
            entries[target.id] = descriptor
    if set(entries) != set(_BITGET_ENDPOINTS):
        raise ResetVeto('bitget_native_api_source_unverified')
    return ImplicitAPI, entries


class _BitgetNativeProbe:
    """Original Entry route + native fetch2/sign/fetch on one existing receiver.

    A genuine existing nonce-selfheal closure is inspected, never removed or
    invoked here: its maintenance/retry RPCs would exceed this probe's exact
    per-private-read admission contract. No client or decoder flags change.
    """
    def __init__(self, exchange, *, monotonic=time.monotonic, sleep=time.sleep, budget=None):
        import ccxt
        from ccxt.base.types import Entry
        from bot_utils.funding_schedule import _native_receiver
        from trading.native_training_qualification import _origin
        if ccxt.__version__ != '4.5.64':
            raise ResetVeto('bitget_sdk_pin_unverified')
        try:
            receiver, local, generation = _native_receiver(exchange)
        except Exception as error:
            raise ResetVeto('bitget_existing_receiver_unavailable') from error
        if ccxt.bitget not in type(receiver).__mro__:
            raise ResetVeto('bitget_native_receiver_required')
        self.sdk_class = ccxt.bitget
        self.subclasses = type(receiver).__mro__[:type(receiver).__mro__.index(ccxt.bitget)]
        self.exchange, self.receiver = exchange, receiver
        self.local, self.generation = local, generation
        self.pid, self.thread = os.getpid(), __import__('threading').get_ident()
        self.monotonic, self.sleep, self.budget = monotonic, sleep, budget
        self.credentials = tuple(inspect.getattr_static(receiver, name, None)
                                 for name in ('apiKey', 'secret', 'password'))
        if any(type(value) is not str or not value for value in self.credentials):
            raise ResetVeto('bitget_native_credentials_unavailable')
        self.scope = risk_scope(simulation=False, exchange_id='bitget', api_key_identifier=self.credentials[0])
        urls = inspect.getattr_static(receiver, 'urls', None)
        self.api_url = urls.get('api', {}).get('mix') if type(urls) is dict else None
        if type(self.api_url) is not str:
            raise ResetVeto('bitget_native_route_unverified')
        route = urlsplit(self.api_url)
        if (route.scheme != 'https' or not route.hostname or route.username or route.password
                or route.path not in ('', '/') or route.query or route.fragment):
            raise ResetVeto('bitget_native_route_unverified')
        self.started = self._now()
        self.last_clock = self.started
        self.deadline = self.started + BITGET_TIMEOUT_SECONDS
        self.calls, self.last_call = 0, None
        self.roles, self.entries = {}, {}
        compiled = {}
        for name, module, qualname in _BITGET_ROLES:
            original, binding = _origin(module, qualname, compiled)
            self.roles[name] = (original, binding)
        self.sdk_ctor, self.sdk_ctor_binding = _origin('ccxt.base.exchange', 'Exchange.__init__', compiled)
        self.sdk_aliases = _bitget_sdk_aliases(self.sdk_class)
        entry_ctor, self.entry_binding = _origin('ccxt.base.types', 'Entry.__init__', compiled)
        self.entry_ctor = entry_ctor
        self.selfheal_installer, self.selfheal_binding = _origin(
            'config.exchange_config', '_install_nonce_selfheal', compiled)
        target = getattr(receiver, 'fetch2', None)
        self.fetch2_target = target.__func__ if type(target) is MethodType else target
        self.native_fetch2 = self._checked_fetch2()
        self.quote_numbers = inspect.getattr_static(receiver, 'quoteJsonNumbers', None)
        self.json_backend = self.roles['on_json_response'][0].__globals__.get('orjson')
        self.implicit_api, self.entries = _bitget_source_entries()
        self._check()

    def _checked_fetch2(self):
        """Resolve only the original SDK method, or its exact native wrapper."""
        original, binding = self.roles['fetch2']
        actual = getattr(self.receiver, 'fetch2', None)
        target = actual.__func__ if type(actual) is MethodType else actual
        if target is not self.fetch2_target:
            raise ResetVeto('bitget_native_fetch2_changed')
        if type(actual) is MethodType:
            native = actual
        else:
            installer = self.selfheal_installer
            if (type(actual) is not FunctionType
                    or installer.__globals__.get('_install_nonce_selfheal') is not installer
                    or not self.selfheal_binding.matches(installer)
                    or actual.__globals__ is not installer.__globals__
                    or actual.__module__ != installer.__module__
                    or actual.__qualname__ != '_install_nonce_selfheal.<locals>._fetch2_selfheal'
                    or not any(code is actual.__code__ for code in installer.__code__.co_consts)
                    or actual.__closure__ is None
                    or actual.__code__.co_freevars != ('ex', 'orig_fetch2')
                    or len(actual.__closure__) != 2
                    or inspect.getattr_static(self.receiver, '_nonce_selfheal_installed', None) is not True):
                raise ResetVeto('bitget_native_selfheal_origin_unverified')
            cells = dict(zip(actual.__code__.co_freevars,
                             (cell.cell_contents for cell in actual.__closure__)))
            if cells['ex'] is not self.receiver:
                raise ResetVeto('bitget_native_selfheal_receiver_unverified')
            native = cells['orig_fetch2']
        if (type(native) is not MethodType or native.__self__ is not self.receiver
                or native.__func__ is not original or not binding.matches(native.__func__)):
            raise ResetVeto('bitget_native_fetch2_unverified')
        return native

    def _now(self):
        value = self.monotonic()
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ResetVeto('invalid_monotonic_clock')
        return value

    def _check(self):
        import threading
        from ccxt.base.types import Entry
        from bot_utils.funding_schedule import _native_receiver
        if self.pid != os.getpid() or self.thread != threading.get_ident():
            raise ResetVeto('bitget_native_actor_changed')
        now = self._now()
        if now < self.last_clock or now >= self.deadline:
            raise ResetVeto('native_scan_deadline_or_clock')
        self.last_clock = now
        try:
            receiver, local, generation = _native_receiver(self.exchange)
        except Exception as error:
            raise ResetVeto('bitget_existing_receiver_unavailable') from error
        if receiver is not self.receiver or local is not self.local or generation != self.generation:
            raise ResetVeto('bitget_native_receiver_changed')
        if self.credentials != tuple(inspect.getattr_static(receiver, name, None)
                                     for name in ('apiKey', 'secret', 'password')):
            raise ResetVeto('credential_scope_changed')
        urls = inspect.getattr_static(receiver, 'urls', None)
        if type(urls) is not dict or type(urls.get('api')) is not dict or urls['api'].get('mix') != self.api_url:
            raise ResetVeto('bitget_native_route_changed')
        if inspect.getattr_static(receiver, 'id', None) != 'bitget' or inspect.getattr_static(receiver, 'verbose', None) is not False:
            raise ResetVeto('bitget_native_scope_unverified')
        if (self.sdk_ctor.__globals__['Exchange'].__init__ is not self.sdk_ctor
                or not self.sdk_ctor_binding.matches(self.sdk_ctor)):
            raise ResetVeto('bitget_native_constructor_changed')
        for cls in self.subclasses:
            for name, value in vars(cls).items():
                if name in {'__init__', '__module__', '__doc__', '__dict__', '__weakref__', '__annotations__'}:
                    continue
                if name not in self.sdk_aliases or value is not self.sdk_aliases[name]:
                    raise ResetVeto('bitget_subclass_unverified')
        for name, (original, binding) in self.roles.items():
            if name == 'fetch2':
                continue
            actual = getattr(receiver, name, None)
            if (type(actual) is not MethodType or actual.__self__ is not receiver
                    or actual.__func__ is not original or not binding.matches(actual.__func__)):
                raise ResetVeto('bitget_native_sdk_target_changed')
        native = self._checked_fetch2()
        if (native.__self__ is not self.native_fetch2.__self__
                or native.__func__ is not self.native_fetch2.__func__):
            raise ResetVeto('bitget_native_fetch2_changed')
        if (type(self.quote_numbers) is not bool
                or inspect.getattr_static(receiver, 'quoteJsonNumbers', None) is not self.quote_numbers
                or self.roles['on_json_response'][0].__globals__.get('orjson') is not self.json_backend):
            raise ResetVeto('bitget_native_decoder_policy_changed')
        if Entry.__init__ is not self.entry_ctor or not self.entry_binding.matches(Entry.__init__):
            raise ResetVeto('bitget_native_endpoint_origin_changed')
        for name, descriptor in self.entries.items():
            path, cost = _BITGET_ENDPOINTS[name]
            function = descriptor.unbound_method
            actual = getattr(receiver, name, None)
            selected = inspect.getattr_static(receiver, name, None)
            api_tree = inspect.getattr_static(receiver, 'api', None)
            cost_value = (api_tree.get('private', {}).get('mix', {}).get('get', {}).get(path)
                          if type(api_tree) is dict else None)
            if (vars(self.implicit_api).get(name) is not descriptor
                    or selected is not descriptor and selected is not function
                    or type(cost_value) is not int or cost_value != cost
                    or descriptor.path != path or descriptor.api != ['private', 'mix']
                    or descriptor.method != 'GET' or descriptor.config != {'cost': cost}
                    or type(function) is not FunctionType
                    or function.__globals__ is not self.entry_ctor.__globals__
                    or not any(code is function.__code__ for code in self.entry_ctor.__code__.co_consts)
                    or function.__closure__ is None or len(function.__closure__) != 1
                    or function.__closure__[0].cell_contents is not descriptor
                    or type(actual) is not MethodType or actual.__self__ is not receiver
                    or actual.__func__ is not function):
                raise ResetVeto('bitget_native_endpoint_changed')
        options = inspect.getattr_static(receiver, 'options', None)
        if (type(options) is not dict or options.get('uta', False) is not False
                or options.get('sandboxMode', False) is not False
                or options.get('sandbox', False) is not False):
            raise ResetVeto('bitget_classic_scope_unverified')
        for path, _cost in _BITGET_ENDPOINTS.values():
            specific = options.get(path, {})
            if type(specific) is not dict:
                raise ResetVeto('bitget_native_retry_policy_unverified')
            retries = next((mapping[key] for mapping in (specific, options)
                for key in ('maxRetriesOnFailure', 'defaultMaxRetriesOnFailure')
                if mapping.get(key) is not None), 0)
            if type(retries) is not int or retries != 0:
                raise ResetVeto('bitget_native_retries_unverified')
        return now

    def empty(self, method, params):
        from bot_utils.api_budget import ApiCallReservation, record_api_error, try_consume_api_call
        if method not in _BITGET_ENDPOINTS or type(params) is not dict:
            raise ResetVeto('bitget_native_request_unverified')
        positions = method == 'privateMixGetV2MixPositionAllPosition'
        fields = {'productType'} if positions else {'productType', 'startTime', 'endTime', 'limit'}
        fields |= set() if positions else ({'status'} if method.endswith('OrdersPending') else {'planType'})
        if set(params) != fields or params['productType'] not in _BITGET_PRODUCTS:
            raise ResetVeto('bitget_native_subset_unverified')
        if not positions:
            if (type(params['startTime']) is not int or type(params['endTime']) is not int
                    or not 0 <= params['startTime'] <= params['endTime']
                    or params['endTime'] - params['startTime'] > BITGET_WINDOW_MS
                    or type(params['limit']) is not int or params['limit'] != 100
                    or 'status' in params and params['status'] not in ('live', 'partially_filled')
                    or 'planType' in params and params['planType'] not in _BITGET_PLANS):
                raise ResetVeto('bitget_native_window_unverified')
        now = self._check()
        if self.calls >= BITGET_MAX_PRIVATE_CALLS:
            raise ResetVeto('native_call_bound')
        if self.last_call is not None:
            # Addition/subtraction at a large monotonic origin can round below
            # the real minimum. Round the absolute admission boundary upward;
            # an early wake sleeps only its true remainder, never an epsilon.
            boundary = math.nextafter(self.last_call + BITGET_CALL_SPACING_SECONDS, math.inf)
            if boundary >= self.deadline:
                raise ResetVeto('native_scan_deadline_or_clock')
            for _attempt in range(3):
                now = self._check()
                if now >= boundary:
                    break
                self.sleep(boundary - now)
            if self._check() < boundary:
                raise ResetVeto('native_pacing_clock_unverified')
        timeout = inspect.getattr_static(self.receiver, 'timeout', None)
        if (type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0
                or self._check() + timeout / 1000 >= self.deadline):
            raise ResetVeto('bitget_native_timeout_unverified')
        reservation = (try_consume_api_call('cross_epoch_native_read', return_reservation=True)
                       if self.budget is None else self.budget())
        if not reservation:
            raise ResetVeto('native_api_budget_denied')
        if type(reservation) is not ApiCallReservation or reservation.allowed is not True:
            raise ResetVeto('native_api_budget_unverified')
        if self._check() + timeout / 1000 >= self.deadline:
            raise ResetVeto('bitget_native_timeout_unverified')
        self.calls += 1
        self.last_call = self._check()
        path, _cost = _BITGET_ENDPOINTS[method]
        try:
            descriptor = self.entries[method]
            response = self.native_fetch2(descriptor.path, list(descriptor.api), descriptor.method,
                                          dict(params), config=dict(descriptor.config))
            self._check()
            # Check native JSON/parser consistency, never persist private text.
            raw = inspect.getattr_static(self.receiver, 'last_http_response', None)
            decoded = _strict_native_json(raw,
                quote_numbers=self.quote_numbers and self.json_backend is None)
            encode = lambda value: json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
            if encode(decoded) != encode(response):
                raise ResetVeto('bitget_native_parser_mismatch')
            url = inspect.getattr_static(self.receiver, 'last_request_url', None)
            if type(url) is not str:
                raise ResetVeto('bitget_native_route_unverified')
            parts = urlsplit(url)
            origin = urlsplit(self.api_url)
            query = parse_qsl(parts.query, keep_blank_values=True)
            if (parts.scheme != origin.scheme or parts.netloc != origin.netloc
                    or parts.path != '/api/' + path or parts.fragment or parts.username or parts.password
                    or len(query) != len(params) or dict(query) != {k: str(v) for k, v in params.items()}):
                raise ResetVeto('bitget_native_route_unverified')
            _require_empty_bitget(response, positions=positions)
        except Exception as error:
            try:
                record_api_error('cross_epoch_native_read', reservation)
            except Exception:
                pass
            if isinstance(error, ResetVeto):
                raise
            raise ResetVeto('bitget_native_endpoint_or_retention_unverified') from error


def _live_bitget_flat_evidence(exchange, *, epoch_ms, probe, before_final_read=None):
    probe = _BitgetNativeProbe(exchange) if probe is None else probe
    if type(probe) is not _BitgetNativeProbe or probe.exchange is not exchange:
        raise ResetVeto('bitget_native_probe_unverified')
    def current_epoch():
        value = epoch_ms()
        if type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value < 2**63:
            raise ResetVeto('invalid_epoch_clock')
        return int(value)
    def positions():
        for product in _BITGET_PRODUCTS:
            probe.empty('privateMixGetV2MixPositionAllPosition', {'productType': product})
    def orders(start, stop):
        for product in _BITGET_PRODUCTS:
            base = dict(productType=product, startTime=start, endTime=stop, limit=100)
            for status in ('live', 'partially_filled'):
                probe.empty('privateMixGetV2MixOrderOrdersPending', dict(base, status=status))
            for plan in _BITGET_PLANS:
                probe.empty('privateMixGetV2MixOrderOrdersPlanPending', dict(base, planType=plan))
    end = current_epoch()
    if max(1, (end + BITGET_WINDOW_MS - 1) // BITGET_WINDOW_MS) > MAX_WINDOWS:
        raise ResetVeto('bitget_window_bound')
    positions()
    last_start = 0
    for start, stop in _bitget_windows(0, end):
        orders(start, stop)
        last_start = start
    if before_final_read is not None:
        before_final_read()
    latest = current_epoch()
    if latest < end:
        raise ResetVeto('epoch_clock_rollback')
    for start, stop in _bitget_windows(last_start, latest):
        orders(start, stop)
    positions()
    return {'scope': probe.scope, 'observed_monotonic': probe._check()}


def _live_flat_evidence(exchange, *, epoch_ms=None, probe=None, before_final_read=None):
    from core.clock import now_ms

    epoch_ms = now_ms if epoch_ms is None else epoch_ms
    if _bitget_candidate(exchange):
        return _live_bitget_flat_evidence(exchange, epoch_ms=epoch_ms, probe=probe,
                                          before_final_read=before_final_read)
    probe = _NativeProbe(exchange) if probe is None else probe

    def current_epoch():
        value = epoch_ms()
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ResetVeto("invalid_epoch_clock")
        return int(value)

    def positions():
        probe.empty("contractPrivateGetPositionOpenPositions", {})

    def current_orders():
        probe.empty("contractPrivateGetOrderListOpenOrders", {"page_num": 1, "page_size": 100})
        probe.empty("contractPrivateGetStoporderOpenOrders", {})
        # MEXC accepts the two states as one comma-separated query value.
        probe.empty("contractPrivateGetTrackorderListOrders",
                    {"states": "0,1", "pageIndex": 1, "pageSize": 100})

    def plans(start, end):
        probe.empty("contractPrivateGetPlanorderListOrders", {
            "states": "1", "start_time": start, "end_time": end,
            "page_num": 1, "page_size": 100,
        })

    positions()
    current_orders()
    end = current_epoch()
    last_start = 0
    for start, stop in _windows(0, end):
        plans(start, stop)
        last_start = start
    # A quota wait during the final reads can age the earlier answers.
    # Repeat the whole final group once and bind the commit to its start.
    for _ in range(2):
        if before_final_read is not None:
            before_final_read()
        observed = probe._check()
        latest = current_epoch()
        if latest < end:
            raise ResetVeto("epoch_clock_rollback")
        for start, stop in _windows(last_start, latest):
            plans(start, stop)
        current_orders()
        positions()
        if probe._check() - observed <= CROSS_LIVE_EPOCH_EVIDENCE_MAX_AGE_SECONDS:
            return {"scope": probe.scope, "observed_monotonic": observed}
        end = latest
    raise ResetVeto("native_final_reads_stale")


def _own_setup_redirector_pid() -> int | None:
    """Identify the Windows venv stub of this exact setup helper."""
    if sys.platform != "win32":
        return None
    try:
        import psutil
    except ImportError:
        return None

    try:
        interpreter = Path(sys.executable)
        if interpreter.name.lower() not in {"python.exe", "pythonw.exe"}:
            return None
        scripts = ROOT / ".venv" / "Scripts"
        if (not interpreter.samefile(scripts / interpreter.name)
                or not (scripts.parent / "pyvenv.cfg").is_file()):
            return None
        script = ROOT / "tools" / "cross_live_setup_launcher.py"
        if not Path(sys.argv[0]).samefile(script):
            return None
        child = psutil.Process()
        parent = child.parent()
        if parent is None or parent.pid != os.getppid():
            return None
        base_image = Path(sys._base_executable).with_name(interpreter.name)
        if (not Path(parent.exe()).samefile(interpreter)
                or not Path(child.exe()).samefile(base_image)
                or interpreter.samefile(base_image)
                or parent.cmdline()[1:] != child.cmdline()[1:]
                or not Path(parent.cwd()).samefile(ROOT)
                or not Path(child.cwd()).samefile(ROOT)
                or not parent.is_running()):
            return None
        return parent.pid
    except (OSError, ValueError, IndexError, psutil.Error):
        return None


def _require_processes_stopped():
    from tools.update_from_git import (
        IncompleteRuntimeProcessScan, _running_bots, _running_launchers, _running_tool_processes,
        _running_dashboard_processes,
    )
    incomplete = None
    for scan in (_running_bots, _running_launchers, _running_tool_processes, _running_dashboard_processes):
        try:
            active = scan()
        except IncompleteRuntimeProcessScan as exc:
            # Continue through every role. A confirmed actor always wins over
            # missing argv, including one found by the other inventory backend.
            incomplete = exc
            active = exc.confirmed
        if not active:
            continue
        if scan is _running_tool_processes:
            redirector = _own_setup_redirector_pid()
            if redirector is not None and list(active) == [f"tool tools.cross_live_setup_launcher pid {redirector}"]:
                continue
        raise ResetVeto("project_processes_running")
    if incomplete is not None:
        raise incomplete


@contextmanager
def _first_live_install_lease(root):
    """Require a complete installed release and its existing Windows presence file."""
    from core import paths
    from launcher.tool_processes import KNOWN_TOOL_MODULES
    from tools import update_from_git
    from update_barrier import exclusive_install_presence, UpdateInProgressError

    root = Path(root)
    # tools/selftest.py intentionally skips the installation guard only for
    # immutable release sources with no test suite.
    unguarded_selftest = root.name.endswith("_Release") and not (root / "tests").is_dir()
    if (root != ROOT or root != paths.PROJECT_ROOT or root != update_from_git.ROOT
            or paths.LOGS_DIR != root / "logs" or paths.DB_PATH != root / "data/trading_bot.db"
            or unguarded_selftest):
        raise ResetVeto("cross_installation_unverified")
    # Runtime entry points hold the shared installation handle until exit.
    # Setup helpers exclude each other through the enclosing lifecycle lock.
    required = (
        "update_barrier.py", "launcher.pyw", "setup_wizard.pyw", "launcher/main.py",
        "launcher/supervisor.py", "launcher/tool_processes.py", "tools/dashboard.py",
        "bots/_bootstrap.py", "tools/reset_cross_risk_epoch.py",
        "tools/update_launcher.py", "tools/update_from_git.py",
        *(f"bots/main_bot_{name}.py" for name in ("aggressive", "balanced", "cross", "futures", "trendfut")),
        *(module.replace(".", "/") + ".py" for module in KNOWN_TOOL_MODULES),
    )
    try:
        update_from_git._verify_deploy_manifest_hashes_at(root, required_paths=required)
    except (OSError, ValueError, RuntimeError) as exc:
        raise ResetVeto("cross_installation_unverified") from exc
    with ExitStack() as stack:
        try:
            stack.enter_context(exclusive_install_presence(root))
        except UpdateInProgressError as exc:
            raise ResetVeto("cross_installation_busy") from exc
        yield


def _local_snapshot(*, simulation, first_live=False):
    from core.database import cross_live_epoch_is_first_run, get_connection

    state = read_empty_cross_state_evidence()
    conn = get_connection()
    if conn.in_transaction:
        raise ResetVeto("local_transaction_busy")
    conn.execute("BEGIN")
    try:
        if cross_epoch_local_blockers(conn, simulation=simulation):
            raise ResetVeto("local_positions_or_recovery_present")
        if first_live and not cross_live_epoch_is_first_run(conn):
            raise ResetVeto("cross_live_first_run_unavailable")
        row = conn.execute(
            """SELECT LENGTH(param_value) AS n, SUBSTR(param_value,1,65537) AS value
               FROM bot_params WHERE bot_name='CROSS' AND param_name='REBALANCE_STATE_V2'""",
        ).fetchone()
        if row is not None and (type(row["n"]) is not int or row["n"] > 65_536
                                or type(row["value"]) is not str):
            raise ResetVeto("old_payload_unbounded")
        old = "" if row is None else row["value"]
        hwm = conn.execute("SELECT COALESCE(MAX(id),0) FROM trades").fetchone()[0]
        if type(hwm) is not int or not 0 <= hwm <= (1 << 63) - 1:
            raise ResetVeto("trade_cursor_unverified")
        return {"old_sha256": hashlib.sha256(old.encode("utf-8")).hexdigest(),
                "hwm": hwm, "state": state}
    finally:
        conn.rollback()


def run_first_live_epoch(expected_scope: str, *, require_install_lease=False):
    """Create the first CROSS LIVE epoch for the credential binding approved in the GUI."""
    if type(expected_scope) is not str or not expected_scope.startswith("LIVE:"):
        raise ResetVeto("cross_live_first_run_scope_changed")
    return run(simulation=False, reset=True, expected_old_sha256=hashlib.sha256(b"").hexdigest(),
               reason="CROSS LIVE first-run setup approved in launcher", _first_live_scope=expected_scope,
               _require_install_lease=require_install_lease)


def run(*, simulation, reset=False, expected_old_sha256=None, reason="", _first_live_scope=None,
        _require_install_lease=False):
    from bot_utils.sim_flag import read_simulation_flag
    from config.exchange_config import get_futures_exchange_connection
    from trading.cross_rebalance_evidence import configured_risk_scope
    from core import database as db
    from core.clock import now_ms
    from core.cross_bot import CrossBot, _encode_rebalance_state
    from core.paths import PROJECT_ROOT
    from update_barrier import update_lifecycle_lock, update_marker_exists
    from tools.update_from_git import IncompleteRuntimeProcessScan

    first_live = _first_live_scope is not None

    def require_first_live_context():
        if not first_live:
            return
        if update_marker_exists(PROJECT_ROOT):
            raise ResetVeto("cross_live_first_run_update_pending")
        if configured_risk_scope(simulation=False) != _first_live_scope:
            raise ResetVeto("cross_live_first_run_scope_changed")

    if type(simulation) is not bool or read_simulation_flag("CROSS") is not simulation:
        raise ResetVeto("configured_mode_mismatch")
    if not Path(db.DB_PATH).is_file():
        raise ResetVeto("database_not_initialized")
    if reset and (type(reason) is not str or not reason.strip()
                  or len(reason) > 400 or expected_old_sha256 is None):
        raise ResetVeto("explicit_epoch_reason_and_expected_hash_required")
    with update_lifecycle_lock(PROJECT_ROOT, fail_when_locked=True, timeout=0.0), ExitStack() as leases:
        if read_simulation_flag("CROSS") is not simulation:
            raise ResetVeto("configured_mode_mismatch")
        require_first_live_context()
        leased = False

        def check_processes(*, initial_check=False):
            nonlocal leased
            try:
                _require_processes_stopped()
            except IncompleteRuntimeProcessScan:
                if not first_live or simulation or not reset:
                    raise
                if not leased:
                    if not initial_check:
                        raise  # a late lease would not have covered the probe
                    leases.enter_context(_first_live_install_lease(PROJECT_ROOT))
                    leased = True

        if _require_install_lease:
            leases.enter_context(_first_live_install_lease(PROJECT_ROOT))
            leased = True
        check_processes(initial_check=True)
        initial = _local_snapshot(simulation=simulation, first_live=first_live)
        if reset and expected_old_sha256 != initial["old_sha256"]:
            raise ResetVeto("expected_old_payload_mismatch")
        native = None
        exchange = None
        outcome = None
        try:
            if simulation:
                scope = configured_risk_scope(simulation=True)
                _require_processes_stopped()
            else:
                exchange = get_futures_exchange_connection()
                if first_live and risk_scope(
                    simulation=False, exchange_id=exchange.id,
                    api_key_identifier=getattr(exchange, "apiKey", None),
                ) != _first_live_scope:
                    raise ResetVeto("cross_live_first_run_scope_changed")
                # Only this CLI-owned client is changed; never exchange settings.
                timeout = getattr(exchange, "timeout", 5000)
                if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
                    raise ResetVeto("invalid_native_timeout")
                exchange.timeout = min(timeout, 5000)
                # The lifecycle lock excludes new launches until commit.
                # A Windows process scan can outlast the 5 s freshness limit.
                # Recheck processes before extending the last order window
                # and rereading current orders and positions, never afterwards.
                native = _live_flat_evidence(exchange, before_final_read=check_processes)
                scope = native["scope"]
                if first_live and scope != _first_live_scope:
                    raise ResetVeto("cross_live_first_run_scope_changed")
            final = _local_snapshot(simulation=simulation, first_live=first_live)
            if final != initial:
                raise ResetVeto("local_evidence_changed")
            if read_simulation_flag("CROSS") is not simulation:
                raise ResetVeto("configured_mode_mismatch")
            require_first_live_context()
            if not reset:
                outcome = {"status": "eligible_new_epoch", "mode": "SIM" if simulation else "LIVE",
                           "old_sha256": final["old_sha256"], "historical_returns_verified": False}
                return outcome
            if expected_old_sha256 != final["old_sha256"]:
                raise ResetVeto("expected_old_payload_mismatch")
            from bot_utils.config import get_live_value
            host = SimpleNamespace(C=lambda key, default=None: get_live_value("CROSS", key, default))
            current = now_ms()
            if type(current) not in (int, float) or not math.isfinite(current) or current < 0:
                raise ResetVeto("invalid_epoch_clock")
            slot = int(current // (1000 * CrossBot._rebalance_interval_sec(host)))
            if simulation:
                # A fresh SIM book has no committed return basis in this slot.
                # Let its first rebalance establish that basis immediately.
                slot = max(0, slot - 1)
            payload = _encode_rebalance_state(slot, [], False, risk_schema=3, risk_evidence={
                "scope": scope, "cursor": final["hwm"], "reentry_slot": None, "pending": None,
            })
            db.reset_cross_risk_epoch(
                payload, mode_is_sim=simulation,
                expected_old_sha256=final["old_sha256"], expected_trade_hwm=final["hwm"],
                expected_state=final["state"], reason=reason, native_evidence=native,
                expected_first_live_scope=_first_live_scope,
            )
            outcome = {"status": "new_epoch_committed", "mode": "SIM" if simulation else "LIVE",
                       "historical_returns_verified": False}
            return outcome
        finally:
            close = getattr(exchange, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    # An acknowledged database commit must never be reported
                    # as an uncommitted reset merely because HTTP close fails.
                    if outcome is not None:
                        outcome["client_close_ok"] = False


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=("SIM", "LIVE"))
    parser.add_argument("--reset-epoch", action="store_true")
    parser.add_argument("--expected-old-sha256")
    parser.add_argument("--reason", default="")
    args = parser.parse_args(argv)
    try:
        result = run(simulation=args.mode == "SIM", reset=args.reset_epoch,
                     expected_old_sha256=args.expected_old_sha256, reason=args.reason)
    except KeyboardInterrupt:
        print(json.dumps({"status": "veto", "reason": "operator_cancelled"}))
        return 2
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ResetVeto) else "evidence_or_persistence_unavailable"
        print(json.dumps({"status": "veto", "reason": reason}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
