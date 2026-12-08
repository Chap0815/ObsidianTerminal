"""Explicit DEV-only RAW spot reads; no trading, account or cash-label authority.

Capability seals are cooperating in-process policy, not a hostile-Python sandbox.
The SDK owns transport and its limiter. Deadlines bound admission and observed
completion; they cannot interrupt a running SDK/socket call or prevent its
temporary receive buffer allocation. Unknown/partial reads retain safe segments.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import importlib
import inspect
import ast
import sys
from types import FunctionType, MethodType
import json
import math
import os
from pathlib import Path
import re
import stat
import threading
import time
from weakref import WeakKeyDictionary

from trading.spot_cash_native_profiles import (
    SDK_PIN, _TRADE_FIELDS, _TERMINAL, _snapshot,
    _native_sdk_integer, _native_id, _order_fields, parse_spot_native_fillset,
)
from trading.spot_cash_evidence import canonical_decimal

_SEAL = object()
_CAPS = WeakKeyDictionary()
_READS = WeakKeyDictionary()
_SCOPE = {'bot', 'venue', 'mode', 'market_type', 'symbol', 'native_symbol',
          'base_currency', 'quote_currency', 'account_scope'}
_FALSE = dict(account_truth_verified=False, database_generation_verified=False,
    source_authority_verified=False, original_caller_link_verified=False,
    receipt_commit_verified=False, cash_label_qualified=False, serving_authorized=False)


def _bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def _hash(value):
    return sha256(_bytes(value)).hexdigest()


def _text(value, maximum=160):
    if (type(value) is not str or not 1 <= len(value) <= maximum
            or value != value.strip() or any(ord(c) < 33 or ord(c) == 127 for c in value)):
        raise ValueError('bounded native text required')
    return value


def _digits(value):
    if type(value) is int and 0 <= value < 2**63:
        return str(value)
    if (type(value) is str and value.isascii() and value.isdecimal()
            and str(int(value)) == value and 0 <= int(value) < 2**63):
        return value
    raise ValueError('canonical unsigned native signed64 identity required')


def _namespace_identity(value):
    root = Path(os.path.abspath(os.fspath(value)))
    if root == Path(root.anchor) or root.resolve(strict=True) != root:
        raise ValueError('ordinary unaliased DEV directory required')
    identities = []
    for part in (root, *root.parents):
        info = part.stat(follow_symlinks=False)
        if (not stat.S_ISDIR(info.st_mode) or part.is_symlink()
                or bool(getattr(info, 'st_file_attributes', 0) & 0x400)
                or bool(getattr(part, 'is_junction', lambda: False)())
                or not info.st_dev or not info.st_ino):
            raise ValueError('DEV directory identity is not ordinary and unaliased')
        identities.append((info.st_dev, info.st_ino))
    return root, tuple(identities)


class _Token:
    __slots__ = ('__weakref__',)

    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('native tokens cannot be reconstructed from data')
        return super().__new__(cls)

    def __reduce__(self):
        raise TypeError('native tokens cannot be serialized')

    def __copy__(self):
        raise TypeError('native tokens cannot be copied')

    def __deepcopy__(self, memo):
        raise TypeError('native tokens cannot be copied')


class DevSpotCashCollectAuthority(_Token):
    pass


class NativeSpotCashRead(_Token):
    pass


@dataclass(frozen=True, slots=True)
class SpotCashReadFacts:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


@dataclass(frozen=True, slots=True)
class SpotCashCollectLimits:
    max_calls: int = 16
    max_pages: int = 8
    page_limit: int = 1000
    max_rows: int = 10000
    max_bytes: int = 8 * 1024 * 1024
    deadline_seconds: float = 30.0

    def validate(self):
        for name, high in (('max_calls', 64), ('max_pages', 32), ('page_limit', 1000),
                           ('max_rows', 10000), ('max_bytes', 8 * 1024 * 1024)):
            if type(getattr(self, name)) is not int or not 1 <= getattr(self, name) <= high:
                raise ValueError('native collector bounded limits required')
        if (type(self.deadline_seconds) not in (int, float)
                or not math.isfinite(self.deadline_seconds)
                or not 0 < self.deadline_seconds <= 120):
            raise ValueError('native collector deadline required')


def _native_bindings(exchange):
    import ccxt
    from trading.native_training_qualification import _origin
    venue = inspect.getattr_static(exchange, 'id', None)
    module = sys.modules.get('ccxt.' + venue) if type(venue) is str else None
    if (venue not in ('mexc', 'binance') or ccxt.__version__ != SDK_PIN
            or type(exchange) is not getattr(ccxt, venue, None)
            or module is None or vars(module).get(venue) is not type(exchange)):
        raise ValueError('exact pinned native exchange class required; lab subclasses unsupported')
    base = ('ccxt.base.exchange', 'Exchange.')
    own = ('ccxt.' + venue, venue + '.')
    shared = ('fetch2', 'fetch', 'throttle', 'parse_json', 'on_json_response', 'on_rest_response',
              'handle_option_and_params', 'handle_option', 'load_time_difference',
              'handle_market_type_and_params', 'handle_sub_type_and_params')
    paths = {name: (base[0], base[1] + name) for name in shared}
    paths.update({name: (own[0], own[1] + name) for name in ('sign', 'handle_errors', 'fetch_time')})
    for name in ('request', 'calculate_rate_limiter_cost'):
        source = own if venue == 'binance' else base
        paths[name] = (source[0], source[1] + name)
    if venue == 'binance':
        paths.update({name: (own[0], own[1] + name) for name in ('is_linear', 'is_inverse')})
    compiled, result, native_roles, actual_targets = {}, {}, {}, []
    # Bind before consuming any new helper, not only after its first call.
    for name in ('_receiver', '_same_lease', '_native_fetch2', '_retry_profile', '_trace_frame', '_rpc_trace',
                 '_native_bindings', '_clock_entry'):
        function, binding = _origin(__name__, name, compiled)
        if globals().get(name) is not function:
            raise ValueError('collector native helper alias changed')
        result['collector.' + name] = binding.sha256
        native_roles['collector.' + name] = function
        actual_targets.append(function)
    for name, (module_name, qualname) in paths.items():
        function, frozen = _origin(module_name, qualname, compiled)
        native_roles[name] = function
        if name == 'fetch2':
            actual, wrapper_profiles, selfheal = native_roles['collector._native_fetch2'](exchange, function, compiled)
            result.update(wrapper_profiles)
            actual_targets.append(actual.__func__ if type(actual) is MethodType else actual)
        else:
            actual = getattr(exchange, name, None)
            if type(actual) is not MethodType or actual.__self__ is not exchange or actual.__func__ is not function:
                raise ValueError('native exchange target or receiver changed')
            actual_targets.append(function)
        result[name] = frozen.sha256
    if selfheal:
        entry_profiles, entry_targets = native_roles['collector._clock_entry'](exchange, compiled)
        result.update(entry_profiles)
        actual_targets.extend(entry_targets)
    manager, manager_binding = _origin('contextlib', 'contextmanager', compiled)
    result['contextlib.contextmanager'] = manager_binding.sha256
    native_roles['contextmanager'] = manager
    actual_targets.append(manager)
    # Independent immutable metadata, NOT a compiled-code cache across calls.
    # Preserve complete defining source bytes across each capability/read span.
    for module_name in ('config.exchange_config', __name__, 'bot_utils.thread_exchange'):
        source_module = sys.modules.get(module_name)
        if source_module is not None:
            source_path = Path(source_module.__file__).resolve(strict=True)
            raw = source_path.read_bytes()
            if len(raw) > 2 * 1024 * 1024:
                raise ValueError('bounded native source metadata required')
            result['source.' + module_name] = sha256(raw).hexdigest()
    if exchange.enableRateLimit is not True:
        raise ValueError('native SDK rate limiter must remain enabled')
    native_roles['collector._retry_profile'](exchange, selfheal)
    return result, tuple(actual_targets), native_roles, selfheal


def _origins(exchange):
    return _native_bindings(exchange)[0]


def authorize_dev_spot_cash_collect(host, exchange, *, fixture_root, scope):
    """Explicit DEV authorization; never call from normal LIVE trading bootstrap.

    fixture_root is an existing isolated DEV namespace outside the repository.
    This does not authenticate an account or establish an exchange namespace.
    """
    root, namespace_identity = _namespace_identity(fixture_root)
    workspace = Path(__file__).resolve().parents[1]
    if root == workspace or workspace in root.parents:
        raise ValueError('product workspace is not an isolated DEV fixture namespace')
    from trading.native_training_qualification import _origin
    receiver_function, _ = _origin(__name__, '_receiver')
    public_exchange = exchange
    exchange, lease, router_profiles = receiver_function(public_exchange)
    scope = _snapshot(scope)
    if type(scope) is not dict or set(scope) != _SCOPE:
        raise ValueError('closed native collector scope required')
    for key in _SCOPE - {'account_scope'}:
        _text(scope[key], 80)
    if scope['account_scope'] is not None:
        _text(scope['account_scope'])
    if (scope['bot'] not in ('SPOT', 'TREND') or scope['venue'] not in ('mexc', 'binance')
            or scope['mode'] not in ('LIVE', 'SIM') or scope['market_type'] != 'spot'
            or scope['base_currency'] == scope['quote_currency']
            or getattr(host, 'ex', None) is not public_exchange
            or getattr(host, 'BOT_NAME', None) != scope['bot']
            or type(getattr(host, 'simulation', None)) is not bool
            or host.simulation != (scope['mode'] == 'SIM')
            or getattr(exchange, 'id', None) != scope['venue']):
        raise ValueError('actual host/client/scope binding required')
    binding_function, _ = _origin(__name__, '_native_bindings')
    origins, targets, native_roles, selfheal = binding_function(exchange)
    origins.update(router_profiles)
    current, current_lease, current_profiles = native_roles['collector._receiver'](public_exchange)
    if current is not exchange or not native_roles['collector._same_lease'](lease, current_lease) or current_profiles != router_profiles:
        raise ValueError('native router changed during authorization')
    if len(_CAPS) >= 128:
        raise ValueError('native capability registry bounded')
    cap = DevSpotCashCollectAuthority(_SEAL)
    _CAPS[cap] = (os.getpid(), threading.get_ident(), host, public_exchange, _bytes(scope),
                  str(root), namespace_identity, origins, lease, targets, native_roles, selfheal)
    return cap


def _capability(cap):
    if type(cap) is not DevSpotCashCollectAuthority or cap not in _CAPS:
        raise ValueError('explicit native DEV authority required')
    pid, thread, host, public_exchange, scope_bytes, root, namespace_identity, origins, lease, targets, _, selfheal = _CAPS[cap]
    scope = json.loads(scope_bytes)
    if (pid != os.getpid() or thread != threading.get_ident()
            or getattr(host, 'ex', None) is not public_exchange
            or getattr(host, 'BOT_NAME', None) != scope['bot']
            or type(getattr(host, 'simulation', None)) is not bool
            or host.simulation != (scope['mode'] == 'SIM')
            or _namespace_identity(root)[1] != namespace_identity):
        raise ValueError('native capability binding changed')
    from trading.native_training_qualification import _origin
    receiver_function, _ = _origin(__name__, '_receiver')
    binding_function, _ = _origin(__name__, '_native_bindings')
    exchange, current_lease, router_profiles = receiver_function(public_exchange)
    current, current_targets, native_roles, current_selfheal = binding_function(exchange)
    current.update(router_profiles)
    if (not native_roles['collector._same_lease'](lease, current_lease) or current != origins or current_selfheal is not selfheal
            or len(current_targets) != len(targets)
            or any(a is not b for a, b in zip(current_targets, targets))):
        raise ValueError('native clone generation, source, closure or target changed')
    return exchange, scope, origins


def _sample():
    # Reuse the approved genuine native clock probe. No wall/as_of substitute.
    importlib.import_module('core.clock')
    from trading.original_feature_observation import _sample as sample
    return sample()[0]


def _project(response, order, *, venue='binance'):
    allowed = _order_fields(venue) if order else _TRADE_FIELDS
    rows = [response] if order else response
    if type(rows) is not list or (not order and len(rows) > 1000):
        raise ValueError('native response shape unavailable')
    clean, extras, redactions = [], False, []
    decimal_fields = {'price', 'origQty', 'executedQty', 'cummulativeQuoteQty', 'stopPrice',
        'icebergQty', 'origQuoteOrderQty', 'preventedQuantity', 'qty', 'quoteQty', 'commission',
        'Qty', 'cumulativeQuoteQty'}
    integer_fields = {'orderId', 'orderListId', 'time', 'updateTime', 'transactTime',
        'workingTime', 'strategyId', 'strategyType', 'preventedMatchId', 'id'}
    boolean_fields = {'isWorking', 'usedSor', 'isBuyer', 'isMaker', 'isBestMatch',
        'isSelfTrade', 'isIsolated'}
    enums = {'side': {'BUY', 'SELL'}, 'status': _TERMINAL | {'NEW', 'PARTIALLY_FILLED', 'PENDING_CANCEL'},
        'timeInForce': {'GTC', 'IOC', 'FOK', 'GTX'},
        'type': {'LIMIT', 'MARKET', 'LIMIT_MAKER', 'STOP_LOSS', 'STOP_LOSS_LIMIT',
                 'TAKE_PROFIT', 'TAKE_PROFIT_LIMIT'},
        'workingFloor': {'EXCHANGE', 'SOR'},
        'selfTradePreventionMode': {'NONE', 'EXPIRE_TAKER', 'EXPIRE_MAKER', 'EXPIRE_BOTH',
                                  'DECREMENT', 'TRANSFER'}}
    if venue == 'mexc':
        enums.update(stpMode={'', 'cancel_maker', 'cancel_taker', 'cancel_both'},
                     cancelReason={'', 'stp_cancel'})
    for row in rows:
        if type(row) is not dict:
            raise ValueError('native response row shape unavailable')
        extras |= bool(set(row) - allowed)
        item = {}
        for key, value in row.items():
            if key not in allowed or key == 'fills':
                continue
            try:
                if value is None:
                    pass
                elif key in decimal_fields:
                    canonical_decimal(value)  # Validate only; retain exact original text.
                elif key in integer_fields:
                    if key in {'orderId', 'id'}:
                        _native_id(value, venue)
                    else:
                        _native_sdk_integer(value,
                            minimum=-1 if key in {'orderListId', 'workingTime'} else 0)
                elif key in boolean_fields:
                    if type(value) is not bool:
                        raise ValueError('native boolean field')
                elif key in enums:
                    if type(value) is not str or value not in enums[key]:
                        raise ValueError('native enum field')
                else:
                    _text(value, 160)
                    if re.fullmatch(r'[A-Za-z0-9_.:/-]+', value) is None or '://' in value:
                        raise ValueError('native identity or currency field')
                item[key] = value
            except (ValueError, TypeError):
                # Never pass nested SDK values, arbitrary reprs or error text
                # through a financial field, even on an unavailable result.
                item[key] = None
                kind = ('object' if type(value) is dict else 'array' if type(value) is list
                        else 'string' if type(value) is str else 'other_scalar')
                redactions.append({'field': key, 'value_type': kind})
        # Order summary fills are not a second paid-fee source. Use myTrades.
        clean.append(_snapshot(item))
    return (clean[0] if order else clean), extras, redactions


class _Incomplete(Exception):
    pass


def collect_spot_cash_native_order(dev_authority, *, order_id, client_order_id=None,
                                   limits=None):
    """Read an order plus raw fills; never submit, amend or cancel an order.

    Binance fromId=0 + orderId requests the oldest page, then strictly advances.
    MEXC has no reviewed cursor: a full page always leaves coverage incomplete.
    Neither profile claims late commissions are settled forever.
    """
    exchange, scope, origins = _capability(dev_authority)
    order_id = _native_id(order_id, scope['venue'])
    if client_order_id is not None:
        _text(client_order_id)
    if limits is None:
        limits = SpotCashCollectLimits()
    if type(limits) is not SpotCashCollectLimits:
        raise ValueError('closed native limits required')
    limits.validate()
    from bot_utils.api_budget import try_consume_api_call, record_api_error, ApiCallReservation
    before_ns = time.monotonic_ns()
    deadline = before_ns + int(limits.deadline_seconds * 1_000_000_000)
    observations, pages, reasons = [], [], []
    order_before = order_after = None
    calls = byte_count = row_count = reservations = native_calls = 0
    rpc_observations = []
    rpc_blocked = False
    current_reservation = None
    profile_id = scope['venue'] + '_spot_v3_order_mytrades_v1'
    api = ['spot', 'private'] if scope['venue'] == 'mexc' else 'private'

    def request(path, params):
        nonlocal calls, byte_count, row_count, current_reservation, reservations, native_calls, rpc_blocked
        if rpc_blocked:
            raise _Incomplete('prior_native_rpc_unconfirmed')
        if _capability(dev_authority)[0] is not exchange:
            raise _Incomplete('native_receiver_changed')
        capacity = _CAPS[dev_authority][10]['collector._retry_profile'](exchange, _CAPS[dev_authority][11])
        remaining_ms = (deadline - time.monotonic_ns()) / 1_000_000
        timeout = exchange.timeout
        config = {'cost': (2 if path == 'order' else 10) if scope['venue'] == 'mexc'
                  else (0.8 if path == 'order' else 4)}
        rate_limit = exchange.rateLimit
        if (native_calls + capacity > limits.max_calls or remaining_ms <= 0 or type(timeout) not in (int, float)
                or not math.isfinite(timeout) or not 0 < timeout <= remaining_ms
                or type(rate_limit) not in (int, float) or not math.isfinite(rate_limit)
                or rate_limit < 0 or capacity * (timeout + rate_limit * max(1, config['cost'])) > remaining_ms):
            raise _Incomplete('call_or_deadline_budget')
        endpoint = 'spot_cash_native_' + ('order' if path == 'order' else 'fills')
        reservation = try_consume_api_call(endpoint=endpoint, critical=False, return_reservation=True)
        if type(reservation) is not ApiCallReservation or reservation.allowed is not True:
            raise _Incomplete('api_budget_unavailable')
        reservations += 1
        current_reservation = (endpoint, reservation)
        capture_before = _sample()
        start_ns = time.monotonic_ns()
        # Budget acquisition and native clock sampling can themselves wait.
        # A real reservation remains consumed even when no HTTP attempt follows.
        timeout, rate_limit = exchange.timeout, exchange.rateLimit
        remaining_ms = (deadline - start_ns) / 1_000_000
        if (type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0
                or type(rate_limit) not in (int, float) or not math.isfinite(rate_limit)
                or rate_limit < 0 or capacity * (timeout + rate_limit * max(1, config['cost'])) > remaining_ms):
            raise _Incomplete('deadline_after_budget_or_clock')
        # Budget and clock can wait; inspect current slot/closure again at the
        # actual admission boundary. No clone creation or router forwarding.
        if _capability(dev_authority)[0] is not exchange:
            raise _Incomplete('native_receiver_changed_after_budget')
        native_roles = _CAPS[dev_authority][10]
        manager = native_roles['contextmanager']
        controls = {**params, 'maxRetriesOnFailure': 0}
        meter = None
        try:
            # All setup/enter/SDK/exit are under one primary-preserving cleanup.
            with manager(native_roles['collector._rpc_trace'])(exchange, path, api, controls, native_roles) as meter:
                remaining_ms = (deadline - time.monotonic_ns()) / 1_000_000
                timeout, rate_limit = exchange.timeout, exchange.rateLimit
                if (type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0
                        or type(rate_limit) not in (int, float) or not math.isfinite(rate_limit) or rate_limit < 0
                        or capacity * (timeout + rate_limit * max(1, config['cost'])) > remaining_ms):
                    raise _Incomplete('deadline_after_native_monitor_setup')
                calls += 1
                # Preserve original request and installed selfheal semantics.
                # No direct fetch2 bypass, method replacement or observer retry.
                raw = exchange.request(path, api, 'GET', controls, config=config)
        finally:
            if meter is not None:
                native_calls += meter['fetch_starts']
                byte_count += meter['response_bytes']
                diagnostic = {key: value for key, value in meter.items() if key != 'enabled'}
                rpc_observations.append(diagnostic)
                if (meter['failed'] or not 1 <= meter['fetch2_starts'] <= capacity
                        or meter['fetch_starts'] != meter['fetch2_starts']
                        or meter['fetch_returns'] != meter['fetch_starts']
                        or meter['fetch2_returns'] != meter['fetch2_starts']):
                    rpc_blocked = True
                    reasons.append('native_rpc_route_result_or_body_size_unconfirmed')
                if native_calls > limits.max_calls or byte_count > limits.max_bytes:
                    rpc_blocked = True
                    reasons.append('native_rpc_resource_budget_exceeded')

        stop_ns = time.monotonic_ns()
        capture_after = _sample()
        # Every returned native fetch (including public clock recovery) was
        # charged by the monitor. Primary bytes are not charged twice.
        raw_size = len(_bytes(raw))
        try:
            if _capability(dev_authority)[0] is not exchange:
                raise ValueError('receiver changed')
        except Exception:
            rpc_blocked = True
            reasons.append('native_receiver_or_origin_changed_after_read')
        if byte_count > limits.max_bytes:
            raise _Incomplete('response_byte_budget')
        clean, extras, redactions = _project(raw, path == 'order', venue=scope['venue'])
        row_count += 1 if path == 'order' else len(clean)
        if row_count > limits.max_rows:
            raise _Incomplete('response_row_budget')
        observations.append(dict(path=path, api=api, method='GET', request=dict(params),
            adapter_controls={'maxRetriesOnFailure': 0}, limiter_config=config,
            monotonic_before_ns=start_ns, monotonic_after_ns=stop_ns,
            capture_before=capture_before, capture_after=capture_after,
            response_bytes=raw_size, sanitized_response_sha256=_hash(clean),
            redacted_value_types=redactions, native_rpc_observation=rpc_observations[-1]))
        if extras:
            reasons.append('unsupported_native_fields_removed')
        if redactions:
            reasons.append('unsupported_native_field_values_redacted')
        if stop_ns > deadline:
            raise _Incomplete('completion_after_deadline')
        return clean

    try:
        if scope['mode'] != 'LIVE':
            raise _Incomplete('sim_has_no_private_paid_fee_rpc')
        params = {'symbol': scope['native_symbol'], 'orderId': order_id}
        order_before = request('order', params)
        if order_before.get('status') not in _TERMINAL:
            raise _Incomplete('native_order_not_terminal')
        fill_params = {**params, 'limit': limits.page_limit}
        if scope['venue'] == 'binance':
            fill_params['fromId'] = '0'
        for page_number in range(limits.max_pages):
            items = request('myTrades', fill_params)
            pages.append({'request': dict(fill_params), 'items': items})
            if len(items) < limits.page_limit:
                break
            if scope['venue'] == 'mexc':
                reasons.append('mexc_saturated_page_without_reviewed_cursor')
                break
            ids = [int(_digits(item.get('id'))) for item in items]
            if not ids or ids != sorted(set(ids)) or min(ids) < int(fill_params['fromId']):
                raise _Incomplete('native_paging_nonadvancing_or_ambiguous')
            if max(ids) == 2**63 - 1:
                raise _Incomplete('native_cursor_overflow')
            fill_params = {**fill_params, 'fromId': str(max(ids) + 1)}
        else:
            reasons.append('native_page_budget_without_short_page')
        if scope['venue'] == 'binance' and len(pages) > 1:
            first_again = request('myTrades', pages[0]['request'])
            if _bytes(first_again) != _bytes(pages[0]['items']):
                reasons.append('native_first_page_changed')
        order_after = request('order', params)
        if _bytes(order_after) != _bytes(order_before):
            reasons.append('native_terminal_order_changed')
    except _Incomplete as exc:
        reasons.append(str(exc))
    except (Exception, KeyboardInterrupt):
        # No raw SDK exception text (can contain API keys, request URLs or body).
        reasons.append('native_read_error_or_interrupt')
        if current_reservation is not None:
            try:
                record_api_error(*current_reservation)
            except Exception:
                reasons.append('api_error_record_unconfirmed')
    parsed = parse_spot_native_fillset(profile_id, order_after or order_before, pages,
        symbol=scope['native_symbol'], base_currency=scope['base_currency'],
        quote_currency=scope['quote_currency'], expected_order_id=order_id,
        expected_client_order_id=client_order_id).to_native()
    if parsed['data_status'] != 'internally_complete':
        reasons.append('native_fillset_data_unavailable')
    if order_after is None:
        reasons.append('native_terminal_recheck_missing')
    facts = dict(kind='dev_spot_cash_native_read_v1', schema_version=1,
        state='observed' if not reasons else 'incomplete', scope=scope, order_id=order_id,
        client_order_id=client_order_id, profile_id=profile_id,
        native_sdk_loaded_sha256s=origins, observations=observations,
        order_before=order_before, order_after=order_after, raw_pages=pages,
        parsed_data=parsed, reason_codes=sorted(set(reasons)),
        monotonic_before_ns=before_ns, monotonic_after_ns=time.monotonic_ns(),
        resources={'calls': calls, 'budget_reservations': reservations,
                   'parsed_response_bytes': byte_count, 'projected_rows': row_count,
                   'actual_native_rpc_calls': native_calls, 'native_rpc_observations': rpc_observations,
                   'call_counter_unit': 'original_sdk_fetch_starts',
                   'physical_http_hops_verified': False, 'auth_redirect_policy_verified': False,
                   'complete_wire_byte_coverage_verified': False,
                   'existing_router_clone_used': _CAPS[dev_authority][8][1] is not None,
                   'observed_router_generation': _CAPS[dev_authority][8][3],
                   'failed_response_bytes_known': not rpc_blocked},
        late_fee_settlement_finality_verified=False, verification_flags=dict(_FALSE))
    facts['facts_sha256'] = _hash(facts)
    if len(_READS) >= 512:
        raise ValueError('native read registry bounded')
    handle = NativeSpotCashRead(_SEAL)
    _READS[handle] = (os.getpid(), threading.get_ident(), _bytes(facts))
    return handle


def inspect_spot_cash_native_read(handle):
    if type(handle) is not NativeSpotCashRead or handle not in _READS:
        raise ValueError('registered native read identity required')
    pid, thread, raw = _READS[handle]
    if pid != os.getpid() or thread != threading.get_ident():
        raise ValueError('native read belongs to another process or thread')
    return SpotCashReadFacts(raw)


"""Append-only existing-cap inspector; no new authority factory/registry."""


def inspect_dev_spot_cash_collect_authority(authority,*,host):
    exchange,scope,origins=_capability(authority)
    saved=_CAPS[authority]
    if saved[2]is not host or getattr(host,'ex',None)is not saved[3]:
        raise ValueError('same actual collector host required')
    return SpotCashReadFacts(_bytes(dict(kind='dev_spot_cash_collect_binding_read_v1',
        scope=scope,native_sdk_loaded_sha256s=origins,verification_flags=dict(_FALSE))))


def _receiver(public_exchange,*, compiled=None):
    """Inspect an EXISTING router slot; never call forwarding/get/build methods."""
    from trading.native_training_qualification import _origin
    module = sys.modules.get('bot_utils.thread_exchange')
    wrapper = None if module is None else vars(module).get('ThreadLocalExchange')
    if type(wrapper) is not type or type(public_exchange) is not wrapper:
        return public_exchange, (public_exchange, None, None, None, None, ()), {}
    compiled, profiles, targets = {}if compiled is None else compiled, {}, []
    for name in ('_get_clone', '__getattr__'):
        native, frozen = _origin('bot_utils.thread_exchange', 'ThreadLocalExchange.' + name, compiled)
        if vars(wrapper).get(name) is not native:
            raise ValueError('native router source descriptor changed')
        profiles['router.' + name] = frozen.sha256
        targets.append(native)
    tls = inspect.getattr_static(public_exchange, '_tls', None)
    generation = inspect.getattr_static(public_exchange, '_clone_generation', None)
    if (type(tls) is not threading.local or type(generation) is not int or generation < 0
            or inspect.getattr_static(public_exchange, '_closed', None) is not False):
        raise ValueError('current native router unavailable')
    local = threading.local.__getattribute__(tls, '__dict__')
    clone = local.get('clone')
    if clone is None or type(local.get('clone_generation')) is not int or local['clone_generation'] != generation:
        raise ValueError('existing current native router clone required')
    return clone, (clone, tls, local, generation, inspect.getattr_static(public_exchange, '_base', None), tuple(targets)), profiles


def _same_lease(left, right):
    return (left[0] is right[0] and left[1] is right[1] and left[2] is right[2]
            and left[3] == right[3] and type(left[3]) is type(right[3]) and left[4] is right[4]
            and len(left[5]) == len(right[5]) and all(a is b for a, b in zip(left[5], right[5])))


def _native_fetch2(exchange, original, compiled):
    """Keep the genuine installed wrapper; inspect its actual native closure."""
    from trading.native_training_qualification import _origin
    actual = getattr(exchange, 'fetch2', None)
    if type(actual) is MethodType:
        if actual.__self__ is not exchange or actual.__func__ is not original:
            raise ValueError('native fetch2 receiver/target changed')
        return actual, {}, False
    installer, frozen = _origin('config.exchange_config', '_install_nonce_selfheal', compiled)
    if (type(actual) is not FunctionType or actual.__globals__ is not installer.__globals__
            or actual.__module__ != installer.__module__
            or actual.__qualname__ != '_install_nonce_selfheal.<locals>._fetch2_selfheal'
            or not any(code is actual.__code__ for code in installer.__code__.co_consts)
            or actual.__code__.co_freevars != ('ex', 'orig_fetch2')
            or actual.__closure__ is None or len(actual.__closure__) != 2
            or inspect.getattr_static(exchange, '_nonce_selfheal_installed', None) is not True):
        raise ValueError('native source selfheal closure changed')
    cells = dict(zip(actual.__code__.co_freevars, (c.cell_contents for c in actual.__closure__)))
    native = cells['orig_fetch2']
    if (cells['ex'] is not exchange or type(native) is not MethodType
            or native.__self__ is not exchange or native.__func__ is not original):
        raise ValueError('selfheal native receiver/closure changed')
    profiles = {'selfheal.installer': frozen.sha256}
    for module, name in (
            ('config.exchange_config', '_maybe_refresh_exchange_clock'),
            ('config.exchange_config', 'resync_time_difference'),
            ('config.exchange_config', 'is_clock_skew_error'),
            ('bot_utils.api_budget', 'try_consume_api_call'),
            ('bot_utils.api_budget', 'record_api_error')):
        function, binding = _origin(module, name, compiled)
        if installer.__globals__.get(name) is not function:
            raise ValueError('selfheal consumed global origin changed')
        profiles['selfheal.' + name] = binding.sha256
    return actual, profiles, True


def _retry_profile(exchange, selfheal):
    """No option mutation: primary forces zero, native refresh must also be zero."""
    options = inspect.getattr_static(exchange, 'options', None)
    if type(options) is not dict:
        raise ValueError('native options shape unavailable')
    if selfheal:
        for source in (options, options.get('time', {})):
            if type(source) is not dict:
                raise ValueError('native recovery retry options unavailable')
            for key in ('maxRetriesOnFailure', 'defaultMaxRetriesOnFailure'):
                value = source.get(key, 0)
                if type(value) is not int or value != 0:
                    raise ValueError('unbounded native recovery retries unsupported')
        # This first profile admits only the existing SPOT clock route. Never
        # rewrite defaultType/fetchTime to manufacture that route.
        value = options.get('fetchTime', 'spot')
        if exchange.id == 'binance':
            if options.get('defaultType', 'spot') != 'spot' or value != 'spot':
                raise ValueError('nonspot native clock route unsupported')
        else:
            if type(value) is not dict and value != 'spot':
                raise ValueError('unsupported native clock method options')
            # Original handle_market_type_and_params: method dictionary first,
            # defaultType before type, then the same precedence in global
            # options. A lower-priority unused type cannot override defaultType.
            effective = None
            for source in (value if type(value) is dict else {}, options):
                for key in ('defaultType', 'type'):
                    selected = source.get(key)
                    if selected is not None:
                        effective = selected
                        break
                if effective is not None:
                    break
            if effective is None:
                effective = 'spot'
            if type(effective) is not str or effective != 'spot':
                raise ValueError('nonspot native clock route unsupported')
    return 4 if selfheal else 1


def _trace_frame(code, globals_dict):
    frame = inspect.currentframe()
    try:
        for _ in range(24):
            if frame is None:
                break
            if frame.f_code is code and frame.f_globals is globals_dict:
                return frame.f_locals
            frame = frame.f_back
        raise ValueError('actual native RPC frame unavailable')
    finally:
        del frame


def _rpc_trace(exchange, path, api, params, native_roles):
    """Own a free monitoring tool; never patch SDK, Requests, clock or budgets.

    UNDECORATED generator: source-bound contextlib.contextmanager wraps it.
    Primitive diagnostics survive cleanup; no frames/receivers/raw bodies do.
    """
    monitoring = getattr(sys, 'monitoring', None)
    if monitoring is None:
        raise _Incomplete('native_rpc_monitor_unavailable')
    owner_thread = threading.get_ident()
    frame_reader = native_roles['collector._trace_frame']
    specs = {native_roles[name].__code__: (name, native_roles[name].__globals__)
             for name in ('fetch2', 'fetch')}
    holder = dict(enabled=False, fetch2_starts=0, fetch2_returns=0, fetch_starts=0,
                  fetch_returns=0, unwind_count=0, response_bytes=0, failed=False, routes=[])
    tool = None
    label = 'spot-cash-rpc-' + str(id(holder))
    codes, primary = [], None
    def selected(code):
        if (not holder['enabled'] or threading.get_ident() != owner_thread or code not in specs):
            return None
        name, globals_dict = specs[code]
        local = frame_reader(code, globals_dict)
        return (name, local) if local.get('self') is exchange else None
    def start(code, offset):
        try:
            chosen = selected(code)
            if chosen is None:
                return
            name, local = chosen
            holder[name + '_starts'] = min(65, holder[name + '_starts'] + 1)
            if name == 'fetch2':
                primary_route = (local.get('path') == path and local.get('api') == api
                    and local.get('method') == 'GET' and _bytes(local.get('params')) == _bytes(params))
                time_api = (['spot', 'public'] if exchange.id == 'mexc'
                    else 'fapiPublic' if exchange.id == 'binanceusdm' else 'public')
                clock_route = (local.get('path') == 'time' and local.get('api') == time_api
                    and local.get('method') == 'GET' and local.get('params') == {})
                route = 'primary' if primary_route else 'native_public_clock_time' if clock_route else 'unsupported'
                if len(holder['routes']) < 4:
                    holder['routes'].append(route)
                if route == 'unsupported' or holder['fetch2_starts'] > 4:
                    holder['failed'] = True
        except Exception:
            holder['failed'] = True
    def returned(code, offset, result):
        try:
            chosen = selected(code)
            if chosen is None:
                return
            name, _ = chosen
            holder[name + '_returns'] = min(65, holder[name + '_returns'] + 1)
            if name == 'fetch':
                # Size only; never retain/publish complete private response,
                # URL, headers, auth data or arbitrary exception messages.
                size = len(_bytes(result))
                holder['response_bytes'] += size
                if size > 8 * 1024 * 1024:
                    holder['failed'] = True
        except Exception:
            holder['failed'] = True
    def unwind(code, offset, error):
        try:
            chosen = selected(code)
            if chosen is not None:
                holder['unwind_count'] = min(65, holder['unwind_count'] + 1)
                # Failed HTTP bodies are not fully sized by parsed-result
                # observation. Preserve the uncertainty even after selfheal.
                holder['failed'] = True
        except Exception:
            holder['failed'] = True
    events = (monitoring.events.PY_START, monitoring.events.PY_RETURN, monitoring.events.PY_UNWIND)
    try:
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
            raise _Incomplete('native_rpc_monitor_tools_busy')
        for event, callback in zip(events, (start, returned, unwind)):
            monitoring.register_callback(tool, event, callback)
        # PY_UNWIND is GLOBAL-ONLY in pinned CPython3.12; filter exact code,
        # native globals, receiver and own thread inside this own callback.
        monitoring.set_events(tool, monitoring.events.PY_UNWIND)
        holder['enabled'] = True
        for code in specs:
            codes.append(code)
            monitoring.set_local_events(tool, code, monitoring.events.PY_START | monitoring.events.PY_RETURN)
        yield holder
    except BaseException as error:
        primary = error
        raise
    finally:
        cleanup = []
        try:
            holder['enabled'] = False
            if tool is not None:
                owned = False
                # Metadata only, at most one reinspection after an interrupted
                # owner read. No SDK/RPC/financial call is retried here.
                for attempt in range(2):
                    try:
                        owned = monitoring.get_tool(tool) == label
                        break
                    except BaseException as error:
                        cleanup.append(error)
                if not owned:
                    # A foreign/unknown owner is NEVER reset or freed.
                    cleanup.append(ValueError('native RPC monitor ownership foreign or unconfirmed'))
                else:
                    release_confirmed = True
                    try:
                        monitoring.set_events(tool, 0)
                    except BaseException as error:
                        release_confirmed = False
                        cleanup.append(error)
                    for code in codes:
                        try:
                            monitoring.set_local_events(tool, code, 0)
                        except BaseException as error:
                            release_confirmed = False
                            cleanup.append(error)
                    for event in events:
                        try:
                            monitoring.register_callback(tool, event, None)
                        except BaseException as error:
                            release_confirmed = False
                            cleanup.append(error)
                    if release_confirmed:
                        # An earlier owner-read Control remains the reported
                        # failure, but does not prevent confirmed own cleanup.
                        try:
                            monitoring.free_tool_id(tool)
                        except BaseException as error:
                            cleanup.append(error)
        except BaseException as error:
            cleanup.append(error)
        finally:
            # Independent from owner inspection and EVERY cleanup operation.
            # Even a retained callback loses native receiver/global references.
            holder['enabled'] = False
            try:
                specs.clear()
            except BaseException as error:
                cleanup.append(error)
            finally:
                exchange = None
        if cleanup:
            if primary is not None:
                for error in cleanup:
                    primary.add_note('native RPC monitor cleanup: ' + type(error).__name__)
            else:
                chosen = next((e for e in cleanup if not isinstance(e, Exception)), cleanup[0])
                for error in cleanup:
                    if error is not chosen:
                        chosen.add_note('native RPC monitor cleanup: ' + type(error).__name__)
                raise chosen


def _clock_entry(exchange, compiled):
    """Bind the ONE original implicit SPOT clock entry consumed by selfheal."""
    from trading.native_training_qualification import _origin
    from ccxt.base.types import Entry
    ctor, ctor_binding = _origin('ccxt.base.types', 'Entry.__init__', compiled)
    descriptor_get, get_binding = _origin('ccxt.base.types', 'Entry.__get__', compiled)
    if vars(Entry).get('__init__') is not ctor or vars(Entry).get('__get__') is not descriptor_get:
        raise ValueError('native clock Entry descriptor origin changed')
    module = importlib.import_module('ccxt.abstract.' + exchange.id)
    owner = vars(module).get('ImplicitAPI')
    name = 'spotPublicGetTime' if exchange.id == 'mexc' else 'publicGetTime'
    expected = ('time', ['spot', 'public'] if exchange.id == 'mexc' else 'public',
                'GET', {'cost': 1 if exchange.id == 'mexc' else 0.2})
    if type(owner) is not type:
        raise ValueError('native clock Entry defining class unavailable')
    raw = Path(module.__file__).resolve(strict=True).read_bytes()
    if len(raw) > 2 * 1024 * 1024:
        raise ValueError('native clock defining source bound')
    tree = ast.parse(raw)
    classes = [n for n in tree.body if type(n) is ast.ClassDef and n.name == 'ImplicitAPI']
    if len(classes) != 1:
        raise ValueError('native clock defining class unavailable')
    matches = [n.value for n in classes[0].body if type(n) is ast.Assign
               and any(type(t) is ast.Name and t.id == name for t in n.targets)]
    if len(matches) != 1:
        raise ValueError('unique native clock source entry required')
    call = matches[0]
    if (type(call) is not ast.Call or type(call.func) is not ast.Name or call.func.id != 'Entry'
            or call.keywords or len(call.args) != 4
            or _bytes([ast.literal_eval(arg) for arg in call.args]) != _bytes(expected)):
        raise ValueError('native clock route/cost source differs')
    entry = vars(owner).get(name)
    if (type(entry) is not Entry
            or _bytes([entry.path, entry.api, entry.method, entry.config]) != _bytes(expected)):
        raise ValueError('native clock Entry metadata differs')
    function = entry.unbound_method
    if (type(function) is not FunctionType or function.__globals__ is not ctor.__globals__
            or function.__qualname__ != 'Entry.__init__.<locals>.unbound_method'
            or not any(code is function.__code__ for code in ctor.__code__.co_consts)
            or function.__code__.co_freevars != ('self',) or function.__closure__ is None
            or len(function.__closure__) != 1 or function.__closure__[0].cell_contents is not entry):
        raise ValueError('native clock Entry closure differs')
    actual = inspect.getattr_static(exchange, name, None)
    if type(actual) is Entry:
        if actual is not entry:
            raise ValueError('native clock descriptor receiver differs')
    elif actual is not function:
        # No property/foreign descriptor may execute before its source check.
        raise ValueError('native clock actual alias differs')
    bound = getattr(exchange, name)
    if type(bound) is not MethodType or bound.__self__ is not exchange or bound.__func__ is not function:
        raise ValueError('native clock receiver/actual target differs')
    profiles = {'clock.Entry.__init__': ctor_binding.sha256,
                'clock.Entry.__get__': get_binding.sha256,
                'clock.route': _hash(expected), 'clock.abstract_source': sha256(raw).hexdigest()}
    return profiles, (ctor, descriptor_get, entry, function)


"""Additive family INSIDE existing spot_cash_native_collect, not a new engine.

The existing _CAPS/_READS and transport monitor own all opaque handles. These
private account rows are DATA, never position/entry allocation or final costs.
"""
class DevFuturesPrivateCostAuthority(_Token):pass
class NativeFuturesPrivateCostRead(_Token):pass


@dataclass(frozen=True,slots=True)
class FuturesPrivateCostLimits:
    max_calls:int=16
    max_trade_pages:int=4
    page_limit:int=100
    max_rows:int=500
    max_bytes:int=512*1024
    max_weight_admission_units:int=160
    deadline_seconds:float=90.
    def validate(self):
        for key,high in (('max_calls',64),('max_trade_pages',8),('page_limit',1000),
                ('max_rows',5000),('max_bytes',512*1024),('max_weight_admission_units',512)):
            if type(getattr(self,key))is not int or not 1<=getattr(self,key)<=high:
                raise ValueError('bounded native FUTURES private cost limits required')
        if type(self.deadline_seconds)not in(int,float)or not math.isfinite(self.deadline_seconds)or not 0<self.deadline_seconds<=120:
            raise ValueError('native FUTURES private read deadline required')


_FUTURES_PRIVATE_FALSE=dict(account_truth_verified=False,source_authority_verified=False,
    paid_fee_finality_verified=False,funding_allocation_verified=False,
    historical_coverage_verified=False,receipt_commit_verified=False,
    cash_label_qualified=False,native_training_qualified=False,serving_authorized=False)


def _futures_private_group(*, compiled=None):
    from trading.native_training_qualification import _origin
    specs={
        'source':('trading.original_futures_runtime_capture','inspect_original_futures_private_cost_source'),
        'entry_source':('trading.original_futures_runtime_capture','inspect_original_futures_entry_private_source'),
        'budget':('bot_utils.api_budget','try_consume_api_call'),
        'budget_error':('bot_utils.api_budget','record_api_error'),
        'manager':('contextlib','contextmanager'),
        'clock_codec':('trading.native_finance_receipt_contract','_clock'),
        'limits_validate':(__name__,'FuturesPrivateCostLimits.validate'),
        'tls_classcell_role':('bot_utils.funding_schedule','_bitget_transport_role'),
    }
    for name in ('_bytes','_hash','_text','_digits','_namespace_identity','_receiver','_same_lease',
            '_native_fetch2','_trace_frame','_rpc_trace','_sample','_futures_private_group',
            '_futures_private_bindings','_futures_private_capability','_inspect_futures_private_capability',
            '_futures_private_project','_validate_futures_entry_private_source',
            '_futures_private_decimal','_futures_private_parse','_futures_private_clock_entry',
            '_futures_private_income_row','_futures_funding_child_windows','_futures_funding_confirm_parents',
            '_validate_futures_funding_partitions',
            '_futures_private_session','validate_futures_private_cost_read',
            '_futures_private_compile_sources','_futures_private_compile_fence'):
        specs[name]=(__name__,name)
    functions={};profiles={};compiled={}if compiled is None else compiled
    for key,(module,name)in specs.items():
        function,frozen=_origin(module,name,compiled=compiled)
        if module==__name__:
            actual=globals().get(name)if '.'not in name else inspect.getattr_static(globals().get(name.split('.')[0]),name.split('.')[1],None)
            if actual is not function:raise ValueError('native private collector helper alias changed')
        functions[key]=function;profiles[key]=frozen.sha256
    return functions,profiles


def _futures_private_clock_entry(exchange,compiled,clock_will_be_consumed):
    """No option changes or clock fetch: bind only the actual linear time path."""
    from trading.native_training_qualification import _origin
    from ccxt.base.types import Entry
    options=inspect.getattr_static(exchange,'options',None)
    if type(options)is not dict:raise ValueError('native UM options unavailable')
    time_type=options.get('fetchTime',options.get('defaultType','spot'))
    if type(time_type)is not str or time_type not in('swap','future'):
        raise ValueError('unsupported native UM clock type options')
    if options.get('defaultSubType')not in(None,'linear')or options.get('subType')not in(None,'linear'):
        raise ValueError('unsupported native UM subtype options')
    for source in (options,options.get('time',{})):
        if type(source)is not dict:raise ValueError('native refresh options unsupported')
        for name in ('maxRetriesOnFailure','defaultMaxRetriesOnFailure'):
            if type(source.get(name,0))is not int or source.get(name,0)!=0:
                raise ValueError('unbounded native refresh retries unsupported')
    ctor,ctor_binding=_origin('ccxt.base.types','Entry.__init__',compiled=compiled)
    getter,getter_binding=_origin('ccxt.base.types','Entry.__get__',compiled=compiled)
    module=importlib.import_module('ccxt.abstract.binance');owner=vars(module).get('ImplicitAPI')
    expected={'fapiPrivateGetOrder':('order','fapiPrivate',1),
        'fapiPrivateGetUserTrades':('userTrades','fapiPrivate',5),
        'fapiPrivateGetIncome':('income','fapiPrivate',30),
        'fapiPublicGetTime':('time','fapiPublic',1)}
    if type(owner)is not type or vars(Entry).get('__init__')is not ctor or vars(Entry).get('__get__')is not getter:
        raise ValueError('native UM Entry origin unavailable')
    raw=Path(module.__file__).resolve(strict=True).read_bytes()
    if len(raw)>2*1024*1024:raise ValueError('native UM source byte bound')
    tree=ast.parse(raw);classes=[n for n in tree.body if type(n)is ast.ClassDef and n.name=='ImplicitAPI']
    if len(classes)!=1:raise ValueError('native UM Entry defining class unavailable')
    profiles={'Entry.__init__':ctor_binding.sha256,'Entry.__get__':getter_binding.sha256,
        'abstract.binance.source':sha256(raw).hexdigest()};targets=[]
    for name,(path,api,cost)in expected.items():
        matches=[]
        for node in classes[0].body:
            if type(node)is ast.Assign:
                for target in node.targets:
                    if type(target)is ast.Name and target.id==name:
                        matches.append(node.value)
                        break
        if len(matches)!=1:raise ValueError('unique native UM implicit source entry required')
        call=matches[0];metadata=[path,api,'GET',{'cost':cost}]
        if type(call)is not ast.Call or type(call.func)is not ast.Name or call.func.id!='Entry'or call.keywords or len(call.args)!=4:
            raise ValueError('native UM Entry source expression differs')
        if _bytes([ast.literal_eval(arg)for arg in call.args])!=_bytes(metadata):raise ValueError('native UM route/weight differs')
        entry=vars(owner).get(name);function=None if type(entry)is not Entry else entry.unbound_method
        if (type(entry)is not Entry or _bytes([entry.path,entry.api,entry.method,entry.config])!=_bytes(metadata)
                or type(function)is not FunctionType or function.__globals__ is not ctor.__globals__
                or function.__qualname__!='Entry.__init__.<locals>.unbound_method'
                or not any(code is function.__code__ for code in ctor.__code__.co_consts)
                or function.__code__.co_freevars!=('self',)or function.__closure__ is None
                or len(function.__closure__)!=1 or function.__closure__[0].cell_contents is not entry):
            raise ValueError('native UM Entry closure differs')
        # Private routes are consumed through native request(), not these
        # convenience aliases. Only selfheal actually consumes the clock alias.
        if name=='fapiPublicGetTime'and clock_will_be_consumed:
            actual=inspect.getattr_static(exchange,name,None)
            if actual is not entry and actual is not function:raise ValueError('native UM Entry alias differs')
            bound=getattr(exchange,name)
            if type(bound)is not MethodType or bound.__self__ is not exchange or bound.__func__ is not function:
                raise ValueError('native UM Entry receiver differs')
        profiles[name]=_hash(metadata);targets.append(function)
    return profiles,tuple(targets)


def _futures_private_session(exchange,compiled):
    """Observe the ALREADY installed native transport; never install/clone it."""
    from trading.native_training_qualification import _origin
    import requests.sessions
    policy=importlib.import_module('config.native_tls_policy')
    session=inspect.getattr_static(exchange,'session',None)
    klass=vars(policy).get('_PinnedSession');adapter_class=vars(policy).get('_PinnedAdapter')
    if type(klass)is not type or type(session)is not klass or klass.__bases__!=(requests.sessions.Session,):
        raise ValueError('actual existing pinned native session required')
    hooks=inspect.getattr_static(session,'hooks',None)
    if (getattr(session,'auth',None)is not None or type(hooks)is not dict or set(hooks)!={'response'}
            or type(hooks['response'])is not list or hooks['response']):
        raise ValueError('unqualified native authentication/response hook')
    tls_module=importlib.import_module('bot_utils.funding_schedule')
    tls_role,tls_binding=_origin('bot_utils.funding_schedule','_bitget_transport_role',compiled=compiled)
    if vars(tls_module).get('_bitget_transport_role')is not tls_role:
        raise ValueError('actual fixed native TLS role head alias differs')
    targets=[session,tls_role];profiles={'fixed_native_TLS_role_head':tls_binding.sha256}
    specs={
        'request':('requests.sessions','Session.request'),
        'prepare_request':('requests.sessions','Session.prepare_request'),
        'get_adapter':('requests.sessions','Session.get_adapter'),
        'send':('config.native_tls_policy','_PinnedSession.send'),
        'merge_environment_settings':('config.native_tls_policy','_PinnedSession.merge_environment_settings'),
    }
    for name,role in specs.items():
        if name=='send':function,profile=tls_role(*role,compiled=compiled)
        else:
            function,binding=_origin(*role,compiled=compiled);profile=binding.sha256
        actual=getattr(session,name,None)
        if type(actual)is not MethodType or actual.__self__ is not session or actual.__func__ is not function:
            raise ValueError('native session target/receiver changed')
        targets.append(function);profiles['session.'+name]=profile
    # PinnedSession.send actually calls this exact SUPER descriptor.
    function,binding=_origin('requests.sessions','Session.send',compiled=compiled)
    if vars(requests.sessions.Session).get('send')is not function:raise ValueError('actual native session parent-send changed')
    targets.append(function);profiles['session.super.send']=binding.sha256
    import requests.adapters
    function,binding=_origin('requests.adapters','HTTPAdapter.send',compiled=compiled)
    if vars(requests.adapters.HTTPAdapter).get('send')is not function:raise ValueError('actual native adapter parent-send changed')
    targets.append(function);profiles['adapter.super.send']=binding.sha256
    checker,binding=_origin('config.native_tls_policy','_validate_existing_session',compiled=compiled)
    if vars(policy).get('_validate_existing_session')is not checker:raise ValueError('actual native TLS inspector changed')
    checker(session);targets.append(checker);profiles['session.TLS_validation']=binding.sha256
    adapters=session.adapters
    for key in('http://','https://'):
        adapter=adapters.get(key)
        if type(adapter)is not adapter_class:raise ValueError('already installed native TLS adapter required')
        targets.append(adapter)
        for name in('send','get_connection_with_tls_context','build_connection_pool_key_attributes',
                'cert_verify','proxy_manager_for','_check_actual_pool','_check_pool','_configure_manager'):
            if name in('send','proxy_manager_for','build_connection_pool_key_attributes','get_connection_with_tls_context'):
                function,profile=tls_role('config.native_tls_policy','_PinnedAdapter.'+name,compiled=compiled)
            else:
                function,binding=_origin('config.native_tls_policy','_PinnedAdapter.'+name,compiled=compiled);profile=binding.sha256
            actual=getattr(adapter,name,None)
            if type(actual)is not MethodType or actual.__self__ is not adapter or actual.__func__ is not function:
                raise ValueError('actual native TLS adapter target changed')
            targets.append(function);profiles['adapter.'+name]=profile
        function,binding=_origin('requests.adapters','HTTPAdapter.build_response',compiled=compiled)
        actual=getattr(adapter,'build_response',None)
        if type(actual)is not MethodType or actual.__self__ is not adapter or actual.__func__ is not function:
            raise ValueError('actual native response construction target differs')
        targets.append(function);profiles['adapter.build_response']=binding.sha256
    current,current_binding=_origin('bot_utils.funding_schedule','_bitget_transport_role',compiled=compiled)
    if (current is not tls_role or vars(tls_module).get('_bitget_transport_role')is not tls_role
            or not tls_binding.matches(current)or current_binding.sha256!=tls_binding.sha256):
        raise ValueError('actual fixed native TLS role head changed')
    return profiles,tuple(targets)


def _futures_private_bindings(exchange,*, compiled=None):
    import ccxt
    from trading.native_training_qualification import _origin
    module=sys.modules.get('ccxt.binanceusdm');klass=getattr(ccxt,'binanceusdm',None)
    if ccxt.__version__!=SDK_PIN or type(exchange)is not klass or module is None or vars(module).get('binanceusdm')is not klass:
        raise ValueError('exact pinned native Binance USD-M class required')
    if inspect.getattr_static(exchange,'id',None)!='binanceusdm'or exchange.enableRateLimit is not True:
        raise ValueError('native UM receiver/limiter unavailable')
    group,group_binding=_origin(__name__,'_futures_private_group',compiled=compiled)
    if globals().get('_futures_private_group')is not group:raise ValueError('actual private-cost group head alias differs')
    functions,group_profiles=group(compiled=compiled)
    current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
    if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    profiles=dict(group_profiles);compiled={}if compiled is None else compiled;targets=[];native_roles={}
    fixed_module=importlib.import_module('bot_utils.funding_schedule')
    fixed_role,fixed_binding=_origin('bot_utils.funding_schedule','_bitget_transport_role',compiled=compiled)
    if (vars(fixed_module).get('_bitget_transport_role')is not fixed_role
            or functions['tls_classcell_role']is not fixed_role or group_profiles['tls_classcell_role']!=fixed_binding.sha256):
        raise ValueError('actual native classcell role head alias differs')
    targets.append(fixed_role);profiles['native.classcell_role_head']=fixed_binding.sha256
    description,description_profile=fixed_role('ccxt.binanceusdm','binanceusdm.describe',compiled=compiled)
    if vars(klass).get('describe')is not description:raise ValueError('native UM class descriptor differs')
    targets.append(description);profiles['native.describe']=description_profile
    # Bind the actual complete describe super-chain, preserving CCXT's TWO
    # genuine bases at each SDK class. No describe function is called here.
    parent_module=sys.modules.get('ccxt.binance');parent_class=None if parent_module is None else vars(parent_module).get('binance')
    parent_description,parent_profile=fixed_role('ccxt.binance','binance.describe',compiled=compiled)
    if type(parent_class)is not type or vars(parent_class).get('describe')is not parent_description:
        raise ValueError('native UM parent class descriptor differs')
    targets.append(parent_description);profiles['native.describe.super.binance']=parent_profile
    base_module=sys.modules.get('ccxt.base.exchange');base_class=None if base_module is None else vars(base_module).get('Exchange')
    base_description,base_binding=_origin('ccxt.base.exchange','Exchange.describe',compiled=compiled)
    if type(base_class)is not type or vars(base_class).get('describe')is not base_description:
        raise ValueError('native UM base class descriptor differs')
    targets.append(base_description);profiles['native.describe.super.Exchange']=base_binding.sha256
    shared=('fetch2','fetch','throttle','parse_json','on_json_response','on_rest_response',
        'handle_option_and_params','handle_option','load_time_difference','handle_market_type_and_params','handle_sub_type_and_params')
    paths={name:('ccxt.base.exchange','Exchange.'+name)for name in shared}
    paths.update({name:('ccxt.binance','binance.'+name)for name in
        ('sign','handle_errors','fetch_time','request','calculate_rate_limiter_cost','is_linear','is_inverse')})
    selfheal=False
    for name,role in paths.items():
        function,frozen=_origin(*role,compiled=compiled);native_roles[name]=function
        if name=='fetch2':
            actual,more,selfheal=functions['_native_fetch2'](exchange,function,compiled)
            profiles.update(more);targets.append(actual.__func__ if type(actual)is MethodType else actual)
        else:
            actual=getattr(exchange,name,None)
            if type(actual)is not MethodType or actual.__self__ is not exchange or actual.__func__ is not function:
                raise ValueError('actual native UM SDK target differs')
            targets.append(function)
        profiles['native.'+name]=frozen.sha256
    entry_profiles,entry_targets=functions['_futures_private_clock_entry'](exchange,compiled,selfheal)
    profiles.update(entry_profiles);targets.extend(entry_targets)
    session_profiles,session_targets=functions['_futures_private_session'](exchange,compiled)
    profiles.update(session_profiles);targets.extend(session_targets)
    native_roles.update({'collector._trace_frame':functions['_trace_frame'],'contextmanager':functions['manager']})
    for name in (__name__,'config.exchange_config','bot_utils.thread_exchange','config.native_tls_policy','requests.sessions'):
        loaded=sys.modules.get(name)
        if loaded is not None:
            raw=Path(loaded.__file__).resolve(strict=True).read_bytes()
            if len(raw)>2*1024*1024:raise ValueError('native UM wholefile source bound')
            profiles['whole_source.'+name]=sha256(raw).hexdigest()
    current_fixed,current_fixed_binding=_origin('bot_utils.funding_schedule','_bitget_transport_role',compiled=compiled)
    if (current_fixed is not fixed_role or vars(fixed_module).get('_bitget_transport_role')is not fixed_role
            or not fixed_binding.matches(current_fixed)or current_fixed_binding.sha256!=fixed_binding.sha256):
        raise ValueError('actual native classcell role head changed')
    current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
    if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    return functions,profiles,tuple(targets),native_roles,selfheal


def authorize_dev_futures_private_cost_collect(host,*,source_observation,commit_observation,
        connection,journal_capability,fixture_root):
    """Same existing registry; wire scopes/reports cannot mint this authority."""
    if connection.in_transaction:raise ValueError('private RPC never borrows original SQL transaction')
    from trading.native_training_qualification import _origin
    compiled=None  # Private source-DATA lifetime; never a public authority option.
    boundary_owned=True
    if boundary_owned:
        compile_sources,compile_binding=_origin(__name__,'_futures_private_compile_sources')
        compile_fence,fence_binding=_origin(__name__,'_futures_private_compile_fence')
        if (globals().get('_futures_private_compile_sources')is not compile_sources
                or globals().get('_futures_private_compile_fence')is not compile_fence):
            raise ValueError('actual private compilation helper aliases required')
        compiled,boundary_snapshots=compile_sources()
    boundary_primary=None
    try:
        group,group_binding=_origin(__name__,'_futures_private_group',compiled=compiled)
        if globals().get('_futures_private_group')is not group:raise ValueError('actual private-cost group head alias differs')
        functions,group_profiles=group(compiled=compiled)
        current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
        if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
            raise ValueError('actual private-cost group head changed')
        source=functions['source'](source_observation,commit_observation,host=host,
            connection=connection,journal_capability=journal_capability,compiled=compiled).to_native()
        root,namespace=functions['_namespace_identity'](fixture_root)
        workspace=Path(__file__).resolve().parents[1]
        if root==workspace or workspace in root.parents:raise ValueError('explicit isolated DEV namespace required')
        public=host.ex;receiver,lease,router=functions['_receiver'](public,compiled=compiled)
        functions,profiles,targets,native_roles,selfheal=functions['_futures_private_bindings'](receiver,compiled=compiled)
        profiles.update(router)
        if len(_CAPS)>=128:raise ValueError('existing native capability registry bounded')
        cap=DevFuturesPrivateCostAuthority(_SEAL)
        _CAPS[cap]=dict(pid=os.getpid(),thread=threading.get_ident(),host=host,public=public,
            connection=connection,journal_capability=journal_capability,source=source,
            source_observation=source_observation,commit_observation=commit_observation,
            root=str(root),namespace=namespace,lease=lease,profiles=profiles,targets=targets,
            native_roles=native_roles,selfheal=selfheal)
        functions['_futures_private_capability'](cap,compiled=compiled)
        current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
        if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
            raise ValueError('actual private-cost group head changed')
        return cap
    except BaseException as boundary_error:
        boundary_primary=boundary_error
        raise
    finally:
        if boundary_owned:
            try:
                for boundary_name,boundary_function,boundary_binding in(
                        ('_futures_private_compile_sources',compile_sources,compile_binding),
                        ('_futures_private_compile_fence',compile_fence,fence_binding)):
                    current,_=_origin(__name__,boundary_name,compiled=compiled)
                    if current is not boundary_function or globals().get(boundary_name)is not current or not boundary_binding.matches(current):
                        raise ValueError('actual local compilation helper/source changed')
                compile_fence(compiled,boundary_snapshots)
            except BaseException as boundary_cleanup:
                if boundary_primary is None:raise
                BaseException.add_note(boundary_primary,'Private source boundary cleanup: '+type(boundary_cleanup).__name__)
            finally:
                compiled.clear();boundary_snapshots.clear()


def authorize_dev_futures_entry_private_collect(host,*,entry_observation,leg_index,
        connection,journal_capability,fixture_root):
    """Same existing registry; wire scopes/reports cannot mint this authority."""
    if connection.in_transaction:raise ValueError('private RPC never borrows original SQL transaction')
    from trading.native_training_qualification import _origin
    compiled=None  # Private source-DATA lifetime; never a public authority option.
    boundary_owned=True
    if boundary_owned:
        compile_sources,compile_binding=_origin(__name__,'_futures_private_compile_sources')
        compile_fence,fence_binding=_origin(__name__,'_futures_private_compile_fence')
        if (globals().get('_futures_private_compile_sources')is not compile_sources
                or globals().get('_futures_private_compile_fence')is not compile_fence):
            raise ValueError('actual private compilation helper aliases required')
        compiled,boundary_snapshots=compile_sources()
    boundary_primary=None
    try:
        group,group_binding=_origin(__name__,'_futures_private_group',compiled=compiled)
        if globals().get('_futures_private_group')is not group:raise ValueError('actual private-cost group head alias differs')
        functions,group_profiles=group(compiled=compiled)
        current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
        if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
            raise ValueError('actual private-cost group head changed')
        source=functions['entry_source'](entry_observation,host=host,leg_index=leg_index,
            connection=connection,journal_capability=journal_capability,compiled=compiled).to_native()
        root,namespace=functions['_namespace_identity'](fixture_root)
        workspace=Path(__file__).resolve().parents[1]
        if root==workspace or workspace in root.parents:raise ValueError('explicit isolated DEV namespace required')
        public=host.ex;receiver,lease,router=functions['_receiver'](public,compiled=compiled)
        functions,profiles,targets,native_roles,selfheal=functions['_futures_private_bindings'](receiver,compiled=compiled)
        profiles.update(router)
        if len(_CAPS)>=128:raise ValueError('existing native capability registry bounded')
        cap=DevFuturesPrivateCostAuthority(_SEAL)
        _CAPS[cap]=dict(pid=os.getpid(),thread=threading.get_ident(),host=host,public=public,
            connection=connection,journal_capability=journal_capability,source=source,
            source_observation=entry_observation,commit_observation=None,entry_leg_index=leg_index,
            root=str(root),namespace=namespace,lease=lease,profiles=profiles,targets=targets,
            native_roles=native_roles,selfheal=selfheal)
        functions['_futures_private_capability'](cap,compiled=compiled)
        current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
        if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
            raise ValueError('actual private-cost group head changed')
        return cap
    except BaseException as boundary_error:
        boundary_primary=boundary_error
        raise
    finally:
        if boundary_owned:
            try:
                for boundary_name,boundary_function,boundary_binding in(
                        ('_futures_private_compile_sources',compile_sources,compile_binding),
                        ('_futures_private_compile_fence',compile_fence,fence_binding)):
                    current,_=_origin(__name__,boundary_name,compiled=compiled)
                    if current is not boundary_function or globals().get(boundary_name)is not current or not boundary_binding.matches(current):
                        raise ValueError('actual local compilation helper/source changed')
                compile_fence(compiled,boundary_snapshots)
            except BaseException as boundary_cleanup:
                if boundary_primary is None:raise
                BaseException.add_note(boundary_primary,'Private source boundary cleanup: '+type(boundary_cleanup).__name__)
            finally:
                compiled.clear();boundary_snapshots.clear()


def _futures_private_capability(cap,*, compiled=None):
    """RPC gate: no private request borrows a caller's financial snapshot."""
    if type(cap)is not DevFuturesPrivateCostAuthority or cap not in _CAPS:raise ValueError('genuine registered UM private authority required')
    saved=_CAPS[cap]
    if saved['connection'].in_transaction:raise ValueError('private RPC never borrows original SQL transaction')
    from trading.native_training_qualification import _origin
    boundary_owned=compiled is None
    if boundary_owned:
        compile_sources,compile_binding=_origin(__name__,'_futures_private_compile_sources')
        compile_fence,fence_binding=_origin(__name__,'_futures_private_compile_fence')
        if (globals().get('_futures_private_compile_sources')is not compile_sources
                or globals().get('_futures_private_compile_fence')is not compile_fence):
            raise ValueError('actual private compilation helper aliases required')
        compiled,boundary_snapshots=compile_sources()
    boundary_primary=None
    try:
        inspector,binding=_origin(__name__,'_inspect_futures_private_capability',compiled=compiled)
        if globals().get('_inspect_futures_private_capability')is not inspector:
            raise ValueError('actual private capability inspector alias differs')
        result=inspector(cap,compiled=compiled)
        current,_=_origin(__name__,'_inspect_futures_private_capability',compiled=compiled)
        if (current is not inspector or globals().get('_inspect_futures_private_capability')is not inspector
                or not binding.matches(current)):
            raise ValueError('actual private capability inspector changed')
        if saved['connection'].in_transaction:raise ValueError('private RPC never borrows original SQL transaction')
        return result
    except BaseException as boundary_error:
        boundary_primary=boundary_error
        raise
    finally:
        if boundary_owned:
            try:
                for boundary_name,boundary_function,boundary_binding in(
                        ('_futures_private_compile_sources',compile_sources,compile_binding),
                        ('_futures_private_compile_fence',compile_fence,fence_binding)):
                    current,_=_origin(__name__,boundary_name,compiled=compiled)
                    if current is not boundary_function or globals().get(boundary_name)is not current or not boundary_binding.matches(current):
                        raise ValueError('actual local compilation helper/source changed')
                compile_fence(compiled,boundary_snapshots)
            except BaseException as boundary_cleanup:
                if boundary_primary is None:raise
                BaseException.add_note(boundary_primary,'Private source boundary cleanup: '+type(boundary_cleanup).__name__)
            finally:
                compiled.clear();boundary_snapshots.clear()


def _inspect_futures_private_capability(cap,*, compiled=None):
    """State/origin inspection only; never authorizes or performs an RPC."""
    if type(cap)is not DevFuturesPrivateCostAuthority or cap not in _CAPS:raise ValueError('genuine registered UM private authority required')
    saved=_CAPS[cap]
    from trading.native_training_qualification import _origin
    boundary_owned=compiled is None
    if boundary_owned:
        compile_sources,compile_binding=_origin(__name__,'_futures_private_compile_sources')
        compile_fence,fence_binding=_origin(__name__,'_futures_private_compile_fence')
        if (globals().get('_futures_private_compile_sources')is not compile_sources
                or globals().get('_futures_private_compile_fence')is not compile_fence):
            raise ValueError('actual private compilation helper aliases required')
        compiled,boundary_snapshots=compile_sources()
    boundary_primary=None
    try:
        group,group_binding=_origin(__name__,'_futures_private_group',compiled=compiled)
        if globals().get('_futures_private_group')is not group:raise ValueError('actual private-cost group head alias differs')
        functions,group_profiles=group(compiled=compiled)
        current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
        if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
            raise ValueError('actual private-cost group head changed')
        if (saved['pid'],saved['thread'])!=(os.getpid(),threading.get_ident()):
            raise ValueError('native private actor differs')
        if functions['_namespace_identity'](saved['root'])[1]!=saved['namespace']or saved['host'].ex is not saved['public']:
            raise ValueError('native private namespace/host differs')
        if saved['source']['kind']=='original_futures_entry_private_source_binding_v1':
            current_source=functions['entry_source'](saved['source_observation'],host=saved['host'],
                connection=saved['connection'],journal_capability=saved['journal_capability'],
                leg_index=saved['entry_leg_index'],compiled=compiled).to_native()
        else:
            current_source=functions['source'](saved['source_observation'],saved['commit_observation'],host=saved['host'],
                connection=saved['connection'],journal_capability=saved['journal_capability'],compiled=compiled).to_native()
        if _bytes(current_source)!=_bytes(saved['source']):raise ValueError('original native UM source changed')
        receiver,lease,router=functions['_receiver'](saved['public'],compiled=compiled)
        functions,profiles,targets,roles,selfheal=functions['_futures_private_bindings'](receiver,compiled=compiled);profiles.update(router)
        if (not functions['_same_lease'](lease,saved['lease'])or profiles!=saved['profiles']or selfheal is not saved['selfheal']
                or len(targets)!=len(saved['targets'])or any(a is not b for a,b in zip(targets,saved['targets']))):
            raise ValueError('native UM target/clone/source generation differs')
        current_group,_=_origin(__name__,'_futures_private_group',compiled=compiled)
        if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
            raise ValueError('actual private-cost group head changed')
        return saved,receiver,functions,roles
    except BaseException as boundary_error:
        boundary_primary=boundary_error
        raise
    finally:
        if boundary_owned:
            try:
                for boundary_name,boundary_function,boundary_binding in(
                        ('_futures_private_compile_sources',compile_sources,compile_binding),
                        ('_futures_private_compile_fence',compile_fence,fence_binding)):
                    current,_=_origin(__name__,boundary_name,compiled=compiled)
                    if current is not boundary_function or globals().get(boundary_name)is not current or not boundary_binding.matches(current):
                        raise ValueError('actual local compilation helper/source changed')
                compile_fence(compiled,boundary_snapshots)
            except BaseException as boundary_cleanup:
                if boundary_primary is None:raise
                BaseException.add_note(boundary_primary,'Private source boundary cleanup: '+type(boundary_cleanup).__name__)
            finally:
                compiled.clear();boundary_snapshots.clear()


def _futures_private_project(value,kind):
    """Closed FINANCIAL scalar fields only, original scalar representations."""
    fields={
        'order':{'symbol','orderId','clientOrderId','side','positionSide','status','type','origType','timeInForce',
            'price','avgPrice','origQty','executedQty','cumQty','cumQuote','stopPrice','activatePrice','priceRate',
            'time','updateTime','goodTillDate','reduceOnly','closePosition','priceProtect','workingType',
            'priceMatch','selfTradePreventionMode'},
        'userTrades':{'symbol','id','orderId','side','positionSide','price','qty','quoteQty','commission',
            'commissionAsset','realizedPnl','time','buyer','maker'},
        'income':{'symbol','incomeType','income','asset','time','tranId','tradeId'},
    }[kind]
    items=[value]if kind=='order'else value
    if type(items)is not list or len(items)>1000:raise ValueError('bounded native UM response array required')
    rows=[];redacted=False;extra=False
    for item in items:
        if type(item)is not dict or len(item)>64:raise ValueError('bounded native UM response row required')
        clean={};ignored=set()
        if kind=='income'and 'info'in item:
            # Official IncomeResponse metadata only; never persist/hash its
            # content or grant allocation/finality from it. Oversize/malformed
            # metadata remains unqualified without retaining its payload.
            ignored.add('info')
            if type(item['info'])is not str or len(item['info'])>2048:redacted=True
        extra=extra or bool(set(item)-fields-ignored)
        integer_fields={'orderId','id','tranId','time','updateTime','goodTillDate'}
        decimal_fields={'price','avgPrice','origQty','executedQty','cumQty','cumQuote','stopPrice','activatePrice',
            'priceRate','qty','quoteQty','commission','realizedPnl','income'}
        boolean_fields={'buyer','maker','reduceOnly','closePosition','priceProtect'}
        for key in fields&set(item):
            leaf=item[key]
            valid=leaf is None
            if key in integer_fields:
                valid=valid or(type(leaf)is int and 0<=leaf<2**63)or(type(leaf)is str and len(leaf)<=19
                    and re.fullmatch(r'(?:0|[1-9][0-9]*)',leaf,flags=re.ASCII)is not None and int(leaf)<2**63)
            elif key in decimal_fields:
                valid=valid or(type(leaf)is str and len(leaf)<=160
                    and re.fullmatch(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?',leaf,flags=re.ASCII)is not None)
            elif key in boolean_fields:valid=valid or type(leaf)is bool
            elif key=='clientOrderId':
                valid=valid or(type(leaf)is str and re.fullmatch(r'[A-Za-z0-9._-]{1,64}',leaf,flags=re.ASCII)is not None)
            elif key=='tradeId':
                valid=valid or(type(leaf)is int and 0<=leaf<2**63)or(type(leaf)is str and
                    (leaf==''or(len(leaf)<=19 and re.fullmatch(r'(?:0|[1-9][0-9]*)',leaf,flags=re.ASCII)is not None and int(leaf)<2**63)))
            else:valid=valid or(type(leaf)is str and re.fullmatch(r'[A-Z0-9_]{1,80}',leaf,flags=re.ASCII)is not None)
            if type(leaf)is dict and set(leaf)=={'unsupported_native_type'}and leaf['unsupported_native_type']in('object','array','other'):
                redacted=True;clean[key]=dict(leaf)
            elif valid:clean[key]=leaf
            else:
                redacted=True;clean[key]={'unsupported_native_type':
                    'object'if type(leaf)is dict else'array'if type(leaf)in(list,tuple)else'other'}
        rows.append(clean)
    return (rows[0]if kind=='order'and len(rows)==1 else rows),redacted,extra


def _futures_private_decimal(value):
    from decimal import Decimal
    if type(value)is not str or len(value)>160 or re.fullmatch(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?',value,flags=re.ASCII)is None:
        raise ValueError('original bounded native decimal string required')
    return Decimal(value)


def _futures_private_income_row(item, symbol):
    if item.get('incomeType') != 'FUNDING_FEE' or item.get('symbol') != symbol:
        raise ValueError('explicit funding-type/native-symbol scope differs')
    key = _digits(item.get('tranId'))
    _futures_private_decimal(item.get('income'))
    _text(item.get('asset'), 32)
    stamp = int(_digits(item.get('time')))
    if stamp <= 0:
        raise ValueError('positive actual native income time required')
    return key, stamp


def _futures_private_parse(source,order_before,order_after,trade_pages,income_page):
    """Internal identity/reconciliation only; NEVER allocation/finality/label."""
    from decimal import Decimal,localcontext
    reasons=[];fills=[];funding=[];seen={};income_seen={}
    target=source['original_target'];order_id=target['order_id'];symbol=target['native_symbol']
    for order in (order_before,order_after):
        if type(order)is not dict or _digits(order.get('orderId'))!=order_id or order.get('symbol')!=symbol:
            raise ValueError('native UM order target differs')
        if order.get('status')not in('FILLED','CANCELED','EXPIRED','EXPIRED_IN_MATCH','REJECTED'):
            reasons.append('original_order_terminal_state_unconfirmed')
        if order.get('side')!=target['side']:reasons.append('original_order_direction_mismatch')
    if _bytes(order_before)!=_bytes(order_after):reasons.append('native_terminal_order_changed')
    with localcontext()as arithmetic:
        arithmetic.prec=512;quantity=Decimal(0)
        for page in trade_pages:
            for item in page['items']:
                key=_digits(item.get('id'))
                if item.get('symbol')!=symbol or _digits(item.get('orderId'))!=order_id:
                    raise ValueError('order-bound private fill differs')
                if key in seen:
                    if _bytes(item)!=seen[key]:raise ValueError('native trade identity conflicts')
                    continue
                seen[key]=_bytes(item)
                amount=_futures_private_decimal(item.get('qty'))
                if amount<=0:raise ValueError('positive native fill quantity required')
                quantity+=amount
                for field in ('price','quoteQty','commission','realizedPnl'):_futures_private_decimal(item.get(field))
                _text(item.get('commissionAsset'),32)
                if item.get('side')!=target['side']:raise ValueError('native fill side differs')
                if item.get('positionSide')not in('BOTH',source['direction']):reasons.append('native_position_side_differs')
                if int(_digits(item.get('time')))<=0:raise ValueError('positive actual native fill time required')
                fills.append(item)
        zero_entry=(source['kind']=='original_futures_entry_private_source_binding_v1'and source['contracts']==0)
        if not fills and not zero_entry:reasons.append('no_native_order_bound_fills')
        executed=_futures_private_decimal(order_after.get('executedQty'))
        if quantity!=executed:reasons.append('native_order_vs_fill_quantity_incomplete')
        # This first profile explicitly requires actually observed native CS1.
        if source['contract_size']!=1 or float(quantity)!=source['contracts']:
            reasons.append('native_quantity_vs_original_fragment_unqualified')
    for item in income_page or():
        key,_stamp=_futures_private_income_row(item,symbol)
        if key in income_seen:
            if income_seen[key]!=_bytes(item):raise ValueError('native income identity conflicts')
            continue
        income_seen[key]=_bytes(item)
        funding.append(item)
    return dict(data_status='internally_reconciled'if not reasons else'unavailable',reason_codes=sorted(set(reasons)),
        order_bound_fills=fills,signed_funding_account_rows=funding,
        commission_settlement_finality='unknown',funding_entry_allocation='unknown',
        funding_history_completeness='unknown',funding_paid_for_entry=None,
        private_fee_policy='native_signed_commission_by_original_currency_unallocated_v1',
        cash_label_qualified=False,native_training_qualified=False,serving_authorized=False)


def _futures_funding_child_windows(rows, symbol, lo, hi, limit):
    if len(rows) > limit:
        raise _Incomplete('native_funding_response_over_limit')
    seen = {}
    for item in rows:
        try:
            key, stamp = _futures_private_income_row(item, symbol)
        except (TypeError, ValueError) as error:
            raise _Incomplete('native_funding_partition_row_unqualified') from error
        encoded = _bytes(item)
        if seen.setdefault(key, encoded) != encoded:
            raise _Incomplete('native_funding_partition_row_unqualified')
        if not lo <= stamp <= hi:
            raise _Incomplete('native_funding_row_outside_requested_window')
    if len(rows) < limit:
        return ()
    if lo == hi:
        raise _Incomplete('native_funding_page_saturated')
    middle = (lo + hi) // 2
    return ((lo, middle), (middle + 1, hi))


def _futures_funding_confirm_parents(parents, leaves):
    leaf_rows = {_hash(row) for row in leaves}
    if any(_hash(row) not in leaf_rows for parent in parents for row in parent):
        raise _Incomplete('native_funding_parent_rows_unconfirmed')


def collect_futures_private_cost_read(authority,*,limits=None,funding_window=None, absolute_deadline_monotonic_ns=None):
    """Additional explicitly authorized reads; no financial order/SQL mutation."""
    budget_start=time.monotonic_ns()  # Budget only: includes every PRE check, never read evidence.
    from trading.native_training_qualification import _origin
    group,group_binding=_origin(__name__,'_futures_private_group')
    if globals().get('_futures_private_group')is not group:raise ValueError('actual private-cost group head alias differs')
    functions,group_profiles=group()
    current_group,_=_origin(__name__,'_futures_private_group')
    if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    saved,exchange,functions,roles=functions['_futures_private_capability'](authority)
    limits=FuturesPrivateCostLimits()if limits is None else limits
    if type(limits)is not FuturesPrivateCostLimits:raise TypeError('native UM private limits required')
    if getattr(type(limits),'validate',None)is not functions['limits_validate']:raise ValueError('actual native limit-validator descriptor differs')
    functions['limits_validate'](limits);source=saved['source'];target=source['original_target']
    entry_source=source['kind']=='original_futures_entry_private_source_binding_v1'
    if entry_source and funding_window is not None:raise ValueError('Entry commission reads never allocate or request account funding')
    if funding_window is not None:
        if (type(funding_window)is not tuple or len(funding_window)!=2
                or any(type(v)is not int or not 0<v<2**63 for v in funding_window)
                or not funding_window[0]<=funding_window[1]or funding_window[1]-funding_window[0]>7*86400000):
            raise ValueError('explicit bounded funding request window required')
    start=time.monotonic_ns();before=functions['_sample']()  # Genuine native-read span begins here.
    deadline=budget_start+int(limits.deadline_seconds*1000000000)
    if absolute_deadline_monotonic_ns is not None:
        if type(absolute_deadline_monotonic_ns)is not int or absolute_deadline_monotonic_ns<=0:
            raise ValueError('positive original absolute private deadline required')
        deadline=min(deadline,absolute_deadline_monotonic_ns)
    if entry_source:deadline=min(deadline,source['original_operation_deadline_monotonic_ns'])
    observations=[];pages=[];income=None;funding_pages=None;order_before=order_after=None;reasons=[]
    calls=byte_count=row_count=reserved_weight=actual_calls=0;meters=[];current_reservation=None
    def request(kind,params):
        nonlocal calls,byte_count,row_count,reserved_weight,actual_calls,current_reservation
        current,receiver,fns,native=functions['_futures_private_capability'](authority)
        if current is not saved or receiver is not exchange:raise _Incomplete('native_um_receiver_changed')
        weight={'order':1,'userTrades':5,'income':30}[kind];capacity=4 if saved['selfheal']else 1
        def admit():
            rest=(deadline-time.monotonic_ns())/1000000;timeout=exchange.timeout;rate=exchange.rateLimit
            if (actual_calls+capacity>limits.max_calls or reserved_weight+capacity*weight>limits.max_weight_admission_units
                    or type(timeout)not in(int,float)or not math.isfinite(timeout)or timeout<=0
                    or type(rate)not in(int,float)or not math.isfinite(rate)or rate<0
                    or capacity*(timeout+rate*max(1,weight))>rest):raise _Incomplete('native_um_call_weight_or_deadline_budget')
        admit();endpoint={'order':'futures_private_cost_order','userTrades':'futures_private_cost_fills','income':'futures_private_cost_funding'}[kind]
        reservation=fns['budget'](endpoint=endpoint,critical=False,return_reservation=True)
        from bot_utils.api_budget import ApiCallReservation
        if type(reservation)is not ApiCallReservation or reservation.allowed is not True:raise _Incomplete('native_um_api_call_budget_unavailable')
        current_reservation=(endpoint,reservation);reserved_weight+=capacity*weight
        clock_before=fns['_sample']();first=time.monotonic_ns()
        # Gate/sample can wait; the consumed conservative admission is not refunded.
        rest=(deadline-first)/1000000;timeout=exchange.timeout;rate=exchange.rateLimit
        if type(timeout)not in(int,float)or type(rate)not in(int,float)or not math.isfinite(timeout)or not math.isfinite(rate)or timeout<=0 or rate<0 or capacity*(timeout+rate*max(1,weight))>rest:
            raise _Incomplete('native_um_deadline_after_gate_or_sample')
        _,receiver,_,native=functions['_futures_private_capability'](authority)
        if receiver is not exchange:raise _Incomplete('native_um_receiver_after_gate')
        controls=dict(params,maxRetriesOnFailure=0);meter=None
        try:
            with native['contextmanager'](fns['_rpc_trace'])(exchange,kind,'fapiPrivate',controls,native)as meter:
                rest=(deadline-time.monotonic_ns())/1000000
                if capacity*(exchange.timeout+exchange.rateLimit*max(1,weight))>rest:raise _Incomplete('native_um_deadline_after_monitor')
                calls+=1;raw=exchange.request(kind,'fapiPrivate','GET',controls,config={'cost':weight})
        finally:
            if meter is not None:
                actual_calls+=meter['fetch_starts'];byte_count+=meter['response_bytes']
                meters.append({key:value for key,value in meter.items()if key!='enabled'})
        clock_after=fns['_sample']();last=time.monotonic_ns()
        functions['_futures_private_capability'](authority)
        if (meter is None or meter['failed']or not 1<=meter['fetch2_starts']<=capacity
                or meter['fetch2_starts']!=meter['fetch_starts']or meter['fetch_starts']!=meter['fetch_returns']
                or meter['fetch2_starts']!=meter['fetch2_returns']):
            raise _Incomplete('native_um_rpc_or_body_coverage_unconfirmed')
        clean,redacted,extra=fns['_futures_private_project'](raw,kind)
        row_count+=1 if kind=='order'else len(clean)
        if row_count>limits.max_rows or byte_count>limits.max_bytes or actual_calls>limits.max_calls:raise _Incomplete('native_um_response_resource_budget')
        observations.append(dict(path=kind,api='fapiPrivate',method='GET',request=dict(params),SDK_weight=weight,
            api_call_budget_reserved=True,monotonic_before_ns=first,monotonic_after_ns=last,
            capture_before=clock_before,capture_after=clock_after,sanitized_response_sha256=_hash(clean)))
        if redacted:reasons.append('unsupported_native_values_redacted')
        if extra:reasons.append('unlisted_native_fields_not_qualified')
        if last>deadline:raise _Incomplete('native_um_completion_after_deadline')
        return clean
    try:
        if source['scope']['mode']!='LIVE':raise _Incomplete('SIM_has_no_private_paid_cost_RPC')
        params={'symbol':target['native_symbol'],'orderId':target['order_id']}
        order_before=request('order',params)
        cursor='0'
        for _ in range(limits.max_trade_pages):
            query=dict(params,fromId=cursor,limit=limits.page_limit)
            items=request('userTrades',query);pages.append(dict(request=query,items=items))
            if len(items)<limits.page_limit:break
            ids=[int(_digits(item.get('id')))for item in items]
            if not ids or ids!=sorted(set(ids))or min(ids)<int(cursor)or max(ids)>=2**63-1:
                raise _Incomplete('native_um_trade_paging_nonadvancing')
            cursor=str(max(ids)+1)
        else:reasons.append('native_um_trade_page_budget_exhausted')
        if entry_source:pass  # Account funding is outside this Entry-commission subject.
        elif funding_window is None:reasons.append('native_funding_request_window_unspecified')
        else:
            def read_income(lo, hi):
                return request('income', dict(symbol=target['native_symbol'], incomeType='FUNDING_FEE',
                                              startTime=lo, endTime=hi, limit=limits.page_limit))

            income = read_income(*funding_window)
            if len(income) == limits.page_limit and funding_window[0] < funding_window[1]:
                try:
                    children = functions['_futures_funding_child_windows'](
                        income, target['native_symbol'], *funding_window, limits.page_limit)
                except _Incomplete:
                    children = ()  # Preserve v1 diagnostics for a malformed root page.
            else:
                children = ()
            if children:
                # A full page may have omitted rows at either endpoint. Split
                # inclusive windows without using response order as a cursor.
                funding_pages = [income]
                parents = [income]
                pending = list(reversed(children))
                leaves = []
                income = None
                while pending:
                    lo, hi = pending.pop()
                    page = read_income(lo, hi)
                    funding_pages.append(page)
                    children = functions['_futures_funding_child_windows'](
                        page, target['native_symbol'], lo, hi, limits.page_limit)
                    if children:
                        parents.append(page)
                        pending.extend(reversed(children))
                    else:
                        leaves.extend(page)
                functions['_futures_funding_confirm_parents'](parents, leaves)
                income = leaves
            else:
                if len(income)>=limits.page_limit:reasons.append('native_funding_page_saturated')
                for item in income:
                    stamp=int(_digits(item.get('time')))
                    if not funding_window[0]<=stamp<=funding_window[1]:reasons.append('native_funding_row_outside_requested_window')
        order_after=request('order',params)
    except _Incomplete as error:reasons.append(str(error))
    except Exception:
        reasons.append('native_um_private_read_error')
        if current_reservation is not None:
            try:functions['budget_error'](*current_reservation)
            except Exception:reasons.append('native_um_error_reservation_update_unconfirmed')
    # Controls are deliberately NOT converted to successful/incomplete returns.
    # The original order/SQL has already completed; no uncertain RPC is retried.
    parsed=None
    if order_before is not None and order_after is not None:
        try:parsed=functions['_futures_private_parse'](source,order_before,order_after,pages,income)
        except Exception:reasons.append('native_um_private_projection_unavailable')
    if parsed is None or parsed['data_status']!='internally_reconciled':reasons.append('native_um_order_fills_unready')
    functions['_futures_private_capability'](authority);after=functions['_sample']()
    if time.monotonic_ns()>deadline:reasons.append('native_um_finalization_after_deadline')
    version = 1 if funding_pages is None else 2
    facts=dict(kind=f'dev_futures_private_cost_native_read_v{version}',schema_version=version,
        state='observed'if not reasons else'incomplete',
        profile_id='binance_usdm_entry_order_fills_read_v1'if entry_source else'binance_usdm_order_fills_funding_read_v1',
        scope=source['scope'],source_binding=source,native_sdk_loaded_sha256s=saved['profiles'],
        observations=observations,order_before=order_before,order_after=order_after,trade_pages=pages,signed_funding_account_rows=income,
        requested_funding_window=None if funding_window is None else list(funding_window),
        parsed_data=parsed,reason_codes=sorted(set(reasons)),
        observed_interval=dict(monotonic_before_ns=start,monotonic_after_ns=time.monotonic_ns(),clock_before=before,clock_after=after),
        resources=dict(logical_calls=calls,actual_native_sdk_fetch_starts=actual_calls,
            conservative_weight_admission_units=reserved_weight,weight_unit='pinned_SDK_request_weight_admission_not_server_charge',
            projected_rows=row_count,observed_parsed_response_bytes=byte_count,native_rpc_observations=meters,
            physical_HTTP_hops_verified=False,complete_wire_bytes_verified=False,cluster_IP_weight_verified=False),
        verification_flags=dict(_FUTURES_PRIVATE_FALSE))
    if funding_pages is not None:
        facts['funding_pages'] = funding_pages
    functions['validate_futures_private_cost_read'](facts)
    raw=_bytes(facts)
    if len(raw)>1536*1024:raise ValueError('native UM read facts exceed durable receipt allowance')
    if len(_READS)>=512:raise ValueError('existing native read registry bounded')
    current_group,_=_origin(__name__,'_futures_private_group')
    if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    handle=NativeFuturesPrivateCostRead(_SEAL);_READS[handle]=(os.getpid(),threading.get_ident(),raw)
    return handle


def inspect_futures_private_cost_read(handle):
    if type(handle)is not NativeFuturesPrivateCostRead or handle not in _READS:raise ValueError('registered native UM read required')
    pid,thread,raw=_READS[handle]
    if (pid,thread)!=(os.getpid(),threading.get_ident()):raise ValueError('native UM read belongs to another actor')
    return SpotCashReadFacts(raw)


def _validate_futures_funding_partitions(value, observations, functions):
    pages = value['funding_pages']
    window = value['requested_funding_window']
    if (window is None or type(pages) is not list or not 1 <= len(pages) <= 64
            or not len(pages) <= len(observations) <= len(pages) + 1):
        raise ValueError('bounded original funding partition required')
    first = value['observations'].index(observations[0])
    if value['observations'][first:first + len(observations)] != observations:
        raise ValueError('original funding partition observations must be contiguous')
    pending = [tuple(window)]
    parents = []
    leaves = []
    failure = None
    limit = observations[0]['request']['limit']
    total_rows = 0
    for index, observation in enumerate(observations):
        query = observation['request']
        if (failure is not None or not pending or pending.pop() != (query['startTime'], query['endTime'])
                or query['limit'] != limit):
            raise ValueError('native funding partition requests differ')
        if index == len(pages):
            if (value['observations'][-1] is not observation or value['order_after'] is not None
                    or 'native_um_completion_after_deadline' not in value['reason_codes']):
                raise ValueError('missing native funding partition page without a terminal deadline observation')
            break
        page = pages[index]
        if type(page) is not list or len(page) > 1000:
            raise ValueError('bounded original funding partition page required')
        total_rows += len(page)
        if total_rows > 5000 or _bytes(functions['_futures_private_project'](page, 'income')[0]) != _bytes(page):
            raise ValueError('native funding partition page is not safely projected')
        if functions['_hash'](page) != observation['sanitized_response_sha256']:
            raise ValueError('native funding partition page differs from original observation')
        try:
            children = functions['_futures_funding_child_windows'](
                page, query['symbol'], query['startTime'], query['endTime'], limit)
        except _Incomplete as error:
            failure = str(error)
            children = ()
        if index == 0 and not children:
            raise ValueError('partitioned funding requires a divisible saturated root page')
        if children:
            parents.append(page)
            pending.extend(reversed(children))
        elif failure is None:
            leaves.extend(page)

    complete = not pending and failure is None and len(pages) == len(observations)
    if complete:
        try:
            functions['_futures_funding_confirm_parents'](parents, leaves)
        except _Incomplete as error:
            failure = str(error)
            complete = False
    aggregate = value['signed_funding_account_rows']
    if complete:
        if _bytes(aggregate) != _bytes(leaves):
            raise ValueError('native funding aggregate differs from complete partition leaves')
    elif (aggregate is not None or value['state'] != 'incomplete'
          or (failure is not None and failure not in value['reason_codes'])):
        raise ValueError('incomplete native funding partition cannot publish an aggregate')


def validate_futures_private_cost_read(value):
    from trading.native_training_qualification import _origin
    group,group_binding=_origin(__name__,'_futures_private_group')
    if globals().get('_futures_private_group')is not group:raise ValueError('actual private-cost group head alias differs')
    functions,group_profiles=group()
    current_group,_=_origin(__name__,'_futures_private_group')
    if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    expected={'kind','schema_version','state','profile_id','scope','source_binding','native_sdk_loaded_sha256s',
        'observations','order_before','order_after','trade_pages','signed_funding_account_rows','requested_funding_window',
        'parsed_data','reason_codes','observed_interval','resources','verification_flags'}
    version = value.get('schema_version') if type(value) is dict else None
    partitioned = type(version) is int and version == 2
    if partitioned:
        expected.add('funding_pages')
    if (type(value)is not dict or set(value)!=expected or type(version)is not int or version not in (1,2)
            or value['kind']!=f'dev_futures_private_cost_native_read_v{version}'
            or value['profile_id']not in('binance_usdm_order_fills_funding_read_v1','binance_usdm_entry_order_fills_read_v1')
            or value['state']not in('observed','incomplete')):raise ValueError('closed UM native-read hull required')
    if _bytes(value['verification_flags'])!=_bytes(_FUTURES_PRIVATE_FALSE):raise ValueError('native read data cannot grant authority')
    if _bytes(value['scope'])!=_bytes(value['source_binding']['scope']):raise ValueError('native read source scope differs')
    if value['scope']['bot']!='FUTURES'or value['scope']['venue']!='binanceusdm'or value['scope']['market_type']!='swap':
        raise ValueError('closed native Binance UM FUTURES scope required')
    source=value['source_binding']
    source_keys={'kind','scope','entry_id','symbol','direction','contracts','contract_size',
        'source_original_ref','finance_original_ref','generation_registration','original_target',
        'source_native_market','original_commit_return_monotonic_ns','original_origin_identity_verified',
        'account_truth_verified','source_authority_verified','funding_entry_allocation_verified','cash_label_qualified','serving_authorized'}
    entry_source=type(source)is dict and source.get('kind')=='original_futures_entry_private_source_binding_v1'
    if entry_source:
        functions['_validate_futures_entry_private_source'](source)
        if (partitioned or value['profile_id']!='binance_usdm_entry_order_fills_read_v1'
                or value['signed_funding_account_rows']is not None or value['requested_funding_window']is not None
                or any(item.get('path')=='income'for item in value['observations'])):
            raise ValueError('Entry commission profile cannot include account funding')
    elif (type(source)is not dict or set(source)!=source_keys
            or source['kind']!='original_futures_private_cost_source_binding_v1'
            or value['profile_id']!='binance_usdm_order_fills_funding_read_v1'):
        raise ValueError('closed original native source binding required')
    for key in('account_truth_verified','source_authority_verified','funding_entry_allocation_verified','cash_label_qualified','serving_authorized'):
        if source[key]is not False:raise ValueError('source data is not account/serving authority')
    if source['original_origin_identity_verified']is not True:raise ValueError('original source identity data absent')
    if not entry_source and(type(source['original_commit_return_monotonic_ns'])is not int or source['original_commit_return_monotonic_ns']<0):
        raise ValueError('actual COMMIT-return monotonic domain')
    if type(source['original_target'])is not dict or set(source['original_target'])!={'symbol','native_symbol','order_id','side'}:
        raise ValueError('closed actual original native order target required')
    if type(source['generation_registration'])is not dict or set(source['generation_registration'])!={'generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity'}:
        raise ValueError('closed original generation reference required')
    funding_window = value['requested_funding_window']
    if funding_window is not None and (
            type(funding_window) is not list or len(funding_window) != 2
            or any(type(bound) is not int or not 0 < bound < 2**63 for bound in funding_window)
            or not 0 <= funding_window[1] - funding_window[0] <= 7 * 86400000):
        raise ValueError('bounded native funding observation window required')
    income_observations = []
    if type(value['observations'])is not list or len(value['observations'])>64:raise ValueError('bounded native RPC observations required')
    for item in value['observations']:
        if type(item)is not dict or set(item)!={'path','api','method','request','SDK_weight','api_call_budget_reserved',
                'monotonic_before_ns','monotonic_after_ns','capture_before','capture_after','sanitized_response_sha256'}:
            raise ValueError('closed native request observation required')
        if item['path']not in('order','userTrades','income')or item['api']!='fapiPrivate'or item['method']!='GET':
            raise ValueError('native private request route differs')
        if (type(item['SDK_weight'])is not int or item['SDK_weight']!={'order':1,'userTrades':5,'income':30}[item['path']]
                or item['api_call_budget_reserved']is not True):raise ValueError('native SDK weight/call reservation data differs')
        query=item['request'];expected={'symbol','orderId'}if item['path']=='order'else{'symbol','orderId','fromId','limit'}if item['path']=='userTrades'else{'symbol','incomeType','startTime','endTime','limit'}
        if type(query)is not dict or set(query)!=expected or query['symbol']!=source['original_target']['native_symbol']:
            raise ValueError('closed original native request target required')
        if item['path']!='income'and query['orderId']!=source['original_target']['order_id']:raise ValueError('native request order ID differs')
        if item['path']=='income'and query['incomeType']!='FUNDING_FEE':raise ValueError('native income filter differs')
        for key in('orderId','fromId'):
            if key in query and(type(query[key])is not str or _digits(query[key])!=query[key]):raise ValueError('exact native request ID representation required')
        if 'limit'in query and(type(query['limit'])is not int or not 1<=query['limit']<=1000):raise ValueError('native page limit domain')
        for key in('startTime','endTime'):
            if key in query and(type(query[key])is not int or not 0<query[key]<2**63):raise ValueError('native request time domain')
        if item['path'] == 'income':
            if not partitioned:
                if income_observations:
                    raise ValueError('multiple native funding observations')
                if [query['startTime'], query['endTime']] != funding_window:
                    raise ValueError('funding observation window differs from declared window')
            income_observations.append(item)
    profiles=value['native_sdk_loaded_sha256s']
    if type(profiles)is not dict or not 1<=len(profiles)<=128 or any(type(key)is not str or len(key)>256
            or type(item)is not str or re.fullmatch('[0-9a-f]{64}',item)is None for key,item in profiles.items()):
        raise ValueError('bounded exact native source profile map required')
    if type(value['reason_codes'])is not list or len(value['reason_codes'])>128 or any(type(code)is not str or re.fullmatch('[A-Za-z0-9_]{1,120}',code)is None for code in value['reason_codes']):
        raise ValueError('closed reason codes required, never exception text')
    if type(value['trade_pages'])is not list or len(value['trade_pages'])>8:raise ValueError('native private page bound')
    for page in value['trade_pages']:
        if type(page)is not dict or set(page)!={'request','items'}or type(page['items'])is not list or len(page['items'])>1000:
            raise ValueError('closed native private page required')
        if _bytes(functions['_futures_private_project'](page['items'],'userTrades')[0])!=_bytes(page['items']):
            raise ValueError('native fill page is not safely projected')
    for key in('order_before','order_after'):
        if value[key]is not None and _bytes(functions['_futures_private_project'](value[key],'order')[0])!=_bytes(value[key]):
            raise ValueError('native order is not safely projected')
    funding_rows = value['signed_funding_account_rows']
    income_observation = income_observations[0] if income_observations else None
    if partitioned:
        functions['_validate_futures_funding_partitions'](value, income_observations, functions)
    elif funding_rows is not None:
        if type(funding_rows) is not list or len(funding_rows) > 1000:
            raise ValueError('bounded native funding page required')
        if income_observation is None:
            raise ValueError('funding page missing native observation')
        if _bytes(functions['_futures_private_project'](funding_rows, 'income')[0]) != _bytes(funding_rows):
            raise ValueError('native income page is not safely projected')
        if functions['_hash'](funding_rows) != income_observation['sanitized_response_sha256']:
            raise ValueError('funding page differs from native observation')

        funding_reasons = set()
        if len(funding_rows) >= income_observation['request']['limit']:
            funding_reasons.add('native_funding_page_saturated')
        for item in funding_rows:
            try:
                stamp = int(_digits(item.get('time')))
            except (TypeError, ValueError):
                funding_reasons.add('native_um_private_read_error')
                break
            if not funding_window[0] <= stamp <= funding_window[1]:
                funding_reasons.add('native_funding_row_outside_requested_window')
        if funding_reasons and (value['state'] != 'incomplete'
                                or not funding_reasons.issubset(value['reason_codes'])):
            raise ValueError('funding completeness status differs from native page')
    elif not entry_source:
        if value['state'] != 'incomplete':
            raise ValueError('observed exit read lacks native funding page')
        if income_observation is not None and (
                value['observations'][-1] is not income_observation
                or value['order_after'] is not None
                or 'native_um_completion_after_deadline' not in value['reason_codes']):
            raise ValueError('missing native funding page without a terminal deadline observation')
    parsed=value['parsed_data']
    if value['state'] == 'observed' and (
            value['scope']['mode'] != 'LIVE' or value['reason_codes']
            or type(parsed) is not dict or parsed.get('data_status') != 'internally_reconciled'):
        raise ValueError('observed private read requires reconciled LIVE data')
    if parsed is not None:
        if (parsed.get('funding_paid_for_entry')is not None or parsed.get('funding_entry_allocation')!='unknown'
                or parsed.get('commission_settlement_finality')!='unknown'or parsed.get('funding_history_completeness')!='unknown'
                or parsed.get('cash_label_qualified')is not False or parsed.get('native_training_qualified')is not False
                or parsed.get('serving_authorized')is not False):raise ValueError('native account rows are not final allocated costs')
        expected_parsed=functions['_futures_private_parse'](value['source_binding'],value['order_before'],value['order_after'],
            value['trade_pages'],value['signed_funding_account_rows'])
        if _bytes(parsed)!=_bytes(expected_parsed):raise ValueError('native private parsed-data projection differs')
    resources=value['resources']
    if type(resources)is not dict or set(resources)!={'logical_calls','actual_native_sdk_fetch_starts',
            'conservative_weight_admission_units','weight_unit','projected_rows','observed_parsed_response_bytes',
            'native_rpc_observations','physical_HTTP_hops_verified','complete_wire_bytes_verified','cluster_IP_weight_verified'}:
        raise ValueError('closed native request resource hull required')
    # Observed post-call overruns must remain honest DATA, not disappear because
    # a codec confuses the configured admission budget with actual consumption.
    for key,maximum in(('logical_calls',64),('actual_native_sdk_fetch_starts',2**63-1),
            ('conservative_weight_admission_units',512),('projected_rows',2**63-1),('observed_parsed_response_bytes',2**63-1)):
        if type(resources[key])is not int or not 0<=resources[key]<=maximum:raise ValueError('native request resource bound')
    for key in('physical_HTTP_hops_verified','complete_wire_bytes_verified','cluster_IP_weight_verified'):
        if resources[key]is not False:raise ValueError('native starts are not physical-wire/server-charge authority')
    if resources['weight_unit']!='pinned_SDK_request_weight_admission_not_server_charge':raise ValueError('native weight unit differs')
    if type(resources['native_rpc_observations'])is not list or len(resources['native_rpc_observations'])>64:
        raise ValueError('bounded original RPC diagnostics required')
    interval=value['observed_interval']
    if type(interval)is not dict or set(interval)!={'monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'}:
        raise ValueError('closed actual native measurement span required')
    if any(type(interval[key])is not int for key in('monotonic_before_ns','monotonic_after_ns'))or not 0<=interval['monotonic_before_ns']<=interval['monotonic_after_ns']:
        raise ValueError('native measurement monotonic domain')
    from trading.native_finance_receipt_contract import _clock
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    if len(_bytes(value))>1536*1024:raise ValueError('native private data exceeds durable read allowance')
    current_group,_=_origin(__name__,'_futures_private_group')
    if current_group is not group or globals().get('_futures_private_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    return value



def _validate_futures_entry_private_source(source):
    from trading.native_finance_receipt_contract import _shape,_scope,_hex,_text
    _shape(source,('kind','scope','entry_id','symbol','direction','contracts','contract_size',
        'source_original_ref','entry_original_refs','generation_registration','original_target',
        'source_native_market','leg_index','leg_count','entry_total_contracts',
        'original_entry_promotion_after_ns','original_operation_deadline_monotonic_ns',
        'original_origin_identity_verified','account_truth_verified','source_authority_verified',
        'funding_entry_allocation_verified','cash_label_qualified','serving_authorized'))
    if source['kind']!='original_futures_entry_private_source_binding_v1':raise ValueError('closed actual Entry source kind required')
    _scope(source['scope'])
    if (source['scope']['bot']!='FUTURES'or source['scope']['mode']!='LIVE'
            or source['scope']['venue']!='binanceusdm'or source['scope']['market_type']!='swap'
            or source['direction']not in('LONG','SHORT')):raise ValueError('actual live UM Entry scope required')
    for key in('entry_id','symbol'):_text(source[key],64)
    for key in('contracts','entry_total_contracts','contract_size'):
        if type(source[key])not in(int,float)or not math.isfinite(source[key])or source[key]<0:
            raise ValueError('actual native Entry quantity domain')
    if source['entry_total_contracts']<=0 or source['contract_size']!=1 or source['contracts']>source['entry_total_contracts']:
        raise ValueError('native Entry quantity basis differs')
    if (type(source['leg_count'])is not int or not 1<=source['leg_count']<=4
            or type(source['leg_index'])is not int or not 0<=source['leg_index']<source['leg_count']):
        raise ValueError('actual native Entry leg roster bound')
    for key in('original_entry_promotion_after_ns','original_operation_deadline_monotonic_ns'):
        if type(source[key])is not int or not 0<=source[key]<2**63:raise ValueError('actual Entry monotonic domain')
    if source['original_operation_deadline_monotonic_ns']<source['original_entry_promotion_after_ns']:
        raise ValueError('original Entry operation expired before promotion')
    refs=source['entry_original_refs'];_shape(refs,('entry','promotion','state','owner'))
    kinds=dict(entry='original_futures_entry_observation_v1',promotion='original_futures_promotion_observation_v1',
        state='original_futures_state_write_observation_v1',owner='native_owner_write_observation_v1')
    for role,item in refs.items():
        identity='request_frame_id'if role=='owner'else'observation_id'
        _shape(item,('kind',identity,'sha256'));_hex(item[identity],32);_hex(item['sha256'])
        if item['kind']!=kinds[role]:raise ValueError('closed original Entry ACK source reference required')
    if _bytes(source['source_original_ref'])!=_bytes(refs['entry']):raise ValueError('actual Entry source reference differs')
    target=source['original_target'];_shape(target,('symbol','native_symbol','order_id','side'))
    for key in('symbol','native_symbol','order_id'):_text(target[key],80)
    if (_digits(target['order_id'])!=target['order_id']or target['symbol']!=source['symbol']+'/USDT:USDT'
            or target['side']!=('BUY'if source['direction']=='LONG'else'SELL')):
        raise ValueError('native Entry order target differs')
    market=source['source_native_market'];_shape(market,('contract_size','settle'))
    if market['contract_size']!=source['contract_size']or market['settle']!='USDT':raise ValueError('native Entry contract market differs')
    if source['original_origin_identity_verified']is not True:raise ValueError('actual Entry origin unavailable')
    for key in('account_truth_verified','source_authority_verified','funding_entry_allocation_verified','cash_label_qualified','serving_authorized'):
        if source[key]is not False:raise ValueError('Entry source cannot grant financial authority')
    return source



def _futures_private_compile_sources():
    """Compile each already-loaded defining source once for ONE boundary.

    Only immutable CodeType/source-byte metadata survives inside the caller's
    local dictionary. No target/source/host/lease/transaction check is cached,
    no SDK call occurs, and the map is never retained in CAPS/READS/Origins.
    The unchanged _origin still checks EVERY loaded target against this code.
    """
    from types import ModuleType
    modules=('trading.spot_cash_native_collect','trading.original_futures_runtime_capture',
        'core.original_futures_capture_service','core.futures_bot_scan','core.futures_bot_exits',
        'core.database','trading.futures_partial_exit_policy','trading.native_finance_capture',
        'trading.native_finance_journal','trading.native_owner_write_capture','trading.native_owner_write_journal',
        'trading.original_futures_state_capture','trading.original_spot_entry_capture','trading.entry_executor',
        'trading.native_spot_owner_checkpoint','trading.futures_math','trading.fee_math','bot_utils.trade_state',
        'bot_utils.futures_order','bot_utils.api_budget','bot_utils.funding_schedule','bot_utils.thread_exchange',
        'config.exchange_config','config.native_tls_policy','trading.original_persistence_receipts',
        'trading.native_finance_receipt_contract','trading.original_feature_observation','contextlib',
        'ccxt.base.exchange','ccxt.base.types','ccxt.binance','ccxt.binanceusdm','ccxt.abstract.binance',
        'requests.sessions','requests.adapters')
    compiled={};snapshots={}
    for name in modules:
        module=sys.modules.get(name)
        if module is None:continue  # A newly needed module fails the exact closing roster.
        if type(module)is not ModuleType:raise ValueError('actual loaded private source module required')
        path=Path(module.__file__).resolve(strict=True);raw=path.read_bytes()
        if not 0<len(raw)<=2*1024*1024:raise ValueError('private source boundary byte bound')
        if path in snapshots:raise ValueError('ambiguous native source file alias')
        compiled[path]=compile(raw,str(path),'exec',dont_inherit=True,optimize=sys.flags.optimize)
        snapshots[path]=(name,module,sha256(raw).hexdigest())
    return compiled,snapshots


def _futures_private_compile_fence(compiled,snapshots):
    """Byte/module fence only; existing _origin owns loaded code validation."""
    from types import CodeType,ModuleType
    if type(compiled)is not dict or type(snapshots)is not dict or not snapshots or set(compiled)!=set(snapshots):
        raise ValueError('same closed local private compilation boundary required')
    for path,(name,module,fingerprint)in snapshots.items():
        if (type(compiled[path])is not CodeType or type(module)is not ModuleType
                or sys.modules.get(name)is not module
                or Path(module.__file__).resolve(strict=True)!=path):
            raise ValueError('native source module/file identity changed within boundary')
        raw=path.read_bytes()
        if len(raw)>2*1024*1024 or sha256(raw).hexdigest()!=fingerprint:
            raise ValueError('native source bytes changed within boundary')
