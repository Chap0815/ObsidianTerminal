"""Replay actual private callers against explicitly recorded, typed I/O returns.

This does not implement another state store or certify persistence. A caller's
True/None return is an observation, never an original durable FirstACK.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
import hashlib
import math
from queue import Empty, Queue
import threading
import time
from types import SimpleNamespace
from uuid import UUID

from trading import futrend_entry_policy as entry
from trading import futrend_close_policy as close
from trading import futures_partial_exit_policy as partial_exit
from trading import futrend_execution_policy as flow
from trading import futrend_flow_helpers as flow_helpers
from trading import futures_math
from trading.entry_quality import EntryQuality, score_futrend_entry
from trading.futrend_io_contract import build_request, encode_argument
from trading.strategy_event_contract import canonical_json, validate_trace
from shared_limits import normalize_gate_mode

MODEL = 'actual_private_caller_receipts_v1'
MAX_SECONDS = 30.0
MAX_CALLS = 5000
MAX_REPORT_BYTES = 12 * 1024 * 1024


class _Stop(BaseException):
    pass


class _MissingInput(BaseException):
    pass


class _ProtocolViolation(BaseException):
    """A bad recording must never become a recoverable runtime I/O failure."""


class FuturesOrderOutcomeUnknown(RuntimeError):
    pass


class FuturesOrderNotSubmitted(RuntimeError):
    pass


class _OrderSnapshotConflict(RuntimeError):
    pass


class LeverageNotSetError(RuntimeError):
    pass


_ERRORS = {'OutcomeUnknown': FuturesOrderOutcomeUnknown, 'NotSubmitted': FuturesOrderNotSubmitted,
           'SnapshotConflict': _OrderSnapshotConflict, 'LeverageNotSet': LeverageNotSetError,
           'TransportError': OSError, 'ValueError': ValueError, 'RuntimeError': RuntimeError}
_RECORDED_SERVICES = frozenset('''log_event log_struct send_telegram claim_symbol_for_entry
    is_blacklisted is_claimed_by_other create_order_with_retry extract_or_estimate_futures_fee
    filled_margin_usdt futures_contract_size get_maintenance_margin_rate must_set_leverage
    safe_set_margin_mode safe_amount_to_precision entry_params emit_entry_lifecycle new_entry_id
    expectancy_feature_bps expectancy_feature_value emit_expectancy_candidate evaluate_entry_admission
    portfolio_limits_from_config safe_fetch_balance_usdt make_client_order_id release_portfolio_reservation
    execute_entry_order _exchange_id _find_order_by_client_id _order_confirmed_terminal_zero_fill
    _order_landed _requested_position_side taker_fee_rate _order_refresh_conflicts _position_contracts_abs
    utc_time_str now_ms promote_position_generation release_claim_if_absent_for_generation
    remove_with_restore_fields update_many_if_current verify_position_closed reduce_only_params
    explicit_trade_symbol_matches order_id_text_or_none record_api_error try_consume_api_call
    sleep entry_recovery_allows_live_open'''.split())


@dataclass(frozen=True)
class ApiCallReservation:
    """Recorded native budget value; row id confers no ledger authority."""
    allowed: bool
    row_id: int | None = None
    ledger_endpoint: str | None = None

    def __post_init__(self):
        if type(self.allowed) is not bool:
            raise ValueError('recorded reservation allowed must be bool')
        if self.row_id is not None and (type(self.row_id) is not int or not 0 < self.row_id <= (1 << 63) - 1):
            raise ValueError('recorded reservation row id is invalid')
        if not self.allowed and self.row_id is not None:
            raise ValueError('denied recorded reservation cannot have a row id')
        if self.ledger_endpoint is not None and (
                type(self.ledger_endpoint) is not str or len(self.ledger_endpoint.strip()) > 256
                or any(ord(char) < 32 or ord(char) == 127 for char in self.ledger_endpoint)):
            raise ValueError('recorded reservation endpoint is invalid')

    def __bool__(self):
        return self.allowed


class _Reference:
    def __init__(self, label, io=None, attributes=None):
        self.label, self.io = label, io
        self.attributes = attributes or {}

    def __getattr__(self, name):
        if name in self.attributes:
            return deepcopy(self.attributes[name])
        if self.io is None or name.startswith('__'):
            raise AttributeError(name)
        return _Operation(self.io, self.label + '.' + name)


class _Operation:
    def __init__(self, io, name):
        self.io, self.name = io, name

    def __call__(self, *args, **kwargs):
        return self.io.call(self.name, args, kwargs)


class _RecordedContext:
    """Observed enter/exit boundaries, without inventing a held runtime lock."""
    def __init__(self, io, name, args, kwargs):
        self.io, self.name, self.args, self.kwargs = io, name, args, kwargs
        self.enter_request = None

    def __enter__(self):
        value = self.io.call(self.name + '.enter', self.args, self.kwargs)
        self.enter_request = self.io.last_request_sha256
        return value

    def __exit__(self, error_type, error, traceback):
        # Cleanup also runs on an unfinished trace. Stopping must not create
        # another request or turn an interrupted caller into a successful one.
        if self.io.stopped.is_set():
            return False
        return self.io.call(self.name + '.exit', (), {
            'enter_request_sha256': self.enter_request,
            'exception_type': error_type.__name__ if error_type is not None else None})


@dataclass(frozen=True)
class _CallResult:
    value: object
    effects: list


@dataclass(frozen=True)
class _InvokeCallback:
    callback: str


def _encode(value):
    def special(item):
        if isinstance(item, ApiCallReservation):
            return {'budget_reservation': {'allowed': item.allowed, 'row_id': item.row_id,
                                           'ledger_endpoint': item.ledger_endpoint}}
        if isinstance(item, _Reference):
            return {'reference': item.label}
        if isinstance(item, _Operation):
            return {'callback': item.name}
        if isinstance(item, SimpleNamespace) and not callable(item):
            return {'record': {key: _encode(field) for key, field in vars(item).items()}}
        return NotImplemented
    return encode_argument(value, special_adapter=special)


def _decode(response, *, allow_call_result=True):
    if type(response) is not dict or type(response.get('type')) is not str:
        raise ValueError('private I/O response needs an explicit native type')
    kind = response['type']
    if kind == 'invoke_callback' and set(response) == {'type', 'callback'}:
        if not allow_call_result or response['callback'] != 'operation':
            raise ValueError('unsupported private callback invocation')
        return _InvokeCallback(response['callback'])
    if kind == 'utc_datetime' and set(response) == {'type', 'value'}:
        text = response['value']
        if type(text) is not str or not 25 <= len(text) <= 32 or not text.endswith('+00:00'):
            raise ValueError('private datetime requires its aware UTC representation')
        try:
            value = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ValueError('invalid private UTC datetime') from exc
        if value.tzinfo is None or value.utcoffset() != timezone.utc.utcoffset(value) or value.isoformat() != text:
            raise ValueError('private datetime requires its canonical aware UTC representation')
        return value
    if kind == 'call_result' and set(response) == {'type', 'result', 'effects'}:
        if not allow_call_result:
            raise ValueError('private call results are only valid at the response boundary')
        if type(response['effects']) is not list:
            raise ValueError('private output effects must be a list')
        value = _decode(response['result'], allow_call_result=False)
        return _CallResult(value, deepcopy(response['effects']))
    if kind == 'uuid' and set(response) == {'type', 'hex'}:
        if (type(response['hex']) is not str or len(response['hex']) != 32
                or any(char not in '0123456789abcdef' for char in response['hex'])):
            raise ValueError('private UUID must preserve its native hexadecimal value')
        return UUID(hex=response['hex'])
    if kind == 'budget_reservation' and set(response) == {'type', 'allowed', 'row_id', 'ledger_endpoint'}:
        return ApiCallReservation(response['allowed'], response['row_id'], response['ledger_endpoint'])
    if kind == 'value' and set(response) == {'type', 'value'}:
        return deepcopy(response['value'])
    if kind == 'tuple' and set(response) == {'type', 'items'} and type(response['items']) is list:
        return tuple(_decode(item, allow_call_result=False) for item in response['items'])
    if kind == 'record' and set(response) == {'type', 'fields'} and type(response['fields']) is dict:
        if any(type(key) is not str or key.startswith('_') for key in response['fields']):
            raise ValueError('invalid private response record fields')
        return SimpleNamespace(**{key: _decode(value, allow_call_result=False)
                                  for key, value in response['fields'].items()})
    if (kind == 'error' and set(response) == {'type', 'error'}
            and type(response['error']) is str and response['error'] in _ERRORS):
        return _ERRORS[response['error']]('recorded private I/O failure')
    raise ValueError('unsupported private I/O response type')


def _validate_native_return(request, value):
    service = request['service']
    if isinstance(value, _InvokeCallback):
        if (service not in {'service.with_network_retry', 'service.with_network_retry.callback_result'}
                or value.callback != 'operation'):
            raise ValueError('callback invocation is outside its original retry boundary')
        return
    if isinstance(value, BaseException):
        return
    if service == 'service.try_consume_api_call':
        if request['kwargs'].get('return_reservation', False):
            if not isinstance(value, ApiCallReservation):
                raise ValueError('private budget response must be a native reservation')
        elif type(value) is not bool:
            raise ValueError('private budget response must be a native bool')
        return
    if isinstance(value, ApiCallReservation):
        raise ValueError('recorded reservation returned by a non-budget service')
    boolean = {'service.entry_recovery_allows_live_open', 'service.is_claimed_by_other',
               'service.is_blacklisted', 'service.claim_symbol_for_entry',
               'service._order_confirmed_terminal_zero_fill', 'service._order_refresh_conflicts',
               'service._order_landed', 'service.explicit_trade_symbol_matches',
               'host._is_in_cooldown', 'host._entry_pre_submit_allowed',
               'service.close_lock.enter', 'state.has', 'shutdown.is_set',
               'service.same_position_generation',
               'service._offline_accounting_retry_due', 'service.replay_exit_cooldown',
               'service._claim_conflict_blocks_monitor', 'service.is_no_position_error',
               'service.save_trade_db', 'service.upsert_futures_state',
               'safe_mode.is_active', 'host.read_safe_mode_present',
               'host.read_vol_target_warned', 'service.is_crypto_base',
               'service.liq_refresh_active', 'service._is_crypto_base',
               'host._handle_exit_recovery_gate', 'service.partial_accounting_allows_protection',
               'host._record_offline_close'}
    if service in boolean and type(value) is not bool:
        raise ValueError('private guard response must be a native bool')
    if service == 'service.verify_position_closed':
        if (type(value) is not tuple or len(value) != 2 or type(value[0]) is not bool
                or type(value[1]) not in (int, float) or not math.isfinite(value[1])
                or value[1] < -1 or (-1 < value[1] < 0)
                or (value[0] and value[1] != 0)):
            raise ValueError('private close verification must preserve its native tuple')
    if service == 'service._check_min_notional' and (
            type(value) is not tuple or len(value) != 2 or type(value[0]) is not bool
            or type(value[1]) is not str):
        raise ValueError('private minimum notional check must preserve its native tuple')
    if service == 'service.is_bot_paused' and (
            type(value) is not tuple or len(value) != 2 or type(value[0]) is not bool or type(value[1]) is not str):
        raise ValueError('private pause gate must preserve its native tuple')
    if service == 'service.state_exposure_count' and (type(value) is not int or value < 0):
        raise ValueError('private exposure response must be a nonnegative native int')
    if service == 'service.now_utc' and not isinstance(value, datetime):
        raise ValueError('private UTC clock requires a native aware datetime')
    if service in {'service.wall_time', 'service.get_exchange_liq_price',
                   'service.get_maintenance_margin_rate'} and (
            type(value) not in (int, float) or not math.isfinite(value)):
        raise ValueError('private flow numeric response must preserve a finite native number')
    if service == 'host.read_liq_refresh_interval_sec' and value is not None and (
            type(value) not in (int, float) or not math.isfinite(value)):
        raise ValueError('private liquidation refresh attribute must preserve its native value')
    if service == 'host.read_signal_failures' and value is not None:
        if (type(value) is not dict or len(value) > 1000
                or any(type(key) is not str or not 1 <= len(key) <= 128
                       or type(count) is not int or not 0 <= count <= (1 << 63)-1
                       for key, count in value.items())):
            raise ValueError('private signal failures must preserve native counters')
    if service in {'host.read_noncrypto_held_warned', 'host.read_short_hist_warned',
                   'host.read_claim_conflict_warned'} and value is not None:
        if (type(value) is not list or len(value) > 1000
                or any(type(base) is not str or not 1 <= len(base) <= 128 for base in value)
                or len(set(value)) != len(value)):
            raise ValueError('private warning read must preserve its original set')
    if service in {'service.close_lock.exit', 'service.registry_order_guard.exit'}:
        if value is not None and value is not False:
            raise ValueError('private context exit cannot suppress caller exceptions')
    if service == 'service.registry_order_guard.enter' and value is not None and type(value) is not dict:
        raise ValueError('private order guard must preserve its native row')
    if service == 'host.read_close_fragment_recovery_blocked' and value is not None:
        if (type(value) is not list or len(value) > 1000
                or any(type(base) is not str or not 1 <= len(base) <= 128 for base in value)
                or len(set(value)) != len(value)):
            raise ValueError('private close recovery read must preserve its original set')
    if service == 'service.uuid4' and not isinstance(value, UUID):
        raise ValueError('private UUID service must return a native UUID')
    if service == 'service._recover_or_submit_futures_full_exit':
        if (type(value) is not tuple or len(value) != 3
                or (value[0] is not None and type(value[0]) is not dict)
                or type(value[1]) not in (int, float) or not math.isfinite(value[1]) or value[1] < 0
                or type(value[2]) is not bool):
            raise ValueError('private full exit response must preserve its native tuple')
    if service in {'service.pending_close_values', 'service._verify_full_exit_coverage'}:
        if value is None and service == 'service._verify_full_exit_coverage':
            return
        if (type(value) is not tuple or len(value) != 4
                or any(type(item) not in (int, float) or not math.isfinite(item) for item in value[:3])
                or value[0] < 0 or value[1] < 0
                or (value[3] is not None and type(value[3]) is not str)):
            raise ValueError('private close fragment response must preserve its native tuple')
    if service in {'service.sim_fragment_funding', 'service._resolve_fill_price', 'service.fetch_open_position'}:
        if type(value) is not tuple or len(value) != 2:
            raise ValueError('private exit response must preserve its native tuple')
        if service == 'service.sim_fragment_funding' and (
                type(value[0]) not in (int, float) or not math.isfinite(value[0]) or type(value[1]) is not dict):
            raise ValueError('private funding response must preserve its native fields')
        if service == 'service._resolve_fill_price' and (
                type(value[0]) not in (int, float) or not math.isfinite(value[0]) or type(value[1]) is not str):
            raise ValueError('private fill price response must preserve its native fields')
        if service == 'service.fetch_open_position' and (
                (value[0] is not None and type(value[0]) is not dict) or type(value[1]) is not bool):
            raise ValueError('private position response must preserve its native fields')
    if (service in {'service.promote_position_generation', 'service.update_many_if_current',
                    'service.remove_with_restore_fields', 'service.release_claim_if_absent_for_generation',
                    'service.persist_breakeven_transition'}
            and value is not None and type(value) is not bool):
        raise ValueError('private persistence response must preserve native bool/None')
    if service == 'service.new_entry_id' and (type(value) is not str or not value.strip() or len(value) > 128):
        raise ValueError('private entry id must be a bounded native string')
    if service == 'state.count' and (type(value) is not int or value < 0):
        raise ValueError('private state count must be a nonnegative native int')
    if service in {'state.get', 'state.get_all'} and value is not None and type(value) is not dict:
        raise ValueError('private state response must preserve native mappings')
    if service in {'state.get', 'state.get_all'} and isinstance(value, dict):
        rows = [value] if service == 'state.get' else value.values()
        if any(isinstance(row, dict) and row.get('position_type') == 'SHORT' for row in rows):
            raise ValueError('FUTREND replay supports LONG positions only')
    if service == 'service.evaluate_entry_admission':
        if (not isinstance(value, SimpleNamespace) or type(getattr(value, 'allowed', None)) is not bool
                or any(not isinstance(getattr(value, name, None), SimpleNamespace)
                       or type(getattr(getattr(value, name), 'allowed', None)) is not bool
                       or type(getattr(getattr(value, name), 'shadow_allowed', None)) is not bool
                       for name in ('portfolio', 'expectancy'))):
            raise ValueError('private admission response must preserve native guard fields')


def _output_targets(request):
    """Closed set of original in/out parameters, never runtime object wiring."""
    service = request['service']
    if service == 'service.persist_breakeven_transition':
        return {('arg', 2): {'be_active', 'be_price'}}
    if service == 'host._record_offline_close':
        return {('arg', 1): set() if request['args'][1].get('entry_price_unverified') is True
                else {'funding_close_time'}}
    if service == 'service.freeze_funding_close_time':
        return {('arg', 2): {'funding_partial_close_time' if request['kwargs'].get('is_partial', False)
                            else 'funding_close_time'}}
    if service == 'service._resolve_fill_price':
        return {('arg', 2): {'filled', 'cost', 'fee', 'fees', 'info', 'average'}}
    full_intent = {'full_exit_client_order_id', 'full_exit_requested_amount',
                   'full_exit_position_side', 'full_exit_mode', 'full_exit_base_filled_amount',
                   'full_exit_base_notional_sum', 'full_exit_base_fee', 'full_exit_created_at'}
    if service == 'service._recover_or_submit_futures_full_exit':
        return {('arg', 2): full_intent}
    if service == 'service._verify_full_exit_coverage':
        return {('arg', 2): full_intent | {'pending_close_order_id', 'pending_close_filled_amount',
            'pending_close_notional_sum', 'pending_close_price', 'pending_close_fee',
            'pending_close_reason', 'verified_flat_pending_accounting',
            'verified_flat_reason', 'verified_flat_at'}}
    if service == 'service.fetch_realized_funding' and '_history_evidence' in request['kwargs']:
        return {('kwarg', '_history_evidence'): {'has_matching_events', 'source',
            'observed_settlements', 'source_sha256', 'position_side_verified'}}
    if service == 'service.fetch_or_estimate_funding' and '_resolution_evidence' in request['kwargs']:
        return {('kwarg', '_resolution_evidence'): {'has_matching_events', 'source',
            'observed_settlements', 'source_sha256', 'position_side_verified', 'modeled_settlements'}}
    return {}


def _canonical_utc_seconds(text):
    if type(text) is not str or len(text) != 19:
        return False
    try:
        return datetime.strptime(text, '%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d %H:%M:%S') == text
    except ValueError:
        return False


def _validate_output_effects(request, response):
    targets = _output_targets(request)
    if targets and not isinstance(response, _CallResult):
        raise ValueError('private in/out call requires its explicit output effects')
    value = response.value if isinstance(response, _CallResult) else response
    effects = response.effects if isinstance(response, _CallResult) else []
    seen = set()
    for effect in effects:
        if type(effect) is not dict:
            raise ValueError('invalid private output effect')
        which = 'arg' if 'arg' in effect else 'kwarg'
        if set(effect) != {which, 'before_sha256', 'after'}:
            raise ValueError('invalid private output effect fields')
        index = effect[which]
        if ((which == 'arg' and type(index) is not int)
                or (which == 'kwarg' and type(index) is not str)):
            raise ValueError('invalid private output effect target')
        key = (which, index)
        if key not in targets or key in seen:
            raise ValueError('unsupported or repeated private output effect target')
        seen.add(key)
        before = request['args'][index] if which == 'arg' else request['kwargs'][index]
        after = effect['after']
        if (type(before) is not dict or type(after) is not dict
                or effect['before_sha256'] != hashlib.sha256(canonical_json(before)).hexdigest()):
            raise ValueError('private output effect does not bind its original argument')
        allowed = targets[key]
        changed = {name for name in set(before) | set(after)
                   if name not in before or name not in after
                   or canonical_json(before[name]) != canonical_json(after[name])}
        if allowed is not None and changed - allowed:
            raise ValueError('private output effect changes an unrelated field')
    if request['service'] == 'service.freeze_funding_close_time':
        if value is None or isinstance(value, BaseException):
            if effects:
                raise ValueError('failed funding cutoff cannot mutate its caller row')
        else:
            field = next(iter(targets[('arg', 2)]))
            before = request['args'][2]
            selected = before.get(field) if before.get(field) is not None else request['args'][3]
            opened = before.get('buy_time')
            if (not _canonical_utc_seconds(value) or not _canonical_utc_seconds(opened)
                    or value != selected or value < opened or len(effects) != 1
                    or effects[0]['after'].get(field) != value):
                raise ValueError('successful funding cutoff requires its exact row output')
    if request['service'] == 'host._record_offline_close' and effects:
        before = request['args'][1]
        if before.get('entry_price_unverified') is True:
            raise ValueError('healed offline accounting cannot mutate the original caller row')
        cutoff = effects[0]['after'].get('funding_close_time')
        opened = before.get('buy_time')
        selected = before.get('funding_close_time')
        if selected is None:
            selected = before.get('accounting_pending_sell_time') or None
        if (not _canonical_utc_seconds(cutoff) or not _canonical_utc_seconds(opened) or cutoff < opened
                or (selected is not None and canonical_json(cutoff) != canonical_json(selected))):
            raise ValueError('offline funding cutoff does not preserve its original selection')
    if request['service'] == 'service.persist_breakeven_transition':
        if value is not True:
            if effects:
                raise ValueError('failed or obsolete breakeven cannot mutate its caller row')
        elif (len(effects) != 1 or effects[0]['after'].get('be_active') is not True
                or type(effects[0]['after'].get('be_price')) not in (int, float)
                or not math.isfinite(effects[0]['after']['be_price']) or effects[0]['after']['be_price'] <= 0):
            raise ValueError('successful breakeven requires its exact native row output')
    for key in targets:
        if key[0] == 'kwarg' and key not in seen:
            raise ValueError('funding resolution requires its original output mapping')
    _validate_native_return(request, value)
    return value


def _apply_output_effects(request, args, kwargs, response):
    # Validate the full packet against live paused arguments before changing any
    # object. This also preserves aliases held by the actual caller.
    live = {**request, 'args': _encode(args), 'kwargs': _encode(kwargs)}
    _validate_output_effects(live, response)
    if isinstance(response, _CallResult):
        for effect in response.effects:
            target = args[effect['arg']] if 'arg' in effect else kwargs[effect['kwarg']]
            target.clear()
            target.update(deepcopy(effect['after']))
        return response.value
    return response


class _Services:
    def __init__(self, io):
        from tools.futures_partial_replay_ports import PartialReplayServices
        from tools.futrend_close_replay_ports import CloseReplayServices
        from tools.futrend_flow_replay_ports import FlowHelperReplayServices, FlowReplayServices
        self.io = io
        operation = lambda name: _Operation(io, name)
        context = lambda name: lambda *args, **kwargs: _RecordedContext(io, name, args, kwargs)
        self.partial_exit = PartialReplayServices(operation, context_factory=context,
            reference_factory=_Reference, api_reservation_type=ApiCallReservation)
        self.close = CloseReplayServices(operation, context_factory=context,
            reference_factory=_Reference, partial_services=self.partial_exit)
        self.flow_helpers = FlowHelperReplayServices(operation, context_factory=context,
            reference_factory=_Reference, close_services=self.close, api_reservation_type=ApiCallReservation)
        self.flow = FlowReplayServices(operation, context_factory=context,
            reference_factory=_Reference, close_services=self.close, flow_helper_services=self.flow_helpers)
        self.FuturesOrderOutcomeUnknown = FuturesOrderOutcomeUnknown
        self.FuturesOrderNotSubmitted = FuturesOrderNotSubmitted
        self._OrderSnapshotConflict = _OrderSnapshotConflict
        self.LeverageNotSetError = LeverageNotSetError
        self.ApiCallReservation = ApiCallReservation
        self.EntryQuality = EntryQuality
        self.score_futrend_entry = score_futrend_entry
        self.normalize_gate_mode = normalize_gate_mode
        self.calc_liquidation_price = futures_math.calc_liquidation_price
        self.distance_to_liquidation_pct = futures_math.distance_to_liquidation_pct
        self.precision_amount_or_none = entry.futrend_precision_amount_or_none
        self.TELEGRAM_TOKEN = _Reference('telegram_token')
        self.TELEGRAM_CHAT_ID = _Reference('telegram_chat_id')

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        if name == 'MakerFirstConfig':
            return lambda **values: SimpleNamespace(**values)
        if name not in _RECORDED_SERVICES:
            raise AttributeError(name)
        return _Operation(self.io, 'service.' + name)


class _Host(_Reference):
    def __init__(self, io, trace, services):
        super().__init__('host', io)
        self.simulation = trace['scope']['mode'] == 'SIM'
        self.BOT_NAME, self.BUY_PREFIX = 'FUTREND', 'ftr'
        self.config = trace['policy']['data']['config']
        self.ex = _Reference('exchange', io, trace['inputs']['data']['exchange'])
        self.state = _Reference('state', io)
        self._shutdown_event = _Reference('shutdown', io)
        self.ticker_cache = _Reference('ticker_cache', io)
        self.attributes = deepcopy(trace['inputs']['data']['host_attributes'])
        self.services = services
        self._scope_symbols = frozenset(trace['symbols'])
        self._observed_ram_fields = set()
        for name, function in {
            '_effective_leverage': entry.futrend_effective_leverage,
            '_entry_contract_size': entry.futrend_entry_contract_size,
            '_ticker_field': entry.futrend_ticker_field,
            '_entry_quality_min_score': entry.futrend_entry_quality_min_score,
            '_entry_quality_filter_enabled': entry.futrend_entry_quality_filter_enabled,
            '_timeframe': entry.futrend_timeframe,
        }.items():
            setattr(self, name, partial(function, self))
        for name, function in {
            '_entry_shadow_snapshot': entry.futrend_entry_shadow_snapshot,
            '_verify_entry_fill': entry.verify_futrend_entry_fill,
            '_record_open': entry.record_futrend_open,
            '_cleanup_untracked_entry_state': entry.cleanup_futrend_untracked_entry_state,
            '_rollback_untracked_live_entry': entry.rollback_futrend_untracked_live_entry,
        }.items():
            setattr(self, name, partial(function, self, services))
        self._close_inner = partial(close.run_futrend_close_inner, self, services.close)
        self._bars_needed = flow_helpers.futrend_bars_needed
        self._handle_exit_recovery_gate = partial(flow_helpers.handle_futrend_exit_recovery_gate,
                                                self, services.flow_helpers)
        self._failed_entry_stop_hit = partial(flow.futrend_failed_entry_stop, self)
        self._pre_activation_giveback_stop_hit = partial(flow.futrend_pre_activation_giveback_stop, self)
        self._post_partial_trailing = partial(flow.futrend_post_partial_trailing, self)

    def _build_universe(self):
        universe = flow_helpers.run_futrend_build_universe(self, self.services.flow_helpers)
        if any(full not in self._scope_symbols for full in universe.values()):
            raise _ProtocolViolation('original universe includes symbols outside this trace scope')
        return universe

    def _fetch_closes(self, full, need):
        if full not in self._scope_symbols:
            raise _ProtocolViolation('original bars need metadata for a symbol outside this trace scope')
        return flow_helpers.fetch_futrend_closes(self, self.services.flow_helpers, full, need)

    def _require_scope(self, base, row=None, full=None):
        expected = f'{base}/USDT:USDT'
        if expected not in self._scope_symbols or (full is not None and full != expected):
            raise _ProtocolViolation('nested private caller leaves its declared symbol scope')
        if row is not None and (type(row) is not dict or row.get('position_type') != 'LONG'):
            raise _ProtocolViolation('nested FUTREND caller requires its explicit LONG generation')

    def _open_position(self, base, full, size_mult=1.0, entry_meta=None):
        self._require_scope(base, full=full)
        return entry.run_futrend_open_position(self, self.services, base, full, size_mult, entry_meta)

    def _close_position(self, base, row, reason):
        self._require_scope(base, row)
        return close.run_futrend_close_position(self, self.services.close, base, row, reason)

    def _execute_partial_tp(self, base, row, *args):
        self._require_scope(base, row)
        if not args or args[-1] != 'LONG':
            raise _ProtocolViolation('nested FUTREND partial caller cannot change position side')
        return partial_exit.execute_futures_partial_tp(self, base, row, *args, services=self.services.partial_exit)

    def _recover_pending_partial_exit(self, base, row, curr):
        self._require_scope(base, row)
        return close.recover_futrend_pending_partial_exit(self, self.services.close, base, row, curr)

    def _position_age_minutes(self, row):
        return flow.futrend_position_age_minutes(row, now_utc=_Operation(self.io, 'service.now_utc'))

    def process_local_after(self):
        values = {}
        for name in sorted(self._observed_ram_fields):
            value = self.__dict__[name]
            values[name] = sorted(value) if type(value) is set else deepcopy(value)
        return values

    def __getattr__(self, name):
        ram = {'_signal_failures': 'signal_failures', '_vol_target_warned': 'vol_target_warned',
               '_noncrypto_held_warned': 'noncrypto_held_warned', '_short_hist_warned': 'short_hist_warned',
               '_claim_conflict_warned': 'claim_conflict_warned'}
        if name in ram:
            value = self.io.call('host.read_' + ram[name], (), {})
            if name.endswith('_warned') and name != '_vol_target_warned' and value is not None:
                value = set(value)
            setattr(self, name, value)
            self._observed_ram_fields.add(name)
            return value
        if name == 'safe_mode':
            present = self.io.call('host.read_safe_mode_present', (), {})
            value = _Reference('safe_mode', self.io) if present else None
            self.safe_mode = value
            return value
        if name == 'LIQ_REFRESH_INTERVAL_SEC':
            return self.io.call('host.read_liq_refresh_interval_sec', (), {})
        if name == '_close_fragment_recovery_blocked':
            value = self.io.call('host.read_close_fragment_recovery_blocked', (), {})
            return None if value is None else set(value)
        if name in self.attributes:
            return deepcopy(self.attributes[name])
        if name in {'_entry_pre_submit_allowed', '_entry_ticker', '_fetch_exchange_position',
                    '_finalize_simulated_entry_tca', '_is_in_cooldown', '_log_error',
                    '_mark_futures_entry_recovery_pending', '_new_simulated_entry_tca_pending',
                    '_get_contract_size', '_maybe_blacklist_bad_symbol',
                    '_warn_short_history', '_fallback_mark_price', '_note_price_unavailable',
                    '_clear_price_unavailable', '_trailing_audit_log_decision',
                    '_retry_pending_partial_accounting', '_record_offline_close'}:
            return _Operation(self.io, 'host.' + name)
        raise AttributeError(name)

    def C(self, key, default=None):
        if key not in self.config:
            raise _MissingInput('missing effective private policy operand')
        return self.config[key]

    def _f(self, key, default=0.0):
        try:
            value = float(self.C(key, default))
        except Exception:
            return default
        return value if math.isfinite(value) else default

    def _i(self, key, default=0):
        try:
            return int(self._f(key, float(default)))
        except (TypeError, ValueError, OverflowError):
            return default

    @staticmethod
    def _safe_float(value, default=0.0):
        if isinstance(value, bool):
            return default
        try:
            out = float(value)
            return out if math.isfinite(out) else default
        except Exception:
            return default

    def _bool_cfg(self, key, default=False):
        value = self.C(key, default)
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        return value.strip().lower() in ('1', 'true', 'yes', 'on') if isinstance(value, str) else bool(default)


class _IO:
    def __init__(self, decision, deadline, context_sha256):
        self.decision = deepcopy(decision)
        self.decision_sha256 = hashlib.sha256(canonical_json(self.decision)).hexdigest()
        self.requests, self.responses = Queue(maxsize=1), Queue(maxsize=1)
        self.stopped = threading.Event()
        self.deadline = deadline
        self.context_sha256 = context_sha256
        self.continuation_sha256 = context_sha256
        self.calls = 0
        self.last_request_sha256 = None

    def remaining(self):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('private caller replay time budget exceeded')
        return remaining

    def call(self, name, args, kwargs):
        result, request = self._exchange(name, args, kwargs)
        if name == 'service.with_network_retry':
            result = self._run_retry_callbacks(request, kwargs, result)
        elif isinstance(result, _InvokeCallback):
            raise _ProtocolViolation('private callback command has no bound original callback')
        if isinstance(result, BaseException):
            raise result
        return result

    def _run_retry_callbacks(self, request, kwargs, result):
        operation = kwargs.get('operation')
        limit = kwargs.get('max_attempts')
        if not callable(operation) or type(limit) is not int or not 1 <= limit <= 10:
            raise _ProtocolViolation('unsupported original retry callback contract')
        attempt = 0
        last_value, last_error = None, None
        while isinstance(result, _InvokeCallback):
            attempt += 1
            if attempt > limit:
                raise _ProtocolViolation('original retry callback exceeds its attempt limit')
            if attempt > 1 and last_error is None:
                raise _ProtocolViolation('original retry cannot repeat a successful callback')
            try:
                last_value = operation()
                last_error = None
                observation = {'status': 'returned', 'value': _encode(last_value)}
            except Exception as exc:
                last_error = exc
                observation = {'status': 'error', 'error_type': type(exc).__name__}
            result, _ = self._exchange('service.with_network_retry.callback_result',
                (request['sha256'], attempt), observation)
        if attempt == 0:
            raise _ProtocolViolation('original retry requires its observed callback invocation')
        if last_error is None:
            if isinstance(result, BaseException) or canonical_json(_encode(result)) != canonical_json(_encode(last_value)):
                raise _ProtocolViolation('original retry return differs from its successful callback')
        elif not isinstance(result, BaseException) or type(result) is not type(last_error):
            raise _ProtocolViolation('failed original retry must preserve its callback exception type')
        return result

    def _exchange(self, name, args, kwargs):
        if self.stopped.is_set():
            raise _Stop()
        self.calls += 1
        if self.calls > MAX_CALLS:
            raise ValueError('private caller request budget exceeded')
        request = build_request(service=name, args=_encode(args), kwargs=_encode(kwargs),
                   decision_event_id=self.decision['event_id'], ordinal=self.calls,
                   decision_sha256=self.decision_sha256, context_sha256=self.context_sha256,
                   continuation_sha256=self.continuation_sha256,
                   process_id=self.decision['process_id'],
                   state_generation=self.decision['state_generation'])
        digest = request['sha256']
        self.last_request_sha256 = digest
        self.requests.put(request, timeout=self.remaining())
        result = self.responses.get(timeout=self.remaining())
        if not isinstance(result, _Stop):
            result = _apply_output_effects(request, args, kwargs, result)
        if isinstance(result, _Stop):
            raise result
        return result, request


_PARTIAL_ARGUMENTS = ('curr', 'move_pct', 'pnl_pct_margin', 'entry', 'liq_price',
                      'margin', 'lev', 'pos_type')


def _validate_invocation(kind, facts, symbols):
    expected = {
        'private_scan': set(),
        'private_safety': {'symbol', 'row'},
        'private_entry': {'symbol', 'size_mult', 'entry_meta'},
        'private_close': {'symbol', 'row', 'reason'},
        'private_partial_tp': {'symbol', 'row', *_PARTIAL_ARGUMENTS},
        'private_partial_recovery': {'symbol', 'row', 'curr'},
    }
    if kind not in expected or set(facts) != expected[kind]:
        raise ValueError('invalid private caller invocation')
    if kind == 'private_scan':
        return
    if facts['symbol'] not in symbols:
        raise ValueError('invalid private caller invocation symbol')
    if kind == 'private_entry':
        if (type(facts['size_mult']) not in (int, float) or not math.isfinite(facts['size_mult'])
                or facts['size_mult'] < 0 or type(facts['entry_meta']) is not dict):
            raise ValueError('invalid private entry invocation')
    else:
        if type(facts['row']) is not dict:
            raise ValueError('private exit invocation needs its original row')
        if facts['row'].get('position_type') != 'LONG':
            raise ValueError('FUTREND replay requires an explicit LONG exit generation')
        if kind == 'private_close' and (type(facts['reason']) is not str or not 1 <= len(facts['reason']) <= 1024):
            raise ValueError('invalid private close reason')
        for name in ('curr',) if kind == 'private_partial_recovery' else _PARTIAL_ARGUMENTS[:-1] if kind == 'private_partial_tp' else ():
            if type(facts[name]) not in (int, float) or not math.isfinite(facts[name]):
                raise ValueError('private partial invocation needs finite original operands')
        if kind == 'private_partial_tp' and facts['pos_type'] != 'LONG':
            raise ValueError('invalid private partial position side')


def _execute_invocation(kind, facts, host, services):
    if kind == 'private_scan':
        return flow.run_futrend_scan(host, services.flow)
    base = facts['symbol'].partition('/')[0]
    if kind == 'private_safety':
        return flow.run_futrend_safety(host, services.flow, base, facts['row'])
    if kind == 'private_entry':
        return entry.run_futrend_open_position(host, services, base, facts['symbol'],
                                               facts['size_mult'], facts['entry_meta'])
    if kind == 'private_close':
        return close.run_futrend_close_position(host, services.close, base, facts['row'], facts['reason'])
    if kind == 'private_partial_recovery':
        return close.recover_futrend_pending_partial_exit(host, services.close, base, facts['row'], facts['curr'])
    return host._execute_partial_tp(base, facts['row'], *(facts[name] for name in _PARTIAL_ARGUMENTS))


def _validate_response_scope(request, value, symbols):
    if isinstance(value, BaseException):
        return
    bases = {symbol.partition('/')[0] for symbol in symbols}
    if request['service'] == 'state.get_all':
        if type(value) is not dict or set(value) - bases or any(type(row) is not dict for row in value.values()):
            raise ValueError('original held state leaves its declared symbol scope')
    if request['service'] == 'state.get' and request['args'][0] not in bases:
        raise ValueError('original state lookup leaves its declared symbol scope')
    if request['service'] == 'service.scan_base_order':
        original = request['args'][0]
        if (type(value) is not list or any(type(base) is not str for base in value)
                or len(value) != len(original) or len(set(value)) != len(value)
                or set(value) != set(original) or set(value) - bases):
            raise ValueError('original scan order must preserve its exact scoped permutation')


def simulate_futrend_private_calls(trace):
    validated = validate_trace(trace, expected_bot='FUTREND')
    data = validated.to_dict()
    if data['execution_model']['data'] != {'kind': MODEL, 'funding': 'unknown'}:
        raise ValueError('private caller replay requires its explicit original-response model')
    if (set(data['policy']['data']) != {'config'}
            or type(data['policy']['data']['config']) is not dict
            or set(data['inputs']['data']) != {'exchange', 'host_attributes'}
            or type(data['inputs']['data']['exchange']) is not dict
            or type(data['inputs']['data']['host_attributes']) is not dict
            or data['initial_state']['data'] != {'kind': 'external_state_responses_v1'}):
        raise ValueError('invalid private caller snapshot contract')
    reserved = {'simulation', 'BOT_NAME', 'BUY_PREFIX', 'C', 'state', 'ex', 'services', 'config', 'io',
                'label', 'attributes', '_shutdown_event'}
    if reserved & set(data['inputs']['data']['host_attributes']):
        raise ValueError('private host snapshot replaces reserved runtime wiring')
    attributes = data['inputs']['data']['host_attributes']
    if (set(attributes) - {'_SIM_TCA_PENDING_FIELD'}
            or ('_SIM_TCA_PENDING_FIELD' in attributes
                and (type(attributes['_SIM_TCA_PENDING_FIELD']) is not str
                     or not 1 <= len(attributes['_SIM_TCA_PENDING_FIELD']) <= 128))):
        raise ValueError('unsupported private host snapshot attributes')
    exchange = data['inputs']['data']['exchange']
    if (set(exchange) != {'id', 'markets'} or exchange['id'] != data['scope']['venue']
            or type(exchange['markets']) is not dict or set(exchange['markets']) != set(data['symbols'])):
        raise ValueError('private exchange metadata scope mismatch')
    context = {key: data[key] for key in ('scope', 'symbols', 'policy', 'execution_model',
               'initial_state', 'inputs', 'source_sha256', 'input_kind')}
    context_sha256 = hashlib.sha256(canonical_json(context)).hexdigest()
    history_sha256 = context_sha256
    worker, io, pending = None, None, None
    responses, outcomes, process_boundaries = [], [], []
    total_bytes = 0
    deadline = time.monotonic() + MAX_SECONDS

    def advance():
        nonlocal pending, worker, total_bytes
        try:
            result = io.requests.get(timeout=io.remaining())
        except Empty as exc:
            raise TimeoutError('private caller did not reach its next I/O boundary') from exc
        if result.get('done'):
            worker.join(timeout=io.remaining())
            if worker.is_alive():
                raise RuntimeError('private caller did not terminate')
            worker = None
            pending = None
            if result.get('error_type') == '_ProtocolViolation':
                raise ValueError('private original I/O recording violates its caller protocol')
            outcomes.append(result)
            total_bytes += len(canonical_json(result))
            if total_bytes > MAX_REPORT_BYTES:
                raise ValueError('private caller report byte budget exceeded')
        else:
            pending = result

    try:
        for event in data['events']:
            if time.monotonic() >= deadline:
                raise TimeoutError('private caller replay time budget exceeded')
            payload = event['payload']
            if event['kind'] == 'decision':
                if worker is not None:
                    raise ValueError('unsupported or overlapping private caller invocation')
                facts = deepcopy(payload['facts'])
                kind = payload['decision_type']
                _validate_invocation(kind, facts, data['symbols'])
                invocation_sha256 = hashlib.sha256(canonical_json({
                    'context': context_sha256, 'history': history_sha256,
                    'decision': event})).hexdigest()
                io = _IO(event, deadline, invocation_sha256)
                services = _Services(io)
                host = _Host(io, data, services)

                def execute(kind=kind, facts=facts, host=host, services=services, io=io,
                            event_id=event['event_id']):
                    outcome = {'done': True, 'decision_event_id': event_id,
                               'caller': kind, 'process_id': io.decision['process_id'],
                               'return_value': None, 'error_type': None}
                    try:
                        outcome['return_value'] = _encode(_execute_invocation(kind, facts, host, services))
                    except _Stop:
                        pass
                    except BaseException as exc:
                        outcome['error_type'] = type(exc).__name__
                    finally:
                        outcome['process_local_after'] = host.process_local_after()
                        io.requests.put(outcome, timeout=max(0.1, io.deadline - time.monotonic()))

                worker = threading.Thread(target=execute, name='futrend-private-replay', daemon=True)
                worker.start()
                advance()
            elif event['kind'] == 'process':
                if worker is not None:
                    raise ValueError('restart of a suspended private caller needs an original recovery checkpoint')
                boundary = {'event_id': event['event_id'], 'process_id': event['process_id'],
                    'previous_process_id': payload['previous_process_id'],
                    'checkpoint_id': payload['checkpoint_id'], 'checkpoint_verified': False}
                process_boundaries.append(boundary)
                total_bytes += len(canonical_json(boundary))
            elif event['kind'] == 'observation':
                if payload['observation_type'] != 'private_io':
                    raise ValueError('unsupported private caller observation')
                facts = payload['facts']
                if (pending is None or set(facts) != {'request_id', 'request_sha256', 'response'}
                        or facts['request_id'] != pending['request_id']
                        or facts['request_sha256'] != pending['sha256']):
                    raise ValueError('private I/O response does not bind the outstanding request')
                response = _decode(facts['response'])
                native = _validate_output_effects(pending, response)
                _validate_response_scope(pending, native, data['symbols'])
                if (payload['status'] != ('error' if isinstance(native, BaseException) else 'known')
                        or payload['received_ms'] is None or payload['read_ms'] is None):
                    raise ValueError('private I/O response needs its original observation status and receipt')
                responses.append({'request': deepcopy(pending), 'response_event_id': event['event_id']})
                total_bytes += len(canonical_json(responses[-1]))
                if len(responses) > MAX_CALLS:
                    raise ValueError('private caller response budget exceeded')
                io.continuation_sha256 = hashlib.sha256(canonical_json({
                    'previous': io.continuation_sha256, 'response': event})).hexdigest()
                io.responses.put(response, timeout=io.remaining())
                advance()
            else:
                raise ValueError('private caller trace kind needs a supported original producer contract')
            if total_bytes + len(canonical_json(pending)) > MAX_REPORT_BYTES:
                raise ValueError('private caller report byte budget exceeded')
            history_sha256 = hashlib.sha256(canonical_json({
                'previous': history_sha256, 'event': event})).hexdigest()
        if hashlib.sha256(canonical_json(trace)).hexdigest() != validated.sha256:
            raise ValueError('private caller input changed during evaluation')
        return {'schema_version': 1, 'kind': MODEL, 'status': 'NO_GO', 'research_only': True,
                'promotion_eligible': False, 'input_sha256': validated.sha256,
                'shared_actual_private_callers': ['scan', 'safety', 'entry', 'partial', 'close', 'partial_recovery'],
                'original_io_responses': responses,
                'pending_request': deepcopy(pending), 'outcomes': outcomes,
                'process_boundaries': process_boundaries, 'restart_checkpoint_verified': False,
                'caller_completed': worker is None and bool(outcomes)
                                    and all(value['error_type'] is None for value in outcomes),
                'full_runtime_execution_verified': False, 'inner_order_helper_parity_verified': False,
                'full_monitor_loop_parity_verified': False, 'inner_recovery_helpers_parity_verified': False,
                'inner_network_retry_policy_parity_verified': False,
                'process_state_authority': 'fresh_original_reads_and_actual_local_mutations_only',
                'original_state_first_ack_verified': False, 'original_accounting_first_ack_verified': False,
                'observed_trace_provenance_verified': False, 'historical_account_truth': False,
                'independent_oos_verified': False, 'state_authority': 'external_recorded_returns_only',
                'exception_messages_replayed': False,
                'physical_holdings': None, 'portfolio_equity_complete': False}
    finally:
        if worker is not None:
            io.stopped.set()
            try:
                io.responses.put_nowait(_Stop())
            except Exception:
                pass
            worker.join(timeout=2.0)
            if worker.is_alive():
                raise RuntimeError('private caller worker failed to stop')
