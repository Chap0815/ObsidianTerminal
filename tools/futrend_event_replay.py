"""Offline FUTREND caller replay with explicit execution and persistence receipts.

The policy runs on its own bounded worker so a database/order boundary can wait
for the next trace receipt without inventing an immediate fill or ACK. The
driver owns the event order. It never imports a runtime bot or opens an account.
"""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN
import hashlib
import math
from queue import Empty, Queue
import threading
import time
from types import SimpleNamespace

from trading import futures_math as fm
from trading.cooldown_policy import should_cooldown_after_exit
from trading.fee_math import safe_proportional_fee
from trading.futrend_execution_policy import (
    run_futrend_scan, run_futrend_safety, futrend_failed_entry_stop,
    futrend_pre_activation_giveback_stop, futrend_post_partial_trailing,
    futrend_position_age_minutes,
)
from trading.profit_experiments import position_age_minutes, time_decay_decision
from trading.safe_numeric import parse_ohlcv_closes, safe_stop_loss_pct, safe_liq_safety_pct
from trading.strategy_event_contract import canonical_json, validate_trace


MAX_REPLAY_SECONDS = 30.0
MAX_EFFECTS = 20_000
MAX_REPORT_BYTES = 12 * 1024 * 1024
_CONFIG = frozenset('''TREND_SMA_FAST TREND_SMA_SLOW TREND_CROSS_FAST TREND_CROSS_SLOW
TREND_VOTE_MIN TREND_EXIT_VOTE TREND_VOL_TARGET_LOOKBACK TREND_EXIT_STALE_LIMIT
TREND_VOL_TARGET MAX_OPEN_TRADES MAX_NEW_TRADES_PER_TICK POSITION_SIZE POSITION_SIZE_MAX
LEVERAGE INITIAL_STOP_LOSS LIQ_SAFETY_PCT FAILED_ENTRY_STOP_ENABLED FAILED_ENTRY_MAX_AGE_MIN
FAILED_ENTRY_MIN_MFE_PCT FAILED_ENTRY_LOSS_PCT PRE_ACTIVATION_GIVEBACK_STOP_ENABLED
PRE_ACTIVATION_MIN_MFE_PCT PRE_ACTIVATION_GIVEBACK_PCT BREAKEVEN_TRIGGER ACTIVATION_PROFIT
PARTIAL_SELL_PCT TRAILING_DISTANCE POST_PARTIAL_TRAILING_DISTANCE TIME_DECAY_MODE
TIME_DECAY_MAX_AGE_MINUTES TIME_DECAY_MIN_MFE_PCT COOLDOWN_AFTER_SL'''.split())


def _digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def _keys(value, names, label):
    if type(value) is not dict or set(value) != set(names.split()):
        raise ValueError('invalid FUTREND ' + label + ' fields')


def _number(value, label, *, minimum=0.0, positive=False, maximum=1e15):
    if (type(value) not in (int, float) or not math.isfinite(value)
            or not minimum <= value <= maximum or (positive and value <= 0)):
        raise ValueError('invalid FUTREND ' + label)
    return float(value)


class _ReplayStopped(BaseException):
    pass


class _State:
    def __init__(self, engine, positions):
        self.engine = engine
        self.rows = deepcopy(positions)

    def get_all(self):
        return deepcopy(self.rows)

    def get(self, base):
        return deepcopy(self.rows.get(base))

    def has(self, base):
        return base in self.rows or any(
            op['base'] == base and op['action'] == 'entry' and not op['resolved']
            for op in self.engine.operations.values())

    def count(self):
        return len(set(self.rows) | {op['base'] for op in self.engine.operations.values()
                                  if op['action'] == 'entry' and not op['resolved']})

    def update_many(self, base, fields, **_kw):
        return self.engine.write_state(base, fields, self.get(base))


class _Caller:
    BOT_NAME = 'FUTREND'

    def __init__(self, engine):
        self.engine = engine
        self.simulation = engine.data['scope']['mode'] == 'SIM'
        self.ex = object()
        self.state = engine.state
        self.safe_mode = SimpleNamespace(is_active=lambda: self._gate('safe_mode'))
        self._shutdown_event = threading.Event()
        self._signal_failures = deepcopy(engine.initial['signal_failures'])
        self.ticker_cache = SimpleNamespace(get=self._ticker)

    def C(self, key, default=None):
        if key not in self.engine.config:
            raise ValueError('missing effective FUTREND policy operand')
        return self.engine.config[key]

    @staticmethod
    def _safe_float(value, default=0.0):
        if isinstance(value, bool):
            return default
        try:
            result = float(value)
            return result if math.isfinite(result) else default
        except (TypeError, ValueError, OverflowError):
            return default

    def _f(self, key, default=0.0):
        # Config coercion intentionally differs from position coercion in the
        # runtime: float(True) is accepted here, while _safe_float rejects it.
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

    def _bool_cfg(self, key, default=False):
        value = self.C(key, default)
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        return value.strip().lower() in ('1', 'true', 'yes', 'on') if isinstance(value, str) else bool(default)

    def _position_age_minutes(self, row):
        return futrend_position_age_minutes(row, now_utc=self.engine.now_utc())

    _failed_entry_stop_hit = futrend_failed_entry_stop
    _pre_activation_giveback_stop_hit = futrend_pre_activation_giveback_stop
    _post_partial_trailing = futrend_post_partial_trailing

    @staticmethod
    def _bars_needed(params):
        from trading.futrend_flow_helpers import futrend_bars_needed
        return futrend_bars_needed(params)

    def _gate(self, key):
        value = self.engine.observation('gates')['facts'].get(key)
        if type(value) is not bool:
            raise ValueError('missing explicit FUTREND gate operand')
        return value

    def _build_universe(self):
        observation = self.engine.observation('universe')
        rows = observation['facts'].get('symbols')
        if (type(rows) is not list or len(set(rows)) != len(rows)
                or not set(rows) <= set(self.engine.data['symbols'])):
            raise ValueError('invalid FUTREND ordered universe')
        return {self.engine.base(symbol): symbol for symbol in rows}

    def _fetch_closes(self, full, need):
        item = self.engine.observation('bars', full, allow_unknown=True)
        if item['status'] != 'known':
            return None
        facts = item['facts']
        _keys(facts, 'symbol timeframe rows', 'bar window')
        if facts['timeframe'] != '4h' or type(facts['rows']) is not list or len(facts['rows']) > 4000:
            raise ValueError('invalid FUTREND consumed bar window')
        # The runtime validates every returned close before its closed-bar
        # parser, including the still-forming final row.
        for bar in facts['rows']:
            if (type(bar) not in (list, tuple) or len(bar) < 5
                    or type(bar[4]) not in (int, float) or not math.isfinite(bar[4]) or bar[4] <= 0):
                return None
        return parse_ohlcv_closes(facts['rows'], expected_interval_ms=14_400_000,
                                 now_ms=self.engine.now_ms)

    def _ticker(self, _exchange, full, **_kw):
        item = self.engine.observation('quote', full)
        if not self._usable_quote(item):
            raise ValueError('unavailable FUTREND quote receipt')
        return dict(item['facts']['ticker'])

    def _usable_quote(self, item):
        return (item['status'] == 'known' and item['received_ms'] is not None
                and item['read_ms'] is not None
                and self.engine.now_ms - item['received_ms'] <= self.engine.inputs['max_quote_age_ms']
                and self.engine.now_ms - item['read_ms'] <= self.engine.inputs['max_quote_age_ms']
                and not (self.engine.data['input_kind'] == 'synthetic' and item['source_ms'] is not None
                         and item['source_ms'] > self.engine.now_ms))

    def _fallback_mark_price(self, full):
        item = self.engine.observation('quote', full, allow_unknown=True)
        if not self._usable_quote(item):
            return 0.0
        return item['facts'].get('fallback_mark', 0.0)

    def _is_in_cooldown(self, base):
        if base in self.engine.unknown_cooldowns:
            raise ValueError('realized costs do not qualify a cooldown outcome')
        return self.engine.cooldowns.get(base, 0) > self.engine.now_ms

    def _handle_exit_recovery_gate(self, base, _row):
        return any(op['base'] == base and not op['resolved'] for op in self.engine.operations.values())

    def _recover_pending_partial_exit(self, base, row, _curr):
        return self._handle_exit_recovery_gate(base, row)

    def _open_position(self, base, full, size_mult=1.0, entry_meta=None):
        if not self._gate('entry_allowed') or self._handle_exit_recovery_gate(base, None):
            return
        if self.engine.state.has(base):
            return
        market = self.engine.inputs['markets'][full]
        quote = self._ticker(self.ex, full)
        price = self._safe_float(quote.get('last'), 0.0) or self._safe_float(quote.get('close'), 0.0)
        if price <= 0:
            return
        leverage = max(1.0, min(6.0, self._f('LEVERAGE', 1.0)))
        margin = self._f('POSITION_SIZE', 20.0) * max(0.0, size_mult)
        cap = self._f('POSITION_SIZE_MAX', 0.0)
        if cap > 0:
            margin = min(margin, cap)
        amount = self.engine.round_amount(margin * leverage / price / market['contract_size'], market)
        if not self.engine.meets_limits(amount, price, market):
            return
        self.engine.request_order(base, 'entry', amount, margin=margin, leverage=leverage,
                                  reason='Trend-Entry', entry_meta=entry_meta)

    def _close_position(self, base, row, reason):
        self.engine.request_order(base, 'close', row['amount'], reason=reason)

    def _execute_partial_tp(self, base, row, curr, *_args):
        market = self.engine.inputs['markets'][self.engine.full(base)]
        amount = self.engine.round_amount(row['amount'] * self._f('PARTIAL_SELL_PCT', 0.0), market)
        remaining = row['amount'] - amount
        if not (0 < amount < row['amount'] and self.engine.meets_limits(amount, curr, market)
                and self.engine.meets_limits(remaining, curr, market)):
            self.engine.write_state(base, {'break_even': True}, row)
            return False
        return self.engine.request_order(base, 'partial', amount, reason='Partial Take-Profit')

    def _warn_short_history(self, *_args, **_kwargs):
        pass

    def _log_error(self, context, exc):
        self.engine.problems.add('caller_error:' + type(exc).__name__)

    def _note_price_unavailable(self, _base):
        self.engine.problems.add('quote_unavailable')

    def _clear_price_unavailable(self, _base):
        pass

    def _trailing_audit_log_decision(self, _base, _audit):
        return None


class _Engine:
    def __init__(self, data):
        self.data = data
        if data['scope']['market_type'] != 'swap' or any(
                symbol != self.full(self.base(symbol)) for symbol in data['symbols']):
            raise ValueError('FUTREND replay requires canonical USDT swap symbols')
        _keys(data['policy']['data'], 'config', 'policy')
        self.config = data['policy']['data']['config']
        if type(self.config) is not dict or set(self.config) != _CONFIG:
            raise ValueError('FUTREND replay requires the complete effective policy snapshot')
        for key, value in self.config.items():
            if key == 'TIME_DECAY_MODE':
                if value not in ('off', 'shadow', 'enforce'):
                    raise ValueError('invalid time decay mode')
            elif type(value) not in (int, float, bool) or not math.isfinite(value):
                raise ValueError('invalid effective FUTREND policy value')
        for key in ('TREND_SMA_FAST', 'TREND_SMA_SLOW', 'TREND_CROSS_FAST', 'TREND_CROSS_SLOW'):
            if type(self.config[key]) is not int or not 1 <= self.config[key] <= 2000:
                raise ValueError('invalid effective FUTREND history policy')
        self.inputs = data['inputs']['data']
        _keys(self.inputs, 'markets max_quote_age_ms', 'inputs')
        _number(self.inputs['max_quote_age_ms'], 'quote age', positive=True, maximum=600000)
        if type(self.inputs['markets']) is not dict or set(self.inputs['markets']) != set(data['symbols']):
            raise ValueError('FUTREND market scope mismatch')
        for market in self.inputs['markets'].values():
            _keys(market, 'contract_size quantity_step min_amount min_cost maintenance_margin_rate is_crypto', 'market')
            for key in ('contract_size', 'quantity_step', 'min_amount', 'min_cost', 'maintenance_margin_rate'):
                _number(market[key], key, positive=key in ('contract_size', 'quantity_step'))
            if type(market['is_crypto']) is not bool:
                raise ValueError('invalid crypto classification operand')
        self.model = data['execution_model']['data']
        _keys(self.model, 'kind funding', 'execution model')
        if self.model['kind'] != 'explicit_fill_receipts_v1' or self.model['funding'] not in ('unknown', 'explicit_zero_scenario'):
            raise ValueError('unsupported FUTREND execution model')
        if self.model['funding'] == 'explicit_zero_scenario' and data['input_kind'] != 'synthetic':
            raise ValueError('zero funding scenario is not observed funding evidence')
        self.initial = data['initial_state']['data']
        _keys(self.initial, 'positions cooldowns signal_failures', 'initial state')
        if any(type(self.initial[key]) is not dict for key in self.initial):
            raise ValueError('invalid initial FUTREND state')
        bases = {self.base(symbol) for symbol in data['symbols']}
        if any(not set(self.initial[key]) <= bases for key in self.initial):
            raise ValueError('initial FUTREND symbol scope mismatch')
        for base, row in self.initial['positions'].items():
            allowed = set('''buy amount original_amount invested_usdt leverage position_type entry_id
                contract_size buy_time opened_at highest lowest entry_fee_remaining initial_liq_distance
                liquidation_price adopted provisional entry_price_unverified be_active be_price break_even
                partial_sold time_decay_shadow_seen max_profit_pct min_profit_pct max_profit_usdt
                min_profit_usdt last_price liq_next_check_at accounting_pending_partials'''.split())
            if type(row) is not dict or not set(row) <= allowed:
                raise ValueError('unsupported initial FUTREND position fields')
            if any(row.get(key) for key in ('accounting_pending_partials', 'provisional', 'entry_price_unverified')):
                raise ValueError('initial private recovery requires an original supported checkpoint')
            for key in ('buy', 'amount', 'original_amount', 'invested_usdt', 'leverage'):
                _number(row.get(key), 'initial position ' + key, positive=True)
            if row.get('position_type') != 'LONG' or type(row.get('entry_id')) is not str or not row['entry_id']:
                raise ValueError('FUTREND positions require an explicit LONG generation')
            if row['amount'] > row['original_amount']:
                raise ValueError('initial FUTREND remainder exceeds original quantity')
            if row.get('entry_fee_remaining') is not None:
                _number(row['entry_fee_remaining'], 'initial entry fee', minimum=-1e15)
        for value in self.initial['cooldowns'].values():
            _number(value, 'initial cooldown')
        for value in self.initial['signal_failures'].values():
            if type(value) is not int or not 0 <= value <= 10000:
                raise ValueError('invalid initial signal failure count')
        self.operations = {}
        self.entry_generations = {row['entry_id']: 'initial' for row in self.initial['positions'].values()}
        if len(self.entry_generations) != len(self.initial['positions']):
            raise ValueError('initial FUTREND position generations must be unique')
        self.fragments = {}
        self.fill_event_ids = {}
        self.state_fill_sequence = {}
        self.observations = {}
        self.state = _State(self, self.initial['positions'])
        self.physical = deepcopy(self.initial['positions'])
        self.cooldowns = deepcopy(self.initial['cooldowns'])
        self.unknown_cooldowns = set()
        self.problems = set()
        self.now_ms = 0
        self.current = None
        self.pending = None
        self.worker = None
        self.effect_count = 0
        self.requests, self.responses = Queue(maxsize=1), Queue(maxsize=1)
        self.deadline = time.monotonic() + MAX_REPLAY_SECONDS
        self.host = _Caller(self)
        self.services = self.make_services()

    @staticmethod
    def base(full):
        return full.partition('/')[0]

    def full(self, base):
        return base + '/USDT:USDT'

    def now_utc(self):
        return datetime.fromtimestamp(self.now_ms / 1000, timezone.utc)

    def remaining(self):
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise TimeoutError('FUTREND replay time budget exceeded')
        return seconds

    @staticmethod
    def round_amount(amount, market):
        step = Decimal(str(market['quantity_step']))
        return float((Decimal(str(amount)) / step).to_integral_value(rounding=ROUND_DOWN) * step)

    @staticmethod
    def meets_limits(amount, price, market):
        return amount > 0 and amount >= market['min_amount'] and amount * market['contract_size'] * price >= market['min_cost']

    def observation(self, kind, symbol=None, *, allow_unknown=False):
        value = self.observations.get((kind, symbol))
        if value is None:
            self.problems.add('missing_observation:' + kind)
            raise ValueError('missing FUTREND decision input')
        if value['status'] != 'known' and not allow_unknown:
            self.problems.add('unknown_observation:' + kind)
            raise ValueError('unknown FUTREND decision input')
        return value

    def effect(self, kind, facts):
        self.effect_count += 1
        if self.effect_count > MAX_EFFECTS:
            raise RuntimeError('FUTREND effect count budget exceeded')
        request_id = 'request.' + _digest([self.current['event_id'], self.effect_count])[:32]
        request = {'request_id': request_id, 'kind': kind, 'decision_event_id': self.current['event_id'],
                   'decision_payload_sha256': _digest(self.current['payload']), 'facts': deepcopy(facts)}
        self.requests.put(request, timeout=self.remaining())
        result = self.responses.get(timeout=self.remaining())
        if isinstance(result, _ReplayStopped):
            raise result
        return result

    def write_state(self, base, fields, expected):
        return self.effect('state_update', {'base': base, 'fields': deepcopy(fields),
                                           'entry_id': (expected or {}).get('entry_id')})

    def request_order(self, base, action, amount, **extra):
        answer = self.effect('execution', {'base': base, 'action': action, 'amount': amount,
                                           'entry_id': self.state.rows.get(base, {}).get('entry_id'), **extra})
        return bool(answer)

    def make_services(self):
        def same(left, right):
            return bool(left and right and left.get('entry_id') and left.get('entry_id') == right.get('entry_id'))

        def update(state, base, fields, expected):
            if not same(state.get(base), expected):
                return False
            return self.write_state(base, fields, expected)

        def persist_be(_host, base, row, price):
            if price is None:
                return True
            fields = {'be_active': True, 'be_price': price}
            success = self.write_state(base, fields, row)
            if success:
                row.update(fields)
            return success

        @contextmanager
        def close_lock(*_args, **_kwargs):
            yield self.host._gate('close_lock_acquired')

        return SimpleNamespace(
            log_event=lambda *_a, **_kw: None, log_struct=lambda *_a, **_kw: None,
            is_bot_paused=lambda *_a, **_kw: (self.host._gate('paused'), 'declared_trace_gate'),
            is_blacklisted=lambda base, *_a: base in self.observation('gates')['facts']['blacklisted'],
            is_crypto_base=lambda base: self.inputs['markets'][self.full(base)]['is_crypto'],
            state_exposure_count=lambda state: state.count(), upsert_futures_state=lambda **_kw: None,
            same_position_generation=same, update_many_if_current=update,
            price_move_pct=fm.price_move_pct, calc_unrealized_pnl=fm.calc_unrealized_pnl,
            calc_liquidation_price=fm.calc_liquidation_price,
            distance_to_liquidation_pct=fm.distance_to_liquidation_pct,
            liq_buffer_consumed_pct=fm.liq_buffer_consumed_pct,
            get_exchange_liq_price=lambda _ex, symbol, **_kw: self.observation('quote', symbol)['facts'].get('exchange_liq_price', 0.0),
            get_maintenance_margin_rate=lambda _ex, symbol: self.inputs['markets'][symbol]['maintenance_margin_rate'],
            futures_contract_size_or_none=lambda _ex, symbol: self.inputs['markets'][symbol]['contract_size'],
            trailing_stop_hit=fm.trailing_stop_hit, breakeven_stop_hit=fm.breakeven_stop_hit,
            fee_buffered_breakeven=fm.fee_buffered_breakeven, persist_breakeven_transition=persist_be,
            position_age_minutes=lambda value: position_age_minutes(value, now=self.now_utc()),
            time_decay_decision=time_decay_decision, close_lock=close_lock,
            safe_stop_loss_pct=safe_stop_loss_pct, safe_liq_safety_pct=safe_liq_safety_pct,
            wall_time=lambda: self.now_ms / 1000,
            liq_refresh_active=lambda _host, _base, row, _interval: row.get('liq_next_check_at', 0) > self.now_ms / 1000,
            position_contract_size=lambda _host, full, row, _fallback: row.get('contract_size', self.inputs['markets'][full]['contract_size']),
        )

    def start(self, event, observations):
        if self.worker is not None:
            raise ValueError('overlapping FUTREND policy invocations require an explicit supported continuation')
        self.current = event
        for (kind, symbol), item in observations.items():
            facts = item['facts']
            if kind == 'gates':
                _keys(facts, 'safe_mode paused entry_allowed blacklisted close_lock_acquired', 'gate observations')
                if any(type(facts[key]) is not bool for key in ('safe_mode', 'paused', 'entry_allowed', 'close_lock_acquired')):
                    raise ValueError('invalid FUTREND gate observation')
                if (type(facts['blacklisted']) is not list
                        or any(type(base) is not str or self.full(base) not in self.data['symbols'] for base in facts['blacklisted'])):
                    raise ValueError('invalid FUTREND blacklist observation')
            elif kind == 'quote':
                if (symbol not in self.data['symbols'] or set(facts) - {'symbol', 'ticker', 'fallback_mark', 'exchange_liq_price'}
                        or type(facts.get('ticker')) is not dict or set(facts['ticker']) - {'last', 'close'}):
                    raise ValueError('invalid FUTREND quote fields')
                for value in facts['ticker'].values():
                    if value is not None:
                        _number(value, 'quote price')
                for key in ('fallback_mark', 'exchange_liq_price'):
                    if key in facts:
                        _number(facts[key], 'quote ' + key)
            elif kind not in ('bars', 'universe'):
                raise ValueError('unsupported FUTREND observation kind')
        self.observations = observations
        decision = event['payload']
        kind = decision['decision_type']
        if kind not in ('scan', 'monitor'):
            raise ValueError('unsupported FUTREND decision kind')
        if kind == 'scan':
            _keys(decision['facts'], '', 'scan decision')
            call = lambda: run_futrend_scan(self.host, self.services)
        else:
            _keys(decision['facts'], 'symbol entry_id', 'monitor decision')
            symbol = decision['facts']['symbol']
            if symbol not in self.data['symbols']:
                raise ValueError('FUTREND monitor symbol out of scope')
            base = self.base(symbol)
            row = self.state.get(base)
            if not row or row['entry_id'] != decision['facts']['entry_id']:
                raise ValueError('FUTREND monitor generation mismatch')
            call = lambda: run_futrend_safety(self.host, self.services, base, row)

        def execute():
            outcome = {'kind': 'done', 'error': None}
            try:
                call()
            except _ReplayStopped:
                pass
            except BaseException as exc:
                outcome['error'] = type(exc).__name__
            finally:
                self.requests.put(outcome, timeout=max(0.1, self.deadline - time.monotonic()))

        self.worker = threading.Thread(target=execute, name='futrend-offline-policy', daemon=True)
        self.worker.start()
        self.advance()

    def advance(self, response=None, *, resume=False):
        if resume:
            self.responses.put(response, timeout=self.remaining())
        try:
            request = self.requests.get(timeout=self.remaining())
        except Empty as exc:
            raise TimeoutError('FUTREND policy worker did not reach its next boundary') from exc
        if request['kind'] == 'done':
            self.worker.join(timeout=self.remaining())
            self.worker = None
            self.pending = None
            if request['error']:
                raise ValueError('FUTREND caller failed: ' + request['error'])
            return
        self.pending = request
        if request['kind'] == 'execution':
            facts = request['facts']
            operation = {**deepcopy(facts), 'request_id': request['request_id'],
                         'intent_id': request['request_id'], 'order_id': None, 'status': None,
                         'fills': [], 'resolved': False, 'unknown_returned': False,
                         'decision_event_id': request['decision_event_id']}
            self.operations[operation['intent_id']] = operation

    def order(self, event):
        payload = event['payload']
        op = self.operations.get(payload['intent_id'])
        if not op:
            raise ValueError('FUTREND order has no pending caller request')
        if op['resolved']:
            if op.get('last_order_sha256') == _digest(payload):
                return
            raise ValueError('FUTREND resolved order cannot change')
        expected_side = 'BUY' if op['action'] == 'entry' else 'SELL'
        if (payload['position_side'] != 'LONG' or payload['side'] != expected_side
                or payload['symbol'] != self.full(op['base']) or payload['quantity_unit'] != 'contracts'
                or payload['reduce_only'] != (op['action'] != 'entry')
                or payload['facts'].get('requested_quantity') != op['amount']):
            raise ValueError('FUTREND order does not match the caller request')
        if op['order_id'] is not None and payload['order_id'] != op['order_id']:
            raise ValueError('FUTREND order identity changed')
        if op.get('entry_id') is not None and payload['entry_id'] != op['entry_id']:
            raise ValueError('FUTREND order changed position generation')
        facts = payload['facts']
        if set(facts) - {'requested_quantity', 'cumulative_filled_quantity'}:
            raise ValueError('unsupported FUTREND order facts')
        cumulative = facts.get('cumulative_filled_quantity')
        if cumulative is not None:
            _number(cumulative, 'cumulative filled quantity', maximum=op['amount'])
        if payload['status'] == 'canceled' and cumulative is None:
            raise ValueError('canceled FUTREND order requires cumulative filled quantity')
        if payload['status'] in ('not_submitted', 'rejected'):
            if op['fills'] or cumulative not in (None, 0):
                raise ValueError('nonexecuted FUTREND order cannot contain fills')
            cumulative = 0.0
        elif payload['status'] == 'filled':
            if cumulative is not None and not math.isclose(cumulative, op['amount'], rel_tol=1e-12, abs_tol=0.0):
                raise ValueError('filled FUTREND order cumulative quantity mismatch')
            cumulative = op['amount']
        already_filled = math.fsum(self.fragments[key]['payload']['amount'] for key in op['fills'])
        if cumulative is not None and cumulative + op['amount'] * 1e-12 < already_filled:
            raise ValueError('FUTREND cumulative order quantity precedes accepted fills')
        if op['status'] in ('filled', 'canceled', 'not_submitted', 'rejected'):
            if payload['status'] != op['status'] or cumulative != op.get('terminal_filled_quantity'):
                raise ValueError('FUTREND confirmed terminal order cannot regress or change quantity')
        if op['action'] == 'entry':
            owner = self.entry_generations.get(payload['entry_id'])
            if owner is not None and owner != op['intent_id']:
                raise ValueError('FUTREND entry generation was already reserved by another campaign')
            self.entry_generations[payload['entry_id']] = op['intent_id']
        op['terminal_filled_quantity'] = cumulative
        op['last_order_sha256'] = _digest(payload)
        op['order_id'], op['status'], op['entry_id'] = payload['order_id'], payload['status'], payload['entry_id']
        if op['status'] == 'outcome_unknown' and not op['unknown_returned']:
            op['unknown_returned'] = True
            self.advance(True, resume=True)
        self.finish_operation(op)

    def fill(self, event):
        payload = event['payload']
        _keys(payload['facts'], 'execution_ms execution_interval_ms', 'execution time')
        execution_ms = payload['facts']['execution_ms']
        if type(execution_ms) is not int or not 0 <= execution_ms <= self.now_ms:
            raise ValueError('invalid FUTREND original execution time')
        interval = payload['facts']['execution_interval_ms']
        if interval is not None:
            if (type(interval) is not list or len(interval) != 2
                    or any(type(value) is not int or value < 0 for value in interval)
                    or not interval[0] <= execution_ms <= interval[1] <= self.now_ms):
                raise ValueError('invalid FUTREND execution time interval')
        elif self.data['input_kind'] != 'synthetic':
            raise ValueError('observed execution needs an explicit clock interval')
        identity = payload['fill_id']
        self.fill_event_ids[event['event_id']] = identity
        if identity in self.fragments:
            return
        op = self.operations.get(payload['intent_id'])
        if (not op or op['resolved'] or payload['order_id'] != op['order_id']
                or payload['entry_id'] != op['entry_id'] or payload['position_side'] != 'LONG'
                or payload['side'] != ('BUY' if op['action'] == 'entry' else 'SELL')):
            raise ValueError('FUTREND fill identity mismatch')
        if payload['price'] is None or payload['contract_size'] is None:
            raise ValueError('FUTREND physical replay requires bound fill price and contract size')
        if payload['contract_size'] != self.inputs['markets'][payload['symbol']]['contract_size']:
            raise ValueError('FUTREND fill contract size mismatch')
        total = math.fsum(self.fragments[key]['payload']['amount'] for key in op['fills']) + payload['amount']
        if total > op['amount'] + op['amount'] * 1e-12:
            raise ValueError('FUTREND overfill exceeds requested contracts')
        terminal = op.get('terminal_filled_quantity')
        if (op['status'] in ('filled', 'canceled', 'not_submitted', 'rejected') and terminal is not None
                and total > terminal + op['amount'] * 1e-12):
            raise ValueError('FUTREND fill exceeds terminal cumulative quantity')
        base = op['base']
        amount, price = payload['amount'], payload['price']
        before = deepcopy(self.physical.get(base))
        durable = self.state.rows.get(base)
        if before is not None and durable is not None and before['entry_id'] == durable['entry_id']:
            money_fields = {'buy', 'amount', 'original_amount', 'invested_usdt', 'leverage',
                            'entry_fee_remaining', 'entry_id', 'contract_size', 'buy_time', 'opened_at'}
            before.update({key: deepcopy(value) for key, value in durable.items() if key not in money_fields})
        fee = payload['fee']['amount'] if payload['fee']['currency'] == 'USDT' else None
        if op['action'] == 'entry':
            if before is None:
                row = {'buy': price, 'amount': amount, 'original_amount': amount,
                       'invested_usdt': amount * payload['contract_size'] * price / op['leverage'],
                       'leverage': op['leverage'], 'position_type': 'LONG', 'entry_id': op['entry_id'],
                       'contract_size': payload['contract_size'], 'highest': price, 'lowest': price,
                       'buy_time': self.now_utc().isoformat(), 'entry_fee_remaining': fee,
                       'initial_liq_distance': 100.0 / op['leverage']}
            else:
                previous = before['amount']
                row = before
                row['buy'] = (previous * row['buy'] + amount * price) / (previous + amount)
                row['amount'] += amount
                row['original_amount'] += amount
                row['invested_usdt'] += amount * payload['contract_size'] * price / op['leverage']
                row['entry_fee_remaining'] = (row['entry_fee_remaining'] + fee
                                              if row.get('entry_fee_remaining') is not None and fee is not None else None)
            gross, entry_fee, net = 0.0, 0.0, None
        else:
            if (before is None or before['entry_id'] != op['entry_id']
                    or amount > before['amount'] + before['amount'] * 1e-12):
                raise ValueError('FUTREND reducing fill has no matching physical remainder')
            row = deepcopy(before)
            ratio = amount / before['amount']
            gross = amount * payload['contract_size'] * (price - before['buy'])
            entry_fee = (safe_proportional_fee(before['entry_fee_remaining'], amount, before['amount'])
                         if before.get('entry_fee_remaining') is not None else None)
            funding = 0.0 if self.model['funding'] == 'explicit_zero_scenario' else None
            net = gross - fee - entry_fee - funding if None not in (fee, entry_fee, funding) else None
            row['amount'] = (0.0 if math.isclose(amount, before['amount'], rel_tol=1e-12, abs_tol=0.0)
                             else max(0.0, before['amount'] - amount))
            row['invested_usdt'] *= max(0.0, 1.0 - ratio)
            row['entry_fee_remaining'] = (before['entry_fee_remaining'] - entry_fee if entry_fee is not None else None)
            if op['action'] == 'partial':
                row['partial_sold'] = True
                row['break_even'] = True
        self.physical[base] = row
        fragment = {'payload': deepcopy(payload), 'event_id': event['event_id'], 'executed_ms': execution_ms,
                    'fill_sequence': event['sequence'],
                    'after_row': deepcopy(row), 'state_acked': False, 'accounting_acked': False,
                    'gross_profit_usdt': gross, 'allocated_entry_fee_usdt': entry_fee,
                    'exit_fee_usdt': fee, 'net_profit_usdt': net}
        self.fragments[identity] = fragment
        op['fills'].append(identity)

    def receipt(self, event):
        payload = event['payload']
        state = payload['state']
        if self.pending and self.pending['kind'] == 'state_update' and payload['facts'].get('request_id') == self.pending['request_id']:
            if event['kind'] != 'state_receipt' or payload['for_event_id'] != self.pending['decision_event_id']:
                raise ValueError('FUTREND state receipt targets the wrong caller boundary')
            if state == 'PENDING':
                return
            request = self.pending['facts']
            row = self.state.rows.get(request['base'])
            success = state == 'ACKED' and row is not None and row['entry_id'] == request['entry_id']
            if success:
                row.update(deepcopy(request['fields']))
            self.advance(success, resume=True)
            return
        fragment = self.fragments.get(self.fill_event_ids.get(payload['for_event_id']))
        if fragment is None:
            raise ValueError('FUTREND receipt has no original fill or state request')
        if state != 'ACKED':
            if state == 'CONFLICT':
                self.problems.add('persistence_conflict')
            return
        key = 'state_acked' if event['kind'] == 'state_receipt' else 'accounting_acked'
        if fragment[key]:
            return
        fragment[key] = True
        op = self.operations[fragment['payload']['intent_id']]
        if key == 'state_acked' and fragment['fill_sequence'] > self.state_fill_sequence.get(op['base'], 0):
            row = self.state.rows.get(op['base'])
            if row is None:
                self.state.rows[op['base']] = deepcopy(fragment['after_row'])
            else:
                if row['entry_id'] != op['entry_id']:
                    raise ValueError('FUTREND fill state ACK changed position generation')
                fields = {'buy', 'amount', 'original_amount', 'invested_usdt', 'leverage',
                          'contract_size', 'entry_fee_remaining', 'partial_sold', 'break_even'}
                row.update({name: deepcopy(value) for name, value in fragment['after_row'].items() if name in fields})
            self.state_fill_sequence[op['base']] = fragment['fill_sequence']
        self.finish_operation(op)

    def finish_operation(self, op):
        if op['status'] not in ('filled', 'not_submitted', 'rejected', 'canceled'):
            return
        if any(not self.fragments[key]['state_acked'] or not self.fragments[key]['accounting_acked'] for key in op['fills']):
            return
        total = math.fsum(self.fragments[key]['payload']['amount'] for key in op['fills'])
        expected = op.get('terminal_filled_quantity')
        if expected is None or not math.isclose(total, expected, rel_tol=1e-12, abs_tol=0.0):
            return
        op['resolved'] = True
        base = op['base']
        if op['action'] != 'entry' and total > 0 and self.physical[base]['amount'] == 0.0:
            self.physical.pop(base)
            self.state.rows.pop(base, None)
            profits = [self.fragments[key]['net_profit_usdt'] for key in op['fills']]
            net = math.fsum(profits) if all(value is not None for value in profits) else float('nan')
            if not math.isfinite(net):
                self.unknown_cooldowns.add(base)
                self.problems.add('cooldown_outcome_unknown')
            if should_cooldown_after_exit(op['reason'], net):
                minutes = int(float(self.config['COOLDOWN_AFTER_SL'] or 0))
                if minutes > 0:
                    close_ms = max(self.fragments[key]['executed_ms'] for key in op['fills'])
                    self.cooldowns[base] = close_ms + minutes * 60_000
        if self.pending and self.pending['request_id'] == op['request_id']:
            self.advance(total > 0, resume=True)

    def stop(self):
        if self.worker is not None:
            try:
                self.responses.put_nowait(_ReplayStopped())
            except Exception:
                pass
            self.worker.join(timeout=2.0)
            if self.worker.is_alive():
                raise RuntimeError('FUTREND policy worker did not stop')
            self.worker = None


def simulate_futrend_events(trace: dict) -> dict:
    """Replay one declared trace; no observed-fill reuse for strategy variants."""
    validated = validate_trace(trace, expected_bot='FUTREND')
    data = validated.to_dict()
    if data['execution_model']['data'].get('kind') == 'actual_private_caller_receipts_v1':
        from tools.futrend_caller_replay import simulate_futrend_private_calls
        return simulate_futrend_private_calls(trace)
    engine = _Engine(data)
    events = {event['event_id']: event for event in engine.data['events']}
    frames = []
    frame_bytes = 0
    receipts = set()
    try:
        for event in engine.data['events']:
            engine.remaining()
            engine.now_ms = event['time']['event_ms']
            payload = event['payload']
            kind = event['kind']
            if kind == 'decision':
                observations = {}
                for identity in payload['input_event_ids']:
                    observed = events[identity]['payload']
                    symbol = observed['facts'].get('symbol')
                    key = observed['observation_type'], symbol
                    if key in observations:
                        raise ValueError('ambiguous FUTREND decision observations')
                    observations[key] = deepcopy(observed)
                engine.start(event, observations)
            elif kind == 'order':
                engine.order(event)
            elif kind == 'fill':
                engine.fill(event)
            elif kind in ('state_receipt', 'accounting_receipt'):
                if payload['receipt_id'] not in receipts:
                    engine.receipt(event)
                    receipts.add(payload['receipt_id'])
            elif kind == 'process':
                if engine.worker is not None:
                    raise ValueError('restart at a suspended caller needs a recorded durable checkpoint')
                # A restart retains ledger facts and unresolved recovery barriers.
                engine.host._signal_failures.clear()
            elif kind == 'policy':
                raise ValueError('FUTREND policy changes require a separately bound evaluation')
            frame = {'event_id': event['event_id'], 'kind': kind,
                     'pending_request': deepcopy(engine.pending),
                     'durable_positions': deepcopy(engine.state.rows),
                     'physical_positions': deepcopy(engine.physical)}
            frame_bytes += len(canonical_json(frame))
            if frame_bytes > MAX_REPORT_BYTES:
                raise ValueError('FUTREND replay frame byte budget exceeded')
            frames.append(frame)
        if _digest(trace) != validated.sha256:
            raise ValueError('FUTREND input changed during evaluation')
        result = {
            'schema_version': 1, 'kind': 'futrend_explicit_event_replay', 'status': 'NO_GO',
            'research_only': True, 'promotion_eligible': False, 'input_sha256': validated.sha256,
            'full_runtime_execution_verified': False, 'observed_trace_provenance_verified': False,
            'historical_account_truth': False, 'independent_oos_verified': False,
            'shared_actual_scan_and_safety_flows': True,
            'private_entry_partial_wal_equivalence_verified': False,
            'source_clock_qualified': False,
            'runtime_close_time_parity_verified': False,
            'close_time_basis': 'declared_original_execution_time_v1',
            'runtime_entry_time_parity_verified': False,
            'entry_time_basis': 'declared_fill_receipt_time_v1',
            'restart_checkpoint_verified': False,
            'execution_model': engine.model['kind'], 'quote_fills_venue_verified': False,
            'portfolio_equity_complete': False, 'max_drawdown_pct': None,
            'terminal_liquidation': False, 'problems': sorted(engine.problems),
            'frames': frames, 'operations': deepcopy(engine.operations),
            'fragments': deepcopy(engine.fragments), 'final_holdings': deepcopy(engine.state.rows),
            'physical_holdings': deepcopy(engine.physical), 'cooldowns': dict(engine.cooldowns),
            'unknown_cooldown_symbols': sorted(engine.unknown_cooldowns),
            'signal_failures': dict(engine.host._signal_failures),
            'pending_request': deepcopy(engine.pending),
            'limits': {'seconds': MAX_REPLAY_SECONDS, 'effects': MAX_EFFECTS},
        }
        canonical_json(result)
        return result
    finally:
        engine.stop()
