"""Explicit CROSS event model around the shared original apply body.

JSON events remain declared inputs. No exchange, config, account, file or
runtime host is opened here. This does not rehydrate an original caller/ACK.
"""
from __future__ import annotations
from bisect import bisect_left, bisect_right
from copy import deepcopy
from dataclasses import dataclass
import hashlib
import math
import time
from datetime import datetime, timezone
from fractions import Fraction
from types import SimpleNamespace

from trading.cross_execution_policy import (run_cross_apply, run_cross_neutrality, run_cross_topup,
    cross_topup_counts)
from trading.strategy_event_contract import canonical_json, validate_trace
from trading.historical_futures_evidence import (
    HistoricalFundingTimeline, IncompleteFundingEvidence, validate_funding_collection_cycle,
)

MAX_SECONDS = 30.0
MAX_REPORT_BYTES = 12 * 1024 * 1024


class _ReplayStopped(BaseException):
    pass


def _num(value, *, positive=False):
    if type(value) not in (int,float) or not math.isfinite(value) or not 0 <= value <= 1e15 or (positive and value <= 0):
        raise ValueError('invalid declared CROSS numeric operand')
    return float(value)


def _quantity(value, *, positive=True):
    """Keep the declared decimal units exact through additions and subtractions."""
    return Fraction(str(_num(value, positive=positive)))


def _exact(value, fields):
    if type(value) is not dict or set(value) != set(fields.split()):
        raise ValueError('invalid declared CROSS object fields')


def _model_projected_book_allowed(marked, planned, prepared, notional, gross_cap, tolerance_pct, *, simulation, prepared_type):
    if not planned:
        return True
    costs = list(marked.values())
    for base, side in planned:
        if base in marked or side not in {'LONG', 'SHORT'}:
            return False
        if simulation():
            cost = notional
        else:
            leg = prepared.get(base)
            if type(leg) is not prepared_type or leg.side != side:
                return False
            cost = leg.actual_cost
        if isinstance(cost, bool) or not math.isfinite(cost) or cost <= 0:
            return False
        costs.append((side, cost))
    try:
        gross = sum(cost for _side, cost in costs)
        net = sum(cost if side == 'LONG' else -cost for side, cost in costs)
        tol = max(0.0, tolerance_pct()) / 100.0
        return (math.isfinite(gross) and math.isfinite(net) and math.isfinite(gross_cap)
                and gross > 0 and gross <= gross_cap and abs(net) / gross <= tol)
    except (TypeError, ValueError, OverflowError):
        return False


def _base(symbol):
    if type(symbol) is not str or not symbol.endswith('/USDT:USDT'):
        raise ValueError('CROSS linear swap symbol required')
    return symbol.removesuffix('/USDT:USDT')


def _declared_funding(engine, spec):
    """Ex-post declared lot diagnostic; never changes trading state or authority."""
    _exact(spec, 'start_ms end_ms initial_lots fill_changes settlement_history')
    start, end = spec['start_ms'], spec['end_ms']
    if (type(start) is not int or type(end) is not int or start < 0 or end <= start
            or start > engine.data['events'][0]['time']['event_ms']
            or end > engine.data['events'][-1]['time']['event_ms']):
        raise ValueError('invalid declared funding horizon')
    for key in ('initial_lots', 'fill_changes', 'settlement_history'):
        if type(spec[key]) is not list or len(spec[key]) > 512:
            raise ValueError('invalid declared funding collection')
    def stamp(ms):
        try:
            return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError('invalid funding timestamp') from exc
    lots, initial_sums, mutations = {}, {}, {}
    def add_lot(row, *, initial, legacy_amount=None):
        _exact(row, 'lot_id entry_id symbol side base_amount opened_ms')
        identity, symbol, side, opened = row['lot_id'], row['symbol'], row['side'], row['opened_ms']
        if (type(identity) is not str or not identity or identity in lots or symbol not in engine.symbols
                or side not in ('LONG', 'SHORT') or type(opened) is not int or opened < 0
                or (initial and opened > start)):
            raise ValueError('invalid declared funding lot')
        amount = _quantity(row['base_amount']) if initial else row['base_amount']
        if not 0 < amount <= 10**15:
            raise ValueError('invalid declared funding lot quantity')
        lots[identity] = dict(entry_id=row['entry_id'], symbol=symbol, side=side,
                              amount=amount, since=start if initial else opened,
                              legacy_amount=float(amount) if initial else legacy_amount)
        mutations.setdefault(symbol, []).append(start if initial else opened)
        return amount
    for row in spec['initial_lots']:
        amount = add_lot(row, initial=True)
        base = _base(row['symbol']); pos = engine.data['initial_state']['data']['positions'].get(base)
        if pos is None or pos['entry_id'] != row['entry_id'] or pos['position_type'] != row['side']:
            raise ValueError('funding initial lot scope differs from position')
        initial_sums[base] = initial_sums.get(base, 0) + amount
    for base, pos in engine.data['initial_state']['data']['positions'].items():
        if not math.isclose(initial_sums.get(base, 0), pos['amount'] * pos['contract_size'], rel_tol=1e-12, abs_tol=0):
            raise ValueError('funding initial lots do not conserve base quantity')
    changes = {}
    for change in spec['fill_changes']:
        _exact(change, 'fill_id execution_ms open_lot_id close_allocations')
        identity = change['fill_id']
        if type(identity) is not str or not identity or identity in changes:
            raise ValueError('invalid duplicate funding fill change')
        changes[identity] = change
    known = {key: value for key, value in engine.fills.items()}
    if set(changes) != set(known):
        return dict(status='UNKNOWN', cost_usdt=None, known_subtotal_usdt=None,
                    reason='fill_change_coverage_incomplete', pit_available=False)
    if (engine.pending or engine.risk_pending
            or any(not (f['state'] and f['accounting'] and f['applied']) for f in known.values())):
        return dict(status='UNKNOWN', cost_usdt=None, known_subtotal_usdt=None,
                    reason='fill_or_pending_unresolved', pit_available=False)
    order_times = {}
    for event in engine.data['events']:
        if event['kind'] == 'order':
            order_times.setdefault(event['payload']['intent_id'], event['time']['event_ms'])
    segments = []
    # Preserve event sequence for causal ordering; equal execution times are ambiguous.
    prior_ms = start - 1; processed = set()
    for event in engine.data['events']:
        engine._checkpoint()
        if event['kind'] != 'fill':
            continue
        p = event['payload']; change = changes[p['fill_id']]; when = change['execution_ms']
        if p['fill_id'] in processed:
            continue
        processed.add(p['fill_id'])
        if (type(when) is not int or not start <= when <= end or when <= prior_ms
                or when > event['time']['event_ms'] or when < order_times[p['intent_id']]):
            return dict(status='UNKNOWN', cost_usdt=None, known_subtotal_usdt=None,
                        reason='fill_execution_chronology_unknown', pit_available=False)
        prior_ms = when
        base_amount = _quantity(p['amount']) * _quantity(p['contract_size'])
        legacy_base_amount = p['amount'] * p['contract_size']
        operation = engine.operations[p['intent_id']]
        allocations = change['close_allocations']
        if type(allocations) is not list or len(allocations) > 512:
            raise ValueError('invalid funding close allocations')
        if operation['action'] == 'open':
            if allocations or type(change['open_lot_id']) is not str:
                raise ValueError('invalid funding open allocation')
            add_lot(dict(lot_id=change['open_lot_id'], entry_id=p['entry_id'], symbol=p['symbol'],
                         side=p['position_side'], base_amount=base_amount, opened_ms=when),
                    initial=False, legacy_amount=legacy_base_amount)
        else:
            if change['open_lot_id'] is not None or not allocations:
                raise ValueError('invalid funding close allocation')
            used = set(); total = 0
            for allocation in allocations:
                engine._checkpoint()
                _exact(allocation, 'lot_id base_amount')
                identity = allocation['lot_id']
                declared_amount = _num(allocation['base_amount'], positive=True)
                amount = _quantity(declared_amount)
                if identity in used or identity not in lots:
                    raise ValueError('unknown or duplicate funding lot allocation')
                used.add(identity); lot = lots[identity]
                # Match only the old serialized arithmetic for this same lot
                # or single-fill allocation. Do not round other allocations.
                if (declared_amount == lot['legacy_amount']
                        and math.isclose(declared_amount, lot['amount'], rel_tol=1e-12, abs_tol=0)):
                    amount = lot['amount']
                elif len(allocations) == 1 and declared_amount == legacy_base_amount:
                    amount = base_amount
                if ((lot['entry_id'], lot['symbol'], lot['side']) != (p['entry_id'], p['symbol'], p['position_side'])
                        or amount > lot['amount'] or when <= lot['since']):
                    raise ValueError('funding lot allocation scope or quantity invalid')
                segments.append((lot['symbol'], lot['side'], amount, lot['since'], when))
                lot['amount'] -= amount
                lot['legacy_amount'] -= declared_amount
                total += amount
            if not math.isclose(total, base_amount, rel_tol=1e-12, abs_tol=0):
                raise ValueError('funding close allocations do not conserve base')
            mutations.setdefault(p['symbol'], []).append(when)
    remaining = {}
    for lot in lots.values():
        if lot['amount'] > 0:
            segments.append((lot['symbol'], lot['side'], lot['amount'], lot['since'], end))
            base = _base(lot['symbol'])
            remaining[base] = remaining.get(base, 0) + lot['amount']
    if set(remaining) != set(engine.positions) or any(
            not math.isclose(remaining[base], row['amount'] * row['contract_size'], rel_tol=1e-12, abs_tol=0)
            for base, row in engine.positions.items()):
        raise ValueError('funding final lots do not conserve modeled positions')
    histories = {}
    for item in spec['settlement_history']:
        _exact(item, 'symbol window_start_ms window_end_ms rows')
        symbol = item['symbol']; lo = item['window_start_ms']; hi = item['window_end_ms']
        if (symbol not in engine.symbols or symbol in histories or type(lo) is not int or type(hi) is not int
                or lo > start or hi < end or lo < 0 or type(item['rows']) is not list or len(item['rows']) > 512):
            raise ValueError('invalid declared funding history window')
        rows, times = [], []
        missing_times = set()
        for row in item['rows']:
            engine._checkpoint()
            _exact(row, 'settlement_ms rate mark_usdt_per_base cycle_hours')
            ms = row['settlement_ms']; rate = row['rate']; cycle = row['cycle_hours']
            if ((ms is not None and (type(ms) is not int or not lo <= ms <= hi))
                    or (rate is not None and (type(rate) not in (int, float) or not math.isfinite(rate)))
                    or (cycle is not None and (type(cycle) is not int or cycle <= 0))):
                raise ValueError('invalid declared funding settlement')
            if ms is not None:
                times.append(ms)
            settlement_time = stamp(ms) if ms is not None else None
            if cycle is not None:
                cycle = validate_funding_collection_cycle(cycle)
            mark = row['mark_usdt_per_base']
            if mark is not None:
                mark = _num(mark, positive=True)
            if ms is None or rate is None or cycle is None or mark is None:
                missing_times.add(ms)
                continue
            rows.append((settlement_time, float(rate), mark, cycle))
        if len(times) != len(set(times)):
            raise ValueError('duplicate declared funding settlement')
        timeline = HistoricalFundingTimeline.from_settled_history({symbol: rows})
        histories[symbol] = (timeline, sorted(times), missing_times)
    costs = []
    missing_reasons = set()
    coverage_reason = 'settlement_evidence_or_membership_unknown'
    operand_reason = 'settlement_operand_unknown'
    for symbol, side, amount, opened, closed in segments:
        engine._checkpoint()
        try:
            if symbol not in histories:
                raise IncompleteFundingEvidence('history absent')
            timeline, times, missing_times = histories[symbol]
            if missing_times:
                # Include the nearest settlement on each side of the hold.
                first = max(0, bisect_right(times, opened) - 1)
                last = bisect_left(times, closed)
                if None in missing_times or any(t in missing_times for t in times[first:last + 1]):
                    missing_reasons.add(operand_reason)
                    continue
            if any(abs(t - m) <= 15000 for t in times for m in mutations.get(symbol, [])):
                raise IncompleteFundingEvidence('settlement membership ambiguous')
            if any(abs(t - end) <= 15000 for t in times):
                raise IncompleteFundingEvidence('settlement horizon ambiguous')
            if not timeline.has_complete_coverage(symbol, stamp(opened), stamp(closed)):
                raise IncompleteFundingEvidence('settlement coverage incomplete')
            charge_amount = float(amount)
            costs.append(timeline.charge(symbol, side, charge_amount, stamp(opened), stamp(closed),
                                         base_amount=charge_amount, require_complete=True).cost_usdt)
        except IncompleteFundingEvidence:
            missing_reasons.add(coverage_reason)
    if missing_reasons:
        reason = operand_reason if operand_reason in missing_reasons else coverage_reason
        return dict(status='UNKNOWN', cost_usdt=None,
                    known_subtotal_usdt=math.fsum(costs) if costs else None,
                    reason=reason, pit_available=False)
    total = math.fsum(costs)
    return dict(status='DECLARED_EX_POST_MODEL', cost_usdt=total,
                known_subtotal_usdt=total, reason=None, pit_available=False)


@dataclass
class _Attempt:
    before_state: object = None
    mutation_possible: bool = False
    preflight_veto: bool = False
    authority: object = None

    def __init__(self, before_state=None, mutation_possible=False, preflight_veto=False, authority=None):
        self.before_state=before_state
        self.mutation_possible=mutation_possible
        self.preflight_veto=preflight_veto
        self.authority=authority


class _State:
    def __init__(self, engine): self.engine = engine
    def has(self, base): return base in self.engine.positions
    def get(self, base): return self.engine.positions.get(base)
    def get_all(self): return deepcopy(self.engine.positions)


class _Host:
    BOT_NAME = 'CROSS'
    def __init__(self, engine):
        self.engine = engine
        self.state = _State(engine)
        self.simulation = engine.scope['mode'] == 'SIM'
        self._shutdown_event = SimpleNamespace(is_set=lambda: False)
        self.ex = object()
    def _leverage(self): return self.engine.leverage
    def _equity(self): return self.engine.equity
    def _f(self, name, default):
        if name == 'CROSS_NEUTRALITY_TOL_PCT': return self.engine.topup_tolerance
        if name != 'MAX_GROSS_EXPOSURE_PCT': raise ValueError('undeclared CROSS policy operand')
        return self.engine.gross_pct
    def _log_error(self, *args, **kwargs): pass
    _topup_counts = staticmethod(cross_topup_counts)
    def _xsec_params(self): return SimpleNamespace(**self.engine.policy)
    def _fetch_universe_prices(self, lookback):
        return self.engine.topup_facts['prices'], self.engine.topup_facts['sym_map']
    def _neutrality_guard(self, *, force):
        self.engine.problems.add('original_topup_neutrality_guard_unavailable')
        raise _ReplayStopped()
    def _close_leg(self, base, row, reason, *, neutrality_rows=None):
        if neutrality_rows is not None and (
            self.engine.pending or self.engine.positions != neutrality_rows
        ):
            return False
        self.engine.request_close(base, row, reason)
    def _enforce_neutrality(self, book):
        return run_cross_neutrality(self, book, services=self.engine.services)


class _CrossPorts:
    @staticmethod
    def _active_legs(host): return deepcopy(host.engine.positions)
    @staticmethod
    def _neutrality_book_legs(host, rows):
        return None if host.engine.pending else rows
    @staticmethod
    def _entry_recovery_allows_live_open(host):
        return not host.engine.pending and host.engine.open_allowed
    @staticmethod
    def _quality_openable_candidates(host, bases, side, book, prices, final, lookback):
        allowed = host.engine.quality.get(side)
        if type(allowed) is not list: raise ValueError('explicit quality candidate list required')
        return [base for base in bases if base in allowed]
    @staticmethod
    def _cross_rebalance_state_proof(host):
        return hashlib.sha256(canonical_json(host.engine.positions)).hexdigest()
    @staticmethod
    def _cross_known_marked_book(host, rows):
        result = {}
        for base,row in rows.items():
            price = host.engine.last_prices.get(base)
            if price is None: return None
            _, held = host.engine.position_quantities[base]
            result[base] = (row['position_type'], held * _quantity(row['contract_size']) * _quantity(price))
        return result
    @staticmethod
    def _prepare_cross_live_entries(host, legs, notional, book, prices, sym_map, final, lookback):
        # Explicit projected cost is a model preflight, not a native prepared entry.
        return {base: SimpleNamespace(actual_cost=notional) for base,side in legs}
    @staticmethod
    def _cross_projected_book_allows_entries(host, marked, legs, prepared, notional, gross):
        return sum(cost for _side, cost in marked.values()) + len(legs) * notional <= gross
    @staticmethod
    def _open_leg_with_quality(host, base, symbol, side, notional, price, leverage,
                               book, prices, final, lookback, **kwargs):
        host.engine.request_open(base, symbol, side, notional, price)


class _TopupPrepared:
    def __init__(self, side, cost): self.side=side;self.actual_cost=cost


class _TopupPorts(_CrossPorts):
    @staticmethod
    def _load_rebalance_state(host): return host.engine.topup_facts['gates']['load_state']
    @staticmethod
    def _cross_pending_operation(host): return None  # Resume needs a genuine modeled journal record.
    @staticmethod
    def _cross_refresh_owner_snapshot(host, operation): return host.engine.topup_facts['gates']['owner']
    @staticmethod
    def _entry_recovery_allows_live_open(host):
        return (host.engine.topup_facts['gates']['recovery'] and host.engine.open_allowed
                and not host.engine.pending)
    @staticmethod
    def _rebalance_interval_sec(host): return 1
    @staticmethod
    def _completed_cross_flat_slot(host, slot): return False
    @staticmethod
    def _cross_topup_generations_match(host, _journal, _connection, _scope):
        engine = host.engine
        committed = engine.committed_generations
        # The declared model binds a unique entry ID to base and side. Its
        # trace has no opening timestamps or original slot authority.
        return committed is not None and all(
            committed.get(identity) == leg
            for identity, leg in engine._active_generation_basis().items()
        )
    @staticmethod
    def _cross_opening_has_booked_identity(host, authority, planned):
        # The model has no frozen runtime entry IDs here. The explicit order
        # event still rejects reuse against the modeled generation ledger.
        return False
    @staticmethod
    def _cross_market_structure(book, prices, volumes, funding): return None
    @staticmethod
    def _safe_exchange_text(value): return str(value)
    @staticmethod
    def _prepare_cross_live_entries(host, legs, notional, book, prices, sym_map, k, lookback):
        if not host.engine.topup_facts['gates']['prepare']:return None
        return {base:_TopupPrepared(side, notional) for base,side in legs}
    @staticmethod
    def _cross_projected_book_allows_entries(host, marked, legs, prepared, notional, gross):
        return _model_projected_book_allowed(marked, legs, prepared, notional, gross,
            lambda:host._f('CROSS_NEUTRALITY_TOL_PCT',15.0),
            simulation=lambda:host.simulation, prepared_type=_TopupPrepared)
    @staticmethod
    def _begin_cross_risk_apply(host, kind, slot, target, cursor, **kwargs):
        engine=host.engine
        if not engine.topup_facts['gates']['journal_begin']:return None
        engine.outer_risk_generation+=1
        engine.risk_pending=dict(generation=engine.outer_risk_generation,slot=slot,decision_event_id=engine.decision)
        return SimpleNamespace(active=True, generation=engine.outer_risk_generation)
    @staticmethod
    def _cross_prepare_open_phase(host, authority, planned, notional, gross):
        return host.engine.topup_facts['gates']['open_phase']
    @staticmethod
    def _cross_count_topup_attempt(host, authority):
        host.engine.topup_attempts += 1
        host.engine.topup_attempts_by_slot[host.engine.topup_facts['slot']] = host.engine.topup_attempts
        host._topup_attempts = host.engine.topup_attempts
    @staticmethod
    def _open_leg_with_quality(host, base, symbol, side, notional, price, leverage,
                               book, prices, final, lookback, **kwargs):
        engine=host.engine
        if engine.topup_balance is None or notional / leverage > engine.topup_balance:
            engine.problems.add('modeled_topup_margin_unknown_or_insufficient');raise _ReplayStopped()
        before=set(engine.fills)
        engine.request_open(base, symbol, side, notional, price)
        # The port records no economic margin until the receipt-complete fill set is known.
        own=[fill for identity,fill in engine.fills.items() if identity not in before and fill['base']==base]
        if (base in engine.pending or not own or any(not (fill['state'] and fill['accounting']) for fill in own)):
            engine.problems.add('modeled_topup_fill_or_margin_unknown');raise _ReplayStopped()
        import json
        fees=[]
        for fill in own:
            payload=json.loads(fill['raw']);fee=payload['fee']
            if fee['currency']!='USDT' or type(fee['amount']) not in (int,float) or not math.isfinite(fee['amount']):
                engine.problems.add('modeled_topup_fee_unknown');raise _ReplayStopped()
            fees.append(float(fee['amount']))
        opening_cost = float(sum(fill['cost'] for fill in own))
        engine.topup_balance -= opening_cost / leverage + math.fsum(fees)
        if engine.topup_balance < 0:
            engine.problems.add('modeled_topup_balance_negative');raise _ReplayStopped()
    @staticmethod
    def _cross_ready_commit(host, authority):
        engine=host.engine;engine.topup_commit=None;engine.topup_waiting_commit=True
        try:
            while engine.topup_commit is None:
                engine._checkpoint()
                if engine.cursor>=len(engine.data['events']):
                    engine.problems.add('modeled_topup_commit_unavailable');raise _ReplayStopped()
                engine.accept_next(in_helper=True)
        finally:engine.topup_waiting_commit=False
        return engine.topup_commit['ready']
    @staticmethod
    def _finish_cross_risk_apply(host, authority):
        engine=host.engine
        if not engine.topup_commit['finish']:return False
        engine.committed_generations.update(engine._active_generation_basis())
        engine.risk_pending=None
        return True


class _Engine:
    def __init__(self, data):
        self.scope = data['scope'];self.symbols=set(data['symbols'])
        cfg = data['inputs']['data']
        _exact(cfg, 'equity leverage gross_pct free_balance claimed quality open_allowed linear_contracts')
        if cfg['linear_contracts'] is not True:
            raise ValueError('linear contract multiplier must be explicitly declared')
        self.equity=_num(cfg['equity']);self.leverage=_num(cfg['leverage'],positive=True)
        self.gross_pct=_num(cfg['gross_pct']);self.free_balance=_num(cfg['free_balance'])
        if type(cfg['claimed']) is not list or type(cfg['open_allowed']) is not bool:
            raise ValueError('invalid declared claims or recovery gate')
        if (len(cfg['claimed'])>len(self.symbols) or any(type(symbol) is not str or symbol not in self.symbols for symbol in cfg['claimed'])
                or len(set(cfg['claimed']))!=len(cfg['claimed'])):
            raise ValueError('invalid declared claim set')
        self.claimed=set(cfg['claimed']);self.quality=cfg['quality'];self.open_allowed=cfg['open_allowed']
        if type(self.quality) is not dict or set(self.quality) != {'LONG','SHORT'}:
            raise ValueError('explicit per-side quality lists required')
        bases={_base(symbol) for symbol in self.symbols}
        for values in self.quality.values():
            if (type(values) is not list or len(values)>len(bases)
                    or any(type(base) is not str or base not in bases for base in values)
                    or len(set(values))!=len(values)):
                raise ValueError('invalid declared quality set')
        init=data['initial_state']['data'];_exact(init, 'positions committed_slots')
        if type(init['positions']) is not dict or type(init['committed_slots']) is not list:
            raise ValueError('invalid CROSS initial DATA')
        if (any(type(slot) is not int or slot < 0 for slot in init['committed_slots'])
                or len(set(init['committed_slots'])) != len(init['committed_slots'])):
            raise ValueError('invalid modeled committed slots')
        self.positions=deepcopy(init['positions']);self.committed_slots=set(init['committed_slots'])
        entry_ids=set()
        self.position_quantities = {}
        for base,row in self.positions.items():
            _exact(row,'entry_id position_type amount contract_size')
            if type(base) is not str or base+'/USDT:USDT' not in data['symbols'] or row['position_type'] not in ('LONG','SHORT'):
                raise ValueError('invalid declared CROSS initial leg')
            if type(row['entry_id']) is not str or not row['entry_id'] or row['entry_id'] in entry_ids:
                raise ValueError('invalid or duplicate leg generation')
            entry_ids.add(row['entry_id'])
            amount = _quantity(row['amount'])
            _num(row['contract_size'],positive=True)
            self.position_quantities[base] = (amount, amount)
        self.seen_entries={row['entry_id']:('initial',base) for base,row in self.positions.items()}
        self.committed_generations = self._active_generation_basis() if self.committed_slots else None
        self.receipt_identity={}
        self.pending={};self.orders={};self.operations={};self.fills={};self.receipts={'state_receipt': set(), 'accounting_receipt': set()};self.applies=[]
        self.exchange_order_intents={}
        self.original_basis_projection={base:dict(entry_id=row['entry_id'],original_amount=row['amount'],
            contract_size=row['contract_size'],declared_close_filled=0.0,fee=None) for base,row in self.positions.items()}
        self.modeled_slots=[];self.problems=set();self.last_prices={};self.decision=None;self.requests=[]
        self.waiting=None;self.deadline=time.monotonic()+MAX_SECONDS
        self.cursor=0;self.events={};self.frames=[];self.policy_log=[];self.total=0
        self.risk_pending=None;self.outer_risk_generation=0
        self.topup_attempts_by_slot={};self.topup_attempts=0;self.topup_facts=None
        self.topup_tolerance=None;self.topup_balance=None;self.topup_commit=None;self.topup_waiting_commit=False
        self.modeled_execution_flow=None
        self.host=_Host(self)
        self.services=SimpleNamespace(cross_type=_CrossPorts, attempt_type=_Attempt,
            log_event=lambda *args,**kwargs: None, observe_apply=None,
            budget_number=lambda value: _quantity(value, positive=False), sum_budget_cost=sum,
            load_claim_check=lambda: self.claim_check, load_balance_reader=lambda: self.balance)
    def claim_check(self, symbol, bot, *, is_futures): return symbol in self.claimed
    def balance(self, exchange, *, error_logger): return self.free_balance
    def _active_generation_basis(self):
        return {row['entry_id']: [base, row['position_type']] for base, row in self.positions.items()}

    def _checkpoint(self):
        if not 0 <= self.deadline-time.monotonic() <= MAX_SECONDS:
            raise ValueError('CROSS replay time budget exceeded')
    def _wait_port(self, pending):
        self.waiting=pending
        self.policy_log.append(dict(kind='request_wait', intent_id=pending['intent_id'], decision_event_id=self.decision))
        try:
            while not pending.get('caller_ready',False):
                self._checkpoint()
                if self.cursor >= len(self.data['events']):
                    self.problems.add('modeled_helper_return_unavailable')
                    raise _ReplayStopped()
                self.accept_next(in_helper=True)
        finally:
            self.waiting=None

    def request_close(self, base, row, reason):
        if base in self.pending:
            return  # unresolved prior request is never emitted twice
        pending=dict(action='close', entry_id=row['entry_id'], side=row['position_type'],
            requested=row['amount'], requested_contract_size=row['contract_size'],
            intent_id=None, order_id=None, terminal=False, fills=[],caller_ready=False)
        self.pending[base]=pending
        self.requests.append(dict(action='close',base=base,entry_id=row['entry_id'],decision_event_id=self.decision))
        self._wait_port(pending)
    def request_open(self, base, symbol, side, notional, price):
        if base in self.pending:
            return
        pending=dict(action='open', entry_id=None, side=side, requested_notional=notional, requested_price=price,
            intent_id=None, order_id=None, terminal=False, fills=[],caller_ready=False)
        self.pending[base]=pending
        self.requests.append(dict(action='open',base=base,side=side,decision_event_id=self.decision))
        self._wait_port(pending)
    def apply(self,event):
        facts=event['payload']['facts'];_exact(facts,'slot longs shorts exposure_mult sym_map prices')
        slot=facts['slot']
        if (type(slot) is not int or slot < 0 or slot in self.committed_slots
                or (self.committed_slots and slot < max(self.committed_slots))):
            raise ValueError('invalid, committed or regressed modeled CROSS slot')
        longs,shorts=facts['longs'],facts['shorts']
        if (type(longs) is not list or type(shorts) is not list or any(type(base) is not str for base in longs+shorts)
                or len(set(longs+shorts)) != len(longs+shorts)):
            raise ValueError('invalid declared target book')
        sym_map,prices=facts['sym_map'],facts['prices']
        if type(sym_map) is not dict or type(prices) is not dict: raise ValueError('invalid market DATA')
        bases={_base(symbol) for symbol in self.symbols}
        if (len(prices)>len(bases) or len(sym_map)>len(bases)
                or any(type(base) is not str or base not in bases for base in (*prices,*sym_map))
                or any(type(symbol) is not str or symbol != base+'/USDT:USDT' for base,symbol in sym_map.items())):
            raise ValueError('market bases outside declared scope')
        for base,values in prices.items():
            if type(values) is not list or not 1 <= len(values) <= 10000:
                raise ValueError('invalid declared price series')
            for value in values:_num(value,positive=True)
        self.last_prices={base:float(values[-1]) for base,values in prices.items()}
        for base in longs+shorts:
            if sym_map.get(base) != base+'/USDT:USDT' or sym_map[base] not in self.symbols or base not in self.last_prices:
                raise ValueError('target symbol mapping or price differs')
        book=SimpleNamespace(longs=longs,shorts=shorts,is_flat=not(longs or shorts),
                             exposure_mult=_num(facts['exposure_mult']))
        params=SimpleNamespace(k_per_side=self.policy['k_per_side'],lookback_hours=self.policy['lookback_hours'])
        if self.risk_pending is not None:
            self.problems.add('original_outer_pending_blocks_resume')
            self.policy_log.append(dict(kind='outer_pending_veto',decision_event_id=event['event_id']))
            return
        self.outer_risk_generation+=1
        self.risk_pending=dict(generation=self.outer_risk_generation,slot=slot,decision_event_id=event['event_id'])
        before_state=canonical_json(self.positions)
        attempt=_Attempt();self.decision=event['event_id']
        self.policy_log.append(dict(kind='apply_call',decision_event_id=self.decision))
        try:
            complete=run_cross_apply(self.host,book,params,sym_map,prices,attempt,services=self.services)
            self._checkpoint()
            if type(complete) is not bool:raise ValueError('shared apply returned unsupported value')
            self.applies.append(dict(decision_event_id=event['event_id'],slot=slot,complete=complete,
                mutation_possible=attempt.mutation_possible,preflight_veto=attempt.preflight_veto,
                basis='shared_apply_with_declared_model_ports'))
            self.policy_log.append(dict(kind='apply_return',decision_event_id=self.decision,complete=complete))
            if (not complete and attempt.preflight_veto and not attempt.mutation_possible
                    and canonical_json(self.positions)==before_state):
                self.risk_pending=None
            elif not complete:
                self.problems.add('original_outer_pending_blocks_resume')
        except _ReplayStopped:
            self.problems.add('modeled_apply_interrupted')
            self.policy_log.append(dict(kind='apply_interrupted',decision_event_id=self.decision))

    def topup(self,event):
        from contextlib import nullcontext
        facts=event['payload']['facts']
        _exact(facts,'slot longs shorts exposure_mult sym_map prices gates tolerance_pct attempt_count attempt_limit free_balance')
        gates=facts['gates'];_exact(gates,'load_state safe_mode_clear owner risk recovery pause_clear prepare journal_begin open_phase')
        if any(type(value) is not bool for value in gates.values()):raise ValueError('invalid declared topup gates')
        slot=facts['slot'];count=facts['attempt_count'];limit=facts['attempt_limit']
        if (type(slot) is not int or type(count) is not int or type(limit) is not int or count<0 or limit<0
                or slot not in self.committed_slots or not self.committed_slots or self.risk_pending is not None
                or count != self.topup_attempts_by_slot.get(slot,count)):
            raise ValueError('invalid modeled topup scope or attempt counter')
        longs,shorts=facts['longs'],facts['shorts'];sym_map=facts['sym_map'];prices=facts['prices']
        if (type(longs) is not list or type(shorts) is not list or any(type(x) is not str for x in longs+shorts)
                or len(set(longs+shorts))!=len(longs+shorts) or type(sym_map) is not dict or type(prices) is not dict):
            raise ValueError('invalid declared topup inputs')
        bases={_base(symbol) for symbol in self.symbols}
        if (any(type(base) is not str or base not in bases for base in (*sym_map,*prices))
                or any(symbol!=base+'/USDT:USDT' for base,symbol in sym_map.items())):
            raise ValueError('topup input outside declared symbol scope')
        for base,values in prices.items():
            if type(values) is not list or not 1<=len(values)<=10000:raise ValueError('invalid topup prices')
            for value in values:_num(value,positive=True)
        if any(sym_map.get(base) not in self.symbols or base not in prices for base in longs+shorts):
            raise ValueError('topup target missing price or symbol')
        self.last_prices={base:float(values[-1]) for base,values in prices.items()}
        self.topup_tolerance=_num(facts['tolerance_pct']);declared_balance=_num(facts['free_balance'])
        if self.topup_balance is not None and declared_balance != self.topup_balance:
            raise ValueError('modeled topup balance cannot be reset between attempts')
        self.topup_balance=declared_balance
        self.topup_attempts_by_slot.setdefault(slot,count);self.topup_attempts=count;self.topup_facts=facts
        host=self.host;host.safe_mode=SimpleNamespace(is_active=lambda:not gates['safe_mode_clear'],
                                                      reason=lambda:'declared')
        host._cross_risk_snapshot_ok=gates['risk']
        host._last_rebalance_slot=max(self.committed_slots);host._topup_attempts=count;host._topup_max=limit
        host._recent_rebalance_returns=[];host._cross_crash_flat=False
        host._cross_risk_evidence={'cursor':0};host._rebalance_in_progress=False
        host._neutrality_settle_until=0.0;host._last_neutrality_check=0.0
        class Journal:
            @staticmethod
            def current_owner(_host):return SimpleNamespace(scope='declared-model')
            @staticmethod
            def topup_attempts(_connection,_scope,current):return self.topup_attempts_by_slot[current]
        book=SimpleNamespace(longs=longs,shorts=shorts,is_flat=not(longs or shorts),
                             exposure_mult=_num(facts['exposure_mult']))
        services=SimpleNamespace(cross_type=_TopupPorts,owner_scope=lambda:lambda _host:nullcontext(),
            logger=lambda:lambda *args,**kwargs:None,claim_check=lambda:self.claim_check,
            budget_number=lambda value: _quantity(value, positive=False), sum_budget_cost=sum,
            paused_check=lambda:lambda *args,**kwargs:(not gates['pause_clear'],'declared'),
            frozen_inputs=lambda:lambda _row:None,connection=lambda:lambda:None,
            journal=lambda:Journal,begin_capture=lambda:lambda *args,**kwargs:None,
            finish_capture=lambda:lambda *args,**kwargs:None,rebalance_now_sec=lambda:slot,
            compute_target_book=lambda *args,**kwargs:book,
            encode_rebalance_state=lambda *args,**kwargs:'declared-model')
        self.decision=event['event_id'];self.topup_commit=None
        try:
            result=run_cross_topup(host,services=services)
            if type(result) is not bool:raise ValueError('invalid modeled topup result')
            self.policy_log.append(dict(kind='shared_topup_return',decision_event_id=self.decision,result=result))
            if not result:self.problems.add('modeled_topup_unready')
        except _ReplayStopped:
            self.problems.add('modeled_topup_interrupted')

    def order(self,event):
        p=event['payload'];base=_base(p['symbol']);pending=self.pending.get(base)
        if pending is None or (pending['entry_id'] is not None and p['entry_id']!=pending['entry_id']):
            raise ValueError('order has no matching modeled original-policy request')
        side=('SELL' if pending['side']=='LONG' else 'BUY') if pending['action']=='close' else ('BUY' if pending['side']=='LONG' else 'SELL')
        if p['side']!=side or p['position_side']!=pending['side'] or p['reduce_only']!=(pending['action']=='close') or p['quantity_unit']!='contracts':
            raise ValueError('order request direction or unit differs')
        if pending['intent_id'] is not None and pending['intent_id']!=p['intent_id']:
            raise ValueError('duplicate active modeled request refused')
        facts=p['facts'];_exact(facts,'requested_quantity contract_size reference_price')
        quantity=_num(facts['requested_quantity'],positive=True)
        multiplier=_num(facts['contract_size'],positive=True)
        price=_num(facts['reference_price'],positive=True)
        if pending['action']=='close':
            if quantity != pending['requested'] or multiplier != pending['requested_contract_size']:
                raise ValueError('close quantity or multiplier differs from modeled request')
        elif (price != pending['requested_price']
              or _quantity(quantity) * _quantity(multiplier) * _quantity(price)
              > pending['requested_notional']):
            raise ValueError('open quantity exceeds modeled notional or price differs')
        old_request=pending.get('requested_quantity')
        if old_request is not None and (old_request!=quantity or pending['request_multiplier']!=multiplier
                or pending['request_price']!=price):raise ValueError('order request changed')
        pending['requested_quantity']=quantity;pending['request_multiplier']=multiplier;pending['request_price']=price
        generation=self.seen_entries.get(p['entry_id'])
        if pending['action']=='open':
            expected=('open',p['intent_id'],base)
            if generation is not None and generation!=expected:
                raise ValueError('entry generation reused across modeled operations')
            self.seen_entries[p['entry_id']]=expected
        elif generation is None or generation[-1]!=base:
            raise ValueError('close generation does not match modeled basis')
        pending['intent_id']=p['intent_id'];pending['entry_id']=p['entry_id']
        if p['order_id'] is not None:
            if pending['order_id'] not in (None,p['order_id']):raise ValueError('order identity changed')
            # Keep the exchange identity after the modeled request is released.
            order_subject=(p['symbol'],p['order_id'])
            intent=self.exchange_order_intents.setdefault(order_subject,p['intent_id'])
            if intent!=p['intent_id']:
                raise ValueError('exchange order identity reused across CROSS intents')
            pending['order_id']=p['order_id']
        previous=pending.get('order_status');status=p['status']
        terminal={'filled','canceled','rejected','not_submitted'}
        if previous in terminal and status!=previous:
            raise ValueError('terminal order status changed')
        rank={'submitted':0,'open':1,'partially_filled':2}
        rank_seen=pending.get('order_progress',-1)
        if status in rank:
            if rank[status]<rank_seen:raise ValueError('order status regressed')
            pending['order_progress']=rank[status]
        if status in ('rejected','not_submitted') and pending['fills']:
            raise ValueError('unsubmitted order has fills')
        pending['order_status']=status
        if p['status'] in ('filled','canceled','rejected','not_submitted'):
            pending['terminal']=True
        prior_operation=self.operations.get(p['intent_id'])
        if prior_operation is not None and prior_operation is not pending:
            raise ValueError('intent identity reused across modeled operations')
        self.operations[p['intent_id']]=pending;self.orders[p['intent_id']]=base
        self._maybe_release(base)
    def fill(self,event):
        p=event['payload'];canonical=canonical_json(p)
        if p['fill_id'] in self.fills:
            if self.fills[p['fill_id']]['raw'] != canonical:raise ValueError('conflicting fill identity')
            return
        base=self.orders.get(p['intent_id']);pending=self.pending.get(base)
        if pending is None or p['order_id']!=pending['order_id'] or p['entry_id']!=pending['entry_id']:
            raise ValueError('fill has no matching modeled request')
        if pending.get('order_status') in ('rejected','not_submitted'):
            raise ValueError('unsubmitted order cannot have fills')
        if p['quantity_unit']!='contracts' or p['contract_size'] is None:
            raise ValueError('explicit linear contract size required')
        prior = [self.fills[identity] for identity in pending['fills']]
        amount = _quantity(p['amount'])
        if (_num(p['contract_size'],positive=True) != pending.get('request_multiplier')
                or amount + sum(x['amount'] for x in prior) > _quantity(pending['requested_quantity'])):
            raise ValueError('declared fills exceed modeled request or multiplier differs')
        if pending['action']=='open':
            if p['price'] is None:raise ValueError('modeled open requires explicitly priced fills')
            cost = amount * _quantity(p['contract_size']) * _quantity(p['price'])
            if cost + sum(fill['cost'] for fill in prior) > pending['requested_notional']:
                raise ValueError('declared fills exceed modeled opening notional')
        else:cost=None
        if p['fee']['amount'] is None:self.problems.add('fee_unknown')
        if p['price'] is None:self.problems.add('fill_price_unknown')
        self.fills[p['fill_id']]=dict(raw=canonical,event_id=event['event_id'],base=base,
            amount=amount, contract_size=_num(p['contract_size'],positive=True),
            state=False,accounting=False,applied=False,cost=cost)
        pending['fills'].append(p['fill_id'])
    def receipt(self,event,events):
        p=event['payload'];rid=p['receipt_id']
        identity=(event['kind'],canonical_json(p))
        prior=self.receipt_identity.get(rid)
        if prior is not None and prior!=identity:raise ValueError('receipt identity reused with different kind or payload')
        self.receipt_identity[rid]=identity
        if rid in self.receipts[event['kind']]:return
        target=events[p['for_event_id']]
        if target['kind']!='fill':raise ValueError('receipt must target an explicit fill')
        receipt_facts=p['facts']
        _exact(receipt_facts, 'intent_id entry_id symbol amount contract_size')
        fill_data=target['payload']
        if any(type(receipt_facts[key]) is not type(fill_data[key]) or receipt_facts[key] != fill_data[key] for key in
               ('intent_id','entry_id','symbol','amount','contract_size')):
            raise ValueError('receipt declared operands differ from fill')
        fill=self.fills.get(target['payload']['fill_id'])
        if fill is None:raise ValueError('receipt references unavailable modeled fill')
        if p['state']!='ACKED' or p['available_by_ms'] is None or p['available_by_ms']>event['time']['event_ms']:
            self.problems.add('receipt_not_yet_available');return
        self.receipts[event['kind']].add(rid)
        if event['kind']=='state_receipt':fill['state']=True
        else:fill['accounting']=True
        base=fill['base'];pending=self.operations.get(fill_data['intent_id'])
        if pending is None or (self.pending.get(base) is not pending and not fill['applied']):
            raise ValueError('receipt has no matching modeled operation')
        if fill['state'] and not fill['applied']:
            if pending['action']=='close':
                row=self.positions.get(base)
                if row is None or row['entry_id']!=pending['entry_id'] or row['contract_size']!=fill['contract_size']:
                    raise ValueError('state generation or multiplier differs')
                original, held = self.position_quantities[base]
                remaining = held - fill['amount']
                if remaining < 0:raise ValueError('close fill exceeds position')
                # A terminal removal requires both explicit declared receipts.
                if remaining==0 and not fill['accounting']:return
                projection=self.original_basis_projection.get(base)
                if projection is None or projection['entry_id']!=row['entry_id']:
                    raise ValueError('modeled original basis missing')
                projection['declared_close_filled'] = float(original - remaining)
                if remaining == 0:
                    self.positions.pop(base)
                    self.position_quantities.pop(base)
                else:
                    row['amount'] = float(remaining)
                    self.position_quantities[base] = (original, remaining)
            else:
                row=self.positions.get(base)
                if row is None:
                    self.position_quantities[base] = (fill['amount'], fill['amount'])
                    self.positions[base]=dict(entry_id=pending['entry_id'],position_type=pending['side'],
                        amount=float(fill['amount']),contract_size=fill['contract_size'])
                    self.original_basis_projection[base]=dict(entry_id=pending['entry_id'],
                        original_amount=float(fill['amount']),contract_size=fill['contract_size'],
                        declared_close_filled=0.0,fee=None)
                else:
                    if (row['entry_id']!=pending['entry_id'] or row['position_type']!=pending['side']
                            or row['contract_size']!=fill['contract_size']):
                        raise ValueError('modeled entry fragment generation differs')
                    original, held = self.position_quantities[base]
                    original += fill['amount']
                    held += fill['amount']
                    self.position_quantities[base] = (original, held)
                    row['amount'] = float(held)
                    self.original_basis_projection[base]['original_amount'] = float(original)
            fill['applied']=True
        if self.pending.get(base) is pending:self._maybe_release(base)
    def _maybe_release(self,base):
        pending=self.pending.get(base)
        if pending is None or not pending['terminal']:return
        if not pending['fills']:
            # No terminal status proves zero fills; keep this operation unresolved.
            self.problems.add('terminal_order_without_explicit_fill_unresolved')
            return
        fills=[self.fills[identity] for identity in pending['fills']]
        if all(fill['applied'] and fill['state'] and fill['accounting'] for fill in fills):
            if (pending.get('order_status')=='filled'
                    and sum(fill['amount'] for fill in fills) != _quantity(pending['requested_quantity'])):
                self.problems.add('filled_status_does_not_prove_requested_quantity')
                return
            if pending['action']=='close' and base in self.positions:
                self.problems.add('partial_close_requires_new_explicit_request')
            self.pending.pop(base)


    def pending_projection(self):
        result = deepcopy(self.pending)
        for operation in result.values():
            if operation['action'] == 'open':
                operation['requested_notional'] = float(operation['requested_notional'])
        return result

    def accept_next(self, *, in_helper=False):
        self._checkpoint()
        event=self.data['events'][self.cursor];self.cursor+=1
        kind=event['kind'];payload=event['payload']
        # This is the state when the input event was accepted, before its effects.
        frame=dict(event_id=event['event_id'],kind=kind,semantics='input_accepted_snapshot',
            modeled_economic_positions=deepcopy(self.positions), modeled_pending=self.pending_projection(),
            outer_risk_pending=deepcopy(self.risk_pending))
        self.total+=len(canonical_json(frame))
        if self.total>MAX_REPORT_BYTES:raise ValueError('CROSS report budget exceeded')
        self.frames.append(frame);self.events[event['event_id']]=event
        if kind=='decision':
            decision=payload['decision_type']
            if decision=='cross_apply':
                if in_helper:raise ValueError('new apply before modeled helper return')
                if self.modeled_execution_flow=='topup':
                    raise ValueError('mixed apply and topup financial state is unsupported')
                self.modeled_execution_flow='apply'
                self.apply(event)
            elif decision=='cross_topup':
                if in_helper:raise ValueError('new topup before modeled helper return')
                if self.modeled_execution_flow=='apply':
                    raise ValueError('mixed apply and topup financial state is unsupported')
                self.modeled_execution_flow='topup'
                self.topup(event)
            elif decision=='topup_commit':
                facts=payload['facts'];_exact(facts,'for_decision_id generation slot ready finish')
                pending=self.risk_pending
                if (not in_helper or not self.topup_waiting_commit or pending is None or self.topup_commit is not None or self.pending
                        or facts['for_decision_id']!=pending['decision_event_id']
                        or type(facts['generation']) is not int or facts['generation']!=pending['generation']
                        or type(facts['slot']) is not int or facts['slot']!=pending['slot']
                        or type(facts['ready']) is not bool or type(facts['finish']) is not bool):
                    raise ValueError('modeled topup commit does not match current generation')
                self.topup_commit=dict(ready=facts['ready'],finish=facts['finish'])
            elif decision=='port_return':
                facts=payload['facts'];_exact(facts,'intent_id outcome')
                pending=self.waiting
                if (not in_helper or pending is None or facts['intent_id'] != pending['intent_id']
                        or facts['outcome'] != 'returned' or pending['intent_id'] is None):
                    raise ValueError('explicit modeled caller return does not match active request')
                pending['caller_ready']=True
                self.policy_log.append(dict(kind='request_return',event_id=event['event_id'],intent_id=facts['intent_id']))
            elif decision=='slot_commit':
                if in_helper:raise ValueError('slot commit during helper call')
                _exact(payload['facts'],'slot');slot=payload['facts']['slot']
                if (type(slot) is not int or slot in self.committed_slots
                        or (self.committed_slots and slot < max(self.committed_slots)) or self.pending
                        or self.risk_pending is None or self.risk_pending['slot']!=slot
                        or not self.applies or self.applies[-1]['slot']!=slot or not self.applies[-1]['complete']):
                    raise ValueError('modeled slot commit is not eligible')
                self.committed_slots.add(slot);self.modeled_slots.append(slot);self.risk_pending=None
                self.committed_generations = self._active_generation_basis()
            else:raise ValueError('unsupported CROSS decision')
        elif kind=='order':self.order(event)
        elif kind=='fill':self.fill(event)
        elif kind in ('state_receipt','accounting_receipt'):self.receipt(event,self.events)
        elif kind=='process':
            self.problems.add('restart_is_declared_model_only')
            if self.risk_pending is not None:self.problems.add('original_outer_pending_blocks_resume')
            if in_helper:raise _ReplayStopped()
        elif kind=='policy':raise ValueError('CROSS policy change requires separate trial')


def _replay_local_recovery(evidence):
    """Replay the old leg and journal from decoded comparison data."""
    joined = evidence['recovery_chain']['join']
    restart = evidence['restart_link']
    execution = evidence['recovery_execution']
    claim = execution['claim']['join']
    parent = restart['parent']['endpoint']
    child = restart['child']
    original = joined['original_contracts']
    inherited = parent['cumulative_contracts']
    late_delta = child['cumulative_contracts'] - inherited
    remaining = original - inherited - late_delta
    rest_fill = execution['rest_filled_contracts']
    terminal = inherited + late_delta + rest_fill
    tolerance = max(1e-12, original * 1e-9)
    if (late_delta != 0 or abs(remaining - joined['rest_requested_contracts']) > tolerance
            or terminal != joined['terminal_cumulative_contracts'] or abs(original - terminal) > tolerance):
        raise ValueError('CROSS restart quantity reconstruction differs from recorded recovery')
    result = dict(kind='cross_local_recovery_execution_replay_v1',
        basis='pinned_original_receipt_projections', available_by_ms=evidence['available_by_ms'],
        basket_operation_id=evidence['basket_operation_id'], closed_entry_id=joined['entry_id'],
        initial=dict(symbol=joined['symbol'], direction=joined['direction'], original_contracts=original,
            cumulative_contracts=inherited, receipt_id=parent['record_id']),
        # Late status and claim are both prerequisites for the remaining write.
        # Their order relative to one another is not required by the join.
        prerequisites=dict(restart_state_receipt_id=child['record_id'], additional_late_contracts=late_delta,
            claim_record_id=claim['claim_record_id'], pending_journal_revision=claim['claimed_revision']),
        remaining_close=dict(calculated_contracts=remaining, requested_contracts=joined['rest_requested_contracts'],
            order_filled_contracts=rest_fill, cumulative_contracts=terminal,
            fragment_record_id=joined['rest_fragment_record_id']),
        terminal_state=dict(wal_record_id=joined['wal_record_id'], removal_record_id=joined['removal_record_id']),
        slot_finish=dict(slot=claim['slot'], journal_revision=claim['journal_revision'],
            slot_commit_record_id=claim['slot_commit_record_id']))
    if 'replacement' in evidence:
        prior = execution['claim']['prior_commit']
        roster = evidence['replacement']
        active = {leg['base']: dict(entry_id=leg['entry_id'], direction=leg['side'], contracts=leg['amount'])
            for leg in roster['closes']}
        original_positions = dict(active)
        for closed in restart['parent']['terminal_closes']:
            leg = closed['leg']
            current = active.pop(leg['base'], None)
            if current is None or current['entry_id'] != leg['entry_id']:
                raise ValueError('CROSS replacement parent close has no active generation')
        resumed_positions = dict(active)
        resumed = active.pop(joined['symbol'], None)
        if resumed is None or resumed['entry_id'] != joined['entry_id'] or active:
            raise ValueError('CROSS replacement must remove the frozen close roster before opening')
        resumed_positions[joined['symbol']] = dict(resumed, pending_close_filled_contracts=inherited,
            remaining_contracts=remaining)
        for opened in roster['opens']:
            base = opened['symbol']
            if base in active:
                raise ValueError('CROSS replacement cannot open over an active generation')
            active[base] = {key: opened[key] for key in ('entry_id', 'direction', 'contracts')}
        revision = prior['pending_revision'] + 1
        if revision != claim['journal_revision'] or claim['slot'] < prior['slot']:
            raise ValueError('CROSS replacement finish does not advance the journal')
        pending = dict(basket_operation_id=evidence['basket_operation_id'], slot=claim['slot'],
            journal_revision=prior['pending_revision'])
        result['portfolio_transition'] = dict(
            before_parent=dict(active=original_positions),
            after_parent=dict(active=resumed_positions, pending_slot=claim['slot']),
            before_finish=dict(active=dict(active), committed_slot=prior['slot'], pending=pending),
            after_finish=dict(active=dict(active), committed_slot=pending['slot'], pending=None,
                journal_revision=revision))
    return result


def simulate_cross_events(trace: dict) -> dict:
    validated=validate_trace(trace,expected_bot='CROSS');data=validated.to_dict()
    model = data['execution_model']['data']
    if model.get('kind') not in ('cross_explicit_receipts_v1', 'cross_explicit_receipts_funding_v2'):
        raise ValueError('explicit CROSS receipt model required')
    if model['kind'] == 'cross_explicit_receipts_funding_v2':
        _exact(model, 'kind funding_v1')
    policy=data['policy']['data'];_exact(policy,'k_per_side lookback_hours')
    if any(type(policy[key]) is not int or policy[key]<=0 for key in policy):
        raise ValueError('invalid declared CROSS policy')
    engine=_Engine(data);engine.policy=policy;engine.data=data
    while engine.cursor<len(data['events']):engine.accept_next()
    if hashlib.sha256(canonical_json(trace)).hexdigest()!=validated.sha256:
        raise ValueError('CROSS trace changed during evaluation')
    result=dict(kind='cross_declared_event_replay_v2',schema_version=2,analysis_status='COMPLETED',
        qualification='NO_GO',research_only=True,input_sha256=validated.sha256,input_kind=data['input_kind'],
        input_snapshots=engine.frames,policy_log=engine.policy_log,applies=engine.applies,
        modeled_requests=engine.requests,modeled_economic_positions=engine.positions,
        modeled_pending=engine.pending_projection(),original_basis_projection=engine.original_basis_projection,
        original_state_projection_verified=False,outer_risk_pending=engine.risk_pending,modeled_slot_commits=engine.modeled_slots,
        modeled_receipt_ids_by_kind={kind:sorted(ids) for kind,ids in engine.receipts.items()},
        problems=sorted(engine.problems),shared_apply_policy=True,model_ports=True,outer_runtime_parity=False,
        shared_neutrality_policy=True,apply_policy_source_status='DECLARED_UNVERIFIED',shared_apply_policy_verified=False,
        original_neutrality_effects_verified=False,observed_trace_provenance_verified=False,
        original_first_ack_verified=False,original_slot_commit_verified=False,restart_checkpoint_verified=False,
        partial_recovery_qualified=False,source_authority_verified=False,account_truth_verified=False,
        private_fill_verified=False,fee_knownness_verified=False,funding_knownness_verified=False,
        cash_label_qualified=False,native_training_qualified=False,serving_authorized=False,promotion_eligible=False)
    if model['kind'] == 'cross_explicit_receipts_funding_v2':
        result['declared_funding_diagnostic'] = _declared_funding(engine, model['funding_v1'])
    canonical_json(result)
    return result
