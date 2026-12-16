"""Explicit DEV observations of the original CROSS basket and leg callers.

An apply operation is distinct from its position entry generations. Software
state and callback acknowledgements confer no account, fee or cash authority.
"""
from contextvars import ContextVar
from dataclasses import dataclass
import hashlib
import inspect
import json
import math
import os
import sys
import threading
import time
from types import MethodType, SimpleNamespace
from uuid import uuid4
from weakref import WeakKeyDictionary
from _thread import LockType

from trading.original_persistence_receipts import OperationContext, canonical, digest
from trading.original_cross_receipt_contract import (
    OBSERVATION_FLAGS, validate_original_cross_basket_observation,
    validate_original_cross_entry_observation,
    validate_original_cross_topup_scope_observation,
    _validate_rebalance_entry_sizing,
)

_CURRENT = ContextVar('original_cross_runtime_capture', default=None)
_SEAL = object()
_OBSERVATIONS = WeakKeyDictionary()
_ROLE = ('core.cross_bot', 'CrossBot._rebalance_tick')
_TOPUP_ROLE = ('core.cross_bot', 'CrossBot._topup_tick')
_MAX_OBSERVATIONS = 1024


class OriginalCrossObservation:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('original CROSS observation is not data')
        return super().__new__(cls)
    def __copy__(self):
        raise TypeError('original CROSS observation cannot be copied')
    def __deepcopy__(self, memo):
        raise TypeError('original CROSS observation cannot be copied')
    def __reduce__(self):
        raise TypeError('original CROSS observation cannot be serialized')


@dataclass(frozen=True, slots=True)
class OriginalCrossFacts:
    canonical_bytes: bytes
    def to_native(self):
        return json.loads(self.canonical_bytes)


def inspect_original_cross_observation(observation):
    if type(observation) is not OriginalCrossObservation or observation not in _OBSERVATIONS:
        raise ValueError('registered original CROSS observation required')
    record = _OBSERVATIONS[observation]
    if len(record) != 3:
        raise ValueError('original CROSS observation source POST is pending')
    pid, thread, raw = record
    if (pid, thread) != (os.getpid(), threading.get_ident()):
        raise ValueError('foreign original CROSS observation actor')
    return OriginalCrossFacts(raw)


def _inspect_cross_pending_observation(host, observation):
    """Internal original links only; public receipt inspection stays closed."""
    value = _active(host)
    if value is None or value.get('feature_binding') is None:
        return inspect_original_cross_observation(observation)
    if (type(observation) is not OriginalCrossObservation or observation not in _OBSERVATIONS
            or observation not in value['capture'].observations[value['observation_start']:]):
        raise ValueError('own invocation CROSS provisional observation required')
    record = _OBSERVATIONS[observation]
    if (len(record) != 4 or record[3] is not False
            or record[:2] != (os.getpid(),threading.get_ident())):
        raise ValueError('original CROSS provisional actor changed')
    return OriginalCrossFacts(record[2])


def _origin(module, name, *, compiled=None):
    from trading.native_training_qualification import _origin as original
    function, manifest = original(module, name, compiled=compiled) if compiled is not None else original(module, name)
    return function, manifest.sha256


def _sample():
    original, _ = _origin('trading.original_feature_observation', '_sample')
    return original()[0]


def _span(start, before):
    after = _sample()
    return dict(monotonic_before_ns=start, monotonic_after_ns=time.monotonic_ns(),
        clock_before=before, clock_after=after)


def _preflight_json(value, stop):
    pending, nodes, string_bytes = [(value, 0)], 0, 0
    while pending:
        item, depth = pending.pop()
        nodes += 1
        if nodes > 8192 or depth > 16 or time.monotonic() >= stop:
            raise ValueError('original CROSS observation traversal exhausted')
        if type(item) is str:
            if len(item) > 65536:
                raise ValueError('original CROSS observation string bound')
            string_bytes += len(item.encode('utf8'))
            if string_bytes > 2*1024*1024:
                raise ValueError('original CROSS observation string budget')
        elif item is None or type(item) in (bool, int):
            if type(item) is int and item.bit_length() > 256:
                raise ValueError('original CROSS observation integer bound')
        elif type(item) is float:
            if not math.isfinite(item):
                raise ValueError('original CROSS observation nonfinite value')
        elif type(item) is dict:
            if (len(item) > 256 or nodes+len(pending)+2*len(item) > 8192
                    or any(type(key) is not str or len(key) > 256 for key in item)):
                raise ValueError('original CROSS observation mapping bound')
            pending.extend((child, depth+1) for pair in item.items() for child in pair)
        elif type(item) in (list, tuple):
            if len(item) > 128 or nodes+len(pending)+len(item) > 8192:
                raise ValueError('original CROSS observation sequence bound')
            pending.extend((child, depth+1) for child in item)
        else:
            raise ValueError('plain original CROSS observation operand required')


def _rows(capture):
    """Observe memory under its existing lock, without retrying registry I/O."""
    from bot_utils.trade_state import TradeState
    if not capture._matches() or type(capture.state) is not TradeState or type(capture.state_lock) is not LockType:
        raise ValueError('original CROSS state and lock required')
    stop = time.monotonic() + .05
    if capture.deadline is not None:
        stop = min(stop, capture.deadline)
    if not capture.state_lock.acquire(timeout=max(0., stop-time.monotonic())):
        raise ValueError('original CROSS state observation lock unavailable')
    try:
        rows = capture.state._trades
        if type(rows) is not dict or len(rows) > 128:
            raise ValueError('bounded original CROSS state required')
        _preflight_json(rows, stop)
        chunks, size = [], 0
        for chunk in json.JSONEncoder(ensure_ascii=False, allow_nan=False).iterencode(rows):
            size += len(chunk.encode('utf8'))
            if size > 2*1024*1024 or time.monotonic() >= stop:
                raise ValueError('original CROSS state observation budget exhausted')
            chunks.append(chunk)
    finally:
        capture.state_lock.release()
    return json.loads(''.join(chunks))


def _order_projection(order):
    if order is None:
        return None
    if type(order) is not dict:
        raise ValueError('actual original CROSS order dictionary required')
    return {name: order.get(name) for name in ('id', 'clientOrderId', 'side', 'amount',
        'filled', 'remaining', 'average', 'price', 'cost', 'status', 'timestamp')}


class OriginalCrossRuntimeCapture:
    def __init__(self, host, *, context, on_observation=None, on_entry=None, on_finish=None, deadline=None):
        if type(context) is not OperationContext:
            raise ValueError('explicit original CROSS operation context required')
        if context.scope['bot'] != 'CROSS' or context.scope['market_type'] != 'swap':
            raise ValueError('explicit original CROSS swap scope required')
        if any(callback is not None and not callable(callback)
                for callback in (on_observation, on_entry, on_finish)):
            raise TypeError('original CROSS callbacks required')
        self.host, self.context, self.exchange, self.state = host, context, host.ex, host.state
        if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
            raise ValueError('finite original CROSS capture deadline required')
        self.state_lock, self.deadline = host.state._lock, deadline
        self.pid, self.thread = os.getpid(), threading.get_ident()
        self.on_observation, self.on_entry, self.on_finish = on_observation, on_entry, on_finish
        self.observations = []
        self._completed_baskets = []
        # Ephemeral, bounded private-call evidence. Never a receipt or fill grant.
        self.private_source_events = []
        self.counts = dict(started=0, finished=0, baskets=0, entries=0, failures=0)
        if not self._matches():
            raise ValueError('original CROSS host differs')

    def _matches(self):
        scope = self.context.scope
        return ((self.pid, self.thread) == (os.getpid(), threading.get_ident())
            and self.host.BOT_NAME == 'CROSS' and type(self.host.simulation) is bool
            and self.host.simulation == (scope['mode'] == 'SIM')
            and self.host.ex is self.exchange and self.exchange.id == scope['venue']
            and self.host.state is self.state and self.state._lock is self.state_lock and self.state._is_futures is True
            and self.state._bot_name == (None if self.host.simulation else 'CROSS'))

    def health(self):
        return dict(self.counts, **OBSERVATION_FLAGS)

    def invoke_entry(self, function, args=(), kwargs=None, *, call_state=None):
        options = {} if kwargs is None else kwargs
        invocation = None
        try:
            if (_CURRENT.get() is not None or not self._matches()
                    or type(function) is not MethodType or function.__self__ is not self.host):
                raise ValueError('exact original CROSS caller required')
            native, manifest = _origin(*_ROLE)
            topup_sources = None
            if function.__func__ is not native:
                native, manifest = _origin(*_TOPUP_ROLE)
                topup_sources = {};compiled = {}
                for module, role in (
                    ('trading.cross_execution_policy', 'run_cross_topup'),
                    ('trading.cross_execution_policy', 'cross_topup_counts'),
                    ('core.cross_bot', '_cross_topup_services'),
                    ('core.cross_bot', 'CrossBot._topup_counts'),
                    ('core.cross_bot', 'CrossBot._cross_topup_generations_match'),
                    ('core.cross_bot', 'CrossBot._cross_opening_has_booked_identity'),
                    ('core.cross_bot', 'CrossBot._cross_projected_book_allows_entries'),
                    ('core.cross_bot', '_rebalance_now_sec'),
                    ('core.cross_bot', '_encode_rebalance_state'),
                    ('trading.xsec_signal', 'compute_target_book'),
                ):
                    topup_sources[(module,role)] = _origin(module,role,compiled=compiled)
            if function.__func__ is not native:
                raise ValueError('exact original CROSS rebalance or topup caller required')
            feature_binding = _cross_feature_invocation_begin(self.host) if topup_sources is not None else None
            invocation = dict(capture=self, function=native, manifest=manifest, basket=None,
                              topup_sources=topup_sources, feature_binding=feature_binding,
                              observation_start=len(self.observations), observation_callback=self.on_observation,
                              feature_invalid=False)
        except Exception:
            self.counts['failures'] += 1
        token = _CURRENT.set(invocation)
        self.counts['started'] += 1
        try:
            self._completed_baskets.clear()
            if call_state is not None:
                call_state['started'] = True  # Last statement before the actual original call.
            try:
                result = function(*args, **options)
            except BaseException as original_error:
                self._completed_baskets.clear()
                if call_state is not None:
                    call_state['original_error'] = original_error
                    call_state['original_tb'] = original_error.__traceback__
                raise
            if call_state is not None:
                call_state['returned'] = True
                call_state['result'] = result
            return result
        finally:
            primary = sys.exception()
            try:
                try:
                    if invocation is not None and invocation['feature_binding'] is not None:
                        _cross_feature_invocation_finish(invocation)
                except Exception:
                    self.counts['failures'] += 1
                if self.on_finish is not None:
                    self.on_finish()
            except Exception:
                self.counts['failures'] += 1
            except BaseException as cleanup:
                if primary is None:
                    raise
                primary.add_note('CROSS capture cleanup: '+type(cleanup).__name__)
            finally:
                _CURRENT.reset(token)
                self.counts['finished'] += 1


    def _notify_observation(self, observation):
        # Existing bounded observations are provisional until full source POST.
        value = _CURRENT.get()
        if type(value) is dict and value.get('capture') is self and value.get('feature_binding') is not None:
            return
        if self.on_observation is not None:
            self.on_observation(observation)


def _active(host):
    value = _CURRENT.get()
    if (type(value) is not dict or value['capture'].host is not host
            or not value['capture']._matches()):
        return None
    return value


def _caller(frame, host, role, *, compiled=None):
    value = _active(host)
    if value is not None and value.get('feature_binding') is not None and ('core.cross_bot', role) in _CROSS_FEATURE_ROLES:
        profiles, bindings = _cross_feature_prebound(host, value)
        function, fingerprint = bindings['core.cross_bot.'+role], profiles['core.cross_bot.'+role]
    else:
        function, fingerprint = (_origin('core.cross_bot', role, compiled=compiled) if compiled is not None
                                 else _origin('core.cross_bot', role))
    if (frame is None or frame.f_code is not function.__code__
            or frame.f_globals is not function.__globals__ or frame.f_locals.get('self') is not host):
        raise ValueError('actual original CROSS caller frame required')
    return dict(module='core.cross_bot', qualname=role, manifest_sha256=fingerprint)


def _base(value, kind, caller, interval):
    context = value['capture'].context
    return dict(schema_version=1, kind=kind, observation_id=uuid4().hex,
        scope=dict(context.scope), operation_id=context.operation_id, invocation_id=context.invocation_id,
        basket_operation_id=value['basket']['operation_id'], caller_loaded=caller,
        observed_interval=interval, verification_flags=dict(OBSERVATION_FLAGS))


def _publish(value, facts):
    validator = ({
        'original_cross_basket_observation_v1': validate_original_cross_basket_observation,
        'original_cross_topup_scope_observation_v1': validate_original_cross_topup_scope_observation,
        'original_cross_entry_observation_v1': validate_original_cross_entry_observation,
    })[facts['kind']]
    validator(facts)
    capture = value['capture']
    if len(capture.observations) >= _MAX_OBSERVATIONS or len(_OBSERVATIONS) >= 2048:
        raise ValueError('original CROSS observation capacity')
    token = OriginalCrossObservation(_SEAL)
    _OBSERVATIONS[token] = (os.getpid(), threading.get_ident(), canonical(facts)) + ((False,) if value.get('feature_binding') is not None else ())
    capture.observations.append(token)
    capture.counts['baskets' if 'phase' in facts else 'entries'] += 1
    if capture.on_observation is not None:
        try:
            capture._notify_observation(token)
        except Exception:
            capture.counts['failures'] += 1
    return token


def _legs(basket, rows):
    result = []
    for symbol, direction in basket['target'].items():
        before, after = basket['before'].get(symbol), rows.get(symbol)
        prior = before.get('entry_id') if type(before) is dict else None
        entry = after.get('entry_id') if type(after) is dict else None
        retained = prior is not None and entry == prior
        result.append(dict(symbol=symbol, direction=direction, entry_id=entry,
            relation='retained' if retained else 'new', prior_entry_id=prior if retained else None))
    return result


def _topup_generations(rows):
    if type(rows) is not dict or len(rows) > 128:
        raise ValueError('bounded original CROSS topup state required')
    return {symbol: row.get('entry_id') for symbol, row in rows.items()
            if type(row) is dict and row.get('position_type') in ('LONG', 'SHORT')}


def begin_original_cross_topup(host, authority, slot, planned):
    """Observe the original topup's intent before its first leg claim."""
    value = _active(host)
    if value is None:
        return None
    frame = inspect.currentframe().f_back
    wrapper = None
    try:
        from types import CodeType, FunctionType
        from core import cross_bot as core_module
        compiled={}
        policy, policy_hash = _origin('trading.cross_execution_policy', 'run_cross_topup',compiled=compiled)
        factory, factory_hash = _origin('core.cross_bot', '_cross_topup_services',compiled=compiled)
        clock, _ = _origin('core.cross_bot', '_rebalance_now_sec',compiled=compiled)
        target, _ = _origin('trading.xsec_signal', 'compute_target_book',compiled=compiled)
        encoder, _ = _origin('core.cross_bot', '_encode_rebalance_state',compiled=compiled)
        sources = value.get('topup_sources')
        if type(sources) is not dict or not sources:
            raise ValueError('original CROSS topup source bindings unavailable')
        for (module,role), (original,original_hash) in sources.items():
            current,current_hash = _origin(module,role,compiled=compiled)
            if current is not original or current_hash != original_hash:
                raise ValueError('original CROSS topup source changed before capture')
        if (frame is None or frame.f_code is not policy.__code__ or frame.f_globals is not policy.__globals__
                or frame.f_locals.get('host') is not host or frame.f_locals.get('self') is not host
                or frame.f_locals.get('authority') is not authority
                or frame.f_locals.get('current_slot') is not slot or frame.f_locals.get('planned') is not planned):
            raise ValueError('actual shared CROSS topup policy and operands required')
        wrapper = frame.f_back
        caller = _caller(wrapper, host, 'CrossBot._topup_tick',compiled=compiled)
        services = frame.f_locals.get('services')
        if (wrapper.f_locals.get('services') is not services or type(services) is not SimpleNamespace
                or core_module._cross_topup_services is not factory):
            raise ValueError('actual shared CROSS topup services required')
        nested = {code.co_name: code for code in factory.__code__.co_consts if type(code) is CodeType}
        lazy_names = ('owner_scope', 'logger', 'claim_check', 'paused_check', 'frozen_inputs',
                      'connection', 'journal', 'begin_capture', 'finish_capture')
        expected = {'cross_type', *lazy_names, 'rebalance_now_sec', 'compute_target_book', 'encode_rebalance_state'}
        if (set(vars(services)) != expected or services.cross_type is not core_module.CrossBot
                or services.rebalance_now_sec is not clock or core_module._rebalance_now_sec is not clock
                or services.compute_target_book is not target or core_module.compute_target_book is not target
                or services.encode_rebalance_state is not encoder or core_module._encode_rebalance_state is not encoder):
            raise ValueError('actual shared CROSS topup service bindings differ')
        for name in lazy_names:
            fn = getattr(services, name)
            if (type(fn) is not FunctionType or fn.__code__ is not nested.get(name)
                    or fn.__globals__ is not vars(core_module) or fn.__closure__ is not None
                    or fn.__defaults__ is not None or fn.__kwdefaults__ is not None):
                raise ValueError('actual shared CROSS topup lazy binding differs')
        from core.cross_bot import CrossBot, _CrossApplyAuthority
        if (value['basket'] is not None or type(authority) is not _CrossApplyAuthority
                or not CrossBot._cross_risk_entry_allowed(host, authority)
                or type(slot) is not int or type(planned) is not list
                or not 1 <= len(planned) <= 128):
            raise ValueError('actual bounded CROSS topup authority required')
        pending = host._cross_risk_evidence['pending']
        target_sha = hashlib.sha256(authority.target_payload.encode('utf-8')).hexdigest()
        if (type(pending) is not dict or pending.get('kind') != 'topup'
                or pending.get('id') != authority.operation_id
                or pending.get('slot') != slot or pending.get('target_sha256') != target_sha):
            raise ValueError('original CROSS topup intent differs')
        plan = [{'symbol': symbol, 'direction': direction} for symbol, direction in planned]
        if (len({item['symbol'] for item in plan}) != len(plan)
                or any(type(item['symbol']) is not str or item['direction'] not in ('LONG', 'SHORT')
                       for item in plan)):
            raise ValueError('original CROSS topup leg plan differs')
        ticket = object()
        value['basket'] = dict(operation_id=authority.operation_id, topup_ticket=ticket,
            caller=caller, slot=slot, target_sha256=target_sha, planned=plan,
            policy_binding=(policy,policy_hash),factory_binding=(factory,factory_hash),
            topup_services=services, lazy_bindings={name:(getattr(services,name),getattr(services,name).__code__)
                                                  for name in lazy_names},
            before_generations=_topup_generations(_rows(value['capture'])),
            start=time.monotonic_ns(), clock=_sample())
        return ticket
    except Exception:
        value['capture'].counts['failures'] += 1
        return None
    finally:
        del frame, wrapper


def finish_original_cross_topup(host, ticket, *, legs_returned, interrupted):
    """Record scope only; successful legs are not a fill or cash proof."""
    value = _active(host)
    if value is None or ticket is None:
        return None
    basket = value['basket']
    if type(basket) is not dict or basket.get('topup_ticket') is not ticket:
        value['capture'].counts['failures'] += 1
        return None
    try:
        compiled={}
        policy, policy_hash = _origin('trading.cross_execution_policy', 'run_cross_topup',compiled=compiled)
        factory, factory_hash = _origin('core.cross_bot', '_cross_topup_services',compiled=compiled)
        sources = value.get('topup_sources')
        if type(sources) is not dict or not sources:
            raise ValueError('original CROSS topup source bindings unavailable')
        for (module,role), (original,original_hash) in sources.items():
            current,current_hash = _origin(module,role,compiled=compiled)
            if current is not original or current_hash != original_hash:
                raise ValueError('original CROSS topup source changed during capture')
        if ((policy,policy_hash) != basket['policy_binding'] or (factory,factory_hash) != basket['factory_binding']
                or any(getattr(basket['topup_services'],name) is not fn or fn.__code__ is not code
                       for name,(fn,code) in basket['lazy_bindings'].items())):
            raise ValueError('original CROSS topup policy changed during operation')
        facts = _base(value, 'original_cross_topup_scope_observation_v1', basket['caller'],
                      _span(basket['start'], basket['clock']))
        facts.update(phase='leg_calls_returned' if legs_returned and not interrupted
                     else 'interrupted' if interrupted else 'early_return',
                     slot=basket['slot'], target_payload_sha256=basket['target_sha256'],
                     planned=basket['planned'], before_generations=basket['before_generations'],
                     after_generations=_topup_generations(_rows(value['capture'])))
        return _publish(value, facts)
    except Exception:
        value['capture'].counts['failures'] += 1
        return None
    finally:
        value['basket'] = None


def invoke_original_cross_apply(host, function, book, params, sym_map, prices, attempt):
    """Observe the exact original apply call; preserve its result and exception."""
    value, prepared = _active(host), None
    frame = inspect.currentframe().f_back
    try:
        if value is not None:
            _caller(frame, host, 'CrossBot._rebalance_tick')
            native, fingerprint = _origin('core.cross_bot', 'CrossBot._apply_target_book')
            from core.cross_bot import _CrossApplyAttempt, _CrossApplyAuthority, CrossBot
            if (type(function) is not MethodType or function.__self__ is not host
                    or function.__func__ is not native or type(attempt) is not _CrossApplyAttempt
                    or type(attempt.authority) is not _CrossApplyAuthority
                    or not CrossBot._cross_risk_apply_allowed(host, attempt.authority)
                    or value['basket'] is not None):
                raise ValueError('genuine original CROSS apply authority required')
            # Bind actual shared code and runtime adapters, without changing
            # the public caller manifest into a synthetic composite source.
            # These are source-checked loaded-function manifest pins, not raw file hashes.
            policy_sources = {}
            for module, role in (
                ('trading.cross_execution_policy', 'run_cross_apply'),
                ('trading.cross_execution_policy', 'run_cross_neutrality'),
                ('core.cross_bot', 'CrossBot._enforce_neutrality'),
                ('core.cross_bot', 'CrossBot._neutrality_book_legs'),
                ('core.cross_bot', '_cross_apply_services'),
                ('core.cross_bot', '_cross_apply_claim_check'),
                ('core.cross_bot', '_cross_apply_balance_reader'),
                ('trading.original_cross_runtime_capture', 'observe_original_cross_apply_policy'),
            ):
                head, loaded_sha = _origin(module, role)
                policy_sources[(module, role)] = (head, head.__code__, head.__globals__, loaded_sha)
            authority = attempt.authority
            payload = json.loads(authority.target_payload)
            target = {symbol: direction for symbols, direction in ((book.longs, 'LONG'), (book.shorts, 'SHORT'))
                for symbol in symbols}
            prepared = dict(operation_id=authority.operation_id,
                slot=payload['slot'], target=target,
                before=_rows(value['capture']), start=time.monotonic_ns(), clock=_sample(),
                caller=dict(module='core.cross_bot', qualname='CrossBot._apply_target_book', manifest_sha256=fingerprint))
            prepared['apply_policy_loaded'] = {module+'.'+role: row[3]
                for (module, role), row in policy_sources.items()}
            prepared.update(policy_sources=policy_sources, policy_calls=0, policy_invalid=False,
                policy_operands=(book, params, sym_map, prices, attempt))
            # The journal uses SHA256 of exact serialized target bytes.
            import hashlib
            prepared['payload_sha256'] = hashlib.sha256(authority.target_payload.encode('utf8')).hexdigest()
            value['basket'] = prepared
    except Exception:
        if value is not None:
            value['capture'].counts['failures'] += 1
            value['basket'] = None
        prepared = None
    except BaseException:
        if value is not None:
            value['capture'].counts['failures'] += 1
            value['basket'] = None
        raise
    finally:
        del frame
    result, primary = None, None
    try:
        result = function(book, params, sym_map, prices, attempt)
        return result
    except BaseException as error:
        primary = error
        raise
    finally:
        if prepared is not None:
            try:
                native, fingerprint = _origin('core.cross_bot', 'CrossBot._apply_target_book')
                if function.__func__ is not native or fingerprint != prepared['caller']['manifest_sha256']:
                    raise ValueError('original CROSS apply target changed during call')
                for (module, role), (head, code, namespace, loaded_sha) in prepared['policy_sources'].items():
                    current, current_sha = _origin(module, role)
                    if (current is not head or current.__code__ is not code
                            or current.__globals__ is not namespace or current_sha != loaded_sha):
                        raise ValueError('original CROSS shared apply loaded identity changed during call')
                if prepared['policy_calls'] != 1 or prepared['policy_invalid']:
                    raise ValueError('actual original CROSS shared apply frame required')
                facts = _base(value, 'original_cross_basket_observation_v1', prepared['caller'],
                    _span(prepared['start'], prepared['clock']))
                facts.update(phase='apply_completed' if primary is None and result is True else 'apply_incomplete',
                    apply_policy_loaded=dict(prepared['apply_policy_loaded']),
                    slot=prepared['slot'], target_payload_sha256=prepared['payload_sha256'], legs=_legs(prepared, _rows(value['capture'])))
                observation = _publish(value, facts)
                if facts['phase'] == 'apply_completed':
                    value['capture']._completed_baskets.append((facts['basket_operation_id'], observation))
            except BaseException as cleanup:
                value['capture'].counts['failures'] += 1
                if primary is not None:
                    primary.add_note('CROSS apply observer: '+type(cleanup).__name__)
                elif not isinstance(cleanup, Exception):
                    raise
            finally:
                value['basket'] = None



def observe_original_cross_apply_policy(host, book, params, sym_map, prices, attempt, services):
    """Bind the live shared-policy frame to its original wrapper and operands.

    This callback supplies no execution authority or slot-commit evidence.
    Ordinary observation failures cannot alter the original apply outcome.
    """
    value = _active(host)
    if value is None:
        return
    prepared = value['basket']
    frame = wrapper = None
    try:
        if type(prepared) is not dict or 'policy_sources' not in prepared:
            raise ValueError('active original CROSS shared apply required')
        frame = inspect.currentframe().f_back
        wrapper = frame.f_back
        head, code, namespace, _ = prepared['policy_sources'][
            ('trading.cross_execution_policy', 'run_cross_apply')]
        if frame.f_code is not code or frame.f_globals is not namespace:
            raise ValueError('actual original CROSS shared apply code required')
        _caller(wrapper, host, 'CrossBot._apply_target_book')
        operands = (book, params, sym_map, prices, attempt)
        if (prepared['policy_calls'] != 0 or any(actual is not expected
                for actual, expected in zip(operands, prepared['policy_operands']))
                or frame.f_locals.get('host') is not host
                or frame.f_locals.get('services') is not services
                or wrapper.f_locals.get('services') is not services):
            raise ValueError('original CROSS shared apply operands differ')
        for name, operand in zip(('book', 'params', 'sym_map', 'prices', 'attempt'), operands):
            if frame.f_locals.get(name) is not operand or wrapper.f_locals.get(name) is not operand:
                raise ValueError('original CROSS shared apply frame operands differ')
        from core.cross_bot import CrossBot, _CrossApplyAttempt
        from core.logger import log_event
        expected = dict(cross_type=CrossBot, attempt_type=_CrossApplyAttempt, log_event=log_event,
            load_claim_check=prepared['policy_sources'][('core.cross_bot', '_cross_apply_claim_check')][0],
            load_balance_reader=prepared['policy_sources'][('core.cross_bot', '_cross_apply_balance_reader')][0],
            observe_apply=prepared['policy_sources'][
                ('trading.original_cross_runtime_capture', 'observe_original_cross_apply_policy')][0])
        if (type(services) is not SimpleNamespace or vars(services).keys() != expected.keys()
                or any(vars(services)[key] is not operand for key, operand in expected.items())):
            raise ValueError('original CROSS shared apply services differ')
        prepared['policy_calls'] += 1
        apply_universe_ref = None
        try:
            market = value.get('market') or {}
            universe = market.get('last_universe')
            if (universe is not None and universe['data']['complete'] is True
                    and universe['ref'] is not None and prices is universe['prices_object']
                    and sym_map is universe['symbols_object']):
                ref = universe['ref']
                observation = market['records'].get(ref['id'])
                if (observation is not None and observation['data'] is universe['data']
                        and digest(observation) == ref['sha256']
                        and canonical(prices) == canonical(observation['data']['prices'])
                        and canonical(sym_map) == canonical(observation['data']['symbol_map'])):
                    apply_universe_ref = dict(ref)
        except (KeyError, TypeError, ValueError, OverflowError):
            # This additive join does not control publication of the basket itself.
            pass
        facts = _base(value, 'original_cross_basket_observation_v1', prepared['caller'],
            _span(prepared['start'], prepared['clock']))
        facts.update(phase='apply_started', slot=prepared['slot'],
            apply_policy_loaded=dict(prepared['apply_policy_loaded']),
            target_payload_sha256=prepared['payload_sha256'], legs=_legs(prepared, prepared['before']))
        if apply_universe_ref is not None:
            facts['apply_universe_ref'] = apply_universe_ref
        _publish(value, facts)
    except Exception:
        if type(prepared) is dict:
            prepared['policy_invalid'] = True
        value['capture'].counts['failures'] += 1
    finally:
        del frame, wrapper


def record_original_cross_entry_begin(host):
    """Register one actual leg before its original claim/reservation writes."""
    value = _active(host)
    if value is None or value['basket'] is None:
        return None
    frame = inspect.currentframe().f_back
    try:
        _caller(frame, host, 'CrossBot._open_leg')
        value['private_entry_id'] = None
        value['private_entry_symbol'] = None
        value['private_entry_direction'] = None
        value['private_tickets'] = []
        value['private_retained_bytes'] = 0
        if value['capture'].on_entry is not None:
            value['capture'].on_entry(dict(entry_id=frame.f_locals['entry_id'],
                symbol=frame.f_locals['full'], direction=frame.f_locals['side']))
            value['private_entry_id'] = frame.f_locals['entry_id']
            value['private_entry_symbol'] = frame.f_locals['full']
            value['private_entry_direction'] = frame.f_locals['side']
    except Exception:
        value['capture'].counts['failures'] += 1
    finally:
        del frame


_PRIVATE_CALLERS = {
    'exchange.create_order': (('bot_utils.futures_order', 'create_order_with_retry'),),
    'exchange.fetch_positions': (('config.exchange_config', 'safe_fetch_positions'),),
    'exchange.fetch_open_orders': (('bot_utils.futures_order', '_find_order_by_client_id'),),
    'exchange.fetch_orders': (('bot_utils.futures_order', '_find_order_by_client_id'),),
    'exchange.fetch_closed_orders': (('bot_utils.futures_order', '_find_order_by_client_id'),),
    'exchange.fetch_canceled_orders': (('bot_utils.futures_order', '_find_order_by_client_id'),),
    'exchange.fetch_my_trades': (('bot_utils.futures_order', '_find_order_by_client_id'),),
    'exchange.contractPrivateGetOrderExternalSymbolExternalOid':
        (('bot_utils.futures_order', '_find_order_by_client_id'),),
    'cross.verify.fetch_order': (('core.cross_bot', 'CrossBot._verify_entry_fill'),),
    'entry.reconcile.fetch_order': (('trading.entry_executor', '_refresh_order'),),
    'exchange.set_leverage': (('config.exchange_config', 'try_set_leverage'),),
    'exchange.set_margin_mode': (('config.exchange_config', 'safe_set_margin_mode'),),
    'exchange.contractPrivatePostPositionChangeLeverage':
        (('config.exchange_config', 'safe_set_margin_mode'),),
}


def _private_existing_receiver(capture, role, native_function):
    """Prove the already chosen receiver without triggering TLS clone resolution."""
    if type(native_function) is not MethodType:
        return None
    receiver = native_function.__self__
    method = role.rsplit('.', 1)[-1]
    native = native_function.__func__
    actual = inspect.getattr_static(receiver, method, None)
    if not (actual is native or (type(actual) is MethodType
            and actual.__self__ is receiver and actual.__func__ is native)):
        return None
    exchange = capture.exchange
    if receiver is exchange:
        return dict(method=method, generation=None, receiver_kind='direct')
    import bot_utils.thread_exchange as thread_exchange
    if type(exchange) is not thread_exchange.ThreadLocalExchange:
        return None
    tls = inspect.getattr_static(exchange, '_tls', None)
    if type(tls) is not threading.local:
        return None
    local = threading.local.__getattribute__(tls, '__dict__')
    generation = inspect.getattr_static(exchange, '_clone_generation', None)
    slot_generation = local.get('clone_generation')
    if (type(generation) is not int or generation < 0
            or type(slot_generation) is not int or slot_generation != generation
            or local.get('clone') is not receiver
            or inspect.getattr_static(exchange, '_closed', None) is not False):
        return None
    return dict(method=method, generation=generation, receiver_kind='existing_tls_clone')


def _private_callee_source(native_function, method, exchange):
    callee = native_function.__func__
    receiver = native_function.__self__
    module, name = getattr(callee, '__module__', None), getattr(callee, '__qualname__', None)
    allowed_modules = {type(receiver).__module__, 'ccxt.base.exchange'}
    if inspect.getattr_static(receiver, 'id', None) == 'binanceusdm':
        allowed_modules.add('ccxt.binance')
    if (type(module) is not str or type(name) is not str or len(module) > 128
            or len(name) > 128 or '<locals>' in name or module not in sys.modules
            or not module.startswith('ccxt.')
            or not type(receiver).__module__.startswith('ccxt.')
            or module not in allowed_modules
            or getattr(callee, '__name__', None) != method
            or not any(vars(cls).get(method) is callee for cls in type(receiver).__mro__)):
        return None
    try:
        from trading.original_futures_public_capture import _source_receiver
        source_receiver, _ = _origin('trading.original_futures_public_capture', '_source_receiver')
        if _source_receiver is not source_receiver:
            return None
        pinned_receiver, _, _, _, _ = source_receiver(exchange)
        if pinned_receiver is not receiver:
            return None
        original, manifest = _origin(module, name)
    except Exception:
        return None
    return manifest if original is callee else None


def _private_scope():
    """Require the exact running original leg, never merely a JSON or frame claim."""
    value = _CURRENT.get()
    if (type(value) is not dict or value.get('basket') is None
            or type(value.get('private_entry_id')) is not str or not value['private_entry_id']):
        return None
    capture = value.get('capture')
    if type(capture) is not OriginalCrossRuntimeCapture or not capture._matches():
        return None
    if value.get('feature_binding') is not None:
        _profiles, bindings = _cross_feature_prebound(capture.host, value)
        original = bindings['core.cross_bot.CrossBot._open_leg']
    else:
        original, _ = _origin('core.cross_bot', 'CrossBot._open_leg')
    frame = inspect.currentframe().f_back
    try:
        for _ in range(24):
            if frame is None:
                return None
            if (frame.f_code is original.__code__ and frame.f_globals is original.__globals__
                    and frame.f_locals.get('self') is capture.host
                    and frame.f_locals.get('entry_id') == value.get('private_entry_id')
                    and frame.f_locals.get('full') == value.get('private_entry_symbol')
                    and frame.f_locals.get('side') == value.get('private_entry_direction')):
                value['private_active_request'] = dict(
                    symbol=frame.f_locals.get('full'),
                    side='buy' if frame.f_locals.get('side') == 'LONG' else 'sell',
                    amount=frame.f_locals.get('contracts'),
                    leverage=frame.f_locals.get('lev_int'),
                    direction=frame.f_locals.get('side'),
                    client_id_sha256=_private_hash(frame.f_locals.get('_cid')))
                return value
            frame = frame.f_back
    finally:
        del frame
    return None


def _private_hash(value):
    if type(value) not in (str, int) or len(str(value)) > 256:
        return None
    return hashlib.sha256(str(value).encode('utf8')).hexdigest()


_PRIVATE_RETURN_BYTES = 65536
_PRIVATE_LEG_BYTES = 262144


def _private_graph_charge(value):
    """Charge exact builtin SDK graphs without copying or serializing content."""
    if type(value) not in (dict, list, tuple):
        return None
    pending, seen, active, nodes, charge = [(value, 0, False)], {}, set(), 0, 0
    while pending:
        item, depth, leaving = pending.pop()
        if leaving:
            active.remove(id(item))
            continue
        nodes += 1
        if nodes > 1024 or depth > 8:
            return None
        kind = type(item)
        if kind in (dict, list, tuple):
            identity = id(item)
            if identity in active:
                return None
            if identity in seen:
                if depth > seen[identity]:
                    return None  # A deeper alias could hide descendants past depth 8.
                continue  # The earlier traversal was at least this deep.
            seen[identity] = depth
            active.add(identity)
            pending.append((item, depth, True))
            if len(item) > 1024:
                return None
            charge += sys.getsizeof(item)
            if kind is dict:
                nodes += len(item)
                if nodes > 1024:
                    return None
                for key, child in item.items():
                    if type(key) is not str or len(key) > 256:
                        return None
                    charge += sys.getsizeof(key)
                    pending.append((child, depth+1, False))
            else:
                pending.extend((child, depth+1, False) for child in item)
        elif kind is str:
            if len(item) > 16384:
                return None
            charge += sys.getsizeof(item)
        elif kind is int:
            if item.bit_length() > 256:
                return None
            charge += sys.getsizeof(item)
        elif kind is float:
            if not math.isfinite(item):
                return None
            charge += sys.getsizeof(item)
        elif item is None or kind is bool:
            charge += sys.getsizeof(item)
        else:
            return None
        if charge > _PRIVATE_RETURN_BYTES:
            return None
    return charge


def _private_projection(value):
    """Freeze verifier operands; never copy or emit `info`/account graphs."""
    if type(value) is dict:
        public = tuple(sorted(_private_public_order(value).items()))
        # Quantity/price inputs used by the verifier stay internal to this leg.
        # In particular, position size is never emitted as account data.
        relevant = []
        for key in ('average', 'contracts', 'size', 'entryPrice', 'entry_price'):
            item = value.get(key)
            if type(item) not in (str, int, float, type(None)):
                return None
            if type(item) is str and len(item) > 64:
                return None
            if type(item) is float and not math.isfinite(item):
                return None
            relevant.append((key, key in value, item))
        return public, tuple(relevant)
    if type(value) in (list, tuple):
        if len(value) > 64:
            return None
        return tuple(_private_projection(row) if type(row) is dict else None for row in value)
    return None


def _private_release_ticket(value, ticket):
    value['private_retained_bytes'] = max(0, value['private_retained_bytes']
        - ticket['retained_charge'] - sum(item[2] for item in ticket['derived_objects']))
    ticket['return_object'] = None
    ticket['retained_charge'] = 0
    ticket['frozen_projection'] = None
    ticket['derived_objects'].clear()
    ticket['native_function'] = None


def _private_current_return(value, ticket):
    raw = ticket['return_object']
    if raw is None:
        return False
    charge = _private_graph_charge(raw)
    if (charge is None or _private_projection(raw) != ticket['frozen_projection']
            or value['private_retained_bytes'] - ticket['retained_charge'] + charge > _PRIVATE_LEG_BYTES):
        _private_release_ticket(value, ticket)
        return False
    value['private_retained_bytes'] += charge - ticket['retained_charge']
    ticket['retained_charge'] = charge
    return True


def _private_current_derived(value, ticket, index):
    obj, frozen, previous_charge = ticket['derived_objects'][index]
    charge = _private_graph_charge(obj)
    if (charge is None or _private_projection(obj) != frozen
            or value['private_retained_bytes'] - previous_charge + charge > _PRIVATE_LEG_BYTES):
        ticket['derived_objects'].pop(index)
        value['private_retained_bytes'] -= previous_charge
        return False
    value['private_retained_bytes'] += charge - previous_charge
    ticket['derived_objects'][index] = (obj, frozen, charge)
    return True


def _private_public_order(value):
    if type(value) is not dict:
        return None
    out = {}
    symbol = value.get('symbol')
    if type(symbol) is str and len(symbol) <= 64:
        out['symbol'] = symbol
    side = value.get('side')
    if side in ('buy', 'sell'):
        out['side'] = side
    status = value.get('status')
    if status in ('open', 'closed', 'canceled', 'cancelled', 'rejected', 'expired'):
        out['status'] = status
    for name in ('amount', 'filled', 'timestamp'):
        item = value.get(name)
        if type(item) in (int, float) and math.isfinite(item):
            out[name] = item
    for name in ('id', 'orderId', 'clientOrderId'):
        hashed = _private_hash(value.get(name))
        if hashed is not None:
            out[name+'_sha256'] = hashed
    return out


def _private_request(role, args, kwargs):
    # Never traverse arbitrary SDK parameters, response.info, auth or account data.
    out = {}
    if role == 'exchange.create_order' and len(args) == 4:
        symbol, order_type, side, amount = args
        if (type(symbol) is str and len(symbol) <= 64 and order_type == 'market'
                and side in ('buy', 'sell') and type(amount) in (int, float)
                and math.isfinite(amount) and amount > 0):
            out.update(symbol=symbol, side=side, amount=amount)
            params = kwargs.get('params')
            if type(params) is dict:
                out['client_id_sha256'] = _private_hash(params.get('clientOrderId'))
    elif role in ('exchange.set_leverage', 'exchange.set_margin_mode') and len(args) == 2:
        params = kwargs.get('params') if type(kwargs) is dict else None
        if (type(kwargs) is dict and set(kwargs) in (set(), {'params'})
                and (params is None or type(params) is dict)):
            first, symbol = args
            if type(symbol) is str and 0 < len(symbol) <= 64:
                if role == 'exchange.set_leverage':
                    if type(first) is int and first > 0:
                        out.update(symbol=symbol, leverage=first)
                elif type(first) is str and first in ('cross', 'isolated'):
                    out.update(symbol=symbol, mode=first)
            if type(params) is dict and set(params) <= {'openType', 'positionType', 'mgnMode', 'marginCoin', 'leverage', 'direction'}:
                for key in ('openType', 'positionType', 'mgnMode', 'marginCoin', 'leverage', 'direction'):
                    item = params.get(key)
                    if key in params and type(item) in (str, int, float) and (type(item) is not str or len(item) <= 16) and (type(item) is not float or math.isfinite(item)):
                        out[key] = item
    elif role == 'exchange.contractPrivatePostPositionChangeLeverage' and len(args) == 1 and type(kwargs) is dict and not kwargs:
        operand = args[0]
        if type(operand) is dict and set(operand) == {'symbol', 'leverage', 'openType', 'positionType'}:
            market_id = operand.get('symbol')
            if type(market_id) is str and 0 < len(market_id) <= 64:
                out['market_id'] = market_id
            for key in ('leverage', 'openType', 'positionType'):
                item = operand.get(key)
                if type(item) is int:
                    out[key] = item
    elif role in ('cross.verify.fetch_order', 'entry.reconcile.fetch_order') and len(args) == 2:
        if type(args[1]) is str and len(args[1]) <= 64:
            out.update(symbol=args[1], order_id_sha256=_private_hash(args[0]))
    elif role == 'exchange.fetch_positions' and len(args) <= 1:
        symbols = args[0] if args else ()
        if type(symbols) in (tuple, list) and len(symbols) <= 8:
            out['symbols'] = [s for s in symbols if type(s) is str and len(s) <= 64]
    elif role == 'exchange.contractPrivateGetOrderExternalSymbolExternalOid' and len(args) == 1:
        operand = args[0]
        if type(operand) is dict:
            market_id = operand.get('symbol')
            if type(market_id) is str and len(market_id) <= 64:
                out['market_id'] = market_id
            out['client_id_sha256'] = _private_hash(operand.get('external_oid'))
    elif role in _PRIVATE_CALLERS:
        if args and type(args[0]) is str and len(args[0]) <= 64:
            out['symbol'] = args[0]
    return out


def _private_request_binding(role, request, value, source_locals, identity_bound=False):
    entry = value.get('private_active_request', {})
    symbol = entry.get('symbol')
    if type(symbol) is not str or not symbol:
        return 'unbound_missing_original_entry_symbol'
    if role in ('exchange.set_leverage', 'exchange.set_margin_mode',
                'exchange.contractPrivatePostPositionChangeLeverage'):
        def exact_fields(actual, expected):
            return (type(actual) is dict and actual.keys() == expected.keys()
                    and all(type(actual[k]) is type(v) and actual[k] == v
                            for k, v in expected.items()))
        direction = entry.get('direction')
        leverage = entry.get('leverage')
        if (not identity_bound or source_locals.get('symbol') != symbol
                or type(direction) is not str or direction not in ('LONG', 'SHORT')
                or type(source_locals.get('direction')) is not str
                or source_locals.get('direction') != direction
                or type(leverage) is not int or leverage <= 0
                or type(source_locals.get('leverage')) is not int
                or source_locals.get('leverage') != leverage):
            return 'unbound_admin_entry_context'
        params = source_locals.get('params')
        if role == 'exchange.set_leverage':
            if (type(source_locals.get('margin_mode')) is not str
                    or source_locals.get('margin_mode') != 'cross' or request.get('symbol') != symbol
                    or type(request.get('leverage')) is not int
                    or request.get('leverage') != leverage or type(params) is not dict):
                return 'unbound_admin_leverage_request'
            shapes = ({'openType': 2, 'positionType': 2 if direction == 'SHORT' else 1},
                      {'mgnMode': 'cross'}, {'marginCoin': 'USDT'}, {})
            if not any(exact_fields(params, shape) for shape in shapes):
                return 'unbound_admin_leverage_params'
            if any(type(request.get(k)) is not type(v) or request.get(k) != v
                   for k, v in params.items()):
                return 'unbound_admin_leverage_params'
        elif role == 'exchange.set_margin_mode':
            expected = {'leverage': leverage, 'direction': direction.lower()}
            if (type(source_locals.get('mode')) is not str or source_locals.get('mode') != 'cross'
                    or request.get('symbol') != symbol or type(request.get('mode')) is not str
                    or request.get('mode') != 'cross' or type(params) is not dict
                    or not exact_fields(params, expected)
                    or any(type(request.get(k)) is not type(v) or request.get(k) != v
                           for k, v in expected.items())):
                return 'unbound_admin_margin_request'
        else:
            native_request = source_locals.get('native_request')
            market = source_locals.get('market')
            if (type(source_locals.get('mode')) is not str or source_locals.get('mode') != 'cross'
                    or type(native_request) is not dict
                    or type(market) is not dict or market.get('symbol') != symbol
                    or market.get('contract') is not True or market.get('spot') is not False
                    or type(market.get('id')) is not str or not market['id']):
                return 'unbound_admin_native_market'
            expected = {'symbol': market['id'], 'leverage': leverage, 'openType': 2,
                        'positionType': 2 if direction == 'SHORT' else 1}
            if (not exact_fields(native_request, expected) or request.get('market_id') != expected['symbol']
                    or any(type(request.get(k)) is not type(v) or request.get(k) != v
                           for k, v in expected.items() if k != 'symbol')):
                return 'unbound_admin_native_request'
        return 'entry_admin_configuration_bound'
    if role == 'exchange.create_order':
        amount = entry.get('amount')
        if (request.get('symbol') == symbol and request.get('side') == entry.get('side')
                and type(amount) in (int, float) and math.isfinite(amount)
                and request.get('amount') == amount
                and request.get('client_id_sha256') is not None
                and request['client_id_sha256'] == entry.get('client_id_sha256')):
            return 'entry_symbol_side_amount_client_id_bound'
        return 'unbound_create_request_differs_from_original_entry'
    if role in ('cross.verify.fetch_order', 'entry.reconcile.fetch_order'):
        expected = source_locals.get('oid' if role.startswith('cross.') else 'order_id')
        if (request.get('symbol') == symbol and request.get('order_id_sha256') is not None
                and request['order_id_sha256'] == _private_hash(expected)):
            return 'entry_symbol_and_original_order_id_bound'
        return 'unbound_fetch_request_differs_from_original_caller'
    if role == 'exchange.contractPrivateGetOrderExternalSymbolExternalOid':
        if (source_locals.get('symbol_full') == symbol
                and request.get('market_id') == source_locals.get('market_id')
                and request.get('client_id_sha256') is not None
                and request['client_id_sha256'] == _private_hash(source_locals.get('cid'))
                and request['client_id_sha256'] == entry.get('client_id_sha256')):
            return 'mexc_exact_entry_client_id_bound'
        return 'unbound_mexc_lookup_request_differs'
    if role == 'exchange.fetch_positions':
        if request.get('symbols') == [symbol]:
            return 'position_snapshot_symbol_only'
        return 'position_snapshot_global_or_unbound'
    if (request.get('symbol') == symbol and source_locals.get('symbol_full') == symbol):
        return 'lookup_symbol_only_client_id_not_requested'
    return 'unbound_lookup_request_differs_from_entry'


def begin_original_cross_private_call(role, native_function, args, kwargs, caller_frame):
    """Return an opaque in-invocation ticket, or None; never control the SDK call."""
    if role not in _PRIVATE_CALLERS:
        return None
    value = _private_scope()
    if value is None or len(value.get('private_tickets', ())) >= 128:
        return None
    capture = value['capture']
    receiver = _private_existing_receiver(capture, role, native_function)
    if receiver is None:
        return None
    source, source_locals = None, None
    frame = caller_frame
    try:
        for _ in range(16):
            if frame is None:
                break
            for module, name in _PRIVATE_CALLERS[role]:
                original, manifest = _origin(module, name)
                if frame.f_code is original.__code__ and frame.f_globals is original.__globals__:
                    source = dict(module=module, function=name, manifest_sha256=manifest)
                    source_locals = {key: frame.f_locals.get(key) for key in
                        ('oid', 'order_id', 'symbol_full', 'market_id', 'cid',
                         'symbol', 'direction', 'leverage', 'margin_mode', 'mode',
                         'params', 'native_request', 'market')}
                    break
            if source is not None:
                break
            frame = frame.f_back
    finally:
        del frame
    if source is None:
        return None
    callee = native_function.__func__
    code = getattr(callee, '__code__', None)
    callee_code_hash = hashlib.sha256(code.co_code).hexdigest() if code is not None else None
    callee_manifest = _private_callee_source(native_function, receiver['method'], capture.exchange)
    request = _private_request(role, args, kwargs)
    identity_bound = False
    if role in ('exchange.set_leverage', 'exchange.set_margin_mode'):
        params = source_locals.get('params')
        identity_bound = (type(kwargs) is dict and type(params) is dict and
            ((set(kwargs) == {'params'} and kwargs['params'] is params)
             or (role == 'exchange.set_leverage' and not kwargs and not params)))
    elif role == 'exchange.contractPrivatePostPositionChangeLeverage':
        identity_bound = (len(args) == 1 and args[0] is source_locals.get('native_request')
                          and type(kwargs) is dict and not kwargs)
    binding = _private_request_binding(role, request, value, source_locals, identity_bound)
    ticket = dict(role=role, caller=source, request=request, request_binding=binding,
                  callee_method=receiver['method'], callee_code_sha256=callee_code_hash,
                  callee_source=('loaded_original_source_bound' if callee_manifest is not None
                                 else 'callee_source_unqualified'),
                  callee_manifest_sha256=callee_manifest,
                  native_function=native_function,
                  receiver_kind=receiver['receiver_kind'],
                  clone_generation=receiver['generation'],
                  entry_id_sha256=_private_hash(value['private_entry_id']),
                  operation_id_sha256=_private_hash(capture.context.operation_id),
                  invocation_id_sha256=_private_hash(capture.context.invocation_id),
                  monotonic_before_ns=time.monotonic_ns(), return_object=None,
                  retained_charge=0, frozen_projection=None,
                  derived_objects=[], completed=False)
    value['private_tickets'].append(ticket)
    return ticket


def cancel_original_cross_private_call(ticket):
    """Discard a prepared ticket when the native call was never dispatched."""
    value = _CURRENT.get()
    if value is None:
        return
    tickets = value.get('private_tickets', ())
    for index, issued in enumerate(tickets):
        if issued is ticket and not issued['completed']:
            tickets.pop(index)
            _private_release_ticket(value, ticket)
            return


def finish_original_cross_private_call(ticket, result=None, error=None):
    if ticket is None:
        return
    value = _private_scope()
    if (value is None or not any(ticket is issued for issued in value.get('private_tickets', ()))
            or ticket['completed']):
        return
    ticket['completed'] = True
    receiver = _private_existing_receiver(value['capture'], ticket['role'], ticket['native_function'])
    if (receiver is None or receiver['generation'] != ticket['clone_generation']
            or _private_callee_source(ticket['native_function'], ticket['callee_method'], value['capture'].exchange)
                != ticket['callee_manifest_sha256']):
        ticket['callee_source'] = 'callee_source_unqualified_after_call'
    retained_charge = _private_graph_charge(result) if error is None else None
    projection = _private_projection(result) if retained_charge is not None else None
    if (retained_charge is not None and projection is not None
            and value['private_retained_bytes'] + retained_charge <= _PRIVATE_LEG_BYTES):
        value['private_retained_bytes'] += retained_charge
        ticket['retained_charge'] = retained_charge
        ticket['frozen_projection'] = projection
        ticket['return_object'] = result
    event = dict(kind='original_cross_private_source_call_v2', role=ticket['role'],
                 caller=ticket['caller'], callee_method=ticket['callee_method'],
                 callee_code_sha256=ticket['callee_code_sha256'], request=ticket['request'],
                 request_binding=ticket['request_binding'],
                 callee_source=ticket['callee_source'],
                 callee_manifest_sha256=ticket['callee_manifest_sha256']
                     if ticket['callee_source'] == 'loaded_original_source_bound' else None,
                 receiver_kind=ticket['receiver_kind'],
                 clone_generation=ticket['clone_generation'],
                 entry_id_sha256=ticket['entry_id_sha256'],
                 operation_id_sha256=ticket['operation_id_sha256'],
                 invocation_id_sha256=ticket['invocation_id_sha256'],
                 monotonic_before_ns=ticket['monotonic_before_ns'],
                 monotonic_after_ns=time.monotonic_ns(),
                 outcome='returned' if error is None else 'raised',
                 returned=_private_public_order(result),
                 exception_type=None if error is None else type(error).__name__,
                 return_retained=ticket['return_object'] is not None,
                 source_authority='invocation_only')
    capture = value['capture']
    if len(capture.private_source_events) < 1024:
        ticket['event_index'] = len(capture.private_source_events)
        capture.private_source_events.append(event)


def invoke_original_cross_private_direct(role, native_function, args):
    """Neutral wrapper for the two original direct fetch_order call sites."""
    ticket = None
    try:
        ticket = begin_original_cross_private_call(role, native_function, args, {}, inspect.currentframe().f_back)
    except Exception:
        pass
    try:
        result = native_function(*args)
    except BaseException as primary:
        try:
            finish_original_cross_private_call(ticket, error=primary)
        except Exception:
            pass
        except BaseException as cleanup:
            primary.add_note('CROSS private call capture: '+type(cleanup).__name__)
        raise
    try:
        finish_original_cross_private_call(ticket, result=result)
    except Exception:
        pass
    return result


def record_original_cross_private_order_copy(source, derived):
    """Bind only a same-quantity, same-identity original executor copy."""
    value = _private_scope()
    if value is None or type(source) is not dict or type(derived) is not dict:
        return
    frame = inspect.currentframe().f_back
    try:
        matched_caller = False
        for name in ('_refresh_order', '_with_verified_fill_notional'):
            original, _ = _origin('trading.entry_executor', name)
            if frame.f_code is original.__code__ and frame.f_globals is original.__globals__:
                matched_caller = True
                break
        if not matched_caller:
            return
    finally:
        del frame
    if (_private_hash(source.get('id') or source.get('orderId')) is None
            or 'filled' not in source or source['filled'] != derived.get('filled')):
        return
    fields = ('id', 'orderId', 'clientOrderId', 'symbol', 'side', 'amount',
              'filled', 'average', 'status', 'timestamp')
    if any((key in source) != (key in derived) or source.get(key) != derived.get(key)
           for key in fields):
        return
    derived_charge = _private_graph_charge(derived)
    derived_projection = _private_projection(derived) if derived_charge is not None else None
    if (derived_charge is None or derived_projection is None
            or value['private_retained_bytes'] + derived_charge > _PRIVATE_LEG_BYTES):
        return
    for ticket in value['private_tickets']:
        if not ticket.get('completed') or not _private_current_return(value, ticket):
            continue
        raw = ticket['return_object']
        source_is_current = source is raw or (
            type(raw) in (list, tuple) and any(source is obj for obj in raw))
        source_is_derived = any(
            _private_current_derived(value, ticket, i)
            for i in range(len(ticket['derived_objects'])-1, -1, -1)
            if ticket['derived_objects'][i][0] is source)
        if source_is_current or source_is_derived:
            if (len(ticket['derived_objects']) < 8
                    and value['private_retained_bytes'] + derived_charge <= _PRIVATE_LEG_BYTES):
                ticket['derived_objects'].append((derived, derived_projection, derived_charge))
                value['private_retained_bytes'] += derived_charge
            return


def record_original_cross_private_fill_choice(host, source, kind):
    """Record the actual verifier branch; an unbound copy stays unqualified."""
    value = _private_scope()
    if value is None:
        return
    frame = inspect.currentframe().f_back
    try:
        original, _ = _origin('core.cross_bot', 'CrossBot._verify_entry_fill')
        if frame.f_code.co_name == '_private_choice':
            frame = frame.f_back
        if (frame is None or frame.f_code is not original.__code__
                or frame.f_globals is not original.__globals__
                or frame.f_locals.get('self') is not host):
            return
    finally:
        del frame
    matched = []
    for ticket in value['private_tickets']:
        if not ticket.get('completed') or not _private_current_return(value, ticket):
            continue
        if ticket['role'] in ('exchange.set_leverage', 'exchange.set_margin_mode',
                              'exchange.contractPrivatePostPositionChangeLeverage'):
            continue  # Configuration ACKs are never order fills.
        if kind in ('order', 'order_refresh'):
            public = _private_public_order(source)
            if type(public) is not dict or type(public.get('filled')) not in (int, float) or public['filled'] <= 0:
                continue
        raw = ticket['return_object']
        direct_match = raw is source or (
            type(raw) in (list, tuple) and any(item is source for item in raw))
        derived_match = any(
            _private_current_derived(value, ticket, i)
            for i in range(len(ticket['derived_objects'])-1, -1, -1)
            if ticket['derived_objects'][i][0] is source)
        if direct_match or derived_match:
            matched.append(ticket)
    runtime_index = matched[0].get('event_index') if len(matched) == 1 else None
    direct = False
    if runtime_index is not None:
        raw = matched[0]['return_object']
        direct = raw is source or (type(raw) in (list, tuple) and any(item is source for item in raw))
    capture = value['capture']
    binding = matched[0]['request_binding'] if runtime_index is not None else 'unbound_no_unique_runtime_call'
    callee_source = matched[0]['callee_source'] if runtime_index is not None else 'callee_source_unqualified'
    request_bound = binding in (
        'entry_symbol_side_amount_client_id_bound',
        'entry_symbol_and_original_order_id_bound',
        'mexc_exact_entry_client_id_bound')
    source_index = (runtime_index if kind in ('order', 'order_refresh') and request_bound
                    and callee_source == 'loaded_original_source_bound' else None)
    event = dict(kind='original_cross_private_fill_choice_v2',
                 entry_id_sha256=_private_hash(value['private_entry_id']), choice=kind,
                 operation_id_sha256=_private_hash(capture.context.operation_id),
                 invocation_id_sha256=_private_hash(capture.context.invocation_id),
                 runtime_call_index=runtime_index, source_call_index=source_index,
                 request_binding=binding, callee_source=callee_source,
                 source_binding=('position_snapshot_not_fill_delta' if kind == 'position'
                     else 'original_private_call_return_identity' if direct and source_index is not None
                     else 'original_private_call_executor_copy' if source_index is not None
                     else 'runtime_return_identity_only' if direct and runtime_index is not None
                     else 'runtime_executor_copy_only' if runtime_index is not None
                     else 'unbound_derived_or_missing'),
                 monotonic_ns=time.monotonic_ns(), source_authority='invocation_only')
    if len(capture.private_source_events) < 1024:
        capture.private_source_events.append(event)


def finish_original_cross_private_leg(host):
    """Cleanup only: drop SDK references at the original leg wrapper's finally."""
    value = _CURRENT.get()
    if type(value) is not dict or value.get('capture') is None or value['capture'].host is not host:
        return
    try:
        for ticket in value.get('private_tickets', ()):
            _private_release_ticket(value, ticket)
    finally:
        value['private_tickets'] = []
        value['private_entry_id'] = None
        value['private_entry_symbol'] = None
        value['private_entry_direction'] = None
        value['private_active_request'] = None
        value['private_retained_bytes'] = 0


def _rebalance_entry_sizing(value, host, frame):
    basket = value['basket']
    if host.simulation or basket.get('policy_calls') != 1 or basket['policy_invalid']:
        return None
    quality = frame.f_back
    policy = quality.f_back
    _, code, namespace, manifest = basket['policy_sources'][
        ('trading.cross_execution_policy', 'run_cross_apply')]
    if policy is None or policy.f_code is not code or policy.f_globals is not namespace:
        return None
    _caller(quality, host, 'CrossBot._open_leg_with_quality')
    leg, checked, applied = frame.f_locals, quality.f_locals, policy.f_locals
    attempt = basket['policy_operands'][-1]
    if (applied.get('host') is not host or applied.get('attempt') is not attempt
            or leg['authority'] is not attempt.authority
            or checked['authority'] is not attempt.authority
            or (leg['base'], leg['side']) != (applied['base'], applied['side'])
            or (leg['base'], leg['side']) not in applied['to_open']
            or leg['full'] != applied['sym_map'][leg['base']]
            or leg['notional'] != checked['notional'] or leg['notional'] != applied['notional']):
        raise ValueError('original CROSS rebalance sizing operands differ')
    for name, role in (('after_closes', 'CrossBot._cross_after_closes'),
                       ('open_phase', 'CrossBot._cross_prepare_open_phase')):
        original, _ = _origin('core.cross_bot', role)
        if applied[name] is not original:
            return None
    return dict(policy_manifest_sha256=manifest,
        planned_notional_usdt=leg['notional'], planned_gross_cap_usdt=applied['gross'],
        reference_price=leg['exec_price'], request_cost_usdt=leg['actual_cost'],
        margin_per_leg_operand_usdt=applied['margin_per_leg'],
        free_margin_check_leg_count=applied['new_needed'],
        free_margin_check_passed=applied['new_needed'] * applied['margin_per_leg'] <= 0.95 * applied['free'])


def record_original_cross_entry_promotion(host, observation, *, result):
    value = _active(host)
    if value is None or value['basket'] is None:
        return None
    frame = inspect.currentframe().f_back
    try:
        wrapper, _ = _origin('trading.original_cross_state_capture', 'invoke_original_cross_state_promotion')
        if (frame.f_code is not wrapper.__code__ or frame.f_globals is not wrapper.__globals__
                or frame.f_locals.get('host') is not host or frame.f_locals.get('observation') is not observation
                or frame.f_locals.get('result') is not result or result is not True):
            raise ValueError('actual original CROSS promotion wrapper required')
        inspector, _ = _origin('trading.original_cross_state_capture', 'inspect_original_cross_state_observation')
        event = inspector(observation).to_native()
        context = value['capture'].context
        if (event['stage'] != 'entry_promotion' or event['state'] != 'RECORDED'
                or event['invocation_id'] != context.invocation_id
                or event['operation_id'] != context.operation_id
                or canonical(event['scope']) != canonical(dict(context.scope))):
            raise ValueError('matching original CROSS final promotion required')
        caller_frame = frame.f_back
        for _ in range(64):
            if caller_frame is None:
                break
            if caller_frame.f_code.co_qualname == 'CrossBot._open_leg':
                break
            caller_frame = caller_frame.f_back
        caller = _caller(caller_frame, host, 'CrossBot._open_leg')
        row = event['after']
        if row['entry_id'] != caller_frame.f_locals['entry_id']:
            raise ValueError('original CROSS entry generation differs')
        facts = _base(value, 'original_cross_entry_observation_v1', caller,
            _span(event['monotonic_before_ns'], event['capture_before']))
        facts.update(entry_id=row['entry_id'], symbol=event['symbol'], direction=event['direction'],
            requested_contracts=caller_frame.f_locals.get('contracts'),
            native_result=dict(contracts=caller_frame.f_locals.get('amount'),
                contract_size=caller_frame.f_locals.get('cs'), fill_price=caller_frame.f_locals.get('fill'),
                leverage=caller_frame.f_locals.get('lev'), margin_usdt=caller_frame.f_locals.get('stored_margin'),
                fees_paid=caller_frame.f_locals.get('fees'),
                entry_verified=caller_frame.f_locals.get('provisional') is False,
                margin_from_fill=event['margin_verified'] is True
                    and caller_frame.f_locals.get('provisional') is False,
                quantity_unit='simulated_base_units' if host.simulation else 'exchange_contracts'),
            original_order=None if host.simulation else _order_projection(caller_frame.f_locals.get('order')),
            state_event_ref=dict(kind=event['kind'], id=event['observation_id'], sha256=digest(event),
                writer_id=event['writer_id'], revision=event['revision_after']))
        try:
            sizing = _rebalance_entry_sizing(value, host, caller_frame)
            if sizing is not None:
                _validate_rebalance_entry_sizing(facts, sizing)
                facts['rebalance_sizing'] = sizing
        except Exception:
            value['capture'].counts['failures'] += 1
        return _publish(value, facts)
    except Exception:
        value['capture'].counts['failures'] += 1
        return None
    finally:
        del frame


"""Append-only RuntimeCapture proposal, not a standalone executable module.

Requires the matching CROSS contract/Store/reader additions before integration.
Existing Core numerical operations, model scopes and gate returns stay original.
"""

# Uses the existing module's _CURRENT/_active/_caller/_base/_span/_origin,
# OriginalCrossObservation/_OBSERVATIONS/_SEAL, canonical/digest and actor checks.
_CROSS_FEATURE_PHASES = WeakKeyDictionary()
_CROSS_PENDING_FEATURES = WeakKeyDictionary()
_CROSS_FEATURE_ORDER = (
    'score', 'spread_bps', 'side_sign', 'target_side_count', 'rank_position',
    'rank_count', 'return_pct', 'funding_rate_pct', 'universe_count',
    'universe_median_return_pct', 'universe_dispersion_pct', 'market_breadth_positive_pct',
    'long_short_separation_pct', 'separation_to_dispersion', 'btc_return_pct',
    'btc_realized_vol_24h_pct', 'average_pairwise_correlation', 'correlation_pair_count',
    'liquidity_max_symbol_share', 'expected_funding_carry_8h_pct', 'funding_coverage',
)
_CROSS_FEATURE_UNITS = (
    'quality_score_points_0_100', 'basis_points', 'direction_sign', 'count',
    'ordinal', 'count', 'percentage_points', 'percentage_points', 'count',
    'percentage_points', 'percentage_points', 'percentage_points', 'percentage_points',
    'ratio', 'percentage_points', 'percentage_points', 'correlation', 'count',
    'fraction', 'original_public_carry_8h_percentage_points', 'fraction',
)
_CROSS_FEATURE_ROLES = (
    ('core.cross_bot', 'CrossBot._open_leg'),
    ('core.cross_bot', 'CrossBot._prepare_cross_live_entries'),
    ('core.cross_bot', 'CrossBot._score_cross_entry_quality'),
    ('core.cross_bot', 'CrossBot._calculate_cross_entry_quality'),
    ('core.cross_bot', 'CrossBot._cross_entry_book'),
    ('trading.entry_quality', 'score_cross_leg_entry'),
    ('trading.expectancy_telemetry', 'expectancy_feature_value'),
    ('trading.expectancy_telemetry', 'expectancy_feature_bps'),
)


class _OriginalCrossFeaturePhase(OriginalCrossObservation):
    """Private actual-caller ticket; the public observation inspector rejects it."""


def _cross_raw_leaf(value):
    """Finite original values or closed unknown metadata; no nested/auth dump."""
    if value is None:
        return dict(status='missing', value=None, source_type='NoneType')
    if type(value) in (int, float):
        try:
            if math.isfinite(value):
                return dict(status='numeric', value=value, source_type=type(value).__name__)
        except OverflowError:
            pass
        return dict(status='invalid_nonfinite', value=None, source_type=type(value).__name__)
    if type(value) is bool:
        return dict(status='invalid_boolean', value=value, source_type='bool')
    if type(value) is str and value == '':
        return dict(status='empty', value='', source_type='str')
    # An invalid financial field must not copy arbitrary strings/containers
    # containing a URL/header/token into an observation or exception log.
    return dict(status='unsupported_type', value=None, source_type=type(value).__name__[:64])


def _cross_feature_origins(host, *, check_score=True, return_bindings=False, return_manifests=False):
    from abc import ABCMeta
    from types import MethodType
    import inspect
    import sys
    from trading.native_training_qualification import _origin as native_origin
    functions = {}; profiles = {}; manifests = {}; compiled = {}  # Fresh for THIS pre/post group only.
    for module,name in _CROSS_FEATURE_ROLES:
        function,manifest = native_origin(module,name,compiled=compiled)
        fingerprint = manifest.sha256
        functions[module+'.'+name] = function
        profiles[module+'.'+name] = fingerprint
        manifests[module+'.'+name] = manifest
    module = sys.modules['core.cross_bot']; cls = vars(module)['CrossBot']
    if type(cls) is not ABCMeta:
        raise ValueError('original CROSS ABC class descriptor required')
    score = functions['core.cross_bot.CrossBot._score_cross_entry_quality']
    if check_score:
        target = getattr(host,'_score_cross_entry_quality',None)
        if type(target) is not MethodType or target.__self__ is not host or target.__func__ is not score:
            raise ValueError('actual original CROSS dynamic score target required')
    # Book and Calculate are direct CLASS calls in the original bodies.
    # Do not inspect/reject unused instance overrides of either method.
    for name in ('_cross_entry_book','_calculate_cross_entry_quality'):
        if inspect.getattr_static(cls,name) is not functions['core.cross_bot.CrossBot.'+name]:
            raise ValueError('original CROSS class target descriptor differs')
    for name in ('_open_leg','_prepare_cross_live_entries','_score_cross_entry_quality'):
        function = functions['core.cross_bot.CrossBot.'+name]
        if function.__globals__.get('CrossBot') is not cls:
            raise ValueError('original CROSS class-call globals alias differs')
    bindings = dict(functions, actual_class=cls, actual_receiver=host)
    if return_manifests:
        return profiles, bindings, manifests
    return (profiles,bindings) if return_bindings else profiles


def _cross_same_target_bindings(left,right):
    return set(left)==set(right) and all(left[key] is right[key] for key in left)


def _cross_feature_invocation_begin(host):
    """Full native source/role validation before any prepared market books."""
    from trading.loaded_code_identity import FrozenFunction
    profiles, bindings, manifests = _cross_feature_origins(
        host, check_score=False, return_bindings=True, return_manifests=True)
    rows = []; source_hashes = {}
    _market_source_snapshot(__name__, source_hashes)
    simple = (type(None), bool, int, float, str, bytes)
    for module, name in _CROSS_FEATURE_ROLES:
        key = module+'.'+name; function = bindings[key]; frozen = manifests[key]
        defaults, keywords = function.__defaults__, function.__kwdefaults__
        # These eight original roles have only closed scalar defaults. Never
        # let mutable nested defaults gain an identity-only hot-path shortcut.
        if (function.__closure__ is not None
                or defaults is not None and (type(defaults) is not tuple or any(type(v) not in simple for v in defaults))
                or keywords is not None and (type(keywords) is not dict or any(type(k) is not str or type(v) not in simple for k,v in keywords.items()))
                or type(frozen) is not FrozenFunction or frozen.function is not function or frozen.sha256 != profiles[key]):
            raise ValueError('closed original CROSS feature binding required')
        _market_source_snapshot(module, source_hashes)
        rows.append((module, name, sys.modules[module], vars(sys.modules[module])['__file__'], function, function.__code__, function.__globals__,
            defaults, keywords, None if keywords is None else tuple(keywords.items()),
            function.__closure__, function.__module__, function.__qualname__, frozen, frozen.sha256))
    return host, bindings['actual_class'], tuple(rows), tuple(source_hashes.items())


def _cross_feature_prebound(host, value, *, check_score=False):
    try:
        return _cross_feature_current(host, value, check_score=check_score)
    except Exception:
        value['feature_invalid'] = True
        raise


def _cross_feature_current(host, value, *, check_score=False):
    """Check exact invocation heads only; full disk/loaded POST still follows."""
    from abc import ABCMeta
    snapshot = value['feature_binding']
    receiver, cls, rows, _source_hashes = snapshot
    if receiver is not host or type(cls) is not ABCMeta or _active(host) is not value:
        raise ValueError('original CROSS feature invocation changed')
    functions = {}; profiles = {}
    for module, name, owner, source_file, function, code, namespace, defaults, keywords, items, closure, module_name, qualname, frozen, fingerprint in rows:
        actual = sys.modules.get(module)
        if actual is not owner or vars(actual).get('__file__') is not source_file:
            raise ValueError('original CROSS feature module changed')
        target = actual
        for part in name.split('.'):
            target = inspect.getattr_static(target, part)
        if (target is not function or function.__code__ is not code or function.__globals__ is not namespace
                or function.__defaults__ is not defaults or function.__kwdefaults__ is not keywords
                or function.__closure__ is not closure or function.__module__ is not module_name
                or function.__qualname__ is not qualname or frozen.function is not function or frozen.sha256 is not fingerprint
                or keywords is not None and (len(keywords) != len(items)
                    or any(k is not before_k or v is not before_v for (k,v),(before_k,before_v) in zip(keywords.items(),items)))):
            raise ValueError('original CROSS feature function changed')
        functions[module+'.'+name] = function; profiles[module+'.'+name] = fingerprint
    if vars(sys.modules['core.cross_bot']).get('CrossBot') is not cls:
        raise ValueError('original CROSS class changed')
    for name in ('_cross_entry_book','_calculate_cross_entry_quality'):
        if inspect.getattr_static(cls,name) is not functions['core.cross_bot.CrossBot.'+name]:
            raise ValueError('original CROSS class target descriptor differs')
    for name in ('_open_leg','_prepare_cross_live_entries','_score_cross_entry_quality'):
        if functions['core.cross_bot.CrossBot.'+name].__globals__.get('CrossBot') is not cls:
            raise ValueError('original CROSS class-call globals alias differs')
    if check_score:
        target = getattr(host,'_score_cross_entry_quality',None)
        if type(target) is not MethodType or target.__self__ is not host or target.__func__ is not functions['core.cross_bot.CrossBot._score_cross_entry_quality']:
            raise ValueError('actual original CROSS dynamic score target required')
    return profiles, dict(functions, actual_class=cls, actual_receiver=host)


def _cross_feature_invocation_finish(value):
    """Full source POST before any provisional runtime observation is queued."""
    capture = value['capture']; start = value['observation_start']
    try:
        profiles, bindings = _cross_feature_prebound(capture.host, value)
        source_hashes = dict(value['feature_binding'][3])
        for module in dict.fromkeys([module for module,_ in _CROSS_FEATURE_ROLES]+[__name__]):
            _market_source_snapshot(module, source_hashes)
        post_profiles, post_bindings = _cross_feature_origins(capture.host, check_score=False, return_bindings=True)
        for module in dict.fromkeys([module for module,_ in _CROSS_FEATURE_ROLES]+[__name__]):
            _market_source_snapshot(module, source_hashes)
        if (value['feature_invalid'] or profiles != post_profiles or not _cross_same_target_bindings(bindings,post_bindings)
                or capture.on_observation is not value['observation_callback']):
            raise ValueError('original CROSS feature source changed during invocation')
        for observation in capture.observations[start:]:
            record = _OBSERVATIONS[observation]
            if len(record) != 4 or record[3] is not False or record[:2] != (os.getpid(),threading.get_ident()):
                raise ValueError('original CROSS provisional roster changed before publication')
    except BaseException:
        for observation in capture.observations[start:]:
            _OBSERVATIONS.pop(observation,None)
        del capture.observations[start:]
        _CROSS_PENDING_FEATURES.pop(capture,None)
        for ticket,phase in tuple(_CROSS_FEATURE_PHASES.items()):
            if phase.get('value') is value:_CROSS_FEATURE_PHASES.pop(ticket,None)
        for ticket,phase in tuple(_CROSS_CANDIDATE_TICKETS.items()):
            if phase.get('value') is value:_CROSS_CANDIDATE_TICKETS.pop(ticket,None)
        raise
    for observation in capture.observations[start:]:
        _OBSERVATIONS[observation] = _OBSERVATIONS[observation][:3]
    if capture.on_observation is not None:
        for observation in capture.observations[start:]:
            try:capture.on_observation(observation)
            except Exception:capture.counts['failures'] += 1


def invoke_original_cross_entry_book(host, function, *args, **kwargs):
    """Pre/post-check the ACTUAL direct class call, before feature scoring."""
    value = _active(host); prepared = None
    frame = inspect.currentframe().f_back
    try:
        if value is not None and value['basket'] is not None:
            role = frame.f_code.co_qualname
            if role not in ('CrossBot._open_leg','CrossBot._prepare_cross_live_entries'):
                raise ValueError('original CROSS book callsite required')
            caller = _caller(frame,host,role)
            if value.get('feature_binding') is not None:
                profiles,bindings = _cross_feature_prebound(host,value)
                native = bindings['core.cross_bot.CrossBot._cross_entry_book']
                fingerprint = profiles['core.cross_bot.CrossBot._cross_entry_book']
            else:
                native,fingerprint = _origin('core.cross_bot','CrossBot._cross_entry_book')
                profiles,bindings = _cross_feature_origins(host,check_score=False,return_bindings=True)
            if function is not native or not args or args[0] is not host:
                raise ValueError('actual original unbound CROSS book target required')
            prepared = dict(caller=caller,native=native,fingerprint=fingerprint,profiles=profiles,bindings=bindings,
                start=time.monotonic_ns(),clock=_sample())
    except Exception:
        if value is not None:
            value['capture'].counts['failures'] += 1
    finally:
        del frame
    result = function(*args,**kwargs)
    if prepared is not None:
        try:
            if value.get('feature_binding') is not None:
                post_profiles,post_bindings = _cross_feature_prebound(host,value)
                native = post_bindings['core.cross_bot.CrossBot._cross_entry_book']
                fingerprint = post_profiles['core.cross_bot.CrossBot._cross_entry_book']
            else:
                native,fingerprint = _origin('core.cross_bot','CrossBot._cross_entry_book')
                post_profiles,post_bindings = _cross_feature_origins(host,check_score=False,return_bindings=True)
            if (_active(host) is not value or native is not prepared['native']
                    or fingerprint != prepared['fingerprint']
                    or post_profiles != prepared['profiles']
                    or not _cross_same_target_bindings(post_bindings,prepared['bindings'])):
                raise ValueError('original CROSS book target changed')
            if result is not None:
                if type(result) is not tuple or len(result)!=5:
                    raise ValueError('original CROSS book result shape differs')
                calls = value.setdefault('cross_feature_book_calls',[])
                if len(calls)>=128:
                    raise ValueError('bounded original CROSS book-call roster required')
                calls.append(dict(result=result,proof=dict(kind='original_cross_book_call_v1',call_id=uuid4().hex,
                    caller_loaded=prepared['caller'],target_loaded_manifest_sha256=fingerprint,
                    observed_interval=_span(prepared['start'],prepared['clock']))))
        except Exception:
            value['capture'].counts['failures'] += 1
    return result


def _cross_exact_feature_map_digest(features):
    try:
        _preflight_json(features, time.monotonic()+.05)
        raw = canonical(features)
        return digest(features) if len(raw)<=65536 else None
    except Exception:
        return None


def begin_original_cross_feature_observation(host):
    """Hook immediately before the ORIGINAL quality/21-map calculation."""
    value = _active(host)
    if value is None or value['basket'] is None:
        return None
    frame = inspect.currentframe().f_back
    try:
        caller = _caller(frame, host, 'CrossBot._open_leg')
        local = frame.f_locals
        context = local.get('quality_context')
        if context is not None and type(context) is not dict:
            raise ValueError('original CROSS quality context dictionary required')
        if len(_CROSS_FEATURE_PHASES) >= 256:
            raise ValueError('native CROSS feature phase capacity')
        book_calls = [call for call in value.get('cross_feature_book_calls',())
            if call['result'] is local.get('quote') and call['proof']['caller_loaded']['qualname']=='CrossBot._open_leg']
        if len(book_calls)!=1:
            raise ValueError('actual pre-score original book call proof unavailable')
        start, clock = time.monotonic_ns(), _sample()
        raw = {name: _cross_raw_leaf((context or {}).get(name)) for name in _CROSS_FEATURE_ORDER[3:]}
        raw['spread_bps'] = _cross_raw_leaf(local.get('spread_pct'))
        raw['side_sign'] = dict(status='original_direction', value=local['side'], source_type='str')
        profiles,bindings = (_cross_feature_prebound(host,value,check_score=True)
                             if value.get('feature_binding') is not None
                             else _cross_feature_origins(host,return_bindings=True))
        ticket = _OriginalCrossFeaturePhase(_SEAL)
        _CROSS_FEATURE_PHASES[ticket] = dict(value=value, host=host, pid=os.getpid(), thread=threading.get_ident(),
            entry_id=local['entry_id'], symbol=local['base'], direction=local['side'], caller=caller,
            raw=raw, origins=profiles, target_bindings=bindings, book_call=book_calls[0]['proof'], start=start, clock=clock)
        return ticket
    except Exception:
        value['capture'].counts['failures'] += 1
        return None
    finally:
        del frame


def record_original_cross_feature_observation(host, ticket):
    """Hook after the exact original map, before the existing telemetry call."""
    value = _active(host)
    if value is None or ticket is None:
        return None
    frame = inspect.currentframe().f_back
    phase = None
    try:
        if type(ticket) is not _OriginalCrossFeaturePhase:
            raise ValueError('native CROSS feature phase required')
        phase = _CROSS_FEATURE_PHASES[ticket]
        if (phase['value'] is not value or phase['host'] is not host
                or (phase['pid'], phase['thread']) != (os.getpid(), threading.get_ident())):
            raise ValueError('CROSS feature phase actor changed')
        caller = _caller(frame, host, 'CrossBot._open_leg')
        profiles,bindings = (_cross_feature_prebound(host,value,check_score=True)
                             if value.get('feature_binding') is not None
                             else _cross_feature_origins(host,return_bindings=True))
        if (caller != phase['caller'] or profiles != phase['origins']
                or not _cross_same_target_bindings(bindings,phase['target_bindings'])):
            raise ValueError('original CROSS feature source changed')
        local = frame.f_locals; features = local.get('expectancy_features')
        if type(features) is not dict or set(features) != set(_CROSS_FEATURE_ORDER):
            raise ValueError('exact original CROSS 21-map required')
        if (local['entry_id'], local['base'], local['side']) != (
                phase['entry_id'], phase['symbol'], phase['direction']):
            raise ValueError('original CROSS feature subject changed')
        quality = local['quality']
        score_error = 'score_error' in quality.reasons
        rows = []
        for name, unit in zip(_CROSS_FEATURE_ORDER, _CROSS_FEATURE_UNITS):
            output = _cross_raw_leaf(features[name])
            raw = (dict(status='derived_score_error' if score_error else 'original_derived_score',
                value=None, source_type='derived') if name == 'score' else phase['raw'][name])
            # Knownness names distinguish exact software operands/outputs from
            # the upstream market observation/UTC window, which is NOT proven.
            raw_unit = ('not_applicable_derived_score' if name=='score' else
                'percentage_points' if name=='spread_bps' else 'direction_label' if name=='side_sign' else unit)
            rows.append(dict(name=name, unit=unit, raw_operand_unit=raw_unit, raw=raw, original_consumer_value=output,
                original_numeric_output_known=output['status']=='numeric' and not (name=='score' and score_error),
                original_raw_operand_known=raw['status'] in ('numeric', 'original_direction'),
                policy_fallback_used=name in ('spread_bps','target_side_count') and raw['status'] in ('missing','empty'),
                native_market_measurement_known=False))
        facts = _base(value, 'original_cross_feature_observation_v1', caller,
            _span(phase['start'], phase['clock']))
        facts.update(entry_id=phase['entry_id'], symbol=phase['symbol'], direction=phase['direction'],
            feature_schema='original_cross_preentry_v2', feature_schema_version=2,
            feature_order=list(_CROSS_FEATURE_ORDER), features=rows, producer_loaded=phase['origins'],
            original_book_call=phase['book_call'],
            exact_feature_map_sha256=_cross_exact_feature_map_digest(features),
            producer_span_basis='actual_quality_and_caller_map_computation_v1',
            upstream_market_utc_window=None,
            candidate_persistence=dict(status='unknown', persisted_schema_version=None,
                native_candidate_commit_ack_verified=False))
        pending = _CROSS_PENDING_FEATURES.setdefault(value['capture'], {})
        if len(pending) >= 128 or phase['entry_id'] in pending:
            raise ValueError('one native CROSS feature observation per entry required')
        observation = _publish_cross_feature_observation(value, facts)
        pending[phase['entry_id']] = dict(features=features, facts=canonical(facts), observation=observation)
        record_original_cross_market_feature_link(host, observation)
        return observation
    except Exception:
        value['capture'].counts['failures'] += 1
        return None
    finally:
        if phase is not None:
            _CROSS_FEATURE_PHASES.pop(ticket, None)
        del frame


def _publish_cross_feature_observation(value, facts):
    from trading.original_cross_receipt_contract import (
        validate_original_cross_feature_observation, validate_original_cross_admission_observation,
    )
    validate = (validate_original_cross_feature_observation
        if facts['kind']=='original_cross_feature_observation_v1'
        else validate_original_cross_admission_observation)
    validate(facts)
    capture = value['capture']
    if len(capture.observations) >= _MAX_OBSERVATIONS or len(_OBSERVATIONS) >= 2048:
        raise ValueError('original CROSS observation capacity')
    observation = OriginalCrossObservation(_SEAL)
    _OBSERVATIONS[observation] = (os.getpid(), threading.get_ident(), canonical(facts)) + ((False,) if value.get('feature_binding') is not None else ())
    capture.observations.append(observation)
    key = 'features' if facts['kind']=='original_cross_feature_observation_v1' else 'admissions'
    capture.counts[key] = capture.counts.get(key, 0)+1
    if capture.on_observation is not None:
        try:
            capture._notify_observation(observation)
        except Exception:
            capture.counts['failures'] += 1
    return observation


def invoke_original_cross_admission(host, function, **kwargs):
    """Call original admission exactly once, inside the unchanged model scope."""
    value = _active(host); prepared = None
    frame = inspect.currentframe().f_back
    try:
        if value is not None and value['basket'] is not None:
            caller = _caller(frame, host, 'CrossBot._open_leg')
            native, fingerprint = _origin('trading.entry_admission', 'evaluate_entry_admission')
            local = frame.f_locals
            pending = _CROSS_PENDING_FEATURES.get(value['capture'], {}).get(local['entry_id'])
            if (function is not native or host.simulation is not False or pending is None
                    or kwargs.get('exchange') is not host.ex or kwargs.get('features') is not local['expectancy_features']
                    or kwargs['features'] is not pending['features'] or kwargs.get('intent_id') != local['entry_id']
                    or kwargs.get('bot_name') != 'CROSS' or kwargs.get('symbol') != local['full']
                    or kwargs.get('side') != local['side']):
                raise ValueError('exact original LIVE CROSS admission/map required')
            observed = json.loads(pending['facts'])
            if [_cross_raw_leaf(kwargs['features'][name]) for name in _CROSS_FEATURE_ORDER] != [
                    row['original_consumer_value'] for row in observed['features']]:
                raise ValueError('original CROSS consumer map changed before admission')
            current_sha = _cross_exact_feature_map_digest(kwargs['features'])
            if current_sha is not None and observed['exact_feature_map_sha256'] is not None:
                if current_sha != observed['exact_feature_map_sha256']:
                    raise ValueError('exact original CROSS feature map content changed')
            prepared = dict(caller=caller, native=native, fingerprint=fingerprint,
                feature=observed, start=time.monotonic_ns(), clock=_sample(), entry_id=local['entry_id'],
                symbol=local['base'], direction=local['side'], map_sha=current_sha,
                exact_content=current_sha is not None and current_sha==observed['exact_feature_map_sha256'])
            from trading.portfolio_risk import PortfolioLimits
            limits = kwargs.get('limits')
            if type(limits) is not PortfolioLimits:
                raise ValueError('actual original CROSS portfolio limits required')
            prepared['limits'] = {name: _cross_raw_leaf(getattr(limits,name)) for name in (
                'max_gross_pct','max_net_pct','min_free_pct','max_cluster_pct',
                'max_beta_pct','snapshot_max_age_seconds')}
    except Exception:
        prepared = None
        if value is not None:
            value['capture'].counts['failures'] += 1
    finally:
        del frame
    # No capture precondition may substitute for, retry or veto this call.
    result = function(**kwargs)
    if prepared is not None:
        try:
            if _active(host) is not value:
                raise ValueError('original CROSS admission actor changed')
            post_frame = inspect.currentframe().f_back
            try:
                if _caller(post_frame,host,'CrossBot._open_leg') != prepared['caller']:
                    raise ValueError('original CROSS admission caller changed')
            finally:
                del post_frame
            native, fingerprint = _origin('trading.entry_admission', 'evaluate_entry_admission')
            if native is not prepared['native'] or fingerprint != prepared['fingerprint']:
                raise ValueError('original CROSS admission target changed')
            if prepared['exact_content'] and _cross_exact_feature_map_digest(kwargs['features']) != prepared['map_sha']:
                raise ValueError('original CROSS feature map changed during admission')
            facts = _base(value, 'original_cross_admission_observation_v1', prepared['caller'],
                _span(prepared['start'], prepared['clock']))
            facts.update(entry_id=prepared['entry_id'], symbol=prepared['symbol'], direction=prepared['direction'],
                feature_observation_id=prepared['feature']['observation_id'],
                feature_observation_sha256=digest(prepared['feature']), admission_loaded_sha256=fingerprint,
                native_argument_identity_verified=True,
                exact_feature_content_verified=prepared['exact_content'],
                request=dict(intent_id=kwargs['intent_id'], bot_name=kwargs['bot_name'], symbol=kwargs['symbol'],
                    side=kwargs['side'], requested_notional=kwargs['requested_notional'],
                    portfolio_mode=kwargs['portfolio_mode'], expectancy_mode=kwargs['expectancy_mode'],
                    account_type=kwargs.get('account_type','futures'), portfolio_limits=prepared['limits'],
                    exact_feature_map_sha256=prepared['map_sha'],
                    features=[_cross_raw_leaf(kwargs['features'][name]) for name in _CROSS_FEATURE_ORDER]),
                decision=dict(allowed=result.allowed, portfolio_allowed=result.portfolio.allowed,
                    expectancy_allowed=result.expectancy.allowed,
                    expected_net_bps=result.expectancy.expected_net_bps,
                    probability_positive=result.expectancy.probability_positive,
                    model_version=result.expectancy.model_version, reason=result.expectancy.reason))
            _publish_cross_feature_observation(value, facts)
        except Exception:
            value['capture'].counts['failures'] += 1
    return result


"""Append-only implementation candidate for original_cross_runtime_capture.

Requires Raw21-v2 caller hooks and the companion original sink/contract diffs.
NOT installed. No transaction commands, connection close, or new authority
factory are provided. Native tickets live only until the sink's finally.
Pre-commit BaseExceptions remain the ORIGINAL sink/caller's transaction duty;
the existing sqlite3.Error-only handler is not rewritten by this observer.
"""

_CROSS_CANDIDATE_TICKETS = WeakKeyDictionary()  # Private lifecycle, NOT telemetry.
_CROSS_CANDIDATE_ROLES = (
    ('core.cross_bot','CrossBot._open_leg'),
    ('trading.expectancy_telemetry','emit_expectancy_candidate'),
    ('trading.expectancy_telemetry','_finite'),
    ('trading.expectancy_telemetry','_quality_decision'),
    ('core.database','save_expectancy_candidate'),
    ('core.database','_run_migrations'),
    ('core.database','_causal_entry_id_db'),
    ('core.database','_required_text_db'),
    ('core.database','_trade_timestamp_db'),
    ('core.database','_positive_integer_db'),
    ('core.database','_required_finite_float_db'),
    ('core.database','_candidate_regime_snapshot_db'),
    ('core.database','_utcnow_str'),
    ('core.database','_utcnow'),
    ('trading.native_finance_capture','_state'),
    ('trading.native_finance_journal','_cap'),
    ('trading.native_finance_journal','_check_context'),
    ('trading.native_finance_journal','_namespace_fence'),
    ('trading.expectancy_artifact_store','_new_owner'),
    ('trading.expectancy_artifact_store','_TrackedConnection.execute'),
    ('trading.expectancy_artifact_store','_sql'),
    ('trading.original_feature_observation','_sample'),
    ('trading.original_cross_runtime_capture','_sample'),
    ('trading.original_cross_runtime_capture','prepare_original_cross_candidate_commit'),
    ('trading.original_cross_runtime_capture','begin_original_cross_candidate_commit'),
    ('trading.original_cross_runtime_capture','acknowledge_original_cross_candidate_commit'),
    ('trading.original_cross_runtime_capture','_cross_candidate_functions'),
    ('trading.original_cross_runtime_capture','_cross_candidate_deadline'),
    ('trading.original_cross_runtime_capture','_cross_candidate_queries'),
    ('trading.original_cross_runtime_capture','_cross_candidate_fence'),
    ('trading.original_cross_runtime_capture','_cross_candidate_metadata'),
    ('trading.original_cross_runtime_capture','_cross_candidate_hook_position'),
    ('trading.original_cross_runtime_capture','_cross_candidate_registration'),
    ('trading.original_cross_runtime_capture','_cross_candidate_actual_frame'),
    ('trading.original_cross_runtime_capture','_cross_candidate_native_connection'),
    ('trading.original_cross_runtime_capture','_cross_candidate_row'),
    ('trading.original_cross_runtime_capture','_cross_candidate_read'),
    ('trading.original_cross_runtime_capture','drain_original_cross_candidate_cleanup'),
)
_CROSS_CANDIDATE_COLUMNS = {
    'expectancy_candidates': ('entry_id','bot_name','symbol','mode','candidate_time',
        'schema_version','features_json','created_at'),
    'expectancy_candidate_context': ('entry_id','direction','created_at'),
    'expectancy_candidate_regime_context': ('entry_id','evidence_state','reason','regime',
        'observed_at','btc_24h','btc_7d','fear_greed','source','created_at'),
    'expectancy_candidate_decisions': ('entry_id','score','minimum_score','label',
        'reasons_json','would_block','created_at'),
    'entry_lifecycle_events': ('entry_id','stage','bot_name','mode','symbol','reason','observed_at'),
    'candidate_microstructure': ('entry_id','stage','bot_name','mode','symbol',
        'measured_at','source','sequence_status','payload_json'),
}
_CROSS_CANDIDATE_TARGETS = (*_CROSS_CANDIDATE_COLUMNS,
    'candidate_feature_availability','sim_feature_entry_bindings','market_regime')


class _OriginalCrossCandidateTicket(OriginalCrossObservation):
    pass


def _cross_candidate_functions():
    from trading.native_training_qualification import _origin as native_origin
    functions, profiles = {}, {}
    compiled = {}  # One bounded source compilation per file/check; NO global cache.
    for module, name in _CROSS_CANDIDATE_ROLES:
        function, manifest = native_origin(module,name,compiled=compiled)
        functions[(module,name)] = function
        profiles[module+'.'+name] = manifest.sha256
    return functions, profiles


def _cross_candidate_deadline(state):
    stop = min(state['deadline'], time.monotonic()+2.0)
    if not math.isfinite(stop) or stop <= time.monotonic():
        raise TimeoutError('original CROSS candidate observation deadline')
    return stop


def _cross_candidate_native_connection(connection):
    import sqlite3
    from types import BuiltinMethodType
    if not isinstance(connection,sqlite3.Connection):
        raise ValueError('original candidate native connection required')
    for name in ('execute','cursor','commit'):
        target=getattr(connection,name)
        if (inspect.getattr_static(type(connection),name) is not getattr(sqlite3.Connection,name)
                or type(target) is not BuiltinMethodType or target.__self__ is not connection
                or target.__name__!=name):
            raise ValueError('original native candidate SQL/commit target required')
    return sqlite3.Connection.in_transaction.__get__(connection)


def _cross_candidate_queries(connection, stop, body):
    """Reuse M2 cursor ownership; never acquire/adopt its transaction ownership."""
    import sqlite3
    from trading import expectancy_artifact_store as owners
    from sqlite_safety import remaining_sqlite_timeout
    remaining_sqlite_timeout(stop)
    if not isinstance(connection,sqlite3.Connection):
        raise ValueError('native CROSS candidate connection required')
    existing = owners._OWNERS.get(id(connection))
    if existing is not None and (existing['connection'] is not connection
            or existing['thread']!=threading.get_ident() or existing['retained']
            or existing['unknown_cursor'] or existing.get('cross_candidate_cleanup') is not None):
        raise ValueError('unavailable CROSS candidate cursor owner')
    owner = owners._new_owner(connection) if existing is None else existing
    previous = set(owner['cursors'])
    cleanup = dict(pid=os.getpid(),thread=threading.get_ident(),previous=previous,
        created_owner=existing is None,timeout=None)
    owner['cross_candidate_cleanup'] = cleanup
    tracked = owners._TrackedConnection(connection,owner)
    timeout, primary = None, None
    try:
        timeout = tracked.execute('PRAGMA busy_timeout').fetchone()[0]
        if type(timeout) is not int or not 0 <= timeout <= 2**31-1:
            raise ValueError('native candidate timeout profile differs')
        cleanup['timeout'] = timeout
        def sql(statement, parameters=()):
            remaining_sqlite_timeout(stop)
            return owners._sql(connection,stop,statement,parameters)
        return body(sql)
    except BaseException as error:
        primary = error
        raise
    finally:
        errors = []
        # Restore even on SQL/deadline/control failure, then independently close
        # all OUR cursors. Existing owners' unrelated cursors remain untouched.
        if timeout is not None:
            try:
                tracked.execute(f'PRAGMA busy_timeout={timeout}')
                cleanup['timeout'] = None
            except BaseException as error:
                errors.append(error)
        for identity, cursor in list(owner['cursors'].items()):
            if identity in previous:
                continue
            try:
                if cursor.close() is not None:
                    raise ValueError('candidate cursor close acknowledgement missing')
                owner['cursors'].pop(identity,None)
            except BaseException as error:
                errors.append(error)
        if owner['unknown_cursor']:
            errors.append(ValueError('candidate cursor ownership unknown'))
        if errors:
            owner['retained'] = True
            if primary is not None:
                for error in errors:
                    primary.add_note('CROSS candidate cleanup retained: '+type(error).__name__)
            else:
                chosen=next((error for error in errors if not isinstance(error,Exception)),errors[0])
                for error in errors:
                    if error is not chosen:
                        chosen.add_note('Additional candidate cleanup: '+type(error).__name__)
                raise chosen
        else:
            owner.pop('cross_candidate_cleanup',None)
            if existing is None:
                owners._OWNERS.pop(id(connection),None)


def drain_original_cross_candidate_cleanup(connection):
    """Retry ONLY this observer's retained cursor/timeout ACK; no txn/close."""
    from trading import expectancy_artifact_store as owners
    owner=owners._OWNERS.get(id(connection))
    if owner is None:
        return True
    cleanup=owner.get('cross_candidate_cleanup')
    if cleanup is None:
        return True  # No resources of THIS observer; no other owner is drained.
    if (type(cleanup) is not dict or owner['connection'] is not connection
            or (cleanup['pid'],cleanup['thread'])!=(os.getpid(),threading.get_ident())
            or owner['thread']!=threading.get_ident()):
        return False
    errors=[]
    if cleanup['timeout'] is not None:
        try:
            owners._TrackedConnection(connection,owner).execute(f"PRAGMA busy_timeout={cleanup['timeout']}")
            cleanup['timeout']=None
        except BaseException as error:
            errors.append(error)
    for identity,cursor in list(owner['cursors'].items()):
        if identity in cleanup['previous']:
            continue
        try:
            if cursor.close() is not None:
                raise ValueError('retained candidate cursor close unconfirmed')
            owner['cursors'].pop(identity,None)
        except BaseException as error:
            errors.append(error)
    if owner['unknown_cursor']:
        errors.append(ValueError('retained candidate cursor factory ownership unknown'))
    if errors:
        owner['retained']=True
        for error in errors:
            if not isinstance(error,Exception):
                raise error
        return False
    owner.pop('cross_candidate_cleanup',None)
    owner['retained']=False
    if cleanup['created_owner']:
        owners._OWNERS.pop(id(connection),None)
    return True


def _cross_candidate_fence(sql, functions):
    """Source-exact main tables; no target-shadow, attachment or target trigger."""
    import ast
    cursor = sql('PRAGMA database_list')
    rows = cursor._fetch(lambda: cursor.cursor.fetchmany(4))
    names = [row[1] for row in rows]
    if (names.count('main')!=1 or len(names)!=len(set(names))
            or any(name not in ('main','temp') for name in names)):
        raise ValueError('candidate namespace must be main and optional existing temp')
    marks = ','.join('?' for _ in _CROSS_CANDIDATE_TARGETS)
    if 'temp' in names:
        if sql(f"SELECT 1 FROM temp.sqlite_master WHERE name COLLATE NOCASE IN ({marks}) "
                "AND type IN ('table','view') LIMIT 1",_CROSS_CANDIDATE_TARGETS).fetchone() is not None:
            raise ValueError('TEMP shadow of original candidate target')
    for schema in ('main','temp') if 'temp' in names else ('main',):
        if sql(f"SELECT 1 FROM {schema}.sqlite_master WHERE type='trigger' "
                f"AND tbl_name COLLATE NOCASE IN ({marks}) LIMIT 1",_CROSS_CANDIDATE_TARGETS).fetchone() is not None:
            raise ValueError('candidate target triggers are outside this native profile')
    source = inspect.getsource(functions[('core.database','_run_migrations')])
    expected = {}
    # Only literal original DDL, never executing/evaluating source or data SQL.
    for node in ast.walk(ast.parse(source)):
        if isinstance(node,ast.Constant) and type(node.value) is str:
            text = ' '.join(node.value.split())
            for table in _CROSS_CANDIDATE_COLUMNS:
                prefix = 'CREATE TABLE IF NOT EXISTS '+table+' '
                if text.startswith(prefix):
                    if table in expected:
                        raise ValueError('ambiguous original candidate table schema')
                    expected[table] = text.replace('IF NOT EXISTS ','',1)
    if set(expected)!=set(_CROSS_CANDIDATE_COLUMNS):
        raise ValueError('original literal candidate table schemas unavailable')
    marks = ','.join('?' for _ in expected)
    rows = sql(f"SELECT name,type,CASE WHEN length(CAST(sql AS BLOB))<=16384 THEN sql END "
        f"FROM main.sqlite_master WHERE name COLLATE NOCASE IN ({marks}) LIMIT 7",tuple(expected)).fetchall()
    actual = {}
    for name,kind,definition in rows:
        if name not in expected or kind!='table' or type(definition) is not str or name in actual:
            raise ValueError('native candidate table identity differs')
        actual[name] = ' '.join(definition.split())
    if actual!=expected:
        raise ValueError('source-exact native candidate table schemas required')
    return digest(actual)


def _cross_candidate_metadata(sql, table, columns, where='', params=()):
    total = '+'.join('COALESCE(length(CAST('+name+' AS BLOB)),0)' for name in columns)
    projection = ','.join('CASE WHEN ('+total+')<=65536 THEN '+name+' END' for name in columns)
    rows = sql('SELECT '+projection+' FROM main.'+table+where+' LIMIT 2',params).fetchall()
    if len(rows)!=1 or all(value is None for value in rows[0]):
        raise ValueError('bounded native candidate metadata missing')
    return tuple(rows[0])


def _cross_candidate_hook_position(frame, functions, hook):
    """Bind the actual source statement, not merely a matching stack name."""
    import ast
    source, start = inspect.getsourcelines(functions[('core.database','save_expectancy_candidate')])
    tree = ast.parse(''.join(source))
    calls = [node for node in ast.walk(tree) if isinstance(node,ast.Call)
        and isinstance(node.func,ast.Attribute) and node.func.attr==hook
        and isinstance(node.func.value,ast.Name) and node.func.value.id=='cross_candidate_module']
    commits = [node for node in ast.walk(tree) if isinstance(node,ast.Call)
        and isinstance(node.func,ast.Attribute) and node.func.attr=='commit'
        and isinstance(node.func.value,ast.Name) and node.func.value.id=='conn']
    if len(calls)!=1 or len(commits)!=1:
        raise ValueError('exact original candidate hook/commit statements required')
    inserts = [node for node in ast.walk(tree) if isinstance(node,ast.Call)
        and isinstance(node.func,ast.Attribute) and node.func.attr=='execute'
        and isinstance(node.func.value,ast.Name) and node.func.value.id=='conn'
        and node.args and isinstance(node.args[0],ast.Constant)
        and type(node.args[0].value) is str
        and ' '.join(node.args[0].value.split()).startswith('INSERT INTO expectancy_candidates ')]
    assignments = [node for node in ast.walk(tree) if isinstance(node,ast.Assign)
        and len(node.targets)==1 and isinstance(node.targets[0],ast.Name)
        and node.targets[0].id=='native_cross_candidate_sql_params']
    legacy_tuple = ast.parse('(*values, _utcnow_str())',mode='eval').body
    timestamp_branch_tuple = ast.parse('(*values, bounded_created_at or _utcnow_str())',mode='eval').body
    allowed_tuples = {ast.dump(legacy_tuple)}
    # The original observer is available only on the unbounded CROSS branch.
    if frame.f_locals.get('bounded') is False and frame.f_locals.get('bounded_created_at') is None:
        allowed_tuples.add(ast.dump(timestamp_branch_tuple))
    if (len(inserts)!=1 or len(assignments)!=1 or len(inserts[0].args)!=2
            or not isinstance(inserts[0].args[1],ast.Name)
            or inserts[0].args[1].id!='native_cross_candidate_sql_params'
            or ast.dump(assignments[0].value) not in allowed_tuples
            or assignments[0].end_lineno>=inserts[0].lineno):
        raise ValueError('actual original INSERT must consume its exact native8 tuple')
    call, commit = calls[0], commits[0]
    if not start+call.lineno-1 <= frame.f_lineno <= start+call.end_lineno-1:
        raise ValueError('original candidate hook is outside its actual statement')
    if hook=='acknowledge_original_cross_candidate_commit':
        if call.lineno<=commit.end_lineno:
            raise ValueError('candidate ACK must follow the original commit return')
    elif call.end_lineno>=commit.lineno:
        raise ValueError('candidate preparation must precede original commit')


def _cross_candidate_registration(state, functions):
    """Native main AND external registry readbacks, without transaction commands."""
    connection = state['connection']; stop = _cross_candidate_deadline(state)
    ctx = functions[('trading.native_finance_journal','_cap')](state['capability'],connection)
    generation = ctx['generation']
    def main(sql):
        row = _cross_candidate_metadata(sql,'finance_generation_v1',
            ('singleton','schema_version','generation_id','registration_ref','registry_namespace_sha256'))
        if row!=(1,1,generation['generation_id'],
                generation['registration_ref'],generation['registry_namespace_sha256']):
            raise ValueError('current native candidate finance generation differs')
        return _cross_candidate_fence(sql,functions)
    schema_sha = _cross_candidate_queries(connection,stop,main)
    def registry(sql):
        row = _cross_candidate_metadata(sql,'finance_registrations_v1',
            ('registration_ref','generation_id','registry_namespace_sha256','main_path','main_identity','state'),
            ' WHERE main_path=?',(ctx['main_path'],))
        if (row[:4]!=(generation['registration_ref'],generation['generation_id'],
                generation['registry_namespace_sha256'],ctx['main_path'])
                or bytes(row[4])!=canonical(ctx['main_identity']) or row[5]!='complete'):
            raise ValueError('native candidate external registration differs')
        # Registry namespace identity is separately native-read, not trusted UUID.
        row = _cross_candidate_metadata(sql,'finance_registry_namespace_v1',
            ('singleton','schema_version','namespace_id','native_identity','namespace_sha256'))
        identity = dict(registry_file=ctx['registry_identity'],registry_root=ctx['registry_root_identity'])
        if (row[:2]!=(1,1) or bytes(row[3])!=canonical(identity)
                or row[4]!=generation['registry_namespace_sha256']
                or row[4]!=digest(dict(namespace_id=row[2],native_identity=identity))):
            raise ValueError('native candidate registry namespace differs')
    registry_connection = ctx['registry_connection']
    state['registry_connection'] = registry_connection
    import sqlite3
    if sqlite3.Connection.in_transaction.__get__(registry_connection):
        raise ValueError('foreign candidate registry transaction is unavailable')
    _cross_candidate_queries(registry_connection,stop,registry)
    _cross_candidate_deadline(state)
    return dict(**generation,database_identity=ctx['main_identity'],registry_identity=ctx['registry_identity'],
        candidate_schema_sha256=schema_sha)


def _cross_candidate_actual_frame(ticket, frame, *, phase):
    import sqlite3
    if type(ticket) is not _OriginalCrossCandidateTicket or ticket not in _CROSS_CANDIDATE_TICKETS:
        raise ValueError('registered original CROSS candidate ticket required')
    state = _CROSS_CANDIDATE_TICKETS[ticket]
    functions, profiles = _cross_candidate_functions()
    if (frame is not state['frame'] or profiles!=state['profiles']
            or not _cross_same_target_bindings(functions,state['functions'])
            or (state['pid'],state['thread'])!=(os.getpid(),threading.get_ident())
            or state['phase']!=phase or _active(state['host']) is not state['value']):
        raise ValueError('original CROSS candidate actor/frame/phase changed')
    sink = functions[('core.database','save_expectancy_candidate')]
    if frame.f_code is not sink.__code__ or frame.f_globals is not sink.__globals__:
        raise ValueError('original candidate sink origin changed')
    _cross_candidate_native_connection(state['connection'])
    _cross_candidate_hook_position(frame,functions,
        'begin_original_cross_candidate_commit' if phase=='prepared' else 'acknowledge_original_cross_candidate_commit')
    finance = sys.modules.get('trading.native_finance_capture')
    if finance is None or finance._ACTIVE.get() is not state['finance_session']:
        raise ValueError('original candidate finance session changed')
    active = functions[('trading.native_finance_capture','_state')](state['finance_session'])
    if (active['closed'] or active['connection'] is not state['connection']
            or active['capability'] is not state['capability'] or active['host'] is not state['host']
            or canonical(active['scope'])!=state['scope_bytes']):
        raise ValueError('original candidate finance binding changed')
    local = frame.f_locals
    if local.get('conn') is not state['connection'] or local.get('values') is not state['values']:
        raise ValueError('actual candidate connection/operand tuple changed')
    if canonical(local['values'])!=state['values_bytes']:
        raise ValueError('actual candidate normalized operands changed')
    if (frame.f_back is not state['telemetry_frame'] or frame.f_back.f_back is not state['entry_frame']
            or frame.f_back.f_code is not functions[('trading.expectancy_telemetry','emit_expectancy_candidate')].__code__
            or frame.f_back.f_globals is not functions[('trading.expectancy_telemetry','emit_expectancy_candidate')].__globals__):
        raise ValueError('original candidate direct call chain changed')
    _caller(state['entry_frame'],state['host'],'CrossBot._open_leg')
    if state['entry_frame'].f_locals.get('entry_id')!=state['entry_id']:
        raise ValueError('original candidate entry generation changed')
    _cross_candidate_deadline(state)
    return state, functions


def prepare_original_cross_candidate_commit(connection):
    """Called ONLY before the original sink BEGIN; no usable public-data mint."""
    import sqlite3
    frame = inspect.currentframe().f_back
    state = None
    value = None
    try:
        finance = sys.modules.get('trading.native_finance_capture')
        session = finance._ACTIVE.get() if finance is not None else None
        if session is None:
            return None
        functions, profiles = _cross_candidate_functions()
        active = functions[('trading.native_finance_capture','_state')](session)
        host = active['host']; value = _active(host)
        if value is None or value['basket'] is None or active['closed']:
            return None
        sink = functions[('core.database','save_expectancy_candidate')]
        if (frame.f_code is not sink.__code__ or frame.f_globals is not sink.__globals__
                or not isinstance(connection,sqlite3.Connection) or _cross_candidate_native_connection(connection)
                or active['connection'] is not connection
                or canonical(active['scope'])!=canonical(dict(value['capture'].context.scope))):
            raise ValueError('actual original candidate sink/native idle finance binding required')
        _cross_candidate_hook_position(frame,functions,'prepare_original_cross_candidate_commit')
        telemetry = frame.f_back; entry = telemetry.f_back
        emitter = functions[('trading.expectancy_telemetry','emit_expectancy_candidate')]
        if (telemetry.f_code is not emitter.__code__ or telemetry.f_globals is not emitter.__globals__):
            raise ValueError('direct original candidate emitter required')
        caller = _caller(entry,host,'CrossBot._open_leg')
        local, emitted, opened = frame.f_locals, telemetry.f_locals, entry.f_locals
        values = local.get('values')
        if (type(values) is not tuple or len(values)!=7 or local.get('conn') is not connection
                or emitted.get('default_persistence') is not True or emitted.get('persister') is not sink
                or local.get('feature_fact_context') is not None or local.get('feature_fact') is not None
                or emitted.get('features') is not opened.get('expectancy_features')
                or local.get('features') is not emitted.get('normalized_features')
                or local.get('feature_snapshot') is not emitted.get('snapshot_payload')):
            raise ValueError('actual original candidate operand/selection chain required')
        entry_id, bot, symbol, mode, candidate_time, schema, encoded = values
        if (bot!='CROSS' or (entry_id,symbol,mode)!=(opened.get('entry_id'),opened.get('base'),active['scope']['mode'])
                or local.get('normalized_direction')!=opened.get('side')
                or type(schema) is not int or schema not in (1,2)
                or candidate_time!=emitted.get('candidate_time') or len(canonical(values))>65536):
            raise ValueError('actual original candidate entry/scope/schema differs')
        names = _CROSS_FEATURE_ORDER if schema==2 else _CROSS_FEATURE_ORDER[:4]
        selected = local['features']
        schemas = {1:_CROSS_FEATURE_ORDER[:4],2:_CROSS_FEATURE_ORDER}
        if (emitted.get('schemas')!=schemas
                or emitter.__globals__.get('_finite') is not functions[('trading.expectancy_telemetry','_finite')]
                or emitter.__globals__.get('_quality_decision') is not functions[('trading.expectancy_telemetry','_quality_decision')]):
            raise ValueError('original CROSS schema catalog/helper binding changed')
        if (type(selected) is not dict or set(selected)!=set(names)
                or emitted.get('schema_version')!=schema
                or encoded!=json.dumps(selected,sort_keys=True,separators=(',',':'),allow_nan=False)):
            raise ValueError('original selected candidate schema/map differs')
        for name in names:
            number = functions[('trading.expectancy_telemetry','_finite')](opened['expectancy_features'].get(name))
            if type(selected[name]) is not float or number is None or selected[name]!=number:
                raise ValueError('original finite feature selection differs')
        # A successful highest-schema choice is actual emitter behavior. Do not
        # synthesize its missing 17 operands, native market times, or provenance.
        pending = _CROSS_PENDING_FEATURES.get(value['capture'],{}).get(entry_id)
        if pending is None or pending['features'] is not opened['expectancy_features']:
            raise ValueError('matching original Raw21 caller observation unavailable')
        raw_facts = _inspect_cross_pending_observation(host,pending['observation']).to_native()
        actual_map_sha=_cross_exact_feature_map_digest(opened['expectancy_features'])
        if (raw_facts['entry_id']!=entry_id
                or raw_facts['exact_feature_map_sha256']!=actual_map_sha
                or any(canonical(row['original_consumer_value'])!=canonical(_cross_raw_leaf(opened['expectancy_features'][row['name']]))
                    for row in raw_facts['features'])):
            raise ValueError('actual candidate map no longer matches its original observation')
        if len(_CROSS_CANDIDATE_TICKETS)>=256:
            raise ValueError('bounded original candidate ticket roster exhausted')
        deadline = min(active['deadline'],value['capture'].deadline if value['capture'].deadline is not None else active['deadline'])
        state = dict(pid=os.getpid(),thread=threading.get_ident(),host=host,value=value,
            frame=frame,telemetry_frame=telemetry,entry_frame=entry,functions=functions,profiles=profiles,
            finance_session=session,connection=connection,capability=active['capability'],deadline=deadline,
            scope_bytes=canonical(active['scope']),values=values,values_bytes=canonical(values),
            entry_id=entry_id,symbol=symbol,direction=opened['side'],caller=caller,
            selected=canonical(selected),schema=schema,phase='prepared',
            expected_snapshot=local.get('encoded_snapshot'),
            expected_decision=canonical(local.get('normalized_decision')),
            raw_exact_sha=actual_map_sha,
            raw_ref=dict(observation_id=raw_facts['observation_id'],sha256=digest(raw_facts)))
        state['generation'] = _cross_candidate_registration(state,functions)
        functions_after,profiles_after = _cross_candidate_functions()
        if profiles_after!=profiles or not _cross_same_target_bindings(functions_after,functions):
            raise ValueError('candidate preparation source changed')
        ticket = _OriginalCrossCandidateTicket(_SEAL)
        _CROSS_CANDIDATE_TICKETS[ticket] = state
        return ticket
    except Exception:
        if value is not None:
            value['capture'].counts['failures'] += 1
        return None
    finally:
        del frame


def _cross_candidate_row(sql, table, entry_id):
    columns = _CROSS_CANDIDATE_COLUMNS[table]
    total = '+'.join('COALESCE(length(CAST('+name+' AS BLOB)),0)' for name in columns)
    projection = ','.join('CASE WHEN ('+total+')<=65536 THEN '+name+' END' for name in columns)
    stage = " AND stage='candidate'" if table=='entry_lifecycle_events' else (
        " AND stage='candidate_features'" if table=='candidate_microstructure' else '')
    rows = sql('SELECT rowid,'+projection+' FROM main.'+table+' WHERE entry_id=?'+stage+' LIMIT 2',(entry_id,)).fetchall()
    if len(rows)>1:
        raise ValueError('ambiguous actual original candidate target')
    if not rows:
        return None
    row = tuple(rows[0])
    if type(row[0]) is not int or not 0<row[0]<2**63 or row[1]!=entry_id:
        raise ValueError('bounded original candidate row unavailable')
    # Decode only native bounded scalar fields, no nested arbitrary data.
    data = dict(zip(columns,row[1:]))
    _preflight_json(data,time.monotonic()+.05)
    return dict(rowid=row[0],values=data)


def _cross_candidate_read(state, functions, *, precommit):
    connection = state['connection']; local = state['frame'].f_locals
    def body(sql):
        schema = _cross_candidate_fence(sql,functions)
        if schema!=state['generation']['candidate_schema_sha256']:
            raise ValueError('native candidate table schema changed')
        rows = {table:_cross_candidate_row(sql,table,state['entry_id']) for table in _CROSS_CANDIDATE_COLUMNS}
        main = rows['expectancy_candidates']
        if main is None:
            raise ValueError('actual original candidate row missing')
        actual = tuple(main['values'][name] for name in _CROSS_CANDIDATE_COLUMNS['expectancy_candidates'])
        if canonical(actual[:7])!=state['values_bytes']:
            raise ValueError('native candidate SQL7 readback differs')
        if precommit:
            params = local.get('native_cross_candidate_sql_params')
            if type(params) is not tuple or len(params)!=8 or canonical(params[:7])!=state['values_bytes']:
                raise ValueError('actual native candidate INSERT8 operand binding missing')
            inserted = local.get('inserted_candidate')
            cursor = local.get('cursor')
            import sqlite3
            if (type(inserted) is not bool or not isinstance(cursor,sqlite3.Cursor)
                    or sqlite3.Cursor.connection.__get__(cursor) is not connection):
                raise ValueError('actual native original candidate INSERT cursor required')
            rowcount = sqlite3.Cursor.rowcount.__get__(cursor)
            lastrowid = sqlite3.Cursor.lastrowid.__get__(cursor)
            if rowcount!=(1 if inserted else 0) or (inserted and (lastrowid!=main['rowid'] or canonical(actual)!=canonical(params))):
                raise ValueError('actual native candidate INSERT effect differs')
            state['inserted'],state['insert_params'] = inserted,canonical(params)
            state['rowid'] = main['rowid']
        elif main['rowid']!=state['rowid']:
            raise ValueError('native candidate postcommit rowid changed')
        direction = rows['expectancy_candidate_context']
        if direction is None or direction['values']['direction']!=state['direction']:
            raise ValueError('actual original candidate direction differs')
        if (local.get('encoded_snapshot')!=state['expected_snapshot']
                or canonical(local.get('normalized_decision'))!=state['expected_decision']):
            raise ValueError('original candidate child operands changed since preparation')
        for table,key in (('entry_lifecycle_events','lifecycle_values'),
                ('candidate_microstructure','snapshot_values'),('expectancy_candidate_decisions','decision_values')):
            row = rows[table]; expected = local.get(key)
            if expected is not None:
                values = tuple(row['values'][name] for name in _CROSS_CANDIDATE_COLUMNS[table]) if row else None
                if values is None or canonical(values[:len(expected)])!=canonical(expected):
                    raise ValueError('actual original candidate child operands differ')
            elif table=='expectancy_candidate_decisions' and row is not None:
                raise ValueError('unexpected original candidate decision row')
        regime = rows['expectancy_candidate_regime_context']
        if regime is None:
            raise ValueError('original candidate regime outcome missing')
        if state.get('inserted'):
            values = tuple(regime['values'][name] for name in _CROSS_CANDIDATE_COLUMNS['expectancy_candidate_regime_context'])
            if canonical(values[:-1])!=canonical((state['entry_id'],*local['regime_snapshot'])):
                raise ValueError('actual original candidate regime operands differ')
        return rows
    return _cross_candidate_queries(connection,_cross_candidate_deadline(state),body)


def begin_original_cross_candidate_commit(ticket):
    frame = inspect.currentframe().f_back
    try:
        state,functions = _cross_candidate_actual_frame(ticket,frame,phase='prepared')
        import sqlite3
        if sqlite3.Connection.in_transaction.__get__(state['connection']) is not True:
            raise ValueError('original candidate transaction no longer active')
        if canonical(_cross_candidate_registration(state,functions))!=canonical(state['generation']):
            raise ValueError('candidate generation changed before commit')
        state['before_rows'] = canonical(_cross_candidate_read(state,functions,precommit=True))
        # Final sample AFTER all observational reads; next Core statement is
        # exactly its own original conn.commit(), never a helper retry.
        state['commit_before_clock'] = _sample()
        state['commit_before_ns'] = time.monotonic_ns()
        state['phase'] = 'committing'
    except Exception:
        state = _CROSS_CANDIDATE_TICKETS.get(ticket)
        if state is not None:
            state['phase']='unavailable'; state['value']['capture'].counts['failures']+=1
    finally:
        del frame


def acknowledge_original_cross_candidate_commit(ticket):
    # FIRST operation at hook entry: latch native COMMIT-return boundary.
    after_ns = time.monotonic_ns()
    after_clock = _sample()
    frame = inspect.currentframe().f_back
    try:
        state,functions = _cross_candidate_actual_frame(ticket,frame,phase='committing')
        import sqlite3
        if sqlite3.Connection.in_transaction.__get__(state['connection']) is not False:
            raise ValueError('native candidate original commit is still active')
        interval = dict(monotonic_before_ns=state['commit_before_ns'],monotonic_after_ns=after_ns,
            clock_before=state['commit_before_clock'],clock_after=after_clock)
        read_start,read_clock = time.monotonic_ns(),_sample()
        registration = _cross_candidate_registration(state,functions)
        rows = _cross_candidate_read(state,functions,precommit=False)
        read_interval = _span(read_start,read_clock)
        if (canonical(registration)!=canonical(state['generation'])
                or canonical(rows)!=state['before_rows']):
            raise ValueError('original candidate postcommit target differs')
        # Fresh source pre/post, then cleanup already ACKED by query helper.
        functions_after,profiles_after = _cross_candidate_functions()
        if profiles_after!=state['profiles'] or not _cross_same_target_bindings(functions_after,functions):
            raise ValueError('original candidate postcommit source changed')
        main = rows['expectancy_candidates']; values = main['values']
        facts = _base(state['value'],'original_cross_candidate_commit_observation_v1',
            state['caller'],dict(monotonic_before_ns=interval['monotonic_before_ns'],
                monotonic_after_ns=read_interval['monotonic_after_ns'],
                clock_before=interval['clock_before'],clock_after=read_interval['clock_after']))
        facts.update(entry_id=state['entry_id'],symbol=state['symbol'],direction=state['direction'],
            generation_registration=registration,sink_loaded_manifest_sha256=state['profiles']['core.database.save_expectancy_candidate'],
            caller_loaded_profiles=state['profiles'],actual_sql_values_sha256=digest(json.loads(state['values_bytes'])),
            actual_insert_params=json.loads(state['insert_params']),
            actual_insert_params_sha256=digest(json.loads(state['insert_params'])),
            actual_candidate_row=main,actual_context_direction=state['direction'],
            actual_child_rows={name:row for name,row in rows.items() if name!='expectancy_candidates'},
            selected_feature_schema_version=state['schema'],
            selected_feature_names=list(_CROSS_FEATURE_ORDER if state['schema']==2 else _CROSS_FEATURE_ORDER[:4]),
            normalized_feature_map_sha256=digest(json.loads(values['features_json'])),raw21_observation_ref=state['raw_ref'],
            raw21_argument_identity_verified=True,raw21_exact_content_verified=state['raw_exact_sha'] is not None,
            raw21_exact_feature_map_sha256=state['raw_exact_sha'],
            insert_outcome='inserted' if state['inserted'] else 'existing_exact',
            current_call_commit_observation=dict(kind='original_candidate_call_commit_return_v1',
                observed_interval=interval,original_first_insert_ack_verified=state['inserted']),
            native_postcommit_read_observation=dict(kind='native_candidate_postcommit_read_v1',
                observed_interval=read_interval,subject_sha256=digest(rows)),
            original_first_insert_ack_verified=state['inserted'])
        from trading.original_cross_receipt_contract import validate_original_cross_candidate_commit_observation
        validate_original_cross_candidate_commit_observation(facts)
        _cross_candidate_deadline(state)
        capture = state['value']['capture']
        if len(capture.observations)>=_MAX_OBSERVATIONS or len(_OBSERVATIONS)>=2048:
            raise ValueError('original CROSS observation capacity exhausted')
        observation = OriginalCrossObservation(_SEAL)
        _OBSERVATIONS[observation] = (os.getpid(),threading.get_ident(),canonical(facts)) + ((False,) if state['value'].get('feature_binding') is not None else ())
        capture.observations.append(observation)
        capture.counts['candidate_commits']=capture.counts.get('candidate_commits',0)+1
        state['phase']='acknowledged'
        # Final registry facts contain bytes only, NO frame/connection/capability.
        if capture.on_observation is not None:
            try:
                capture._notify_observation(observation)
            except Exception:
                capture.counts['failures']+=1
        return observation
    except Exception:
        state = _CROSS_CANDIDATE_TICKETS.get(ticket)
        if state is not None:
            state['phase']='unavailable'; state['value']['capture'].counts['failures']+=1
        return None
    finally:
        del frame


def release_original_cross_candidate_commit(ticket, *, primary=None):
    """Drop lifecycle refs, never infer ORIGINAL rollback/commit from a bool."""
    if type(ticket) is not _OriginalCrossCandidateTicket:
        return
    state = _CROSS_CANDIDATE_TICKETS.get(ticket)
    if state is None:
        return
    frame=inspect.currentframe().f_back
    try:
        if (state['pid'],state['thread'])!=(os.getpid(),threading.get_ident()) or frame is not state['frame']:
            raise ValueError('original candidate lifecycle release actor/frame differs')
    finally:
        del frame
    _CROSS_CANDIDATE_TICKETS.pop(ticket,None)
    # A failed cleanup is already strongly retained by the approved M2 owner.
    # Do not erase it, adopt its txn, close the Core connection, or retain a
    # source frame just to make that unresolved owner appear released.
    interruption=None
    try:
        for connection in (state['connection'],state.get('registry_connection')):
            if connection is not None:
                try:
                    cleaned=drain_original_cross_candidate_cleanup(connection)
                    if not cleaned and primary is not None:
                        primary.add_note('CROSS candidate native cursor/timeout cleanup remains retained')
                except BaseException as error:
                    if primary is not None:
                        primary.add_note('CROSS candidate release interruption: '+type(error).__name__)
                    elif interruption is None:
                        interruption=error
    finally:
        state.clear()
    if interruption is not None:
        raise interruption


"""Append-only original CROSS market observers; no additional RPC or gate.

All exported observations use the existing opaque registry/queue. The weak
host map retains only bounded cache-write lineage, never prices or authority.
"""
_CROSS_MARKET_CACHE=WeakKeyDictionary()
_MARKET_BYTES=2*1024*1024
_MARKET_CALLS=256


def _market_state(host):
    value=_active(host)
    if value is None:return None
    return value.setdefault('market',dict(records={},samples=[],objects=[],bytes=0,calls=0,
        reasons=[],universe=None,last_universe=None,target=None,macro=None,books=[],contexts=[],quality={},receiver_ids={},pending_sdk={},parser_calls=[]))


def _market_failure(host,code):
    state=_market_state(host)
    if state is not None:
        if code not in state['reasons'] and len(state['reasons'])<32:state['reasons'].append(code)
        _active(host)['capture'].counts['failures']+=1


def _market_copy(value):
    from trading.original_cross_market_contract import plain
    return json.loads(plain(value))


def _market_profile(module,name,*,compiled=None):
    from trading.native_training_qualification import _origin as native
    value=_CURRENT.get()
    # ONLY file hashes survive across this invocation. In particular this map
    # contains no compiled code, callable, receiver or validation shortcut.
    hashes=value.setdefault('market_source_hashes',{})if type(value)is dict else{}
    # The exact first native Bitget binder is legitimately cold in SIM. Only
    # this closed existing role may resolve before its first file snapshot.
    # Other cold modules/roles retain the original fail-closed hot path below.
    if (module=='bot_utils.funding_schedule' and name=='_bitget_funding_bindings'
            and module not in sys.modules):
        resolver,resolver_profile=native('trading.native_training_qualification','_resolve')
        loaded,expected=resolver(module,name)
        before=_market_source_snapshot(module,hashes)
        function,manifest=native(module,name,compiled=compiled)
        after=_market_source_snapshot(module,hashes)
        # Loaded Code/Defaults SHA and whole-file SHA are different evidence.
        # The same actual module/target must satisfy BOTH byte fences plus the
        # original source-to-loaded check; neither digest substitutes the other.
        if (sys.modules.get(module) is not loaded or function is not expected
                or function.__globals__ is not vars(loaded) or before!=after
                or not manifest.matches(function) or not resolver_profile.matches(resolver)):
            raise ValueError('original cold native source resolution changed')
        return function,manifest
    _market_source_snapshot(module,hashes)
    # Existing native source->loaded validation still runs on EVERY boundary.
    # A compiled map is fresh/local to its PRE or POST group, never stored here.
    function,manifest=native(module,name,compiled=compiled)
    _market_source_snapshot(module,hashes)
    return function,manifest


def _market_source_snapshot(module,hashes):
    """Data-only bytehash fence, not a source/receiver/authority issuer."""
    from pathlib import Path
    from hashlib import sha256
    from types import ModuleType
    if type(hashes)is not dict:raise ValueError('own source metadata map required')
    actual=sys.modules.get(module)
    if type(actual)is not ModuleType:raise ValueError('actual loaded source module required')
    path=Path(vars(actual)['__file__']).resolve(strict=True)
    if path.stat().st_size>2*1024*1024:raise ValueError('market defining source bound')
    raw=path.read_bytes()
    if len(raw)>2*1024*1024:raise ValueError('market defining source bound')
    fingerprint=sha256(raw).hexdigest()
    previous=hashes.setdefault(path,fingerprint)
    if type(previous)is not str or previous!=fingerprint:
        raise ValueError('market defining source changed within invocation')
    return fingerprint


def _market_caller(frame,host,*,compiled=None):
    return _market_frame(frame,host,frame.f_code.co_qualname,compiled=compiled)


def _market_publish(host,stage,data,caller,start,before,*,entry_id=None):
    from trading.original_cross_market_contract import validate_original_cross_market_observation,plain
    value=_active(host);state=_market_state(host)
    if stage=='native_fragment':
        frame=inspect.currentframe().f_back
        try:
            native,source=_market_profile(__name__,'_market_native_publish')
            if frame.f_code is not native.__code__ or frame.f_globals is not native.__globals__ or frame.f_locals.get('event')is not data or frame.f_locals.get('host')is not host:
                raise ValueError('actual native public source publisher required')
        finally:del frame
    if value is None or state is None:return None
    context=value['capture'].context
    facts=dict(schema_version=1,kind='original_cross_market_observation_v1',observation_id=uuid4().hex,
        scope=dict(context.scope),operation_id=context.operation_id,invocation_id=context.invocation_id,
        basket_operation_id=None if value['basket']is None else value['basket']['operation_id'],
        entry_id=entry_id,caller_loaded=caller,observed_interval=_span(start,before),
        verification_flags=dict(OBSERVATION_FLAGS),stage=stage,data=data)
    validate_original_cross_market_observation(facts);serialized=plain(facts)
    if state['calls']>=_MARKET_CALLS or state['bytes']+len(serialized)>_MARKET_BYTES:
        raise ValueError('market observation budget exhausted')
    capture=value['capture']
    if len(capture.observations)>=_MAX_OBSERVATIONS or len(_OBSERVATIONS)>=2048:raise ValueError('market opaque roster exhausted')
    observation=OriginalCrossObservation(_SEAL);_OBSERVATIONS[observation]=(os.getpid(),threading.get_ident(),serialized) + ((False,) if value.get('feature_binding') is not None else ())
    capture.observations.append(observation);state['bytes']+=len(serialized);state['calls']+=1
    reference=dict(id=facts['observation_id'],sha256=digest(facts));state['records'][reference['id']]=facts
    if capture.on_observation is not None:
        try:capture._notify_observation(observation)
        except Exception:_market_failure(host,'publication_unconfirmed')
    return reference


def _market_receiver(host,function,role,*,compiled=None):
    """Only the already supplied original target; never resolve/create a clone."""
    if type(function)is not MethodType:raise ValueError('native bound market SDK method required')
    receiver=function.__self__
    native,manifest=_market_profile('ccxt.bitget','bitget.fetch_'+dict(tickers='tickers',ohlcv='ohlcv',funding='funding_rate',book='order_book')[role],compiled=compiled)
    if function.__func__ is not native:raise ValueError('original Bitget market method required')
    _market_current_method(receiver,'fetch_'+dict(tickers='tickers',ohlcv='ohlcv',funding='funding_rate',book='order_book')[role],native)
    exchange=host.ex
    if receiver is not exchange:
        import bot_utils.thread_exchange as thread_exchange
        if type(exchange)is not thread_exchange.ThreadLocalExchange:raise ValueError('foreign SDK receiver')
        tls=inspect.getattr_static(exchange,'_tls',None)
        if type(tls)is not threading.local:raise ValueError('existing native TLS clone required')
        local=threading.local.__getattribute__(tls,'__dict__')
        if (local.get('clone')is not receiver or local.get('clone_generation')!=inspect.getattr_static(exchange,'_clone_generation',None)
                or inspect.getattr_static(exchange,'_closed',None)is not False):raise ValueError('current native TLS clone differs')
    state=_market_state(host);key=id(receiver);previous=state['receiver_ids'].get(key)
    if previous is None:
        if len(state['receiver_ids'])>=4:raise ValueError('market receiver bound')
        previous=(receiver,uuid4().hex);state['receiver_ids'][key]=previous
    if previous[0]is not receiver:raise ValueError('market receiver identity reused')
    return receiver,native,manifest,previous[1]


def begin_original_cross_market_sdk(host,role,function,args,kwargs=None):
    state=_market_state(host)
    if state is None:return None
    frame=inspect.currentframe().f_back
    try:
        compiled={}
        caller=_market_caller(frame,host,compiled=compiled)
        expected={'tickers':'CrossBot._fetch_universe_prices','ohlcv':'CrossBot._fetch_universe_prices',
            'book':'CrossBot._cross_entry_book'}
        if caller['qualname']!=expected[role]:raise ValueError('original SDK callsite differs')
        receiver,native,manifest,rid=_market_receiver(host,function,role,compiled=compiled)
        options={}if kwargs is None else kwargs
        request=dict(symbol=None if role=='tickers'else args[0],timeframe=options.get('timeframe'),limit=options.get('limit'))
        if role=='tickers'and(args or options):raise ValueError('original whole-ticker call required')
        if role=='ohlcv'and(request['symbol']!=frame.f_locals['sym']or request['timeframe']!='1h'or request['limit']!=frame.f_locals['need']):raise ValueError('actual original OHLCV request differs')
        if role=='book'and(request['symbol']!=frame.f_locals['full']or request['limit']!=5):raise ValueError('original book request differs')
        if len(state['pending_sdk'])>=128:raise ValueError('bounded unfinished SDK observations')
        ticket_id=uuid4().hex
        state['pending_sdk'][ticket_id]=True
        return dict(ticket_id=ticket_id,native_sample_id=uuid4().hex,host=host,state=state,receiver=receiver,function=function,native=native,manifest=manifest,
            receiver_id=rid,role=role,request=request,start=time.monotonic_ns(),clock=_sample(),caller=caller)
    except Exception:_market_failure(host,'sdk_origin_or_request_unavailable');return None
    finally:del frame


def _market_financial(value):
    import re
    if value is None or type(value)is bool:return value
    if type(value)is int and value.bit_length()<=256:return value
    if type(value)is float and math.isfinite(value):return value
    if type(value)is str and len(value)<=128 and re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?',value):return value
    raise ValueError('native financial scalar unavailable')


def _market_symbol(value):
    import re
    if value is None:return None
    if type(value)is str and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9/_:.-]{0,79}',value):return value
    raise ValueError('native market symbol unavailable')


def _market_projection(role,result):
    if role=='tickers':
        if type(result)is not dict or len(result)>2048:raise ValueError('bounded complete ticker universe required')
        rows=[]
        for key,ticker in result.items():
            if type(ticker)is not dict:raise ValueError('native ticker shape')
            info=ticker.get('info');info=info if type(info)is dict else{}
            rows.append(dict(key=_market_symbol(key),symbol=_market_symbol_operand(ticker.get('symbol')),
                quote_volume=_market_financial(ticker.get('quoteVolume')),info_symbol=_market_symbol(info.get('symbol'))))
        return rows
    if role=='ohlcv':
        if type(result)is not list or len(result)>2048:raise ValueError('bounded complete native candle rows required')
        return [[_market_financial(v)for v in row]for row in result if type(row)in(list,tuple)and len(row)<=8]
    if role=='book':
        if type(result)is not dict:raise ValueError('native book shape')
        info=result.get('info');info=info if type(info)is dict else{}
        return [dict(symbol=_market_symbol_operand(result.get('symbol')),info_symbol=_market_symbol(info.get('symbol')),
            timestamp=_market_financial(result.get('timestamp')),
            bids=[[_market_financial(v)for v in row[:3]]for row in result.get('bids',[])[:5]],
            asks=[[_market_financial(v)for v in row[:3]]for row in result.get('asks',[])[:5]])]
    if role=='funding':
        if type(result)is not dict:raise ValueError('native rate shape')
        info=result.get('info');info=info if type(info)is dict else{}
        return [dict(symbol=_market_symbol(result.get('symbol')),funding_rate=_market_financial(result.get('fundingRate')),
            funding_timestamp=_market_financial(result.get('fundingTimestamp')),
            native_symbol=_market_symbol(info.get('symbol')),native_interval=_market_financial(info.get('fundingRateInterval')),
            native_next_update=_market_financial(info.get('nextUpdate')))]
    raise ValueError('closed SDK role required')


def finish_original_cross_market_sdk(host,ticket,result):
    if ticket is None:return
    try:
        from trading.original_cross_market_contract import plain,ROWS_PER_FRAGMENT
        state=_market_state(host)
        if state is not ticket['state']:raise ValueError('market SDK actor changed')
        receiver,native,manifest,rid=_market_receiver(host,ticket['function'],ticket['role'],compiled={})
        if(receiver is not ticket['receiver']or native is not ticket['native']or not ticket['manifest'].matches(native)):raise ValueError('market target changed')
        rows=_market_projection(ticket['role'],result)
        if ticket['role']=='ohlcv'and len(rows)!=len(result):raise ValueError('native candle projection incomplete')
        payload=dict(role=ticket['role'],receiver_id=rid,target_sha256=manifest.sha256,request=ticket['request'],rows=rows)
        serialized=plain(payload);expected=max(1,(len(rows)+ROWS_PER_FRAGMENT-1)//ROWS_PER_FRAGMENT)
        sample_id=ticket.get('native_sample_id')or uuid4().hex;header=dict(sample_id=sample_id,role=ticket['role'],receiver_id=rid,target_sha256=manifest.sha256,
            request=ticket['request'],expected_fragments=expected,total_rows=len(rows),total_bytes=len(serialized),projection_sha256=digest(payload))
        # Closed declaration is constructed BEFORE any service callback/drop.
        events=[dict(header,fragment_index=i,rows=rows[i*ROWS_PER_FRAGMENT:(i+1)*ROWS_PER_FRAGMENT])for i in range(expected)]
        if state['calls']+expected>_MARKET_CALLS or state['bytes']+sum(len(plain(e))for e in events)>_MARKET_BYTES:raise ValueError('complete fragment set exceeds capture budget')
        refs=[]
        for data in events:refs.append(_market_publish(host,'sdk_fragment',data,ticket['caller'],ticket['start'],ticket['clock']))
        sample=dict(id=sample_id,sha256=header['projection_sha256'])
        state['samples'].append(sample);state['objects'].append((result,sample,payload,refs))
        state['pending_sdk'].pop(ticket.get('ticket_id'),None)
    except Exception:_market_failure(host,'sdk_fragment_set_unavailable')


def _market_object(host,obj,role=None):
    state=_market_state(host)
    values=[x for x in state['objects']if x[0]is obj and(role is None or x[2]['role']==role)]
    if len(values)!=1:return None
    return values[0][1]


def invoke_original_cross_universe(host,function,args,kwargs=None):
    value=_active(host);state=_market_state(host);enabled=False;profile=None
    if state is not None:
        try:
            native,profile=_market_profile('core.cross_bot','CrossBot._fetch_universe_prices')
            if type(function)is not MethodType or function.__self__ is not host or function.__func__ is not native:raise ValueError('native universe target differs')
            if state['universe']is not None:raise ValueError('nested universe source unavailable')
            state['universe']=dict(id=uuid4().hex,checkpoint=None,cache_before=None,cache_lineage_before=None)
            _market_current_method(host,'_fetch_universe_prices',native)
            enabled=True
        except Exception:_market_failure(host,'universe_origin_unavailable')
    try:
        result=function(*args,**({}if kwargs is None else kwargs))
        if enabled:
            try:
                current,_=_market_profile('core.cross_bot','CrossBot._fetch_universe_prices',compiled={})
                if current is not native or not profile.matches(native)or function.__func__ is not native or _active(host)is not value:raise ValueError('universe source changed')
                _market_current_method(host,'_fetch_universe_prices',native)
                check=state['universe']['checkpoint']
                if check is None or type(result)is not tuple or len(result)!=2 or result[0]is not check['prices_object']or result[1]is not check['symbols_object']:raise ValueError('no matching complete original universe return')
                state['last_universe']=check
            except Exception:_market_failure(host,'universe_return_unconfirmed')
        return result
    finally:
        if enabled:state['universe']=None


def checkpoint_original_cross_universe_cache(host):
    state=_market_state(host)
    if state is None or state['universe']is None:return
    frame=inspect.currentframe().f_back
    try:
        _market_frame(frame,host,'CrossBot._fetch_universe_prices');before=frame.f_locals['funding_cache_before']
        current=vars(host).get('_cross_funding_pct');old=_CROSS_MARKET_CACHE.get(host,{})
        state['universe']['cache_before']=before
        state['universe']['cache_lineage_before']={k:dict(v)for k,v in old.items()
            if type(current)is dict and v['cache']is current and current.get(k)is v['value']}
    except Exception:_market_failure(host,'funding_snapshot_lineage_unavailable')
    finally:del frame


def invoke_original_cross_market_discard(host,function):
    state=_market_state(host);prepared=None;frame=inspect.currentframe().f_back
    try:
        if state is not None and state['universe']is not None:
            compiled={}
            native,profile=_market_profile('core.cross_bot','CrossBot._fetch_universe_prices',compiled=compiled)
            _market_frame(frame,host,'CrossBot._fetch_universe_prices',compiled=compiled)
            codes=[c for c in native.__code__.co_consts if hasattr(c,'co_qualname')and c.co_qualname.endswith('.discard_partial_snapshot')]
            if (len(codes)!=1 or function is not frame.f_locals.get('discard_partial_snapshot')
                    or function.__code__ is not codes[0]or function.__globals__ is not native.__globals__):raise ValueError('original discard closure required')
            cells=dict(zip(function.__code__.co_freevars,(c.cell_contents for c in function.__closure__)))
            if cells.get('self')is not host or cells.get('funding_cache_before')is not frame.f_locals['funding_cache_before']:raise ValueError('original discard snapshot differs')
            prepared=(frame.f_locals['funding_cache_before'],frame.f_locals['missing_funding_cache'],state['universe']['cache_lineage_before'])
    except Exception:_market_failure(host,'discard_origin_unavailable')
    finally:del frame
    result=function()
    if prepared is not None:
        try:
            before,missing,lineage=prepared;restored=vars(host).get('_cross_funding_pct',missing)
            if before is missing:
                if restored is not missing:raise ValueError('original cache absence not restored')
                _CROSS_MARKET_CACHE.pop(host,None)
            else:
                if restored is not before:raise ValueError('actual original cache snapshot was not restored')
                _CROSS_MARKET_CACHE[host]={k:dict(v,cache=restored)for k,v in(lineage or{}).items()if restored.get(k)is v['value']}
            state['reasons'].append('original_partial_universe_discarded')
        except Exception:_market_failure(host,'discard_restore_unconfirmed')
    return result


def _market_funding_basis(host,funding):
    state=_market_state(host);cache=vars(host).get('_cross_funding_pct');lineage=_CROSS_MARKET_CACHE.get(host,{})
    result={}
    for key,value in funding.items():
        item=lineage.get(key);current=state['universe']or state['last_universe']
        valid=(item is not None and item['cache']is cache and type(cache)is dict and cache.get(key)is value and item['value']is value)
        result[key]=dict(value=value,write_ref=None if not valid else item['ref'],
            write_generation=None if not valid else item['generation'],
            current_sample_write=bool(valid and current is not None and item['universe']==current['id']),
            status='actual_original_write'if valid else'cached_value_source_unknown')
    return result


def record_original_cross_funding_write(host):
    state=_market_state(host);frame=inspect.currentframe().f_back
    try:
        if state is None:
            # Outside captured use, any old tracked source cannot be upgraded.
            _CROSS_MARKET_CACHE.pop(host,None);return
        compiled={}
        caller=_market_frame(frame,host,'CrossBot._funding_ok',compiled=compiled);local=frame.f_locals
        _market_write_callsite(frame,compiled=compiled)
        cache=local['cache'];base=local['base'];value=cache.get(base)
        if type(cache)is not dict or vars(host).get('_cross_funding_pct')is not cache or type(value)is not float or value!=local['rate']*100.0:raise ValueError('actual original cache assignment unconfirmed')
        source=_market_object(host,local['fr'],'funding')
        if source is None or state['universe']is None:raise ValueError('cache write has no native original rate source')
        generation=uuid4().hex;start,before=time.monotonic_ns(),_sample()
        reference=_market_publish(host,'cache_write',dict(symbol=base,write_generation=generation,source=source,value=value,current_universe_sample_id=state['universe']['id']),caller,start,before)
        old=_CROSS_MARKET_CACHE.setdefault(host,{})
        if len(old)>=128 and base not in old:raise ValueError('bounded funding lineage registry')
        old[base]=dict(cache=cache,value=value,generation=generation,ref=reference,universe=state['universe']['id'])
    except Exception:_market_failure(host,'funding_write_source_unavailable')
    finally:del frame


def record_original_cross_market_parse(host,ticket,rows,closes,interval_ms,now_ms):
    state=_market_state(host)
    if state is None:return
    frame=inspect.currentframe().f_back
    try:
        caller=_market_frame(frame,host,'CrossBot._fetch_universe_prices')
        if now_ms is not frame.f_locals['current_time_ms']or rows is not frame.f_locals['bars']or closes is not frame.f_locals['closes']:raise ValueError('actual parser operands required')
        proofs=[v for v in state['parser_calls']if v['frame_id']==id(frame)and v['rows']is rows and v['result']is closes and v['now_ms']is now_ms]
        if len(proofs)!=1:raise ValueError('actual pre/post-bound original parser call required')
        proof=proofs[0];state['parser_calls'].remove(proof)
        source=_market_object(host,rows,'ohlcv')
        if source is None:raise ValueError('native OHLCV source unavailable')
        _market_publish(host,'parse',dict(source=source,symbol=frame.f_locals['sym'],interval_ms=interval_ms,now_ms=now_ms,
            closes=_market_copy(closes),rows_sha256=digest(_market_projection('ohlcv',rows)),
            parser_target_sha256=proof['target_sha256'],parser_alias_verified=True),caller,proof['start'],proof['clock'])
    except Exception:_market_failure(host,'original_bar_parse_source_unavailable')
    finally:del frame


def record_original_cross_market_universe(host,result):
    state=_market_state(host);frame=inspect.currentframe().f_back
    try:
        if state is not None and state['universe']is not None:
            caller=_market_frame(frame,host,'CrossBot._fetch_universe_prices');local=frame.f_locals
            if result[0]is not local['prices']or result[1]is not local['sym_map']:raise ValueError('actual universe objects required')
            start,before=time.monotonic_ns(),_sample();parses=[];guards=[];writes=[]
            for key,facts in state['records'].items():
                ref=dict(id=key,sha256=digest(facts))
                if facts['stage']=='parse':parses.append(ref)
                elif facts['stage']=='guard':guards.append(ref)
                elif facts['stage']=='cache_write':writes.append(ref)
            metadata={}
            receiver=host.ex
            # This is only observed cache data; native catalog origin stays unknown.
            markets=inspect.getattr_static(receiver,'markets',None)
            if type(markets)is dict:
                for _volume,symbol,base in local['cands']:
                    market=markets.get(symbol);metadata[symbol]=dict(active=None if type(market)is not dict else market.get('active'),native_catalog_source_verified=False)
            if state['pending_sdk']:_market_failure(host,'original_sdk_attempt_without_complete_projection')
            data=dict(sample_id=state['universe']['id'],complete=not state['reasons'],reasons=list(state['reasons']),
                sdk_samples=list(state['samples']),parse_refs=parses,guard_refs=guards,cache_refs=writes,
                lookback=local['lookback'],need=local['need'],universe_limit=local['n'],min_volume=local['min_vol'],max_funding=local['max_fund'],
                candidates=_market_copy(local['cands']),prices=_market_copy(local['prices']),symbol_map=_market_copy(local['sym_map']),
                quote_volumes=_market_copy(vars(host).get('_cross_quote_volumes',{})),
                funding_basis=_market_funding_basis(host,vars(host).get('_cross_funding_pct',{})),market_metadata=metadata)
            reference=_market_publish(host,'universe',data,caller,start,before)
            state['universe']['checkpoint']=dict(ref=reference,data=data,prices_object=result[0],symbols_object=result[1],id=state['universe']['id'])
    except Exception:_market_failure(host,'universe_manifest_unconfirmed')
    finally:del frame
    return result


def invoke_original_cross_market_guard(host,function,args,kwargs=None):
    state=_market_state(host);prepared=None;frame=inspect.currentframe().f_back
    try:
        if state is not None:
            compiled={}
            caller=_market_frame(frame,host,'CrossBot._fetch_universe_prices',compiled=compiled)
            name=function.__name__
            if name not in ('is_blacklisted','is_claimed_by_other','_is_crypto_base'):raise ValueError('closed original guard role')
            native,profile=_market_profile('core.cross_bot'if name=='_is_crypto_base'else'core.database',name,compiled=compiled)
            if function is not native:raise ValueError('original guard target differs')
            prepared=(caller,name,profile,time.monotonic_ns(),_sample())
    except Exception:_market_failure(host,'universe_guard_origin_unavailable')
    finally:del frame
    result=function(*args,**({}if kwargs is None else kwargs))
    if prepared is not None:
        try:
            caller,name,profile,start,before=prepared
            current,_=_market_profile('core.cross_bot'if name=='_is_crypto_base'else'core.database',name,compiled={})
            if current is not function or not profile.matches(function):raise ValueError('guard target changed')
            _market_publish(host,'guard',dict(name=name,args=_market_copy(args),kwargs=_market_copy({}if kwargs is None else kwargs),result=_market_copy(result),target_sha256=profile.sha256),caller,start,before)
        except Exception:_market_failure(host,'universe_guard_source_unavailable')
    return result


def invoke_original_cross_market_funding(host,function,args,kwargs):
    """Existing safe rate call once; setup/enter/control share ONE cleanup owner."""
    state=_market_state(host);prepared=None;trace_context=None;trace=None;ticket=None
    primary=None;frame=None
    try:
        try:
            frame=inspect.currentframe().f_back
            if state is not None:
                compiled={}
                caller=_market_frame(frame,host,'CrossBot._funding_ok',compiled=compiled)
                original,profile=_market_profile('config.exchange_config','safe_fetch_funding_rate',compiled=compiled)
                if(function is not original or len(args)!=2 or args[0]is not host.ex
                        or args[1]!=frame.f_locals['full_symbol']
                        or kwargs!={'endpoint':'cross_fetch_funding_rate'}):raise ValueError('original default funding call required')
                roles={}
                for name in ('_bitget_funding_bindings','_bitget_current','_bitget_rpc_trace'):
                    roles[name]=_market_profile('bot_utils.funding_schedule',name,compiled=compiled)
                bindings=roles['_bitget_funding_bindings'][0](host.ex)
                bindings['symbol']=args[1]
                actual=bindings['targets']['rate'][1]
                receiver,native,manifest,rid=_market_receiver(host,actual,'funding',compiled=compiled)
                ticket=dict(native_sample_id=uuid4().hex,host=host,state=state,receiver=receiver,function=actual,native=native,
                    manifest=manifest,receiver_id=rid,role='funding',request=dict(symbol=args[1],timeframe=None,limit=None),
                    start=time.monotonic_ns(),clock=_sample(),caller=caller)
                market=inspect.getattr_static(receiver,'markets',None)
                if type(market)is not dict or type(market.get(args[1]))is not dict:raise ValueError('existing native symbol metadata missing')
                native_symbol=market[args[1]].get('id')
                if type(native_symbol)is not str:raise ValueError('existing native symbol required')
                manager,manager_profile=_market_profile('contextlib','contextmanager',compiled=compiled)
                trace_context=manager(roles['_bitget_rpc_trace'][0])(bindings,native_symbol)
                trace=trace_context.__enter__()
                prepared=(profile,roles,bindings,manager,manager_profile)
        except Exception:
            # An ordinary setup/capture loss never replaces/vetoes the original
            # safe call. The active trace is closed BEFORE proceeding untraced.
            _market_failure(host,'native_funding_monitor_unavailable')
            if trace_context is not None:
                try:trace_context.__exit__(None,None,None)
                except Exception:_market_failure(host,'native_funding_monitor_cleanup_unconfirmed')
                finally:trace_context=None
            prepared=None
        finally:
            # This, enter and prepared assignment all remain inside the outer
            # BaseException owner. A control here still executes its finally.
            del frame
        native_capture=None;native_primary=None;result=None;native_close=_market_native_close
        if prepared is not None:
            try:
                native_prepare,_=_market_profile(__name__,'_market_native_prepare')
                native_capture=native_prepare(host,ticket,ticket['function'],(args[1],),{})
            except Exception:_market_failure(host,'native_public_observer_setup_unavailable')
        try:
            result=function(*args,**kwargs)
        except BaseException as error:
            native_primary=error;raise
        finally:
            if native_capture is not None:native_close(host,ticket,native_capture,result,native_primary)
        if prepared is not None:
            try:
                compiled={}  # NEW post-SDK group, never the pre map.
                profile,roles,bindings,manager,manager_profile=prepared
                current_manager,_=_market_profile('contextlib','contextmanager',compiled=compiled)
                if current_manager is not manager or not manager_profile.matches(manager):raise ValueError('native trace contextmanager changed')
                current_wrapper,_=_market_profile('config.exchange_config','safe_fetch_funding_rate',compiled=compiled)
                if current_wrapper is not function or not profile.matches(function):raise ValueError('funding wrapper changed')
                for name,(fn,manifest)in roles.items():
                    current,_=_market_profile('bot_utils.funding_schedule',name,compiled=compiled)
                    if current is not fn or not manifest.matches(fn):raise ValueError('funding observer source changed')
                roles['_bitget_current'][0](host.ex,dict(bindings,compiled={}))
                if(trace is None or trace.get('failed')or trace['starts']['rate']!=1 or trace['returns']['rate']!=1
                        or any(trace['starts'][k]!=1 or trace['returns'][k]!=1 for k in ('fetch2','fetch','session_send','adapter_send'))
                        or type(result)is not dict or digest(result)!=trace.get('rate_return_sha256')):
                    raise ValueError('native default funding result/transport unconfirmed')
                finish_original_cross_market_sdk(host,ticket,result)
            except Exception:_market_failure(host,'native_funding_rate_source_unconfirmed')
        return result
    except BaseException as error:
        primary=error;raise
    finally:
        if trace_context is not None:
            try:trace_context.__exit__(None if primary is None else type(primary),primary,None if primary is None else primary.__traceback__)
            except BaseException as error:
                if primary is not None:primary.add_note('CROSS funding monitor cleanup: '+type(error).__name__)
                elif not isinstance(error,Exception):raise
                else:_market_failure(host,'native_funding_monitor_cleanup_unconfirmed')


def _market_book_data(book):
    from trading.xsec_signal import TargetBook
    if type(book)is not TargetBook:raise ValueError('actual original TargetBook required')
    return dict(longs=_market_copy(book.longs),shorts=_market_copy(book.shorts),exposure_mult=book.exposure_mult)


def invoke_original_cross_market_derive(host,role,function,args,kwargs=None):
    state=_market_state(host);prepared=None;frame=inspect.currentframe().f_back
    try:
        if state is not None:
            compiled={}
            caller=_market_frame(frame,host,'CrossBot._rebalance_tick',compiled=compiled)
            module,name={'target':('trading.xsec_signal','compute_target_book'),
                'macro':('core.cross_bot','CrossBot._cross_market_structure')}[role]
            original,profile=_market_profile(module,name,compiled=compiled)
            cls=vars(sys.modules['core.cross_bot'])['CrossBot']
            if function is not original:raise ValueError('original direct market derivation target required')
            if role=='target'and frame.f_globals.get('compute_target_book')is not original:raise ValueError('actual target globals alias differs')
            if role=='macro':
                descriptor=inspect.getattr_static(cls,'_cross_market_structure')
                if type(descriptor)is not staticmethod or descriptor.__func__ is not original or frame.f_globals.get('CrossBot')is not cls:raise ValueError('actual direct macro descriptor differs')
            universe=state['last_universe']
            prices=args[0]if role=='target'else args[1]
            if universe is None or prices is not universe['prices_object']:raise ValueError('actual complete universe object required')
            if role=='target':
                from trading.xsec_signal import XSecParams
                if kwargs.get('retention_previous_weights') is not None:
                    raise ValueError('retention selection uses the original SIM slot ranking receipt')
                if type(args[2])is not XSecParams:raise ValueError('original clamped XSecParams required')
                params={key:getattr(args[2],key)for key in ('lookback_hours','k_per_side','crash_filter','crash_window')}
                data=dict(universe=universe['ref'],prices_sha256=digest(prices),params=params,recent_returns=_market_copy(args[1]),
                    completed_crash_flat_slot=kwargs['completed_crash_flat_slot'],book=None,target_sha256=profile.sha256)
            else:
                if state['target']is None or args[0]is not state['target']['object']:raise ValueError('actual target object required')
                data=dict(universe=universe['ref'],target=state['target']['ref'],prices_sha256=digest(prices),
                    quote_volumes=_market_copy(args[2]),funding_basis=_market_funding_basis(host,args[3]),book=_market_book_data(args[0]),outputs=None,target_sha256=profile.sha256)
            prepared=(caller,profile,data,time.monotonic_ns(),_sample())
    except Exception:_market_failure(host,'market_derive_origin_unavailable')
    finally:del frame
    result=function(*args,**({}if kwargs is None else kwargs))
    if prepared is not None:
        try:
            caller,profile,data,start,before=prepared
            current,_=_market_profile('trading.xsec_signal'if role=='target'else'core.cross_bot','compute_target_book'if role=='target'else'CrossBot._cross_market_structure')
            if current is not function or not profile.matches(function):raise ValueError('market pure target changed')
            data['book'if role=='target'else'outputs']=_market_book_data(result)if role=='target'else _market_copy(result)
            reference=_market_publish(host,role,data,caller,start,before)
            state[role]=dict(ref=reference,object=result,data=data)
        except Exception:_market_failure(host,'market_derive_result_unconfirmed')
    return result


def record_original_cross_market_book(host,result):
    state=_market_state(host);frame=inspect.currentframe().f_back
    try:
        if state is not None:
            caller=_market_frame(frame,host,'CrossBot._cross_entry_book');local=frame.f_locals
            actual=(local['exec_price'],local['arrival_book'],local['spread_pct'],local['arrival_book_unavailable'],local['receipt_monotonic'])
            if type(result)is not tuple or len(result)!=5 or any(a is not b for a,b in zip(result,actual)):raise ValueError('actual original book return required')
            source=_market_object(host,result[1],'book')
            if source is None and result[1]is not None:raise ValueError('native prepared book source missing')
            start,before=time.monotonic_ns(),_sample()
            data=dict(source=source,symbol=local['full'],direction=local['side'],book=None if source is None else _market_projection('book',result[1])[0],
                exec_price=result[0],spread_pct=result[2],unavailable=result[3],receipt_monotonic=result[4],
                prepared=local.get('entry_book_reservation')is None,original_timestamp_valid=local['book_ok'])
            reference=_market_publish(host,'book',data,caller,start,before)
            state['books'].append((result,reference,data))
    except Exception:_market_failure(host,'book_consumption_unconfirmed')
    finally:del frame
    return result


def record_original_cross_market_quality(host,result):
    state=_market_state(host);frame=inspect.currentframe().f_back
    try:
        if state is not None:
            caller=_market_frame(frame,host,'CrossBot._calculate_cross_entry_quality');local=frame.f_locals
            if result is not local['quality']:raise ValueError('actual original quality return required')
            original,profile=_market_profile('trading.entry_quality','score_cross_leg_entry')
            if local['score_cross_leg_entry']is not original:raise ValueError('original quality primitive differs')
            start,before=time.monotonic_ns(),_sample()
            # Missing values remain missing. The original False policy default
            # is NOT a claim-registry read, and score0/error is not market data.
            context=_market_copy(local['ctx'])
            data=dict(symbol=None,direction=local['side'],context=context,spread_pct=local['spread_pct'],
                max_spread_pct=local['max_spread_pct'],max_funding_pct=local.get('cross_market_funding_limit'),
                is_claimed_policy_value=context.get('is_claimed',False),is_claimed_native_read_verified=False,
                score=result.score,score_error='score_error'in result.reasons,target_sha256=profile.sha256)
            reference=_market_publish(host,'quality',data,caller,start,before)
            state['quality'][id(result)]=(result,reference,data)
    except Exception:_market_failure(host,'quality_consumption_unconfirmed')
    finally:del frame
    return result


def record_original_cross_market_feature_link(host,observation):
    state=_market_state(host);frame=inspect.currentframe().f_back
    try:
        if state is None:return
        compiled={}
        original,profile=_market_profile('trading.original_cross_runtime_capture','record_original_cross_feature_observation',compiled=compiled)
        if frame.f_code is not original.__code__ or frame.f_globals is not original.__globals__ or frame.f_locals.get('observation')is not observation:raise ValueError('original Raw21 publish frame required')
        parent=frame.f_back;caller=_market_frame(parent,host,'CrossBot._open_leg',compiled=compiled)
        facts=_inspect_cross_pending_observation(host,observation).to_native()
        quality=parent.f_locals['quality'];q=state['quality'].get(id(quality))
        if q is not None and q[0]is not quality:q=None
        call=facts['original_book_call'];book=None
        for obj,reference,data in reversed(state['books']):
            if data['symbol']==parent.f_locals['full']and data['direction']==facts['direction']:
                if obj is parent.f_locals.get('quote'):
                    matching=[x for x in _active(host).get('cross_feature_book_calls',())if x['result']is obj and canonical(x['proof'])==canonical(call)]
                    if len(matching)==1:book=reference;break
        # The existing Raw21 capsule also binds its exact actual book wrapper.
        # If its return shape changes, no nearest-number fallback is permitted.
        refs={key:None if state[key]is None else state[key]['ref']for key in ('target','macro')}
        refs['universe']=None if state['last_universe']is None else state['last_universe']['ref']
        contexts=[x for x in state['contexts']if x[0]is parent.f_locals.get('quality_context')]
        refs['context']=contexts[0][1]if len(contexts)==1 else None
        start,before=time.monotonic_ns(),_sample()
        data=dict(raw21_ref=dict(id=facts['observation_id'],sha256=digest(facts)),**refs,
            book=book,quality=None if q is None else q[1],funding_basis=_market_funding_basis(host,vars(host).get('_cross_funding_pct',{})),source_reasons=list(state['reasons']))
        _market_publish(host,'feature_link',data,caller,start,before,entry_id=facts['entry_id'])
    except Exception:_market_failure(host,'raw21_market_link_unavailable')
    finally:del frame


def _market_write_callsite(frame,*,compiled=None):
    """Observe the immediate ORIGINAL STORE's next statement, not TrueReturn."""
    import ast,textwrap
    function,profile=_market_profile('core.cross_bot','CrossBot._funding_ok',compiled=compiled)
    lines,start=inspect.getsourcelines(function);tree=ast.parse(textwrap.dedent(''.join(lines)))
    found=False
    for block in ast.walk(tree):
        body=getattr(block,'body',None)
        if type(body)is not list:continue
        for previous,statement in zip(body,body[1:]):
            if (isinstance(statement,ast.Expr)and isinstance(statement.value,ast.Call)
                    and isinstance(statement.value.func,ast.Name)
                    and statement.value.func.id=='record_original_cross_funding_write'
                    and start+statement.lineno-1<=frame.f_lineno<=start+statement.end_lineno-1):
                target=ast.parse('cache[base] = rate * 100.0').body[0]
                if ast.dump(previous,include_attributes=False)==ast.dump(target,include_attributes=False):found=True
    if not found or frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
        raise ValueError('actual post-STORE original funding callsite required')


def record_original_cross_market_active_cache(host):
    state=_market_state(host)
    if state is None:return
    frame=inspect.currentframe().f_back
    try:
        caller=_market_frame(frame,host,'CrossBot._fetch_universe_prices');local=frame.f_locals
        market=local['_mkt'];active=local['cross_market_active']
        if type(market)is not dict or market.get('active')is not active:raise ValueError('actual cached active operand differs')
        if active is not None and type(active)is not bool:raise ValueError('nonplain market active policy operand')
        start,before=time.monotonic_ns(),_sample()
        _market_publish(host,'guard',dict(name='market_active_cache',args=[local['sym']],kwargs={},result=active,
            target_sha256=caller['manifest_sha256']),caller,start,before)
    except Exception:_market_failure(host,'cached_market_filter_operand_unavailable')
    finally:del frame


def record_original_cross_market_context(host,result):
    state=_market_state(host);frame=inspect.currentframe().f_back
    try:
        if state is not None:
            caller=_market_frame(frame,host,'CrossBot._cross_entry_quality_context');local=frame.f_locals
            universe=state['last_universe'];target=state['target'];macro=state['macro']
            if result is not local['context']or universe is None or local['prices']is not universe['prices_object']or target is None or local['book']is not target['object']:raise ValueError('actual original quality-context operands missing')
            if macro is None or local.get('cached')is not macro['object']:raise ValueError('actual original regime cache source missing')
            start,before=time.monotonic_ns(),_sample()
            data=dict(symbol=local['base'],direction=local['side'],universe=universe['ref'],target=target['ref'],macro=macro['ref'],
                lookback_hours=local['lookback_hours'],target_side_count=local['target_side_count'],context=_market_copy(result),
                funding_basis=_market_funding_basis(host,local['funding_cache']))
            reference=_market_publish(host,'context',data,caller,start,before)
            state['contexts'].append((result,reference,data))
    except Exception:_market_failure(host,'quality_context_source_unconfirmed')
    finally:del frame
    return result


def invoke_original_cross_market_funding_guard(host,function,args):
    state=_market_state(host);prepared=None;frame=inspect.currentframe().f_back
    try:
        if state is not None:
            compiled={}
            caller=_market_frame(frame,host,'CrossBot._fetch_universe_prices',compiled=compiled)
            original,profile=_market_profile('core.cross_bot','CrossBot._funding_ok',compiled=compiled)
            if type(function)is not MethodType or function.__self__ is not host or function.__func__ is not original:raise ValueError('actual dynamic original funding gate required')
            _market_current_method(host,'_funding_ok',original)
            prepared=(caller,original,profile,time.monotonic_ns(),_sample())
    except Exception:_market_failure(host,'dynamic_funding_gate_origin_unavailable')
    finally:del frame
    result=function(*args)
    if prepared is not None:
        try:
            caller,original,profile,start,before=prepared
            current,_=_market_profile('core.cross_bot','CrossBot._funding_ok',compiled={})
            _market_current_method(host,'_funding_ok',original)
            if current is not original or function.__func__ is not original or not profile.matches(original):raise ValueError('funding gate changed')
            _market_publish(host,'guard',dict(name='funding_ok',args=_market_copy(args),kwargs={},result=result,target_sha256=profile.sha256),caller,start,before)
        except Exception:_market_failure(host,'dynamic_funding_gate_return_unconfirmed')
    return result


def _market_frame(frame,host,role,*,compiled=None):
    function,profile=_market_profile('core.cross_bot',role,compiled=compiled)
    if frame is None or frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__ or frame.f_locals.get('self')is not host:
        raise ValueError('actual original CROSS market frame required')
    return dict(module='core.cross_bot',qualname=role,manifest_sha256=profile.sha256)


def _market_current_method(receiver,name,native):
    actual=inspect.getattr_static(receiver,name,None)
    if actual is native:return
    if type(actual)is MethodType and actual.__self__ is receiver and actual.__func__ is native:return
    raise ValueError('actual current market method differs')


def _market_symbol_operand(value):
    # Preserve exact original symbol spelling/whitespace/omission. This is the
    # ONLY field read by explicit_trade_symbol_matches, never map-key inference.
    if value is None or type(value)is str and len(value)<=160:return value
    raise ValueError('bounded original symbol operand required')


def _market_operand_origin(role,function,*,compiled=None):
    module,name,alias={'parser':('trading.safe_numeric','parse_ohlcv_closes','parse_ohlcv_closes'),
        'symbol':('bot_utils.order_utils','explicit_trade_symbol_matches','explicit_trade_symbol_matches')}[role]
    native,profile=_market_profile(module,name,compiled=compiled)
    core=sys.modules.get('core.cross_bot')
    if function is not native or core is None or vars(core).get(alias)is not native:
        raise ValueError('actual defining function AND original Core alias required')
    return native,profile


def invoke_original_cross_market_parse(host,function,args,kwargs):
    state=_market_state(host);prepared=None;frame=inspect.currentframe().f_back
    try:
        if state is not None:
            compiled={}
            _market_frame(frame,host,'CrossBot._fetch_universe_prices',compiled=compiled)
            native,profile=_market_operand_origin('parser',function,compiled=compiled)
            if(len(args)!=1 or args[0]is not frame.f_locals['bars']or kwargs['now_ms']is not frame.f_locals['current_time_ms']
                    or set(kwargs)!=set(('expected_interval_ms','now_ms'))or kwargs['expected_interval_ms']!=3600000):raise ValueError('actual original parser operands required')
            prepared=dict(native=native,profile=profile,frame_id=id(frame),rows=args[0],now_ms=kwargs['now_ms'],start=time.monotonic_ns(),clock=_sample())
    except Exception:_market_failure(host,'parser_defining_alias_origin_unavailable')
    finally:del frame
    result=function(*args,**kwargs) # EXACT original supplied target once.
    if prepared is not None:
        try:
            current,_=_market_operand_origin('parser',function,compiled={})
            if current is not prepared['native']or not prepared['profile'].matches(current):raise ValueError('original parser alias changed')
            if len(state['parser_calls'])>=128:raise ValueError('bounded parser-call roster')
            state['parser_calls'].append(dict(frame_id=prepared['frame_id'],rows=prepared['rows'],result=result,now_ms=prepared['now_ms'],
                target_sha256=prepared['profile'].sha256,start=prepared['start'],clock=prepared['clock']))
        except Exception:_market_failure(host,'parser_defining_alias_postcheck_unavailable')
    return result


def _market_symbol_caller(frame,host,args,*,compiled=None):
    """Bind only the ORIGINAL ticker any-generator and its immediate caller."""
    from types import CodeType
    role='CrossBot._fetch_universe_prices'
    if frame is None or frame.f_code.co_qualname!=role+'.<locals>.<genexpr>':
        return _market_caller(frame,host,compiled=compiled)
    original,_=_market_profile('core.cross_bot',role,compiled=compiled)
    wrapper,_=_market_profile('trading.original_cross_runtime_capture',
        'invoke_original_cross_market_symbol_check',compiled=compiled)
    codes=[code for code in original.__code__.co_consts if type(code)is CodeType
        and code.co_qualname==role+'.<locals>.<genexpr>'
        and code.co_varnames==('.0','symbol','ticker')
        and code.co_freevars==('invoke_original_cross_market_symbol_check','self')]
    parent=frame.f_back
    caller=_market_frame(parent,host,role,compiled=compiled)
    local=frame.f_locals
    if (len(codes)!=1 or frame.f_code is not codes[0]
            or frame.f_globals is not original.__globals__
            or len(args)!=2 or local.get('self')is not host
            or local.get('ticker')is not args[0] or local.get('symbol')is not args[1]
            or local.get('invoke_original_cross_market_symbol_check')is not wrapper):
        raise ValueError('exact original ticker generator and actual operands required')
    return caller


def invoke_original_cross_market_symbol_check(host,function,args):
    state=_market_state(host);prepared=None;frame=inspect.currentframe().f_back
    try:
        if state is not None:
            compiled={}
            caller=_market_symbol_caller(frame,host,args,compiled=compiled)
            if caller['qualname']not in ('CrossBot._fetch_universe_prices','CrossBot._cross_entry_book'):raise ValueError('actual original symbol-check role required')
            native,profile=_market_operand_origin('symbol',function,compiled=compiled)
            if len(args)!=2 or type(args[0])is not dict or type(args[1])is not str:raise ValueError('actual native symbol checker arguments required')
            projection=[dict(symbol=_market_symbol_operand(dict.get(args[0],'symbol'))),args[1]]
            prepared=(caller,native,profile,projection,time.monotonic_ns(),_sample())
    except Exception:_market_failure(host,'symbol_defining_alias_origin_unavailable')
    finally:del frame
    result=function(*args) # Same actual target/arguments/return, no second check.
    if prepared is not None:
        try:
            caller,native,profile,projection,start,before=prepared
            current,_=_market_operand_origin('symbol',function,compiled={})
            if current is not native or not profile.matches(current):raise ValueError('original symbol alias changed')
            _market_publish(host,'guard',dict(name='explicit_trade_symbol_matches',args=projection,kwargs={},result=result,target_sha256=profile.sha256),caller,start,before)
        except Exception:_market_failure(host,'symbol_defining_alias_postcheck_unavailable')
    return result


# Additive exact native public-source observer for the existing CROSS actor.
def invoke_original_cross_market_sdk(host,ticket,function,args=(),kwargs=None):
    """Original bound SDK call exactly once, including optional capture loss."""
    options={} if kwargs is None else kwargs
    if ticket is None:return function(*args,**options)
    prepared=None;primary=None;result=None;native_close=_market_native_close
    try:
        try:
            native_prepare,_=_market_profile(__name__,'_market_native_prepare')
            prepared=native_prepare(host,ticket,function,args,options)
        except Exception:_market_failure(host,'native_public_observer_setup_unavailable')
        result=function(*args,**options)
        return result
    except BaseException as error:
        primary=error;raise
    finally:
        if prepared is not None:
            native_close(host,ticket,prepared,result,primary)


def _market_native_prepare(host,ticket,function,args,options):
    """Reuse pinned Bitget closure/Requests/TLS binding; no SDK request here."""
    import ccxt
    from urllib.parse import urlsplit,parse_qsl
    state=_market_state(host);frame=inspect.currentframe().f_back.f_back
    try:
        if state is None or state is not ticket['state']:raise ValueError('own market invocation required')
        _market_frame(frame,host,'CrossBot._cross_entry_book' if ticket['role']=='book' else
            'CrossBot._funding_ok' if ticket['role']=='funding' else 'CrossBot._fetch_universe_prices')
        if (function is not ticket['function'] or type(function)is not MethodType
                or function.__self__ is not ticket['receiver'] or function.__func__ is not ticket['native']):
            raise ValueError('exact original native target required')
        receiver=ticket['receiver']
        if type(receiver)is not ccxt.bitget or ccxt.__version__!='4.5.64':raise ValueError('pinned native Bitget class required')
        compiled={};factory,fb=_market_profile('bot_utils.funding_schedule','_bitget_funding_bindings',compiled=compiled)
        current,cb=_market_profile('bot_utils.funding_schedule','_bitget_current',compiled=compiled)
        shared=factory(receiver)
        parser={'tickers':('ccxt.bitget','bitget.parse_ticker','parse_ticker'),
            'ohlcv':('ccxt.bitget','bitget.parse_ohlcv','parse_ohlcv'),
            'book':('ccxt.base.exchange','Exchange.parse_order_book','parse_order_book'),
            'funding':('ccxt.bitget','bitget.parse_funding_rate','parse_funding_rate')}[ticket['role']]
        roles={'target':(ticket['native'],ticket['manifest'],function.__name__)}
        for tag,module,name,alias in (
                ('fetch','ccxt.base.exchange','Exchange.fetch','fetch'),
                ('parser',*parser),
                ('catalog_fetch','ccxt.bitget','bitget.fetch_markets','fetch_markets'),
                ('catalog_default','ccxt.bitget','bitget.fetch_default_markets','fetch_default_markets'),
                ('catalog_load','ccxt.base.exchange','Exchange.load_markets','load_markets'),
                ('catalog_set','ccxt.base.exchange','Exchange.set_markets','set_markets')):
            native,profile=_market_profile(module,name,compiled=compiled)
            _market_current_method(receiver,alias,native);roles[tag]=(native,profile,alias)
        prepare,prepare_profile=_market_profile(__name__,'_market_native_prepare',compiled=compiled)
        owner_frame=inspect.currentframe().f_back
        try:
            owner_name='invoke_original_cross_market_funding'if ticket['role']=='funding'else'invoke_original_cross_market_sdk'
            owner,owner_profile=_market_profile(__name__,owner_name,compiled=compiled)
            close,close_profile=_market_profile(__name__,'_market_native_close',compiled=compiled)
            if owner_frame.f_code is not owner.__code__ or owner_frame.f_globals is not owner.__globals__ or owner_frame.f_locals.get('native_close')is not close:
                raise ValueError('actual prebound native cleanup owner required')
            owner_identity=(id(owner_frame),owner.__code__,owner.__globals__)
        finally:del owner_frame
        aggregation={}
        if ticket['role']=='tickers':
            for tag,name,alias in(('aggregate','Exchange.parse_tickers','parse_tickers'),('ticker_extend','Exchange.extend','extend')):
                fn,profile=_market_profile('ccxt.base.exchange',name,compiled=compiled)
                if tag=='ticker_extend':
                    descriptor=inspect.getattr_static(receiver,alias,None)
                    if type(descriptor)is not staticmethod or descriptor.__func__ is not fn:raise ValueError('native static extend required')
                else:_market_current_method(receiver,alias,fn)
                aggregation[tag]=(fn,profile,alias)
        native_helpers={}
        for name in ('_market_native_prepare', '_market_native_close', '_market_native_aggregate_event', '_market_native_row', '_market_native_snapshot', '_market_native_fresh_catalog', '_market_native_payload', '_market_native_publish', '_market_native_partial_payload', '_market_native_location'):
            native_helpers[name]=_market_profile(__name__,name,compiled=compiled)
        previous=sys.getprofile()
        if previous is not None and not callable(previous):raise ValueError('existing native profiler retained')
        scan=dict(active=False,failed=False,starts=0,returns=0,result=None,raw=[],raw_index={},pairs=[],frames={},
            catalog_rows=None,catalog_default=None,catalog_set_input=None,catalog_result=None,market=None,previous=previous,
            native_helpers=native_helpers,profiles=roles,aggregation=aggregation,aggregate_frame=None,aggregate_starts=0,aggregate_result=None,
            extend_frames={},ticker_transitions={},owner_binding=(owner,owner_profile),close_binding=(close,close_profile),
            prepare_binding=(prepare,prepare_profile),owner_identity=owner_identity,shared=shared,binder=(factory,fb),current=(current,cb),owner=threading.get_ident())
        codes={fn.__code__:(tag,fn.__globals__)for tag,(fn,_,_)in roles.items()}
        codes.update({fn.__code__:(tag,fn.__globals__)for tag,(fn,_,_)in aggregation.items()})
        paths={'/api/v2/mix/market/tickers','/api/v2/mix/market/candles',
            '/api/v2/mix/market/history-candles','/api/v2/mix/market/merge-depth',
            '/api/v2/mix/market/current-fund-rate','/api/v2/mix/market/contracts',
            '/api/v2/spot/public/symbols'}
        public_keys={'productType','symbol','granularity','limit','startTime','endTime','kLineType'}
        holder=dict(scan=scan,receiver=receiver,role=ticket['role'],codes=codes,
            functions={name:fn for name,(fn,_)in native_helpers.items()})
        scan['holder']=holder
        def observe(callee,event,value):
            if previous is not None:previous(callee,event,value)
            scan=holder.get('scan')
            if scan is None or not scan.get('active') or threading.get_ident()!=scan['owner']:return
            receiver=holder['receiver'];role=holder['role'];functions=holder['functions']
            if sys.getprofile()is not observe:scan['failed']=True;return
            spec=holder['codes'].get(callee.f_code)
            if spec is None or callee.f_globals is not spec[1]:return
            tag=spec[0]
            if tag!='ticker_extend'and callee.f_locals.get('self')is not receiver:return
            try:
                if tag in('aggregate','ticker_extend'):
                    functions['_market_native_aggregate_event'](scan,callee,event,value,receiver,tag)
                    return
                if event=='call':
                    if tag=='target':scan['starts']+=1
                    elif tag=='fetch':
                        url=callee.f_locals.get('url');parts=urlsplit(url)if type(url)is str else None
                        if parts is not None and parts.path in paths:
                            params=dict(parse_qsl(parts.query,keep_blank_values=True))
                            if parts.scheme!='https' or set(params)-public_keys:scan['failed']=True
                            else:scan['frames'][id(callee)]=dict(path=parts.path,public_params=params)
                    elif tag=='parser':
                        raw=callee.f_locals.get({'tickers':'ticker','ohlcv':'ohlcv','book':'orderbook','funding':'contract'}[role])
                        scan['frames'][id(callee)]=(raw,functions['_market_native_row'](role,raw))
                    elif tag=='catalog_set':scan['catalog_set_input']=callee.f_locals.get('markets')
                elif event=='return':
                    if tag=='target':
                        scan['returns']+=1;scan['result']=value;scan['market']=callee.f_locals.get('market')
                    elif tag=='fetch':
                        route=scan['frames'].pop(id(callee),None)
                        if route is not None:
                            if len(scan['raw'])>=16:scan['failed']=True
                            else:
                                returned_ns=time.monotonic_ns()
                                frozen=functions['_market_native_snapshot'](route['path'],value,functions)
                                index=len(scan['raw'])
                                scan['raw'].append(dict(route=route,value=value,snapshot=frozen,returned_ns=returned_ns))
                                for original,projection,path in frozen:
                                    scan['raw_index'].setdefault(id(original),[]).append((original,index,path,projection))
                    elif tag=='parser':
                        before=scan['frames'].pop(id(callee),None)
                        if before is None or len(scan['pairs'])>=2048:scan['failed']=True
                        else:scan['pairs'].append((before[0],value,before[1]))
                    elif tag=='catalog_fetch':scan['catalog_rows']=value
                    elif tag=='catalog_default':scan['catalog_default']=value
                    elif tag=='catalog_set':scan['catalog_result']=value
            except Exception:scan['failed']=True
        scan['observer']=observe
        try:sys.setprofile(observe);scan['active']=True
        except BaseException as primary:
            scan['active']=False
            try:
                if sys.getprofile()is observe:sys.setprofile(previous)
            except BaseException as cleanup:primary.add_note('CROSS native public setup cleanup: '+type(cleanup).__name__)
            finally:holder.clear();scan.clear()
            raise
        return scan
    finally:del frame


def _market_native_close(host,ticket,scan,result,primary):
    scan['active']=False;errors=[];restored=False;owner_valid=False;own_observer=False
    frame=inspect.currentframe().f_back
    try:
        identity=scan['owner_identity'];caller,profile=scan['owner_binding']
        owner_valid=(id(frame)==identity[0]and frame.f_code is identity[1]and frame.f_globals is identity[2]
            and caller.__code__ is identity[1]and caller.__globals__ is identity[2]
            and frame.f_locals.get('ticket')is ticket
            and frame.f_locals.get('native_capture'if ticket['role']=='funding'else'prepared')is scan)
        observer=scan.get('observer');holder=scan.get('holder');prepare=scan['prepare_binding'][0]
        if type(observer)is type(prepare)and observer.__globals__ is prepare.__globals__ and prepare.__globals__ is globals():
            expected=[code for code in prepare.__code__.co_consts if type(code)is type(prepare.__code__)and code.co_name=='observe']
            if len(expected)==1 and observer.__code__ is expected[0]:
                cells=dict(zip(observer.__code__.co_freevars,(cell.cell_contents for cell in observer.__closure__ or ())))
                own_observer=(type(holder)is dict and cells.get('holder')is holder and holder.get('scan')is scan
                    and holder.get('receiver')is ticket['receiver']and cells.get('previous')is scan.get('previous'))
        current,post=_market_profile(__name__,caller.__qualname__)
        if not owner_valid or current is not caller or not profile.matches(caller):scan['failed']=True
    except BaseException as error:
        errors.append(error);scan['failed']=True
    finally:del frame
    try:
        if owner_valid and own_observer and sys.getprofile()is scan['observer']:
            sys.setprofile(scan['previous']);restored=True
        else:scan['failed']=True
    except BaseException as error:errors.append(error);scan['failed']=True
    try:
        compiled={}
        for tag,(fn,profile,alias)in scan['profiles'].items():
            actual,current=_market_profile(fn.__module__,fn.__qualname__,compiled=compiled)
            _market_current_method(ticket['receiver'],alias,fn)
            if actual is not fn or not profile.matches(fn):raise ValueError('native public source changed')
        for tag,(fn,profile,alias)in scan['aggregation'].items():
            actual,_=_market_profile(fn.__module__,fn.__qualname__,compiled=compiled)
            if tag=='ticker_extend':
                descriptor=inspect.getattr_static(ticket['receiver'],alias,None)
                if type(descriptor)is not staticmethod or descriptor.__func__ is not fn:raise ValueError('native static extend changed')
            else:_market_current_method(ticket['receiver'],alias,fn)
            if actual is not fn or not profile.matches(fn):raise ValueError('native aggregator source changed')
        for name,(fn,profile)in scan['native_helpers'].items():
            current,_=_market_profile(__name__,name,compiled=compiled)
            if current is not fn or not profile.matches(fn):raise ValueError('native capture helper alias/source changed')
        for fn,profile in (scan['binder'],scan['current'],scan['owner_binding'],scan['close_binding'],scan['prepare_binding']):
            actual,_=_market_profile(fn.__module__,fn.__qualname__,compiled=compiled)
            if actual is not fn or not profile.matches(fn):raise ValueError('native shared binder changed')
        shared_check=dict(scan['shared'],compiled={})
        # Native first-load only changes these two catalog data caches. No
        # funding/routing/retry/clock/decoder/TLS policy rebase is permitted.
        if scan['native_helpers']['_market_native_fresh_catalog'][0](scan,ticket):
            before=json.loads(scan['shared']['options_bytes'])
            after=inspect.getattr_static(ticket['receiver'],'options',None)
            if type(after)is not dict:raise ValueError('native public options unavailable')
            excluded={'crossMarginPairsData','isolatedMarginPairsData'}
            if canonical({k:v for k,v in before.items()if k not in excluded})!=canonical({k:v for k,v in after.items()if k not in excluded}):
                raise ValueError('native noncatalog policy changed')
            shared_check['options_bytes']=canonical(after)
        scan['current'][0](ticket['receiver'],shared_check)
        if not restored or scan['failed'] or scan['starts']!=1 or scan['returns']!=1 or scan['result']is not result or primary is not None:
            raise ValueError('completed original native call unavailable')
        ticket['native_result']=result
        payload=scan['native_helpers']['_market_native_payload'][0](host,ticket,scan,result)
        scan['native_helpers']['_market_native_publish'][0](host,ticket,payload)
    except Exception:
        try:_market_failure(host,'native_public_source_mapping_unavailable')
        except BaseException as error:errors.append(error)
        if scan.get('raw'):
            try:
                payload=scan['native_helpers']['_market_native_partial_payload'][0](ticket,scan)
                scan['native_helpers']['_market_native_publish'][0](host,ticket,payload)
            except Exception:
                try:_market_failure(host,'native_public_partial_segment_unavailable')
                except BaseException as error:errors.append(error)
            except BaseException as error:errors.append(error)
    except BaseException as error:errors.append(error)
    finally:
        # Registered raw observations remain in the existing opaque/receipt
        # owner. No native receiver, prior profiler or source array escapes.
        if own_observer:scan.get('holder',{}).clear()
        scan.clear()
    if errors:
        try:_market_failure(host,'native_public_observer_cleanup_unavailable')
        except BaseException as error:errors.append(error)
        for error in errors:
            if primary is not None:primary.add_note('CROSS native public observer: '+type(error).__name__)
        if primary is None:
            control=next((error for error in errors if not isinstance(error,Exception)),None)
            if control is not None:raise control


def _market_native_location(scan,obj):
    matches=[item for item in scan['raw_index'].get(id(obj),())if item[0]is obj]
    if len(matches)!=1:raise ValueError('one actual native preparse JSON identity required')
    _,response,path,projection=matches[0]
    return dict(response=response,path=path),projection


def _market_native_row(role,row):
    if role=='ohlcv':
        if type(row)is not list or not 6<=len(row)<=8:raise ValueError('actual native candle row required')
        return [_market_financial(v)for v in row]
    if type(row)is not dict:raise ValueError('actual native public object required')
    fields={'tickers':('symbol','ts','quoteVolume','turnover24h','baseVolume','volume24h','open24h','openPrice24h','lastPr','lastPrice','high24h','low24h','bidPr','askPr','change24h'),
        'funding':('symbol','ts','fundingRate','fundingRateInterval','ratePeriod','nextUpdate','nextFundingTime'),
        'book':('symbol','ts'),
        'catalog':('symbol','symbolStatus','status','symbolType','baseCoin','quoteCoin')}[role]
    strings={'symbol','symbolStatus','status','symbolType','baseCoin','quoteCoin'}
    output={key:(_market_symbol(row[key])if key in strings else _market_financial(row[key]))for key in fields if key in row}
    if role=='book':
        for side in ('bids','asks'):
            levels=row.get(side,[])
            if type(levels)is not list:raise ValueError('actual native book levels required')
            output[side]=[[_market_financial(v)for v in level[:3]]for level in levels[:5]]
    return output


def _market_native_payload(host,ticket,scan,result):
    functions={name:fn for name,(fn,_)in scan['native_helpers'].items()}
    role=ticket['role']
    wanted={'tickers':('/api/v2/mix/market/tickers',),'ohlcv':('/api/v2/mix/market/candles','/api/v2/mix/market/history-candles'),
        'book':('/api/v2/mix/market/merge-depth',),'funding':('/api/v2/mix/market/current-fund-rate',)}[role]
    if not any(item['route']['path']in wanted for item in scan['raw']):raise ValueError('actual primary native public fetch required')
    projected=_market_projection(role,result);actual=list(result.values())if role=='tickers'else result if role=='ohlcv'else[result]
    rows=[]
    for output,unified in zip(projected,actual):
        parsed_result=unified
        if role=='tickers':
            transition=scan['ticker_transitions'].get(id(unified))
            if (scan['aggregate_starts']!=1 or scan['aggregate_result']is not result or transition is None
                    or transition[1]is not unified or transition[2]!=scan['aggregate_frame']
                    or result.get(output['key'])is not unified):raise ValueError('actual native ticker extend/aggregator identity required')
            parsed_result=transition[0]
        matches=[(raw,preparse)for raw,parsed,preparse in scan['pairs']if parsed is parsed_result]
        if len(matches)!=1:raise ValueError('exact original parser/unified identity required')
        raw,preparse=matches[0];location,frozen=functions['_market_native_location'](scan,raw)
        if canonical(frozen)!=canonical(preparse):raise ValueError('native raw->parser input changed')
        rows.append(dict(kind='mapped',native=frozen,unified=output,raw_location=location))
    if len(rows)!=len(projected):raise ValueError('whole original native map required')
    catalog=None
    if functions['_market_native_fresh_catalog'](scan,ticket):
        catalog_rows=[]
        for market in scan['catalog_result'].values():
            if type(market)is not dict:raise ValueError('actual native market required')
            raw=market.get('info');location,frozen=functions['_market_native_location'](scan,raw)
            catalog_rows.append(dict(kind='catalog',native=frozen,
                unified={k:market.get(k)for k in('id','symbol','active','type','spot','swap','linear','inverse','base','quote','settle')},raw_location=location))
        rows.extend(catalog_rows);catalog=dict(actual_load_observed=True,rows=len(catalog_rows))
    sources={tag:profile.sha256 for tag,(_,profile,_)in scan['profiles'].items()}
    shared={key:target[2].sha256 for key,target in scan['shared']['targets'].items()}
    shared.update({'public.'+alias:profile.sha256 for _,profile,alias in scan['aggregation'].values()})
    shared.update({'collector.'+name:profile.sha256 for name,(_,profile)in scan['native_helpers'].items()})
    return dict(sample_id=ticket['native_sample_id'],role=role,receiver_id=ticket['receiver_id'],
        target_sha256=ticket['manifest'].sha256,request=ticket['request'],rows=rows,
        native_sources=sources,shared_sources=shared,
        routes=[dict(item['route'],native_return_ns=item['returned_ns'])for item in scan['raw']],
        catalog=catalog,complete=True,reasons=[])


def _market_native_publish(host,ticket,payload):
    from trading.original_cross_market_contract import plain,ROWS_PER_FRAGMENT,native_market_payload_bytes
    frame=inspect.currentframe().f_back
    try:
        caller,profile=_market_profile(__name__,'_market_native_close')
        if frame.f_code is not caller.__code__ or frame.f_globals is not caller.__globals__ or frame.f_locals.get('ticket')is not ticket or frame.f_locals.get('payload')is not payload:
            raise ValueError('actual closed original native observer publication required')
    finally:del frame
    state=_market_state(host);raw=native_market_payload_bytes(payload);rows=payload['rows']
    count=max(1,(len(rows)+ROWS_PER_FRAGMENT-1)//ROWS_PER_FRAGMENT)
    header={k:v for k,v in payload.items()if k!='rows'}
    header.update(expected_fragments=count,total_rows=len(rows),total_bytes=len(raw),native_sha256=digest(payload))
    events=[dict(header,fragment_index=i,rows=rows[i*ROWS_PER_FRAGMENT:(i+1)*ROWS_PER_FRAGMENT])for i in range(count)]
    if state['calls']+count>_MARKET_CALLS or state['bytes']+sum(len(plain(event))for event in events)>_MARKET_BYTES:
        raise ValueError('complete native source set exceeds existing budget')
    refs=[]
    for event in events:
        refs.append(_market_publish(host,'native_fragment',event,ticket['caller'],ticket['start'],ticket['clock']))
    ticket['native_source_refs']=refs



def _market_native_fresh_catalog(scan,ticket):
    return (type(scan['catalog_rows'])is list and scan['catalog_default']is scan['catalog_rows']
        and scan['catalog_set_input']is scan['catalog_rows']
        and scan['catalog_result']is inspect.getattr_static(ticket['receiver'],'markets',None))


def _market_native_snapshot(path,value,functions):
    """Freeze consumed PUBLIC fields at fetch PY_RETURN, before SDK parsing."""
    if type(value)is not dict:raise ValueError('native JSON envelope required')
    data=value.get('data')
    role=('catalog'if path.endswith(('/contracts','/symbols'))else
        'tickers'if path.endswith('/tickers')else
        'ohlcv'if path.endswith(('/candles','/history-candles'))else
        'funding'if path.endswith('/current-fund-rate')else'book')
    raw_rows=data if type(data)is list else[data]if role=='book'and type(data)is dict else None
    if raw_rows is None or len(raw_rows)>2048:raise ValueError('bounded native public JSON rows required')
    return [(row,functions['_market_native_row'](role,row),['data',index]if type(data)is list else['data'])for index,row in enumerate(raw_rows)]



def _market_native_partial_payload(ticket,scan):
    """Keep useful real raw fragments even when original parsing unwinds."""
    rows=[]
    for index,item in enumerate(scan['raw']):
        catalog=item['route']['path'].endswith(('/contracts','/symbols'))
        for original,projection,path in item['snapshot']:
            rows.append(dict(kind='catalog_only'if catalog else'raw_only',native=projection,unified=None,
                raw_location=dict(response=index,path=path)))
    return dict(sample_id=ticket['native_sample_id'],role=ticket['role'],receiver_id=ticket['receiver_id'],
        target_sha256=ticket['manifest'].sha256,request=ticket['request'],rows=rows,
        native_sources={tag:profile.sha256 for tag,(_,profile,_)in scan['profiles'].items()},
        shared_sources=dict({key:target[2].sha256 for key,target in scan['shared']['targets'].items()},
            **{'public.'+alias:profile.sha256 for _,profile,alias in scan['aggregation'].values()},
            **{'collector.'+name:profile.sha256 for name,(_,profile)in scan['native_helpers'].items()}),
        routes=[dict(item['route'],native_return_ns=item['returned_ns'])for item in scan['raw']],
        catalog=None,complete=False,reasons=['original_native_parse_or_source_join_unfinished'])



def _market_native_aggregate_event(scan,callee,event,value,receiver,tag):
    if tag=='aggregate':
        native=scan['aggregation']['aggregate'][0]
        if callee.f_code is not native.__code__ or callee.f_globals is not native.__globals__ or callee.f_locals.get('self')is not receiver:
            scan['failed']=True;return
        if event=='call':
            scan['aggregate_starts']+=1;scan['aggregate_frame']=id(callee)
            if scan['aggregate_starts']!=1:scan['failed']=True
        elif event=='return':scan['aggregate_result']=value
        return
    parent=callee.f_back;aggregate=scan['aggregation']['aggregate'][0]
    if parent is None or parent.f_code is not aggregate.__code__ or parent.f_globals is not aggregate.__globals__ or parent.f_locals.get('self')is not receiver or id(parent)!=scan['aggregate_frame']:return
    if event=='call':
        args=callee.f_locals.get('args')
        parsed=parent.f_locals.get('parsedTicker')if 'parsedTicker'in parent.f_locals else parent.f_locals.get('parsed')
        if (type(args)is not tuple or len(args)!=2 or args[0]is not parsed
                or args[1]is not parent.f_locals.get('params')or type(args[1])is not dict or args[1]!={}
                or not any(pair[1]is parsed for pair in scan['pairs'])):
            scan['failed']=True;return
        scan['extend_frames'][id(callee)]=(parsed,id(parent))
    elif event=='return':
        transition=scan['extend_frames'].pop(id(callee),None)
        if transition is None or transition[1]!=id(parent)or type(value)is not dict or callee.f_locals.get('result')is not value:
            scan['failed']=True;return
        scan['ticker_transitions'][id(value)]=(transition[0],value,id(parent))


