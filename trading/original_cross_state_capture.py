"""Explicit DEV observations of original CROSS state-writer effects.

The basket operation and each leg's entry generation are distinct subjects.
Contracts, original contract size, leverage and margin retain their original
units. State acknowledgements do not qualify fills, fees, funding or labels.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import inspect
import json
import os
from pathlib import Path
from queue import Empty
import threading
import time
from uuid import uuid4
from weakref import WeakKeyDictionary
from _thread import LockType

from trading.original_persistence_receipts import (
    OperationContext, ReceiptQueue, canonical, digest, original_operation,
)
from trading.original_spot_state_capture import (
    _ROLES as _WRITER_ROLES, _origins as _writer_origins, _methods, _readonly_row, _sample, _plain,
)

_ACTIVE = ContextVar('original_cross_state_capture', default=None)
_SEAL = object()
_SESSIONS, _OBSERVATIONS = WeakKeyDictionary(), WeakKeyDictionary()
_MAX_EVENTS, _MAX_BYTES = 128, 32 * 1024 * 1024
_FLAGS = dict(source_authority_verified=False, account_truth_verified=False,
    entry_fill_verified=False, paid_fee_knownness_verified=False,
    funding_knownness_verified=False, cash_label_qualified=False,
    serving_authorized=False)
_PROMOTIONS = frozenset(('entry_provisional', 'entry_promotion', 'entry_recovery_promotion'))
_FINALIZATION_ROLES = (
    ('bot_utils.trade_state', '_merge_final_entry_fields'),
    ('bot_utils.trade_state', '_finite_float'),
    ('copy', 'deepcopy'),
)
_RECOVERY_WRITER_ROLES = (
    ('trading.original_recovery_capture', 'observe_native_recovery_call'),
    ('trading.original_recovery_capture', '_recovery_active'),
    ('trading.original_close_capture', 'NativeCloseSession.invoke'),
    ('trading.original_close_capture', 'NativeCloseSession.current'),
)
# Historical schema1 data only. No current issuer/Caller lookup uses this map.
_LEGACY_STAGE_ROLES = {
    'partial_wal': ('trading.futures_partial_exit_policy', 'execute_futures_partial_tp'),
    'partial_clear': ('trading.futures_partial_exit_policy', 'execute_futures_partial_tp'),
    'recovery_wal': ('core.futures_bot_exits', 'FuturesExitsMixin._retry_pending_partial_accounting'),
    'recovery_clear': ('core.futures_bot_exits', 'FuturesExitsMixin._retry_pending_partial_accounting'),
}
_ROLES = {
    **{stage: ('core.cross_bot', 'CrossBot._open_leg') for stage in _PROMOTIONS},
    'full_exit_fragment': ('core.futures_bot_exits', 'FuturesExitsMixin._persist_close_fragment'),
    'offline_terminal_wal': ('core.futures_bot_reconcile', 'FuturesReconcileMixin._record_offline_close'),
    'offline_cleanup_pending': ('core.futures_bot_exits', 'FuturesExitsMixin._cleanup_accounted_close_state'),
    'offline_terminal_remove': ('core.futures_bot_exits', 'FuturesExitsMixin._cleanup_accounted_close_state'),
    'terminal_wal': ('core.cross_bot', 'CrossBot._close_leg_inner'),
    'terminal_recovery_wal': ('core.cross_bot', 'CrossBot._close_leg_inner'),
    'cleanup_pending': ('core.cross_bot', 'CrossBot._cleanup_accounted_close_state'),
    'terminal_remove': ('core.cross_bot', 'CrossBot._cleanup_accounted_close_state'),
}


def _failure(value, stage, error):
    value['failures'] += 1
    if len(value['failure_diagnostics']) < 32:
        value['failure_diagnostics'].append(dict(stage=stage, error_type=type(error).__name__))


def _origins():
    """Bind the original writer and its actual finalization globals together."""
    from trading.native_training_qualification import _origin
    from bot_utils import trade_state
    import copy
    origins, functions = _writer_origins()
    for module, name in (*_FINALIZATION_ROLES, *_RECOVERY_WRITER_ROLES):
        function, manifest = _origin(module, name)
        origins[module + '.' + name] = manifest.sha256
        functions[module + '.' + name] = function
    merge = functions['bot_utils.trade_state._merge_final_entry_fields']
    if (functions['bot_utils.trade_state.TradeState.update_many'].__globals__['_merge_final_entry_fields'] is not merge
            or merge.__globals__['_finite_float'] is not functions['bot_utils.trade_state._finite_float']
            or merge.__globals__['copy'] is not copy
            or copy.deepcopy is not functions['copy.deepcopy']
            or trade_state._merge_final_entry_fields is not merge):
        raise ValueError('original CROSS finalization policy globals changed')
    recovery = functions['trading.original_recovery_capture.observe_native_recovery_call']
    if recovery.__globals__['_recovery_active'] is not functions['trading.original_recovery_capture._recovery_active']:
        raise ValueError('original CROSS recovery writer dispatch changed')
    return origins, functions


class _Token:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('original CROSS state token is not data')
        return super().__new__(cls)
    def __copy__(self):
        raise TypeError('original CROSS state token cannot be copied')
    def __deepcopy__(self, memo):
        raise TypeError('original CROSS state token cannot be copied')
    def __reduce__(self):
        raise TypeError('original CROSS state token cannot be serialized')


class OriginalCrossStateSession(_Token):
    pass


class OriginalCrossStateObservation(_Token):
    pass


@dataclass(frozen=True, slots=True)
class OriginalCrossStateFacts:
    canonical_bytes: bytes
    def to_native(self):
        return json.loads(self.canonical_bytes)


def _state(session):
    if type(session) is not OriginalCrossStateSession or session not in _SESSIONS:
        raise ValueError('registered original CROSS state session required')
    value = _SESSIONS[session]
    if (value['pid'], value['thread']) != (os.getpid(), threading.get_ident()):
        raise ValueError('foreign original CROSS state actor')
    return value


def _host(value):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_journal import _identity
    host, state = value['host'], value['state']
    scope = dict(value['context'].scope)
    if (getattr(host, 'BOT_NAME', None) != 'CROSS' or host.state is not state
            or type(state) is not TradeState or host.ex is not value['exchange']
            or host.ex.id != scope['venue'] or type(host.simulation) is not bool
            or host.simulation != (scope['mode'] == 'SIM')
            or state._is_futures is not True
            or state._bot_name != (None if host.simulation else 'CROSS')
            or Path(state._db_file).absolute() != value['path']
            or _identity(value['root'], directory=True) != value['root_identity']
            or _identity(value['path'].parent, directory=True) != value['parent_identity']):
        raise ValueError('original CROSS state host/writer/namespace changed')


@contextmanager
def original_cross_state_capture_session(host, *, context, fixture_root,
        finance_session=None, event_callback=None):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_journal import _identity
    if type(context) is not OperationContext or _ACTIVE.get() is not None:
        raise ValueError('one explicit original CROSS state context required')
    scope = dict(context.scope)
    if scope['bot'] != 'CROSS' or scope['market_type'] != 'swap':
        raise ValueError('original CROSS swap scope required')
    if type(host.state) is not TradeState or type(host.state._lock) is not LockType:
        raise ValueError('original CROSS TradeState and lock required')
    if event_callback is not None and not callable(event_callback):
        raise ValueError('original CROSS observation callback required')
    root = Path(fixture_root).absolute()
    path = Path(host.state._db_file).absolute()
    workspace = Path(__file__).resolve().parents[1]
    root_identity = _identity(root, directory=True)
    if (root.is_relative_to(workspace) or workspace.is_relative_to(root)
            or not path.is_relative_to(root)):
        raise ValueError('explicit isolated DEV CROSS namespace required')
    if path.exists():
        _identity(path, directory=False)
    origins, functions = _origins()
    _methods(host.state, functions)
    if context.clock is not functions['trading.original_persistence_receipts.runtime_clock_sample']:
        raise ValueError('native original CROSS clock required')
    if finance_session is not None:
        from trading.native_finance_capture import _state as financial_state
        financial = financial_state(finance_session)
        if financial['host'] is not host or canonical(financial['scope']) != canonical(scope):
            raise ValueError('CROSS state and finance sessions differ')
    if len(_SESSIONS) >= 128:
        raise ValueError('original CROSS state session capacity')
    session = OriginalCrossStateSession(_SEAL)
    value = dict(host=host, state=host.state, state_lock=host.state._lock,
        exchange=host.ex, context=context, root=root, path=path,
        root_identity=root_identity, parent_identity=_identity(path.parent, directory=True),
        origins=origins, finance_session=finance_session, event_callback=event_callback,
        pid=os.getpid(), thread=threading.get_ident(), events=[], observations=[],
        failures=0, failure_diagnostics=[], overflow=False, bytes=0, closed=False,
        fragment_submits={}, fragment_history={})
    _host(value)
    _SESSIONS[session] = value
    token = _ACTIVE.set(session)
    try:
        yield session
    finally:
        value['closed'] = True
        value['fragment_submits'].clear()
        value['fragment_history'].clear()
        _ACTIVE.reset(token)


def _caller(host, stage):
    """Bind the real loaded caller and copy its transient margin result."""
    from trading.native_training_qualification import _origin
    module_name, qualname = _ROLES[stage]
    frame = inspect.currentframe()
    try:
        while frame is not None:
            if (frame.f_globals.get('__name__') == module_name
                    and frame.f_code.co_qualname == qualname and frame.f_locals.get('self') is host):
                function, manifest = _origin(module_name, qualname)
                if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
                    return None, None
                margin = frame.f_locals.get('_margin_verified') if stage == 'entry_promotion' else None
                return manifest.sha256, margin if type(margin) is bool else None
            frame = frame.f_back
        return None, None
    finally:
        del frame


def _basis(row):
    if row is None:
        return None
    return dict(entry_id=row.get('entry_id'), contracts=row.get('amount'),
        original_contracts=row.get('original_amount'), contract_size=row.get('contract_size'),
        leverage=row.get('leverage'), margin=row.get('invested_usdt'),
        entry_price=row.get('buy'), entry_time=row.get('buy_time'),
        position_type=row.get('position_type'), provisional=row.get('provisional'),
        entry_price_unverified=row.get('entry_price_unverified'))


def _fields_match(row, fields, entry):
    return (type(row) is dict and row.get('entry_id') == entry
        and all(key in row and canonical(row[key]) == canonical(value)
                for key, value in fields.items()))


def _effect_fields_match(row, effective, entry, before, requested):
    if not _fields_match(row, effective, entry):
        return False
    # A removed requested key is preserved by the native policy. Require its
    # observed value as well, so a concurrent reduction/time/basis change cannot
    # be presented as if the observed row were the native merge's actual input.
    return (before is None or all(key in row and canonical(row[key]) == canonical(before[key])
        for key in requested if key not in effective and key in before))


def _target(stage):
    return ('promote_position_generation' if stage in _PROMOTIONS else
        'remove_with_restore_fields' if stage in ('terminal_remove', 'offline_terminal_remove') else 'update_many_if_current')


def _full_fragment_basis_unchanged(stage, before, after):
    if stage != 'full_exit_fragment':
        return True
    if type(before) is not dict or type(after) is not dict:
        return False
    # Full-exit fragments accumulate coverage, not a partial-TP state debit.
    # The original full quantity and margin remain until terminal accounting.
    return all(key in before and key in after and canonical(before[key]) == canonical(after[key])
        for key in ('entry_id', 'amount', 'original_amount', 'contract_size',
            'invested_usdt', 'buy', 'buy_time', 'leverage', 'position_type'))


def record_original_cross_fragment_submit(native_function, args, options, result):
    session = _ACTIVE.get()
    if session is None or type(result) is not dict:
        return
    value = _state(session)
    host = value['host']
    if value['closed'] or host.simulation:
        return
    from types import SimpleNamespace
    from trading.native_training_qualification import _origin
    from trading.original_cross_runtime_capture import _private_callee_source, _private_existing_receiver
    leaf = inspect.currentframe().f_back
    try:
        creator = leaf.f_back
        recovery = creator.f_back if creator is not None else None
        if recovery is None or recovery.f_code.co_name != '_recover_or_submit_futures_full_exit':
            return
        pins = {}
        for frame, module, role in (
            (leaf, 'trading.original_close_capture', 'invoke_native_close_leaf'),
            (creator, 'bot_utils.futures_order', 'create_order_with_retry'),
            (recovery, 'core.futures_bot_exits', '_recover_or_submit_futures_full_exit'),
        ):
            function, binding = _origin(module, role)
            if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
                return
            pins[role] = binding.sha256
        called, created, intent = leaf.f_locals, creator.f_locals, recovery.f_locals
        params = options['params']
        row = intent['ownership_live']
        cid = intent['client_order_id']
        if (called['role'] != 'exchange.create_order' or called['result'] is not result
                or called['native_function'] is not native_function or called['args'] is not args
                or called['options'] is not options or args is not created['order_args']
                or created['ex'] is not host.ex or created['order_params'] is not params
                or created['reduce_only'] is not True or created['attempts_limit'] != 1
                or intent['bot'] is not host or intent['submit_order'] is not None
                or intent['created_intent'] is not True or type(row) is not dict
                or params.get('reduceOnly') is not True or params.get('clientOrderId') != cid
                or row.get('full_exit_client_order_id') != cid
                or args != (intent['symbol_full'], 'market', intent['close_side'], intent['close_amount'])
                or row.get('full_exit_requested_amount') != args[3]):
            return
        _host(value)
        if _private_existing_receiver(SimpleNamespace(exchange=host.ex), 'exchange.create_order', native_function) is None:
            return
        sdk = _private_callee_source(native_function, 'create_order', host.ex)
        if sdk is None:
            return
        from bot_utils.futures_order import _explicit_order_ids, _order_request_conflicts
        order_ids = _explicit_order_ids(result)
        if len(order_ids) != 1 or _order_request_conflicts(result, args[0], args[2],
                created['order_position_side'], created['exchange_id'], expected_reduce_only=True,
                expected_client_id=cid, expected_amount=args[3]):
            return
        oid, = order_ids
        entry = row.get('entry_id')
        if not all(type(key) is str and 0 < len(key) <= 160 for key in (oid, cid, entry)):
            return
        submits = value['fragment_submits']
        key = (entry, cid)
        if key in submits:
            submits[key] = None
        elif len(submits) < _MAX_EVENTS:
            submits[key] = dict(order_id=oid, client_order_id=cid, requested_contracts=args[3],
                side=args[2], sdk_source_sha256=sdk, original_source_sha256s=pins)
    finally:
        del leaf


def record_original_cross_fragment_history(role, native_function, args, options, result):
    session = _ACTIVE.get()
    if session is None or type(result) is not list or type(options) is not dict:
        return
    value = _state(session)
    host = value['host']
    limit = options.get('limit')
    if value['closed'] or host.simulation or type(limit) is not int or not 0 < len(result) <= limit <= 100:
        return
    from types import CodeType, SimpleNamespace
    from bot_utils.futures_order import _explicit_client_order_ids, _explicit_order_ids, _order_request_conflicts
    from trading.native_training_qualification import _origin
    from trading.original_cross_runtime_capture import _private_callee_source, _private_existing_receiver, _private_graph_charge
    leaf = inspect.currentframe().f_back
    try:
        fetch = leaf.f_back
        lookup = fetch
        for _ in range(8):
            if lookup is None or lookup.f_code.co_name == '_find_order_by_client_id':
                break
            lookup = lookup.f_back
        recovery = None if lookup is None else lookup.f_back
        if recovery is None or recovery.f_code.co_name != '_recover_or_submit_futures_full_exit':
            return
        pins = {}
        for frame, module, name in (
            (leaf, 'trading.original_close_capture', 'invoke_native_close_leaf'),
            (lookup, 'bot_utils.futures_order', '_find_order_by_client_id'),
            (recovery, 'core.futures_bot_exits', '_recover_or_submit_futures_full_exit'),
        ):
            function, binding = _origin(module, name)
            if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
                return
            pins[name] = binding.sha256
        fetch_codes = [code for code in lookup.f_code.co_consts if type(code) is CodeType and code.co_name == '_fetch_history']
        if len(fetch_codes) != 1 or fetch.f_code is not fetch_codes[0] or fetch.f_globals is not lookup.f_globals:
            return
        called, fetched, query, intent = leaf.f_locals, fetch.f_locals, lookup.f_locals, recovery.f_locals
        cid = intent['client_order_id']
        row = intent['row']
        if (called['role'] != role or called['result'] is not result or called['native_function'] is not native_function
                or called['args'] is not args or called['options'] is not options
                or fetched['method'] is not native_function or fetched['role'] != role
                or intent['bot'] is not host or intent['created_intent'] is not False or query['ex'] is not host.ex
                or query['cid'] != cid or row.get('full_exit_client_order_id') != cid
                or query['expected_reduce_only'] is not True or query['expected_amount'] != intent['close_amount']
                or args != (intent['symbol_full'],) or query['symbol_full'] != args[0]
                or limit != query['history_limit']):
            return
        matching = [order for order in result if type(order) is dict and cid in _explicit_client_order_ids(order)]
        if len(matching) != 1:
            return
        order, = matching
        ids = _explicit_order_ids(order)
        if len(ids) != 1 or _order_request_conflicts(order, args[0], query['expected_side'],
                query['expected_position_side'], query['exchange_id'], expected_reduce_only=True,
                expected_client_id=cid, expected_amount=query['expected_amount']):
            return
        _host(value)
        if _private_existing_receiver(SimpleNamespace(exchange=host.ex), role, native_function) is None:
            return
        sdk = _private_callee_source(native_function, role.rsplit('.', 1)[-1], host.ex)
        oid, = ids
        entry = row.get('entry_id')
        if sdk is None or not all(type(key) is str and 0 < len(key) <= 160 for key in (oid, cid, entry)):
            return
        # Retain just the matching object until its original consumer uses it.
        # Drop duplicate evidence for the same generation and intent.
        history = value['fragment_history']
        key = (entry, cid)
        if key in history:
            history[key] = None
        elif len(history) < 8 and _private_graph_charge(order) is not None:
            history[key] = (order, dict(role=role, response_rows=len(result), request_limit=limit,
                order_id=oid, client_order_id=cid, filled_contracts=order.get('filled'),
                requested_contracts=query['expected_amount'], status=order.get('status'),
                sdk_source_sha256=sdk, original_source_sha256s=pins),
                (args[0], query['expected_side'], query['expected_position_side'], query['exchange_id']))
    finally:
        del leaf


def _terminal_fragment_source(host, symbol, updates, expected, history):
    if (host.simulation or type(expected) is not dict or type(updates) is not dict
            or not expected.get('full_exit_client_order_id')
            or 'full_exit_client_order_id' not in updates or updates['full_exit_client_order_id'] is not None):
        return None
    from trading.native_training_qualification import _origin
    frame = inspect.currentframe().f_back
    try:
        while frame is not None and frame.f_code.co_qualname != 'FuturesExitsMixin._persist_close_fragment':
            frame = frame.f_back
        if frame is None or frame.f_back is None or frame.f_back.f_back is None:
            return None
        writer, cover, caller = frame, frame.f_back, frame.f_back.f_back
        frames = ((writer, 'core.futures_bot_exits', 'FuturesExitsMixin._persist_close_fragment'),
            (cover, 'core.futures_bot_exits', '_verify_full_exit_coverage'),
            (caller, 'core.cross_bot', 'CrossBot._close_leg_inner'))
        if any(actual.f_code.co_qualname != name for actual, _, name in frames):
            return None
        source_pins = {}
        for actual, module, name in frames:
            fn, binding = _origin(module, name)
            if actual.f_code is not fn.__code__ or actual.f_globals is not fn.__globals__:
                return None
            source_pins[module + '.' + name] = binding.sha256
        call, check, close = writer.f_locals, cover.f_locals, caller.f_locals
        order = check['order']
        if (call['self'] is not host or check['bot'] is not host or close['self'] is not host
                or call['fields'] is not updates or check['fields'] is not updates
                or call['expected_row'] is not expected or check['row'] is not expected or close['d'] is not expected
                or call['sym'] != symbol or check['sym'] != symbol or close['base'] != symbol
                or type(order) is not dict or close['order'] is not order
                or check['order_terminal'] is not True or close['full_exit_order_terminal'] is not True
                or check['close_amount'] != close['close_amount']):
            return None
        terminal = dict(order_id=order.get('id') or order.get('orderId'), client_order_id=order.get('clientOrderId'),
            status=order.get('status'), filled_contracts=check['filled'], requested_contracts=check['close_amount'],
            original_source_sha256s=source_pins)
        observed = history.pop((expected.get('entry_id'), terminal['client_order_id']), None)
        if observed is None or observed[0] is not order:
            return terminal, None
        from bot_utils.futures_order import _explicit_order_ids, _order_request_conflicts
        if (_explicit_order_ids(order) != {observed[1]['order_id']}
                or _order_request_conflicts(order, *observed[2], expected_reduce_only=True,
                    expected_client_id=observed[1]['client_order_id'], expected_amount=observed[1]['requested_contracts'])):
            return terminal, None
        return terminal, observed[1]
    finally:
        del frame


def _validate_terminal_fragment_source(value, source):
    from trading.native_finance_receipt_contract import _shape, _hex, _text
    from trading.original_cross_receipt_contract import _numeric
    _shape(source, ('order_id', 'client_order_id', 'status', 'filled_contracts', 'requested_contracts',
        'original_source_sha256s'))
    for key in ('order_id', 'client_order_id', 'status'):
        _text(source[key])
    if source['status'].lower() not in ('closed', 'filled', 'canceled', 'cancelled', 'expired', 'rejected'):
        raise ValueError('explicit original CROSS terminal order status required')
    manifests = source['original_source_sha256s']
    writer = 'core.futures_bot_exits.FuturesExitsMixin._persist_close_fragment'
    _shape(manifests, (writer, 'core.futures_bot_exits._verify_full_exit_coverage', 'core.cross_bot.CrossBot._close_leg_inner'))
    for pin in manifests.values():
        _hex(pin)
    before, after, updates = value['before'], value['after'], value['updates']
    if (value['stage'] != 'full_exit_fragment' or value['state'] != 'RECORDED' or value['scope']['mode'] != 'LIVE'
            or manifests[writer] != value['caller_manifest_sha256'] or type(before) is not dict or type(after) is not dict
            or before.get('full_exit_client_order_id') != source['client_order_id']
            or after.get('full_exit_client_order_id') is not None
            or 'full_exit_client_order_id' not in updates or updates['full_exit_client_order_id'] is not None
            or after.get('pending_close_order_id') != source['order_id']):
        raise ValueError('original CROSS terminal fragment identity differs')
    base = before.get('full_exit_base_filled_amount')
    filled, requested = source['filled_contracts'], source['requested_contracts']
    total = after.get('pending_close_filled_amount')
    amount = before.get('amount')
    intent_amount = before.get('full_exit_requested_amount')
    for number in (base, filled, requested, total, amount, intent_amount):
        _numeric(number, nullable=False)
    tolerance = max(1e-12, amount * 1e-9)
    if (not (base < total and 0 < filled and 0 < amount) or requested != intent_amount
            or requested <= 0 or filled > requested + tolerance
            or total > amount + tolerance or total != base + filled):
        raise ValueError('original CROSS terminal fragment quantities differ')


def _validate_fragment_submit_source(value, submit):
    from trading.native_finance_receipt_contract import _shape, _hex
    terminal = value.get('terminal_fragment_source')
    if terminal is None:
        raise ValueError('original CROSS terminal consumer required for submit source')
    _shape(submit, ('order_id', 'client_order_id', 'requested_contracts', 'side',
        'sdk_source_sha256', 'original_source_sha256s'))
    if (any(canonical(submit[key]) != canonical(terminal[key])
            for key in ('order_id', 'client_order_id', 'requested_contracts'))
            or submit['side'] != ('sell' if value['direction'] == 'LONG' else 'buy')):
        raise ValueError('original CROSS submit does not match terminal intent')
    pins = submit['original_source_sha256s']
    _shape(pins, ('invoke_native_close_leaf', 'create_order_with_retry', '_recover_or_submit_futures_full_exit'))
    for pin in (*pins.values(), submit['sdk_source_sha256']):
        _hex(pin)


def _validate_fragment_history_source(value, history):
    from trading.native_finance_receipt_contract import _shape, _hex
    terminal = value.get('terminal_fragment_source')
    if terminal is None or 'fragment_submit_source' in value:
        raise ValueError('original CROSS recovery history requires a distinct terminal consumer')
    operands = ('order_id', 'client_order_id', 'status', 'filled_contracts', 'requested_contracts')
    _shape(history, (*operands, 'role', 'response_rows', 'request_limit', 'sdk_source_sha256', 'original_source_sha256s'))
    if (history['role'] not in ('exchange.fetch_orders', 'exchange.fetch_closed_orders', 'exchange.fetch_canceled_orders')
            or type(history['response_rows']) is not int or type(history['request_limit']) is not int
            or not 0 < history['response_rows'] <= history['request_limit'] <= 100
            or any(canonical(history[key]) != canonical(terminal[key]) for key in operands)):
        raise ValueError('original CROSS history result differs from terminal consumer')
    pins = history['original_source_sha256s']
    _shape(pins, ('invoke_native_close_leaf', '_find_order_by_client_id', '_recover_or_submit_futures_full_exit'))
    for pin in (*pins.values(), history['sdk_source_sha256']):
        _hex(pin)


def _opening_matches_guard(row, guard):
    return (type(row) is dict and row.get('buy_time') == guard['buy_time']
            and ('position_type' not in guard or row.get('position_type') == guard['position_type']))


def _removal_records(records, symbol, entry_id, guard):
    removal = dict(marker_record_ids=[], absence_record_ids=[], restoration_record_ids=[])
    for record in records:
        snapshot = record['facts']['snapshot']
        row = snapshot.get(symbol)
        if symbol not in snapshot:
            removal['absence_record_ids'].append(record['record_id'])
        elif (type(row) is dict and row.get('entry_id') == entry_id
                and (guard is None or _opening_matches_guard(row, guard))):
            if removal['absence_record_ids']:
                removal['restoration_record_ids'].append(record['record_id'])
            elif row.get('claim_release_pending') is True:
                removal['marker_record_ids'].append(record['record_id'])
    return removal


def validate_original_cross_state_observation(value):
    """Validate bounded data only; never reconstruct an opaque observation."""
    from trading.native_finance_receipt_contract import _shape, _scope, _hex, _text, _clock
    keys = ('kind', 'schema_version', 'observation_id', 'target_service', 'stage', 'state',
        'symbol', 'entry_id', 'direction', 'scope', 'operation_id', 'invocation_id',
        'declared_generation', 'writer_id', 'revision_before', 'revision_after', 'before', 'after',
        'updates', 'effective_updates', 'finalization_policy', 'expected_row', 'call_kwargs', 'effect_outcome', 'removal', 'state_records',
        'queue_health', 'loaded_origin_sha256s', 'caller_manifest_sha256', 'original_caller_verified',
        'result', 'error_type', 'monotonic_before_ns', 'monotonic_after_ns', 'capture_before',
        'capture_after', 'verification_flags', 'position_basis_before', 'position_basis_after',
        'margin_verified', 'margin_verification_source')
    if type(value) is dict:
        keys += tuple(key for key in ('terminal_fragment_source', 'fragment_submit_source',
            'fragment_history_source') if key in value)
    _shape(value, keys)
    if (value['kind'] != 'original_cross_state_write_observation_v1'
            or type(value['schema_version']) is not int or value['schema_version'] != 1):
        raise ValueError('closed original CROSS state observation required')
    _scope(value['scope'])
    stage = value['stage']
    if (value['scope']['bot'] != 'CROSS' or value['scope']['market_type'] != 'swap'
            or stage not in _ROLES and stage not in _LEGACY_STAGE_ROLES):
        raise ValueError('original CROSS state domain differs')
    target = _target(stage)
    if value['target_service'] != target or value['state'] not in ('RECORDED', 'UNCONFIRMED'):
        raise ValueError('original CROSS state target/status differs')
    if value['direction'] not in ('LONG', 'SHORT', None):
        raise ValueError('original CROSS direction differs')
    if 'terminal_fragment_source' in value:
        _validate_terminal_fragment_source(value, value['terminal_fragment_source'])
    if 'fragment_submit_source' in value:
        _validate_fragment_submit_source(value, value['fragment_submit_source'])
    if 'fragment_history_source' in value:
        _validate_fragment_history_source(value, value['fragment_history_source'])
    for key in ('symbol', 'operation_id', 'invocation_id'):
        _text(value[key])
    for key in ('entry_id', 'declared_generation', 'writer_id', 'error_type'):
        if value[key] is not None:
            _text(value[key])
    for key in ('before', 'after', 'expected_row'):
        if value[key] is not None and type(value[key]) is not dict:
            raise ValueError('original CROSS row required')
    if (canonical(value['position_basis_before']) != canonical(_basis(value['before']))
            or canonical(value['position_basis_after']) != canonical(_basis(value['after']))):
        raise ValueError('original CROSS contracts/margin basis differs')
    if (type(value['updates']) is not dict or type(value['effective_updates']) is not dict
            or type(value['call_kwargs']) is not dict):
        raise ValueError('original CROSS state operands required')
    if type(value['loaded_origin_sha256s']) is not dict:
        raise ValueError('closed original state writer origins required')
    retained_cid = (value['updates'].get('full_exit_client_order_id')
        if stage == 'full_exit_fragment' else None)
    if stage in _PROMOTIONS:
        kw = value['call_kwargs']
        _shape(kw, ('create_fields', 'finalize_entry', 'create_if_absent'))
        if (kw['create_fields'] is not None and type(kw['create_fields']) is not dict
                or type(kw['finalize_entry']) is not bool or type(kw['create_if_absent']) is not bool):
            raise ValueError('original CROSS promotion operands differ')
    elif value['call_kwargs'] or retained_cid is not None:
        expected = value['expected_row']
        guards = {'expected_fields': {'buy_time': expected.get('buy_time')}} if type(expected) is dict else {}
        observed_fields = value['call_kwargs'].get('expected_fields')
        if type(observed_fields) is dict and 'position_type' in observed_fields:
            side = expected.get('position_type') if type(expected) is dict else None
            if (stage not in ('terminal_wal', 'terminal_recovery_wal', 'cleanup_pending', 'terminal_remove',
                              'offline_terminal_wal', 'offline_cleanup_pending', 'offline_terminal_remove')
                    or side not in ('LONG', 'SHORT') or side != value['direction']):
                raise ValueError('invalid original CROSS opening side')
            guards['expected_fields']['position_type'] = side
        if retained_cid is not None:
            from bot_utils.order_utils import order_id_text_or_none

            cid = order_id_text_or_none(retained_cid)
            if (value['scope']['mode'] != 'LIVE' or cid is None or not cid.isascii() or len(cid) > 32
                    or value['updates'].get('verified_flat_pending_accounting') is not True
                    or type(expected) is not dict
                    or canonical(expected.get('full_exit_client_order_id')) != canonical(retained_cid)):
                raise ValueError('original CROSS flat CID retention operands differ')
            guards['expected_fields']['full_exit_client_order_id'] = retained_cid
        if stage == 'full_exit_fragment' and 'cross_disaster_close_chain_v1' in value['updates']:
            if value['scope']['mode'] != 'LIVE':
                raise ValueError('original CROSS disaster-close chain requires LIVE')
            guards['require_unchanged_row'] = True
        if stage == 'offline_terminal_wal' and type(expected) is dict:
            from trading.cross_close_evidence import disaster_close_replay_fields

            guards['expected_fields'].update(disaster_close_replay_fields(expected))
        if 'expected_book_sha256' in value['call_kwargs']:
            if (stage != 'terminal_wal' or value['scope']['mode'] != 'SIM'
                    or value['updates'].get('accounting_pending_reason') not in (
                        'Cross neutrality', 'Cross neutrality-guard',
                    )):
                raise ValueError('original CROSS book guard requires a SIM neutrality close')
            guards['expected_book_sha256'] = value['call_kwargs']['expected_book_sha256']
            _hex(guards['expected_book_sha256'], 64)
        guard_matches = (value['call_kwargs'] == guards if retained_cid is None
            else canonical(value['call_kwargs']) == canonical(guards))
        if (stage not in ('terminal_wal', 'terminal_recovery_wal', 'cleanup_pending', 'terminal_remove',
                'full_exit_fragment', 'offline_terminal_wal', 'offline_cleanup_pending', 'offline_terminal_remove')
                or type(expected) is not dict
                or not guard_matches):
            raise ValueError('unexpected original CROSS state keywords')
        if stage in ('full_exit_fragment', 'offline_terminal_wal', 'offline_cleanup_pending', 'offline_terminal_remove') and (
                expected.get('entry_id') != value['entry_id']
                or type(expected.get('buy_time')) is not str or not expected['buy_time']):
            raise ValueError('original CROSS guard lacks its expected opening')
    finalized = (stage in _PROMOTIONS and value['call_kwargs']['finalize_entry'] is True
        and type(value['before']) is dict)
    policy = value['finalization_policy']
    if finalized:
        _shape(policy, ('module', 'qualname', 'loaded_manifest_sha256', 'observed_before_row_sha256',
            'basis', 'requested_fields_sha256', 'effective_fields_sha256'))
        if (policy['module'] != 'bot_utils.trade_state' or policy['qualname'] != '_merge_final_entry_fields'
                or policy['basis'] != 'observed_before_row_not_native_merge_input_v1'
                or policy['loaded_manifest_sha256'] != value['loaded_origin_sha256s'].get(
                    'bot_utils.trade_state._merge_final_entry_fields')
                or policy['observed_before_row_sha256'] != digest(value['before'])
                or policy['requested_fields_sha256'] != digest(value['updates'])
                or policy['effective_fields_sha256'] != digest(value['effective_updates'])):
            raise ValueError('original CROSS finalization observation binding differs')
        for key in ('loaded_manifest_sha256', 'observed_before_row_sha256',
                'requested_fields_sha256', 'effective_fields_sha256'):
            _hex(policy[key])
    elif policy is not None or canonical(value['effective_updates']) != canonical(value['updates']):
        raise ValueError('ordinary CROSS write cannot claim finalization policy')
    if value['margin_verified'] is not None and type(value['margin_verified']) is not bool:
        raise ValueError('original CROSS margin verification must be boolean or unknown')
    source = value['margin_verification_source']
    if ((value['margin_verified'] is None) != (source is None)
            or source is not None and (stage != 'entry_promotion'
                or source != 'original_open_leg_local_v1' or not value['original_caller_verified'])):
        raise ValueError('original CROSS margin verification origin differs')
    for key in ('revision_before', 'revision_after', 'monotonic_before_ns', 'monotonic_after_ns'):
        if type(value[key]) is not int or value[key] < 0:
            raise ValueError('invalid original CROSS revision/time')
    if (value['revision_after'] < value['revision_before']
            or value['monotonic_after_ns'] < value['monotonic_before_ns']):
        raise ValueError('reversed original CROSS state interval')
    _clock(value['capture_before']); _clock(value['capture_after'])
    if canonical(value['verification_flags']) != canonical(_FLAGS):
        raise ValueError('original CROSS data cannot grant financial authority')
    if type(value['original_caller_verified']) is not bool or type(value['result']) not in (bool, type(None)):
        raise ValueError('invalid original CROSS state flags')
    if value['caller_manifest_sha256'] is not None:
        _hex(value['caller_manifest_sha256'])
    if value['original_caller_verified'] != (value['caller_manifest_sha256'] is not None):
        raise ValueError('original CROSS caller binding differs')
    origins = value['loaded_origin_sha256s']
    previous_keys = {m + '.' + n for m, n in (*_WRITER_ROLES, *_FINALIZATION_ROLES)}
    current_keys = previous_keys | {m + '.' + n for m, n in _RECOVERY_WRITER_ROLES}
    if type(origins) is not dict or set(origins) not in (previous_keys, current_keys):
        raise ValueError('closed original state writer origins required')
    if stage.startswith('offline_') or stage == 'full_exit_fragment':
        if set(origins) != current_keys:
            raise ValueError('current original CROSS fragment/recovery writer profile required')
    for fingerprint in origins.values():
        _hex(fingerprint)
    records = value['state_records']
    if type(records) is not list or len(records) > 32:
        raise ValueError('original CROSS state record capacity')
    ids, last = set(), value['revision_before']
    for record in records:
        if type(record) is not dict or record.get('kind') != 'state_file_write_ack':
            raise ValueError('original CROSS state ACK required')
        facts = record.get('facts'); identity = record.get('record_id'); _text(identity)
        if (identity in ids or type(facts) is not dict or type(facts.get('snapshot')) is not dict
                or type(facts.get('revision')) is not int or not last < facts['revision'] <= value['revision_after']
                or facts.get('snapshot_sha256') != digest(facts['snapshot'])
                or record.get('writer_id') != value['writer_id']
                or canonical(record.get('scope')) != canonical(value['scope'])
                or record.get('operation_id') != value['operation_id']
                or record.get('invocation_id') != value['invocation_id']):
            raise ValueError('original CROSS state ACK binding differs')
        ids.add(identity); last = facts['revision']
    removal = value['removal']
    _shape(removal, ('marker_record_ids', 'absence_record_ids', 'restoration_record_ids'))
    for refs in removal.values():
        if type(refs) is not list or len(set(refs)) != len(refs) or any(type(v) is not str or v not in ids for v in refs):
            raise ValueError('original CROSS removal references differ')
    health = value['queue_health']
    _shape(health, ('accepted', 'dropped', 'queued_bytes', 'queued', 'closed'))
    if type(health['closed']) is not bool or any(type(health[k]) is not int or health[k] < 0 for k in ('accepted', 'dropped', 'queued_bytes', 'queued')):
        raise ValueError('original CROSS queue health differs')
    effects = ({'removed', 'restored', 'pending_release', 'no_proven_removal'} if target == 'remove_with_restore_fields'
        else {'promoted', 'no_proven_promotion'} if target == 'promote_position_generation'
        else {'updated', 'no_proven_update'})
    if value['effect_outcome'] not in effects:
        raise ValueError('original CROSS effect differs')
    if value['state'] == 'RECORDED':
        if not _full_fragment_basis_unchanged(stage, value['before'], value['after']):
            raise ValueError('original CROSS full-exit fragment changed its full entry basis')
        _hex(value['observation_id'], 32)
        if (value['result'] is not True or value['error_type'] is not None or not records
                or health['dropped'] != 0 or value['entry_id'] is None or value['direction'] is None
                or value['original_caller_verified'] is not True):
            raise ValueError('incomplete original CROSS state observation')
        if (value['declared_generation'] not in (None, value['entry_id'])
                or value['writer_id'] is None or value['revision_after'] <= value['revision_before']
                or value['effect_outcome'] not in ('promoted', 'updated', 'removed')):
            raise ValueError('original CROSS generation/effect differs')
        before = value['before']
        if not (type(before) is dict and before.get('entry_id') == value['entry_id']
                or stage in _PROMOTIONS and before is None):
            raise ValueError('original CROSS write replaced its entry generation')
        if stage not in _PROMOTIONS and before.get('position_type') != value['direction']:
            raise ValueError('original CROSS opening direction differs')
        guard = value['call_kwargs'].get('expected_fields')
        book_hash = value['call_kwargs'].get('expected_book_sha256')
        if book_hash is not None:
            records = [record for record in records if digest({
                **record['facts']['snapshot'], value['symbol']: before,
            }) == book_hash]
        if guard is not None:
            if value['expected_row'].get('entry_id') != value['entry_id']:
                raise ValueError('original CROSS expected opening identity differs')
            if not _opening_matches_guard(before, guard) or (target != 'remove_with_restore_fields'
                    and not _opening_matches_guard(value['after'], guard)):
                raise ValueError('original CROSS cleanup ACK has a different opening time or side')
            if target != 'remove_with_restore_fields':
                records = [record for record in records
                    if _opening_matches_guard(record['facts']['snapshot'].get(value['symbol']), guard)]
            elif stage == 'offline_terminal_remove' or 'position_type' in guard:
                for record in records:
                    snapshot = record['facts']['snapshot']
                    record_id = record['record_id']
                    if record_id in removal['absence_record_ids'] and value['symbol'] in snapshot:
                        raise ValueError('original CROSS offline absence ACK still contains the position')
                    if record_id in removal['marker_record_ids']:
                        row = snapshot.get(value['symbol'])
                        if (not _opening_matches_guard(row, guard) or row.get('entry_id') != value['entry_id']
                                or row.get('claim_release_pending') is not True):
                            raise ValueError('original CROSS offline marker ACK differs')
        if target == 'remove_with_restore_fields' and (value['after'] is not None
                or not removal['absence_record_ids'] or removal['restoration_record_ids']):
            raise ValueError('original CROSS removal lacks non-restored absence')
        if target != 'remove_with_restore_fields' and (
                not _effect_fields_match(value['after'], value['effective_updates'], value['entry_id'],
                    value['before'], value['updates'])
                or not any(_effect_fields_match(r['facts']['snapshot'].get(value['symbol']),
                    value['effective_updates'], value['entry_id'], value['before'], value['updates']) for r in records)):
            raise ValueError('original CROSS ACK does not cover the written operands')
    elif value['observation_id'] is not None:
        raise ValueError('unconfirmed CROSS state cannot carry observation identity')
    if target == 'remove_with_restore_fields':
        expected_removal = _removal_records(
            value['state_records'], value['symbol'], value['entry_id'], value['call_kwargs'].get('expected_fields'),
        )
        if removal != expected_removal:
            raise ValueError('original CROSS removal ACK sequence differs')
    elif any(removal.values()):
        raise ValueError('original CROSS update cannot carry removal ACKs')
    return _plain(value)


def _invoke(host, stage, function, state, symbol, updates, expected_row, *, target_service,
        call_kwargs, margin_verified=None, recovery_role=None):
    def call():
        if target_service == 'remove_with_restore_fields':
            return function(state, symbol, updates, expected_row=expected_row, **call_kwargs)
        args = (state, symbol, updates, expected_row)
        if recovery_role is not None:
            if recovery_role != 'service.update_many_if_current':
                raise ValueError('closed original CROSS recovery writer role required')
            from trading.original_recovery_capture import observe_native_recovery_call
            return observe_native_recovery_call(recovery_role, function, args, call_kwargs)
        return function(*args, **call_kwargs)
    session = _ACTIVE.get()
    if session is None:
        return call(), None
    try:
        value = _state(session)
    except Exception:
        return call(), None
    if value['host'] is not host or value['closed']:
        return call(), None
    prepared = None; result = None; primary = None; observation = None
    try:
        if stage not in _ROLES or _target(stage) != target_service or state is not value['state']:
            raise ValueError('original CROSS state stage/target differs')
        _host(value); origins, functions = _origins(); _methods(state, functions)
        if origins != value['origins'] or function is not functions['bot_utils.trade_state.' + target_service]:
            raise ValueError('original CROSS state target changed')
        before, revision, _, _ = _readonly_row(value, symbol)
        expected, fields, kwargs = _plain(expected_row), _plain(updates), _plain(call_kwargs)
        effective, finalization = fields, None
        if stage in _PROMOTIONS and kwargs['finalize_entry'] is True and type(before) is dict:
            merge = functions['bot_utils.trade_state._merge_final_entry_fields']
            effective = _plain(merge(_plain(before), _plain(fields)))
            finalization = dict(module='bot_utils.trade_state', qualname='_merge_final_entry_fields',
                loaded_manifest_sha256=origins['bot_utils.trade_state._merge_final_entry_fields'],
                observed_before_row_sha256=digest(before),
                basis='observed_before_row_not_native_merge_input_v1',
                requested_fields_sha256=digest(fields), effective_fields_sha256=digest(effective))
        entry = expected.get('entry_id') if type(expected) is dict else None
        direction = fields.get('position_type') if stage in _PROMOTIONS else (before or {}).get('position_type')
        caller, measured_margin = _caller(host, stage)
        terminal_source = None
        history_source = None
        if stage == 'full_exit_fragment' and caller is not None:
            try:
                sources = _terminal_fragment_source(host, symbol, updates, expected_row, value['fragment_history'])
                if sources is not None:
                    terminal_source, history_source = sources
            except Exception as error:
                _failure(value, 'terminal_fragment_prepare', error)
        if margin_verified is not None and (type(margin_verified) is not bool or margin_verified is not measured_margin):
            raise ValueError('declared CROSS margin flag lacks original caller binding')
        context = value['context']; queue = ReceiptQueue(max_items=32, max_bytes=8 * 1024 * 1024)
        private = OperationContext(operation_id=context.operation_id, invocation_id=context.invocation_id,
            request_sha256=context.request_sha256, source_policy_sha256=context.source_policy_sha256,
            scope=dict(context.scope), generation=context.generation, sink=queue, clock=context.clock,
            producer_id=context.producer_id)
        prepared = dict(before=before, revision=revision, expected=expected, updates=fields,
            effective_updates=effective, finalization_policy=finalization,
            kwargs=kwargs, entry=entry, direction=direction, queue=queue, context=private,
            caller=caller, margin=measured_margin, terminal_fragment_source=terminal_source,
            fragment_history_source=history_source,
            start=time.monotonic_ns(), clock=_sample())
    except Exception as error:
        _failure(value, 'prepare', error)
    try:
        if prepared is None:
            return call(), None
        with original_operation(prepared['context']):
            result = call()
    except BaseException as error:
        primary = error
        raise
    finally:
        if prepared is not None:
            try:
                _host(value); origins, functions = _origins(); _methods(state, functions)
                if origins != value['origins'] or function is not functions['bot_utils.trade_state.' + target_service]:
                    raise ValueError('original CROSS writer changed during original call')
                if prepared['caller'] is not None and _caller(host, stage)[0] != prepared['caller']:
                    raise ValueError('original CROSS caller changed during original call')
                after, _, revision, writer = _readonly_row(value, symbol)
                records = []
                while True:
                    try:
                        payload = prepared['queue'].take(timeout=0)
                    except Empty:
                        break
                    try:
                        records.append(json.loads(payload))
                    finally:
                        prepared['queue'].task_done()
                health = prepared['queue'].health(); prepared['queue'].close(); entry = prepared['entry']
                linked = [r for r in records if r.get('kind') == 'state_file_write_ack'
                    and r.get('writer_id') == writer
                    and canonical(r.get('scope')) == canonical(dict(value['context'].scope))
                    and r.get('operation_id') == value['context'].operation_id
                    and r.get('invocation_id') == value['context'].invocation_id
                    and type(r.get('facts', {}).get('revision')) is int
                    and prepared['revision'] < r['facts']['revision'] <= revision
                    and r['facts'].get('snapshot_sha256') == digest(r['facts'].get('snapshot'))]
                removal = dict(marker_record_ids=[], absence_record_ids=[], restoration_record_ids=[])
                guard = prepared['kwargs'].get('expected_fields')
                if target_service == 'remove_with_restore_fields':
                    removal = _removal_records(linked, symbol, entry, guard)
                    match = after is None and bool(removal['absence_record_ids']) and not removal['restoration_record_ids']
                    effect = ('removed' if match else 'restored' if removal['restoration_record_ids'] else
                        'pending_release' if removal['marker_record_ids'] else 'no_proven_removal')
                else:
                    match = _effect_fields_match(after, prepared['effective_updates'], entry,
                        prepared['before'], prepared['updates'])
                    linked = [r for r in linked if _effect_fields_match(r['facts']['snapshot'].get(symbol),
                        prepared['effective_updates'], entry, prepared['before'], prepared['updates'])]
                    effect = ('promoted' if target_service == 'promote_position_generation' else 'updated') if match and linked else (
                        'no_proven_promotion' if target_service == 'promote_position_generation' else 'no_proven_update')
                same = (type(prepared['before']) is dict and prepared['before'].get('entry_id') == entry
                    or stage in _PROMOTIONS and prepared['before'] is None)
                if guard is not None:
                    same = same and _opening_matches_guard(prepared['before'], guard)
                    if target_service != 'remove_with_restore_fields':
                        match = match and _opening_matches_guard(after, guard)
                        linked = [r for r in linked if _opening_matches_guard(r['facts']['snapshot'][symbol], guard)]
                book_hash = prepared['kwargs'].get('expected_book_sha256')
                if book_hash is not None:
                    linked = [r for r in linked if digest({
                        **r['facts']['snapshot'], symbol: prepared['before'],
                    }) == book_hash]
                recorded = (primary is None and result is True and type(entry) is str and bool(entry)
                    and prepared['caller'] is not None and prepared['direction'] in ('LONG', 'SHORT')
                    and value['context'].generation in (None, entry)
                    and same and match and bool(linked) and health['dropped'] == 0
                    and _full_fragment_basis_unchanged(stage, prepared['before'], after))
                clock = _sample(); end = time.monotonic_ns()
                event = dict(kind='original_cross_state_write_observation_v1', schema_version=1,
                    observation_id=uuid4().hex if recorded else None, target_service=target_service,
                    stage=stage, state='RECORDED' if recorded else 'UNCONFIRMED', symbol=symbol,
                    entry_id=entry, direction=prepared['direction'], scope=dict(value['context'].scope),
                    operation_id=value['context'].operation_id, invocation_id=value['context'].invocation_id,
                    declared_generation=value['context'].generation, writer_id=writer,
                    revision_before=prepared['revision'], revision_after=revision,
                    before=prepared['before'], after=after, updates=prepared['updates'],
                    effective_updates=prepared['effective_updates'], finalization_policy=prepared['finalization_policy'],
                    expected_row=prepared['expected'], call_kwargs=prepared['kwargs'],
                    position_basis_before=_basis(prepared['before']), position_basis_after=_basis(after),
                    margin_verified=prepared['margin'],
                    margin_verification_source='original_open_leg_local_v1' if prepared['margin'] is not None else None,
                    effect_outcome=effect, removal=removal, state_records=linked, queue_health=health,
                    loaded_origin_sha256s=dict(value['origins']), caller_manifest_sha256=prepared['caller'],
                    original_caller_verified=prepared['caller'] is not None,
                    result=result if type(result) in (bool, type(None)) else None,
                    error_type=None if primary is None else type(primary).__name__,
                    monotonic_before_ns=prepared['start'], monotonic_after_ns=end,
                    capture_before=prepared['clock'], capture_after=clock, verification_flags=dict(_FLAGS))
                if recorded and prepared['terminal_fragment_source'] is not None:
                    try:
                        _validate_terminal_fragment_source(event, prepared['terminal_fragment_source'])
                    except ValueError:
                        pass
                    else:
                        event['terminal_fragment_source'] = prepared['terminal_fragment_source']
                        submit = value['fragment_submits'].pop((entry,
                            prepared['terminal_fragment_source']['client_order_id']), None)
                        if submit is not None:
                            try:
                                _validate_fragment_submit_source(event, submit)
                            except ValueError:
                                pass
                            else:
                                event['fragment_submit_source'] = submit
                        if prepared['fragment_history_source'] is not None:
                            try:
                                _validate_fragment_history_source(event, prepared['fragment_history_source'])
                            except ValueError:
                                pass
                            else:
                                event['fragment_history_source'] = prepared['fragment_history_source']
                validate_original_cross_state_observation(event)
                payload = canonical(event)
                if len(value['events']) >= _MAX_EVENTS or value['bytes'] + len(payload) > _MAX_BYTES:
                    value['overflow'] = True
                else:
                    value['events'].append(json.loads(payload)); value['bytes'] += len(payload)
                    if recorded:
                        if len(_OBSERVATIONS) >= 512:
                            value['overflow'] = True
                        else:
                            observation = OriginalCrossStateObservation(_SEAL)
                            _OBSERVATIONS[observation] = (os.getpid(), threading.get_ident(), payload)
                            value['observations'].append(observation)
                            if value['event_callback'] is not None:
                                value['event_callback'](observation)
            except BaseException as error:
                _failure(value, 'observe_return', error)
                if primary is not None:
                    try:
                        primary.add_note('CROSS state observer: ' + type(error).__name__)
                    except BaseException:
                        pass
                elif not isinstance(error, Exception):
                    raise
            finally:
                try:
                    prepared['queue'].close()
                except BaseException:
                    value['failures'] += 1
    return result, observation


def invoke_original_cross_state_update(host, stage, function, state, symbol, updates, expected_row, *,
        recovery_role=None, expected_fields=None, expected_book_sha256=None, require_unchanged_row=False):
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    if expected_book_sha256 is not None:
        guards['expected_book_sha256'] = expected_book_sha256
    if require_unchanged_row:
        guards['require_unchanged_row'] = True
    result, _ = _invoke(host, stage, function, state, symbol, updates, expected_row,
        target_service='update_many_if_current', call_kwargs=guards, recovery_role=recovery_role)
    return result


def invoke_original_cross_state_remove(host, function, state, symbol, restore_fields, *,
        expected_row=None, expected_fields=None):
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    result, _ = _invoke(host, 'terminal_remove', function, state, symbol, restore_fields, expected_row,
        target_service='remove_with_restore_fields', call_kwargs=guards)
    return result


def invoke_original_cross_state_promotion(host, function, state, symbol, updates, expected_row, *,
        create_fields=None, finalize_entry=False, create_if_absent=True, margin_verified=None, stage=None):
    stage = ('entry_promotion' if finalize_entry else 'entry_provisional') if stage is None else stage
    result, observation = _invoke(host, stage, function, state, symbol, updates, expected_row,
        target_service='promote_position_generation', call_kwargs=dict(create_fields=create_fields,
            finalize_entry=finalize_entry, create_if_absent=create_if_absent), margin_verified=margin_verified)
    if observation is not None and finalize_entry:
        try:
            from trading.native_training_qualification import _origin
            callback, _ = _origin('trading.original_cross_runtime_capture', 'record_original_cross_entry_promotion')
            callback(host, observation, result=result)
        except Exception as error:
            session = _ACTIVE.get()
            if session is not None:
                _failure(_state(session), 'runtime_promotion_callback', error)
    return result


def original_cross_state_observations(session):
    return tuple(_state(session)['observations'])


def inspect_original_cross_state_observation(observation):
    if type(observation) is not OriginalCrossStateObservation or observation not in _OBSERVATIONS:
        raise ValueError('registered original CROSS state observation required')
    pid, thread, payload = _OBSERVATIONS[observation]
    if (pid, thread) != (os.getpid(), threading.get_ident()):
        raise ValueError('foreign original CROSS state observation')
    return OriginalCrossStateFacts(payload)


def inspect_original_cross_state_capture(session):
    value = _state(session)
    return OriginalCrossStateFacts(canonical(dict(kind='original_cross_state_capture_v1', schema_version=1,
        scope=dict(value['context'].scope), closed=value['closed'], events=value['events'],
        failures=value['failures'], failure_diagnostics=value['failure_diagnostics'],
        overflow=value['overflow'], observed_bytes=value['bytes'],
        verification_flags=dict(_FLAGS))))


def invoke_original_cross_full_exit_fragment_update(host, function, state, symbol, updates, expected_row, *,
                                                    expected_fields=None, require_unchanged_row=False):
    """Original _persist_close_fragment guarded branch; no call duplication."""
    return invoke_original_cross_state_update(host, 'full_exit_fragment', function,
        state, symbol, updates, expected_row, expected_fields=expected_fields, require_unchanged_row=require_unchanged_row)


def invoke_original_cross_state_replay_update(function, state, symbol, updates, expected_row, *, expected_fields=None):
    """Only a genuine inherited offline caller can mint this CROSS WAL stage."""
    session = _ACTIVE.get()
    if session is not None and type(updates) is dict and updates.get('accounting_pending') is True:
        host = _state(session)['host']
        if _caller(host, 'offline_terminal_wal')[0] is not None:
            return invoke_original_cross_state_update(host, 'offline_terminal_wal', function,
                state, symbol, updates, expected_row, recovery_role='service.update_many_if_current',
                expected_fields=expected_fields)
    from trading.original_recovery_capture import observe_native_recovery_call
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    return observe_native_recovery_call('service.update_many_if_current', function,
        (state, symbol, updates, expected_row), guards)


def invoke_original_cross_offline_cleanup_update(host, function, state, symbol, updates, expected_row, *, expected_fields=None):
    return invoke_original_cross_state_update(host, 'offline_cleanup_pending', function,
        state, symbol, updates, expected_row, expected_fields=expected_fields)


def invoke_original_cross_offline_state_remove(host, function, state, symbol, restore_fields, *, expected_row=None,
        expected_fields=None):
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    result, observation = _invoke(host, 'offline_terminal_remove', function, state,
        symbol, restore_fields, expected_row, target_service='remove_with_restore_fields', call_kwargs=guards)
    return result


def original_cross_state_capture_active_for(state):
    """Dispatch hint only; observation minting still validates the whole chain."""
    session = _ACTIVE.get()
    if session is None:
        return False
    value = _state(session)
    return value['closed'] is False and value['state'] is state and value['host'].state is state


# External reconciliation writes are a separate subject from direct FullExit.
# Their original trade row has no private fill IDs/contracts: none are inferred.
_PARTIAL_OBSERVATIONS = WeakKeyDictionary()
_PARTIAL_ROLES = (
    ('contextlib', 'contextmanager'),
    ('core.futures_bot_reconcile', 'FuturesReconcileMixin._startup_reconciliation'),
    ('core.futures_bot_reconcile', '_record_futures_external_partial'),
    ('core.futures_bot_reconcile', '_persist_futures_external_partial_state'),
    ('core.futures_bot_reconcile', '_clear_futures_external_partial_wal'),
    ('core.futures_bot_reconcile', '_persist_offline_accounting_replay'),
    *tuple(('core.futures_bot_reconcile', name) for name in (
        '_aggregate_futures_reduce_trades', '_find_futures_external_close_price',
        '_mexc_private_trade_action', '_trade_side', '_is_close_trade_for_position')),
    *tuple(('trading.futures_reduce_fill_ledger', name) for name in (
        '_raw', '_text', '_number', '_shape', 'validate_ledger', 'original_ledger',
        'available_contracts', 'allocate_selected', 'assert_ledger_transition', 'runtime_scope', 'has_allocation')),
    ('core.futures_bot_exits', 'FuturesExitsMixin._retry_pending_partial_accounting'),
    ('core.database', 'save_trade_db'),
    *tuple(('trading.original_persistence_receipts', name) for name in (
        'prepare_state_write', 'acknowledge_state_write', 'prepare_accounting_commit',
        'acknowledge_accounting_commit', '_acknowledge', 'original_operation.__wrapped__')),
    *tuple(('trading.original_cross_state_capture', name) for name in (
        '_partial_origins', '_partial_caller', '_partial_receipt', '_partial_trade_matches',
        '_partial_wal_item', 'validate_original_cross_external_partial_observation',
        'invoke_original_cross_external_partial', 'original_cross_external_partial_observations',
        'inspect_original_cross_external_partial_observation', 'inspect_original_cross_external_partial_capture')),
)
_PARTIAL_FLAGS = dict(_FLAGS, private_fill_verified=False, paid_fee_verified=False,
    funding_verified=False, quantity_authorized=False, cash_label_qualified=False,
    finance_authorized=False, resume_authorized=False, serving_authorized=False)


class OriginalCrossExternalPartialObservation(_Token):
    """Original state/WAL/commit witness only; never a fill or money grant."""


def _partial_origins():
    from trading.native_training_qualification import _origin
    origins, functions = _origins()
    cache = {}
    for module, name in _PARTIAL_ROLES:
        if (module, name) == ('trading.original_persistence_receipts', 'original_operation.__wrapped__'):
            continue
        function, manifest = _origin(module, name, cache)
        origins[module+'.'+name] = manifest.sha256
        functions[module+'.'+name] = function
    # This one contextmanager is not one of _origin's closed reader wrappers.
    # Reuse its freshly source-bound compile snapshot, without widening that
    # global reader allowlist or treating a loaded-only digest as source proof.
    from types import CodeType, FunctionType
    from trading import original_persistence_receipts as receipts
    from trading.loaded_code_identity import freeze_function
    source_path = Path(receipts.__file__).resolve(strict=True)
    source_root = cache[source_path]
    generators = [code for code in source_root.co_consts if type(code) is CodeType
        and code.co_qualname == 'original_operation']
    wrapper = receipts.original_operation
    generator = getattr(wrapper, '__wrapped__', None)
    factory = functions['contextlib.contextmanager']
    if (type(source_root) is not CodeType or len(generators) != 1
            or original_operation is not wrapper or type(wrapper) is not FunctionType
            or type(generator) is not FunctionType or generator.__module__ != receipts.__name__
            or generator.__qualname__ != 'original_operation' or generator.__globals__ is not vars(receipts)
            or generator.__code__.co_filename != str(source_path)
            or generator.__defaults__ is not None or generator.__kwdefaults__ is not None
            or generator.__closure__ is not None or wrapper.__defaults__ is not None
            or wrapper.__kwdefaults__ is not None or wrapper.__globals__ is not factory.__globals__
            or wrapper.__code__ not in [code for code in factory.__code__.co_consts if type(code) is CodeType]
            or wrapper.__closure__ is None or len(wrapper.__closure__) != 1
            or wrapper.__closure__[0].cell_contents is not generator):
        raise ValueError('original external partial contextmanager source/wrapper changed')
    source_function = FunctionType(generators[0], vars(receipts), 'original_operation')
    frozen = freeze_function(generator)
    if frozen.manifest['code_sha256'] != freeze_function(source_function).manifest['code_sha256']:
        raise ValueError('original external partial operation body differs from original source')
    key = 'trading.original_persistence_receipts.original_operation.__wrapped__'
    origins[key], functions[key] = frozen.sha256, generator
    prefix = 'core.futures_bot_reconcile.'
    record = functions[prefix+'_record_futures_external_partial']
    if (record.__globals__['_find_futures_external_close_price'] is not functions[prefix+'_find_futures_external_close_price']
            or functions[prefix+'_find_futures_external_close_price'].__globals__['_aggregate_futures_reduce_trades']
                is not functions[prefix+'_aggregate_futures_reduce_trades']):
        raise ValueError('original partial selected-allocation dispatch changed')
    for name in ('_persist_futures_external_partial_state', '_clear_futures_external_partial_wal'):
        function = functions[prefix+name]
        if (record.__globals__[name] is not function
                or function.__globals__['_persist_offline_accounting_replay'] is not
                    functions[prefix+'_persist_offline_accounting_replay']):
            raise ValueError('original external partial writer dispatch changed')
    return origins, functions


def _partial_caller(host, symbol, expected, remaining, functions):
    """The actual reconciliation frame must supply these exact call operands."""
    function = functions['core.futures_bot_reconcile.FuturesReconcileMixin._startup_reconciliation']
    frame = inspect.currentframe()
    try:
        issuer = frame.f_back
        caller = issuer.f_back
        invoke = functions['trading.original_cross_state_capture.invoke_original_cross_external_partial']
        if (issuer.f_code is not invoke.__code__ or issuer.f_globals is not invoke.__globals__
                or caller is None or caller.f_code is not function.__code__
                or caller.f_globals is not function.__globals__):
            return False
        local = caller.f_locals
        return (local.get('self') is host and local.get('sym') == symbol
            and canonical(local.get('live_row')) == canonical(expected)
            and canonical(local.get('refetched_amt')) == canonical(remaining))
    finally:
        del frame


def _partial_receipt(record, context):
    return (type(record) is dict and record.get('operation_id') == context.operation_id
        and record.get('invocation_id') == context.invocation_id
        and record.get('request_sha256') == context.request_sha256
        and record.get('source_policy_sha256') == context.source_policy_sha256
        and record.get('producer_id') == context.producer_id
        and canonical(record.get('scope')) == canonical(dict(context.scope))
        and record.get('generation') == context.generation
        and record.get('facts_sha256') == digest(record.get('facts'))
        and type(record.get('original_ack_monotonic_ns')) is int)


def _partial_trade_matches(trade, item, scope):
    """Compare the original WAL item with the actual committed trade projection."""
    if type(trade) is not dict or type(item) is not dict:
        return False
    for key, value in item.items():
        if key == 'mode_is_sim':
            key, value = 'is_sim', int(value)
        elif key == 'bot_name' and scope['mode'] == 'SIM':
            value += ' (SIM)'
        elif key in ('is_partial', 'is_futures'):
            value = int(value)
        if key not in trade or canonical(trade[key]) != canonical(value):
            return False
    return trade.get('is_partial') == 1 and trade.get('is_futures') == 1


def _partial_wal_item(row, before, key):
    previous, pending = before.get(key, []), row.get(key, [])
    buy_time = before.get('buy_time')
    if (type(buy_time) is str and buy_time and row.get('buy_time') == buy_time
            and type(previous) is list and type(pending) is list and len(pending) == len(previous)+1
            and canonical(pending[:-1]) == canonical(previous) and type(pending[-1]) is dict
            and pending[-1].get('buy_time') == buy_time):
        return pending[-1]
    return None


def validate_original_cross_external_partial_observation(event):
    """Data validation only; no reconstruction of the opaque writer witness."""
    from trading.native_finance_receipt_contract import _shape, _scope, _hex, _text, _clock
    _shape(event, ('kind', 'schema_version', 'observation_id', 'state', 'scope',
        'operation_id', 'invocation_id', 'entry_id', 'symbol', 'remaining_contracts_operand',
        'before', 'after', 'revision_before', 'revision_after', 'writer_id', 'loaded_origin_sha256s',
        'original_caller_verified', 'state_delta_observed', 'observed_state_delta_contracts',
        'wal_state_records', 'trade_commit_records', 'trade_commit_status', 'wal_clear_observed', 'wal_clear_state_records',
        'original_return', 'error_type', 'queue_health', 'capture_before', 'capture_after',
        'private_fill_status', 'paid_fee_status', 'funding_status', 'verification_flags'))
    if (event['kind'] != 'original_cross_external_partial_writer_observation_v1'
            or type(event['schema_version']) is not int or event['schema_version'] != 1):
        raise ValueError('original external partial observation kind differs')
    _scope(event['scope'])
    if event['scope']['bot'] != 'CROSS' or event['scope']['market_type'] != 'swap':
        raise ValueError('external partial CROSS swap subject required')
    for key in ('operation_id', 'invocation_id', 'entry_id', 'symbol'):
        _text(event[key])
    for key in ('private_fill_status', 'paid_fee_status', 'funding_status'):
        if event[key] != 'UNKNOWN':
            raise ValueError('external state delta cannot qualify private fills or costs')
    _shape(event['verification_flags'], ('source_authority_verified', 'account_truth_verified',
        'entry_fill_verified', 'paid_fee_knownness_verified', 'funding_knownness_verified',
        'cash_label_qualified', 'serving_authorized', 'private_fill_verified', 'paid_fee_verified',
        'funding_verified', 'quantity_authorized', 'finance_authorized', 'resume_authorized'))
    if any(value is not False for value in event['verification_flags'].values()):
        raise ValueError('external partial observation cannot grant authority')
    _clock(event['capture_before']); _clock(event['capture_after'])
    before, after = event['before'], event['after']
    if type(before) is not dict or type(after) is not dict:
        raise ValueError('external partial before/after rows required')
    same_opening = (before.get('entry_id') == after.get('entry_id') == event['entry_id']
        and isinstance(before.get('buy_time'), str) and bool(before['buy_time'])
        and after.get('buy_time') == before['buy_time'])
    quantities = (before.get('amount'), after.get('amount'), event['remaining_contracts_operand'])
    import math
    if any(type(v) not in (int, float) or not math.isfinite(v) or v <= 0 for v in quantities):
        raise ValueError('positive original contracts required')
    for key in ('revision_before', 'revision_after'):
        if type(event[key]) is not int or event[key] < 0:
            raise ValueError('original state revision required')
    for key in ('original_caller_verified', 'state_delta_observed', 'wal_clear_observed'):
        if type(event[key]) is not bool:
            raise ValueError('original external writer boolean required')
    records = event['wal_state_records']
    commits = event['trade_commit_records']
    cleared = event['wal_clear_state_records']
    if (any(type(v) is not list for v in (records, commits, cleared))
            or len(records)+len(commits)+len(cleared) > 32 or len(commits) > 1):
        raise ValueError('bounded original partial receipts required')
    for record in records + commits + cleared:
        if (type(record) is not dict or record.get('facts_sha256') != digest(record.get('facts'))
                or record.get('operation_id') != event['operation_id']
                or record.get('invocation_id') != event['invocation_id']
                or canonical(record.get('scope')) != canonical(event['scope'])
                or record.get('generation') != event['entry_id']
                or type(record.get('original_ack_monotonic_ns')) is not int):
            raise ValueError('original partial receipt digest differs')
    ids = [r.get('record_id') for r in records + commits + cleared]
    if any(type(v) is not str or not v for v in ids) or len(set(ids)) != len(ids):
        raise ValueError('external partial receipt identities differ')
    activations = {r.get('activation_id') for r in records + commits + cleared}
    if len(activations) > 1 or any(type(v) is not str or not v for v in activations):
        raise ValueError('one original partial writer activation required')
    for record in records:
        facts = record['facts']; row = facts.get('snapshot', {}).get(event['symbol'])
        if (record.get('kind') != 'state_file_write_ack' or record.get('writer_id') != event['writer_id']
                or type(facts.get('revision')) is not int
                or not event['revision_before'] < facts['revision'] <= event['revision_after']
                or facts.get('snapshot_sha256') != digest(facts.get('snapshot'))
                or type(row) is not dict or row.get('entry_id') != event['entry_id']
                or row.get('amount') != event['remaining_contracts_operand']
                or not any(_partial_wal_item(row, before, key) is not None
                    for key in ('accounting_pending_partials', 'unpriced_external_partials'))):
            raise ValueError('external partial WAL state ACK differs')
    for record in commits:
        facts = record['facts']; trade = facts.get('trade')
        if (record.get('kind') != 'accounting_insert_commit_ack'
                or facts.get('durability') != 'sqlite_commit_ack'
                or type(facts.get('trade_id')) is not int or facts['trade_id'] <= 0
                or type(trade) is not dict or trade.get('id') != facts['trade_id']
                or facts.get('trade_sha256') != digest(trade)
                or not any(_partial_trade_matches(trade, _partial_wal_item(
                        wal['facts']['snapshot'][event['symbol']], before, 'accounting_pending_partials'), event['scope'])
                    and wal['original_ack_monotonic_ns'] <= record['original_ack_monotonic_ns']
                    for wal in records)):
            raise ValueError('external partial trade ACK lacks its preceding original WAL item')
    for record in cleared:
        facts = record['facts']
        if (not same_opening or type(event['original_return']) is not list
                or len(event['original_return']) != 2 or event['original_return'][0] is not True
                or record.get('kind') != 'state_file_write_ack' or record.get('writer_id') != event['writer_id']
                or facts.get('revision') != event['revision_after']
                or facts.get('snapshot_sha256') != digest(facts.get('snapshot'))
                or canonical(facts.get('snapshot', {}).get(event['symbol'])) != canonical(after)
                or canonical(after.get('accounting_pending_partials', [])) != canonical(before.get('accounting_pending_partials', []))
                or not any(_partial_wal_item(wal['facts']['snapshot'][event['symbol']], before, 'accounting_pending_partials') is not None
                    and wal['facts']['revision'] < facts['revision']
                    and wal['original_ack_monotonic_ns'] <= record['original_ack_monotonic_ns'] for wal in records)
                or any(commit['original_ack_monotonic_ns'] > record['original_ack_monotonic_ns'] for commit in commits)):
            raise ValueError('external partial clear lacks its original post-WAL state ACK')
    if event['wal_clear_observed'] != bool(cleared):
        raise ValueError('external partial clear status differs')
    expected_origins = {m+'.'+n for m,n in (*_WRITER_ROLES, *_FINALIZATION_ROLES,
        *_RECOVERY_WRITER_ROLES, *_PARTIAL_ROLES)}
    if type(event['loaded_origin_sha256s']) is not dict or set(event['loaded_origin_sha256s']) != expected_origins:
        raise ValueError('closed original partial writer source profile required')
    for fingerprint in event['loaded_origin_sha256s'].values():
        _hex(fingerprint)
    delta = before['amount'] - after['amount']
    observed = (event['original_caller_verified'] and same_opening
        and after['amount'] == event['remaining_contracts_operand'] and delta > 0
        and event['revision_after'] > event['revision_before'] and bool(records))
    if event['state_delta_observed'] != observed:
        raise ValueError('external partial delta observation differs')
    if (event['observed_state_delta_contracts'] != (delta if observed else None)
            or event['state'] != ('OBSERVED_STATE_DELTA' if observed else 'UNCONFIRMED')
            or event['trade_commit_status'] != ('FIRST_ACK_OBSERVED' if commits else 'UNKNOWN')):
        raise ValueError('external partial state/ACK status differs')
    if observed:
        _hex(event['observation_id'], 32)
    elif event['observation_id'] is not None:
        raise ValueError('unconfirmed partial cannot carry an observation identity')
    return _plain(event)


def invoke_original_cross_external_partial(host, function, symbol, expected_row, remaining_contracts):
    """Call the original writer once; collect only its original persistence ACKs."""
    def call():
        return function(host, symbol, expected_row, remaining_contracts)
    session = _ACTIVE.get()
    if session is None:
        return call()
    try:
        value = _state(session)
    except Exception:
        return call()
    if value['host'] is not host or value['closed']:
        return call()
    prepared = None; result = None; primary = None
    try:
        _host(value); origins, functions = _partial_origins(); _methods(host.state, functions)
        if function is not functions['core.futures_bot_reconcile._record_futures_external_partial']:
            raise ValueError('original external partial target required')
        expected = _plain(expected_row)
        if not _partial_caller(host, symbol, expected, remaining_contracts, functions):
            raise ValueError('actual original reconciliation frame/operands required')
        before, revision, _, _ = _readonly_row(value, symbol)
        if (canonical(before) != canonical(expected) or type(before.get('entry_id')) is not str
                or value['context'].generation not in (None, before['entry_id'])):
            raise ValueError('original external partial before generation changed')
        context = value['context']; queue = ReceiptQueue(max_items=32, max_bytes=8 * 1024 * 1024)
        private = OperationContext(operation_id=context.operation_id, invocation_id=context.invocation_id,
            request_sha256=context.request_sha256, source_policy_sha256=context.source_policy_sha256,
            scope=dict(context.scope), generation=before['entry_id'], sink=queue, clock=context.clock,
            producer_id=context.producer_id)
        anchors = {}
        for name in ('_partial_origins', 'validate_original_cross_external_partial_observation'):
            native = functions['trading.original_cross_state_capture.'+name]
            if (native.__globals__.get(name) is not native
                    or native.__defaults__ is not None or native.__kwdefaults__ is not None
                    or native.__closure__ is not None):
                raise ValueError('closed original partial POST anchor metadata required')
            anchors[name] = (native.__code__, native.__globals__, native.__defaults__,
                native.__kwdefaults__, native.__closure__)
        prepared = dict(before=before, revision=revision, context=private, queue=queue,
            origins=origins, functions=functions, anchors=anchors, clock=_sample())
    except Exception as error:
        _failure(value, 'external_partial_prepare', error)
    try:
        if prepared is None:
            return call()
        with original_operation(prepared['context']):
            result = call()
        return result
    except BaseException as error:
        primary = error
        raise
    finally:
        if prepared is not None:
            try:
                native_origins = prepared['functions']['trading.original_cross_state_capture._partial_origins']
                _host(value)
                anchor = prepared['anchors']['_partial_origins']
                if (native_origins.__code__ is not anchor[0] or native_origins.__globals__ is not anchor[1]
                        or native_origins.__defaults__ is not anchor[2] or native_origins.__kwdefaults__ is not anchor[3]
                        or native_origins.__closure__ is not anchor[4]
                        or anchor[1].get('_partial_origins') is not native_origins):
                    raise ValueError('original partial POST origin anchor mutated')
                origins, functions = native_origins(); _methods(host.state, functions)
                if origins != prepared['origins'] or not _partial_caller(host, symbol, expected_row, remaining_contracts, functions):
                    raise ValueError('original external partial source/caller changed')
                after, _, revision, writer = _readonly_row(value, symbol)
                records = []
                while True:
                    try:
                        payload = prepared['queue'].take(timeout=0)
                    except Empty:
                        break
                    try:
                        records.append(json.loads(payload))
                    finally:
                        prepared['queue'].task_done()
                health = prepared['queue'].health()
                linked = [r for r in records if _partial_receipt(r, prepared['context'])]
                wal = [r for r in linked if r.get('kind') == 'state_file_write_ack'
                    and r.get('writer_id') == writer
                    and prepared['revision'] < r['facts'].get('revision', -1) <= revision
                    and r['facts'].get('snapshot_sha256') == digest(r['facts'].get('snapshot'))
                    and r['facts'].get('snapshot', {}).get(symbol, {}).get('entry_id') == prepared['before']['entry_id']
                    and r['facts']['snapshot'][symbol].get('amount') == remaining_contracts
                    and any(_partial_wal_item(r['facts']['snapshot'][symbol], prepared['before'], key) is not None
                        for key in ('accounting_pending_partials', 'unpriced_external_partials'))]
                items = [_partial_wal_item(r['facts']['snapshot'][symbol], prepared['before'], 'accounting_pending_partials')
                    for r in wal]
                commits = [r for r in linked if r.get('kind') == 'accounting_insert_commit_ack'
                    and r['facts'].get('durability') == 'sqlite_commit_ack'
                    and any(_partial_trade_matches(r['facts'].get('trade'), item, dict(value['context'].scope)) for item in items)]
                if len(commits) > 1 or health['dropped']:
                    raise ValueError('external partial receipt chain is ambiguous or incomplete')
                before = prepared['before']
                same = (type(after) is dict and after.get('entry_id') == before['entry_id']
                    and after.get('buy_time') == before.get('buy_time'))
                cleared = [r for r in linked if r.get('kind') == 'state_file_write_ack' and r.get('writer_id') == writer
                    and r['facts'].get('snapshot_sha256') == digest(r['facts'].get('snapshot'))
                    and r['facts'].get('snapshot', {}).get(symbol) == after and r['facts'].get('revision') == revision
                    and same and type(result) is tuple and len(result) == 2 and result[0] is True
                    and canonical(after.get('accounting_pending_partials', [])) == canonical(before.get('accounting_pending_partials', []))
                    and any(item is not None for item in items)
                    and any(w['facts']['revision'] < revision for w in wal)]
                observed = (same and type(before.get('amount')) in (int, float)
                    and after.get('amount') == remaining_contracts and 0 < remaining_contracts < before['amount']
                    and revision > prepared['revision'] and bool(wal))
                event = dict(kind='original_cross_external_partial_writer_observation_v1', schema_version=1,
                    observation_id=uuid4().hex if observed else None,
                    state='OBSERVED_STATE_DELTA' if observed else 'UNCONFIRMED',
                    scope=dict(value['context'].scope), operation_id=value['context'].operation_id,
                    invocation_id=value['context'].invocation_id, entry_id=before['entry_id'], symbol=symbol,
                    remaining_contracts_operand=remaining_contracts, before=before, after=after,
                    revision_before=prepared['revision'], revision_after=revision, writer_id=writer,
                    loaded_origin_sha256s=origins, original_caller_verified=True,
                    state_delta_observed=bool(observed), observed_state_delta_contracts=before['amount']-after['amount'] if observed else None,
                    wal_state_records=wal, trade_commit_records=commits,
                    trade_commit_status='FIRST_ACK_OBSERVED' if commits else 'UNKNOWN',
                    wal_clear_observed=bool(cleared), wal_clear_state_records=cleared,
                    original_return=_plain(result), error_type=None if primary is None else type(primary).__name__,
                    queue_health=health, capture_before=prepared['clock'], capture_after=_sample(),
                    private_fill_status='UNKNOWN', paid_fee_status='UNKNOWN', funding_status='UNKNOWN',
                    verification_flags=dict(_PARTIAL_FLAGS))
                native_validate = prepared['functions']['trading.original_cross_state_capture.validate_original_cross_external_partial_observation']
                anchor = prepared['anchors']['validate_original_cross_external_partial_observation']
                if (native_validate.__code__ is not anchor[0] or native_validate.__globals__ is not anchor[1]
                        or native_validate.__defaults__ is not anchor[2] or native_validate.__kwdefaults__ is not anchor[3]
                        or native_validate.__closure__ is not anchor[4]
                        or anchor[1].get('validate_original_cross_external_partial_observation') is not native_validate):
                    raise ValueError('original partial POST validator anchor mutated')
                payload = canonical(native_validate(event))
                anchor = prepared['anchors']['_partial_origins']
                if (native_origins.__code__ is not anchor[0] or native_origins.__globals__ is not anchor[1]
                        or native_origins.__defaults__ is not anchor[2] or native_origins.__kwdefaults__ is not anchor[3]
                        or native_origins.__closure__ is not anchor[4]
                        or anchor[1].get('_partial_origins') is not native_origins):
                    raise ValueError('original partial final origin anchor mutated')
                final_origins, final_functions = native_origins()
                if (final_origins != prepared['origins'] or any(final_functions[key] is not function
                        for key, function in prepared['functions'].items())):
                    raise ValueError('original external partial helpers changed before publication')
                events = value.setdefault('partial_events', [])
                if len(events) >= _MAX_EVENTS or value['bytes'] + len(payload) > _MAX_BYTES:
                    value['overflow'] = True
                else:
                    events.append(json.loads(payload)); value['bytes'] += len(payload)
                    if observed and len(_PARTIAL_OBSERVATIONS) < 512:
                        observation = OriginalCrossExternalPartialObservation(_SEAL)
                        _PARTIAL_OBSERVATIONS[observation] = (os.getpid(), threading.get_ident(), payload)
                        value.setdefault('partial_observations', []).append(observation)
            except BaseException as error:
                _failure(value, 'external_partial_observe_return', error)
                if primary is not None:
                    try:
                        primary.add_note('CROSS external partial observer: '+type(error).__name__)
                    except BaseException:
                        pass
                elif not isinstance(error, Exception):
                    raise
            finally:
                try:
                    prepared['queue'].close()
                except BaseException as error:
                    _failure(value, 'external_partial_queue_close', error)
                    if primary is not None:
                        try:
                            primary.add_note('CROSS partial queue close: '+type(error).__name__)
                        except BaseException:
                            pass
                    elif not isinstance(error, Exception):
                        raise


def original_cross_external_partial_observations(session):
    return tuple(_state(session).get('partial_observations', ()))


def inspect_original_cross_external_partial_observation(observation):
    if type(observation) is not OriginalCrossExternalPartialObservation or observation not in _PARTIAL_OBSERVATIONS:
        raise ValueError('registered original external partial witness required')
    pid, thread, payload = _PARTIAL_OBSERVATIONS[observation]
    if (pid, thread) != (os.getpid(), threading.get_ident()):
        raise ValueError('foreign original external partial actor')
    return OriginalCrossStateFacts(payload)


def inspect_original_cross_external_partial_capture(session):
    value = _state(session)
    return OriginalCrossStateFacts(canonical(dict(events=value.get('partial_events', []),
        failures=value['failures'], failure_diagnostics=value['failure_diagnostics'],
        overflow=value['overflow'], verification_flags={key: False for key in (
            'source_authority_verified', 'account_truth_verified', 'entry_fill_verified',
            'paid_fee_knownness_verified', 'funding_knownness_verified', 'cash_label_qualified',
            'serving_authorized', 'private_fill_verified', 'paid_fee_verified', 'funding_verified',
            'quantity_authorized', 'finance_authorized', 'resume_authorized')})))
