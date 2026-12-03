"""Explicit native CROSS owner epoch/read checkpoint, not a cash label.

The pre-order full-market argument is normalized by the actual _try_claim
to a BASE SQL target; TradeState later updates that same generation's mirror.
State units are read independently, never from FUTURES token aliases.
"""
from dataclasses import dataclass
import hashlib
import inspect
import json
import math
import os
import threading
import time
from types import MethodType
from weakref import WeakKeyDictionary

from trading.original_persistence_receipts import canonical, digest

_SEAL = object()
_CHECKPOINTS = WeakKeyDictionary()
_LOCK_TYPE = type(threading.Lock())
_SCOPE = ('bot', 'mode', 'venue', 'market_type', 'account_scope')
_V1_ROLES = (
    ('core.cross_bot', 'CrossBot._close_leg_inner'),
    ('core.database', '_base_symbol'),
    ('core.database', '_try_claim'),
    ('core.database', 'save_trade_db'),
    ('core.database', '_literal_symbol_match_params'),
    ('core.database', '_strict_claim_extra_object'),
    ('core.database', '_trade_timestamp_db'),
    ('core.database', 'upsert_open_position'),
    ('bot_utils.trade_state', 'TradeState._registry_upsert'),
    ('trading.native_spot_owner_checkpoint', '_initial'),
    ('trading.native_spot_owner_checkpoint', '_preinsert'),
    ('trading.original_feature_observation', '_sample'),
)
_RECOVERY_ROLES = (
    ('core.futures_bot_reconcile', 'FuturesReconcileMixin._record_offline_close'),
    ('trading.original_recovery_capture', 'observe_native_recovery_call'),
    ('trading.original_recovery_capture', '_recovery_active'),
    ('trading.original_close_capture', 'NativeCloseSession.invoke'),
    ('trading.original_close_capture', 'NativeCloseSession.current'),
)
_ROLES = _V1_ROLES + _RECOVERY_ROLES
_FLAGS = dict(current_claim_read_verified=True, original_owner_write_verified=True,
    original_caller_link_verified=True, original_first_ack_verified=False,
    source_authority_verified=False, account_truth_verified=False,
    private_fill_verified=False, paid_fee_knownness_verified=False,
    funding_knownness_verified=False, cash_label_qualified=False, serving_authorized=False)


class NativeCrossOwnerCheckpoint:
    __slots__ = ('__weakref__',)

    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('registered native CROSS owner checkpoint required')
        return super().__new__(cls)

    @property
    def state(self):
        return 'observed'

    def __copy__(self):
        raise TypeError('native CROSS checkpoint cannot be copied')

    def __deepcopy__(self, memo):
        raise TypeError('native CROSS checkpoint cannot be copied')

    def __reduce_ex__(self, protocol):
        raise TypeError('native CROSS checkpoint cannot be serialized')


@dataclass(frozen=True, slots=True)
class NativeCrossOwnerUnavailable:
    reason_code: str
    state: str = 'unavailable'

    def to_native(self):
        return dict(state=self.state, reason_code=self.reason_code,
            verification_flags={key: False for key in _FLAGS})


@dataclass(frozen=True, slots=True)
class NativeCrossOwnerFacts:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def _number(value, *, positive=False):
    try:
        valid = type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        valid = False
    if not valid or (positive and value <= 0):
        raise ValueError('finite original CROSS numeric operand required')
    return value


def _same(left, right):
    if canonical(left) != canonical(right):
        raise ValueError('native CROSS owner binding differs')


def _numeric_same(left, right):
    if _number(left) != _number(right):
        raise ValueError('native CROSS financial operand differs')


def _origins():
    from trading.native_training_qualification import _origin
    functions = {}; manifests = {}
    for module, qualname in _ROLES:
        function, binding = _origin(module, qualname)
        functions[(module, qualname)] = function
        manifests[module + '.' + qualname] = binding.sha256
    return functions, manifests


def _caller(host, symbol, entry_id, direction, functions):
    """Bind exact financial-call edges, not an arbitrary matching ancestor."""
    direct = functions[('core.cross_bot', 'CrossBot._close_leg_inner')]
    offline = functions[('core.futures_bot_reconcile', 'FuturesReconcileMixin._record_offline_close')]
    financial = functions[('core.database', 'save_trade_db')]
    recovery = functions[('trading.original_recovery_capture', 'observe_native_recovery_call')]
    invoke = functions[('trading.original_close_capture', 'NativeCloseSession.invoke')]
    def same(frame, function):
        return frame is not None and frame.f_code is function.__code__ and frame.f_globals is function.__globals__
    frame = inspect.currentframe(); financial_frame = parent = dispatch_frame = caller_frame = None
    try:
        frame = frame.f_back
        while frame is not None:
            if same(frame, financial):
                financial_frame = frame
                break
            frame = frame.f_back
        if financial_frame is None:
            raise ValueError('live original financial frame required')
        parent = financial_frame.f_back
        dispatch = 'direct_original_call_v1'; dispatch_roles = []
        if same(parent, direct):
            caller_frame = parent; function = direct; method_name = '_close_leg_inner'
            row_name, symbol_name, quantity_name = 'd', 'base', 'amt'
        else:
            if same(parent, invoke):
                session = parent.f_locals.get('self')
                from trading.original_close_capture import NativeCloseSession
                active = functions[('trading.original_recovery_capture', '_recovery_active')]()
                current = getattr(session, 'current', None)
                if (type(session) is not NativeCloseSession or active is not session
                        or session.host is not host or session.generation != entry_id or session.family != 'recovery'
                        or type(current) is not MethodType or current.__func__ is not functions[
                            ('trading.original_close_capture', 'NativeCloseSession.current')]
                        or current.__self__ is not session or current() is not True):
                    raise ValueError('same genuine native recovery graph required')
                if (parent.f_locals.get('function') is not financial
                        or parent.f_locals.get('service') != 'service.save_trade_db'
                        or parent.f_locals.get('args') != ()
                        or parent.f_locals.get('external') is not False):
                    raise ValueError('original financial recovery graph edge differs')
                dispatch_roles.append('trading.original_close_capture.NativeCloseSession.invoke')
                dispatch_roles.append('trading.original_close_capture.NativeCloseSession.current')
                dispatch = 'native_original_recovery_graph_call_v1'
                dispatch_frame = parent.f_back
            else:
                dispatch_frame = parent
                if functions[('trading.original_recovery_capture', '_recovery_active')]() is not None:
                    raise ValueError('original recovery graph cannot be bypassed')
                dispatch = 'original_recovery_call_v1'
            if not same(dispatch_frame, recovery):
                raise ValueError('exact original recovery dispatch frame required')
            local = dispatch_frame.f_locals
            if (local.get('role') != 'service.save_trade_db' or local.get('function') is not financial
                    or local.get('args') != () or type(local.get('options')) is not dict):
                raise ValueError('original offline SQL target or operands differ')
            if same(parent, invoke) and parent.f_locals.get('kwargs') is not local['options']:
                raise ValueError('native recovery graph operands changed')
            dispatch_roles.extend(('trading.original_recovery_capture.observe_native_recovery_call',
                'trading.original_recovery_capture._recovery_active'))
            caller_frame = dispatch_frame.f_back
            if not same(caller_frame, offline):
                raise ValueError('exact inherited original offline close caller required')
            function = offline; method_name = '_record_offline_close'
            row_name, symbol_name, quantity_name = 'state_row', 'sym', 'amount'
        bound = getattr(host, method_name, None)
        if type(bound) is not MethodType or bound.__self__ is not host or bound.__func__ is not function:
            raise ValueError('actual original CROSS accounting receiver required')
        local = caller_frame.f_locals; row = local.get(row_name)
        if (local.get('self') is not host or local.get(symbol_name) != symbol
                or type(row) is not dict or row.get('entry_id') != entry_id
                or row.get('position_type') != direction or local.get('pos_type') != direction):
            raise ValueError('original CROSS accounting leg subject differs')
        quantity = _number(local.get(quantity_name), positive=True)
        cs = local.get('cs') if method_name == '_close_leg_inner' else local.get('funding_cs')
        if cs is not None:
            _number(cs, positive=True)
        module, qualname = function.__module__, function.__qualname__
        _, manifests = _origins()
        profile = dict(module=module, qualname=qualname, loaded_manifest_sha256=manifests[module+'.'+qualname],
            dispatch=dispatch, dispatch_loaded_manifest_sha256s={name: manifests[name] for name in dispatch_roles})
        return row, profile, dict(closed_contracts=quantity, caller_contract_size_operand=cs)
    finally:
        del frame, financial_frame, parent, dispatch_frame, caller_frame


def _close_basis(row, pin, values, operands):
    _numeric_same(operands['closed_contracts'], pin['remaining_contracts'])
    _numeric_same(values['invested_usdt'], pin['remaining_margin_usdt'])
    if operands['caller_contract_size_operand'] is not None:
        _numeric_same(operands['caller_contract_size_operand'], pin['contract_size'])
    columns = ('pending_close_filled_amount', 'pending_close_notional_sum',
        'pending_close_price', 'pending_close_fee')
    cumulative = None
    if all(row.get(key) is not None for key in columns):
        filled, total, price, fee = (row[key] for key in columns)
        for value in (filled, total, price):
            _number(value, positive=True)
        _number(fee)
        order_id = row.get('pending_close_order_id')
        from trading.native_finance_receipt_contract import _text
        _text(order_id, 256, nullable=True)
        cumulative = dict(source='observed_original_pending_close_state_v1',
            filled_contracts=filled, contract_price_product_sum=total, weighted_price=price,
            fee_scalar=fee, order_id=order_id, exact_full_quantity_match=filled==operands['closed_contracts'],
            paid_fee_knownness_verified=False)
    return dict(closed_contracts=operands['closed_contracts'], sql_invested_usdt=values['invested_usdt'],
        caller_contract_size_operand=operands['caller_contract_size_operand'],
        cumulative_state=cumulative, native_initial_fill_basis_verified=False,
        private_funding_knownness_verified=False)


def _entry(host, scope, entry_id, symbol, direction, deadline):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_receipt_contract import _text
    state = getattr(host, 'state', None); exchange = getattr(host, 'ex', None)
    if (getattr(host, 'BOT_NAME', None) != 'CROSS'
            or getattr(host, 'simulation', None) is not False
            or type(state) is not TradeState or state._is_futures is not True
            or state._bot_name != 'CROSS' or getattr(exchange, 'id', None) != scope['venue']
            or type(getattr(state, '_lock', None)) is not _LOCK_TYPE):
        raise ValueError('actual LIVE CROSS state and receiver required')
    remaining = min(2., deadline - time.monotonic())
    if remaining <= 0 or not state._lock.acquire(timeout=remaining):
        raise ValueError('CROSS readonly state snapshot deadline elapsed')
    try:
        if type(state._trades) is not dict:
            raise ValueError('actual CROSS state mapping required')
        row = state._trades.get(symbol)
        if type(row) is not dict:
            raise ValueError('original CROSS entry state absent')
        raw = canonical(row)
        if len(raw) > 65536:
            raise ValueError('CROSS state snapshot byte bound')
        row = json.loads(raw); revision = state._rev; persisted = state._persisted_rev
    finally:
        state._lock.release()
    if (row.get('entry_id') != entry_id or row.get('position_type') != direction
            or row.get('provisional') is not False or row.get('entry_price_unverified') is not False
            or row.get('adopted', False) is not False
            or type(revision) is not int or type(persisted) is not int
            or not 0 <= persisted <= revision or persisted != revision):
        raise ValueError('persisted original CROSS leg generation unready')
    _text(row.get('buy_time'), 64)
    pin = dict(entry_id=entry_id, buy_time=row['buy_time'], buy_price=_number(row.get('buy'), positive=True),
        original_amount=_number(row.get('original_amount'), positive=True),
        remaining_contracts=_number(row.get('amount'), positive=True),
        remaining_margin_usdt=_number(row.get('invested_usdt'), positive=True),
        contract_size=_number(row.get('contract_size'), positive=True),
        leverage=_number(row.get('leverage'), positive=True),
        state_row_sha256=hashlib.sha256(raw).hexdigest(), state_revision=revision,
        persisted_revision=persisted)
    if pin['remaining_contracts'] > pin['original_amount']:
        raise ValueError('CROSS remaining contracts exceed declared original generation')
    return state, exchange, pin, row


def _market(exchange, base, pin, functions):
    markets = getattr(exchange, 'markets', None)
    full = base + '/USDT:USDT'
    market = markets.get(full) if type(markets) is dict else None
    if (type(market) is not dict or market.get('symbol') != full
            or market.get('base') != base or market.get('quote') != 'USDT'
            or market.get('settle') != 'USDT' or market.get('type') != 'swap'
            or market.get('swap') is not True or market.get('contract') is not True
            or market.get('linear') is not True or market.get('inverse') is not False):
        raise ValueError('actual linear USDT CROSS market metadata required')
    from trading.native_finance_receipt_contract import _text
    _text(market.get('id'), 64)
    if functions[('core.database', '_base_symbol')](full) != base:
        raise ValueError('original full/base CROSS symbol linkage differs')
    _numeric_same(market.get('contractSize'), pin['contract_size'])
    # No inference of first-fill margin, margin mode or position identity from
    # these current state units; initial claim did not carry contract size.
    return dict(market_symbol=full, market_id=market['id'], base_symbol=base,
        quote_currency='USDT', settlement_currency='USDT', linear=True,
        quantity_unit='contracts', contract_size_unit='base_per_contract',
        invested_usdt_unit='remaining_state_margin_usdt', contract_size=pin['contract_size'],
        native_initial_fill_basis_verified=False, margin_mode=None)


def _current(sql, scope, entry_id, symbol, direction, owner, pin, units, functions):
    params = functions[('core.database', '_literal_symbol_match_params')](symbol)
    columns = ('bot_name', 'symbol', 'position_type', 'state', 'extra_json',
        'opened_at', 'buy_price', 'buy_time', 'leverage', 'amount', 'invested_usdt')
    # SQLite is dynamically typed: even a nominally numeric column may contain
    # an arbitrarily large TEXT/BLOB. Bound ALL selected operands, including
    # their aggregate byte size, inside SQLite before materializing any row.
    byte_total = '+'.join('COALESCE(length(CAST(' + name + ' AS BLOB)),0)' for name in columns)
    projected = ','.join('CASE WHEN (' + byte_total + ')<=65536 THEN ' + name + ' END'
        for name in columns)
    rows = sql('SELECT ' + projected + ' '
        "FROM main.bot_open_positions WHERE (symbol=? OR symbol LIKE ? ESCAPE '!' "
        "OR symbol LIKE ? ESCAPE '!') AND position_type!='SPOT' "
        "AND UPPER(TRIM(COALESCE(state,''))) NOT IN ('CLOSED','FLAT') LIMIT 4", params).fetchall()
    if len(rows) != 1:
        raise ValueError('current CROSS owner symbol family missing or ambiguous')
    decoder = functions[('core.database', '_strict_claim_extra_object')]
    found = {}
    for raw in rows:
        claim = tuple(raw); extra = decoder(claim[4])
        if (claim[0] != 'CROSS' or claim[1] != symbol
                or claim[2] != direction or claim[3] not in ('OPEN', 'CLAIMING')
                or type(extra) is not dict or extra.get('entry_id') != entry_id
                or claim[1] in found):
            raise ValueError('CROSS owner alias, direction or entry epoch differs')
        found[claim[1]] = (claim, extra)
    claimed_symbol = owner['claim_effect']['symbol']
    if claimed_symbol != symbol or claimed_symbol not in found:
        raise ValueError('actual original base-normalized CROSS claim absent')
    claim, _ = found[claimed_symbol]
    if claim[5] != owner['claim_effect']['opened_at']:
        raise ValueError('CROSS original base owner epoch changed')
    # _try_claim and the later TradeState mirror address the SAME BASE row.
    mirror, extra = found[symbol]
    for actual, expected in ((mirror[6], pin['buy_price']), (mirror[8], pin['leverage']),
            (mirror[9], pin['remaining_contracts']), (mirror[10], pin['remaining_margin_usdt']),
            (extra.get('original_amount'), pin['original_amount'])):
        _numeric_same(actual, expected)
    timestamp = functions[('core.database', '_trade_timestamp_db')]
    if timestamp(mirror[7], 'original CROSS registry buy time')[0] != mirror[7]:
        raise ValueError('canonical original CROSS registry time required')
    def project(item):
        row, _ = item
        return dict(bot_name=row[0], symbol=row[1], position_type=row[2], state=row[3],
            entry_id=entry_id, extra_json_sha256=hashlib.sha256(row[4].encode('utf8')).hexdigest(),
            opened_at=row[5], buy_time=row[7])
    return dict(current_owner=project(found[symbol]),
        original_claim_input_symbol=units['market_symbol'], actual_sql_target_symbol=symbol,
        alias_policy='original_try_claim_full_argument_to_base_sql_v1')


def _observe(host, *, connection, journal_capability, owner_journal_capability,
        owner_observation, expected_scope, entry_id, symbol, direction, deadline,
        transaction_guard, actual_params):
    from trading import native_finance_journal as finance
    from trading.native_finance_receipt_contract import _scope, _text
    from trading.native_training_qualification import _origin
    if type(deadline) not in (int, float) or not time.monotonic() < deadline < float('inf'):
        raise ValueError('finite future native CROSS checkpoint deadline required')
    _scope(expected_scope); scope = json.loads(canonical(expected_scope))
    _text(entry_id, 64); _text(symbol, 64)
    functions, manifests = _origins()
    if (scope['bot'] != 'CROSS' or scope['mode'] != 'LIVE' or scope['market_type'] != 'swap'
            or direction not in ('LONG', 'SHORT')
            or functions[('core.database', '_base_symbol')](symbol) != symbol):
        raise ValueError('exact original LIVE CROSS SQL base-symbol scope required')
    caller_row, accounting_caller, caller_operands = _caller(host, symbol, entry_id, direction, functions)
    sample = functions[('trading.original_feature_observation', '_sample')]
    preinsert = functions[('trading.native_spot_owner_checkpoint', '_preinsert')]
    before = time.monotonic_ns(); clock_before = sample()[0]
    frame, values = preinsert(transaction_guard, connection, journal_capability, actual_params)
    registration = finance.inspect_native_finance_journal(journal_capability, connection=connection).to_native()
    inspect_journal, _ = _origin('trading.native_owner_write_journal', 'inspect_native_owner_write_journal')
    own = inspect_journal(owner_journal_capability, connection=connection).to_native()['generation_registration']
    inspect_owner, _ = _origin('trading.native_owner_write_journal', 'inspect_native_owner_write_observation')
    owner = inspect_owner(owner_observation).to_native()
    for key in ('generation_id', 'registration_ref', 'registry_namespace_sha256', 'database_identity', 'registry_identity'):
        _same(own[key], registration[key]); _same(owner['generation_registration'][key], registration[key])
    state, exchange, pin, row = _entry(host, scope, entry_id, symbol, direction, deadline)
    units = _market(exchange, symbol, pin, functions)
    close_basis = _close_basis(row, pin, values, caller_operands)
    _same(owner['native_scope'], dict(scope, entry_id=entry_id, symbol=units['market_symbol'], direction=direction))
    for key in ('entry_id', 'position_type', 'buy', 'buy_time', 'original_amount', 'contract_size',
            'leverage', 'amount', 'invested_usdt'):
        _same(caller_row.get(key), row.get(key))
    def body():
        sql = lambda statement, parameters=(): finance._sql(connection, deadline, statement, parameters)
        functions[('trading.native_spot_owner_checkpoint', '_initial')](sql, owner)
        return _current(sql, scope, entry_id, symbol, direction, owner, pin, units, functions)
    result = finance._operation(connection, deadline, body, borrow=True)
    if result['state'] != 'ok':
        raise ValueError('original CROSS owner transaction snapshot unavailable')
    again_state, again_exchange, again_pin, _ = _entry(host, scope, entry_id, symbol, direction, deadline)
    again_functions, again_manifests = _origins()
    if (again_state is not state or again_exchange is not exchange or again_manifests != manifests
            or canonical(again_pin) != canonical(pin)
            or canonical(_market(exchange, symbol, again_pin, again_functions)) != canonical(units)):
        raise ValueError('CROSS original state, units or caller source changed during read')
    _, again_caller, again_operands = _caller(host, symbol, entry_id, direction, again_functions)
    _same(again_caller, accounting_caller); _same(again_operands, caller_operands)
    final_frame, _ = again_functions[('trading.native_spot_owner_checkpoint', '_preinsert')](
        transaction_guard, connection, journal_capability, actual_params)
    _same(final_frame, frame)
    clock_after = again_functions[('trading.original_feature_observation', '_sample')]()[0]
    after = time.monotonic_ns()
    if time.monotonic() >= deadline:
        raise ValueError('native CROSS owner deadline elapsed')
    facts = dict(schema_version=2, kind='native_cross_owner_checkpoint_v2', scope=scope,
        entry_id=entry_id, symbol=symbol, direction=direction, generation_id=registration['generation_id'],
        journal_registration_ref=registration['registration_ref'], database_identity=registration['database_identity'],
        owner_write_observation=owner, claim=result['data'], state_entry_pin=pin, unit_basis=units,
        original_role_manifest_sha256s=manifests, accounting_caller=accounting_caller, close_basis=close_basis,
        request_frame={key: frame[key] for key in ('request_frame_id', 'actual_params_sha256', 'frame_loaded_manifest_sha256')},
        observation=dict(monotonic_before_ns=before, monotonic_after_ns=after,
            clock_before=clock_before, clock_after=clock_after, first_ack_verified=False,
            snapshot_kind='original_save_trade_db_transaction'), verification_flags=dict(_FLAGS))
    facts['owner_checkpoint_sha256'] = digest(facts)
    validate_native_cross_owner_checkpoint(facts, registration=registration,
        scope=dict(scope, entry_id=entry_id, symbol=symbol, direction=direction), values=values)
    return facts, state, exchange, pin, units


def observe_native_cross_owner_checkpoint(host, *, connection, journal_capability,
        owner_journal_capability, owner_observation, expected_scope, entry_id, symbol,
        direction, deadline, transaction_guard, actual_params):
    options = dict(connection=connection, journal_capability=journal_capability,
        owner_journal_capability=owner_journal_capability, owner_observation=owner_observation,
        expected_scope=expected_scope, entry_id=entry_id, symbol=symbol, direction=direction,
        deadline=deadline, transaction_guard=transaction_guard, actual_params=actual_params)
    try:
        facts, state, exchange, pin, units = _observe(host, **options)
    except (ValueError, TypeError):
        return NativeCrossOwnerUnavailable('native_cross_original_owner_state_or_units_unavailable')
    if len(_CHECKPOINTS) >= 256:
        return NativeCrossOwnerUnavailable('native_cross_owner_checkpoint_budget')
    token = NativeCrossOwnerCheckpoint(_SEAL)
    _CHECKPOINTS[token] = dict(pid=os.getpid(), thread=threading.get_ident(), host=host,
        state=state, exchange=exchange, pin=pin, units=units, options=options, raw=canonical(facts))
    return token


def inspect_native_cross_owner_checkpoint(checkpoint, *, connection=None, generation_id=None,
        transaction_guard=None):
    value = _CHECKPOINTS.get(checkpoint) if type(checkpoint) is NativeCrossOwnerCheckpoint else None
    if value is None:
        raise ValueError('registered own native CROSS checkpoint required')
    options = value['options']; facts = json.loads(value['raw'])
    if (value['pid'] != os.getpid() or value['thread'] != threading.get_ident()
            or connection is not None and connection is not options['connection']
            or generation_id is not None and generation_id != facts['generation_id']
            or transaction_guard is not options['transaction_guard']):
        raise ValueError('native CROSS checkpoint actor or financial frame differs')
    current, state, exchange, pin, units = _observe(value['host'], **options)
    for key in ('claim', 'owner_write_observation', 'original_role_manifest_sha256s'):
        _same(current[key], facts[key])
    if state is not value['state'] or exchange is not value['exchange']:
        raise ValueError('native CROSS receiver changed')
    _same(pin, value['pin']); _same(units, value['units'])
    return NativeCrossOwnerFacts(value['raw'])


def release_native_cross_owner_checkpoint(checkpoint):
    if type(checkpoint) is not NativeCrossOwnerCheckpoint:
        raise ValueError('own native CROSS checkpoint required')
    value = _CHECKPOINTS.get(checkpoint)
    if value is None:
        return False
    if (value['pid'], value['thread']) != (os.getpid(), threading.get_ident()):
        raise ValueError('foreign CROSS checkpoint actor')
    del _CHECKPOINTS[checkpoint]
    return True


def _validate_native_cross_owner_checkpoint_v1(value, *, registration, scope, values):
    """Historical closed data validation only; cannot mint an opaque checkpoint."""
    from trading.native_finance_receipt_contract import (
        _shape, _equal, _scope, _hex, _text, _integer, _clock,
    )
    from trading.native_owner_write_receipt_contract import validate_native_owner_write_observation
    from trading.native_finance_journal import TRADE_COLUMNS
    from core.database import _trade_timestamp_db
    _shape(value, ('schema_version', 'kind', 'scope', 'entry_id', 'symbol', 'direction',
        'generation_id', 'journal_registration_ref', 'database_identity', 'owner_write_observation',
        'claim', 'state_entry_pin', 'unit_basis', 'original_role_manifest_sha256s', 'request_frame',
        'observation', 'verification_flags', 'owner_checkpoint_sha256'))
    if type(value['schema_version']) is not int or value['schema_version'] != 1 or value['kind'] != 'native_cross_owner_checkpoint_v1':
        raise ValueError('closed native CROSS checkpoint required')
    _scope(value['scope']); _equal(value['scope'], {key: scope[key] for key in _SCOPE})
    if scope['bot'] != 'CROSS' or scope['mode'] != 'LIVE' or scope['market_type'] != 'swap' or scope['direction'] not in ('LONG', 'SHORT'):
        raise ValueError('explicit LIVE CROSS SQL subject required')
    for key in ('entry_id', 'symbol', 'direction'):
        _equal(value[key], scope[key])
    _equal(values['bot_name'], 'CROSS'); _equal(values['is_sim'], 0); _equal(values['is_futures'], 1)
    _equal(values['is_partial'], 0)
    for key, sqlkey in (('entry_id', 'entry_id'), ('symbol', 'symbol'), ('direction', 'position_type')):
        _equal(value[key], values[sqlkey])
    for key, regkey in (('generation_id', 'generation_id'), ('journal_registration_ref', 'registration_ref'), ('database_identity', 'database_identity')):
        _equal(value[key], registration[regkey])
    owner = validate_native_owner_write_observation(value['owner_write_observation'])
    for key, regkey in (('generation_id', 'generation_id'), ('journal_registration_ref', 'registration_ref'), ('database_identity', 'database_identity')):
        _equal(value[key], owner['generation_registration'][regkey])
    full = value['symbol'] + '/USDT:USDT'
    _equal(owner['native_scope'], dict(value['scope'], entry_id=value['entry_id'], symbol=full, direction=value['direction']))
    claim = value['claim']
    _shape(claim, ('current_owner', 'original_claim_input_symbol', 'actual_sql_target_symbol', 'alias_policy'))
    _equal(claim['alias_policy'], 'original_try_claim_full_argument_to_base_sql_v1')
    _equal(claim['original_claim_input_symbol'], full)
    _equal(claim['actual_sql_target_symbol'], value['symbol'])
    _equal(owner['claim_effect']['symbol'], value['symbol'])
    part = claim['current_owner']
    _shape(part, ('bot_name', 'symbol', 'position_type', 'state', 'entry_id', 'extra_json_sha256', 'opened_at', 'buy_time'))
    for key, expected in (('bot_name', 'CROSS'), ('symbol', value['symbol']), ('position_type', value['direction']), ('entry_id', value['entry_id'])):
        _equal(part[key], expected)
    if part['state'] not in ('OPEN', 'CLAIMING'):
        raise ValueError('current original CROSS owner epoch absent')
    _hex(part['extra_json_sha256']); _text(part['opened_at'], 64)
    _text(part['buy_time'], 64, nullable=True)
    _equal(part['opened_at'], owner['claim_effect']['opened_at'])
    pin = value['state_entry_pin']
    _shape(pin, ('entry_id', 'buy_time', 'buy_price', 'original_amount', 'remaining_contracts',
        'remaining_margin_usdt', 'contract_size', 'leverage', 'state_row_sha256', 'state_revision', 'persisted_revision'))
    _equal(pin['entry_id'], value['entry_id']); _hex(pin['state_row_sha256'])
    _integer(pin['state_revision']); _equal(pin['persisted_revision'], pin['state_revision'])
    for key in ('buy_price', 'original_amount', 'remaining_contracts', 'remaining_margin_usdt', 'contract_size', 'leverage'):
        _number(pin[key], positive=True)
    if pin['remaining_contracts'] > pin['original_amount']:
        raise ValueError('CROSS remaining amount exceeds original generation')
    for key, sqlkey in (('buy_price', 'buy_price'), ('leverage', 'leverage'), ('remaining_margin_usdt', 'invested_usdt')):
        _numeric_same(pin[key], values[sqlkey])
    _equal(_trade_timestamp_db(pin['buy_time'], 'priced original CROSS state buy time')[0], values['buy_time'])
    units = value['unit_basis']
    _shape(units, ('market_symbol', 'market_id', 'base_symbol', 'quote_currency', 'settlement_currency',
        'linear', 'quantity_unit', 'contract_size_unit', 'invested_usdt_unit', 'contract_size',
        'native_initial_fill_basis_verified', 'margin_mode'))
    for key, expected in dict(market_symbol=full, base_symbol=value['symbol'], quote_currency='USDT',
            settlement_currency='USDT', linear=True, quantity_unit='contracts',
            contract_size_unit='base_per_contract', invested_usdt_unit='remaining_state_margin_usdt',
            native_initial_fill_basis_verified=False, margin_mode=None).items():
        _equal(units[key], expected)
    _text(units['market_id'], 64); _numeric_same(units['contract_size'], pin['contract_size'])
    manifests = value['original_role_manifest_sha256s']
    _shape(manifests, tuple(module + '.' + qualname for module, qualname in _V1_ROLES))
    for manifest in manifests.values():
        _hex(manifest)
    frame = value['request_frame']
    _shape(frame, ('request_frame_id', 'actual_params_sha256', 'frame_loaded_manifest_sha256'))
    _hex(frame['request_frame_id'], 32); _hex(frame['frame_loaded_manifest_sha256'])
    _equal(frame['actual_params_sha256'], digest(tuple(values[key] for key in TRADE_COLUMNS)))
    span = value['observation']
    _shape(span, ('monotonic_before_ns', 'monotonic_after_ns', 'clock_before', 'clock_after', 'first_ack_verified', 'snapshot_kind'))
    _integer(span['monotonic_before_ns']); _integer(span['monotonic_after_ns'])
    if (span['monotonic_before_ns'] > span['monotonic_after_ns'] or span['first_ack_verified'] is not False
            or span['snapshot_kind'] != 'original_save_trade_db_transaction'
            or owner['commit_ack_observation']['monotonic_sampled_ns'] > span['monotonic_before_ns']
            or owner['read_observation']['monotonic_after_ns'] > span['monotonic_before_ns']):
        raise ValueError('original CROSS owner/read causal order differs')
    for clock in (span['clock_before'], span['clock_after']):
        _clock(clock)
        if clock['status'] == 'known' and not span['monotonic_before_ns'] <= clock['monotonic_before_ns'] <= clock['monotonic_after_ns'] <= span['monotonic_after_ns']:
            raise ValueError('CROSS clock sample outside native observation')
    _equal(value['verification_flags'], _FLAGS)
    _equal(value['owner_checkpoint_sha256'], digest({key: data for key, data in value.items() if key != 'owner_checkpoint_sha256'}))
    if len(canonical(value)) > 131072:
        raise ValueError('native CROSS owner checkpoint exceeds byte bound')
    return value


def validate_native_cross_owner_checkpoint(value, *, registration, scope, values):
    """Validate closed v1/v2 history without issuing process-local capability."""
    if type(value) is dict and value.get('kind') == 'native_cross_owner_checkpoint_v1':
        return _validate_native_cross_owner_checkpoint_v1(value, registration=registration, scope=scope, values=values)
    from trading.native_finance_receipt_contract import _shape, _equal, _hex
    old_keys = ('schema_version', 'kind', 'scope', 'entry_id', 'symbol', 'direction',
        'generation_id', 'journal_registration_ref', 'database_identity', 'owner_write_observation',
        'claim', 'state_entry_pin', 'unit_basis', 'original_role_manifest_sha256s', 'request_frame',
        'observation', 'verification_flags', 'owner_checkpoint_sha256')
    _shape(value, (*old_keys, 'accounting_caller', 'close_basis'))
    if type(value['schema_version']) is not int or value['schema_version'] != 2 or value['kind'] != 'native_cross_owner_checkpoint_v2':
        raise ValueError('closed native CROSS checkpoint v2 required')
    manifests = value['original_role_manifest_sha256s']
    _shape(manifests, tuple(module+'.'+qualname for module,qualname in _ROLES))
    for manifest in manifests.values():
        _hex(manifest)
    # Reuse the exact accepted state/owner/SQL/unit/clock data checks, without
    # minting a v1 token or claiming that an offline call was a direct close.
    projected = {key:data for key,data in value.items() if key not in ('accounting_caller','close_basis')}
    projected['schema_version']=1; projected['kind']='native_cross_owner_checkpoint_v1'
    projected['original_role_manifest_sha256s']={module+'.'+name:manifests[module+'.'+name] for module,name in _V1_ROLES}
    projected['owner_checkpoint_sha256']=digest({key:data for key,data in projected.items() if key!='owner_checkpoint_sha256'})
    _validate_native_cross_owner_checkpoint_v1(projected, registration=registration, scope=scope, values=values)
    caller=value['accounting_caller']
    _shape(caller, ('module','qualname','loaded_manifest_sha256','dispatch','dispatch_loaded_manifest_sha256s'))
    role=(caller['module'],caller['qualname'])
    if role==('core.cross_bot','CrossBot._close_leg_inner'):
        if caller['dispatch']!='direct_original_call_v1' or caller['dispatch_loaded_manifest_sha256s']!={}:
            raise ValueError('original direct CROSS call profile differs')
    elif role==('core.futures_bot_reconcile','FuturesReconcileMixin._record_offline_close'):
        names={'trading.original_recovery_capture.observe_native_recovery_call','trading.original_recovery_capture._recovery_active'}
        if caller['dispatch']=='native_original_recovery_graph_call_v1':
            names|={'trading.original_close_capture.NativeCloseSession.invoke','trading.original_close_capture.NativeCloseSession.current'}
        elif caller['dispatch']!='original_recovery_call_v1':
            raise ValueError('closed original offline dispatch required')
        _shape(caller['dispatch_loaded_manifest_sha256s'], names)
        for name in names:
            _equal(caller['dispatch_loaded_manifest_sha256s'][name],manifests[name])
    else:
        raise ValueError('closed native CROSS accounting caller required')
    _equal(caller['loaded_manifest_sha256'],manifests[caller['module']+'.'+caller['qualname']])
    basis=value['close_basis']; pin=value['state_entry_pin']
    _shape(basis,('closed_contracts','sql_invested_usdt','caller_contract_size_operand','cumulative_state',
        'native_initial_fill_basis_verified','private_funding_knownness_verified'))
    _numeric_same(basis['closed_contracts'],pin['remaining_contracts'])
    _numeric_same(basis['sql_invested_usdt'],values['invested_usdt'])
    if basis['caller_contract_size_operand'] is not None:
        _numeric_same(basis['caller_contract_size_operand'],pin['contract_size'])
    _equal(basis['native_initial_fill_basis_verified'],False);_equal(basis['private_funding_knownness_verified'],False)
    cumulative=basis['cumulative_state']
    if cumulative is not None:
        from trading.native_finance_receipt_contract import _text
        _shape(cumulative,('source','filled_contracts','contract_price_product_sum','weighted_price',
            'fee_scalar','order_id','exact_full_quantity_match','paid_fee_knownness_verified'))
        _equal(cumulative['source'],'observed_original_pending_close_state_v1')
        for key in ('filled_contracts','contract_price_product_sum','weighted_price'):
            _number(cumulative[key],positive=True)
        _number(cumulative['fee_scalar']);_text(cumulative['order_id'],256,nullable=True)
        _equal(cumulative['exact_full_quantity_match'],cumulative['filled_contracts']==basis['closed_contracts'])
        _equal(cumulative['paid_fee_knownness_verified'],False)
    _equal(value['owner_checkpoint_sha256'],digest({key:data for key,data in value.items() if key!='owner_checkpoint_sha256'}))
    if len(canonical(value))>131072:
        raise ValueError('native CROSS owner checkpoint exceeds byte bound')
    return value
