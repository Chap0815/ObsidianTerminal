"""Original SPOT/TREND owner epoch and current state in a financial SQL frame.

This opt-in DEV route never creates an order intent. Exported facts are data;
only registered process/thread objects can join the original pre-INSERT frame.
The state read is in memory, not a persistence, private-fill or cash proof.
"""
from dataclasses import dataclass
import hashlib
import json
import math
import os
import threading
import time
from weakref import WeakKeyDictionary

from trading.original_persistence_receipts import canonical, digest

_SEAL = object()
_CHECKPOINTS = WeakKeyDictionary()
_LOCK_TYPE = type(threading.Lock())
_FLAGS = dict(current_claim_read_verified=True, original_owner_write_verified=True,
    source_authority_verified=False, account_truth_verified=False,
    original_caller_link_verified=False, original_first_ack_verified=False,
    private_fill_verified=False, paid_fee_knownness_verified=False,
    cash_label_qualified=False, serving_authorized=False)
_SCOPE = ('bot', 'mode', 'venue', 'market_type', 'account_scope')
_REGISTRY_TIME_ROLE = dict(module='core.database', qualname='upsert_open_position',
    semantics='original_registry_first_nonempty_provisional_time')


class NativeSpotOwnerCheckpoint:
    __slots__ = ('__weakref__',)

    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('registered native spot owner checkpoint required')
        return super().__new__(cls)

    @property
    def state(self):
        return 'observed'

    def __copy__(self):
        raise TypeError('native spot owner checkpoint cannot be copied')

    def __deepcopy__(self, memo):
        raise TypeError('native spot owner checkpoint cannot be copied')

    def __reduce_ex__(self, protocol):
        raise TypeError('native spot owner checkpoint cannot be serialized')


@dataclass(frozen=True, slots=True)
class NativeSpotOwnerUnavailable:
    reason_code: str
    state: str = 'unavailable'

    def to_native(self):
        return dict(state=self.state, reason_code=self.reason_code,
            verification_flags={key: False for key in _FLAGS})


@dataclass(frozen=True, slots=True)
class NativeSpotOwnerFacts:
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)


def _positive(value):
    try:
        valid = type(value) in (int, float) and math.isfinite(value) and value > 0
    except OverflowError:
        valid = False
    if not valid:
        raise ValueError('positive native entry basis required')
    return value


def _entry(host, scope, entry_id, symbol, deadline):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_receipt_contract import _text
    state, exchange = getattr(host, 'state', None), getattr(host, 'ex', None)
    if (getattr(host, 'BOT_NAME', None) != scope['bot']
            or type(getattr(host, 'simulation', None)) is not bool or host.simulation
            or type(state) is not TradeState or state._is_futures is not False
            or state._bot_name != scope['bot'] or getattr(exchange, 'id', None) != scope['venue']
            or type(getattr(state, '_lock', None)) is not _LOCK_TYPE):
        raise ValueError('native SPOT/TREND state and host required')
    remaining = min(2., deadline - time.monotonic())
    if remaining <= 0 or not state._lock.acquire(timeout=remaining):
        raise ValueError('native spot state read deadline elapsed')
    try:
        # get/get_all retry registry SQL; _snapshot_locked changes the revision.
        # None of those effects belongs inside the original financial txn.
        row = state._trades.get(symbol)
        if type(row) is not dict:
            raise ValueError('native spot state entry absent')
        raw = canonical(row)
        if len(raw) > 65536:
            raise ValueError('native spot state entry exceeds byte budget')
        row = json.loads(raw)
        revision = state._rev
    finally:
        state._lock.release()
    if (row.get('entry_id') != entry_id or row.get('provisional') is not False
            or row.get('entry_price_unverified') is not False
            or row.get('adopted', False) is not False
            or type(revision) is not int or revision < 0):
        raise ValueError('native spot entry generation is unready')
    _text(row.get('buy_time'), 64)
    pin = dict(entry_id=entry_id, buy_time=row['buy_time'],
        buy_price=_positive(row.get('buy')), original_amount=_positive(row.get('original_amount')),
        state_row_sha256=hashlib.sha256(raw).hexdigest(), state_revision=revision)
    return state, exchange, pin


def _preinsert(guard, connection, capability, actual_params):
    from trading import native_finance_journal as finance
    facts = finance.inspect_native_finance_preinsert_request_frame(guard,
        connection=connection, journal_capability=capability).to_native()
    values = finance._params(actual_params)
    if facts['actual_params_sha256'] != digest(actual_params):
        raise ValueError('native spot owner differs from original 37 operands')
    return facts, values


def _initial(sql, observation):
    frame = observation['request_frame_id']
    gen = observation['generation_registration']['generation_id']
    claims = sql('SELECT generation_id,request_sha256,CASE WHEN length(actual_params)<=65536 '
        'THEN actual_params END,CASE WHEN length(native_scope)<=65536 THEN native_scope END,'
        'frame_manifest_sha256,caller_manifest_sha256 FROM main.owner_claim_requests_v1 '
        'WHERE request_frame_id=? LIMIT 2', (frame,)).fetchall()
    reservations = sql('SELECT generation_id,request_sha256,CASE WHEN length(actual_params)<=65536 '
        'THEN actual_params END FROM main.owner_reservation_requests_v1 '
        'WHERE request_frame_id=? LIMIT 2', (frame,)).fetchall()
    effects = sql('SELECT generation_id,claim_request_sha256,reservation_request_sha256,'
        'CASE WHEN length(claim_effect)<=65536 THEN claim_effect END,'
        'CASE WHEN length(reservation_effect)<=65536 THEN reservation_effect END '
        'FROM main.owner_write_effects_v1 WHERE request_frame_id=? LIMIT 2', (frame,)).fetchall()
    if len(claims) != 1 or len(reservations) != 1 or len(effects) != 1:
        raise ValueError('original spot owner journal missing or ambiguous')
    expected = (gen, observation['claim_request_sha256'], canonical(observation['actual_claim_params']),
        canonical(observation['native_scope']), observation['frame_manifest_sha256'], observation['caller_manifest_sha256'])
    if (tuple(claims[0]) != expected or tuple(reservations[0]) != (gen,
            observation['reservation_request_sha256'], canonical(observation['actual_reservation_params']))
            or tuple(effects[0]) != (gen, observation['claim_request_sha256'],
                observation['reservation_request_sha256'], canonical(observation['claim_effect']),
                canonical(observation['reservation_effect']))):
        raise ValueError('original spot owner journal contradicts its observation')


def _current(sql, scope, entry_id, symbol, observation, pin):
    from core.database import _strict_claim_extra_object, _trade_timestamp_db
    from trading.native_training_qualification import _origin
    _, policy = _origin('core.database', 'upsert_open_position')
    rows = sql('SELECT bot_name,symbol,position_type,state,CASE WHEN length(extra_json)<=65536 '
        'THEN extra_json END,opened_at,buy_price,buy_time FROM main.bot_open_positions '
        'WHERE bot_name=? AND symbol=? LIMIT 2', (scope['bot'], symbol)).fetchall()
    if len(rows) != 1:
        raise ValueError('current spot owner claim missing or ambiguous')
    row = rows[0]
    extra = _strict_claim_extra_object(row[4])
    if (row[0] != scope['bot'] or row[1] != symbol or row[2] != 'SPOT'
            or row[3] not in ('OPEN', 'CLAIMING') or type(extra) is not dict
            or extra.get('entry_id') != entry_id
            or row[5] != observation['claim_effect']['opened_at']
            or canonical(extra.get('original_amount')) != canonical(pin['original_amount'])
            or canonical(row[6]) != canonical(pin['buy_price'])):
        raise ValueError('current spot claim/state generation differs from original epoch')
    # The original registry keeps its FIRST nonempty provisional buy_time.
    # The original priced-state promotion can carry a later economic timestamp.
    # Neither domain may be rewritten or treated as the other's clock proof.
    if _trade_timestamp_db(row[7], 'original registry provisional buy time')[0] != row[7]:
        raise ValueError('original registry provisional buy time is not canonical')
    return dict(bot_name=row[0], symbol=row[1], position_type=row[2], state=row[3],
        entry_id=entry_id, extra_json_sha256=hashlib.sha256(row[4].encode()).hexdigest(), opened_at=row[5],
        buy_time=row[7], buy_time_policy_ref=dict(_REGISTRY_TIME_ROLE, loaded_manifest_sha256=policy.sha256))


def _observe(host, *, connection, journal_capability, owner_journal_capability,
        owner_observation, expected_scope, entry_id, symbol, direction, deadline,
        transaction_guard, actual_params):
    from trading import native_finance_journal as finance
    from trading.native_training_qualification import _origin
    from trading.original_feature_observation import _sample
    from trading.native_finance_receipt_contract import _scope, _text
    from core.database import _base_symbol
    if type(deadline) not in (int, float) or not time.monotonic() < deadline < float('inf'):
        raise ValueError('finite future spot checkpoint deadline required')
    _scope(expected_scope); scope = json.loads(canonical(expected_scope))
    _text(entry_id, 64); _text(symbol, 64)
    if (scope['bot'] not in ('SPOT', 'TREND') or scope['mode'] != 'LIVE'
            or scope['market_type'] != 'spot' or direction != 'LONG' or _base_symbol(symbol) != symbol):
        raise ValueError('exact original LIVE SPOT/TREND base-symbol scope required')
    before = time.monotonic_ns(); clock_before = _sample()[0]
    frame, values = _preinsert(transaction_guard, connection, journal_capability, actual_params)
    registration = finance.inspect_native_finance_journal(journal_capability, connection=connection).to_native()
    inspect_journal, _ = _origin('trading.native_owner_write_journal', 'inspect_native_owner_write_journal')
    own = inspect_journal(owner_journal_capability, connection=connection).to_native()['generation_registration']
    inspect_observation, _ = _origin('trading.native_owner_write_journal', 'inspect_native_owner_write_observation')
    observation = inspect_observation(owner_observation).to_native()
    for key in ('generation_id', 'registration_ref', 'registry_namespace_sha256', 'database_identity', 'registry_identity'):
        if canonical(own[key]) != canonical(registration[key]) or canonical(observation['generation_registration'][key]) != canonical(registration[key]):
            raise ValueError('original spot owner physical generation differs')
    native_scope = observation['native_scope']
    if (any(canonical(native_scope[k]) != canonical(scope[k]) for k in _SCOPE)
            or native_scope['entry_id'] != entry_id or native_scope['symbol'] != symbol
            or native_scope['direction'] != direction):
        raise ValueError('original spot owner observation has another subject')
    state, exchange, pin = _entry(host, scope, entry_id, symbol, deadline)
    def body():
        sql = lambda statement, parameters=(): finance._sql(connection, deadline, statement, parameters)
        _initial(sql, observation)
        return _current(sql, scope, entry_id, symbol, observation, pin)
    result = finance._operation(connection, deadline, body, borrow=True)
    if result['state'] != 'ok':
        raise ValueError('original spot owner snapshot unavailable')
    again_state, again_exchange, again_pin = _entry(host, scope, entry_id, symbol, deadline)
    if again_state is not state or again_exchange is not exchange or canonical(again_pin) != canonical(pin):
        raise ValueError('original spot state changed during owner read')
    final_frame, _ = _preinsert(transaction_guard, connection, journal_capability, actual_params)
    if canonical(frame) != canonical(final_frame):
        raise ValueError('original spot financial frame changed')
    clock_after = _sample()[0]; after = time.monotonic_ns()
    if time.monotonic() >= deadline:
        raise ValueError('original spot owner read exceeded deadline')
    facts = dict(schema_version=2, kind='native_spot_owner_checkpoint_v2', scope=scope,
        entry_id=entry_id, symbol=symbol, direction=direction, generation_id=registration['generation_id'],
        journal_registration_ref=registration['registration_ref'], database_identity=registration['database_identity'],
        owner_write_observation=observation, claim=result['data'], state_entry_pin=pin,
        request_frame={key: frame[key] for key in ('request_frame_id', 'actual_params_sha256', 'frame_loaded_manifest_sha256')},
        observation=dict(monotonic_before_ns=before, monotonic_after_ns=after, clock_before=clock_before,
            clock_after=clock_after, first_ack_verified=False, snapshot_kind='original_save_trade_db_transaction'),
        verification_flags=dict(_FLAGS))
    facts['owner_checkpoint_sha256'] = digest(facts)
    validate_native_spot_owner_checkpoint(facts, registration=registration,
        scope=dict(scope, entry_id=entry_id, symbol=symbol, direction=direction), values=values)
    return facts, state, exchange, pin


def observe_native_spot_owner_checkpoint(host, *, connection, journal_capability,
        owner_journal_capability, owner_observation, expected_scope, entry_id, symbol,
        direction, deadline, transaction_guard, actual_params):
    """Observe the original transaction; never BEGIN/COMMIT/ROLLBACK it."""
    options = dict(connection=connection, journal_capability=journal_capability,
        owner_journal_capability=owner_journal_capability, owner_observation=owner_observation,
        expected_scope=expected_scope, entry_id=entry_id, symbol=symbol, direction=direction,
        deadline=deadline, transaction_guard=transaction_guard, actual_params=actual_params)
    try:
        facts, state, exchange, pin = _observe(host, **options)
    except (ValueError, TypeError):
        return NativeSpotOwnerUnavailable('native_spot_owner_epoch_or_state_unavailable')
    if len(_CHECKPOINTS) >= 256:
        return NativeSpotOwnerUnavailable('native_spot_owner_checkpoint_budget')
    checkpoint = NativeSpotOwnerCheckpoint(_SEAL)
    _CHECKPOINTS[checkpoint] = dict(pid=os.getpid(), thread=threading.get_ident(), host=host,
        state=state, exchange=exchange, pin=pin, options=options, raw=canonical(facts))
    return checkpoint


def inspect_native_spot_owner_checkpoint(checkpoint, *, connection=None, generation_id=None, transaction_guard=None):
    """A copied dictionary or an expired pre-INSERT frame is never a token."""
    value = _CHECKPOINTS.get(checkpoint) if type(checkpoint) is NativeSpotOwnerCheckpoint else None
    if value is None:
        raise ValueError('registered native spot owner checkpoint required')
    options = value['options']; facts = json.loads(value['raw'])
    if (value['pid'] != os.getpid() or value['thread'] != threading.get_ident()
            or connection is not None and connection is not options['connection']
            or generation_id is not None and generation_id != facts['generation_id']
            or transaction_guard is not options['transaction_guard']):
        raise ValueError('native spot owner checkpoint binding differs')
    # Revalidate immutable journal + mutable current claim in the SAME original
    # write txn; retain the original observation span and facts, never remint it.
    current, state, exchange, pin = _observe(value['host'], **options)
    if (state is not value['state'] or exchange is not value['exchange'] or canonical(pin) != canonical(value['pin'])
            or canonical(current['claim']) != canonical(facts['claim'])
            or canonical(current['owner_write_observation']) != canonical(facts['owner_write_observation'])):
        raise ValueError('native spot owner checkpoint current subject changed')
    return NativeSpotOwnerFacts(value['raw'])


def release_native_spot_owner_checkpoint(checkpoint):
    """Drop only this actor's references; no SQL or financial cleanup."""
    if type(checkpoint) is not NativeSpotOwnerCheckpoint:
        raise ValueError('native spot owner checkpoint required')
    value = _CHECKPOINTS.get(checkpoint)
    if value is None:
        return False
    if (value['pid'], value['thread']) != (os.getpid(), threading.get_ident()):
        raise ValueError('native spot owner checkpoint belongs to another actor')
    del _CHECKPOINTS[checkpoint]
    return True


def validate_native_spot_owner_checkpoint(value, *, registration, scope, values):
    """Closed data validation only: this never issues a native capability."""
    from trading.native_finance_receipt_contract import _shape, _equal, _scope, _hex, _text, _integer, _clock
    from trading.native_owner_write_receipt_contract import validate_native_owner_write_observation
    from trading.native_finance_journal import TRADE_COLUMNS
    from core.database import _trade_timestamp_db
    _shape(value, ('schema_version', 'kind', 'scope', 'entry_id', 'symbol', 'direction', 'generation_id',
        'journal_registration_ref', 'database_identity', 'owner_write_observation', 'claim', 'state_entry_pin',
        'request_frame', 'observation', 'verification_flags', 'owner_checkpoint_sha256'))
    version = value['schema_version']
    if type(version) is not int or (version, value['kind']) not in (
            (1, 'native_spot_owner_checkpoint_v1'), (2, 'native_spot_owner_checkpoint_v2')):
        raise ValueError('closed native spot owner checkpoint required')
    _scope(value['scope']); _equal(value['scope'], {key: scope[key] for key in _SCOPE})
    if scope['bot'] not in ('SPOT', 'TREND') or scope['mode'] != 'LIVE' or scope['market_type'] != 'spot' or scope['direction'] != 'LONG':
        raise ValueError('original LIVE spot owner subject required')
    for key in ('entry_id', 'symbol', 'direction'):
        _equal(value[key], scope[key])
    _equal(value['entry_id'], values['entry_id']); _equal(value['symbol'], values['symbol'])
    _equal(values['bot_name'], scope['bot']); _equal(values['is_sim'], 0); _equal(values['is_futures'], 0)
    if values['position_type'] not in (None, 'SPOT'):
        raise ValueError('original spot SQL position type required')
    for key, registration_key in (('generation_id', 'generation_id'), ('journal_registration_ref', 'registration_ref'), ('database_identity', 'database_identity')):
        _equal(value[key], registration[registration_key])
    owner = validate_native_owner_write_observation(value['owner_write_observation'])
    _equal(owner['generation_registration']['generation_id'], value['generation_id'])
    _equal(owner['generation_registration']['registration_ref'], value['journal_registration_ref'])
    _equal(owner['generation_registration']['database_identity'], value['database_identity'])
    _equal(owner['native_scope'], {**value['scope'], **{key: value[key] for key in ('entry_id', 'symbol', 'direction')}})
    claim = value['claim']
    claim_fields = ('bot_name', 'symbol', 'position_type', 'state', 'entry_id', 'extra_json_sha256', 'opened_at')
    _shape(claim, claim_fields if version == 1 else (*claim_fields, 'buy_time', 'buy_time_policy_ref'))
    if claim['state'] not in ('OPEN', 'CLAIMING') or claim['position_type'] != 'SPOT':
        raise ValueError('current original spot owner epoch unavailable')
    _equal(claim['bot_name'], scope['bot']); _equal(claim['symbol'], value['symbol']); _equal(claim['entry_id'], value['entry_id'])
    _hex(claim['extra_json_sha256']); _equal(claim['opened_at'], owner['claim_effect']['opened_at'])
    if version == 2:
        _text(claim['buy_time'], 64)
        _equal(_trade_timestamp_db(claim['buy_time'], 'original registry provisional buy time')[0], claim['buy_time'])
        policy = claim['buy_time_policy_ref']
        _shape(policy, (*_REGISTRY_TIME_ROLE, 'loaded_manifest_sha256'))
        for key, expected in _REGISTRY_TIME_ROLE.items():
            _equal(policy[key], expected)
        _hex(policy['loaded_manifest_sha256'])
    pin = value['state_entry_pin']
    _shape(pin, ('entry_id', 'buy_time', 'buy_price', 'original_amount', 'state_row_sha256', 'state_revision'))
    _equal(pin['entry_id'], value['entry_id']); _hex(pin['state_row_sha256']); _integer(pin['state_revision'])
    _text(pin['buy_time'], 64); _positive(pin['buy_price']); _positive(pin['original_amount'])
    _equal(pin['buy_price'], values['buy_price']); _equal(_trade_timestamp_db(pin['buy_time'], 'spot entry buy time')[0], values['buy_time'])
    frame = value['request_frame']
    _shape(frame, ('request_frame_id', 'actual_params_sha256', 'frame_loaded_manifest_sha256'))
    _hex(frame['request_frame_id'], 32); _hex(frame['frame_loaded_manifest_sha256'])
    _equal(frame['actual_params_sha256'], digest(tuple(values[key] for key in TRADE_COLUMNS)))
    observed = value['observation']
    _shape(observed, ('monotonic_before_ns', 'monotonic_after_ns', 'clock_before', 'clock_after', 'first_ack_verified', 'snapshot_kind'))
    _integer(observed['monotonic_before_ns']); _integer(observed['monotonic_after_ns'])
    if observed['monotonic_before_ns'] > observed['monotonic_after_ns'] or observed['first_ack_verified'] is not False or observed['snapshot_kind'] != 'original_save_trade_db_transaction':
        raise ValueError('original spot owner read interval required')
    _clock(observed['clock_before']); _clock(observed['clock_after'])
    if (owner['commit_ack_observation']['monotonic_sampled_ns'] > observed['monotonic_before_ns']
            or owner['read_observation']['monotonic_after_ns'] > observed['monotonic_before_ns']):
        raise ValueError('original spot owner write cannot follow its financial checkpoint')
    for clock in (observed['clock_before'], observed['clock_after']):
        if clock['status'] == 'known' and not (observed['monotonic_before_ns'] <= clock['monotonic_before_ns']
                <= clock['monotonic_after_ns'] <= observed['monotonic_after_ns']):
            raise ValueError('spot owner clock sample outside original observation interval')
    _equal(value['verification_flags'], _FLAGS)
    _equal(value['owner_checkpoint_sha256'], digest({key: item for key, item in value.items() if key != 'owner_checkpoint_sha256'}))
    return value
