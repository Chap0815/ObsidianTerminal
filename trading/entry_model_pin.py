"""Entry-bound DEV decision journal; decoded claims never authorize serving.

An explicit isolated DEV session opts an original caller into journalling.
The default caller route is unchanged. Legacy numeric snapshots retain their
original units as unknown. Bound serving requires a separate native consumer
qualification; an activation snapshot alone is deliberately insufficient.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import time

from shared_limits import normalize_gate_mode
from trading import expectancy_contract_codec as codec
from trading.profit_experiments import ExpectancyDecision, _finite_number, decide_net_expectancy

_SEAL = object()
_CURRENT = ContextVar('original_entry_model_context', default=None)
_BOTS = frozenset(('SPOT', 'TREND', 'FUTURES', 'FUTREND', 'CROSS'))
_SCALARS = ('allowed', 'shadow_allowed', 'expected_net_bps',
            'probability_positive', 'model_version', 'reason')


def _raw(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(',', ':'), allow_nan=False).encode('utf8')


def _hash(value):
    return hashlib.sha256(_raw(value)).hexdigest()


def _model_feature_snapshot(model, features):
    if type(features) is not dict:
        return None
    values = [_finite_number(features.get(name)) for name in model.feature_order]
    if any(value is None for value in values):
        return None
    return dict(zip(model.feature_order, values, strict=True)), _hash(dict(order=model.feature_order, values=values))


def _finalize(value):
    for field, preimage in codec.canonical_digest_preimages(value).items():
        value[field] = hashlib.sha256(preimage).hexdigest()
    return value


def _sample():
    # Existing original producer verifies the native function's globals, role,
    # loaded identity and measured clock. No epoch/as_of/OS-time substitute.
    import core.clock
    from trading.original_feature_observation import _sample as native_sample
    return native_sample()[0]


def _unknown_clock():
    return dict(status='unknown', lower_ms=None, upper_ms=None,
        monotonic_before_ns=None, monotonic_after_ns=None, process_nonce=None,
        clock_bound_kind=None, clock_loaded_manifest_sha256=None,
        reason_code='native_entry_model_clock_unavailable')


def _clock_span(start, end):
    if (start['status'] != 'known' or end['status'] != 'known'
            or start['process_nonce'] != end['process_nonce']
            or start['clock_loaded_manifest_sha256'] != end['clock_loaded_manifest_sha256']
            or start['monotonic_after_ns'] > end['monotonic_before_ns']
            or start['lower_ms'] > end['lower_ms']
            or start['upper_ms'] > end['upper_ms']):
        return _unknown_clock()
    return dict(start, upper_ms=end['upper_ms'],
                monotonic_after_ns=end['monotonic_after_ns'])


def _missing(mode):
    return ExpectancyDecision(allowed=mode != 'enforce', shadow_allowed=False,
        expected_net_bps=None, probability_positive=None, model_version='missing',
        reason='validated expectancy model unavailable')


@dataclass(frozen=True, slots=True)
class EntryModelOutcome:
    decision: ExpectancyDecision
    protocol_ready: bool
    protocol_state: str
    record_bytes: bytes | None
    record_observation_bytes: bytes | None

    def record(self):
        return None if self.record_bytes is None else json.loads(self.record_bytes)


@dataclass(frozen=True, slots=True)
class DevEntryModelSession:
    _seal: object
    pin_connection: object
    pin_authority: object
    scope_bytes: bytes
    source: str
    model_path: object
    model_connection: object
    model_authority: object
    deadline_seconds: float
    native_training_qualification: object = None
    native_consumer_profile: object = None
    native_feature_namespace: object = None

    @property
    def scope(self):
        return json.loads(self.scope_bytes)

    @property
    def scope_sha256(self):
        return hashlib.sha256(self.scope_bytes).hexdigest()


@dataclass(frozen=True, slots=True)
class EntryModelContext:
    _seal: object
    session: DevEntryModelSession
    entry_id: str
    caller_scope_bytes: bytes
    _host: object = field(repr=False, compare=False)
    _outcome: EntryModelOutcome | None = None
    _gate_mode: str | None = None
    _pending_record: bytes | None = None

    @property
    def outcome(self):
        return self._outcome

    @property
    def caller_scope(self):
        return json.loads(self.caller_scope_bytes)


class _NativeFeatureHandoffUnavailable(ValueError):
    pass


def authorize_dev_entry_model_session(*, pin_connection, pin_authority, scope,
        source='legacy', model_path=None, model_connection=None,
        model_authority=None, deadline_seconds=2.0,
        native_training_qualification=None, native_consumer_profile=None,
        native_feature_namespace=None):
    """Bind explicit native DEV capabilities, never paths from a model file."""
    from trading.entry_model_pin_store import DevPinAuthority
    if type(pin_authority) is not DevPinAuthority:
        raise ValueError('original DEV pin authority required')
    codec._tree(scope)
    codec._shape(scope, codec._DEFS['Scope'])
    if _hash(scope) != pin_authority.scope_sha256:
        raise ValueError('entry model session scope mismatch')
    if (type(source) is not str or source not in ('legacy', 'active')
            or type(deadline_seconds) not in (int, float)
            or not math.isfinite(deadline_seconds) or not 0 < deadline_seconds <= 10):
        raise ValueError('bounded native entry model session required')
    if source == 'active' and (model_connection is None or model_authority is None
                                or model_path is not None):
        raise ValueError('active selection requires explicit native model store')
    supplied = (native_training_qualification, native_consumer_profile, native_feature_namespace)
    probe_only=(native_training_qualification is None and native_consumer_profile is None
        and native_feature_namespace is not None)
    if probe_only:
        from trading.native_entry_namespace import DevNativeCaptureNamespace,_authorize_capture
        from core.original_receipt_handoff import inspect_dev_receipt_handoff
        if(source!='active'or scope['bot']not in('SPOT','TREND')or scope['market_type']!='spot'
                or scope['allowed_directions']!=['LONG']or type(native_feature_namespace)is not DevNativeCaptureNamespace):
            raise ValueError('raw-only DEV probe requires original SPOT/TREND capture namespace')
        _authorize_capture(native_feature_namespace)
        native=inspect_dev_receipt_handoff(native_feature_namespace.handoff)['receipt_scope']
        expected=dict(bot=scope['bot'],venue=scope['venue'],market_type=scope['market_type'],
            mode=scope['execution_mode'],account_scope=scope['account_scope'])
        if _raw(native)!=_raw(expected):raise ValueError('raw-only native capture scope differs')
    elif any(value is not None for value in supplied):
        if source != 'active' or any(value is None for value in supplied):
            raise ValueError('native model use requires all three explicit capabilities')
        from trading.native_model_consumer import inspect_native_consumer_profile
        inspect_native_consumer_profile(native_consumer_profile)
        if scope['consumer_policy_ref']['value'] != native_consumer_profile.sha256:
            raise ValueError('declared scope differs from native consumer policy')
    return DevEntryModelSession(_SEAL, pin_connection, pin_authority, _raw(scope),
        source, model_path, model_connection, model_authority, float(deadline_seconds), *supplied)


def prepare_entry_model_context(host, *, entry_id, symbol, direction, execution_mode):
    session = getattr(host, '_entry_model_pin_session', None)
    if session is None:
        return None
    if type(session) is not DevEntryModelSession or session._seal is not _SEAL:
        raise ValueError('explicit native DEV entry model session required')
    scope = session.scope
    bot = getattr(host, 'BOT_NAME', None)
    if (bot not in _BOTS or bot != scope['bot']
            or execution_mode != scope['execution_mode']
            or direction not in scope['allowed_directions']
            or scope['market_type'] != ('spot' if bot in ('SPOT', 'TREND') else 'swap')):
        raise ValueError('original entry caller differs from declared model scope')
    codec._shape(entry_id, codec._DEFS['Token'])
    codec._shape(symbol, codec._DEFS['Token'])
    caller = {key: scope[key] for key in ('bot', 'venue', 'market_type',
        'execution_mode', 'account_scope', 'consumer_policy_ref')}
    caller.update(symbol=symbol, direction=direction)
    codec._shape(caller, codec._DEFS['CallerScope'])
    if session.native_training_qualification is not None or session.native_feature_namespace is not None:
        native_mode = getattr(host, 'simulation', None)
        exchange = getattr(host, 'ex', None)
        if (type(native_mode) is not bool or ('SIM' if native_mode else 'LIVE') != execution_mode
                or getattr(exchange, 'id', None) != scope['venue']):
            raise ValueError('actual native host mode or venue differs from model scope')
    return EntryModelContext(_SEAL, session, entry_id, _raw(caller), host)


@contextmanager
def entry_model_decision_scope(context):
    if context is not None and (type(context) is not EntryModelContext
                                or context._seal is not _SEAL):
        raise ValueError('native entry model context required')
    current = _CURRENT.get()
    if current is not None and current is not context:
        raise ValueError('another original entry model decision is active')
    token = _CURRENT.set(context)
    try:
        yield context
    finally:
        _CURRENT.reset(token)


def current_entry_model_context():
    return _CURRENT.get()


def entry_model_protocol_ready(context):
    if context is None:
        return True
    if type(context) is not EntryModelContext or context._seal is not _SEAL:
        return False
    return context.outcome is not None and context.outcome.protocol_ready is True


def _outcome(context, decision, state, *, ready=False, record=None, observation=None):
    value = EntryModelOutcome(decision, ready, state,
        None if record is None else _raw(record),
        None if observation is None else _raw(observation))
    object.__setattr__(context, '_outcome', value)
    return decision


def _base_context(context, mode, interval, selection, qualified=None):
    artifact = None if qualified is None else qualified['artifact']
    return _finalize(dict(schema_version=1, kind='entry_model_decision_context_v1',
        entry_id=context.entry_id, caller_scope=context.caller_scope,
        gate_mode=mode, integration_mode='legacy_compatible' if
        selection['state'] == 'legacy_unbound' else 'bound_required',
        feature_observation_sha256=None if qualified is None else qualified['feature_observation']['feature_observation_sha256'],
        decision_policy=artifact['decision_policy'] if artifact is not None else dict(policy_id='existing_net_expectancy_defaults_v1',
            min_expected_net_bps=0.0, expected_value_operator='>',
            min_probability_positive=0.5, probability_operator='>=', output_unit=None),
        model_selection=selection, actual_model_decision_interval=interval,
        context_sha256='0' * 64))


def _selection(context, mode, model_path, features):
    session = context.session
    selection = dict(state='legacy_unbound', expected_scope_sha256=session.scope_sha256,
        artifact_sha256=None, contract_sha256=None, activation_generation=None,
        activation_event_sha256=None, model_read_observation_sha256=None, reason_code=None)
    if session.source == 'legacy':
        from trading.expectancy_runtime import load_expectancy_model
        if model_path is not None and session.model_path is not None and Path(model_path) != Path(session.model_path):
            raise ValueError('caller model path differs from pinned session')
        path = session.model_path if session.model_path is not None else model_path
        if path is None:
            from core.paths import DATA_DIR
            path = DATA_DIR / 'models' / f"{context.caller_scope['bot'].lower()}_expectancy.json"
        start = _sample()
        model = load_expectancy_model(path)
        interval = _clock_span(start, _sample())
        numeric = None if model is None else json.loads(_raw(asdict(model)))
        payload = dict(kind='legacy_numeric_model_snapshot_v1', numeric_payload=numeric,
            payload_sha256=None if numeric is None else _hash(numeric),
            actual_model_read_interval=interval)
        return selection, model, payload, 'legacy_model_units_unbound', None
    from trading.native_entry_namespace import (
        is_dev_native_capture_namespace, open_dev_native_capture_snapshots,
    )
    if is_dev_native_capture_namespace(session.native_feature_namespace):
        deadline = time.monotonic() + session.deadline_seconds
        try:
            # Original entry/pending pins were already checked by our caller.
            # Commit the actual producer closure before the sole current head
            # read; a missing handoff must never manufacture a snapshot row.
            with open_dev_native_capture_snapshots(session.native_feature_namespace,
                    entry_id=context.entry_id, deadline=deadline) as snapshots:
                return _active_selection(context, selection, features,
                    snapshots=snapshots, deadline=deadline)
        except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, TimeoutError) as error:
            raise _NativeFeatureHandoffUnavailable('current producer handoff unavailable') from error
    return _active_selection(context, selection, features)


def _active_selection(context, selection, features, *, snapshots=None, deadline=None):
    session = context.session
    next_deadline = lambda: deadline if deadline is not None else time.monotonic() + session.deadline_seconds
    from trading.expectancy_artifact_store import read_active_model_snapshot
    start = _sample()
    read_proof = None
    if session.native_training_qualification is None:
        snapshot = read_active_model_snapshot(session.model_connection,
            scope_sha256=session.scope_sha256, dev_authority=session.model_authority,
            deadline=next_deadline())
    else:
        from trading.native_original_model_read import read_original_model_snapshot
        from trading.native_training_qualification import _origin
        from types import ModuleType
        import sys
        matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
        codec_module=sys.modules.get('trading.loaded_code_identity')
        matcher_class=None if type(codec_module) is not ModuleType else vars(codec_module).get('FrozenFunction')
        if (type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
                or matcher.__globals__ is not vars(codec_module) or matcher.__defaults__ is not None
                or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
            raise ValueError('original model read matcher required')
        matcher_code=matcher.__code__
        issuer,issuer_binding=_origin('trading.native_original_model_read','read_original_model_snapshot')
        issuer_module=sys.modules.get('trading.native_original_model_read')
        if (type(issuer_module) is not ModuleType or vars(issuer_module).get('read_original_model_snapshot') is not issuer
                or issuer is not read_original_model_snapshot or matcher.__code__ is not matcher_code
                or vars(codec_module).get('FrozenFunction') is not matcher_class
                or vars(matcher_class).get('matches') is not matcher or matcher.__globals__ is not vars(codec_module)
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
                or type(issuer_binding) is not matcher_class or not matcher(issuer_binding,issuer)):
            raise ValueError('original model read issuer changed')
        snapshot, read_proof = issuer(context, read_active_model_snapshot,
            session.model_connection, scope_sha256=session.scope_sha256,
            dev_authority=session.model_authority, deadline=next_deadline())
        if (sys.modules.get('trading.native_original_model_read') is not issuer_module
                or vars(issuer_module).get('read_original_model_snapshot') is not issuer
                or sys.modules.get('trading.loaded_code_identity') is not codec_module
                or vars(codec_module).get('FrozenFunction') is not matcher_class
                or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
                or matcher.__globals__ is not vars(codec_module) or matcher.__defaults__ is not None
                or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
                or not matcher(issuer_binding,issuer)):
            read_proof=None
    native_result = snapshot.to_native()
    payload = dict(kind='native_model_snapshot_selection_v1', native_result=native_result,
        actual_model_read_interval=_clock_span(start, _sample()))
    if snapshots is not None and session.native_training_qualification is None:
        # An explicitly admitted DEV capture may prove current raw operands
        # without a fitted model. This is not a training/profile/serving grant.
        # It uses the SAME already pinned snapshots after the sole head read.
        from trading.native_entry_feature_source import read_native_entry_feature_source
        connections,receipt_scope=snapshots
        cutoff=_sample()
        if cutoff['status']=='known':
            raw_source=read_native_entry_feature_source(context._host,entry_id=context.entry_id,
                symbol=context.caller_scope['symbol'],direction=context.caller_scope['direction'],
                execution_mode=context.caller_scope['execution_mode'],connections=connections,
                expected_scope=receipt_scope,cutoff_ms=cutoff['upper_ms'])
        # Raw operands remain in their genuine native result and receipts.
        # Keep the existing model-selection wire's closed three-field schema.
    # A coherent native read is insufficient without genuine training,
    # current producer facts and the actual native consumer profile.
    selection.update(state='unavailable', reason_code='native_consumer_profile_unverified')
    reason = 'native_consumer_profile_unverified'
    if snapshot.state == 'snapshot':
        data = native_result['data']
        artifact = data['artifact']
        codec.decode_bound_expectancy_artifact(_raw(artifact))
        selection.update(artifact_sha256=data['active_artifact_sha256'],
            contract_sha256=artifact['contract_sha256'], activation_generation=data['generation'],
            activation_event_sha256=data['head_event_sha256'])
        if session.native_training_qualification is not None:
            try:
                from trading.native_entry_namespace import open_dev_native_entry_snapshots
                from trading.native_entry_feature_source import read_native_entry_feature_source
                from trading.native_model_consumer import qualify_native_model_use, build_model_read_observation
                if payload['actual_model_read_interval']['status'] != 'known':
                    raise ValueError('native model read clock unavailable')
                model_observation = build_model_read_observation(native_result,
                    artifact=artifact, observed_interval=payload['actual_model_read_interval'],
                    namespace_identity=session.model_authority.database_identity, read_proof=read_proof)
                reader = nullcontext(snapshots) if snapshots is not None else open_dev_native_entry_snapshots(
                    session.native_feature_namespace, deadline=next_deadline())
                with reader as (connections, receipt_scope):
                    cutoff = _sample()
                    if cutoff['status'] != 'known':
                        raise ValueError('native feature read clock unavailable')
                    feature = read_native_entry_feature_source(context._host,
                        entry_id=context.entry_id, symbol=context.caller_scope['symbol'],
                        direction=context.caller_scope['direction'],
                        execution_mode=context.caller_scope['execution_mode'],
                        connections=connections, expected_scope=receipt_scope, cutoff_ms=cutoff['upper_ms'])
                    parsed = codec.decode_bound_expectancy_artifact(_raw(artifact))
                    model, observation, _ = qualify_native_model_use(artifact=parsed,
                        training_qualification=session.native_training_qualification,
                        consumer_profile=session.native_consumer_profile, feature_source=feature,
                        features=features, caller_scope=context.caller_scope, entry_id=context.entry_id,
                        model_read_observation=model_observation, model_read_proof=read_proof)
                qualified = dict(artifact=artifact, feature_observation=observation.to_native(),
                    model_observation=model_observation.to_native())
                selection.update(state='bound_snapshot', reason_code=None,
                    model_read_observation_sha256=model_observation.content_digest)
                return selection, model, payload, 'native_model_contract_qualified', qualified
            except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, TimeoutError):
                reason = 'native_current_entry_or_model_contract_unavailable'
                selection['reason_code'] = reason
    else:
        reason = 'native_model_snapshot_' + snapshot.state
        selection['reason_code'] = reason
    return selection, None, payload, reason, None


def evaluate_entry_model_decision(context, *, bot_name, features, mode, model_path=None):
    """Reuse the durable original decision before reading any current model."""
    from trading.entry_model_pin_store import read_original_entry_model_pin
    if (type(context) is not EntryModelContext or context._seal is not _SEAL
            or context.session._seal is not _SEAL or context.caller_scope['bot'] != bot_name):
        raise ValueError('original entry model context mismatch')
    normalized = normalize_gate_mode(mode)
    if context._gate_mode is not None and context._gate_mode != normalized:
        raise ValueError('pinned original entry gate mode changed')
    object.__setattr__(context, '_gate_mode', normalized)
    if context.outcome is not None and context.outcome.protocol_ready:
        return context.outcome.decision
    if context._pending_record is not None:
        pending_core = json.loads(context._pending_record)['decision_core']
        original_decision = ExpectancyDecision(**{key: pending_core[key] for key in _SCALARS})
    else:
        original_decision = context.outcome.decision if context.outcome is not None else _missing(normalized)
    session = context.session
    deadline = lambda: time.monotonic() + session.deadline_seconds
    try:
        previous = read_original_entry_model_pin(session.pin_connection,
            entry_id=context.entry_id, scope_sha256=session.scope_sha256,
            dev_authority=session.pin_authority, deadline=deadline())
    except (sqlite3.Error, OSError, TimeoutError):
        return _outcome(context, original_decision, 'pin_read_error')
    if previous.state == 'recorded':
        result = previous.to_native()
        record = result['data']
        original = record['context']
        if (_raw(original['caller_scope']) != context.caller_scope_bytes
                or original['gate_mode'] != normalized):
            return _outcome(context, original_decision, 'original_entry_scope_conflict')
        if context._pending_record is not None:
            pending = json.loads(context._pending_record)
            if (record['context']['context_sha256'] != pending['context']['context_sha256']
                    or record['decision_core']['decision_sha256'] != pending['decision_core']['decision_sha256']):
                return _outcome(context, original_decision, 'original_entry_decision_conflict')
        decision = ExpectancyDecision(**{key: record['decision_core'][key] for key in _SCALARS})
        return _outcome(context, decision, 'existing_record_read', ready=True,
            record=record, observation=result['record_observation'])
    if previous.state != 'empty':
        return _outcome(context, original_decision, 'pin_read_' + previous.state)
    if context._pending_record is not None:
        return _persist_pending(context)
    # Freeze the strict vector before native I/O and qualification. The legacy
    # route retains the original input handling, including invalid values.
    decision_features = features
    if session.source == 'active':
        try:
            codec._tree(features)
            decision_features = json.loads(_raw(features))
        except (ValueError, TypeError, OverflowError):
            return _outcome(context, _missing(normalized), 'native_entry_vector_invalid')
    try:
        selection, model, selection_payload, reason, qualified = _selection(context, normalized, model_path, decision_features)
    except _NativeFeatureHandoffUnavailable:
        # No model was selected and no new decision was committed. A later
        # retry still starts with recovery of any existing/pending original pin.
        return _outcome(context, _missing(normalized), 'native_feature_handoff_unavailable')
    if (session.source == 'legacy' and model is not None and normalized == 'shadow'
            and bot_name == 'FUTURES' and context.caller_scope['execution_mode'] == 'SIM'):
        snapshot = _model_feature_snapshot(model, decision_features)
        if snapshot is not None:
            decision_features, digest = snapshot
            selection_payload.update(kind='legacy_numeric_model_snapshot_v2', consumed_features_sha256=digest)
    start = _sample()
    decision = _missing(normalized) if model is None else decide_net_expectancy(model, decision_features, mode=normalized)
    interval = _clock_span(start, _sample())
    if qualified is not None and interval['status'] != 'known':
        # Keep the actual snapshot for recovery without treating its score as
        # timely evidence when the decision clock lost its bound.
        reason = interval['reason_code']
        selection.update(state='unavailable', reason_code=reason, model_read_observation_sha256=None)
        decision = _missing(normalized)
        qualified = None
    document = _base_context(context, normalized, interval, selection, qualified)
    target = None if qualified is None else qualified['artifact']['target_contract']
    core = _finalize(dict(schema_version=1, kind='expectancy_decision_core_v1',
        entry_id=context.entry_id, context_sha256=document['context_sha256'],
        **asdict(decision), output_unit=None if target is None else target['output_unit'],
        label_basis=None if target is None else target['label_basis'],
        cost_policy=None if target is None else target['cost_policy'],
        availability_status='known' if qualified is not None else 'legacy_unbound' if session.source == 'legacy' else 'unavailable',
        reason_code=reason, decision_sha256='0' * 64))
    capsule = None
    if qualified is not None:
        capsule = _finalize(dict(schema_version=1, kind='entry_model_pin_capsule_v1',
            entry_id=context.entry_id, scope_sha256=session.scope_sha256,
            feature_observation_sha256=document['feature_observation_sha256'],
            **{key:selection[key] for key in ('artifact_sha256','contract_sha256',
                'activation_generation','activation_event_sha256','model_read_observation_sha256')},
            context_sha256=document['context_sha256'], decision_sha256=core['decision_sha256'],
            pin_sha256='0'*64))
        codec.tag_existing_expectancy_decision(decision, document,
            finalized_refs=dict(qualified, decision_core=core, pin_capsule=capsule))
    object.__setattr__(context, '_pending_record', _raw(dict(context=document,
        decision_core=core, selection_payload=selection_payload,
        capsule=capsule, finalized_refs=qualified)))
    return _persist_pending(context)


def _persist_pending(context):
    from trading.entry_model_pin_store import persist_original_entry_model_decision
    session = context.session
    pending = json.loads(context._pending_record)
    # BaseException can interrupt the native write before an Outcome exists.
    # The finalized original Core is the source of all six retry scalars.
    decision = ExpectancyDecision(**{key: pending['decision_core'][key] for key in _SCALARS})
    try:
        persisted = persist_original_entry_model_decision(session.pin_connection,
            request_id='entry-decision-' + _hash(dict(entry_id=context.entry_id, scope=session.scope_sha256)),
            context=pending['context'], decision_core=pending['decision_core'],
            capsule=pending.get('capsule'), finalized_refs=pending.get('finalized_refs'),
            selection_payload=pending['selection_payload'],
            dev_authority=session.pin_authority, deadline=time.monotonic() + session.deadline_seconds)
    except (sqlite3.Error, OSError, TimeoutError):
        return _outcome(context, decision, 'pin_persistence_error')
    result = persisted.to_native()
    ready = persisted.state in ('recorded', 'already_recorded')
    if ready:
        record = result['data']
        if (record['context']['context_sha256'] != pending['context']['context_sha256']
                or record['decision_core']['decision_sha256'] != pending['decision_core']['decision_sha256']
                or _raw(record['selection_payload']) != _raw(pending['selection_payload'])):
            return _outcome(context, decision, 'persisted_original_decision_mismatch')
    return _outcome(context, decision, 'pin_' + persisted.state, ready=ready,
        record=result.get('data') if ready else None,
        observation=result.get('record_observation') if ready else None)


def evaluate_original_spot_sim_shadow_entry(host,*,entry_id,symbol,features):
    """One original SIM-pass research/pin call, never a buy/sizing predicate."""
    import sys
    import threading
    from trading.native_training_qualification import _origin
    if getattr(host,'simulation',None)is not True or getattr(host,'BOT_NAME',None)not in('SPOT','TREND'):
        raise ValueError('native SIM research requires original Main/SameOwner spot domain')
    worker_recipient = None
    if threading.current_thread()is not threading.main_thread():
        # A generic worker or copied session is still forbidden. Only the
        # actual Main-registered original TREND Scan owns this native view.
        worker_role = ('trading.original_trend_worker_capture', '_current_original_trend_scan_model_recipient')
        receive_worker, worker_binding = _origin(*worker_role)
        worker_recipient = receive_worker(host)
    session=getattr(host,'_entry_model_pin_session',None)
    if(type(session)is not DevEntryModelSession or session._seal is not _SEAL or session.source!='active'
            or session.scope['execution_mode']!='SIM'or session.scope['market_type']!='spot'):
        raise ValueError('explicit original active SIM research session required')
    caller=('core.trend_bot','TrendBot._trend_buy_pass')if host.BOT_NAME=='TREND'else('core.spot_bot_scan','ScanMixin._try_open_trade')
    roles=(caller,('trading.native_entry_feature_source','_current_spot_entry_request'),
        ('trading.entry_model_pin','prepare_entry_model_context'),
        ('trading.entry_model_pin','entry_model_decision_scope.__wrapped__'),
        ('trading.expectancy_runtime','evaluate_runtime_expectancy'),
        ('trading.entry_model_pin','current_entry_model_context'),
        ('contextlib','_GeneratorContextManager.__enter__'),
        ('contextlib','_GeneratorContextManager.__exit__'))
    compiled={};heads={role:_origin(*role,compiled=compiled)for role in roles}
    code,namespace=heads[caller][0].__code__,heads[caller][0].__globals__
    scope_wrapper=entry_model_decision_scope
    generator=heads[roles[3]][0];generator_code=generator.__code__;generator_globals=generator.__globals__
    if getattr(scope_wrapper,'__wrapped__',None)is not generator:raise ValueError('original SIM scope wrapper changed')
    frame=sys._getframe(1);primary=None
    try:
        if(frame.f_code is not code or frame.f_globals is not namespace or frame.f_locals.get('self')is not host
                or frame.f_locals.get('entry_id')!=entry_id or frame.f_locals.get('expectancy_features')is not features
                or symbol!=str(frame.f_locals.get('sym'))+'/USDT'):
            raise ValueError('actual original SIM feature-pass caller/operands required')
        request=heads[roles[1]][0](host,entry_id)
        if request is None:raise ValueError('actual current original SIM capture route unavailable')
        if(request['capture'].host is not host or request['route']['scope']['mode']!='SIM'
                or request['route']['entry_id']!=entry_id):raise ValueError('actual SIM route scope differs')
        context=heads[roles[2]][0](host,entry_id=entry_id,symbol=symbol,direction='LONG',execution_mode='SIM')
        manager=scope_wrapper(context)
        if(getattr(manager,'gen',None)is None or manager.gen.gi_code is not generator_code
                or manager.gen.gi_frame is None or manager.gen.gi_frame.f_globals is not generator_globals
                or manager.gen.gi_frame.f_locals.get('context')is not context
                or type(manager).__enter__ is not heads[roles[6]][0]
                or type(manager).__exit__ is not heads[roles[7]][0]):
            raise ValueError('actual original SIM context generator/manager required')
        with manager as entered:
            if entered is not context or heads[roles[5]][0]()is not context:
                raise ValueError('actual original SIM model context was not entered')
            heads[roles[4]][0](bot_name=host.BOT_NAME,features=features,mode='shadow')
        return context  # Actual outcome/pin only; original strategy ignores its allowed value.
    except BaseException as error:primary=error;raise
    finally:
        del frame
        if worker_recipient is not None:
            try:
                current_worker, _ = _origin(*worker_role)
                if (current_worker is not receive_worker or not worker_binding.matches(current_worker)
                        or receive_worker(host)is not worker_recipient):
                    raise ValueError('original Scan-model recipient changed during entry')
            except BaseException as cleanup:
                if primary is None:raise
                try:BaseException.add_note(primary,'Scan-model recipient POST: '+type(cleanup).__name__)
                except BaseException:pass
        for role,(function,binding)in heads.items():
            try:
                current,_=_origin(*role,compiled={})
                if current is not function or not binding.matches(current):raise ValueError('original SIM research source changed')
            except BaseException as cleanup:
                if primary is None:raise
                try:BaseException.add_note(primary,'SIM research source POST: '+type(cleanup).__name__)
                except BaseException:pass
