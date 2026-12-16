"""Immutable isolated DEV decision records using the accepted M2 native owner.

Persistence witnesses a record, not the truth/authority of supplied model or
feature documents. The caller retains ownership of its thread-affine handle.
There are no default databases, model reads, evaluations or order calls here.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import math
import re
import sqlite3

from trading import expectancy_artifact_store as backend
from trading import expectancy_contract_codec as codec
from trading.profit_experiments import ExpectancyDecision, LinearExpectancyModel

_SEAL = object()
_SCALARS = ('allowed', 'shadow_allowed', 'expected_net_bps', 'probability_positive', 'model_version', 'reason')
_REF_KINDS = dict(artifact='bound_expectancy_artifact_v1',
    feature_observation='original_entry_feature_observation_v1', model_observation='native_model_observation_v1')
_MAX_SELECTION = 1024 * 1024
_MAX_RECORD = 2 * 1024 * 1024
_TABLES = {
    'entry_model_pin_meta_v1': 'CREATE TABLE entry_model_pin_meta_v1 (singleton INTEGER PRIMARY KEY CHECK(singleton=1), schema_version INTEGER NOT NULL CHECK(schema_version=1))',
    'entry_model_decisions_v1': 'CREATE TABLE entry_model_decisions_v1 (scope_sha256 TEXT NOT NULL, entry_id TEXT NOT NULL, record_sha256 TEXT NOT NULL UNIQUE, canonical_record BLOB NOT NULL, PRIMARY KEY(scope_sha256,entry_id))',
    'entry_model_decision_requests_v1': 'CREATE TABLE entry_model_decision_requests_v1 (request_id TEXT PRIMARY KEY, request_sha256 TEXT NOT NULL, scope_sha256 TEXT NOT NULL, entry_id TEXT NOT NULL, record_sha256 TEXT NOT NULL)',
}
_TRIGGERS = {}
for _table in _TABLES:
    for _action in ('UPDATE', 'DELETE'):
        _name = _table + '_no_' + _action.lower()
        _TRIGGERS[_name] = f"CREATE TRIGGER {_name} BEFORE {_action} ON {_table} BEGIN SELECT RAISE(ABORT,'immutable entry decision'); END"

_ACK_TABLE = 'entry_model_first_commit_ack_v1'
_ACK_SCHEMA = {
    _ACK_TABLE: f'CREATE TABLE {_ACK_TABLE} (record_sha256 TEXT PRIMARY KEY, canonical_ack BLOB NOT NULL)',
    **{f'{_ACK_TABLE}_no_{action.lower()}':
       f"CREATE TRIGGER {_ACK_TABLE}_no_{action.lower()} BEFORE {action} ON {_ACK_TABLE} BEGIN SELECT RAISE(ABORT,'immutable entry commit ack'); END"
       for action in ('UPDATE', 'DELETE')},
}


@dataclass(frozen=True)
class DevPinAuthority:
    _seal: object
    _native: backend.DevArtifactAuthority
    scope_sha256: str
    operations: frozenset


def authorize_dev_entry_pins(connection, *, workspace, fixture_root, scope_sha256,
        authorization_reference, operations=('initialize', 'persist', 'read')):
    if type(operations) not in (tuple, frozenset) or not operations or any(
            type(value) is not str or value not in ('initialize', 'persist', 'read') for value in operations):
        raise ValueError('closed entry-pin DEV operations required')
    scope = backend._digest(scope_sha256)
    mapping = dict(initialize='initialize', persist='stage', read='read')
    native = backend.authorize_dev_artifact_store(connection, workspace=workspace, fixture_root=fixture_root,
        scope_sha256=scope, operations=frozenset(mapping[value] for value in operations),
        authorization_reference=authorization_reference)
    return DevPinAuthority(_SEAL, native, scope, frozenset(operations))


def _authority(authority, operation):
    if (type(authority) is not DevPinAuthority or authority._seal is not _SEAL
            or operation not in authority.operations or authority.scope_sha256 != authority._native.scope_sha256):
        raise ValueError('explicit sealed DEV entry-pin authority required')
    return authority._native


@dataclass(frozen=True)
class EntryPinStoreResult:
    state: str
    canonical_bytes: bytes

    def to_native(self):
        return json.loads(self.canonical_bytes)

    @property
    def data(self):
        return self.to_native()['data']

    @property
    def native_observation(self):
        return self.to_native()['native_observation']


def _clone(value, *, maximum):
    count, active = [0, 0], set()
    def check(item, depth=0):
        count[0] += 1
        if depth > 32 or count[0] > 100000:
            raise ValueError('entry record tree budget exceeded')
        kind = type(item)
        if kind is str:
            count[1] += len(item)
            if count[1] > maximum:
                raise ValueError('entry record character budget exceeded')
            return
        if item is None or kind is bool:
            return
        if kind in (int, float):
            try:
                finite = math.isfinite(float(item))
            except OverflowError:
                finite = False
            if not finite:
                raise ValueError('entry record number must be finite')
            return
        if kind not in (dict, list, tuple) or id(item) in active:
            raise ValueError('entry record requires an acyclic plain tree')
        active.add(id(item))
        try:
            if kind is dict and any(type(key) is not str for key in item):
                raise ValueError('entry record keys must be strings')
            if kind is dict:
                count[1] += sum(len(key) for key in item)
                if count[1] > maximum:
                    raise ValueError('entry record key budget exceeded')
            for child in item.values() if kind is dict else item:
                check(child, depth + 1)
        finally:
            active.remove(id(item))
    check(value)
    raw = backend._raw(value)
    if len(raw) > maximum:
        raise ValueError('entry record byte budget exceeded')
    return json.loads(raw)


def _selection(value, context, core, scope):
    if value is None:
        return None
    value = _clone(value, maximum=_MAX_SELECTION)
    if type(value) is not dict or value.get('kind') not in (
            'legacy_numeric_model_snapshot_v1', 'legacy_numeric_model_snapshot_v2',
            'native_model_snapshot_selection_v1'):
        raise ValueError('closed original selection snapshot required')
    native_selection = value['kind'] == 'native_model_snapshot_selection_v1'
    expected = ({'kind', 'native_result', 'actual_model_read_interval'} if native_selection else
                {'kind', 'numeric_payload', 'payload_sha256', 'actual_model_read_interval'})
    if value['kind'] == 'legacy_numeric_model_snapshot_v2':
        expected.add('consumed_features_sha256')
        caller = context['caller_scope']
        digest = value.get('consumed_features_sha256')
        if (caller['bot'] != 'FUTURES' or caller['execution_mode'] != 'SIM' or context['gate_mode'] != 'shadow'
                or value.get('numeric_payload') is None or type(digest) is not str
                or re.fullmatch(r'[0-9a-f]{64}', digest) is None):
            raise ValueError('consumed feature digest requires original FUTURES SIM shadow model')
    if set(value) != expected or not native_selection and core['availability_status'] != 'legacy_unbound':
        raise ValueError('selection snapshot shape or legacy domain mismatch')
    clock = value['actual_model_read_interval']
    codec._tree(clock)
    codec._shape(clock, codec._DEFS['ClockInterval'])
    codec._facts_and_clocks(clock)
    decision = context['actual_model_decision_interval']
    if clock['status'] == decision['status'] == 'known':
        if (clock['lower_ms'] > decision['upper_ms'] or clock['process_nonce'] == decision['process_nonce']
                and clock['monotonic_after_ns'] > decision['monotonic_before_ns']):
            raise ValueError('legacy model snapshot was observed after its original decision')
    if native_selection:
        result = value['native_result']
        fields = {'kind', 'state', 'data', 'native_observation', 'owner_retained', 'commit_status',
                  'serving_authorized', 'account_truth_verified', 'source_authority_verified', 'runtime_model_changed'}
        if (type(result) is not dict or set(result) != fields or result['kind'] != 'dev_artifact_store_result_v1'
                or result['state'] not in ('snapshot', 'empty', 'unready', 'busy', 'unknown', 'unavailable')
                or type(result['owner_retained']) is not bool
                or result['commit_status'] not in ('not_attempted', 'rolled_back', 'unknown')
                or any(result[name] is not False for name in ('serving_authorized', 'account_truth_verified',
                    'source_authority_verified', 'runtime_model_changed'))):
            raise ValueError('native model snapshot envelope cannot grant serving authority')
        data = result['data']
        if data is not None:
            if (type(data) is not dict or set(data) != {'scope_sha256', 'generation', 'artifact',
                    'active_artifact_sha256', 'head_event_sha256', 'event'} or data['scope_sha256'] != scope
                    or type(data['generation']) is not int or not 0 <= data['generation'] < 2**63):
                raise ValueError('native snapshot data leaves its declared scope')
            if data['artifact'] is not None:
                artifact = codec._document(data['artifact'], 'bound_expectancy_artifact_v1').to_native()
                if artifact['artifact_sha256'] != data['active_artifact_sha256'] or artifact['scope_sha256'] != scope:
                    raise ValueError('native snapshot artifact contradicts its pointer')
            elif data['active_artifact_sha256'] is not None:
                raise ValueError('native snapshot pointer has no artifact')
        if result['state'] in ('snapshot', 'empty') and (data is None
                or result['commit_status'] != 'not_attempted' or result['owner_retained']):
            raise ValueError('successful native model read has inconsistent transaction state')
        if result['state'] == 'snapshot' and data['artifact'] is None:
            raise ValueError('native selected snapshot is missing its artifact')
        if data is not None:
            event = data['event']
            if data['generation'] == 0:
                if any(data[name] is not None for name in ('artifact', 'active_artifact_sha256', 'head_event_sha256', 'event')):
                    raise ValueError('native empty bootstrap contains an activation')
            elif (type(event) is not dict or event.get('event_sha256') != data['head_event_sha256']
                    or event.get('scope_sha256') != scope or event.get('new_generation') != data['generation']
                    or event.get('new_artifact_sha256') != data['active_artifact_sha256']
                    or event.get('event_sha256') != backend._hash({key: item for key, item in event.items()
                                                               if key != 'event_sha256'})):
                raise ValueError('native snapshot event contradicts its exact selected slot')
            if result['state'] == 'snapshot':
                selected = context['model_selection']
                for key, actual in (('artifact_sha256', data['active_artifact_sha256']),
                        ('activation_generation', data['generation']), ('activation_event_sha256', data['head_event_sha256']),
                        ('contract_sha256', data['artifact']['contract_sha256'])):
                    if selected[key] is not None and selected[key] != actual:
                        raise ValueError('native snapshot contradicts the original decision selection')
                if any(context['caller_scope'][key] != data['artifact']['scope'][key]
                        for key in ('bot', 'venue', 'market_type', 'execution_mode', 'account_scope')):
                    raise ValueError('native snapshot belongs to another caller domain')
        witness = result['native_observation']
        if witness is not None:
            fields = {'kind', 'observation_kind', 'subject_sha256', 'database_identity', 'process_nonce',
                'monotonic_before_ns', 'monotonic_after_ns', 'availability_status', 'lower_ms', 'upper_ms',
                'origin_first_ack_status', 'account_or_source_authority', 'observation_sha256'}
            if (type(witness) is not dict or set(witness) != fields
                    or witness['kind'] != 'dev_artifact_store_native_observation_v1'
                    or witness['observation_kind'] != 'read_read' or witness['account_or_source_authority'] is not False
                    or witness['origin_first_ack_status'] != 'unknown'
                    or witness['observation_sha256'] != backend._hash({key: item for key, item in witness.items()
                                                                   if key != 'observation_sha256'})
                    or data is not None and witness['subject_sha256'] != data['head_event_sha256']):
                raise ValueError('native selection witness is data, not a fabricated serving acknowledgement')
            identity = witness['database_identity']
            if (type(identity) is not list or len(identity) != 2 or any(type(item) is not int or item < 0 for item in identity)
                    or type(witness['process_nonce']) is not str or not witness['process_nonce']
                    or any(type(witness[key]) is not int for key in ('monotonic_before_ns', 'monotonic_after_ns'))
                    or not 0 <= witness['monotonic_before_ns'] <= witness['monotonic_after_ns']):
                raise ValueError('native model read witness lost its database or process identity')
            if witness['availability_status'] == 'known':
                if (any(type(witness[key]) is not int for key in ('lower_ms', 'upper_ms'))
                        or not 0 < witness['lower_ms'] <= witness['upper_ms'] < 2**63):
                    raise ValueError('invalid native model read witness time')
            elif witness['availability_status'] != 'unknown' or witness['lower_ms'] is not None or witness['upper_ms'] is not None:
                raise ValueError('unknown native model read witness cannot acquire time bounds')
        elif result['state'] in ('snapshot', 'empty'):
            raise ValueError('successful native model snapshot lost its observation')
        if context['model_selection']['state'] == 'bound_snapshot':
            selected = context['model_selection']
            if (result['state'] != 'snapshot' or (data['active_artifact_sha256'], data['generation'], data['head_event_sha256']) !=
                    (selected['artifact_sha256'], selected['activation_generation'], selected['activation_event_sha256'])):
                raise ValueError('bound selection payload is not the originally read model snapshot')
        return value
    payload = value['numeric_payload']
    if payload is None:
        if value['payload_sha256'] is not None:
            raise ValueError('missing legacy model cannot have a payload digest')
        return value
    fields = {'feature_order', 'coefficients', 'intercept', 'probability_scale', 'probability_intercept',
              'version', 'feature_means', 'feature_scales'}
    if type(payload) is not dict or set(payload) != fields or value['payload_sha256'] != backend._hash(payload):
        raise ValueError('legacy numeric snapshot shape or digest mismatch')
    for name in ('feature_order', 'coefficients', 'feature_means', 'feature_scales'):
        if type(payload[name]) is not list:
            raise ValueError('legacy numeric snapshot arrays required')
    if any(type(item) is not str for item in payload['feature_order']) or type(payload['version']) is not str:
        raise ValueError('legacy model names must retain strings')
    numbers = payload['coefficients'] + payload['feature_means'] + payload['feature_scales'] + [
        payload[name] for name in ('intercept', 'probability_scale', 'probability_intercept')]
    if any(type(number) not in (int, float) for number in numbers):
        raise ValueError('legacy model numbers cannot be coerced from strings or booleans')
    model = LinearExpectancyModel(**payload)
    if model.version != payload['version'] or model.version != core['model_version']:
        raise ValueError('legacy loaded model version differs from original decision')
    return value


def _record(scope, context, decision_core, capsule, finalized_refs, selection_payload):
    context = codec.validate_entry_model_decision_context(context).to_native()
    core = codec._document(decision_core, 'expectancy_decision_core_v1').to_native()
    pin = None if capsule is None else codec._document(capsule, 'entry_model_pin_capsule_v1').to_native()
    supplied = {} if finalized_refs is None else finalized_refs
    if type(supplied) is not dict or set(supplied) - (set(_REF_KINDS) | {'decision_core', 'pin_capsule', 'pin_persistence_observation'}):
        raise ValueError('closed entry decision reference set required')
    if supplied.get('pin_persistence_observation') is not None:
        raise ValueError('a pre-commit entry record cannot contain its persistence acknowledgement')
    for key, explicit, kind in (('decision_core', core, 'expectancy_decision_core_v1'),
                                ('pin_capsule', pin, 'entry_model_pin_capsule_v1')):
        if supplied.get(key) is not None and codec._document(supplied[key], kind).to_native() != explicit:
            raise ValueError('duplicated entry decision document conflicts')
    refs = {key: codec._document(value, _REF_KINDS[key]).to_native() for key, value in supplied.items()
            if key in _REF_KINDS and value is not None}
    expected_scope = context['model_selection']['expected_scope_sha256']
    if expected_scope is not None and expected_scope != scope or pin is not None and pin['scope_sha256'] != scope:
        raise ValueError('entry record leaves its separately authorized scope')
    if core['availability_status'] == 'legacy_unbound' and pin is not None:
        raise ValueError('legacy decision cannot acquire a bound pin')
    if pin is not None and set(refs) != set(_REF_KINDS):
        raise ValueError('bound pin requires its original artifact, feature and model-read documents')
    linked = dict(refs, decision_core=core)
    if pin is not None:
        linked['pin_capsule'] = pin
    existing = ExpectancyDecision(**{key: core[key] for key in _SCALARS})
    codec.tag_existing_expectancy_decision(existing, context, finalized_refs=linked)
    selection = _selection(selection_payload, context, core, scope)
    return _clone(dict(schema_version=1, kind='entry_model_decision_record_v1', entry_id=context['entry_id'],
        scope_sha256=scope, context=context, decision_core=core, capsule=pin,
        finalized_refs=refs, selection_payload=selection), maximum=_MAX_RECORD)


def _schema(connection, deadline, *, initialize=False):
    expected = {**_TABLES, **_TRIGGERS}
    rows = backend._sql(connection, deadline, 'SELECT name,sql FROM sqlite_master WHERE name IN (' +
        ','.join('?' for _ in expected) + ')', tuple(expected)).fetchall()
    actual = {row[0]: row[1] for row in rows}
    if not actual and initialize:
        for sql in expected.values():
            backend._sql(connection, deadline, sql)
        backend._sql(connection, deadline, 'INSERT INTO entry_model_pin_meta_v1 VALUES(1,1)')
        actual = expected
    if actual != expected:
        raise backend._Corrupt('entry decision schema is unavailable or inconsistent')
    names = backend._sql(connection, deadline,
        'SELECT name FROM sqlite_master WHERE type=? AND tbl_name IN (?,?,?)',
        ('trigger', *tuple(_TABLES))).fetchall()
    version = backend._sql(connection, deadline, 'SELECT * FROM entry_model_pin_meta_v1').fetchall()
    if {row[0] for row in names} != set(_TRIGGERS) or [tuple(row) for row in version] != [(1, 1)]:
        raise backend._Corrupt('entry decision schema version or guards changed')


def _read_record(connection, deadline, scope, entry_id):
    row = backend._sql(connection, deadline,
        'SELECT record_sha256,canonical_record FROM entry_model_decisions_v1 WHERE scope_sha256=? AND entry_id=?',
        (scope, entry_id)).fetchone()
    if row is None:
        return None
    if type(row[1]) is not bytes or len(row[1]) > _MAX_RECORD:
        raise backend._Corrupt('entry record bytes unavailable')
    try:
        stored = json.loads(row[1])
        if set(stored) != {'schema_version', 'kind', 'entry_id', 'scope_sha256', 'context',
                'decision_core', 'capsule', 'finalized_refs', 'selection_payload'}:
            raise ValueError('closed stored entry record required')
        checked = _record(scope, stored['context'], stored['decision_core'], stored['capsule'],
                          stored['finalized_refs'], stored['selection_payload'])
        if (checked != stored or stored['entry_id'] != entry_id or stored['scope_sha256'] != scope
                or row[1] != backend._raw(checked) or row[0] != backend._hash(checked)):
            raise ValueError('stored entry record index/digest mismatch')
        return {key: checked[key] for key in ('entry_id', 'scope_sha256', 'context', 'decision_core',
            'capsule', 'finalized_refs', 'selection_payload')} | {'record_sha256': row[0]}
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as error:
        raise backend._Corrupt('stored entry decision is inconsistent') from error


def _sample():
    import core.clock
    from trading.original_feature_observation import _sample as native_sample
    return native_sample()[0]


def _interval(start, end):
    if (start['status'] == end['status'] == 'known' and start['process_nonce'] == end['process_nonce']
            and start['clock_loaded_manifest_sha256'] == end['clock_loaded_manifest_sha256']
            and start['monotonic_after_ns'] <= end['monotonic_before_ns']
            and start['lower_ms'] <= end['lower_ms'] and start['upper_ms'] <= end['upper_ms']):
        result = dict(start)
        result.update(upper_ms=end['upper_ms'], monotonic_after_ns=end['monotonic_after_ns'])
        return result
    from trading.original_feature_observation import _unknown_clock
    return _unknown_clock()


def _finish(result, clock_start, *, first_commit_ack=None):
    native = result.to_native()
    data = native['data']
    if data is not None:
        data = dict(data)
        data.pop('artifact_preexisting', None)
        first_commit_ack = data.pop('first_commit_ack', first_commit_ack)
    observation = None
    if data is not None and data.get('capsule') is not None and native['state'] in ('recorded', 'already_recorded'):
        pin = data['capsule']
        first = native['state'] == 'recorded' and native['commit_status'] == 'acknowledged'
        observation = dict(schema_version=1, kind='native_model_observation_v1',
            observation_kind='pin_commit_ack' if first else 'existing_pin_read', subject_report_sha256=None,
            subject_payload_sha256=None, subject_artifact_sha256=pin['artifact_sha256'],
            subject_activation_event_sha256=pin['activation_event_sha256'], subject_scope_sha256=pin['scope_sha256'],
            subject_generation=pin['activation_generation'], subject_pin_sha256=pin['pin_sha256'],
            native_effect_ref=dict(kind='original_native_record', id=data['record_sha256'], sha256=data['record_sha256'],
                witness_sha256=None, namespace_identity_ref_sha256=None),
            observed_interval=_interval(clock_start, _sample()), origin_first_ack_status='observed' if first else 'unknown',
            observation_sha256='0' * 64)
        observation['observation_sha256'] = backend._hash({key: value for key, value in observation.items()
                                                        if key != 'observation_sha256'})
        codec._document(observation, 'native_model_observation_v1')
    output = dict(kind='dev_entry_model_decision_result_v1', state=native['state'], data=data,
        native_observation=observation, record_observation=native['native_observation'],
        first_commit_ack=first_commit_ack,
        commit_status=native['commit_status'], owner_retained=native['owner_retained'],
        serving_authorized=False, account_truth_verified=False, source_authority_verified=False,
        runtime_model_changed=False)
    return EntryPinStoreResult(output['state'], backend._raw(output))


def _ack_schema(connection, deadline, *, initialize=False):
    rows = backend._sql(connection, deadline, 'SELECT name,sql FROM sqlite_master WHERE name IN (?,?,?)',
                        tuple(_ACK_SCHEMA)).fetchall()
    actual = {row[0]: row[1] for row in rows}
    if not actual and initialize:
        for sql in _ACK_SCHEMA.values():
            backend._sql(connection, deadline, sql)
        return True
    if actual and actual != _ACK_SCHEMA:
        raise backend._Corrupt('entry commit acknowledgement schema differs')
    return bool(actual)


def _read_first_commit_ack(connection, deadline, digest):
    if not _ack_schema(connection, deadline):
        return None
    row = backend._sql(connection, deadline, f'SELECT canonical_ack FROM {_ACK_TABLE} WHERE record_sha256=?',
                       (digest,)).fetchone()
    if row is None:
        return None
    try:
        if type(row[0]) is not bytes or len(row[0]) > 4096:
            raise ValueError('invalid entry commit acknowledgement bytes')
        ack = json.loads(row[0])
        if (set(ack) != {'kind', 'record_sha256', 'observed_interval', 'native_ack', 'ack_sha256'}
                or ack['kind'] != 'futures_sim_entry_first_commit_ack_v1' or ack['record_sha256'] != digest
                or ack['ack_sha256'] != backend._hash({key: val for key, val in ack.items() if key != 'ack_sha256'})
                or backend._raw(ack) != row[0]):
            raise ValueError('entry commit acknowledgement differs from its indexed record')
        interval = ack['observed_interval']
        codec._tree(interval)
        codec._shape(interval, codec._DEFS['ClockInterval'])
        codec._facts_and_clocks(interval)
        if not _bounded_first_ack(ack['native_ack'], digest, interval):
            raise ValueError('entry commit acknowledgement has no bounded original native commit')
        return ack
    except (ValueError, TypeError, KeyError) as error:
        raise backend._Corrupt('entry commit acknowledgement is inconsistent') from error


def _bounded_first_ack(witness, digest, interval):
    return (interval['status'] == 'known'
            and witness['kind'] == 'dev_artifact_store_native_observation_v1'
            and witness['observation_kind'] == 'stage_commit_ack'
            and witness['origin_first_ack_status'] == 'observed'
            and witness['subject_sha256'] == digest
            and witness['account_or_source_authority'] is False
            and witness['availability_status'] == 'known'
            and interval['lower_ms'] <= witness['lower_ms'] <= witness['upper_ms'] <= interval['upper_ms']
            and interval['monotonic_before_ns'] <= witness['monotonic_before_ns']
            <= witness['monotonic_after_ns'] <= interval['monotonic_after_ns']
            and witness['observation_sha256'] == backend._hash({key: value for key, value in witness.items()
                                                              if key != 'observation_sha256'}))


def _store_first_commit_ack(connection, native, deadline, result, before, digest):
    original = result.to_native()
    if original['commit_status'] != 'acknowledged':
        return None, None
    witness = original['native_observation']
    interval = _interval(before, _sample())
    if not _bounded_first_ack(witness, digest, interval):
        return None, None
    ack = dict(kind='futures_sim_entry_first_commit_ack_v1', record_sha256=digest,
               observed_interval=interval, native_ack=witness)
    ack['ack_sha256'] = backend._hash(ack)

    def insert_ack():
        if not _ack_schema(connection, deadline):
            return 'legacy_schema', None, False, digest
        backend._sql(connection, deadline, f'INSERT INTO {_ACK_TABLE} VALUES(?,?)', (digest, backend._raw(ack)))
        return 'ack_saved', {}, True, digest

    try:
        write = backend._run(connection, native, 'stage', deadline, insert_ack)
    except (sqlite3.Error, OSError, TimeoutError):
        return None, None
    if write.to_native()['owner_retained']:
        return None, write
    return (ack if write.state == 'ack_saved' else None), None


def initialize_dev_entry_pins(connection, *, dev_authority, deadline):
    native = _authority(dev_authority, 'initialize')
    # M2's result formatter expects a mapping for new-commit metadata.
    def initialize():
        _schema(connection, deadline, initialize=True)
        _ack_schema(connection, deadline, initialize=True)
        return 'initialized', {}, True, None
    before = _sample()
    return _finish(backend._run(connection, native, 'initialize', deadline, initialize, initialize=True), before)


def persist_original_entry_model_decision(connection, *, request_id, context, decision_core,
        capsule=None, finalized_refs=None, selection_payload=None, dev_authority, deadline):
    native = _authority(dev_authority, 'persist')
    identity = backend._text(request_id, 128)
    record = _record(dev_authority.scope_sha256, context, decision_core, capsule, finalized_refs, selection_payload)
    encoded, digest = backend._raw(record), backend._hash(record)
    requested = backend._hash(dict(request_id=identity, record_sha256=digest))
    scope, entry = record['scope_sha256'], record['entry_id']
    def body():
        _schema(connection, deadline)
        prior = backend._sql(connection, deadline,
            'SELECT request_sha256,scope_sha256,entry_id,record_sha256 FROM entry_model_decision_requests_v1 WHERE request_id=?',
            (identity,)).fetchone()
        if prior is not None and tuple(prior) != (requested, scope, entry, digest):
            return 'conflict', None, False, digest
        existing = _read_record(connection, deadline, scope, entry)
        if existing is not None and existing['record_sha256'] != digest:
            return 'conflict', None, False, existing['record_sha256']
        if prior is not None:
            if existing is None:
                raise backend._Corrupt('entry request has no original record')
            return 'already_recorded', existing, False, digest
        if existing is None:
            cursor = backend._sql(connection, deadline, 'INSERT INTO entry_model_decisions_v1 VALUES(?,?,?,?)',
                                  (scope, entry, digest, encoded))
            if cursor.rowcount != 1:
                raise backend._Corrupt('entry decision insert did not affect exactly one row')
        backend._sql(connection, deadline, 'INSERT INTO entry_model_decision_requests_v1 VALUES(?,?,?,?,?)',
                     (identity, requested, scope, entry, digest))
        data = _read_record(connection, deadline, scope, entry)
        if existing is not None:
            data['artifact_preexisting'] = True
        return ('recorded' if existing is None else 'already_recorded'), data, True, digest
    before = _sample()
    result = backend._run(connection, native, 'stage', deadline, body)
    first_ack = None
    if result.state == 'recorded' and selection_payload is not None and selection_payload['kind'] == 'legacy_numeric_model_snapshot_v2':
        first_ack, retained = _store_first_commit_ack(connection, native, deadline, result, before, digest)
        if retained is not None:
            return _finish(retained, before)
    return _finish(result, before, first_commit_ack=first_ack)


def read_original_entry_model_pin(connection, *, entry_id, scope_sha256, dev_authority, deadline):
    native = _authority(dev_authority, 'read')
    entry, scope = backend._text(entry_id, 128), backend._digest(scope_sha256)
    if scope != dev_authority.scope_sha256:
        raise ValueError('entry read outside approved DEV scope')
    def body():
        _schema(connection, deadline)
        data = _read_record(connection, deadline, scope, entry)
        if data is not None and (data['selection_payload'] or {}).get('kind') == 'legacy_numeric_model_snapshot_v2':
            data['first_commit_ack'] = _read_first_commit_ack(connection, deadline, data['record_sha256'])
        return ('empty' if data is None else 'recorded'), data, False, None if data is None else data['record_sha256']
    before = _sample()
    return _finish(backend._run(connection, native, 'read', deadline, body, readonly=True), before)


def drain_dev_entry_pins(connection, *, close=False):
    return backend.drain_dev_artifact_store(connection, close=close)
