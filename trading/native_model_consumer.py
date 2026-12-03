"""Native research-model contracts; JSON profiles never grant execution.

Consumer profiles bind the actual loaded source. Model qualification also
requires an original, live training handle and the actual current-entry raw
reader result. Account/source/promotion authority remains separate.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import importlib
import json
import os
from pathlib import Path
import sys
from types import ModuleType
import threading
from uuid import uuid4
from weakref import WeakKeyDictionary

from trading import expectancy_contract_codec as codec

_SEAL = object()
_PROFILES = WeakKeyDictionary()
_ROLES = (
    ('trading.entry_model_pin', 'evaluate_entry_model_decision'),
    ('trading.expectancy_runtime', 'evaluate_runtime_expectancy'),
    ('trading.profit_experiments', 'decide_net_expectancy'),
    ('trading.native_entry_feature_source', 'read_native_entry_feature_source'),
    ('trading.native_model_consumer', 'qualify_native_model_use'),
    ('trading.native_model_consumer', 'build_model_read_observation'),
    ('trading.native_original_model_read', 'read_original_model_snapshot'),
    ('trading.native_original_model_read', 'bind_original_model_read_document'),
    ('trading.native_original_model_read', 'inspect_original_model_read_document'),
    ('trading.expectancy_contract_codec', 'tag_existing_expectancy_decision'),
    ('trading.expectancy_contract_codec', '_causal_clock'),
)


def _raw(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(',', ':'), allow_nan=False).encode('utf8')


def _hash(value):
    return hashlib.sha256(_raw(value)).hexdigest()


def _finalize(value):
    for field, preimage in codec.canonical_digest_preimages(value).items():
        if field != 'artifact_sha256':
            value[field] = hashlib.sha256(preimage).hexdigest()
    for field, preimage in codec.canonical_digest_preimages(value).items():
        if field == 'artifact_sha256':
            value[field] = hashlib.sha256(preimage).hexdigest()
    return value


@dataclass(frozen=True, slots=True, weakref_slot=True, eq=False)
class NativeConsumerProfile:
    _seal: object
    _bytes: bytes

    @property
    def sha256(self):
        return hashlib.sha256(self._bytes).hexdigest()

    def to_native(self):
        return json.loads(self._bytes)

    def __reduce_ex__(self, protocol):
        raise TypeError('native consumer profiles cannot be deserialized')


def create_native_consumer_profile(*,domain='FUTREND'):
    from trading.native_training_qualification import _origin
    if len(_PROFILES) >= 128:
        raise ValueError('native consumer profile budget exceeded')
    if domain not in('FUTREND','TREND_SIM','SPOT_SIM','TREND_SIM_CLOSED_WORKER'):
        raise ValueError('closed native consumer domain required')
    closed_worker=domain=='TREND_SIM_CLOSED_WORKER'
    spot_sim=domain!='FUTREND'
    bindings, sources, roles, compiled = [], {}, [], {}
    root = Path(__file__).resolve().parents[1]
    selected_roles=_ROLES+((
        ('trading.entry_model_pin','evaluate_original_spot_sim_shadow_entry'),
        ('trading.native_entry_feature_source','_current_spot_entry_request'),
        ('trading.native_entry_feature_source','_read_spot_feature_source'),
        ('trading.native_entry_feature_source','_inspect_spot_feature_source'),
        ('core.original_feature_observation_reader','read_original_spot_preentry_features'),
        ('trading.original_spot_sim_training','_static_feature_contracts'),
        ('trading.original_spot_sim_training','build_original_spot_sim_artifact_template'),
        ('trading.expectancy_contract_codec','_spot_sim_domain_contract'))if spot_sim else())
    for module_name, name in selected_roles:
        function, binding = _origin(module_name, name, compiled)
        module = importlib.import_module(module_name)
        path = Path(module.__file__).resolve(strict=True)
        relative = path.relative_to(root).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        sources[relative] = digest
        roles.append(dict(module=module_name, qualname=name,
            loaded_manifest=binding.manifest, loaded_sha256=binding.sha256,
            source=relative, source_sha256=digest))
        bindings.append((module_name, name, function, binding))
    descriptor = dict(schema_version=1, kind='native_original_futrend_entry_consumer_profile_v1',
        bot='FUTREND', market_type='swap', allowed_directions=['LONG'],
        selection_policy='one_native_snapshot_original_entry_decision_v1',
        feature_schema='original_futrend_preentry_v1',
        missingness_policy='original_raw_known_required_v1', roles=roles,
        serving_authorized=False, account_truth_verified=False, source_authority_verified=False)
    if spot_sim:
        bot='TREND' if closed_worker else domain.removesuffix('_SIM')
        descriptor.update(kind='native_original_spot_sim_entry_consumer_profile_v1',bot=bot,
            market_type='spot',execution_mode='SIM',
            feature_schema='original_trend_preentry_v1'if bot=='TREND'else'original_spot_preentry_v1',
            target_domain='original_spot_sim_closed_worker_v1' if closed_worker else 'original_spot_sim_same_actor_v1')
        if closed_worker:
            descriptor['kind']='native_original_spot_sim_closed_worker_entry_consumer_profile_v1'
    profile = NativeConsumerProfile(_SEAL, _raw(descriptor))
    _PROFILES[profile] = (os.getpid(), threading.get_ident(), tuple(bindings), sources)
    return profile


def inspect_native_consumer_profile(profile):
    if type(profile) is not NativeConsumerProfile or profile._seal is not _SEAL or profile not in _PROFILES:
        raise ValueError('original native consumer profile identity required')
    pid, thread, bindings, sources = _PROFILES[profile]
    if (pid, thread) != (os.getpid(), threading.get_ident()):
        raise ValueError('native consumer profile left its process or thread')
    root = Path(__file__).resolve().parents[1]
    for name, digest in sources.items():
        if hashlib.sha256((root/name).read_bytes()).hexdigest() != digest:
            raise ValueError('native consumer source changed')
    for module_name, name, function, binding in bindings:
        current = getattr(importlib.import_module(module_name), name)
        if current is not function or not binding.matches(current):
            raise ValueError('native consumer loaded function changed')
    return profile.to_native()


def _fact(value, *, profile_id):
    return dict(status='known', value=value, evidence_refs=[dict(
        kind='known_compatibility_profile', id=profile_id, sha256=value,
        witness_sha256=None, namespace_identity_ref_sha256=None)], reason_code=None)


def native_artifact_template_from_report(report):
    """Pure projection; only the actual trainer can bind it to a native handle."""
    if report.get('kind')in('original_spot_sim_research_training_v1','original_spot_sim_closed_worker_research_training_v1'):
        from trading.original_spot_sim_training import build_original_spot_sim_artifact_template
        return build_original_spot_sim_artifact_template(report)
    from trading import original_futrend_artifact as original
    from trading.original_futrend_training import FEATURE_ORDER, FEATURE_SCHEMA, LABEL_BASIS
    scope = report['corpus']['scope']
    policy = report['corpus']['label_cost_policy']
    status, source, basis = original._COSTS[policy]
    unknown = lambda: original._unknown('native_template_not_a_qualification')
    declaration = dict(
        scope=dict(bot=scope['bot'], venue=scope['venue'], market_type=scope['market_type'],
            execution_mode=scope['mode'], account_scope=scope['account_scope'],
            allowed_directions=['LONG'], settlement_currency='USDT', consumer_policy_ref=unknown()),
        feature_contract=dict(feature_schema=FEATURE_SCHEMA, feature_order=list(FEATURE_ORDER),
            missingness_policy='original_raw_known_required_v1', training_raw_coverage=unknown(),
            features=[dict(name=name, unit=unit, producer_policy_ref=unknown(), window_contract=unknown())
                for name, unit in zip(FEATURE_ORDER, original._UNITS, strict=True)]),
        target_contract=dict(label_basis=LABEL_BASIS, output_unit=original._OUTPUT_UNIT,
            denominator_basis=original._DENOMINATOR, cost_policy=policy,
            cost_evidence_status=status, cost_evidence_source=source, cost_evidence_basis=basis,
            qualified_label_directions=['LONG'], cashflow_assembly_policy_ref=unknown(),
            cost_policy_ref=unknown(), direction_conditioning_policy_ref=unknown()),
        decision_policy=dict(policy_id='existing_net_expectancy_defaults_v1',
            min_expected_net_bps=0., expected_value_operator='>',
            min_probability_positive=.5, probability_operator='>=', output_unit=original._OUTPUT_UNIT))
    candidate = original.build_original_futrend_artifact_candidate(report, expected_contract=declaration)
    if candidate.artifact is None or report['schema_version'] != 2:
        raise ValueError('actual strict report has no original artifact template')
    return candidate.artifact.canonical_bytes


def qualify_original_futrend_artifact(candidate, *, training_qualification, consumer_profile):
    """Add native profile facts to a new artifact; leave the report unchanged."""
    from trading.native_training_qualification import inspect_native_training_qualification
    profile=inspect_native_consumer_profile(consumer_profile)
    parsed = codec.decode_bound_expectancy_artifact(candidate.canonical_bytes)
    supplied = parsed.to_native()
    if supplied['scope']['bot']=='FUTREND' and (
            profile.get('kind')!='native_original_futrend_entry_consumer_profile_v1'
            or profile.get('bot')!='FUTREND'or profile.get('market_type')!='swap'
            or profile.get('allowed_directions')!=['LONG']
            or profile.get('feature_schema')!='original_futrend_preentry_v1'
            or supplied['scope']['market_type']!='swap'or supplied['scope']['allowed_directions']!=['LONG']
            or supplied['feature_contract']['feature_schema']!='original_futrend_preentry_v1'):
        raise ValueError('native FTR consumer profile differs from artifact domain')
    facts = inspect_native_training_qualification(training_qualification,
        report_sha256=supplied['training_contract']['training_report_sha256'],
        dataset_sha256=supplied['training_contract']['dataset_sha256'],
        numeric_payload_sha256=supplied['payload_sha256']).to_native()
    template = codec.decode_bound_expectancy_artifact(_raw(facts['artifact_template']))
    artifact = template.to_native()
    native = facts['scope']
    scope = artifact['scope']
    for key, other in (('bot','bot'), ('venue','venue'), ('market_type','market_type'),
                       ('execution_mode','mode'), ('account_scope','account_scope')):
        if scope[key] != native[other]:
            raise ValueError('native training scope differs from artifact')
    closed_worker=facts.get('domain')=='original_spot_sim_closed_worker_v1'
    spot_sim=facts.get('domain')in('original_spot_sim_same_actor_v1','original_spot_sim_closed_worker_v1')
    if spot_sim:
        if (scope['bot']not in('SPOT','TREND')or scope['market_type']!='spot'or scope['execution_mode']!='SIM'
                or scope['allowed_directions']!=['LONG']or facts['allowed_directions']!=['LONG']
                or artifact['target_contract']['cost_policy']!=facts['cost_policy']
                or artifact['target_contract']['label_basis']!=facts['label_basis']
                or not codec._spot_sim_domain_contract(artifact)
                or profile.get('kind')!=('native_original_spot_sim_closed_worker_entry_consumer_profile_v1'
                    if closed_worker else 'native_original_spot_sim_entry_consumer_profile_v1')
                or profile.get('target_domain')!=facts['domain']
                or facts.get('worker_closed_audit_qualified')is not closed_worker
                or (closed_worker and scope['bot']!='TREND')
                or profile.get('bot')!=scope['bot']or profile.get('execution_mode')!='SIM'
                or profile.get('feature_schema')!=artifact['feature_contract']['feature_schema']):
            raise ValueError('native SIM training/consumer target differs')
    else:
        if (scope['bot'] != 'FUTREND' or scope['market_type']!='swap' or scope['allowed_directions'] != ['LONG']
                or artifact['feature_contract']['feature_schema']!='original_futrend_preentry_v1'
                or profile.get('kind')!='native_original_futrend_entry_consumer_profile_v1'
                or profile.get('bot')!='FUTREND'or profile.get('market_type')!='swap'
                or profile.get('allowed_directions')!=['LONG']
                or profile.get('feature_schema')!='original_futrend_preentry_v1'
                or facts['allowed_directions'] != ['LONG']
                or artifact['target_contract']['cost_policy'] != facts['cost_policy']
                or artifact['target_contract']['label_basis'] != facts['label_basis']):
            raise ValueError('native training target differs from artifact')
    coverage = artifact['feature_contract']['training_raw_coverage']
    if (coverage['status'] != 'known' or coverage['value']['unknown_rows'] != 0
            or coverage['value']['known_rows'] != facts['qualified_rows']
            or coverage['value']['producer_policy_id'] != (scope['bot'].lower()+'_raw_'if spot_sim else'futrend_raw_')+facts['raw_policy_sha256']):
        raise ValueError('native training cohort differs from artifact')
    profile_prefix='native_'+scope['bot'].lower()+'_sim_'if spot_sim else'native_futrend_'
    scope['consumer_policy_ref'] = _fact(consumer_profile.sha256,
        profile_id=profile_prefix+'entry_consumer_v1')
    for key in ('cashflow_assembly_policy', 'cost_policy', 'direction_conditioning_policy'):
        artifact['target_contract'][key+'_ref'] = _fact(facts['profileFacts'][key+'_sha256'],
            profile_id=profile_prefix+key+'_v1')
    artifact['training_contract']['known_writer_reader_profile_ref'] = _fact(
        facts['profileFacts']['writer_reader_profile_sha256'], profile_id=profile_prefix+'writer_reader_v1')
    result = codec.decode_bound_expectancy_artifact(_raw(_finalize(artifact)))
    if parsed.canonical_bytes not in (template.canonical_bytes, result.canonical_bytes):
        raise ValueError('artifact differs from the actual native training template')
    return result


def build_model_read_observation(native_result, *, artifact, observed_interval, namespace_identity, read_proof=None):
    """Describe the actual single M2 read, never a second pointer lookup."""
    data = native_result['data']
    witness = native_result['native_observation']
    if (native_result['state'] != 'snapshot' or native_result['owner_retained']
            or native_result['commit_status'] != 'not_attempted' or witness is None
            or witness['subject_sha256'] != data['head_event_sha256']
            or witness['observation_sha256'] != _hash({k:v for k,v in witness.items() if k!='observation_sha256'})
            or tuple(witness['database_identity']) != tuple(namespace_identity)
            or data['active_artifact_sha256'] != artifact['artifact_sha256']):
        raise ValueError('native model read witness differs from its snapshot')
    value = dict(schema_version=1, kind='native_model_observation_v1',
        observation_kind='activation_snapshot_read',
        subject_report_sha256=artifact['training_contract']['training_report_sha256'],
        subject_payload_sha256=artifact['payload_sha256'], subject_artifact_sha256=artifact['artifact_sha256'],
        subject_activation_event_sha256=data['head_event_sha256'], subject_scope_sha256=data['scope_sha256'],
        subject_generation=data['generation'], subject_pin_sha256=None,
        native_effect_ref=dict(kind='original_native_record', id='native-model-read-'+witness['observation_sha256'][:48],
            sha256=_hash(native_result), witness_sha256=witness['observation_sha256'],
            namespace_identity_ref_sha256=_hash(list(namespace_identity))),
        observed_interval=observed_interval, origin_first_ack_status='unknown', observation_sha256='0'*64)
    document=codec._document(_finalize(value), 'native_model_observation_v1')
    if read_proof is None:
        return document  # DATA builder remains neutral and independently usable.
    from trading.native_original_model_read import bind_original_model_read_document
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    matcher_module=sys.modules.get('trading.loaded_code_identity')
    matcher_class=None if type(matcher_module) is not ModuleType else vars(matcher_module).get('FrozenFunction')
    if (type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
            or matcher.__globals__ is not vars(matcher_module) or matcher.__defaults__ is not None
            or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
        raise ValueError('original model read matcher required')
    matcher_code=matcher.__code__
    callee,callee_binding=_origin('trading.native_original_model_read','bind_original_model_read_document')
    issuer_module=sys.modules.get('trading.native_original_model_read')
    if (type(issuer_module) is not ModuleType or vars(issuer_module).get('bind_original_model_read_document') is not callee
            or callee is not bind_original_model_read_document or matcher.__code__ is not matcher_code
            or vars(matcher_module).get('FrozenFunction') is not matcher_class
            or vars(matcher_class).get('matches') is not matcher or matcher.__globals__ is not vars(matcher_module)
            or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
            or type(callee_binding) is not matcher_class or not matcher(callee_binding,callee)):
        raise ValueError('original model read witness callee changed')
    callee(read_proof, document, native_result=native_result, artifact=artifact, observed_interval=observed_interval, namespace_identity=namespace_identity)
    if (sys.modules.get('trading.native_original_model_read') is not issuer_module
            or vars(issuer_module).get('bind_original_model_read_document') is not callee
            or sys.modules.get('trading.loaded_code_identity') is not matcher_module
            or vars(matcher_module).get('FrozenFunction') is not matcher_class
            or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
            or matcher.__globals__ is not vars(matcher_module) or matcher.__defaults__ is not None
            or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
            or not matcher(callee_binding,callee)):
        raise ValueError('original model read witness callee changed after call')
    return document


def qualify_native_model_use(*, artifact, training_qualification, consumer_profile,
        feature_source, features, caller_scope, entry_id, model_read_observation, model_read_proof=None):
    """Validate genuine evidence before the caller performs the original math."""
    from trading.native_entry_feature_source import inspect_native_entry_feature_source
    from trading.native_training_qualification import inspect_native_training_qualification
    inspect_native_consumer_profile(consumer_profile)
    parsed = codec.decode_bound_expectancy_artifact(artifact.canonical_bytes)
    a = parsed.to_native()
    if parsed.unresolved_paths or a['scope']['consumer_policy_ref']['value'] != consumer_profile.sha256:
        raise ValueError('native consumer or artifact contract unavailable')
    facts = inspect_native_training_qualification(training_qualification,
        report_sha256=a['training_contract']['training_report_sha256'],
        dataset_sha256=a['training_contract']['dataset_sha256'],
        numeric_payload_sha256=a['payload_sha256']).to_native()
    read = codec._document(model_read_observation, 'native_model_observation_v1').to_native()
    interval = read['observed_interval']
    if (read['observation_kind'] != 'activation_snapshot_read' or interval['status'] != 'known'
            or read['subject_artifact_sha256'] != a['artifact_sha256']
            or read['subject_report_sha256'] != facts['report_sha256']
            or read['subject_payload_sha256'] != facts['numeric_payload_sha256']
            or read['subject_scope_sha256'] != a['scope_sha256']):
        raise ValueError('native model read subjects or time unavailable')
    if any(facts[key]['monotonic_after_ns'] > interval['monotonic_before_ns']
           for key in ('fit_call_interval', 'report_observation_interval')):
        raise ValueError('native model was read before its actual fit/report completion')
    latest = datetime.fromisoformat(a['training_contract']['max_retained_label_available_utc'].replace('Z','+00:00'))
    elapsed = latest.astimezone(timezone.utc) - datetime(1970,1,1,tzinfo=timezone.utc)
    latest_us = (elapsed.days*86400+elapsed.seconds)*1_000_000+elapsed.microseconds
    if latest_us > interval['lower_ms']*1000:
        raise ValueError('model read precedes retained native label maturity')
    f = inspect_native_entry_feature_source(feature_source)
    if f is None:
        raise ValueError('native current-entry raw features unavailable')
    def same_current_feature_vector(left,right,names):
        import math
        # DATA operands, not receipt/hash identity. Preserve both original values.
        if(type(left)is not dict or type(right)is not dict
                or type(names)not in(list,tuple)or not names
                or any(type(name)is not str for name in names)or len(set(names))!=len(names)
                or set(left)!=set(names)or set(right)!=set(names)):
            raise ValueError('current native feature vector keys differ')
        for name in names:
            first,second=left[name],right[name]
            if(type(first)not in(int,float)or type(second)not in(int,float)
                    or type(first)is float and not math.isfinite(first)
                    or type(second)is float and not math.isfinite(second)
                    or first!=second):
                raise ValueError('current native feature vector numbers differ')
            if type(first)is float and type(second)is float:
                if first.hex()!=second.hex():raise ValueError('current native feature float encoding differs')
            elif type(first)is float or type(second)is float:
                floating=first if type(first)is float else second
                if floating==0 and floating.hex().startswith('-'):
                    raise ValueError('current native feature signed zero differs')

    coverage = a['feature_contract']['training_raw_coverage']['value']
    if (f['entry_id'] != entry_id or f['symbol'] != caller_scope['symbol']
            or f['direction'] != caller_scope['direction'] or f['execution_mode'] != caller_scope['execution_mode']
            or f['raw_policy_sha256'] != facts['raw_policy_sha256']
            or f['producer_policy_id'] != coverage['producer_policy_id']
            or _hash(f['producer_policy']) != facts['raw_policy_sha256']):
        raise ValueError('current original entry differs from native training cohort or vector')
    same_current_feature_vector(features,f['vector'],a['feature_contract']['feature_order'])
    expected = qualify_original_futrend_artifact(parsed,
        training_qualification=training_qualification, consumer_profile=consumer_profile)
    if expected.canonical_bytes != parsed.canonical_bytes:
        raise ValueError('artifact profile facts differ from actual native training')
    for key in ('bot','venue','market_type','execution_mode','account_scope','consumer_policy_ref'):
        if _raw(a['scope'][key]) != _raw(caller_scope[key]):
            raise ValueError('native model scope differs from original entry')
    raw_caller = f['raw_record']['observation']['caller_scope']
    for key in ('bot','venue','market_type','execution_mode','account_scope','symbol','direction'):
        if _raw(raw_caller[key]) != _raw(caller_scope[key]):
            raise ValueError('native retained producer scope differs from actual entry')
    if caller_scope['direction'] not in a['scope']['allowed_directions']:
        raise ValueError('native model direction differs from original entry')
    if facts.get('domain')in('original_spot_sim_same_actor_v1','original_spot_sim_closed_worker_v1'):
        from trading.original_spot_sim_training import _static_feature_contracts
        actual=_static_feature_contracts(f['raw_record']['observation'])
        declared=[dict(name=item['name'],unit=item['unit'],producer_policy_sha256=item['producer_policy_ref']['value'],
            window_contract=item['window_contract']['value'])for item in a['feature_contract']['features']]
        if _raw(actual)!=_raw(declared):raise ValueError('current original SIM static producer/window policy differs')
    # Require the original held read only after independent domain/vector vetoes.
    from trading.native_original_model_read import inspect_original_model_read_document
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    matcher_module=sys.modules.get('trading.loaded_code_identity')
    matcher_class=None if type(matcher_module) is not ModuleType else vars(matcher_module).get('FrozenFunction')
    if (type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
            or matcher.__globals__ is not vars(matcher_module) or matcher.__defaults__ is not None
            or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
        raise ValueError('original model read matcher required')
    matcher_code=matcher.__code__
    callee,callee_binding=_origin('trading.native_original_model_read','inspect_original_model_read_document')
    issuer_module=sys.modules.get('trading.native_original_model_read')
    if (type(issuer_module) is not ModuleType or vars(issuer_module).get('inspect_original_model_read_document') is not callee
            or callee is not inspect_original_model_read_document or matcher.__code__ is not matcher_code
            or vars(matcher_module).get('FrozenFunction') is not matcher_class
            or vars(matcher_class).get('matches') is not matcher or matcher.__globals__ is not vars(matcher_module)
            or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
            or type(callee_binding) is not matcher_class or not matcher(callee_binding,callee)):
        raise ValueError('original model read witness callee changed')
    callee(model_read_proof, model_read_observation, entry_id=entry_id)
    if (sys.modules.get('trading.native_original_model_read') is not issuer_module
            or vars(issuer_module).get('inspect_original_model_read_document') is not callee
            or sys.modules.get('trading.loaded_code_identity') is not matcher_module
            or vars(matcher_module).get('FrozenFunction') is not matcher_class
            or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
            or matcher.__globals__ is not vars(matcher_module) or matcher.__defaults__ is not None
            or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
            or not matcher(callee_binding,callee)):
        raise ValueError('original model read witness callee changed after call')
    observation = json.loads(_raw(f['raw_record']['observation']))
    # A new consumer observation of retained producer facts. The original raw
    # record and its historical consumer-unknown field remain untouched.
    observation['caller_scope'] = json.loads(_raw(caller_scope))
    observation['feature_observation_sha256'] = '0'*64
    observation = codec.decode_original_feature_observation(_raw(_finalize(observation)))
    return parsed.numeric_model, observation, facts
