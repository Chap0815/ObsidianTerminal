"""Bounded saved model reviews and non-executable DEV request drafts.

Only the explicit observation function reads M2. File readers and presenters
operate on descriptive saved data; JSON never supplies a native capability.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
import re
import threading
import time
from weakref import WeakKeyDictionary

MAX_REVIEW_BYTES = 8192
_SEAL = object()
_OBSERVATIONS = WeakKeyDictionary()
_HEX = re.compile(r'[0-9a-f]{64}\Z')
_FLAGS = dict(research_only=True, promotion_eligible=False, runtime_model_changed=False,
              serving_authorized=False, source_authority_verified=False, account_truth_verified=False)
_FIELDS = set(('schema_version','kind','saved_at_utc','report','artifact','slot','dev_request_draft',
               'review_sha256', *_FLAGS))
_REPORT_FIELDS = set(('state','report_sha256','experiment_sha256','dataset_sha256','scope',
                      'dataset_as_of_utc','qualified_labels','fold_count','raw_coverage'))
_SCOPE_FIELDS = set(('bot','venue','market_type','execution_mode','account_scope_sha256'))
_SCOPE2_REPORT_FIELDS = _REPORT_FIELDS | {'scope2_candidate_status'}
_SCOPE2_CANDIDATE_STATES = {'not_requested', 'no_fitted_model', 'reader_profile_unavailable'}
_ARTIFACT_FIELDS = set(('contract_state','unresolved_count','artifact_sha256','scope_sha256',
    'contract_sha256','payload_sha256','output_unit','denominator_basis','label_basis','cost_policy',
    'allowed_directions','settlement_currency','consumer_policy_sha256','max_label_available_utc','features'))
_SLOT_FIELDS = set(('state','scope_sha256','generation','active_artifact_sha256','head_event_sha256',
    'prior_artifact_sha256','observation_sha256','namespace_sha256','native_clock_status','native_observed_upper_ms','read_recorded_at_utc'))
_DRAFT_FIELDS = set(('kind','state','action','scope_sha256','expected_generation',
    'expected_active_artifact_sha256','expected_head_event_sha256','new_artifact_sha256',
    'request_id','reason','source_observation_sha256','source_saved_at_utc','unavailable_reason',
    'executable','authority_granted'))


def _raw(value):
    return json.dumps(value, sort_keys=True, separators=(',',':'), ensure_ascii=False, allow_nan=False).encode('utf8')


def _hash(value):
    return hashlib.sha256(_raw(value)).hexdigest()


def _shape(value, fields):
    if type(value) is not dict or set(value) != fields:
        raise ValueError('closed saved model review fields required')


def _text(value, *, nullable=False, maximum=160):
    if nullable and value is None:return
    if (type(value) is not str or not 0 < len(value) <= maximum
            or value != value.strip() or any(ord(c)<32 or ord(c)==127 for c in value)):
        raise ValueError('bounded model review text required')


def _digest(value, *, nullable=False):
    if nullable and value is None:return
    if type(value) is not str or not _HEX.fullmatch(value):
        raise ValueError('canonical model review digest required')


def _count(value, *, nullable=False):
    if nullable and value is None:return
    if type(value) is not int or not 0 <= value <= 10**9:
        raise ValueError('bounded model review count required')


def _utc(value, *, nullable=False):
    if nullable and value is None:return
    _text(value, maximum=40)
    stamp=datetime.fromisoformat(value.replace('Z','+00:00'))
    if (stamp.tzinfo is None or stamp.utcoffset()!=timezone.utc.utcoffset(stamp)
            or stamp.isoformat().replace('+00:00','Z')!=value):
        raise ValueError('canonical review UTC required')


def _unknown_slot():
    return dict(state='unavailable',scope_sha256=None,generation=None,active_artifact_sha256=None,
        head_event_sha256=None,prior_artifact_sha256=None,observation_sha256=None,
        namespace_sha256=None,native_clock_status='unknown',native_observed_upper_ms=None,read_recorded_at_utc=None)


def _validate_slot(slot):
    _shape(slot,_SLOT_FIELDS)
    if slot['state'] not in ('snapshot','empty','unavailable') or slot['native_clock_status'] not in ('known','unknown'):
        raise ValueError('invalid saved slot state')
    for key in ('scope_sha256','active_artifact_sha256','head_event_sha256','prior_artifact_sha256','observation_sha256','namespace_sha256'):
        _digest(slot[key],nullable=True)
    _count(slot['generation'],nullable=True);_utc(slot['read_recorded_at_utc'],nullable=True)
    upper=slot['native_observed_upper_ms']
    if (slot['native_clock_status']=='known') != (type(upper) is int and 0 < upper < 2**63):
        raise ValueError('saved slot clock cannot acquire invented time')
    if slot['native_clock_status']=='unknown' and upper is not None:raise ValueError('unknown native clock has no UTC bound')
    if slot['state']=='unavailable':
        if slot!=_unknown_slot():raise ValueError('unavailable slot cannot claim a generation')
    else:
        if any(slot[k] is None for k in ('scope_sha256','generation','observation_sha256','namespace_sha256','read_recorded_at_utc')):
            raise ValueError('saved slot read evidence incomplete')
        if slot['state']=='empty' and slot['active_artifact_sha256'] is not None:
            raise ValueError('saved empty slot contains an active artifact')
        if slot['state']=='snapshot' and (slot['generation']<1 or slot['active_artifact_sha256'] is None or slot['head_event_sha256'] is None):
            raise ValueError('saved slot snapshot lost its exact head')
        if slot['state']=='empty':
            if slot['generation']==0 and any(slot[k] is not None for k in ('head_event_sha256','prior_artifact_sha256')):
                raise ValueError('bootstrap empty slot contains history')
            if slot['generation']>0 and slot['head_event_sha256'] is None:
                raise ValueError('historical empty slot lost its exact head')


def validate_original_model_review(value):
    _shape(value,_FIELDS)
    version = value['schema_version']
    if (
        type(version) is not int or version not in (1, 2)
        or value['kind'] != f'original_model_saved_review_v{version}'
    ):
        raise ValueError('unsupported saved model review')
    for key,expected in _FLAGS.items():
        if value[key] is not expected:raise ValueError('saved review cannot grant execution or authority')
    _utc(value['saved_at_utc']);r=value['report']
    if type(r)is not dict:raise ValueError('saved report summary required')
    scope = r.get('scope')
    _shape(scope, _SCOPE_FIELDS | {'scope_version'} if version == 2 else _SCOPE_FIELDS)
    spot_sim = (scope['bot'] in ('SPOT', 'TREND')
                and scope['market_type'] == 'spot' and scope['execution_mode'] == 'SIM')
    if version == 2:
        _shape(r, _SCOPE2_REPORT_FIELDS)
        if (
            type(scope['scope_version']) is not int or scope['scope_version'] != 2
            or scope['bot'] != 'FUTREND'
            or type(scope['venue']) is not str or not re.fullmatch(r'[a-z][a-z0-9_]{0,31}', scope['venue'])
            or scope['execution_mode'] != 'LIVE' or scope['market_type'] != 'swap'
            or type(r['scope2_candidate_status']) is not str
            or r['scope2_candidate_status'] not in _SCOPE2_CANDIDATE_STATES
            or value['artifact'] is not None or value['slot'] != _unknown_slot()
            or value['dev_request_draft'] is not None
        ):
            raise ValueError('Scope 2 is a research report without a model slot')
        _digest(scope['account_scope_sha256'])
        if (r['scope2_candidate_status'] == 'no_fitted_model' and r['state'] != 'corpus_only'
                or r['scope2_candidate_status'] == 'reader_profile_unavailable' and r['state'] != 'fitted'):
            raise ValueError('Scope 2 candidate status differs from the report')
    else:
        _shape(r, _SIM_REPORT_FIELDS if spot_sim else _REPORT_FIELDS)
    if r['state']not in(('corpus_only','fit_unready','fitted')if spot_sim else('corpus_only','fitted')):
        raise ValueError('unsupported original report state')
    for key in ('report_sha256','experiment_sha256','dataset_sha256'):_digest(r[key])
    _utc(r['dataset_as_of_utc']);_count(r['qualified_labels']);_count(r['fold_count'])
    for key in ('bot','venue'):_text(scope[key])
    if not spot_sim and(scope['bot']!='FUTREND' or scope['market_type']!='swap' or scope['execution_mode'] not in ('LIVE','SIM')):
        raise ValueError('original model review scope differs')
    _digest(scope['account_scope_sha256'],nullable=True)
    coverage=r['raw_coverage'];_shape(coverage,{'state','known_rows','unknown_rows','producer_policy_id'})
    if coverage['state'] not in ('known','unknown'):raise ValueError('invalid saved raw coverage')
    _count(coverage['known_rows'],nullable=True);_count(coverage['unknown_rows'],nullable=True);_text(coverage['producer_policy_id'],nullable=True)
    if coverage['state']=='unknown' and any(coverage[k] is not None for k in ('known_rows','unknown_rows','producer_policy_id')):
        raise ValueError('unknown raw coverage cannot claim known rows')
    if coverage['state']=='known' and any(coverage[k] is None for k in ('known_rows','unknown_rows','producer_policy_id')):
        raise ValueError('raw coverage lost its recorded counts')
    a=value['artifact']
    if a is not None:
        _shape(a,_ARTIFACT_FIELDS)
        if a['contract_state'] not in ('complete','incomplete'):raise ValueError('invalid artifact contract state')
        _count(a['unresolved_count'])
        for key in ('artifact_sha256','scope_sha256','contract_sha256','payload_sha256'):_digest(a[key])
        for key in ('output_unit','denominator_basis','label_basis','cost_policy','settlement_currency'):_text(a[key],nullable=True)
        _digest(a['consumer_policy_sha256'],nullable=True);_utc(a['max_label_available_utc'])
        if type(a['allowed_directions']) is not list or a['allowed_directions'] not in (['LONG'],['SHORT'],['LONG','SHORT']):
            raise ValueError('invalid saved artifact directions')
        if type(a['features']) is not list or not 1<=len(a['features'])<=64:raise ValueError('bounded feature summary required')
        for feature in a['features']:
            _shape(feature,{'name','unit','policy_sha256','window_known'})
            _text(feature['name']);_text(feature['unit'],nullable=True);_digest(feature['policy_sha256'],nullable=True)
            if type(feature['window_known']) is not bool:raise ValueError('invalid saved window knownness')
        if a['contract_state']=='incomplete' and (any(a[k] is not None for k in ('output_unit','denominator_basis','label_basis','cost_policy','consumer_policy_sha256'))
                or any(f['unit'] is not None or f['policy_sha256'] is not None or f['window_known'] for f in a['features'])):
            raise ValueError('incomplete artifact cannot acquire qualified units or policy')
    if spot_sim:_validate_sim_saved_summary(r,a)
    _validate_slot(value['slot'])
    if value['dev_request_draft'] is not None:
        d=value['dev_request_draft'];_validate_draft(d)
        for key,source in (('scope_sha256','scope_sha256'),('expected_generation','generation'),
                ('expected_active_artifact_sha256','active_artifact_sha256'),('expected_head_event_sha256','head_event_sha256'),
                ('source_observation_sha256','observation_sha256'),('source_saved_at_utc','read_recorded_at_utc')):
            if d[key]!=value['slot'][source]:raise ValueError('draft differs from its saved CAS observation')
        if d['state']=='ready_for_review':
            if d['unavailable_reason'] is not None:raise ValueError('ready draft has unresolved evidence')
            if (d['action']=='activate' and (a is None or a['contract_state']!='complete'
                    or a['scope_sha256']!=d['scope_sha256'] or a['artifact_sha256']!=d['new_artifact_sha256'])):
                raise ValueError('draft activation target differs from reviewed artifact')
            if d['action']=='rollback' and (d['new_artifact_sha256'] is None or d['new_artifact_sha256']!=value['slot']['prior_artifact_sha256']):
                raise ValueError('draft rollback target is not observed')
            if d['action']=='revoke' and d['new_artifact_sha256'] is not None:raise ValueError('revoke draft selects an artifact')
    _digest(value['review_sha256'])
    if value['review_sha256']!=_hash({k:v for k,v in value.items() if k!='review_sha256'}):raise ValueError('saved review digest mismatch')
    if len(_raw(value))>MAX_REVIEW_BYTES:raise ValueError('saved model review exceeds 8KiB')
    return json.loads(_raw(value))


def _finalize(value):
    value['review_sha256']=_hash({k:v for k,v in value.items() if k!='review_sha256'})
    return validate_original_model_review(value)


def _report_sha(report, *, compact=False):
    digest=hashlib.sha256();size=0;deadline=time.monotonic()+5
    separators=(',',':') if compact else None
    for text in json.JSONEncoder(sort_keys=True,ensure_ascii=False,allow_nan=False,separators=separators).iterencode(report):
        raw=text.encode('utf8');size+=len(raw)
        if size>16*1024**2 or time.monotonic()>deadline:raise ValueError('bounded original report export required')
        digest.update(raw)
    return digest.hexdigest()


def build_original_model_review(report, *, report_sha256, bound_result=None):
    """Project the actual original CLI export; never infer a model slot."""
    _digest(report_sha256)
    if type(report) is not dict:raise ValueError('review report differs from actual export bytes')
    sim_report=report.get('kind') in ('original_spot_sim_research_training_v1',
            'original_spot_sim_closed_worker_research_training_v1', 'original_spot_sim_worker_corpus_v1')
    compact_match=sim_report and _report_sha(report,compact=True)==report_sha256
    if not compact_match and _report_sha(report)!=report_sha256:raise ValueError('review report differs from actual export bytes')
    from trading.original_futrend_artifact import _clone_report, _validate_report
    report=_clone_report(report)
    if sim_report:
        return _build_sim_model_review(report,report_sha256,bound_result)
    _validate_report(report)
    for key in ('research_only','promotion_eligible','runtime_model_changed','source_authority_verified','account_truth_verified'):
        if report.get(key) is not _FLAGS[key]:raise ValueError('original report cannot grant model authority')
    corpus=report['corpus'];scope=corpus['scope']
    coverage=dict(state='unknown',known_rows=None,unknown_rows=None,producer_policy_id=None)
    raw=report.get('raw_training')
    if raw is not None:
        if raw!=corpus.get('raw_training'):raise ValueError('original raw basis differs from exported corpus')
        c=raw['coverage']
        if raw['state']=='qualified' and c['producer_policy_id'] is not None:
            coverage=dict(state='known',known_rows=c['known_rows'],unknown_rows=c['unknown_rows'],producer_policy_id=c['producer_policy_id'])
    artifact = None
    version = scope.get('scope_version', 1)
    candidate_status = 'not_requested'
    if bound_result is not None:
        from trading.original_futrend_artifact import ArtifactCandidateResult, build_original_futrend_artifact_candidate
        from trading.expectancy_contract_codec import decode_bound_expectancy_artifact
        if type(bound_result) is not ArtifactCandidateResult or bound_result.scope_version != version:
            raise ValueError('original artifact result needs the same scope version')
        if version == 2:
            if bound_result.artifact is not None:
                raise ValueError('Scope 2 has no bound artifact in model review')
            if bound_result.state == 'no_fitted_model':
                candidate_status = 'no_fitted_model'
            elif (
                bound_result.state == 'incomplete_contract'
                and bound_result.reason_codes == ('original_scope2_reader_profile_unavailable',)
            ):
                candidate_status = 'reader_profile_unavailable'
            else:
                raise ValueError('unrecognized Scope 2 candidate result')
        if bound_result.artifact is not None:
            parsed=decode_bound_expectancy_artifact(bound_result.artifact.canonical_bytes);a=parsed.to_native();t=a['training_contract']
            if (t['training_report_sha256']!=report['experiment_sha256'] or t['dataset_sha256']!=corpus['dataset_sha256']
                    or a['payload_sha256']!=_hash(report['model'])):raise ValueError('artifact differs from original report subjects')
            if any(a['scope'][left]!=scope[right] for left,right in (('bot','bot'),('venue','venue'),('market_type','market_type'),('execution_mode','mode'),('account_scope','account_scope'))):
                raise ValueError('artifact differs from actual report scope')
            projected=build_original_futrend_artifact_candidate(report,expected_contract={
                key:a[key] for key in ('scope','feature_contract','target_contract','decision_policy')})
            if projected.artifact is None:raise ValueError('artifact has no matching original report projection')
            expected=projected.artifact.to_native()
            compared=parsed.to_native()
            # Native qualification adds only these five profile references. Saved
            # descriptions never verify them or acquire their native authority.
            for section,key in (('scope','consumer_policy_ref'),
                    ('target_contract','cashflow_assembly_policy_ref'),('target_contract','cost_policy_ref'),
                    ('target_contract','direction_conditioning_policy_ref'),
                    ('training_contract','known_writer_reader_profile_ref')):
                compared[section][key]=expected[section][key]
            # Replacing the five references changes their derived digests only.
            for key in ('payload_sha256','scope_sha256','contract_sha256','artifact_sha256'):
                compared[key]=expected[key]
            if _raw(compared)!=_raw(expected):raise ValueError('artifact differs from original report semantics')
            complete=not parsed.unresolved_paths;target=a['target_contract'];f=a['feature_contract']
            artifact=dict(contract_state='complete' if complete else 'incomplete',unresolved_count=len(parsed.unresolved_paths),
                **{k:a[k] for k in ('artifact_sha256','scope_sha256','contract_sha256','payload_sha256')},
                **{k:target[k] if complete else None for k in ('output_unit','denominator_basis','label_basis','cost_policy')},
                allowed_directions=a['scope']['allowed_directions'],settlement_currency=a['scope']['settlement_currency'],
                consumer_policy_sha256=a['scope']['consumer_policy_ref']['value'] if complete else None,
                max_label_available_utc=t['max_retained_label_available_utc'],
                features=[dict(name=item['name'],unit=item['unit'] if complete else None,
                    policy_sha256=item['producer_policy_ref']['value'] if complete else None,
                    window_known=complete and item['window_contract']['status']=='known') for item in f['features']])
    saved=datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
    saved_scope = dict(bot=scope['bot'], venue=scope['venue'], market_type=scope['market_type'],
        execution_mode=scope['mode'],
        account_scope_sha256=None if scope['account_scope'] is None else _hash(scope['account_scope']))
    summary = dict(state=report['state'], report_sha256=report_sha256,
        experiment_sha256=report['experiment_sha256'], dataset_sha256=corpus['dataset_sha256'],
        scope=saved_scope, dataset_as_of_utc=corpus['as_of'], qualified_labels=corpus['qualified_labels'],
        fold_count=0 if report['state']=='corpus_only' else len(report['folds']), raw_coverage=coverage)
    if version == 2:
        saved_scope['scope_version'] = 2
        summary['scope2_candidate_status'] = candidate_status
    return _finalize(dict(schema_version=version, kind=f'original_model_saved_review_v{version}',
        saved_at_utc=saved, report=summary, artifact=artifact, slot=_unknown_slot(),
        dev_request_draft=None, **_FLAGS))


@dataclass(frozen=True,slots=True,weakref_slot=True,eq=False)
class DevModelSlotObservation:
    _seal: object
    _bytes: bytes

    def __reduce_ex__(self,protocol):raise TypeError('native slot observations cannot be copied or deserialized')


def observe_dev_model_slot(connection, *, dev_authority, scope_sha256, deadline):
    """Explicit genuine read-only M2 observation; no default database/path."""
    from trading import expectancy_artifact_store as models
    from trading.native_training_qualification import _origin
    if len(_OBSERVATIONS)>=128:raise ValueError('native slot observation budget exceeded')
    if (type(dev_authority) is not models.DevArtifactAuthority or dev_authority._connection is not connection
            or dev_authority.operations!=frozenset(('read',)) or dev_authority.scope_sha256!=scope_sha256):
        raise ValueError('explicit read-only DEV model capability required')
    models._authorize(connection,dev_authority,'read')
    if id(connection) in models._OWNERS:raise ValueError('native model owner is already occupied')
    owner=models._new_owner(connection);primary=None
    try:
        if (models._sql(connection,deadline,'PRAGMA query_only').fetchone()!=(1,)
                or models._sql(connection,deadline,'PRAGMA read_uncommitted').fetchone()!=(0,)):
            raise ValueError('isolated query-only model connection required')
    except BaseException as error:
        primary=error;raise
    finally:
        if not models.drain_dev_artifact_store(connection,close=False):
            owner['retained']=True
            if primary is not None:primary.add_note('Native model observation owner retained')
            else:raise ValueError('native model owner retained')
    function,binding=_origin('trading.expectancy_artifact_store','read_active_model_snapshot')
    result=function(connection,scope_sha256=scope_sha256,dev_authority=dev_authority,deadline=deadline).to_native()
    if not binding.matches(function):raise ValueError('native M2 reader changed')
    slot=_unknown_slot()
    if result['state'] in ('snapshot','empty') and not result['owner_retained']:
        data=result['data'];w=result['native_observation']
        if (data['scope_sha256']!=scope_sha256 or w is None or w['subject_sha256']!=data['head_event_sha256']
                or tuple(w['database_identity'])!=dev_authority.database_identity):raise ValueError('native saved slot witness differs')
        slot=dict(state=result['state'],scope_sha256=scope_sha256,generation=data['generation'],
            active_artifact_sha256=data['active_artifact_sha256'],head_event_sha256=data['head_event_sha256'],
            prior_artifact_sha256=None if data['event'] is None else data['event']['prior_artifact_sha256'],
            observation_sha256=w['observation_sha256'],namespace_sha256=_hash(w['database_identity']),
            native_clock_status=w['availability_status'],native_observed_upper_ms=w['upper_ms'],
            read_recorded_at_utc=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'))
    _validate_slot(slot)
    observation=DevModelSlotObservation(_SEAL,_raw(slot));_OBSERVATIONS[observation]=(os.getpid(),threading.get_ident())
    return observation


def with_model_slot_observation(review, observation):
    if (type(observation) is not DevModelSlotObservation or observation._seal is not _SEAL
            or _OBSERVATIONS.get(observation)!=(os.getpid(),threading.get_ident())):
        raise ValueError('original current-process DEV slot observation required')
    result=validate_original_model_review(review);slot=json.loads(observation._bytes)
    if result['artifact'] is None and slot['state']!='unavailable':raise ValueError('bound artifact scope needed for saved slot view')
    if result['artifact'] is not None and slot['state']!='unavailable' and slot['scope_sha256']!=result['artifact']['scope_sha256']:
        raise ValueError('slot observation belongs to another artifact domain')
    result['slot']=slot;result['dev_request_draft']=None
    result['saved_at_utc']=datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
    return _finalize(result)


def _validate_draft(value):
    _shape(value,_DRAFT_FIELDS)
    if (value['kind']!='dev_model_change_draft_v1' or value['state'] not in ('ready_for_review','unavailable')
            or value['action'] not in ('activate','rollback','revoke') or value['executable'] is not False or value['authority_granted'] is not False):
        raise ValueError('DEV draft cannot grant operations')
    for k in ('scope_sha256','expected_active_artifact_sha256','expected_head_event_sha256','new_artifact_sha256','source_observation_sha256'):_digest(value[k],nullable=True)
    _count(value['expected_generation'],nullable=True);_utc(value['source_saved_at_utc'],nullable=True)
    for k in ('request_id','reason'):_text(value[k])
    _text(value['unavailable_reason'],nullable=True)
    if value['state']=='ready_for_review' and (value['scope_sha256'] is None or value['expected_generation'] is None or value['source_observation_sha256'] is None):
        raise ValueError('draft has no observed CAS basis')


def draft_dev_model_change(review, *, action, request_id, reason, new_artifact_sha256=None):
    """Pure saved-observation draft; no stage/apply/revoke call is performed."""
    value=validate_original_model_review(review);slot=value['slot'];artifact=value['artifact']
    if action not in ('activate','rollback','revoke'):raise ValueError('closed DEV draft action required')
    _text(request_id);_text(reason);_digest(new_artifact_sha256,nullable=True)
    unavailable='slot_not_observed' if slot['state']=='unavailable' else None
    target=new_artifact_sha256
    if action=='activate':
        if artifact is None or artifact['contract_state']!='complete':unavailable=unavailable or 'artifact_contract_unavailable'
        elif slot['scope_sha256']!=artifact['scope_sha256']:unavailable=unavailable or 'artifact_scope_mismatch'
        elif target not in (None,artifact['artifact_sha256']):unavailable=unavailable or 'target_not_in_saved_review'
        target=artifact['artifact_sha256'] if artifact is not None and target is None else target
    elif action=='rollback':
        if target not in (None,slot['prior_artifact_sha256']):unavailable=unavailable or 'rollback_target_not_observed'
        target=slot['prior_artifact_sha256']
        if target is None:unavailable=unavailable or 'rollback_target_not_observed'
    else:
        if target is not None:raise ValueError('revoke draft cannot select an artifact')
    draft=dict(kind='dev_model_change_draft_v1',state='unavailable' if unavailable else 'ready_for_review',action=action,
        scope_sha256=slot['scope_sha256'],expected_generation=slot['generation'],
        expected_active_artifact_sha256=slot['active_artifact_sha256'],expected_head_event_sha256=slot['head_event_sha256'],
        new_artifact_sha256=target,request_id=request_id,reason=reason,source_observation_sha256=slot['observation_sha256'],
        source_saved_at_utc=slot['read_recorded_at_utc'],unavailable_reason=unavailable,executable=False,authority_granted=False)
    _validate_draft(draft);return draft


def with_dev_model_request_draft(review, *, action, request_id, reason, new_artifact_sha256=None):
    result=validate_original_model_review(review)
    result['dev_request_draft']=draft_dev_model_change(result,action=action,request_id=request_id,reason=reason,new_artifact_sha256=new_artifact_sha256)
    return _finalize(result)


_SIM_REPORT_FIELDS = _REPORT_FIELDS | {'modeled_training'}
_SIM_CONTROL_FIELDS = {'feature_order','min_train','test_size','purge_seconds','ridge',
    'calibration_fraction','min_calibration','grouping_policy','skip_unready_folds',
    'raw_feature_mode','raw_policy_sha256','final_as_of'}
_SIM_SUMMARY_FIELDS = {'label_basis','output_unit','denominator_basis','cost_policy',
    'target_domain_sha256','feature_schema','feature_order','fit_requested','controls',
    'fit_gaps','utc_day_groups','numeric_payload_sha256','trial_registration_sha256'}


def _sim_time(value):
    """Original SIM timestamps are explicit UTC; normalize only their suffix."""
    _text(value, maximum=40)
    if not value.isascii():raise ValueError('original SIM time must be ASCII UTC')
    stamp=datetime.fromisoformat(value.replace('Z','+00:00'))
    if (stamp.tzinfo is None or stamp.utcoffset()!=timezone.utc.utcoffset(stamp)
            or value not in (stamp.isoformat(),stamp.isoformat().replace('+00:00','Z'))):
        raise ValueError('original SIM time must be canonical aware UTC')
    return stamp


def _sim_target(scope):
    from trading.original_spot_cash_contract import original_spot_sim_training_target_domain
    return original_spot_sim_training_target_domain(scope)


def _sim_controls(controls, target):
    import math
    _shape(controls,_SIM_CONTROL_FIELDS)
    if (controls['feature_order']!=target['feature_order']
            or controls['grouping_policy']!='entry_utc_day_v1'
            or controls['skip_unready_folds']is not True
            or controls['raw_feature_mode']!='original_typed_required_v1'):
        raise ValueError('original SIM controls differ from modeled target')
    for name,minimum in (('min_train',30),('test_size',1),('min_calibration',20)):
        _count(controls[name])
        if controls[name]<minimum:raise ValueError('original SIM minimum controls unavailable')
    for name in ('purge_seconds','ridge','calibration_fraction'):
        value=controls[name]
        if type(value)not in(int,float)or not math.isfinite(value)or value<0:
            raise ValueError('finite original SIM controls required')
    if not .05<=controls['calibration_fraction']<=.5:
        raise ValueError('original SIM calibration control unavailable')
    _digest(controls['raw_policy_sha256'],nullable=True)
    return _sim_time(controls['final_as_of'])


def _sim_fit_state(state, requested, model_sha, trial_sha, gaps, controls, rows, groups):
    if type(requested)is not bool:raise ValueError('explicit original SIM fit state required')
    if state=='fitted':
        if (requested is not True or model_sha is None or trial_sha is None or gaps is not None
                or rows<controls['min_train']+controls['test_size'] or groups<3):
            raise ValueError('inconsistent original SIM fitted data')
    elif state in('corpus_only','fit_unready'):
        if model_sha is not None or trial_sha is not None:
            raise ValueError('unready SIM data cannot contain model or planned trial')
        if state=='corpus_only':
            if requested is not False or gaps is not None:raise ValueError('inconsistent SIM corpus-only data')
        else:
            _shape(gaps,{'actual_rows','required_rows','actual_UTC_day_groups','minimum_necessary_groups','reason'})
            for key in ('actual_rows','required_rows','actual_UTC_day_groups','minimum_necessary_groups'):_count(gaps[key])
            if (requested is not True or gaps['actual_rows']!=rows or gaps['actual_UTC_day_groups']!=groups
                    or gaps['required_rows']!=controls['min_train']+controls['test_size']
                    or gaps['minimum_necessary_groups']!=3
                    or gaps['reason']!='insufficient_real_campaign_rows_or_UTC_day_groups'
                    or rows>=gaps['required_rows']and groups>=3):
                raise ValueError('original SIM unready counts differ')
    else:raise ValueError('unsupported original SIM report state')


def _validate_sim_saved_summary(report, artifact):
    """Closed saved DATA domain; this cannot reconstruct native qualification."""
    scope=report['scope'];target=_sim_target(dict(bot=scope['bot'],venue=scope['venue'],
        market_type='spot',mode='SIM',account_scope=None))
    summary=report['modeled_training']
    domain = summary.get('training_domain')
    spot_worker = domain == 'original_spot_sim_worker_corpus_v1'
    worker = spot_worker or domain == 'original_spot_sim_closed_worker_v1'
    _shape(summary,_SIM_SUMMARY_FIELDS|{'training_domain','source_ownership_policy','durable_cross_process_qualified'} if worker else _SIM_SUMMARY_FIELDS)
    if worker and (scope['bot'] != ('SPOT' if spot_worker else 'TREND')
            or summary['source_ownership_policy']!='retained_worker_audit_metadata_v1'
            or summary['durable_cross_process_qualified']is not False
            or (spot_worker and (report['state'] != 'corpus_only' or summary['fit_requested'] is not False))):
        raise ValueError('saved closed-worker ownership metadata differs')
    expected=dict(label_basis='original_sim_modeled_quote_over_acquisition_v1',
        output_unit=target['label_unit'],denominator_basis=target['denominator_basis'],
        cost_policy=target['cost_policy_id'],target_domain_sha256=target['domain_sha256'],
        feature_schema=target['feature_schema'],feature_order=target['feature_order'])
    if any(summary[key]!=value for key,value in expected.items()):
        raise ValueError('saved SIM modeled cost domain differs')
    cutoff=_sim_controls(summary['controls'],target)
    if cutoff!=_sim_time(report['dataset_as_of_utc']):raise ValueError('saved SIM cutoff differs')
    coverage=report['raw_coverage'];raw_policy=summary['controls']['raw_policy_sha256']
    if coverage['state']=='known':
        if (raw_policy is None or coverage['known_rows']<report['qualified_labels']
                or coverage['producer_policy_id']!=scope['bot'].lower()+'_raw_'+raw_policy):
            raise ValueError('saved SIM raw coverage differs from retained cohort')
    elif report['qualified_labels']!=0 or raw_policy is not None:
        raise ValueError('unknown SIM raw coverage cannot qualify campaigns')
    for key in ('numeric_payload_sha256','trial_registration_sha256'):_digest(summary[key],nullable=True)
    gaps=summary['fit_gaps'];groups=summary['utc_day_groups'];_count(groups)
    if groups>report['qualified_labels']or (groups==0)!=(report['qualified_labels']==0):
        raise ValueError('saved SIM UTC group counts differ')
    _sim_fit_state(report['state'],summary['fit_requested'],summary['numeric_payload_sha256'],
        summary['trial_registration_sha256'],gaps,summary['controls'],report['qualified_labels'],groups)
    if report['state']!='fitted'and(artifact is not None or report['fold_count']!=0):
        raise ValueError('unready SIM review cannot acquire an artifact or folds')
    if report['state']=='fitted'and report['fold_count']<1:raise ValueError('saved SIM fitted folds missing')
    if artifact is not None:
        if (artifact['payload_sha256']!=summary['numeric_payload_sha256']
                or artifact['allowed_directions']!=['LONG']or artifact['settlement_currency']!='USDT'
                or _sim_time(artifact['max_label_available_utc'])>cutoff):
            raise ValueError('saved SIM artifact subjects differ')
        if artifact['contract_state']=='complete'and any(artifact[key]!=expected[key]
                for key in ('output_unit','denominator_basis','label_basis','cost_policy')):
            raise ValueError('saved SIM artifact cost policy differs')


def _validate_sim_report(report):
    """Validate retained original SIM report semantics without reading a DB."""
    import math
    from trading.original_futrend_artifact import _source_graph
    kind = report.get('kind')
    spot_worker = kind == 'original_spot_sim_worker_corpus_v1'
    worker = spot_worker or kind == 'original_spot_sim_closed_worker_research_training_v1'
    if ((not worker and kind != 'original_spot_sim_research_training_v1')
            or type(report.get('schema_version')) is not int or report['schema_version'] != 3):
        raise ValueError('unsupported original SIM report')
    common={'kind','schema_version','corpus','controls','sources','fit_requested','state','model',
        'trial_registration','same_actor_SIM_only','reader_compatibility','worker_closed_audit_qualified',
        'cash_label_qualified','account_truth_verified','source_authority_verified','serving_authorized',
        'runtime_model_changed','experiment_sha256'}
    if worker:common|={'training_domain','durable_cross_process_qualified'}
    extras={'fit_unready':{'fit_gaps'},'corpus_only':set(),'fitted':{'grouping_policy',
        'grouping_audit','final_grouping','folds','skipped_unready_folds','predictions','calibration'}}
    if report.get('state')not in extras or set(report)!=common|extras[report['state']]:
        raise ValueError('closed original SIM report fields required')
    _digest(report['experiment_sha256'])
    if report['experiment_sha256']!=_hash({k:v for k,v in report.items()if k!='experiment_sha256'}):
        raise ValueError('original SIM experiment digest differs')
    if(report['same_actor_SIM_only']is not (not worker)
            or type(report['worker_closed_audit_qualified'])is not bool
            or (not worker and report['worker_closed_audit_qualified']is not False)
            or (worker and (report['training_domain'] != (kind if spot_worker else 'original_spot_sim_closed_worker_v1')
                or report['durable_cross_process_qualified']is not False))
            or (spot_worker and (report['state'] != 'corpus_only' or report['fit_requested'] is not False))
            or any(report[key]is not False for key in('cash_label_qualified','account_truth_verified',
                'source_authority_verified','serving_authorized','runtime_model_changed'))):
        raise ValueError('original SIM report cannot grant native authority')
    corpus=report['corpus'];scope=corpus['scope'];target=_sim_target(scope)
    if worker and scope['bot'] != ('SPOT' if spot_worker else 'TREND'):
        raise ValueError('closed worker report bot differs from its SIM domain')
    if (corpus.get('kind')!='original_spot_sim_campaign_basis_v1'or type(corpus.get('schema_version'))is not int
            or corpus['schema_version']!=1 or corpus.get('target_domain')!=target
            or corpus.get('mode')!='original_typed_required_v1'or corpus.get('grouping_policy')!='entry_utc_day_v1'
            or corpus.get('original_model_ratio_recomputed')is not False):
        raise ValueError('original SIM corpus target differs')
    for key in('offline_worker_health_qualified','native_training_qualified','cash_label_qualified','serving_authorized','full_goal_complete'):
        if corpus.get(key)is not False:raise ValueError('saved SIM corpus cannot grant authority')
    cutoff=_sim_controls(report['controls'],target)
    epoch=datetime(1970,1,1,tzinfo=timezone.utc);elapsed=cutoff-epoch
    micros=(elapsed.days*86400+elapsed.seconds)*1000000+elapsed.microseconds
    if micros<=0 or micros%1000:raise ValueError('original SIM cutoff must preserve integer UTC milliseconds')
    as_of_ms=micros//1000;_digest(corpus['raw_policy_sha256'],nullable=True)
    if report['controls']['raw_policy_sha256']!=corpus['raw_policy_sha256']:raise ValueError('original SIM source cohort differs')
    projections=corpus['campaign_projections'];raw_rows=corpus['raw_rows'];coverage=corpus['coverage']
    if type(projections)is not list or type(raw_rows)is not list or max(len(projections),len(raw_rows))>4096:
        raise ValueError('bounded original SIM campaign data required')
    _shape(coverage,{'known_rows','unknown_rows','raw_known_rows'})
    for value in coverage.values():_count(value)
    _count(corpus['modeled_campaign_rows'])
    if worker and report['worker_closed_audit_qualified']is not (report['fit_requested']is True and corpus['modeled_campaign_rows']>0):
        raise ValueError('closed worker report completion metadata differs')
    if (corpus['modeled_campaign_rows']!=len(projections)or coverage['known_rows']!=len(projections)
            or coverage['raw_known_rows']!=len(raw_rows)
            or not coverage['known_rows']<=coverage['raw_known_rows']<=coverage['known_rows']+coverage['unknown_rows']
            or corpus.get('state')!=('sim_campaigns_recorded'if projections else'raw_recorded_cash_unready'if raw_rows else'unready')):
        raise ValueError('original SIM campaign coverage differs')
    if raw_rows:_digest(corpus['raw_policy_sha256'])
    from trading.original_raw_training import original_spot_feature_domain
    feature_domain=original_spot_feature_domain(scope)
    if _raw(corpus['feature_domain'])!=_raw(feature_domain):raise ValueError('original SIM feature domain differs')
    if raw_rows:
        policy=corpus['producer_policy'];_shape(policy,{'scope','feature_domain','upstream_policy'})
        if (_raw(policy['scope'])!=_raw(scope)or _raw(policy['feature_domain'])!=_raw(feature_domain)
                or _hash(policy)!=corpus['raw_policy_sha256']):
            raise ValueError('original SIM producer policy digest differs')
    elif corpus['producer_policy']is not None:raise ValueError('unknown SIM source policy cannot be invented')
    rows={row['entry_id']:row for row in raw_rows}
    if len(rows)!=len(raw_rows):raise ValueError('duplicate retained SIM raw entry')
    seen=set();groups=set()
    for proof in projections:
        _digest(proof['campaign_sha256'])
        if _hash({k:v for k,v in proof.items()if k!='campaign_sha256'})!=proof['campaign_sha256']:
            raise ValueError('original SIM campaign digest differs')
        row=proof['grouped_label_row'];_shape(row,{'candidate_time','decision_lower_time','label_closed_time',
            'label_available_time','entry_id','cluster_id','features','net_return_bps'})
        entry=row['entry_id'];_text(entry);_text(row['cluster_id'])
        if entry in seen or entry not in rows:raise ValueError('original SIM entry join differs')
        seen.add(entry);groups.add(row['cluster_id']);raw=rows[entry]
        times=[_sim_time(row[key])for key in('decision_lower_time','candidate_time','label_closed_time','label_available_time')]
        if (not times[0]<=times[1]<=times[2]<=times[3]<=cutoff or times[0].date()!=times[1].date()
                or row['cluster_id']!='utc-day:'+times[1].strftime('%Y-%m-%d')):
            raise ValueError('original SIM UTC maturity differs')
        if (proof['scope']!=scope or proof['entry_id']!=entry or proof['cluster_id']!=row['cluster_id']
                or proof['target_domain']!=target or proof['raw_policy_sha256']!=corpus['raw_policy_sha256']
                or any(proof[key]!=row[key]for key in('candidate_time','decision_lower_time','label_closed_time','label_available_time'))
                or proof['grouped_label_row_sha256']!=_hash(row)):
            raise ValueError('original SIM projection subjects differ')
        for field,wanted in (('cost_policy_id',target['cost_policy_id']),('denominator_basis',target['denominator_basis']),('label_unit',target['label_unit'])):
            if proof[field]!=wanted:raise ValueError('original SIM projection cost differs')
        if any(proof[key]is not False for key in('cash_label_qualified','native_training_qualified','serving_authorized')):
            raise ValueError('original SIM projection cannot grant authority')
        if (type(row['net_return_bps'])is not float or not math.isfinite(row['net_return_bps'])
                or row['features']!=[dict(name=name,value=raw['vector'][name])for name in target['feature_order']]
                or raw['raw_policy_sha256']!=corpus['raw_policy_sha256']
                or type(raw['available_by_ms'])is not int or not 0<raw['available_by_ms']<=as_of_ms):
            raise ValueError('original SIM retained vector or availability differs')
        from trading.expectancy_contract_codec import decode_original_feature_observation
        parsed=decode_original_feature_observation(_raw(raw['normalized_feature_observation']))
        if parsed.content_digest!=raw['feature_observation_sha256']or parsed.content_digest!=proof['raw_normalized_observation_sha256']:
            raise ValueError('original SIM normalized source digest differs')
        observation=parsed.to_native();caller=observation['caller_scope']
        if (observation['entry_id']!=entry or observation['feature_schema']!=target['feature_schema']
                or observation['feature_order']!=target['feature_order']or caller['direction']!='LONG'
                or not caller['symbol'].endswith('/USDT')
                or any(item['producer_policy_ref']['status']!='known'
                    or item['producer_policy_ref']['value']!=_hash(corpus['producer_policy']['upstream_policy'])
                    for item in observation['features'])
                or any(caller[left]!=scope[right]for left,right in(('bot','bot'),('venue','venue'),
                    ('market_type','market_type'),('execution_mode','mode'),('account_scope','account_scope')))
                or _raw({item['name']:item['derived_scalar']for item in observation['features']})!=_raw(raw['vector'])):
            raise ValueError('original SIM normalized entry scope/vector differs')
    dataset=dict(scope=scope,as_of_ms=as_of_ms,target_domain=target,
        raw_policy_sha256=corpus['raw_policy_sha256'],campaign_proofs=projections)
    _digest(corpus['dataset_sha256'])
    if _hash(dataset)!=corpus['dataset_sha256']:raise ValueError('original SIM dataset digest differs')
    _source_graph(report['sources'])
    compatibility=report['reader_compatibility']
    if report['fit_requested']is True:
        _shape(compatibility,{'schema_version','kind','profile_id','reader_sha256','trainer_sha256',
            'source_closure_sha256','source_authority_verified','serving_authorized'})
        if (type(compatibility['schema_version'])is not int or compatibility['schema_version']!=1
                or compatibility['kind']!='original_spot_sim_strict_reader_compatibility_resolution_v1'
                or compatibility['source_authority_verified']is not False or compatibility['serving_authorized']is not False):
            raise ValueError('original SIM saved source compatibility differs')
        _text(compatibility['profile_id'],maximum=96)
        for key in('reader_sha256','trainer_sha256','source_closure_sha256'):_digest(compatibility[key])
        if (compatibility['reader_sha256']!=report['sources']['trading/original_raw_training.py']['sha256']
                or compatibility['trainer_sha256']!=report['sources']['trading/original_spot_sim_training.py']['sha256']
                or compatibility['source_closure_sha256']!=_hash({name:meta['sha256']for name,meta in report['sources'].items()
                    if name!='trading/original_reader_profiles.py'})):
            raise ValueError('original SIM retained source closure digest differs')
    model_sha=None if report['model']is None else _hash(report['model'])
    trial_sha=None if report['trial_registration']is None else _hash(report['trial_registration'])
    _sim_fit_state(report['state'],report['fit_requested'],model_sha,trial_sha,report.get('fit_gaps'),
        report['controls'],len(projections),len(groups))
    template=None
    if report['state']=='fitted':
        from trading.original_spot_sim_training import build_original_spot_sim_artifact_template
        from trading.expectancy_contract_codec import decode_bound_expectancy_artifact
        if type(report['folds'])is not list or not report['folds']:raise ValueError('fitted SIM report lost its folds')
        template=decode_bound_expectancy_artifact(build_original_spot_sim_artifact_template(report))
    elif report['model']is not None or report['trial_registration']is not None:
        raise ValueError('unready original SIM report cannot contain model or registration')
    return corpus,target,cutoff,template


def _build_sim_model_review(report, report_sha256, bound_result):
    from trading.original_futrend_artifact import ArtifactCandidateResult
    from trading.expectancy_contract_codec import decode_bound_expectancy_artifact
    corpus,target,cutoff,template=_validate_sim_report(report);scope=corpus['scope'];artifact=None
    if bound_result is not None:
        if type(bound_result)is not ArtifactCandidateResult:raise ValueError('original artifact result required')
        if bound_result.artifact is not None:
            if template is None:raise ValueError('unready SIM report cannot bind an artifact')
            parsed=decode_bound_expectancy_artifact(bound_result.artifact.canonical_bytes)
            a=parsed.to_native();expected=template.to_native();compared=parsed.to_native()
            for section,key in(('scope','consumer_policy_ref'),('target_contract','cashflow_assembly_policy_ref'),
                    ('target_contract','cost_policy_ref'),('target_contract','direction_conditioning_policy_ref'),
                    ('training_contract','known_writer_reader_profile_ref')):
                compared[section][key]=expected[section][key]
            for key in('payload_sha256','scope_sha256','contract_sha256','artifact_sha256'):compared[key]=expected[key]
            if _raw(compared)!=_raw(expected):raise ValueError('artifact differs from original SIM report semantics')
            complete=not parsed.unresolved_paths;t=a['training_contract'];f=a['feature_contract'];cost=a['target_contract']
            artifact=dict(contract_state='complete'if complete else'incomplete',unresolved_count=len(parsed.unresolved_paths),
                **{key:a[key]for key in('artifact_sha256','scope_sha256','contract_sha256','payload_sha256')},
                **{key:cost[key]if complete else None for key in('output_unit','denominator_basis','label_basis','cost_policy')},
                allowed_directions=a['scope']['allowed_directions'],settlement_currency=a['scope']['settlement_currency'],
                consumer_policy_sha256=a['scope']['consumer_policy_ref']['value']if complete else None,
                max_label_available_utc=_sim_time(t['max_retained_label_available_utc']).isoformat().replace('+00:00','Z'),
                features=[dict(name=item['name'],unit=item['unit']if complete else None,
                    policy_sha256=item['producer_policy_ref']['value']if complete else None,
                    window_known=complete and item['window_contract']['status']=='known')for item in f['features']])
    raw_policy=corpus['raw_policy_sha256'];counts=corpus['coverage']
    coverage=dict(state='unknown',known_rows=None,unknown_rows=None,producer_policy_id=None)
    if raw_policy is not None:
        coverage=dict(state='known',known_rows=counts['raw_known_rows'],
            unknown_rows=counts['known_rows']+counts['unknown_rows']-counts['raw_known_rows'],
            producer_policy_id=scope['bot'].lower()+'_raw_'+raw_policy)
    summary=dict(label_basis='original_sim_modeled_quote_over_acquisition_v1',output_unit=target['label_unit'],
        denominator_basis=target['denominator_basis'],cost_policy=target['cost_policy_id'],
        target_domain_sha256=target['domain_sha256'],feature_schema=target['feature_schema'],feature_order=target['feature_order'],
        fit_requested=report['fit_requested'],controls=report['controls'],fit_gaps=report.get('fit_gaps'),
        utc_day_groups=len({proof['cluster_id']for proof in corpus['campaign_projections']}),
        numeric_payload_sha256=None if report['model']is None else _hash(report['model']),
        trial_registration_sha256=None if report['trial_registration']is None else _hash(report['trial_registration']))
    if report['kind'] in ('original_spot_sim_closed_worker_research_training_v1', 'original_spot_sim_worker_corpus_v1'):
        summary.update(training_domain=report['training_domain'],
            source_ownership_policy='retained_worker_audit_metadata_v1',durable_cross_process_qualified=False)
    return _finalize(dict(schema_version=1,kind='original_model_saved_review_v1',
        saved_at_utc=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'),
        report=dict(state=report['state'],report_sha256=report_sha256,experiment_sha256=report['experiment_sha256'],
            dataset_sha256=corpus['dataset_sha256'],scope=dict(bot=scope['bot'],venue=scope['venue'],market_type='spot',
                execution_mode='SIM',account_scope_sha256=None if scope['account_scope']is None else _hash(scope['account_scope'])),
            dataset_as_of_utc=cutoff.isoformat().replace('+00:00','Z'),qualified_labels=corpus['modeled_campaign_rows'],
            fold_count=len(report['folds'])if report['state']=='fitted'else 0,raw_coverage=coverage,modeled_training=summary),
        artifact=artifact,slot=_unknown_slot(),dev_request_draft=None,**_FLAGS))
