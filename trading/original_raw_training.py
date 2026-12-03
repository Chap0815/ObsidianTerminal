"""Select native typed raw features for an explicitly strict original corpus.

Cash qualification remains the original consumer's job. This module only
restricts a separate fitter basis; no legacy scalar acquires missing raw facts.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime, timezone
import json
import hashlib
import math
import re
import time
import os
from uuid import uuid4

MODE = 'original_typed_required_v1'
SELECTION_POLICY = 'exact_schema7_native_raw5_available_v1'
_PROCESS = uuid4().hex
_HEX = re.compile(r'[0-9a-f]{64}\Z')


def _hash(value):
    from trading.original_futrend_training import _hash as original_hash
    return original_hash(value)


def validate_raw_training_options(mode, selector):
    if type(mode) is not str or mode not in ('legacy', MODE):
        raise ValueError('unsupported original raw feature mode')
    if selector is not None and (type(selector) is not str or _HEX.fullmatch(selector) is None):
        raise ValueError('raw policy selector must be a canonical SHA256')
    if mode == 'legacy' and selector is not None:
        raise ValueError('raw policy selector requires explicit strict mode')


def _ref(index, identity):
    row = index.rows.get(identity)
    if row is None or row['witness'] is None:
        raise ValueError('qualified raw fact lost its exact retained witness')
    return dict(record_id=identity, sha256=row['record_sha256'], witness_sha256=_hash(row['witness']))


def _policy(record, observation):
    sources = {item['kind']: item for item in record['producer_evidence']}
    expected = {'native_closed_bars', 'native_trend_signal', 'native_spread',
                'native_funding', 'native_entry_quality'}
    if set(sources) != expected or len(sources) != len(record['producer_evidence']):
        raise ValueError('qualified original raw row requires its five native producer bodies')
    source_for = dict(score='native_entry_quality', spread_bps='native_spread',
        funding_rate_pct='native_funding', trend_votes='native_trend_signal', realized_vol='native_trend_signal')
    descriptors = []
    for feature in observation['features']:
        source = sources[source_for[feature['name']]]
        if feature['producer_policy_ref']['value'] != source['source_loaded_sha256']:
            raise ValueError('raw feature producer policy contradicts its original source')
        window = deepcopy(feature['producer_window']['value'])
        window.update(producer_window_start_utc=None, producer_window_end_utc=None)
        descriptors.append(dict(name=feature['name'], unit=feature['unit'],
            producer_policy_sha256=source['source_loaded_sha256'], source_kind=source['kind'],
            window_contract=window))
    inputs = {key: value['inputs'] for key, value in sources.items()}
    if inputs['native_spread']['source'] not in ('ticker', 'order_book'):
        raise ValueError('unknown original native spread source branch')
    static = dict(
        native_closed_bars={key: inputs['native_closed_bars'][key] for key in ('timeframe', 'interval_ms')},
        native_trend_signal={key: deepcopy(inputs['native_trend_signal'][key])
            for key in ('trend_params', 'vol_lookback', 'currently_held')},
        native_spread=dict(source_selection_policy='native_ticker_then_book_v1'),
        native_entry_quality={key: inputs['native_entry_quality'][key]
            for key in ('spread_limit_pct', 'funding_limit_pct')})
    bindings = [dict(kind=kind, source_loaded_sha256=source['source_loaded_sha256'],
        policy_loaded=sorted((dict(role=item['role'], sha256=item['sha256'])
            for item in source['policy_loaded']), key=lambda item: item['role']))
        for kind, source in sorted(sources.items())]
    return dict(schema_version=1, kind='original_futrend_raw_training_policy_v1',
        feature_schema=observation['feature_schema'], feature_order=observation['feature_order'],
        features=descriptors, source_bindings=bindings, static_inputs=static)


def select_original_raw_training(index, cash_campaigns, feature_requests, *, raw_policy_sha256=None):
    """Return a native-only fit subset and separately retain its cash diagnostics."""
    from core.original_feature_observation_reader import read_original_feature_observation
    from trading.original_feature_record_contract import KIND
    from trading.original_futrend_training import FEATURE_ORDER, FEATURE_SCHEMA, LABEL_BASIS, _utc
    validate_raw_training_options(MODE, raw_policy_sha256)
    by_request, by_entry = defaultdict(list), defaultdict(list)
    for retained in index.rows.values():
        index.check()
        record = retained['record']
        if record['kind'] == KIND:
            by_request[record['schema7_link']['request_event_id']].append(record)
            if record['scope'] == index.scope:
                by_entry[record['observation']['entry_id']].append(record)
    candidates, policies, reasons = [], {}, Counter()
    for cash in cash_campaigns:
        index.check()
        requests = feature_requests[cash['entry_id']]
        if len(requests) != 1:
            raise ValueError('strict raw row has an ambiguous original schema7 request')
        request = requests[0]
        identity = request['record_id']
        linked = by_request.get(identity, [])
        if any(item['schema7_link']['request_event_id'] != identity for item in by_entry.get(cash['entry_id'], [])):
            raise ValueError('raw supplement points to another original entry request')
        if len(linked) > 1:
            raise ValueError('multiple raw supplements for one exact original schema7 request')
        if not linked:
            reasons['missing_original_typed_feature'] += 1
            continue
        completion = index.completions.get(identity)
        read = read_original_feature_observation(index.connections, linked[0]['record_id'],
            expected_scope=index.scope, expected_invocation_id=request['invocation_id'],
            schema7_completion_event_id=None if completion is None else completion['record_id'],
            cutoff_ms=index.cutoff, _budget=index)
        if read is None or read['state'] != 'RECORDED' or read['available_at_cutoff'] is not True:
            reasons['raw_evidence_not_available_at_as_of'] += 1
            continue
        if tuple(read['qualified_raw_features']) != FEATURE_ORDER:
            reasons['raw_features_not_all_natively_qualified'] += 1
            continue
        observation = read['parsed_observation'].to_native()
        if (observation['entry_id'] != cash['entry_id'] or observation['caller_scope']['direction'] != 'LONG'
                or observation['feature_schema'] != FEATURE_SCHEMA or observation['feature_order'] != list(FEATURE_ORDER)):
            raise ValueError('raw observation contradicts original campaign identity')
        for item in observation['features']:
            value = item['derived_scalar']
            if type(value) not in (int, float) or not math.isfinite(value) or value != cash['features'][item['name']]:
                raise ValueError('raw derived scalar differs from actual original fitter vector')
        available = read['available_by_ms']
        if type(available) is not int or not 0 < available <= index.cutoff:
            raise ValueError('qualified raw availability contradicts its cutoff')
        policy = _policy(read['record'], observation)
        policy_sha = _hash(policy)
        policies[policy_sha] = policy
        evidence_ids = {linked[0]['record_id'], identity, completion['record_id']}
        for producer in read['record']['producer_evidence']:
            evidence_ids.update(ref['record_id'] for ref in producer['source_refs'])
        row = dict(schema_version=1, kind='original_futrend_raw_training_row_v1',
            raw_policy_sha256=policy_sha, feature_observation_sha256=observation['feature_observation_sha256'],
            raw_available_time=datetime.fromtimestamp(available / 1000., timezone.utc),
            schema7_request_ref=_ref(index, identity), schema7_completion_ref=_ref(index, completion['record_id']),
            raw_record_ref=_ref(index, linked[0]['record_id']),
            producer_windows=[dict(name=item['name'], window=deepcopy(item['producer_window']['value']),
                producer_observation=deepcopy(item['producer_observation'])) for item in observation['features']],
            evidence=[_ref(index, identity) for identity in sorted(evidence_ids)])
        enriched = {key: deepcopy(value) for key, value in cash.items() if key != 'campaign_sha256'}
        enriched['raw_training_row'] = row
        enriched['label_available_time'] = max(_utc(cash['label_available_time']), row['raw_available_time'])
        enriched['campaign_sha256'] = _hash(enriched)
        candidates.append(enriched)
    if raw_policy_sha256 is None and len(policies) > 1:
        raise ValueError('multiple native raw policy cohorts require an explicit selector')
    resolved = raw_policy_sha256 if raw_policy_sha256 in policies else None
    if raw_policy_sha256 is None and len(policies) == 1:
        resolved = next(iter(policies))
    selected = [row for row in candidates if row['raw_training_row']['raw_policy_sha256'] == resolved]
    producer_id = None if resolved is None else 'futrend_raw_' + resolved
    coverage = dict(known_rows=len(selected), unknown_rows=0, producer_policy_id=producer_id)
    identifiers = [row['entry_id'] for row in selected]
    basis = dict(selection_policy_id=SELECTION_POLICY, raw_policy_sha256=resolved,
        coverage=coverage, selected_entry_ids=identifiers,
        rows=[row['raw_training_row'] for row in selected])
    cash_dataset = _hash(dict(scope=index.scope, as_of=index.as_of,
        feature_schema=FEATURE_SCHEMA, label_basis=LABEL_BASIS, cost_policy=index.cost_policy, campaigns=cash_campaigns))
    audit = dict(cash_qualified_rows=len(cash_campaigns), strict_qualified_rows=len(selected),
        raw_unavailable_cash_rows=len(cash_campaigns) - len(candidates),
        other_policy_cash_rows=len(candidates) - len(selected), reasons=dict(sorted(reasons.items())),
        cash_dataset_sha256=cash_dataset)
    return selected, dict(schema_version=1, kind='original_futrend_raw_training_basis_v1', mode=MODE,
        state='qualified' if selected else 'unready', selection_policy_id=SELECTION_POLICY,
        raw_policy_sha256=resolved, producer_policy_id=producer_id,
        producer_policy=policies.get(resolved), coverage=coverage, selected_entry_ids=identifiers,
        cash_audit=audit, raw_basis_sha256=_hash(basis))


def sample_native_fit_clock():
    """Only the original local measured clock; no network, epoch or OS fallback."""
    import sys
    import core
    import core.clock
    from types import FunctionType, ModuleType
    from trading.loaded_code_identity import freeze_function
    module = sys.modules.get('core.clock')
    if (type(module) is not ModuleType or module.__name__ != 'core.clock'
            or vars(core).get('clock') is not module):
        raise ValueError('native fit clock requires the original module origin')
    availability_time_interval_ms = vars(module).get('availability_time_interval_ms')
    if (type(availability_time_interval_ms) is not FunctionType
            or availability_time_interval_ms.__module__ != 'core.clock'
            or availability_time_interval_ms.__qualname__ != 'availability_time_interval_ms'
            or availability_time_interval_ms.__globals__ is not vars(module)):
        raise ValueError('native fit clock requires the original function globals and role')
    before = time.monotonic_ns()
    loaded = freeze_function(availability_time_interval_ms)
    interval = availability_time_interval_ms()
    after = time.monotonic_ns()
    known = (type(interval) is tuple and len(interval) == 2 and
             all(type(x) is int for x in interval) and 0 < interval[0] <= interval[1]
             and loaded.matches(availability_time_interval_ms))
    return dict(monotonic_before_ns=before, monotonic_after_ns=after,
        interval=interval if known else None, clock_loaded_sha256=loaded.sha256)


def _interval(start, end):
    known = (start['interval'] is not None and end['interval'] is not None
        and start['clock_loaded_sha256'] == end['clock_loaded_sha256']
        and start['monotonic_before_ns'] <= start['monotonic_after_ns'] <= end['monotonic_before_ns'] <= end['monotonic_after_ns']
        and start['interval'][0] <= end['interval'][0] and start['interval'][1] <= end['interval'][1])
    return dict(status='known' if known else 'unknown',
        lower_ms=start['interval'][0] if known else None, upper_ms=end['interval'][1] if known else None,
        # This fit-call observation preserves actual process-local elapsed
        # ordering even when its UTC availability is unknown. It is not the
        # generic wire ClockInterval and cannot become a commit/model ACK.
        monotonic_before_ns=start['monotonic_before_ns'],
        monotonic_after_ns=end['monotonic_after_ns'],
        process_nonce=_PROCESS + '-' + str(os.getpid()),
        clock_bound_kind='exchange_rtt_interval_v1' if known else None,
        clock_loaded_manifest_sha256=start['clock_loaded_sha256'],
        reason_code=None if known else 'native_fit_clock_unavailable')


def emit_native_fit_observation(report, callback, *, fitter, fitter_binding, fit_start, fit_end):
    """Emit after the report digest exists, without putting an ACK in its preimage."""
    observed = sample_native_fit_clock()
    if not fitter_binding.matches(fitter):
        raise ValueError('actual original fitter changed before completion observation')
    event = dict(schema_version=1, kind='original_futrend_native_fit_observation_v1',
        observation_kind='fit_completion', subject_report_sha256=report['experiment_sha256'],
        subject_dataset_sha256=report['corpus']['dataset_sha256'],
        trial_id=report['trial_registration']['trial_id'], fitter_loaded=fitter_binding.manifest,
        fitter_loaded_sha256=fitter_binding.sha256, fit_call_interval=_interval(fit_start, fit_end),
        report_observation_interval=_interval(observed, sample_native_fit_clock()),
        original_first_ack_verified=False, report_commit_verified=False, stage_performed=False,
        activation_performed=False, account_truth_verified=False, source_authority_verified=False,
        promotion_eligible=False)
    event['observation_sha256'] = _hash(event)
    callback(json.loads(json.dumps(event, allow_nan=False)))


# Closed DATA descriptors. Choosing one grants no producer, cash or fit authority.
_SPOT_DOMAINS = {
    'SPOT': ('original_spot_preentry_v1',
        ('score','confidence','change_pct','rsi_15m','rsi_1h','rsi_4h'),
        ('quality_score_points_0_100','confidence_ratio_0_05_1','percentage_points',
         'rsi_points_0_100','rsi_points_0_100','rsi_points_0_100')),
    'TREND': ('original_trend_preentry_v1',
        ('trend_votes','realized_vol','size_multiplier'),
        ('count','simple_bar_return_std_ratio','position_size_multiplier_ratio')),
}


def original_spot_feature_domain(scope):
    from trading.native_finance_receipt_contract import _scope
    _scope(scope)
    if scope['bot']not in _SPOT_DOMAINS or scope['market_type']!='spot':
        raise ValueError('closed original SPOT/TREND spot domain required')
    schema,order,units=_SPOT_DOMAINS[scope['bot']]
    return dict(bot=scope['bot'],market_type='spot',direction='LONG',
        execution_mode=scope['mode'],feature_schema=schema,feature_order=order,units=units,
        raw_source_only=True,native_cash_or_maturity_qualified=False)



def select_original_spot_raw_training(connections,*,subjects,scope,as_of_ms,
        raw_policy_sha256=None,deadline):
    """Read raw cohorts through original readers; no SQL-PnL/claimed cash labels.

    LIVE cash remains unqualified. SIM projects only the registered original
    modeled target after the exact raw/Entry/WAL/SQL/clear and as-of joins.
    This corpus API does not issue native model, training or serving authority.
    """
    from core.original_feature_observation_reader import read_original_spot_preentry_features
    from trading.native_training_qualification import _origin
    from trading.expectancy_training import GroupedCandidateLabel
    from trading.original_persistence_receipts import canonical
    roles=(('trading.original_raw_training','original_spot_feature_domain'),
        ('core.original_feature_observation_reader','read_original_spot_preentry_features'),
        ('trading.original_spot_runtime_capture','inspect_original_spot_observation'),
        ('trading.original_raw_training','_project_original_spot_sim_campaign'),
        ('trading.original_spot_cash_contract','original_spot_sim_training_target_domain'),
        ('trading.original_persistence_receipts','canonical'),
        ('trading.original_persistence_receipts','digest'))
    compiled={};heads={role:_origin(*role,compiled=compiled)for role in roles}
    if read_original_spot_preentry_features is not heads[roles[1]][0] or canonical is not heads[roles[5]][0]:
        raise ValueError('original corpus reader alias changed')
    for role,(function,_)in heads.items():
        if function.__globals__.get(role[1]) is not function:raise ValueError('original corpus source alias changed')
    domain=heads[roles[0]][0](scope)
    validate_raw_training_options(MODE,raw_policy_sha256)
    if(type(subjects)is not tuple or len(subjects)>4096 or type(as_of_ms)is not int
            or not 0<as_of_ms<2**63):raise ValueError('bounded explicit original spot corpus subjects required')
    required={'entry_id','feature_reference','upstream_reference','producer_references','cash_options'}
    # Scope was validated by the actual domain reader above. These are the
    # existing separate LIVE/private and SIM/modeled data readers, not labels.
    if scope['mode']=='LIVE':cash_reader_name='read_original_spot_private_cash'
    elif scope['mode']=='SIM':cash_reader_name='read_original_spot_modeled_cost'
    else:raise ValueError('closed original LIVE/SIM cost-data domain required')
    cash_role=('core.original_spot_cash_reader',cash_reader_name)
    seen=set();cohorts={};rows=[];reasons=Counter();cash_fn=None;cash_binding=None;campaigns={};campaign_proofs={}
    for subject in subjects:
        if type(subject)is not dict or set(subject)!=required:raise ValueError('closed original spot corpus subject required')
        entry=subject['entry_id']
        if entry in seen:raise ValueError('duplicate original spot corpus generation')
        seen.add(entry)
        invocation=subject['feature_reference'].observation
        original=heads[roles[2]][0](invocation).to_native()
        if original['entry_id']!=entry or original['scope']!=scope:raise ValueError('original corpus subject differs')
        read=heads[roles[1]][0](connections,feature_reference=subject['feature_reference'],
            upstream_reference=subject['upstream_reference'],producer_references=subject['producer_references'],
            expected_scope=scope,expected_invocation_id=original['invocation_id'],entry_id=entry,
            cutoff_ms=as_of_ms,deadline=deadline)
        if read['state']!='RECORDED'or tuple(read['qualified_raw_features'])!=domain['feature_order']:
            reasons['native_raw_or_availability_unavailable']+=1;continue
        fingerprint=hashlib.sha256(canonical(read['raw_policy'])).hexdigest()
        cohorts[fingerprint]=read['raw_policy']
        rows.append(dict(entry_id=entry,raw_policy_sha256=fingerprint,available_by_ms=read['available_by_ms'],
            vector=read['vector'],raw_record_id=read['record_id'],raw_record_sha256=read['record_sha256'],
            feature_observation_sha256=read['parsed_observation'].content_digest,
            normalized_feature_observation=read['parsed_observation'].to_native()))
        options=subject['cash_options']
        if options is None:
            reasons['native_cash_evidence_missing'if scope['mode']=='LIVE'else'original_modeled_cost_evidence_missing']+=1
            continue
        if type(options)is not dict or {'expected_scope','entry_id','symbol','cutoff_ms','deadline'}&set(options):
            raise ValueError('cash caller cannot replace the original corpus subject or deadline')
        if cash_fn is None:cash_fn,cash_binding=_origin(*cash_role)
        if cash_fn.__globals__.get(cash_reader_name) is not cash_fn:
            raise ValueError('original cost-data reader alias changed')
        cash_results=[]
        cash_connections=(tuple(connections),)if scope['mode']=='SIM'and len(connections)>1 else connections
        for connection in cash_connections:
            cash=cash_fn(connection,**options,expected_scope=scope,entry_id=entry,
                symbol=original['symbol'].removesuffix('/USDT'),cutoff_ms=as_of_ms,deadline=deadline)
            if cash is not None:cash_results.append(cash)
        current,_=_origin(*cash_role)
        if (current is not cash_fn or cash_fn.__globals__.get(cash_reader_name) is not cash_fn
                or not cash_binding.matches(current)):
            raise ValueError('original LIVE/SIM cost-data reader changed')
        # Cost-reader flags cannot confer label authority. The source-owned SIM
        # target below is separate from private LIVE cash and native admission.
        if any(cash.get('cash_label_qualified')is True or cash.get('label_qualified')is True for cash in cash_results):
            raise ValueError('spot cash label policy requires explicit independent qualification')
        if scope['mode']=='LIVE':
            reasons['native_cash_maturity_FX_or_policy_unqualified']+=1
            continue
        recorded=[cash for cash in cash_results if cash['state']=='RECORDED' and cash['available_at_cutoff'] is True]
        if len(recorded)>1:raise ValueError('one actual original modeled source required per SIM generation')
        if not recorded:
            reasons['original_modeled_cost_chain_or_maturity_unready']+=1;continue
        label,proof=heads[roles[3]][0](read,recorded[0],scope=scope,entry_id=entry,
            as_of_ms=as_of_ms,raw_policy_sha256=fingerprint,domain=domain)
        if label is None:reasons[proof['reason']]+=1;continue
        campaigns[entry]=label;campaign_proofs[entry]=proof
    if raw_policy_sha256 is None and len(cohorts)>1:
        raise ValueError('multiple original spot source cohorts require an explicit selector')
    selected=raw_policy_sha256 if raw_policy_sha256 in cohorts else(next(iter(cohorts))if len(cohorts)==1 and raw_policy_sha256 is None else None)
    raw_rows=[row for row in rows if row['raw_policy_sha256']==selected]
    selected_ids={row['entry_id']for row in raw_rows}
    labels=tuple(sorted((label for entry,label in campaigns.items()if entry in selected_ids),
        key=lambda label:(label.candidate_time,label.entry_id)))
    proofs=[campaign_proofs[label.entry_id]for label in labels]
    basis=dict(schema_version=1,kind='original_spot_raw_training_basis_v1',scope=dict(scope),
        feature_domain=domain,mode=MODE,state='sim_campaigns_recorded'if labels else'raw_recorded_cash_unready'if raw_rows else'unready',
        raw_policy_sha256=selected,producer_policy=cohorts.get(selected),raw_rows=raw_rows,
        source_cohorts=[dict(raw_policy_sha256=key,rows=sum(row['raw_policy_sha256']==key for row in rows))for key in sorted(cohorts)],
        coverage=dict(known_rows=len(labels),unknown_rows=len(subjects)-len(labels),raw_known_rows=len(raw_rows)),
        cash_audit=dict(reasons=dict(sorted(reasons.items())),native_cash_qualified_rows=0),
        grouped_label_type=GroupedCandidateLabel.__module__+'.'+GroupedCandidateLabel.__qualname__,
        new_fits=0,offline_worker_health_qualified=False,native_training_qualified=False,
        cash_label_qualified=False,serving_authorized=False,full_goal_complete=False)
    if scope['mode']=='SIM':
        target_domain=heads[roles[4]][0](scope)
        dataset=dict(scope=dict(scope),as_of_ms=as_of_ms,target_domain=target_domain,
            raw_policy_sha256=selected,campaign_proofs=proofs)
        basis.update(kind='original_spot_sim_campaign_basis_v1',schema_version=1,
            target_domain=target_domain,grouping_policy='entry_utc_day_v1',
            campaign_projections=proofs,dataset_sha256=heads[roles[6]][0](dataset),
            modeled_campaign_rows=len(labels),original_model_ratio_recomputed=False)
    post={}
    for role,(function,binding)in heads.items():
        current,current_binding=_origin(*role,compiled=post)
        if (current is not function or function.__globals__.get(role[1])is not function
                or not binding.matches(current)or current_binding.sha256!=binding.sha256):
            raise ValueError('original corpus source group changed')
    if time.monotonic()>=deadline:raise TimeoutError('original SIM corpus projection deadline')
    return labels,basis


def _project_original_spot_sim_campaign(raw, modeled, *, scope, entry_id, as_of_ms,
        raw_policy_sha256, domain):
    """Only actual same-entry reader results from the original corpus caller.

    This projects existing modeled DATA to a grouped label. It issues neither
    a NativeTrainingQualification nor a LIVE cash/account/serving authority.
    """
    import inspect
    from decimal import Decimal
    from fractions import Fraction
    from datetime import timedelta
    from trading.native_training_qualification import _origin
    roles=(('trading.original_raw_training','select_original_spot_raw_training'),
        ('trading.original_spot_cash_contract','original_spot_sim_training_target_domain'),
        ('trading.original_persistence_receipts','canonical'),
        ('trading.original_persistence_receipts','digest'),
        ('trading.original_futrend_training','_native_time'),
        ('trading.expectancy_training','_validate_grouped_identities'),
        ('core.original_spot_cash_reader','read_original_spot_modeled_cost'),
        ('core.native_finance_receipt_reader','_clock_upper'),
        ('trading.native_finance_receipt_contract','_scope'),
        ('trading.original_raw_training','_project_original_spot_sim_campaign'))
    compiled={};heads={role:_origin(*role,compiled=compiled) for role in roles}
    selector=heads[roles[0]][0];own=inspect.currentframe();frame=own.f_back
    try:
        if (own.f_code is not heads[roles[9]][0].__code__ or own.f_globals is not heads[roles[9]][0].__globals__
                or frame is None or frame.f_code is not selector.__code__ or frame.f_globals is not selector.__globals__
                or frame.f_locals.get('read') is not raw or frame.f_locals.get('scope') is not scope
                or frame.f_locals.get('entry')!=entry_id or frame.f_locals.get('domain') is not domain
                or frame.f_locals.get('cash_fn') is not heads[roles[6]][0]
                or not any(item is modeled for item in frame.f_locals.get('cash_results',()))):
            raise ValueError('actual original SIM corpus reader results required')
    finally:del own,frame
    for role,(function,_) in heads.items():
        if function.__globals__.get(role[1]) is not function:
            raise ValueError('original SIM campaign helper alias changed')
    def project():
        canonical=heads[roles[2]][0];digest=heads[roles[3]][0]
        same=lambda left,right:canonical(left)==canonical(right)
        if (heads[roles[1]][0].__globals__.get('_scope') is not heads[roles[8]][0]
                or heads[roles[1]][0].__globals__.get('digest') is not digest):
            raise ValueError('original SIM target registration helper alias changed')
        target_domain=heads[roles[1]][0](scope)
        if (scope['mode']!='SIM' or domain['feature_order']!=tuple(raw['qualified_raw_features'])
                or list(domain['feature_order'])!=target_domain['feature_order']
                or domain['feature_schema']!=target_domain['feature_schema']
                or list(domain['units'])!=target_domain['feature_units']):
            raise ValueError('actual original SIM feature domain differs')
        if (raw['state']!='RECORDED' or raw['available_at_cutoff'] is not True
                or modeled['state']!='RECORDED' or modeled['available_at_cutoff'] is not True):
            return None,{'reason':'sim_campaign_source_or_asof_unready'}
        feature=raw['original_feature_observation'];lifecycle=modeled['lifecycle']
        for value in (feature,modeled,lifecycle):
            if not same(value['scope'],scope) or value['entry_id']!=entry_id:
                raise ValueError('original SIM campaign scope/generation mismatch')
        if (modeled['symbol']!=feature['symbol'].removesuffix('/USDT') or lifecycle['symbol']!=modeled['symbol']
                or not lifecycle['technical_chain_verified'] or not lifecycle['quantity_conservation_verified']
                or not lifecycle['invested_quote_conservation_verified'] or lifecycle['available_at_cutoff'] is not True):
            return None,{'reason':'sim_campaign_original_quantity_or_target_unready'}
        original_feature=[row for row in lifecycle['observations']
            if row['record']['kind']=='original_spot_feature_receipt_v1']
        if (len(original_feature)!=1
                or original_feature[0]['record']['record_id']!=raw['feature_receipt']['record']['record_id']
                or not same(original_feature[0]['record'],raw['feature_receipt']['record'])
                or not same(original_feature[0]['witness'],raw['feature_receipt']['witness'])):
            raise ValueError('same original raw/model feature receipt required')
        if not all(original_feature[0][key] is True for key in
                ('original_observation_verified','receipt_delivery_verified','original_first_ack_verified','available_at_cutoff')):
            return None,{'reason':'sim_campaign_original_feature_ACK_unready'}
        for key in ('cost_policy_id','denominator_basis','label_unit'):
            if modeled[key]!=target_domain[key]:raise ValueError('original SIM target cost/units mismatch')
        evidence=modeled['modeled_cost_evidence']
        if evidence is None or evidence['data_status']!='internally_complete' or evidence['unavailable_reasons']:
            return None,{'reason':'sim_campaign_model_evidence_unready'}
        if (not same(evidence['scope'],scope) or evidence['entry_id']!=entry_id
                or evidence['symbol']!=modeled['symbol']):raise ValueError('original modeled target identity mismatch')
        frozen=dict(evidence);claimed=frozen.pop('evidence_sha256')
        if digest(frozen)!=claimed:raise ValueError('original modeled target bytes changed')
        target=evidence['target']
        for key in ('cost_policy_id','denominator_basis','label_unit'):
            if target[key]!=target_domain[key]:raise ValueError('model ratio target leaves registered SIM domain')
        ratio=target['exact_model_return_ratio']
        if type(ratio) is not dict or set(ratio)!={'numerator','denominator','scale'} or ratio['scale']!='10000':
            raise ValueError('existing exact original model ratio required')
        if ratio['numerator']!=target['original_model_net_quote'] or ratio['denominator']!=target['original_model_acquisition']:
            raise ValueError('original model ratio numerator/denominator differs')
        numerator=Decimal(ratio['numerator']);denominator=Decimal(ratio['denominator'])
        if not numerator.is_finite() or not denominator.is_finite() or denominator<=0:
            raise ValueError('finite positive original modeled denominator required')
        # Exactly one scalar projection; no recomputation of fees, fills or PnL.
        try:net_return_bps=float(Fraction(numerator)/Fraction(denominator)*10000)
        except (ValueError,OverflowError,ZeroDivisionError):
            return None,{'reason':'sim_campaign_ratio_not_finite'}
        if not math.isfinite(net_return_bps):return None,{'reason':'sim_campaign_ratio_not_finite'}
        finals=[f for f in evidence['fragments'] if f['model_outputs']['is_partial']==0]
        if len(finals)!=1 or evidence['fragments'][-1] is not finals[0]:
            return None,{'reason':'sim_campaign_one_actual_terminal_required'}
        event_time=heads[roles[4]][0](finals[0]['model_outputs']['sell_time'])
        terminal_subject=(finals[0]['generation_id'],finals[0]['trade_id'])
        terminal_records=[row for row in lifecycle['finance']
            if (row['record']['observation']['commit_result']['data']['generation_id'],
                row['record']['observation']['commit_result']['data']['trade_id'])==terminal_subject]
        if len(terminal_records)!=1 or terminal_records[0]['original_first_ack_verified'] is not True:
            return None,{'reason':'sim_campaign_original_terminal_ACK_unready'}
        ack=terminal_records[0]['record']['observation']['commit_result']['commit_ack_observation']
        terminal_upper=heads[roles[7]][0](ack['capture_after'],ack['monotonic_sampled_ns'])
        if terminal_upper is None:return None,{'reason':'sim_campaign_terminal_clock_unknown'}
        interval=feature['observed_interval'];before=interval['clock_before'];after=interval['clock_after']
        if (before['status']!='known' or after['status']!='known'
                or type(before['lower_ms']) is not int or type(after['monotonic_after_ns']) is not int):
            return None,{'reason':'sim_campaign_original_predecision_clock_unknown'}
        def utc_ms(value):
            if type(value) is not int or not 0<value<2**63:raise ValueError('actual UTC millisecond bound required')
            try:return datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(milliseconds=value)
            except OverflowError:raise ValueError('original UTC bound outside datetime domain')from None
        candidate_upper=heads[roles[7]][0](after,after['monotonic_after_ns'])
        if candidate_upper is None or not 0<before['lower_ms']<=candidate_upper<2**63:
            return None,{'reason':'sim_campaign_original_predecision_clock_unknown'}
        candidate=utc_ms(candidate_upper);decision_lower=utc_ms(before['lower_ms'])
        # SQL sell_time has one-second precision. A model outcome is conservatively
        # closed by its genuine terminal COMMIT clock upper, never a guessed subsecond.
        closed=max(event_time,utc_ms(terminal_upper))
        if decision_lower.date()!=candidate.date():
            return None,{'reason':'sim_campaign_candidate_UTC_day_ambiguous'}
        bounds=(raw['available_by_ms'],modeled['available_by_ms'],lifecycle['available_by_ms'])
        if any(type(value) is not int or not 0<value<=as_of_ms for value in bounds):
            return None,{'reason':'sim_campaign_original_maturity_unknown_or_future'}
        available=utc_ms(max(bounds))
        if available<closed or available>utc_ms(as_of_ms) or closed<candidate:
            return None,{'reason':'sim_campaign_terminal_or_maturity_after_asof'}
        vector=raw['vector']
        if tuple(vector)!=domain['feature_order'] or any(type(v) not in(int,float) or not math.isfinite(v)for v in vector.values()):
            raise ValueError('exact finite original SIM feature vector required')
        from trading.expectancy_training import GroupedCandidateLabel
        if heads[roles[5]][0].__globals__.get('GroupedCandidateLabel') is not GroupedCandidateLabel:
            raise ValueError('existing grouped label class alias differs')
        label=GroupedCandidateLabel(candidate_time=candidate,label_closed_time=closed,features=dict(vector),
            net_return_bps=net_return_bps,label_available_time=available,decision_lower_time=decision_lower,
            entry_id=entry_id,cluster_id='utc-day:'+candidate.strftime('%Y-%m-%d'))
        # A mutable generated constructor cannot replace genuine projection
        # operands merely by retaining the same class alias. Validate the DATA
        # row before it can enter the corpus or its digest; no constructor or
        # native-authority identity is inferred from this value postcondition.
        time_fields=(('candidate_time',candidate),('label_closed_time',closed),
            ('label_available_time',available),('decision_lower_time',decision_lower))
        if (type(label)is not GroupedCandidateLabel
                or any(type(getattr(label,name))is not datetime or getattr(label,name)!=expected
                    or getattr(label,name).isoformat()!=expected.isoformat()for name,expected in time_fields)
                or type(label.entry_id)is not str or label.entry_id!=entry_id
                or type(label.cluster_id)is not str or label.cluster_id!='utc-day:'+candidate.strftime('%Y-%m-%d')
                or type(label.net_return_bps)is not float or not math.isfinite(label.net_return_bps)
                or label.net_return_bps!=net_return_bps or type(label.features)is not dict
                or tuple(label.features)!=domain['feature_order']
                or any(type(label.features[name])is not type(vector[name])for name in domain['feature_order'])
                or canonical(label.features)!=canonical(vector)):
            raise ValueError('original SIM grouped label differs from genuine projection operands')
        heads[roles[5]][0]([label])
        raw_receipts=(raw['feature_receipt'],raw['upstream_receipt'],*raw['producer_receipts'])
        if any(receipt[key]is not True for receipt in raw_receipts for key in
                ('original_observation_verified','receipt_delivery_verified','original_first_ack_verified','available_at_cutoff')):
            return None,{'reason':'sim_campaign_original_raw_receipt_ACK_unready'}
        raw_refs=[dict(record_id=receipt['record']['record_id'],record_sha256=digest(receipt['record']),
            witness_sha256=digest(receipt['witness']))for receipt in raw_receipts]
        label_row=dict(candidate_time=label.candidate_time.isoformat(),
            decision_lower_time=label.decision_lower_time.isoformat(),
            label_closed_time=label.label_closed_time.isoformat(),
            label_available_time=label.label_available_time.isoformat(),
            entry_id=label.entry_id,cluster_id=label.cluster_id,
            features=[dict(name=name,value=label.features[name])for name in domain['feature_order']],
            net_return_bps=label.net_return_bps)
        projection_sources=[dict(module=roles[i][0],qualname=roles[i][1],loaded_sha256=heads[roles[i]][1].sha256)
            for i in(0,1,9)]
        proof=dict(kind='original_spot_sim_campaign_projection_v1',scope=dict(scope),entry_id=entry_id,
            target_domain=target_domain,raw_policy_sha256=raw_policy_sha256,
            grouped_label_row=label_row,grouped_label_row_sha256=digest(label_row),
            projection_source_bindings=projection_sources,
            raw_receipt_refs=raw_refs,raw_normalized_observation_sha256=raw['parsed_observation'].content_digest,
            feature_record_id=raw['feature_receipt']['record']['record_id'],
            feature_record_sha256=digest(raw['feature_receipt']['record']),
            modeled_cost_evidence_sha256=evidence['evidence_sha256'],model_target_sha256=digest(target),
            candidate_time=candidate.isoformat(),decision_lower_time=decision_lower.isoformat(),
            label_closed_time=closed.isoformat(),label_available_time=available.isoformat(),
            original_terminal_model_sell_time=finals[0]['model_outputs']['sell_time'],
            original_terminal_COMMIT_upper_ms=terminal_upper,
            cluster_id=label.cluster_id,cost_policy_id=target_domain['cost_policy_id'],
            denominator_basis=target_domain['denominator_basis'],label_unit=target_domain['label_unit'],
            cash_label_qualified=False,native_training_qualified=False,serving_authorized=False)
        proof['campaign_sha256']=digest(proof)
        return label,proof
    primary=None
    try:return project()
    except BaseException as error:primary=error;raise
    finally:
        try:
            post={}
            for role,(function,binding) in heads.items():
                current,current_binding=_origin(*role,compiled=post)
                if current is not function or function.__globals__.get(role[1]) is not function or not binding.matches(current) or current_binding.sha256!=binding.sha256:
                    raise ValueError('original SIM campaign projection source changed')
        except BaseException as cleanup:
            if primary is None:raise
            try:BaseException.add_note(primary,'original SIM campaign source POST: '+type(cleanup).__name__)
            except BaseException:pass


def read_original_spot_sim_campaigns(connections,*,subjects,scope,as_of_ms,
        raw_policy_sha256=None,deadline):
    """Positive modeled SIM campaigns only, never LIVE cash/native authority."""
    from trading.native_training_qualification import _origin
    roles=(('trading.original_spot_cash_contract','original_spot_sim_training_target_domain'),
        ('trading.original_raw_training','select_original_spot_raw_training'),
        ('trading.native_finance_receipt_contract','_scope'),
        ('trading.original_persistence_receipts','digest'))
    compiled={};heads={role:_origin(*role,compiled=compiled)for role in roles}
    domain=heads[roles[0]][0];selector=heads[roles[1]][0]
    def aliases_current():
        return (all(function.__globals__.get(role[1])is function for role,(function,_)in heads.items())
            and domain.__globals__.get('_scope')is heads[roles[2]][0]
            and domain.__globals__.get('digest')is heads[roles[3]][0])
    if not aliases_current():raise ValueError('original SIM corpus source alias changed')
    primary=None
    try:
        domain(scope)  # Reject LIVE/swap/foreign bot before any reader or fit.
        return selector(connections,subjects=subjects,scope=scope,as_of_ms=as_of_ms,
            raw_policy_sha256=raw_policy_sha256,deadline=deadline)
    except BaseException as error:primary=error;raise
    finally:
        try:
            post={}
            for role,(function,binding)in heads.items():
                current,current_binding=_origin(*role,compiled=post)
                if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
                    raise ValueError('original SIM corpus source changed')
            if not aliases_current():raise ValueError('original SIM corpus source alias changed')
        except BaseException as cleanup:
            if primary is None:raise
            try:BaseException.add_note(primary,'original SIM corpus source POST: '+type(cleanup).__name__)
            except BaseException:pass
