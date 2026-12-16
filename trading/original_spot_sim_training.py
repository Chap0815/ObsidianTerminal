"""Closed original SameActor SPOT/TREND SIM training adapter.

Uses the one original grouped fitter/PLANNED registry and existing opaque
training state machine. Modeled quote returns confer no LIVE cash authority.
"""
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import ast
import hashlib
import json
import math
import threading
from pathlib import Path
from sqlite_safety import remaining_sqlite_timeout

REPORT_KIND='original_spot_sim_research_training_v1'
REPORT_SCHEMA=3
LABEL_BASIS='original_sim_modeled_quote_over_acquisition_v1'
REPORT_DIGEST_BASIS='original_spot_sim_report_without_experiment_sha256_canonical_v1'
DOMAIN='original_spot_sim_same_actor_v1'
CLOSED_WORKER_DOMAIN='original_spot_sim_closed_worker_v1'
CLOSED_WORKER_REPORT_KIND='original_spot_sim_closed_worker_research_training_v1'
SPOT_WORKER_CORPUS='original_spot_sim_worker_corpus_v1'
MAX_REPORT_BYTES=16*1024*1024


def _plain(value):
    if isinstance(value,datetime):return value.isoformat()
    if type(value)is dict:return {key:_plain(item)for key,item in value.items()}
    if type(value)in(list,tuple):return [_plain(item)for item in value]
    return value


def _canonical_json(value):
    return json.dumps(_plain(value),sort_keys=True,ensure_ascii=False,
        separators=(',',':'),allow_nan=False).encode('utf8')


def _hash(value):
    return hashlib.sha256(_canonical_json(value)).hexdigest()


def encode_original_sim_report(report):
    """Measure and write the same JSON bytes under the report budget."""
    raw = _canonical_json(report)
    if len(raw) > MAX_REPORT_BYTES:
        raise ValueError('original SIM report exceeds bounded size')
    return raw


def _utc_ms(value):
    if type(value)is not int or not 0<value<2**63:raise ValueError('actual positive UTC milliseconds required')
    try:return datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(milliseconds=value)
    except OverflowError:raise ValueError('original SIM UTC timestamp outside datetime domain')from None


def _policy_constants():
    expected=dict(REPORT_KIND='original_spot_sim_research_training_v1',REPORT_SCHEMA=3,
        LABEL_BASIS='original_sim_modeled_quote_over_acquisition_v1',
        REPORT_DIGEST_BASIS='original_spot_sim_report_without_experiment_sha256_canonical_v1',
        DOMAIN='original_spot_sim_same_actor_v1',CLOSED_WORKER_DOMAIN='original_spot_sim_closed_worker_v1',
        CLOSED_WORKER_REPORT_KIND='original_spot_sim_closed_worker_research_training_v1',
        SPOT_WORKER_CORPUS='original_spot_sim_worker_corpus_v1',MAX_REPORT_BYTES=16777216)
    if any(type(globals().get(key))is not type(value)or globals().get(key)!=value for key,value in expected.items()):
        raise ValueError('original SIM training constants changed')
    from trading import original_reader_profiles as catalog
    tree=ast.parse(Path(catalog.__file__).read_bytes())
    declarations=[node.value for node in tree.body if isinstance(node,ast.Assign)
        and any(isinstance(target,ast.Name)and target.id=='SPOT_SIM_READER_COMPATIBILITY_V1'for target in node.targets)]
    if len(declarations)!=1:raise ValueError('source-owned original SIM reader catalog literal required')
    declared=ast.literal_eval(declarations[0])
    if type(catalog.SPOT_SIM_READER_COMPATIBILITY_V1)is not tuple or catalog.SPOT_SIM_READER_COMPATIBILITY_V1!=declared:
        raise ValueError('original SIM catalog loaded literal changed')
    expected['reader_catalog_literal_sha256']=_hash(declared)
    return expected


def _sources():
    paths=('trading/original_spot_sim_training.py', 'trading/original_raw_training.py', 'trading/original_reader_profiles.py', 'trading/original_spot_cash_contract.py', 'core/original_spot_cash_reader.py', 'core/original_spot_preentry_reader.py', 'core/original_spot_receipt_reader.py', 'core/original_feature_observation_reader.py', 'core/native_finance_receipt_reader.py', 'trading/native_finance_receipt_contract.py', 'trading/native_finance_receipt_producer.py', 'trading/native_finance_capture.py', 'trading/native_finance_journal.py', 'trading/native_owner_write_capture.py', 'trading/native_owner_write_journal.py', 'core/original_spot_capture_service.py', 'core/original_receipt_store.py', 'core/original_receipt_handoff.py', 'trading/original_spot_runtime_capture.py', 'trading/original_spot_entry_capture.py', 'trading/original_spot_state_capture.py', 'trading/original_spot_receipt_contract.py', 'trading/original_persistence_receipts.py', 'trading/spot_upstream_capture.py', 'trading/spot_acquisition_basis.py', 'trading/spot_cash_evidence.py', 'trading/native_training_qualification.py', 'trading/native_model_consumer.py', 'trading/native_original_model_read.py', 'trading/native_entry_feature_source.py', 'trading/native_entry_namespace.py', 'trading/entry_model_pin.py', 'trading/entry_model_pin_store.py', 'trading/expectancy_artifact_store.py', 'trading/expectancy_contract_codec.py', 'trading/expectancy_training.py', 'trading/expectancy_runtime.py', 'trading/profit_experiments.py', 'trading/loaded_code_identity.py', 'tools/simulation_workspace.py', 'trading/experiment_registry.py', 'trading/experiment_registry_contract.py', 'core/database.py', 'core/clock.py', 'bot_utils/trade_state.py', 'bot_utils/spot_exits.py', 'core/spot_bot.py', 'core/spot_bot_scan.py', 'core/trend_bot.py', 'config/native_tls_policy.py', 'config/native_http_policy.py', 'config/exchange_config.py', 'bot_utils/thread_exchange.py', 'sqlite_safety.py', 'requirements.lock.txt')
    paths+=('trading/original_trend_worker_capture.py','bot_utils/state_persist.py',)
    # Actual recovery reader, source inspector and native budget dependencies.
    paths+=(
        'core/spot_bot_reconcile.py',
        'trading/original_spot_recovery_read_capture.py',
        'bot_utils/api_budget.py',
        'trading/spot_cash_native_collect.py',
        'trading/spot_cash_native_profiles.py',
        'trading/original_feature_observation.py',
        'shared_limits.py',
    )
    root=Path(__file__).resolve().parents[1];result={}
    for name in paths:
        data=(root/name).read_bytes()
        if not 0<len(data)<=2*1024*1024:raise ValueError('bounded original SIM source required')
        result[name]=dict(sha256=hashlib.sha256(data).hexdigest(),bytes=len(data))
    return result


def _static_feature_contracts(observation):
    """Keep actual algorithm policy; volatile UTC/counts remain observation DATA."""
    result=[]
    for item in observation['features']:
        policy=item['producer_policy_ref'];window=item['producer_window']
        if policy['status']!='known'or window['status']!='known':
            raise ValueError('actual original SIM feature policy/window unavailable')
        value=dict(window['value'])
        # Native source policy binds requested limits/SMA/vol configuration.
        # Actual retained prefix length/time span is not a CleanDay selector.
        value.update(lookback_bars=None,producer_window_start_utc=None,producer_window_end_utc=None)
        result.append(dict(name=item['name'],unit=item['unit'],
            producer_policy_sha256=policy['value'],window_contract=value))
    return result


def _closed_owner_basis(services,subjects,scope):
    """Actual same-actor closed service ownership, never caller health JSON."""
    from trading.native_training_qualification import _origin
    if _training_domain()==CLOSED_WORKER_DOMAIN:
        return _closed_worker_owner_basis(services,subjects,scope)
    from core.original_spot_capture_service import OriginalSpotCaptureService,SpotCapturedOperation
    from trading.original_spot_runtime_capture import OriginalSpotRuntimeCapture
    roles=(('core.original_spot_capture_service','OriginalSpotCaptureService._actor'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService.health'),
        ('core.original_receipt_store','ReceiptWriter.health'),
        ('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.delivery_for'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService.completed_operation_audit'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService.receipt_references'),
        ('trading.original_spot_runtime_capture','OriginalSpotRuntimeCapture.health'),
        ('trading.original_spot_runtime_capture','OriginalSpotRuntimeCapture._matches'))
    compiled={};heads={role:_origin(*role,compiled=compiled)for role in roles}
    if threading.current_thread()is not threading.main_thread():
        raise ValueError('first native SIM policy requires actual Main/SameOwner; worker audit remains separate')
    if type(services)is not tuple or not 1<=len(services)<=64 or len({id(s)for s in services})!=len(services):
        raise ValueError('bounded distinct actual closed SIM owners required')
    owners=[];audit_rows=[]
    for service in services:
        if type(service)is not OriginalSpotCaptureService or service.scope!=scope:
            raise ValueError('original same-domain SIM capture service required')
        for role,obj,name in((roles[0],service,'_actor'),(roles[1],service,'health'),
                (roles[2],service.writer,'health'),(roles[3],service.backend,'delivery_for')):
            method=getattr(obj,name)
            if getattr(method,'__self__',None)is not obj or getattr(method,'__func__',None)is not heads[role][0]:
                raise ValueError('original closed owner method replaced')
        heads[roles[0]][0](service)
        health=heads[roles[1]][0](service);writer=health['writer']
        if any(type(writer[key])is not int or writer[key]<0 for key in('accepted','stored','failures','dropped','queued')):
            raise ValueError('actual integral original writer counters required')
        if(service._operation is not None or service._stopping is not True
                or writer['resources_closed']is not True or writer['worker_alive']is not False
                or any(writer[key]!=0 for key in('failures','dropped','queued'))
                or writer['accepted']!=writer['stored']or health['pending_unconfirmed']!=0
                or health['capture_failures']!=0):raise ValueError('actual closed SIM owner health unready')
        owners.append({**{key:writer[key]for key in('accepted','stored','failures','dropped','queued','resources_closed','worker_alive')},
            'capture_failures':health['capture_failures']})
        for role,name in((roles[4],'completed_operation_audit'),(roles[5],'receipt_references')):
            method=getattr(service,name)
            if getattr(method,'__self__',None)is not service or getattr(method,'__func__',None)is not heads[role][0]:
                raise ValueError('original completed operation accessor replaced')
        for operation,normal,capture_present,original_capture in heads[roles[4]][0](service):
            if type(operation)is not SpotCapturedOperation:raise ValueError('original captured operation required')
            group=heads[roles[5]][0](service,operation)
            references=tuple(ref for values in group.values()for ref in values)
            audit_rows.append((service,operation,normal,capture_present,original_capture,references))
    selected_operations=set();capture_audits=[]
    for subject in subjects:
        refs=(subject['feature_reference'],subject['upstream_reference'],*subject['producer_references'])
        options=subject['cash_options']
        if type(options)is not dict:raise ValueError('actual selected modeled lifecycle options required')
        for key in('observation_receipts','finance_receipts'):
            values=options.get(key)
            if type(values)not in(tuple,list)or len(values)>4096:
                raise ValueError('bounded retained original modeled lifecycle references required')
            refs+=tuple(values)
        owner=options.get('owner_receipt')
        if owner is not None:refs+=(owner,)
        # Finance/partial/terminal/WAL/clear ownership matters just as raw ownership.
        # A healthy raw producer cannot hide a later unhealthy close producer.
        for reference in refs:
            matches=[service for service in services if reference.delivery is not None
                and heads[roles[3]][0](service.backend,reference.record_id)is reference.delivery]
            if len(matches)!=1:raise ValueError('selected original raw delivery has no unique closed own service')
            # Public producer-only receipts have service-anchor context; all
            # other selected raw/model effects must be in an actual operation.
            if reference in subject['producer_references']:continue
            actual=[(service,operation,normal,capture_present,original_capture)
                for service,operation,normal,capture_present,original_capture,values in audit_rows
                if service is matches[0]and any(item.record_id==reference.record_id
                    and item.observation is reference.observation and item.delivery is reference.delivery
                    and item.context is reference.context for item in values)]
            if len(actual)!=1 or actual[0][2]is not True:
                raise ValueError('selected original effect lacks its normal actual completed operation audit')
            service,operation,_,capture_present,original_capture=actual[0]
            if id(operation)in selected_operations:continue
            selected_operations.add(id(operation));capture=operation.feature_capture
            if ((capture_present and original_capture is None)or capture is not original_capture):
                raise ValueError('original completed operation capture identity changed')
            if capture is None:continue
            if(type(capture)is not OriginalSpotRuntimeCapture or capture._upstream_service_owner is not service
                    or capture.host is not service.host or capture.scope!=scope):
                raise ValueError('selected actual entry capture/owner scope differs')
            for role,name in((roles[6],'health'),(roles[7],'_matches')):
                method=getattr(capture,name)
                if getattr(method,'__self__',None)is not capture or getattr(method,'__func__',None)is not heads[role][0]:
                    raise ValueError('original entry runtime capture accessor replaced')
            if heads[roles[7]][0](capture)is not True:raise ValueError('selected entry capture original actor differs')
            cap_health=heads[roles[6]][0](capture)
            if (cap_health['failures']!=0 or cap_health.get('upstream_failures',0)!=0
                    or type(cap_health['started'])is not int or cap_health['started']<=0
                    or cap_health['started']!=cap_health['finished']):
                raise ValueError('actual selected entry runtime capture health unready')
            capture_audits.append({key:cap_health[key]for key in('started','finished','features','failures')}
                |{'upstream_failures':cap_health.get('upstream_failures',0)})
    for role,(function,binding)in heads.items():
        current,_=_origin(*role,compiled={})
        if current is not function or not binding.matches(current):raise ValueError('closed own SIM health source changed')
    return dict(kind='original_spot_sim_closed_same_actor_owner_basis_v1',services=owners,
        selected_operation_count=len(selected_operations),selected_entry_capture_audits=capture_audits,
        source_bindings=[dict(module=role[0],qualname=role[1],loaded_sha256=binding.sha256)
            for role,(_,binding)in heads.items()],worker_closed_audit_qualified=False,
        actor_policy=DOMAIN)


def _selected_basis(labels,corpus,owners):
    from trading.original_spot_cash_contract import original_spot_sim_training_target_domain
    from trading.expectancy_contract_codec import decode_original_feature_observation
    target=original_spot_sim_training_target_domain(corpus['scope'])
    if corpus['state']!='sim_campaigns_recorded'or not labels or corpus['target_domain']!=target:
        raise ValueError('actual original SIM campaigns unavailable')
    proofs=corpus['campaign_projections'];rows={row['entry_id']:row for row in corpus['raw_rows']}
    if len(proofs)!=len(labels)or len({label.entry_id for label in labels})!=len(labels):
        raise ValueError('exact distinct actual SIM label/proof rows required')
    contracts=None
    for label,proof in zip(labels,proofs,strict=True):
        row=rows[label.entry_id];observation=row['normalized_feature_observation']
        parsed=decode_original_feature_observation(json.dumps(observation,sort_keys=True,separators=(',',':'),allow_nan=False).encode())
        if(parsed.content_digest!=proof['raw_normalized_observation_sha256']
                or not observation['caller_scope']['symbol'].endswith('/USDT')
                or row['raw_policy_sha256']!=corpus['raw_policy_sha256']
                or proof['entry_id']!=label.entry_id or proof['target_domain']!=target
                or proof['label_available_time']!=label.label_available_time.isoformat()
                or proof['decision_lower_time']!=label.decision_lower_time.isoformat()):
            raise ValueError('actual original SIM fitter row lost its retained source/projection join')
        projected=dict(candidate_time=label.candidate_time.isoformat(),decision_lower_time=label.decision_lower_time.isoformat(),
            label_closed_time=label.label_closed_time.isoformat(),label_available_time=label.label_available_time.isoformat(),
            entry_id=label.entry_id,cluster_id=label.cluster_id,
            features=[dict(name=name,value=label.features[name])for name in target['feature_order']],net_return_bps=label.net_return_bps)
        if (_hash(projected)!=proof['grouped_label_row_sha256']
                or _hash({key:value for key,value in proof.items()if key!='campaign_sha256'})!=proof['campaign_sha256']):
            raise ValueError('actual SIM grouped label differs from original source proof')
        current=_static_feature_contracts(observation)
        if contracts is not None and current!=contracts:raise ValueError('multiple original SIM static feature-window cohorts')
        contracts=current
    return dict(scope=corpus['scope'],target_domain=target,feature_contracts=contracts,
        corpus_sha256=_hash(corpus),dataset_sha256=corpus['dataset_sha256'],
        raw_policy_sha256=corpus['raw_policy_sha256'],raw_basis_sha256=_hash(corpus['raw_rows']),
        qualified_rows=len(labels),excluded_rows=corpus['coverage']['unknown_rows'],
        owner_basis=owners,label_basis=LABEL_BASIS,cost_policy=target['cost_policy_id'],allowed_directions=['LONG'])


def train_original_spot_sim(connections,*,subjects,scope,as_of_ms,deadline,closed_owner_services=(),
        fit=False,min_train=1000,test_size=200,purge_seconds=691200.,ridge=1.,
        calibration_fraction=.20,min_calibration=30,registry_root=None,trial_id=None,
        raw_policy_sha256=None,native_training_qualification_callback=None):
    """Concrete same-actor SIM read -> PLANNED -> original grouped fit -> report."""
    from trading.expectancy_training import normalize_walk_forward_sizes,normalize_calibration_controls,GROUPED_UTC_DAY_POLICY
    from tools.simulation_workspace import validate_trial_registry_options
    from trading.original_spot_cash_contract import original_spot_sim_training_target_domain
    from trading.original_raw_training import read_original_spot_sim_campaigns,sample_native_fit_clock
    target=original_spot_sim_training_target_domain(scope);training_domain=_training_domain()
    spot_worker = _spot_worker_corpus_active()
    if threading.current_thread()is not threading.main_thread():
        raise ValueError('native SIM training requires actual Main/SameOwner')
    if type(fit)is not bool:raise ValueError('explicit SIM fit mode required')
    if spot_worker and (fit or scope['bot'] != 'SPOT' or training_domain != DOMAIN):
        raise ValueError('original SPOT worker scope supports corpus only')
    if spot_worker and (registry_root is not None or trial_id is not None):
        raise ValueError('original SPOT worker corpus has no trial registration')
    if fit and(not callable(native_training_qualification_callback)or registry_root is None):
        raise ValueError('native SIM fit requires its actual opaque callback and PLANNED registry')
    if not fit and native_training_qualification_callback is not None:raise ValueError('corpus-only reads issue no training handle')
    min_train,test_size=normalize_walk_forward_sizes(min_train,test_size)
    calibration_fraction,min_calibration=normalize_calibration_controls(calibration_fraction,min_calibration)
    if any(type(v)not in(int,float)or not math.isfinite(v)or v<0 for v in(purge_seconds,ridge)):
        raise ValueError('finite nonnegative original purge/ridge required')
    validate_trial_registry_options(registry_root,trial_id);sources=_sources();run=None
    from trading.original_reader_profiles import resolve_spot_sim_reader_compatibility
    reader_compatibility=resolve_spot_sim_reader_compatibility(sources)
    if fit and reader_compatibility is None:raise ValueError('no exact reviewed original SIM source closure')
    if fit:
        clock=sample_native_fit_clock()
        if clock['interval']is None or as_of_ms>clock['interval'][0]:raise ValueError('original SIM as-of clock unavailable or future')
        from trading.native_training_qualification import _begin_native_training,_read_native_training
        run=_begin_native_training(native_training_qualification_callback,domain=training_domain)
        labels,corpus=_read_native_training(run,connections,subjects=subjects,scope=scope,as_of_ms=as_of_ms,
            raw_policy_sha256=raw_policy_sha256,deadline=deadline,closed_owner_services=closed_owner_services)
    else:
        labels,corpus=read_original_spot_sim_campaigns(connections,subjects=subjects,scope=scope,
            as_of_ms=as_of_ms,raw_policy_sha256=raw_policy_sha256,deadline=deadline)
        if spot_worker and labels:
            selected = {label.entry_id for label in labels}
            _closed_spot_worker_corpus_owner_basis(closed_owner_services,
                tuple(subject for subject in subjects if subject['entry_id'] in selected), scope)
    controls=dict(feature_order=target['feature_order'],min_train=min_train,test_size=test_size,purge_seconds=float(purge_seconds),
        ridge=ridge,calibration_fraction=calibration_fraction,min_calibration=min_calibration,
        grouping_policy=GROUPED_UTC_DAY_POLICY,skip_unready_folds=True,raw_feature_mode='original_typed_required_v1',
        raw_policy_sha256=corpus['raw_policy_sha256'],final_as_of=_utc_ms(as_of_ms).isoformat())
    worker_closed=bool(fit and training_domain==CLOSED_WORKER_DOMAIN and run is not None and labels)
    kind = SPOT_WORKER_CORPUS if spot_worker else (
        CLOSED_WORKER_REPORT_KIND if training_domain == CLOSED_WORKER_DOMAIN else REPORT_KIND)
    report=dict(kind=kind,
        schema_version=REPORT_SCHEMA,corpus=corpus,controls=controls,sources=sources,
        fit_requested=fit,state='corpus_only',model=None,trial_registration=None,
        same_actor_SIM_only=training_domain==DOMAIN and not spot_worker,reader_compatibility=reader_compatibility,
        worker_closed_audit_qualified=worker_closed,cash_label_qualified=False,
        account_truth_verified=False,source_authority_verified=False,serving_authorized=False,runtime_model_changed=False)
    if training_domain==CLOSED_WORKER_DOMAIN:
        report.update(training_domain=CLOSED_WORKER_DOMAIN,durable_cross_process_qualified=False)
    if spot_worker:
        report.update(training_domain=SPOT_WORKER_CORPUS, durable_cross_process_qualified=False)
    result=None
    if fit:
        groups=len({row.cluster_id for row in labels})
        if len(labels)<min_train+test_size or groups<3:
            report.update(state='fit_unready',fit_gaps=dict(actual_rows=len(labels),required_rows=min_train+test_size,
                actual_UTC_day_groups=groups,minimum_necessary_groups=3,
                reason='insufficient_real_campaign_rows_or_UTC_day_groups'))
        else:
            # Reject a corpus already over budget before preparing a trial.
            encode_original_sim_report(report)
            remaining_sqlite_timeout(deadline)
            from trading.native_training_qualification import _plan_native_training
            report['trial_registration']=_plan_native_training(run,registry_root,trial_id,
                experiment_name='original_spot_sim_grouped_training',sources=sources,
                dataset=dict(sha256=corpus['dataset_sha256'],scope=scope,label_basis=LABEL_BASIS,
                    target_domain=target,raw_policy_sha256=corpus['raw_policy_sha256']),controls=controls,
                baseline=dict(basis='fixed_original_grouped_estimator',prior_performance_verified=False),
                split_policy=dict(method='whole_utc_day_grouped_availability_purged',outer_purge_seconds=purge_seconds,
                    inner_purge='whole_cluster_max_label_ready_before_min_decision_lower',independent_holdout_verified=False))
            from trading.native_training_qualification import _fit_native_training
            result=_fit_native_training(run,labels,feature_order=tuple(target['feature_order']),min_train=min_train,
                test_size=test_size,purge=timedelta(seconds=purge_seconds),ridge=ridge,
                calibration_fraction=calibration_fraction,min_calibration=min_calibration,
                final_as_of=_utc_ms(as_of_ms),skip_unready_folds=True,
                grouping_policy=GROUPED_UTC_DAY_POLICY)
            report.update(state='fitted',model=asdict(result.final_model),grouping_policy=result.grouping_policy,
                grouping_audit=result.grouping_audit,final_grouping=result.final_grouping,
                folds=[asdict(item)for item in result.folds],skipped_unready_folds=[asdict(item)for item in result.skipped_unready_folds],
                predictions=[asdict(item)for item in result.predictions],calibration=asdict(result.calibration))
    if _sources()!=sources:raise ValueError('original SIM source closure changed during training')
    report=_plain(report);report['experiment_sha256']=_hash(report)
    encode_original_sim_report(report)
    remaining_sqlite_timeout(deadline)
    if result is not None:
        from trading.native_training_qualification import _complete_native_training
        _complete_native_training(run,report,result)
    return report


def build_original_spot_sim_artifact_template(report):
    """Pure projection; only actual qualified execution binds its opaque handle."""
    from trading import expectancy_contract_codec as codec
    from trading.native_model_consumer import _finalize
    from trading.original_spot_cash_contract import original_spot_sim_training_target_domain
    expected_kind=(CLOSED_WORKER_REPORT_KIND if report.get('training_domain')==CLOSED_WORKER_DOMAIN else REPORT_KIND)
    if(report['kind']!=expected_kind or report['schema_version']!=3 or report['state']!='fitted'
            or report['experiment_sha256']!=_hash({k:v for k,v in report.items()if k!='experiment_sha256'})):
        raise ValueError('completed original SIM report required')
    corpus=report['corpus'];scope=corpus['scope'];domain=original_spot_sim_training_target_domain(scope)
    selected_ids={p['entry_id']for p in corpus['campaign_projections']}
    rows=[row for row in corpus['raw_rows']if row['entry_id']in selected_ids]
    if not rows or len(rows)!=len(selected_ids):raise ValueError('actual selected original SIM feature envelopes missing')
    contracts=[_static_feature_contracts(row['normalized_feature_observation'])for row in rows]
    if any(item!=contracts[0]for item in contracts):raise ValueError('original SIM template mixes feature-policy cohorts')
    report_sha=report['experiment_sha256']
    def unknown(reason):return dict(status='unknown',value=None,evidence_refs=[],reason_code=reason)
    def known(value):return dict(status='known',value=value,evidence_refs=[dict(kind='training_report',
        id='original-sim-report-'+report_sha[:32],sha256=report_sha,witness_sha256=None,
        namespace_identity_ref_sha256=None)],reason_code=None)
    features=[dict(name=item['name'],unit=item['unit'],producer_policy_ref=known(item['producer_policy_sha256']),
        window_contract=known(item['window_contract']))for item in contracts[0]]
    controls=report['controls'];split={key:controls[key]for key in('min_train','test_size','purge_seconds','ridge',
        'calibration_fraction','min_calibration','grouping_policy','skip_unready_folds')}
    split['split_policy']='whole_utc_day_grouped_availability_purged'
    latest=max(datetime.fromisoformat(p['label_available_time'])for p in corpus['campaign_projections'])
    trial=report['trial_registration']
    if(type(trial)is not dict or trial['status']!='PLANNED'or trial['registered_before_evaluation']is not True):
        raise ValueError('actual original PLANNED trial required')
    flags=dict(research_only=True,**{key:False for key in('promotion_eligible','runtime_model_changed',
        'account_truth_verified','source_authority_verified','original_first_ack_verified',
        'retained_namespace_completeness_verified','full_private_io_coverage_verified',
        'startup_continuity_verified','statistical_independence_verified','independent_holdout_verified')})
    value=dict(schema_version=1,kind='bound_expectancy_artifact_v1',
        scope=dict(bot=scope['bot'],venue=scope['venue'],market_type='spot',execution_mode='SIM',
            account_scope=scope['account_scope'],allowed_directions=['LONG'],settlement_currency='USDT',
            consumer_policy_ref=unknown('native_consumer_not_yet_bound')),
        feature_contract=dict(feature_schema=domain['feature_schema'],feature_order=domain['feature_order'],
            features=features,missingness_policy='original_raw_known_required_v1',
            training_raw_coverage=known(dict(known_rows=len(selected_ids),unknown_rows=0,
                producer_policy_id=scope['bot'].lower()+'_raw_'+corpus['raw_policy_sha256']))),
        target_contract=dict(label_basis=LABEL_BASIS,output_unit=domain['label_unit'],
            denominator_basis=domain['denominator_basis'],cost_policy=domain['cost_policy_id'],
            cost_evidence_status='estimated_original_sim_model',cost_evidence_source='original_spot_model_cost_evidence_v1',
            cost_evidence_basis='original_binary64_model_outputs_exact_decimal_v1',qualified_label_directions=['LONG'],
            cashflow_assembly_policy_ref=unknown('native_SIM_assembly_not_yet_bound'),
            cost_policy_ref=unknown('native_SIM_cost_not_yet_bound'),
            direction_conditioning_policy_ref=unknown('native_SIM_direction_not_yet_bound')),
        training_contract=dict(dataset_sha256=corpus['dataset_sha256'],training_report_sha256=report_sha,
            training_report_digest_basis=REPORT_DIGEST_BASIS,trial_registration={key:trial[key]for key in
                ('trial_id','planned_params_sha256','status','registered_before_evaluation','registration_reused',
                 'historical_preregistration_verified','independent_trial_count_verified')},
            data_as_of_utc=datetime.fromisoformat(controls['final_as_of']).isoformat().replace('+00:00','Z'),max_retained_label_available_utc=latest.isoformat().replace('+00:00','Z'),
            split_controls=split,source_graph=[dict(path=path,**meta)for path,meta in sorted(report['sources'].items())],
            known_writer_reader_profile_ref=unknown('native_SIM_owner_reader_not_yet_bound'),
            environment_verification_status='unverified'),
        decision_policy=dict(policy_id='existing_net_expectancy_defaults_v1',min_expected_net_bps=0.,
            expected_value_operator='>',min_probability_positive=.5,probability_operator='>=',output_unit=domain['label_unit']),
        numeric_payload=report['model'],research_flags=flags,payload_sha256='0'*64,scope_sha256='0'*64,
        contract_sha256='0'*64,artifact_sha256='0'*64)
    return codec.decode_bound_expectancy_artifact(json.dumps(_finalize(value),allow_nan=False,
        sort_keys=True,separators=(',',':')).encode()).canonical_bytes


def _native_completion_facts(state,report,fitted):
    """DATA assembly inside existing native completion; this issues no handle."""
    from trading.original_raw_training import _interval,sample_native_fit_clock
    from trading.native_model_consumer import native_artifact_template_from_report
    from trading.expectancy_contract_codec import decode_bound_expectancy_artifact
    from trading.original_reader_profiles import resolve_spot_sim_reader_compatibility
    basis=state['basis']
    if(state['consumed']or fitted is not state['fitted']or fitted is None or basis is None
            or report['kind']!=(CLOSED_WORKER_REPORT_KIND if state['domain']==CLOSED_WORKER_DOMAIN else REPORT_KIND)
            or report.get('training_domain',DOMAIN)!=state['domain']
            or report['same_actor_SIM_only']!=(state['domain']==DOMAIN)
            or report['worker_closed_audit_qualified']!=(state['domain']==CLOSED_WORKER_DOMAIN)
            or report['schema_version']!=3 or report['state']!='fitted'
            or report['fit_requested']is not True or report['model']!=_plain(asdict(fitted.final_model))
            or report['experiment_sha256']!=_hash({k:v for k,v in report.items()if k!='experiment_sha256'})
            or _hash(report['corpus'])!=basis['corpus_sha256']or _sources()!=report['sources']
            or _hash(report['trial_registration'])!=state['planned_trial_sha256']
            or _hash(state['planned_trial'])!=state['planned_trial_sha256']
            or report['reader_compatibility']is None
            or resolve_spot_sim_reader_compatibility(report['sources'])!=report['reader_compatibility']):
        raise ValueError('native SIM report contradicts its actual once-read/fitted execution')
    owner=_closed_owner_basis(state['owner_services'],state['selected_subjects'],basis['scope'])
    if owner!=basis['owner_basis']:raise ValueError('closed SIM owner basis changed during actual fit')
    template=decode_bound_expectancy_artifact(native_artifact_template_from_report(report)).to_native()
    if (template['payload_sha256']!=_hash(report['model'])
            or template['training_contract']['dataset_sha256']!=basis['dataset_sha256']
            or template['training_contract']['training_report_sha256']!=report['experiment_sha256']):
        raise ValueError('actual native SIM template lost fitted model/report subjects')
    role_hashes={module+'.'+name:binding.sha256 for(module,name),(_,binding)in state['roles'].items()}
    profiles=dict(cashflow_assembly_policy=dict(kind='original_spot_sim_campaign_assembly_policy_v1',
            label_basis=LABEL_BASIS,role_hashes=role_hashes),
        cost_policy=dict(kind='original_spot_sim_modeled_target_policy_v1',target_domain=basis['target_domain']),
        direction_conditioning_policy=dict(kind='original_spot_sim_direction_policy_v1',allowed_directions=['LONG']),
        writer_reader_profile=dict(kind=('original_spot_sim_closed_worker_writer_reader_v1'
            if state['domain']==CLOSED_WORKER_DOMAIN else'original_spot_sim_same_actor_writer_reader_v1'),
            owner_basis=owner,role_hashes=role_hashes,feature_contracts=basis['feature_contracts']))
    observed=sample_native_fit_clock()
    facts=dict(schema_version=1,kind='native_training_qualification_facts_v1',domain=state['domain'],
        report_sha256=report['experiment_sha256'],dataset_sha256=basis['dataset_sha256'],
        numeric_payload_sha256=_hash(report['model']),raw_policy_sha256=basis['raw_policy_sha256'],
        artifact_template=template,partition_workflow=None,raw_basis_sha256=basis['raw_basis_sha256'],
        scope=basis['scope'],scope_sha256=_hash(basis['scope']),cost_policy=basis['cost_policy'],
        label_basis=LABEL_BASIS,allowed_directions=['LONG'],qualified_rows=basis['qualified_rows'],
        excluded_unready_rows=basis['excluded_rows'],cash_fragment_count=None,
        modeled_campaign_count=basis['qualified_rows'],profiles=profiles,
        profileFacts={key+'_sha256':_hash(value)for key,value in profiles.items()},
        fit_call_interval=_interval(state['fit_start'],state['fit_end']),
        report_observation_interval=_interval(observed,sample_native_fit_clock()),
        worker_closed_audit_qualified=state['domain']==CLOSED_WORKER_DOMAIN,
        cash_label_qualified=False,serving_authorized=False,
        account_truth_verified=False,source_authority_verified=False,runtime_model_changed=False)
    if state['domain']==CLOSED_WORKER_DOMAIN:
        facts.update(same_actor_SIM_only=False,durable_cross_process_qualified=False)
    return facts


def _training_domain():
    """Original Main owner and actual closed worker owners stay distinct."""
    from trading.native_training_qualification import _origin
    original,binding=_origin('trading.original_trend_worker_capture','_current_original_trend_sim_closed_read')
    current=original()
    actual,_=_origin('trading.original_trend_worker_capture','_current_original_trend_sim_closed_read')
    if actual is not original or not binding.matches(actual):raise ValueError('original worker receiver source changed')
    return DOMAIN if current is None else CLOSED_WORKER_DOMAIN


def _closed_worker_owner_basis(services,subjects,scope):
    """Selected effects must retain their exact own-worker completed audit."""
    from trading.native_training_qualification import _origin

    select, binding = _origin(__name__, '_selected_worker_owner_basis')
    result = select(services, subjects, scope, bot='TREND')
    current, _ = _origin(__name__, '_selected_worker_owner_basis')
    if current is not select or not binding.matches(current):
        raise ValueError('original TREND SIM worker owner selection changed')
    return result


def _closed_spot_worker_corpus_owner_basis(services, subjects, scope):
    from trading.native_training_qualification import _origin

    select, binding = _origin(__name__, '_selected_worker_owner_basis')
    result = select(services, subjects, scope, bot='SPOT')
    current, _ = _origin(__name__, '_selected_worker_owner_basis')
    if current is not select or not binding.matches(current):
        raise ValueError('original SPOT SIM worker owner selection changed')
    return result


def _spot_worker_corpus_active():
    from trading.native_training_qualification import _origin
    module = 'trading.original_trend_worker_capture'
    name = '_current_original_spot_sim_closed_read'
    function, binding = _origin(module, name)
    current = function()
    actual, _ = _origin(module, name)
    if actual is not function or not binding.matches(actual):
        raise ValueError('original SPOT worker corpus scope changed')
    return current is not None


def _selected_worker_owner_basis(services, subjects, scope, *, bot):
    from trading.native_training_qualification import _origin
    from trading.original_persistence_receipts import canonical as original_canonical
    from trading.original_trend_worker_capture import SpotSimSourceClosedAudit
    canonical_fn,canonical_binding=_origin('trading.original_persistence_receipts','canonical')
    if original_canonical is not canonical_fn:raise ValueError('original closed-worker canonical alias changed')
    module = 'trading.original_trend_worker_capture'
    spot = bot == 'SPOT'
    accessor = '_current_original_spot_sim_closed_read' if spot else '_current_original_trend_sim_closed_read'
    facts_name = 'TrendSimSourceClosedAudit.to_native' if spot else '_closed_audit_facts'
    function,binding=_origin(module, accessor)
    facts_fn,facts_binding=_origin(module, facts_name)
    current=function(refresh=True)
    if current is None or scope.get('bot')!=bot or scope.get('mode')!='SIM'or scope.get('market_type')!='spot':
        raise ValueError('actual original SIM closed-worker source required')
    if spot and any(type(audit) is not SpotSimSourceClosedAudit
                    or getattr(type(audit), 'to_native') is not facts_fn for _, audit in current.sources):
        raise ValueError('original SPOT worker audit accessor changed')
    expected=tuple(service for service,_ in current.sources)
    if(type(services)is not tuple or len(services)!=len(expected)
            or any(a is not b for a,b in zip(services,expected,strict=True))):
        raise ValueError('exact complete original closed-worker services required')
    selected_operations=set();capture_audits=[];selected_roles=set()
    for subject in subjects:
        options=subject['cash_options']
        refs=(subject['feature_reference'],subject['upstream_reference'],*subject['producer_references'],
            *options['observation_receipts'],*options['finance_receipts'])
        if options.get('owner_receipt')is not None:refs+=options['owner_receipt'],
        for reference in refs:
            matches=[]
            for service,audit in current.sources:
                if canonical_fn(service.scope)!=canonical_fn(scope):raise ValueError('closed worker source scope differs')
                for index,group in enumerate(audit.operation_references):
                    values=tuple(ref for _,items in group for ref in items)
                    if any(ref.record_id==reference.record_id and ref.observation is reference.observation
                            and ref.delivery is reference.delivery and ref.context is reference.context for ref in values):
                        matches.append((service,audit,index))
                if reference in subject['producer_references']and any(
                        ref.record_id==reference.record_id and ref.observation is reference.observation
                        and ref.delivery is reference.delivery and ref.context is reference.context for ref in audit.public_references):
                    matches.append((service,audit,None))
            if len(matches)!=1 or reference.delivery is None:
                raise ValueError('selected original effect has no unique actual closed-worker owner')
            service,audit,index=matches[0]
            if service.backend.delivery_for(reference.record_id)is not reference.delivery:
                raise ValueError('selected original closed-worker delivery changed')
            facts=facts_fn(audit);selected_roles.add(facts['role'])
            if index is None:continue
            operation_ref,normal,present,capture_ref=audit.completed_operations[index]
            operation=operation_ref();capture=None if capture_ref is None else capture_ref()
            if(operation is None or normal is not True or(present and capture is None)
                    or operation.feature_capture is not capture):
                raise ValueError('original completed operation capture identity changed')
            if id(operation)in selected_operations:continue
            selected_operations.add(id(operation))
            if capture is not None:capture_audits.append(facts['entry_capture_health'][index])
    function(refresh=True)
    actual,_=_origin(module, accessor)
    if actual is not function or not binding.matches(actual):raise ValueError('closed-worker owner reader source changed')
    actual_facts,_=_origin(module, facts_name)
    if actual_facts is not facts_fn or not facts_binding.matches(actual_facts):raise ValueError('closed audit accessor changed')
    from trading.original_persistence_receipts import canonical as current_canonical
    actual_canonical,_=_origin('trading.original_persistence_receipts','canonical')
    if(current_canonical is not canonical_fn or actual_canonical is not canonical_fn
            or not canonical_binding.matches(actual_canonical)):
        raise ValueError('original closed-worker canonical source changed')
    return dict(kind=('original_spot_sim_worker_corpus_owner_basis_v1' if spot
                      else 'original_spot_sim_closed_worker_owner_basis_v1'),
        actor_policy=SPOT_WORKER_CORPUS if spot else CLOSED_WORKER_DOMAIN,worker_closed_audit_qualified=True,
        same_actor_SIM_only=False,durable_cross_process_qualified=False,
        services=[dict(facts_fn(audit)['writer'],capture_failures=facts_fn(audit)['service_capture_failures'])
            for _,audit in current.sources],
        selected_operation_count=len(selected_operations),selected_entry_capture_audits=capture_audits,
        selected_original_worker_roles=sorted(selected_roles),
        closed_source_audit_sha256=[_hash(facts_fn(audit))for _,audit in current.sources])
