"""Advisory FUTURES candidate projection on existing native readers.

This is a software-evidence projection, not a qualification callback. It cannot
supply known private costs, missing Raw6 windows or a training descriptor. Public
estimated and private payment policies remain separate. No label is fabricated.
"""
from datetime import datetime,timezone
from core.original_futures_fragment_cost_reader import read_original_futures_fragment_costs
from trading.original_futures_runtime_capture import FEATURE_ORDER,FEATURE_UNITS
from trading.original_persistence_receipts import canonical,digest


def read_original_futures_campaign_candidate(connection,*,cost_receipts,observation_receipts,
        finance_receipts,owner_receipt=None,finance_connection,journal_capability,
        owner_journal_capability,expected_scope,entry_id,symbol,direction,cutoff_ms=None,deadline):
    evidence=read_original_futures_fragment_costs(connection,cost_receipts=cost_receipts,
        observation_receipts=observation_receipts,finance_receipts=finance_receipts,
        owner_receipt=owner_receipt,finance_connection=finance_connection,
        journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
        expected_scope=expected_scope,entry_id=entry_id,symbol=symbol,direction=direction,
        cutoff_ms=cutoff_ms,deadline=deadline)
    lifecycle=evidence['lifecycle'];missing=list(evidence['missing'])
    feature=[row for row in lifecycle['observations']
        if row['record']['kind']=='original_futures_feature_receipt_v1']
    raw6=[];candidate_utc_day=None;candidate_interval=None;reference=None
    if len(feature)!=1:missing.append('one_original_raw6_feature_receipt')
    elif cutoff_ms is not None and not feature[0]['available_at_cutoff']:
        missing.append('raw6_feature_not_available_at_cutoff')
    else:
        result=feature[0];source=result['record']['observation']
        if (source['feature_schema']!='original_futures_preentry_v1'
                or source['feature_order']!=list(FEATURE_ORDER)):
            raise ValueError('original FUTURES Raw6 schema/order differs')
        if len(source['features'])!=6:raise ValueError('exact original Raw6 projection required')
        for item,name,unit in zip(source['features'],FEATURE_ORDER,FEATURE_UNITS):
            if item['name']!=name or item['unit']!=unit:raise ValueError('original Raw6 consumer units differ')
            # Preserve actual fallback/null/knownness; public funding rate is
            # percentage points and cannot stand in for a private cash debit.
            raw6.append(dict(item))
            if item['known'] is not True:missing.append('raw6_'+name+'_source_unknown')
        reference=dict(record_id=result['record']['record_id'],observation_id=source['observation_id'],
            observation_sha256=digest(source))
        # The existing clock proof must be current source/process-bound. Never
        # group by sell_time, recovery time or a caller-supplied datetime.
        clock=source['observed_interval']['clock_before']
        from core.native_finance_receipt_reader import _clock_upper
        if (result['original_first_ack_verified'] and result['available_at_cutoff']
                and clock['status']=='known' and _clock_upper(clock,clock['monotonic_after_ns']) is not None):
            low,high=clock['lower_ms'],clock['upper_ms']
            lower_day=datetime.fromtimestamp(low/1000,timezone.utc).date()
            upper_day=datetime.fromtimestamp(high/1000,timezone.utc).date()
            candidate_interval=dict(lower_ms=low,upper_ms=high)
            if lower_day==upper_day:candidate_utc_day='utc-day:'+lower_day.isoformat()
            else:missing.append('raw6_candidate_interval_crosses_utc_group_boundary')
        else:missing.append('original_candidate_clock_unknown')
    # These are actual absent source joins, not bool parameters a caller can
    # override. GroupedCandidateLabel/GroupedFitter already exist and are reused
    # only by a future separately qualified reader/descriptor after these close.
    missing.extend(('raw6_native_upstream_dag_window_cohort_missing',
        'native_private_fragment_fee_source_missing','native_private_fragment_funding_source_missing',
        'futures_native_grouped_reader_descriptor_and_current_profile_missing'))
    filled=[row['record']['observation']['native_result'] for row in lifecycle['observations']
        if row['record']['kind']=='original_futures_entry_receipt_v1']
    margin=filled[0]['margin_usdt'] if len(filled)==1 else None
    booked_visible = cutoff_ms is None or evidence['available_at_cutoff']
    if not booked_visible:
        missing.append('booked_net_diagnostic_not_available_at_cutoff')
    # Diagnostic only: SQL profit is already net. Never deduct fees/funding a
    # second time. Missing private costs mean this value is NOT a training label.
    net_booked_return_bps=(10000*evidence['net_booked_profit_usdt']/margin
        if booked_visible and evidence['technical_scalar_cost_join_verified']
        and type(margin) in (int,float) and margin>0 else None)
    return dict(state='UNREADY',entry_id=entry_id,scope=dict(expected_scope),direction=direction,
        feature_schema='original_futures_preentry_v1',feature_order=list(FEATURE_ORDER),raw6=raw6,
        feature_reference=reference,candidate_observed_interval=candidate_interval,
        fixed_entry_utc_day_group=candidate_utc_day,grouping_policy='entry_utc_day_v1',
        technical_scalar_cost_join_verified=evidence['technical_scalar_cost_join_verified'],
        quantity_conservation_verified=lifecycle['quantity_conservation_verified'],
        margin_conservation_verified=lifecycle['margin_conservation_verified'],
        booked_net_margin_return_bps_diagnostic=net_booked_return_bps,net_return_bps=None,
        label_available_time=None,grouped_candidate_label=None,labels=(),
        missing=sorted(set(missing)),available_by_ms=evidence['available_by_ms'],
        private_fee_knownness='unknown',private_funding_knownness='unknown',
        cost_policy='original_futures_booked_scalar_cost_v1',
        source_authority_verified=False,account_truth_verified=False,cash_label_qualified=False,
        raw_training_qualified=False,native_training_qualified=False,serving_authorized=False,
        full_goal_complete=False)
