"""First SPOT corpus adapter over durable native cash joins; NO alternate fit.

This stage deliberately cannot issue GroupedCandidateLabel yet: current
native APIs do not prove Raw6 market windows, late-fee/FX maturity or the
accepted domain training profile. The real persistence/join is implemented
below this adapter, rather than reporting the old standalone collector gap.
"""
from collections import Counter
from dataclasses import dataclass
from datetime import datetime,timezone
import time
from trading.original_persistence_receipts import canonical,digest

FEATURE_ORDER=('score','confidence','change_pct','rsi_15m','rsi_1h','rsi_4h')
FEATURE_SCHEMA='original_spot_preentry_v1'
COST_POLICY='spot_native_signed_currency_cash_v1'
from trading.original_spot_cash_contract import SIM_COST_POLICY,original_spot_cost_data_profile
_FEATURE_DOMAINS={'SPOT':(FEATURE_SCHEMA,FEATURE_ORDER),'TREND':('original_trend_preentry_v1',('trend_votes','realized_vol','size_multiplier'))}


@dataclass(frozen=True,slots=True)
class OriginalSpotCampaignReference:
    entry_id:str
    symbol:str
    observation_receipts:tuple
    finance_receipts:tuple
    owner_receipt:object
    cash_receipts:tuple
    selected_cash_observation_ids:tuple


def read_original_spot_campaigns(connection,*,campaigns,finance_connection,journal_capability,
        owner_journal_capability,scope,as_of,cost_policy,deadline):
    from core.original_spot_cash_reader import read_original_spot_private_cash,read_original_spot_modeled_cost
    if(type(scope)is not dict or scope.get('bot')not in _FEATURE_DOMAINS or scope.get('market_type')!='spot'
            or scope.get('mode')not in('LIVE','SIM')
            or cost_policy!=(COST_POLICY if scope['mode']=='LIVE'else SIM_COST_POLICY)):
        raise ValueError('explicit original SPOT/TREND mode-specific cost domain required')
    feature_schema,feature_order=_FEATURE_DOMAINS[scope['bot']]
    cost_profile=original_spot_cost_data_profile(scope)
    if type(as_of)is not datetime or as_of.tzinfo is None or as_of.utcoffset()is None:
        raise ValueError('explicit original UTC as_of required')
    as_of=as_of.astimezone(timezone.utc);cutoff=int(as_of.timestamp()*1000)
    if type(campaigns)is not tuple or len(campaigns)>128:raise ValueError('bounded explicit campaign reference roster')
    used=set();cash=[];excluded=Counter();raw_known=0;total_bytes=0
    for reference in campaigns:
        if time.monotonic()>=deadline:raise TimeoutError('native SPOT corpus deadline')
        if type(reference)is not OriginalSpotCampaignReference:raise ValueError('actual reference object required, not imported labeldict')
        if reference.entry_id in used:raise ValueError('duplicate original campaign generation')
        used.add(reference.entry_id)
        reader=read_original_spot_private_cash if scope['mode']=='LIVE'else read_original_spot_modeled_cost
        if scope['mode']=='SIM'and(reference.cash_receipts or reference.selected_cash_observation_ids):
            raise ValueError('SIM modeled costs cannot consume private cash receipts or selected snapshots')
        options=dict(cash_receipts=reference.cash_receipts,selected_cash_observation_ids=reference.selected_cash_observation_ids)if scope['mode']=='LIVE'else{}
        result=reader(connection,observation_receipts=reference.observation_receipts,
            finance_receipts=reference.finance_receipts,owner_receipt=reference.owner_receipt,
            **options,finance_connection=finance_connection,journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
            expected_scope=scope,entry_id=reference.entry_id,symbol=reference.symbol,cutoff_ms=cutoff,deadline=deadline)
        features=[row['record']['observation']for row in result['lifecycle']['observations']
            if row['record']['kind']=='original_spot_feature_receipt_v1']
        if len(features)==1:
            feature=features[0]
            if feature['feature_schema']!=feature_schema or feature['feature_order']!=list(feature_order):
                raise ValueError('wrong original bot-specific feature schema')
            good=True
            for row in feature['features']:
                status='known_category'if row['name']=='confidence'else'known_numeric'
                good=good and row['policy_known']and row['raw_status']==status
            raw_known+=int(good)
            if not good:excluded['raw6_unknown_or_policy_fallback'if scope['bot']=='SPOT'else'raw3_unknown_or_policy_fallback']+=1
        else:excluded['one_original_raw6_feature_required'if scope['bot']=='SPOT'else'one_original_raw3_feature_required']+=1
        for reason in result['unavailable_reason_codes']+result['policy_unavailable_reason_codes']:excluded[reason]+=1
        body=result['cash_evidence']if scope['mode']=='LIVE'else result['modeled_cost_evidence']
        audit=dict(entry_id=reference.entry_id,symbol=reference.symbol,state=result['state'],
            cost_domain='private_execution_snapshot'if scope['mode']=='LIVE'else'original_SIM_model_outputs',
            selected_snapshots=result['selected_snapshots']if scope['mode']=='LIVE'else[],
            cash_evidence_sha256=body['evidence_sha256']if body is not None and scope['mode']=='LIVE'else None,
            cash_target=body['target']if body is not None and scope['mode']=='LIVE'else None,
            modeled_cost_evidence_sha256=body['evidence_sha256']if body is not None and scope['mode']=='SIM'else None,
            modeled_cost_target=body['target']if body is not None and scope['mode']=='SIM'else None,
            cash_data_status=None if body is None else body['data_status'],unavailable_reason_codes=result['unavailable_reason_codes'],
            policy_unavailable_reason_codes=result['policy_unavailable_reason_codes'],available_by_ms=result['available_by_ms'],available_at_cutoff=result['available_at_cutoff'])
        total_bytes+=len(canonical(audit))
        if total_bytes>2*1024*1024:raise ValueError('bounded original SPOT corpus audit exhausted; no partial corpus/fit')
        cash.append(audit)
    metadata=dict(kind='original_spot_campaign_corpus',schema_version=1,scope=dict(scope),as_of=as_of.isoformat(),
        feature_schema=feature_schema,feature_order=list(feature_order),label_unit=cost_profile['label_unit'],
        label_cost_policy=cost_policy,denominator_basis=cost_profile['denominator_basis'],cost_data_profile=cost_profile,
        campaign_cash_audit=cash if scope['mode']=='LIVE'else[],
        campaign_modeled_cost_audit=cash if scope['mode']=='SIM'else[],
        cash_snapshot_join_count=sum(row['state']=='RECORDED'for row in cash)if scope['mode']=='LIVE'else 0,
        modeled_cost_join_count=sum(row['state']=='RECORDED'for row in cash)if scope['mode']=='SIM'else 0,
        original_raw6_numeric_category_complete_count=raw_known if scope['bot']=='SPOT'else 0,
        original_raw3_numeric_complete_count=raw_known if scope['bot']=='TREND'else 0,qualified_labels=0,excluded_campaigns=dict(sorted(excluded.items())),
        native_fit_eligible=False,grouping_policy='entry_utc_day_v1',
        source_authority_verified=False,account_truth_verified=False,cash_label_qualified=False,
        native_training_qualified=False,serving_authorized=False,full_goal_complete=False)
    metadata['dataset_sha256']=digest(metadata)
    # Do not bypass train_original_futrend._scope, call an estimator directly,
    # register trials or make a second authority registry while gates are open.
    return [],metadata
