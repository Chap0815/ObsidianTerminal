"""Pure consistency checks for a schema2 original raw-training report.

These checks resolve report content, not native source/account authority. They
perform no I/O and never recover missing producer facts from a declaration.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json

from trading.expectancy_contract_codec import _shape as _wire_shape, _DEFS, _facts_and_clocks

MODE = 'original_typed_required_v1'
SELECTION = 'exact_schema7_native_raw5_available_v1'
ORDER = ('score','spread_bps','funding_rate_pct','trend_votes','realized_vol')
UNITS = ('quality_score_points_0_100','price_spread_bps_of_mid','percentage_points','count','simple_bar_return_std_ratio')
SOURCE_FOR = dict(score='native_entry_quality',spread_bps='native_spread',funding_rate_pct='native_funding',
    trend_votes='native_trend_signal',realized_vol='native_trend_signal')
POLICY_ROLES = {'native_closed_bars': {'parse_closed_bars'},
    'native_trend_signal': {'trend_signal','realized_vol'},'native_spread':set(),
    'native_funding':set(),'native_entry_quality':{'entry_quality'}}
# Each reviewed fitter source is bound to its complete loaded manifest.
# These pairs validate observations without granting model or source authority.
_FITTER_MANIFEST_BY_SOURCE = {
    'e79cffabbce1a547889222ab6b4e0aa070578a7636115b2723a5b2029ac4653b':
        '25bc19fed8fb32a2b71cf05021a407ab9638c2679401418c29cd12d50a49feef',
    '961d36f0933a7c4fcefcc24bceedb9bffed96f007b4f1a45d48bc81719aaa205':
        '808fef3aa56293fea87f66f4290facfdf95a2606f6ae45e487124331870b978b',
}


def _hash(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),
        ensure_ascii=False,allow_nan=False).encode('utf8')).hexdigest()


def _closed(value,fields):
    if type(value) is not dict or set(value)!=set(fields):
        raise ValueError('invalid closed original raw report content')


def _sha(value):
    if type(value) is not str or len(value)!=64 or any(c not in '0123456789abcdef' for c in value):
        raise ValueError('invalid original raw report content digest')
    return value


def _count(value):
    if type(value) is not int or value<0:
        raise ValueError('invalid original raw report count')
    return value


def _utc(value):
    if type(value) is not str:
        raise ValueError('original raw report time must be explicit')
    instant=datetime.fromisoformat(value.replace('Z','+00:00'))
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError('original raw report time must be aware')
    return instant.astimezone(timezone.utc)


def _reference(value):
    _closed(value,('record_id','sha256','witness_sha256'))
    if type(value['record_id']) is not str or len(value['record_id'])!=32 or any(
            c not in '0123456789abcdef' for c in value['record_id']):
        raise ValueError('original raw record reference identity is invalid')
    _sha(value['sha256']);_sha(value['witness_sha256'])
    return value['record_id']


def _policy(value):
    _closed(value,('schema_version','kind','feature_schema','feature_order','features','source_bindings','static_inputs'))
    if (type(value['schema_version']) is not int or value['schema_version']!=1
            or value['kind']!='original_futrend_raw_training_policy_v1'
            or value['feature_schema']!='original_futrend_preentry_v1' or value['feature_order']!=list(ORDER)
            or type(value['features']) is not list or len(value['features'])!=5):
        raise ValueError('unsupported original raw producer policy')
    if type(value['source_bindings']) is not list or len(value['source_bindings'])!=5:
        raise ValueError('original raw producer policy is incomplete')
    bindings={}
    for source in value['source_bindings']:
        _closed(source,('kind','source_loaded_sha256','policy_loaded'))
        kind=source['kind']
        if type(kind) is not str or kind not in POLICY_ROLES or kind in bindings:
            raise ValueError('original raw producer role differs')
        _sha(source['source_loaded_sha256'])
        if type(source['policy_loaded']) is not list or len(source['policy_loaded'])!=len(POLICY_ROLES[kind]):
            raise ValueError('original raw policy dependencies differ')
        roles=set()
        for item in source['policy_loaded']:
            _closed(item,('role','sha256'));_sha(item['sha256'])
            if type(item['role']) is not str or item['role'] not in POLICY_ROLES[kind] or item['role'] in roles:
                raise ValueError('original raw policy dependency role differs')
            roles.add(item['role'])
        bindings[kind]=source
    for feature,name,unit in zip(value['features'],ORDER,UNITS,strict=True):
        _closed(feature,('name','unit','producer_policy_sha256','source_kind','window_contract'))
        source=SOURCE_FOR[name]
        if (feature['name']!=name or feature['unit']!=unit or feature['source_kind']!=source
                or feature['producer_policy_sha256']!=bindings[source]['source_loaded_sha256']):
            raise ValueError('original raw feature policy contradicts its native source')
        _wire_shape(feature['window_contract'],_DEFS['WindowSpec']);_facts_and_clocks(feature['window_contract'])
        if any(feature['window_contract'][key] is not None for key in
                ('producer_window_start_utc','producer_window_end_utc')):
            raise ValueError('a global policy cannot use a particular row time range')
    static=value['static_inputs']
    _closed(static,('native_closed_bars','native_trend_signal','native_spread','native_entry_quality'))
    _closed(static['native_closed_bars'],('timeframe','interval_ms'))
    _closed(static['native_trend_signal'],('trend_params','vol_lookback','currently_held'))
    _closed(static['native_entry_quality'],('spread_limit_pct','funding_limit_pct'))
    if static['native_spread']!={'source_selection_policy':'native_ticker_then_book_v1'}:
        raise ValueError('dynamic spread input is not a global policy')
    _closed(static['native_trend_signal']['trend_params'],('sma_fast','sma_slow','cross_fast','cross_slow','vote_min','exit_vote'))
    if (any(type(v) is not int for v in static['native_trend_signal']['trend_params'].values())
            or type(static['native_trend_signal']['vol_lookback']) is not int
            or type(static['native_trend_signal']['currently_held']) is not bool):
        raise ValueError('native signal policy parameters are not exact')
    tf=static['native_closed_bars']['timeframe']
    if tf not in ('1h','4h','1d') or type(static['native_closed_bars']['interval_ms']) is not int or static['native_closed_bars']['interval_ms']!={'1h':3600000,'4h':14400000,'1d':86400000}[tf]:
        raise ValueError('native bar policy interval differs')
    for number in static['native_entry_quality'].values():
        if type(number) not in (int,float):
            raise ValueError('native quality policy limit is not numeric')
    for feature in value['features']:
        window=feature['window_contract'];name=feature['name']
        if window['policy_id']!='native_'+name+'_used_inputs_v1' or window['settlement_interval_seconds'] is not None:
            raise ValueError('native feature policy window identity differs')
        if name in ('trend_votes','realized_vol'):
            count=(max(static['native_trend_signal']['trend_params'][key] for key in
                ('sma_fast','sma_slow','cross_fast','cross_slow')) if name=='trend_votes'
                else static['native_trend_signal']['vol_lookback']+1)
            if window['timeframe']!=tf or window['lookback_bars']!=count:
                raise ValueError('native feature window differs from the actually used policy parameters')
        elif window['timeframe'] is not None or window['lookback_bars'] is not None:
            raise ValueError('point feature cannot claim a different bar policy')
    return value


def validate_strict_raw_training_basis(report,corpus,controls):
    """Recompute every added preimage; retain unknown consumer/authority facts."""
    raw=corpus.get('raw_training')
    _closed(raw,('schema_version','kind','mode','state','selection_policy_id','raw_policy_sha256',
        'producer_policy_id','producer_policy','coverage','selected_entry_ids','cash_audit','raw_basis_sha256'))
    if (type(raw['schema_version']) is not int or raw['schema_version']!=1
            or raw['kind']!='original_futrend_raw_training_basis_v1' or raw['mode']!=MODE
            or raw['selection_policy_id']!=SELECTION or _hash(report.get('raw_training'))!=_hash(raw)
            or controls.get('raw_feature_mode')!=MODE):
        raise ValueError('strict raw training selection contract differs')
    campaigns=corpus['campaigns'];identifiers=[row['entry_id'] for row in campaigns]
    if raw['selected_entry_ids']!=identifiers:
        raise ValueError('strict raw selected entries differ from fitter rows')
    _closed(raw['coverage'],('known_rows','unknown_rows','producer_policy_id'))
    if (_count(raw['coverage']['known_rows'])!=len(campaigns) or _count(raw['coverage']['unknown_rows'])!=0
            or raw['coverage']['producer_policy_id']!=raw['producer_policy_id']):
        raise ValueError('strict raw coverage differs from actual selected rows')
    audit=raw['cash_audit']
    _closed(audit,('cash_qualified_rows','strict_qualified_rows','raw_unavailable_cash_rows',
        'other_policy_cash_rows','reasons','cash_dataset_sha256'))
    counts={name:_count(audit[name]) for name in ('cash_qualified_rows','strict_qualified_rows',
        'raw_unavailable_cash_rows','other_policy_cash_rows')}
    if (counts['strict_qualified_rows']!=len(campaigns) or counts['cash_qualified_rows']!=
            len(campaigns)+counts['raw_unavailable_cash_rows']+counts['other_policy_cash_rows']):
        raise ValueError('strict raw selection must preserve separate cash diagnostics')
    _sha(audit['cash_dataset_sha256'])
    if type(audit['reasons']) is not dict or any(type(k) is not str for k in audit['reasons']):
        raise ValueError('strict raw exclusion diagnostics are invalid')
    for count in audit['reasons'].values():_count(count)
    policy=raw['producer_policy']
    if policy is None:
        if campaigns or raw['state']!='unready' or raw['raw_policy_sha256'] is not None or raw['producer_policy_id'] is not None:
            raise ValueError('missing original policy cannot qualify raw training')
    else:
        _policy(policy)
        if (raw['raw_policy_sha256']!=_hash(policy) or raw['producer_policy_id']!='futrend_raw_'+raw['raw_policy_sha256']
                or raw['state']!=('qualified' if campaigns else 'unready')):
            raise ValueError('strict raw policy identity differs')
    if controls.get('raw_policy_sha256')!=raw['raw_policy_sha256']:
        raise ValueError('strict raw controls do not name the resolved actual policy')
    rows=[]
    for campaign in campaigns:
        row=campaign.get('raw_training_row')
        _closed(row,('schema_version','kind','raw_policy_sha256','feature_observation_sha256','raw_available_time',
            'schema7_request_ref','schema7_completion_ref','raw_record_ref','producer_windows','evidence'))
        if (type(row['schema_version']) is not int or row['schema_version']!=1
                or row['kind']!='original_futrend_raw_training_row_v1' or row['raw_policy_sha256']!=raw['raw_policy_sha256']
                or _utc(row['raw_available_time'])>_utc(campaign['label_available_time'])):
            raise ValueError('strict raw row policy or maturity differs')
        _sha(row['feature_observation_sha256'])
        identities=[_reference(row[name]) for name in ('schema7_request_ref','schema7_completion_ref','raw_record_ref')]
        if len(set(identities))!=3 or type(row['evidence']) is not list or not 3<=len(row['evidence'])<=5003:
            raise ValueError('strict raw row needs exact independent stored references')
        refs={}
        for ref in row['evidence']:
            identity=_reference(ref)
            if identity in refs:raise ValueError('strict raw row repeats a retained reference')
            refs[identity]=ref
        if any(refs.get(row[name]['record_id'])!=row[name] for name in
                ('schema7_request_ref','schema7_completion_ref','raw_record_ref')):
            raise ValueError('strict raw row reference was not actually retained')
        if type(row['producer_windows']) is not list or len(row['producer_windows'])!=5:
            raise ValueError('strict raw row loses an actual producer window')
        for window,feature in zip(row['producer_windows'],policy['features'],strict=True):
            _closed(window,('name','window','producer_observation'))
            actual=window['window'];interval=window['producer_observation']
            _wire_shape(actual,_DEFS['WindowSpec']);_facts_and_clocks(actual)
            _wire_shape(interval,_DEFS['ClockInterval']);_facts_and_clocks(interval)
            if window['name']!=feature['name'] or interval['status']!='known':
                raise ValueError('strict raw row lacks its native measured producer')
            epoch=datetime(1970,1,1,tzinfo=timezone.utc)
            decision_delta=_utc(campaign['candidate_time'])-epoch
            decision_us=(decision_delta.days*86400+decision_delta.seconds)*1000000+decision_delta.microseconds
            maturity_delta=_utc(row['raw_available_time'])-epoch
            maturity_us=(maturity_delta.days*86400+maturity_delta.seconds)*1000000+maturity_delta.microseconds
            # Overlap can be ordered by the actual schema7 monotonic witness in
            # the native reader; a strictly later interval is contradictory.
            if interval['lower_ms']*1000>min(decision_us,maturity_us):
                raise ValueError('strict raw producer observation follows its entry or retained maturity')
            if any(actual[key]!=feature['window_contract'][key] for key in
                    ('policy_id','timeframe','lookback_bars','settlement_interval_seconds')):
                raise ValueError('strict raw row belongs to a different policy window')
            if actual['producer_window_start_utc'] is None or actual['producer_window_end_utc'] is None:
                raise ValueError('strict raw row loses its actual measured window range')
            delta=_utc(actual['producer_window_end_utc'])-datetime(1970,1,1,tzinfo=timezone.utc)
            end_us=(delta.days*86400+delta.seconds)*1000000+delta.microseconds
            if end_us>interval['upper_ms']*1000:
                raise ValueError('strict raw row window follows its native observation')
        rows.append(row)
    basis=dict(selection_policy_id=SELECTION,raw_policy_sha256=raw['raw_policy_sha256'],coverage=raw['coverage'],
        selected_entry_ids=identifiers,rows=rows)
    if raw['raw_basis_sha256']!=_hash(basis):
        raise ValueError('strict raw native basis digest differs')
    return raw


def validate_native_fit_observation(event, report):
    """A measured separate observation; never its own report/stage commit ACK."""
    flags=('original_first_ack_verified','report_commit_verified','stage_performed','activation_performed',
        'account_truth_verified','source_authority_verified','promotion_eligible')
    _closed(event,('schema_version','kind','observation_kind','subject_report_sha256','subject_dataset_sha256',
        'trial_id','fitter_loaded','fitter_loaded_sha256','fit_call_interval','report_observation_interval',
        'observation_sha256',*flags))
    if (type(event['schema_version']) is not int or event['schema_version']!=1
            or event['kind']!='original_futrend_native_fit_observation_v1'
            or event['observation_kind']!='fit_completion' or any(event[key] is not False for key in flags)
            or report['state']!='fitted' or event['subject_report_sha256']!=report['experiment_sha256']
            or event['subject_dataset_sha256']!=report['corpus']['dataset_sha256']
            or event['trial_id']!=report['trial_registration']['trial_id']):
        raise ValueError('native fit observation claims unsupported subjects or authority')
    _sha(event['fitter_loaded_sha256'])
    loaded=event['fitter_loaded']
    from trading.original_native_profiles import _manifest_bytes
    encoded=_manifest_bytes(loaded,'trading.expectancy_training','expanding_walk_forward_fit')
    source_sha=report['sources'].get('trading/expectancy_training.py',{}).get('sha256')
    _sha(source_sha)
    if (hashlib.sha256(encoded).hexdigest()!=_FITTER_MANIFEST_BY_SOURCE.get(source_sha)
            or _hash(loaded)!=event['fitter_loaded_sha256']):
        raise ValueError('native fit observation lost the original actual fitter identity')
    intervals=[]
    for key in ('fit_call_interval','report_observation_interval'):
        interval=event[key]
        _closed(interval,('status','lower_ms','upper_ms','monotonic_before_ns','monotonic_after_ns',
            'process_nonce','clock_bound_kind','clock_loaded_manifest_sha256','reason_code'))
        if (type(interval['monotonic_before_ns']) is not int or type(interval['monotonic_after_ns']) is not int
                or not 0<=interval['monotonic_before_ns']<=interval['monotonic_after_ns']
                or type(interval['process_nonce']) is not str or not interval['process_nonce']):
            raise ValueError('native fit observation lost its actual monotonic span')
        _sha(interval['clock_loaded_manifest_sha256'])
        if interval['status']=='known':
            if (type(interval['lower_ms']) is not int or type(interval['upper_ms']) is not int
                    or not 0<interval['lower_ms']<=interval['upper_ms']<2**63
                    or interval['clock_bound_kind']!='exchange_rtt_interval_v1' or interval['reason_code'] is not None):
                raise ValueError('invalid native fit clock bound')
        elif (interval['status']!='unknown' or interval['lower_ms'] is not None or interval['upper_ms'] is not None
                or interval['clock_bound_kind'] is not None or type(interval['reason_code']) is not str
                or not interval['reason_code']):
            raise ValueError('unavailable native fit time cannot be inferred')
        intervals.append(interval)
    if (intervals[0]['process_nonce']!=intervals[1]['process_nonce']
            or intervals[0]['monotonic_after_ns']>intervals[1]['monotonic_before_ns']):
        raise ValueError('native fit observation does not follow the actual fit')
    if event['observation_sha256']!=_hash({key:value for key,value in event.items() if key!='observation_sha256'}):
        raise ValueError('native fit observation content digest differs')
    return event
