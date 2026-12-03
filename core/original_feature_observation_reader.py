"""Read supplemental raw facts through exact native schema7/storage links.

An unavailable feature stays local. This reader never relabels a legacy scalar
as originally observed, changes a cash label, or grants namespace authority.
"""
from __future__ import annotations

import importlib
from types import FunctionType

from core.original_service_port_reader import _Budget, _read, read_original_entry_feature
from trading.expectancy_contract_codec import decode_original_feature_observation
from trading.original_feature_record_contract import KIND, validate_feature_schema7_link
from trading.original_persistence_receipts import canonical

_SOURCES = {
    'native_closed_bars': ('trading.futrend_flow_helpers','fetch_futrend_closes'),
    'native_trend_signal': ('trading.futrend_execution_policy','_run_futrend_scan'),
    'native_spread': ('trading.futrend_entry_policy','futrend_entry_shadow_snapshot'),
    'native_funding': ('trading.futrend_entry_policy','futrend_entry_shadow_snapshot'),
    'native_entry_quality': ('trading.futrend_entry_policy','futrend_entry_shadow_snapshot'),
}
_POLICIES = {
    'native_closed_bars': {'parse_closed_bars': ('trading.safe_numeric','parse_ohlcv_closes')},
    'native_trend_signal': {'trend_signal': ('trading.trend_signal','is_in_trend'),
                            'realized_vol': ('trading.vol_target','realized_vol')},
    'native_spread': {}, 'native_funding': {},
    'native_entry_quality': {'entry_quality': ('trading.entry_quality','score_futrend_entry')},
}


def _native_matches(manifest, role):
    """Use only code-owned roles, never import/execute a recorded arbitrary name."""
    from trading.loaded_code_identity import freeze_function
    module_name, name = role
    module = importlib.import_module(module_name)
    function = module.__dict__.get(name)
    if (type(function) is not FunctionType or function.__module__ != module_name
            or function.__qualname__ != name or function.__globals__ is not module.__dict__):
        return False
    binding = freeze_function(function)
    return canonical(manifest) == canonical(binding.manifest) and binding.matches(function)


def _availability(row):
    record, witness = row['record'], row['witness']
    upper = record.get('captured_observation', record.get('observation', {})).get('upper_ms')
    stored = None if witness is None else witness['available_by_ms']
    return max(upper, stored) if upper is not None and stored is not None else None


def _policies_match(evidence):
    expected = _POLICIES[evidence['kind']]
    supplied = evidence['policy_loaded']
    if {item['role'] for item in supplied} != set(expected) or len(supplied) != len(expected):
        return False
    return all(_native_matches(item['loaded'], expected[item['role']]) for item in supplied)


def _before_original_decision(interval, feature, process_id):
    if interval['status'] != 'known' or feature['decision_state'] != 'known':
        return False
    if interval['process_nonce'] != process_id or feature['request']['process_id'] != process_id:
        return False
    timing = feature['request']['predecision']
    # Overlapping clock uncertainty is not a later observation. The original
    # same-process monotonic sequence can prove order without changing either
    # UTC bound. A contradictory strictly future interval or reversed native
    # monotonic sequence still cannot qualify, even with disjoint UTC bounds.
    source_end, decision_start = interval['monotonic_after_ns'], timing['monotonic_before_ns']
    return (interval['lower_ms'] <= feature['decision_upper_ms']
        and interval['clock_loaded_manifest_sha256'] == timing['clock_loaded_sha256']
        and type(source_end) is int and type(decision_start) is int
        and 0 <= source_end <= decision_start)


def _original_bar_operands(source, records, symbol):
    """Join projected bars to the actual native returned OHLCV and clock."""
    roots = [record for record in records if record.get('phase')=='request'
        and record.get('request',{}).get('service')=='host.fetch_closes']
    if not roots:
        return False
    if len(roots)!=1:
        raise ValueError('original bars have ambiguous native fetch operands')
    root=roots[0]
    if root.get('fetch_invocation',{}).get('caller_facts',{}).get('symbol')!=symbol:
        raise ValueError('original bars belong to another native symbol')
    requests={record['record_id']:record for record in records if record.get('phase')=='request'}
    returns=[]; clocks=[]; timeframes=[]
    for record in records:
        if record.get('phase')!='completion':continue
        if (record.get('invocation_id')!=root['invocation_id']
                or record.get('invocation_sha256')!=root['invocation_sha256']):
            raise ValueError('original bars cross native fetch invocations')
        outcome=record.get('outcome') or {}
        if outcome.get('status')!='returned':continue
        response=outcome.get('response') or {}
        if response.get('type')!='value':continue
        service=record['request']['service']
        if service=='exchange.fetch_ohlcv':
            request=requests.get(record['request_event_id'])
            if request is None:return False
            args=request['request']['args']
            if len(args)<2 or args[0]!=symbol or args[1]!=source['inputs']['timeframe']:
                raise ValueError('original OHLCV operands differ from native request')
            returns.append(response['value'])
        elif service=='service.now_ms':clocks.append(response['value'])
        elif service=='host._timeframe':timeframes.append(response['value'])
    if not returns or not clocks or not timeframes:return False
    # This exact native fetch contract has one timeframe and one parser-clock
    # call. More than one successful OHLCV result requires the retry boundary's
    # actual returned value, rather than choosing a value by matching prices.
    if len(clocks)!=1 or len(timeframes)!=1:
        raise ValueError('original bars have ambiguous native policy operands')
    boundary=[record['outcome']['response']['value'] for record in records
        if record.get('phase')=='completion' and record.get('request',{}).get('service')=='service.with_network_retry'
        and record.get('outcome',{}).get('status')=='returned'
        and record['outcome'].get('response',{}).get('type')=='value']
    if len(boundary)!=1:return False
    bars=boundary[0]
    if not any(canonical(bars)==canonical(result) for result in returns):
        raise ValueError('original OHLCV retry return differs from native exchange operands')
    if (type(bars) is not list or any(type(row) is not list or len(row)<5 for row in bars)
            or canonical([[row[0],row[4]] for row in bars])!=canonical(source['inputs']['rows'])
            or timeframes[0]!=source['inputs']['timeframe']
            or type(clocks[0]) not in (int,float) or int(clocks[0])!=source['inputs']['now_ms']):
        raise ValueError('original OHLCV bars or clock differ from native operands')
    return bars


def _original_outputs_match(source):
    """Recheck code-owned current pure policies, never a recorded callable."""
    kind, inputs, outputs = source['kind'], source['inputs'], source['outputs']
    if kind not in ('native_funding','native_spread','native_trend_signal','native_entry_quality'):
        return True
    # A deliberately redacted unsupported operand cannot be replayed by
    # substituting a guessed value. Retain it as local unavailability.
    if kind in ('native_funding','native_spread','native_entry_quality') and any(
            type(value) is dict for value in inputs.values()):
        return False
    if kind=='native_funding':
        from trading.safe_numeric import safe_float
        expected=None if inputs['funding_raw'] is None else safe_float(inputs['funding_raw'])*100.
        actual=outputs['funding_rate_pct']
    elif kind=='native_spread':
        from trading.safe_numeric import safe_float
        bid,ask=safe_float(inputs['bid_raw']),safe_float(inputs['ask_raw'])
        expected=(ask-bid)/((bid+ask)/2.)*100. if bid>0 and ask>0 else None
        actual=outputs['spread_pct']
    elif kind=='native_trend_signal':
        from trading.trend_signal import TrendParams,is_in_trend
        from trading.vol_target import realized_vol
        trend,votes,_=is_in_trend(inputs['closes'],TrendParams(**inputs['trend_params']),
            currently_held=inputs['currently_held'])
        expected=dict(in_trend=trend,votes=votes,vol=realized_vol(inputs['closes'],inputs['vol_lookback']))
        actual=outputs
    else:
        if outputs['score_error']:
            return False
        from trading.entry_quality import score_futrend_entry
        expected=score_futrend_entry(**inputs).score
        actual=outputs['score']
    if canonical(actual)!=canonical(expected):
        raise ValueError('original native producer output differs from its recorded operands')
    return True


def read_original_feature_observation(connection, record_id, *, expected_scope,
        expected_invocation_id, schema7_completion_event_id=None, cutoff_ms=None, _budget=None):
    """Read a given supplement and schema7 pair from caller-owned snapshots.

    ``schema7_completion_event_id`` is explicit. Missing completion/witnesses
    remain unavailable; the reader never searches for a successful last row.
    """
    connections = tuple(connection) if type(connection) in (list,tuple) else (connection,)
    if (not 1 <= len(connections) <= 128 or len({id(conn) for conn in connections}) != len(connections)
            or any(not conn.in_transaction or conn.execute('PRAGMA read_uncommitted').fetchone()[0]
                   for conn in connections)):
        raise ValueError('feature observation requires independently pinned isolated snapshots')
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63):
        raise ValueError('invalid feature observation cutoff')
    budget = _Budget() if _budget is None else _budget
    row = _read(connections, record_id, budget)
    if row is None:
        return None
    value = row['record']
    if (value['kind'] != KIND or canonical(value['scope']) != canonical(expected_scope)
            or value['invocation_id'] != expected_invocation_id):
        raise ValueError('raw feature observation scope or invocation mismatch')
    link = value['schema7_link']
    feature = read_original_entry_feature(connections, link['request_event_id'], schema7_completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _budget=budget)
    if feature is None:
        # A missing linked capture is a local gap, not a malformed value or
        # permission to discard other usable campaigns in the supplied slice.
        parsed=decode_original_feature_observation(canonical(value['observation']))
        return dict(kind='original_feature_observation_read_v1',state='INCOMPLETE',
            record_id=record_id,record_sha256=row['record_sha256'],record=value,witness=row['witness'],
            schema7=None,parsed_observation=parsed,qualified_raw_features=(),
            unavailable_field_paths=tuple(sorted(set(parsed.unresolved_paths)|{'$/native_schema7_request'})),
            available_by_ms=None,available_at_cutoff=False,full_private_io_coverage_verified=False,
            source_authority_verified=False,account_truth_verified=False,original_first_ack_verified=False,
            retained_namespace_completeness_verified=False,promotion_eligible=False)
    validate_feature_schema7_link(value, feature['request'], feature['record_sha256'])
    parsed = decode_original_feature_observation(canonical(value['observation']))
    unavailable = set(parsed.unresolved_paths)
    evidence = {item['evidence_sha256']: item for item in value['producer_evidence']}
    source_ready, source_available = {}, []
    for fingerprint, source in evidence.items():
        budget.check()
        # Missing current native identity is local unavailability. No recorded
        # historical callable is executed as a resolver or substitute producer.
        clock = source['observed_interval']
        good = (_native_matches(source['source_loaded'], _SOURCES[source['kind']])
                and _policies_match(source) and clock['status'] == 'known'
                and _native_matches(source['clock_loaded'], ('core.clock','availability_time_interval_ms')))
        source_records=[]
        for ref in source['source_refs']:
            native = _read(connections, ref['record_id'], budget)
            if native is None:
                good=False
                continue
            if native['record_sha256'] != ref['record_sha256']:
                raise ValueError('raw feature source references another retained record')
            source_record = native['record']
            if (source_record['scope'] != expected_scope
                    or source_record.get('process_id') != value['process_id']):
                raise ValueError('raw feature source leaves original scope or process')
            source_records.append(source_record)
            available = _availability(native)
            if available is None:
                good = False
            else:
                source_available.append(available)
        if source['kind']=='native_closed_bars':
            bars=_original_bar_operands(source,source_records,value['observation']['caller_scope']['symbol'])
            if bars is False:
                good=False
            elif good:
                from trading.safe_numeric import parse_ohlcv_closes
                closes=parse_ohlcv_closes(bars,expected_interval_ms=source['inputs']['interval_ms'],
                    now_ms=source['inputs']['now_ms'])
                if canonical(closes)!=canonical(source['outputs']['closes']):
                    raise ValueError('original bars parser result differs from native operands')
        elif good:
            good=_original_outputs_match(source)
        source_ready[fingerprint] = good
    for fingerprint,source in evidence.items():
        if source['kind']=='native_trend_signal':
            linked=source['inputs']['bars_evidence_sha256']
            source_ready[fingerprint]=source_ready[fingerprint] and source_ready.get(linked,False)
    qualified = []
    for i, item in enumerate(value['observation']['features']):
        ref = item['original_raw_source_ref']
        source = None if ref is None else evidence.get(ref['sha256'])
        good = item['raw_status'] == 'known_numeric' and source is not None and source_ready[source['evidence_sha256']]
        if source is not None and ref['id'] != source['evidence_id']:
            raise ValueError('feature raw evidence identity and digest differ')
        if good:
            interval = item['producer_observation']
            good = _before_original_decision(interval, feature, value['process_id'])
        if good:
            qualified.append(item['name'])
        else:
            unavailable.add('$/features/'+str(i)+'/native_original_qualification')
    bounds = [_availability(row), feature['available_by_ms']]
    available = None if any(bound is None for bound in bounds) else max(*bounds, *source_available)
    at_cutoff = available is not None and (cutoff_ms is None or available <= cutoff_ms)
    if not at_cutoff:
        unavailable.add('$/native_retained_availability')
    complete = feature['state'] == 'RECORDED' and at_cutoff
    return dict(kind='original_feature_observation_read_v1', state='RECORDED' if complete else 'INCOMPLETE',
        record_id=record_id, record_sha256=row['record_sha256'], record=value, witness=row['witness'],
        schema7=feature, parsed_observation=parsed, qualified_raw_features=tuple(qualified),
        unavailable_field_paths=tuple(sorted(unavailable)), available_by_ms=available,
        available_at_cutoff=at_cutoff, full_private_io_coverage_verified=False,
        source_authority_verified=False, account_truth_verified=False, original_first_ack_verified=False,
        retained_namespace_completeness_verified=False, promotion_eligible=False)



def read_original_spot_preentry_features(connections,*,feature_reference,upstream_reference,
        producer_references,expected_scope,expected_invocation_id,entry_id,cutoff_ms,deadline):
    """Closed SPOT6/TREND3 domain; the FUTREND default reader stays unchanged."""
    from core.original_spot_preentry_reader import read_original_spot_preentry_features as original
    from trading.native_training_qualification import _origin
    function,binding=_origin('core.original_spot_preentry_reader','read_original_spot_preentry_features')
    if original is not function:raise ValueError('original spot domain reader alias changed')
    result=function(connections,feature_reference=feature_reference,upstream_reference=upstream_reference,
        producer_references=producer_references,expected_scope=expected_scope,
        expected_invocation_id=expected_invocation_id,entry_id=entry_id,cutoff_ms=cutoff_ms,deadline=deadline)
    current,_=_origin('core.original_spot_preentry_reader','read_original_spot_preentry_features')
    if current is not function or not binding.matches(current):raise ValueError('original spot domain reader changed')
    return result
