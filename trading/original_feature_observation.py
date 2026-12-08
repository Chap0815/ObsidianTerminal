"""Observe original feature operands at their use; never replace trading values.

Scopes are ephemeral, owner/thread bound and are not recovered from caller
metadata. A parsed producer record is data, not authenticated source authority.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone, timedelta
import inspect
import json
import math
import sys
import threading
import time
from types import FunctionType, ModuleType
from uuid import uuid4

from trading.original_persistence_receipts import _PROCESS_ID, canonical, digest
from trading.loaded_code_identity import freeze_function
from trading.expectancy_contract_codec import (
    canonical_digest_preimages, decode_original_feature_observation,
)

_SCAN = ContextVar('original_feature_scan', default=None)
_ENTRY = ContextVar('original_feature_entry', default=None)
_MAX_BYTES = 1024*1024
_SOURCES = {
    'native_closed_bars': ('trading.futrend_flow_helpers','fetch_futrend_closes'),
    'native_trend_signal': ('trading.futrend_execution_policy','_run_futrend_scan'),
    'native_spread': ('trading.futrend_entry_policy','futrend_entry_shadow_snapshot'),
    'native_funding': ('trading.futrend_entry_policy','futrend_entry_shadow_snapshot'),
    'native_entry_quality': ('trading.futrend_entry_policy','futrend_entry_shadow_snapshot'),
}
_POLICIES = {
    'native_closed_bars': {'parse_closed_bars':('trading.safe_numeric','parse_ohlcv_closes')},
    'native_trend_signal': {'trend_signal':('trading.trend_signal','is_in_trend'),
                            'realized_vol':('trading.vol_target','realized_vol')},
    'native_spread': {}, 'native_funding': {},
    'native_entry_quality': {'entry_quality':('trading.entry_quality','score_futrend_entry')},
}
_INPUTS = {
    'native_closed_bars': {'timeframe','interval_ms','now_ms','rows'},
    'native_trend_signal': {'bars_evidence_sha256','closes','trend_params','vol_lookback','currently_held'},
    'native_spread': {'bid_raw','ask_raw','source'},
    'native_funding': {'funding_raw'},
    'native_entry_quality': {'trend_votes','spread_pct','spread_limit_pct','funding_rate_pct','funding_limit_pct','realized_vol','vol_size_mult','would_block'},
}
_OUTPUTS = {'native_closed_bars': {'closes'},'native_trend_signal': {'in_trend','votes','vol'},
    'native_spread': {'spread_pct'},'native_funding': {'funding_rate_pct'},'native_entry_quality': {'score','score_error'}}
_ORDER = ('score','spread_bps','funding_rate_pct','trend_votes','realized_vol')
_UNITS = ('quality_score_points_0_100','price_spread_bps_of_mid','percentage_points','count','simple_bar_return_std_ratio')


def _plain(value, depth=0):
    if depth>16:raise ValueError('producer structure depth')
    if type(value) is float and not math.isfinite(value):return {'nonfinite':True}
    if type(value) in (str,int,float,bool,type(None)):return value
    if type(value) in (list,tuple):
        if len(value)>4096:raise ValueError('producer array budget')
        return [_plain(item,depth+1) for item in value]
    if type(value) is dict:
        if len(value)>32 or any(type(k) is not str for k in value):raise ValueError('producer object shape')
        return {k:_plain(v,depth+1) for k,v in value.items()}
    raise ValueError('unsupported producer primitive')


def _leaf(value):
    """Never serialize a caller-owned object/dict under a ticker scalar field."""
    if type(value) is float and not math.isfinite(value):return {'nonfinite':True}
    if type(value) is str and len(value)>256:return {'unsupported_type':'string_over_limit'}
    if type(value) is int and abs(value)>=10**309:return {'unsupported_type':'integer_over_limit'}
    if type(value) in (str,int,float,bool,type(None)):return value
    return {'unsupported_type':'object' if type(value) is dict else 'array' if type(value) in (list,tuple) else 'other'}


def _valid_leaf(value):
    if type(value) is dict:
        return (set(value)=={'nonfinite'} and value['nonfinite'] is True
            or set(value)=={'unsupported_type'} and type(value['unsupported_type']) is str
            and value['unsupported_type'] in ('string_over_limit','integer_over_limit','object','array','other'))
    return _leaf(value)==value


def _inputs(kind,inputs):
    if set(inputs)!=_INPUTS[kind]:raise ValueError('producer input shape')
    if kind=='native_closed_bars':
        if type(inputs['rows']) is not list or len(inputs['rows'])>4096:raise ValueError('producer bar budget')
        return {**{k:_leaf(v) for k,v in inputs.items() if k!='rows'},'rows':[[_leaf(v) for v in row] for row in inputs['rows']]}
    if kind=='native_trend_signal':
        if type(inputs['closes']) is not list or len(inputs['closes'])>4096:raise ValueError('producer close budget')
        return {**{k:_leaf(v) for k,v in inputs.items() if k not in ('closes','trend_params')},
            'closes':[_leaf(v) for v in inputs['closes']], 'trend_params':{k:_leaf(v) for k,v in inputs['trend_params'].items()}}
    return {k:_leaf(v) for k,v in inputs.items()}


def _unknown(reason='original_producer_absent'):
    return {'status':'unknown','value':None,'evidence_refs':[],'reason_code':reason}


def _unknown_clock():
    return dict(status='unknown',lower_ms=None,upper_ms=None,monotonic_before_ns=None,
        monotonic_after_ns=None,process_nonce=None,clock_bound_kind=None,
        clock_loaded_manifest_sha256=None,reason_code='original_producer_clock_unknown')


def _function(role):
    module=sys.modules.get(role[0]);function=None if type(module) is not ModuleType else module.__dict__.get(role[1])
    if (type(function) is not FunctionType or function.__module__!=role[0]
            or function.__qualname__!=role[1] or function.__globals__ is not module.__dict__):
        raise ValueError('producer needs its exact loaded original target')
    return function


def _sample():
    try:
        from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE

        deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        function=_function(('core.clock','availability_time_interval_ms'));binding=freeze_function(function)
        before = time.monotonic_ns()
        value = function() if deadline is None else function(deadline_monotonic=deadline)
        after = time.monotonic_ns()
        if (not binding.matches(function) or _function(('core.clock','availability_time_interval_ms')) is not function
                or type(value) is not tuple or len(value)!=2
                or any(type(v) is not int for v in value) or not 0<value[0]<=value[1]<2**63
                or type(before) is not int or type(after) is not int or not 0<=before<=after):
            return _unknown_clock(),None
        return dict(status='known',lower_ms=value[0],upper_ms=value[1],monotonic_before_ns=before,
            monotonic_after_ns=after,process_nonce=_PROCESS_ID,clock_bound_kind='exchange_rtt_interval_v1',
            clock_loaded_manifest_sha256=binding.sha256,reason_code=None),binding.manifest
    except Exception:
        return _unknown_clock(),None


def _enabled(host):
    try:
        recorder=getattr(host,'_original_runtime_capture',None)
        return (recorder is not None and getattr(recorder,'owner',None) is host and getattr(recorder,'entry_ports',False)
                and getattr(recorder,'private_ports',False) and getattr(recorder,'roster_mode',None)=='actual_operands')
    except Exception:
        return False


@contextmanager
def feature_scan_scope(host):
    state={'host':host,'thread':threading.get_ident(),'bars':{},'signals':{}} if _enabled(host) else None
    token=_SCAN.set(state)
    try:yield
    finally:_SCAN.reset(token)


@contextmanager
def feature_entry_scope(host,symbol):
    state={'host':host,'symbol':symbol,'thread':threading.get_ident(),'evidence':{}} if _enabled(host) else None
    scan=_SCAN.get()
    if state is not None and scan is not None and scan['host'] is host and scan['thread']==threading.get_ident():
        for evidence in (scan['bars'].get(symbol),scan['signals'].get(symbol)):
            if evidence is not None:state['evidence'][evidence['kind']]=evidence
    token=_ENTRY.set(state)
    try:yield
    finally:_ENTRY.reset(token)


def begin_producer(host,symbol,kind,inputs,policies=None):
    """Called immediately before existing native computation, never by DTO decoder."""
    try:
        if not _enabled(host):return None
        function=_function(_SOURCES[kind]);frame=inspect.currentframe().f_back
        if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:return None
        del frame
        source=freeze_function(function);bindings=[];policies={} if policies is None else policies
        if set(policies)!=set(_POLICIES[kind]):return None
        for role,expected in _POLICIES[kind].items():
            if policies[role] is not _function(expected):return None
            binding=freeze_function(policies[role]);bindings.append((role,binding))
        inputs=_inputs(kind,inputs)
        if set(inputs)!=_INPUTS[kind] or len(canonical(inputs))>_MAX_BYTES:return None
        observed,loaded=_sample()
        return (host,symbol,kind,inputs,source,bindings,observed,loaded,threading.get_ident())
    except Exception:
        return None


def finish_producer(pending,outputs):
    """Retain actual original return values; diagnostic failure cannot veto them."""
    try:
        if pending is None:return None
        host,symbol,kind,inputs,source,bindings,start,clock_loaded,thread=pending
        frame=inspect.currentframe().f_back
        if (thread!=threading.get_ident() or frame.f_code is not source.function.__code__
                or frame.f_globals is not source.function.__globals__ or not source.matches(source.function)
                or any(not b.matches(b.function) for _,b in bindings)):return None
        del frame
        outputs=({k:[_leaf(v) for v in value] if k=='closes' and type(value) is list else _leaf(value) for k,value in outputs.items()})
        if set(outputs)!=_OUTPUTS[kind]:return None
        end,end_loaded=_sample();observed=_unknown_clock()
        if (start['status']=='known' and end['status']=='known'
                and start['clock_loaded_manifest_sha256']==end['clock_loaded_manifest_sha256']
                and start['monotonic_after_ns']<=end['monotonic_before_ns']
                and start['lower_ms']<=end['upper_ms']):
            observed={**start,'upper_ms':end['upper_ms'],'monotonic_after_ns':end['monotonic_after_ns']}
        else:clock_loaded=None
        refs=[]
        if kind=='native_closed_bars':
            from trading.original_fetch_capture import _FETCH
            port=_FETCH.get()
            if port is not None and port.invocation.recorder.owner is host and port.current():
                request=port.request_event();refs.append(dict(record_id=request['record_id'],record_sha256=digest(request)))
                refs.extend({k:item[k] for k in ('record_id','record_sha256')} for item in port.fetch_records if item['queued'])
        evidence=dict(evidence_id=uuid4().hex,kind=kind,source_loaded=source.manifest,source_loaded_sha256=source.sha256,
            policy_loaded=[dict(role=r,loaded=b.manifest,sha256=b.sha256) for r,b in bindings],inputs=inputs,outputs=outputs,
            observed_interval=observed,clock_loaded=clock_loaded,source_refs=refs,evidence_sha256='0'*64)
        evidence['evidence_sha256']=digest({k:v for k,v in evidence.items() if k!='evidence_sha256'})
        if len(canonical(evidence))>_MAX_BYTES:return None
        scan=_SCAN.get();entry=_ENTRY.get()
        if kind in ('native_closed_bars','native_trend_signal'):
            if scan is None or scan['host'] is not host or scan['thread']!=thread:return None
            scan['bars' if kind=='native_closed_bars' else 'signals'][symbol]=evidence
        elif entry is not None and entry['host'] is host and entry['symbol']==symbol and entry['thread']==thread:
            entry['evidence'][kind]=evidence
        else:return None
        return evidence
    except Exception:
        return None


def current_bars_evidence(host,symbol):
    scan=_SCAN.get()
    return (scan['bars'].get(symbol) if scan is not None and scan['host'] is host
        and scan['thread']==threading.get_ident() else None)


def _role(loaded):
    if type(loaded) is not dict or loaded.get('binding_kind')!='function':raise ValueError('producer loaded binding')
    role=loaded.get('callable_role')
    if type(role) is not dict or set(role)!={'module','qualname'}:raise ValueError('producer loaded role')
    return role['module'],role['qualname']


def validate_producer_evidence(evidences, *, observation=None):
    """Closed structural/hash checks only; readers resolve native source references."""
    if type(evidences) is not list or len(evidences)>5:raise ValueError('producer evidence count')
    if len(canonical(evidences))>_MAX_BYTES:raise ValueError('producer evidence bytes')
    seen=set()
    for e in evidences:
        if type(e) is not dict or set(e)!={'evidence_id','kind','source_loaded','source_loaded_sha256','policy_loaded','inputs','outputs','observed_interval','clock_loaded','source_refs','evidence_sha256'}:
            raise ValueError('producer evidence fields')
        kind=e['kind']
        if type(kind) is not str or kind not in _SOURCES or kind in seen:raise ValueError('producer evidence kind')
        seen.add(kind)
        if type(e['evidence_id']) is not str or len(e['evidence_id'])!=32 or any(c not in '0123456789abcdef' for c in e['evidence_id']):raise ValueError('producer evidence identity')
        if _role(e['source_loaded'])!=_SOURCES[kind] or digest(e['source_loaded'])!=e['source_loaded_sha256']:raise ValueError('producer source role/hash')
        if type(e['policy_loaded']) is not list or len(e['policy_loaded'])!=len(_POLICIES[kind]):raise ValueError('producer policy count')
        roles=set()
        for policy in e['policy_loaded']:
            if type(policy) is not dict or set(policy)!={'role','loaded','sha256'}:raise ValueError('producer policy fields')
            role=policy['role']
            if role in roles or role not in _POLICIES[kind] or _role(policy['loaded'])!=_POLICIES[kind][role] or digest(policy['loaded'])!=policy['sha256']:raise ValueError('producer policy identity')
            roles.add(role)
        if type(e['inputs']) is not dict or set(e['inputs'])!=_INPUTS[kind] or type(e['outputs']) is not dict or set(e['outputs'])!=_OUTPUTS[kind]:raise ValueError('producer operand fields')
        for data in (e['inputs'],e['outputs']):
            if _plain(data)!=data:raise ValueError('nonfinite producer JSON')
        if kind not in ('native_closed_bars','native_trend_signal') and any(not _valid_leaf(v) for v in e['inputs'].values()):raise ValueError('producer raw scalar shape')
        if kind=='native_closed_bars':
            if (e['inputs']['timeframe'] not in ('1h','4h','1d') or type(e['inputs']['interval_ms']) is not int
                    or e['inputs']['interval_ms']!={'1h':3600000,'4h':14400000,'1d':86400000}[e['inputs']['timeframe']]
                    or type(e['inputs']['rows']) is not list or len(e['inputs']['rows'])>4096
                    or any(type(row) is not list or len(row)!=2 for row in e['inputs']['rows'])
                    or type(e['outputs']['closes']) is not list):raise ValueError('producer bar operands')
        elif kind=='native_trend_signal':
            if (type(e['inputs']['trend_params']) is not dict or set(e['inputs']['trend_params'])!={'sma_fast','sma_slow','cross_fast','cross_slow','vote_min','exit_vote'}
                    or any(type(v) is not int for v in e['inputs']['trend_params'].values())
                    or type(e['inputs']['vol_lookback']) is not int or type(e['inputs']['currently_held']) is not bool
                    or type(e['outputs']['in_trend']) is not bool or type(e['outputs']['votes']) is not int):raise ValueError('producer signal operands')
        elif kind=='native_spread' and e['inputs']['source'] not in ('ticker','order_book'):raise ValueError('producer spread source')
        elif kind=='native_entry_quality' and (type(e['outputs']['score_error']) is not bool or type(e['inputs']['would_block']) is not bool):raise ValueError('producer quality operands')
        if any(not _valid_leaf(v) for k,v in e['outputs'].items() if k!='closes'):raise ValueError('producer output scalar shape')
        if type(e['source_refs']) is not list or len(e['source_refs'])>5000 or any(type(r) is not dict or set(r)!={'record_id','record_sha256'} for r in e['source_refs']):raise ValueError('producer source refs')
        for ref in e['source_refs']:
            if (type(ref['record_id']) is not str or not 0<len(ref['record_id'])<=256
                    or any(ord(c)<32 or ord(c)==127 for c in ref['record_id'])
                    or type(ref['record_sha256']) is not str or len(ref['record_sha256'])!=64
                    or any(c not in '0123456789abcdef' for c in ref['record_sha256'])):raise ValueError('producer source ref identity')
        from trading.expectancy_contract_codec import _shape,_DEFS,_facts_and_clocks
        _shape(e['observed_interval'],_DEFS['ClockInterval']);_facts_and_clocks(e['observed_interval'])
        if e['observed_interval']['status']=='known':
            if (_role(e['clock_loaded'])!=('core.clock','availability_time_interval_ms')
                    or digest(e['clock_loaded'])!=e['observed_interval']['clock_loaded_manifest_sha256']):raise ValueError('producer clock binding')
        elif e['clock_loaded'] is not None:raise ValueError('unknown producer clock binding')
        if digest({k:v for k,v in e.items() if k!='evidence_sha256'})!=e['evidence_sha256']:raise ValueError('producer evidence hash')
    if observation is not None:
        decode_original_feature_observation(canonical(observation))
    return evidences


def _ref(identity,sha):
    return dict(kind='original_native_record',id=identity,sha256=sha,witness_sha256=None,namespace_identity_ref_sha256=None)


def _known(value,ref):return dict(status='known',value=value,evidence_refs=[ref],reason_code=None)


def _finite(value):
    if type(value) not in (int,float,str) or value=='':return False
    try:return math.isfinite(float(value))
    except (ValueError,OverflowError):return False


def _utc_ms(ms):
    return (datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(milliseconds=ms)).isoformat(timespec='milliseconds').replace('+00:00','Z')


def _feature(name,unit,derived,evidence,bars=None):
    item=dict(name=name,unit=unit,derived_scalar=derived,raw_status='unknown_legacy_origin',original_raw_value=None,
        original_raw_type=None,original_raw_source_ref=None,producer_policy_ref=_unknown(),producer_window=_unknown(),producer_observation=_unknown_clock())
    if evidence is None:return item
    kind=evidence['kind'];out=evidence['outputs'];inp=evidence['inputs'];clock=evidence['observed_interval']
    raw=inp['funding_raw'] if name=='funding_rate_pct' else out[{'score':'score','spread_bps':'spread_pct','trend_votes':'votes','realized_vol':'vol'}[name]]
    ref=_ref(evidence['evidence_id'],evidence['evidence_sha256'])
    item.update(original_raw_value=raw,original_raw_type='null' if raw is None else 'boolean' if type(raw) is bool else 'string' if type(raw) is str else 'number',
        original_raw_source_ref=ref,producer_policy_ref=_known(evidence['source_loaded_sha256'],ref),producer_observation=clock)
    if type(raw) is dict:
        item.update(raw_status='invalid_nonfinite' if raw=={'nonfinite':True} else 'invalid_type',original_raw_value=None,
            original_raw_type='nonfinite' if raw=={'nonfinite':True} else None)
    elif raw is None or raw=='':item['raw_status']='missing'
    elif not _finite(raw):item['raw_status']='invalid_type'
    elif derived is None:item['raw_status']='missing'
    else:item['raw_status']='known_numeric'
    if name=='score' and out['score_error']:item['raw_status']='missing'
    if name=='spread_bps' and (not _finite(inp['bid_raw']) or not _finite(inp['ask_raw']) or float(inp['bid_raw'])<=0 or float(inp['ask_raw'])<=0):item['raw_status']='invalid_type'
    if clock['status']=='known':
        try:
            window=dict(policy_id='native_'+name+'_used_inputs_v1',timeframe=None,lookback_bars=None,
                producer_window_start_utc=_utc_ms(clock['lower_ms']),producer_window_end_utc=_utc_ms(clock['upper_ms']),settlement_interval_seconds=None)
            if name in ('trend_votes','realized_vol'):
                if bars is None:raise ValueError('original bars absent')
                closes=bars['outputs']['closes'];rows=bars['inputs']['rows'][:len(closes)]
                count=max(inp['trend_params'][k] for k in ('sma_fast','sma_slow','cross_fast','cross_slow')) if name=='trend_votes' else inp['vol_lookback']+1
                if type(count) is not int or count<=0 or len(rows)<count:raise ValueError('original window incomplete')
                selected=rows[-count:];start=float(selected[0][0]);end=float(selected[-1][0])+bars['inputs']['interval_ms']
                if not start.is_integer() or not end.is_integer() or end>clock['upper_ms']:raise ValueError('original window time unknown')
                window.update(timeframe=bars['inputs']['timeframe'],lookback_bars=count,producer_window_start_utc=_utc_ms(int(start)),producer_window_end_utc=_utc_ms(int(end)))
            item['producer_window']=_known(window,ref)
        except Exception:pass
    if item['raw_status']=='known_numeric' and (clock['status']!='known' or item['producer_window']['status']!='known'):
        # Retain genuine original raw values; M1 cannot qualify their full producer proof.
        item['raw_status']='stale_or_window_unknown'
    return item


def finalize_native_feature_record(port):
    """After immutable Schema7 request publication, before its unchanged target."""
    state=_ENTRY.get()
    if state is None or state['thread']!=threading.get_ident() or port.invocation.recorder.owner is not state['host']:return None
    request=port.request_event();kwargs=request['request']['kwargs'];recorder=port.invocation.recorder
    if (request['schema_version']!=7 or request['kind']!='original_entry_feature_port_event_v1'
            or kwargs['venue_symbol']!=state['symbol'] or not port.invocation.current() or not port.target.matches(port.target.function)):
        return None
    evidences=list(state['evidence'].values());validate_producer_evidence(evidences)
    by_kind={e['kind']:e for e in evidences};bars=by_kind.get('native_closed_bars')
    kinds=('native_entry_quality','native_spread','native_funding','native_trend_signal','native_trend_signal')
    features=[_feature(n,u,kwargs['features'][n],by_kind.get(k),bars) for n,u,k in zip(_ORDER,_UNITS,kinds,strict=True)]
    scope=request['scope'];schema7_hash=digest(request)
    observation=dict(schema_version=1,kind='original_entry_feature_observation_v1',entry_id=kwargs['entry_id'],
        caller_scope=dict(bot=scope['bot'],venue=scope['venue'],market_type=scope['market_type'],execution_mode=scope['mode'],account_scope=scope['account_scope'],
            symbol=kwargs['venue_symbol'],direction=kwargs['direction'],consumer_policy_ref=_unknown('consumer_profile_not_resolved')),
        feature_schema='original_futrend_preentry_v1',feature_order=list(_ORDER),features=features,
        original_feature_record_ref=_ref(request['record_id'],schema7_hash),retention_observation_ref=None,feature_observation_sha256='0'*64)
    import hashlib
    observation['feature_observation_sha256']=hashlib.sha256(canonical_digest_preimages(observation)['feature_observation_sha256']).hexdigest()
    decode_original_feature_observation(canonical(observation))
    from trading.original_service_port_capture import _observation
    event=dict(schema_version=1,kind='original_feature_observation_record_v1',record_id=uuid4().hex,producer_id=recorder.producer_id,
        process_id=_PROCESS_ID,scope=dict(scope),invocation_id=request['invocation_id'],invocation_sha256=request['invocation_sha256'],
        schema7_link=dict(request_event_id=request['record_id'],request_sha256=request['request']['sha256'],record_sha256=schema7_hash,ordinal=request['request']['ordinal']),
        observation=observation,producer_evidence=evidences,captured_observation=_observation(recorder),
        full_private_io_coverage_verified=False,source_authority_verified=False,account_truth_verified=False,original_first_ack_verified=False,promotion_eligible=False)
    from trading.original_feature_record_contract import validate_original_feature_observation_record
    return validate_original_feature_observation_record(event)
