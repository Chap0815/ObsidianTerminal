"""Original SPOT6/TREND3 public receipts, joined after independent native reads.

A producer's service-anchor context is not the entry-operation context. This
reader owns neither namespace admission, writer flushing nor financial labels.
"""
import math
import time

from core.original_spot_receipt_reader import SpotReceiptReference,_reference,read_original_spot_receipt
from trading.original_persistence_receipts import canonical,digest


def _same(left,right):
    if canonical(left)!=canonical(right):raise ValueError('original spot preentry join differs')


def _same_feature_scalar(left,right):
    """Compare actual numeric operands exactly; keep both original values."""
    if (type(left)not in(int,float)or type(right)not in(int,float)
            or type(left)is float and not math.isfinite(left)
            or type(right)is float and not math.isfinite(right)
            or left!=right):
        raise ValueError('original spot feature scalar projection differs')


def _read(connections,reference,*,cutoff_ms,deadline,budget,heads):
    reference=_reference(reference);values=[]
    receipt_reader=heads[('core.original_spot_receipt_reader','read_original_spot_receipt')][0]
    for connection in connections:
        if time.monotonic()>=deadline:raise TimeoutError('original spot preentry read deadline elapsed')
        value=receipt_reader(connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if value is not None:values.append(value)
    if len(values)>1:raise ValueError('original spot record has multiple physical locations')
    if not values:return None
    result=values[0];budget[0]+=len(canonical(result['record']))
    if budget[0]>64*1024*1024:raise ValueError('bounded original spot selected read exceeded')
    return result


def _profiles_current(value,*,compiled=None,heads=None):
    from trading.native_training_qualification import _origin
    compiled={}if compiled is None else compiled
    heads={}if heads is None else heads
    pending=[value]
    while pending:
        current=pending.pop()
        if type(current)is dict:
            kind=current.get('kind')
            decode_fields={'native_whitespace_default_pattern','native_whitespace_default_flags','defaults_qualified_by_codehash'}
            if 'mechanical_body'in current:
                declared=current['mechanical_body']
                if type(declared)is not dict or declared.get('kind')!='original_spot_mechanical_explicit_operands_body_v1':return False
                for key,role in (('mechanical_body_factory','_spot_mechanical_explicit_body'),
                        ('mechanical_call_observer','_observe_spot_mechanical_call')):
                    profile=current.get(key)
                    if(type(profile)is not dict or set(profile)!={'module','qualname','manifest_sha256'}
                            or profile['module']!='trading.spot_upstream_capture'or profile['qualname']!=role):return False
            if type(kind)is str and kind.startswith('original_spot_mechanical_explicit_operands_body_'):
                if kind!='original_spot_mechanical_explicit_operands_body_v1':return False
                try:
                    factory,binding=_origin('trading.spot_upstream_capture','_spot_mechanical_explicit_body',compiled=compiled)
                    actual,expected=factory()
                    if canonical(current)!=canonical(expected)or not binding.matches(factory):return False
                except(ValueError,TypeError,KeyError,AttributeError,ImportError):return False
                continue
            if 'decode_code'in current:
                declared=current['decode_code']
                if type(declared)is not dict or declared.get('kind')!='original_json_decoder_decode_code_only_v1':return False
            if decode_fields.intersection(current)or type(kind)is str and kind.startswith('original_json_decoder_decode_code_only_'):
                if kind!='original_json_decoder_decode_code_only_v1':return False
                try:
                    factory,binding=_origin('trading.spot_upstream_capture','_json_decoder_dispatch_sources',compiled=compiled)
                    actual=factory()
                    expected=dict(kind='original_json_decoder_decode_code_only_v1',code_sha256=actual['decode_code_sha256'],
                        native_whitespace_default_pattern=r'[ \t\n\r]*',native_whitespace_default_flags=120,defaults_qualified_by_codehash=False)
                    if canonical(current)!=canonical(expected)or not binding.matches(factory):return False
                except(ValueError,TypeError,KeyError,AttributeError,ImportError):return False
            elif set(current)=={'module','qualname','manifest_sha256'}:
                name=current['module']
                if type(name)is not str or not(name.startswith(('core.','trading.','ccxt.'))or(name,current['qualname'])in {('json','loads'),('json.decoder','JSONDecoder.__init__'),('json.decoder','JSONDecoder.raw_decode'),
                    ('bot_utils.indicators','rsi'),('bot_utils.indicators','macd_signal'),
                    ('bot_utils.indicators','atr'),('bot_utils.indicators','ema')}):return False
                try:
                    role=(name,current['qualname'])
                    if role not in heads:heads[role]=_origin(*role,compiled=compiled)
                    if heads[role][1].sha256!=current['manifest_sha256']:return False
                except(ValueError,TypeError,KeyError,AttributeError,ImportError):return False
            else:pending.extend(current.values())
        elif type(current)is list:pending.extend(current)
    return True


def _evidence(result):
    return dict(kind='original_native_record',id=result['record']['record_id'],
        sha256=digest(result['record']),witness_sha256=None if result['witness']is None else digest(result['witness']),
        namespace_identity_ref_sha256=result['namespace_identity_sha256'])


def _check_regime_cache_joins(nodes, receipt_links, owners):
    from core.constants import MARKET_FILTER_CACHE_TTL_SECONDS

    for node in nodes.values():
        inputs = node['inputs']
        if node['kind'] != 'spot_regime' or inputs.get('cache_hit') is not True:
            continue
        dependencies = node['dependencies']
        if len(dependencies) != 1 or inputs.get('source_node_ref') != dependencies[0]:
            raise ValueError('original SPOT regime cache dependency differs')
        identity = dependencies[0]['node_id']
        source = nodes.get(identity)
        if source is None:
            continue  # The ordinary missing-receipt checks withhold qualification.
        previous = source['interval']['after']
        before, after = node['interval']['before'], node['interval']['after']
        created = inputs.get('cache_created_monotonic')
        expires = inputs.get('cache_expires_monotonic')
        observed = inputs.get('cache_observed_monotonic_ns')
        ttl = inputs.get('cache_ttl_seconds')
        nonce = previous['clock'].get('process_nonce')
        if (source['kind'] != 'spot_regime' or source['inputs'].get('cache_hit') is True
                or source['dependencies'] or source['node_sha256'] != dependencies[0]['node_sha256']
                or source['symbol'] != node['symbol'] or source['outputs'] != node['outputs']
                or inputs.get('source_producer_ref') != receipt_links[identity]
                or owners[identity] != owners[node['node_id']] or nonce is None
                or before['clock'].get('process_nonce') != nonce or after['clock'].get('process_nonce') != nonce
                or any(type(x) not in (int, float) or not math.isfinite(x) for x in (created, expires, ttl))
                or ttl != MARKET_FILTER_CACHE_TTL_SECONDS or type(observed) is not int
                or not math.isclose(expires - created, ttl, rel_tol=0, abs_tol=1e-6)
                or not previous['monotonic_ns'] <= round(created * 1e9) <= observed < round(expires * 1e9)
                or not before['monotonic_ns'] <= observed <= after['monotonic_ns']):
            raise ValueError('original SPOT regime cache lineage differs')


def read_original_spot_preentry_features(connections,*,feature_reference,upstream_reference,
        producer_references,expected_scope,expected_invocation_id,entry_id,cutoff_ms,deadline):
    """Read exact sealed producer bodies and real first-COMMIT witnesses.

    RECORDED/qualified_raw_features concerns these selected raw operands only.
    Offline worker closure/health, private cash and maturity remain separate.
    """
    from trading.original_raw_training import original_spot_feature_domain
    from trading.expectancy_contract_codec import normalize_original_spot_feature_observation,decode_original_feature_observation
    from trading.spot_upstream_capture import validate_public_node,validate_upstream_graph,public_node_link,_static_policy
    from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
    from core.native_finance_receipt_reader import _clock_upper,_snapshot,_borrow_native_entry_snapshot
    from trading.native_training_qualification import _origin,_resolve
    from core.original_spot_receipt_reader import _read_original_observation_receipt
    roles=(('core.original_spot_receipt_reader','_read_original_observation_receipt'),
        ('core.original_spot_receipt_reader','read_original_spot_receipt'),
        ('trading.spot_upstream_capture','validate_public_node'),
        ('trading.spot_upstream_capture','validate_upstream_graph'),
        ('trading.spot_upstream_capture','public_node_link'),
        ('trading.spot_upstream_capture','_static_policy'),
        ('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery'),
        ('core.original_spot_preentry_reader','_read'),
        ('core.original_spot_preentry_reader','_profiles_current'),
        ('core.original_spot_preentry_reader','_evidence'),
        ('core.native_finance_receipt_reader','_clock_upper'),
        ('trading.original_raw_training','original_spot_feature_domain'),
        ('core.original_spot_preentry_reader','_same'),
        ('core.original_spot_preentry_reader','_same_feature_scalar'),
        ('core.original_spot_preentry_reader','_check_regime_cache_joins'),
        ('core.native_finance_receipt_reader','_snapshot'),
        ('core.native_finance_receipt_reader','_borrow_native_entry_snapshot'),
        ('trading.expectancy_contract_codec','normalize_original_spot_feature_observation'),
        ('trading.expectancy_contract_codec','decode_original_feature_observation'))
    compiled={};heads={role:_origin(*role,compiled=compiled)for role in roles};profile_heads={}
    aliases=(_read_original_observation_receipt,read_original_spot_receipt,validate_public_node,validate_upstream_graph,public_node_link,
        _static_policy,inspect_native_finance_receipt_delivery,_read,_profiles_current,_evidence,
        _clock_upper,original_spot_feature_domain,_same,_same_feature_scalar,_check_regime_cache_joins,_snapshot,_borrow_native_entry_snapshot,
        normalize_original_spot_feature_observation,decode_original_feature_observation)
    if any(alias is not heads[role][0]for role,alias in zip(roles,aliases,strict=True)):
        raise ValueError('original spot consumed reader/validator alias changed')
    same_fn=heads[('core.original_spot_preentry_reader','_same')][0]
    scalar_fn=heads[('core.original_spot_preentry_reader','_same_feature_scalar')][0]
    read_fn=heads[('core.original_spot_preentry_reader','_read')][0]
    profiles_fn=heads[('core.original_spot_preentry_reader','_profiles_current')][0]
    evidence_fn=heads[('core.original_spot_preentry_reader','_evidence')][0]
    clock_fn=heads[('core.native_finance_receipt_reader','_clock_upper')][0]
    domain=heads[('trading.original_raw_training','original_spot_feature_domain')][0](expected_scope)
    if(type(connections)not in(tuple,list)or not 1<=len(connections)<=128
            or len({id(c)for c in connections})!=len(connections)
            or type(producer_references)is not tuple or len(producer_references)>128
            or type(cutoff_ms)is not int or not 0<cutoff_ms<2**63):
        raise ValueError('bounded explicit native spot preentry snapshot/refs/cutoff required')
    missing=set();budget=[0]
    def load(reference):
        result=read_fn(connections,reference,cutoff_ms=cutoff_ms,deadline=deadline,budget=budget,heads=heads)
        if result is None:return None
        same_fn(result['record']['scope'],expected_scope)
        result['namespace_identity_sha256']=None
        if reference.delivery is not None:
            proof=heads[('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery')][0](reference.delivery).to_native()
            result['namespace_identity_sha256']=digest(proof['receipt_file_identity'])
        return result
    f=load(feature_reference);u=load(upstream_reference)
    base=dict(kind='original_spot_preentry_feature_read_v1',state='INCOMPLETE',
        scope=dict(expected_scope),entry_id=entry_id,invocation_id=expected_invocation_id,
        feature_domain=domain,qualified_raw_features=(),unavailable_field_paths=(),
        available_by_ms=None,available_at_cutoff=False,offline_worker_health_qualified=False,
        source_authority_verified=False,account_truth_verified=False,cash_label_qualified=False,
        paid_fee_knownness_verified=False,native_training_qualified=False,serving_authorized=False,
        promotion_eligible=False,full_goal_complete=False)
    if f is None or u is None:
        return dict(base,unavailable_field_paths=('$/feature_or_upstream_receipt_missing',))
    same_fn(f['record']['kind'],'original_spot_feature_receipt_v1')
    same_fn(u['record']['kind'],'original_spot_upstream_receipt_v1')
    feature=f['record']['observation'];supplement=u['record']['observation'];graph=supplement['upstream']
    heads[('trading.spot_upstream_capture','validate_upstream_graph')][0](graph)
    for value in(feature,supplement):
        same_fn(value['scope'],expected_scope);same_fn(value['entry_id'],entry_id)
        same_fn(value['invocation_id'],expected_invocation_id)
    for name in('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
        same_fn(f['record'][name],u['record'][name])
    same_fn(supplement['feature_observation_id'],feature['observation_id'])
    same_fn(supplement['feature_observation_sha256'],digest(feature))
    same_fn(supplement['symbol'],feature['symbol']);same_fn(supplement['direction'],'LONG')
    same_fn(graph['bot'],expected_scope['bot']);same_fn(graph['feature_schema'],domain['feature_schema'])
    same_fn(graph['feature_order'],list(domain['feature_order']))
    vector={item['name']:item['derived_scalar']for item in feature['features']}
    same_fn(supplement['vector_sha256'],digest(vector))
    if tuple(vector)!=domain['feature_order']:raise ValueError('original feature vector order differs')
    if not graph['complete']:missing.add('$/upstream_graph_incomplete')
    selected={ref['record_id']:ref for ref in graph['producer_refs']}
    if len(selected)!=len(graph['producer_refs']):raise ValueError('duplicate selected public receipt')
    supplied={}
    for reference in producer_references:
        _reference(reference)
        if reference.record_id in supplied:raise ValueError('duplicate supplied public receipt')
        if reference.record_id not in selected:raise ValueError('unselected public receipt supplied')
        supplied[reference.record_id]=reference
    links={node['node_id']:node for node in graph['nodes']};nodes={};reads=[f,u];node_refs={};bounds=[];good_nodes=set()
    regime_origins = {dep['node_id'] for link in links.values() if link['producer_kind'] == 'spot_regime'
                      and link['input_descriptor'].get('cache_hit') is True for dep in link['dependencies']}
    receipt_links = {link['node_id']: link for link in graph['producer_refs']}
    producer_owners = {}
    for identity,ref in selected.items():
        reference=supplied.get(identity)
        read=None if reference is None else load(reference)
        if read is None:missing.add('$/public/'+identity+'/receipt_missing');continue
        same_fn(read['record']['kind'],'original_spot_public_producer_receipt_v1')
        public=read['record']['observation'];node=heads[('trading.spot_upstream_capture','validate_public_node')][0](public['producer'])
        same_fn(public['entry_id'],None);same_fn(public['direction'],None)
        same_fn(public['observation_id'],ref['observation_id']);same_fn(digest(public),ref['observation_sha256'])
        same_fn(node['node_id'],ref['node_id']);same_fn(node['node_sha256'],ref['node_sha256'])
        same_fn(heads[('trading.spot_upstream_capture','public_node_link')][0](node),links[node['node_id']])
        prior_regime = (node['kind'] == 'spot_regime' and node['node_id'] in regime_origins
                        and node['inputs'].get('cache_hit') is not True)
        if node['kind'] != 'trend_daily_source' and not prior_regime:
            same_fn(public['invocation_id'], graph['scan_id'])
        producer_owners[node['node_id']] = (read['record']['producer_id'], read['namespace_identity_sha256'])
        runtime=node['inputs'].get('runtime_invocation_id')
        if runtime is not None:same_fn(runtime,expected_invocation_id)
        if node['interval']['after']['monotonic_ns']>feature['observed_interval']['monotonic_after_ns']:
            raise ValueError('original feature precedes its actual producer return')
        if node['reason_codes']:missing.add('$/public/'+identity+'/producer_unready')
        profiles_current=profiles_fn(node['loaded_prepost'],compiled=compiled,heads=profile_heads)if read['original_observation_verified']else False
        if not profiles_current:
            missing.add('$/public/'+identity+'/current_original_source_unavailable')
        after=node['interval']['after']['clock'];end=after.get('monotonic_after_ns')
        upper=None if end is None else clock_fn(after,end)
        if upper is None:missing.add('$/public/'+identity+'/clock_unknown')
        else:bounds.append(upper)
        nodes[node['node_id']]=node;node_refs[node['node_id']]=evidence_fn(read);reads.append(read)
        if(read['original_first_ack_verified']and read['available_at_cutoff']and profiles_current
                and not node['reason_codes']and upper is not None):good_nodes.add(node['node_id'])
    if set(nodes)!=set(links):missing.add('$/exact_selected_producer_closure')
    if set(nodes)==set(links):
        heads[('core.original_spot_preentry_reader','_check_regime_cache_joins')][0](nodes, receipt_links, producer_owners)
        same_fn(heads[('trading.spot_upstream_capture','_static_policy')][0](expected_scope['bot'],list(nodes.values())),graph['policy'])
    for read in reads:
        if not read['original_first_ack_verified']or read['state']!='RECORDED':missing.add('$/native_first_commit_witness')
        available=read['available_by_ms']
        if available is None:missing.add('$/native_retained_availability_unknown')
        else:bounds.append(available)
    def dependency_ready(identity):
        return(identity in good_nodes and all(dependency_ready(dep['node_id'])for dep in nodes[identity]['dependencies']))
    entry_ready=(f['original_first_ack_verified']and u['original_first_ack_verified']
        and f['available_at_cutoff']and u['available_at_cutoff'])
    qualified=[]
    for item in feature['features']:
        deps=graph['feature_dependencies'][item['name']]
        if len(deps)!=1 or deps[0]['node_id']not in nodes:continue
        node=nodes[deps[0]['node_id']]
        key={'change_pct':'change_pct','rsi_15m':'rsi','rsi_1h':'rsi','rsi_4h':'rsi','confidence':'projected_scalar'}.get(item['name'],item['name'])
        scalar_fn(node['outputs'].get(key),item['derived_scalar'])
        good=(entry_ready and dependency_ready(node['node_id'])and item['policy_known']is True
            and type(item['derived_scalar'])in(int,float)and math.isfinite(item['derived_scalar']))
        good=good and(item['raw_status']=='known_numeric'or(item['name']=='confidence'and item['raw_status']=='known_category'
            and item['raw_value']in('LOW','MEDIUM','HIGH')and node['outputs'].get('confidence')==item['raw_value']))
        if good:qualified.append(item['name'])
        else:missing.add('$/features/'+item['name']+'/raw_operands')
    available=max(bounds)if(bounds and len(reads)==len(selected)+2 and set(nodes)==set(links)
        and not any(read['available_by_ms']is None for read in reads))else None
    at_cutoff=available is not None and available<=cutoff_ms
    if not at_cutoff:missing.add('$/native_retained_availability')
    parsed=None
    if set(nodes)==set(links):
        normalized=heads[('trading.expectancy_contract_codec','normalize_original_spot_feature_observation')][0](
            feature,graph,list(nodes.values()),feature_ref=evidence_fn(f),node_refs=node_refs)
        if type(normalized)is not bytes:raise ValueError('original spot normalizer must return canonical bytes')
        parsed=heads[('trading.expectancy_contract_codec','decode_original_feature_observation')][0](normalized)
    post_compiled={}
    for role,(function,binding)in{**heads,**profile_heads}.items():
        current,current_binding=_origin(*role,compiled=post_compiled)
        if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
            raise ValueError('original spot consumed reader source changed')
    ready=not missing and tuple(qualified)==domain['feature_order']and parsed is not None
    return dict(base,state='RECORDED'if ready else'INCOMPLETE',record=f['record'],witness=f['witness'],
        record_id=f['record']['record_id'],record_sha256=digest(f['record']),feature_receipt=f,upstream_receipt=u,
        producer_receipts=tuple(reads[2:]),original_feature_observation=feature,upstream_graph=graph,
        parsed_observation=parsed,vector=vector,qualified_raw_features=tuple(qualified),
        raw_policy=dict(scope=dict(expected_scope),feature_domain=domain,upstream_policy=graph['policy']),
        unavailable_field_paths=tuple(sorted(missing)),available_by_ms=available,available_at_cutoff=at_cutoff)
