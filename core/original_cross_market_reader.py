"""Explicit original CROSS market DAG read; no initialization or serving grant.

Caller owns an ordinary pinned read transaction. Every supplied receipt is
fully checked before subject dedup. Missing fragments invalidate dependent
universe/ranking, while original trading and historical readers are untouched.
"""
import json
import math
import time
from core.original_cross_receipt_reader import (
    _unique,read_original_cross_receipt,read_original_cross_candidate_context,
)
from trading.original_cross_market_contract import assemble_market_fragments,plain
from trading.original_cross_receipt_contract import _domain,_same,_CROSS_FEATURE_ORDER
from trading.original_persistence_receipts import canonical,digest


def read_original_cross_apply_universe(connection, *, apply_receipt, universe_receipt,
        expected_scope, basket_operation_id, expected_slot, cutoff_ms=None, deadline):
    """Read the software price operands linked by the actual shared apply callback."""
    _domain(expected_scope)
    apply, universe = (
        read_original_cross_receipt(connection, reference, cutoff_ms=cutoff_ms, deadline=deadline)
        for reference in (apply_receipt, universe_receipt)
    )
    if any(read is None or not all(read[key] for key in (
            'original_observation_verified', 'original_first_ack_verified',
            'receipt_delivery_verified', 'available_at_cutoff')) for read in (apply, universe)):
        return None
    if not apply['shared_apply_policy_verified']:
        return None
    called, observed = apply['record'], universe['record']
    _same(called['kind'], 'original_cross_basket_receipt_v1')
    _same(observed['kind'], 'original_cross_market_receipt_v1')
    _same(called['scope'], expected_scope)
    for key in ('scope', 'operation_id', 'invocation_id', 'request_sha256',
                'source_policy_sha256', 'producer_id', 'generation'):
        _same(called[key], observed[key])
    started, market = called['observation'], observed['observation']
    _same(started['phase'], 'apply_started')
    _same(started['basket_operation_id'], basket_operation_id)
    _same(started['slot'], expected_slot)
    _same(market['stage'], 'universe')
    if 'apply_universe_ref' not in started:
        return None
    _same(started['apply_universe_ref'], dict(id=market['observation_id'], sha256=digest(market)))
    source_span, apply_span = market['observed_interval'], started['observed_interval']
    _same(source_span['clock_after']['process_nonce'], apply_span['clock_before']['process_nonce'])
    if source_span['monotonic_after_ns'] > apply_span['monotonic_before_ns']:
        raise ValueError('CROSS apply universe does not precede the apply')
    data = market['data']
    if data['complete'] is not True or data['reasons']:
        return None
    return dict(kind='original_cross_apply_universe_read_v1', basket_operation_id=basket_operation_id,
        apply_record_id=called['record_id'], universe_record_id=observed['record_id'],
        available_by_ms=max(apply['available_by_ms'], universe['available_by_ms']),
        prices=data['prices'], symbol_map=data['symbol_map'], lookback_hours=data['lookback'])


def read_original_cross_market_context(connection,*,observation_receipts,expected_scope,
        basket_operation_id,entry_id,symbol,direction,candidate_observation_id,cutoff_ms=None,deadline):
    from trading.native_training_qualification import _origin
    _domain(expected_scope)
    # Existing Candidate reader still owns schema4/21 normalization and exact
    # INSERT-vs-Existing selection. This new reader cannot upgrade that result.
    candidate=read_original_cross_candidate_context(connection,observation_receipts=observation_receipts,
        expected_scope=expected_scope,basket_operation_id=basket_operation_id,entry_id=entry_id,
        symbol=symbol,direction=direction,candidate_observation_id=candidate_observation_id,
        cutoff_ms=cutoff_ms,deadline=deadline)
    unavailable=[]if candidate['original_caller_candidate_map_link_verified']else['original_candidate_feature_publication_join_unready'];subjects={};receipts={};header=None;raw_ids=[]
    for reference in _unique(observation_receipts):
        if time.monotonic()>=deadline:raise TimeoutError('CROSS market reader deadline')
        result=read_original_cross_receipt(connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:continue
        record=result['record']
        if record['kind']!='original_cross_market_receipt_v1':continue
        _same(record['scope'],expected_scope)
        current={k:record[k]for k in ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id','generation')}
        if header is not None:_same(current,header)
        header=current;value=record['observation'];key=value['observation_id']
        # Even an identical subject under a second binding must pass its own
        # native fact/witness/delivery checks, then joins use one subject view.
        if not(result['original_observation_verified']and result['receipt_delivery_verified']and result['original_first_ack_verified']):
            unavailable.append('market_original_fact_witness_delivery_unavailable')
        if not result['available_at_cutoff']:unavailable.append('market_publication_unknown_or_future')
        if key in subjects:_same(subjects[key],value)
        subjects[key]=value;receipts.setdefault(key,[]).append(result);raw_ids.append(record['record_id'])
        caller=value['caller_loaded'];_,profile=_origin(caller['module'],caller['qualname'])
        if profile.sha256!=caller['manifest_sha256']:unavailable.append('market_original_caller_profile_changed')
    feature=candidate['feature'];link=None
    if feature is not None:
        matches=[v for v in subjects.values()if v['stage']=='feature_link'and v['entry_id']==entry_id
            and v['basket_operation_id']==basket_operation_id
            and v['data']['raw21_ref']==dict(id=feature['observation_id'],sha256=digest(feature))]
        if len(matches)==1:link=matches[0]
        else:unavailable.append('one_exact_raw21_market_link_required')
    else:unavailable.append('original_candidate_feature_missing')
    def resolve(reference,stage):
        value=None if reference is None else subjects.get(reference['id'])
        if value is None:
            unavailable.append('market_'+stage+'_missing');return None
        if value['stage']!=stage or digest(value)!=reference['sha256']:raise ValueError('CROSS market ref/role differs')
        return value
    selected={name:None for name in ('universe','target','macro','context','book','quality')}
    if link is not None:
        for key in ('scope','operation_id','invocation_id'):_same(link[key],feature[key])
        for name in selected:selected[name]=resolve(link['data'][name],name)
        unavailable.extend(link['data']['source_reasons'])
    fragments={};samples={}
    for value in subjects.values():
        if value['stage']=='sdk_fragment':fragments.setdefault(value['data']['sample_id'],[]).append(value)
    for key,values in fragments.items():
        try:
            payload=assemble_market_fragments(values)
            native,_profile=_origin('ccxt.bitget','bitget.fetch_'+dict(tickers='tickers',ohlcv='ohlcv',book='order_book',funding='funding_rate')[payload['role']])
            if payload['target_sha256']!=_profile.sha256:raise ValueError('market SDK profile changed')
            samples[key]=payload
        except (ValueError,TypeError,KeyError):unavailable.append('market_fragment_set_incomplete_or_conflicting')
    def sample(reference,role):
        value=None if reference is None else samples.get(reference['id'])
        if value is None:
            unavailable.append('native_'+role+'_sample_missing');return None
        if value['role']!=role or digest(value)!=reference['sha256']:raise ValueError('market SDK projection ref differs')
        return value
    windows={};parser_operands={};u=selected['universe'];t=selected['target'];m=selected['macro'];c=selected['context'];b=selected['book'];q=selected['quality']
    universe_complete=False
    if u is not None:
        data=u['data'];unavailable.extend(data['reasons'])
        if not data['complete']:unavailable.append('original_universe_capture_incomplete')
        sdk=[samples.get(r['id'])for r in data['sdk_samples']]
        if any(value is None or digest(value)!=r['sha256']for value,r in zip(sdk,data['sdk_samples'])):unavailable.append('declared_universe_sdk_sample_missing')
        tickers=[value for value in sdk if value is not None and value['role']=='tickers']
        guards=[resolve(r,'guard')for r in data['guard_refs']]
        def guard(name,args,kwargs):
            found=[v for v in guards if v is not None and v['data']['name']==name
                and canonical(v['data']['args'])==canonical(args)
                and (kwargs is None or canonical(v['data']['kwargs'])==canonical(kwargs))]
            if len(found)!=1:
                unavailable.append('original_universe_filter_operand_missing');return None
            return found[0]['data']['result']
        symbol_checker,symbol_profile=_origin('bot_utils.order_utils','explicit_trade_symbol_matches')
        for value in guards:
            if value is not None and value['data']['name']=='explicit_trade_symbol_matches':
                _same(value['data']['target_sha256'],symbol_profile.sha256)
        reconstructed=[]
        if len(tickers)!=1:unavailable.append('whole_original_ticker_universe_required')
        else:
            for row in tickers[0]['rows']:
                full=row['key']
                actual_symbol=dict(symbol=row['symbol'])
                original_match=symbol_checker(actual_symbol,full)
                _same(guard('explicit_trade_symbol_matches',[actual_symbol,full],{}),original_match)
                if original_match is not True:raise ValueError('original ticker symbol predicate failed')
                if not full.endswith(':USDT'):continue
                base=full.split('/')[0].upper()
                if guard('_is_crypto_base',[base],None)is not True:continue
                if guard('market_active_cache',[full],{})is False:continue
                if guard('is_blacklisted',[base,'CROSS'],{})is not False:continue
                raw=row['quote_volume']
                try:volume=0.0 if isinstance(raw,bool)else float(raw)
                except (ValueError,TypeError,OverflowError):volume=0.0
                if not math.isfinite(volume)or volume<=0 or volume<data['min_volume']:continue
                if guard('is_claimed_by_other',[full,'CROSS'],{'is_futures':True})is not False:continue
                reconstructed.append((volume,full,base))
            reconstructed.sort(reverse=True);reconstructed=reconstructed[:data['universe_limit']]
            _same(reconstructed,data['candidates'])
        parser,parser_profile=_origin('trading.safe_numeric','parse_ohlcv_closes')
        parses={};parse_values=[resolve(r,'parse')for r in data['parse_refs']]
        for value in parse_values:
            if value is None:continue
            parsed=value['data'];_same(parsed['parser_alias_verified'],True);_same(parsed['parser_target_sha256'],parser_profile.sha256)
            payload=sample(parsed['source'],'ohlcv')
            if payload is None:continue
            _same(payload['request'],dict(symbol=parsed['symbol'],timeframe='1h',limit=data['need']))
            _same(parsed['interval_ms'],3600000);_same(digest(payload['rows']),parsed['rows_sha256'])
            closes=parser(payload['rows'],expected_interval_ms=parsed['interval_ms'],now_ms=parsed['now_ms'])
            _same(closes,parsed['closes'])
            if parsed['symbol']in parses:raise ValueError('ambiguous original symbol parse')
            parses[parsed['symbol']]=closes;parser_operands[parsed['symbol']]=dict(now_ms=parsed['now_ms'],interval_ms=parsed['interval_ms'])
            if closes is not None and closes:
                timestamps=[float(row[0])for row in payload['rows'][:len(closes)]]
                windows[parsed['symbol']]=dict(first_closed_open_ms=timestamps[0],last_closed_open_ms=timestamps[-1],
                    last_closed_upper_ms=timestamps[-1]+parsed['interval_ms'],closed_bar_count=len(closes),
                    parser_now_ms=parsed['now_ms'],cadence_ms=parsed['interval_ms'],source='actual_original_parser_operands_v1')
        accepted_prices={};accepted_symbols={}
        for _volume,full,base in data['candidates']:
            closes=parses.get(full)
            if closes is not None and len(closes)>=data['lookback']+1:
                if guard('funding_ok',[full,data['max_funding']],{})is True:
                    accepted_prices[base]=closes;accepted_symbols[base]=full
        _same(accepted_prices,data['prices']);_same(accepted_symbols,data['symbol_map'])
        for base,closes in data['prices'].items():
            full=data['symbol_map'][base]
            if full not in parses:unavailable.append('accepted_original_symbol_parse_missing')
            else:_same(closes,parses[full])
        _same(data['quote_volumes'],{base:volume for volume,_full,base in data['candidates']if base in data['prices']})
        universe_complete=data['complete']and not unavailable
    if u is not None and t is not None:
        target,profile=_origin('trading.xsec_signal','compute_target_book')
        _same(t['data']['target_sha256'],profile.sha256);_same(t['data']['universe'],dict(id=u['observation_id'],sha256=digest(u)))
        _same(t['data']['prices_sha256'],digest(u['data']['prices']))
        from trading.xsec_signal import XSecParams
        params=XSecParams(**t['data']['params'])
        book=target(u['data']['prices'],t['data']['recent_returns'],params,completed_crash_flat_slot=t['data']['completed_crash_flat_slot'])
        _same(t['data']['book'],dict(longs=book.longs,shorts=book.shorts,exposure_mult=book.exposure_mult))
    if u is not None and t is not None and m is not None:
        macro,profile=_origin('core.cross_bot','CrossBot._cross_market_structure')
        _same(m['data']['target_sha256'],profile.sha256)
        _same(m['data']['target'],dict(id=t['observation_id'],sha256=digest(t)))
        _same(m['data']['universe'],dict(id=u['observation_id'],sha256=digest(u)))
        _same(m['data']['prices_sha256'],digest(u['data']['prices']));_same(m['data']['book'],t['data']['book'])
        funding={key:item['value']for key,item in m['data']['funding_basis'].items()}
        _same(m['data']['outputs'],macro(book,u['data']['prices'],m['data']['quote_volumes'],funding))
    raw_values={}if feature is None else{v['name']:v for v in feature['features']}
    if c is not None and t is not None and u is not None and m is not None:
        context=c['data'];full=u['data']['symbol_map'].get(symbol)
        if context['symbol']!=symbol or context['direction']!=direction:raise ValueError('actual quality-context subject differs')
        for name,node in (('universe',u),('target',t),('macro',m)):_same(context[name],dict(id=node['observation_id'],sha256=digest(node)))
        ranked=t['data']['book']['longs'if direction=='LONG'else'shorts']
        _same(context['context']['rank_position'],ranked.index(symbol)+1 if symbol in ranked else None)
        _same(context['context']['rank_count'],len(ranked));_same(context['context']['book_side_count'],len(ranked))
        _same(context['context']['target_side_count'],context['target_side_count'])
        lookback,_=_origin('trading.xsec_signal','lookback_return')
        result=lookback(u['data']['prices'].get(symbol,[]),context['lookback_hours'])
        _same(context['context']['return_pct'],None if result is None else result*100.0)
        for key,value in m['data']['outputs'].items():_same(context['context'].get(key),value)
        for key,value in context['context'].items():
            if key in raw_values and key not in ('score','spread_bps','side_sign','target_side_count'):
                if raw_values[key]['raw']['status']=='numeric':_same(raw_values[key]['raw']['value'],value)
    if b is not None and feature is not None:
        _same(b['data']['direction'],direction)
        raw=raw_values['spread_bps']['raw']
        if raw['status']=='numeric':_same(raw['value'],b['data']['spread_pct'])
        if b['data']['source']is not None:
            payload=sample(b['data']['source'],'book')
            if payload is not None:_same(payload['rows'],[b['data']['book']])
    if q is not None and c is not None and feature is not None:
        _same(q['data']['context'],c['data']['context']);_same(q['data']['direction'],direction)
        # Original CrossBot._open_leg uses float(quality.score), not the
        # absent-value helper. Keep all provenance/ref comparisons strict.
        score=q['data']['score']
        if type(score)not in(int,float)or not math.isfinite(score):
            raise ValueError('finite original quality score required')
        consumer_score=float(score)
        if not math.isfinite(consumer_score)or consumer_score!=score:
            raise ValueError('original quality score conversion loses precision')
        _same(consumer_score,raw_values['score']['original_consumer_value']['value'])
        quality,profile=_origin('trading.entry_quality','score_cross_leg_entry')
        _same(q['data']['target_sha256'],profile.sha256)
        if not q['data']['score_error']:
            d=q['data'];ctx=d['context']
            actual=quality(side=direction,rank_position=ctx.get('rank_position'),rank_count=ctx.get('rank_count'),
                return_pct=ctx.get('return_pct'),spread_pct=d['spread_pct'],max_spread_pct=d['max_spread_pct'],
                funding_rate_pct=ctx.get('funding_rate_pct'),max_funding_pct=d['max_funding_pct'],
                book_side_count=ctx.get('book_side_count'),target_side_count=ctx.get('target_side_count'),is_claimed=ctx.get('is_claimed',False))
            _same(actual.score,d['score'])
    # Source write generations are joins, never just same-number matches.
    funding_complete=True
    if link is not None:
        for base,item in link['data']['funding_basis'].items():
            if not item['current_sample_write']or item['write_ref']is None:
                funding_complete=False;continue
            write=resolve(item['write_ref'],'cache_write')
            if write is None:funding_complete=False;continue
            _same(write['data']['symbol'],base);_same(write['data']['value'],item['value'])
            _same(write['data']['write_generation'],item['write_generation'])
            if u is not None:_same(write['data']['current_universe_sample_id'],u['data']['sample_id'])
            payload=sample(write['data']['source'],'funding')
            if payload is None:funding_complete=False
            else:_same(float(payload['rows'][0]['funding_rate'])*100.0,item['value'])
    if feature is not None:
        for node in selected.values():
            if node is not None and node['observed_interval']['monotonic_after_ns']>feature['observed_interval']['monotonic_after_ns']:
                unavailable.append('market_dependency_after_original_feature_computation')
    dag=bool(link is not None and all(v is not None for v in selected.values())and universe_complete and not unavailable)
    visible=cutoff_ms is None or dag
    if not visible:
        raw_values={}
        windows={}
        parser_operands={}
        u=b=link=None
    fields=[]
    for name in _CROSS_FEATURE_ORDER:
        raw=raw_values.get(name);is_funding=name in ('funding_rate_pct','expected_funding_carry_8h_pct','funding_coverage')
        numeric=bool(raw and raw['original_numeric_output_known'])
        window=(name in ('return_pct','universe_count','universe_median_return_pct','universe_dispersion_pct',
            'market_breadth_positive_pct','long_short_separation_pct','separation_to_dispersion','btc_return_pct',
            'btc_realized_vol_24h_pct','average_pairwise_correlation','correlation_pair_count'))
        relevant=(list(windows)if name not in ('return_pct','btc_return_pct','btc_realized_vol_24h_pct')else
            [k for k in windows if k.startswith(('BTC/'if name.startswith('btc_')else symbol+'/'))])
        fields.append(dict(name=name,consumer_value=None if raw is None else raw['original_consumer_value'],
            original_software_value_known=numeric,original_dependency_dag_verified=bool(dag and(not is_funding or funding_complete)),
            native_measurement_window_known=bool(dag and window and relevant),
            source_measurement_window_keys=relevant if window else None,
            calculation_window_policy=('ordinal_tail_pairing_not_utc_aligned_v1'if name in ('average_pairwise_correlation','correlation_pair_count')else
                'all_available_hourly_returns_scaled_sqrt24_not_24hour_window_v1'if name=='btc_realized_vol_24h_pct'else
                'ranking_lookback_hours_actual_parameter_v1'if name=='return_pct'else
                'first_to_last_available_closed_series_v1'if window else'not_a_market_utc_window'),
            vendor_volume_window=None,funding_period_ms=None,market_metadata_source_verified=False))
    if time.monotonic()>=deadline:raise TimeoutError('CROSS market reader deadline')
    native_source=_read_original_cross_native_sources(subjects,samples,u,b,link,symbol,feature,receipts,dag)
    value=dict(kind='original_cross_market_read_v1',state='RECORDED'if dag else'UNREADY',scope=expected_scope,
        basket_operation_id=basket_operation_id,entry_id=entry_id,symbol=symbol,direction=direction,
        candidate=candidate,market_link=link,market_observation_ids=list(subjects),receipt_record_ids=raw_ids,
        fields=fields,parser_operands=parser_operands,price_measurement_windows=windows,
        unavailable_reason_codes=sorted(set(unavailable)),original_software_dependency_dag_verified=dag,
        per_key_current_funding_write_verified=bool(link is not None and funding_complete),native_market_inputs_verified=False,
        upstream_market_utc_window=None,source_authority_verified=False,account_truth_verified=False,
        paid_fee_knownness_verified=False,funding_knownness_verified=False,cash_label_qualified=False,
        raw_training_qualified=False,serving_authorized=False,full_goal_complete=False)
    value['native_source']=native_source
    return json.loads(plain(value))


def _read_original_cross_native_sources(subjects,samples,universe,book,link,symbol,feature,receipts,selection_eligible):
    """Additional source-only join; old software DAG/cash flags are unchanged."""
    from trading.original_cross_market_contract import assemble_native_market_fragments
    from trading.native_training_qualification import _origin
    grouped={};native={};missing=[];policy=[];windows=[];catalog=[];periods={}
    def eligible(observation):
        evidence=receipts.get(observation['observation_id'],())
        return bool(evidence)and all(
            item['original_observation_verified']is True and item['receipt_delivery_verified']is True
            and item['original_first_ack_verified']is True and item['available_at_cutoff']is True
            and item['available_by_ms']is not None
            and item['record']['observation']==observation for item in evidence)
    if selection_eligible is not True:missing.append('original_selected_market_chain_unready')
    for value in subjects.values():
        if value['stage']=='native_fragment':grouped.setdefault(value['data']['sample_id'],[]).append(value)
    required=set()
    selected_symbols=set()
    if universe is not None:
        required.update(ref['id']for ref in universe['data']['sdk_samples'])
        selected_symbols.update(universe['data']['symbol_map'].values())
    if book is not None and book['data']['source']is not None:required.add(book['data']['source']['id'])
    def positive_ms(raw):
        if type(raw)is int and raw>0:return raw
        if type(raw)is str and 0<len(raw)<=20 and raw.isascii()and raw.isdigit()and int(raw)>0:return int(raw)
        return None
    for sample_id in sorted(required):
        source=samples.get(sample_id);pieces=grouped.get(sample_id)
        if source is None or not pieces:
            missing.append('native_public_source_receipt_missing');continue
        sdk_pieces=[item for item in subjects.values()if item['stage']=='sdk_fragment'and item['data']['sample_id']==sample_id]
        if (selection_eligible is not True or not sdk_pieces
                or not all(eligible(item)for item in (*pieces,*sdk_pieces))):
            missing.append('native_public_fact_witness_delivery_clock_or_asof_unready');continue
        try:
            payload=assemble_native_market_fragments(pieces)
            _same(payload['complete'],True);_same(payload['reasons'],[])
            if feature is None or any(piece['observed_interval']['monotonic_after_ns']>feature['observed_interval']['monotonic_after_ns']for piece in pieces):
                raise ValueError('native source cannot follow original feature computation')
            for key in('role','receiver_id','target_sha256','request'):_same(payload[key],source[key])
            mapped=[row for row in payload['rows']if row['kind']=='mapped']
            _same([row['unified']for row in mapped],source['rows'])
            for name in ('_market_native_prepare', '_market_native_close', '_market_native_aggregate_event', '_market_native_row', '_market_native_snapshot', '_market_native_fresh_catalog', '_market_native_payload', '_market_native_publish', '_market_native_partial_payload', '_market_native_location'):
                _,profile=_origin('trading.original_cross_runtime_capture',name)
                _same(profile.sha256,payload['shared_sources'].get('collector.'+name))
            role=source['role']
            if role=='tickers':
                for alias,name in(('parse_tickers','Exchange.parse_tickers'),('extend','Exchange.extend')):
                    _,profile=_origin('ccxt.base.exchange',name)
                    _same(profile.sha256,payload['shared_sources'].get('public.'+alias))
            parser={'tickers':('ccxt.bitget','bitget.parse_ticker'),
                'ohlcv':('ccxt.bitget','bitget.parse_ohlcv'),
                'book':('ccxt.base.exchange','Exchange.parse_order_book'),
                'funding':('ccxt.bitget','bitget.parse_funding_rate')}[role]
            expected={'target':('ccxt.bitget','bitget.fetch_'+{'tickers':'tickers','ohlcv':'ohlcv','book':'order_book','funding':'funding_rate'}[role]),
                'parser':parser,'fetch':('ccxt.base.exchange','Exchange.fetch'),
                'catalog_fetch':('ccxt.bitget','bitget.fetch_markets'),
                'catalog_default':('ccxt.bitget','bitget.fetch_default_markets'),
                'catalog_load':('ccxt.base.exchange','Exchange.load_markets'),
                'catalog_set':('ccxt.base.exchange','Exchange.set_markets')}
            for tag,(module,name)in expected.items():
                _,profile=_origin(module,name);_same(profile.sha256,payload['native_sources'][tag])
            policy.append(dict(role=role,native_sources=payload['native_sources'],shared_sources=payload['shared_sources'],
                timeframe=payload['request']['timeframe'],requested_limit=payload['request']['limit'],
                paths=sorted({item['path']for item in payload['routes']})))
            native[sample_id]=dict(native_sha256=digest(payload),observation_ids=[p['observation_id']for p in pieces],
                receipt_record_ids=[item['record']['record_id']for part in pieces for item in receipts[part['observation_id']]],
                sdk_receipt_record_ids=[item['record']['record_id']for part in sdk_pieces for item in receipts[part['observation_id']]])
            if role=='tickers':
                for row in mapped:
                    if row['unified']['key']in selected_symbols:
                        raw=row['native'];windows.append(dict(symbol=row['unified']['key'],sample_id=sample_id,
                            native_data_timestamp_ms=positive_ms(raw.get('ts')),native_timestamp_raw=raw.get('ts'),
                            native_quote_volume_raw=raw.get('quoteVolume',raw.get('turnover24h')),
                            native_open24h_price_raw=raw.get('open24h',raw.get('openPrice24h')),
                            vendor_volume_window=None,window_policy='native_ts_is_asof_open24h_is_price_no_explicit_volume_bounds'))
            if payload['catalog']is not None:
                rows=[row for row in payload['rows']if row['kind']=='catalog']
                _same(len(rows),payload['catalog']['rows'])
                for row in rows:
                    if row['unified']['symbol']in selected_symbols:
                        catalog.append(dict(sample_id=sample_id,native=row['native'],unified=row['unified'],
                            origin='actual_fetch_markets_set_markets_same_object_v1',cache_reconstruction=False))
            if role=='funding':
                for row in mapped:
                    raw=row['native'];interval=raw.get('ratePeriod')
                    if interval is None:interval=raw.get('fundingRateInterval')
                    aliases=[raw[k]for k in('ratePeriod','fundingRateInterval')if raw.get(k)is not None]
                    known=(type(interval)is str and interval in('1','2','4','8')and all(item==interval for item in aliases))
                    periods[sample_id]=dict(interval_raw=interval,period_ms=int(interval)*3600000 if known else None,
                        next_update_raw=raw.get('nextFundingTime')if raw.get('nextFundingTime')is not None else raw.get('nextUpdate'),
                        next_update_ms=positive_ms(raw.get('nextFundingTime')if raw.get('nextFundingTime')is not None else raw.get('nextUpdate')),
                        policy='actual_current_native_interval_hours_not_assumed8h')
        except (ValueError,TypeError,KeyError):missing.append('native_public_source_fragments_or_mapping_unready')
    funding={}
    if link is not None:
        for base,item in link['data']['funding_basis'].items():
            write=None if item['write_ref']is None else subjects.get(item['write_ref']['id'])
            interval=None
            if write is not None and write['stage']=='cache_write'and item['current_sample_write']and selection_eligible is True and eligible(write):
                _same(digest(write),item['write_ref']['sha256']);_same(write['data']['write_generation'],item['write_generation'])
                interval=periods.get(write['data']['source']['id'])
            funding[base]=dict(write_generation=item['write_generation'],write_ref=item['write_ref'],
                current_sample_write=item['current_sample_write'],native_interval=interval,
                paid_funding_known=False,original_carry_rescaled=False)
    unique={digest(item):item for item in policy}
    return dict(native_transport_mapping_verified=bool(required and set(native)==required and not missing),
        native_source_refs=native,native_unavailable_reason_codes=sorted(set(missing)),
        native_source_policy_sha256=digest(dict(kind='cross_native_public_source_policy_v1',
            producers=[unique[k]for k in sorted(unique)],raw_projection='actual_consumed_public_fields_preparse_v1')),
        ticker_vendor_observations=windows,native_catalog_load_observations=catalog,native_funding_intervals=funding,
        old_preloaded_catalog_origin='unknown_without_actual_captured_load',
        original_carry_policy='original_signed_current_rate_mean_no_native_period_rescaling',
        native_market_inputs_verified=False,cash_label_qualified=False,raw_training_qualified=False,serving_authorized=False)
