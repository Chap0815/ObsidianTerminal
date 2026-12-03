"""Read persisted Original-effect -> private-read -> actual SQL joins.

No SQL mutation, initializer, SDK, registry or fitter. Native Decimal money is
never reconstructed from SQL sold*buy, float invested_usdt or estimated fees.
The current source exposes observed execution snapshots, NOT final late-fee,
FX/account-allocation or strict Raw6 market-window qualification.
"""
from decimal import Decimal,localcontext
import json,math,time
from trading.original_persistence_receipts import canonical,digest
from trading.spot_cash_evidence import build_spot_cash_evidence
from trading.original_spot_cash_contract import original_spot_cost_data_profile
from core.original_spot_receipt_reader import read_original_spot_receipt,read_original_spot_lifecycle,_unique


def _ref(result):
    return dict(record_id=result['record']['record_id'],sha256=digest(result['record']))


def _decimal(value):
    from trading.spot_cash_evidence import canonical_decimal
    if type(value)is not str or canonical_decimal(value)!=value:raise ValueError('actual canonical private Decimal text required')
    return Decimal(value)


def _text(value):
    return '0'if value==0 else format(value,'f').rstrip('0').rstrip('.')if '.'in format(value,'f')else format(value,'f')


def _base_fee(fees,base):
    with localcontext()as arithmetic:
        arithmetic.prec=512
        value=Decimal(0)
        for item in fees:
            if item['amount']is None or item['currency']is None:return None
            if item['currency']==base:value+=_decimal(item['amount'])
        return value


def _float_projection(native_text,original):
    # This checks the original numerical presentation only. The float is
    # NEVER converted back into a native cash/fee/denominator operand.
    try:return type(original)in (int,float)and math.isfinite(original)and float(_decimal(native_text))==original
    except (TypeError,ValueError,OverflowError):return False


def read_original_spot_private_cash(connection,*,observation_receipts,finance_receipts,owner_receipt,
        cash_receipts,selected_cash_observation_ids,finance_connection,journal_capability,
        owner_journal_capability,expected_scope,entry_id,symbol,cutoff_ms,deadline):
    from trading.native_finance_journal import TRADE_COLUMNS
    from trading.native_training_qualification import _origin
    if expected_scope['bot']not in('SPOT','TREND')or expected_scope['market_type']!='spot'or expected_scope['mode']!='LIVE':
        raise ValueError('explicit actual LIVE SPOT/TREND private cash domain required; SIM uses modeled costs')
    if expected_scope['venue']not in ('mexc','binance'):raise ValueError('unreviewed native private spot venue')
    if type(cutoff_ms)is not int or not 0<cutoff_ms<2**63:raise ValueError('explicit native research cutoff required')
    if type(selected_cash_observation_ids)is not tuple or not 0<len(selected_cash_observation_ids)<=128 or len(set(selected_cash_observation_ids))!=len(selected_cash_observation_ids):
        raise ValueError('explicit unique selected native cash snapshot IDs required')
    sampler,sampler_binding=_origin('trading.original_feature_observation','_sample')
    read_start=time.monotonic_ns();read_before=sampler()[0]
    lifecycle=read_original_spot_lifecycle(connection,observation_receipts=observation_receipts,
        finance_receipts=finance_receipts,owner_receipt=owner_receipt,finance_connection=finance_connection,
        journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
        expected_scope=expected_scope,entry_id=entry_id,symbol=symbol,cutoff_ms=cutoff_ms,deadline=deadline)
    reasons=[]if lifecycle['technical_chain_verified']else['original_lifecycle_unfinished']
    if not lifecycle['available_at_cutoff']or lifecycle['available_by_ms']is None:
        reasons.append('complete_lifecycle_availability_unknown_or_future')
    from trading.native_finance_journal import inspect_native_finance_journal
    registration=inspect_native_finance_journal(journal_capability,connection=finance_connection).to_native()
    registration.pop('native_read_observation',None)
    expected_generation_sha=digest(registration)
    sources={}
    for result in lifecycle['observations']:
        observation=result['record']['observation'];key=observation['observation_id']
        if key in sources and canonical(sources[key]['record']['observation'])!=canonical(observation):raise ValueError('original source observation conflicts')
        sources[key]=result
    found={};all_cash=[]
    for reference in _unique(cash_receipts):
        if time.monotonic()>=deadline:raise TimeoutError('native spot cash read deadline')
        result=read_original_spot_receipt(connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:reasons.append('cash_receipt_missing');continue
        record=result['record'];observation=record['observation']
        if record['kind']!='original_spot_cash_read_receipt_v1':raise ValueError('closed original cash receipt domain required')
        if canonical(record['scope'])!=canonical(expected_scope)or observation['entry_id']!=entry_id or observation['symbol']!=symbol+'/USDT':
            raise ValueError('cash receipt leaves original campaign')
        key=observation['observation_id']
        # Full Fact/Witness/opaque/delivery checks run BEFORE subject dedup.
        if key in found and canonical(found[key]['record']['observation'])!=canonical(observation):raise ValueError('cash observation identity conflicts')
        if key in selected_cash_observation_ids:
            # Every selected physical receipt is checked before subject dedup.
            if not result['original_first_ack_verified']or not result['receipt_delivery_verified']:
                reasons.append('actual_selected_cash_receipt_ack_unavailable')
            if not result['available_at_cutoff']or result['available_by_ms']is None:
                reasons.append('actual_selected_cash_receipt_clock_unknown_or_future')
            all_cash.append(result);found.setdefault(key,result)
    if set(found)!=set(selected_cash_observation_ids):reasons.append('selected_cash_snapshot_missing')
    checked=[];entry=None;sells=[];used_effects=set();bounds=[lifecycle['available_by_ms']]
    for key in selected_cash_observation_ids:
        result=found.get(key)
        if result is None:continue
        observation=result['record']['observation'];reference=observation['source_original_ref']
        if observation['finance_generation_registration_sha256']!=expected_generation_sha:
            raise ValueError('cash source observation belongs to another actual finance generation')
        source=sources.get(reference['observation_id'])
        if source is None:reasons.append('original_effect_receipt_missing');continue
        original=source['record']['observation']
        if reference['kind']!=original['kind']or reference['sha256']!=digest(original):raise ValueError('original effect digest differs')
        for row in (source,result):
            if not row['original_first_ack_verified']or not row['receipt_delivery_verified']:reasons.append('actual_receipt_ack_unavailable')
            if not row['available_at_cutoff']:reasons.append('actual_receipt_clock_unknown_or_future')
            bounds.append(row['available_by_ms'])
        original_end=(original['monotonic_after_ns']if original['kind']=='original_spot_state_write_observation_v2'
            else original['observed_interval']['monotonic_after_ns'])
        if original_end>observation['observed_interval']['monotonic_before_ns']:raise ValueError('private read predates actual original effect')
        native=observation['native_read'];parsed=native['parsed_data']
        if native['state']!='observed'or parsed['data_status']!='internally_complete':reasons.append('private_execution_read_incomplete');continue
        data=parsed['data'];target=observation['original_target']
        if data['order_id']!=target['order_id']or data['side']!=target['side']:raise ValueError('private fill/order target differs')
        item=dict(receipt=result,source=source,data=data,target=target)
        if target['role']=='entry':
            if entry is not None:raise ValueError('one explicitly selected actual entry snapshot required')
            if original['kind']!='original_spot_entry_fill_observation_v1':raise ValueError('native buy has no original entry fill')
            entry=item
        else:
            project,_=_origin('trading.original_spot_state_capture','_terminal_trade')
            match,_=_origin('trading.original_spot_state_capture','_trade_match')
            pending=original['updates'].get('accounting_pending_partials')
            trade=pending[-1]if target['role']=='partial'and type(pending)is list and pending else project(original)
            financial=[row for row in lifecycle['finance']if type(trade)is dict and match(row['record']['observation'],trade,original)]
            if len(financial)!=1:reasons.append('matching_native_sql_effect_missing');continue
            financial=financial[0];effect=financial['record']['observation']['commit_result']['data']
            identity=(effect['generation_id'],effect['trade_id'])
            if identity in used_effects:raise ValueError('two selected snapshots cannot double-count one native SQL effect')
            used_effects.add(identity);item.update(finance=financial,effect=identity);sells.append(item)
        checked.append(dict(cash_observation_id=key,source_observation_id=original['observation_id'],source_receipt_id=source['record']['record_id'],
            cash_receipt_id=result['record']['record_id'],actual_order_id=data['order_id'],role=target['role'],native_read_complete=True,
            first_cash_receipt_ack_verified=result['original_first_ack_verified'],available_by_ms=result['available_by_ms']))
    if entry is None:reasons.append('native_original_acquisition_snapshot_missing')
    evidence=None
    if entry is not None:
        data=entry['data'];base=data['base_currency'];quote=data['quote_currency']
        if quote!='USDT'or entry['target']['symbol']!=base+'/'+quote:raise ValueError('current Original spot caller quote domain differs')
        fees=data['fee_components'];base_fee=_base_fee(fees,base)
        with localcontext()as arithmetic:
            arithmetic.prec=512
            gross=_decimal(data['gross_base']);remaining=None if base_fee is None else gross-base_fee
            original=entry['source']['record']['observation']['native_result']
            if not _float_projection(data['gross_base'],original['gross_amount'])or remaining is None or not _float_projection(_text(remaining),original['net_amount']):
                reasons.append('private_native_entry_vs_original_final_quantity_mismatch')
            fill_refs=lambda item:[dict(trade_id=trade,order_id=item['data']['order_id'],source_ref=_ref(item['receipt']))for trade in item['data']['native_trade_ids']]
            entry_basis=dict(gross_base=data['gross_base'],received_base=None if remaining is None else _text(remaining),
                quote_basis=dict(kind='executed_quote_ex_fee',amount=data['executed_quote_cost_ex_fee'],included_fee_component_ids=[]),
                fee_components=fees,fill_refs=fill_refs(entry))
            fragments=[]
            # SQL effects are causal IDs, not the money numerator/denominator.
            # Original sold*buy and estimated fees_usdt stay audit-only.
            sells.sort(key=lambda item:item['source']['record']['observation']['monotonic_before_ns'])
            for item in sells:
                private=item['data'];source=item['source']['record']['observation']
                consumed=_base_fee(private['fee_components'],base);quantity=_decimal(private['gross_base'])
                after=None if remaining is None or consumed is None else remaining-quantity-consumed
                if private['base_currency']!=base or private['quote_currency']!=quote:raise ValueError('native cash currencies differ across campaign')
                if remaining is not None and not _float_projection(_text(remaining),source['before']['amount']):reasons.append('private_inventory_vs_original_before_mismatch')
                if item['target']['role']=='partial'and after is not None and not _float_projection(_text(after),source['after']['amount']):reasons.append('private_inventory_vs_original_partial_after_mismatch')
                join=next((v for v in lifecycle['joins']if tuple(v['subject'])==item['effect']),None)
                clear_id=None if join is None else join.get('clear',join.get('removal'))
                clear=sources.get(clear_id)
                fragments.append(dict(fragment_id=digest(list(item['effect'])),entry_id=entry_id,role=item['target']['role'],
                    order_id=private['order_id'],client_order_id=private['client_order_id'],base_filled=private['gross_base'],
                    quote_basis=dict(kind='executed_quote_ex_fee',amount=private['executed_quote_cost_ex_fee'],included_fee_component_ids=[]),
                    fee_components=private['fee_components'],before_base=None if remaining is None else _text(remaining),
                    after_base=None if after is None else _text(after),fill_refs=fill_refs(item),booking=dict(trade_id=item['effect'][1],
                        trade_sha256=digest(item['finance']['record']['observation']['actual_params']),wal_ref=_ref(item['source']),
                        sql_ref=_ref(item['finance']),clear_ref=None if clear is None else _ref(clear))))
                remaining=after
            evidence=build_spot_cash_evidence(scope=dict(bot=expected_scope['bot'],mode=expected_scope['mode'],venue=expected_scope['venue'],account_scope=expected_scope['account_scope'],
                symbol=symbol+'/'+quote,base_currency=base,quote_currency=quote,direction='LONG'),
                campaign_identity=dict(entry_id=entry_id,buy_order_ids=[data['order_id']],buy_client_order_ids=[]if data['client_order_id']is None else[data['client_order_id']]),
                entry_basis=entry_basis,fragments=fragments,residual=dict(remaining_base=None if remaining is None else _text(remaining),
                    disposition='zero'if remaining==0 else'held'if remaining is not None else'unknown'),source_refs=[_ref(row)for row in all_cash]).to_native()
    # The new durable join SHRINKS the gap, but none of today's source APIs
    # proves a final late-fee adjustment window or a third-fee FX policy.
    open_policy=['native_late_fee_settlement_maturity_policy_unapproved',
        'native_spot_raw6_market_windows_unqualified'if expected_scope['bot']=='SPOT'else'native_trend_raw3_market_windows_unqualified',
        'native_spot_training_reader_consumer_profile_unregistered','native_account_allocation_no_foreign_topup_profile_unqualified']
    current_available=max(bounds)if bounds and all(v is not None for v in bounds)else None
    # A genuine CURRENT read is a separate observation. It cannot replace the
    # mandatory historical lifecycle bound above or repair old first ACKs.
    read_after=sampler()[0];read_end=time.monotonic_ns()
    actual_sampler,_=_origin('trading.original_feature_observation','_sample')
    if actual_sampler is not sampler or not sampler_binding.matches(sampler):
        raise ValueError('actual current-read clock sampler changed')
    from core.native_finance_receipt_reader import _clock_upper
    current_read_upper=_clock_upper(read_after,read_end)
    current_rows=[*lifecycle['observations'],*lifecycle['finance'],*all_cash]
    if lifecycle['owner']is not None:current_rows.append(lifecycle['owner'])
    current_fact_witness=bool(current_rows)and all(row['witness']is not None and (row.get('original_observation_verified')is True or row.get('original_commit_observed')is True or row.get('original_owner_write_observed')is True)for row in current_rows)
    current_read=dict(monotonic_before_ns=read_start,monotonic_after_ns=read_end,clock_before=read_before,clock_after=read_after)
    if time.monotonic()>=deadline:raise TimeoutError('native spot cash read deadline')
    return dict(kind='original_spot_private_cash_read_v1',state='RECORDED'if not reasons else'UNREADY',scope=dict(expected_scope),
        entry_id=entry_id,symbol=symbol,lifecycle=lifecycle,selected_snapshots=checked,cash_evidence=evidence,
        unavailable_reason_codes=sorted(set(reasons)),policy_unavailable_reason_codes=open_policy,
        available_by_ms=current_available,available_at_cutoff=current_available is not None and current_available<=cutoff_ms,
        required_lifecycle_available_by_ms=lifecycle['available_by_ms'],
        required_lifecycle_available_at_cutoff=lifecycle['available_at_cutoff'],
        current_read_observation=current_read,current_fact_witness_read_verified=current_fact_witness,
        current_read_available_by_ms=current_read_upper if current_fact_witness else None,
        current_read_available_at_cutoff=bool(current_fact_witness and current_read_upper is not None and current_read_upper<=cutoff_ms),
        historical_original_ack_reconstructed=False,
        cost_data_profile=original_spot_cost_data_profile(expected_scope),
        cost_policy_id='spot_native_signed_currency_cash_v1',denominator_basis='original_final_entry_acquisition_cost_in_quote_v1',
        label_unit='quote_cash_return_bps',label_qualified=False,native_training_qualified=False,
        source_authority_verified=False,account_truth_verified=False,paid_fee_knownness_verified=False,
        cash_label_qualified=False,serving_authorized=False,full_goal_complete=False)



def read_original_spot_modeled_cost(connection,*,observation_receipts,finance_receipts,owner_receipt=None,
        finance_connection,journal_capability,owner_journal_capability,expected_scope,entry_id,symbol,
        cutoff_ms,deadline):
    """Read original SPOT/TREND SIM outputs, never a missing private payment.

    The existing lifecycle reader owns generation, source, SQL first-COMMIT,
    WAL/clear/removal, duplicate ACK, quantity and acquisition-budget checks.
    No private RPC, synthetic OID, owner adoption or current-read backdating.
    """
    from trading.native_finance_receipt_contract import _scope
    from trading.native_finance_journal import TRADE_COLUMNS
    from trading.original_spot_cash_contract import build_original_spot_model_cost_evidence,SIM_COST_POLICY,SIM_DENOMINATOR,SIM_LABEL_UNIT
    _scope(expected_scope)
    if expected_scope['bot']not in('SPOT','TREND')or expected_scope['mode']!='SIM'or expected_scope['market_type']!='spot':
        raise ValueError('explicit original SIM modeled-cost domain required')
    if type(cutoff_ms)is not int or not 0<cutoff_ms<2**63:raise ValueError('explicit modeled research cutoff required')
    lifecycle=read_original_spot_lifecycle(connection,observation_receipts=observation_receipts,
        finance_receipts=finance_receipts,owner_receipt=owner_receipt,finance_connection=finance_connection,
        journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
        expected_scope=expected_scope,entry_id=entry_id,symbol=symbol,cutoff_ms=cutoff_ms,deadline=deadline)
    reasons=[]if lifecycle['technical_chain_verified']else['original_model_lifecycle_unfinished']
    if not lifecycle['available_at_cutoff']or lifecycle['available_by_ms']is None:
        reasons.append('original_model_lifecycle_availability_unknown_or_future')
    fills=[r for r in lifecycle['observations']if r['record']['kind']=='original_spot_entry_fill_receipt_v1']
    body=None;fragments=[];unverified_subjects=set();sources={r['record']['observation']['observation_id']:r for r in lifecycle['observations']}
    joins={tuple(row['subject']):row for row in lifecycle['joins']}
    if len(fills)!=1:reasons.append('one_original_model_entry_fill_required')
    else:
        entry=fills[0]['record']['observation']
        if entry['original_order']is not None or entry['native_result']['base_fee']is not None:
            raise ValueError('SIM cannot import an actual private order or paid base fee')
        seen={}
        fields=('entry_id','symbol','bot_name','is_sim','is_futures','position_type','is_partial',
            'buy_price','buy_time','sell_price','sell_time','invested_usdt','fees_usdt','profit_usdt','exchange_order_id')
        for financial in lifecycle['finance']:
            original=financial['record']['observation'];effect=original['commit_result']['data'];identity=(effect['generation_id'],effect['trade_id'])
            if identity in seen:
                if canonical(seen[identity])!=canonical(original):raise ValueError('modeled SQL identity conflicts')
                continue
            seen[identity]=original;values=dict(zip(TRADE_COLUMNS,original['actual_params']))
            if not financial['original_first_ack_verified']:unverified_subjects.add(identity)
            join=joins.get(identity);wal=None if join is None else sources.get(join['wal'])
            clear=None if join is None else sources.get(join.get('clear',join.get('removal')))
            if wal is None or clear is None:reasons.append('original_model_WAL_SQL_clear_missing')
            fragments.append(dict(generation_id=identity[0],trade_id=identity[1],actual_params_sha256=digest(original['actual_params']),
                model_outputs={name:values[name]for name in fields},wal_ref=None if wal is None else _ref(wal),
                sql_ref=_ref(financial),clear_ref=None if clear is None else _ref(clear)))
        if fragments:
            # Original temporal/source ordering, not guessed exchange-order IDs.
            order={tuple(j['subject']):i for i,j in enumerate(lifecycle['joins'])}
            # A financial subject survives a missing WAL/ACK in the original
            # lifecycle. It has NO source ordering and cannot join a campaign.
            # Keep every original segment below, but never invent its position.
            fully_joined=all((f['generation_id'],f['trade_id'])in order
                and f['wal_ref']is not None and f['clear_ref']is not None for f in fragments)
            if fully_joined and lifecycle['technical_chain_verified']:
                fragments.sort(key=lambda f:order[(f['generation_id'],f['trade_id'])])
                body=build_original_spot_model_cost_evidence(scope=expected_scope,entry_id=entry_id,symbol=symbol,
                    entry_result=entry['native_result'],fragments=fragments,
                    source_refs=[_ref(r)for r in (*lifecycle['observations'],*lifecycle['finance'])])
        else:reasons.append('original_model_SQL_effects_missing')
    if time.monotonic()>=deadline:raise TimeoutError('original modeled-cost reader deadline')
    if body is not None:reasons.extend(body['unavailable_reasons'])
    return dict(kind='original_spot_modeled_cost_read_v1',state='RECORDED'if not reasons else'UNREADY',
        scope=dict(expected_scope),entry_id=entry_id,symbol=symbol,lifecycle=lifecycle,modeled_cost_evidence=body,
        original_fragment_projections=fragments,
        unready_fragment_projections=[f for f in fragments if f['wal_ref']is None or f['clear_ref']is None
            or (f['generation_id'],f['trade_id'])in unverified_subjects],
        unready_fragment_order_claimed=False,
        unavailable_reason_codes=sorted(set(reasons)),policy_unavailable_reason_codes=[
            'native_spot_raw6_market_windows_unqualified'if expected_scope['bot']=='SPOT'else'native_trend_raw3_market_windows_unqualified',
            'original_model_training_reader_consumer_profile_unregistered'],
        available_by_ms=lifecycle['available_by_ms'],available_at_cutoff=lifecycle['available_at_cutoff'],
        historical_original_ack_reconstructed=False,private_RPC_calls=0,cost_policy_id=SIM_COST_POLICY,
        denominator_basis=SIM_DENOMINATOR,label_unit=SIM_LABEL_UNIT,label_qualified=False,
        paid_fee_knownness_verified=False,account_truth_verified=False,source_authority_verified=False,
        cash_label_qualified=False,native_training_qualified=False,serving_authorized=False,full_goal_complete=False)
