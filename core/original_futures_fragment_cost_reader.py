"""Brain-only draft: original FUTURES scalar-cost receipt/lifecycle join.

No DB connections, transactions or capabilities are created here. Caller-owned
readonly snapshots and genuine original process references remain mandatory.
A booked zero funding scalar never becomes private payment knownness.
"""
import math
from trading.original_persistence_receipts import canonical,digest
from core.original_futures_receipt_reader import (
    read_original_futures_lifecycle,read_original_futures_receipt,_unique,
)
from trading.native_finance_journal import TRADE_COLUMNS


def _eq(left,right):
    if canonical(left)!=canonical(right):raise ValueError('FUTURES cost source identity differs')


def _numeric(left,right):
    if type(left) not in (int,float) or type(right) not in (int,float):
        raise ValueError('FUTURES cost finite native scalar required')
    try:valid=math.isfinite(left) and math.isfinite(right)
    except OverflowError:valid=False
    if not valid or left!=right:raise ValueError('FUTURES cost scalar differs from original SQL')


def _availability_rank(bound, record_id):
    return (bound is None, bound or 0, record_id)


def _cost_receipt_rank(receipt):
    return (not receipt['original_first_ack_verified'],
            *_availability_rank(receipt['available_by_ms'], receipt['record']['record_id']))


def read_original_futures_fragment_costs(connection,*,cost_receipts,observation_receipts,
        finance_receipts,owner_receipt=None,finance_connection,journal_capability,
        owner_journal_capability,expected_scope,entry_id,symbol,direction,cutoff_ms=None,deadline):
    # Bind exactly the two public readers actually consumed below. Current
    # imported aliases cannot substitute prepared dictionaries for native reads.
    from trading.native_training_qualification import _origin
    reader_specs={
        'lifecycle':('read_original_futures_lifecycle','read_original_futures_lifecycle'),
        'receipt':('read_original_futures_receipt','read_original_futures_receipt'),
    }
    readers={};reader_profiles={};compiled={}
    for key,(alias,qualname) in reader_specs.items():
        native,binding=_origin('core.original_futures_receipt_reader',qualname,compiled=compiled)
        if globals().get(alias) is not native:
            raise ValueError('original FUTURES cost reader import alias changed before native read')
        readers[key]=native;reader_profiles[key]=binding.sha256
    # No supplied lifecycle dictionary or caller-provided verification boolean.
    lifecycle=readers['lifecycle'](connection,observation_receipts=observation_receipts,
        finance_receipts=finance_receipts,owner_receipt=owner_receipt,finance_connection=finance_connection,
        journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
        expected_scope=expected_scope,entry_id=entry_id,symbol=symbol,direction=direction,
        cutoff_ms=cutoff_ms,deadline=deadline)
    missing=list(lifecycle['missing']);by_frame={};cost_by_observation={}
    for reference in _unique(cost_receipts):
        if read_original_futures_receipt is not readers['receipt']:
            raise ValueError('original FUTURES receipt alias changed at native call boundary')
        result=readers['receipt'](connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:missing.append('fragment_cost_receipt_missing');continue
        record=result['record'];source=record['observation']
        if record['kind']!='original_futures_fragment_cost_receipt_v1':
            raise ValueError('closed original fragment cost receipt required')
        _eq(record['scope'],expected_scope)
        for key,expected in (('entry_id',entry_id),('symbol',symbol),('direction',direction)):_eq(source[key],expected)
        # Re-publication can add a receipt without changing when the source
        # first became available. Validate every variant before selecting one.
        oid=source['observation_id']
        previous=cost_by_observation.get(oid)
        if previous is not None:
            if canonical(previous['record']['observation'])!=canonical(source):
                raise ValueError('conflicting original fragment cost observation')
        else:
            frame=source['request_frame_id']
            if frame in by_frame:raise ValueError('multiple original source calculations for one SQL request')
            by_frame[frame]=source
        if previous is None or _cost_receipt_rank(result)<_cost_receipt_rank(previous):
            cost_by_observation[oid]=result
    cost_results=cost_by_observation.values()
    linked=[];used=set();subjects=set()
    for result in lifecycle['finance']:
        observation=result['record']['observation'];data=observation['commit_result']['data']
        subject=(data['generation_id'],data['trade_id'])
        if subject in subjects:raise ValueError('lifecycle returned duplicate actual accounting subject')
        subjects.add(subject)
        source=by_frame.get(observation['request_frame_id'])
        if source is None:
            missing.append('original_fragment_cost_source_for_exact_sql_request');continue
        used.add(source['observation_id'])
        _eq(source['invocation_id'],result['record']['invocation_id'])
        _eq(source['context_request_sha256'],result['record']['request_sha256'])
        ack=observation['commit_result']['commit_ack_observation']
        if ack is None:missing.append('original_commit_return_for_fragment_cost_order')
        elif source['observed_interval']['monotonic_after_ns']>ack['monotonic_before_ns']:
            raise ValueError('fragment source observation occurred after original COMMIT begin')
        _eq(source['actual_params_sha256'],digest(observation['actual_params']))
        reg=observation['generation_registration']
        for key in ('generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity'):
            _eq(source['generation_registration'][key],reg[key])
        sql=dict(zip(TRADE_COLUMNS,observation['actual_params']))
        fragment=source['fragment']
        _eq(source['fragment_role'],'partial' if sql['is_partial']==1 else 'terminal')
        _eq(fragment['exchange_order_id'],sql['exchange_order_id'])
        _eq(fragment['sql_buy_time'],sql['buy_time']);_eq(fragment['sql_sell_time'],sql['sell_time'])
        _eq(fragment['sql_funding_evidence_sha256'],digest(sql['funding_evidence_json']))
        for name,key in (('entry_price','buy_price'),('exit_price','sell_price'),('leverage','leverage'),
                ('allocated_margin_usdt','invested_usdt'),('fees_scalar_usdt','fees_usdt'),
                ('funding_scalar_usdt','funding_paid'),('net_profit_usdt','profit_usdt')):
            _numeric(fragment[name],sql[key])
        _numeric(fragment['fees_scalar_usdt'],fragment['entry_fee_allocation_usdt']+fragment['exit_fee_scalar_usdt'])
        expected_net=(round(fragment['gross_pnl_usdt']-fragment['entry_fee_allocation_usdt']
            -fragment['exit_fee_scalar_usdt']-fragment['funding_scalar_usdt'],2)
            if source['fragment_role']=='partial' else
            round(fragment['gross_pnl_usdt']-fragment['fees_scalar_usdt']-fragment['funding_scalar_usdt'],2))
        _numeric(fragment['net_profit_usdt'],expected_net)
        # Same actual Entry basis as the complete lifecycle, not remaining state
        # falsely labelled as initial fill. Lifecycle owns all WAL/clear/removal joins.
        entries=[r['record']['observation'] for r in lifecycle['observations']
            if r['record']['kind']=='original_futures_entry_receipt_v1']
        if len(entries)!=1:missing.append('one_original_filled_entry_for_cost_basis')
        else:
            entry=entries[0]['native_result']
            for key,expected in (('original_contracts',entry['contracts']),('contract_size',entry['contract_size']),
                    ('entry_price',entry['fill_price']),('leverage',entry['leverage'])):_numeric(fragment[key],expected)
        linked.append(dict(generation_id=subject[0],trade_id=subject[1],request_frame_id=source['request_frame_id'],
            observation_id=source['observation_id'],fragment_role=source['fragment_role'],**fragment))
    if set(cost_by_observation)-used:missing.append('preinsert_cost_observation_without_matching_original_commit')
    if not all(row['original_first_ack_verified'] for row in cost_results):missing.append('original_cost_and_receipt_first_ack')
    if len(linked)!=lifecycle['unique_accounting_subjects']:missing.append('complete_unique_fragment_cost_coverage')
    # Missing source fragments leave a partial audit, not a complete quantity sum.
    # Full coverage must still satisfy the original quantity/margin equations.
    if (linked and len(linked)==lifecycle['unique_accounting_subjects']
            and lifecycle['quantity_conservation_verified'] and lifecycle['margin_conservation_verified']):
        qty=math.fsum(row['contracts'] for row in linked)
        margin=math.fsum(row['allocated_margin_usdt'] for row in linked)
        # Source units are contracts and allocated margin, never notional as margin.
        initial=lifecycle['entry_contracts']
        if not math.isclose(qty,initial,rel_tol=1e-12,abs_tol=0.0):raise ValueError('fragment costs contract conservation differs')
        filled=[r['record']['observation']['native_result'] for r in lifecycle['observations']
            if r['record']['kind']=='original_futures_entry_receipt_v1']
        if len(filled)!=1 or not math.isclose(margin,filled[0]['margin_usdt'],rel_tol=1e-12,abs_tol=0.0):
            raise ValueError('fragment costs margin conservation differs')
    # Fresh POST resolution, never the PRE compiled map. Keep both complete
    # source manifests and exact defining/current alias identities unchanged.
    compiled={}
    for key,(alias,qualname) in reader_specs.items():
        native,binding=_origin('core.original_futures_receipt_reader',qualname,compiled=compiled)
        if (native is not readers[key] or globals().get(alias) is not readers[key]
                or binding.sha256!=reader_profiles[key]):
            raise ValueError('original FUTURES cost reader source/import alias changed after native reads')
    missing=sorted(set(missing));technical=lifecycle['technical_chain_verified'] and bool(linked) and not missing
    bounds=[lifecycle['available_by_ms'],*[row['available_by_ms'] for row in cost_results]]
    available=max(bounds) if technical and all(value is not None for value in bounds) else None
    return dict(state='RECORDED' if technical else 'UNREADY',technical_scalar_cost_join_verified=technical,
        scope=dict(expected_scope),entry_id=entry_id,symbol=symbol,direction=direction,missing=missing,
        lifecycle=lifecycle,fragment_costs=linked,unique_accounting_subjects=len(subjects),
        net_booked_profit_usdt=math.fsum(row['net_profit_usdt'] for row in linked),
        fees_booked_scalar_usdt=math.fsum(row['fees_scalar_usdt'] for row in linked),
        funding_booked_scalar_usdt=math.fsum(row['funding_scalar_usdt'] for row in linked),
        cost_policy='original_futures_booked_scalar_cost_v1',
        profit_policy='sum_original_net_sql_profit_once_no_second_cost_subtraction',
        available_by_ms=available,available_at_cutoff=available is not None and (cutoff_ms is None or available<=cutoff_ms),
        private_fee_knownness='unknown',private_funding_knownness='unknown',
        source_authority_verified=False,account_truth_verified=False,paid_fee_knownness_verified=False,
        cash_label_qualified=False,raw_training_qualified=False,serving_authorized=False,full_goal_complete=False)




def read_original_futures_private_cost_evidence(connection,*,private_receipts,cost_receipts,
        observation_receipts,finance_receipts,owner_receipt=None,finance_connection,journal_capability,
        owner_journal_capability,expected_scope,entry_id,symbol,direction,cutoff_ms,deadline,
        entry_private_receipts=None):
    """Caller-owned RO snapshots, real existing readers, no network or fitting.

    Entry receipts optionally add observed commissions in their original currencies.
    Exit amounts require the linked source, commit and private receipt at cutoff.
    The funding inventory describes rows visible in those receipts. Account
    identity, settlement finality and campaign funding allocation remain unknown.
    """
    import time
    from trading.native_training_qualification import _origin
    specs={
        'booked':(__name__,'read_original_futures_fragment_costs'),
        'receipt':('core.original_futures_receipt_reader','read_original_futures_receipt'),
        'unique':('core.original_futures_receipt_reader','_unique'),
        'clock':('trading.original_feature_observation','_sample'),
        'clock_upper':('core.native_finance_receipt_reader','_clock_upper'),
        'income_row':('trading.spot_cash_native_collect','_futures_private_income_row'),
    }
    if entry_private_receipts is not None:
        specs['entry_commission']=(__name__,'read_original_futures_entry_commission_evidence')
        specs['numeric']=(__name__,'_numeric')
    roles={};profiles={};compiled={}
    for key,role in specs.items():
        function,binding=_origin(*role,compiled=compiled);roles[key]=function;profiles[key]=binding.sha256
    if (globals().get('read_original_futures_receipt')is not roles['receipt']
            or globals().get('_unique')is not roles['unique']):raise ValueError('actual private-cost reader aliases changed')
    if type(cutoff_ms)is not int or not 0<cutoff_ms<2**63:raise ValueError('explicit research cutoff required')
    if type(deadline)not in(int,float)or not math.isfinite(deadline)or not time.monotonic()<deadline:
        raise TimeoutError('finite future private reader deadline required')
    first=time.monotonic_ns();before=roles['clock']()[0]
    booked=roles['booked'](connection,cost_receipts=cost_receipts,observation_receipts=observation_receipts,
        finance_receipts=finance_receipts,owner_receipt=owner_receipt,finance_connection=finance_connection,
        journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
        expected_scope=expected_scope,entry_id=entry_id,symbol=symbol,direction=direction,
        cutoff_ms=cutoff_ms,deadline=deadline)
    sources={}
    for reference in roles['unique'](cost_receipts):
        value=roles['receipt'](connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if value is None:continue
        source=value['record']['observation']
        if value['record']['kind']!='original_futures_fragment_cost_receipt_v1':raise ValueError('closed original bookkeeping source required')
        key=source['observation_id']
        previous = sources.get(key)
        if previous is not None and canonical(previous['record']['observation'])!=canonical(source):
            raise ValueError('conflicting original private source reference')
        if previous is None or _cost_receipt_rank(value) < _cost_receipt_rank(previous):
            sources[key] = value
    native_by_frame={}
    for value in booked['lifecycle']['finance']:
        observation=value['record']['observation'];key=observation['request_frame_id']
        if key in native_by_frame:raise ValueError('ambiguous original SQL/COMMIT request')
        native_by_frame[key]=value
    reads = {}
    funding_by_id = {}
    funding_visible = funding_conflict = False
    raw_ids=[];seen={};missing=[];bounds=[booked['available_by_ms']]
    for reference in roles['unique'](private_receipts):
        if time.monotonic()>=deadline:raise TimeoutError('native private receipt lookup deadline')
        value=roles['receipt'](connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if value is None:missing.append('private_read_receipt_missing');continue
        if value['record']['kind']!='original_futures_private_cost_read_receipt_v1':raise ValueError('closed private-cost read receipt required')
        facts=value['record']['observation']
        if facts['schema_version']!=1:raise ValueError('closed actual Exit private-read variant required')
        raw_ids.append(reference.record_id)
        for key,expected in(('scope',expected_scope),('entry_id',entry_id),('symbol',symbol),('direction',direction)):
            if canonical(facts[key])!=canonical(expected):raise ValueError('native private read leaves original campaign')
        key=facts['observation_id'];encoded=canonical(facts)
        if seen.setdefault(key, encoded) != encoded:
            raise ValueError('private observation ID conflicts')
        source=sources.get(facts['source_original_ref']['observation_id'])
        original=native_by_frame.get(facts['finance_original_ref']['request_frame_id'])
        if source is None or original is None:
            missing.append('original_source_or_SQL_commit_receipt_missing');continue
        source_facts=source['record']['observation'];observation=original['record']['observation']
        if facts['source_original_ref']['sha256']!=digest(source_facts):raise ValueError('original source payload differs')
        bind=facts['finance_original_ref'];data=observation['commit_result']['data']
        if (bind['actual_params_sha256']!=digest(observation['actual_params'])
                or bind['commit_observation_sha256']!=digest(observation)
                or bind['generation_id']!=data['generation_id']or bind['trade_id']!=data['trade_id']
                or source_facts['request_frame_id']!=bind['request_frame_id']):
            raise ValueError('native private read/SQL37 subject differs')
        ack=observation['commit_result']['commit_ack_observation']
        ordered=ack is not None and facts['observed_interval']['monotonic_before_ns']>=ack['monotonic_after_ns']
        read_missing = []
        if not ordered:
            read_missing.append('original_COMMIT_to_private_read_order_unconfirmed')
        read=facts['native_read']
        reconciled=(read['state']=='observed' and read['parsed_data'] is not None
            and read['parsed_data']['data_status']=='internally_reconciled')
        if not reconciled:
            read_missing.append('private_order_read_incomplete')
        subject_receipts=(value,source,original)
        subject_bounds=[item['available_by_ms'] for item in subject_receipts]
        subject_available=max(subject_bounds) if all(bound is not None for bound in subject_bounds) else None
        if not all(item.get('receipt_delivery_verified') and item['witness'] is not None for item in subject_receipts):
            read_missing.append('original_fact_witness_delivery_unconfirmed')
        available = not read_missing and subject_available is not None and subject_available <= cutoff_ms
        target = read['source_binding']['original_target']
        account_rows = read['signed_funding_account_rows']
        if available and account_rows is not None:
            funding_visible = True
            for payment in account_rows:
                if time.monotonic() >= deadline:
                    raise TimeoutError('native funding inventory deadline')
                transaction_id, event_ms = roles['income_row'](payment, target['native_symbol'])
                encoded_payment = canonical(payment)
                previous = funding_by_id.get(transaction_id)
                if previous is not None and previous[0] != encoded_payment:
                    funding_conflict = True
                elif previous is None or subject_available < previous[1]:
                    funding_by_id[transaction_id] = (encoded_payment, subject_available, event_ms, payment)
        row = dict(private_observation_id=key,private_receipt_id=reference.record_id,
            generation_id=bind['generation_id'],trade_id=bind['trade_id'],request_frame_id=bind['request_frame_id'],
            source_observation_id=source_facts['observation_id'],original_order_id=target['order_id'],
            order_bound_fills=None if read['parsed_data']is None else read['parsed_data']['order_bound_fills'],
            signed_funding_account_rows=account_rows,
            available_by_ms=subject_available,
            available_at_cutoff=available,
            native_private_read_state=read['state'],private_fee_finality='unknown',funding_entry_allocation='unknown')
        rank = (not available, *_availability_rank(subject_available, reference.record_id))
        if key not in reads or rank < reads[key][0]:
            reads[key] = (rank, row, read_missing)
    rows = []
    for _rank, row, read_missing in reads.values():
        rows.append(row)
        bounds.append(row['available_by_ms'])
        missing.extend(read_missing)
    funding_inventory = None
    if funding_conflict:
        missing.append('native_funding_account_identity_conflict')
    elif funding_visible:
        funding_inventory = [dict(account_row=payment, available_by_ms=bound)
            for _key, (_encoded, bound, _event, payment) in sorted(
                funding_by_id.items(), key=lambda item: (item[1][2], int(item[0])))]
    if not rows:missing.append('native_private_receipt_join_empty')
    required_subjects={(row['generation_id'],row['trade_id'])for row in booked['fragment_costs']}
    observed_subjects={(row['generation_id'],row['trade_id'])for row in rows}
    if observed_subjects!=required_subjects:missing.append('private_rows_for_all_original_exit_subjects_incomplete')
    entry_evidence=None
    entry_status='unknown_missing_native_entry_source_origin'
    if entry_private_receipts is not None:
        entry_join=roles['entry_commission'](connection,private_receipts=entry_private_receipts,
            observation_receipts=observation_receipts,owner_receipt=owner_receipt,
            finance_connection=finance_connection,journal_capability=journal_capability,
            owner_journal_capability=owner_journal_capability,expected_scope=expected_scope,
            entry_id=entry_id,symbol=symbol,direction=direction,cutoff_ms=cutoff_ms,deadline=deadline)
        bounds.append(entry_join['available_by_ms'])
        missing.extend(entry_join['missing'])
        entry_status='unready_native_entry_receipts'
        if entry_join['state']=='RECORDED' and entry_join['available_at_cutoff']:
            booked_contracts=booked['lifecycle']['entry_contracts']
            if booked_contracts is not None:
                roles['numeric'](entry_join['entry_contracts'],booked_contracts)
            entry_orders={leg['order_id'] for leg in entry_join['native_entry_leg_reads']}
            exit_orders={row['original_order_id'] for row in rows}
            entry_fills={(fill['native_symbol'],fill['trade_id']) for fill in entry_join['original_signed_commissions']}
            exit_fills={(fill['symbol'],str(fill['id'])) for row in rows for fill in (row['order_bound_fills'] or ())}
            if entry_orders & exit_orders or entry_fills & exit_fills:
                raise ValueError('original FUTURES entry and exit private fill subjects overlap')
            entry_evidence=entry_join
            entry_status='observed_native_entry_commissions'
    historical=max(bounds)if bounds and all(value is not None for value in bounds)else None
    if historical is None or historical>cutoff_ms:missing.append('complete_historical_availability_unknown_or_future')
    after=roles['clock']()[0];last=time.monotonic_ns();current=roles['clock_upper'](after,last)
    post={}
    for key,role in specs.items():
        function,binding=_origin(*role,compiled=post)
        if function is not roles[key]or binding.sha256!=profiles[key]:raise ValueError('actual private reader role changed')
    if globals().get('read_original_futures_receipt')is not roles['receipt']or globals().get('_unique')is not roles['unique']:
        raise ValueError('actual private-cost reader aliases changed after native reads')
    if time.monotonic()>=deadline:raise TimeoutError('native private reader finalization deadline')
    for row in rows:
        if not row['available_at_cutoff']:
            row['order_bound_fills']=None
            row['signed_funding_account_rows']=None
    return dict(kind='original_futures_private_cost_receipt_join_v1',state='RECORDED'if rows and not missing else'UNREADY',
        scope=dict(expected_scope),entry_id=entry_id,symbol=symbol,direction=direction,
        raw_private_receipt_ids=raw_ids,unique_native_private_reads=rows,
        unique_accounting_subjects=len(observed_subjects),private_monetary_values_summed=False,missing=sorted(set(missing)),
        original_booked_scalar_costs=booked if booked['available_at_cutoff'] else None,available_by_ms=historical,
        available_at_cutoff=historical is not None and historical<=cutoff_ms,
        current_read_observation=dict(monotonic_before_ns=first,monotonic_after_ns=last,clock_before=before,clock_after=after),
        current_read_available_by_ms=current if rows else None,
        historical_original_ACK_reconstructed=False,
        entry_commission_evidence=entry_evidence,entry_commission_status=entry_status,
        funding_account_inventory=funding_inventory,
        private_campaign_costs_complete=False,settlement_finality='unknown',funding_entry_allocation='unknown',
        funding_paid_for_entry=None,campaign_private_net_cost=None,
        source_authority_verified=False,account_truth_verified=False,paid_fee_knownness_verified=False,
        funding_knownness_verified=False,cash_label_qualified=False,raw_training_qualified=False,
        native_training_qualified=False,serving_authorized=False,full_goal_complete=False)



def read_original_futures_entry_commission_evidence(connection,*,private_receipts,observation_receipts,
        owner_receipt,finance_connection,journal_capability,owner_journal_capability,
        expected_scope,entry_id,symbol,direction,cutoff_ms,deadline):
    """Immediate original Entry join; no terminal lifecycle or Exit SQL37 gate."""
    import time
    from trading.native_training_qualification import _origin
    from trading.native_finance_receipt_contract import _scope,_text
    _scope(expected_scope);_text(entry_id,64);_text(symbol,64)
    if (expected_scope['bot']!='FUTURES'or expected_scope['mode']!='LIVE'
            or expected_scope['venue']!='binanceusdm'or expected_scope['market_type']!='swap'
            or direction not in('LONG','SHORT')or '/'in symbol):raise ValueError('one original live UM Entry subject required')
    if type(cutoff_ms)is not int or not 0<cutoff_ms<2**63:raise ValueError('explicit Entry research cutoff required')
    if type(deadline)not in(int,float)or not math.isfinite(deadline)or not time.monotonic()<deadline:
        raise TimeoutError('finite future original Entry read deadline required')
    specs={
        'receipt':('core.original_futures_receipt_reader','read_original_futures_receipt'),
        'unique':('core.original_futures_receipt_reader','_unique'),
        'reference':('core.original_futures_receipt_reader','_reference'),
        'equal':(__name__,'_eq'),
        'numeric':(__name__,'_numeric'),
        'canonical':('trading.original_persistence_receipts','canonical'),
        'digest':('trading.original_persistence_receipts','digest'),
        'owner':('core.native_owner_write_receipt_reader','read_native_owner_write_receipt'),
        'clock':('trading.original_feature_observation','_sample'),
        'upper':('core.native_finance_receipt_reader','_clock_upper'),
    }
    roles={};profiles={};compiled={}
    for key,role in specs.items():
        native,binding=_origin(*role,compiled=compiled);roles[key]=native;profiles[key]=binding.sha256
    if globals().get('read_original_futures_receipt')is not roles['receipt']or globals().get('_unique')is not roles['unique']:
        raise ValueError('actual Entry receipt reader alias changed')
    for key,alias in(('equal','_eq'),('numeric','_numeric'),('canonical','canonical'),('digest','digest')):
        if globals().get(alias)is not roles[key]:raise ValueError('actual Entry data helper alias changed')
    equal=roles['equal'];numeric=roles['numeric'];canonical=roles['canonical'];digest=roles['digest']
    first=time.monotonic_ns();before=roles['clock']()[0];missing=[];bounds=[];originals={};raw_ids=[]
    for reference in roles['unique'](observation_receipts):
        value=roles['receipt'](connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if value is None:missing.append('Entry_original_receipt_missing');continue
        record=value['record'];facts=record['observation']
        if facts['kind']not in('original_futures_entry_observation_v1','original_futures_promotion_observation_v1',
                'original_futures_state_write_observation_v1'):continue
        if facts['kind']=='original_futures_state_write_observation_v1'and facts['stage']!='entry_promotion':continue
        for key,expected in(('scope',expected_scope),('entry_id',entry_id),('direction',direction)):equal(facts[key],expected)
        equal(facts['symbol'],symbol if facts['kind']=='original_futures_state_write_observation_v1'else symbol+'/USDT:USDT')
        key=facts['observation_id']
        if key in originals and canonical(originals[key]['record']['observation'])!=canonical(facts):
            raise ValueError('original Entry observation identity conflicts')
        originals.setdefault(key,value)
    owner=None
    if owner_receipt is not None:
        reference=roles['reference'](owner_receipt)
        owner=roles['owner'](connection,reference.record_id,finance_connection=finance_connection,
            journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
            expected_context=reference.context,owner_observation=reference.observation,delivery=reference.delivery,
            cutoff_ms=cutoff_ms,deadline=deadline)
    if owner is None:missing.append('Entry_original_owner_receipt_missing')
    else:
        owner_facts=owner['record']['observation']
        equal(owner['record']['scope'],expected_scope)
        for key,expected in(('entry_id',entry_id),('symbol',symbol),('direction',direction)):
            equal(owner_facts['native_scope'][key],expected)
        if not owner['original_first_ack_verified']:missing.append('Entry_owner_FirstACK_unconfirmed')
        bounds.append(owner['available_by_ms'])
    rows=[];observations={};orders={};fills={};entry_source=None;leg_count=None;total=None
    for reference in roles['unique'](private_receipts):
        if time.monotonic()>=deadline:raise TimeoutError('original Entry private receipt deadline')
        value=roles['receipt'](connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if value is None:missing.append('Entry_private_receipt_missing');continue
        record=value['record'];facts=record['observation'];raw_ids.append(reference.record_id)
        if record['kind']!='original_futures_private_cost_read_receipt_v1'or facts['schema_version']!=2:
            raise ValueError('closed actual Entry private-read variant required')
        for key,expected in(('scope',expected_scope),('entry_id',entry_id),('symbol',symbol),('direction',direction)):
            equal(facts[key],expected)
        oid=facts['observation_id'];encoded=canonical(facts)
        if oid in observations:
            if observations[oid]!=encoded:raise ValueError('Entry private observation identity conflicts')
            continue
        observations[oid]=encoded;read=facts['native_read'];source=read['source_binding'];refs=source['entry_original_refs']
        linked={};complete=True
        for role in('entry','promotion','state'):
            original=originals.get(refs[role]['observation_id'])
            if original is None:missing.append('Entry_'+role+'_source_receipt_missing');complete=False;continue
            actual=original['record']['observation'];equal(digest(actual),refs[role]['sha256']);equal(actual['kind'],refs[role]['kind'])
            linked[role]=actual;bounds.append(original['available_by_ms'])
            if not original['original_first_ack_verified']:missing.append('Entry_'+role+'_FactWitnessDelivery_unconfirmed')
        if owner is None:complete=False
        else:
            own=owner['record']['observation'];equal(refs['owner']['sha256'],digest(own))
            equal(refs['owner']['request_frame_id'],own['request_frame_id'])
            equal(source['generation_registration'],{key:own['generation_registration'][key]for key in
                ('generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity')})
        if not complete:continue
        entry=linked['entry'];promotion=linked['promotion'];state=linked['state']
        equal(promotion['entry_observation_id'],entry['observation_id']);equal(promotion['entry_observation_sha256'],digest(entry))
        equal(promotion['state_event_ref']['id'],state['observation_id']);equal(promotion['state_event_ref']['sha256'],digest(state))
        if (entry['native_result']['entry_verified']is not True or entry['native_result']['margin_from_fill']is not True
                or state['state']!='RECORDED'or state['stage']!='entry_promotion'
                or state['call_kwargs'].get('finalize_entry')is not True or state['original_caller_verified']is not True):
            missing.append('Entry_actual_fill_promotion_StateACK_unconfirmed')
        if (promotion['observed_interval']['monotonic_after_ns']!=source['original_entry_promotion_after_ns']
                or source['original_entry_promotion_after_ns']>read['observed_interval']['monotonic_before_ns']
                or owner['record']['observation']['commit_ack_observation']['monotonic_after_ns']>
                    entry['observed_interval']['monotonic_before_ns']):
            missing.append('Entry_actual_FirstACK_promotion_private_order_unconfirmed')
        if entry_source is None:entry_source=refs;leg_count=source['leg_count'];total=source['entry_total_contracts']
        else:
            equal(refs,entry_source);equal(source['leg_count'],leg_count);equal(source['entry_total_contracts'],total)
        numeric(total,entry['native_result']['contracts'])
        bounds.append(value['available_by_ms'])
        if not value['original_first_ack_verified']:missing.append('Entry_private_FactWitnessDelivery_unconfirmed')
        if read['state']!='observed'or read['parsed_data']is None or read['parsed_data']['data_status']!='internally_reconciled':
            missing.append('Entry_native_order_fills_unready')
        order_id=source['original_target']['order_id'];index=source['leg_index']
        if order_id in orders:
            prior=orders[order_id]
            if prior['leg_index']!=index or prior['contracts']!=source['contracts']:
                raise ValueError('Entry repeated order changes leg subject')
            for field in('order_before','order_after','parsed_data'):
                if canonical(prior['read'][field])!=canonical(read[field]):raise ValueError('Entry repeated order native data conflicts')
            continue
        row=dict(leg_index=index,order_id=order_id,contracts=source['contracts'],read=read,
            private_observation_id=oid,receipt_id=reference.record_id)
        orders[order_id]=row;rows.append(row)
        for trade in (()if read['parsed_data']is None else read['parsed_data']['order_bound_fills']):
            key=(trade['symbol'],str(trade['id']))
            if key in fills:
                if canonical(fills[key])!=canonical(trade):raise ValueError('Entry trade identity conflicts across original orders')
                continue
            fills[key]=trade
    if not rows:missing.append('Entry_private_join_empty')
    if (leg_count is None or len(rows)!=leg_count or {row['leg_index']for row in rows}!=set(range(leg_count))
            or sum(row['contracts']for row in rows)!=total):missing.append('Entry_complete_native_leg_quantity_unavailable')
    # Original signed decimal strings remain associated with actual currencies.
    # No conversion, fee finality, funding allocation or monetary aggregation.
    commissions=[dict(native_symbol=trade['symbol'],trade_id=str(trade['id']),order_id=str(trade['orderId']),
        commission=trade['commission'],commission_asset=trade['commissionAsset'])for trade in fills.values()]
    complete_legs=(leg_count is not None and len(rows)==leg_count
        and {row['leg_index']for row in rows}==set(range(leg_count))and sum(row['contracts']for row in rows)==total)
    historical=max(bounds)if complete_legs and bounds and all(value is not None for value in bounds)else None
    if historical is None or historical>cutoff_ms:missing.append('Entry_historical_availability_unknown_or_future')
    after=roles['clock']()[0];last=time.monotonic_ns();current=roles['upper'](after,last)
    post={}
    for key,role in specs.items():
        native,binding=_origin(*role,compiled=post)
        if native is not roles[key]or binding.sha256!=profiles[key]:raise ValueError('actual Entry reader source changed')
    if globals().get('read_original_futures_receipt')is not roles['receipt']or globals().get('_unique')is not roles['unique']:
        raise ValueError('actual Entry reader aliases changed after read')
    for key,alias in(('equal','_eq'),('numeric','_numeric'),('canonical','canonical'),('digest','digest')):
        if globals().get(alias)is not roles[key]:raise ValueError('actual Entry data helper alias changed after read')
    if time.monotonic()>=deadline:raise TimeoutError('original Entry reader finalization deadline')
    visible=bool(rows) and not missing
    return dict(kind='original_futures_entry_commission_receipt_join_v1',state='RECORDED'if visible else'UNREADY',
        scope=dict(expected_scope),entry_id=entry_id,symbol=symbol,direction=direction,missing=sorted(set(missing)),
        raw_private_receipt_ids=raw_ids,unique_original_orders=len(orders)if visible else 0,
        unique_native_trades=len(fills)if visible else 0,
        native_entry_leg_reads=rows if visible else [],original_signed_commissions=commissions if visible else [],
        entry_contracts=total if visible else None,available_by_ms=historical,available_at_cutoff=visible,
        current_read_observation=dict(monotonic_before_ns=first,monotonic_after_ns=last,clock_before=before,clock_after=after),
        current_read_available_by_ms=current if rows else None,
        terminal_lifecycle_required=False,exit_SQL37_used=False,original_first_ACK_reconstructed=False,
        private_monetary_values_summed=False,settlement_finality='unknown',funding_entry_allocation='unknown',
        funding_paid_for_entry=None,campaign_private_net_cost=None,private_campaign_costs_complete=False,
        source_authority_verified=False,account_truth_verified=False,paid_fee_knownness_verified=False,
        cash_label_qualified=False,raw_training_qualified=False,native_training_qualified=False,
        serving_authorized=False,full_goal_complete=False)
