"""Join original FUTURES contracts and margin across native software ACKs."""
from dataclasses import dataclass
import math

from core.original_spot_receipt_reader import _read_original_observation_receipt, _close, _number
from core.native_finance_receipt_reader import _same, read_native_finance_receipt
from trading.original_futures_receipt_contract import OBSERVATION_SPECS
from trading.original_persistence_receipts import OperationContext, canonical, digest


@dataclass(frozen=True,slots=True)
class FuturesReceiptReference:
    record_id: str
    context: OperationContext
    observation: object = None
    delivery: object = None


def _reference(value):
    if type(value) is not FuturesReceiptReference or type(value.context) is not OperationContext:
        raise ValueError('explicit original FUTURES receipt reference required')
    if (type(value.record_id) is not str or len(value.record_id)!=32
            or any(c not in '0123456789abcdef' for c in value.record_id)):
        raise ValueError('canonical FUTURES receipt identity required')
    return value


def _unique(references):
    if type(references) is not tuple or len(references)>128:
        raise ValueError('bounded immutable FUTURES receipt roster required')
    found={}
    for value in references:
        reference=_reference(value)
        previous=found.get(reference.record_id)
        if previous is not None and previous is not reference and previous!=reference:
            raise ValueError('conflicting duplicate FUTURES receipt reference')
        found[reference.record_id]=reference
    return tuple(found.values())


def read_original_futures_receipt(connection,reference,*,cutoff_ms=None,deadline):
    return _read_original_observation_receipt(connection,_reference(reference),
        cutoff_ms=cutoff_ms,deadline=deadline,specs=OBSERVATION_SPECS)


def _same_numeric(left,right):
    """Equal finite financial numbers, preserving Python's exact int/float comparison.

    TradeState normalizes leverage to float while the original caller can use
    an integer. Converting both sides to float would lose large-integer bits.
    """
    if type(left) not in (int,float) or type(right) not in (int,float):
        raise ValueError('finite exact FUTURES numeric operands required')
    try:
        finite=math.isfinite(left) and math.isfinite(right)
    except OverflowError:
        finite=False
    if not finite or left!=right:
        raise ValueError('FUTURES financial number differs from its source')


def read_original_futures_lifecycle(connection,*,observation_receipts,finance_receipts,
        owner_receipt=None,finance_connection,journal_capability,owner_journal_capability,
        expected_scope,entry_id,symbol,direction,cutoff_ms=None,deadline):
    """Read original ACKs; a later read cannot reconstruct their availability.

    All quantities are contracts. SQL invested_usdt is allocated margin. Public
    funding features do not qualify private funding-payment or cash labels.
    """
    from trading.native_finance_receipt_contract import _scope,_text
    _scope(expected_scope);_text(entry_id,64);_text(symbol,64)
    if (expected_scope['bot']!='FUTURES' or expected_scope['market_type']!='swap'
            or direction not in ('LONG','SHORT') or '/' in symbol):
        raise ValueError('one original FUTURES base-symbol/direction required')
    observations=[];financial=[];owner=None;missing=[]
    for reference in _unique(observation_receipts):
        result=read_original_futures_receipt(connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:
            missing.append('observation_receipt_missing');continue
        record=result['record'];subject=record['observation']
        if record['kind']=='original_futures_market_source_receipt_v1':
            _same(record['scope'],expected_scope)
            if subject['entry_id']is not None:
                _same(subject['entry_id'],entry_id);_same(subject['direction'],direction)
                _same(subject['symbol'],symbol+'/USDT:USDT')
            continue  # No market source or fragment is a financial/lifecycle ACK.
        if record['kind'] in ('original_futures_public_source_receipt_v1','original_futures_public_source_link_receipt_v1'):
            _same(record['scope'],expected_scope);_same(subject['symbol'],symbol+'/USDT:USDT')
            continue  # Public source DATA cannot become a cash/lifecycle ACK.
        _same(record['scope'],expected_scope);_same(subject['entry_id'],entry_id)
        _same(subject['direction'],direction)
        expected_symbol=symbol if record['kind']=='original_futures_state_receipt_v1' else symbol+'/USDT:USDT'
        _same(subject['symbol'],expected_symbol)
        if record['kind']=='original_futures_entry_admin_receipt_v1':
            continue  # A setter call/owner join is never a fill or financial lifecycle ACK.
        observations.append(result)
    for reference in _unique(finance_receipts):
        result=read_native_finance_receipt(connection,reference.record_id,
            finance_connection=finance_connection,journal_capability=journal_capability,
            expected_context=reference.context,commit_observation=reference.observation,
            delivery=reference.delivery,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:
            missing.append('finance_receipt_missing');continue
        _same(result['record']['scope'],expected_scope)
        subject=result['record']['observation']['native_scope']
        for key,expected in (('entry_id',entry_id),('symbol',symbol),('direction',direction)):
            _same(subject[key],expected)
        financial.append(result)
    if owner_receipt is not None:
        reference=_reference(owner_receipt)
        from core.native_owner_write_receipt_reader import read_native_owner_write_receipt
        owner=read_native_owner_write_receipt(connection,reference.record_id,
            finance_connection=finance_connection,journal_capability=journal_capability,
            owner_journal_capability=owner_journal_capability,expected_context=reference.context,
            owner_observation=reference.observation,delivery=reference.delivery,
            cutoff_ms=cutoff_ms,deadline=deadline)
        if owner is not None:
            _same(owner['record']['scope'],expected_scope)
            subject=owner['record']['observation']['native_scope']
            for key,expected in (('entry_id',entry_id),('symbol',symbol),('direction',direction)):
                _same(subject[key],expected)
    if expected_scope['mode']=='LIVE' and owner is None:
        missing.append('original_owner_write')
    return _join(observations,financial,owner,missing,expected_scope,entry_id,symbol,direction,cutoff_ms)


def _join(observations,financial,owner,missing,scope,entry_id,symbol,direction,cutoff_ms):
    from trading.native_finance_journal import TRADE_COLUMNS
    from trading.original_futures_state_capture import _trade_match,_terminal_match,_terminal_trade
    grouped={kind:[row for row in observations if row['record']['kind']==kind] for kind in OBSERVATION_SPECS}
    def single(role):
        rows=grouped['original_futures_'+role+'_receipt_v1']
        if len(rows)!=1:
            missing.append('one_original_'+role);return None
        return rows[0]['record']['observation']
    feature=single('feature');decision=single('decision');entry=single('entry');promotion=single('promotion')
    roles=[item for item in (feature,decision,entry,promotion) if item is not None]
    for subject in roles[1:]:
        for key in ('invocation_id','entry_invocation_id','context_request_sha256'):
            _same(subject[key],roles[0][key])
    headers=[row['record'] for row in observations if row['record']['kind']!='original_futures_state_receipt_v1']
    for record in headers[1:]:
        for key in ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
            _same(record[key],headers[0][key])
    if feature is not None:
        for subject in (decision,entry):
            if subject is not None:
                _same(subject['feature_observation_id'],feature['observation_id'])
                _same(subject['feature_observation_sha256'],digest(feature))
    if decision is not None and entry is not None:
        _same(entry['decision_observation_id'],decision['observation_id'])
        _same(entry['decision_observation_sha256'],digest(decision))
    if entry is not None and promotion is not None:
        _same(promotion['entry_observation_id'],entry['observation_id'])
        _same(promotion['entry_observation_sha256'],digest(entry))
        _same(promotion['native_result'],entry['native_result'])
    for before,after in zip(roles,roles[1:]):
        if before['observed_interval']['monotonic_after_ns']>after['observed_interval']['monotonic_before_ns']:
            missing.append('original_entry_observation_order')
    if decision is not None:
        if decision['exception_type'] is not None or decision['decision'] is None:
            missing.append('original_expectancy_decision')
        pin=decision['model_pin']
        if pin is None or pin.get('protocol_ready') is not True:
            missing.append('original_durable_model_pin')
    states=[row['record']['observation'] for row in grouped['original_futures_state_receipt_v1']]
    states.sort(key=lambda item:(item['monotonic_before_ns'],item['revision_before']))
    promotions=[event for event in states if event['stage']=='entry_promotion']
    removals=[event for event in states if event['stage']=='terminal_remove']
    if len(promotions)!=1:missing.append('actual_entry_state_write')
    if len(removals)!=1:missing.append('actual_terminal_state_removal')
    if promotion is not None and len(promotions)==1:
        event=promotions[0];reference=promotion['state_event_ref']
        for key,expected in (('kind',event['kind']),('id',event['observation_id']),
                ('sha256',digest(event)),('writer_id',event['writer_id']),('revision',event['revision_after'])):
            _same(reference[key],expected)
        record=next(row['record'] for row in grouped['original_futures_state_receipt_v1']
            if row['record']['observation']['observation_id']==event['observation_id'])
        if headers:
            for key in ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
                _same(record[key],headers[0][key])
    if len(promotions)==1:
        anchor=promotions[0];previous=anchor;basis=anchor['after']
        for event in states:
            if event is anchor:continue
            if event['writer_id']!=anchor['writer_id'] or event['revision_before']<previous['revision_after']:
                missing.append('original_state_writer_revision_continuity')
            if type(previous['after']) is dict and type(event['before']) is dict:
                for key in ('amount','invested_usdt','accounting_pending_partials','accounting_pending',
                        'accounting_pending_exchange_order_id','accounting_already_booked'):
                    if canonical(previous['after'].get(key))!=canonical(event['before'].get(key)):
                        missing.append('unobserved_financial_state_gap')
            for row in (event['before'],event['after']):
                if row is None:continue
                for key in ('entry_id','buy_time','buy','original_amount','entry_contract_size','leverage','position_type'):
                    if canonical(row.get(key))!=canonical(basis.get(key)):
                        missing.append('original_swap_entry_basis_continuity')
            previous=event
    subjects={}
    for result in financial:
        observed=result['record']['observation'];data=observed['commit_result']['data']
        key=(data['generation_id'],data['trade_id'])
        if key in subjects:
            _same(subjects[key]['record']['observation']['actual_params'],observed['actual_params'])
            continue
        subjects[key]=result
        params=dict(zip(TRADE_COLUMNS,observed['actual_params']))
        if params['is_futures']!=1 or params['position_type']!=direction:
            raise ValueError('FUTURES SQL direction or unit domain differs')
        if scope['mode']=='LIVE':
            checkpoint=observed['owner_checkpoint']
            if checkpoint is None or checkpoint['kind']!='native_futures_owner_checkpoint_v1':
                missing.append('matching_original_futures_owner_checkpoint')
            elif owner is not None:
                _same(checkpoint['owner_write_observation'],owner['record']['observation'])
            if checkpoint is not None and checkpoint['kind']=='native_futures_owner_checkpoint_v1' and len(promotions)==1:
                basis=promotions[0]['after'];pin=checkpoint['state_entry_pin']
                for key,state_key in (('entry_id','entry_id'),('buy_time','buy_time'),('buy_price','buy'),
                        ('original_amount','original_amount'),('entry_contract_size','entry_contract_size'),
                        ('leverage','leverage'),('margin_mode','margin_mode')):
                    _same(pin[key],basis[state_key])
                if entry is not None:
                    units=checkpoint['unit_basis'];result_basis=entry['native_result']
                    _same(units['contract_size'],result_basis['contract_size'])
                    _same(units['original_filled_margin_usdt'],result_basis['margin_usdt'])
    finals=[row for row in subjects.values()
        if dict(zip(TRADE_COLUMNS,row['record']['observation']['actual_params']))['is_partial']==0]
    if len(finals)!=1:missing.append('actual_terminal_sql')
    matched=set();partial_contracts=0.;partial_margin=0.;joins=[]
    for wal in states:
        if wal['stage'] not in ('partial_wal','recovery_wal','terminal_wal','recovery_terminal_wal'):continue
        partial=wal['stage'] in ('partial_wal','recovery_wal')
        pending=wal['updates'].get('accounting_pending_partials')
        trade=pending[-1] if partial and type(pending) is list and pending else _terminal_trade(wal)
        if type(trade) is not dict:
            missing.append('original_wal_payload');continue
        matches=[(key,row) for key,row in subjects.items() if (
            _trade_match(row['record']['observation'],trade,wal) if partial
            else _terminal_match(row['record']['observation'],wal))]
        if len(matches)!=1:
            missing.append('matching_sql_for_'+wal['stage']);continue
        key,row=matches[0]
        if key in matched:continue
        observed=row['record']['observation'];ack=observed['commit_result']['commit_ack_observation']
        if ack is None or ack['monotonic_after_ns']<wal['monotonic_after_ns']:
            missing.append('original_sql_ack_after_wal');continue
        matched.add(key)
        params=dict(zip(TRADE_COLUMNS,observed['actual_params']))
        if partial:
            clear=next((event for event in states if event['stage'] in ('partial_clear','recovery_clear')
                and event['writer_id']==wal['writer_id'] and event['revision_before']>=wal['revision_after']
                and event['monotonic_before_ns']>=ack['monotonic_after_ns']
                and canonical(event['updates'].get('accounting_pending_partials'))==canonical(pending[:-1])),None)
            if clear is None:missing.append('actual_partial_pending_clear')
            debit=_number(wal['before']['amount'])-_number(wal['after']['amount'])
            margin_debit=_number(wal['before']['invested_usdt'])-_number(wal['after']['invested_usdt'])
            if debit<=0 or margin_debit<=0:missing.append('actual_partial_contracts_margin_debit')
            else:
                partial_contracts+=debit;partial_margin+=margin_debit
                if not _close(margin_debit,_number(params['invested_usdt'])):
                    missing.append('partial_sql_margin_conservation')
            joins.append(dict(subject=list(key),wal=wal['observation_id'],
                clear=None if clear is None else clear['observation_id']))
        elif len(removals)==1:
            removal=removals[0]
            if (removal['writer_id']!=wal['writer_id'] or removal['revision_before']<wal['revision_after']
                    or removal['monotonic_before_ns']<ack['monotonic_after_ns']):
                missing.append('actual_terminal_removal_after_sql_ack')
            joins.append(dict(subject=list(key),wal=wal['observation_id'],removal=removal['observation_id']))
    if set(subjects)!=matched:missing.append('unmatched_native_accounting_subject')
    quantity_closed=False;margin_closed=False;initial=None;terminal=None
    if entry is not None and len(promotions)==1 and len(removals)==1:
        result=entry['native_result'];initial=_number(result['contracts']);terminal=_number(removals[0]['before']['amount'])
        if any(_number(result[key])<=0 for key in ('contracts','contract_size','fill_price','leverage','margin_usdt')):
            raise ValueError('positive final filled FUTURES unit basis required')
        promoted=promotions[0]['after']
        for state_key,result_key in (('amount','contracts'),('original_amount','contracts'),
                ('entry_contract_size','contract_size'),('leverage','leverage'),('buy','fill_price'),('invested_usdt','margin_usdt')):
            _same_numeric(promoted[state_key],result[result_key])
        if result['entry_verified'] is not True or result['margin_from_fill'] is not True:
            missing.append('actual_verified_filled_entry_basis')
        expected_margin=round(initial*_number(result['contract_size'])*_number(result['fill_price'])/_number(result['leverage']),6)
        if not _close(expected_margin,_number(result['margin_usdt'])):
            missing.append('original_filled_contracts_margin_policy')
        quantity_closed=(initial>0 and terminal>=0 and removals[0]['after'] is None
            and _close(math.fsum((partial_contracts,terminal)),initial))
        if not quantity_closed:missing.append('entry_to_terminal_contracts_conservation')
        total_margin=math.fsum(_number(dict(zip(TRADE_COLUMNS,row['record']['observation']['actual_params']))['invested_usdt'])
            for row in subjects.values())
        margin_closed=_close(total_margin,_number(result['margin_usdt']))
        terminal_margin=_number(removals[0]['before']['invested_usdt'])
        if not _close(math.fsum((partial_margin,terminal_margin)),_number(result['margin_usdt'])):
            margin_closed=False
        if not margin_closed:missing.append('entry_to_terminal_margin_conservation')
    all_rows=[*observations,*financial]+([owner] if owner is not None else [])
    if not all(row['original_first_ack_verified'] for row in all_rows):
        missing.append('original_source_and_receipt_ack')
    if any(event['original_caller_verified'] is not True or event['state']!='RECORDED' for event in states):
        missing.append('original_state_caller')
    missing=sorted(set(missing));technical=bool(all_rows) and not missing
    available=None
    if technical and all(row['available_by_ms'] is not None for row in all_rows):
        available=max(row['available_by_ms'] for row in all_rows)
    return dict(state='RECORDED' if technical else 'UNFINISHED',technical_chain_verified=technical,
        scope=dict(scope),entry_id=entry_id,symbol=symbol,direction=direction,missing=missing,
        observations=observations,finance=list(subjects.values()),owner=owner,joins=joins,
        unique_accounting_subjects=len(subjects),entry_contracts=initial,partial_contracts=partial_contracts,
        terminal_contracts=terminal,quantity_conservation_verified=quantity_closed,
        margin_conservation_verified=margin_closed,
        margin_policy='original_filled_contracts_times_contract_size_times_price_div_leverage_round6',
        funding_payment_knownness='unknown',cash_cost_policy='private_evidence_required_no_public_rate_substitution',
        available_by_ms=available,available_at_cutoff=available is not None and (cutoff_ms is None or available<=cutoff_ms),
        source_authority_verified=False,account_truth_verified=False,entry_fill_verified=False,
        paid_fee_knownness_verified=False,cash_label_qualified=False,serving_authorized=False,
        all_five_runtime_chains_qualified=False,full_goal_complete=False)


def read_original_futures_raw6_public_sources(connection,*,feature_receipt,source_receipt,link_receipt,
        baseline_receipts=(),market_receipts=(),expected_scope,entry_id,symbol,direction,cutoff_ms=None,deadline):
    """Actual receipts and first ACKs qualify each dimension independently.

    A usable current funding segment survives an unsupported current OI route
    or absent old OI source. This API cannot qualify the other four upstream
    dimensions, a training profile, paid funding, or an account cash label.
    """
    from trading.native_finance_receipt_contract import _scope,_text
    _scope(expected_scope);_text(entry_id,64);_text(symbol,80)
    if expected_scope['bot']!='FUTURES' or expected_scope['market_type']!='swap' or direction not in ('LONG','SHORT'):
        raise ValueError('one exact original FUTURES raw6 source scope required')
    feature=read_original_futures_receipt(connection,feature_receipt,cutoff_ms=cutoff_ms,deadline=deadline)
    source=read_original_futures_receipt(connection,source_receipt,cutoff_ms=cutoff_ms,deadline=deadline)
    link=read_original_futures_receipt(connection,link_receipt,cutoff_ms=cutoff_ms,deadline=deadline)
    quote_history=None
    missing=[];dimensions={name:dict(native_segment_verified=False,state='source_unavailable') for name in
        ('score','spread_bps','funding_rate_pct','oi_change_pct','change_pct','btc_change_pct')}
    def eligible(row):
        return row is not None and all(row[key] is True for key in
            ('original_observation_verified','receipt_delivery_verified','original_first_ack_verified','available_at_cutoff'))
    def subject(row,kind,current=True):
        if row is None:return None
        record=row['record'];body=record['observation']
        if record['kind']!=kind:raise ValueError('closed original FUTURES source receipt kind required')
        _same(record['scope'],expected_scope);_same(body['symbol'],symbol)
        if current:
            _same(body['entry_id'],entry_id);_same(body['direction'],direction)
        return body
    f=subject(feature,'original_futures_feature_receipt_v1')
    s=subject(source,'original_futures_public_source_receipt_v1',current=False)
    l=subject(link,'original_futures_public_source_link_receipt_v1')
    if f is None:missing.append('feature_receipt_missing')
    if s is None:missing.append('public_source_receipt_missing')
    if l is None:missing.append('actual_source_consumer_link_missing')
    if f is not None and s is not None and l is not None:
        _same(l['feature_observation_id'],f['observation_id']);_same(l['feature_observation_sha256'],digest(f))
        _same(l['public_source_observation_id'],s['observation_id']);_same(l['public_source_observation_sha256'],digest(s))
        _same(s['entry_invocation_id'],f['entry_invocation_id']);_same(l['entry_invocation_id'],f['entry_invocation_id'])
        for key in ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
            _same(source['record'][key],feature['record'][key]);_same(link['record'][key],feature['record'][key])
        closed=eligible(feature) and eligible(source) and eligible(link) and not s['public_funding']['losses']
        if not eligible(feature):missing.append('feature_original_ack_asof_unavailable')
        if not eligible(source):missing.append('source_original_ack_asof_unavailable')
        if not eligible(link):missing.append('source_consumer_link_original_ack_asof_unavailable')
        body=s['public_funding'];history=body['oi_history']
        producer=f['funding_producer']
        if producer is None:raise ValueError('actual original feature helper receipt operand required')
        _same(s['observed_interval'],producer['observed_interval'])
        _same(body['loaded']['safe_helpers']['get_funding_info'],producer['loaded_manifest_sha256'])
        _same(body['funding']['actual_consumer_scalar'],producer['inputs']['returned_rate_pct'])
        native_history=body.get('oi_quote_history')
        history_source_unavailable=(type(native_history)is dict
            and native_history.get('status')=='source_unavailable'
            and native_history.get('source_mapping_observed')is False
            and native_history.get('actually_consumed')is False
            and native_history.get('selection')is None)
        # A discarded native provenance segment is unknown, while the same
        # original helper may still have consumed a bounded filtered SDK list.
        # Preserve exact actual consumer/feature equality in every case. Only
        # an available native/legacy source must also assert that OI scalar.
        if not history_source_unavailable:
            _same(body['oi_history']['change_pct'],producer['inputs']['oi_change_pct'])
        features={row['name']:row for row in f['features']}
        _same(body['funding']['actual_consumer_scalar'],features['funding_rate_pct']['raw_value'])
        _same(producer['inputs']['oi_change_pct'],features['oi_change_pct']['raw_value'])
        if body['losses']:missing.extend(body['losses'])
        for name,row in dimensions.items():row['state']=s['dependency_states'][name]
        funding=body['funding'];oi=body['open_interest']
        dimensions['funding_rate_pct']=dict(native_segment_verified=closed and funding['market_numeric_accepted'] and features['funding_rate_pct']['known'],
            state=funding['status'] if funding['market_numeric_accepted'] else 'original_numeric_policy_fallback',
            actual_consumer_scalar=funding['actual_consumer_scalar'],cost_policy=body['cost_policy'])
        if 'oi_quote_history'in body:
            # Both historical points came through this actual current producer
            # and share its CURRENT original firstACK. No old cache receipt,
            # old monotonic point or pre-helper-ACK rule can qualify this mode.
            quote_history=body['oi_quote_history'];selected=quote_history['selection']
            from trading.native_training_qualification import _origin
            compiled={}
            roles=(('core.original_spot_preentry_reader','_profiles_current'),
                ('trading.spot_upstream_capture','_native_json_mode'),
                ('trading.spot_upstream_capture','_native_json_integer'),
                ('trading.spot_upstream_capture','_json_decoder_dispatch_sources'),
                ('trading.spot_upstream_capture','_loaded'),
                ('trading.original_persistence_receipts','canonical'))
            decoder_heads={role:_origin(*role,compiled=compiled) for role in roles}
            if any(function.__globals__.get(role[1]) is not function
                    for role,(function,_) in decoder_heads.items()):
                raise ValueError('existing decoder reader/validator alias changed')
            if (decoder_heads[roles[0]][0].__globals__.get('canonical') is not decoder_heads[roles[5]][0]
                    or decoder_heads[roles[3]][0].__globals__.get('_loaded') is not decoder_heads[roles[4]][0]):
                raise ValueError('existing decoder reader transitive alias changed')
            decoder=quote_history['native_json_decoding']
            profiles_current=decoder_heads[roles[0]][0](decoder['loaded_prepost'],compiled=compiled,heads=decoder_heads)
            mode=decoder_heads[roles[1]][0](decoder)
            integer=decoder_heads[roles[2]][0]
            typed=(mode!='unknown' and profiles_current and all(type(item['unified'].get('timestamp')) is int
                and integer(quote_history['raw_rows'][item['raw_index']].get('timestamp'),mode)==item['unified']['timestamp']
                and item['unified']['timestamp']>0 for item in quote_history['mapped_rows']))
            for role,(function,binding) in decoder_heads.items():
                if function.__globals__.get(role[1]) is not function and role in roles:
                    raise ValueError('existing decoder reader consumed alias changed')
                if not binding.matches(function):raise ValueError('existing decoder reader source changed')
            current_oi=(closed and typed and oi['market_numeric_accepted']and oi['native_parser_mapping_observed']
                and quote_history['source_mapping_observed']and quote_history['actually_consumed']
                and selected is not None and selected['current_quote']is not None)
            ancestry=bool(current_oi and selected['change_pct']is not None
                and not selected['reason_codes']and features['oi_change_pct']['known'])
            missing.extend(quote_history['reason_codes'])
            if not profiles_current or mode=='unknown':missing.append('history_decoder_policy_unknown')
            dimensions['oi_change_pct']=dict(native_segment_verified=ancestry,
                state='native_UTC_same_current_source_verified'if ancestry else'native_UTC_history_unavailable',
                current_quote_source_verified=bool(current_oi),current_route_state=oi['status'],
                original_baseline_verified=ancestry,baseline_source='same_current_original_producer',
                producer_available_by_ms=source['available_by_ms'],
                native_scalar_layer=quote_history['policy']['native_scalar_layer'],
                native_UTC_comparison='canonical_native_integer_equal_exact_unified_int',
                native_json_decoding_mode=mode,decoder_loaded_profiles_current=bool(profiles_current),
                wire_JSON_types_verified=False,wire_timestamp_representation_verified=False,
                selected_window_UTC_ms=None if selected is None else selected['selected_window_UTC_ms'],
                selected_span_ms=None if selected is None else selected['selected_span_ms'],
                baseline_age_interval_ms=None if selected is None else selected['baseline_age_interval_ms'])
        else:
            current_oi=(closed and oi['market_numeric_accepted'] and oi['native_parser_mapping_observed']
                and history['current_point'] is not None and _number(history['current_millions_usdt']) is not None
                and history['current_millions_usdt']>0)
            reference=history['baseline_reference'];baseline=None
            for candidate in _unique(baseline_receipts):
                row=read_original_futures_receipt(connection,candidate,cutoff_ms=cutoff_ms,deadline=deadline)
                previous=subject(row,'original_futures_public_source_receipt_v1',current=False)
                if previous is None:continue
                if reference is not None and previous['observation_id']==reference['observation_id']:
                    if baseline is not None:raise ValueError('ambiguous original OI baseline source')
                    _same(digest(previous),reference['observation_sha256'])
                    old=previous['public_funding'];old_history=old['oi_history']
                    _same(old_history['current_point'],reference['history_point'])
                    # The real old source and first ACK must already exist before
                    # this measured helper invocation; later recovery cannot backdate.
                    clock=s['observed_interval']['clock_before'];lower=None
                    if clock['status']=='known':
                        distance=max(0,clock['monotonic_after_ns']-s['observed_interval']['monotonic_before_ns'])
                        lower=clock['lower_ms']-(distance+999999)//1000000
                    prior=(eligible(row) and not old['losses'] and old['open_interest']['market_numeric_accepted']
                        and old['open_interest']['native_parser_mapping_observed']
                        and lower is not None and row['available_by_ms'] is not None
                        and row['available_by_ms']<=lower)
                    baseline=(row,prior)
            ancestry=(current_oi and features['oi_change_pct']['known'] and history['ancestry_ready'] and reference is not None
                and baseline is not None and baseline[1])
            if history['ancestry_ready'] and baseline is None:missing.append('original_oi_baseline_receipt_missing')
            elif baseline is not None and not baseline[1]:missing.append('original_oi_baseline_prior_ack_asof_unavailable')
            missing.extend(history['reasons'])
            dimensions['oi_change_pct']=dict(native_segment_verified=bool(ancestry),state=
                'native_quote_ancestry_verified' if ancestry else 'native_ancestry_unavailable',
                current_quote_source_verified=bool(current_oi),current_route_state=oi['status'],
                original_baseline_verified=baseline is not None and bool(baseline[1]))
    market=None;catalogue=False
    if type(market_receipts)is not tuple:raise TypeError('immutable selected market receipt roster required')
    if market_receipts:
        market=read_original_futures_market_sources(connection,feature_receipt=feature_receipt,
            market_receipts=market_receipts,expected_scope=expected_scope,entry_id=entry_id,symbol=symbol,
            direction=direction,cutoff_ms=cutoff_ms,deadline=deadline)
        dimensions.update(market['dimensions']);missing.extend(market['reason_codes'])
        catalogue=market['native_market_catalog_verified']
        if dimensions['score']['native_segment_verified']and not all(dimensions[key]['native_segment_verified']
                for key in('funding_rate_pct','oi_change_pct')):
            dimensions['score']['native_segment_verified']=False
            dimensions['score']['state']='quality_native_funding_or_oi_unavailable'
            missing.append('quality_native_funding_or_oi_unavailable')
    else:
        missing.extend(('score_quality_source_not_closed','spread_cache_source_not_closed',
            'screener_parent_source_not_closed','btc_regime_cache_source_not_closed','native_market_catalog_origin_not_closed'))
    joined=dict(kind='original_futures_raw6_public_source_join_v1',schema_version=1,
        scope=dict(expected_scope),entry_id=entry_id,symbol=symbol,direction=direction,
        dimensions=dimensions,reason_codes=sorted(set(missing)),
        source_cohort_policy='native_missing_market_vs_original_consumed_fallback_v1',
        raw6_upstream_complete=bool(catalogue and all(item['native_segment_verified']for item in dimensions.values())),
        training_qualified=False,full_native_qualified=False,
        closed_audit_health_qualified=False,requires_closed_audit_and_owner_health=True,
        source_authority_verified=False,account_truth_verified=False,
        paid_fee_knownness_verified=False,cash_label_qualified=False,serving_authorized=False,
        legacy_per_function_read_verified=False,between_endpoints_unchanged_verified=False)

    if market is not None:
        joined['market_source_cohort_policy']=market['source_cohort']
        joined['native_market_catalog_verified']=market['native_market_catalog_verified']
        joined['requested_cutoff_ms']=cutoff_ms
    if quote_history is not None:
        joined['source_cohort_policy']=quote_history['policy']['policy']
        joined['source_cohort_policy_sha256']=quote_history['policy_sha256']
        joined['window_cohort_policy']=dict(period_ms=300000,target_age_ms=86400000,
            baseline_age_ms=[43200000,93600000],selection='nearest_actual_provider_UTC_row',
            first_availability='present_original_producer_firstACK_asof')
    return joined



def _market_native_rows(native,heads):
    """Resolve exact captured document coordinates; never wash/re-fetch raw."""
    documents=native['public_documents'];result=[]
    for mapping in native['raw_parser_rows']:
        if(type(mapping)is not dict or set(mapping)!={'native_sha256','unified','document','raw_index'}
                or type(mapping['document'])is not int or type(mapping['raw_index'])is not int
                or not 0<=mapping['document']<len(documents)):
            raise ValueError('exact original native document mapping required')
        document=documents[mapping['document']]['raw']
        rows=document if type(document)is list else document.get('symbols')if type(document)is dict and type(document.get('symbols'))is list else[document]
        if not 0<=mapping['raw_index']<len(rows):raise ValueError('original native row coordinate differs')
        raw=rows[mapping['raw_index']]
        if heads['digest'][0](raw)!=mapping['native_sha256']:raise ValueError('original native parser input digest differs')
        result.append(dict(native=raw,unified=mapping['unified']))
    return result


def _market_native_ready(native,heads,*,observation=None):
    if(type(native)is not dict or native.get('kind')not in('original_futures_native_market_call_v2','original_futures_native_market_call_v3')
            or native.get('reason_codes')or native.get('original_native_starts')!=1
            or native.get('original_native_returns')!=1 or native.get('native_result_object_join')is not True
            or native.get('receiver_catalogue_source_join')is not True
            or native.get('wire_JSON_types_verified')is not False
            or native.get('wire_timestamp_representation_verified')is not False
            or native.get('physical_HTTP_hops_verified')is not False
            or native.get('source_authority_verified')is not False):return False
    policy=native.get('source_freshness')
    if(observation is None or type(policy)is not dict
            or policy.get('kind')!=('phase_endpoint_executed_participants_v2'if native['kind']=='original_futures_native_market_call_v3'else'phase_endpoint_source_snapshots_v1')
            or policy.get('legacy_per_function_read_verified')is not False
            or policy.get('between_endpoints_unchanged_verified')is not False):return False
    # This inspects retained opaque PRE/POST pairs against the full original
    # reconstructed payload. JSON policy/digests alone cannot qualify a call.
    inspector,binding=heads['phases']
    if not binding.matches(inspector):return False
    try:inspection=inspector(observation,native).to_native()
    except(ValueError,TypeError):return False
    if not binding.matches(inspector):return False
    if(type(inspection)is not dict or set(inspection)!={'kind','native_sha256',
            'source_freshness','phase_pair_observed','source_authority_verified'}
            or inspection['kind']!='original_futures_source_phase_pair_inspection_v1'
            or inspection['phase_pair_observed']is not True
            or inspection['source_authority_verified']is not False
            or inspection['native_sha256']!=heads['digest'][0](native)
            or heads['canonical'][0](inspection['source_freshness'])!=heads['canonical'][0](policy)):return False
    if native['kind']=='original_futures_native_market_call_v3':
        participants=native.get('participants');bootstrap=None if type(participants)is not dict else participants.get('bootstrap_profiles')
        header=None if type(bootstrap)is not dict else bootstrap.get('header_mapping')
        profile_reader,profile_binding=heads['profiles']
        logging_bank=None if type(bootstrap)is not dict else bootstrap.get('disabled_debug')
        cookie_bank=None if type(bootstrap)is not dict else bootstrap.get('cookie_clear')
        if(header is None or logging_bank is None or cookie_bank is None or not profile_binding.matches(profile_reader)or not profile_reader([header,logging_bank,cookie_bank])
                or not profile_binding.matches(profile_reader)):return False
    mode=heads['json_mode'][0](native['native_json_decoding'])
    if mode=='unknown':return False
    rows=heads['native_rows'][0](native,heads)
    if not rows:return False
    if native['method']=='fetch_ohlcv':
        if heads['row_reasons'][0](rows,native['native_json_decoding']):return False
    elif native['method']=='load_markets'and native['original_catalogue_set_return_join']is not True:return False
    return True


def _market_observation_payload(body,records,eligible,heads):
    payload=body['payload']
    if 'native'not in payload:return payload
    if payload['native']is not None:return payload['native']
    import hashlib,json
    manifest=payload['fragments'];pieces=[]
    full_bytes=manifest['full_bytes']
    compressed='encoding'in manifest
    if(type(full_bytes)is not int or not 131072<full_bytes<=2097152
            or compressed and manifest['encoding']!='zlib-base64-v1'):
        raise ValueError('bounded original native source manifest required')
    if compressed:
        import binascii,zlib
        from types import MethodDescriptorType
        from trading.native_training_qualification import _origin
        from trading.original_futures_market_capture import _native_fragment_codec
        checked,binding=_origin('trading.original_futures_market_capture','_native_fragment_codec')
        if checked is not _native_fragment_codec or not binding.matches(checked):
            raise ValueError('original native fragment codec binding changed')
        decode_chunk=checked(binascii,'a2b_base64')
        encode_chunk=checked(binascii,'b2a_base64')
        make_inflater=checked(zlib,'decompressobj')
    packed_bytes=0
    for index,part in enumerate(manifest['parts']):
        row=records.get(part['observation_id'])
        if row is None or not eligible(row):return None
        current=row['record']['observation'];fragment=current['payload']
        if(current['phase']!='fragment'or heads['digest'][0](current)!=part['sha256']
                or current['scope']!=body['scope']or current['scan_id']!=body['scan_id']
                or(current['entry_id'],current['symbol'],current['direction'])!=(body['entry_id'],body['symbol'],body['direction'])
                or fragment['manifest_id']!=manifest['manifest_id']or fragment['index']!=index
                or fragment['count']!=manifest['count']or fragment['full_sha256']!=manifest['full_sha256']
                or fragment['full_bytes']!=full_bytes
                or ('encoding'in fragment)!=compressed
                or fragment.get('encoding')!=manifest.get('encoding')):
            raise ValueError('same exact original native source fragments required')
        if compressed:
            chunk=fragment.get('zlib_base64')
            if ('utf8_hex'in fragment or type(chunk)is not str or not 0<len(chunk)<=65536):
                raise ValueError('bounded original native fragment Base64 required')
            piece=decode_chunk(chunk,strict_mode=True)
            packed_bytes+=len(piece)
            if(not piece or packed_bytes>=full_bytes
                    or encode_chunk(piece,newline=False).decode('ascii')!=chunk):
                raise ValueError('canonical reduced original native fragment required')
        else:
            if 'zlib_base64'in fragment:
                raise ValueError('same exact original native source fragment encoding required')
            piece=bytes.fromhex(fragment['utf8_hex'])
        pieces.append(piece)
    raw=b''.join(pieces)
    if compressed:
        inflater=make_inflater()
        inflater_type=type(inflater)
        decompress=vars(inflater_type).get('decompress')
        if type(decompress)is not MethodDescriptorType or decompress.__objclass__ is not inflater_type:
            raise ValueError('original bounded native inflater required')
        try:
            raw=decompress(inflater,raw,full_bytes+1)
        except zlib.error as error:
            raise ValueError('invalid compressed original native source manifest') from error
        if not inflater.eof or inflater.unused_data or inflater.unconsumed_tail:
            raise ValueError('complete single original native source stream required')
    if len(raw)!=full_bytes or hashlib.sha256(raw).hexdigest()!=manifest['full_sha256']:
        raise ValueError('complete original native source manifest bytes required')
    decoded=json.loads(raw)
    if heads['canonical'][0](decoded)!=raw:raise ValueError('canonical lossless original native source fragments required')
    return decoded


def _market_use_lower(body):
    span=body['observed_interval'];clock=span['clock_before']
    if clock['status']!='known':return None
    # This advances an actual earlier clock interval with original monotonic
    # elapsed time. It neither inserts a new source clock nor backdates ACKs.
    return clock['lower_ms']+(span['monotonic_before_ns']-clock['monotonic_after_ns'])//1000000


def _market_read_reference(connection,reference,heads,*,cutoff_ms,deadline):
    return heads['observation_read'][0](connection,heads['reference'][0](reference),
        cutoff_ms=cutoff_ms,deadline=deadline,specs=heads['observation_specs'])


def read_original_futures_market_sources(connection,*,feature_receipt,market_receipts,
        expected_scope,entry_id,symbol,direction,cutoff_ms=None,deadline):
    """Selected genuine producer/consumer DAG, with each real ACK/as-of join."""
    from trading.native_training_qualification import _origin
    compiled={};roles={}
    specs=(('read',__name__,'_market_read_reference'),('reference',__name__,'_reference'),
        ('observation_read','core.original_spot_receipt_reader','_read_original_observation_receipt'),
        ('same','core.native_finance_receipt_reader','_same'),
        ('canonical','trading.original_persistence_receipts','canonical'),
        ('digest','trading.original_persistence_receipts','digest'),
        ('numeric',__name__,'_same_numeric'),('native_rows',__name__,'_market_native_rows'),
        ('ready',__name__,'_market_native_ready'),('payload',__name__,'_market_observation_payload'),
        ('lower',__name__,'_market_use_lower'),
        ('profiles','trading.original_futures_market_capture','original_futures_market_profiles_current'),
        ('dependencies','trading.original_futures_market_capture','_market_reference_dependencies'),
        ('phases','trading.original_futures_runtime_capture','inspect_original_futures_market_source_phases'),
        ('json_mode','trading.spot_upstream_capture','_native_json_mode'),
        ('row_reasons','trading.spot_upstream_capture','_native_row_reasons'))
    for key,module,name in specs:roles[key]=_origin(module,name,compiled=compiled)
    aliases=dict(_market_read_reference='read',_reference='reference',
        _read_original_observation_receipt='observation_read',_same='same',_same_numeric='numeric',
        canonical='canonical',digest='digest',_market_native_rows='native_rows',
        _market_native_ready='ready',_market_observation_payload='payload',_market_use_lower='lower')
    if any(globals()[name]is not roles[key][0]for name,key in aliases.items()):
        raise ValueError('original market reader consumed alias changed')
    if(roles['same'][0].__globals__.get('canonical')is not roles['canonical'][0]
            or roles['digest'][0].__globals__.get('canonical')is not roles['canonical'][0]):
        raise ValueError('original market comparison/hash canonical alias changed')
    from trading.original_futures_receipt_contract import OBSERVATION_SPECS as native_specs
    if OBSERVATION_SPECS is not native_specs:raise ValueError('original native observation spec alias changed')
    roles['observation_specs']=native_specs
    if type(market_receipts)is not tuple or len(market_receipts)>128:
        raise ValueError('bounded immutable selected market receipt roster required')
    found={}
    for value in market_receipts:
        reference=roles['reference'][0](value);previous=found.get(reference.record_id)
        if previous is not None and previous is not reference and previous!=reference:
            raise ValueError('conflicting duplicate original market receipt reference')
        found[reference.record_id]=reference
    references=tuple(found.values())
    feature=roles['read'][0](connection,feature_receipt,roles,cutoff_ms=cutoff_ms,deadline=deadline)
    def eligible(row):
        return row is not None and all(row[key]is True for key in('original_observation_verified',
            'receipt_delivery_verified','original_first_ack_verified','available_at_cutoff'))
    missing=[];records={};observations={};link=None;dimensions={name:dict(native_segment_verified=False,
        state='source_unavailable')for name in('score','spread_bps','change_pct','btc_change_pct')}
    f=None if feature is None else feature['record']['observation']
    if f is not None:
        if feature['record']['kind']!='original_futures_feature_receipt_v1':raise ValueError('actual original feature receipt required')
        for key,expected in(('scope',expected_scope),('entry_id',entry_id),('symbol',symbol),('direction',direction)):roles['same'][0](f[key],expected)
    for reference in references:
        row=roles['read'][0](connection,reference,roles,cutoff_ms=cutoff_ms,deadline=deadline)
        if row is None:missing.append('selected_market_receipt_missing');continue
        if row['record']['kind']!='original_futures_market_source_receipt_v1':raise ValueError('closed original market source receipt required')
        body=row['record']['observation'];roles['same'][0](body['scope'],expected_scope)
        if body['entry_id']is not None:
            for key,expected in(('entry_id',entry_id),('symbol',symbol),('direction',direction)):roles['same'][0](body[key],expected)
        identity=body['observation_id']
        if identity in records:raise ValueError('ambiguous original market source observation')
        records[identity]=row;observations[identity]=reference.observation
        if body['phase']=='entry_link':
            if link is not None:raise ValueError('one actual original Entry market link required')
            link=row
    if f is None or not eligible(feature):missing.append('feature_native_ack_asof_unavailable')
    if link is None or not eligible(link):missing.append('entry_market_link_native_ack_asof_unavailable')
    catalogue=False;all_selected=bool(records)and all(eligible(row)for row in records.values())
    if not all_selected:missing.append('selected_market_native_ack_asof_unavailable')
    payloads={identity:roles['payload'][0](row['record']['observation'],records,eligible,roles)for identity,row in records.items()}
    # Fragment hex contains no traversable typed profiles. Check the original
    # observation profiles and every actual complete reconstructed carrier;
    # the existing validator retains decoder/identity/safe_market semantics.
    profiles=[row['record']['observation']for row in records.values()]
    current=roles['profiles'][0](profiles+list(payloads.values()))
    if not current:missing.append('original_market_source_profiles_changed')
    if f is not None and link is not None:
        body=link['record']['observation'];data=body['payload']
        roles['same'][0](data['feature_observation_id'],f['observation_id']);roles['same'][0](data['feature_sha256'],roles['digest'][0](f))
        roles['same'][0](data['entry_invocation_id'],f['entry_invocation_id'])
        for key in('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
            roles['same'][0](link['record'][key],feature['record'][key])
        selected=set();pending=[dict(observation_id=body['observation_id'],sha256=roles['digest'][0](body),phase='entry_link')]
        while pending:
            ref=pending.pop();identity=ref['observation_id']
            if identity in selected:continue
            row=records.get(identity)
            if row is None:missing.append('selected_market_dependency_missing');continue
            source=row['record']['observation']
            roles['same'][0](roles['digest'][0](source),ref['sha256']);roles['same'][0](source['phase'],ref['phase'])
            selected.add(identity);pending.extend(roles['dependencies'][0](source))
        if selected!=set(records):raise ValueError('only the actual selected original market DAG may qualify')
        catalogues=[row['record']['observation']for row in records.values()
            if row['record']['observation']['phase']=='catalog'and row['record']['observation']['entry_id']==entry_id]
        if len(catalogues)==1:
            consumer=catalogues[0]['payload'];parent=records.get(consumer['producer']['observation_id'])
            native=None if parent is None else payloads[parent['record']['observation']['observation_id']]
            if(native is not None and roles['ready'][0](native,roles,observation=observations.get(parent['record']['observation']['observation_id']))and native['method']=='load_markets'
                    and consumer['actual_base_market_identity']is True):
                markets=[item['unified']for item in roles['native_rows'][0](native,roles)
                    if item['unified'].get('symbol')==symbol]
                if len(markets)==1:
                    roles['same'][0](markets[0],consumer['original_market'])
                    market=markets[0]
                    catalogue=(market.get('swap')is True and market.get('contract')is True
                        and market.get('linear')is True and market.get('settle')=='USDT')
                    for ref in consumer['clone_sources']:
                        row=records.get(ref['observation_id'])
                        if row is None:catalogue=False;continue
                        clone=row['record']['observation']
                        catalogue=catalogue and clone['phase']=='clone'and clone['payload']['producer']==consumer['producer']
        fields={item['name']:item for item in f['features']}
        base=(eligible(feature)and eligible(link)and all_selected and current and not missing
            and catalogue and not any(row['record']['observation']['reason_codes']for row in records.values()))
        for name,item in data['dimensions'].items():
            roles['numeric'][0](item['value'],fields[name]['derived_scalar'])
        ticker_nodes=[row['record']['observation']for row in records.values()
            if row['record']['observation']['phase']=='screener_tickers']
        if len(ticker_nodes)==1 and 'change_pct'in data['dimensions']:
            native=payloads[ticker_nodes[0]['observation_id']]
            if native is not None and roles['ready'][0](native,roles,observation=observations.get(ticker_nodes[0]['observation_id']))and native['method']=='fetch_tickers':
                ticks=[item['unified']for item in roles['native_rows'][0](native,roles)if item['unified'].get('symbol')==symbol]
                if len(ticks)==1:
                    roles['numeric'][0](ticks[0]['percentage'],data['dimensions']['change_pct']['value'])
                    dimensions['change_pct']=dict(native_segment_verified=bool(base),state='original_screener_native_ticker')
        regime=[row['record']['observation']for row in records.values()
            if row['record']['observation']['phase']=='regime'and row['record']['observation']['scan_id']==body['scan_id']
            and any(ref['phase']=='regime'and ref['observation_id']==row['record']['observation']['observation_id']
                for ref in data['sources'])]
        sentiment=False
        if len(regime)==1 and 'btc_change_pct'in data['dimensions']:
            use=regime[0];producer=use;cache=use['payload']['cache']
            if cache['kind']!='original_regime_fetch':
                parent=records.get(cache['producer']['observation_id'])
                if parent is not None:
                    producer=parent['record']['observation'];lower=roles['lower'][0](use)
                    if lower is None or parent['available_by_ms']is None or parent['available_by_ms']>lower:
                        producer=None;missing.append('prior_regime_firstACK_after_actual_cache_use')
                else:
                    producer=None;missing.append('original_regime_cache_producer_missing')
            if producer is not None:
                produced=producer['payload']
                ready=(produced['cache']['kind']=='original_regime_fetch'and len(produced['calls'])==2
                    and all(roles['ready'][0](call,roles,observation=observations.get(producer['observation_id']))for call in produced['calls'])
                    and produced['actual_operands']['original_native_return_joins']is True
                    and produced['actual_operands']['original_result_cache_identity']is True)
                roles['same'][0](produced['result'],use['payload']['result'])
                roles['numeric'][0](produced['result']['btc_24h'],data['dimensions']['btc_change_pct']['value'])
                sentiment=produced['actual_operands']['sentiment_effect_absent']is True
                dimensions['btc_change_pct']=dict(native_segment_verified=bool(base and ready),state=
                    produced['actual_operands']['window'],original_cache_kind=cache['kind'])
        spread=[row['record']['observation']for row in records.values()if row['record']['observation']['phase']=='entry_ticker'
            and row['record']['observation']['entry_id']==entry_id]
        if len(spread)==1 and 'spread_bps'in data['dimensions']:
            spread=spread[0]['payload']
            roles['same'][0](spread['conversion'],'original_percent_times_100_once')
            roles['numeric'][0](spread['actual_spread_bps'],data['dimensions']['spread_bps']['value'])
            nodes=[None if records.get(ref['observation_id'])is None else
                records[ref['observation_id']]['record']['observation']for ref in spread['sources']]
            native_good=True
            for node in nodes:
                if node is None:
                    native_good=False;continue
                native=payloads[node['observation_id']]
                if native is None:
                    native_good=False;continue
                if 'cache_use'in native:
                    parent=records.get(native['cache_use']['producer']['observation_id']);lower=roles['lower'][0](node)
                    if parent is None or lower is None or parent['available_by_ms']is None or parent['available_by_ms']>lower:
                        native_good=False;continue
                    node=parent['record']['observation']
                    native=payloads[node['observation_id']]
                native_good=native_good and native is not None and roles['ready'][0](native,roles,observation=observations.get(node['observation_id']))
            dimensions['spread_bps']=dict(native_segment_verified=bool(base and native_good),state=spread['kind'])
        indicator_nodes=[row['record']['observation']for row in records.values()if row['record']['observation']['phase']=='screener_indicators']
        indicators={};indicator_good=True
        for node in indicator_nodes:
            native=payloads[node['observation_id']]
            if native is None:indicator_good=False;continue
            tf=native['timeframe'];math_body=native['math'];bars=math_body['all_returned_rows'];index=math_body['last_closed']
            rows=roles['native_rows'][0](native['native'],roles)
            if tf in indicators:raise ValueError('one genuine indicator source per timeframe required')
            indicators[tf]=native
            indicator_good=indicator_good and(native['symbol']==symbol and not native['reason_codes']
                and roles['ready'][0](native['native'],roles,observation=observations.get(node['observation_id']))and all(native['handoff'].values())
                and type(index)is int and 0<=index<len(bars)
                and roles['canonical'][0](bars)==roles['canonical'][0]([item['unified']for item in rows])
                and roles['canonical'][0](math_body['recursive_prefix'])==roles['canonical'][0](bars[:index+1]))
        quality=[row['record']['observation']for row in records.values()if row['record']['observation']['phase']=='entry_quality']
        if len(quality)==1 and set(indicators)=={'15m','1h','4h'}and 'score'in data['dimensions']:
            q=quality[0]['payload'];roles['numeric'][0](q['actual_score'],data['dimensions']['score']['value'])
            for tf,key in(('15m','rsi_15m'),('1h','rsi_1h'),('4h','rsi_4h')):
                roles['numeric'][0](indicators[tf]['math']['outputs']['rsi'],q['inputs'][key])
            for name in('funding_rate_pct','oi_change_pct','btc_change_pct','change_pct'):
                if fields[name]['known']is not True:
                    indicator_good=False
                    missing.append('quality_'+name+'_native_operand_unavailable')
                    continue
                # None is never a native zero. A genuinely known feature has
                # one actual numeric operand, so a None mismatch stays hard.
                roles['numeric'][0](q['inputs'][name],fields[name]['derived_scalar'])
            dimensions['score']=dict(native_segment_verified=bool(base and indicator_good and sentiment
                and all(dimensions[name]['native_segment_verified']for name in('spread_bps','btc_change_pct','change_pct'))),
                state='original_native_mechanical_quality_inputs',requires_native_funding_and_oi=True)
    if not catalogue:missing.append('native_market_catalog_origin_not_closed')
    for name,item in dimensions.items():
        if not item['native_segment_verified']:missing.append(name+'_original_market_source_unavailable')
    if(any(globals()[name]is not roles[key][0]for name,key in aliases.items())
            or OBSERVATION_SPECS is not native_specs
            or roles['same'][0].__globals__.get('canonical')is not roles['canonical'][0]
            or roles['digest'][0].__globals__.get('canonical')is not roles['canonical'][0]):
        raise ValueError('original market reader consumed alias POST changed')
    post={}
    for key,module,name in specs:
        current_function,binding=_origin(module,name,compiled=post)
        if current_function is not roles[key][0]or binding.sha256!=roles[key][1].sha256:
            raise ValueError('original market reader source POST changed')
    return dict(kind='original_futures_selected_market_source_join_v1',scope=dict(expected_scope),
        entry_id=entry_id,symbol=symbol,direction=direction,dimensions=dimensions,
        native_market_catalog_verified=bool(catalogue and all_selected and current),reason_codes=sorted(set(missing)),
        source_cohort='original_FUTURES_mechanical_Binance_UM_v1',
        full_native_qualified=False,training_qualified=False,cash_label_qualified=False,serving_authorized=False,
        source_authority_verified=False,legacy_per_function_read_verified=False,between_endpoints_unchanged_verified=False)


def read_original_futures_entry_admin(connection, reference, *, owner_reference,
        finance_connection, journal_capability, owner_journal_capability,
        expected_scope, entry_id, symbol, direction, cutoff_ms=None, deadline):
    """Neutral original-call evidence; no setting success, fill or cash grant.

    The owner join requires the genuine retained observation and both original
    receipt deliveries. A JSON owner digest cannot reconstruct that authority.
    """
    from trading.native_finance_receipt_contract import _scope, _text
    from trading.native_training_qualification import _origin
    import sys
    matcher, _matcher_binding = _origin('trading.loaded_code_identity', 'FrozenFunction.matches')
    matcher_code = matcher.__code__; matcher_globals = matcher.__globals__
    matcher_class = matcher_globals.get('FrozenFunction')
    matcher_module = sys.modules.get('trading.loaded_code_identity')
    matcher_defaults = matcher.__defaults__; matcher_kwdefaults = matcher.__kwdefaults__
    if (matcher_module is None or vars(matcher_module) is not matcher_globals
            or type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
            or matcher_defaults is not None or matcher_kwdefaults is not None or matcher.__closure__ is not None):
        raise ValueError('original admin matcher source/metadata required')
    def checked_match(binding, target):
        if (sys.modules.get('trading.loaded_code_identity') is not matcher_module
                or vars(matcher_module) is not matcher_globals or matcher_globals.get('FrozenFunction') is not matcher_class
                or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
                or matcher.__globals__ is not matcher_globals or matcher.__defaults__ is not matcher_defaults
                or matcher.__kwdefaults__ is not matcher_kwdefaults or matcher.__closure__ is not None
                or type(binding) is not matcher_class):
            raise ValueError('held original admin matcher changed before invocation')
        return matcher(binding, target)
    from core.native_owner_write_receipt_reader import read_native_owner_write_receipt
    _scope(expected_scope); _text(entry_id, 64); _text(symbol, 40)
    if (expected_scope['bot'] != 'FUTURES' or expected_scope['market_type'] != 'swap'
            or expected_scope['mode'] != 'LIVE' or expected_scope['venue'] != 'binanceusdm'
            or direction not in ('LONG', 'SHORT') or '/' in symbol):
        raise ValueError('one supported original FUTURES admin base subject required')
    reference = _reference(reference); owner_reference = _reference(owner_reference)
    if reference.observation is None or owner_reference.observation is None:
        raise ValueError('genuine original admin and owner observations required')
    result = read_original_futures_receipt(connection, reference, cutoff_ms=cutoff_ms, deadline=deadline)
    if result is None or result['record']['kind'] != 'original_futures_entry_admin_receipt_v1':
        raise ValueError('original admin receipt unavailable')
    record = result['record']; facts = record['observation']
    _same(record['scope'], expected_scope); _same(facts['entry_id'], entry_id)
    _same(facts['symbol'], symbol + '/USDT:USDT'); _same(facts['direction'], direction)
    inspector, binding = _origin('trading.original_futures_runtime_capture', 'inspect_original_futures_entry_admin_owner')
    if not checked_match(binding, inspector):
        raise ValueError('current original admin-owner inspector required')
    _same(inspector(reference.observation, owner_reference.observation).to_native(), facts)
    if not checked_match(binding, inspector):
        raise ValueError('original admin-owner inspector changed')
    owner = read_native_owner_write_receipt(connection, owner_reference.record_id,
        finance_connection=finance_connection, journal_capability=journal_capability,
        owner_journal_capability=owner_journal_capability, expected_context=owner_reference.context,
        owner_observation=owner_reference.observation, delivery=owner_reference.delivery,
        cutoff_ms=cutoff_ms, deadline=deadline)
    if owner is None:
        raise ValueError('original admin owner receipt unavailable')
    _same(owner['record']['scope'], expected_scope)
    owner_facts = owner['record']['observation']
    _same(owner_facts['native_scope'], dict(expected_scope, entry_id=entry_id, symbol=symbol, direction=direction))
    _same(digest(owner_facts), facts['owner_observation_sha256'])
    if (owner_facts['commit_ack_observation']['monotonic_after_ns'] > facts['observed_interval']['monotonic_before_ns']
            or any(result[key] is not True for key in ('original_observation_verified',
                'receipt_delivery_verified', 'original_first_ack_verified', 'available_at_cutoff'))
            or any(owner[key] is not True for key in ('original_owner_write_verified',
                'receipt_delivery_verified', 'original_first_ack_verified', 'available_at_cutoff'))):
        raise ValueError('original owner-before-call and receipt FirstACK/cutoff required')
    # Repeat the held-source/opaque binding after the independent receipt join.
    if not checked_match(binding, inspector):
        raise ValueError('original admin-owner inspector changed during receipt join')
    _same(inspector(reference.observation, owner_reference.observation).to_native(), facts)
    if not checked_match(binding, inspector):
        raise ValueError('original admin-owner inspector changed after receipt join')
    return dict(admin=result, owner=owner, original_admin_invocation_verified=True,
        original_owner_link_verified=True, setting_success_verified=False,
        available_by_ms=max(result['available_by_ms'], owner['available_by_ms']), available_at_cutoff=True,
        source_authority_verified=False, account_truth_verified=False, fill_verified=False,
        quantity_verified=False, paid_fee_knownness_verified=False, funding_knownness_verified=False,
        cash_label_qualified=False, training_qualified=False, serving_authorized=False,
        full_goal_complete=False)
