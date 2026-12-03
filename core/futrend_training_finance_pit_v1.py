"""Standalone actual price/closed-event PIT reads, with no campaign grant.

This reader composes existing original owners. One event is not an entry
inventory, and its output cannot by itself become a training label.
"""


def read_actual_trade_closed_generation_pit_db(conn, *, runtime_scope, trade_id,
        anchor_id, native_event_id, after_generation, as_of_ms):
    """Read one original witnessed price and one witnessed Closed25 generation.

    ``conn`` is the genuine idle original finance connection. All SQL reads
    below own short read transactions, with original idle DAG PREs between
    them and a final fresh equality CAS. Original tape segment snapshots are
    separate and must remain independently pinned by their actual caller.
    """
    import sqlite3
    from core import database as db, futrend_cash_publication_sql_v1 as publication
    from core import futrend_allocation_dag_sql_v1 as dag
    from core import native_cash_price_receipt_v4 as price_owner
    from core import futrend_native_closed_allocation_v1 as closed
    from core import futrend_native_closed_baseline_v1 as applied
    from trading import futrend_native_closed_settlement_v1 as settlement
    from trading import futrend_cash_batch_plan as plan, funding_allocation_v3_r1 as r1
    from trading.native_training_qualification import _origin
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or type(trade_id) is not int or trade_id<=0 or type(anchor_id) is not int or anchor_id<=0
            or type(after_generation) is not int or after_generation<0
            or type(as_of_ms) is not int or as_of_ms<=0
            or type(native_event_id) is not str or not native_event_id.isascii()
            or not native_event_id.isdigit() or native_event_id.startswith('0') or len(native_event_id)>20):
        raise ValueError('actual idle finance connection and bounded PIT subject required')
    owners=((db,'get_connection'),(publication,'_read_transaction'),
        (publication,'_native_source_post_cleanup_clear'),(publication,'verify_schema23'),
        (publication,'_verify_temporary_sql_profile_db'),(publication,'prepare_retained_native_price_binding_db'),
        (publication,'_prepare_certified_totals_db'),(publication,'_certified_totals_db'),
        (dag,'_read_actual_replay_values_db'),
        (price_owner,'read_actual_native_v4_receipt'),(closed,'verify_schema25_db'),
        (closed,'prepare_historical_native_closed_result_read_db'),(applied,'verify_applied_schema_db'),
        (applied,'read_next_native_closed_applied_revision_db'),(applied,'validate_native_closed_applied_head_data'),
        (settlement,'project_native_closed_settlement_data'),(plan,'digest'),(plan,'canonical'),
        (plan,'hash_text'),(r1,'rational'))
    proofs=[]
    for module,name in owners:
        function,proof=_origin(module.__name__,name)
        if function is not getattr(module,name) or not proof.matches(function):
            raise ValueError('actual standalone PIT finance owner differs')
        proofs.append((module,name,function,proof))
    if r1.OPEN != '@open':
        raise ValueError('actual original R1 OPEN constant differs')
    if db.get_connection() is not conn:
        raise ValueError('actual original standalone PIT finance connection required')
    scope_sha=plan.digest(runtime_scope)
    prepared=publication.prepare_retained_native_price_binding_db(conn,trade_id,runtime_scope)
    columns=('anchor_id','native_event_id','applied_generation','scope_sha256','position_id','closed_r1_revision',
        'closed_result_id','original_result_root','closed_result_sha256','closed_allocation_receipt_id',
        'closed_allocation_receipt_sha256','source_available_by_ms','baseline_sha256',
        'previous_projection_sha256','projection_sha256','projection_body')
    def read():
        if (publication.verify_schema23(conn) is not True or closed.verify_schema25_db(conn) is not True
                or applied.verify_applied_schema_db(conn) is not True):
            raise ValueError('actual standalone PIT finance schemas differ')
        publication._verify_temporary_sql_profile_db(conn)
        price=price_owner.read_actual_native_v4_receipt(conn,runtime_scope=runtime_scope,trade_id=trade_id,
            publication_prepared=prepared,as_of_ms=as_of_ms)
        item=applied.read_next_native_closed_applied_revision_db(conn,anchor_id=anchor_id,
            native_event_id=native_event_id,after_generation=after_generation)
        raw=None;prior=None
        if item is not None:
            row=conn.execute('SELECT '+','.join(columns)+' FROM main.futrend_native_closed_applied_revisions_v1 '
                'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',
                (anchor_id,native_event_id,item['generation'])).fetchone()
            if row is None:raise ValueError('actual standalone PIT applied row missing')
            raw=tuple(row)
            if raw[15]!=item['projection_body'] or raw[14]!=item['projection_sha256']:
                raise ValueError('actual standalone PIT projection preimage differs')
            if item['generation']>1:
                prev=applied.read_next_native_closed_applied_revision_db(conn,anchor_id=anchor_id,
                    native_event_id=native_event_id,after_generation=item['generation']-2)
                old=conn.execute('SELECT '+','.join(columns)+' FROM main.futrend_native_closed_applied_revisions_v1 '
                    'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',
                    (anchor_id,native_event_id,item['generation']-1)).fetchone()
                if prev is None or old is None or tuple(old)[15]!=prev['projection_body']:
                    raise ValueError('actual standalone PIT prior generation missing')
                prior=(prev,tuple(old))
        cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
        return price,item,raw,prior,cookies
    before=publication._read_transaction(conn,read)
    price,item,raw,prior,_cookies=before
    def pending():
        if (r1.OPEN != '@open' or not publication._native_source_post_cleanup_clear(conn)
                or any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in proofs)):
            raise ValueError('actual standalone PIT finance source or cleanup changed')
        return dict(schema=1,kind='actual_futrend_trade_closed_pit_v1',status='not_available_as_of',
            trade_id=trade_id,anchor_id=anchor_id,event_id=native_event_id,as_of_ms=as_of_ms,
            entry_inventory_complete=False,training_label_eligible=False,financial_authority=False)
    if price is None or item is None or item['witness_available_by_ms'] is None:
        return pending()
    if item['witness_available_by_ms']>as_of_ms or item['source_available_by_ms']>as_of_ms:
        return pending()
    if (type(price) is not dict or price.get('kind')!='actual_native_price_receipt_read_v4'
            or price.get('scope_sha256')!=scope_sha or price.get('available_by_ms',as_of_ms+1)>as_of_ms
            or raw[3]!=scope_sha or raw[0]!=anchor_id or raw[1]!=native_event_id):
        raise ValueError('actual standalone PIT price/applied subject differs')
    current=closed.prepare_historical_native_closed_result_read_db(conn,raw[6],
        runtime_scope=runtime_scope,receipt_id=raw[9])
    if (current is None or current.get('kind')!='actual_historical_native_closed_result_read_data_v1'
            or current['result_id']!=raw[6] or current['result_revision']!=raw[5]
            or current['result_root']!=raw[7] or current['result_sha256']!=raw[8]
            or current['allocation_receipt_id']!=raw[9] or current['baseline_sha256']!=raw[12]):
        raise ValueError('actual historical Closed25 result or receipt differs')
    if current['available_by_ms']>as_of_ms:return pending()
    baseline=current['baseline_data'];anchor=baseline['anchor']
    if (anchor['anchor_id']!=anchor_id or anchor['scope_sha256']!=scope_sha
            or anchor['entry_id']!=price['entry_id'] or baseline['native_event_id']!=native_event_id):
        raise ValueError('actual original baseline and retained price subject differ')
    # The immutable original terminal Completion binds consumer, actual SQL
    # trade ID and full original payload hash together. Entry/CID alone is not
    # sufficient to associate a price receipt with this closed position.
    anchor_publication=publication._prepare_certified_totals_db(conn,anchor['publication_sha256'])
    anchor_data=anchor_publication.data
    if (anchor_data['header']['scope']!=runtime_scope
            or anchor_data['header']['entry_id']!=anchor['entry_id']
            or anchor_data['header']['position_id']!=anchor['position_id']
            or anchor_data['summary']['totals_root']!=anchor['totals_root']):
        raise ValueError('actual terminal publication subject differs')
    def completion_read():
        publication._certified_totals_db(conn,anchor_data,prepared=anchor_publication)
        row=conn.execute('SELECT completion_root,checkpoint_sha256 FROM main.futrend_cash_publication_completions_v4 '
            'WHERE publication_sha256=?',(anchor['publication_sha256'],)).fetchone()
        return None if row is None else tuple(row)
    completion_row=publication._read_transaction(conn,completion_read)
    if completion_row!=(anchor['completion_root'],anchor['checkpoint_sha256']):
        raise ValueError('actual terminal completion row differs')
    completion=dag._read_actual_replay_values_db(conn,(anchor['completion_root'],))[0]
    if (type(completion) is not dict or set(completion)!={'schema','kind','publication_sha256','publication_root',
            'totals_root','physical_trade_keys','checkpoint_sha256'} or type(completion['schema']) is not int
            or completion['schema']!=4 or completion['kind']!='actual_physical_price_completion_v4'
            or completion['publication_sha256']!=anchor['publication_sha256']
            or completion['publication_root']!=anchor_data['summary']['publication_root']
            or completion['totals_root']!=anchor['totals_root']
            or completion['checkpoint_sha256']!=anchor['checkpoint_sha256']):
        raise ValueError('actual sealed terminal physical price completion differs')
    keys=completion['physical_trade_keys']
    if type(keys) is not list or not 1<=len(keys)<=128:
        raise ValueError('actual bounded terminal physical trade keys required')
    matches=[];seen_consumers=set();seen_trades=set()
    for value in keys:
        if (type(value) is not dict or set(value)!={'consumer_id','trade_key'}
                or type(value['consumer_id']) is not str or type(value['trade_key']) is not dict
                or set(value['trade_key'])!={'trade_id','payload_sha256'}
                or type(value['trade_key']['trade_id']) is not int or value['trade_key']['trade_id']<=0):
            raise ValueError('actual terminal physical trade key differs')
        consumer=value['consumer_id'];key=value['trade_key'];plan.hash_text(key['payload_sha256'])
        if consumer in seen_consumers or key['trade_id'] in seen_trades:
            raise ValueError('actual terminal physical trade key is ambiguous')
        seen_consumers.add(consumer);seen_trades.add(key['trade_id'])
        if consumer==price['consumer_id'] and key['trade_id']==trade_id:
            matches.append(key)
    if len(matches)!=1 or matches[0]['payload_sha256']!=price['source_refs']['payload_sha256']:
        raise ValueError('actual terminal completion does not bind this price receipt')
    value=applied.validate_native_closed_applied_head_data(raw,baseline=baseline)
    if prior is None:
        previous=baseline['original_result'];prior_available=baseline['source_available_by_ms']
    else:
        previous_item,previous_raw=prior
        if (previous_item['witness_available_by_ms'] is None
                or previous_item['witness_available_by_ms']>as_of_ms):
            return pending()
        prior_value=applied.validate_native_closed_applied_head_data(previous_raw,baseline=baseline)
        if (raw[13]!=prior_value['projection_sha256'] or previous_raw[5]>=raw[5]
                or previous_item['witness_available_by_ms']>item['witness_available_by_ms']):
            raise ValueError('actual standalone PIT prior projection lineage differs')
        prior_result=closed.prepare_historical_native_closed_result_read_db(conn,previous_raw[6],
            runtime_scope=runtime_scope,receipt_id=previous_raw[9])
        if (prior_result is None or prior_result.get('kind')!='actual_historical_native_closed_result_read_data_v1'
                or prior_result['result_sha256']!=previous_raw[8] or prior_result['result_root']!=previous_raw[7]
                or prior_result['baseline_sha256']!=raw[12]):
            raise ValueError('actual standalone PIT prior receipt differs')
        if prior_result['available_by_ms']>as_of_ms:return pending()
        previous=prior_result['result'];prior_available=max(prior_result['available_by_ms'],
            previous_item['witness_available_by_ms'])
    if max(baseline['source_available_by_ms'],current['available_by_ms'],prior_available)>as_of_ms:
        return pending()
    expected=settlement.project_native_closed_settlement_data(anchor=anchor,native=current['native_payment'],
        current_result=current['result'],previous_result=previous,original_member=baseline['original_member'],
        actual_consumer_ids=tuple(baseline['physical_consumer_ids']),source_available_by_ms=raw[11])
    if plan.canonical(expected,8388608)!=plan.canonical(value['projection'],8388608):
        raise ValueError('actual standalone PIT closed projection differs from genuine R1 lineage')
    components=current['result']['components']
    matches=[row for row in components if type(row) is dict and row.get('consumer_id')==price['consumer_id']]
    opened=[row for row in components if type(row) is dict and row.get('consumer_id')==r1.OPEN]
    if len(matches)!=1 or matches[0].get('kind')!='trade' or len(opened)!=1 or opened[0].get('kind')!='open':
        raise ValueError('actual standalone PIT consumer vector differs')
    cost=matches[0].get('exact_cost');open_cost=opened[0].get('exact_cost')
    if cost is not None:r1.rational(cost)
    if open_cost is not None:r1.rational(open_cost)
    price_projection=price['price_projection']
    if (type(price_projection) is dict
            and price_projection.get('kind')=='price_operand_projection_unavailable_v2'):
        return pending()
    price_row=price_projection.get('row') if type(price_projection) is dict else None
    if type(price_row) is not dict or price_row.get('identity')!=['trade',str(trade_id)]:
        raise ValueError('actual standalone PIT price row differs')
    economic=current['native_payment']['settle_time_ms'];price_time=price_row['economic_time_ms']
    if (type(economic) is not int or economic<=0 or type(price_time) is not int or price_time<=0
            or max(economic,price_time)>as_of_ms):return pending()
    if publication._read_transaction(conn,read)!=before:
        raise ValueError('actual standalone PIT subject changed across owner reads')
    if publication._read_transaction(conn,completion_read)!=completion_row:
        raise ValueError('actual standalone PIT terminal completion changed')
    if (r1.OPEN != '@open' or not publication._native_source_post_cleanup_clear(conn)
            or any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in proofs)):
        raise ValueError('actual standalone PIT finance source or cleanup changed')
    return dict(schema=1,kind='actual_futrend_trade_closed_pit_v1',status='observed_component' if cost is not None else 'component_unknown',
        trade_id=trade_id,anchor_id=anchor_id,event_id=native_event_id,entry_id=anchor['entry_id'],
        scope_sha256=scope_sha,consumer_id=price['consumer_id'],as_of_ms=as_of_ms,closed_generation=raw[2],
        price_p_plus_b_exact=price_row['pnl_exact'],allocated_cost_exact=cost,open_exact_cost=open_cost,
        components=current['result']['components'],resolution_status=current['result']['status'],
        legacy_conflicts=current['result']['legacy_conflicts'],
        unresolved=current['result']['unresolved'],exhaustive=current['result']['budget']['exhaustive'],
        price_economic_time_ms=price_time,settlement_economic_time_ms=economic,
        price_available_by_ms=price['available_by_ms'],settlement_available_by_ms=item['witness_available_by_ms'],
        available_by_ms=max(price['available_by_ms'],item['witness_available_by_ms'],prior_available),
        price_source_refs=price['source_refs'],terminal_completion_root=anchor['completion_root'],
        closed_projection_sha256=raw[14],
        entry_inventory_complete=False,training_label_eligible=False,financial_authority=False)


def read_actual_original_r1_receipt_pit_db(conn, *, runtime_scope, event_id, event_ref, as_of_ms):
    """Read one explicitly named original R1 receipt, without a current-head grant.

    The actual retained seal, all coupled component rows, native cash, original
    cash receipt and SQL availability are rechecked. An enclosing entry-PIT
    consumer must still page all historically available event/revision keys.
    """
    import sqlite3
    from core import database as db, futrend_cash_publication_sql_v1 as publication
    from core import futrend_allocation_dag_sql_v1 as dag, funding_settlement_cash_sql_v2 as money
    from trading import futrend_cash_batch_plan as plan
    from trading.native_training_qualification import _origin
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or db.get_connection() is not conn
            or type(runtime_scope) is not dict or type(event_ref) is not dict
            or type(event_id) is not str or not event_id or type(as_of_ms) is not int or as_of_ms<=0):
        raise ValueError('actual original R1 idle connection and PIT subject required')
    required=('scope','position_id','entry_id','economic_time_ms','native_uid_sha256','cash_record_id',
        'source_operation_id','original_result_seal','allocation_receipt_id','allocation_receipt_sha256')
    if any(key not in event_ref for key in required) or event_ref['scope']!=runtime_scope:
        raise ValueError('actual retained original R1 reference required')
    seal_ref=event_ref['original_result_seal'];receipt_id=event_ref['allocation_receipt_id']
    if (type(seal_ref) is not list or len(seal_ref)!=10 or type(receipt_id) is not int or receipt_id<=0
            or type(event_ref['source_operation_id']) is not int or event_ref['source_operation_id']<=0):
        raise ValueError('actual original R1 seal/receipt identity required')
    scope_sha=plan.digest(runtime_scope);pid=event_ref['position_id'];uid=event_ref['native_uid_sha256']
    if tuple(seal_ref[:3])!=(scope_sha,pid,event_id) or type(seal_ref[3]) is not int or seal_ref[3]<=0:
        raise ValueError('actual original R1 sealed subject differs')
    specs=((db,'get_connection'),(publication,'verify_schema23'),
        (publication,'_read_transaction'),(publication,'_event_rows_data'),(publication,'_cash_receipt_data'),
        (publication,'_full_result_data'),(publication,'_native_source_post_cleanup_clear'),
        (dag,'_read_actual_replay_values_db'),(plan,'digest'))
    proofs=[]
    for module,name in specs:
        fn,proof=_origin(module.__name__,name)
        if getattr(module,name) is not fn or not proof.matches(fn):raise ValueError('actual original R1 owner differs')
        proofs.append((module,name,fn,proof))
    expected_head=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision',
        'previous_v20_revision','previous_resolution_sha256','legacy_input_event_id','new_input_event_id',
        'plan_sha256','event_record_sha256','claim_sha256','resolution_status','resolution_sha256',
        'semantic_sha256','unresolved_num','unresolved_den','admission_id')
    expected_components=('scope_sha256','position_id','native_event_id','revision','consumer_id',
        'consumer_kind','exact_cost_num','exact_cost_den','component_body')
    def constants():
        return (type(publication.HEAD_COLUMNS) is tuple and publication.HEAD_COLUMNS==expected_head
            and type(publication.COMPONENT_COLUMNS) is tuple and publication.COMPONENT_COLUMNS==expected_components
            and money.ALLOCATION_RECEIPT=='futrend_settlement_allocation_read_receipts_v2')
    if not constants():raise ValueError('actual original R1 SQL constants differ')
    operation=event_ref['source_operation_id'];revision=seal_ref[3]
    def snapshot():
        if publication.verify_schema23(conn) is not True:
            raise ValueError('actual original R1 SQL schema required')
        head=conn.execute('SELECT '+','.join(publication.HEAD_COLUMNS)+' FROM main.futrend_allocation_revisions_v4 '
            'WHERE scope_sha256=? AND position_id=? AND native_event_id=? AND revision=?',
            (scope_sha,pid,event_id,revision)).fetchone()
        components=tuple(tuple(row) for row in conn.execute('SELECT '+','.join(publication.COMPONENT_COLUMNS)+
            ' FROM main.futrend_allocation_components_v4 WHERE scope_sha256=? AND position_id=? '
            'AND native_event_id=? AND revision=? ORDER BY consumer_id LIMIT 130',
            (scope_sha,pid,event_id,revision)).fetchall())
        receipt=conn.execute('SELECT receipt_id,source_admission_id,kind,available_lower_ms,available_by_ms,'
            'vector_sha256,original_result_sha256,original_result_root,receipt_body,receipt_sha256 '
            'FROM main.'+money.ALLOCATION_RECEIPT+' WHERE receipt_id=?',(receipt_id,)).fetchone()
        cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
        return None if head is None or receipt is None else (tuple(head),components,tuple(receipt),cookies)
    before=publication._read_transaction(conn,snapshot)
    if before is None:return None
    head,components,receipt,_cookies=before
    if (receipt[9]!=event_ref['allocation_receipt_sha256'] or receipt[6]!=seal_ref[4]
            or receipt[7]!=seal_ref[8]):
        raise ValueError('actual original R1 receipt hash or root differs')
    if receipt[4]>as_of_ms:return None
    source=publication._event_rows_data(conn,scope_sha256=scope_sha,position_id=pid,native_uid=uid,
        operation=operation,event_id=event_id)
    if (source['payment'] is None or source['cash'] is None or source['admission'] is None
            or not source['receipts']):return None
    if source['cash'][0]!=event_ref['cash_record_id'] or source['cash'][4] is not None:
        raise ValueError('actual original R1 native cash identity/legacy ownership differs')
    native=dag._read_actual_replay_values_db(conn,(source['payment'][1],))[0]
    cash,cash_receipt=publication._cash_receipt_data(source,operation=operation,native_uid=uid,
        position_id=pid,native=native)
    if cash_receipt[5]>as_of_ms:return None
    rows=dict(source,head=head,components=components,allocation_receipt=receipt)
    sealed,verified_receipt=publication._full_result_data(conn,rows,cash=cash)
    if (list(sealed['row'])!=seal_ref or verified_receipt!=receipt
            or sealed['result']['entry_id']!=event_ref['entry_id']
            or cash['settle_time_ms']!=event_ref['economic_time_ms']):
        raise ValueError('actual original R1 retained result/receipt differs')
    if publication._read_transaction(conn,snapshot)!=before:
        raise ValueError('actual original R1 retained receipt changed across DATA read')
    again=publication._event_rows_data(conn,scope_sha256=scope_sha,position_id=pid,native_uid=uid,
        operation=operation,event_id=event_id)
    for key in ('payment','cash','admission','receipts'):
        if again[key]!=source[key]:raise ValueError('actual original native cash source changed')
    if (not constants() or not publication._native_source_post_cleanup_clear(conn)
            or any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in proofs)):
        raise ValueError('actual original R1 source or cleanup changed')
    return dict(schema=1,kind='actual_original_r1_receipt_pit_v1',result=sealed['result'],
        result_root=seal_ref[8],result_sha256=seal_ref[4],receipt_id=receipt_id,
        receipt_sha256=receipt[9],available_by_ms=max(receipt[4],cash_receipt[5]),
        as_of_ms=as_of_ms,financial_authority=False)


def read_actual_original_r1_revision_page_db(conn, *, runtime_scope, position_id, event_id,
        after_revision, limit=128):
    """Bounded real original receipt revisions, including those after a cutoff."""
    import sqlite3
    from trading.futrend_cash_batch_plan import digest
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(runtime_scope) is not dict
            or type(position_id) is not str or not position_id or type(event_id) is not str or not event_id
            or type(after_revision) is not int or after_revision<0 or type(limit) is not int or not 1<=limit<=128):
        raise ValueError('actual original R1 revision page subject required')
    scope=digest(runtime_scope)
    rows=conn.execute('SELECT revision,receipt_id,available_by_ms,receipt_sha256 FROM '
        'main.futrend_settlement_allocation_read_receipts_v2 WHERE scope_sha256=? AND position_id=? '
        "AND native_event_id=? AND revision>? AND kind='existing_read_ack_v2' ORDER BY revision LIMIT ?",
        (scope,position_id,event_id,after_revision,limit+1)).fetchall()
    values=[tuple(row) for row in rows[:limit]]
    if any(type(row[0]) is not int or row[0]<=after_revision or type(row[1]) is not int or row[1]<=0
            or type(row[2]) is not int or row[2]<=0 or type(row[3]) is not str or len(row[3])!=64 for row in values):
        raise ValueError('actual original R1 revision receipt differs')
    return dict(rows=values,next_revision=after_revision if not values else values[-1][0],
        has_more=len(rows)>limit,financial_authority=False)


def read_actual_closed_revision_page_db(conn, *, anchor_id, event_id, after_generation, limit=128):
    """Bounded genuine Applied generations and their actual optional witnesses."""
    import sqlite3
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction or type(anchor_id) is not int
            or anchor_id<=0 or type(event_id) is not str or not event_id or type(after_generation) is not int
            or after_generation<0 or type(limit) is not int or not 1<=limit<=128):
        raise ValueError('actual closed Applied revision page subject required')
    rows=conn.execute('SELECT r.applied_generation,r.projection_sha256,w.projection_sha256,w.available_by_ms '
        'FROM main.futrend_native_closed_applied_revisions_v1 r LEFT JOIN '
        'main.futrend_native_closed_applied_witnesses_v1 w ON w.anchor_id=r.anchor_id '
        'AND w.native_event_id=r.native_event_id AND w.applied_generation=r.applied_generation '
        'WHERE r.anchor_id=? AND r.native_event_id=? AND r.applied_generation>? '
        'ORDER BY r.applied_generation LIMIT ?', (anchor_id,event_id,after_generation,limit+1)).fetchall()
    values=[tuple(row) for row in rows[:limit]]
    for index,row in enumerate(values,1):
        if (type(row[0]) is not int or row[0]!=after_generation+index or type(row[1]) is not str
                or len(row[1])!=64 or (row[2] is None)!=(row[3] is None)
                or row[2] is not None and (row[2]!=row[1] or type(row[3]) is not int or row[3]<=0)):
            raise ValueError('actual closed Applied generation/witness differs')
    return dict(rows=values,next_generation=after_generation if not values else values[-1][0],
        has_more=len(rows)>limit,financial_authority=False)


def read_actual_entry_training_pit_db(conn, *, runtime_scope, entry_id, as_of_ms, budget_index,
        max_events=100000, include_collector_readback_v1=False):
    """Qualify one witnessed entry against all actually available PID revisions.

    Every SQL operation is a bounded page in its own read snapshot. A missing
    witness, pending current inventory, late event, unqualified R1 component,
    or newer as-of receipt leaves this entry unknown; no value is invented.
    """
    if type(include_collector_readback_v1) is not bool:
        raise ValueError('exact collector readback opt-in required')
    from copy import deepcopy
    import sqlite3,sys
    from fractions import Fraction
    from core import database as db, clock as original_clock
    from core import futrend_cash_publication_sql_v1 as publication
    from core import futrend_cash_day_v4 as day, futrend_entry_finance_seal_v1 as seal
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_native_terminal_v1 as terminal, futrend_allocation_dag_sql_v1 as dag
    from core import native_cash_price_receipt_v4 as price_owner
    from trading import funding_allocation_v3_r1 as r1, futrend_cash_batch_plan as plan
    from trading import original_futrend_training as trainer
    from trading.native_training_qualification import _origin
    charge,charge_proof=_origin(trainer.__name__,'_Index.charge')
    check,check_proof=_origin(trainer.__name__,'_Index.check')
    caller,caller_proof=_origin(trainer.__name__,'_cashflows_closed_finance_pit')
    frame=sys._getframe(1)
    try:
        if (frame.f_code is not caller.__code__ or frame.f_globals is not caller.__globals__
                or frame.f_locals.get('index') is not budget_index or not caller_proof.matches(caller)):
            raise ValueError('actual original training finance caller required')
    finally:del frame
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or db.get_connection() is not conn
            or type(runtime_scope) is not dict or type(entry_id) is not str or not entry_id
            or type(as_of_ms) is not int or as_of_ms<=0 or type(max_events) is not int or not 1<=max_events<=100000
            or type(budget_index) is not trainer._Index or budget_index.finance_connection is not conn
            or conn.row_factory is not getattr(budget_index,'_finance_row_factory',None)
            or budget_index.cutoff!=as_of_ms or trainer._Index.charge is not charge
            or trainer._Index.check is not check or not charge_proof.matches(charge) or not check_proof.matches(check)):
        raise ValueError('actual idle entry training PIT connection/subject/budget required')
    probe,probe_pin=_origin(day.__name__,'_actual_day_schema27_db')
    tx,tx_pin=_origin(publication.__name__,'_read_transaction')
    if (probe is not day._actual_day_schema27_db or not probe_pin.matches(probe)
            or tx is not publication._read_transaction or not tx_pin.matches(tx)):
        raise ValueError('actual training version selector source differs')
    selected=tx(conn,lambda:probe(conn))
    if not probe_pin.matches(probe) or not tx_pin.matches(tx):raise ValueError('actual training selector changed')
    if selected:
        reader,reader_pin=_origin(__name__,'read_actual_entry_training_pit_v2_db')
        if reader is not read_actual_entry_training_pit_v2_db or not reader_pin.matches(reader):
            raise ValueError('actual training V2 reader source differs')
        try:
            return reader(conn,runtime_scope=runtime_scope,entry_id=entry_id,as_of_ms=as_of_ms,
                budget_index=budget_index,max_events=max_events,
                include_collector_readback_v1=include_collector_readback_v1)
        finally:
            if reader is not read_actual_entry_training_pit_v2_db or not reader_pin.matches(reader):
                raise ValueError('actual training V2 reader source changed')
    def budget():check(budget_index)
    def account(value):charge(budget_index,len(plan.canonical(value,262144)))
    budget()
    specs=((publication,'_read_transaction'),(publication,'_native_source_post_cleanup_clear'),
        (publication,'prepare_retained_native_price_binding_db'),(price_owner,'read_actual_native_v4_receipt'),
        (day,'prepare_actual_entry_audit_pit_db'),(day,'entry_audit_prepared_data'),
        (day,'assert_actual_entry_audit_pit_db'),(day,'read_actual_entry_audit_event_page_db'),
        (seal,'read_actual_entry_finance_header_db'),(seal,'read_actual_entry_finance_event_page_db'),
        (inventory,'read_actual_inventory_window_db'),(terminal,'read_actual_native_terminal_anchor_db'),
        (publication,'_prepare_certified_totals_db'),(publication,'_certified_totals_db'),
        (dag,'_read_actual_replay_values_db'),
        (day,'_complete_entry_physical_quantity_data'),(r1,'decimal_fraction'),
        (sys.modules[__name__],'read_actual_trade_closed_generation_pit_db'),
        (sys.modules[__name__],'read_actual_original_r1_receipt_pit_db'),
        (sys.modules[__name__],'read_actual_original_r1_revision_page_db'),
        (sys.modules[__name__],'read_actual_closed_revision_page_db'),
        (original_clock,'availability_time_interval_ms'),(r1,'rational'),(r1,'pack'),(plan,'canonical'))
    proofs=[]
    for module,name in specs:
        fn,proof=_origin(module.__name__,name)
        if getattr(module,name) is not fn or not proof.matches(fn):raise ValueError('actual entry training owner differs')
        proofs.append((module,name,fn,proof))
    if r1.OPEN!='@open':raise ValueError('actual entry training OPEN identity differs')
    clock=original_clock.availability_time_interval_ms()
    if (type(clock) is not tuple or len(clock)!=2 or any(type(x) is not int for x in clock)
            or not 0<clock[0]<=clock[1] or as_of_ms>clock[1]):return None
    historical=publication._read_transaction(conn,lambda:seal.read_actual_entry_finance_header_db(
        conn,runtime_scope=runtime_scope,entry_id=entry_id,as_of_ms=as_of_ms))
    if historical is None:return None
    header=historical['header'];finished=historical['seal'];run=historical['run_sha256']
    entry=header.get('entry_projection');window=header.get('economic_window');coverage=header.get('coverage')
    if (type(entry) is not dict or entry.get('scope')!=runtime_scope or entry.get('entry_id')!=entry_id
            or entry.get('price_quantity_complete') is not True or type(window) is not dict
            or type(coverage) is not dict or coverage.get('qualified') is not True):
        raise ValueError('actual retained entry price/coverage subject differs')
    actual_window=publication._read_transaction(conn,lambda:inventory.read_actual_inventory_window_db(conn,
        runtime_scope=runtime_scope,operation_id=coverage['operation_id'],as_of_ms=as_of_ms))
    if (actual_window is None or actual_window.get('server_snapshot_atomicity_verified') is not True
            or actual_window.get('historical_retention_verified') is not True):
        # Two equal observations alone do not establish venue retention or an
        # atomic historical inventory. No complete training label follows.
        return None
    if (actual_window['completion']['native_uid_sha256']!=coverage['native_uid_sha256']
            or actual_window['available_by_ms']>as_of_ms):
        raise ValueError('actual entry inventory UID/witness differs')
    first,last=window.get('entry_open_ms'),window.get('terminal_fill_ms')
    retained_inventory=header.get('event_inventory')
    if (type(first) is not int or type(last) is not int or not 0<first<=last
            or coverage.get('covered_from_ms')>first or coverage.get('covered_until_ms')<last
            or type(finished.get('event_count')) is not int or not 0<=finished['event_count']<=max_events
            or type(retained_inventory) is not dict
            or retained_inventory.get('event_count')!=finished['event_count']
            or finished['source_available_by_ms']<max(entry['available_by_ms'],coverage['available_by_ms'])):
        return None
    prepared=day.prepare_actual_entry_audit_pit_db(conn,runtime_scope=runtime_scope,entry_id=entry_id,as_of_ms=clock[1])
    current=day.entry_audit_prepared_data(prepared)
    if not current['audit_complete'] or current['position_id']!=header['position_id']:
        return None
    # The persisted witnessed event prefix is lexicographic by native event ID.
    recorded={};number=0;chain=run;last_id=None
    while number<finished['event_count']:
        budget()
        page=publication._read_transaction(conn,lambda:seal.read_actual_entry_finance_event_page_db(
            conn,run_sha256=run,after_number=number,previous_sha256=chain,limit=128))
        values=page['events']
        if not values or len(recorded)+len(values)>max_events:raise ValueError('actual witnessed event prefix incomplete')
        for value in values:
            account(value)
            identity=value['event_id']
            if (identity in recorded or last_id is not None and identity<=last_id
                    or type(value.get('available_by_ms')) is not int
                    or value['available_by_ms']>finished['source_available_by_ms']):
                raise ValueError('actual witnessed entry event order/availability differs')
            recorded[identity]=value;last_id=identity
        number=page['next_number'];chain=page['chain_sha256']
    if (number!=finished['event_count'] or chain!=finished['event_chain_sha256']
            or last_id!=retained_inventory.get('pass_highwater')):
        raise ValueError('actual witnessed entry event seal differs')
    expected=current['event_inventory']['event_count'];high=current['event_inventory']['pass_highwater']
    if type(expected) is not int or not 0<=expected<=max_events:return None
    scanned=0;cursor=None;current_events={}
    while True:
        budget()
        page=publication._read_transaction(conn,lambda:day.read_actual_entry_audit_event_page_db(
            conn,prepared=prepared,after_event_id=cursor,limit=128))
        if page['expected_event_count']!=expected or page['pass_highwater']!=high:
            raise ValueError('actual current PID event keyset changed')
        values=page['rows'];scanned+=len(values)
        if scanned>expected or scanned>max_events:raise ValueError('actual current PID event count exceeds seal')
        for value in values:
            account(value['event'])
            first_seen=value['inventory_first_available_by_ms'];identity=value['event_id']
            if type(first_seen) is not int or first_seen<=0 or identity in current_events:
                raise ValueError('actual current PID event availability differs')
            if first_seen<=as_of_ms:current_events[identity]=value
        cursor=page['next_event_id']
        if not page['has_more']:break
        if not values:raise ValueError('actual current PID event cursor stalled')
    if scanned!=expected or (scanned and cursor!=high):raise ValueError('actual current PID event prefix incomplete')
    if set(current_events)!=set(recorded):return None
    members=entry.get('members');anchor_ref=header.get('anchor')
    if (type(members) is not list or not 1<=len(members)<=128 or type(anchor_ref) is not dict
            or type(anchor_ref.get('symbol')) is not str):return None
    def read_anchor():
        return terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,
            symbol=anchor_ref['symbol'],entry_id=entry_id)
    anchor=publication._read_transaction(conn,read_anchor)
    if (anchor is None or anchor['anchor_id']!=anchor_ref['anchor_id']
            or anchor['anchor_payload_sha256']!=anchor_ref['anchor_payload_sha256']
            or anchor['publication_sha256']!=anchor_ref['publication_sha256']
            or anchor['completion_root']!=anchor_ref['completion_root']
            or anchor['checkpoint_sha256']!=anchor_ref['checkpoint_sha256']
            or anchor['totals_root']!=anchor_ref['totals_root'] or anchor['position_id']!=header['position_id']
            or anchor['final_native_fill_ms']!=last or anchor['funding_until_ms']<last
            or anchor['source_available_by_ms']>historical['available_by_ms']):
        raise ValueError('actual witnessed terminal anchor differs')
    anchor_prepared=publication._prepare_certified_totals_db(conn,anchor['publication_sha256'])
    anchor_data=anchor_prepared.data
    if (anchor_data['header']['scope']!=runtime_scope or anchor_data['header']['entry_id']!=entry_id
            or anchor_data['header']['position_id']!=header['position_id']
            or anchor_data['header']['native_account_uid_sha256']!=coverage['native_uid_sha256']
            or anchor_data['header']['source_windows']['funding_until_ms']!=anchor['funding_until_ms']
            or anchor_data['summary']['totals_root']!=anchor['totals_root']):
        raise ValueError('actual entry terminal publication differs')
    def completion_read():
        publication._certified_totals_db(conn,anchor_data,prepared=anchor_prepared)
        row=conn.execute('SELECT completion_root,checkpoint_sha256 FROM main.futrend_cash_publication_completions_v4 '
            'WHERE publication_sha256=?',(anchor['publication_sha256'],)).fetchone()
        return None if row is None else tuple(row)
    completion_row=publication._read_transaction(conn,completion_read)
    if completion_row!=(anchor['completion_root'],anchor['checkpoint_sha256']):
        raise ValueError('actual entry terminal completion differs')
    completion=dag._read_actual_replay_values_db(conn,(anchor['completion_root'],))[0]
    if (type(completion) is not dict or completion.get('schema')!=4
            or completion.get('kind')!='actual_physical_price_completion_v4'
            or completion.get('publication_sha256')!=anchor['publication_sha256']
            or completion.get('publication_root')!=anchor_data['summary']['publication_root']
            or completion.get('totals_root')!=anchor['totals_root']
            or completion.get('checkpoint_sha256')!=anchor['checkpoint_sha256']):
        raise ValueError('actual terminal completion root differs')
    keys=completion.get('physical_trade_keys')
    if type(keys) is not list or len(keys)!=len(members):return None
    expected_keys=[(row['consumer_id'],row['trade_id'],row['original_payload_sha256']) for row in members]
    actual_keys=[]
    for row in keys:
        if (type(row) is not dict or set(row)!={'consumer_id','trade_key'} or type(row['trade_key']) is not dict
                or set(row['trade_key'])!={'trade_id','payload_sha256'}):
            raise ValueError('actual terminal completion trade key differs')
        actual_keys.append((row['consumer_id'],row['trade_key']['trade_id'],row['trade_key']['payload_sha256']))
    if len(set(expected_keys))!=len(members) or actual_keys!=expected_keys:
        raise ValueError('actual terminal completion trade membership differs')
    prices={};consumers={};max_available=historical['available_by_ms'];trade_receipts=[];cash_event_receipts=[]
    for member in members:
        budget()
        if type(member) is not dict:return None
        trade_id=member.get('trade_id');consumer=member.get('consumer_id')
        if (type(trade_id) is not int or trade_id<=0 or type(consumer) is not str or not consumer
                or trade_id in prices or consumer in consumers):
            raise ValueError('actual entry physical trade identity differs')
        binding=publication.prepare_retained_native_price_binding_db(conn,trade_id,runtime_scope)
        read_options={'include_trade37_readback_v1':True} if include_collector_readback_v1 else {}
        price=publication._read_transaction(conn,lambda:price_owner.read_actual_native_v4_receipt(conn,
            runtime_scope=runtime_scope,trade_id=trade_id,publication_prepared=binding,as_of_ms=as_of_ms,**read_options))
        if price is None:return None
        projected=price.get('price_projection',{}).get('row')
        if (price['entry_id']!=entry_id or price['consumer_id']!=consumer
                or price['source_refs']['payload_sha256']!=member.get('original_payload_sha256')
                or type(projected) is not dict or projected.get('identity')!=['trade',str(trade_id)]
                or projected.get('pnl_exact')!=member.get('price_exact')):
            raise ValueError('actual entry original price receipt differs')
        if include_collector_readback_v1:
            readback=price.get('trade37_readback_v1')
            if (type(readback) is not dict or type(readback.get('schema_version')) is not int
                    or readback['schema_version']!=1 or readback.get('kind')!='actual_native_v4_trade37_readback_v1'
                    or readback.get('trade_id')!=trade_id
                    or readback.get('receipt_sha256')!=price['source_refs']['receipt_sha256']
                    or readback.get('account_truth_verified') is not False or readback.get('financial_authority') is not False
                    or readback.get('binding',{}).get('entry_id')!=entry_id
                    or readback['binding'].get('consumer_id')!=consumer
                    or readback['binding'].get('payload_sha256')!=member['original_payload_sha256']):
                raise ValueError('actual original collector trade readback differs')
            account(price);trade_receipts.append(deepcopy(price))
        prices[trade_id]=r1.rational(projected['pnl_exact']);consumers[consumer]=trade_id
        max_available=max(max_available,price['available_by_ms'],member['available_by_ms'])
    if (not day._complete_entry_physical_quantity_data(members,entry['priced_close_quantity_exact'])
            or r1.rational(entry['priced_close_quantity_exact'])
                !=r1.decimal_fraction(anchor['entry_identity']['filled_contracts'],positive=True)):
        return None
    def later_original(pid,event,revision):
        cursor=revision
        while True:
            budget()
            page=publication._read_transaction(conn,lambda:read_actual_original_r1_revision_page_db(conn,
                runtime_scope=runtime_scope,position_id=pid,event_id=event,after_revision=cursor,limit=128))
            if any(row[2]<=as_of_ms for row in page['rows']):return True
            if not page['has_more']:return False
            cursor=page['next_revision']
    def later_closed(anchor,event,generation):
        cursor=generation
        while True:
            budget()
            page=publication._read_transaction(conn,lambda:read_actual_closed_revision_page_db(conn,
                anchor_id=anchor,event_id=event,after_generation=cursor,limit=128))
            if any(row[3] is not None and row[3]<=as_of_ms for row in page['rows']):return True
            if not page['has_more']:return False
            cursor=page['next_generation']
    expenses={consumer:Fraction(0) for consumer in consumers}
    for event_id in sorted(recorded):
        budget()
        saved=recorded[event_id];reference=saved['event'];now=current_events[event_id]['event']
        if (type(reference) is not dict or type(now) is not dict
                or saved['inventory_first_available_by_ms']!=current_events[event_id]['inventory_first_available_by_ms']):
            raise ValueError('actual historical PID event provenance differs')
        economic=reference.get('economic_time_ms')
        if type(economic) is not int or economic<=0 or economic>as_of_ms:return None
        # Settlement can arrive after terminal close. Its original R1 consumer
        # binding, not the close timestamp, decides whether it affects Entry.
        kind=saved['evidence_kind'];current_kind=now.get('evidence_kind')
        if (kind=='original_claim_r1_v4' and current_kind not in ('original_claim_r1_v4','native_closed_applied_v1')
                or kind=='native_closed_applied_v1' and (current_kind!='native_closed_applied_v1'
                    or now.get('closed_anchor_id')!=reference.get('closed_anchor_id'))):
            return None
        if kind=='original_claim_r1_v4':
            original=reference.get('original_result_seal')
            if type(original) is not list or len(original)!=10:return None
            if later_original(header['position_id'],event_id,original[3]):return None
            closed_anchor_id=now.get('closed_anchor_id')
            if closed_anchor_id is not None and later_closed(closed_anchor_id,event_id,0):return None
            event=read_actual_original_r1_receipt_pit_db(conn,runtime_scope=runtime_scope,event_id=event_id,
                event_ref=reference,as_of_ms=as_of_ms)
            if event is None:return None
            result=event['result'];available=event['available_by_ms']
        elif kind=='native_closed_applied_v1':
            closed_anchor_id=reference.get('closed_anchor_id');generation=reference.get('closed_generation')
            if type(closed_anchor_id) is not int or type(generation) is not int or generation<=0:return None
            if later_closed(closed_anchor_id,event_id,generation):return None
            event=read_actual_trade_closed_generation_pit_db(conn,runtime_scope=runtime_scope,
                trade_id=members[0]['trade_id'],anchor_id=closed_anchor_id,native_event_id=event_id,
                after_generation=generation-1,as_of_ms=as_of_ms)
            if event.get('status')!='observed_component':return None
            if event['closed_projection_sha256']!=reference.get('applied_projection_sha256'):return None
            result=dict(entry_id=event['entry_id'],components=event['components'],unresolved=event['unresolved'],
                status=event['resolution_status'],legacy_conflicts=event['legacy_conflicts'],
                budget=dict(exhaustive=event['exhaustive']))
            available=event['available_by_ms']
        else:return None
        if (result.get('entry_id')!=entry_id or result.get('status')!='computed_unique'
                or result.get('legacy_conflicts') or result.get('budget',{}).get('exhaustive') is not True
                or result.get('unresolved',{}).get('members')
                or r1.rational(result['unresolved']['exact_cost'])!=0):return None
        vector={item['consumer_id']:item for item in result['components']}
        if len(vector)!=len(result['components']) or set(vector)!=set(consumers)|{r1.OPEN}:return None
        if vector[r1.OPEN]['kind']!='open' or vector[r1.OPEN]['exact_cost'] is None                 or r1.rational(vector[r1.OPEN]['exact_cost'])!=0:return None
        for consumer in consumers:
            component=vector[consumer]
            if component.get('kind')!='trade' or component.get('exact_cost') is None:return None
            expenses[consumer]+=r1.rational(component['exact_cost'])
        if include_collector_readback_v1:
            account(saved);account(now);account(event)
            cash_event_receipts.append(dict(event_id=event_id,evidence_kind=kind,
                witnessed_event=deepcopy(saved),current_event_reference=deepcopy(now),receipt=deepcopy(event)))
        max_available=max(max_available,available,saved['available_by_ms'])
    if max_available>as_of_ms:return None
    publication._read_transaction(conn,lambda:day.assert_actual_entry_audit_pit_db(conn,prepared=prepared))
    if (publication._read_transaction(conn,read_anchor)!=anchor
            or publication._read_transaction(conn,completion_read)!=completion_row):
        raise ValueError('actual historical terminal anchor/completion changed')
    if (r1.OPEN!='@open' or conn.row_factory is not getattr(budget_index,'_finance_row_factory',None)
            or trainer._Index.charge is not charge or trainer._Index.check is not check
            or not charge_proof.matches(charge) or not check_proof.matches(check)
            or not publication._native_source_post_cleanup_clear(conn)
            or any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in proofs)):
        raise ValueError('actual entry training source or cleanup changed')
    result=dict(schema=1,kind='actual_entry_training_finance_pit_v1',scope=runtime_scope,entry_id=entry_id,
        position_id=header['position_id'],as_of_ms=as_of_ms,available_by_ms=max_available,
        seal_sha256=historical['witness']['seal_sha256'],run_sha256=run,members=members,
        trade_net_exact={str(trade):r1.pack(prices[trade]-expenses[consumer])
            for consumer,trade in consumers.items()},entry_inventory_complete=True,financial_authority=False)
    if include_collector_readback_v1:
        from trading.futures_physical_close_pending import FIELD
        producer_row=anchor_data['header']['producer_row']
        account({key:value for key,value in producer_row.items() if key!=FIELD})
        carrier=producer_row[FIELD]
        account({key:value for key,value in carrier.items() if key!='fragments'})
        for fragment in carrier['fragments']:account(fragment)
        account(anchor);account(completion['physical_trade_keys'])
        result['collector_readback_v1']=dict(schema_version=1,
            kind='actual_entry_training_collector_readback_v1',scope=dict(runtime_scope),entry_id=entry_id,
            position_id=header['position_id'],trade_receipts=trade_receipts,cash_event_receipts=cash_event_receipts,
            native_terminal_anchor=deepcopy(anchor),producer_row=deepcopy(producer_row),
            physical_trade_keys=deepcopy(completion['physical_trade_keys']),
            publication_sha256=anchor['publication_sha256'],physical_set_sha256=anchor_data['header']['physical_set_sha256'],
            completion_root=anchor['completion_root'],checkpoint_sha256=anchor['checkpoint_sha256'],
            totals_root=anchor['totals_root'],account_truth_verified=False,financial_authority=False)
        if (not publication._native_source_post_cleanup_clear(conn)
                or any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in proofs)):
            raise ValueError('actual collector source or cleanup changed')
    return result



def read_actual_entry_training_pit_v2_db(conn, *, runtime_scope, entry_id, as_of_ms, budget_index,
        max_events=100000, include_collector_readback_v1=False):
    """Qualify one witnessed entry against all actually available PID revisions.

    Every SQL operation is a bounded page in its own read snapshot. A missing
    witness, pending current inventory, late event, unqualified R1 component,
    or newer as-of receipt leaves this entry unknown; no value is invented.
    """
    if type(include_collector_readback_v1) is not bool:
        raise ValueError('exact collector readback opt-in required')
    from copy import deepcopy
    import sqlite3,sys
    from fractions import Fraction
    from core import database as db, clock as original_clock
    from core import futrend_cash_publication_sql_v1 as publication
    from core import futrend_cash_day_v4 as day, futrend_entry_finance_seal_v1 as seal
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_native_terminal_v1 as terminal, futrend_allocation_dag_sql_v1 as dag
    from core import native_cash_price_receipt_v4 as price_owner
    from trading import funding_allocation_v3_r1 as r1, futrend_cash_batch_plan as plan
    from trading import original_futrend_training as trainer
    from trading.native_training_qualification import _origin
    charge,charge_proof=_origin(trainer.__name__,'_Index.charge')
    check,check_proof=_origin(trainer.__name__,'_Index.check')
    caller,caller_proof=_origin(trainer.__name__,'_cashflows_closed_finance_pit')
    parent=sys._getframe(1)
    try:
        if (parent.f_code is not read_actual_entry_training_pit_db.__code__
                or parent.f_globals is not globals() or parent.f_locals.get('conn') is not conn
                or parent.f_locals.get('budget_index') is not budget_index
                or parent.f_locals.get('include_collector_readback_v1') is not include_collector_readback_v1):
            raise ValueError('actual training V2 dispatcher required')
    finally:del parent
    frame=sys._getframe(2)
    try:
        if (frame.f_code is not caller.__code__ or frame.f_globals is not caller.__globals__
                or frame.f_locals.get('index') is not budget_index or not caller_proof.matches(caller)):
            raise ValueError('actual original training finance caller required')
    finally:del frame
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or db.get_connection() is not conn
            or type(runtime_scope) is not dict or type(entry_id) is not str or not entry_id
            or type(as_of_ms) is not int or as_of_ms<=0 or type(max_events) is not int or not 1<=max_events<=100000
            or type(budget_index) is not trainer._Index or budget_index.finance_connection is not conn
            or conn.row_factory is not getattr(budget_index,'_finance_row_factory',None)
            or budget_index.cutoff!=as_of_ms or trainer._Index.charge is not charge
            or trainer._Index.check is not check or not charge_proof.matches(charge) or not check_proof.matches(check)):
        raise ValueError('actual idle entry training PIT connection/subject/budget required')
    def budget():check(budget_index)
    def account(value):charge(budget_index,len(plan.canonical(value,262144)))
    budget()
    specs=((publication,'_read_transaction'),(publication,'_native_source_post_cleanup_clear'),
        (publication,'prepare_retained_native_price_binding_db'),(price_owner,'read_actual_native_v4_receipt'),
        (day,'prepare_actual_entry_audit_pit_v2_db'),(day,'entry_audit_prepared_v2_data'),
        (day,'assert_actual_entry_audit_pit_v2_db'),(day,'read_actual_entry_audit_event_page_v2_db'),
        (seal,'read_actual_entry_finance_header_v2_db'),(seal,'read_actual_entry_finance_event_page_v2_db'),
        (inventory,'read_actual_inventory_window_db'),(terminal,'read_actual_native_terminal_anchor_db'),
        (publication,'_prepare_certified_totals_db'),(publication,'_certified_totals_db'),
        (dag,'_read_actual_replay_values_db'),
        (day,'_complete_entry_physical_quantity_data'),(r1,'decimal_fraction'),
        (sys.modules[__name__],'read_actual_trade_closed_generation_pit_db'),
        (sys.modules[__name__],'read_actual_original_r1_receipt_pit_db'),
        (sys.modules[__name__],'read_actual_original_r1_revision_page_db'),
        (sys.modules[__name__],'read_actual_closed_revision_page_db'),
        (original_clock,'availability_time_interval_ms'),(r1,'rational'),(r1,'pack'),(plan,'canonical'))
    proofs=[]
    for module,name in specs:
        fn,proof=_origin(module.__name__,name)
        if getattr(module,name) is not fn or not proof.matches(fn):raise ValueError('actual entry training owner differs')
        proofs.append((module,name,fn,proof))
    if r1.OPEN!='@open':raise ValueError('actual entry training OPEN identity differs')
    clock=original_clock.availability_time_interval_ms()
    if (type(clock) is not tuple or len(clock)!=2 or any(type(x) is not int for x in clock)
            or not 0<clock[0]<=clock[1] or as_of_ms>clock[1]):return None
    historical=publication._read_transaction(conn,lambda:seal.read_actual_entry_finance_header_v2_db(
        conn,runtime_scope=runtime_scope,entry_id=entry_id,as_of_ms=as_of_ms))
    if historical is None:return None
    header=historical['header'];finished=historical['seal'];run=historical['run_sha256']
    entry=header.get('entry_projection');window=header.get('economic_window');coverage=header.get('coverage')
    if (type(entry) is not dict or entry.get('scope')!=runtime_scope or entry.get('entry_id')!=entry_id
            or entry.get('price_quantity_complete') is not True or type(window) is not dict
            or type(coverage) is not dict or coverage.get('qualified') is not True):
        raise ValueError('actual retained entry price/coverage subject differs')
    actual_window=publication._read_transaction(conn,lambda:inventory.read_actual_inventory_window_db(conn,
        runtime_scope=runtime_scope,operation_id=coverage['operation_id'],as_of_ms=as_of_ms))
    if (actual_window is None or actual_window.get('server_snapshot_atomicity_verified') is not True
            or actual_window.get('historical_retention_verified') is not True):
        # Two equal observations alone do not establish venue retention or an
        # atomic historical inventory. No complete training label follows.
        return None
    if (actual_window['completion']['native_uid_sha256']!=coverage['native_uid_sha256']
            or actual_window['available_by_ms']>as_of_ms):
        raise ValueError('actual entry inventory UID/witness differs')
    first,last=window.get('entry_open_ms'),window.get('terminal_fill_ms')
    retained_inventory=header.get('event_inventory')
    if (type(first) is not int or type(last) is not int or not 0<first<=last
            or coverage.get('covered_from_ms')>first or coverage.get('covered_until_ms')<last
            or type(finished.get('event_count')) is not int or not 0<=finished['event_count']<=max_events
            or type(retained_inventory) is not dict
            or retained_inventory.get('event_count')!=finished['event_count']
            or finished['source_available_by_ms']<max(entry['available_by_ms'],coverage['available_by_ms'])):
        return None
    prepared=day.prepare_actual_entry_audit_pit_v2_db(conn,runtime_scope=runtime_scope,entry_id=entry_id,as_of_ms=clock[1])
    current=day.entry_audit_prepared_v2_data(prepared)
    if not current['audit_complete'] or current['position_id']!=header['position_id']:
        return None
    # New reverse-linked immutable computation pages. Every page is bounded;
    # the original budget accounts every decoded event, no prefix is skipped.
    recorded={};number=0;cursor=None;end_number=finished['event_count'];upper_id=None;highest=None
    while True:
        budget()
        page=publication._read_transaction(conn,lambda:seal.read_actual_entry_finance_event_page_v2_db(
            conn,computation_root=run,cursor_root=cursor,expected_end_number=end_number))
        values=page['events']
        if end_number and not values:raise ValueError('actual V2 witnessed prefix stalled')
        if len(recorded)+len(values)>max_events:raise ValueError('actual V2 witnessed prefix exceeds budget')
        if values and upper_id is not None and values[-1]['event_id']>=upper_id:
            raise ValueError('actual V2 reverse event page order differs')
        if values and highest is None:highest=values[-1]['event_id']
        for value in values:
            account(value);identity=value['event_id']
            available=max(value['inventory_first_available_by_ms'],value['available_by_ms'] or 0)
            if identity in recorded or available>finished['source_available_by_ms']:
                raise ValueError('actual V2 event identity/availability differs')
            # The original finance resolver requires the witnessed effective
            # availability, including real UNKNOWN component observations.
            recorded[identity]=dict(value,available_by_ms=available)
        number+=len(values)
        if values:upper_id=values[0]['event_id']
        if page['next_end_number']==0:break
        if page['next_end_number']>=end_number:raise ValueError('actual V2 reverse prefix did not advance')
        cursor=page['next_cursor_root'];end_number=page['next_end_number']
    if number!=finished['event_count'] or highest!=retained_inventory['pass_highwater']:
        raise ValueError('actual V2 complete event prefix differs')
    expected=current['event_inventory']['event_count'];high=current['event_inventory']['pass_highwater']
    if type(expected) is not int or not 0<=expected<=max_events:return None
    scanned=0;cursor=None;current_events={}
    while True:
        budget()
        page=publication._read_transaction(conn,lambda:day.read_actual_entry_audit_event_page_v2_db(
            conn,prepared=prepared,after_event_id=cursor,limit=128))
        if page['expected_event_count']!=expected or page['pass_highwater']!=high:
            raise ValueError('actual current PID event keyset changed')
        values=page['rows'];scanned+=len(values)
        if scanned>expected or scanned>max_events:raise ValueError('actual current PID event count exceeds seal')
        for value in values:
            account(value['event'])
            first_seen=value['inventory_first_available_by_ms'];identity=value['event_id']
            if type(first_seen) is not int or first_seen<=0 or identity in current_events:
                raise ValueError('actual current PID event availability differs')
            if first_seen<=as_of_ms:current_events[identity]=value
        cursor=page['next_event_id']
        if not page['has_more']:break
        if not values:raise ValueError('actual current PID event cursor stalled')
    if scanned!=expected or (scanned and cursor!=high):raise ValueError('actual current PID event prefix incomplete')
    if set(current_events)!=set(recorded):return None
    members=entry.get('members');anchor_ref=header.get('anchor')
    if (type(members) is not list or not 1<=len(members)<=128 or type(anchor_ref) is not dict
            or type(anchor_ref.get('symbol')) is not str):return None
    def read_anchor():
        return terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,
            symbol=anchor_ref['symbol'],entry_id=entry_id)
    anchor=publication._read_transaction(conn,read_anchor)
    if (anchor is None or anchor['anchor_id']!=anchor_ref['anchor_id']
            or anchor['anchor_payload_sha256']!=anchor_ref['anchor_payload_sha256']
            or anchor['publication_sha256']!=anchor_ref['publication_sha256']
            or anchor['completion_root']!=anchor_ref['completion_root']
            or anchor['checkpoint_sha256']!=anchor_ref['checkpoint_sha256']
            or anchor['totals_root']!=anchor_ref['totals_root'] or anchor['position_id']!=header['position_id']
            or anchor['final_native_fill_ms']!=last or anchor['funding_until_ms']<last
            or anchor['source_available_by_ms']>historical['available_by_ms']):
        raise ValueError('actual witnessed terminal anchor differs')
    anchor_prepared=publication._prepare_certified_totals_db(conn,anchor['publication_sha256'])
    anchor_data=anchor_prepared.data
    if (anchor_data['header']['scope']!=runtime_scope or anchor_data['header']['entry_id']!=entry_id
            or anchor_data['header']['position_id']!=header['position_id']
            or anchor_data['header']['native_account_uid_sha256']!=coverage['native_uid_sha256']
            or anchor_data['header']['source_windows']['funding_until_ms']!=anchor['funding_until_ms']
            or anchor_data['summary']['totals_root']!=anchor['totals_root']):
        raise ValueError('actual entry terminal publication differs')
    def completion_read():
        publication._certified_totals_db(conn,anchor_data,prepared=anchor_prepared)
        row=conn.execute('SELECT completion_root,checkpoint_sha256 FROM main.futrend_cash_publication_completions_v4 '
            'WHERE publication_sha256=?',(anchor['publication_sha256'],)).fetchone()
        return None if row is None else tuple(row)
    completion_row=publication._read_transaction(conn,completion_read)
    if completion_row!=(anchor['completion_root'],anchor['checkpoint_sha256']):
        raise ValueError('actual entry terminal completion differs')
    completion=dag._read_actual_replay_values_db(conn,(anchor['completion_root'],))[0]
    if (type(completion) is not dict or completion.get('schema')!=4
            or completion.get('kind')!='actual_physical_price_completion_v4'
            or completion.get('publication_sha256')!=anchor['publication_sha256']
            or completion.get('publication_root')!=anchor_data['summary']['publication_root']
            or completion.get('totals_root')!=anchor['totals_root']
            or completion.get('checkpoint_sha256')!=anchor['checkpoint_sha256']):
        raise ValueError('actual terminal completion root differs')
    keys=completion.get('physical_trade_keys')
    if type(keys) is not list or len(keys)!=len(members):return None
    expected_keys=[(row['consumer_id'],row['trade_id'],row['original_payload_sha256']) for row in members]
    actual_keys=[]
    for row in keys:
        if (type(row) is not dict or set(row)!={'consumer_id','trade_key'} or type(row['trade_key']) is not dict
                or set(row['trade_key'])!={'trade_id','payload_sha256'}):
            raise ValueError('actual terminal completion trade key differs')
        actual_keys.append((row['consumer_id'],row['trade_key']['trade_id'],row['trade_key']['payload_sha256']))
    if len(set(expected_keys))!=len(members) or actual_keys!=expected_keys:
        raise ValueError('actual terminal completion trade membership differs')
    prices={};consumers={};max_available=historical['available_by_ms'];trade_receipts=[];cash_event_receipts=[]
    for member in members:
        budget()
        if type(member) is not dict:return None
        trade_id=member.get('trade_id');consumer=member.get('consumer_id')
        if (type(trade_id) is not int or trade_id<=0 or type(consumer) is not str or not consumer
                or trade_id in prices or consumer in consumers):
            raise ValueError('actual entry physical trade identity differs')
        binding=publication.prepare_retained_native_price_binding_db(conn,trade_id,runtime_scope)
        read_options={'include_trade37_readback_v1':True} if include_collector_readback_v1 else {}
        price=publication._read_transaction(conn,lambda:price_owner.read_actual_native_v4_receipt(conn,
            runtime_scope=runtime_scope,trade_id=trade_id,publication_prepared=binding,as_of_ms=as_of_ms,**read_options))
        if price is None:return None
        projected=price.get('price_projection',{}).get('row')
        if (price['entry_id']!=entry_id or price['consumer_id']!=consumer
                or price['source_refs']['payload_sha256']!=member.get('original_payload_sha256')
                or type(projected) is not dict or projected.get('identity')!=['trade',str(trade_id)]
                or projected.get('pnl_exact')!=member.get('price_exact')):
            raise ValueError('actual entry original price receipt differs')
        if include_collector_readback_v1:
            readback=price.get('trade37_readback_v1')
            if (type(readback) is not dict or type(readback.get('schema_version')) is not int
                    or readback['schema_version']!=1 or readback.get('kind')!='actual_native_v4_trade37_readback_v1'
                    or readback.get('trade_id')!=trade_id
                    or readback.get('receipt_sha256')!=price['source_refs']['receipt_sha256']
                    or readback.get('account_truth_verified') is not False or readback.get('financial_authority') is not False
                    or readback.get('binding',{}).get('entry_id')!=entry_id
                    or readback['binding'].get('consumer_id')!=consumer
                    or readback['binding'].get('payload_sha256')!=member['original_payload_sha256']):
                raise ValueError('actual original collector trade readback differs')
            account(price);trade_receipts.append(deepcopy(price))
        prices[trade_id]=r1.rational(projected['pnl_exact']);consumers[consumer]=trade_id
        max_available=max(max_available,price['available_by_ms'],member['available_by_ms'])
    if (not day._complete_entry_physical_quantity_data(members,entry['priced_close_quantity_exact'])
            or r1.rational(entry['priced_close_quantity_exact'])
                !=r1.decimal_fraction(anchor['entry_identity']['filled_contracts'],positive=True)):
        return None
    def later_original(pid,event,revision):
        cursor=revision
        while True:
            budget()
            page=publication._read_transaction(conn,lambda:read_actual_original_r1_revision_page_db(conn,
                runtime_scope=runtime_scope,position_id=pid,event_id=event,after_revision=cursor,limit=128))
            if any(row[2]<=as_of_ms for row in page['rows']):return True
            if not page['has_more']:return False
            cursor=page['next_revision']
    def later_closed(anchor,event,generation):
        cursor=generation
        while True:
            budget()
            page=publication._read_transaction(conn,lambda:read_actual_closed_revision_page_db(conn,
                anchor_id=anchor,event_id=event,after_generation=cursor,limit=128))
            if any(row[3] is not None and row[3]<=as_of_ms for row in page['rows']):return True
            if not page['has_more']:return False
            cursor=page['next_generation']
    expenses={consumer:Fraction(0) for consumer in consumers}
    for event_id in sorted(recorded):
        budget()
        saved=recorded[event_id];reference=saved['event'];now=current_events[event_id]['event']
        if (type(reference) is not dict or type(now) is not dict
                or saved['inventory_first_available_by_ms']!=current_events[event_id]['inventory_first_available_by_ms']):
            raise ValueError('actual historical PID event provenance differs')
        economic=reference.get('economic_time_ms')
        if type(economic) is not int or economic<=0 or economic>as_of_ms:return None
        # Settlement can arrive after terminal close. Its original R1 consumer
        # binding, not the close timestamp, decides whether it affects Entry.
        kind=saved['evidence_kind'];current_kind=now.get('evidence_kind')
        if (kind=='original_claim_r1_v4' and current_kind not in ('original_claim_r1_v4','native_closed_applied_v1')
                or kind=='native_closed_applied_v1' and (current_kind!='native_closed_applied_v1'
                    or now.get('closed_anchor_id')!=reference.get('closed_anchor_id'))):
            return None
        if kind=='original_claim_r1_v4':
            original=reference.get('original_result_seal')
            if type(original) is not list or len(original)!=10:return None
            if later_original(header['position_id'],event_id,original[3]):return None
            closed_anchor_id=now.get('closed_anchor_id')
            if closed_anchor_id is not None and later_closed(closed_anchor_id,event_id,0):return None
            event=read_actual_original_r1_receipt_pit_db(conn,runtime_scope=runtime_scope,event_id=event_id,
                event_ref=reference,as_of_ms=as_of_ms)
            if event is None:return None
            result=event['result'];available=event['available_by_ms']
        elif kind=='native_closed_applied_v1':
            closed_anchor_id=reference.get('closed_anchor_id');generation=reference.get('closed_generation')
            if type(closed_anchor_id) is not int or type(generation) is not int or generation<=0:return None
            if later_closed(closed_anchor_id,event_id,generation):return None
            event=read_actual_trade_closed_generation_pit_db(conn,runtime_scope=runtime_scope,
                trade_id=members[0]['trade_id'],anchor_id=closed_anchor_id,native_event_id=event_id,
                after_generation=generation-1,as_of_ms=as_of_ms)
            if event.get('status')!='observed_component':return None
            if event['closed_projection_sha256']!=reference.get('applied_projection_sha256'):return None
            result=dict(entry_id=event['entry_id'],components=event['components'],unresolved=event['unresolved'],
                status=event['resolution_status'],legacy_conflicts=event['legacy_conflicts'],
                budget=dict(exhaustive=event['exhaustive']))
            available=event['available_by_ms']
        else:return None
        if (result.get('entry_id')!=entry_id or result.get('status')!='computed_unique'
                or result.get('legacy_conflicts') or result.get('budget',{}).get('exhaustive') is not True
                or result.get('unresolved',{}).get('members')
                or r1.rational(result['unresolved']['exact_cost'])!=0):return None
        vector={item['consumer_id']:item for item in result['components']}
        if len(vector)!=len(result['components']) or set(vector)!=set(consumers)|{r1.OPEN}:return None
        if vector[r1.OPEN]['kind']!='open' or vector[r1.OPEN]['exact_cost'] is None                 or r1.rational(vector[r1.OPEN]['exact_cost'])!=0:return None
        for consumer in consumers:
            component=vector[consumer]
            if component.get('kind')!='trade' or component.get('exact_cost') is None:return None
            expenses[consumer]+=r1.rational(component['exact_cost'])
        if include_collector_readback_v1:
            account(saved);account(now);account(event)
            cash_event_receipts.append(dict(event_id=event_id,evidence_kind=kind,
                witnessed_event=deepcopy(saved),current_event_reference=deepcopy(now),receipt=deepcopy(event)))
        max_available=max(max_available,available,saved['available_by_ms'])
    if max_available>as_of_ms:return None
    publication._read_transaction(conn,lambda:day.assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared))
    if (publication._read_transaction(conn,read_anchor)!=anchor
            or publication._read_transaction(conn,completion_read)!=completion_row):
        raise ValueError('actual historical terminal anchor/completion changed')
    if (r1.OPEN!='@open' or conn.row_factory is not getattr(budget_index,'_finance_row_factory',None)
            or trainer._Index.charge is not charge or trainer._Index.check is not check
            or not charge_proof.matches(charge) or not check_proof.matches(check)
            or not publication._native_source_post_cleanup_clear(conn)
            or any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in proofs)):
        raise ValueError('actual entry training source or cleanup changed')
    result=dict(schema=2,kind='actual_entry_training_finance_pit_v2',scope=runtime_scope,entry_id=entry_id,
        position_id=header['position_id'],as_of_ms=as_of_ms,available_by_ms=max_available,
        seal_sha256=historical['header_sha256'],run_sha256=run,members=members,
        trade_net_exact={str(trade):r1.pack(prices[trade]-expenses[consumer])
            for consumer,trade in consumers.items()},entry_inventory_complete=True,financial_authority=False)
    if include_collector_readback_v1:
        from trading.futures_physical_close_pending import FIELD
        producer_row=anchor_data['header']['producer_row']
        account({key:value for key,value in producer_row.items() if key!=FIELD})
        carrier=producer_row[FIELD]
        account({key:value for key,value in carrier.items() if key!='fragments'})
        for fragment in carrier['fragments']:account(fragment)
        account(anchor);account(completion['physical_trade_keys'])
        result['collector_readback_v1']=dict(schema_version=1,
            kind='actual_entry_training_collector_readback_v1',scope=dict(runtime_scope),entry_id=entry_id,
            position_id=header['position_id'],trade_receipts=trade_receipts,cash_event_receipts=cash_event_receipts,
            native_terminal_anchor=deepcopy(anchor),producer_row=deepcopy(producer_row),
            physical_trade_keys=deepcopy(completion['physical_trade_keys']),
            publication_sha256=anchor['publication_sha256'],physical_set_sha256=anchor_data['header']['physical_set_sha256'],
            completion_root=anchor['completion_root'],checkpoint_sha256=anchor['checkpoint_sha256'],
            totals_root=anchor['totals_root'],account_truth_verified=False,financial_authority=False)
        if (not publication._native_source_post_cleanup_clear(conn)
                or any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in proofs)):
            raise ValueError('actual collector source or cleanup changed')
    return result
