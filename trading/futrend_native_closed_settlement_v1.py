"""Bounded DATA projection for a verified native closed allocation change.

The real caller must independently bind the immutable anchor, full initial
publication membership, original R1 result seals and actual availability
receipts. This arithmetic creates neither provenance nor a cash/receipt grant.
"""


def project_native_closed_settlement_data(*, anchor, native, current_result,
        previous_result, original_member, actual_consumer_ids, source_available_by_ms):
    """Project one actually verified event/head transition into exact PnL DATA.

    ``original_member`` is the caller's verified actual old publication member,
    or None after its full-N sealed publication and indexed absence read. For a
    subsequent applied revision, ``previous_result`` is the actual last applied
    R1 result, not a newly computed earlier ACK. This function cannot attest
    any of those conditions and must never itself select a baseline.
    """
    from trading.funding_allocation_v3_r1 import rational, pack, decimal_fraction, OPEN
    from trading.futrend_cash_batch_plan import canonical, digest
    if OPEN!='@open':raise ValueError('actual original R1 OPEN identity differs')
    if (type(anchor) is not dict or anchor.get('kind')!='actual_native_terminal_anchor_v1'
            or type(native) is not dict or type(current_result) is not dict
            or type(source_available_by_ms) is not int or source_available_by_ms<=0):
        raise ValueError('actual native closed projection operands required')
    if (current_result.get('schema')!=3 or current_result.get('kind')!='funding_allocation_resolution_v3'
            or current_result.get('entry_id')!=anchor['entry_id']
            or digest(current_result.get('scope'))!=anchor['scope_sha256']):
        raise ValueError('actual closed R1 subject differs')
    cash=current_result['native_cash']
    if (cash['event_id']!=native['event_id'] or cash['position_id']!=anchor['position_id']
            or cash['symbol']!=anchor['entry_identity']['symbol']
            or cash['settle_time_ms']!=native['settle_time_ms']
            or type(cash['settle_time_ms']) is not int or cash['settle_time_ms']<=0
            or rational(cash['exact_signed_cost'])!=decimal_fraction(native['cost_usdt'])):
        raise ValueError('actual native closed event identity/time differs')
    if original_member is not None and type(original_member) is not dict:
        raise ValueError('actual original publication member required')
    if original_member is not None and original_member.get('legacy_event_record_id') is not None:
        return dict(schema=1,kind='native_closed_settlement_projection_data_v1',status='legacy_baseline_unknown',
            entry_id=anchor['entry_id'],event_id=native['event_id'],economic_time_ms=cash['settle_time_ms'],
            source_available_by_ms=source_available_by_ms,components=None,authority=False)
    if original_member is not None and previous_result is None:
        raise ValueError('actual original R1 baseline is required for an existing member')
    def components(result):
        if (type(result) is not dict or result.get('schema')!=3
                or result.get('kind')!='funding_allocation_resolution_v3'
                or result.get('entry_id')!=anchor['entry_id'] or digest(result.get('scope'))!=anchor['scope_sha256']
                or result.get('native_cash',{}).get('event_id')!=native['event_id']
                or result.get('native_cash',{}).get('position_id')!=anchor['position_id']
                or result['native_cash'].get('settle_time_ms')!=native['settle_time_ms']
                or rational(result['native_cash']['exact_signed_cost'])!=decimal_fraction(native['cost_usdt'])):
            raise ValueError('actual prior/current closed R1 identity differs')
        values=result.get('components')
        if type(values) is not list or not 1<=len(values)<=129:
            raise ValueError('actual bounded closed R1 consumer set required')
        out={};open_seen=False
        for item in values:
            if type(item) is not dict or type(item.get('consumer_id')) is not str:
                raise ValueError('actual original R1 component required')
            name=item['consumer_id']
            if name in out:raise ValueError('actual closed R1 consumer duplicated')
            if name==OPEN:
                if item.get('kind')!='open' or open_seen:raise ValueError('actual OPEN component kind differs')
                open_seen=True
                continue
            if item.get('kind')!='trade':raise ValueError('actual trade component kind differs')
            amount=item.get('exact_cost')
            out[name]=None if amount is None else rational(amount)
        if not open_seen:raise ValueError('actual original R1 OPEN component absent')
        return out
    if (type(actual_consumer_ids) is not tuple or not 1<=len(actual_consumer_ids)<=128
            or any(type(name) is not str or not name or name==OPEN for name in actual_consumer_ids)
            or len(set(actual_consumer_ids))!=len(actual_consumer_ids)):
        raise ValueError('actual complete closed physical consumer IDs required')
    current=components(current_result)
    if set(current)!=set(actual_consumer_ids):
        raise ValueError('actual closed R1 does not cover the original physical consumers')
    previous=None if previous_result is None else components(previous_result)
    if previous is not None and set(previous)!=set(current):
        raise ValueError('actual closed R1 physical consumer set changed')
    result=[]
    for name in sorted(current):
        after=current[name];before=None if previous is None else previous[name]
        # A missing previous result is usable as zero only after the caller's
        # genuine full-N original-membership absence proof.
        if previous is None:before=0
        delta=None if after is None or before is None else pack(before-after)
        result.append(dict(consumer_id=name,pnl_delta_exact=delta))
    open_component=next(item for item in current_result['components'] if item['consumer_id']==OPEN)
    open_cost=open_component['exact_cost']
    if open_cost is not None:rational(open_cost)
    unresolved=current_result.get('unresolved');budget=current_result.get('budget')
    if (type(unresolved) is not dict or type(unresolved.get('members')) is not list
            or type(budget) is not dict or type(budget.get('exhaustive')) is not bool):
        raise ValueError('actual complete R1 unresolved/budget result required')
    rational(unresolved['exact_cost'])
    value=dict(schema=1,kind='native_closed_settlement_projection_data_v1',status='unpublished_data',
        entry_id=anchor['entry_id'],event_id=native['event_id'],economic_time_ms=cash['settle_time_ms'],
        source_available_by_ms=source_available_by_ms,current_result_sha256=digest(current_result),
        previous_result_sha256=None if previous_result is None else digest(previous_result),
        components=result,open_exact_cost=open_cost,unresolved_exact_cost=unresolved['exact_cost'],
        unresolved_member_count=len(unresolved['members']),r1_exhaustive=budget['exhaustive'],authority=False)
    canonical(value)
    return value
