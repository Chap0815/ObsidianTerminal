"""Versioned spot acquisition arithmetic. Pure data is never native authority.

Original quote acquisition includes the BASE fee effect already. Allocation
uses received net base; it must not add that fee to the denominator again.
"""
from decimal import Decimal, localcontext
import math

POLICY = 'original_spot_net_acquisition_allocation_v1'


def _decimal(value, *, zero=False):
    if type(value) not in (str, int, float) or len(str(value)) > 256:
        raise ValueError('bounded original finite acquisition operand required')
    result = Decimal(str(value))
    if not result.is_finite() or result < 0 or (not zero and result == 0):
        raise ValueError('positive original acquisition operand required')
    return result


def _entry_acquisition(entry_id, quote_acquisition, gross_base, net_base, entry_fee_quote):
    if POLICY!='original_spot_net_acquisition_allocation_v1':raise ValueError('original policy literal changed')
    if type(entry_id) is not str or not 1 <= len(entry_id) <= 64:
        raise ValueError('original entry generation required')
    quote = _decimal(quote_acquisition); gross = _decimal(gross_base); net = _decimal(net_base)
    fee = _signed_fee_decimal(entry_fee_quote)
    if net > gross:
        raise ValueError('net quantity cannot exceed original gross quantity')
    return dict(kind='spot_acquisition_basis_v1', schema_version=1, policy=POLICY,
        entry_id=entry_id, quote_currency='USDT', status='versioned',
        original_quote_acquisition=str(quote), original_gross_base_consumer=str(gross),
        original_net_base_consumer=str(net), original_entry_fee_quote_consumer=str(fee),
        remaining_quote_acquisition=str(quote), remaining_net_base_consumer=str(net),
        native_raw_fee_knownness='unknown', cash_label_qualified=False)


def entry_acquisition(entry_id, quote_acquisition, gross_base, net_base, entry_fee_quote):
    try:return _entry_acquisition(entry_id,quote_acquisition,gross_base,net_base,entry_fee_quote)
    except (ValueError,TypeError,ArithmeticError,OverflowError):return None


def _validate(value, entry_id):
    if POLICY!='original_spot_net_acquisition_allocation_v1':raise ValueError('original policy literal changed')
    keys={'kind','schema_version','policy','entry_id','quote_currency','status',
        'original_quote_acquisition','original_gross_base_consumer','original_net_base_consumer',
        'original_entry_fee_quote_consumer','remaining_quote_acquisition','remaining_net_base_consumer',
        'native_raw_fee_knownness','cash_label_qualified'}
    if (type(value) is not dict or set(value)!=keys or value['kind']!='spot_acquisition_basis_v1'
            or type(value['schema_version']) is not int or value['schema_version']!=1
            or value['entry_id']!=entry_id or value['policy']!=POLICY or value['quote_currency']!='USDT'
            or value['status']!='versioned' or value['native_raw_fee_knownness']!='unknown'
            or value['cash_label_qualified'] is not False):
        raise ValueError('same versioned original acquisition subject required')
    for key in ('original_quote_acquisition','original_gross_base_consumer','original_net_base_consumer',
            'remaining_quote_acquisition','remaining_net_base_consumer'):
        _decimal(value[key],zero=key.startswith('remaining_'))
    _signed_fee_decimal(value['original_entry_fee_quote_consumer'])
    if(_decimal(value['original_net_base_consumer'])>_decimal(value['original_gross_base_consumer'])
            or _decimal(value['remaining_net_base_consumer'],zero=True)>_decimal(value['original_net_base_consumer'])
            or _decimal(value['remaining_quote_acquisition'],zero=True)>_decimal(value['original_quote_acquisition'])):
        raise ValueError('remaining acquisition exceeds original entry')
    return value


def allocate_close(row, sold_base, fill_price):
    """Return None for unversioned/inconsistent legacy history; never upgrade it."""
    if type(row) is not dict:
        return None
    try:
        basis=_validate(row.get('spot_acquisition_basis_v1'),row.get('entry_id'))
        net=_decimal(row['amount']); before=_decimal(row['invested_usdt'])
        sold=_decimal(sold_base); price=None if fill_price is None else _decimal(fill_price)
        if (net!=_decimal(basis['remaining_net_base_consumer'])
                or before!=_decimal(basis['remaining_quote_acquisition']) or sold>net):
            return None  # Includes legacy price*qty partials or external adjustments.
        with localcontext() as context:
            context.prec=80
            exact_sold_basis=before*sold/net
            sold_float=float(exact_sold_basis)
            remaining_float=float(before)-sold_float
            if (not math.isfinite(sold_float) or not math.isfinite(remaining_float)
                    or sold_float<=0 or remaining_float<0
                    or math.fsum((sold_float,remaining_float))!=float(before)):
                raise ValueError('native float acquisition allocation not conserved')
            physical=net-sold
            next_basis=dict(basis,remaining_quote_acquisition=str(remaining_float),
                remaining_net_base_consumer=str(float(physical)))
            return dict(kind='spot_close_acquisition_v1',schema_version=1,policy=POLICY,
                entry_id=row['entry_id'],status='versioned',quote_currency='USDT',
                acquisition_before=str(before),net_base_before=str(net),actual_sold_base=str(sold),
                residual_base_consumer=str(physical),sold_acquisition_quote=str(sold_float),
                residual_acquisition_quote=str(remaining_float),
                allocation_decimal_rounding_gap=str(before-Decimal(str(sold_float))-Decimal(str(remaining_float))),
                exact_unrounded_sold_basis=str(exact_sold_basis),next_basis=next_basis,
                operational_dust=None if price is None else physical>0 and physical*price<=Decimal('1.0'),
                physical_flatness_verified=False,cash_label_qualified=False,
                native_raw_fee_knownness='unknown')
    except (ValueError,TypeError,KeyError,ArithmeticError,OverflowError):
        return None


def bind_consumed_remainder(allocation, actual_new_amount, actual_new_invested):
    """Bind the actual original state scalar writes, including safe_remaining."""
    if allocation is None:return None
    if _decimal(actual_new_invested,zero=True)!=_decimal(allocation['residual_acquisition_quote'],zero=True):
        raise ValueError('original state investment disagrees with allocated remainder')
    actual=_decimal(actual_new_amount,zero=True)
    # safe_remaining may apply its legacy tiny-amount rule. Preserve positive
    # economic residual separately; never turn the snapped scalar into flatness.
    native_projection=Decimal(str(float(_decimal(allocation['residual_base_consumer'],zero=True))))
    if actual not in (Decimal(0),native_projection):
        raise ValueError('original state remainder differs from native projection or explicit snap')
    updated=dict(allocation['next_basis'],remaining_net_base_consumer=str(actual))
    return updated


def _signed_fee_decimal(value):
    """Preserve the existing signed consumer fee/rebate policy, without FX proof."""
    if type(value)not in(str,int,float)or len(str(value))>256:
        raise ValueError('bounded finite consumer fee required')
    result=Decimal(str(value))
    if not result.is_finite():raise ValueError('finite consumer fee required')
    return result


class AcquisitionPolicyError(ValueError):
    """A marked generation cannot silently change its accounting policy."""


def entry_policy_marker(entry_id, bot_name, mode_is_sim, *, finalized=False):
    if (type(entry_id)is not str or not 1<=len(entry_id)<=64
            or type(bot_name)is not str or not 1<=len(bot_name)<=80
            or type(mode_is_sim)is not bool or type(finalized)is not bool):
        raise AcquisitionPolicyError('bounded original entry policy identity required')
    return dict(kind='spot_acquisition_entry_policy_v1',schema_version=1,
        entry_id=entry_id,bot_name=bot_name,mode_is_sim=mode_is_sim,
        state='finalized'if finalized else'pending',cash_label_qualified=False)


def _marker(row):
    if 'spot_acquisition_entry_v1'not in row:return None
    value=row['spot_acquisition_entry_v1']
    expected={'kind','schema_version','entry_id','bot_name','mode_is_sim','state','cash_label_qualified'}
    if (type(value)is not dict or set(value)!=expected
            or value['kind']!='spot_acquisition_entry_policy_v1'
            or type(value['schema_version'])is not int or value['schema_version']!=1
            or type(value['entry_id'])is not str or not 1<=len(value['entry_id'])<=64
            or value['entry_id']!=row.get('entry_id')
            or type(value['bot_name'])is not str or not 1<=len(value['bot_name'])<=80
            or type(value['mode_is_sim'])is not bool
            or value['state']not in('pending','finalized')or value['cash_label_qualified']is not False):
        raise AcquisitionPolicyError('invalid new-entry acquisition marker')
    return value


def check_runtime_acquisition(row, *, allow_pending=False, bot_name=None, mode_is_sim=None):
    """Validate only a genuine forward policy, without creating cash authority."""
    marker=runtime_entry_marker(row,bot_name=bot_name,mode_is_sim=mode_is_sim)
    if marker is None:return None  # Historical bare bases remain legacy data.
    basis=row.get('spot_acquisition_basis_v1')
    if basis is None:
        if allow_pending and marker['state']=='pending'and row.get('entry_price_unverified')is True:
            return None  # The existing protective raw-fill WAL owns this path.
        raise AcquisitionPolicyError('forward entry basis remains pending')
    try:
        value=_validate(basis,row.get('entry_id'))
        if (_decimal(row['amount'],zero=True)!=_decimal(value['remaining_net_base_consumer'],zero=True)
                or _decimal(row['invested_usdt'],zero=True)!=_decimal(value['remaining_quote_acquisition'],zero=True)
                or marker['state']!='finalized'
                or _decimal(row['original_amount'])!=_decimal(value['original_net_base_consumer'])
                or _signed_fee_decimal(row['initial_entry_fee'])!=_signed_fee_decimal(value['original_entry_fee_quote_consumer'])):
            raise ValueError('current forward financial operands differ')
        return value
    except (KeyError,TypeError,ValueError,ArithmeticError)as error:
        raise AcquisitionPolicyError('forward acquisition generation requires repair')from error


def allocate_runtime_close(row,sold_base,fill_price=None):
    if check_runtime_acquisition(row)is None:return None
    result=allocate_close(row,sold_base,fill_price)
    if result is None:raise AcquisitionPolicyError('marked close allocation cannot use legacy arithmetic')
    return result


def final_entry_acquisition(entry_id,quote,gross,net,fee,*,verified):
    if type(verified)is not bool:raise AcquisitionPolicyError('explicit entry-basis knownness required')
    if not verified:return None
    result=entry_acquisition(entry_id,quote,gross,net,fee)
    if result is None:raise AcquisitionPolicyError('actual final entry acquisition is invalid')
    return result


def _close_journal_record(record,*,bot_name,symbol,mode_is_sim):
    """Financial-only supplemental journal data; no raw order or opaque token."""
    if record is None:return None
    if type(record)is not dict:raise AcquisitionPolicyError('close record must be explicit data')
    allocation=record.get('allocation')
    if allocation is None:return None  # Existing unversioned close remains NULL.
    marker=entry_policy_marker(record.get('entry_id'),bot_name,mode_is_sim,finalized=True)
    if type(symbol)is not str or not 1<=len(symbol)<=80:
        raise AcquisitionPolicyError('original close symbol required')
    # Round-trip data so subsequent mutable state changes cannot alter the WAL.
    import json
    value=dict(kind='spot_acquisition_journal_record_v1',schema_version=1,
        policy=POLICY,entry_id=marker['entry_id'],bot_name=bot_name,symbol=symbol,
        mode_is_sim=mode_is_sim,exchange_order_id=record.get('exchange_order_id'),
        client_order_id=record.get('client_order_id'),allocation=allocation,
        physical_flatness_verified=False,cash_label_qualified=False)
    encoded=json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)
    if len(encoded.encode('utf-8'))>65536:raise AcquisitionPolicyError('bounded acquisition journal record required')
    return json.loads(encoded)


def validate_journal_record(value,*,bot_name,symbol,entry_id,exchange_order_id,
        mode_is_sim,invested_usdt,sell_price):
    """Bind the supplemental data to the exact existing financial operands."""
    if value is None:return None
    import json
    keys={'kind','schema_version','policy','entry_id','bot_name','symbol','mode_is_sim',
        'exchange_order_id','client_order_id','allocation','physical_flatness_verified','cash_label_qualified'}
    canonical_bot=bot_name.removesuffix(' (SIM)')if mode_is_sim else bot_name
    if (type(value)is not dict or set(value)!=keys
            or value['kind']!='spot_acquisition_journal_record_v1'
            or type(value['schema_version'])is not int or value['schema_version']!=1
            or value['policy']!=POLICY or value['entry_id']!=entry_id
            or value['bot_name']!=canonical_bot or value['symbol']!=symbol
            or type(value['mode_is_sim'])is not bool or value['mode_is_sim']is not mode_is_sim
            or value['exchange_order_id']!=exchange_order_id
            or value['physical_flatness_verified']is not False or value['cash_label_qualified']is not False):
        raise AcquisitionPolicyError('supplemental acquisition subject differs from actual SQL')
    for key in('exchange_order_id','client_order_id'):
        if value[key]is not None and(type(value[key])is not str or not 1<=len(value[key])<=256):
            raise AcquisitionPolicyError('invalid acquisition order identity')
    allocation=value['allocation']
    if type(allocation)is not dict or allocation.get('entry_id')!=entry_id:
        raise AcquisitionPolicyError('same acquisition slice required')
    next_basis=allocation.get('next_basis');_validate(next_basis,entry_id)
    prior=dict(next_basis,remaining_net_base_consumer=allocation.get('net_base_before'),
        remaining_quote_acquisition=allocation.get('acquisition_before'))
    row=dict(entry_id=entry_id,amount=allocation.get('net_base_before'),
        invested_usdt=allocation.get('acquisition_before'),spot_acquisition_basis_v1=prior)
    expected=allocate_close(row,allocation.get('actual_sold_base'),sell_price)
    if expected is None or expected!=allocation:
        raise AcquisitionPolicyError('acquisition slice differs from original numeric allocation')
    if float(_decimal(allocation['sold_acquisition_quote']))!=invested_usdt:
        raise AcquisitionPolicyError('allocated acquisition differs from actual SQL investment')
    raw=json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)
    if len(raw.encode('utf-8'))>65536:raise AcquisitionPolicyError('bounded acquisition journal required')
    return raw


def has_unfinished_emergency_spot_accounting(row):
    """A historical rest-only Emergency WAL cannot settle earlier unpriced fills."""
    if not isinstance(row, dict) or not row.get("unpriced_external_partials"):
        return False
    return any(
        isinstance(row.get(field), str) and row[field].startswith("Emergency Close (")
        for field in ("accounting_pending_reason", "accounting_booked_reason")
    )


def runtime_residual_record_ready(state,symbol,row,*,bot_name,mode_is_sim):
    """Confirm only this current terminal WAL/slice, never a prior receipt."""
    try:
        marker=runtime_entry_marker(row,bot_name=bot_name,mode_is_sim=mode_is_sim)
        current=state.get(symbol)
        if has_unfinished_emergency_spot_accounting(current):return False
        if runtime_entry_marker(current,bot_name=bot_name,mode_is_sim=mode_is_sim)!=marker:return False
        if marker is None:return True  # Both actual and expected rows are legacy.
        if type(mode_is_sim)is not bool or marker['state']!='finalized':return False
        required=('entry_id','buy','buy_time','amount','invested_usdt','original_amount','initial_entry_fee',
            'spot_acquisition_basis_v1','spot_close_acquisition_v1','accounting_pending_spot_acquisition_record',
            'accounting_pending_mode_is_sim','accounting_pending_exchange_order_id',
            'accounting_pending_sell_price','accounting_pending_sell_time','accounting_pending_invested_usdt')
        if any(key not in row or key not in current or row[key]!=current[key]for key in required):return False
        for key in('accounting_pending','accounting_pending_partials','entry_basis_pending_closes',
                'entry_basis_remaining_amount','verified_flat_pending_accounting'):
            if row.get(key)!=current.get(key):return False
        subject=runtime_terminal_wal_subject(row,symbol,bot_name=bot_name,mode_is_sim=mode_is_sim)
        from core.database import confirm_committed_spot_acquisition_record
        return confirm_committed_spot_acquisition_record(subject['payload'],
            expected_subject=subject['expected_subject'])
    except Exception:return False


def recovered_entry_acquisition_fields(row,*,bot_name,mode_is_sim,gross,net,quote,fee):
    """Only a pre-submission new-generation marker permits delayed issuance."""
    marker=_marker(row)
    if marker is None:return {}
    if marker['bot_name']!=bot_name or marker['mode_is_sim']is not mode_is_sim:
        raise AcquisitionPolicyError('recovered entry runtime scope differs')
    basis=final_entry_acquisition(row['entry_id'],quote,gross,net,fee,verified=True)
    cursor=dict(entry_id=row['entry_id'],amount=net,invested_usdt=quote,
        spot_acquisition_basis_v1=basis)
    seen=set()
    for item in row.get('entry_basis_pending_closes')or():
        if type(item)is not dict or item.get('entry_id')!=row['entry_id']:
            raise AcquisitionPolicyError('recovered close leaves its new generation')
        oid=item.get('exchange_order_id')or item.get('client_order_id')
        if type(oid)is not str or not oid or oid in seen:
            raise AcquisitionPolicyError('recovered close identity is missing or duplicated')
        seen.add(oid)
        allocation=allocate_close(cursor,item.get('filled'),item.get('sell_price'))
        if allocation is None:raise AcquisitionPolicyError('recovered close cannot allocate original budget')
        cursor.update(amount=float(allocation['residual_base_consumer']),
            invested_usdt=float(allocation['residual_acquisition_quote']),
            spot_acquisition_basis_v1=allocation['next_basis'])
    remaining=float(cursor['amount'])
    # The old all-sold recovery path uses a positive placeholder while its
    # terminal SQL is pending. Preserve that control shape, but do not permit a
    # further sell: zero remaining cost cannot produce a valid allocation.
    actual_amount=remaining if remaining>0 else float(net)
    basis=dict(cursor['spot_acquisition_basis_v1'],remaining_net_base_consumer=str(actual_amount))
    return dict(spot_acquisition_entry_v1=entry_policy_marker(row['entry_id'],bot_name,mode_is_sim,finalized=True),
        spot_acquisition_basis_v1=basis,amount=actual_amount,
        invested_usdt=float(cursor['invested_usdt']),entry_basis_remaining_amount=remaining)


def recovered_fragment_allocations(row,fragments):
    """Allocate immutable delayed fragments once in original economic order."""
    marker=_marker(row)
    if marker is None:return [None for _ in fragments]
    basis=_validate(row.get('spot_acquisition_basis_v1'),row.get('entry_id'))
    cursor=dict(entry_id=row['entry_id'],amount=float(basis['original_net_base_consumer']),
        invested_usdt=float(basis['original_quote_acquisition']),
        spot_acquisition_basis_v1=dict(basis,remaining_net_base_consumer=basis['original_net_base_consumer'],
            remaining_quote_acquisition=basis['original_quote_acquisition']))
    result=[];seen=set()
    for item in fragments:
        oid=item.get('exchange_order_id')or item.get('client_order_id')
        if item.get('entry_id')!=row['entry_id']or type(oid)is not str or not oid or oid in seen:
            raise AcquisitionPolicyError('recovered fragment generation/identity differs')
        seen.add(oid)
        allocation=allocate_close(cursor,item.get('filled'),item.get('sell_price'))
        if allocation is None:raise AcquisitionPolicyError('recovered fragment budget differs')
        result.append(allocation)
        cursor.update(amount=float(allocation['residual_base_consumer']),
            invested_usdt=float(allocation['residual_acquisition_quote']),
            spot_acquisition_basis_v1=allocation['next_basis'])
    return result


def allocation_record(entry_id,allocation,order_id=None,client_id=None):
    return dict(kind='spot_close_acquisition_record_v1',schema_version=1,
        entry_id=entry_id,exchange_order_id=order_id,client_order_id=client_id,
        allocation=allocation,execution=None,projection_unavailable_type=None,
        legacy_or_unready=allocation is None,physical_flatness_verified=False,cash_label_qualified=False)


def close_journal_record(record,*,bot_name,symbol,mode_is_sim):
    try:return _close_journal_record(record,bot_name=bot_name,symbol=symbol,mode_is_sim=mode_is_sim)
    except Exception as error:
        # No exception messages, raw order, credentials or invented economics.
        entry=record.get('entry_id')if type(record)is dict else None
        order=record.get('exchange_order_id')if type(record)is dict else None
        return dict(kind='spot_acquisition_journal_unready_v1',schema_version=1,
            entry_id=entry if type(entry)is str and 1<=len(entry)<=64 else None,
            exchange_order_id=order if type(order)is str and 1<=len(order)<=256 else None,
            error_type=type(error).__name__[:80])


def retry_close_journal_record(payload,source_record,*,bot_name,symbol,mode_is_sim):
    """Repair only the same stored post-fill subject, never an old NULL row."""
    if(type(payload)is not dict or payload.get('kind')!='spot_acquisition_journal_unready_v1'
            or type(source_record)is not dict):return payload
    if(payload.get('entry_id')!=source_record.get('entry_id')
            or payload.get('exchange_order_id')!=source_record.get('exchange_order_id')):return payload
    return close_journal_record(source_record,bot_name=bot_name,symbol=symbol,mode_is_sim=mode_is_sim)


def runtime_entry_marker(row,*,bot_name=None,mode_is_sim=None):
    """Absent key is legacy; present invalid data never becomes legacy."""
    if type(row)is not dict:raise AcquisitionPolicyError('original position required')
    marker=_marker(row)
    if marker is not None and(
            bot_name is not None and marker['bot_name']!=bot_name
            or mode_is_sim is not None and marker['mode_is_sim']is not mode_is_sim):
        raise AcquisitionPolicyError('forward marker leaves actual runtime scope')
    return marker


def runtime_terminal_wal_subject(row,symbol,*,bot_name,mode_is_sim):
    """Inspect current terminal policy DATA; no SQL/commit/receipt authority."""
    marker=runtime_entry_marker(row,bot_name=bot_name,mode_is_sim=mode_is_sim)
    if marker is None:return None
    if type(mode_is_sim)is not bool or marker['state']!='finalized':
        raise AcquisitionPolicyError('finalized terminal policy required')
    basis=check_runtime_acquisition(row,bot_name=bot_name,mode_is_sim=mode_is_sim)
    record=row.get('spot_close_acquisition_v1')
    if(type(record)is not dict or record.get('entry_id')!=row['entry_id']
            or record.get('kind')!='spot_close_acquisition_record_v1'
            or type(record.get('schema_version'))is not int or record['schema_version']!=1):raise AcquisitionPolicyError('current terminal WAL requires repair')
    allocation=record.get('allocation')
    if type(allocation)is not dict or allocation.get('entry_id')!=row['entry_id']:raise AcquisitionPolicyError('current terminal WAL requires repair')
    next_basis=_validate(allocation.get('next_basis'),row['entry_id'])
    prior=dict(next_basis,remaining_net_base_consumer=allocation.get('net_base_before'),
        remaining_quote_acquisition=allocation.get('acquisition_before'))
    # Terminal WAL deliberately retains the PRE-close slice. A previous
    # partial's NEXT basis is not an alternative permissible match.
    if basis!=prior:raise AcquisitionPolicyError('current terminal WAL requires repair')
    payload=_close_journal_record(record,bot_name=bot_name,symbol=symbol,mode_is_sim=mode_is_sim)
    if payload is None or row.get('accounting_pending_spot_acquisition_record')!=payload:raise AcquisitionPolicyError('current terminal WAL requires repair')
    if(row.get('accounting_pending_mode_is_sim')is not mode_is_sim
            or row.get('accounting_pending_exchange_order_id')!=record.get('exchange_order_id')
            or _decimal(row['accounting_pending_invested_usdt'])!=_decimal(allocation['sold_acquisition_quote'])):raise AcquisitionPolicyError('current terminal WAL requires repair')
    price=row['accounting_pending_sell_price'];sell_time=row['accounting_pending_sell_time']
    validate_journal_record(payload,bot_name=bot_name,symbol=symbol,entry_id=row['entry_id'],
        exchange_order_id=record.get('exchange_order_id'),mode_is_sim=mode_is_sim,
        invested_usdt=row['accounting_pending_invested_usdt'],sell_price=price)
    partial=False
    if row.get('accounting_pending')is not True:
        # An actual protective PARTIAL may have exhausted the whole entry.
        # Its unchanged raw receipt and original bookkeeping barrier identify
        # that different SQL phase; a generic old partial is not sufficient.
        fragments=row.get('entry_basis_pending_closes')
        if(row.get('accounting_already_booked')is not True
                or row.get('verified_flat_pending_accounting')is not True
                or type(fragments)is not list or not fragments
                or row.get('entry_basis_remaining_amount')!=0
                or any(type(x)is not dict or x.get('accounted')is not True for x in fragments)):raise AcquisitionPolicyError('current terminal WAL requires repair')
        final=fragments[-1]
        if(final.get('leg')!='partial' or final.get('entry_id')!=row['entry_id']
                or(final.get('exchange_order_id')or final.get('client_order_id'))!=record.get('exchange_order_id')
                or final.get('sell_time')!=sell_time
                or _decimal(final['filled'])!=_decimal(allocation['actual_sold_base'])
                or _decimal(final['sell_price'])!=_decimal(price)):raise AcquisitionPolicyError('current terminal WAL requires repair')
        partial=True
    if row.get('accounting_already_booked')is True:
        for key,expected in(('accounting_booked_exchange_order_id',record.get('exchange_order_id')),
                ('accounting_booked_sell_time',sell_time)):
            if key in row and row[key]!=expected:raise AcquisitionPolicyError('current terminal WAL requires repair')
    return dict(payload=payload,expected_subject=dict(buy_price=row['buy'],
        buy_time=row['buy_time'],sell_time=sell_time,is_partial=partial))


CLAIM_ENTRY_SUBJECT_KEY='spot_claim_entry_subject_v1'


def _claim_subject_operands(buy,buy_time):
    from datetime import datetime
    if (type(buy_time)is not str or len(buy_time)!=19
            or datetime.strptime(buy_time,'%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d %H:%M:%S')!=buy_time):
        raise AcquisitionPolicyError('original entry time requires repair')
    if type(buy)not in(int,float)or isinstance(buy,bool):
        raise AcquisitionPolicyError('original entry price requires repair')
    _decimal(buy)
    return buy,buy_time


def claim_entry_subject_data(row,*,bot_name,symbol,mode_is_sim):
    """Preserve current original State operands, not a claim-header inference.

    Pending/provisional DATA may evolve through the existing original healer.
    This does not assert a filled price, ACK, clock, cash label or authority.
    """
    marker=runtime_entry_marker(row,bot_name=bot_name,mode_is_sim=mode_is_sim)
    if marker is None:return None
    if (bot_name not in('SPOT','TREND')or type(mode_is_sim)is not bool
            or type(symbol)is not str or not 1<=len(symbol)<=64):
        raise AcquisitionPolicyError('original spot entry subject scope required')
    buy,buy_time=_claim_subject_operands(row['buy'],row['buy_time'])
    unverified=row.get('entry_price_unverified',False)
    if type(unverified)is not bool:raise AcquisitionPolicyError('original price status requires repair')
    return dict(kind='spot_claim_entry_subject_data_v1',schema_version=1,
        entry_id=marker['entry_id'],bot_name=bot_name,symbol=symbol,mode_is_sim=mode_is_sim,
        entry_state=marker['state'],buy_price=buy,buy_time=buy_time,
        entry_price_unverified=unverified)


def validated_claim_entry_subject_data(extra,*,bot_name,symbol,mode_is_sim):
    """A marked claim needs its own current forward State subject; no fallback."""
    marker=runtime_entry_marker(extra,bot_name=bot_name,mode_is_sim=mode_is_sim)
    if marker is None:return None  # Key-absent legacy keeps its original policy.
    if (bot_name not in('SPOT','TREND')or type(mode_is_sim)is not bool
            or type(symbol)is not str or not 1<=len(symbol)<=64):
        raise AcquisitionPolicyError('explicit original spot recovery scope required')
    subject=extra.get(CLAIM_ENTRY_SUBJECT_KEY)
    fields={'kind','schema_version','entry_id','bot_name','symbol','mode_is_sim',
        'entry_state','buy_price','buy_time','entry_price_unverified'}
    if(type(subject)is not dict or set(subject)!=fields
            or subject['kind']!='spot_claim_entry_subject_data_v1'
            or type(subject['schema_version'])is not int or subject['schema_version']!=1
            or subject['entry_id']!=marker['entry_id']or subject['bot_name']!=bot_name
            or subject['symbol']!=symbol or type(subject['mode_is_sim'])is not bool
            or subject['mode_is_sim']is not mode_is_sim or subject['entry_state']!=marker['state']
            or type(subject['entry_price_unverified'])is not bool
            or subject['entry_price_unverified']is not extra.get('entry_price_unverified',False)):
        raise AcquisitionPolicyError('original marked claim subject requires repair')
    _claim_subject_operands(subject['buy_price'],subject['buy_time'])
    return dict(subject)
