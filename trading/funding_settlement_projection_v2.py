"""Separate price-PnL, margin cashflow and once/event native settlement DATA.

The original recorder's profit_usdt already subtracts funding_paid. We use the
actual stored binary64 operands, never a current quote or a theoretical margin.
Receipt/SQL/source qualification is a distinct original-controller responsibility;
these comparisons create no ACK, availability, financial label or permission.
"""
from copy import deepcopy
from datetime import datetime,timezone,timedelta
from fractions import Fraction
import math
from trading.futrend_cash_batch_plan import canonical,digest,hash_text,shape,token
from trading.funding_allocation_v3_r1 import authority_flags,pack,rational
from trading.funding_money_bridge_v3 import _payload as _original_payload_signature

POLICY='native_settlement_price_operands_v2'
MAX_ROWS=2048
MAX_BYTES=8*1024*1024
ROW_FIELDS=('schema','kind','identity','economic_time_ms','original_time_text',
    'pnl_exact','cashflow_exact','cashflow_unavailable_reason','source_record_refs',
    'receipt_comparison','authority_flags')
CONSUMER_ABI={
    'price_pnl':'actual stored_net_profit + actual actually_subtracted_funding_operand',
    'price_cashflow':'price_pnl + actual released_margin_operand; margin is never PnL',
    'settlement_pnl_and_cashflow':'-exact_signed_cost once per account/venue/PID/nativeEvent',
    'day':'actual economic time via existing BOT_TIMEZONE calendar, never price-time funding backdate',
    'lifetime':'sum same independent economic rows once; native funding never re-subtracted per fragment',
    'campaign':'requires separate original coupled allocation vector; observing bot/entry does not own PID cash',
    'legacy':'retain original v1 native settlement at its original time; actual suppression prevents NEW insert only',
    'PIT':'separate genuine typed original commit/read receipt joins and actual available_at/as_of; DATA times are not ACKs',
    'UI':'expose missing price operand/cash/source/allocation separately even when physical position is flat',
    'cache_signature':'native settlement/legacy suppression/price operand/qualified receipt highwaters in same snapshot',
    'authority':'all returned flags false; compare DATA never authenticates caller dictionaries',
}


def _flags():return authority_flags()


def _float_operand(value):
    if type(value)is not float or not math.isfinite(value):
        raise ValueError('actual normalized finite binary64 operand required')
    return Fraction(*value.as_integer_ratio())


def _add(left,right):
    answer=left+right;pack(answer)
    return answer


def _time(value):
    if type(value)is not int or not 0<value<2**63:raise ValueError('actual economic timestamp required')
    return value


def _refs(value):
    if type(value)is not list or not 1<=len(value)<=32:raise ValueError('bounded original source references required')
    for ref in value:hash_text(ref)
    if len(set(value))!=len(value):raise ValueError('original source references repeat')
    return list(value)


def project_original_price_operands_data(*,original_payload,actual_sql_readback,
        actual_price_time_ms,actual_trade_id,released_margin_operand,source_record_refs,
        receipt_payload_projection=None):
    """Compare full original payload/readback; use actual P/B independently of F.

    A missing margin blocks cashflow alone. Missing P/B blocks this PnL row,
    never substitutes zero. This function does not identify a venue fee, verify
    the source of a margin operand, or authenticate a receipt DATA projection.
    """
    left=_original_payload_signature(original_payload)
    right=_original_payload_signature(actual_sql_readback)
    refs=_refs(source_record_refs);_time(actual_price_time_ms);token(actual_trade_id,64)
    if left!=right:raise ValueError('complete original normalized SQL price payload differs')
    if (original_payload['bot_name']!='FUTREND'or type(original_payload['is_sim'])is not int
            or original_payload['is_sim']!=0 or original_payload['is_futures']!=1
            or type(original_payload['is_futures'])is not int or original_payload['mode_source']!='runtime'
            or original_payload['position_type']!='LONG'):
        raise ValueError('original FUTREND LIVE LONG price cohort required')
    receipt='absent'
    if receipt_payload_projection is not None:
        if _original_payload_signature(receipt_payload_projection)!=left:
            raise ValueError('present receipt DATA contradicts actual price payload')
        receipt='matched_projection_only'
    if original_payload['profit_usdt']is None or original_payload['funding_paid']is None:
        return dict(schema=2,kind='price_operand_projection_unavailable_v2',
            reason='actual_stored_profit_or_subtracted_funding_missing',pnl_exact=None,cashflow_exact=None,
            authority_flags=_flags())
    p=_float_operand(original_payload['profit_usdt']);b=_float_operand(original_payload['funding_paid'])
    pnl=_add(p,b)
    margin=None if released_margin_operand is None else _float_operand(released_margin_operand)
    if margin is not None and margin<0:raise ValueError('actual released margin cannot be negative')
    row=dict(schema=2,kind='original_price_operands_projection_v2',identity=['trade',actual_trade_id],
        economic_time_ms=actual_price_time_ms,original_time_text=original_payload['sell_time'],
        pnl_exact=pack(pnl),cashflow_exact=None if margin is None else pack(_add(pnl,margin)),
        cashflow_unavailable_reason='actual_released_margin_missing'if margin is None else None,
        source_record_refs=refs,receipt_comparison=receipt,authority_flags=_flags())
    # Separate original operand evidence keeps the exact binary64 bridge and
    # its actual rounding. We apply no additional currency quantization.
    operands=dict(stored_net_profit=dict(hex=original_payload['profit_usdt'].hex(),exact=pack(p)),
        actually_subtracted_funding_operand=dict(hex=original_payload['funding_paid'].hex(),exact=pack(b)),
        released_margin_operand=None if margin is None else dict(hex=released_margin_operand.hex(),exact=pack(margin)),
        actual_payload_sha256=digest(original_payload),actual_trade_id=actual_trade_id,
        original_sell_time=original_payload['sell_time'],original_entry_id=original_payload['entry_id'])
    canonical(row,16384);canonical(operands,16384)
    return dict(schema=2,kind='price_operand_projection_comparison_v2',row=row,operands=operands,
        original_payload_readback_matches=True,financial_source_qualified=False,authority_flags=_flags())


def project_native_settlement_data(body,*,source_record_refs):
    from trading.funding_settlement_cash_v2 import validate_settlement_event_body
    actual=validate_settlement_event_body(body)
    cash=-rational(actual['signed_cost_exact'])
    identity=['native_settlement',actual['native_account_uid_sha256'],actual['venue'],actual['position_id'],actual['event_id']]
    return dict(schema=2,kind='native_settlement_projection_v2',identity=identity,
        economic_time_ms=_time(actual['settle_time_ms']),original_time_text=None,
        pnl_exact=pack(cash),cashflow_exact=pack(cash),cashflow_unavailable_reason=None,
        source_record_refs=_refs(source_record_refs),receipt_comparison='not_provided',authority_flags=_flags())


def project_retained_legacy_settlement_data(actual_legacy_record,*,actual_native_account_uid_sha256,source_record_refs):
    """A retained old event still contributes -F at settlement time.

    Suppression is an insert fence for a new event, never deletion of this old
    economic contribution. The original v1 record/hash/ACK is not rewritten.
    Account-scope join is DATA here and needs the actual controlled SQL join.
    """
    from trading.futrend_cash_event_schema import validate_event_record
    from trading.funding_wire_cash_source_v1 import _decimal_fraction
    old=validate_event_record(actual_legacy_record);hash_text(actual_native_account_uid_sha256)
    cash=-_decimal_fraction(old['signed_cost_decimal'])
    return dict(schema=2,kind='retained_legacy_settlement_projection_v2',
        identity=['native_settlement',actual_native_account_uid_sha256,old['venue'],old['position_id'],old['event_id']],
        economic_time_ms=_time(old['settle_time_ms']),original_time_text=None,
        pnl_exact=pack(cash),cashflow_exact=pack(cash),cashflow_unavailable_reason=None,
        source_record_refs=_refs(source_record_refs),receipt_comparison='original_legacy_record_not_retagged',authority_flags=_flags())


def _validate_projection_row_data(row):
    shape(row,ROW_FIELDS);canonical(row,16384)
    if type(row['schema'])is not int or row['schema']!=2:raise ValueError('economic projection schema2 required')
    flags=row['authority_flags'];shape(flags,_flags())
    if any(type(v)is not bool or v is not False for v in flags.values()):
        raise ValueError('comparison DATA cannot carry source or financial authority')
    _time(row['economic_time_ms']);_refs(row['source_record_refs'])
    identity=row['identity'];kind=row['kind']
    if type(identity)is not list or any(type(x)is not str for x in identity):
        raise ValueError('plain closed economic identity required')
    if kind=='original_price_operands_projection_v2':
        if len(identity)!=2 or identity[0]!='trade':raise ValueError('actual trade identity required')
        token(identity[1],64)
        text=row['original_time_text']
        if type(text)is not str or not 1<=len(text)<=64 or any(ord(c)<32 or ord(c)>126 for c in text):
            raise ValueError('bounded original sell time required')
        if row['receipt_comparison']not in('absent','matched_projection_only'):
            raise ValueError('closed optional receipt DATA comparison required')
        if row['cashflow_exact']is None:
            if row['cashflow_unavailable_reason']!='actual_released_margin_missing':
                raise ValueError('missing actual margin cannot become cash zero')
        elif row['cashflow_unavailable_reason']is not None:
            raise ValueError('cashflow availability fields conflict')
    elif kind in('native_settlement_projection_v2','retained_legacy_settlement_projection_v2'):
        if len(identity)!=5 or identity[0]!='native_settlement'or identity[2]!='mexc':
            raise ValueError('native settlement identity required')
        hash_text(identity[1])
        for text in identity[3:]:
            if not text.isascii()or not text.isdigit()or text.startswith('0')or len(text)>20:
                raise ValueError('bounded positive original native event identity required')
        if (row['original_time_text']is not None or row['cashflow_unavailable_reason']is not None
                or row['cashflow_exact']is None or rational(row['cashflow_exact'])!=rational(row['pnl_exact'])):
            raise ValueError('native settlement is one identical PnL/cashflow at native time')
        wanted='not_provided'if kind=='native_settlement_projection_v2'else'original_legacy_record_not_retagged'
        if row['receipt_comparison']!=wanted:raise ValueError('native receipt status cannot be retagged')
    else:raise ValueError('closed economic projection kind required')
    rational(row['pnl_exact'])
    if row['cashflow_exact']is not None:rational(row['cashflow_exact'])
    return row


def fold_economic_projection_data(rows):
    """Account-level DATA fold, not a bot/campaign attribution or PIT label.

    The finite page is not a claim that all historical SQL rows were read.
    Duplicate identities must match their economic operands/time. Provenance
    can differ (including legacy/new observation), but contributes only once.
    Native identity equality never allocates the account cash to an entry.
    """
    if type(rows)is not list or len(rows)>MAX_ROWS:raise ValueError('bounded economic row page required')
    used=0;seen={};pnl=Fraction(0);cash=Fraction(0);cash_complete=True
    for row in rows:
        used+=len(canonical(row,16384))
        if used>MAX_BYTES:raise ValueError('economic row page exceeds byte budget')
        _validate_projection_row_data(row)
        key=tuple(row['identity']);amount=rational(row['pnl_exact'])
        movement=None if row['cashflow_exact']is None else rational(row['cashflow_exact'])
        econ=(row['economic_time_ms'],amount,movement)
        if key in seen:
            if seen[key]!=econ:raise ValueError('same native/trade identity has conflicting economic operands')
            continue
        seen[key]=econ;pnl=_add(pnl,amount)
        if movement is None:cash_complete=False
        else:cash=_add(cash,movement)
    return dict(schema=2,kind='account_economic_projection_comparison_v2',unique_economic_rows=len(seen),
        pnl_exact=pack(pnl),cashflow_exact=pack(cash)if cash_complete else None,
        cashflow_complete_data=cash_complete,empty_supplied_inventory=not rows,
        inventory_completeness_verified=False,source_and_receipts_qualified=False,
        bot_campaign_attribution_known=False,authority_flags=_flags())


def project_existing_local_calendar_data(row):
    """Apply the genuine existing DB calendar to economic time, outside locks.

    BOT_TIMEZONE keeps its original meaning. UTC is only timestamp transport.
    This does not manufacture an economic timestamp, timezone configuration,
    calendar-generation pin, receipt availability or a complete DAY snapshot.
    """
    _validate_projection_row_data(row)
    from core import database
    from trading.native_training_qualification import _origin
    fn,binding=_origin('core.database','utc_to_local_date_str')
    if vars(database).get('utc_to_local_date_str')is not fn or not binding.matches(fn):
        raise ValueError('original local-day projector required')
    stamp=datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(milliseconds=row['economic_time_ms'])
    day=fn(stamp)
    if type(day)is not str or len(day)!=10 or not binding.matches(fn):
        raise ValueError('actual original local economic day unavailable')
    datetime.strptime(day,'%Y-%m-%d')
    return dict(schema=2,kind='original_local_calendar_projection_data_v2',economic_row=deepcopy(row),
        local_economic_day=day,calendar_basis='existing BOT_TIMEZONE calendar; no UTC DAY policy change',
        calendar_generation_verified=False,authority_flags=_flags())
