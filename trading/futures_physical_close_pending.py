"""Isolated physical checkpoint candidate; caller must prove terminal venue facts.

No financial, authority, IO, claim-release or cleanup functionality is granted.
"""
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import re
import json
import math

FIELD = 'futures_physical_close_pending_v1'
ABORT_FIELD = 'futrend_cash_abort_fence_v1'
REPORT_FIELD = 'futrend_exit_reporting_v1'
ZERO_FIELD = 'futrend_zero_terminal_checkpoint_v1'

UNSENT_FIELD = 'futrend_locally_unsent_full_checkpoint_v1'
RETIRED_FIELD = 'futrend_cash_retired_batch_v1'
RETIRED_FIELDS = frozenset(('schema','scope','entry_id','batch_sha256','plan_sha256','prior_carrier_revision','actual_bookings_sha256','actual_events_sha256','held_carrier_sha256'))
ZERO_EVIDENCE_FIELDS = frozenset(('order_id','requested_contracts','terminal_status','terminal_filled_contracts','observed_remaining_contracts','observation_interval_ms','order_sha256','position_reads_sha256'))
ZERO_CHECKPOINT_FIELDS = ZERO_EVIDENCE_FIELDS | frozenset(('schema','entry_id','buy_time','symbol','position_type','scope','kind','client_id','reporting_origin','marker_sha256','prior_carrier_revision'))
REPORT_MARKER_FIELDS = frozenset(('schema','entry_id','kind','client_id','basis','reporting_snapshot'))
ROOT = frozenset(('schema','revision','physical_revision','entry_id','buy_time','symbol',
                  'position_type','scope','original_contracts','contract_size',
                  'remaining_contracts','fragments','batch'))
FRAGMENT = frozenset(('consumer_id','kind','client_id','order_id','requested_contracts',
    'cumulative_filled_contracts','closed_contracts','observed_remaining_contracts','reporting_snapshot','reporting_origin','execution_price','price_basis',
    'execution_fee_usdt','fee_basis','observed_close_time','observed_interval_ms',
    'native_fill_ms','cash_policy','accounting_basis','cash_state','cash_cost','trade_key',
    'execution_evidence_sha256','execution_observed_interval_ms'))
BASIS = frozenset(('entry_price','original_contracts','pre_fragment_contracts',
    'pre_fragment_margin','leverage','initial_entry_fee','entry_fee_operand','fees_paid','funding_paid',
    'funding_booked_on_partials','funding_booked_on_partials_known',
    'entry_funding_window_unverified','contract_size','position_identity_sha256'))
REPORT_ROW_FIELDS = frozenset(('rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed',
    'entry_quality_score','entry_quality_label','entry_quality_reasons','max_profit_pct','min_profit_pct'))
REPORT_FIELDS = REPORT_ROW_FIELDS | frozenset(('reason','trigger_move_pct','liquidation_price','partial_sold'))
RECOVERY_REASON = {'partial':'Partial Take-Profit [recovery]', 'full':'Trend recovery (original reason unknown)'}
POLICIES = frozenset(('legacy_history_scaling_v1','legacy_private_account_delta_v1',
    'position_cash_v2_single','private_position_cash_batch_event_v3'))

def _shape(value, keys):
    if type(value) is not dict or set(value) != keys:
        raise ValueError('closed DATA shape required')

def _num(value, *, positive=False, nonnegative=False):
    try:
        valid = type(value) in (int,float) and math.isfinite(value)
    except (OverflowError, ValueError, TypeError):
        valid = False
    if not valid:
        raise ValueError('finite native number required')
    if positive and value <= 0 or nonnegative and value < 0:
        raise ValueError('number out of range')
    return value

def _text(value, limit=256, *, error='bounded text required'):
    if (type(value) is not str or not value or value != value.strip() or len(value)>limit
        or any(ord(c)<32 or ord(c)==127 for c in value)):
        raise ValueError(error)
    return value

def _hash(value):
    if type(value) is not str or len(value)!=64 or any(c not in '0123456789abcdef' for c in value):
        raise ValueError('lowercase SHA-256 required')

def _time(value):
    parsed = datetime.strptime(value, '%Y-%m-%d %H:%M:%S')
    if parsed.strftime('%Y-%m-%d %H:%M:%S') != value:
        raise ValueError('canonical UTC close time required')

def _interval(value):
    if (type(value) is not list or len(value)!=2 or any(type(x) is not int or x<=0 or x>=2**63 for x in value)
            or value[0]>value[1]):
        raise ValueError('real ordered observation interval required')

def _revision(value):
    if type(value) is not int or not 1<=value<2**63:
        raise ValueError('valid revision required')

def _bytes(value):
    return json.dumps(value, sort_keys=True, separators=(',',':'), ensure_ascii=False, allow_nan=False).encode('utf-8')

def legacy_generation_identity_sha256(row, *, symbol, runtime_scope):
    """Bind an actual legacy FUTREND generation; this grants no PID authority."""
    if type(row) is not dict or type(symbol) is not str:
        raise ValueError('actual generation and symbol required')
    full = symbol if '/' in symbol else symbol + '/USDT:USDT'
    if re.fullmatch(r'[A-Z0-9]{1,32}/USDT:USDT', full) is None:
        raise ValueError('canonical original futures symbol required')
    entry_id=_text(row.get('entry_id'),64)
    buy_time=row.get('buy_time'); _time(buy_time)
    side=row.get('position_type')
    if side not in ('LONG','SHORT'):
        raise ValueError('actual original position side required')
    _shape(runtime_scope, frozenset(('bot','mode','venue','account_scope')))
    if runtime_scope['bot']!='FUTREND' or runtime_scope['mode']!='LIVE':
        raise ValueError('actual FUTREND LIVE runtime scope required')
    _text(runtime_scope['venue'],32); _hash(runtime_scope['account_scope'])
    body=dict(schema=1,kind='legacy_futrend_generation_identity_v1',entry_id=entry_id,
        buy_time=buy_time,symbol=full,position_type=side,scope=deepcopy(runtime_scope))
    return sha256(_bytes(body)).hexdigest()

def original_entry_fee_operand(row, kind):
    """Freeze the original path's entry-fee normalization from the real row."""
    if type(row) is not dict or kind not in ('partial','full'):
        raise ValueError('actual row and original intent kind required')
    default = None if kind == 'partial' else 0.0
    value = row.get('initial_entry_fee', row.get('fees_paid', 0.0))
    if isinstance(value, bool):
        return default
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return value if math.isfinite(value) else default

def _reporting_snapshot(value):
    _shape(value, REPORT_FIELDS)
    _text(value['reason'], 512)
    if type(value['partial_sold']) is not bool:
        raise ValueError('actual prior partial status required')
    for key in ('trigger_move_pct','liquidation_price'):
        if value[key] is not None: _num(value[key])
    for key in REPORT_ROW_FIELDS:
        v=value[key]
        if v is None or type(v) is bool:
            continue
        if type(v) is str:
            if len(v)>512 or any(ord(c)<32 or ord(c)==127 for c in v):
                raise ValueError('bounded original reporting scalar required')
        else:
            _num(v)

def _bind_reporting_snapshot(f, row, *, origin, kind):
    snapshot=f['reporting_snapshot']
    if snapshot['partial_sold'] != bool(row.get('partial_sold')):
        raise ValueError('prior partial status differs from actual row')
    if origin=='trigger':
        for key in REPORT_ROW_FIELDS:
            if _bytes(snapshot[key]) != _bytes(row.get(key)):
                raise ValueError('reporting snapshot differs from actual preimage')
    elif origin=='recovery':
        if (kind not in RECOVERY_REASON or snapshot['reason'] != RECOVERY_REASON[kind]
                or any(snapshot[key] is not None for key in REPORT_ROW_FIELDS | {'trigger_move_pct','liquidation_price'})):
            raise ValueError('recovery report cannot invent historical telemetry')
    else:
        raise ValueError('original report origin required')

def validate_reporting_intent(value, *, row):
    """Validate retained DATA identity; caller proves original trigger/recovery facts."""
    _shape(value, REPORT_MARKER_FIELDS)
    if type(value['schema']) is not int or value['schema'] != 1:
        raise ValueError('report intent schema')
    if value['kind'] not in ('partial','full') or value['basis'] not in ('trigger','recovery'):
        raise ValueError('report intent kind or origin')
    _text(value['entry_id'],64)
    _text(value['client_id'], error='original bounded client id required')
    carrier=row.get(FIELD)
    if (type(carrier) is not dict or row.get('entry_id')!=value['entry_id']
            or carrier.get('entry_id')!=value['entry_id']):
        raise ValueError('report intent generation differs')
    prefix='partial_exit_' if value['kind']=='partial' else 'full_exit_'
    if row.get(prefix+'client_order_id')!=value['client_id']:
        raise ValueError('report intent differs from actual persisted client id')
    _reporting_snapshot(value['reporting_snapshot'])
    if value['basis']=='recovery' and (value['reporting_snapshot']['reason'] != RECOVERY_REASON[value['kind']]
            or any(value['reporting_snapshot'][key] is not None
                   for key in REPORT_ROW_FIELDS | {'trigger_move_pct','liquidation_price'})):
        raise ValueError('recovery report cannot invent historical telemetry')
    if len(_bytes(value))>8192: raise ValueError('report intent exceeds capacity')
    return deepcopy(value)

def _bind_retained_report(f,row):
    marker=validate_reporting_intent(row.get(REPORT_FIELD),row=row)
    if (marker['kind']!=f['kind'] or marker['client_id']!=f['client_id']
            or marker['basis']!=f['reporting_origin']
            or _bytes(marker['reporting_snapshot'])!=_bytes(f['reporting_snapshot'])):
        raise ValueError('fragment differs from retained reporting intent')

def assert_reporting_transition(before,after):
    """Retain an intent until its matching physical append consumes it."""
    old=before.get(REPORT_FIELD); new=after.get(REPORT_FIELD)
    if old is None:
        if new is not None: validate_reporting_intent(new,row=after)
        return
    validate_reporting_intent(old,row=before)
    if new is not None:
        if _bytes(old)!=_bytes(new): raise ValueError('retained report cannot be replaced')
        validate_reporting_intent(new,row=after)
        return
    a=before.get(FIELD); b=after.get(FIELD)
    if type(a) is not dict or type(b) is not dict:
        raise ValueError('report consumption requires physical carrier')
    previous=a.get('fragments'); current=b.get('fragments')
    if (type(previous) is not list or type(current) is not list
            or len(current)!=len(previous)+1 or current[:-1]!=previous):
        raise ValueError('report consumption requires one matching physical append')
    _bind_retained_report(current[-1],before)

def validate_zero_terminal_checkpoint(value, *, row, runtime_scope):
    """Validate bounded zero-terminal DATA only; native source authority is external."""
    _shape(value,ZERO_CHECKPOINT_FIELDS)
    if type(value['schema']) is not int or value['schema']!=1:
        raise ValueError('zero checkpoint schema')
    carrier=row.get(FIELD)
    if type(carrier) is not dict:
        raise ValueError('zero checkpoint requires actual carrier')
    for key in ('entry_id','buy_time','symbol','position_type','scope'):
        if _bytes(value[key])!=_bytes(carrier[key]):
            raise ValueError('zero checkpoint generation differs')
    if _bytes(value['scope'])!=_bytes(runtime_scope):
        raise ValueError('zero checkpoint actual scope differs')
    _revision(value['prior_carrier_revision'])
    if carrier['revision']<=value['prior_carrier_revision']:
        raise ValueError('zero checkpoint revision is not prior')
    if value['kind'] not in ('partial','full') or value['reporting_origin'] not in ('trigger','recovery'):
        raise ValueError('zero checkpoint intent/origin')
    for key in ('order_id', 'client_id'):
        _text(value[key], error='canonical original zero order identity required')
    _num(value['requested_contracts'],positive=True)
    _num(value['observed_remaining_contracts'],nonnegative=True)
    if _num(value['terminal_filled_contracts'],nonnegative=True)!=0:
        raise ValueError('terminal execution must be exactly zero')
    if value['terminal_status'] not in ('canceled','cancelled','expired','rejected'):
        raise ValueError('unsupported zero terminal status')
    _interval(value['observation_interval_ms'])
    for key in ('order_sha256','position_reads_sha256','marker_sha256'): _hash(value[key])
    if len(_bytes(value))>4096: raise ValueError('zero checkpoint byte bound')
    return deepcopy(value)

def clear_zero_terminal_reporting_intent(row, *, expected_revision, zero_evidence,
        bot_name, mode_is_sim, symbol, runtime_scope):
    """Construct DATA postimage; actual terminal/side-read authority remains caller duty."""
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision)
    if carrier['revision']!=expected_revision: raise ValueError('stale zero clear revision')
    marker=validate_reporting_intent(row.get(REPORT_FIELD),row=row)
    _shape(zero_evidence,ZERO_EVIDENCE_FIELDS)
    prefix='partial_exit_' if marker['kind']=='partial' else 'full_exit_'
    if (_bytes(zero_evidence['requested_contracts'])!=_bytes(row.get(prefix+'requested_amount'))
            or _bytes(zero_evidence['observed_remaining_contracts'])!=_bytes(carrier['remaining_contracts'])):
        raise ValueError('zero evidence differs from actual intent or unchanged side rest')
    for key in (('partial_exit_observed_filled',) if marker['kind']=='partial' else ('full_exit_base_filled_amount',)):
        existing=row.get(key)
        if existing is not None and _num(existing,nonnegative=True)!=0:
            raise ValueError('prior actual fill cannot be erased as terminal zero')
    checkpoint={**deepcopy(zero_evidence),'schema':1,'entry_id':carrier['entry_id'],
        'buy_time':carrier['buy_time'],'symbol':carrier['symbol'],'position_type':carrier['position_type'],
        'scope':deepcopy(carrier['scope']),'kind':marker['kind'],'client_id':marker['client_id'],
        'reporting_origin':marker['basis'],'marker_sha256':sha256(_bytes(marker)).hexdigest(),
        'prior_carrier_revision':carrier['revision']}
    carrier['revision']+=1
    suffixes=('client_order_id','requested_amount','position_side','mode','created_at')
    patch={prefix+k:None for k in suffixes}
    if marker['kind']=='partial':
        patch['partial_exit_observed_filled']=None
    else:
        for k in ('base_filled_amount','base_notional_sum','base_fee','outcome_uncertain'):
            patch[prefix+k]=False if k=='outcome_uncertain' else None
    patch[REPORT_FIELD]=None; patch[FIELD]=carrier; patch[ZERO_FIELD]=checkpoint
    validate_zero_terminal_checkpoint(checkpoint,row={**row,**patch},runtime_scope=runtime_scope)
    validate_physical_pending(carrier,row={**row,**patch},bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    return patch

def validate_locally_unsent_checkpoint(value, *, row, runtime_scope):

    fields = frozenset(('schema', 'entry_id', 'symbol', 'scope', 'client_id',

                        'prior_carrier_revision', 'marker_sha256'))

    schema = value.get('schema') if type(value) is dict else None

    if type(schema) is not int or schema not in (1, 2):

        raise ValueError('unsupported local non-submit checkpoint schema')

    kind = 'full' if schema == 1 else 'partial'

    _shape(value, fields if schema == 1 else fields | {'kind'})

    carrier = row[FIELD]

    _revision(value['prior_carrier_revision'])

    _hash(value['marker_sha256'])

    if ((schema == 2 and value['kind'] != kind)

            or value['scope'] != runtime_scope

            or any(_bytes(value[key]) != _bytes(carrier[key]) for key in ('entry_id', 'symbol', 'scope'))

            or type(value['client_id']) is not str

            or re.fullmatch(r'[A-Za-z0-9_-]{1,32}', value['client_id']) is None

            or value['prior_carrier_revision'] > carrier['revision']

            or row.get(kind + '_exit_client_order_id') == value['client_id']):

        raise ValueError('local non-submit checkpoint differs from the live carrier')

    return value





def validate_locally_unsent_full_checkpoint(value, *, row, runtime_scope):

    value = validate_locally_unsent_checkpoint(value, row=row, runtime_scope=runtime_scope)

    if value['schema'] != 1:

        raise ValueError('expected a full local non-submit checkpoint')

    return value





def clear_locally_unsent_intent(row, *, kind, expected_revision, client_order_id,

        bot_name, mode_is_sim, symbol, runtime_scope):

    """Build the metadata-only undo for a fresh intent proven locally unsent."""

    if kind not in ('full', 'partial'):

        raise ValueError('unsupported local undo intent')

    carrier = validate_physical_pending(

        row[FIELD], row=row, bot_name=bot_name, mode_is_sim=mode_is_sim,

        symbol=symbol, runtime_scope=runtime_scope,

    )

    marker = validate_reporting_intent(row.get(REPORT_FIELD), row=row)

    prefix = kind + '_exit_'

    if (carrier['revision'] != expected_revision or marker['kind'] != kind

            or marker['basis'] != 'trigger' or marker['client_id'] != client_order_id

            or row.get(prefix + 'outcome_uncertain') not in (None, False)):

        raise ValueError('local undo differs from the newly created intent')

    accounting_fields = (('base_filled_amount', 'base_notional_sum', 'base_fee')

                         if kind == 'full' else ('observed_filled',))

    if any(_num(row.get(prefix + key), nonnegative=True) != 0 for key in accounting_fields):

        raise ValueError('local undo requires an unused exit baseline')

    suffixes = ('client_order_id', 'requested_amount', 'position_side', 'mode', 'created_at')

    patch = {prefix + key: None for key in suffixes + accounting_fields}

    patch[REPORT_FIELD] = None

    checkpoint = {

        'schema': 1 if kind == 'full' else 2, 'entry_id': carrier['entry_id'],

        'symbol': carrier['symbol'], 'scope': deepcopy(carrier['scope']), 'client_id': client_order_id,

        'prior_carrier_revision': carrier['revision'], 'marker_sha256': sha256(_bytes(marker)).hexdigest(),

    }

    if kind == 'partial':

        checkpoint['kind'] = kind

    patch[UNSENT_FIELD] = validate_locally_unsent_checkpoint(checkpoint, row={**row, **patch}, runtime_scope=runtime_scope)

    return patch





def clear_locally_unsent_full_intent(row, *, expected_revision, client_order_id,

        bot_name, mode_is_sim, symbol, runtime_scope):

    return clear_locally_unsent_intent(row, kind='full', expected_revision=expected_revision,

        client_order_id=client_order_id, bot_name=bot_name, mode_is_sim=mode_is_sim,

        symbol=symbol, runtime_scope=runtime_scope)





def validate_retired_batch_checkpoint(value, *, row, runtime_scope):
    """Bounded retained DATA; only the actual SQL reader can prove completion."""
    if type(value) is dict and type(value.get('schema')) is int and value['schema'] == 2:
        from trading.native_cash_price_evidence_v4 import validate_retired_checkpoint_v2
        return validate_retired_checkpoint_v2(value, row=row, runtime_scope=runtime_scope)
    _shape(value, RETIRED_FIELDS)
    if type(value['schema']) is not int or value['schema'] != 1:
        raise ValueError('retired checkpoint schema')
    carrier=row.get(FIELD)
    if (type(carrier) is not dict or value['entry_id'] != row.get('entry_id')
            or value['entry_id'] != carrier.get('entry_id')
            or _bytes(value['scope']) != _bytes(carrier.get('scope'))
            or _bytes(value['scope']) != _bytes(runtime_scope)):
        raise ValueError('retired checkpoint generation or actual scope differs')
    _revision(value['prior_carrier_revision'])
    if carrier['revision'] <= value['prior_carrier_revision']:
        raise ValueError('retired checkpoint must refer to a prior revision')
    for key in ('batch_sha256','plan_sha256','actual_bookings_sha256',
            'actual_events_sha256','held_carrier_sha256'):
        _hash(value[key])
    if len(_bytes(value)) > 4096:
        raise ValueError('retired checkpoint capacity')
    return deepcopy(value)

def retire_completed_cash_batch(row, *, expected_revision, completion_checkpoint,
        bot_name, mode_is_sim, symbol, runtime_scope):
    """Produce DATA postimage only; actual SQL completion remains caller duty."""
    if (type(completion_checkpoint) is dict and type(completion_checkpoint.get('schema')) is int
            and completion_checkpoint['schema'] == 2):
        from trading.native_cash_price_evidence_v4 import retire_completed_cash_batch_v2
        return retire_completed_cash_batch_v2(row, expected_revision=expected_revision,
            completion_checkpoint=completion_checkpoint, bot_name=bot_name,
            mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision)
    if carrier['revision'] != expected_revision:
        raise ValueError('stale completed-batch revision')
    batch=carrier['batch']
    if batch is None or batch['commit_ready'] is not None:
        raise ValueError('retire requires a held batch without prepared WAL')
    _shape(completion_checkpoint, RETIRED_FIELDS)
    if (type(completion_checkpoint['schema']) is not int or completion_checkpoint['schema'] != 1
            or _bytes(completion_checkpoint['scope']) != _bytes(runtime_scope)
            or completion_checkpoint['entry_id'] != carrier['entry_id']
            or completion_checkpoint['batch_sha256'] != batch['batch_sha256']
            or completion_checkpoint['plan_sha256'] != batch['durable_ref']['plan_sha256']
            or completion_checkpoint['prior_carrier_revision'] != expected_revision
            or completion_checkpoint['held_carrier_sha256'] != sha256(_bytes(carrier)).hexdigest()):
        raise ValueError('completion checkpoint differs from actual held batch')
    for key in ('batch_sha256','plan_sha256','actual_bookings_sha256',
            'actual_events_sha256','held_carrier_sha256'):
        _hash(completion_checkpoint[key])
    if any(f['cash_state'] != 'BOOKED' for f in carrier['fragments'][:batch['durable_ref']['fragment_count']]):
        raise ValueError('old plan physical consumers must be economically BOOKED')
    if any(f['cash_state'] == 'PREPARED' for f in carrier['fragments']):
        raise ValueError('prepared fragment blocks retirement')
    carrier['batch']=None
    carrier['revision']+=1
    patch={FIELD:carrier, RETIRED_FIELD:deepcopy(completion_checkpoint)}
    validate_physical_pending(carrier,row={**row,**patch},bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    validate_retired_batch_checkpoint(patch[RETIRED_FIELD],row={**row,**patch},runtime_scope=runtime_scope)
    return patch

def _fragment(f):
    _shape(f, FRAGMENT)
    _text(f['consumer_id'], 512)
    for key in ('client_id', 'order_id'):
        _text(f[key], error='canonical original bounded order ID required')
    if f['kind'] not in ('partial','full') or (f['cash_policy'] is not None and f['cash_policy'] not in POLICIES):
        raise ValueError('unsupported fragment kind/policy')
    req=_num(f['requested_contracts'],positive=True)
    cum=_num(f['cumulative_filled_contracts'],positive=True)
    closed=_num(f['closed_contracts'],positive=True)
    _num(f['observed_remaining_contracts'],nonnegative=True)
    _reporting_snapshot(f['reporting_snapshot'])
    if f['reporting_origin'] not in ('trigger','recovery'):
        raise ValueError('original report origin required')
    if f['reporting_origin']=='recovery' and (f['reporting_snapshot']['reason'] != RECOVERY_REASON[f['kind']]
            or any(f['reporting_snapshot'][key] is not None
                   for key in REPORT_ROW_FIELDS | {'trigger_move_pct','liquidation_price'})):
        raise ValueError('recovery fragment cannot invent historical telemetry')
    if not closed<=cum<=req: raise ValueError('inconsistent physical quantity')
    if f['price_basis'] not in ('order','fetch_order','trades','unknown'):
        raise ValueError('invalid price basis')
    if f['price_basis']=='unknown':
        if f['execution_price'] is not None: raise ValueError('unknown price must be None')
    else: _num(f['execution_price'],positive=True)
    if f['fee_basis'] not in ('observed','estimated','unknown'):
        raise ValueError('invalid fee basis')
    if f['fee_basis']=='unknown':
        if f['execution_fee_usdt'] is not None: raise ValueError('unknown fee must be None')
    else: _num(f['execution_fee_usdt'])
    _time(f['observed_close_time']); _interval(f['observed_interval_ms'])
    _interval(f['execution_observed_interval_ms']); _hash(f['execution_evidence_sha256'])
    first_ms=int(datetime.strptime(f['observed_close_time'], '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc).timestamp()*1000)
    if not f['observed_interval_ms'][0] <= first_ms+999 or not first_ms <= f['observed_interval_ms'][1]:
        raise ValueError('close timestamp outside actual observation interval')
    if f['native_fill_ms'] is not None and (type(f['native_fill_ms']) is not int or not 0<f['native_fill_ms']<2**63):
        raise ValueError('invalid native fill timestamp')
    if f['native_fill_ms'] is not None and f['native_fill_ms'] > f['execution_observed_interval_ms'][1]:
        raise ValueError('native execution postdates observed evidence')
    if f['cash_state'] == 'UNKNOWN':
        if f['cash_cost'] is not None or f['trade_key'] is not None:
            raise ValueError('unknown cash cannot carry cost or SQL key')
    elif f['cash_state'] in ('PREPARED','BOOKED'):
        if f['cash_policy'] is None: raise ValueError('known cash requires selected policy')
        _cash_decimal(f['cash_cost'])
        if f['cash_state'] == 'PREPARED':
            if f['trade_key'] is not None: raise ValueError('prepared cash has no SQL key')
        else:
            _trade_key(f['trade_key'])
    else:
        raise ValueError('unsupported cash state')
    b=f['accounting_basis']; _shape(b,BASIS)
    for k in ('entry_price','original_contracts','pre_fragment_contracts','pre_fragment_margin','leverage','contract_size'):
        _num(b[k],positive=True)
    for k in ('initial_entry_fee','fees_paid','funding_paid','funding_booked_on_partials'):
        if b[k] is not None: _num(b[k])
    for k in ('funding_booked_on_partials_known','entry_funding_window_unverified'):
        if b[k] is not None and type(b[k]) is not bool:
            raise ValueError('basis flag must be bool or None')
    if b['entry_fee_operand'] is not None:
        if type(b['entry_fee_operand']) is not float:
            raise ValueError('entry fee operand must be normalized float or None')
        _num(b['entry_fee_operand'])
    _hash(b['position_identity_sha256'])
    if len(_bytes(f)) > 8192:
        raise ValueError('physical fragment capacity exceeded')

def validate_physical_pending(value, *, row, bot_name, mode_is_sim, symbol, runtime_scope):
    if bot_name!='FUTREND' or mode_is_sim is not False or type(row) is not dict:
        raise ValueError('actual FUTREND LIVE context required')
    _shape(value,ROOT)
    if type(value['schema']) is not int or value['schema']!=1: raise ValueError('schema')
    _revision(value['revision']); _revision(value['physical_revision'])
    if value['physical_revision']>value['revision']: raise ValueError('revision ordering')
    _text(value['entry_id'],64); _text(value['symbol'],64); _time(value['buy_time'])
    expected=symbol if '/' in symbol else symbol+'/USDT:USDT'
    if value['symbol']!=expected or value['position_type'] not in ('LONG','SHORT'):
        raise ValueError('symbol or side')
    for key in ('entry_id','buy_time','position_type'):
        if value[key]!=row.get(key): raise ValueError('generation mismatch')
    scope=value['scope']; _shape(scope,frozenset(('bot','mode','venue','account_scope')))
    if scope['bot']!='FUTREND' or scope['mode']!='LIVE': raise ValueError('scope')
    _text(scope['venue'],32); _hash(scope['account_scope'])
    _shape(runtime_scope, frozenset(('bot','mode','venue','account_scope')))
    if scope != runtime_scope:
        raise ValueError('carrier differs from actual runtime scope')
    original=_num(value['original_contracts'],positive=True)
    _num(value['contract_size'],positive=True)
    remaining=_num(value['remaining_contracts'],nonnegative=True)
    if remaining>original: raise ValueError('remaining exceeds original')
    if row.get('original_amount') is not None and row['original_amount']!=original:
        raise ValueError('original amount mismatch')
    fragments=value['fragments']
    if type(fragments) is not list or len(fragments)>128: raise ValueError('fragment capacity')
    for f in fragments:
        _fragment(f)
    ids=set(); clients=set(); orders=set(); total=0.0
    previous_remaining=original
    previous_margin=None
    for index,f in enumerate(fragments):
        if f['consumer_id'] in ids or f['client_id'] in clients or f['order_id'] in orders:
            raise ValueError('duplicate consumer, client or order')
        ids.add(f['consumer_id']); clients.add(f['client_id']); orders.add(f['order_id']); total+=f['closed_contracts']
        if f['cash_policy'] in ('position_cash_v2_single','private_position_cash_batch_event_v3'):
            from trading.original_position_identity import normalize_entry_position_identity
            identity=normalize_entry_position_identity(row.get('entry_position_identity_v1'),
                entry_id=value['entry_id'], symbol=value['symbol'], contract_size=value['contract_size'])
            if identity['identity_sha256']!=f['accounting_basis']['position_identity_sha256']:
                raise ValueError('private basis differs from original entry identity')
        else:
            identity_hash=legacy_generation_identity_sha256(row,symbol=value['symbol'],runtime_scope=runtime_scope)
            if identity_hash!=f['accounting_basis']['position_identity_sha256']:
                raise ValueError('legacy basis differs from actual generation scope')
        basis=f['accounting_basis']
        if basis['original_contracts']!=original or basis['contract_size']!=value['contract_size']:
            raise ValueError('basis mismatch')
        if ('buy' not in row or 'leverage' not in row or basis['entry_price']!=row['buy']
                or basis['leverage']!=row['leverage']):
            raise ValueError('frozen basis differs from actual entry price/leverage')
        if not math.isclose(basis['pre_fragment_contracts'],previous_remaining,rel_tol=1e-9,abs_tol=1e-12):
            raise ValueError('pre-fragment quantity chain differs')
        if previous_margin is not None and not math.isclose(basis['pre_fragment_margin'],previous_margin,rel_tol=1e-9,abs_tol=1e-12):
            raise ValueError('pre-fragment margin chain differs')
        if f['closed_contracts']>previous_remaining and not math.isclose(
                f['closed_contracts'],previous_remaining,rel_tol=1e-9,abs_tol=1e-12):
            raise ValueError('fragment exceeds actual residual')
        observed_after=f['observed_remaining_contracts']
        following=(fragments[index+1]['accounting_basis']['pre_fragment_contracts']
                   if index+1<len(fragments) else remaining)
        if observed_after != following:
            raise ValueError('exact observed residual differs from following physical state')
        _num(observed_after,nonnegative=True)
        if observed_after>previous_remaining or not math.isclose(
                previous_remaining-f['closed_contracts'],observed_after,rel_tol=1e-9,abs_tol=1e-12):
            raise ValueError('observed residual chain differs from actual fill')
        previous_margin=basis['pre_fragment_margin']*(observed_after/previous_remaining)
        previous_remaining=observed_after
    if remaining>0 and previous_margin is not None and not math.isclose(_num(row.get('invested_usdt'),positive=True),previous_margin,rel_tol=1e-9,abs_tol=1e-12):
        raise ValueError('remaining margin differs from frozen basis')
    if not math.isclose(total+remaining,original,rel_tol=1e-9,abs_tol=1e-12):
        raise ValueError('physical quantity conservation')
    if remaining>0 and not math.isclose(_num(row.get('amount'),positive=True),remaining,rel_tol=1e-9,abs_tol=1e-12):
        raise ValueError('physical residual differs from row')
    if remaining==0 and row.get('verified_flat_pending_accounting') is not True:
        raise ValueError('flat checkpoint required')
    if value['batch'] is not None:
        _validate_batch(value['batch'],value,row)
    elif any(f['cash_state']=='PREPARED' for f in fragments):
        raise ValueError('prepared fragment requires durable batch WAL')
    if len(_bytes(value))>32768: raise ValueError('carrier capacity')
    return deepcopy(value)

def initialize_physical_pending(row, *, symbol, scope, contract_size, bot_name, mode_is_sim, runtime_scope):
    amount=_num(row.get('amount'),positive=True)
    original=row.get('original_amount',amount)
    if original!=amount or row.get('partial_sold') or row.get('accounting_pending_partials'):
        raise ValueError('unproven prior physical history')
    value=dict(schema=1,revision=1,physical_revision=1,entry_id=row.get('entry_id'),
        buy_time=row.get('buy_time'),symbol=(symbol if '/' in symbol else symbol+'/USDT:USDT'),position_type=row.get('position_type'),
        scope=deepcopy(scope),original_contracts=original,contract_size=contract_size,
        remaining_contracts=amount,fragments=[],batch=None)
    return {FIELD:validate_physical_pending(value,row=row,bot_name=bot_name,mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)}

def reserve_physical_capacity(row, *, bot_name, mode_is_sim, symbol, runtime_scope):
    """Conservative admission; callers must check immediately before submit.

    Reserve 8 KiB for bounded next execution, 16 KiB for a future commit
    record, and 2 KiB for its descriptor and JSON framing. This does not persist a reservation and grants no submit authority.
    """
    value=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    if len(value['fragments'])>=128 or len(_bytes(value))+8192+16384+2048>32768:
        raise ValueError('insufficient physical execution and commit capacity')
    return None
def stage_terminal_fragment(row, *, expected_revision, execution, observed_remaining_contracts, bot_name, mode_is_sim, symbol, runtime_scope):
    old=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision)
    if old['revision']!=expected_revision: raise ValueError('stale carrier')
    f=deepcopy(execution); _fragment(f)
    if len(old['fragments'])>=128:
        raise ValueError('fragment capacity exceeded')
    prior=old['remaining_contracts']
    observed=_num(observed_remaining_contracts,nonnegative=True)
    if f['observed_remaining_contracts'] != observed:
        raise ValueError('fragment residual differs from actual side observation')
    _bind_retained_report(f,row)
    if ((f['closed_contracts']>prior and not math.isclose(f['closed_contracts'],prior,rel_tol=1e-9,abs_tol=1e-12))
            or observed>prior or not math.isclose(prior-f['closed_contracts'],observed,rel_tol=1e-9,abs_tol=1e-12)):
        raise ValueError('actual fill and independently observed residual differ')
    # One terminal intent is represented by one fragment, never a cumulative resubmit.
    if f['cumulative_filled_contracts'] != f['closed_contracts']:
        raise ValueError('unproven cumulative baseline')
    b=f['accounting_basis']; prior=old['remaining_contracts']
    if _bytes(b['entry_fee_operand']) != _bytes(original_entry_fee_operand(row,f['kind'])):
        raise ValueError('entry fee operand differs from actual original row')
    if b['pre_fragment_contracts']!=prior or b['pre_fragment_margin']!=row.get('invested_usdt'):
        raise ValueError('pre-fragment basis mismatch')
    if b['entry_price']!=row.get('buy') or b['leverage']!=row.get('leverage'):
        raise ValueError('entry price/leverage differs')
    for key in ('initial_entry_fee','fees_paid','funding_paid','funding_booked_on_partials',
                'funding_booked_on_partials_known','entry_funding_window_unverified'):
        if b[key]!=row.get(key): raise ValueError('frozen original basis differs')
    prefix='partial_exit_' if f['kind']=='partial' else 'full_exit_'
    if (row.get(prefix+'client_order_id')!=f['client_id']
            or row.get(prefix+'requested_amount')!=f['requested_contracts']
            or row.get(prefix+'position_side')!=old['position_type']):
        raise ValueError('terminal fragment differs from persisted intent')
    remain=observed
    suffixes=('client_order_id','requested_amount','position_side','mode','created_at')
    patch={prefix+k:None for k in suffixes}
    patch[REPORT_FIELD]=None
    if f['kind']=='partial':
        patch['partial_exit_observed_filled']=None
        patch['partial_sold']=True
    else:
        for k in ('base_filled_amount','base_notional_sum','base_fee','outcome_uncertain'):
            patch[prefix+k]=False if k=='outcome_uncertain' else None
    if remain>0:
        patch.update(amount=remain,invested_usdt=b['pre_fragment_margin']*(remain/prior))
    else:
        patch['verified_flat_pending_accounting']=True
    # An unresolved WAL may already have committed: preserve it verbatim.
    # A batch without a WAL can be invalidated on new physical evidence.
    if old['batch'] is not None and old['batch']['commit_ready'] is None:
        old['batch']=None
    old['fragments'].append(f); old['remaining_contracts']=remain
    old['revision']+=1; old['physical_revision']+=1
    patch[FIELD]=validate_physical_pending(old,row={**row,**patch},bot_name=bot_name,mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    return patch

def enrich_execution_fragment(row, *, expected_revision, consumer_id, execution_evidence, bot_name, mode_is_sim, symbol, runtime_scope):
    old=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision)
    if old['revision']!=expected_revision: raise ValueError('stale carrier')
    if old['batch'] is not None and old['batch']['commit_ready'] is not None:
        raise ValueError('execution enrichment waits for actual WAL resolution')
    if old['batch'] is not None:
        old['batch']=None
    fields=frozenset(('execution_price','price_basis','execution_fee_usdt','fee_basis',
                      'execution_evidence_sha256','execution_observed_interval_ms'))
    if type(execution_evidence) is not dict or set(execution_evidence) not in (fields,fields|{'native_fill_ms'}):
        raise ValueError('closed execution evidence required')
    f=next((x for x in old['fragments'] if x['consumer_id']==consumer_id),None)
    if f is None: raise ValueError('missing fragment')
    for prefix,basis in (('execution_price','price_basis'),('execution_fee_usdt','fee_basis')):
        if f[basis]!='unknown' and (execution_evidence[prefix]!=f[prefix] or execution_evidence[basis]!=f[basis]):
            raise ValueError('known execution evidence cannot be overwritten')
    native=execution_evidence.get('native_fill_ms',f['native_fill_ms'])
    if f['native_fill_ms'] is not None and native != f['native_fill_ms']:
        raise ValueError('known native execution time cannot be overwritten')
    if native is not None:
        _exact_int(native)
    if not ((f['price_basis']=='unknown' and execution_evidence['price_basis']!='unknown')
            or (f['fee_basis']=='unknown' and execution_evidence['fee_basis']!='unknown')
            or (f['native_fill_ms'] is None and native is not None)):
        raise ValueError('evidence does not resolve unknown price, fee or native time')
    _hash(execution_evidence['execution_evidence_sha256'])
    if execution_evidence['execution_evidence_sha256']==f['execution_evidence_sha256']:
        raise ValueError('enrichment requires a new actual evidence digest')
    _interval(execution_evidence['execution_observed_interval_ms'])
    if execution_evidence['execution_observed_interval_ms'][0] < f['execution_observed_interval_ms'][1]:
        raise ValueError('enrichment observation predates original evidence')
    f.update(deepcopy(execution_evidence)); _fragment(f)
    old['revision']+=1; old['physical_revision']+=1
    return {FIELD:validate_physical_pending(old,row=row,bot_name=bot_name,mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)}

def assert_carrier_transition(before, after):
    """Reject carrier deletion, regressions and nonphysical/financial mutations.

    Full context/row validation remains a separate caller obligation.
    """
    if type(before) is not dict or type(after) is not dict:
        raise ValueError('position DATA required')
    if FIELD not in before:
        return
    if FIELD not in after:
        raise ValueError('carrier cannot be removed by update')
    a=before[FIELD]; b=after[FIELD]
    _shape(a,ROOT); _shape(b,ROOT)
    if a==b: return
    if b['revision']!=a['revision']+1:
        raise ValueError('carrier revision must increase once')
    fixed=ROOT-frozenset(('revision','physical_revision','remaining_contracts','fragments','batch'))
    if any(a[k]!=b[k] for k in fixed): raise ValueError('carrier identity changed')
    old=a['fragments']; new=b['fragments']
    if type(old) is not list or type(new) is not list: raise ValueError('fragments')
    if b['physical_revision']==a['physical_revision']:
        return _assert_cash_transition(a,b)
    if b['physical_revision']!=a['physical_revision']+1:
        raise ValueError('physical revision must increase once')
    prior_batch=a['batch']
    pending_wal=prior_batch is not None and prior_batch['commit_ready'] is not None
    if len(new)==len(old)+1 and new[:-1]==old:
        if b['batch'] != (prior_batch if pending_wal else None):
            raise ValueError('physical append must preserve unresolved WAL')
        f=new[-1]; _fragment(f)
        if f['cash_state']!='UNKNOWN': raise ValueError('new execution cash must start unknown')
        observed=_num(b['remaining_contracts'],nonnegative=True)
        if f['observed_remaining_contracts'] != observed:
            raise ValueError('fragment residual differs from appended physical state')
        _bind_retained_report(f,before)
        if (observed>a['remaining_contracts']
                or not math.isclose(a['remaining_contracts']-f['closed_contracts'],observed,rel_tol=1e-9,abs_tol=1e-12)):
            raise ValueError('physical append differs from observed residual')
        if observed==0 and after.get('verified_flat_pending_accounting') is not True:
            raise ValueError('flat marker required for observed zero residual')
        basis=f['accounting_basis']
        if basis['pre_fragment_contracts'] != a['remaining_contracts']:
            raise ValueError('append pre-fragment quantity differs')
        if ('amount' not in before or before['amount'] != a['remaining_contracts']
                or 'invested_usdt' not in before or basis['pre_fragment_margin'] != before['invested_usdt']
                or 'buy' not in before or basis['entry_price'] != before['buy']
                or 'leverage' not in before or basis['leverage'] != before['leverage']):
            raise ValueError('append lacks actual pre-fragment basis')
        if _bytes(basis['entry_fee_operand']) != _bytes(original_entry_fee_operand(before,f['kind'])):
            raise ValueError('append entry fee operand differs from actual original row')
        for key in ('initial_entry_fee','fees_paid'):
            if basis[key] != before.get(key):
                raise ValueError('append frozen entry fee inputs differ')
        if ('funding_paid' not in before
                or basis['funding_paid'] != before['funding_paid']):
            raise ValueError('append frozen basis differs')
        # Original entry rows may omit the booked-partials operand. Preserve
        # that unknown None basis; never invent a zero or change a known value.
        if basis['funding_booked_on_partials'] != before.get('funding_booked_on_partials'):
            raise ValueError('append frozen basis differs')
        for key in ('funding_booked_on_partials_known','entry_funding_window_unverified'):
            if basis[key] != before.get(key):
                raise ValueError('append funding flag differs from actual preimage')
        prefix='partial_exit_' if f['kind']=='partial' else 'full_exit_'
        for suffix, expected in (('client_order_id',f['client_id']),
                ('requested_amount',f['requested_contracts']),('position_side',a['position_type'])):
            if prefix+suffix not in before or before[prefix+suffix] != expected:
                raise ValueError('append differs from actual persisted intent')
        return
    if pending_wal or b['batch'] is not None:
        raise ValueError('enrichment requires resolution of retained WAL')
    if len(new)!=len(old) or b['remaining_contracts']!=a['remaining_contracts']:
        raise ValueError('fragments removed or reordered')
    changed=[(x,y) for x,y in zip(old,new) if x!=y]
    if len(changed)!=1: raise ValueError('exactly one enrichment required')
    x,y=changed[0]; _fragment(x); _fragment(y)
    editable=frozenset(('execution_price','price_basis','execution_fee_usdt','fee_basis',
        'native_fill_ms','execution_evidence_sha256','execution_observed_interval_ms'))
    if any(x[k]!=y[k] for k in FRAGMENT-editable): raise ValueError('physical facts changed')
    for val,basis in (('execution_price','price_basis'),('execution_fee_usdt','fee_basis')):
        if x[basis]!='unknown' and (x[val]!=y[val] or x[basis]!=y[basis]):
            raise ValueError('known evidence changed')
    if x['native_fill_ms'] is not None and y['native_fill_ms']!=x['native_fill_ms']:
        raise ValueError('known native execution time cannot be overwritten')
    if not ((x['price_basis']=='unknown' and y['price_basis']!='unknown')
            or (x['fee_basis']=='unknown' and y['fee_basis']!='unknown')
            or (x['native_fill_ms'] is None and y['native_fill_ms'] is not None)):
        raise ValueError('evidence does not resolve unknown price, fee or native time')
    if y['execution_evidence_sha256']==x['execution_evidence_sha256']:
        raise ValueError('enrichment requires a new actual evidence digest')
    if y['execution_observed_interval_ms'][0] < x['execution_observed_interval_ms'][1]:
        raise ValueError('enrichment observation predates original evidence')

# FINANCIAL_PURE_TRANSITIONS

# Closed pure accounting WAL DATA. These functions never read or write SQL,
# and their callers must prove actual source, prefix, claim and commit facts.
BATCH_FIELDS=frozenset(('schema','batch_sha256','policy_id','physical_revision',
    'physical_set_sha256','source_windows','source_digests','allocation_digest',
    'allocation_count','commit_ready','durable_ref'))
WINDOW_FIELDS=frozenset(('activity_since_ms','activity_until_ms','funding_since_ms',
    'funding_until_ms','observation_lower_ms','observation_upper_ms'))
DIGEST_FIELDS=frozenset(('entry_identity_sha256','activity_facts_sha256',
    'funding_facts_sha256','bookings_read_sha256','cash_events_read_sha256','source_policy_sha256'))
READY_FIELDS=frozenset(('schema','kind','consumer_id','prepared_revision','physical_revision',
    'physical_set_sha256','batch_sha256','bookings_sha256','events_sha256',
    'known_cost_decimal','payload','payload_sha256'))
REFERENCE_FIELDS=frozenset(('schema','plan_sha256','fragment_count','payment_count'))

def _exact_int(value, minimum=1, maximum=2**63-1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError('bounded exact integer required')
    return value

def _cash_decimal(value):
    try:
        from trading.futrend_cash_batch_plan import decimal_text
        return decimal_text(value)
    except ImportError as exc:
        raise ValueError('original canonical cash validator unavailable') from exc

def _trade_key(value):
    _shape(value,frozenset(('trade_id','payload_sha256')))
    _exact_int(value['trade_id']); _hash(value['payload_sha256'])

def _event_key(value):
    _shape(value,frozenset(('committed_record_id','payload_sha256')))
    _exact_int(value['committed_record_id']); _hash(value['payload_sha256'])

def _physical_digest(carrier):
    try:
        from trading.futrend_cash_batch_plan import physical_set_sha256
        return physical_set_sha256(carrier)
    except ImportError as exc:
        raise ValueError('original physical set digest unavailable') from exc

def _payload_digest(payload):
    return sha256(_bytes(payload)).hexdigest()

def _validate_ready(ready, batch, carrier, row):
    if type(ready) is dict and type(ready.get('schema')) is int and ready['schema'] == 2:
        from trading.native_cash_price_evidence_v4 import validate_ready_v2
        return validate_ready_v2(ready, batch, carrier, row)
    _shape(ready,READY_FIELDS)
    if type(ready['schema']) is not int or ready['schema'] != 1:
        raise ValueError('commit-ready schema')
    if ready['kind'] not in ('trade','cash_event'):
        raise ValueError('commit-ready kind')
    _text(ready['consumer_id'],512)
    _exact_int(ready['prepared_revision']); _exact_int(ready['physical_revision'])
    for key in ('physical_set_sha256','batch_sha256','bookings_sha256','events_sha256','payload_sha256'):
        _hash(ready[key])
    if (ready['physical_revision'] != batch['physical_revision']
            or ready['physical_set_sha256'] != batch['physical_set_sha256']
            or ready['batch_sha256'] != batch['batch_sha256']
            or ready['prepared_revision'] > carrier['revision']):
        raise ValueError('commit-ready batch/revision binding differs')
    _cash_decimal(ready['known_cost_decimal'])
    payload=ready['payload']
    if ready['kind'] == 'trade':
        try:
            from core.database import validate_futrend_normalized_trade_payload
            from trading.futrend_cash_batch_plan import TRADE_FIELDS
        except ImportError as exc:
            raise ValueError('original normalized trade validator unavailable') from exc
        _shape(payload,frozenset(TRADE_FIELDS))
        if validate_futrend_normalized_trade_payload(payload) != payload:
            raise ValueError('normalized original trade payload differs')
        target=next((f for f in carrier['fragments'] if f['consumer_id']==ready['consumer_id']),None)
        if (target is None or target['cash_state']!='PREPARED'
                or target['cash_cost']!=ready['known_cost_decimal']
                or target['cash_policy']!=batch['policy_id']
                or payload['is_partial']!=int(target['kind']=='partial')
                or payload['entry_id']!=carrier['entry_id']
                or payload['exchange_order_id']!=target['order_id']
                or payload['buy_time']!=carrier['buy_time']
                or payload['sell_time']!=target['observed_close_time']
                or payload['symbol']!=carrier['symbol'].split('/')[0]
                or payload['position_type']!=carrier['position_type']
                or payload['sell_price']!=target['execution_price']
                or payload['buy_price']!=target['accounting_basis']['entry_price']
                or payload['leverage']!=target['accounting_basis']['leverage']
                or payload['funding_paid']!=float(_cash_decimal(ready['known_cost_decimal']))):
            raise ValueError('commit-ready trade differs from physical fragment')
        _bind_ready_trade_evidence(payload,target,batch,carrier,row,ready)
    else:
        try:
            from trading.futrend_cash_event_schema import validate_event_payload
        except ImportError as exc:
            raise ValueError('original event payload validator unavailable') from exc
        if validate_event_payload(payload) != payload:
            raise ValueError('event payload differs')
        from trading.original_position_identity import normalize_entry_position_identity
        identity=normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=carrier['entry_id'], symbol=carrier['symbol'],contract_size=carrier['contract_size'])
        if (payload['position_id']!=identity['position_id']
                or payload['policy_id']!=batch['policy_id']
                or payload['source_facts_sha256']!=batch['source_digests']['funding_facts_sha256']
                or payload['activity_facts_sha256']!=batch['source_digests']['activity_facts_sha256']
                or payload['observation_lower_ms']!=batch['source_windows']['observation_lower_ms']
                or payload['observation_upper_ms']!=batch['source_windows']['observation_upper_ms']):
            raise ValueError('event actual entry or source window differs')
        if (payload['disposition'] != 'settlement_adjustment'
                or ready['consumer_id'] != 'funding:' + payload['event_id']
                or payload['allocation_consumer_id'] is not None
                or payload['entry_id'] != carrier['entry_id']
                or payload['symbol'] != carrier['symbol'].split('/')[0]
                or payload['position_type'] != carrier['position_type']
                or payload['scope_sha256'] != _payload_digest(carrier['scope'])
                or payload['batch_sha256'] != batch['batch_sha256']
                or payload['signed_cost_decimal'] != ready['known_cost_decimal']):
            raise ValueError('commit-ready adjustment differs from generation/batch')
    if _payload_digest(payload)!=ready['payload_sha256'] or len(_bytes(ready))>16384:
        raise ValueError('commit-ready payload digest or byte bound differs')

def _bind_ready_trade_evidence(payload, target, batch, carrier, row, ready):
    """Bind original versioned evidence DATA; never qualify source/SQL authority."""
    try:
        from trading.funding_evidence import decode_funding_evidence
    except ImportError as exc:
        raise ValueError('original funding evidence dispatcher unavailable') from exc
    evidence=decode_funding_evidence(payload['funding_evidence_json'])
    if type(evidence) is not dict:
        raise ValueError('versioned original funding evidence required')
    policy=batch['policy_id']; version=evidence.get('schema_version')
    if type(version) is not int:
        raise ValueError('exact original funding evidence version required')
    if policy in ('legacy_history_scaling_v1','legacy_private_account_delta_v1'):
        if version!=1: raise ValueError('legacy policy requires original schema1')
        if policy=='legacy_private_account_delta_v1' and evidence.get('source')!='private_account_payments':
            raise ValueError('account-delta policy requires original private account source')
        if policy=='legacy_history_scaling_v1' and evidence.get('source')=='private_account_payments':
            raise ValueError('private account source cannot be relabelled as history scaling')
    elif policy=='position_cash_v2_single':
        if version!=2: raise ValueError('single private policy requires schema2')
    elif policy=='private_position_cash_batch_event_v3':
        if version!=3: raise ValueError('private batch policy requires schema3')
    else:
        raise ValueError('unsupported funding policy')
    allocation=evidence.get('allocation')
    if type(allocation) is not dict:
        raise ValueError('original evidence allocation required')
    fragment_base=_num(allocation.get('fragment_base_quantity'),positive=True)
    original_base=_num(allocation.get('pos_base_quantity'),positive=True)
    if (not math.isclose(fragment_base,target['closed_contracts']*carrier['contract_size'],rel_tol=1e-12,abs_tol=0.)
            or not math.isclose(original_base,carrier['original_contracts']*carrier['contract_size'],rel_tol=1e-12,abs_tol=0.)):
        raise ValueError('original evidence allocation differs from physical basis')
    if version in (2,3):
        from trading.original_position_identity import normalize_entry_position_identity
        identity=normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=carrier['entry_id'],symbol=carrier['symbol'],contract_size=carrier['contract_size'])
        if identity['identity_sha256']!=target['accounting_basis']['position_identity_sha256']:
            raise ValueError('private evidence entry identity differs')
        if version==2:
            position=evidence['position']
            if (position['position_id']!=identity['position_id']
                    or position['entry_identity_sha256']!=identity['identity_sha256']
                    or position['close_order_id']!=target['order_id']
                    or position['fragment_cost_decimal']!=ready['known_cost_decimal']
                    or position['funding_facts_sha256']!=batch['source_digests']['funding_facts_sha256']
                    or position['activity_facts_sha256']!=batch['source_digests']['activity_facts_sha256']
                    or position['bookings_read_sha256']!=batch['source_digests']['bookings_read_sha256']):
                raise ValueError('single private evidence source/PID/prefix differs')
        else:
            facts=evidence['batch']; prefix=facts['actual_prefix']
            if (facts['durable_ref']!=batch['durable_ref'] or facts['batch_sha256']!=batch['batch_sha256']
                    or facts['consumer_id']!=ready['consumer_id'] or facts['position_id']!=identity['position_id']
                    or facts['scope_sha256']!=_payload_digest(carrier['scope'])
                    or facts['entry_identity_sha256']!=identity['identity_sha256']
                    or facts['physical_revision']!=batch['physical_revision']
                    or facts['physical_set_sha256']!=batch['physical_set_sha256']
                    or facts['source_policy_sha256']!=batch['source_digests']['source_policy_sha256']
                    or facts['funding_facts_sha256']!=batch['source_digests']['funding_facts_sha256']
                    or facts['activity_facts_sha256']!=batch['source_digests']['activity_facts_sha256']
                    or facts['source_windows']!=batch['source_windows']
                    or facts['fragment_cost_decimal']!=ready['known_cost_decimal']
                    or prefix['bookings_sha256']!=ready['bookings_sha256']
                    or prefix['events_sha256']!=ready['events_sha256']):
                raise ValueError('batch evidence physical/source/SQL prefix differs')

def _validate_batch(batch, carrier, row):
    if type(batch) is dict and type(batch.get('schema')) is int and batch['schema'] == 2:
        from trading.native_cash_price_evidence_v4 import validate_batch_v2
        return validate_batch_v2(batch, carrier, row)
    _shape(batch,BATCH_FIELDS)
    if type(batch['schema']) is not int or batch['schema']!=1 or batch['policy_id'] not in POLICIES:
        raise ValueError('batch schema or policy')
    _exact_int(batch['physical_revision'])
    for key in ('batch_sha256','physical_set_sha256','allocation_digest'):
        _hash(batch[key])
    _exact_int(batch['allocation_count'],0,128)
    ref=batch['durable_ref']; _shape(ref,REFERENCE_FIELDS)
    if type(ref['schema']) is not int or ref['schema']!=1: raise ValueError('plan reference schema')
    _hash(ref['plan_sha256']); _exact_int(ref['fragment_count'],1,128); _exact_int(ref['payment_count'],0,500)
    if ref['fragment_count'] > len(carrier['fragments']):
        raise ValueError('durable plan fragment count exceeds current physical history')
    windows=batch['source_windows']; _shape(windows,WINDOW_FIELDS)
    private=batch['policy_id']=='private_position_cash_batch_event_v3'
    for value in windows.values():
        if value is None:
            if private: raise ValueError('private batch source window required')
        else: _exact_int(value)
    if windows['observation_lower_ms'] is None or windows['observation_upper_ms'] is None:
        raise ValueError('real batch observation window required')
    for lo,hi in (('activity_since_ms','activity_until_ms'),('funding_since_ms','funding_until_ms'),
                  ('observation_lower_ms','observation_upper_ms')):
        if (windows[lo] is None) != (windows[hi] is None):
            raise ValueError('source window endpoints must be paired')
        if windows[lo] is not None and windows[hi] is not None and windows[lo]>windows[hi]:
            raise ValueError('reversed batch source window')
    digests=batch['source_digests']; _shape(digests,DIGEST_FIELDS)
    for key,value in digests.items():
        if value is None and not private and key in ('entry_identity_sha256','activity_facts_sha256'):
            continue
        _hash(value)
    body={k:v for k,v in batch.items() if k not in ('batch_sha256','commit_ready')}
    if _payload_digest(body)!=batch['batch_sha256']:
        raise ValueError('immutable batch descriptor digest differs')
    ready=batch['commit_ready']
    if batch['physical_revision'] == carrier['physical_revision']:
        if ref['fragment_count'] != len(carrier['fragments']) or batch['physical_set_sha256']!=_physical_digest(carrier):
            raise ValueError('batch physical set differs')
    else:
        # Only append-only physical progress may coexist with an unresolved WAL.
        # The first later fragment holds the exact actual old residual scalar.
        count=ref['fragment_count']
        if (ready is None or batch['physical_revision'] >= carrier['physical_revision']
                or count >= len(carrier['fragments'])):
            raise ValueError('stale batch has no unresolved WAL or later physical fragment')
        snapshot=deepcopy(carrier)
        snapshot['physical_revision']=batch['physical_revision']
        snapshot['remaining_contracts']=carrier['fragments'][count]['accounting_basis']['pre_fragment_contracts']
        snapshot['fragments']=deepcopy(carrier['fragments'][:count])
        if batch['physical_set_sha256'] != _physical_digest(snapshot):
            raise ValueError('old prepared physical history is not preserved')
    prepared=[f for f in carrier['fragments'] if f['cash_state']=='PREPARED']
    if ready is None:
        if prepared: raise ValueError('prepared fragment lacks commit-ready WAL')
    else:
        _validate_ready(ready,batch,carrier,row)
        if ready['kind']=='trade':
            if len(prepared)!=1 or prepared[0]['consumer_id']!=ready['consumer_id']:
                raise ValueError('one prepared fragment required')
        elif prepared:
            raise ValueError('adjustment cannot prepare a fragment')

def prepare_cash_commit(row, *, expected_revision, batch_descriptor, commit_ready,
        bot_name, mode_is_sim, symbol, runtime_scope):
    if (type(batch_descriptor) is dict and type(batch_descriptor.get('schema')) is int
            and batch_descriptor['schema'] == 2):
        from trading.native_cash_price_evidence_v4 import prepare_cash_commit_v2
        return prepare_cash_commit_v2(row, expected_revision=expected_revision,
            batch_descriptor=batch_descriptor, commit_ready=commit_ready, bot_name=bot_name,
            mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision)
    if carrier['revision']!=expected_revision: raise ValueError('stale carrier revision')
    batch=deepcopy(batch_descriptor); ready=deepcopy(commit_ready)
    _shape(batch,BATCH_FIELDS)
    if batch['commit_ready'] is not None or (carrier['batch'] is not None and carrier['batch']['commit_ready'] is not None):
        raise ValueError('another commit-ready WAL exists')
    if carrier['batch'] is not None and carrier['batch'] != batch:
        raise ValueError('previous immutable batch differs')
    _shape(ready,READY_FIELDS)
    if ready['prepared_revision'] != carrier['revision']+1:
        raise ValueError('commit-ready revision differs')
    if ready['kind']=='trade':
        target=next((f for f in carrier['fragments'] if f['consumer_id']==ready['consumer_id']),None)
        if target is None or target['cash_state']!='UNKNOWN':
            raise ValueError('trade fragment is not unknown')
        if target['cash_policy'] is None:
            if batch['policy_id'] not in ('legacy_history_scaling_v1','legacy_private_account_delta_v1'):
                raise ValueError('unknown legacy source cannot become a private policy')
            target['cash_policy']=batch['policy_id']
        elif target['cash_policy'] != batch['policy_id']:
            raise ValueError('selected cash policy cannot be relabelled')
        if target['execution_price'] is None or target['execution_fee_usdt'] is None:
            raise ValueError('trade execution evidence incomplete')
        _cash_decimal(ready['known_cost_decimal'])
        target['cash_state']='PREPARED'; target['cash_cost']=ready['known_cost_decimal']
    elif ready['kind']!='cash_event':
        raise ValueError('unknown commit-ready kind')
    batch['commit_ready']=ready
    carrier['batch']=batch; carrier['revision']+=1
    return {FIELD:validate_physical_pending(carrier,row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)}

def mark_booked(row, *, expected_revision, consumer_id, trade_key, batch_sha256,
        bot_name, mode_is_sim, symbol, runtime_scope):
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision); _trade_key(trade_key); _hash(batch_sha256)
    if carrier['revision']!=expected_revision: raise ValueError('stale carrier revision')
    batch=carrier['batch']
    if batch is None or batch['batch_sha256']!=batch_sha256:
        raise ValueError('missing or different immutable batch')
    target=next((f for f in carrier['fragments'] if f['consumer_id']==consumer_id),None)
    if target is None: raise ValueError('unknown physical consumer')
    if target['cash_state']=='BOOKED':
        if target['trade_key']!=trade_key: raise ValueError('booked SQL identity differs')
        return {FIELD:carrier}
    ready=batch['commit_ready']
    if (ready is None or ready['kind']!='trade' or ready['consumer_id']!=consumer_id
            or target['cash_state']!='PREPARED' or trade_key['payload_sha256']!=ready['payload_sha256']):
        raise ValueError('SQL record does not match prepared trade WAL')
    target['cash_state']='BOOKED'; target['trade_key']=deepcopy(trade_key)
    if batch['physical_revision'] != carrier['physical_revision']:
        carrier['batch']=None
    else:
        batch['commit_ready']=None
    carrier['revision']+=1
    return {FIELD:validate_physical_pending(carrier,row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)}

def acknowledge_cash_adjustment(row, *, expected_revision, event_key, payload_sha256,
        bot_name, mode_is_sim, symbol, runtime_scope):
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision); _event_key(event_key); _hash(payload_sha256)
    if carrier['revision']!=expected_revision: raise ValueError('stale carrier revision')
    batch=carrier['batch']; ready=None if batch is None else batch['commit_ready']
    if (ready is None or ready['kind']!='cash_event' or ready['payload_sha256']!=payload_sha256
            or event_key['payload_sha256']!=payload_sha256):
        raise ValueError('SQL event record does not match prepared adjustment WAL')
    if batch['physical_revision'] != carrier['physical_revision']:
        carrier['batch']=None
    else:
        batch['commit_ready']=None
    carrier['revision']+=1
    return {FIELD:validate_physical_pending(carrier,row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)}

def _assert_cash_transition(before, after):
    """Enforce the same closed single-record WAL progression as the helpers."""
    if (before['remaining_contracts']!=after['remaining_contracts']
            or len(before['fragments'])!=len(after['fragments'])):
        raise ValueError('cash transition cannot alter physical inventory')
    old_batch,new_batch=before['batch'],after['batch']
    old_ready=None if old_batch is None else old_batch['commit_ready']
    new_ready=None if new_batch is None else new_batch['commit_ready']
    differences=[(x,y) for x,y in zip(before['fragments'],after['fragments']) if x!=y]
    if old_ready is None and new_ready is not None:
        if new_batch is None:
            raise ValueError('prepare requires immutable batch')
        if old_batch is not None and {k:v for k,v in old_batch.items() if k!='commit_ready'} != {k:v for k,v in new_batch.items() if k!='commit_ready'}:
            raise ValueError('prepare cannot replace existing batch')
        if new_ready['prepared_revision']!=after['revision']:
            raise ValueError('prepared revision differs')
        if new_ready['kind']=='trade':
            if len(differences)!=1: raise ValueError('one trade fragment must prepare')
            x,y=differences[0]
            if (x['consumer_id']!=new_ready['consumer_id'] or x['cash_state']!='UNKNOWN'
                    or y['cash_state']!='PREPARED' or y['cash_cost']!=new_ready['known_cost_decimal']
                    or y['trade_key'] is not None):
                raise ValueError('invalid trade prepare progression')
            editable={'cash_policy','cash_state','cash_cost'}
            if any(x[k]!=y[k] for k in FRAGMENT-editable):
                raise ValueError('cash prepare changed physical fragment')
            if x['cash_policy'] is None:
                if y['cash_policy'] not in ('legacy_history_scaling_v1','legacy_private_account_delta_v1'):
                    raise ValueError('unknown source cannot gain private authority')
            elif y['cash_policy']!=x['cash_policy']:
                raise ValueError('cash policy relabel forbidden')
            native_pair = (type(new_batch.get('schema')) is int and new_batch['schema'] == 2
                and new_batch['policy_id'] == 'native_cash_allocation_r1_v4'
                and type(new_ready.get('schema')) is int and new_ready['schema'] == 2
                and new_ready.get('producer_semantics') == 'original_net_minus_actual_B_v1'
                and x['cash_policy'] == y['cash_policy'] == 'private_position_cash_batch_event_v3')
            if y['cash_policy']!=new_batch['policy_id'] and not native_pair:
                raise ValueError('fragment policy differs from batch')
        elif new_ready['kind']=='cash_event':
            if differences: raise ValueError('adjustment prepare cannot fabricate fragment')
        else:
            raise ValueError('unsupported commit kind')
        return
    if old_ready is not None and new_ready is None:
        if new_batch is None:
            if old_batch['physical_revision']==before['physical_revision']:
                raise ValueError('current immutable batch cannot disappear')
        elif {k:v for k,v in old_batch.items() if k!='commit_ready'} != {k:v for k,v in new_batch.items() if k!='commit_ready'}:
            raise ValueError('ACK cannot replace batch')
        if old_ready['kind']=='trade':
            if len(differences)!=1: raise ValueError('one prepared trade must be marked')
            x,y=differences[0]
            if (x['consumer_id']!=old_ready['consumer_id'] or x['cash_state']!='PREPARED'
                    or y['cash_state']!='BOOKED' or y['cash_cost']!=x['cash_cost']
                    or y['trade_key'] is None):
                raise ValueError('invalid booked progression')
            _trade_key(y['trade_key'])
            if y['trade_key']['payload_sha256']!=old_ready['payload_sha256']:
                raise ValueError('booked SQL key differs from WAL')
            if any(x[k]!=y[k] for k in FRAGMENT-{'cash_state','trade_key'}):
                raise ValueError('ACK changed immutable trade facts')
        elif old_ready['kind']=='cash_event':
            if differences: raise ValueError('adjustment ACK cannot fabricate fragment')
        else:
            raise ValueError('unsupported commit kind')
        return
    raise ValueError('cash transition is not an exact prepare or ACK')

ABORT_FENCE_KEY_FIELDS=frozenset(('fence_id','scope_sha256','entry_id','plan_sha256',
    'consumer_id','payload_sha256','fence_record_sha256'))

def validate_abort_fence_reference(value, *, row, bot_name, mode_is_sim, runtime_scope):
    """Validate retained fence identity DATA; SQL authority is checked elsewhere."""
    if type(value) is dict and type(value.get('schema')) is int and value['schema'] == 2:
        from trading.native_cash_price_evidence_v4 import validate_abort_fence_v2
        return validate_abort_fence_v2(value, row=row, bot_name=bot_name,
            mode_is_sim=mode_is_sim, runtime_scope=runtime_scope)
    if bot_name!='FUTREND' or mode_is_sim is not False or type(row) is not dict:
        raise ValueError('actual FUTREND LIVE context required')
    _shape(runtime_scope,frozenset(('bot','mode','venue','account_scope')))
    if runtime_scope['bot']!='FUTREND' or runtime_scope['mode']!='LIVE':
        raise ValueError('actual runtime scope required')
    _text(runtime_scope['venue'],32); _hash(runtime_scope['account_scope'])
    _shape(value,ABORT_FENCE_KEY_FIELDS)
    _exact_int(value['fence_id']); _text(value['entry_id'],64); _text(value['consumer_id'],512)
    for name in ('scope_sha256','plan_sha256','payload_sha256','fence_record_sha256'):
        _hash(value[name])
    if (value['entry_id']!=row.get('entry_id')
            or value['scope_sha256']!=_payload_digest(runtime_scope)
            or value['fence_record_sha256']!=_payload_digest({k:v for k,v in value.items() if k!='fence_record_sha256'})):
        raise ValueError('abort fence reference identity differs')
    return deepcopy(value)

def discard_uncommitted_cash_commit(row, *, expected_revision, abort_fence_record_key,
        bot_name, mode_is_sim, symbol, runtime_scope):
    """Pure proposed reset, usable only after actual atomic SQL fence is proven.

    The returned patch is DATA, never proof of SQL absence or permission to
    mutate a claim. Generic carrier transition deliberately rejects this reset
    until a separately source-bound SQL-fence-aware state path is integrated.
    """
    if (type(abort_fence_record_key) is dict and type(abort_fence_record_key.get('schema')) is int
            and abort_fence_record_key['schema'] == 2):
        from trading.native_cash_price_evidence_v4 import discard_uncommitted_cash_commit_v2
        return discard_uncommitted_cash_commit_v2(row, expected_revision=expected_revision,
            abort_fence_record_key=abort_fence_record_key, bot_name=bot_name,
            mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)
    _revision(expected_revision)
    if carrier['revision']!=expected_revision: raise ValueError('stale carrier revision')
    batch=carrier['batch']; ready=None if batch is None else batch['commit_ready']
    if ready is None: raise ValueError('no unresolved commit-ready WAL')
    key=abort_fence_record_key; _shape(key,ABORT_FENCE_KEY_FIELDS)
    _exact_int(key['fence_id']); _text(key['entry_id'],64); _text(key['consumer_id'],512)
    for name in ('scope_sha256','plan_sha256','payload_sha256','fence_record_sha256'):
        _hash(key[name])
    if (_payload_digest({k:v for k,v in key.items() if k!='fence_record_sha256'}) != key['fence_record_sha256']
            or key['scope_sha256']!=_payload_digest(carrier['scope'])
            or key['entry_id']!=carrier['entry_id']
            or key['plan_sha256']!=batch['durable_ref']['plan_sha256']
            or key['consumer_id']!=ready['consumer_id']
            or key['payload_sha256']!=ready['payload_sha256']):
        raise ValueError('SQL abort fence differs from exact held WAL identity')
    if ready['kind']=='trade':
        target=next((f for f in carrier['fragments'] if f['consumer_id']==ready['consumer_id']),None)
        if target is None or target['cash_state']!='PREPARED':
            raise ValueError('held trade WAL lacks its prepared fragment')
        target['cash_state']='UNKNOWN'; target['cash_cost']=None
        # Policy remains selected: never silently reclassify an observed source.
    elif ready['kind']!='cash_event':
        raise ValueError('unsupported abort WAL kind')
    carrier['batch']=None; carrier['revision']+=1
    patch={FIELD:validate_physical_pending(carrier,row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,symbol=symbol,runtime_scope=runtime_scope)}
    patch[ABORT_FIELD]=validate_abort_fence_reference(key,row=row,bot_name=bot_name,
        mode_is_sim=mode_is_sim,runtime_scope=runtime_scope)
    return patch
