"""Closed native publication/price DATA, never a SQL, receipt or authority grant.

The original producer still subtracts its actual finite binary64 B operand.
Exact coupled R1 allocation and the conversion remainder remain separate.
"""
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
import math
import re

from trading.futrend_cash_batch_plan import canonical, digest, decimal_text, hash_text, integer, shape, stamp, token
from trading.funding_allocation_v3_r1 import authority_flags, rational

POLICY = 'native_cash_allocation_r1_v4'
PHYSICAL_POLICY = 'private_position_cash_batch_event_v3'
PRODUCER_SEMANTICS = 'original_net_minus_actual_B_v1'
REFERENCE_FIELDS = frozenset(('schema', 'publication_sha256', 'source_plan_sha256',
    'admission_id', 'native_index_version', 'native_count', 'fragment_count',
    'page_count', 'publication_root', 'source_operation_id', 'uid_receipt_id',
    'allocation_head_epoch'))
OPERAND_FIELDS = frozenset(('producer_semantics', 'allocation_exact',
    'actual_subtracted_B', 'operand_remainder'))
EVIDENCE_FIELDS = frozenset(('schema_version', 'kind', 'scope', 'entry_id',
    'position_id', 'entry_identity_sha256', 'symbol', 'buy_time', 'sell_time',
    'is_partial', 'exchange_order_id', 'consumer_id', 'publication_sha256',
    'batch_sha256', 'source_plan_sha256', 'admission_id', 'native_index_version',
    'native_count', 'publication_root', 'bookings_read_sha256',
    'cash_events_read_sha256', 'authority_flags')) | OPERAND_FIELDS


def validate_operand_data(value, *, known_cost_decimal=None):
    """Verify the exact original candidate algorithm and its actual operand."""
    from trading.funding_money_bridge_v3 import binary64_candidate_data
    if value['producer_semantics'] != PRODUCER_SEMANTICS:
        raise ValueError('explicit original net-minus-actual-B producer required')
    allocation = rational(value['allocation_exact'])
    remainder = rational(value['operand_remainder'])
    actual = value['actual_subtracted_B']
    shape(actual, ('hex', 'exact'))
    if type(actual['hex']) is not str or len(actual['hex']) > 32:
        raise ValueError('bounded actual binary64 hex required')
    try:
        operand = float.fromhex(actual['hex'])
    except (ValueError, OverflowError) as error:
        raise ValueError('actual binary64 operand invalid') from error
    if not math.isfinite(operand) or operand.hex() != actual['hex']:
        raise ValueError('canonical finite actual binary64 operand required')
    operand_exact = Fraction(*operand.as_integer_ratio())
    if rational(actual['exact']) != operand_exact:
        raise ValueError('actual B binary64 ratio differs')
    candidate = binary64_candidate_data(value['allocation_exact'])
    if (candidate['status'] != 'candidate_data'
            or candidate['candidate'] != dict(hex=actual['hex'], ratio=actual['exact'])
            or rational(candidate['exact_remainder']) != remainder
            or allocation - operand_exact != remainder):
        raise ValueError('actual B differs from original allocation conversion or remainder')
    # Preserve the existing money grammar/budget; unsupported exact decimal B
    # defers publication instead of rounding, truncating or widening the cap.
    exact_text = format(Decimal.from_float(operand), 'f')
    exact_text = exact_text.rstrip('0').rstrip('.') if '.' in exact_text else exact_text
    if not operand:
        exact_text = '0'
    decimal_text(exact_text)
    if known_cost_decimal is not None and (known_cost_decimal != exact_text
            or Fraction(decimal_text(known_cost_decimal)) != operand_exact):
        raise ValueError('known cost must exactly describe actual B, not R1 allocation')
    return operand


def validate_native_cash_price_evidence(value):
    """Validate bounded Evidence4 DATA; source qualification is an SQL duty."""
    shape(value, EVIDENCE_FIELDS)
    canonical(value, 8192)
    if (type(value['schema_version']) is not int or value['schema_version'] != 4
            or value['kind'] != 'native_cash_price_funding_evidence_v4'):
        raise ValueError('closed native cash price evidence4 required')
    scope = value['scope']
    shape(scope, ('bot', 'mode', 'venue', 'account_scope'))
    if (scope['bot'], scope['mode'], scope['venue']) != ('FUTREND', 'LIVE', 'mexc'):
        raise ValueError('actual native FUTREND LIVE scope required')
    hash_text(scope['account_scope'])
    for key, limit in (('entry_id', 64), ('symbol', 64), ('exchange_order_id', 128), ('consumer_id', 512)):
        token(value[key], limit)
    if '/' in value['symbol'] or ':' in value['symbol']:
        raise ValueError('original normalized base symbol required')
    if type(value['position_id']) is not str or re.fullmatch('[1-9][0-9]{0,19}', value['position_id']) is None:
        raise ValueError('actual native PID required')
    stamp(value['buy_time']); stamp(value['sell_time'])
    if value['sell_time'] < value['buy_time'] or type(value['is_partial']) is not bool:
        raise ValueError('actual frozen trade times/partial flag required')
    for key in ('entry_identity_sha256', 'publication_sha256', 'batch_sha256',
                'source_plan_sha256', 'publication_root', 'bookings_read_sha256', 'cash_events_read_sha256'):
        hash_text(value[key])
    integer(value['admission_id'], 1); integer(value['native_count'], 0)
    if type(value['native_index_version']) is not int or value['native_index_version'] != 2:
        raise ValueError('actual native index2 required')
    flags = value['authority_flags']
    expected = authority_flags()
    shape(flags, expected)
    if any(type(flags[key]) is not bool or flags[key] is not False for key in expected):
        raise ValueError('evidence4 DATA cannot grant authority')
    validate_operand_data(value)
    return deepcopy(value)


def bind_native_cash_price_evidence(value, *, bot_name, mode_is_sim, symbol,
        entry_id, buy_time, sell_time, is_futures, is_partial, exchange_order_id, funding_paid):
    evidence = validate_native_cash_price_evidence(value)
    if (bot_name != 'FUTREND' or mode_is_sim is not False or is_futures is not True
            or type(is_partial) is not bool or type(funding_paid) is not float
            or not math.isfinite(funding_paid)):
        raise ValueError('original native price producer operands required')
    for key, actual in (('symbol', symbol), ('entry_id', entry_id), ('buy_time', buy_time),
                       ('sell_time', sell_time), ('is_partial', is_partial), ('exchange_order_id', exchange_order_id)):
        if evidence[key] != actual:
            raise ValueError('evidence4 differs from original frozen trade binding')
    if funding_paid.hex() != evidence['actual_subtracted_B']['hex']:
        raise ValueError('original trade did not subtract the declared actual B operand')
    return evidence


def validate_publication_reference(value):
    shape(value, REFERENCE_FIELDS)
    if type(value['schema']) is not int or value['schema'] != 2:
        raise ValueError('publication reference2 required')
    for key in ('publication_sha256', 'source_plan_sha256', 'publication_root'):
        hash_text(value[key])
    for key in ('admission_id', 'source_operation_id', 'uid_receipt_id'):
        integer(value[key], 1)
    integer(value['fragment_count'], 1, 128)
    integer(value['native_count'], 0); integer(value['allocation_head_epoch'], 0)
    integer(value['page_count'], 0)
    if (type(value['native_index_version']) is not int or value['native_index_version'] != 2
            or value['page_count'] != (value['native_count'] + 499) // 500):
        raise ValueError('complete N source and actual K<=500 page count differ')


def validate_ready_v2(ready, batch, carrier, row):
    from trading import futures_physical_close_pending as physical
    from core.database import validate_futrend_normalized_trade_payload
    from trading.funding_evidence import decode_funding_evidence
    from trading.original_position_identity import normalize_entry_position_identity
    shape(ready, physical.READY_FIELDS | OPERAND_FIELDS)
    if (type(ready['schema']) is not int or ready['schema'] != 2 or ready['kind'] != 'trade'
            or batch['schema'] != 2 or batch['policy_id'] != POLICY):
        raise ValueError('native publication supports only explicit ready2 trade')
    token(ready['consumer_id'], 512)
    integer(ready['prepared_revision'], 1); integer(ready['physical_revision'], 1)
    for key in ('physical_set_sha256', 'batch_sha256', 'bookings_sha256', 'events_sha256', 'payload_sha256'):
        hash_text(ready[key])
    if (ready['physical_revision'] != batch['physical_revision']
            or ready['physical_set_sha256'] != batch['physical_set_sha256']
            or ready['batch_sha256'] != batch['batch_sha256'] or ready['prepared_revision'] > carrier['revision']):
        raise ValueError('native ready2 descriptor/revision differs')
    operand = validate_operand_data(ready, known_cost_decimal=ready['known_cost_decimal'])
    payload = ready['payload']
    if validate_futrend_normalized_trade_payload(payload) != payload:
        raise ValueError('original normalized native trade differs')
    target = next((f for f in carrier['fragments'] if f['consumer_id'] == ready['consumer_id']), None)
    if (target is None or target['cash_state'] != 'PREPARED' or target['cash_policy'] != PHYSICAL_POLICY
            or target['cash_cost'] != ready['known_cost_decimal']
            or target['execution_price'] is None or target['fee_basis'] != 'observed'
            or target['execution_fee_usdt'] is None
            or payload['is_partial'] != int(target['kind'] == 'partial')
            or payload['entry_id'] != carrier['entry_id'] or payload['exchange_order_id'] != target['order_id']
            or payload['buy_time'] != carrier['buy_time'] or payload['sell_time'] != target['observed_close_time']
            or payload['symbol'] != carrier['symbol'].split('/')[0] or payload['position_type'] != 'LONG'
            or carrier['position_type'] != 'LONG' or payload['sell_price'] != target['execution_price']
            or payload['buy_price'] != target['accounting_basis']['entry_price']
            or payload['leverage'] != target['accounting_basis']['leverage']
            or type(payload['funding_paid']) is not float or payload['funding_paid'].hex() != operand.hex()):
        raise ValueError('native ready2 differs from actual physical fragment/B operand')
    evidence = decode_funding_evidence(payload['funding_evidence_json'])
    evidence = bind_native_cash_price_evidence(evidence, bot_name='FUTREND', mode_is_sim=False,
        symbol=payload['symbol'], entry_id=payload['entry_id'], buy_time=payload['buy_time'],
        sell_time=payload['sell_time'], is_futures=True, is_partial=bool(payload['is_partial']),
        exchange_order_id=payload['exchange_order_id'], funding_paid=payload['funding_paid'])
    identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
        entry_id=carrier['entry_id'], symbol=carrier['symbol'], contract_size=carrier['contract_size'])
    ref = batch['durable_ref']
    if (evidence['scope'] != carrier['scope'] or evidence['position_id'] != identity['position_id']
            or evidence['entry_identity_sha256'] != identity['identity_sha256']
            or identity['identity_sha256'] != target['accounting_basis']['position_identity_sha256']
            or evidence['consumer_id'] != ready['consumer_id'] or evidence['batch_sha256'] != batch['batch_sha256']
            or evidence['bookings_read_sha256'] != ready['bookings_sha256']
            or evidence['cash_events_read_sha256'] != ready['events_sha256']
            or any(evidence[key] != ref[key] for key in ('publication_sha256', 'source_plan_sha256',
                'admission_id', 'native_index_version', 'native_count', 'publication_root'))
            or any(evidence[key] != ready[key] for key in OPERAND_FIELDS)):
        raise ValueError('evidence4 full physical/publication/operand/prefix binding differs')
    if physical._payload_digest(payload) != ready['payload_sha256'] or len(physical._bytes(ready)) > 16384:
        raise ValueError('native ready2 payload hash or existing byte cap differs')


def validate_batch_v2(batch, carrier, row):
    from trading import futures_physical_close_pending as physical
    shape(batch, physical.BATCH_FIELDS)
    if type(batch['schema']) is not int or batch['schema'] != 2 or batch['policy_id'] != POLICY:
        raise ValueError('closed native publication descriptor2 required')
    integer(batch['physical_revision'], 1)
    for key in ('batch_sha256', 'physical_set_sha256', 'allocation_digest'):
        hash_text(batch[key])
    integer(batch['allocation_count'], 0, 128)
    ref = batch['durable_ref']; validate_publication_reference(ref)
    if ref['fragment_count'] > len(carrier['fragments']) or batch['allocation_count'] > ref['fragment_count']:
        raise ValueError('publication descriptor exceeds actual physical consumers')
    if any(f['cash_policy'] != PHYSICAL_POLICY for f in carrier['fragments'][:ref['fragment_count']]):
        raise ValueError('publication cannot relabel a legacy/unknown physical source')
    shape(batch['source_windows'], physical.WINDOW_FIELDS)
    for value in batch['source_windows'].values():
        integer(value, 1)
    for lo, hi in (('activity_since_ms', 'activity_until_ms'), ('funding_since_ms', 'funding_until_ms'),
                   ('observation_lower_ms', 'observation_upper_ms')):
        if batch['source_windows'][lo] > batch['source_windows'][hi]:
            raise ValueError('reversed actual publication source window')
    shape(batch['source_digests'], physical.DIGEST_FIELDS)
    for value in batch['source_digests'].values():
        hash_text(value)
    if physical._payload_digest({k: v for k, v in batch.items() if k not in ('batch_sha256', 'commit_ready')}) != batch['batch_sha256']:
        raise ValueError('immutable native publication descriptor digest differs')
    ready = batch['commit_ready']; count = ref['fragment_count']
    if batch['physical_revision'] == carrier['physical_revision']:
        if count != len(carrier['fragments']) or batch['physical_set_sha256'] != physical._physical_digest(carrier):
            raise ValueError('native descriptor physical set differs')
    else:
        if ready is None or batch['physical_revision'] >= carrier['physical_revision'] or count >= len(carrier['fragments']):
            raise ValueError('old native descriptor lacks unresolved WAL or actual later physical progress')
        prior = deepcopy(carrier); prior['physical_revision'] = batch['physical_revision']
        prior['remaining_contracts'] = carrier['fragments'][count]['accounting_basis']['pre_fragment_contracts']
        prior['fragments'] = deepcopy(carrier['fragments'][:count])
        if batch['physical_set_sha256'] != physical._physical_digest(prior):
            raise ValueError('native WAL does not retain its exact prior physical set')
    prepared = [f for f in carrier['fragments'] if f['cash_state'] == 'PREPARED']
    if ready is None:
        if prepared:
            raise ValueError('prepared native fragment lacks ready2')
    else:
        validate_ready_v2(ready, batch, carrier, row)
        if len(prepared) != 1 or prepared[0]['consumer_id'] != ready['consumer_id']:
            raise ValueError('exactly one actual native trade may prepare')


def prepare_cash_commit_v2(row, *, expected_revision, batch_descriptor, commit_ready,
        bot_name, mode_is_sim, symbol, runtime_scope):
    from trading import futures_physical_close_pending as physical
    carrier = physical.validate_physical_pending(row[physical.FIELD], row=row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    physical._revision(expected_revision)
    if carrier['revision'] != expected_revision:
        raise ValueError('stale actual native carrier revision')
    batch, ready = deepcopy(batch_descriptor), deepcopy(commit_ready)
    shape(batch, physical.BATCH_FIELDS); shape(ready, physical.READY_FIELDS | OPERAND_FIELDS)
    if batch['schema'] != 2 or batch['policy_id'] != POLICY or ready['schema'] != 2 or ready['kind'] != 'trade':
        raise ValueError('explicit native descriptor2/ready2 trade required')
    if batch['commit_ready'] is not None or carrier['batch'] is not None and carrier['batch'] != batch:
        raise ValueError('native prepare cannot replace immutable retained batch/WAL')
    if ready['prepared_revision'] != carrier['revision'] + 1:
        raise ValueError('native prepared revision must advance once')
    target = next((f for f in carrier['fragments'] if f['consumer_id'] == ready['consumer_id']), None)
    if (target is None or target['cash_state'] != 'UNKNOWN' or target['cash_policy'] != PHYSICAL_POLICY
            or target['execution_price'] is None or target['fee_basis'] != 'observed'
            or target['execution_fee_usdt'] is None):
        raise ValueError('native preparation requires unchanged private physical source and actual price/fee')
    validate_operand_data(ready, known_cost_decimal=ready['known_cost_decimal'])
    target['cash_state'] = 'PREPARED'; target['cash_cost'] = ready['known_cost_decimal']
    batch['commit_ready'] = ready; carrier['batch'] = batch; carrier['revision'] += 1
    return {physical.FIELD: physical.validate_physical_pending(carrier, row=row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)}


def validate_retired_checkpoint_v2(value, *, row, runtime_scope):
    from trading import futures_physical_close_pending as physical
    shape(value, physical.RETIRED_FIELDS | {'publication_sha256'})
    carrier = row.get(physical.FIELD)
    if (type(value['schema']) is not int or value['schema'] != 2 or type(carrier) is not dict
            or value['entry_id'] != row.get('entry_id') or value['entry_id'] != carrier.get('entry_id')
            or canonical(value['scope']) != canonical(runtime_scope)
            or canonical(value['scope']) != canonical(carrier.get('scope'))):
        raise ValueError('publication retirement2 generation/scope differs')
    integer(value['prior_carrier_revision'], 1)
    if carrier['revision'] <= value['prior_carrier_revision']:
        raise ValueError('retirement2 must refer to actual prior revision')
    for key in ('publication_sha256', 'batch_sha256', 'plan_sha256', 'actual_bookings_sha256',
                'actual_events_sha256', 'held_carrier_sha256'):
        hash_text(value[key])
    canonical(value, 4096)
    return deepcopy(value)


def retire_completed_cash_batch_v2(row, *, expected_revision, completion_checkpoint,
        bot_name, mode_is_sim, symbol, runtime_scope):
    """Pure postimage only; the original SQL owner must prove Completion23."""
    from trading import futures_physical_close_pending as physical
    carrier = physical.validate_physical_pending(row[physical.FIELD], row=row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    integer(expected_revision, 1)
    batch = carrier['batch']; checkpoint = completion_checkpoint
    shape(checkpoint, physical.RETIRED_FIELDS | {'publication_sha256'})
    if (carrier['revision'] != expected_revision or batch is None or batch['schema'] != 2
            or batch['commit_ready'] is not None or type(checkpoint['schema']) is not int or checkpoint['schema'] != 2
            or checkpoint['entry_id'] != carrier['entry_id'] or checkpoint['scope'] != runtime_scope
            or checkpoint['batch_sha256'] != batch['batch_sha256']
            or checkpoint['plan_sha256'] != batch['durable_ref']['source_plan_sha256']
            or checkpoint['publication_sha256'] != batch['durable_ref']['publication_sha256']
            or checkpoint['prior_carrier_revision'] != expected_revision
            or checkpoint['held_carrier_sha256'] != physical._payload_digest(carrier)):
        raise ValueError('completion23 checkpoint differs from actual held publication')
    if any(f['cash_state'] != 'BOOKED' for f in carrier['fragments'][:batch['durable_ref']['fragment_count']]):
        raise ValueError('publication consumers are not all actually BOOKED')
    if any(f['cash_state'] == 'PREPARED' for f in carrier['fragments']):
        raise ValueError('prepared native consumer blocks retirement')
    carrier['batch'] = None; carrier['revision'] += 1
    patch = {physical.FIELD: carrier, physical.RETIRED_FIELD: deepcopy(checkpoint)}
    actual_row = {**row, **patch}
    physical.validate_physical_pending(carrier, row=actual_row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    validate_retired_checkpoint_v2(checkpoint, row=actual_row, runtime_scope=runtime_scope)
    return patch


def validate_abort_fence_v2(value, *, row, bot_name, mode_is_sim, runtime_scope):
    from trading import futures_physical_close_pending as physical
    shape(value, physical.ABORT_FENCE_KEY_FIELDS | {'schema', 'publication_sha256'})
    shape(runtime_scope, ('bot', 'mode', 'venue', 'account_scope'))
    if (bot_name != 'FUTREND' or mode_is_sim is not False or type(row) is not dict
            or runtime_scope['bot'] != 'FUTREND' or runtime_scope['mode'] != 'LIVE'
            or runtime_scope['venue'] != 'mexc' or type(value['schema']) is not int or value['schema'] != 2):
        raise ValueError('actual publication fence2 context required')
    hash_text(runtime_scope['account_scope'])
    integer(value['fence_id'], 1); token(value['entry_id'], 64); token(value['consumer_id'], 512)
    for key in ('scope_sha256', 'plan_sha256', 'publication_sha256', 'payload_sha256', 'fence_record_sha256'):
        hash_text(value[key])
    if (value['entry_id'] != row.get('entry_id') or value['scope_sha256'] != digest(runtime_scope)
            or value['fence_record_sha256'] != digest({k: v for k, v in value.items() if k != 'fence_record_sha256'})):
        raise ValueError('actual publication fence2 identity/hash differs')
    return deepcopy(value)


def discard_uncommitted_cash_commit_v2(row, *, expected_revision, abort_fence_record_key,
        bot_name, mode_is_sim, symbol, runtime_scope):
    """Pure DATA; actual original SQL absence/fence verification is mandatory."""
    from trading import futures_physical_close_pending as physical
    carrier = physical.validate_physical_pending(row[physical.FIELD], row=row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope)
    integer(expected_revision, 1)
    key = validate_abort_fence_v2(abort_fence_record_key, row=row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, runtime_scope=runtime_scope)
    batch = carrier['batch']; ready = None if batch is None else batch['commit_ready']
    if (carrier['revision'] != expected_revision or batch is None or batch['schema'] != 2 or ready is None
            or ready['schema'] != 2 or ready['kind'] != 'trade'
            or key['plan_sha256'] != batch['durable_ref']['source_plan_sha256']
            or key['publication_sha256'] != batch['durable_ref']['publication_sha256']
            or key['consumer_id'] != ready['consumer_id'] or key['payload_sha256'] != ready['payload_sha256']):
        raise ValueError('actual publication fence2 differs from held ready2')
    target = next((f for f in carrier['fragments'] if f['consumer_id'] == ready['consumer_id']), None)
    if target is None or target['cash_state'] != 'PREPARED':
        raise ValueError('publication fence2 has no exact prepared consumer')
    target['cash_state'] = 'UNKNOWN'; target['cash_cost'] = None
    carrier['batch'] = None; carrier['revision'] += 1
    return {physical.FIELD: physical.validate_physical_pending(carrier, row=row, bot_name=bot_name,
        mode_is_sim=mode_is_sim, symbol=symbol, runtime_scope=runtime_scope), physical.ABORT_FIELD: key}
