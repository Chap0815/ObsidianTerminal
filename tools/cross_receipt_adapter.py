"""Projection from the actual in-process CROSS lifecycle reader; never a token."""
from __future__ import annotations

import hashlib
import json
import re
from sys import float_info

from trading.strategy_event_contract import canonical_json

_SLOT_V1_BYTES = 4096
MAX_SLOT_EVIDENCE_BYTES = 128 * 1024
_PARENT_FRAGMENT_BYTES = 4096


def _read_original_cross(connection, function, *, module='core.original_cross_receipt_reader', **options):
    from trading.native_training_qualification import _origin
    reader, binding = _origin(module, function)
    result = reader(connection, **options)
    current, post = _origin(module, function)
    if current is not reader or not binding.matches(current) or post.sha256 != binding.sha256:
        raise ValueError('CROSS receipt reader changed during call')
    return result


def _restart_endpoint(read, row_key):
    if read is None or not read['available_at_cutoff']:
        raise ValueError('original CROSS restart fragment unavailable')
    record = read['record']
    fact = record['observation']
    if (record['kind'] != 'original_cross_state_receipt_v1' or fact['stage'] != 'full_exit_fragment'
            or fact['state'] != 'RECORDED'):
        raise ValueError('original CROSS restart fragment required')
    row = fact[row_key]
    if (type(row) is not dict or not row.get('pending_close_order_id') or not row.get('full_exit_client_order_id')
            or not _positive_operand(row.get('pending_close_filled_amount'))
            or not row['pending_close_filled_amount'] < fact['position_basis_before']['contracts']):
        raise ValueError('original CROSS restart requires a retained partial close')
    clock = fact['capture_after' if row_key == 'after' else 'capture_before']
    return dict(record_id=record['record_id'], available_by_ms=read['available_by_ms'],
        process_sha256=hashlib.sha256(clock['process_nonce'].encode('utf8')).hexdigest(),
        state_sha256=hashlib.sha256(canonical_json(dict(row=row, basis=fact['position_basis_before']))).hexdigest(),
        entry_id=fact['entry_id'], symbol=fact['symbol'], direction=fact['direction'],
        cumulative_contracts=row['pending_close_filled_amount'])


_CAPTURE_HEADER = ('scope', 'operation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256', 'producer_id')


def _check_within_apply(record, basket_record):
    fact = record['observation']
    span = basket_record['observation']['observed_interval']
    if (any(record[key] != basket_record[key] for key in _CAPTURE_HEADER)
            or fact['capture_before']['process_nonce'] != span['clock_before']['process_nonce']
            or fact['capture_after']['process_nonce'] != span['clock_after']['process_nonce']
            or not span['monotonic_before_ns'] <= fact['monotonic_before_ns']
                <= fact['monotonic_after_ns'] <= span['monotonic_after_ns']):
        raise ValueError('original CROSS parent fragment lies outside incomplete apply')


def _parent_terminal_close(connection, references, basket, *, cutoff_ms, deadline):
    if type(references) is not tuple or len(references) != 3:
        raise ValueError('CROSS parent terminal close requires three original receipts')
    reads = [_read_original_cross(connection, 'read_original_cross_receipt', reference=reference,
        cutoff_ms=cutoff_ms, deadline=deadline) for reference in references]
    if any(read is None or not read['available_at_cutoff'] for read in reads):
        raise ValueError('original CROSS parent terminal close unavailable')
    records = [read['record'] for read in reads]
    events = [record['observation'] for record in records]
    fragment, wal, removal = events
    ids = [record['record_id'] for record in records]
    if len(set(ids)) != 3:
        raise ValueError('distinct original CROSS parent terminal receipts required')
    for record, stage in zip(records, ('full_exit_fragment', 'terminal_wal', 'terminal_remove'), strict=True):
        event = record['observation']
        if (record['kind'] != 'original_cross_state_receipt_v1' or event['state'] != 'RECORDED'
                or event['stage'] != stage or any(event[key] != fragment[key] for key in (
                    'entry_id', 'symbol', 'direction', 'position_basis_before', 'writer_id'))):
            raise ValueError('CROSS parent terminal receipt generation or role differs')
        _check_within_apply(record, basket)
    for left, right in zip(events, events[1:]):
        if (left['revision_after'] > right['revision_before']
                or left['monotonic_after_ns'] > right['monotonic_before_ns']):
            raise ValueError('original CROSS parent terminal receipt order differs')
    terminal = fragment.get('terminal_fragment_source')
    basis = fragment['position_basis_before']
    quantity = basis['contracts']
    if (terminal is None or 'fragment_submit_source' not in fragment
            or fragment['before']['full_exit_base_filled_amount'] != 0
            or terminal['filled_contracts'] != quantity
            or wal['before']['pending_close_order_id'] != terminal['order_id']
            or wal['before']['pending_close_filled_amount'] != quantity
            or wal['after'].get('accounting_pending') is not True
            or wal['after'].get('accounting_pending_reason') != 'Cross rebalance-out'
            or wal['after'].get('accounting_pending_exchange_order_id') != terminal['order_id']
            or removal['before'] != wal['after'] or removal['effect_outcome'] != 'removed'):
        raise ValueError('original CROSS parent terminal close write chain differs')
    leg = dict(base=fragment['symbol'], entry_id=fragment['entry_id'], side=fragment['direction'],
        amount=quantity, margin=basis['margin'], buy_time=basis['entry_time'])
    return dict(leg={key: leg[key] for key in ('base', 'entry_id', 'side', 'amount')},
        basis_sha256=hashlib.sha256(canonical_json(leg)).hexdigest(),
        order_filled_contracts=terminal['filled_contracts'], receipt_ids=ids,
        available_by_ms=max(read['available_by_ms'] for read in reads))


def export_cross_parent_fragment(connection, *, fragment_receipt, incomplete_basket_receipt, cutoff_ms, deadline,
        terminal_close_receipts=None):
    """Project a parent partial-state transition before its process exits."""
    read = _read_original_cross(connection, 'read_original_cross_receipt', reference=fragment_receipt,
        cutoff_ms=cutoff_ms, deadline=deadline)
    endpoint = _restart_endpoint(read, 'after')
    fact = read['record']['observation']
    basket_read = _read_original_cross(connection, 'read_original_cross_receipt', reference=incomplete_basket_receipt,
        cutoff_ms=cutoff_ms, deadline=deadline)
    if basket_read is None or not basket_read['available_at_cutoff']:
        raise ValueError('original CROSS incomplete basket unavailable')
    record, basket_record = read['record'], basket_read['record']
    basket = basket_record['observation']
    if (basket_record['kind'] != 'original_cross_basket_receipt_v1' or basket['phase'] != 'apply_incomplete'
            or not basket_read['shared_apply_policy_verified']):
        raise ValueError('original CROSS parent fragment requires its incomplete apply')
    _check_within_apply(record, basket_record)
    prior = fact['before'].get('pending_close_filled_amount')
    if prior is not None and not 0 <= prior < endpoint['cumulative_contracts']:
        raise ValueError('original CROSS parent fragment did not increase the partial fill')
    parent = dict(kind='cross_parent_partial_fragment_v1', scope=record['scope'], endpoint=endpoint,
        basket=dict(record_id=basket_record['record_id'], available_by_ms=basket_read['available_by_ms'],
            **{key: basket[key] for key in ('basket_operation_id', 'slot', 'target_payload_sha256')}))
    if terminal_close_receipts is not None:
        if type(terminal_close_receipts) is not tuple or len(terminal_close_receipts) > 16:
            raise ValueError('bounded CROSS parent terminal roster required')
        parent.update(kind='cross_parent_partial_fragment_v2', terminal_closes=[
            _parent_terminal_close(connection, refs, basket_record, cutoff_ms=cutoff_ms, deadline=deadline)
            for refs in terminal_close_receipts])
    raw = canonical_json(parent)
    if len(raw) > _PARENT_FRAGMENT_BYTES:
        raise ValueError('CROSS parent fragment exceeds byte bound')
    return raw


def export_cross_slot_evidence(connection, *, trace_sha256, cutoff_ms, sizing_receipts=None,
        recovery_receipts=None, close_plan_json=None, parent_fragment_raw=None,
        parent_fragment_sha256=None, recovery_claim_receipt=None, include_apply_target=False,
        apply_universe_receipts=None,
        **receipt_options):
    """Export a verified local join for comparison with one declared trace."""
    recovery_keys = ('late_fragment_receipt', 'rest_fragment_receipt', 'wal_receipt', 'removal_receipt')
    if ((recovery_receipts is None) != (close_plan_json is None)
            or recovery_receipts is not None and (sizing_receipts is None or type(recovery_receipts) is not tuple
                or len(recovery_receipts) != len(recovery_keys))):
        raise ValueError('CROSS recovery export requires sizing, four state receipts and a frozen plan')
    if ((parent_fragment_raw is None) != (parent_fragment_sha256 is None)
            or parent_fragment_raw is not None and recovery_receipts is None):
        raise ValueError('CROSS restart requires pinned parent fragment and child recovery')
    if recovery_claim_receipt is not None and parent_fragment_raw is None:
        raise ValueError('CROSS recovery execution requires the restart link')
    if parent_fragment_raw is not None:
        if (type(parent_fragment_raw) is not bytes or not 0 < len(parent_fragment_raw) <= _PARENT_FRAGMENT_BYTES
                or not _hex_value(parent_fragment_sha256, 64)
                or hashlib.sha256(parent_fragment_raw).hexdigest() != parent_fragment_sha256):
            raise ValueError('CROSS parent fragment bytes or pin differ')
        parent = json.loads(parent_fragment_raw)
        if canonical_json(parent) != parent_fragment_raw:
            raise ValueError('CROSS parent fragment requires canonical bytes')
    full_replacement = (parent_fragment_raw is not None and type(parent) is dict
        and parent.get('kind') == 'cross_parent_partial_fragment_v2')
    if full_replacement and recovery_claim_receipt is None:
        raise ValueError('CROSS complete replacement requires the original recovery claim')
    if type(include_apply_target) is not bool or (include_apply_target and not full_replacement):
        raise ValueError('CROSS apply target requires complete original replacement evidence')
    if apply_universe_receipts is not None and (not include_apply_target
            or type(apply_universe_receipts) is not tuple or len(apply_universe_receipts) != 2):
        raise ValueError('CROSS apply universe requires the target and two original receipts')
    result = _read_original_cross(connection, 'read_original_cross_slot_commit',
        cutoff_ms=cutoff_ms, **receipt_options)
    if result['state'] != 'RECORDED':
        raise ValueError('complete original CROSS slot receipts required for export')
    value = dict(kind='cross_local_slot_evidence_v1', trace_sha256=trace_sha256, cutoff_ms=cutoff_ms,
        **{key: result[key] for key in ('scope', 'basket_operation_id', 'available_by_ms', 'join')})
    if sizing_receipts is not None:
        basket = _read_original_cross(connection, 'read_original_cross_basket',
            observation_receipts=sizing_receipts, cutoff_ms=cutoff_ms,
            **{key: receipt_options[key] for key in ('expected_scope', 'basket_operation_id', 'deadline')})
        sizing = basket.get('local_rebalance_sizing')
        if sizing is None or result['join']['basket_record_id'] not in basket['receipt_record_ids']:
            raise ValueError('CROSS slot and sizing require the same completed basket receipt')
        value.update(kind='cross_local_slot_evidence_v2', rebalance_sizing=sizing,
            slot_available_by_ms=value['available_by_ms'],
            available_by_ms=max(value['available_by_ms'], sizing['available_by_ms']))
    if recovery_receipts is not None:
        recovery = _read_original_cross(connection, 'read_original_cross_recovery_chain',
            cutoff_ms=cutoff_ms, close_plan_json=close_plan_json,
            **dict(zip(recovery_keys, recovery_receipts, strict=True)), **receipt_options)
        if recovery['state'] != 'RECORDED':
            raise ValueError('complete original CROSS recovery receipts required for export')
        value.update(kind='cross_local_slot_evidence_v3',
            recovery_chain={key: recovery[key] for key in ('available_by_ms', 'join')},
            available_by_ms=max(value['available_by_ms'], recovery['available_by_ms']))
    if parent_fragment_raw is not None:
        late = _read_original_cross(connection, 'read_original_cross_receipt', reference=recovery_receipts[0],
            cutoff_ms=cutoff_ms, deadline=receipt_options['deadline'])
        child = _restart_endpoint(late, 'before')
        fact = late['record']['observation']
        if fact['before']['full_exit_client_order_id'] != fact['fragment_history_source']['client_order_id']:
            raise ValueError('original CROSS restart client order differs from history')
        value.update(kind='cross_local_slot_evidence_v4', restart_link=dict(
            parent=parent, parent_sha256=parent_fragment_sha256, child=child))
        value['available_by_ms'] = max(value['available_by_ms'], _check_restart_link(value, full_replacement))
    if recovery_claim_receipt is not None:
        claim = _read_original_cross(connection, 'read_original_cross_recovery_claim',
            recovery_claim_receipt=recovery_claim_receipt, cutoff_ms=cutoff_ms,
            include_prior_slot=full_replacement, **receipt_options)
        rest = _read_original_cross(connection, 'read_original_cross_receipt', reference=recovery_receipts[1],
            cutoff_ms=cutoff_ms, deadline=receipt_options['deadline'])
        if claim is None or rest is None or not rest['available_at_cutoff']:
            raise ValueError('original CROSS claim or remaining-fragment receipt unavailable')
        terminal = rest['record']['observation']['terminal_fragment_source']
        value.update(kind='cross_local_slot_evidence_v5', recovery_execution=dict(claim=claim,
            rest_filled_contracts=terminal['filled_contracts']),
            available_by_ms=max(value['available_by_ms'], claim['available_by_ms']))
        if full_replacement:
            removal = _read_original_cross(connection, 'read_original_cross_receipt', reference=recovery_receipts[3],
                cutoff_ms=cutoff_ms, deadline=receipt_options['deadline'])
            if removal is None or not removal['available_at_cutoff']:
                raise ValueError('original CROSS child removal unavailable')
            plan = json.loads(close_plan_json)
            value.update(kind='cross_local_slot_evidence_v6', replacement=_replacement_roster(
                plan, basket, parent['terminal_closes'], recovery['join'],
                removal['record']['observation']))
            if include_apply_target:
                # The reader already verified these exact plan bytes against the slot commit.
                # The plan's historical signal prices are not the resumed apply's prices.
                value.update(kind='cross_local_slot_evidence_v7', apply_target=dict(
                    **plan['book'], symbol_map=plan['symbol_map'],
                    k_per_side=plan['params']['k_per_side'], lookback_hours=plan['params']['lookback_hours'],
                    close_plan_sha256=recovery['join']['close_plan_sha256']))
                if apply_universe_receipts is not None:
                    start, universe = apply_universe_receipts
                    operands = _read_original_cross(connection, 'read_original_cross_apply_universe',
                        module='core.original_cross_market_reader', apply_receipt=start, universe_receipt=universe,
                        expected_scope=result['scope'], basket_operation_id=result['basket_operation_id'],
                        expected_slot=result['join']['slot'], cutoff_ms=cutoff_ms, deadline=receipt_options['deadline'])
                    if operands is None:
                        raise ValueError('original CROSS apply universe unavailable')
                    value.update(kind='cross_local_slot_evidence_v8', apply_universe=operands,
                        available_by_ms=max(value['available_by_ms'], operands['available_by_ms']))
    raw = canonical_json(value)
    decode_cross_slot_evidence(raw, expected_sha256=hashlib.sha256(raw).hexdigest(),
        trace_sha256=trace_sha256, trace_scope=result['scope'])
    return raw


def _replacement_roster(plan, basket, parent_closes, recovered, removal):
    planned_closes = {row['entry_id']: row for row in plan['closes']}
    expected_closed = {row['leg']['entry_id'] for row in parent_closes} | {recovered['entry_id']}
    if (plan['retained'] or len(planned_closes) != len(plan['closes'])
            or set(planned_closes) != expected_closed):
        raise ValueError('CROSS replacement requires terminal coverage for the full frozen close roster')
    for close in parent_closes:
        leg = close['leg']
        expected = planned_closes[leg['entry_id']]
        if (any(expected[key] != leg[key] for key in leg)
                or hashlib.sha256(canonical_json(expected)).hexdigest() != close['basis_sha256']):
            raise ValueError('CROSS parent terminal leg differs from frozen close generation')
    planned_entries = {(row['entry_id'], row['base'], row['side']) for row in plan['entries']}
    entries = {(row['entry_id'], row['symbol'], row['direction']): row for row in basket['entry_observations']}
    completed, = [row for row in basket['basket_observations'] if row['phase'] == 'apply_completed']
    completed_entries = {(row['entry_id'], row['symbol'], row['direction']) for row in completed['legs']
        if row['relation'] == 'new'}
    if (set(entries) != planned_entries or completed_entries != planned_entries
            or len(entries) != len(completed['legs']) or len(entries) != len(plan['entries'])):
        raise ValueError('CROSS replacement requires final promotions for the full frozen opening roster')
    states = basket['state_observations']
    opens = []
    for (entry_id, symbol, direction), entry in entries.items():
        provisional = [state for state in states if state['entry_id'] == entry_id
            and state['stage'] == 'entry_provisional' and state['state'] == 'RECORDED']
        promotion, = [state for state in states if state['observation_id'] == entry['state_event_ref']['id']]
        if len(provisional) != 1:
            raise ValueError('CROSS replacement requires original provisional write for each opening')
        started = provisional[0]
        process = removal['capture_after']['process_nonce']
        if (started['before'] is not None or started['after'].get('provisional') is not True
                or any(started[key] != promotion[key] for key in (
                    'operation_id', 'invocation_id', 'writer_id', 'symbol', 'direction', 'entry_id'))
                or any(state[edge]['process_nonce'] != process for state in (started, promotion)
                    for edge in ('capture_before', 'capture_after'))
                or started['revision_after'] > promotion['revision_before']
                or not removal['monotonic_after_ns'] <= started['monotonic_before_ns']
                    <= started['monotonic_after_ns'] <= promotion['monotonic_before_ns']):
            raise ValueError('original CROSS replacement opens before completing closes')
        opens.append(dict(entry_id=entry_id, symbol=symbol, direction=direction,
            contracts=entry['native_result']['contracts'], provisional_observation_id=started['observation_id'],
            promotion_observation_id=promotion['observation_id']))
    return dict(closes=[{key: row[key] for key in ('base', 'entry_id', 'side', 'amount')}
            for row in plan['closes']], opens=opens)


def _hex_value(value, size):
    return type(value) is str and len(value) == size and re.fullmatch('[0-9a-f]+', value) is not None


def _positive_operand(value):
    return type(value) in (int, float) and 0 < value <= float_info.max


def _check_rebalance_sizing(value):
    sizing = value['rebalance_sizing']
    join = value['join']
    if (type(sizing) is not dict or set(sizing) != {'slot', 'target_payload_sha256',
            'policy_manifest_sha256', 'available_by_ms', 'budget', 'legs'}
            or type(sizing['slot']) is not int or sizing['slot'] != join['slot']
            or sizing['target_payload_sha256'] != join['target_payload_sha256']
            or not _hex_value(sizing['policy_manifest_sha256'], 64)
            or type(sizing['available_by_ms']) is not int
            or type(value['slot_available_by_ms']) is not int
            or min(value['slot_available_by_ms'], sizing['available_by_ms']) <= 0
            or value['scope']['mode'] != 'LIVE'):
        raise ValueError('CROSS sizing domain, slot or availability differs')
    budget, legs = sizing['budget'], sizing['legs']
    operands = {'planned_notional_usdt', 'planned_gross_cap_usdt', 'margin_per_leg_operand_usdt'}
    if (type(budget) is not dict or set(budget) != operands | {'free_margin_check_leg_count', 'free_margin_check_passed'}
            or not all(_positive_operand(budget[key]) for key in operands)
            or budget['free_margin_check_passed'] is not True
            or type(budget['free_margin_check_leg_count']) is not int
            or not 0 < budget['free_margin_check_leg_count'] < 2**31
            or budget['planned_notional_usdt'] > budget['planned_gross_cap_usdt']
            or type(legs) is not list or not 0 < len(legs) <= min(128, budget['free_margin_check_leg_count'])):
        raise ValueError('CROSS sizing budget or leg roster differs')
    operands = {'requested_contracts', 'contract_size', 'reference_price', 'request_cost_usdt'}
    seen_symbols, seen_generations, seen_observations = set(), set(), set()
    for leg in legs:
        if (type(leg) is not dict or set(leg) != operands | {'symbol', 'direction', 'entry_id',
                'entry_observation_id', 'promotion_observation_id'}
                or type(leg['symbol']) is not str or not 0 < len(leg['symbol']) <= 80
                or leg['symbol'] != leg['symbol'].strip() or not leg['symbol'].isprintable()
                or leg['direction'] not in ('LONG', 'SHORT')
                or type(leg['entry_id']) is not str or not 0 < len(leg['entry_id']) <= 64
                or leg['entry_id'] != leg['entry_id'].strip() or not leg['entry_id'].isprintable()
                or not _hex_value(leg['entry_observation_id'], 32)
                or not _hex_value(leg['promotion_observation_id'], 32)
                or not all(_positive_operand(leg[key]) for key in operands)
                or leg['request_cost_usdt'] != leg['requested_contracts'] * leg['contract_size'] * leg['reference_price']):
            raise ValueError('CROSS sizing leg identity or operands differ')
        seen_symbols.add(leg['symbol'])
        seen_generations.add(leg['entry_id'])
        seen_observations.update((leg['entry_observation_id'], leg['promotion_observation_id']))
    if (len(seen_symbols) != len(legs) or len(seen_generations) != len(legs)
            or len(seen_observations) != 2 * len(legs)):
        raise ValueError('CROSS sizing leg roster duplicates an original identity')

def _check_recovery_chain(value):
    recovery = value['recovery_chain']
    if (type(recovery) is not dict or set(recovery) != {'available_by_ms', 'join'}
            or type(recovery['available_by_ms']) is not int
            or recovery['available_by_ms'] < value['slot_available_by_ms']):
        raise ValueError('CROSS recovery availability differs')
    joined = recovery['join']
    common = ('slot', 'target_payload_sha256', 'basket_record_id', 'slot_commit_record_id')
    record_roles = ('late_fragment_record_id', 'rest_fragment_record_id', 'wal_record_id', 'removal_record_id')
    operands = ('original_contracts', 'late_cumulative_contracts', 'late_order_filled_contracts',
        'rest_requested_contracts', 'terminal_cumulative_contracts')
    if (type(joined) is not dict or set(joined) != set((*common, *record_roles, *operands,
            'close_plan_sha256', 'entry_id', 'symbol', 'direction', 'late_fragment_precedes_apply', 'original_history_role'))
            or type(joined['slot']) is not int or any(joined[key] != value['join'][key] for key in common)
            or not _hex_value(joined['close_plan_sha256'], 64)
            or not all(_hex_value(joined[key], 32) for key in record_roles)
            or len({joined[key] for key in (*record_roles, 'basket_record_id', 'slot_commit_record_id')}) != 6
            or type(joined['entry_id']) is not str or not 0 < len(joined['entry_id']) <= 64
            or type(joined['symbol']) is not str or not 0 < len(joined['symbol']) <= 80
            or any(joined[key] != joined[key].strip() or not joined[key].isprintable() for key in ('entry_id', 'symbol'))
            or joined['direction'] not in ('LONG', 'SHORT')
            or type(joined['late_fragment_precedes_apply']) is not bool
            or joined['original_history_role'] not in ('exchange.fetch_orders', 'exchange.fetch_closed_orders',
                'exchange.fetch_canceled_orders')
            or any(leg['entry_id'] == joined['entry_id'] or (leg['symbol'].split('/')[0] == joined['symbol']
                and leg['direction'] == joined['direction']) for leg in value['rebalance_sizing']['legs'])
            or not all(_positive_operand(joined[key]) for key in operands)):
        raise ValueError('CROSS recovery join differs from slot, sizing or original generation')
    original = joined['original_contracts']
    prior = joined['late_cumulative_contracts']
    tolerance = max(1e-12, original * 1e-9)
    if (not joined['late_order_filled_contracts'] <= prior < original
            or abs(joined['rest_requested_contracts'] - (original - prior)) > tolerance
            or joined['terminal_cumulative_contracts'] <= prior
            or abs(joined['terminal_cumulative_contracts'] - original) > tolerance):
        raise ValueError('CROSS recovery quantities differ')


def _check_restart_link(value, full_replacement=False):
    link = value['restart_link']
    if type(link) is not dict or set(link) != {'parent', 'parent_sha256', 'child'}:
        raise ValueError('CROSS restart link shape differs')
    parent, child = link['parent'], link['child']
    keys = {'kind', 'scope', 'endpoint', 'basket'}
    if full_replacement:
        keys.add('terminal_closes')
    kind = 'cross_parent_partial_fragment_v2' if full_replacement else 'cross_parent_partial_fragment_v1'
    if (type(parent) is not dict or set(parent) != keys
            or parent['kind'] != kind or parent['scope'] != value['scope']):
        raise ValueError('CROSS restart parent scope differs')
    parent_raw = canonical_json(parent)
    if len(parent_raw) > _PARENT_FRAGMENT_BYTES or hashlib.sha256(parent_raw).hexdigest() != link['parent_sha256']:
        raise ValueError('CROSS restart parent pin differs')
    endpoint = parent['endpoint']
    recovery = value['recovery_chain']
    joined = recovery['join']
    match = ('entry_id', 'symbol', 'direction')
    for item in (endpoint, child):
        if (type(item) is not dict or set(item) != set((*match, 'record_id', 'available_by_ms',
                'process_sha256', 'state_sha256', 'cumulative_contracts'))
                or not _hex_value(item['record_id'], 32)
                or not all(_hex_value(item[key], 64) for key in ('process_sha256', 'state_sha256'))
                or type(item['available_by_ms']) is not int or not 0 < item['available_by_ms'] <= value['cutoff_ms']
                or any(item[key] != joined[key] for key in match)
                or not _positive_operand(item['cumulative_contracts'])
                or item['cumulative_contracts'] != joined['late_cumulative_contracts']):
            raise ValueError('CROSS restart endpoint differs from child recovery')
    child_ids = {record_id for key, record_id in joined.items() if key.endswith('_record_id')}
    basket = parent['basket']
    if (type(basket) is not dict or set(basket) != {
            'record_id', 'available_by_ms', 'basket_operation_id', 'slot', 'target_payload_sha256'}
            or basket['basket_operation_id'] != value['basket_operation_id'] or type(basket['slot']) is not int
            or any(basket[key] != joined[key] for key in ('slot', 'target_payload_sha256'))
            or not _hex_value(basket['record_id'], 32) or basket['record_id'] in child_ids | {endpoint['record_id']}
            or type(basket['available_by_ms']) is not int or not 0 < basket['available_by_ms'] <= value['cutoff_ms']):
        raise ValueError('CROSS restart parent apply differs from child slot and target')
    if (child['record_id'] != joined['late_fragment_record_id'] or endpoint['record_id'] in child_ids
            or child['available_by_ms'] > recovery['available_by_ms']
            or endpoint['process_sha256'] == child['process_sha256']
            or endpoint['state_sha256'] != child['state_sha256']):
        raise ValueError('CROSS restart endpoints do not link across processes')
    bounds = [endpoint['available_by_ms'], basket['available_by_ms']]
    if full_replacement:
        closes = parent['terminal_closes']
        occupied = child_ids | {endpoint['record_id'], basket['record_id']}
        closed_generations = {endpoint['entry_id']}
        closed_symbols = {endpoint['symbol']}
        if type(closes) is not list or len(closes) > 16:
            raise ValueError('bounded CROSS parent terminal close roster required')
        for close in closes:
            if (type(close) is not dict or set(close) != {
                    'leg', 'basis_sha256', 'order_filled_contracts', 'receipt_ids', 'available_by_ms'}
                    or not _hex_value(close['basis_sha256'], 64) or type(close['available_by_ms']) is not int
                    or not 0 < close['available_by_ms'] <= value['cutoff_ms']
                    or type(close['receipt_ids']) is not list or len(close['receipt_ids']) != 3
                    or not all(_hex_value(record_id, 32) for record_id in close['receipt_ids'])
                    or len(set(close['receipt_ids'])) != 3 or occupied.intersection(close['receipt_ids'])):
                raise ValueError('CROSS parent terminal receipt identity or availability differs')
            leg = close['leg']
            if (type(leg) is not dict or set(leg) != {'base', 'entry_id', 'side', 'amount'}
                    or any(type(leg[key]) is not str or not 0 < len(leg[key]) <= 80
                        for key in ('base', 'entry_id')) or leg['side'] not in ('LONG', 'SHORT')
                    or leg['entry_id'] in closed_generations or leg['base'] in closed_symbols
                    or not _positive_operand(leg['amount']) or not _positive_operand(close['order_filled_contracts'])
                    or close['order_filled_contracts'] != leg['amount']):
                raise ValueError('CROSS parent terminal close generation or quantity differs')
            closed_generations.add(leg['entry_id'])
            closed_symbols.add(leg['base'])
            occupied.update(close['receipt_ids'])
            bounds.append(close['available_by_ms'])
    return max(bounds)


def _check_recovery_execution(value, full_replacement=False):
    execution = value['recovery_execution']
    if (type(execution) is not dict or set(execution) != {'claim', 'rest_filled_contracts'}
            or not _positive_operand(execution['rest_filled_contracts'])):
        raise ValueError('CROSS recovery execution shape differs')
    claim = execution['claim']
    claim_keys = {'kind', 'available_by_ms', 'join'}
    if full_replacement:
        claim_keys.add('prior_commit')
    if (type(claim) is not dict or set(claim) != claim_keys
            or claim['kind'] != 'original_cross_local_recovery_claim_v1'
            or type(claim['available_by_ms']) is not int
            or not value['slot_available_by_ms'] <= claim['available_by_ms'] <= value['cutoff_ms']):
        raise ValueError('CROSS recovery claim shape or availability differs')
    slot = value['join']
    recovery = value['recovery_chain']['join']
    parent = value['restart_link']['parent']
    occupied_ids = {record_id for key, record_id in recovery.items() if key.endswith('_record_id')}
    occupied_ids.update((parent['basket']['record_id'], parent['endpoint']['record_id']))
    if full_replacement:
        occupied_ids.update(record for close in parent['terminal_closes'] for record in close['receipt_ids'])
    join = claim['join']
    if (type(join) is not dict or set(join) != slot.keys() | {'claim_record_id', 'claimed_revision', 'plan_sha256'}
            or any(type(join[key]) is not type(slot[key]) or join[key] != slot[key] for key in slot)
            or join['plan_sha256'] != recovery['close_plan_sha256']
            or type(join['claimed_revision']) is not int or not 0 < join['claimed_revision'] < slot['journal_revision']
            or not _hex_value(join['claim_record_id'], 32) or join['claim_record_id'] in occupied_ids):
        raise ValueError('CROSS recovery claim differs from the restart and completed slot')
    filled = execution['rest_filled_contracts']
    tolerance = max(1e-12, recovery['original_contracts'] * 1e-9)
    total = recovery['late_cumulative_contracts'] + filled
    if filled > recovery['rest_requested_contracts'] + tolerance or total != recovery['terminal_cumulative_contracts']:
        raise ValueError('CROSS remaining order fill differs from the terminal cumulative amount')
    if full_replacement:
        prior = claim['prior_commit']
        if (type(prior) is not dict or set(prior) != {'slot', 'pending_revision'}
                or type(prior['slot']) is not int or not -1 <= prior['slot'] <= slot['slot']
                or type(prior['pending_revision']) is not int
                or not join['claimed_revision'] <= prior['pending_revision'] == slot['journal_revision'] - 1):
            raise ValueError('CROSS replacement prior slot or journal revision differs')
    return claim['available_by_ms'], occupied_ids | {join['claim_record_id']}


def _check_replacement(value):
    roster = value['replacement']
    recovery = value['recovery_chain']['join']
    parent = value['restart_link']['parent']['terminal_closes']
    closes = {row['leg']['entry_id']: row['leg'] for row in parent}
    closes[recovery['entry_id']] = dict(base=recovery['symbol'], entry_id=recovery['entry_id'],
        side=recovery['direction'], amount=recovery['original_contracts'])
    sizing = {leg['entry_id']: leg for leg in value['rebalance_sizing']['legs']}
    if (type(roster) is not dict or set(roster) != {'closes', 'opens'}
            or type(roster['closes']) is not list or len(roster['closes']) != len(closes)
            or type(roster['opens']) is not list or len(roster['opens']) != len(sizing)
            or set(closes).intersection(sizing)):
        raise ValueError('CROSS replacement roster differs')
    seen = set()
    for leg in roster['closes']:
        if (type(leg) is not dict or type(leg.get('entry_id')) is not str
                or leg['entry_id'] in seen or not _positive_operand(leg.get('amount'))
                or leg != closes.get(leg['entry_id'])):
            raise ValueError('CROSS replacement frozen close differs')
        seen.add(leg['entry_id'])
    old_sides = {leg['base']: leg['side'] for leg in roster['closes']}
    seen.clear()
    state_ids = {leg[key] for leg in sizing.values() for key in ('entry_observation_id', 'promotion_observation_id')}
    longs = 0
    for leg in roster['opens']:
        keys = {'symbol', 'entry_id', 'direction', 'promotion_observation_id'}
        if (type(leg) is not dict or set(leg) != keys | {'contracts', 'provisional_observation_id'}
                or type(leg['entry_id']) is not str or not _hex_value(leg['provisional_observation_id'], 32)
                or leg['provisional_observation_id'] in state_ids):
            raise ValueError('CROSS replacement opening projection differs')
        original = sizing.get(leg['entry_id'])
        if (original is None or leg['entry_id'] in seen or any(leg[key] != original[key] for key in keys)
                or not _positive_operand(leg['contracts'])
                or '/' in leg['symbol'] or old_sides.get(leg['symbol']) == leg['direction']):
            raise ValueError('CROSS replacement opening generation or size differs')
        seen.add(leg['entry_id'])
        state_ids.add(leg['provisional_observation_id'])
        longs += leg['direction'] == 'LONG'
    if 2 * longs != len(roster['opens']):
        raise ValueError('CROSS replacement lacks the neutral leg count required for finish')


def _check_apply_target(value):
    target = value['apply_target']
    if (type(target) is not dict or set(target) != {
            'longs', 'shorts', 'exposure_mult', 'symbol_map', 'k_per_side', 'lookback_hours', 'close_plan_sha256'}
            or target['close_plan_sha256'] != value['recovery_chain']['join']['close_plan_sha256']
            or type(target['exposure_mult']) not in (int, float) or not 0 < target['exposure_mult'] <= 1
            or any(type(target[key]) is not int or not 0 < target[key] < 2**63
                   for key in ('k_per_side', 'lookback_hours'))
            or any(type(target[key]) is not list or len(target[key]) > 128 for key in ('longs', 'shorts'))):
        raise ValueError('CROSS frozen apply target shape or plan binding differs')
    bases = target['longs'] + target['shorts']
    if (any(type(base) is not str or re.fullmatch('[A-Z0-9]{1,24}', base) is None for base in bases)
            or len(set(bases)) != len(bases) or type(target['symbol_map']) is not dict
            or target['symbol_map'] != {base: f'{base}/USDT:USDT' for base in bases}):
        raise ValueError('CROSS frozen apply target symbols differ')
    sides = {(base, side) for key, side in (('longs', 'LONG'), ('shorts', 'SHORT')) for base in target[key]}
    opened = {(leg['symbol'], leg['direction']) for leg in value['replacement']['opens']}
    if sides != opened:
        raise ValueError('CROSS frozen apply target differs from complete original opening roster')


def _check_apply_universe(value, occupied_ids):
    universe = value['apply_universe']
    target = value['apply_target']
    if (type(universe) is not dict or set(universe) != {
            'kind', 'basket_operation_id', 'apply_record_id', 'universe_record_id',
            'available_by_ms', 'prices', 'symbol_map', 'lookback_hours'}
            or universe['kind'] != 'original_cross_apply_universe_read_v1'
            or universe['basket_operation_id'] != value['basket_operation_id']
            or type(universe['lookback_hours']) is not int
            or universe['lookback_hours'] != target['lookback_hours']
            or type(universe['available_by_ms']) is not int
            or not 0 < universe['available_by_ms'] <= value['cutoff_ms']):
        raise ValueError('CROSS apply universe shape or operation differs')
    receipt_ids = (universe['apply_record_id'], universe['universe_record_id'])
    if (not all(_hex_value(key, 32) for key in receipt_ids)
            or receipt_ids[0] == receipt_ids[1] or not occupied_ids.isdisjoint(receipt_ids)):
        raise ValueError('CROSS apply universe receipt identities overlap')
    prices, symbols = universe['prices'], universe['symbol_map']
    if (type(prices) is not dict or type(symbols) is not dict or prices.keys() != symbols.keys()
            or any(symbols.get(base) != full for base, full in target['symbol_map'].items())
            or any(re.fullmatch('[A-Z0-9]{1,24}', base) is None or symbols[base] != f'{base}/USDT:USDT'
                   or type(series) is not list or not 1 <= len(series) <= 10000
                   or not all(_positive_operand(item) for item in series) for base, series in prices.items())):
        raise ValueError('CROSS apply universe price series or symbol map differs')
    return universe['available_by_ms']


def decode_cross_slot_evidence(raw, *, expected_sha256, trace_sha256, trace_scope):
    """Check canonical evidence data and its pin without reconstructing a token."""
    if (type(raw) is not bytes or not 0 < len(raw) <= MAX_SLOT_EVIDENCE_BYTES
            or not _hex_value(expected_sha256, 64)
            or hashlib.sha256(raw).hexdigest() != expected_sha256):
        raise ValueError('CROSS slot evidence bytes or pin differ')
    value = json.loads(raw)
    keys = {'kind', 'trace_sha256', 'cutoff_ms', 'scope', 'basket_operation_id', 'available_by_ms', 'join'}
    kind = value.get('kind') if type(value) is dict else None
    with_apply_universe = kind == 'cross_local_slot_evidence_v8'
    with_apply_target = with_apply_universe or kind == 'cross_local_slot_evidence_v7'
    full_replacement = with_apply_target or kind == 'cross_local_slot_evidence_v6'
    with_execution = full_replacement or kind == 'cross_local_slot_evidence_v5'
    with_restart = with_execution or kind == 'cross_local_slot_evidence_v4'
    with_recovery = with_restart or kind == 'cross_local_slot_evidence_v3'
    with_sizing = with_recovery or kind == 'cross_local_slot_evidence_v2'
    if with_sizing:
        keys.update(('rebalance_sizing', 'slot_available_by_ms'))
    if with_recovery:
        keys.add('recovery_chain')
    if with_restart:
        keys.add('restart_link')
    if with_execution:
        keys.add('recovery_execution')
    if full_replacement:
        keys.add('replacement')
    if with_apply_target:
        keys.add('apply_target')
    if with_apply_universe:
        keys.add('apply_universe')
    if (type(value) is not dict or set(value) != keys or canonical_json(value) != raw
            or (not with_sizing and (value['kind'] != 'cross_local_slot_evidence_v1' or len(raw) > _SLOT_V1_BYTES))
            or not _hex_value(value['trace_sha256'], 64) or value['trace_sha256'] != trace_sha256):
        raise ValueError('CROSS slot evidence shape or trace pin differs')
    scope, join = value['scope'], value['join']
    if (type(scope) is not dict or set(scope) != {'bot', 'mode', 'venue', 'market_type', 'account_scope'}
            or scope['bot'] != 'CROSS' or scope['market_type'] != 'swap'
            or scope['mode'] not in ('SIM', 'LIVE') or scope['account_scope'] is not None
            or any(scope[key] != trace_scope[key] for key in ('bot', 'mode', 'venue', 'market_type'))):
        raise ValueError('CROSS slot evidence domain differs from trace')
    if (type(join) is not dict or set(join) != {'slot', 'journal_revision', 'target_payload_sha256',
            'basket_record_id', 'slot_commit_record_id'}
            or not _hex_value(join['target_payload_sha256'], 64)
            or not all(_hex_value(key, 32) for key in (value['basket_operation_id'],
                join['basket_record_id'], join['slot_commit_record_id']))
            or join['basket_record_id'] == join['slot_commit_record_id']
            or not all(type(number) is int and 0 <= number < 2**63 for number in
                (join['slot'], join['journal_revision'], value['available_by_ms'], value['cutoff_ms']))
            or join['journal_revision'] == 0
            or not 0 < value['available_by_ms'] <= value['cutoff_ms']):
        raise ValueError('CROSS slot evidence join or availability differs')
    if with_sizing:
        _check_rebalance_sizing(value)
        bounds = [value['slot_available_by_ms'], value['rebalance_sizing']['available_by_ms']]
        if with_recovery:
            _check_recovery_chain(value)
            bounds.append(value['recovery_chain']['available_by_ms'])
        if with_restart:
            bounds.append(_check_restart_link(value, full_replacement))
        if with_execution:
            claim_bound, occupied_ids = _check_recovery_execution(value, full_replacement)
            bounds.append(claim_bound)
        if full_replacement:
            _check_replacement(value)
        if with_apply_target:
            _check_apply_target(value)
        if with_apply_universe:
            bounds.append(_check_apply_universe(value, occupied_ids))
        if value['available_by_ms'] != max(bounds):
            raise ValueError('CROSS evidence availability differs from component watermarks')
    return value


def read_cross_lifecycle_data(connection, *, entry_receipts, owner_receipts,
        terminal_receipts, finance_receipts, finance_connection, journal_capability,
        owner_journal_capability, expected_scope, basket_operation_id, cutoff_ms=None, deadline,
        completed_basket_receipt=None, slot_commit_receipt=None):
    """Consume original reference rosters and expose bounded reader DATA only.

    The original reader owns reference, generation, causal, physical-source and
    availability checks. A serialized result never becomes a fresh native handle.
    """
    from trading.native_training_qualification import _origin
    reader, binding = _origin('core.original_cross_lifecycle_reader', 'read_original_cross_lifecycle')
    result = reader(connection, entry_receipts=entry_receipts, owner_receipts=owner_receipts,
        terminal_receipts=terminal_receipts, finance_receipts=finance_receipts,
        finance_connection=finance_connection, journal_capability=journal_capability,
        owner_journal_capability=owner_journal_capability, expected_scope=expected_scope,
        basket_operation_id=basket_operation_id, cutoff_ms=cutoff_ms, deadline=deadline)
    current, post = _origin('core.original_cross_lifecycle_reader', 'read_original_cross_lifecycle')
    if current is not reader or not binding.matches(current) or post.sha256 != binding.sha256:
        raise ValueError('CROSS lifecycle reader changed during call')
    if type(result) is not dict or result.get('kind') != 'original_cross_direct_terminal_read_v2':
        raise ValueError('unexpected CROSS lifecycle reader result')
    if (completed_basket_receipt is None) != (slot_commit_receipt is None):
        raise ValueError('CROSS completed basket and slot commit receipts must be supplied together')
    slot_commit = None
    if slot_commit_receipt is not None:
        from core.original_cross_receipt_reader import _reference
        basket = _reference(completed_basket_receipt)
        if not any(
                ref.record_id == basket.record_id and ref.context is basket.context
                and ref.observation is basket.observation and ref.delivery is basket.delivery
                for ref in entry_receipts):
            raise ValueError('CROSS completed basket must be in the lifecycle entry roster')
        slot_commit = _read_original_cross(connection, 'read_original_cross_slot_commit',
            completed_basket_receipt=completed_basket_receipt,
            slot_commit_receipt=slot_commit_receipt, expected_scope=expected_scope,
            basket_operation_id=basket_operation_id, cutoff_ms=cutoff_ms, deadline=deadline)
    legs = []
    for leg in result['legs']:
        join = leg['join']
        offline = leg['offline_accounting_join']
        legs.append(dict(symbol=leg['symbol'], entry_id=leg['entry_id'], direction=leg['direction'],
            state=leg['state'], available_by_ms=leg['available_by_ms'],
            available_at_cutoff=leg['available_at_cutoff'],
            unavailable_reason_codes=list(leg['unavailable_reason_codes']),
            original_direct_join=None if join is None else {
                key: join[key] for key in ('symbol','entry_id','direction','filled_contracts','contract_size',
                    'filled_margin_usdt','sql_margin_usdt','trade_id','owner_record_id','finance_record_id',
                    'terminal_wal_observation_id','terminal_remove_observation_id',
                    'full_exit_fragment_observation_ids','cumulative_close_state','booked_terminal_costs')},
            original_offline_accounting_join=None if offline is None else {
                key: offline[key] for key in ('symbol','entry_id','direction','accounting_contracts',
                    'sql_margin_usdt','accounting_sell_time','trade_id','owner_record_id','finance_record_id',
                    'terminal_wal_observation_id','terminal_remove_observation_id','booked_terminal_costs')},
            offline_accounting_available_by_ms=leg['offline_accounting_available_by_ms'],
        ))
    data = dict(kind='cross_original_lifecycle_reader_projection_v1', state=result['state'],
        scope=result['scope'], basket_operation_id=result['basket_operation_id'], legs=legs,
        unavailable_reason_codes=list(result['unavailable_reason_codes']),
        data_only=True, shared_apply_policy_verified=False, apply_policy_source_status='LEGACY_UNCOVERED',
        source_authority_verified=False, account_truth_verified=False,
        private_fill_verified=False, paid_fee_knownness_verified=False, funding_knownness_verified=False,
        partial_recovery_qualified=False, restart_checkpoint_verified=False, original_slot_commit_verified=False,
        native_training_qualified=False, serving_authorized=False)
    if slot_commit is not None:
        data['local_slot_commit'] = slot_commit
    canonical_json(data)
    return data
