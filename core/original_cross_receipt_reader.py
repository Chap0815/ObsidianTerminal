"""Read CROSS Fact/Witness snapshots; no cash/training/portfolio authority.

Persistence, original opaque observations, entry-state joins and research
availability are reported separately. A saved manifest/UUID is never a token.
"""
from dataclasses import dataclass
import hashlib
import json
import time

from core.native_finance_receipt_reader import (
    _snapshot, _receipt_rows, _same, _persistence, _span_upper, _clock_upper,
)
from core.original_receipt_store import _decode, _validate_witness
from trading.original_cross_receipt_contract import (
    CROSS_CAS_RECEIPT_PHASES, OBSERVATION_SPECS, validate_original_cross_receipt, _domain, _numeric,
)
from trading.original_persistence_receipts import OperationContext, canonical, digest


@dataclass(frozen=True, slots=True)
class CrossReceiptReference:
    record_id: str
    context: OperationContext
    observation: object = None
    delivery: object = None


def _reference(value):
    from trading.native_finance_receipt_contract import _hex
    if type(value) is not CrossReceiptReference or type(value.context) is not OperationContext:
        raise ValueError('own explicit original CROSS receipt reference required')
    _hex(value.record_id, 32)
    _domain(dict(value.context.scope))
    if value.context.binding_evidence is not None:
        raise ValueError('legacy declared evidence cannot replace an original CROSS observation')
    return value


def _unique(values):
    if type(values) is not tuple or len(values) > 256:
        raise ValueError('bounded immutable CROSS receipt roster required')
    found = {}
    for reference in values:
        _reference(reference)
        previous = found.get(reference.record_id)
        if previous is not None:
            # No dataclass equality over opaque tokens / caller-controlled objects.
            if (previous.context is not reference.context
                    or previous.observation is not reference.observation
                    or previous.delivery is not reference.delivery):
                raise ValueError('conflicting duplicate original CROSS receipt reference')
        else:
            found[reference.record_id] = reference
    return tuple(found.values())


def _source_upper(observation):
    if observation['kind'] == 'native_cross_risk_cas_commit_observation_v1':
        span = observation['commit_observation']
        return _clock_upper(span['capture_after'], span['monotonic_after_ns'])
    if observation['kind'] == 'original_cross_state_write_observation_v1':
        return _clock_upper(observation['capture_after'], observation['monotonic_after_ns'])
    interval = observation['observed_interval']
    return _clock_upper(interval['clock_after'], interval['monotonic_after_ns'])


def read_original_cross_receipt(connection, reference, *, cutoff_ms=None, deadline):
    """Native bounded SQL read in a caller-owned transaction; never initializes."""
    reference = _reference(reference)
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63):
        raise ValueError('positive original CROSS research cutoff required')
    rows = _snapshot(connection, deadline, lambda sql: _receipt_rows(sql, reference.record_id))
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('original CROSS receipt identity is ambiguous')
    raw, fingerprint, size, declared_size, witness_raw, witness_sha, witness_id = rows[0]
    if (raw is None or size != declared_size or len(raw) != size
            or hashlib.sha256(raw).hexdigest() != fingerprint):
        raise ValueError('original CROSS fact bytes differ or exceed the bound')
    # Domain-specific dispatch is explicit, independent of future Store dispatch.
    record = validate_original_cross_receipt(_decode(raw))
    if record['record_id'] != reference.record_id:
        raise ValueError('original CROSS fact identity differs')
    for key in ('operation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256',
            'scope', 'generation', 'producer_id'):
        expected = dict(reference.context.scope) if key == 'scope' else getattr(reference.context, key)
        _same(record[key], expected)
    if witness_id is not None and witness_raw is None:
        raise ValueError('original CROSS witness exceeds its bound')
    witness = None if witness_raw is None else _validate_witness(
        witness_raw, witness_sha, reference.record_id, fingerprint)
    original = False
    if reference.observation is not None:
        from trading.native_training_qualification import _origin
        module, inspector, _, _ = OBSERVATION_SPECS[record['kind']]
        inspect, _ = _origin(module, inspector)
        _same(inspect(reference.observation).to_native(), record['observation'])
        original = True
    delivered = False; persistence = None
    if reference.delivery is not None:
        from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
        proof = inspect_native_finance_receipt_delivery(reference.delivery).to_native()
        _same(proof['source_record'], record); _same(proof['record_id'], reference.record_id)
        _same(proof['record_sha256'], fingerprint); _same(proof['witness'], witness)
        _same(proof['witness_sha256'], witness_sha)
        persistence = _persistence(proof)
        def location(sql):
            paths = [row[2] for row in sql('PRAGMA database_list').fetchmany(8) if row[1] == 'main']
            if len(paths) != 1 or not paths[0]:
                raise ValueError('file-backed original CROSS receipt snapshot required')
            return paths[0]
        from trading.native_finance_journal import _identity
        _same(_identity(_snapshot(connection, deadline, location), directory=False), proof['receipt_file_identity'])
        delivered = True
    first = (original and delivered and witness is not None
        and witness['witness_kind'] == 'fact_commit_ack'
        and persistence['first_fact_commit_verified'] and persistence['first_witness_commit_verified'])
    available = None
    if first:
        upper = [_source_upper(record['observation'])]
        upper.extend(_span_upper(persistence[key]) for key in
            ('fact_commit_observation', 'witness_commit_observation', 'readback_observation'))
        if all(value is not None for value in upper):
            available = max(upper)
    if time.monotonic() >= deadline:
        raise TimeoutError('original CROSS receipt reader deadline elapsed')
    policy_status = 'NOT_APPLICABLE'
    policy_verified = False
    if record['kind'] == 'original_cross_basket_receipt_v1':
        policy_verified = original and 'apply_policy_loaded' in record['observation']
        policy_status = ('LEGACY_UNCOVERED' if 'apply_policy_loaded' not in record['observation']
            else 'ORIGINAL_OBSERVER_VERIFIED' if policy_verified else 'DECLARED_UNVERIFIED')
    return dict(record=record, witness=witness, state='PENDING' if witness is None else 'RECORDED',
        apply_policy_source_status=policy_status, shared_apply_policy_verified=bool(policy_verified),
        original_observation_verified=original, receipt_delivery_verified=delivered,
        original_first_ack_verified=bool(first), available_by_ms=available,
        available_at_cutoff=available is not None and (cutoff_ms is None or available <= cutoff_ms),
        source_authority_verified=False, account_truth_verified=False,
        entry_fill_verified=False, funding_knownness_verified=False,
        paid_fee_knownness_verified=False, cash_label_qualified=False,
        native_training_qualified=False, serving_authorized=False, full_goal_complete=False)


def read_original_cross_slot_commit(connection, *, completed_basket_receipt, slot_commit_receipt,
        expected_scope, basket_operation_id, cutoff_ms=None, deadline):
    """Join the original completed apply and local CAS, with both durable deliveries."""
    from trading.native_finance_receipt_contract import _hex
    _domain(expected_scope)
    _hex(basket_operation_id, 32)
    basket = read_original_cross_receipt(connection, completed_basket_receipt,
        cutoff_ms=cutoff_ms, deadline=deadline)
    slot = read_original_cross_receipt(connection, slot_commit_receipt,
        cutoff_ms=cutoff_ms, deadline=deadline)
    missing = []
    for role, result, kind in (
        ('basket', basket, 'original_cross_basket_receipt_v1'),
        ('slot_commit', slot, 'original_cross_slot_commit_receipt_v1'),
    ):
        if result is None:
            missing.append(role + '_receipt_missing')
            continue
        _same(result['record']['kind'], kind)
        _same(result['record']['scope'], expected_scope)
        observation = result['record']['observation']
        if role == 'basket':
            _same(observation['phase'], 'apply_completed')
            _same(observation['basket_operation_id'], basket_operation_id)
        else:
            _same(observation['apply_operation_id'], basket_operation_id)
        if not result['original_first_ack_verified'] or not result['available_at_cutoff']:
            missing.append(role + '_first_ack_unavailable_at_cutoff')
    joined = None
    available = None
    if basket is not None and slot is not None:
        basket_record, slot_record = basket['record'], slot['record']
        for key in ('operation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256', 'producer_id'):
            _same(basket_record[key], slot_record[key])
        applied, committed = basket_record['observation'], slot_record['observation']
        _same(committed['target_payload_sha256'], applied['target_payload_sha256'])
        _same(json.loads(committed['actual_cas_params'][0])['slot'], applied['slot'])
        if not basket['shared_apply_policy_verified']:
            missing.append('original_shared_apply_policy_unavailable')
        apply_span = applied['observed_interval']
        commit_span = committed['commit_observation']
        after_apply, before_commit = apply_span['clock_after'], commit_span['capture_before']
        clock_keys = ('process_nonce', 'clock_loaded_manifest_sha256', 'clock_bound_kind')
        if (after_apply['status'] != 'known' or before_commit['status'] != 'known'
                or any(after_apply[key] != before_commit[key] for key in clock_keys)):
            missing.append('original_apply_to_commit_clock_unavailable')
        elif apply_span['monotonic_after_ns'] > commit_span['monotonic_before_ns']:
            raise ValueError('original CROSS slot commit precedes completed apply')
        if not missing:
            available = max(basket['available_by_ms'], slot['available_by_ms'])
            joined = dict(slot=applied['slot'], journal_revision=committed['journal_revision_after'],
                target_payload_sha256=applied['target_payload_sha256'],
                basket_record_id=basket_record['record_id'], slot_commit_record_id=slot_record['record_id'])
    return dict(kind='original_cross_local_slot_commit_read_v1',
        state='RECORDED' if joined is not None else 'UNREADY', scope=expected_scope,
        basket_operation_id=basket_operation_id, join=joined, available_by_ms=available,
        unavailable_reason_codes=missing, first_historical_commit_ack=False,
        funding_knownness_verified=False, source_authority_verified=False, account_truth_verified=False)


def read_original_cross_recovery_claim(connection, *, completed_basket_receipt, slot_commit_receipt,
        recovery_claim_receipt, expected_scope, basket_operation_id, cutoff_ms=None, deadline,
        include_prior_slot=False):
    """Bind the original takeover of pending risk to the same child apply and commit."""
    if type(include_prior_slot) is not bool:
        raise ValueError('explicit CROSS prior slot selection required')
    slot_options = dict(completed_basket_receipt=completed_basket_receipt,
        slot_commit_receipt=slot_commit_receipt, cutoff_ms=cutoff_ms, deadline=deadline)
    slot = read_original_cross_slot_commit(connection, **slot_options,
        expected_scope=expected_scope, basket_operation_id=basket_operation_id)
    if slot['state'] != 'RECORDED':
        return None
    claim_read = read_original_cross_receipt(connection, recovery_claim_receipt, cutoff_ms=cutoff_ms, deadline=deadline)
    if claim_read is None or not claim_read['available_at_cutoff']:
        return None
    claim_record = claim_read['record']
    _same(claim_record['kind'], 'original_cross_recovery_claim_receipt_v1')
    basket = read_original_cross_receipt(connection, completed_basket_receipt, cutoff_ms=cutoff_ms, deadline=deadline)['record']
    finish = read_original_cross_receipt(connection, slot_commit_receipt, cutoff_ms=cutoff_ms, deadline=deadline)['record']['observation']
    for key in ('scope', 'operation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256', 'producer_id'):
        _same(claim_record[key], basket[key])
    claim = claim_record['observation']
    for key in ('apply_operation_id', 'target_payload_sha256', 'plan_sha256'):
        _same(claim[key], finish[key])
    for key in ('generation_id', 'registration_ref', 'registry_namespace_sha256', 'database_identity', 'registry_identity'):
        _same(claim['generation_registration'][key], finish['generation_registration'][key])
    claimed_risk = json.loads(claim['actual_cas_params'][0])
    pending = claimed_risk['risk']['pending']
    _same(pending['slot'], slot['join']['slot'])
    apply_span = basket['observation']['observed_interval']
    acknowledged = claim['commit_observation']
    after_claim, before_apply = acknowledged['capture_after'], apply_span['clock_before']
    clock_keys = ('process_nonce', 'clock_loaded_manifest_sha256', 'clock_bound_kind')
    if (after_claim['status'] != 'known' or before_apply['status'] != 'known'
            or any(after_claim[key] != before_apply[key] for key in clock_keys)):
        return None
    if (acknowledged['monotonic_after_ns'] > apply_span['monotonic_before_ns']
            or claim['journal_revision_after'] >= slot['join']['journal_revision']):
        raise ValueError('original CROSS recovery claim is out of order')
    result = dict(kind='original_cross_local_recovery_claim_v1',
        available_by_ms=max(slot['available_by_ms'], claim_read['available_by_ms']),
        join=dict(**slot['join'], claim_record_id=claim_record['record_id'],
            claimed_revision=claim['journal_revision_after'], plan_sha256=claim['plan_sha256']))
    if include_prior_slot:
        before_finish = json.loads(finish['actual_cas_params'][5])
        previous_revision = finish['journal_revision_after'] - 1
        pending['journal_revision'] = previous_revision
        _same(claimed_risk, before_finish)
        if claimed_risk['slot'] > slot['join']['slot']:
            raise ValueError('original CROSS completed slot regressed')
        result['prior_commit'] = dict(slot=claimed_risk['slot'], pending_revision=previous_revision)
    return result


def read_original_cross_recovery_chain(connection, *, completed_basket_receipt, slot_commit_receipt,
        close_plan_json, late_fragment_receipt, rest_fragment_receipt, wal_receipt, removal_receipt,
        expected_scope, basket_operation_id,
        cutoff_ms=None, deadline):
    """Join one child's late status, remaining submit, WAL and removal to its completed basket."""
    from trading.native_finance_receipt_contract import _hex
    from trading.cross_rebalance_journal import _MAX_PLAN, _digest, _plain, _unique as unique_plan_keys
    from trading.cross_rebalance_recovery import frozen_inputs
    _domain(expected_scope)
    _hex(basket_operation_id, 32)
    if expected_scope['mode'] != 'LIVE':
        raise ValueError('original CROSS recovery chain requires LIVE code')
    references = (completed_basket_receipt, slot_commit_receipt, late_fragment_receipt, rest_fragment_receipt,
        wal_receipt, removal_receipt)
    if len(_unique(references)) != len(references):
        raise ValueError('distinct original CROSS recovery chain receipts required')
    reads = [read_original_cross_receipt(connection, ref, cutoff_ms=cutoff_ms, deadline=deadline) for ref in references]
    result = dict(kind='original_cross_local_recovery_chain_v1', state='UNREADY', scope=dict(expected_scope),
        basket_operation_id=basket_operation_id, available_by_ms=None, join=None)
    if any(read is None for read in reads):
        return result
    basket_read, slot_read, *state_reads = reads
    basket_record = basket_read['record']
    basket = basket_record['observation']
    slot = read_original_cross_slot_commit(connection, completed_basket_receipt=completed_basket_receipt,
        slot_commit_receipt=slot_commit_receipt, expected_scope=expected_scope,
        basket_operation_id=basket_operation_id, cutoff_ms=cutoff_ms, deadline=deadline)
    for read in state_reads:
        record = read['record']
        _same(record['scope'], expected_scope)
        for key in ('operation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256', 'producer_id'):
            _same(record[key], basket_record[key])
    for read, stage in zip(state_reads, ('full_exit_fragment', 'full_exit_fragment', 'terminal_wal', 'terminal_remove'), strict=True):
        _same(read['record']['kind'], 'original_cross_state_receipt_v1')
        _same(read['record']['observation']['stage'], stage)
    if slot['state'] != 'RECORDED' or any(not read['available_at_cutoff'] for read in state_reads):
        return result
    late, rest, wal, removal = [read['record']['observation'] for read in state_reads]
    commit = slot_read['record']['observation']
    if (type(close_plan_json) is not str or not 0 < len(close_plan_json) <= _MAX_PLAN
            or len(close_plan_json.encode('utf8')) > _MAX_PLAN or _digest(close_plan_json) != commit['plan_sha256']):
        raise ValueError('CROSS frozen close plan differs from native slot commit')
    plan = json.loads(close_plan_json, object_pairs_hook=unique_plan_keys)
    _same(_plain(plan, limit=_MAX_PLAN), close_plan_json)
    frozen_inputs(dict(plan=plan, operation_id=basket_operation_id, target_risk=commit['actual_cas_params'][0]))
    if plan['kind'] != 'rebalance' or not any(
            leg['base'] == late['symbol'] and leg['entry_id'] == late['entry_id'] and leg['side'] == late['direction']
            and leg['amount'] == late['position_basis_before']['contracts']
            and leg['margin'] == late['position_basis_before']['margin']
            and leg['buy_time'] == late['position_basis_before']['entry_time'] for leg in plan['closes']):
        raise ValueError('CROSS closed generation is absent from the committed frozen plan')
    history = late.get('fragment_history_source')
    submit = rest.get('fragment_submit_source')
    if history is None or submit is None:
        return result
    states = (late, rest, wal, removal)
    for event in states:
        _same(event['state'], 'RECORDED')
        for key in ('entry_id', 'symbol', 'direction', 'writer_id', 'position_basis_before'):
            _same(event[key], late[key])
    for left, right in zip(states, states[1:]):
        if (left['revision_after'] > right['revision_before']
                or left['monotonic_after_ns'] > right['monotonic_before_ns']):
            raise ValueError('original CROSS recovery writes out of order')
    applied = basket['observed_interval']
    process = applied['clock_after']['process_nonce']
    for event in states:
        _same(event['capture_after']['process_nonce'], process)
        _same(event['capture_before']['process_nonce'], process)
    if (rest['monotonic_before_ns'] < applied['monotonic_before_ns']
            or removal['monotonic_after_ns'] > applied['monotonic_after_ns']
            or any(leg['entry_id'] == late['entry_id'] for leg in basket['legs'])):
        raise ValueError('original CROSS rest close does not fit completed basket')
    before, cleared, reserved, filled = late['before'], late['after'], rest['before'], rest['after']
    if (history['client_order_id'] == submit['client_order_id'] or history['order_id'] == submit['order_id']
            or history['status'].lower() not in ('canceled', 'cancelled', 'expired', 'rejected')
            or before['pending_close_order_id'] != history['order_id']
            or reserved['pending_close_order_id'] != history['order_id']):
        raise ValueError('original CROSS late and remaining intent identities differ')
    prior = cleared['pending_close_filled_amount']
    quantity = before['amount']
    tolerance = max(1e-12, quantity * 1e-9)
    if (not 0 < prior < quantity or before['pending_close_filled_amount'] != prior
            or reserved['pending_close_filled_amount'] != prior or reserved['full_exit_base_filled_amount'] != prior
            or abs(filled['pending_close_filled_amount'] - quantity) > tolerance
            or abs(submit['requested_contracts'] - (quantity - prior)) > tolerance):
        raise ValueError('original CROSS close-and-rest quantities differ')
    _same(wal['before']['pending_close_order_id'], submit['order_id'])
    _same(wal['before']['pending_close_filled_amount'], filled['pending_close_filled_amount'])
    _same(wal['after'].get('accounting_pending'), True)
    _same(wal['after'].get('accounting_pending_exchange_order_id'), submit['order_id'])
    _same(wal['after'].get('accounting_pending_reason'), 'Cross rebalance-out')
    _same(removal['before'], wal['after'])
    _same(removal['effect_outcome'], 'removed')
    result.update(state='RECORDED', available_by_ms=max(read['available_by_ms'] for read in reads),
        join=dict(slot=basket['slot'], target_payload_sha256=basket['target_payload_sha256'],
            close_plan_sha256=commit['plan_sha256'], slot_commit_record_id=slot_commit_receipt.record_id,
            entry_id=late['entry_id'], symbol=late['symbol'], direction=late['direction'],
            original_contracts=quantity, late_cumulative_contracts=prior,
            late_order_filled_contracts=history['filled_contracts'],
            late_fragment_precedes_apply=late['monotonic_after_ns'] <= applied['monotonic_before_ns'],
            rest_requested_contracts=submit['requested_contracts'], terminal_cumulative_contracts=filled['pending_close_filled_amount'],
            original_history_role=history['role'], basket_record_id=basket_record['record_id'],
            late_fragment_record_id=late_fragment_receipt.record_id, rest_fragment_record_id=rest_fragment_receipt.record_id,
            wal_record_id=wal_receipt.record_id, removal_record_id=removal_receipt.record_id))
    return result


def _entry_state(entry, event):
    """Join exact source operands; requested quantity never substitutes for fill."""
    reference = entry['state_event_ref']
    if reference is None:
        return False
    for key, expected in (('kind', event['kind']), ('id', event['observation_id']),
            ('sha256', digest(event)), ('writer_id', event['writer_id']), ('revision', event['revision_after'])):
        _same(reference[key], expected)
    for key in ('scope', 'operation_id', 'invocation_id', 'entry_id', 'direction'):
        _same(entry[key], event[key])
    _same(event['symbol'], entry['symbol'].split('/')[0])
    if event['stage'] != 'entry_promotion' or event['state'] != 'RECORDED':
        raise ValueError('original CROSS final promotion ACK required')
    if entry['observed_interval']['monotonic_after_ns'] < event['monotonic_after_ns']:
        raise ValueError('CROSS entry observation precedes its final promotion ACK')
    result = entry['native_result']; row = event['after']
    effective = event['effective_updates']
    def normalized(key):
        return (event['finalization_policy'] is not None and key in event['updates']
            and (key not in effective
                or canonical(event['updates'][key]) != canonical(effective[key])))
    for key, state_key in (('contracts', 'amount'), ('contract_size', 'contract_size'),
            ('fill_price', 'buy'), ('leverage', 'leverage'), ('margin_usdt', 'invested_usdt')):
        if result[key] is not None:
            _numeric(row.get(state_key), nullable=False)
            # Native state may normalize an exact int operand to float. Python's
            # finite numeric equality preserves big-int distinctions without EPS.
            if row[state_key] != result[key]:
                if normalized(state_key) and event['updates'][state_key] == result[key]:
                    return False
                raise ValueError('original CROSS promotion operand differs')
    # This binds observed scalars, not paid-fee completeness or attribution.
    # Missing either original operand remains unknown; never synthesize zero.
    state_fee = row.get('fees_paid')
    if result['fees_paid'] is not None and state_fee is not None:
        _numeric(state_fee, nullable=False, signed=True)
        if state_fee != result['fees_paid']:
            if normalized('fees_paid') and event['updates']['fees_paid'] == result['fees_paid']:
                return False
            raise ValueError('original CROSS promotion fee operand differs')
    if result['margin_from_fill'] != (event['margin_verified'] is True and result['entry_verified']):
        raise ValueError('CROSS margin attribution differs from actual original local')
    if result['entry_verified'] != (row.get('entry_price_unverified') is False
            and row.get('provisional') is False):
        if normalized('provisional') or normalized('entry_price_unverified'):
            return False
        raise ValueError('CROSS entry verification differs from actual original state')
    return True


def _rebalance_sizing_join(completed, entries):
    if not all('rebalance_sizing' in entry for entry in entries):
        return None
    manifest = completed['apply_policy_loaded']['trading.cross_execution_policy.run_cross_apply']
    apply_span = completed['observed_interval']
    limits = None
    legs = []
    for entry in entries:
        sizing = entry['rebalance_sizing']
        _same(sizing['policy_manifest_sha256'], manifest)
        budget = {key: sizing[key] for key in ('planned_notional_usdt', 'planned_gross_cap_usdt',
            'margin_per_leg_operand_usdt', 'free_margin_check_leg_count', 'free_margin_check_passed')}
        if limits is None:
            limits = budget
        else:
            _same(limits, budget)
        entry_span = entry['observed_interval']
        _same(entry_span['clock_after']['process_nonce'], apply_span['clock_after']['process_nonce'])
        if (entry_span['monotonic_before_ns'] < apply_span['monotonic_before_ns']
                or entry_span['monotonic_after_ns'] > apply_span['monotonic_after_ns']):
            raise ValueError('CROSS sizing observation outside completed original apply')
        legs.append(dict(symbol=entry['symbol'], direction=entry['direction'], entry_id=entry['entry_id'],
            entry_observation_id=entry['observation_id'], promotion_observation_id=entry['state_event_ref']['id'],
            requested_contracts=entry['requested_contracts'], contract_size=entry['native_result']['contract_size'],
            reference_price=sizing['reference_price'], request_cost_usdt=sizing['request_cost_usdt']))
    return dict(slot=completed['slot'], target_payload_sha256=completed['target_payload_sha256'],
        policy_manifest_sha256=manifest, budget=limits, legs=legs)


def read_original_cross_basket(connection, *, observation_receipts, expected_scope,
        basket_operation_id, cutoff_ms=None, deadline):
    """Structural basket/leg/state assembly only; terminal cash closure is open."""
    value = _read_original_cross_basket(connection, observation_receipts=observation_receipts,
        expected_scope=expected_scope, basket_operation_id=basket_operation_id,
        cutoff_ms=cutoff_ms, deadline=deadline)
    return _project_original_cross_basket(value, cutoff_ms)


def _project_original_cross_basket(value, cutoff_ms):
    unavailable = {'receipt_missing', 'original_opaque_observation_unavailable',
        'original_receipt_commit_ack_unavailable', 'original_availability_unknown_or_future'}
    if cutoff_ms is None or unavailable.isdisjoint(value['unavailable_reason_codes']):
        return value
    return dict(value, basket_observations=[], entry_observations=[], state_observations=[],
        shared_apply_policy_verified=False,
        apply_policy_source_status='LEGACY_UNCOVERED' if value['apply_policy_source_status']=='LEGACY_UNCOVERED'
            else 'DECLARED_UNVERIFIED')


def _read_original_cross_basket(connection, *, observation_receipts, expected_scope,
        basket_operation_id, cutoff_ms, deadline):
    """Verify the entire receipt roster before applying the historical projection."""
    from trading.native_finance_receipt_contract import _hex
    _domain(expected_scope); _hex(basket_operation_id, 32)
    results = []; missing = []
    for reference in _unique(observation_receipts):
        result = read_original_cross_receipt(connection, reference, cutoff_ms=cutoff_ms, deadline=deadline)
        if result is None:
            missing.append('receipt_missing'); continue
        _same(result['record']['scope'], expected_scope)
        subject = result['record']['observation']
        if result['record']['kind'] in CROSS_CAS_RECEIPT_PHASES:
            role = ('slot commit' if result['record']['kind'] == 'original_cross_slot_commit_receipt_v1'
                else 'recovery claim')
            raise ValueError(f'original CROSS {role} is outside the basket roster')
        if result['record']['kind'] != 'original_cross_state_receipt_v1':
            _same(subject['basket_operation_id'], basket_operation_id)
        if not result['original_observation_verified']:
            missing.append('original_opaque_observation_unavailable')
        if not result['original_first_ack_verified']:
            missing.append('original_receipt_commit_ack_unavailable')
        if not result['available_at_cutoff']:
            missing.append('original_availability_unknown_or_future')
        results.append(result)
    subjects = {}; observations = {}; headers = {}
    for result in results:
        subject = result['record']['observation']; key = subject['observation_id']
        if key in observations:
            _same(observations[key], subject)
        observations[key] = subject
        group = (result['record']['operation_id'], result['record']['invocation_id'])
        header = {key: result['record'][key] for key in
            ('request_sha256', 'source_policy_sha256', 'producer_id')}
        if group in headers:
            _same(headers[group], header)
        headers[group] = header
    # Every fact/witness/opaque-observation/delivery above is independently
    # verified. Only the subject join is deduplicated, never the raw receipts.
    unique_observations = tuple(observations.values())
    baskets = [o for o in unique_observations if o['kind'] == 'original_cross_basket_observation_v1']
    entries = [o for o in unique_observations if o['kind'] == 'original_cross_entry_observation_v1']
    states = [o for o in unique_observations if o['kind'] == 'original_cross_state_write_observation_v1']
    if not baskets:
        missing.append('original_basket_observation')
    applies = [basket for basket in baskets if basket['phase'] in
               ('apply_started', 'apply_completed', 'apply_incomplete')]
    loaded = [basket['apply_policy_loaded'] for basket in applies if 'apply_policy_loaded' in basket]
    for sources in loaded[1:]:
        _same(sources, loaded[0])
    policy_verified = bool(applies) and len(loaded) == len(applies) and all(
        result['shared_apply_policy_verified'] for result in results
        if result['record']['kind'] == 'original_cross_basket_receipt_v1'
        and result['record']['observation']['phase'] in
            ('apply_started', 'apply_completed', 'apply_incomplete'))
    policy_status = ('LEGACY_UNCOVERED' if len(loaded) != len(applies) or not applies
        else 'ORIGINAL_OBSERVER_VERIFIED' if policy_verified else 'DECLARED_UNVERIFIED')
    completed = [basket for basket in baskets if basket['phase'] == 'apply_completed']
    if len(completed) != 1:
        missing.append('one_original_completed_basket')
    if baskets:
        for basket in baskets[1:]:
            for key in ('operation_id', 'invocation_id', 'slot', 'target_payload_sha256'):
                _same(basket[key], baskets[0][key])
    for entry in entries:
        if entry['native_result']['entry_verified'] is not True or entry['native_result']['margin_from_fill'] is not True:
            missing.append('original_final_fill_or_filled_margin_unconfirmed')
        key = (entry['symbol'], entry['entry_id'])
        if key in subjects:
            _same(subjects[key], entry)
            continue
        subjects[key] = entry
        candidates = [event for event in states if entry['state_event_ref'] is not None
            and event['observation_id'] == entry['state_event_ref']['id']]
        if len(candidates) != 1 or not _entry_state(entry, candidates[0]):
            missing.append('matching_original_final_state_ack')
    referenced = set()
    for basket in baskets:
        for leg in basket['legs']:
            key = (leg['symbol'], leg['entry_id'])
            if leg['relation'] == 'new' and basket['phase'] == 'apply_completed':
                if leg['entry_id'] is None or key not in subjects:
                    missing.append('completed_basket_new_leg_entry_unavailable')
                else:
                    entry = subjects[key]; referenced.add(key)
                    _same(entry['direction'], leg['direction'])
                    _same(entry['operation_id'], basket['operation_id'])
                    _same(entry['invocation_id'], basket['invocation_id'])
            if leg['relation'] == 'topup':
                missing.append('topup_fill_delta_and_original_entry_basis_unqualified')
            if leg['relation'] == 'retained':
                # The declaration alone does not prove no SDK orders on a tick.
                missing.append('retained_tick_no_order_proof_unavailable')
    if set(subjects) - referenced:
        missing.append('entry_without_completed_basket_leg')
    anchors = {entry['state_event_ref']['id'] for entry in entries if entry['state_event_ref'] is not None}
    allowed_entries = {entry['entry_id'] for entry in entries}
    for event in states:
        if event['entry_id'] not in allowed_entries:
            raise ValueError('CROSS basket mixes an unlinked leg state generation')
        if event['stage'] == 'entry_promotion' and event['observation_id'] not in anchors:
            raise ValueError('CROSS basket contains an unmatched final promotion')
        if event['stage'] not in ('entry_provisional', 'entry_promotion', 'entry_recovery_promotion'):
            missing.append('close_or_partial_requires_separate_original_sql_chain')
    ready = bool(baskets and entries) and not missing
    bounds = [result['available_by_ms'] for result in results]
    available = max(bounds) if ready and bounds and all(v is not None for v in bounds) else None
    value = dict(kind='original_cross_basket_read_v1', state='RECORDED' if ready else 'UNREADY',
        scope=expected_scope, basket_operation_id=basket_operation_id,
        apply_policy_source_status=policy_status, shared_apply_policy_verified=bool(policy_verified),
        basket_observations=baskets, entry_observations=entries, state_observations=states,
        receipt_record_ids=[r['record']['record_id'] for r in results],
        unavailable_reason_codes=sorted(set(missing)), available_by_ms=available,
        available_at_cutoff=available is not None and (cutoff_ms is None or available <= cutoff_ms),
        structural_entry_state_chain_verified=bool(ready), portfolio_cash_qualified=False,
        funding_knownness_verified=False, paid_fee_knownness_verified=False,
        source_authority_verified=False, account_truth_verified=False,
        native_training_qualified=False, serving_authorized=False, full_goal_complete=False)
    # A retained leg can leave the full basket unqualified while the promoted
    # new legs have a complete sizing chain of their own.
    sizing_ready = (entries and policy_verified
        and not set(missing).difference({'retained_tick_no_order_proof_unavailable'}))
    if sizing_ready:
        sizing = _rebalance_sizing_join(completed[0], entries)
        if sizing is not None:
            sizing['available_by_ms'] = max(bounds)
            value['local_rebalance_sizing'] = sizing
    # Return fresh native data, without aliases to caller scope or live tokens.
    import json
    return json.loads(canonical(value))


"""Append-only software pre-entry join; no native-market/training grant."""


def read_original_cross_preentry_context(connection, *, observation_receipts, expected_scope,
        basket_operation_id, entry_id, symbol, direction, cutoff_ms=None, deadline):
    from trading.native_finance_receipt_contract import _hex, _text
    _domain(expected_scope); _hex(basket_operation_id,32); _text(entry_id,64); _text(symbol,80)
    if direction not in ('LONG','SHORT'):
        raise ValueError('actual original CROSS pre-entry direction required')
    results=[]; subjects={}; unavailable=[]
    kinds=('original_cross_feature_receipt_v1','original_cross_admission_receipt_v1','original_cross_entry_receipt_v1')
    for reference in _unique(observation_receipts):
        result=read_original_cross_receipt(connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:
            unavailable.append('receipt_missing');continue
        _same(result['record']['scope'],expected_scope)
        subject=result['record']['observation']
        if result['record']['kind'] not in kinds or subject.get('entry_id')!=entry_id:
            continue
        for key,expected in (('basket_operation_id',basket_operation_id),('symbol',symbol),('direction',direction)):
            _same(subject[key],expected)
        previous=subjects.get(subject['observation_id'])
        if previous is not None:
            _same(previous,subject)
        subjects[subject['observation_id']]=subject
        if not result['original_observation_verified'] or not result['original_first_ack_verified']:
            unavailable.append('native_original_observation_or_commit_ack')
        if not result['available_at_cutoff']:
            unavailable.append('original_availability_unknown_or_future')
        results.append(result)
    def one(kind):
        rows=[value for value in subjects.values() if value['kind']==kind]
        if len(rows)!=1:
            unavailable.append('one_'+kind);return None
        return rows[0]
    feature=one('original_cross_feature_observation_v1')
    entry=one('original_cross_entry_observation_v1')
    admission=None
    if expected_scope['mode']=='LIVE':
        admission=one('original_cross_admission_observation_v1')
    elif any(value['kind']=='original_cross_admission_observation_v1' for value in subjects.values()):
        raise ValueError('SIM cannot borrow a LIVE CROSS admission')
    headers=[result['record'] for result in results]
    if headers:
        for header in headers[1:]:
            for key in ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id'):
                _same(header[key],headers[0][key])
    if feature is not None and entry is not None:
        if feature['observed_interval']['monotonic_after_ns']>entry['observed_interval']['monotonic_before_ns']:
            unavailable.append('original_feature_before_promotion_order')
    if admission is not None and feature is not None:
        _same(admission['feature_observation_id'],feature['observation_id'])
        _same(admission['feature_observation_sha256'],digest(feature))
        _same(admission['request']['features'],[row['original_consumer_value'] for row in feature['features']])
        if admission['exact_feature_content_verified'] is not True or feature['exact_feature_map_sha256'] is None:
            unavailable.append('exact_original_consumer_content_unknown')
        else:
            _same(admission['request']['exact_feature_map_sha256'],feature['exact_feature_map_sha256'])
        if feature['observed_interval']['monotonic_after_ns']>admission['observed_interval']['monotonic_before_ns']:
            unavailable.append('original_feature_before_admission_order')
        if entry is not None and admission['observed_interval']['monotonic_after_ns']>entry['observed_interval']['monotonic_before_ns']:
            unavailable.append('original_admission_before_promotion_order')
        if admission['decision']['allowed'] is not True:
            unavailable.append('original_admission_not_allowed')
    available=[result['available_by_ms'] for result in results]
    ready=not unavailable and feature is not None and entry is not None
    visible=cutoff_ms is None or ready
    if time.monotonic()>=deadline:
        raise TimeoutError('original CROSS pre-entry reader deadline elapsed')
    value=dict(kind='original_cross_preentry_read_v1',state='RECORDED' if ready else 'UNREADY',
        scope=expected_scope,basket_operation_id=basket_operation_id,entry_id=entry_id,symbol=symbol,direction=direction,
        feature=feature if visible else None,admission=admission if visible else None,
        entry=entry if visible else None,receipt_record_ids=[r['record']['record_id'] for r in results],
        unavailable_reason_codes=sorted(set(unavailable)),
        available_by_ms=max(available) if ready and available and all(v is not None for v in available) else None,
        original_caller_map_chain_verified=bool(ready),candidate_commit_verified=False,
        upstream_market_window_verified=False,native_market_inputs_verified=False,
        raw_training_qualified=False,source_authority_verified=False,account_truth_verified=False,
        cash_label_qualified=False,serving_authorized=False,full_goal_complete=False)
    import json
    return json.loads(canonical(value))


"""Separate Candidate-SQL/receipt join. Does NOT upgrade the preentry reader.

All reads remain in the caller's read-only SQLite snapshot. A saved JSON flag
never replaces the genuine observation and delivery tokens in each reference.
New insertion, current call COMMIT, later existing-row read and publication
availability are separate results. This is not a market/training/serving gate.
"""


def read_original_cross_candidate_context(connection, *, observation_receipts,
        expected_scope, basket_operation_id, entry_id, symbol, direction,
        candidate_observation_id, cutoff_ms=None, deadline):
    """Join exactly ONE selected native Candidate observation to its Raw21 map.

`candidate_observation_id` explicitly selects an insertion OR existing-row
observation. The reader never searches for another receipt to upgrade an
existing-row read to an earlier first-INSERT ACK. Unknown UTC stays unavailable;
candidate_time/created_at are not availability clocks. No SQL mutation occurs.
"""
    import json
    import math
    from trading.native_finance_receipt_contract import _hex, _text
    from trading.original_cross_receipt_contract import _CROSS_FEATURE_ORDER
    _domain(expected_scope); _hex(basket_operation_id,32)
    _text(entry_id,64); _text(symbol,80); _hex(candidate_observation_id,32)
    if direction not in ('LONG','SHORT'):
        raise ValueError('actual original CROSS candidate direction required')
    results=[]; candidates={}; features={}; unavailable=[]
    for reference in _unique(observation_receipts):
        result=read_original_cross_receipt(connection,reference,cutoff_ms=cutoff_ms,deadline=deadline)
        if result is None:
            unavailable.append('receipt_missing'); continue
        record=result['record']; _same(record['scope'],expected_scope)
        subject=record['observation']; kind=record['kind']
        if kind not in ('original_cross_feature_receipt_v1','original_cross_candidate_commit_receipt_v1'):
            continue
        if subject.get('entry_id')!=entry_id:
            continue
        for name,expected in (('basket_operation_id',basket_operation_id),('symbol',symbol),('direction',direction)):
            _same(subject[name],expected)
        if kind=='original_cross_candidate_commit_receipt_v1':
            if subject['observation_id']!=candidate_observation_id:
                continue
            found=candidates
        else:
            found=features
        key=subject['observation_id']
        if key in found:
            _same(found[key],subject)
        # Every raw receipt is fully checked BEFORE the subject view dedup.
        found[key]=subject; results.append(result)
    candidate=candidates.get(candidate_observation_id)
    if candidate is None:
        unavailable.append('selected_original_candidate_observation_missing')
    feature=None
    if candidate is not None:
        ref=candidate['raw21_observation_ref']; feature=features.get(ref['observation_id'])
        if feature is None:
            unavailable.append('matching_original_raw21_observation_missing')
        else:
            _same(digest(feature),ref['sha256'])
    # Unrelated same-entry feature observations are not substitutes for the
    # exact source ref. They remain validated input, excluded from this join.
    feature_id=None if feature is None else feature['observation_id']
    used=[r for r in results if r['record']['observation']['observation_id']
        in (candidate_observation_id,feature_id)]
    header=None
    for result in used:
        record=result['record']; subject=record['observation']
        current={k:record[k] for k in ('operation_id','invocation_id','request_sha256',
            'source_policy_sha256','producer_id','generation')}
        if header is not None:
            _same(current,header)
        header=current
        for name in ('operation_id','invocation_id'):
            _same(subject[name],record[name])
        if not result['original_observation_verified']:
            unavailable.append('original_opaque_observation_unavailable')
        if not result['receipt_delivery_verified'] or not result['original_first_ack_verified']:
            unavailable.append('original_fact_witness_delivery_ack_unavailable')
        if not result['available_at_cutoff']:
            unavailable.append('original_receipt_availability_unknown_or_future')
    links=[]; selected=None; omitted=None; schema=None
    if candidate is not None and feature is not None:
        for key in ('scope','operation_id','invocation_id','basket_operation_id','entry_id','symbol','direction'):
            _same(candidate[key],feature[key])
        _same(candidate['raw21_argument_identity_verified'],True)
        _same(candidate['raw21_exact_feature_map_sha256'],feature['exact_feature_map_sha256'])
        _same(candidate['raw21_exact_content_verified'],feature['exact_feature_map_sha256'] is not None)
        schema=candidate['selected_feature_schema_version']
        # The native receipt validator has already closed schema1/4 vs schema2/21.
        names=_CROSS_FEATURE_ORDER if schema==2 else _CROSS_FEATURE_ORDER[:4]
        _same(candidate['selected_feature_names'],list(names))
        selected=json.loads(candidate['actual_candidate_row']['values']['features_json'])
        if type(selected) is not dict or set(selected)!=set(names):
            raise ValueError('actual original persisted candidate field set differs')
        rows={row['name']:row for row in feature['features']}
        for name in names:
            row=rows[name]; original=row['original_consumer_value']; number=selected[name]
            if original['status']!='numeric' or type(original['value']) not in (int,float):
                raise ValueError('persisted candidate has no matching original finite consumer operand')
            try:
                normalized=float(original['value'])
            except (ValueError,TypeError,OverflowError):
                raise ValueError('original candidate normalization is unavailable') from None
            if type(number) is not float or not math.isfinite(normalized) or normalized!=number:
                raise ValueError('actual original _finite normalization differs')
            # `spread_bps` is already the original consumer BPS value. Never
            # multiply the raw percentage-point operand a SECOND time here.
            links.append(dict(name=name,feature_row_sha256=digest(row),
                consumer_unit=row['unit'],raw_operand_unit=row['raw_operand_unit'],
                normalization_policy='original_expectancy_telemetry_finite_float_v1',
                original_consumer_numeric_equal=True,
                original_raw_operand_known=row['original_raw_operand_known'],
                policy_fallback_used=row['policy_fallback_used'],
                native_market_measurement_known=False))
        omitted=[name for name in _CROSS_FEATURE_ORDER if name not in names]
        if (feature['observed_interval']['monotonic_after_ns']
                >candidate['current_call_commit_observation']['observed_interval']['monotonic_before_ns']):
            unavailable.append('original_feature_before_candidate_commit_order_unconfirmed')
    candidate_results=[r for r in used if r['record']['observation']['observation_id']==candidate_observation_id]
    native_commit=bool(candidate is not None and candidate_results and all(
        r['original_observation_verified'] for r in candidate_results))
    native_first=bool(native_commit and candidate['original_first_insert_ack_verified'] is True)
    native_existing=bool(native_commit and candidate['insert_outcome']=='existing_exact')
    ready=bool(candidate is not None and feature is not None and not unavailable)
    visible=cutoff_ms is None or ready
    bounds=[r['available_by_ms']for r in used]
    available=max(bounds) if ready and bounds and all(v is not None for v in bounds) else None
    if time.monotonic()>=deadline:
        raise TimeoutError('original CROSS candidate reader deadline elapsed')
    value=dict(kind='original_cross_candidate_read_v1',state='RECORDED' if ready else 'UNREADY',
        scope=expected_scope,basket_operation_id=basket_operation_id,entry_id=entry_id,symbol=symbol,direction=direction,
        candidate_observation_id=candidate_observation_id,feature=feature if visible else None,
        candidate=candidate if visible else None,
        receipt_record_ids=[r['record']['record_id']for r in used],
        unavailable_reason_codes=sorted(set(unavailable)),available_by_ms=available,
        available_at_cutoff=available is not None and (cutoff_ms is None or available<=cutoff_ms),
        caller_map_feature_count=len(feature['features']) if visible and feature is not None else None,
        persisted_feature_schema_version=schema if visible else None,
        persisted_features=selected if visible else None,
        persisted_feature_count=len(selected) if visible and selected is not None else None,
        omitted_persisted_field_names=omitted if visible else None,normalization_links=links if visible else [],
        native_current_call_commit_return_verified=visible and native_commit,
        native_first_insert_commit_ack_verified=visible and native_first,
        native_existing_row_read_verified=visible and native_existing,
        candidate_commit_verified=bool(ready and native_first),
        candidate_existing_read_at_cutoff_verified=bool(ready and native_existing),
        original_caller_candidate_map_link_verified=bool(ready),
        upstream_market_utc_window=None,upstream_market_window_verified=False,
        native_market_inputs_verified=False,raw_training_qualified=False,
        source_authority_verified=False,account_truth_verified=False,
        entry_fill_verified=False,cash_label_qualified=False,paid_fee_knownness_verified=False,
        funding_knownness_verified=False,serving_authorized=False,full_goal_complete=False)
    return json.loads(canonical(value))
