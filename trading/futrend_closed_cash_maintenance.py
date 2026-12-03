"""Actual closed-anchor collection and late cash planning, without an OPEN row."""
from copy import deepcopy
from datetime import datetime, timezone


def _actual_closed_snapshot(host, symbol, entry_id):
    from core.database import read_futrend_closed_cash_source_snapshot_db
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futrend_cash_batch_plan import canonical

    _worker_wrapper(host)
    scope = runtime_scope(host)
    snapshot = read_futrend_closed_cash_source_snapshot_db(runtime_scope=scope,
        symbol=symbol, entry_id=entry_id)
    expected = {'schema', 'kind', 'scope', 'anchor', 'entry_identity', 'closing_plan',
        'retained_payments', 'bookings', 'events', 'bookings_sha256', 'events_sha256'}
    if (type(snapshot) is not dict or set(snapshot) != expected
            or type(snapshot['schema']) is not int or snapshot['schema'] != 1
            or snapshot['kind'] != 'actual_futrend_closed_cash_source_snapshot_v1'
            or canonical(snapshot['scope']) != canonical(scope)
            or snapshot['anchor']['entry_id'] != entry_id or snapshot['anchor']['symbol'] != symbol):
        raise ValueError('actual closed-anchor snapshot differs from worker subject')
    return scope, snapshot


def build_futrend_closed_cash_plan(snapshot, observation):
    """Preserve old real payment assignments; all new costs are settlement events."""
    from core.database import utc_to_local_date_str
    from trading.futrend_cash_batch_plan import (POLICY, digest, canonical, decimal_text)
    from trading.futrend_cash_policy import capture_futrend_cash_policy_descriptor
    from trading.futrend_closed_cash_plan import KIND, validate_closed_cash_plan

    anchor = snapshot['anchor']
    if (observation['kind'] != 'original_futrend_closed_cash_source_facts_v1'
            or observation['status'] != 'complete' or observation['funding'] is None
            or observation['anchor_id'] != anchor['anchor_id']
            or observation['anchor_payload_sha256'] != anchor['anchor_payload_sha256']
            or observation['closing_plan_sha256'] != anchor['closing_plan_sha256']
            or observation['snapshot_bookings_sha256'] != snapshot['bookings_sha256']
            or observation['snapshot_events_sha256'] != snapshot['events_sha256']
            or canonical(observation['scope']) != canonical(snapshot['scope'])
            or observation['entry_identity_sha256'] != snapshot['entry_identity']['identity_sha256']):
        raise ValueError('complete closed source observation differs from its actual snapshot')
    activity, funding = observation['activity'], observation['funding']
    if type(activity.get('schema_version')) is not int or activity['schema_version'] != 2:
        raise ValueError('new closed cash plans require explicit native DealTime ActivityV2')
    policy = capture_futrend_cash_policy_descriptor(activity_version=2)
    actual_events = {row['event_id']: row for row in snapshot['events']}
    if len(actual_events) != len(snapshot['events']):
        raise ValueError('duplicate actual closed cash events')
    payments = []
    for native in sorted(funding['payments'], key=lambda p: (p['settle_time_ms'], int(p['event_id']))):
        event_id = native['event_id']
        decimal_text(native['cost_usdt'])
        if event_id in actual_events:
            # Actual SQL context supplies the original immutable source plan;
            # validate_closed_cash_plan independently checks this exact record.
            payment = deepcopy(snapshot['retained_payments'][event_id])
            payment['committed_at_plan_start'] = True
        else:
            stamp = datetime.fromtimestamp(native['settle_time_ms'] / 1000,
                timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
            day = utc_to_local_date_str(stamp)
            if day is None:
                raise ValueError('original actual settlement day unavailable')
            payment = dict(event_id=event_id, settle_time_ms=native['settle_time_ms'],
                signed_cost_decimal=native['cost_usdt'], native_payment_sha256=native['native_row_sha256'],
                disposition='settlement_adjustment', allocation_consumer_id=None,
                economic_day=day, committed_at_plan_start=False)
        payments.append(payment)
    header = dict(schema=2, kind=KIND, policy_id=POLICY, scope=deepcopy(snapshot['scope']),
        entry_id=anchor['entry_id'], symbol=anchor['symbol'], position_id=anchor['position_id'],
        position_type=anchor['position_type'], anchor_payload_sha256=anchor['anchor_payload_sha256'],
        closing_plan_sha256=anchor['closing_plan_sha256'], source_policy_sha256=digest(policy),
        activity_facts_sha256=activity['facts_sha256'], funding_facts_sha256=funding['facts_sha256'],
        source_windows=dict(activity_since_ms=activity['since_ms'], activity_until_ms=activity['until_ms'],
            funding_since_ms=funding['since_ms'], funding_until_ms=funding['until_ms'],
            observation_lower_ms=observation['observation_lower_ms'],
            observation_upper_ms=observation['observation_upper_ms']),
        initial_bookings_sha256=snapshot['bookings_sha256'], initial_events_sha256=snapshot['events_sha256'],
        payment_count=len(payments), collector_max_pages=10, collector_page_size=50,
        collector_max_bytes=8 * 1024 * 1024)
    return validate_closed_cash_plan(dict(header=header, payments=payments,
        source_facts=dict(activity=deepcopy(activity), funding=deepcopy(funding),
            entry_identity=deepcopy(snapshot['entry_identity']), source_policy=policy)),
        anchor=anchor, closing_plan=snapshot['closing_plan'], actual_bookings=snapshot['bookings'],
        actual_events=snapshot['events'], retained_payments=snapshot['retained_payments'])


def _observe_futrend_closed_cash_batch(host, symbol, anchor, *, scope):
    """Attempt one real later SQL read, independently of optional capture.

    Durable per-anchor scheduling avoids unbounded RAM cursors or starvation
    when many closed entries coexist. A scheduling position is not a witness.
    """
    try:
        from core.database import (read_futrend_closed_cash_witness_schedule_db,
            advance_futrend_closed_cash_witness_schedule_db,
            read_next_futrend_committed_closed_cash_batch_db,
            read_futrend_closed_cash_witness_snapshot_db,
            read_futrend_committed_closed_cash_events_db)
        from trading.futrend_cash_commit_recovery import _require_worker_context
        from trading.futrend_cash_batch_plan import shape, hash_text, integer, digest, canonical
        from trading.futrend_cash_event_schema import validate_event_record

        _require_worker_context(host, scope)
        snapshot = read_futrend_closed_cash_witness_snapshot_db(
            runtime_scope=scope, symbol=symbol, entry_id=anchor['entry_id'])
        shape(snapshot, ('schema', 'kind', 'scope', 'anchor', 'events_sha256'))
        if (type(snapshot['schema']) is not int or snapshot['schema'] != 1
                or snapshot['kind'] != 'actual_futrend_closed_cash_witness_snapshot_v1'
                or canonical(snapshot['scope']) != canonical(scope)
                or canonical(snapshot['anchor']) != canonical(anchor)):
            raise ValueError('actual immutable witness subject differs from selected anchor')
        guards = dict(runtime_scope=scope, symbol=symbol, entry_id=anchor['entry_id'],
            expected_anchor_sha256=anchor['anchor_payload_sha256'],
            expected_events_sha256=snapshot['events_sha256'])
        schedule = read_futrend_closed_cash_witness_schedule_db(**guards)
        shape(schedule, ('revision', 'after_event_record_id'))
        integer(schedule['revision'], 0, 2**63 - 2)
        integer(schedule['after_event_record_id'], 0, 2**63 - 1)
        reference = read_next_futrend_committed_closed_cash_batch_db(**guards,
            after_event_record_id=schedule['after_event_record_id'])
        if reference is None:
            if schedule['after_event_record_id']:
                _require_worker_context(host, scope)
                advance_futrend_closed_cash_witness_schedule_db(**guards,
                    expected_schedule=schedule, next_after_event_record_id=0)
            return dict(witness_status='no_next_closed_batch')

        shape(reference, ('plan_sha256', 'batch_sha256', 'last_event_record_id'))
        hash_text(reference['plan_sha256'])
        hash_text(reference['batch_sha256'])
        integer(reference['last_event_record_id'], schedule['after_event_record_id'] + 1, 2**63 - 1)
        _require_worker_context(host, scope)
        observed = read_futrend_committed_closed_cash_events_db(
            runtime_scope=scope, symbol=symbol, entry_id=anchor['entry_id'],
            expected_anchor_sha256=anchor['anchor_payload_sha256'],
            plan_sha256=reference['plan_sha256'], batch_sha256=reference['batch_sha256'])
        if (type(observed) is not dict or observed.get('status') != 'retained_record_confirmed'
                or type(observed.get('event_records')) is not list
                or not 1 <= len(observed['event_records']) <= 500
                or observed.get('receipt_status') not in ('lookup_required', 'not_captured')
                or type(observed.get('receipt_record_ids')) is not list
                or len(observed['receipt_record_ids']) > 500
                or bool(observed['receipt_record_ids']) != (observed['receipt_status'] == 'lookup_required')):
            raise ValueError('closed witness requires the actual complete retained batch read')
        records = [validate_event_record(record) for record in observed['event_records']]
        if (any(record['batch_sha256'] != reference['batch_sha256']
                or record['entry_id'] != anchor['entry_id']
                or record['scope_sha256'] != digest(scope) for record in records)
                or max(record['committed_record_id'] for record in records) != reference['last_event_record_id']):
            raise ValueError('actual retained witness records differ from selected closed batch')
        _require_worker_context(host, scope)
        advance_futrend_closed_cash_witness_schedule_db(**guards, expected_schedule=schedule,
            next_after_event_record_id=reference['last_event_record_id'])
        return dict(witness_status='retained_read_confirmed',
            witness_receipt_status=observed['receipt_status'],
            witness_receipt_record_ids=deepcopy(observed['receipt_record_ids']))
    except Exception as error:
        return dict(witness_status='pending', witness_error_type=type(error).__name__)


def _advance_futrend_closed_cash_anchor(host, symbol, expected_anchor):
    """Actual immutable anchor/selection/SDK/atomic settlement batch driver."""
    from core.database import (read_selected_futrend_closed_cash_plan_db,
        insert_futrend_closed_cash_plan_db, commit_futrend_closed_cash_events_db)
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.futrend_cash_sources import collect_futrend_cash_sources
    from trading.futrend_cash_batch_plan import canonical
    from trading.futures_reduce_fill_ledger import runtime_scope

    witness = dict(witness_status='pending')
    try:
        scope = runtime_scope(host)
        _require_worker_context(host, scope)
        # Reading already immutable SQL records needs no new exchange PID. A
        # newer legacy claim may defer fresh SDK/money work without losing this
        # independent recovery path.
        witness = _observe_futrend_closed_cash_batch(host, symbol, expected_anchor, scope=scope)
        entry_id = expected_anchor['entry_id']
        scope, snapshot = _actual_closed_snapshot(host, symbol, entry_id)
        if canonical(snapshot['anchor']) != canonical(expected_anchor):
            return dict(status='closed_anchor_selection_changed_retry', **witness)
        guards = dict(runtime_scope=scope, symbol=symbol, entry_id=entry_id,
            expected_anchor_sha256=snapshot['anchor']['anchor_payload_sha256'],
            expected_events_sha256=snapshot['events_sha256'])
        selected = read_selected_futrend_closed_cash_plan_db(**guards)
        legacy_orphan = None
        if selected is not None and selected['plan']['header']['schema'] == 1:
            legacy_orphan = selected
            selected = None
        if selected is None:
            observation = collect_futrend_cash_sources(host, snapshot=snapshot)
            if observation is None or observation['status'] != 'complete':
                return dict(status='closed_sources_unavailable',
                    **witness)
            current_scope, current = _actual_closed_snapshot(host, symbol, entry_id)
            if (current_scope != scope or canonical(current['anchor']) != canonical(snapshot['anchor'])
                    or current['bookings_sha256'] != snapshot['bookings_sha256']
                    or current['events_sha256'] != snapshot['events_sha256']):
                return dict(status='closed_source_snapshot_changed_retry', **witness)
            plan = build_futrend_closed_cash_plan(current, observation)
            if all(p['committed_at_plan_start'] for p in plan['payments']):
                return dict(status='no_new_closed_cash',
                    **witness)
            _require_worker_context(host, scope)
            if legacy_orphan is not None:
                from core.futrend_cash_orphan_sql import supersede_futrend_closed_cash_orphan_db
                from trading.futrend_cash_batch_plan import digest
                selected = supersede_futrend_closed_cash_orphan_db(plan,
                    old_plan_sha256=digest(legacy_orphan['plan']), **guards)
            else:
                selected = insert_futrend_closed_cash_plan_db(plan, **guards)
        _require_worker_context(host, scope)
        descriptor = selected['descriptor']
        if selected['plan']['header']['schema'] != 2:
            return dict(status='legacy_activity_plan_retained_no_new_cash', **witness)
        result = commit_futrend_closed_cash_events_db(runtime_scope=scope, symbol=symbol,
            entry_id=entry_id, expected_anchor_sha256=guards['expected_anchor_sha256'],
            plan_sha256=descriptor['plan_sha256'], batch_sha256=descriptor['batch_sha256'])
        # The actual typed SQL writer/readback owns the economic result. It
        # explicitly reports missing research receipt availability independently.
        if witness['witness_status'] == 'no_next_closed_batch':
            # No batch was read before the fresh COMMIT. At most one actual
            # retained batch is observed in this invocation, including recovery.
            witness = _observe_futrend_closed_cash_batch(host, symbol, snapshot['anchor'], scope=scope)
        return dict(status='closed_cash_events_' + result['status'],
            receipt_status=result['receipt_status'],
            receipt_record_ids=deepcopy(result['receipt_record_ids']),
            **witness)
    except Exception as error:
        return dict(status='pending', error_type=type(error).__name__, **witness)
