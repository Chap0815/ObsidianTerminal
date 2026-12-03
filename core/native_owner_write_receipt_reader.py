"""Native initial owner WRITE is distinct from a later, mutable position read."""
import hashlib
import sqlite3
import time

from core.native_finance_receipt_reader import (
    _snapshot, _receipt_rows, _same, _persistence, _span_upper, _clock_upper)
from core.original_receipt_store import _validate_record, _validate_witness
from trading.original_persistence_receipts import OperationContext, canonical


def _owner_effects(sql, record):
    # The genuine owner-journal inspector checks this schema before this
    # borrowed snapshot. Every query here explicitly targets main.
    observation = record['observation']; frame = observation['request_frame_id']
    generation = observation['generation_registration']['generation_id']
    claims = sql('''SELECT generation_id,request_sha256,
        CASE WHEN length(actual_params)<=65536 THEN actual_params END,
        CASE WHEN length(native_scope)<=65536 THEN native_scope END,
        frame_manifest_sha256,caller_manifest_sha256
        FROM main.owner_claim_requests_v1 WHERE request_frame_id=? LIMIT 2''', (frame,)).fetchmany(2)
    reservations = sql('''SELECT generation_id,request_sha256,
        CASE WHEN length(actual_params)<=65536 THEN actual_params END
        FROM main.owner_reservation_requests_v1 WHERE request_frame_id=? LIMIT 2''', (frame,)).fetchmany(2)
    effects = sql('''SELECT generation_id,claim_request_sha256,reservation_request_sha256,
        CASE WHEN length(claim_effect)<=65536 THEN claim_effect END,
        CASE WHEN length(reservation_effect)<=65536 THEN reservation_effect END
        FROM main.owner_write_effects_v1 WHERE request_frame_id=? LIMIT 2''', (frame,)).fetchmany(2)
    if len(claims) != 1 or len(reservations) != 1 or len(effects) != 1:
        raise ValueError('initial native owner requests/effects missing or ambiguous')
    expected_claim = (generation, observation['claim_request_sha256'],
        canonical(observation['actual_claim_params']), canonical(observation['native_scope']),
        observation['frame_manifest_sha256'], observation['caller_manifest_sha256'])
    expected_reservation = (generation, observation['reservation_request_sha256'],
                            canonical(observation['actual_reservation_params']))
    expected_effect = (generation, observation['claim_request_sha256'],
        observation['reservation_request_sha256'], canonical(observation['claim_effect']),
        canonical(observation['reservation_effect']))
    if (tuple(claims[0]) != expected_claim or tuple(reservations[0]) != expected_reservation
            or tuple(effects[0]) != expected_effect):
        raise ValueError('initial native owner journal differs from its receipt')
    # Actual positions and reservations naturally change AFTER the initial
    # write. Observe that current subject separately, never rewrite history.
    target = observation['claim_effect']; reservation = observation['reservation_effect']
    current = sql('''SELECT bot_name,symbol,
        CASE WHEN length(position_type)<=32 THEN position_type END,
        CASE WHEN length(state)<=64 THEN state END,
        CASE WHEN length(extra_json)<=65536 THEN extra_json END
        FROM main.bot_open_positions WHERE bot_name=? AND symbol=? LIMIT 2''',
        (target['bot_name'], target['symbol'])).fetchmany(2)
    same_entry = False
    current_state = None
    if len(current) == 1:
        row = current[0]; current_state = row[3]
        from core.database import _strict_claim_extra_object
        extra = _strict_claim_extra_object(row[4])
        same_entry = (row[0] == target['bot_name'] and row[1] == target['symbol']
            and row[2] == target['position_type'] and type(extra) is dict
            and extra.get('entry_id') == observation['native_scope']['entry_id']
            and type(row[3]) is str and row[3] not in ('CLOSED', 'FLAT'))
    current_reservation = sql('''SELECT CASE WHEN length(intent_id)<=64 THEN intent_id END,
        CASE WHEN length(status)<=64 THEN status END FROM main.portfolio_reservations
        WHERE reservation_id=? LIMIT 2''', (reservation['reservation_id'],)).fetchmany(2)
    return dict(generation_id=generation, request_frame_id=frame,
        initial_effect_matches_journal=True, current_claim_matches_entry=same_entry,
        current_claim_state=current_state,
        current_reservation_status=current_reservation[0][1] if len(current_reservation) == 1 else None,
        current_reservation_matches_entry=(len(current_reservation) == 1
            and current_reservation[0][0] == observation['native_scope']['entry_id']))


def read_native_owner_write_receipt(connection, record_id, *, finance_connection,
        journal_capability, owner_journal_capability, expected_context,
        owner_observation=None, delivery=None, cutoff_ms=None, deadline):
    if (connection is finance_connection or type(expected_context) is not OperationContext
            or not isinstance(finance_connection, sqlite3.Connection)
            or not finance_connection.in_transaction):
        raise ValueError('separate explicit native owner/receipt snapshots and context required')
    if type(record_id) is not str or len(record_id) != 32 or any(c not in '0123456789abcdef' for c in record_id):
        raise ValueError('native owner receipt identity required')
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63):
        raise ValueError('native owner cutoff must be a positive integer')
    from trading.native_finance_journal import inspect_native_finance_journal, _identity
    from trading.native_owner_write_journal import inspect_native_owner_write_journal
    registration = inspect_native_finance_journal(journal_capability, connection=finance_connection).to_native()
    owner_registration = inspect_native_owner_write_journal(owner_journal_capability,
        connection=finance_connection).to_native()['generation_registration']
    keys = ('generation_id', 'registration_ref', 'registry_namespace_sha256', 'database_identity', 'registry_identity')
    for key in keys:
        _same(registration[key], owner_registration[key])
    rows = _snapshot(connection, deadline, lambda sql: _receipt_rows(sql, record_id))
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('native owner receipt is ambiguous')
    raw, fingerprint, size, declared_size, witness_raw, witness_sha, witness_id = rows[0]
    if raw is None or size != declared_size or len(raw) != size or hashlib.sha256(raw).hexdigest() != fingerprint:
        raise ValueError('native owner receipt fact bytes changed or exceed their budget')
    record = _validate_record(raw)
    if record['kind'] not in ('native_owner_write_receipt_v1', 'native_owner_write_receipt_v2') or record['record_id'] != record_id:
        raise ValueError('native owner reader requires its exact schema3 kind')
    for key in ('operation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256',
                'scope', 'generation', 'producer_id'):
        _same(record[key], dict(expected_context.scope) if key == 'scope' else getattr(expected_context, key))
    if expected_context.binding_evidence is not None:
        raise ValueError('legacy invocation evidence cannot substitute for an owner WRITE binding')
    observation = record['observation']
    for key in keys:
        _same(observation['generation_registration'][key], registration[key])
    current = _snapshot(finance_connection, deadline, lambda sql: _owner_effects(sql, record))
    if witness_id is not None and witness_raw is None:
        raise ValueError('native owner witness exceeds its budget')
    witness = None if witness_raw is None else _validate_witness(witness_raw, witness_sha, record_id, fingerprint)
    original_observed = False
    if owner_observation is not None:
        from trading.native_owner_write_journal import inspect_native_owner_write_observation
        _same(inspect_native_owner_write_observation(owner_observation).to_native(), observation)
        original_observed = True
    delivery_verified = False; persistence = None
    if delivery is not None:
        from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
        proof = inspect_native_finance_receipt_delivery(delivery).to_native()
        _same(proof['source_record'], record); _same(proof['record_id'], record_id)
        _same(proof['record_sha256'], fingerprint)
        _same(proof['witness'], witness); _same(proof['witness_sha256'], witness_sha)
        persistence = _persistence(proof)
        def location(sql):
            paths = [row[2] for row in sql('PRAGMA database_list').fetchmany(8) if row[1] == 'main']
            if len(paths) != 1 or not paths[0]:
                raise ValueError('file-backed native owner receipt snapshot required')
            return paths[0]
        path = _snapshot(connection, deadline, location)
        _same(_identity(path, directory=False), proof['receipt_file_identity'])
        delivery_verified = True
    first = (original_observed and delivery_verified and witness is not None
        and witness['witness_kind'] == 'fact_commit_ack'
        and persistence['first_fact_commit_verified'] and persistence['first_witness_commit_verified'])
    available = None
    if first:
        ack = observation['commit_ack_observation']
        bounds = [_clock_upper(ack['capture_after'], ack['monotonic_sampled_ns'])]
        bounds.extend(_span_upper(persistence[key]) for key in
            ('fact_commit_observation', 'witness_commit_observation', 'readback_observation'))
        if all(bound is not None for bound in bounds):
            available = max(bounds)
    if time.monotonic() >= deadline:
        raise TimeoutError('native owner read deadline elapsed')
    return dict(record=record, witness=witness, state='PENDING' if witness is None else 'RECORDED',
        current_owner_subject=current, database_generation_verified=True,
        original_owner_write_observed=original_observed, receipt_delivery_verified=delivery_verified,
        original_first_ack_verified=first, original_owner_write_verified=first,
        available_by_ms=available,
        available_at_cutoff=available is not None and (cutoff_ms is None or available <= cutoff_ms),
        source_authority_verified=False, account_truth_verified=False, entry_fill_verified=False,
        cash_label_qualified=False, serving_authorized=False, full_goal_complete=False)
