"""Resolve one real retained cash WAL on the existing reconcile worker.

No network or new executor. Economic SQL confirmation and qualified research
availability are separate. Every state transition uses the actual generation
and carrier revision; a later physical fill never loses its retained WAL.
"""
from copy import deepcopy


def _require_worker_context(host, scope):
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.futures_reduce_fill_ledger import runtime_scope

    _worker_wrapper(host)
    if runtime_scope(host) != scope:
        raise ValueError('cash worker runtime scope changed after snapshot')


def _actual_cash_snapshot(host, symbol):
    from bot_utils.trade_state import TradeState, _CLAIM_EXTRA_FIELDS
    from core.database import read_futrend_cash_source_snapshot_db
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.futures_physical_close_pending import FIELD
    from trading.futures_reduce_fill_ledger import runtime_scope

    _worker_wrapper(host)
    if type(host.state) is not TradeState:
        raise ValueError('actual original trade state required')
    if symbol in getattr(host, '_close_fragment_recovery_blocked', set()):
        raise ValueError('undurable physical execution recovery remains active')
    row = host.state.get(symbol)
    if type(row) is not dict or FIELD not in row:
        raise ValueError('physical generation is no longer retained')
    if any(row.get(key) is not None and row.get(key) is not False for key in
            ('claim_registry_pending', 'claim_conflict', 'claim_release_pending')):
        raise ValueError('claim mirror or ownership is not ready')
    scope = runtime_scope(host)
    extra = {key: deepcopy(row[key]) for key in _CLAIM_EXTRA_FIELDS if key in row}
    batch = row[FIELD].get('batch')
    fence = row.get('futrend_cash_abort_fence_v1')
    native_publication = (type(batch) is dict and type(batch.get('schema')) is int and batch['schema'] == 2)
    native_fence = (batch is None and type(fence) is dict and type(fence.get('schema')) is int and fence['schema'] == 2)
    if native_publication or native_fence:
        from trading.native_training_qualification import _origin
        from core.futrend_publication_recovery_snapshot_v2 import read_publication_recovery_snapshot_db
        reader, proof = _origin('core.futrend_publication_recovery_snapshot_v2', 'read_publication_recovery_snapshot_db')
        if reader is not read_publication_recovery_snapshot_db or not proof.matches(reader):
            raise ValueError('actual publication recovery snapshot owner differs')
        code, namespace = reader.__code__, reader.__globals__
        snapshot = reader(host=host, runtime_scope=scope, symbol=symbol,
            expected_row=row, expected_claim_extra=extra)
        if reader.__code__ is not code or reader.__globals__ is not namespace or not proof.matches(reader):
            raise ValueError('actual publication recovery snapshot owner changed')
    else:
        snapshot = read_futrend_cash_source_snapshot_db(runtime_scope=scope, symbol=symbol,
            expected_row=row, expected_claim_extra=extra)
    return row, extra, scope, snapshot


def _held_wal_arguments(row, extra, scope, snapshot, symbol):
    from trading.futrend_cash_batch_plan import digest

    carrier = snapshot['carrier']
    batch = carrier['batch']
    if batch is None or batch['commit_ready'] is None:
        raise ValueError('no retained prepared cash WAL')
    return dict(runtime_scope=scope, symbol=symbol, expected_row=row,
        expected_claim_extra=extra, expected_claim_sha256=snapshot['claim_sha256'],
        expected_carrier_sha256=snapshot['carrier_sha256'],
        expected_bookings_sha256=snapshot['bookings_sha256'],
        expected_events_sha256=snapshot['events_sha256'],
        expected_wal_sha256=digest(batch['commit_ready']))


def _reset_fenced_wal(host, symbol, row, scope, carrier, fence):
    # The special state method independently reads this exact real SQL fence;
    # a serialized reference alone never grants permission to discard a WAL.
    _require_worker_context(host, scope)
    native_reset_prepared=None;native_reset_primary=None
    if type(fence) is dict and fence.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import prepare_native_fence_state_read,close_native_fence_state_read
        native_reset_prepared=prepare_native_fence_state_read(host,symbol,row,scope,carrier,fence)
    try:
        reset = host.state.discard_futrend_cash_commit(symbol, expected_row=row,
            expected_carrier_revision=carrier['revision'], abort_fence_record_key=fence,
            runtime_scope=scope)
    except BaseException as error:
        native_reset_primary=error
        raise
    finally:
        if native_reset_prepared is not None:
            try:close_native_fence_state_read(native_reset_prepared)
            except BaseException as cleanup:
                if native_reset_primary is None:raise
                try:BaseException.add_note(native_reset_primary,'Native fence PRE cleanup failure: '+type(cleanup).__name__)
                except BaseException:pass
    if reset is not True:
        return dict(status='fenced_reset_mirror_pending')
    reset_row, _, _, reset_snapshot = _actual_cash_snapshot(host, symbol)
    if (reset_row.get('futrend_cash_abort_fence_v1') != fence
            or reset_snapshot['carrier']['batch'] is not None):
        return dict(status='fenced_reset_state_changed_retry')
    return dict(status='fenced_reset_mirror_confirmed')


def resolve_futrend_held_cash_commit(host, symbol):
    """Advance at most one genuine SQL/WAL record, or retain it for a retry.

    Only the actual reader's typed absence permits a new write or fenced reset.
    Source/claim/prefix/conflict failures never become absence. SQL COMMIT is
    followed by an actual fresh retained-record read, then revision CAS. The
    resulting state mirror is independently checked before declaring it ready.
    """
    from core.database import (CashRecordAbsent, CashRecordFenced, CashWriteSlotStale,
        commit_futrend_cash_record_db,
        read_futrend_committed_cash_record_db, insert_futrend_cash_abort_fence_db)
    from trading.futures_physical_close_pending import (FIELD, mark_booked,
        acknowledge_cash_adjustment)
    from trading.futrend_cash_batch_plan import digest, physical_set_sha256
    try:
        row, extra, scope, snapshot = _actual_cash_snapshot(host, symbol)
        carrier = snapshot['carrier']
        batch = carrier['batch']
        if batch is None or batch['commit_ready'] is None:
            return dict(status='no_held_wal')
        ready = batch['commit_ready']
        wal_digest = digest(ready)
        arguments = _held_wal_arguments(row, extra, scope, snapshot, symbol)
        try:
            confirmed = read_futrend_committed_cash_record_db(**arguments)
        except CashRecordFenced as fenced:
            # Crash after fence COMMIT but before state reset: recover the
            # actual retained fence instead of treating it as writable absence.
            return _reset_fenced_wal(host, symbol, row, scope, carrier,
                fenced.abort_fence_record_key)
        except CashRecordAbsent:
            _require_worker_context(host, scope)
            if (batch['physical_revision'] != carrier['physical_revision']
                    or batch['physical_set_sha256'] != physical_set_sha256(carrier)):
                # The same actual SQL writer lock fences old late writers and
                # rechecks absence. A competing commit causes a later read.
                fence = insert_futrend_cash_abort_fence_db(**arguments)
                return _reset_fenced_wal(host, symbol, row, scope, carrier, fence)
            try:
                commit_futrend_cash_record_db(**arguments)
            except CashWriteSlotStale:
                # A real intent/zero-clear revision can invalidate the selected
                # cash slot without changing any physical fill. Fence under
                # the actual SQL lock before releasing this uncommitted WAL.
                _require_worker_context(host, scope)
                fence = insert_futrend_cash_abort_fence_db(**arguments)
                return _reset_fenced_wal(host, symbol, row, scope, carrier, fence)
            # Never manufacture a key/ACK from the write request or a boolean.
            # Physical activity or the actual prefixes may have advanced.
            row, extra, scope, snapshot = _actual_cash_snapshot(host, symbol)
            carrier = snapshot['carrier']
            batch = carrier['batch']
            if batch is None or batch['commit_ready'] is None or digest(batch['commit_ready']) != wal_digest:
                return dict(status='committed_state_changed_retry')
            ready = batch['commit_ready']
            confirmed = read_futrend_committed_cash_record_db(
                **_held_wal_arguments(row, extra, scope, snapshot, symbol))
        if confirmed['status'] != 'retained_record_confirmed' or confirmed['wal_sha256'] != wal_digest:
            raise ValueError('actual retained record does not confirm held WAL')
        _require_worker_context(host, scope)
        context = dict(expected_revision=carrier['revision'], bot_name=host.BOT_NAME,
            mode_is_sim=host.simulation, symbol=symbol, runtime_scope=scope)
        if ready['kind'] == 'trade':
            patch = mark_booked(row, consumer_id=ready['consumer_id'],
                trade_key=confirmed['trade_key'], batch_sha256=batch['batch_sha256'], **context)
        else:
            patch = acknowledge_cash_adjustment(row, event_key=confirmed['event_key'],
                payload_sha256=ready['payload_sha256'], **context)
        changed = host.state.update_many(symbol, patch, expected_row=row,
            expected_carrier_revision=carrier['revision'])
        if changed is not True:
            return dict(status='confirmed_record_state_cas_pending')
        # TradeState's state success alone never certifies the SQL claim mirror.
        _, _, _, mirrored = _actual_cash_snapshot(host, symbol)
        if mirrored['carrier'] != patch[FIELD]:
            return dict(status='booked_state_mirror_changed_retry')
        return dict(status='economic_record_booked',
            receipt_status=confirmed['receipt_status'])
    except Exception as error:
        # No unbounded exception text, credentials, raw state or SQL is emitted.
        return dict(status='pending', error_type=type(error).__name__)
