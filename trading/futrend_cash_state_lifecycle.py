"""Serialized original State cash transitions and exact retained-WAL recovery.

There is no caller recovery flag. A new intent needs the actual active SQL
plan2; restoring an old intent needs that exact already durable SQL claim or
the actual original bounded JSON loader on the original registry-mirror stack.
"""
from copy import deepcopy
import inspect

FIELD = 'futures_physical_close_pending_v1'
RESTORE_FIELD = 'futrend_cash_claim_restore_v1'
METRIC_COLUMNS = ('rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct', 'btc_trend', 'fear_greed')


class _OccupiedSlot(Exception):
    pass


def ready(row):
    carrier = row.get(FIELD) if type(row) is dict else None
    batch = carrier.get('batch') if type(carrier) is dict else None
    return batch.get('commit_ready') if type(batch) is dict else None


def is_new_ready(previous, candidate):
    return ready(previous) is None and ready(candidate) is not None


def _codec():
    from trading.futrend_cash_batch_plan import canonical
    return canonical


def _frame(module, name):
    from trading.native_training_qualification import _origin
    function, binding = _origin(module, name)
    frame = inspect.currentframe().f_back
    while frame is not None:
        if (frame.f_code is function.__code__ and frame.f_globals is function.__globals__
                and binding.matches(function)):
            return frame
        frame = frame.f_back
    raise ValueError('actual original cash State frame is missing')


def _owned(state, symbol):
    from bot_utils.trade_state import TradeState
    if (type(state) is not TradeState or state._bot_name != 'FUTREND'
            or state._is_futures is not True or state._carrier_context_bot_name != 'FUTREND'
            or state._carrier_context_mode_is_sim is not False
            or not state._registry_lock._is_owned()
            or symbol not in state._fenced_cash_reset_inflight):
        raise ValueError('actual serialized FUTREND cash State owner is missing')


def require_state_supersede_frame(symbol, expected_row, plan, runtime_scope):
    frame = _frame('bot_utils.trade_state', 'TradeState.supersede_futrend_cash_orphan')
    local = frame.f_locals
    state = local.get('self')
    _owned(state, symbol)
    canonical = _codec()
    if (local.get('sym') != symbol or canonical(local.get('expected_row')) != canonical(expected_row)
            or canonical(local.get('plan')) != canonical(plan)
            or canonical(state._carrier_runtime_scope) != canonical(runtime_scope)):
        raise ValueError('actual State orphan arguments differ')
    from trading.native_training_qualification import _origin
    loader, binding = _origin('core.logger', '_read_logger_state_json')
    saved = loader(state._db_file)
    row = saved.get(symbol) if type(saved) is dict else None
    if (not binding.matches(loader) or type(row) is not dict
            or canonical(row.get(FIELD)) != canonical(expected_row.get(FIELD))
            or row[FIELD]['batch'] is not None or ready(row) is not None):
        raise ValueError('actual persisted original State is not the unadopted orphan preimage')


def _require_entry(state, sym, expected_row, scope):
    frame = _frame('trading.futrend_cash_maintenance', '_advance_futrend_cash_entry')
    host = frame.f_locals.get('host')
    if (getattr(host, 'state', None) is not state or frame.f_locals.get('symbol') != sym
            or _codec()(frame.f_locals.get('row')) != _codec()(expected_row)):
        raise ValueError('cash preparation/supersede lacks its actual original worker entry')
    from trading.futrend_cash_commit_recovery import _require_worker_context
    _require_worker_context(host, scope)


def require_persisted_wal_mirror(candidate, *, symbol, runtime_scope):
    """Prove old JSON-before-claim recovery without trusting Constructor.initial."""
    frame = _frame('bot_utils.trade_state', 'TradeState._registry_upsert')
    state = frame.f_locals.get('self')
    from bot_utils.trade_state import TradeState
    from trading.native_training_qualification import _origin
    canonical = _codec()
    if (type(state) is not TradeState or not state._registry_lock._is_owned()
            or frame.f_locals.get('sym') != symbol
            or canonical(state._carrier_runtime_scope) != canonical(runtime_scope)
            or canonical(frame.f_locals.get('normalized', {}).get(FIELD)) != canonical(candidate.get(FIELD))):
        raise ValueError('retained JSON WAL lacks its original registry mirror frame')
    # This is the exact bounded, strict reader used by core.logger.load_j.
    # It neither renames nor repairs corrupt files and has no default payload.
    loader, binding = _origin('core.logger', '_read_logger_state_json')
    payload = loader(state._db_file)
    if not binding.matches(loader) or type(payload) is not dict:
        raise ValueError('original state loader changed or returned no bounded object')
    saved = payload.get(symbol)
    if (type(saved) is not dict or ready(saved) is None
            or canonical(saved.get(FIELD)) != canonical(candidate.get(FIELD))
            or saved.get('entry_id') != candidate.get('entry_id')
            or canonical(saved.get('entry_position_identity_v1')) != canonical(candidate.get('entry_position_identity_v1'))):
        raise ValueError('held WAL is not the exact actual persisted JSON generation')
    for key in ('buy_time', 'amount', 'invested_usdt', 'leverage', 'position_type'):
        if saved.get(key) != candidate.get(key):
            raise ValueError('persisted original WAL scalar differs from SQL mirror')
    saved_buy = saved.get('buy_price') if saved.get('buy_price') is not None else saved.get('buy')
    new_buy = candidate.get('buy_price') if candidate.get('buy_price') is not None else candidate.get('buy')
    if saved_buy != new_buy:
        raise ValueError('persisted original WAL entry price differs')


def validate_restore_marker(value, *, row, symbol, runtime_scope):
    from trading.futrend_cash_batch_plan import digest, hash_text
    keys = {'schema', 'scope_sha256', 'entry_id', 'symbol', 'claim_sha256', 'row_sha256'}
    if type(value) is not dict or type(value.get('schema')) is not int:
        raise ValueError('closed retained-claim restore marker differs')
    if value['schema'] == 1:
        kind = 'held_cash_wal'
    elif value['schema'] == 2:
        keys.add('restore_kind')
        kind = value.get('restore_kind')
    else:
        raise ValueError('unsupported retained-claim restore marker')
    if (set(value) != keys or value['symbol'] != symbol
            or value['entry_id'] != row.get('entry_id')
            or value['scope_sha256'] != digest(runtime_scope)):
        raise ValueError('closed retained-claim restore marker differs')
    if kind == 'held_cash_wal':
        if ready(row) is None:
            raise ValueError('retained WAL marker has no actual held WAL')
    elif kind == 'economic_no_carrier':
        if any(key in row for key in (FIELD, 'futrend_cash_abort_fence_v1',
                'futrend_exit_reporting_v1', 'futrend_zero_terminal_checkpoint_v1',
                'futrend_cash_retired_batch_v1', 'futrend_open_funding_checkpoint_v1')):
            raise ValueError('non-WAL marker cannot borrow a physical/checkpoint subject')
    else:
        raise ValueError('unsupported owned claim restoration case')
    for key in ('scope_sha256', 'claim_sha256', 'row_sha256'):
        hash_text(value[key])
    return value


def _saved_restore_row(state, symbol, candidate):
    from trading.native_training_qualification import _origin
    canonical = _codec()
    loader, binding = _origin('core.logger', '_read_logger_state_json')
    payload = loader(state._db_file)
    saved = payload.get(symbol) if type(payload) is dict else None
    retry_fields = {'claim_registry_pending', 'claim_registry_pending_reason'}
    if (not binding.matches(loader) or type(saved) is not dict
            or canonical({k:v for k,v in saved.items() if k not in retry_fields})
            != canonical({k:v for k,v in candidate.items() if k not in retry_fields})):
        raise ValueError('owned restore postimage is not the exact actual original JSON row')
    validate_restore_marker(saved.get(RESTORE_FIELD), row=saved, symbol=symbol,
        runtime_scope=state._carrier_runtime_scope)
    return saved


def require_owned_retry_source(candidate, *, symbol, runtime_scope):
    """Only the original registry retry plus its actual bounded JSON row."""
    frame = _frame('bot_utils.trade_state', 'TradeState._registry_upsert_current')
    state = frame.f_locals.get('self')
    _context(state, runtime_scope)
    if (not state._registry_lock._is_owned() or frame.f_locals.get('sym') != symbol
            or frame.f_locals.get('data') is not candidate):
        raise ValueError('owned restore retry borrowed another State/row')
    actor = _frame('trading.futrend_cash_state_lifecycle', 'restore')
    if (actor.f_locals.get('state') is not state or actor.f_locals.get('sym') != symbol
            or actor.f_locals.get('incoming') is not candidate):
        raise ValueError('owned restore retry lacks its actual single controller')
    _saved_restore_row(state, symbol, candidate)


def _require_owned_reconcile(state, symbol, expected_claim, scope):
    from trading.native_training_qualification import _origin
    from trading.futures_reduce_fill_ledger import runtime_scope
    frame = _frame('core.futures_bot_reconcile', '_restore_futrend_owned_claim')
    host = frame.f_locals.get('bot')
    root = _frame('core.futures_bot_reconcile', 'FuturesReconcileMixin._startup_reconciliation')
    selector = _frame('core.futures_bot_reconcile', '_restore_futures_basis_claims')
    local = root.f_locals
    if (frame.f_back is not selector or selector.f_back is not root
            or selector.f_locals.get('bot') is not host
            or selector.f_locals.get('claim_rows') is not local.get('own_claim_rows')
            or selector.f_locals.get('exchange_open') is not local.get('exchange_open')
            or frame.f_locals.get('claim') not in selector.f_locals.get('records', ())
            or getattr(host, 'state', None) is not state or local.get('self') is not host
            or frame.f_locals.get('sym') != symbol
            or _codec()(frame.f_locals.get('current_claim')) != _codec()(expected_claim)
            or local.get('exchange_snapshot_complete') is not True
            or local.get('claim_registry_verified') is not True
            or local.get('exchange_open', {}).get(symbol) is not frame.f_locals.get('position')
            or symbol in local.get('ambiguous_exchange_bases', ())
            or symbol in local.get('foreign_claimed_bases', ())
            or _codec()(runtime_scope(host)) != _codec()(scope)):
        raise ValueError('owned restore lacks the actual reconciler/claim/native subject')
    checker, binding = _origin('core.futures_bot_reconcile', '_futrend_owned_native_claim_matches')
    if (checker(host, symbol, expected_claim, frame.f_locals.get('position')) is not True
            or not binding.matches(checker)):
        raise ValueError('owned restore native/claim basis changed')


def retained_restore_preimage(candidate, *, symbol, runtime_scope):
    """Actual original registry/loader DATA, retained across retry and restart."""
    from bot_utils.trade_state import TradeState
    function = TradeState._registry_upsert
    cursor = inspect.currentframe().f_back
    observed = None
    while cursor is not None:
        if (type(cursor.f_locals.get('self')) is TradeState
                and (cursor.f_code is function.__code__ or cursor.f_code.co_name == '_registry_upsert')):
            observed = cursor
            break
        cursor = cursor.f_back
    if observed is None:
        return None
    normalized = observed.f_locals.get('normalized')
    if type(normalized) is not dict or RESTORE_FIELD not in normalized:
        return None
    frame = _frame('bot_utils.trade_state', 'TradeState._registry_upsert')
    if frame is not observed:
        raise ValueError('another registry frame was borrowed for restore')
    normalized = frame.f_locals.get('normalized')
    if type(normalized) is not dict or RESTORE_FIELD not in normalized:
        return None
    state = frame.f_locals.get('self')
    scope = state._carrier_runtime_scope
    _context(state, scope)
    canonical = _codec()
    if (not state._registry_lock._is_owned() or frame.f_locals.get('sym') != symbol
            or runtime_scope is not None and canonical(scope) != canonical(runtime_scope)
            or canonical(normalized.get(FIELD)) != canonical(candidate.get(FIELD))):
        raise ValueError('owned restore owner/target changed')
    marker = validate_restore_marker(normalized[RESTORE_FIELD], row=normalized,
        symbol=symbol, runtime_scope=scope)
    _saved_restore_row(state, symbol, normalized)
    return dict(deepcopy(marker), _actual_runtime_scope=deepcopy(scope))


def _context(state, scope):
    from bot_utils.trade_state import TradeState
    if (type(state) is not TradeState or state._is_futures is not True
            or state._bot_name != 'FUTREND' or state._carrier_context_bot_name != 'FUTREND'
            or state._carrier_context_mode_is_sim is not False
            or _codec()(scope) != _codec()(state._carrier_runtime_scope)):
        raise ValueError('actual FUTREND LIVE State context required')


def _reserve_locked(state, sym, expected_row, *, absent_allowed=False, only_if_absent=False):
    """Caller holds registry lock; only this short section holds State lock."""
    from bot_utils.trade_state import _same_position_generation
    canonical = _codec()
    with state._lock:
        current = state._trades.get(sym)
        if only_if_absent and current is not None:
            raise _OccupiedSlot('actual State slot already occupied')
        if (sym in state._fenced_cash_reset_inflight or state._registry_order_inflight.get(sym, 0)
                or sym in state._registry_conflict_deferred):
            raise ValueError('cash State slot already reserved or conflicted')
        if current is None:
            if not absent_allowed or expected_row is not None:
                raise ValueError('actual State generation is absent')
        elif (expected_row is None or 'futrend_open_funding_checkpoint_v1' in current
                or not _same_position_generation(current, expected_row)
                or canonical(current) != canonical(expected_row)
                or any(current.get(key) for key in ('claim_conflict', 'claim_release_pending'))
                or current.get('claim_registry_pending') and RESTORE_FIELD not in current):
            raise ValueError('actual State preimage changed or is unready')
        state._fenced_cash_reset_inflight.add(sym)
        return deepcopy(current)


def _require_owned_restore_publish(state, sym, before, candidate, restored):
    """A passed DATA dict grants nothing: prove the actual direct actor frame."""
    actor = _frame('trading.futrend_cash_state_lifecycle', 'restore')
    publisher = _frame('trading.futrend_cash_state_lifecycle', '_publish_reserved')
    _owned(state, sym)
    _context(state, state._carrier_runtime_scope)
    local = actor.f_locals
    if (publisher.f_back is not actor or type(restored) is not dict
            or local.get('state') is not state or local.get('sym') != sym
            or local.get('before') is not before or local.get('actual') is not candidate
            or local.get('restored') is not restored
            or publisher.f_locals.get('actual_restore') is not restored
            or publisher.f_locals.get('state') is not state
            or publisher.f_locals.get('before') is not before
            or publisher.f_locals.get('candidate') is not candidate):
        raise ValueError('owned restore publish borrowed DATA outside its actual serialized actor')


def _publish_reserved(state, sym, before, candidate, *, actual_restore=None):
    """Persist outside StateLock, then use the original real claim writer."""
    from bot_utils.trade_state import _normalize_position_row
    canonical = _codec()
    if actual_restore is not None or RESTORE_FIELD in candidate:
        _require_owned_restore_publish(state, sym, before, candidate, actual_restore)
    if type(actual_restore) is dict and actual_restore.get('restore_kind') == 'economic_no_carrier':
        from bot_utils.trade_state import _normalize_futrend_owned_restore_row
        normalized, reason = _normalize_futrend_owned_restore_row(candidate, previous=before,
            actual_claim=actual_restore['row'], runtime_scope=state._carrier_runtime_scope, symbol=sym)
    else:
        normalized, reason = _normalize_position_row(candidate, is_futures=True,
            carrier_context_bot_name=state._carrier_context_bot_name,
            carrier_context_mode_is_sim=state._carrier_context_mode_is_sim,
            carrier_runtime_scope=state._carrier_runtime_scope, symbol=sym, previous=before)
    if normalized is None:
        raise ValueError('prepared/restored State row does not satisfy original grammar')
    with state._lock:
        if canonical(state._trades.get(sym)) != canonical(before):
            raise ValueError('reserved State preimage changed before persistence')
        state._trades[sym] = normalized
        mutation = normalized
        pending_generation = state._registry_retry_generation.get(sym, 0)
        rev, snapshot = state._snapshot_locked()
    if state._persist_snapshot(rev, snapshot) not in ('persisted', 'stale'):
        state._mark_registry_pending(sym, 'cash_prepare_snapshot_failed', expected_row=mutation)
        return False
    with state._lock:
        if state._trades.get(sym) is not mutation:
            return False
        data = deepcopy(mutation)
    mirrored = state._registry_upsert(sym, data)
    if mirrored is not True:
        state._mark_registry_pending(sym, 'cash_prepare_claim_pending', expected_row=mutation)
        return False
    cleared = None
    with state._lock:
        if state._trades.get(sym) is not mutation:
            return False
        cleared = state._clear_registry_success_locked(sym, mutation, pending_generation)
    if cleared is not None and state._persist_snapshot(*cleared) == 'failed':
        return False
    if RESTORE_FIELD in mutation:
        with state._lock:
            if state._trades.get(sym) is not mutation:
                return False
            mutation.pop(RESTORE_FIELD)
            clear_rev, clear_snapshot = state._snapshot_locked()
        if state._persist_snapshot(clear_rev, clear_snapshot) not in ('persisted', 'stale'):
            return False
    return True


def prepare(state, sym, *, expected_row, expected_carrier_revision,
        batch_descriptor, commit_ready, runtime_scope):
    """Actual new preparation: SQL admission precedes all JSON mutation."""
    from trading.futures_physical_close_pending import prepare_cash_commit
    from core.futrend_cash_orphan_sql import read_futrend_new_cash_preparation_db
    try:
        _context(state, runtime_scope)
        _require_entry(state, sym, expected_row, runtime_scope)
    except Exception:
        return False
    with state._registry_lock:
        reserved = False
        try:
            before = _reserve_locked(state, sym, expected_row)
            reserved = True
            patch = prepare_cash_commit(before, expected_revision=expected_carrier_revision,
                batch_descriptor=batch_descriptor, commit_ready=commit_ready, bot_name='FUTREND',
                mode_is_sim=False, symbol=sym, runtime_scope=runtime_scope)
            candidate = deepcopy(before)
            candidate.update(patch)
            # StateLock is released. This is a real bounded SQL read, no writer.
            actual = read_futrend_new_cash_preparation_db(before, candidate,
                runtime_scope=runtime_scope, symbol=sym)
            if _codec()(actual) != _codec()(batch_descriptor):
                raise ValueError('actual selected descriptor changed before State preparation')
            return _publish_reserved(state, sym, before, candidate)
        except Exception:
            return False
        finally:
            if reserved:
                with state._lock:
                    state._fenced_cash_reset_inflight.discard(sym)


def _merge_retained_claim(before, restored):
    """Copy exact claim/WAL facts while retaining the real local State context."""
    from bot_utils.trade_state import _CLAIM_FIELDS, _CLAIM_EXTRA_FIELDS
    actual = restored['row']
    if before is None:
        merged = deepcopy(actual)
    else:
        merged = deepcopy(before)
        fields = (_CLAIM_FIELDS | _CLAIM_EXTRA_FIELDS) - {'highest', 'last_price'}
        for key in fields:
            if key in actual:
                merged[key] = deepcopy(actual[key])
            else:
                merged.pop(key, None)
    for key in METRIC_COLUMNS:
        if before is not None and key in before:
            merged[key] = deepcopy(before[key])
        else:
            # Actual SQL columns, including genuine NULL; no fabricated metric.
            merged[key] = deepcopy(restored['claim'][key])
    return merged


def restore(state, sym, incoming=None, *, if_absent=False, expected_claim=None, runtime_scope=None):
    """One SQL-derived owned-claim actor, also used by genuine retained-WAL retry."""
    from core.futrend_cash_orphan_sql import read_futrend_owned_claim_restore_db
    scope = state._carrier_runtime_scope
    try:
        _context(state, scope)
        if runtime_scope is not None and _codec()(scope) != _codec()(runtime_scope):
            raise ValueError('owned restore caller scope differs from actual State')
        if expected_claim is not None:
            _require_owned_reconcile(state, sym, expected_claim, scope)
    except Exception:
        return False
    def native_ready_subject(value):
        carrier=value.get(FIELD) if type(value) is dict else None
        batch=carrier.get('batch') if type(carrier) is dict else None
        ready=batch.get('commit_ready') if type(batch) is dict else None
        return (type(batch) is dict and type(batch.get('schema')) is int and batch['schema']==2
            and type(ready) is dict and type(ready.get('schema')) is int and ready['schema']==2)
    native_restore_required=native_ready_subject(incoming)
    if type(expected_claim) is dict:
        expected_extra=expected_claim.get('extra_json')
        if type(expected_extra) is str and len(expected_extra)<=65536:
            try:
                if len(expected_extra.encode('utf8'))<=131072:
                    from core.database import _strict_claim_extra_object
                    expected_extra=_strict_claim_extra_object(expected_extra)
            except Exception:
                # The unchanged original reader still rejects malformed DATA;
                # this selector supplies no native proof or economic fallback.
                expected_extra=None
        native_restore_required=native_restore_required or native_ready_subject(expected_extra)
    native_restore_prepared=None
    native_restore_close=native_restore_close_proof=native_restore_close_identity=None
    native_restore_publisher=native_restore_publisher_proof=native_restore_publisher_identity=None
    native_restore_primary=None
    try:
        if native_restore_required:
            try:
                from core.futrend_cash_publication_sql_v1 import prepare_native_owned_claim_restore,close_native_owned_claim_restore
                from trading.native_training_qualification import _origin
                native_prepare,native_prepare_proof=_origin('core.futrend_cash_publication_sql_v1','prepare_native_owned_claim_restore')
                native_close,native_close_proof=_origin('core.futrend_cash_publication_sql_v1','close_native_owned_claim_restore')
                native_publisher,native_publisher_proof=_origin('trading.futrend_cash_state_lifecycle','_publish_reserved')
                if (native_prepare is not prepare_native_owned_claim_restore or not native_prepare_proof.matches(native_prepare)
                        or native_close is not close_native_owned_claim_restore or not native_close_proof.matches(native_close)
                        or native_publisher is not _publish_reserved or not native_publisher_proof.matches(native_publisher)
                        or native_close.__defaults__ is not None or native_close.__kwdefaults__ is not None
                        or native_close.__closure__ is not None):
                    raise ValueError('actual native owned-restore PRE/close owners differ')
                native_restore_close,native_restore_close_proof=native_close,native_close_proof
                native_restore_close_identity=(native_close.__code__,native_close.__globals__)
                native_restore_publisher,native_restore_publisher_proof=native_publisher,native_publisher_proof
                native_restore_publisher_identity=(native_publisher.__code__,native_publisher.__globals__)
                native_restore_prepared=native_prepare(state,sym,incoming,expected_claim,scope)
                if native_restore_prepared is None or not native_prepare_proof.matches(native_prepare):
                    raise ValueError('actual native owned-restore PRE remains unconfirmed')
            except Exception:
                return False
        with state._registry_lock:
            reserved = False
            try:
                with state._lock:
                    expected = deepcopy(state._trades.get(sym))
                before = _reserve_locked(state, sym, expected, absent_allowed=True, only_if_absent=if_absent)
                reserved = True
                restored = read_futrend_owned_claim_restore_db(incoming, expected_claim=expected_claim,
                    runtime_scope=scope, symbol=sym)
                actual = _merge_retained_claim(before, restored)
                from trading.futrend_economic_restore_data import FLAG
                if (restored['economic_restore']['requires_unverified']
                        or type(before) is dict and before.get(FLAG) is True):
                    actual[FLAG] = True
                from trading.futrend_cash_batch_plan import digest
                actual[RESTORE_FIELD] = dict(schema=2, restore_kind=restored['restore_kind'],
                    scope_sha256=digest(scope), entry_id=actual['entry_id'], symbol=sym,
                    claim_sha256=restored['claim_sha256'], row_sha256=digest(restored['row']))
                if before is not None:
                    from bot_utils.trade_state import _same_position_generation
                    from trading.futures_physical_close_pending import assert_carrier_transition
                    if not _same_position_generation(before, actual):
                        raise ValueError('owned claim cannot replace another local generation')
                    if FIELD in before:
                        assert_carrier_transition(before, actual)
                    elif any(before.get(key) != actual.get(key) for key in
                            ('buy_time', 'amount', 'invested_usdt', 'leverage', 'position_type')):
                        raise ValueError('owned claim cannot overwrite different local position facts')
                return _publish_reserved(state, sym, before, actual, actual_restore=restored)
            except _OccupiedSlot:
                return None
            except Exception:
                return False
            finally:
                if reserved:
                    with state._lock:
                        state._fenced_cash_reset_inflight.discard(sym)
    except BaseException as native_restore_error:
        native_restore_primary=native_restore_error
        raise
    finally:
        if native_restore_prepared is not None:
            try:
                if (native_restore_close.__code__ is not native_restore_close_identity[0]
                        or native_restore_close.__globals__ is not native_restore_close_identity[1]
                        or native_restore_close.__defaults__ is not None or native_restore_close.__kwdefaults__ is not None
                        or native_restore_close.__closure__ is not None):
                    raise ValueError('actual native owned-restore close callable changed')
                native_restore_close(native_restore_prepared)
                if (not native_restore_close_proof.matches(native_restore_close)
                        or not native_restore_publisher_proof.matches(native_restore_publisher)):
                    raise ValueError('actual native owned-restore close source changed')
            except BaseException as native_restore_cleanup:
                if native_restore_primary is not None:
                    try:
                        BaseException.add_note(native_restore_primary,'Native owned-restore cleanup also failed: '+type(native_restore_cleanup).__name__)
                    except BaseException:
                        pass
                elif isinstance(native_restore_cleanup,Exception):
                    return False
                else:
                    raise


def supersede(state, sym, plan, *, old_plan_sha256, expected_row, runtime_scope,
        expected_claim_sha256, expected_carrier_sha256, expected_bookings_sha256, expected_events_sha256):
    from core.futrend_cash_orphan_sql import supersede_futrend_cash_orphan_db
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
    _context(state, runtime_scope)
    _require_entry(state, sym, expected_row, runtime_scope)
    with state._registry_lock:
        reserved = False
        try:
            before = _reserve_locked(state, sym, expected_row)
            reserved = True
            if before[FIELD]['batch'] is not None or any(f['cash_state'] == 'PREPARED' for f in before[FIELD]['fragments']):
                raise ValueError('active/partly adopted legacy batch is not an orphan')
            # No StateLock, no JSON change, no source/network operation here.
            return supersede_futrend_cash_orphan_db(plan, old_plan_sha256=old_plan_sha256,
                runtime_scope=runtime_scope, symbol=sym, expected_row=before,
                expected_claim_extra={k: before[k] for k in _CLAIM_EXTRA_FIELDS if k in before},
                expected_claim_sha256=expected_claim_sha256, expected_carrier_sha256=expected_carrier_sha256,
                expected_bookings_sha256=expected_bookings_sha256, expected_events_sha256=expected_events_sha256)
        finally:
            if reserved:
                with state._lock:
                    state._fenced_cash_reset_inflight.discard(sym)
