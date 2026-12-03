"""State half of OPEN funding refresh; candidate requires the matching State patch.

The checkpoint stores the exact original SQL preimage and deterministic mutation.
It conveys no exchange/source authority. Only the original worker may create it.
"""
import copy
import math

FIELD = 'futrend_open_funding_checkpoint_v1'


def _projection(row):
    from bot_utils.trade_state import _CLAIM_FIELDS, _CLAIM_EXTRA_FIELDS
    keys = (_CLAIM_FIELDS | _CLAIM_EXTRA_FIELDS) - {'highest', 'last_price'}
    return {key: copy.deepcopy(row[key]) for key in keys if key in row}


def validate_checkpoint(value, *, row, runtime_scope):
    from trading.futrend_cash_batch_plan import canonical
    legacy_keys = {'schema', 'scope', 'symbol', 'expected_row', 'expected_claim_extra',
                   'expected_claim_sha256', 'funding_paid', 'next_check_at', 'next_revision', 'observation'}
    if type(value) is dict and set(value) == legacy_keys:
        value = copy.deepcopy(value)
        value['source_ref'] = None
        value['legacy_source_absent'] = True
    if (type(value) is not dict or set(value) != {'schema', 'scope', 'symbol', 'expected_row',
            'expected_claim_extra', 'expected_claim_sha256', 'funding_paid', 'next_check_at',
            'next_revision', 'observation', 'source_ref', 'legacy_source_absent'} or type(value['schema']) is not int or value['schema'] != 1
            or canonical(value['scope']) != canonical(runtime_scope)
            or type(value['symbol']) is not str or not value['symbol'] or '/' in value['symbol']
            or type(value['expected_row']) is not dict or FIELD in value['expected_row']
            or type(value['expected_claim_extra']) is not dict
            or type(value['expected_claim_sha256']) is not str
            or len(value['expected_claim_sha256']) != 64
            or any(c not in '0123456789abcdef' for c in value['expected_claim_sha256'])
            or type(value['next_revision']) is not int or not 1 <= value['next_revision'] < 2**63
            or type(value['legacy_source_absent']) is not bool
            or value['legacy_source_absent'] and value['source_ref'] is not None):
        raise ValueError('invalid OPEN funding checkpoint')
    for key in ('funding_paid', 'next_check_at'):
        if key == 'funding_paid' and value[key] is None:
            continue  # Schedule only: preserve both presence and value of funding_paid.
        if type(value[key]) not in (int, float) or not math.isfinite(value[key]):
            raise ValueError('invalid OPEN funding checkpoint scalar')
    if value['next_check_at'] <= 0:
        raise ValueError('invalid OPEN funding next deadline')
    from trading.futrend_open_funding_observation import validate_observation
    if type(value['expected_row'].get('entry_id')) is not str or not value['expected_row']['entry_id']:
        raise ValueError('original OPEN funding entry id required')
    target_value = value['expected_row'].get('funding_paid') if value['funding_paid'] is None else value['funding_paid']
    validate_observation(value['observation'], funding_paid=target_value,
                         entry_id=value['expected_row'].get('entry_id'), symbol=value['symbol'] + '/USDT:USDT')
    source_ref = value['source_ref']
    if source_ref is not None:
        if (type(source_ref) is not dict or set(source_ref) != {
                'schema', 'body_sha256', 'scope', 'symbol', 'entry_id', 'revision'}
                or type(source_ref['schema']) is not int or source_ref['schema'] != 1
                or type(source_ref['body_sha256']) is not str
                or len(source_ref['body_sha256']) != 64
                or any(c not in '0123456789abcdef' for c in source_ref['body_sha256'])
                or canonical(source_ref['scope']) != canonical(runtime_scope)
                or source_ref['symbol'] != value['symbol']
                or source_ref['entry_id'] != value['expected_row']['entry_id']
                or source_ref['revision'] != value['next_revision']
                or value['observation']['status'] not in ('observed', 'estimated')):
            raise ValueError('invalid bounded OPEN source body checkpoint')
    prior = value['expected_row'].get('futrend_open_funding_revision', 0)
    if type(prior) is not int or value['next_revision'] != prior + 1:
        raise ValueError('invalid OPEN funding checkpoint revision')
    if 'futures_physical_close_pending_v1' in row or 'futures_physical_close_pending_v1' in value['expected_row']:
        raise ValueError('OPEN funding checkpoint cannot carry physical execution')
    if canonical(_projection(row)) != canonical(_projection(value['expected_row'])):
        raise ValueError('OPEN funding state economic preimage changed')
    canonical(value, 128 * 1024)
    return copy.deepcopy(value)


def commit_open_funding(state, symbol, *, expected_row, expected_claim_sha256,
                        funding_paid, next_check_at, runtime_scope, observation, source_ref=None):
    """Persist an exact OPEN intent before SQL; retry the same intent on restart."""
    from bot_utils.trade_state import TradeState, _CLAIM_EXTRA_FIELDS, _same_position_generation
    from core.database import read_futrend_open_funding_claim_snapshot_db
    from trading.futrend_cash_batch_plan import canonical
    if (type(state) is not TradeState or state._bot_name != 'FUTREND'
            or state._is_futures is not True or state._carrier_context_mode_is_sim is not False
            or runtime_scope != state._carrier_runtime_scope or type(expected_row) is not dict):
        return False
    with state._registry_lock:
        mutation = None
        try:
            from core.database import pin_futrend_open_funding_intent_db
            pin_futrend_open_funding_intent_db(runtime_scope=runtime_scope, symbol=symbol,
                expected_row=expected_row, expected_claim_sha256=expected_claim_sha256, source_ref=source_ref)
            with state._lock:
                current = state._trades.get(symbol)
                if (type(current) is not dict or FIELD in current
                        or not _same_position_generation(current, expected_row)
                        or canonical(_projection(current)) != canonical(_projection(expected_row))
                        or any(current.get(key) for key in ('claim_registry_pending',
                            'claim_conflict', 'claim_release_pending'))
                        or state._registry_order_inflight.get(symbol, 0)
                        or symbol in state._fenced_cash_reset_inflight
                        or symbol in state._registry_conflict_deferred
                        or symbol in state._anchor_cleanup_pending):
                    return False
                extra = {key: copy.deepcopy(current[key]) for key in _CLAIM_EXTRA_FIELDS if key in current}
                pre = read_futrend_open_funding_claim_snapshot_db(runtime_scope=runtime_scope,
                    symbol=symbol, expected_row=copy.deepcopy(current), expected_claim_extra=extra)
                if pre['claim_sha256'] != expected_claim_sha256:
                    return False
                # Preserve actual SQL key presence for crash-safe idempotent replay.
                extra = copy.deepcopy(pre['claim']['extra_json'])
                previous = current.get('futrend_open_funding_revision', 0)
                if type(previous) is not int:
                    return False
                marker = dict(schema=1, scope=copy.deepcopy(runtime_scope), symbol=symbol,
                    expected_row=copy.deepcopy(current), expected_claim_extra=extra,
                    expected_claim_sha256=expected_claim_sha256, funding_paid=funding_paid,
                    next_check_at=next_check_at, next_revision=previous + 1,
                    observation=copy.deepcopy(observation), source_ref=copy.deepcopy(source_ref), legacy_source_absent=False)
                validate_checkpoint(marker, row=current, runtime_scope=runtime_scope)
                current[FIELD] = marker
                mutation = current
                rev, snapshot = state._snapshot_locked()
            if state._persist_snapshot(rev, snapshot) not in ('persisted', 'stale'):
                state._mark_registry_pending(symbol, 'open_funding_snapshot_failed', expected_row=mutation)
                return False
            return retry_open_funding(state, symbol)
        except BaseException as exc:
            if mutation is not None:
                try:
                    state._mark_registry_pending(symbol, 'open_funding_interrupted', expected_row=mutation)
                except Exception:
                    pass
            if not isinstance(exc, Exception):
                raise
            return False


def retry_open_funding(state, symbol):
    """Mirror only the retained preimage or exact already-committed postimage."""
    from core.database import compare_and_set_futrend_open_funding_claim_db
    with state._registry_lock:
        mutation = None
        marker = None
        barrier_set = False
        upgrade_snapshot = None
        try:
            # The checkpoint must be durable before any SQL mutation, including retry.
            if not state.flush_pending():
                return False
            with state._lock:
                current = state._trades.get(symbol)
                if type(current) is not dict or FIELD not in current:
                    return False
                marker = validate_checkpoint(current[FIELD], row=current,
                                             runtime_scope=state._carrier_runtime_scope)
                if marker['symbol'] != symbol or state._registry_order_inflight.get(symbol, 0):
                    return False
                mutation = current
                if current[FIELD] != marker:
                    current[FIELD] = copy.deepcopy(marker)
                    upgrade_snapshot = state._snapshot_locked()
                state._fenced_cash_reset_inflight.add(symbol)
                barrier_set = True
            if upgrade_snapshot is not None and state._persist_snapshot(*upgrade_snapshot) not in ('persisted', 'stale'):
                state._mark_registry_pending(symbol, 'open_funding_legacy_marker_upgrade_failed', expected_row=mutation)
                return False
            cas_result = compare_and_set_futrend_open_funding_claim_db(runtime_scope=marker['scope'],
                symbol=symbol, expected_row=marker['expected_row'],
                expected_claim_extra=marker['expected_claim_extra'],
                expected_claim_sha256=marker['expected_claim_sha256'],
                funding_paid=marker['funding_paid'], next_check_at=marker['next_check_at'],
                next_revision=marker['next_revision'], observation=marker['observation'], source_ref=marker['source_ref'],
                legacy_source_absent=marker['legacy_source_absent'])
            with state._lock:
                current = state._trades.get(symbol)
                if current is not mutation or current.get(FIELD) != marker:
                    return False
                if marker['funding_paid'] is not None:
                    current['funding_paid'] = marker['funding_paid']
                current['funding_next_check_at'] = marker['next_check_at']
                current['futrend_open_funding_revision'] = marker['next_revision']
                current['futrend_open_funding_observation_v1'] = copy.deepcopy(marker['observation'])
                current['futrend_open_source_body_ref_v1'] = copy.deepcopy(cas_result['source_ref'])
                if cas_result['healed_source']:
                    current.pop('futrend_open_source_recovery_unverified_v1', None)
                del current[FIELD]
                rev, snapshot = state._snapshot_locked()
            if state._persist_snapshot(rev, snapshot) not in ('persisted', 'stale'):
                with state._lock:
                    current = state._trades.get(symbol)
                    if current is mutation:
                        old = marker['expected_row']
                        for key in ('funding_paid', 'funding_next_check_at', 'futrend_open_funding_revision', 'futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1', 'futrend_open_source_recovery_unverified_v1'):
                            if key in old:
                                current[key] = copy.deepcopy(old[key])
                            else:
                                current.pop(key, None)
                        current[FIELD] = marker
                state._mark_registry_pending(symbol, 'open_funding_post_snapshot_failed', expected_row=mutation)
                return False
            # Only remove redundant current-body pins after actual JSON flush
            # and actual SQL/claim comparison; old and external pins remain.
            release_row = None
            durable_release = False
            with state._lock:
                if state._trades.get(symbol) is mutation and FIELD not in mutation:
                    release_row = copy.deepcopy(mutation)
            if release_row is not None:
                try:
                    from bot_utils.trade_state import TradeState
                    from trading.native_training_qualification import _origin
                    from core.database import _release_redundant_futrend_open_pins_db
                    flush, flush_binding = _origin('bot_utils.trade_state', 'TradeState.flush_pending')
                    persist, persist_binding = _origin('bot_utils.trade_state', 'TradeState._persist_snapshot')
                    if (type(state) is TradeState and getattr(state.flush_pending, '__func__', None) is flush
                            and getattr(state._persist_snapshot, '__func__', None) is persist
                            and flush_binding.matches(flush) and persist_binding.matches(persist)
                            and state.flush_pending() and flush_binding.matches(flush)
                            and persist_binding.matches(persist)):
                        durable_release = True
                        _release_redundant_futrend_open_pins_db(state=state, runtime_scope=marker['scope'],
                            symbol=symbol, expected_row=release_row)
                except Exception:
                    pass  # Extra pins remain safe and can be reconciled later.
            return True
        except BaseException as exc:
            if mutation is not None:
                try:
                    with state._lock:
                        current = state._trades.get(symbol)
                        if current is mutation and marker is not None and FIELD not in current:
                            old = marker['expected_row']
                            for key in ('funding_paid', 'funding_next_check_at', 'futrend_open_funding_revision', 'futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1', 'futrend_open_source_recovery_unverified_v1'):
                                if key in old:
                                    current[key] = copy.deepcopy(old[key])
                                else:
                                    current.pop(key, None)
                            current[FIELD] = marker
                    state._mark_registry_pending(symbol, 'open_funding_mirror_failed', expected_row=mutation)
                except Exception:
                    pass
            if not isinstance(exc, Exception):
                raise
            return False
        finally:
            if barrier_set:
                with state._lock:
                    state._fenced_cash_reset_inflight.discard(symbol)
