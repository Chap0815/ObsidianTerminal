"""Collect and retain actual execution facts on the existing cash worker.

The original SQL snapshot is checked again after network I/O. Only this
invocation's exactly confirmed CAS postimages can retain the observation for
later cash planning. No account, source or research availability is invented.
"""


def _claim_projection(row):
    from bot_utils.trade_state import _CLAIM_FIELDS, _CLAIM_EXTRA_FIELDS

    fields = (_CLAIM_FIELDS | _CLAIM_EXTRA_FIELDS) - {'highest', 'last_price'}
    return {key: row[key] for key in fields if key in row}


def _actual_source20_cash_snapshot(host,symbol):
    """Read the genuine OPEN subject through the bounded v2 SQL snapshot owner."""
    from copy import deepcopy
    from bot_utils.trade_state import TradeState,_CLAIM_EXTRA_FIELDS
    from core.database import read_futrend_cash_source_snapshot_v2_db
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.futures_physical_close_pending import FIELD
    from trading.futures_reduce_fill_ledger import runtime_scope
    _worker_wrapper(host)
    if type(host.state) is not TradeState:raise ValueError('actual original trade state required')
    if symbol in getattr(host,'_close_fragment_recovery_blocked',set()):
        raise ValueError('undurable physical execution recovery remains active')
    row=host.state.get(symbol)
    if type(row) is not dict or FIELD not in row:raise ValueError('physical generation is no longer retained')
    if any(row.get(key) is not None and row.get(key) is not False for key in
            ('claim_registry_pending','claim_conflict','claim_release_pending')):
        raise ValueError('claim mirror or ownership is not ready')
    if row[FIELD].get('batch') is not None:raise ValueError('held cash WAL uses the original snapshot owner')
    scope=runtime_scope(host);extra={key:deepcopy(row[key]) for key in _CLAIM_EXTRA_FIELDS if key in row}
    if row[FIELD].get('remaining_contracts') == 0:
        from core.futrend_native_terminal_v1 import read_actual_terminal_cash_snapshot_db
        actual,binding=_origin('core.futrend_native_terminal_v1','read_actual_terminal_cash_snapshot_db')
        if actual is not read_actual_terminal_cash_snapshot_db or not binding.matches(actual):
            raise ValueError('actual terminal Source20 snapshot owner differs')
    else:
        actual,binding=_origin('core.database','read_futrend_cash_source_snapshot_v2_db')
        if actual is not read_futrend_cash_source_snapshot_v2_db or not binding.matches(actual):
            raise ValueError('actual Source20 snapshot owner differs')
    code,namespace=actual.__code__,actual.__globals__
    snapshot=actual(host=host,runtime_scope=scope,symbol=symbol,
        expected_row=row,expected_claim_extra=extra)
    if actual.__code__ is not code or actual.__globals__ is not namespace or not binding.matches(actual):
        raise ValueError('actual Source20 snapshot owner changed')
    return row,extra,scope,snapshot


def collect_and_enrich_futrend_cash_sources(host, symbol):
    """Return genuine source facts plus an actual current snapshot, or pending.

    At most 128 held fragments are enriched from a single complete activity
    inventory. Network work ends before the first state mutation. Competing
    physical/cash changes discard this observation rather than relabel it.
    Existing prepared WALs must be resolved locally before any new collection.
    """
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.futrend_cash_sources import collect_futrend_cash_sources_stream
    from trading.futrend_cash_batch_plan import (bind_activity_fragment_executions,
        physical_set_sha256, digest)
    from trading.futures_physical_close_pending import FIELD, enrich_execution_fragment

    try:
        row, extra, scope, snapshot = _actual_source20_cash_snapshot(host, symbol)
        carrier = snapshot['carrier']
        if carrier['batch'] is not None and carrier['batch']['commit_ready'] is not None:
            return dict(status='held_wal_pending')
        sources = collect_futrend_cash_sources_stream(host, snapshot=snapshot)
        if sources is None:
            return dict(status='sources_unavailable')
        streamed=(type(sources) is dict and type(sources.get('schema')) is int and sources['schema']==3
            and sources.get('status')=='native_funding_stream_step')
        if not streamed:raise ValueError('actual native funding stream observation required')
        funding=sources.get('funding')
        if funding is None:return dict(status='native_funding_stream_pending')
        if (type(funding) is not dict or funding.get('schema_version')!=3 or funding.get('status')!='complete'
                or sources.get('native_funding_sequence')!=funding):
            raise ValueError('actual completed native funding stream differs')
        if (type(sources.get('activity')) is not dict
                or type(sources['activity'].get('schema_version')) is not int
                or sources['activity']['schema_version'] != 2):
            return dict(status='native_deal_time_activity_required')
        if (sources['scope'] != scope or sources['entry_id'] != carrier['entry_id']
                or sources['entry_identity_sha256'] != snapshot['entry_identity']['identity_sha256']
                or sources['physical_revision'] != carrier['physical_revision']
                or sources['physical_set_sha256'] != physical_set_sha256(carrier)
                or sources['snapshot_claim_sha256'] != snapshot['claim_sha256']
                or sources['snapshot_bookings_sha256'] != snapshot['bookings_sha256']
                or sources['snapshot_events_sha256'] != snapshot['events_sha256']):
            raise ValueError('actual collected facts differ from their original caller snapshot')
        original_snapshot_digests = {key: snapshot[key] for key in
            ('claim_sha256', 'carrier_sha256', 'bookings_sha256', 'events_sha256')}
        row, extra, current_scope, snapshot = _actual_source20_cash_snapshot(host, symbol)
        if (current_scope != scope or any(snapshot[key] != value
                for key, value in original_snapshot_digests.items())):
            return dict(status='source_snapshot_changed_retry')
        carrier = snapshot['carrier']
        executions = bind_activity_fragment_executions(sources['activity'],
            carrier=carrier, identity=snapshot['entry_identity'])
        observation = [sources['observation_lower_ms'], sources['observation_upper_ms']]
        enriched = 0
        for original_fragment in carrier['fragments']:
            _require_worker_context(host, scope)
            current = snapshot['carrier']
            fragment = next(f for f in current['fragments']
                if f['consumer_id'] == original_fragment['consumer_id'])
            if (fragment['price_basis'] != 'unknown' and fragment['fee_basis'] != 'unknown'
                    and fragment['native_fill_ms'] is not None):
                continue
            actual = executions[fragment['consumer_id']]
            evidence = dict(execution_price=actual['execution_price'],
                price_basis=fragment['price_basis'] if fragment['price_basis'] != 'unknown' else 'trades',
                execution_fee_usdt=actual['execution_fee_usdt'],
                fee_basis=fragment['fee_basis'] if fragment['fee_basis'] != 'unknown' else 'observed',
                native_fill_ms=actual['native_fill_ms'],
                execution_evidence_sha256=actual['execution_evidence_sha256'],
                execution_observed_interval_ms=observation)
            patch = enrich_execution_fragment(row, expected_revision=current['revision'],
                consumer_id=fragment['consumer_id'], execution_evidence=evidence,
                bot_name=host.BOT_NAME, mode_is_sim=host.simulation, symbol=symbol,
                runtime_scope=scope)
            expected_postimage = _claim_projection({**row, **patch})
            if host.state.update_many(symbol, patch, expected_row=row,
                    expected_carrier_revision=current['revision']) is not True:
                return dict(status='execution_state_cas_pending')
            row, extra, current_scope, snapshot = _actual_source20_cash_snapshot(host, symbol)
            if (current_scope != scope or digest(snapshot['carrier']) != digest(patch[FIELD])
                    or digest(_claim_projection(row)) != digest(expected_postimage)
                    or snapshot['bookings_sha256'] != original_snapshot_digests['bookings_sha256']
                    or snapshot['events_sha256'] != original_snapshot_digests['events_sha256']):
                return dict(status='execution_mirror_changed_retry')
            enriched += 1
        if enriched:
            # The durable funding observation belongs to the old actual Claim.
            # A later worker turn must read a fresh snapshot and source stage.
            return dict(status='execution_enriched_recollect',enriched_fragments=enriched)
        # Rebind this complete original inventory to exactly our confirmed
        # enriched postimage. No network observation time/hash is rewritten.
        executions = bind_activity_fragment_executions(sources['activity'],
            carrier=snapshot['carrier'], identity=snapshot['entry_identity'])
        final_expected = digest(_claim_projection(row))
        final_carrier = digest(snapshot['carrier'])
        row, extra, current_scope, snapshot = _actual_source20_cash_snapshot(host, symbol)
        if (current_scope != scope or digest(_claim_projection(row)) != final_expected
                or digest(snapshot['carrier']) != final_carrier
                or snapshot['bookings_sha256'] != original_snapshot_digests['bookings_sha256']
                or snapshot['events_sha256'] != original_snapshot_digests['events_sha256']):
            return dict(status='final_source_claim_changed_retry')
        _require_worker_context(host, scope)
        from core.database import get_connection
        from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
        from core.futrend_funding_source_stage_v1 import (validate_actual_funding_sequence_db,
            validate_current_actual_funding_sequence_db)
        from trading.allocation_replay_basis_v1 import iter_native_funding_payments_data
        from trading.futrend_cash_allocation_plan_v3 import validate_legacy_snapshot_sequence_data
        from trading.native_training_qualification import _origin
        conn=get_connection();lookup=_ActualPrefixSequenceNodeLookup(conn)
        historical,historical_binding=_origin('core.futrend_funding_source_stage_v1','validate_actual_funding_sequence_db')
        if historical is not validate_actual_funding_sequence_db or not historical_binding.matches(historical):
            raise ValueError('actual historical funding stage owner differs')
        historical_code,historical_globals=historical.__code__,historical.__globals__
        historical(conn,funding,scope=scope,identity=snapshot['entry_identity'],
            window=dict(since_ms=funding['since_ms'],until_ms=funding['until_ms'],page_size=50))
        for _payment in iter_native_funding_payments_data(funding,lookup):pass
        validate_legacy_snapshot_sequence_data(snapshot,lookup)
        if (historical.__code__ is not historical_code or historical.__globals__ is not historical_globals
                or not historical_binding.matches(historical)):
            raise ValueError('actual historical funding stage owner changed')
        stage_reader,stage_binding=_origin('core.futrend_funding_source_stage_v1','validate_current_actual_funding_sequence_db')
        if stage_reader is not validate_current_actual_funding_sequence_db or not stage_binding.matches(stage_reader):
            raise ValueError('actual current funding stage owner differs')
        stage_code,stage_globals=stage_reader.__code__,stage_reader.__globals__
        stage_reader(host,snapshot=snapshot,funding=funding)
        if (stage_reader.__code__ is not stage_code or stage_reader.__globals__ is not stage_globals
                or not stage_binding.matches(stage_reader)):
            raise ValueError('actual current funding stage owner changed')
        return dict(status='sources_ready' if sources['status'] == 'complete' or streamed else 'activity_only',
            source_observation=sources, snapshot=snapshot, expected_row=row,
            expected_claim_extra=extra, execution_facts=executions,
            enriched_fragments=enriched,
            source_snapshot_sha256=digest(original_snapshot_digests))
    except Exception as error:
        return dict(status='pending', error_type=type(error).__name__)


def _advance_futrend_cash_entry(host, symbol, expected_row):
    """Actual driver: one legacy money step or one unprojected DATA transaction."""
    def release_retained_phase():
        # Avoid importing the optional DATA owner merely to clean up a phase
        # that could not exist; a loaded owner must still be the original one.
        import sys
        module=sys.modules.get('core.futrend_allocation_sql_v3')
        if module is None:return
        from trading.native_training_qualification import _origin
        function,proof=_origin('core.futrend_allocation_sql_v3','_discard_actual_source20_resume_phase')
        if getattr(module,'_discard_actual_source20_resume_phase',None) is not function or not proof.matches(function):
            raise ValueError('actual Source20 phase cleanup owner changed')
        function(host,symbol)
    from core.database import (read_futrend_cash_batch_plan_db,
        read_selected_futrend_cash_batch_plan_v2_db, insert_futrend_cash_batch_plan_db)
    from trading.futrend_cash_commit_recovery import (_actual_cash_snapshot,
        _require_worker_context, resolve_futrend_held_cash_commit)
    from trading.futrend_cash_plan_builder import build_futrend_cash_batch_plan
    from trading.futrend_cash_batch_plan import digest, canonical
    from trading.futures_physical_close_pending import FIELD
    from trading.position_cash_evidence import build_position_cash_batch_evidence
    from trading.funding_evidence import serialize_funding_evidence

    try:
        from trading.futrend_cash_worker import _worker_wrapper
        from trading.futures_reduce_fill_ledger import runtime_scope
        from core.database import read_futrend_finalized_cash_anchor_db
        _worker_wrapper(host)
        scope = runtime_scope(host)
        if (type(expected_row) is dict and type(expected_row.get(FIELD)) is dict
                and expected_row[FIELD].get('remaining_contracts') == 0):
            release_retained_phase()
            # Recover Anchor COMMIT -> process stop before JSON cleanup without
            # requiring the OPEN claim which the real finalizer already removed.
            finalized = read_futrend_finalized_cash_anchor_db(runtime_scope=scope,
                symbol=symbol, expected_row=expected_row)
            if finalized is not None:
                _require_worker_context(host, scope)
                cleaned = host.state.cleanup_futrend_finalized_cash_anchor(symbol,
                    expected_row=expected_row, runtime_scope=scope)
                return dict(status='closed_anchor_cleanup_confirmed' if cleaned is True
                    else 'closed_anchor_cleanup_pending')
        expected_carrier=expected_row.get(FIELD) if type(expected_row) is dict else None
        if type(expected_carrier) is dict and expected_carrier.get('batch') is None:
            row,extra,scope,snapshot=_actual_source20_cash_snapshot(host,symbol)
        else:
            row,extra,scope,snapshot=_actual_cash_snapshot(host,symbol)
        if canonical(_claim_projection(row)) != canonical(_claim_projection(expected_row)):
            release_retained_phase()
            return dict(status='selected_entry_changed_retry')
        carrier = snapshot['carrier']
        if (carrier['batch'] is None and carrier['remaining_contracts']==0
                and type(row.get('futrend_cash_retired_batch_v1')) is dict
                and row['futrend_cash_retired_batch_v1'].get('schema')==2
                and carrier['fragments'] and all(fragment['cash_state']=='BOOKED' for fragment in carrier['fragments'])):
            # The native finalizer performs full actual completion/source PRE
            # before its own short State/SQL claim-release reservation.
            from core.database import finalize_futrend_native_terminal_anchor_db
            from trading.native_training_qualification import _origin
            native_finalizer,native_finalizer_proof=_origin('core.database','finalize_futrend_native_terminal_anchor_db')
            if native_finalizer is not finalize_futrend_native_terminal_anchor_db or not native_finalizer_proof.matches(native_finalizer):
                raise ValueError('actual native terminal finalizer owner differs')
            finalized=native_finalizer(runtime_scope=scope,symbol=symbol,expected_row=row,expected_claim_extra=extra,
                expected_claim_sha256=snapshot['claim_sha256'],expected_carrier_sha256=snapshot['carrier_sha256'],
                expected_bookings_sha256=snapshot['bookings_sha256'],expected_events_sha256=snapshot['events_sha256'])
            if not native_finalizer_proof.matches(native_finalizer):
                raise ValueError('actual native terminal finalizer owner changed')
            if finalized is not None:
                _require_worker_context(host,scope)
                cleaned=host.state.cleanup_futrend_finalized_cash_anchor(symbol,expected_row=row,runtime_scope=scope)
                return dict(status='native_closed_anchor_finalized' if cleaned is True else 'native_closed_anchor_cleanup_pending')
            # No current terminal completion/cutoff: genuine collection continues.
        if carrier['batch'] is not None:
            release_retained_phase()
        if carrier['batch'] is not None and carrier['batch']['commit_ready'] is not None:
            return resolve_futrend_held_cash_commit(host, symbol)

        # The original worker alone advances the complete Source20 publication.
        # Existing pages resume without reconstructing the full N source again.
        from core.futrend_cash_publication_sql_v1 import advance_actual_native_publication_db
        from trading.native_training_qualification import _origin
        publication_actor,publication_proof=_origin('core.futrend_cash_publication_sql_v1','advance_actual_native_publication_db')
        if publication_actor is not advance_actual_native_publication_db or not publication_proof.matches(publication_actor):
            raise ValueError('actual original native publication owner differs')
        native_result=publication_actor(host,symbol,row,extra,scope,snapshot)
        if not publication_proof.matches(publication_actor):
            raise ValueError('actual native publication owner changed during advance')
        native_recollect=type(native_result) is dict and native_result.get('status')=='native_publication_recollect_required'
        if native_result is not None and not native_recollect:
            return native_result
        if type(carrier['batch']) is dict and carrier['batch'].get('schema')==2:
            raise ValueError('actual held publication2 cannot enter the legacy plan reader')
        if carrier['batch'] is None and not native_recollect:
            from core.futrend_allocation_sql_v3 import read_selected_source20_worker_plan_db
            completed_reader,completed_reader_proof=_origin('core.futrend_allocation_sql_v3','read_selected_source20_worker_plan_db')
            if completed_reader is not read_selected_source20_worker_plan_db or not completed_reader_proof.matches(completed_reader):
                raise ValueError('actual complete Source20 publication reader differs')
            publication_basis=completed_reader(host,symbol,row,extra,scope,snapshot,completed_publication=True)
            if not completed_reader_proof.matches(completed_reader):
                raise ValueError('actual complete Source20 publication reader changed')
            if publication_basis is not None:
                native_result=publication_actor(host,symbol,row,extra,scope,snapshot,basis=publication_basis)
                if not publication_proof.matches(publication_actor):
                    raise ValueError('actual native publication owner changed after source completion')
                if native_result is None:
                    raise ValueError('actual complete source failed to retain its publication')
                return native_result

        def selection_guards():
            return dict(runtime_scope=scope, expected_claim_revision=carrier['revision'],
                expected_claim_sha256=snapshot['claim_sha256'],
                expected_carrier_sha256=snapshot['carrier_sha256'],
                expected_bookings_sha256=snapshot['bookings_sha256'],
                expected_events_sha256=snapshot['events_sha256'])

        if carrier['batch'] is not None:
            selected = read_futrend_cash_batch_plan_db(
                carrier['batch']['durable_ref']['plan_sha256'], **selection_guards())
        else:
            # A plan COMMIT may have survived before its state adoption. Reuse
            # the actual selected slot before issuing another exchange query.
            from trading.native_training_qualification import _origin
            orphan_reader,orphan_binding=_origin('core.database','read_selected_futrend_cash_batch_plan_v2_db')
            if orphan_reader is not read_selected_futrend_cash_batch_plan_v2_db or not orphan_binding.matches(orphan_reader):
                raise ValueError('actual original orphan reader owner differs')
            orphan_code,orphan_globals=orphan_reader.__code__,orphan_reader.__globals__
            selected = orphan_reader(host=host,snapshot=snapshot,runtime_scope=scope, symbol=symbol,
                expected_row=row, expected_claim_extra=extra,
                expected_claim_sha256=snapshot['claim_sha256'],
                expected_carrier_sha256=snapshot['carrier_sha256'],
                expected_bookings_sha256=snapshot['bookings_sha256'],
                expected_events_sha256=snapshot['events_sha256'])
            if orphan_reader.__code__ is not orphan_code or orphan_reader.__globals__ is not orphan_globals or not orphan_binding.matches(orphan_reader):
                raise ValueError('actual original orphan reader owner changed')
        if carrier['batch'] is None:
            # Resume the actual durable Source20 selection before issuing any
            # new collector request. The SQL writer independently rechecks it.
            from trading.native_training_qualification import _origin
            from core.futrend_allocation_sql_v3 import (read_selected_source20_worker_plan_db,
                retain_futrend_source20_event_db, SOURCE20_RECOLLECT_REQUIRED,
                _ActualSource20ResumePhase, _retain_actual_source20_phase_event_db,
                _discard_actual_source20_resume_phase)
            source20_reader, source20_reader_binding = _origin(
                'core.futrend_allocation_sql_v3','read_selected_source20_worker_plan_db')
            if source20_reader is not read_selected_source20_worker_plan_db or not source20_reader_binding.matches(source20_reader):
                raise ValueError('actual source20 selection reader owner differs')
            source20_reader_code = source20_reader.__code__
            source20_reader_globals = source20_reader.__globals__
            try:
                source20_retained_plan = source20_reader(host,symbol,row,extra,scope,snapshot)
            except BaseException:
                _discard_actual_source20_resume_phase(host,symbol)
                raise
            if (source20_reader.__code__ is not source20_reader_code
                    or source20_reader.__globals__ is not source20_reader_globals
                    or not source20_reader_binding.matches(source20_reader)):
                _discard_actual_source20_resume_phase(host,symbol)
                raise ValueError('actual source20 selection reader changed during read')
            if source20_retained_plan is not None and source20_retained_plan is not SOURCE20_RECOLLECT_REQUIRED:
                plan=source20_retained_plan
                guards=dict(runtime_scope=scope,symbol=symbol,expected_row=row,expected_claim_extra=extra,
                    expected_claim_sha256=snapshot['claim_sha256'],expected_carrier_sha256=snapshot['carrier_sha256'],
                    expected_bookings_sha256=snapshot['bookings_sha256'],expected_events_sha256=snapshot['events_sha256'])
                if type(plan) is _ActualSource20ResumePhase:
                    try:
                        phase_actor, phase_actor_binding = _origin(
                            'core.futrend_allocation_sql_v3','_retain_actual_source20_phase_event_db')
                        if phase_actor is not _retain_actual_source20_phase_event_db or not phase_actor_binding.matches(phase_actor):
                            raise ValueError('actual retained Source20 phase actor differs')
                        retained=phase_actor(plan,**guards)
                    except BaseException:
                        _discard_actual_source20_resume_phase(host,symbol)
                        raise
                else:
                    retained=retain_futrend_source20_event_db(plan,**guards)
                if retained['status']=='source20_resume_actual_selection':
                    return dict(status='source20_selection_changed_retry')
                return dict(status=retained['status'],plan_sha256=retained.get('plan_sha256'),publication_ready=False)
        legacy_orphan = None
        if (selected is not None and carrier['batch'] is None
                and selected['plan']['header']['schema'] in (1, 2)):
            legacy_orphan = selected
            selected = None
        if selected is None:
            from trading.native_training_qualification import _origin
            source20_collector, source20_collector_binding = _origin(
                'trading.futrend_cash_maintenance', 'collect_and_enrich_futrend_cash_sources')
            if source20_collector is not collect_and_enrich_futrend_cash_sources or not source20_collector_binding.matches(source20_collector):
                raise ValueError('actual original source20 collector owner differs')
            source20_collector_code = source20_collector.__code__
            source20_collector_globals = source20_collector.__globals__
            prepared = source20_collector(host, symbol)
            if (source20_collector.__code__ is not source20_collector_code
                    or source20_collector.__globals__ is not source20_collector_globals
                    or not source20_collector_binding.matches(source20_collector)):
                raise ValueError('actual original source20 collector changed during collection')
            if prepared['status'] != 'sources_ready':
                return dict(status=prepared['status'])
            row, extra, snapshot = prepared['expected_row'], prepared['expected_claim_extra'], prepared['snapshot']
            carrier = snapshot['carrier']
            _require_worker_context(host, scope)
            source20_builder, source20_builder_binding = _origin(
                'trading.futrend_cash_plan_builder', 'build_futrend_cash_batch_plan')
            if source20_builder is not build_futrend_cash_batch_plan or not source20_builder_binding.matches(source20_builder):
                raise ValueError('actual original source20 builder owner differs')
            source20_builder_code = source20_builder.__code__
            source20_builder_globals = source20_builder.__globals__
            source20_prepared = prepared
            plan = source20_builder(source20_prepared)
            if (source20_builder.__code__ is not source20_builder_code
                    or source20_builder.__globals__ is not source20_builder_globals
                    or not source20_builder_binding.matches(source20_builder)):
                raise ValueError('actual original source20 builder changed during production')
            if plan['header']['schema'] == 20:
                # The selected source20 path never enters a Plan3 validator or
                # original money/WAL writer. One actual event is retained per step.
                from core.futrend_allocation_sql_v3 import retain_futrend_source20_event_db
                guards = dict(runtime_scope=scope, symbol=symbol,
                    expected_row=row, expected_claim_extra=extra,
                    expected_claim_sha256=snapshot['claim_sha256'],
                    expected_carrier_sha256=snapshot['carrier_sha256'],
                    expected_bookings_sha256=snapshot['bookings_sha256'],
                    expected_events_sha256=snapshot['events_sha256'])
                retained = retain_futrend_source20_event_db(plan, **guards)
                if retained['status'] == 'source20_resume_actual_selection':
                    # The actual immutable SQL selection supplies the source;
                    # the writer repeats source, generation and claim CAS.
                    plan = retained['source_plan']
                    retained = retain_futrend_source20_event_db(plan, **guards)
                    if retained['status'] == 'source20_resume_actual_selection':
                        return dict(status='source20_selection_changed_retry')
                return dict(status=retained['status'],
                    plan_sha256=retained.get('plan_sha256'), publication_ready=False)
            if plan['header']['schema'] == 3:
                # Retain exact decoded DATA only. No Plan2/WAL, cash or DAY publication.
                from core.futrend_allocation_sql_v3 import (
                    read_futrend_allocation_heads_db, retain_futrend_allocation_inputs_db)
                guards = dict(runtime_scope=scope, symbol=symbol,
                    expected_row=row, expected_claim_extra=extra,
                    expected_claim_sha256=snapshot['claim_sha256'],
                    expected_carrier_sha256=snapshot['carrier_sha256'],
                    expected_bookings_sha256=snapshot['bookings_sha256'],
                    expected_events_sha256=snapshot['events_sha256'])
                heads = read_futrend_allocation_heads_db(plan, **guards)
                retained = retain_futrend_allocation_inputs_db(plan,
                    expected_selection=heads['selection'],
                    expected_revisions=heads['revisions'], **guards)
                return dict(status=retained['status'],
                    plan_sha256=retained['selection']['plan_sha256'], publication_ready=False)
            if (all(f['committed_at_plan_start'] for f in plan['fragments'])
                    and all(p['committed_at_plan_start'] for p in plan['payments'])):
                # Do not occupy an immutable selection slot with no new cash.
                # Later actually observed payments must remain selectable.
                return dict(status='no_new_cash')
            old_header = legacy_orphan['plan']['header'] if legacy_orphan is not None else None
            if (old_header is not None and all(plan['header'][key] == old_header[key] for key in
                    ('physical_revision', 'base_carrier_revision', 'physical_set_sha256'))):
                # Genuine new native enrichment may instead have advanced the
                # physical slot. Never invent that change to escape a selection.
                selected = host.state.supersede_futrend_cash_orphan(symbol, plan,
                    old_plan_sha256=legacy_orphan['plan_sha256'], expected_row=row,
                    runtime_scope=scope, expected_claim_sha256=snapshot['claim_sha256'],
                    expected_carrier_sha256=snapshot['carrier_sha256'],
                    expected_bookings_sha256=snapshot['bookings_sha256'], expected_events_sha256=snapshot['events_sha256'])
            else:
                selected = insert_futrend_cash_batch_plan_db(plan, **selection_guards())
        plan, descriptor = selected['plan'], selected['batch_descriptor']
        if plan['header']['schema'] in (1, 2):
            # Retained old records/WAL still resolve before this branch; no new FIFO intent.
            return dict(status='retained_plan_requires_allocation_v3_publication')
        # Actual immutable readback, never a plan insert boolean or a guessed ACK.
        row, extra, current_scope, fresh = _actual_cash_snapshot(host, symbol)
        if (current_scope != scope or fresh['claim_sha256'] != snapshot['claim_sha256']
                or fresh['carrier_sha256'] != snapshot['carrier_sha256']
                or fresh['bookings_sha256'] != snapshot['bookings_sha256']
                or fresh['events_sha256'] != snapshot['events_sha256']):
            return dict(status='selected_plan_claim_changed_retry')
        snapshot, carrier = fresh, fresh['carrier']
        booked_orders = {record['exchange_order_id'] for record in snapshot['bookings']}
        recorded_events = {record['event_id'] for record in snapshot['events']}
        trade = next((f for f in plan['fragments'] if f['order_id'] not in booked_orders), None)
        if trade is not None:
            if plan['header']['schema'] != 2:
                return dict(status='legacy_adopted_batch_requires_separate_resolution')
            evidence = build_position_cash_batch_evidence(plan=plan,
                batch_sha256=descriptor['batch_sha256'], consumer_id=trade['consumer_id'],
                actual_bookings=snapshot['bookings'], actual_events=snapshot['events'])
            payload = dict(trade['trade_operands'])
            payload['funding_evidence_json'] = serialize_funding_evidence(evidence,
                bot_name='FUTREND', mode_is_sim=False, symbol=symbol, entry_id=carrier['entry_id'],
                buy_time=carrier['buy_time'], sell_time=payload['sell_time'], is_futures=True,
                is_partial=bool(payload['is_partial']), exchange_order_id=payload['exchange_order_id'],
                funding_paid=payload['funding_paid'])
            kind, consumer, cost = 'trade', trade['consumer_id'], trade['funding_cost_decimal']
        else:
            adjustment = next((p for p in plan['payments'] if p['disposition'] == 'settlement_adjustment'
                and p['event_id'] not in recorded_events), None)
            if adjustment is not None and plan['header']['schema'] != 2:
                return dict(status='legacy_adopted_batch_requires_separate_resolution')
            if adjustment is None:
                if carrier['remaining_contracts'] == 0:
                    from core.database import finalize_futrend_closed_cash_anchor_db
                    from core.symbol_locks import close_lock
                    # All network and money calculation have already ended.
                    # Serialize only the terminal local claim/anchor transition.
                    with close_lock(symbol, bot_name=host.BOT_NAME, timeout=2.0) as acquired:
                        if not acquired:
                            return dict(status='closed_anchor_serialization_pending')
                        row, extra, current_scope, terminal = _actual_cash_snapshot(host, symbol)
                        if current_scope != scope:
                            return dict(status='closed_anchor_scope_changed_retry')
                        _require_worker_context(host, scope)
                        finalize_futrend_closed_cash_anchor_db(runtime_scope=scope, symbol=symbol,
                            expected_row=row, expected_claim_extra=extra,
                            expected_claim_sha256=terminal['claim_sha256'],
                            expected_carrier_sha256=terminal['carrier_sha256'],
                            expected_bookings_sha256=terminal['bookings_sha256'],
                            expected_events_sha256=terminal['events_sha256'])
                        cleaned = host.state.cleanup_futrend_finalized_cash_anchor(symbol,
                            expected_row=row, runtime_scope=scope)
                        return dict(status='closed_anchor_finalized' if cleaned is True
                            else 'closed_anchor_cleanup_pending')
                _require_worker_context(host, scope)
                if host.state.retire_futrend_completed_cash_batch(symbol,
                        expected_row=row, expected_carrier_revision=carrier['revision'],
                        runtime_scope=scope) is not True:
                    return dict(status='completed_batch_retirement_pending')
                _, _, current_scope, retired = _actual_cash_snapshot(host, symbol)
                from trading.futrend_cash_batch_plan import physical_set_sha256
                if (current_scope != scope or retired['carrier']['batch'] is not None
                        or physical_set_sha256(retired['carrier']) != physical_set_sha256(carrier)
                        or retired['bookings_sha256'] != snapshot['bookings_sha256']
                        or retired['events_sha256'] != snapshot['events_sha256']):
                    return dict(status='retired_batch_mirror_changed_retry')
                return dict(status='completed_batch_retired')
            from core.database import _futrend_cash_event_payload_db
            payload = _futrend_cash_event_payload_db(plan, descriptor, adjustment)
            kind, consumer, cost = 'cash_event', 'funding:' + adjustment['event_id'], adjustment['signed_cost_decimal']
        ready = dict(schema=1, kind=kind, consumer_id=consumer,
            prepared_revision=carrier['revision'] + 1, physical_revision=carrier['physical_revision'],
            physical_set_sha256=descriptor['physical_set_sha256'], batch_sha256=descriptor['batch_sha256'],
            bookings_sha256=snapshot['bookings_sha256'], events_sha256=snapshot['events_sha256'],
            known_cost_decimal=cost, payload=payload, payload_sha256=digest(payload))
        _require_worker_context(host, scope)
        if host.state.prepare_futrend_cash_commit(symbol, expected_row=row,
                expected_carrier_revision=carrier['revision'], batch_descriptor=descriptor,
                commit_ready=ready, runtime_scope=scope) is not True:
            return dict(status='prepared_state_mirror_pending')
        # Recovery repeats actual claim/record/prefix verification before money.
        return resolve_futrend_held_cash_commit(host, symbol)
    except Exception as error:
        try:release_retained_phase()
        except Exception:pass
        return dict(status='pending', error_type=type(error).__name__)
    except BaseException:
        try:release_retained_phase()
        except BaseException:pass
        raise


def advance_futrend_cash_maintenance(host, *, max_entries=1):
    """Fair bounded work on the existing reconcile thread, outside close locks."""
    from bot_utils.trade_state import TradeState
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.futures_physical_close_pending import FIELD
    from trading.original_runtime_capture import invoke_original
    from trading.futures_reduce_fill_ledger import runtime_scope
    from core.database import read_next_futrend_closed_cash_anchor_db,read_next_futrend_native_terminal_anchor_db

    _worker_wrapper(host)
    if type(max_entries) is not int or max_entries != 1 or type(host.state) is not TradeState:
        raise ValueError('actual worker state and one-entry maintenance bound required')
    from trading.futrend_open_funding_maintenance import advance_futrend_open_funding
    if getattr(host, '_futrend_open_funding_turn', True):
        host._futrend_open_funding_turn = False
        result = advance_futrend_open_funding(host)
        if result.get('status') != 'no_due_open_funding':
            return result
    else:
        host._futrend_open_funding_turn = True
    rows = host.state.get_all()
    candidates = sorted(symbol for symbol, row in rows.items()
        if type(symbol) is str and type(row) is dict and type(row.get(FIELD)) is dict
        and row[FIELD].get('fragments'))
    scope = runtime_scope(host)
    anchor_cursor = getattr(host, '_futrend_closed_cash_cursor', 0)
    if type(anchor_cursor) is not int or anchor_cursor < 0:
        anchor_cursor = 0
    anchor_error = None
    try:
        anchor = read_next_futrend_closed_cash_anchor_db(runtime_scope=scope,
            after_anchor_id=anchor_cursor)
    except Exception as error:
        anchor, anchor_error = None, type(error).__name__
    native_cursor=getattr(host,'_futrend_native_closed_cash_cursor',0)
    if type(native_cursor) is not int or native_cursor<0:native_cursor=0
    native_error=None
    try:
        from trading.native_training_qualification import _origin
        native_next,native_next_proof=_origin('core.database','read_next_futrend_native_terminal_anchor_db')
        if native_next is not read_next_futrend_native_terminal_anchor_db or not native_next_proof.matches(native_next):
            raise ValueError('actual native terminal anchor selector differs')
        native_anchor=native_next(runtime_scope=scope,after_anchor_id=native_cursor)
        if not native_next_proof.matches(native_next):raise ValueError('actual native terminal selector changed')
    except Exception as error:
        native_anchor,native_error=None,type(error).__name__
    if not candidates and anchor is None and native_anchor is None:
        if anchor_error is not None or native_error is not None:
            return dict(status='closed_anchor_selection_pending', error_type=anchor_error or native_error)
        return advance_futrend_open_funding(host)
    if (anchor is not None or native_anchor is not None) and (not candidates or getattr(host, '_futrend_cash_subject_turn', 'open') == 'closed'):
        use_native=(native_anchor is not None and (anchor is None or getattr(host,'_futrend_closed_cash_kind_turn','legacy')=='native'))
        host._futrend_cash_subject_turn='open'
        if use_native:
            from trading.futrend_native_terminal_late_maintenance import _advance_futrend_native_closed_cash_anchor
            selected=native_anchor;symbol=selected['symbol']
            host._futrend_native_closed_cash_cursor=selected['anchor_id'];host._futrend_closed_cash_kind_turn='legacy'
            return invoke_original(host,'private_closed_cash_maintenance',
                {'symbol':symbol+'/USDT:USDT','anchor':selected},
                _advance_futrend_native_closed_cash_anchor,(host,symbol,selected),{})
        from trading.futrend_closed_cash_maintenance import _advance_futrend_closed_cash_anchor
        symbol = anchor['symbol']
        host._futrend_closed_cash_cursor = anchor['anchor_id'];host._futrend_closed_cash_kind_turn='native'
        return invoke_original(host, 'private_closed_cash_maintenance',
            {'symbol': symbol + '/USDT:USDT', 'anchor': anchor},
            _advance_futrend_closed_cash_anchor, (host, symbol, anchor), {})
    cursor = getattr(host, '_futrend_cash_cursor', None)
    later = [symbol for symbol in candidates if type(cursor) is str and symbol > cursor]
    symbol = later[0] if later else candidates[0]
    row = rows[symbol]
    host._futrend_cash_cursor = symbol  # Scheduling only; never state/claim authority.
    host._futrend_cash_subject_turn = 'closed'
    return invoke_original(host, 'private_cash_maintenance',
        {'symbol': symbol + '/USDT:USDT', 'row': row}, _advance_futrend_cash_entry,
        (host, symbol, row), {})
