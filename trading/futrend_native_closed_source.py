"""Actual claimless native source preparation, before closed SQL admission.

This producer preserves the genuine historical Publication row. It does not
recreate an active position, mutate its prices or manufacture a Claim/WAL.
"""


def collect_actual_native_closed_sources(host,symbol,expected_anchor):
    """One original native worker source turn, returning complete DATA or pending."""
    import sys
    from core import database as db,futrend_funding_source_stage_v1 as stage
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from trading import futrend_cash_sources as original_sources
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futrend_cash_batch_plan import canonical,digest,bind_activity_fragment_executions
    from trading.futures_physical_close_pending import FIELD,validate_physical_pending
    from trading.native_training_qualification import _origin
    from trading import futrend_cash_allocation_plan_v3 as plans
    parent,parent_proof=_origin('trading.futrend_native_terminal_late_maintenance','_advance_futrend_native_closed_cash_anchor')
    frame=sys._getframe(1)
    if (frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
            or frame.f_locals.get('host') is not host or frame.f_locals.get('symbol')!=symbol
            or frame.f_locals.get('expected_anchor') is not expected_anchor or not parent_proof.matches(parent)):
        raise ValueError('actual original native closed worker source frame required')
    scope=runtime_scope(host);_require_worker_context(host,scope)
    if (type(expected_anchor) is not dict or expected_anchor.get('kind')!='actual_native_terminal_anchor_v1'
            or expected_anchor.get('symbol')!=symbol or type(expected_anchor.get('anchor_id')) is not int):
        raise ValueError('actual selected immutable native anchor required')
    specs=(('core.database','read_futrend_native_closed_cash_source_snapshot_db'),
        ('trading.futrend_cash_sources','collect_futrend_cash_sources_stream'),
        ('core.futrend_funding_source_stage_v1','validate_current_actual_funding_sequence_db'),
        ('trading.futrend_cash_batch_plan','bind_activity_fragment_executions'),
        ('trading.futures_physical_close_pending','validate_physical_pending'),
        ('trading.futrend_cash_allocation_plan_v3','build_closed_source_plan_v30'),
        ('trading.futrend_cash_allocation_plan_v3','validate_closed_source_plan_v30'))
    bound=tuple((module,name,*_origin(module,name)) for module,name in specs)
    for module,name,function,proof in bound:
        if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual original closed source producer dependency differs')
    reader,collector,current=tuple(item[2] for item in bound[:3])
    if (reader is not db.read_futrend_native_closed_cash_source_snapshot_db
            or collector is not original_sources.collect_futrend_cash_sources_stream
            or current is not stage.validate_current_actual_funding_sequence_db):
        raise ValueError('actual closed source reader/collector/current owners differ')
    snapshot=reader(runtime_scope=scope,symbol=symbol,entry_id=expected_anchor['entry_id'],
        expected_anchor_sha256=expected_anchor['anchor_payload_sha256'])
    if (snapshot.get('schema')!=4 or snapshot.get('kind')!='actual_futrend_native_closed_cash_source_snapshot_v1'
            or canonical(snapshot['anchor'],32768)!=canonical(expected_anchor,32768)):
        raise ValueError('actual current closed source snapshot differs')
    # The exact original collector and its real SDK/TLS/UID/Page stage own all
    # network work. No source call is made under a State or writer reservation.
    sources=collector(host,snapshot=snapshot)
    if sources is None:return dict(status='closed_sources_unavailable')
    if type(sources) is not dict:raise ValueError('actual original native closed source result required')
    funding=sources.get('funding')
    if funding is None:return dict(status='closed_funding_stream_pending')
    if (type(sources.get('schema')) is not int or sources['schema']!=3
            or sources.get('kind')!='original_futrend_native_closed_cash_source_facts_v1'
            or sources.get('status')!='native_funding_stream_step' or type(funding) is not dict
            or type(funding.get('schema_version')) is not int or funding['schema_version']!=3
            or funding.get('status')!='complete' or sources.get('native_funding_sequence')!=funding):
        raise ValueError('actual completed original native closed stream required')
    if (type(sources.get('activity')) is not dict or type(sources['activity'].get('schema_version')) is not int
            or sources['activity']['schema_version']!=2):
        return dict(status='closed_native_activity_required')
    fresh=reader(runtime_scope=scope,symbol=symbol,entry_id=expected_anchor['entry_id'],
        expected_anchor_sha256=expected_anchor['anchor_payload_sha256'])
    if canonical(fresh,8388608)!=canonical(snapshot,8388608):
        return dict(status='closed_source_snapshot_changed_recollect')
    row=snapshot['producer_row'];identity=snapshot['entry_identity']
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name='FUTREND',mode_is_sim=False,
        symbol=symbol,runtime_scope=scope)
    executions=bind_activity_fragment_executions(sources['activity'],carrier=carrier,identity=identity)
    # These locals are deliberately the original current-source validator's
    # real producer operands. It checks the persisted NativeAnchor membership,
    # UID/PID, query subject, current prefix/cookies and original thread lifetime.
    conn=db.get_connection()
    if conn.in_transaction:raise ValueError('actual closed current-source PRE requires idle SQLite')
    current(host,snapshot=snapshot,funding=funding)
    _require_worker_context(host,scope)
    prepared=dict(status='closed_sources_ready',kind='actual_native_closed_ready_sources_v1',
        snapshot=snapshot,source_observation=sources,producer_row=row,execution_facts=executions)
    builder=bound[5][2]
    if builder is not plans.build_closed_source_plan_v30:
        raise ValueError('actual original closed source DATA builder changed')
    plan=builder(prepared,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
    # Current-source and source-owner POST happens before any eventual SQL
    # admission. Neither the DATA plan nor its hash grants a writable slot.
    current(host,snapshot=snapshot,funding=funding)
    for module,name,function,proof in bound:
        if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual original closed source producer dependency changed')
    if not parent_proof.matches(parent):raise ValueError('actual native closed worker changed during source PRE')
    return dict(status='closed_source_plan_ready',prepared=prepared,source_plan=plan,
        source_plan_sha256=digest(plan))
