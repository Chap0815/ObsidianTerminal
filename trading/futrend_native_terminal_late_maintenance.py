"""Actual native closed-anchor source, allocation and settlement maintenance."""


def _advance_futrend_native_closed_cash_anchor(host,symbol,expected_anchor):
    """One genuine worker turn; resume SQL first, collect only when required."""
    import sys
    from core import futrend_native_closed_allocation_v1 as allocation
    from trading import futrend_native_closed_source as sources
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.native_training_qualification import _origin
    scope=runtime_scope(host);_require_worker_context(host,scope)
    if (type(expected_anchor) is not dict or expected_anchor.get('kind')!='actual_native_terminal_anchor_v1'
            or expected_anchor.get('symbol')!=symbol or type(expected_anchor.get('anchor_id')) is not int):
        raise ValueError('actual selected native closed anchor required')
    specs=(('core.futrend_native_closed_allocation_v1','advance_actual_native_closed_allocation_db'),
        ('trading.futrend_native_closed_source','collect_actual_native_closed_sources'))
    owners=tuple((module,name,*_origin(module,name)) for module,name in specs)
    for module,name,function,proof in owners:
        if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual native closed worker dependency differs')
    actor=owners[0][2];collector=owners[1][2]
    if (actor is not allocation.advance_actual_native_closed_allocation_db
            or collector is not sources.collect_actual_native_closed_sources):
        raise ValueError('actual native closed worker entry differs')
    outcome=actor(host,symbol,expected_anchor)
    if outcome['status']=='closed_source_required':
        source_packet=collector(host,symbol,expected_anchor)
        if source_packet['status']!='closed_source_plan_ready':return source_packet
        outcome=actor(host,symbol,expected_anchor,source_packet=source_packet)
    _require_worker_context(host,scope)
    for module,name,function,proof in owners:
        if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual native closed worker dependency changed')
    return outcome
