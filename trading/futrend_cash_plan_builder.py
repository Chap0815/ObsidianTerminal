"""Actual new source entry: version20 shared source DATA, selected replay later.

Retained full Plan3 stays available through its original explicit validators.
This producer has no native settlement, cash, trade, day, WAL or ACK authority.
"""


def build_futrend_cash_batch_plan(prepared):
    from trading.futrend_cash_allocation_plan_v3 import build_shared_source_plan_v20
    snapshot=prepared.get('snapshot') if type(prepared) is dict else None
    if type(snapshot) is dict and snapshot.get('kind')=='original_futrend_cash_sql_snapshot_v2':
        from core.database import get_connection
        from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
        return build_shared_source_plan_v20(prepared,prefix_lookup=_ActualPrefixSequenceNodeLookup(get_connection()))
    return build_shared_source_plan_v20(prepared)
