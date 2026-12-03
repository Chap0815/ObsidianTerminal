"""Read a declared schema6 recovery root without inventing startup continuity."""
from core.original_close_graph_reader import read_original_close_graph
from trading import original_recovery_graph_contract as _contract


def read_original_recovery_graph(connection, request_event_id, completion_event_id=None, *,
                                 expected_scope, expected_invocation_id, cutoff_ms=None, _budget=None):
    return read_original_close_graph(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _family=_contract, _budget=_budget)


def export_original_recovery_graph(connection, request_event_id, completion_event_id, *,
        expected_scope, expected_invocation_id, cutoff_ms):
    from core.original_close_graph_reader import export_original_close_graph
    return export_original_close_graph(connection,request_event_id,completion_event_id,
        expected_scope=expected_scope,expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms,_family=_contract)


def read_original_current_futrend_graph(connection, request_event_id, completion_event_id=None, *,
        expected_scope, expected_invocation_id, family, cutoff_ms=None, _budget=None):
    """Read one closed physical/cash family with its actual original validators.

    A family name never establishes completeness or authority: the common reader
    still validates every original pair, native subject, direct leaf, context,
    receiver, parent stack and actual availability witness.
    """
    return read_original_close_graph(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _budget=_budget, _current_futrend_family_name=family)
