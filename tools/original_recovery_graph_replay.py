"""Replay the actual recovery gate/body in an explicitly isolated native host.

This begins at a new recovery root. It supplies no startup-read, continuation,
original FirstACK, account truth, training label or model-activation grant.
"""
from tools.original_close_graph_replay import UnsupportedCloseReplay, replay_original_close_graph
from trading import original_recovery_graph_contract as _contract

UnsupportedRecoveryReplay = UnsupportedCloseReplay


def replay_original_recovery_graph(graph, *, trusted_host_factory, max_seconds=30.,
                                   allow_funding_transport_errors=False):
    return replay_original_close_graph(graph, trusted_host_factory=trusted_host_factory,
        max_seconds=max_seconds, allow_funding_transport_errors=allow_funding_transport_errors,
        _family=_contract)


def import_original_recovery_graph(raw, *, max_seconds=30., allow_funding_transport_errors=False):
    from tools.original_close_graph_replay import import_original_close_graph
    return import_original_close_graph(raw,max_seconds=max_seconds,
        allow_funding_transport_errors=allow_funding_transport_errors,_family=_contract)
