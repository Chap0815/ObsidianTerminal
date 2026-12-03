"""Read pinned native observation segments, without ACK or namespace grants."""
from __future__ import annotations

import hashlib
import sqlite3
from time import monotonic

from core.original_receipt_store import (
    _FACTS, _WITNESSES, _identity, _validate_record, _validate_witness,
)
from trading.original_persistence_receipts import MAX_FACT_BYTES, canonical, digest

_KINDS = frozenset({'original_private_port_event_v1', 'original_service_port_event_v2',
                    'original_retry_port_event_v1', 'original_fetch_port_event_v1',
                    'original_close_graph_event_v1', 'original_entry_feature_port_event_v1',
                    'original_partial_effect_port_event_v1', 'original_futrend_monitor_port_event_v1'})
_MAX_READ_BYTES = 32 * 1024 * 1024
_MAX_LOOKUPS = 20000
_MAX_READ_SECONDS = 5.


class _Budget:
    def __init__(self):
        self.bytes = self.lookups = 0
        self.deadline = monotonic() + _MAX_READ_SECONDS

    def check(self):
        if monotonic() >= self.deadline:
            raise ValueError('native observation read time budget exceeded')

    def lookup(self):
        self.check()
        self.lookups += 1
        if self.lookups > _MAX_LOOKUPS:
            raise ValueError('native observation read lookup budget exceeded')

    def charge(self, size):
        self.check()
        self.bytes += size
        if self.bytes > _MAX_READ_BYTES:
            raise ValueError('native observation cumulative byte budget exceeded')


def _read_one(connection, record_id, budget):
    if not _identity(record_id):
        raise ValueError('invalid native observation record identity')
    budget.lookup()
    row = connection.execute(f'''SELECT CASE WHEN length(f.payload)<=? THEN f.payload END,
        f.payload_sha256,CASE WHEN length(w.payload)<=? THEN w.payload END,w.payload_sha256,
        length(f.payload),f.payload_bytes,w.record_id FROM main.{_FACTS} f
        LEFT JOIN main.{_WITNESSES} w USING(record_id) WHERE f.record_id=?''',
        (MAX_FACT_BYTES, MAX_FACT_BYTES, record_id)).fetchone()
    if row is None:
        return None
    if row[0] is None or row[4] != row[5] or (row[6] is not None and row[2] is None):
        raise ValueError('native observation storage is oversized or inconsistent')
    budget.charge(len(row[0]) + (len(row[2]) if row[2] is not None else 0))
    fingerprint = hashlib.sha256(row[0]).hexdigest()
    record = _validate_record(row[0])
    if fingerprint != row[1] or record['record_id'] != record_id:
        raise ValueError('native observation storage hash mismatch')
    witness = (None if row[2] is None else
               _validate_witness(row[2], row[3], record_id, fingerprint))
    return {'record': record, 'record_sha256': fingerprint, 'witness': witness}


def _read(connections, record_id, budget):
    from trading.original_futrend_training import _ACTIVE_INDEX, _Index
    if (type(budget) is _Index and _ACTIVE_INDEX.get() is budget and budget._cache_ready
            and len(connections) == len(budget.connections)
            and all(left is right and isinstance(left, sqlite3.Connection) and left.in_transaction
                    for left, right in zip(connections, budget.connections))):
        if not _identity(record_id):
            raise ValueError('invalid native observation record identity')
        budget.lookup()
        row = budget.rows.get(record_id)
        if row is not None:
            budget.charge(budget._validated_bytes[record_id])
        return row
    found = None
    for connection in connections:
        row = _read_one(connection, record_id, budget)
        if row is not None:
            if found is not None:
                raise ValueError('native observation identity repeats across retained segments')
            found = row
    return found


def read_private_port_pair(connection, request_event_id, completion_event_id=None, *,
                           expected_scope, expected_invocation_id, cutoff_ms=None, _budget=None):
    """Distinguish incomplete/lost events from a fully retained observed pair.

    The caller supplies both IDs and one connection or <=128 pinned segment
    connections; this never searches for a last successful
    row. A completion may link several native leaves, each checked against the
    exact frozen pre-call request. Even a complete pair is not FirstACK,
    authenticated account truth, or a full caller replay qualification. Each
    connection is an explicit isolated read snapshot. The caller owns namespace
    admission and pinning; no cross-file atomic snapshot or complete namespace
    inventory is asserted here.
    """
    connections = tuple(connection) if type(connection) in (list, tuple) else (connection,)
    if (not 1 <= len(connections) <= 128 or len({id(conn) for conn in connections}) != len(connections)
            or not _identity(expected_invocation_id)
            or any(not conn.in_transaction
                   or conn.execute('PRAGMA read_uncommitted').fetchone()[0] != 0 for conn in connections)):
        raise ValueError('native port read needs an explicit isolated snapshot and invocation')
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63):
        raise ValueError('invalid native observation cutoff')
    budget = _Budget() if _budget is None else _budget
    request_row = _read(connections, request_event_id, budget)
    if request_row is None:
        return None
    request = request_row['record']
    if (request['kind'] not in _KINDS or request['phase'] != 'request'
            or canonical(request['scope']) != canonical(expected_scope)
            or request['invocation_id'] != expected_invocation_id):
        raise ValueError('native port request scope or identity mismatch')
    completion_row = None if completion_event_id is None else _read(connections, completion_event_id, budget)
    completion = None if completion_row is None else completion_row['record']
    leaves = []
    leaf_rows = []
    complete, loss = completion is not None, False
    if completion is not None:
        variable = {'phase', 'record_id', 'observation', 'outcome', 'leaf_records', 'leaf_capture_failures'}
        if request['kind'] == 'original_retry_port_event_v1':
            variable.update(('retry_attempt_records', 'retry_attempt_count'))
        if request['kind'] == 'original_fetch_port_event_v1':
            variable.add('fetch_records')
        if request['kind'] == 'original_close_graph_event_v1':
            variable.update(('document_after', 'document_after_sha256', 'close_records',
                             'graph_capture_failures'))
        if (completion['kind'] not in _KINDS or completion['phase'] != 'completion'
                or canonical({k: v for k, v in request.items() if k not in variable})
                != canonical({k: v for k, v in completion.items() if k not in variable})):
            raise ValueError('native completion does not belong to the original request')
        start, end = (event['observation']['monotonic_ns'] for event in (request, completion))
        if start is not None and end is not None and end < start:
            raise ValueError('native observation completion precedes its request')
        loss = (completion['outcome']['status'].startswith('unsupported_')
                or completion['leaf_capture_failures'] > 0)
        for declaration in completion['leaf_records']:
            row = _read(connections, declaration['record_id'], budget)
            leaf = row['record'] if row is not None else None
            if row is not None:
                evidence = leaf.get('binding_evidence')
                if (row['record_sha256'] != declaration['record_sha256']
                        or type(evidence) is not dict or evidence.get('schema_version') != 3
                        or canonical(evidence.get('parent_port_request')) != canonical(request)):
                    raise ValueError('native leaf does not bind its exact pre-mutation port request')
            loss = loss or not declaration['queued'] or row is None
            complete = complete and row is not None and row['witness'] is not None
            leaf_rows.append(row)
            leaves.append({'record_id': declaration['record_id'],
                           'record_sha256': declaration['record_sha256'],
                           'queued': declaration['queued'],
                           'state': 'MISSING' if row is None else
                                    'PENDING' if row['witness'] is None else 'RECORDED'})
    rows = [request_row] + ([completion_row] if completion_row is not None else [])
    complete = complete and all(row['witness'] is not None for row in rows)
    bounds = []
    for row in rows:
        observed = row['record']['observation']['upper_ms']
        stored = row['witness']['available_by_ms'] if row['witness'] is not None else None
        if observed is not None and stored is not None:
            bounds.append(max(observed, stored))
    available = max(bounds) if complete and len(bounds) == 2 and not loss else None
    linked_bounds = list(bounds)
    for row in leaf_rows:
        original = row['record']['original_ack_upper_ms'] if row is not None else None
        stored = row['witness']['available_by_ms'] if row is not None and row['witness'] is not None else None
        if original is not None and stored is not None:
            linked_bounds.append(max(original, stored))
    linked_available = (max(linked_bounds) if complete and not loss
                        and len(linked_bounds) == 2 + len(leaf_rows) else None)
    budget.check()
    return {'request': request, 'completion': completion, 'leaf_records': leaves,
        'state': 'DATA_LOSS' if loss else 'RECORDED' if complete else
                 'UNFINISHED' if completion is None else 'PENDING',
        'observations_available_by_ms': available,
        'observations_available_at_cutoff': (available is not None
                                           and (cutoff_ms is None or available <= cutoff_ms)),
        'linked_evidence_available_by_ms': linked_available,
        'linked_evidence_available_at_cutoff': (linked_available is not None
                                              and (cutoff_ms is None or linked_available <= cutoff_ms)),
        'read_scope': 'caller_supplied_pinned_segments',
        'retained_namespace_completeness_verified': False,
        'original_first_ack_verified': False, 'full_private_io_coverage_verified': False,
        'source_authority_verified': False, 'account_truth_verified': False,
        'promotion_eligible': False}


def read_original_entry_feature(connection, request_event_id, completion_event_id=None, *,
                                expected_scope, expected_invocation_id, cutoff_ms=None, _budget=None):
    """Read only a real schema7 emitter pair; legacy packets gain no new times."""
    from trading.original_service_port_contract import ENTRY_FEATURE_KIND, ENTRY_FEATURE_SERVICE
    budget = _Budget() if _budget is None else _budget
    pair = read_private_port_pair(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _budget=budget)
    if pair is None:
        return None
    request = pair['request']
    if request['kind'] != ENTRY_FEATURE_KIND or request['request']['service'] != ENTRY_FEATURE_SERVICE:
        raise ValueError('entry feature reader requires its original schema7 emitter')
    connections = tuple(connection) if type(connection) in (list, tuple) else (connection,)
    row = _read(connections, request_event_id, budget)
    timing = request['predecision']
    available = pair['linked_evidence_available_by_ms']
    # Storage availability and the measured pre-call interval are independent.
    # An internally inconsistent observer cannot acquire timing authority.
    if timing['state'] == 'known' and (available is None or available < timing['decision_upper_ms']):
        available = None
    at_cutoff = available is not None and (cutoff_ms is None or available <= cutoff_ms)
    return {'state': pair['state'], 'request_event_id': request_event_id,
        'request_sha256': request['request']['sha256'], 'record_sha256': row['record_sha256'],
        'entry_id': request['request']['state_generation'], 'scope': request['scope'],
        'mode': request['scope']['mode'], 'invocation_id': request['invocation_id'],
        'decision_state': timing['state'], 'decision_lower_ms': timing['decision_lower_ms'],
        'decision_upper_ms': timing['decision_upper_ms'],
        'monotonic_before_ns': timing['monotonic_before_ns'], 'monotonic_after_ns': timing['monotonic_after_ns'],
        'witness_record_id': request_event_id, 'witness_record_sha256': row['record_sha256'],
        'available_by_ms': available, 'available_at_cutoff': at_cutoff,
        'record': request, 'witness': row['witness'], 'request': request,
        'completion': pair['completion'], 'pair': pair,
        'full_private_io_coverage_verified': False, 'source_authority_verified': False,
        'account_truth_verified': False, 'original_first_ack_verified': False,
        'promotion_eligible': False}
