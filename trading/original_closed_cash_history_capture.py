"""Exact current ClosedAnchor history helper; no account or ACK authority."""
import json

from trading.original_cash_worker_capture import _find, _on_stack, _same, _unlocked_callsite
from trading.original_closed_cash_worker_capture import closed_cash_entry_frame_current


class _ClosedCashHistoryFrame:
    def __init__(self, invocation):
        from trading.native_training_qualification import _origin
        from trading.original_persistence_receipts import canonical

        self.invocation = invocation
        self.worker = invocation.closed_cash_worker_frame
        self.helper, self.helper_binding = _origin(
            'trading.futrend_closed_cash_maintenance', '_observe_futrend_closed_cash_batch')
        self.reader, self.reader_binding = _origin(
            'core.database', 'read_futrend_committed_closed_cash_events_db')
        self.helper_frame = _find(self.helper)
        self.reader_frame = _find(self.reader)
        self.entry_frame = _find(self.worker.entry)
        _unlocked_callsite(self.entry_frame, self.worker.entry, '_observe_futrend_closed_cash_batch')
        _unlocked_callsite(self.helper_frame, self.helper, 'read_futrend_committed_closed_cash_events_db')
        local = self.helper_frame.f_locals
        self.anchor = canonical(local.get('anchor'))
        self.scope = canonical(local.get('scope'))
        self.snapshot = canonical(local.get('snapshot'))
        self.guards = canonical(local.get('guards'))
        self.reference = canonical(local.get('reference'))
        if not self.matches():
            raise ValueError('closed history lacks its original helper/entry/read binding')

    def matches(self):
        from trading.original_persistence_receipts import canonical

        invocation = self.invocation
        if (not closed_cash_entry_frame_current(invocation)
                or invocation.closed_cash_worker_frame is not self.worker
                or not all(_on_stack(frame) for frame in (
                    self.helper_frame, self.reader_frame, self.entry_frame))
                or self.helper_frame.f_back is not self.entry_frame
                or self.reader_frame.f_back is not self.helper_frame
                or not self.helper_binding.matches(self.helper)
                or not self.reader_binding.matches(self.reader)
                or self.helper_frame.f_code is not self.helper.__code__
                or self.helper_frame.f_globals is not self.helper.__globals__
                or self.reader_frame.f_code is not self.reader.__code__
                or self.reader_frame.f_globals is not self.reader.__globals__
                or self.entry_frame.f_globals.get('_observe_futrend_closed_cash_batch') is not self.helper):
            return False
        payload = json.loads(invocation.payload)
        facts = payload['caller_facts']
        local, entry, reader = (self.helper_frame.f_locals, self.entry_frame.f_locals,
            self.reader_frame.f_locals)
        anchor, scope = local.get('anchor'), local.get('scope')
        snapshot, guards, reference = (local.get('snapshot'), local.get('guards'), local.get('reference'))
        if (local.get('host') is not self.worker.host or entry.get('host') is not self.worker.host
                or local.get('symbol') != self.worker.args[1]
                or local.get('read_futrend_committed_closed_cash_events_db') is not self.reader
                or scope is not entry.get('scope') or not _same(scope, self.worker.scope)
                or not _same(anchor, facts['anchor'])
                or any(canonical(value) != frozen for value, frozen in (
                    (anchor, self.anchor), (scope, self.scope), (snapshot, self.snapshot),
                    (guards, self.guards), (reference, self.reference)))):
            return False
        if (type(snapshot) is not dict or set(snapshot) != {
                'schema', 'kind', 'scope', 'anchor', 'events_sha256'}
                or type(snapshot['schema']) is not int or snapshot['schema'] != 1
                or snapshot['kind'] != 'actual_futrend_closed_cash_witness_snapshot_v1'
                or not _same(snapshot['scope'], scope) or not _same(snapshot['anchor'], anchor)
                or type(guards) is not dict or set(guards) != {
                    'runtime_scope', 'symbol', 'entry_id', 'expected_anchor_sha256', 'expected_events_sha256'}
                or not _same(guards, dict(runtime_scope=scope, symbol=local['symbol'],
                    entry_id=anchor['entry_id'], expected_anchor_sha256=anchor['anchor_payload_sha256'],
                    expected_events_sha256=snapshot['events_sha256']))
                or type(reference) is not dict or set(reference) != {
                    'plan_sha256', 'batch_sha256', 'last_event_record_id'}
                or type(reference['last_event_record_id']) is not int
                or not 0 < reference['last_event_record_id'] < 2**63):
            return False
        for name in ('plan_sha256', 'batch_sha256'):
            value = reference[name]
            if (type(value) is not str or len(value) != 64
                    or any(character not in '0123456789abcdef' for character in value)):
                return False
        return (_same(reader.get('runtime_scope'), scope)
            and reader.get('symbol') == local['symbol']
            and reader.get('entry_id') == anchor['entry_id']
            and reader.get('expected_anchor_sha256') == anchor['anchor_payload_sha256']
            and reader.get('plan_sha256') == reference['plan_sha256']
            and reader.get('batch_sha256') == reference['batch_sha256'])


def closed_cash_history_frame_current(invocation):
    """Hold the same genuine helper/read frame through receipt PRE and ACK."""
    try:
        if not closed_cash_entry_frame_current(invocation):
            return False
        guard = getattr(invocation, 'closed_cash_history_frame', None)
        if guard is None:
            guard = _ClosedCashHistoryFrame(invocation)
            invocation.closed_cash_history_frame = guard
        return (type(guard) is _ClosedCashHistoryFrame and guard.invocation is invocation
            and guard.matches())
    except Exception:
        return False
