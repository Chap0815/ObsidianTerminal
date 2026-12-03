"""Distinct actual ClosedAnchor caller/SDK frames, never an invented OPEN row."""
import json
import os
import threading

from trading.original_cash_worker_capture import (
    _same, _find, _on_stack, _unlocked_callsite, _CashPortFrame,
)

KIND = 'private_closed_cash_maintenance'
FAMILY = 'closed_cash_worker'


class _ClosedCashWorkerFrame:
    def __init__(self, host, args, kwargs, frame):
        from trading.native_training_qualification import _origin
        from trading.futrend_cash_worker import _worker_wrapper
        from trading.futures_reduce_fill_ledger import runtime_scope
        self.advance, self.advance_binding = _origin('trading.futrend_cash_maintenance', 'advance_futrend_cash_maintenance')
        self.native = frame.f_locals.get('use_native') is True
        if self.native:
            self.entry, self.entry_binding = _origin('trading.futrend_native_terminal_late_maintenance', '_advance_futrend_native_closed_cash_anchor')
            self.anchor_validator, self.anchor_validator_binding = _origin('core.futrend_native_terminal_v1', 'validate_native_terminal_anchor_data')
        else:
            self.entry, self.entry_binding = _origin('trading.futrend_closed_cash_maintenance', '_advance_futrend_closed_cash_anchor')
        self.loop, self.loop_binding = _origin('core.futures_bot_reconcile', 'FuturesReconcileMixin._reconcile_loop')
        self.host, self.args, self.kwargs, self.frame = host, tuple(args), dict(kwargs), frame
        self.loop_frame = frame.f_back
        self.thread, self.process = threading.get_ident(), os.getpid()
        self.wrapper = _worker_wrapper(host)
        self.scope = runtime_scope(host)
        if self.loop_frame is None:
            raise ValueError('closed cash worker lacks its original reconcile caller')
        _unlocked_callsite(frame, self.advance, 'invoke_original')
        _unlocked_callsite(self.loop_frame, self.loop, 'advance_futrend_cash_maintenance')
        if not self.matches():
            raise ValueError('closed cash worker has another original anchor/caller/scope')

    def matches(self):
        from trading import original_runtime_capture as runtime
        from trading.futrend_cash_worker import _worker_wrapper
        from trading.futures_reduce_fill_ledger import runtime_scope
        from trading.original_persistence_receipts import digest
        local, loop = self.frame.f_locals, self.loop_frame.f_locals
        if (len(self.args) != 3 or self.kwargs or type(self.args[2]) is not dict):
            return False
        anchor = self.args[2]
        if type(self.native) is not bool:
            return False
        if self.native:
            if (local.get('use_native') is not True
                    or local.get('_advance_futrend_native_closed_cash_anchor') is not self.entry
                    or self.anchor_validator.__globals__.get('validate_native_terminal_anchor_data') is not self.anchor_validator
                    or not self.anchor_validator_binding.matches(self.anchor_validator)):
                return False
            self.anchor_validator({key:value for key,value in anchor.items() if key != 'anchor_id'})
            if not self.anchor_validator_binding.matches(self.anchor_validator):
                return False
        return ((threading.get_ident(), os.getpid()) == (self.thread, self.process)
            and _on_stack(self.frame) and _on_stack(self.loop_frame)
            and self.frame.f_code is self.advance.__code__ and self.frame.f_globals is self.advance.__globals__
            and self.loop_frame.f_code is self.loop.__code__ and self.loop_frame.f_globals is self.loop.__globals__
            and self.frame.f_back is self.loop_frame
            and local.get('host') is self.host and loop.get('self') is self.host
            and type(local.get('max_entries')) is int and local['max_entries'] == 1
            and local.get('invoke_original') is runtime.invoke_original
            and loop.get('advance_futrend_cash_maintenance') is self.advance
            and self.args[0] is self.host and self.args[1] == local.get('symbol')
            and self.args[2] is local.get('selected' if self.native else 'anchor')
            and type(anchor.get('anchor_id')) is int and anchor['anchor_id'] > 0
            and anchor.get('symbol') == self.args[1] and anchor.get('position_type') == 'LONG'
            and type(anchor.get('entry_id')) is str and bool(anchor['entry_id'])
            and anchor.get('scope_sha256') == digest(self.scope)
            and self.advance_binding.matches(self.advance) and self.entry_binding.matches(self.entry)
            and self.loop_binding.matches(self.loop) and _worker_wrapper(self.host) is self.wrapper
            and _same(runtime_scope(self.host), self.scope))


def closed_cash_invocation_frame_current(invocation):
    from trading import original_runtime_capture as runtime
    from trading.original_persistence_receipts import _RUNTIME
    try:
        if (type(invocation) is not runtime._Invocation or _RUNTIME.get() is not invocation
                or type(invocation.recorder) is not runtime.RuntimeCapture
                or threading.get_ident() != invocation.thread_id
                or not runtime.RuntimeCapture._owner_matches(invocation.recorder)):
            return False
        guard = getattr(invocation, 'closed_cash_worker_frame', None)
        if type(guard) is not _ClosedCashWorkerFrame or guard.host is not invocation.recorder.owner or not guard.matches():
            return False
        payload = json.loads(invocation.payload)
        scope = invocation.recorder.scope
        return (payload['caller_kind'] == KIND and scope['bot'] == 'FUTREND' and scope['mode'] == 'LIVE'
            and scope['market_type'] == 'swap' and invocation.caller.function is guard.entry
            and invocation.caller.matches(guard.entry)
            and payload['caller_facts']['symbol'] == guard.args[1]+'/USDT:USDT'
            and _same(payload['caller_facts']['anchor'], guard.args[2])
            and _same({key:scope[key] for key in ('bot', 'mode', 'venue', 'account_scope')}, guard.scope))
    except Exception:
        return False


def closed_cash_entry_frame_current(invocation):
    if not closed_cash_invocation_frame_current(invocation):
        return False
    guard = invocation.closed_cash_worker_frame
    if guard.native is not False:
        return False  # Legacy History/SQL-ACK receivers never borrow a Native entry.
    try:
        frame = _find(guard.entry)
    except ValueError:
        return False
    local = frame.f_locals
    return (local.get('host') is guard.host and local.get('symbol') == guard.args[1]
            and local.get('expected_anchor') is guard.args[2])


def native_closed_cash_invocation_frame_current(invocation):
    return (closed_cash_invocation_frame_current(invocation)
        and invocation.closed_cash_worker_frame.native is True)


def native_closed_cash_entry_frame_current(invocation):
    if not native_closed_cash_invocation_frame_current(invocation):
        return False
    guard = invocation.closed_cash_worker_frame
    try:
        frame = _find(guard.entry)
    except ValueError:
        return False
    local = frame.f_locals
    return (local.get('host') is guard.host and local.get('symbol') == guard.args[1]
        and local.get('expected_anchor') is guard.args[2])


class _NativeClosedCashPortFrame(_CashPortFrame):
    """Only the explicit NativeAnchor/stream profile, never legacy SQL ACKs."""
    pass


class _ClosedCashPortFrame(_CashPortFrame):
    """Legacy-only closed source profile over the existing I/O frame logic."""
    pass


def closed_source_subject_current(port, payload, adapter):
    from trading.original_persistence_receipts import digest
    snapshot = port.snapshot
    expected = {'schema', 'kind', 'scope', 'anchor', 'entry_identity', 'closing_plan',
        'retained_payments', 'bookings', 'events', 'bookings_sha256', 'events_sha256'}
    if (type(snapshot) is not dict or set(snapshot) != expected
            or snapshot.get('kind') != 'actual_futrend_closed_cash_source_snapshot_v1'
            or not _same(snapshot['anchor'], payload['caller_facts']['anchor'])):
        return False
    anchor = snapshot['anchor']
    binding = adapter.get('source_binding')
    return (anchor.get('entry_id') == snapshot['entry_identity'].get('entry_id')
        and anchor.get('scope_sha256') == digest(invocation_scope(port.session.invocation))
        and snapshot['closing_plan']['header']['remaining_contracts'] == 0
        and adapter.get('remaining') == 0 and type(binding) is dict
        and binding.get('kind') == 'original_futrend_closed_cash_source_facts_v1'
        and binding.get('anchor_id') == anchor.get('anchor_id')
        and binding.get('anchor_payload_sha256') == anchor.get('anchor_payload_sha256')
        and binding.get('closing_plan_sha256') == anchor.get('closing_plan_sha256')
        and binding.get('snapshot_bookings_sha256') == snapshot['bookings_sha256']
        and binding.get('snapshot_events_sha256') == snapshot['events_sha256'])


def invocation_scope(invocation):
    return invocation.closed_cash_worker_frame.scope


def native_closed_source_subject_current(port, payload, adapter):
    from trading.original_persistence_receipts import digest
    from trading.futures_physical_close_pending import FIELD, validate_physical_pending
    from trading.futrend_cash_batch_plan import physical_set_sha256
    snapshot = port.snapshot
    if (not native_closed_cash_entry_frame_current(port.session.invocation)
            or port.session.family != 'native_closed_cash_worker'
            or adapter.get('wire_capture') is not True or adapter.get('native_stream') is not True
            or type(snapshot) is not dict or set(snapshot) != {
                'schema','kind','scope','anchor','entry_identity','producer_row','bookings',
                'bookings_sha256','events_sha256','event_sequence','prefix_epoch','schema_cookie'}
            or type(snapshot['schema']) is not int or snapshot['schema'] != 4
            or snapshot['kind'] != 'actual_futrend_native_closed_cash_source_snapshot_v1'
            or not _same(snapshot['anchor'], payload['caller_facts']['anchor'])):
        return False
    anchor = snapshot['anchor'];row = snapshot['producer_row']
    if type(row) is not dict or type(row.get(FIELD)) is not dict:
        return False
    scope = invocation_scope(port.session.invocation)
    carrier = validate_physical_pending(row[FIELD], row=row, bot_name='FUTREND',
        mode_is_sim=False, symbol=anchor['symbol'], runtime_scope=scope)
    binding = adapter.get('source_binding')
    return (anchor['entry_id'] == snapshot['entry_identity'].get('entry_id')
        and anchor['scope_sha256'] == digest(scope)
        and carrier['entry_id'] == anchor['entry_id'] and carrier['remaining_contracts'] == 0
        and carrier['physical_revision'] == anchor['terminal_physical_revision']
        and physical_set_sha256(carrier) == anchor['physical_set_sha256']
        and _same(snapshot['entry_identity'], anchor['entry_identity'])
        and snapshot['bookings_sha256'] == anchor['bookings_sha256']
        and adapter.get('remaining') == 0 and type(binding) is dict
        and _same(binding, dict(kind='original_futrend_native_closed_cash_source_facts_v1',
            anchor_id=anchor['anchor_id'], anchor_payload_sha256=anchor['anchor_payload_sha256'],
            publication_sha256=anchor['publication_sha256'],
            snapshot_bookings_sha256=snapshot['bookings_sha256'],
            snapshot_events_sha256=snapshot['events_sha256'])))
