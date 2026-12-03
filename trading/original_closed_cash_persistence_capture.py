"""Actual ClosedAnchor SQL persistence frames, separate from OPEN/legacy claims."""
import json
import sqlite3
import sys


def actual_closed_cash_database_frame(invocation, connection, caller_frame, *, recovery_read):
    from trading import original_runtime_capture as runtime
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_batch_plan import canonical
    if (type(recovery_read) is not bool or type(invocation) is not runtime._Invocation
            or not invocation.current() or not runtime._closed_cash_invocation_frame_current(invocation)
            or not runtime._closed_cash_entry_frame_current(invocation)):
        raise ValueError('actual original ClosedAnchor worker entry frame required')
    if recovery_read:
        if not runtime._closed_cash_history_frame_current(invocation):
            raise ValueError('actual original closed history helper frame required')
        if invocation.closed_cash_history_frame.reader_frame is not caller_frame:
            raise ValueError('closed history receipt differs from its held SQL reader frame')
    if type(connection) is not sqlite3.Connection or not connection.in_transaction:
        raise ValueError('actual original closed cash SQL transaction required')
    payload = json.loads(invocation.payload)
    if payload['caller_kind'] != 'private_closed_cash_maintenance':
        raise ValueError('closed cash persistence cannot borrow an OPEN/legacy caller')
    name = 'read_futrend_committed_closed_cash_events_db' if recovery_read else 'commit_futrend_closed_cash_events_db'
    function, frozen = _origin('core.database', name)
    local = caller_frame.f_locals
    if (caller_frame.f_code is not function.__code__ or caller_frame.f_globals is not function.__globals__
            or local.get('conn') is not connection or not frozen.matches(function)):
        raise ValueError('closed cash receipt lacks its executing original SQL body')
    frame = sys._getframe()
    for _ in range(128):
        if frame is caller_frame:
            break
        frame = frame.f_back
        if frame is None:
            raise ValueError('closed cash SQL frame is not executing on this thread')
    else:
        raise ValueError('closed cash SQL stack exceeds its bound')
    scope = {key: invocation.recorder.scope[key] for key in ('bot', 'mode', 'venue', 'account_scope')}
    facts, anchor = payload['caller_facts'], local.get('anchor')
    if (canonical(local.get('runtime_scope')) != canonical(scope)
            or scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE' or scope['venue'] != 'mexc'
            or invocation.recorder.scope['market_type'] != 'swap'
            or type(anchor) is not dict or canonical(anchor) != canonical(facts['anchor'])
            or facts['symbol'] != local.get('symbol', '') + '/USDT:USDT'
            or anchor['entry_id'] != local.get('entry_id')
            or anchor['anchor_payload_sha256'] != local.get('expected_anchor_sha256')
            or canonical(local['context']['anchor']) != canonical(anchor)
            or not recovery_read and local.get('status') != 'committed'):
        raise ValueError('closed cash SQL source scope/anchor/operation differs')
    return function


def bind_closed_cash_event_observation(invocation, connection, record_id, event, caller_frame, *, recovery_read):
    from trading import original_runtime_capture as runtime
    from trading.futrend_cash_batch_plan import canonical
    from trading.futrend_cash_event_schema import validate_event_record
    function = actual_closed_cash_database_frame(invocation, connection, caller_frame, recovery_read=recovery_read)
    event = validate_event_record(event)
    records = caller_frame.f_locals.get('records')
    if (type(record_id) is not int or record_id <= 0 or event['committed_record_id'] != record_id
            or type(records) is not list or not 1 <= len(records) <= 500
            or event['disposition'] != 'settlement_adjustment' or event['trade_id'] is not None):
        raise ValueError('closed receipt requires the actual standalone event inventory')
    matches = [row for row in records if row['committed_record_id'] == record_id]
    if len(matches) != 1 or canonical(matches[0]) != canonical(event):
        raise ValueError('closed receipt differs from the actual SQL operation record')
    service = 'database.read_existing_cash_event' if recovery_read else 'database.commit_inserted_cash_event'
    return runtime._bind(invocation, service, (record_id, event), event['entry_id'], function, caller_frame)
