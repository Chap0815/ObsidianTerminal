"""Actual cash SQL frame bindings; optional capture never gates economic SQL.

Requires the separately reviewed original cash-worker invocation guard. Missing
worker/source closure fails capture closed, without inventing a caller Context.
"""
import json
import sqlite3
import sys


def _actual_cash_database_frame(invocation, connection, caller_frame, *, reader=False):
    from trading import original_runtime_capture as runtime
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_batch_plan import canonical
    if (type(invocation) is not runtime._Invocation or not invocation.current()
            or not runtime._cash_invocation_frame_current(invocation)
            or not runtime._cash_entry_frame_current(invocation)):
        raise ValueError('actual original cash-worker invocation required')
    if type(connection) is not sqlite3.Connection or not connection.in_transaction:
        raise ValueError('actual original cash SQLite transaction required')
    payload = json.loads(invocation.payload)
    if payload['caller_kind'] != 'private_cash_maintenance':
        raise ValueError('cash persistence cannot borrow another invocation kind')
    name = 'read_futrend_committed_cash_record_db' if reader else 'commit_futrend_cash_record_db'
    function, frozen = _origin('core.database', name)
    if (caller_frame.f_code is not function.__code__
            or caller_frame.f_globals is not function.__globals__
            or caller_frame.f_locals.get('conn') is not connection
            or not frozen.matches(function)):
        raise ValueError('cash persistence lacks its actual current original SQL frame')
    current, found = sys._getframe(), False
    for _ in range(128):
        if current is caller_frame:
            found = True
            break
        current = current.f_back
        if current is None:
            break
    if not found:
        raise ValueError('cash persistence SQL frame is not executing on this thread')
    local = caller_frame.f_locals
    scope = {key: invocation.recorder.scope[key] for key in ('bot', 'mode', 'venue', 'account_scope')}
    context = local.get('context')
    facts = payload['caller_facts']
    if (canonical(local.get('runtime_scope')) != canonical(scope)
            or scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE'
            or invocation.recorder.scope['market_type'] != 'swap'
            or facts['symbol'] != local.get('symbol', '') + '/USDT:USDT'
            or type(context) is not dict
            or context['carrier']['entry_id'] != facts['row'].get('entry_id')
            or canonical(context['ready']) != canonical(local.get('ready'))
            or canonical(context['actual']['carrier']) != canonical(context['carrier'])):
        raise ValueError('cash SQL frame scope/generation/WAL differs from original worker')
    return function


def bind_cash_trade_commit(invocation, connection, trade_id, trade, caller_frame):
    from trading import original_runtime_capture as runtime
    from trading.futrend_cash_batch_plan import canonical, TRADE_FIELDS
    function = _actual_cash_database_frame(invocation, connection, caller_frame)
    local = caller_frame.f_locals
    if (type(trade_id) is not int or trade_id <= 0 or trade_id != local.get('trade_id')
            or type(trade) is not dict or set(trade) != {'id', *TRADE_FIELDS}
            or trade['id'] != trade_id or local['ready']['kind'] != 'trade'
            or canonical({key: trade[key] for key in TRADE_FIELDS}) != canonical(local.get('payload'))
            or canonical(local['payload']) != canonical(local['ready']['payload'])):
        raise ValueError('cash trade receipt differs from the actual new original INSERT')
    return runtime._bind(invocation, 'database.commit_inserted_trade', (trade_id, trade),
        trade['entry_id'], function, caller_frame)


def bind_cash_event_commit(invocation, connection, record_id, event, caller_frame):
    from trading import original_runtime_capture as runtime
    from trading.futrend_cash_batch_plan import canonical
    from trading.futrend_cash_event_schema import validate_event_record
    function = _actual_cash_database_frame(invocation, connection, caller_frame)
    event = validate_event_record(event)
    inserted = caller_frame.f_locals.get('event_rows')
    if (type(record_id) is not int or record_id <= 0 or event['committed_record_id'] != record_id
            or type(inserted) is not list or not 1 <= len(inserted) <= 500):
        raise ValueError('cash event receipt lacks its original INSERT inventory')
    matched = [row for row in inserted if row['committed_record_id'] == record_id]
    if len(matched) != 1 or canonical(matched[0]) != canonical(event):
        raise ValueError('cash event receipt differs from the actual new original INSERT')
    return runtime._bind(invocation, 'database.commit_inserted_cash_event', (record_id, event),
        event['entry_id'], function, caller_frame)


def bind_cash_trade_read(invocation, connection, trade_id, trade, dedup_read, caller_frame):
    from trading import original_runtime_capture as runtime
    from trading.futrend_cash_batch_plan import canonical, TRADE_FIELDS
    function = _actual_cash_database_frame(invocation, connection, caller_frame, reader=True)
    local = caller_frame.f_locals
    if (type(trade_id) is not int or trade_id <= 0 or type(trade) is not dict
            or set(trade) != {'id', *TRADE_FIELDS} or trade['id'] != trade_id
            or local['ready']['kind'] != 'trade' or canonical(local.get('trade')) != canonical(trade)
            or canonical({key: trade[key] for key in TRADE_FIELDS}) != canonical(local['ready']['payload'])
            or dedup_read.get('lookup_kind') != 'futrend_cash_wal_exact_payload'
            or dedup_read.get('original_insert_ack_verified') is not False):
        raise ValueError('cash recovery receipt differs from exact actual retained WAL trade')
    return runtime._bind(invocation, 'database.read_existing_trade', (trade_id, trade, dedup_read),
        trade['entry_id'], function, caller_frame)


def bind_cash_event_read(invocation, connection, record_id, event, caller_frame):
    from trading import original_runtime_capture as runtime
    from trading.futrend_cash_batch_plan import canonical
    from trading.futrend_cash_event_schema import validate_event_record
    function = _actual_cash_database_frame(invocation, connection, caller_frame, reader=True)
    event = validate_event_record(event)
    retained = caller_frame.f_locals.get('associated')
    if (type(record_id) is not int or record_id <= 0 or event['committed_record_id'] != record_id
            or type(retained) is not list or not 1 <= len(retained) <= 500):
        raise ValueError('cash recovery receipt lacks its actual retained allocation inventory')
    matches = [row for row in retained if row['committed_record_id'] == record_id]
    if len(matches) != 1 or canonical(matches[0]) != canonical(event):
        raise ValueError('cash recovery receipt differs from actual original retained event')
    return runtime._bind(invocation, 'database.read_existing_cash_event', (record_id, event),
        event['entry_id'], function, caller_frame)
