"""Exact original cash-worker frames; DATA/capture continuity grants no authority."""
import ast
import dis
import json
import os
from pathlib import Path
import sys
import threading
from types import CodeType, FunctionType, MappingProxyType, MethodType


KIND = 'private_cash_maintenance'
FAMILY = 'cash_worker'
SDK_ROLES = frozenset(('exchange.request_position_activity', 'exchange.request_position_funding'))
BUDGET_ENDPOINTS = frozenset(('position_activity_read', 'fetch_funding_history', 'fetch_account_uid'))


def _same(a, b):
    from trading.original_persistence_receipts import canonical
    return canonical(a) == canonical(b)


def _on_stack(frame):
    current = sys._getframe()
    try:
        for _ in range(128):
            if current is frame:
                return True
            current = current.f_back
            if current is None:
                break
        return False
    finally:
        del current


def _find(function, *, nested=None):
    code = function.__code__
    if nested is not None:
        matches = [value for value in code.co_consts
                   if type(value) is CodeType and value.co_name == nested]
        if len(matches) != 1:
            raise ValueError('cash source lacks its unique concrete nested leaf')
        code = matches[0]
    current, found = sys._getframe(), None
    try:
        for _ in range(128):
            if current.f_code is code and current.f_globals is function.__globals__:
                if found is not None:
                    raise ValueError('cash source frame is ambiguous')
                found = current
            current = current.f_back
            if current is None:
                break
        if found is None:
            raise ValueError('cash source lacks its actual executing original frame')
        return found
    finally:
        del current


def _unlocked_callsite(frame, function, callee):
    """Prove the actual suspended direct call is outside lexical with blocks."""
    if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
        raise ValueError('cash worker callsite belongs to another loaded function')
    source = Path(function.__code__.co_filename)
    with source.open('rb') as stream:
        raw = stream.read(2 * 1024 * 1024 + 1)
    if len(raw) > 2 * 1024 * 1024:
        raise ValueError('cash callsite source exceeds original source bound')
    tree = ast.parse(raw, filename=str(source))
    roots = [node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
             and node.name == function.__name__ and node.lineno == function.__code__.co_firstlineno]
    if len(roots) != 1:
        raise ValueError('cash worker callsite has no unique original function body')
    instructions = [instruction for instruction in dis.get_instructions(frame.f_code, show_caches=True)
                    if instruction.offset == frame.f_lasti]
    if len(instructions) != 1:
        raise ValueError('cash worker callsite instruction is unavailable')
    position = instructions[0].positions
    if position.lineno is None or position.end_lineno is None:
        raise ValueError('cash worker callsite lacks source positions')
    matches = []

    def walk(node, held=False):
        if node is not roots[0] and isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            return
        held = held or isinstance(node, (ast.With, ast.AsyncWith))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == callee:
            lower = (node.lineno, node.col_offset)
            upper = (node.end_lineno, node.end_col_offset)
            if lower <= (position.lineno, position.col_offset) and (position.end_lineno, position.end_col_offset) <= upper:
                matches.append((node, held))
        for child in ast.iter_child_nodes(node):
            walk(child, held)

    walk(roots[0])
    if len(matches) != 1 or matches[0][1]:
        raise ValueError('cash worker direct dispatch is missing, ambiguous or inside a with block')


class _CashWorkerFrame:
    """One real per-entry call retained beneath the real existing reconcile loop."""
    def __init__(self, host, args, kwargs, frame):
        from trading.native_training_qualification import _origin
        from trading.futrend_cash_worker import _worker_wrapper
        from trading.futures_reduce_fill_ledger import runtime_scope
        self.advance, self.advance_binding = _origin('trading.futrend_cash_maintenance', 'advance_futrend_cash_maintenance')
        self.entry, self.entry_binding = _origin('trading.futrend_cash_maintenance', '_advance_futrend_cash_entry')
        self.loop, self.loop_binding = _origin('core.futures_bot_reconcile', 'FuturesReconcileMixin._reconcile_loop')
        self.host, self.args, self.kwargs, self.frame = host, tuple(args), dict(kwargs), frame
        self.loop_frame = frame.f_back
        self.thread, self.process = threading.get_ident(), os.getpid()
        self.wrapper = _worker_wrapper(host)
        self.scope = runtime_scope(host)
        if self.loop_frame is None:
            raise ValueError('cash worker has no existing original reconcile caller')
        _unlocked_callsite(frame, self.advance, 'invoke_original')
        _unlocked_callsite(self.loop_frame, self.loop, 'advance_futrend_cash_maintenance')
        if not self.matches():
            raise ValueError('cash worker arguments/owner/scope/original callers differ')

    def matches(self):
        from trading import original_runtime_capture as runtime
        from trading.futrend_cash_worker import _worker_wrapper
        from trading.futures_reduce_fill_ledger import runtime_scope
        local, loop = self.frame.f_locals, self.loop_frame.f_locals
        return ((threading.get_ident(), os.getpid()) == (self.thread, self.process)
            and _on_stack(self.frame) and _on_stack(self.loop_frame)
            and self.frame.f_code is self.advance.__code__ and self.frame.f_globals is self.advance.__globals__
            and self.loop_frame.f_code is self.loop.__code__ and self.loop_frame.f_globals is self.loop.__globals__
            and self.frame.f_back is self.loop_frame
            and local.get('host') is self.host and loop.get('self') is self.host
            and type(local.get('max_entries')) is int and local['max_entries'] == 1
            and local.get('invoke_original') is runtime.invoke_original
            and loop.get('advance_futrend_cash_maintenance') is self.advance
            and len(self.args) == 3 and not self.kwargs
            and self.args[0] is self.host and self.args[1] == local.get('symbol')
            and self.args[2] is local.get('row')
            and self.advance_binding.matches(self.advance) and self.entry_binding.matches(self.entry)
            and self.loop_binding.matches(self.loop) and _worker_wrapper(self.host) is self.wrapper
            and _same(runtime_scope(self.host), self.scope))


def _cash_invocation_frame_current(invocation):
    """Do not recurse through invocation.current: this is its cash PRE/ACK guard."""
    from trading import original_runtime_capture as runtime
    from trading.original_persistence_receipts import _RUNTIME
    if (type(invocation) is not runtime._Invocation or _RUNTIME.get() is not invocation
            or type(invocation.recorder) is not runtime.RuntimeCapture
            or threading.get_ident() != invocation.thread_id
            or not runtime.RuntimeCapture._owner_matches(invocation.recorder)):
        return False
    guard = getattr(invocation, 'cash_worker_frame', None)
    if type(guard) is not _CashWorkerFrame or guard.host is not invocation.recorder.owner or not guard.matches():
        return False
    payload = json.loads(invocation.payload)
    scope = invocation.recorder.scope
    return (payload['caller_kind'] == KIND and scope['bot'] == 'FUTREND' and scope['mode'] == 'LIVE'
        and scope['market_type'] == 'swap' and invocation.caller.function is guard.entry
        and invocation.caller.matches(guard.entry)
        and payload['caller_facts']['symbol'] == guard.args[1] + '/USDT:USDT'
        and _same(payload['caller_facts']['row'], guard.args[2])
        and _same({key:scope[key] for key in ('bot','mode','venue','account_scope')}, guard.scope))


def cash_invocation_frame_current(invocation):
    # Capture loss must never mask a native primary error or leak its ContextVar.
    try:
        return _cash_invocation_frame_current(invocation)
    except Exception:
        return False


def cash_entry_frame_current(invocation):
    """Persistence/SDK leaves additionally require the actual entry body on stack."""
    if not cash_invocation_frame_current(invocation):
        return False
    guard=invocation.cash_worker_frame
    try:
        frame=_find(guard.entry)
    except ValueError:
        return False
    local=frame.f_locals
    return (local.get('host') is guard.host and local.get('symbol')==guard.args[1]
            and local.get('expected_row') is guard.args[2])


class _CashPortFrame:
    """Actual adapter + collector + raw current-thread SDK/admission bindings."""
    def __init__(self, session, service, function, args, kwargs):
        from trading.native_training_qualification import _origin
        self.session, self.service, self.function = session, service, function
        self.args, self.kwargs = tuple(args), dict(kwargs)
        self.adapter, self.adapter_binding = _origin('trading.futrend_cash_sources', 'collect_futrend_cash_sources')
        self.subject, self.subject_binding = _origin('trading.futrend_cash_sources', '_validated_cash_source_subject')
        nested = ('leaf' if service in SDK_ROLES else 'consume' if service == 'service.try_consume_api_call'
                  else 'record_error' if service == 'service.record_api_error' else 'exchange_interval')
        self.frame = _find(self.adapter, nested=nested)
        self.adapter_frame = _find(self.adapter)
        self.collector = self.collector_binding = self.collector_frame = self.read_frame = None
        if service == 'exchange.request_position_activity':
            self.collector, self.collector_binding = _origin('trading.position_activity_v2', 'collect_position_activity_v2')
            reader, self.reader_binding = _origin('trading.position_activity', '_Reads.request')
            self.collector_frame, self.read_frame = _find(self.collector), _find(reader)
        elif service == 'exchange.request_position_funding':
            self.collector, self.collector_binding = _origin('trading.position_funding', 'collect_position_funding')
            self.collector_frame = _find(self.collector)
            self.read_frame = _find(self.collector, nested='read_page')
        self.binding = self.adapter_frame.f_locals.get('binding')
        self.snapshot = self.adapter_frame.f_locals.get('snapshot')
        if type(self) is _CurrentCashStreamPortFrame:
            self.source20, self.source20_binding = _origin(
                'trading.futrend_cash_maintenance', 'collect_and_enrich_futrend_cash_sources')
            self.stream, self.stream_binding = _origin(
                'trading.futrend_cash_sources', 'collect_futrend_cash_sources_stream')
            self.source20_frame, self.stream_frame = _find(self.source20), _find(self.stream)
        if not self.matches():
            raise ValueError('cash source lacks its original adapter/collector/worker binding')

    def matches(self):
        from trading.futrend_cash_worker import require_current_worker_request
        from trading.futrend_cash_sources import _require_idle_thread_database
        from trading.original_service_dto import encode_service_response
        from bot_utils.api_budget import ApiCallReservation
        invocation = self.session.invocation
        from trading.original_closed_cash_worker_capture import (
            _ClosedCashPortFrame,closed_cash_entry_frame_current,closed_source_subject_current,invocation_scope,
            _NativeClosedCashPortFrame,native_closed_cash_entry_frame_current,native_closed_source_subject_current)
        if type(self) is _CashPortFrame:
            entry_current=cash_entry_frame_current(invocation)
            actual_scope=getattr(getattr(invocation,'cash_worker_frame',None),'scope',None)
        elif type(self) is _CurrentCashStreamPortFrame:
            entry_current=current_cash_stream_entry_frame_current(invocation)
            actual_scope=getattr(getattr(invocation,'cash_worker_frame',None),'scope',None)
        elif type(self) is _ClosedCashPortFrame:
            entry_current=closed_cash_entry_frame_current(invocation)
            actual_scope=invocation_scope(invocation) if entry_current else None
        elif type(self) is _NativeClosedCashPortFrame:
            entry_current=native_closed_cash_entry_frame_current(invocation)
            actual_scope=invocation_scope(invocation) if entry_current else None
        else:
            return False
        if not entry_current or not _on_stack(self.frame) or not _on_stack(self.adapter_frame):
            return False
        local, adapter = self.frame.f_locals, self.adapter_frame.f_locals
        payload = json.loads(invocation.payload)
        symbol = payload['caller_facts']['symbol']
        if (not self.adapter_binding.matches(self.adapter) or not self.subject_binding.matches(self.subject)
                or adapter.get('host') is not self.session.host or adapter.get('snapshot') is not self.snapshot
                or self.binding is not adapter.get('binding') or self.binding.symbol_full != symbol
                or type(self.snapshot) is not dict
                or not _same(self.snapshot.get('scope'),actual_scope)):
            return False
        if type(self) is _CashPortFrame:
            if ((self.snapshot.get('schema'),self.snapshot.get('kind')) not in (
                        (1,'original_futrend_cash_sql_snapshot_v1'),(2,'original_futrend_cash_sql_snapshot_v2'))
                    or self.snapshot.get('row',{}).get('entry_id')!=payload['caller_facts']['row'].get('entry_id')):
                return False
        elif type(self) is _CurrentCashStreamPortFrame:
            if not _current_cash_stream_subject_current(self,payload,adapter):
                return False
        elif type(self) is _NativeClosedCashPortFrame:
            if not native_closed_source_subject_current(self,payload,adapter):
                return False
        elif not closed_source_subject_current(self,payload,adapter):
            return False
        require_current_worker_request(self.session.host, self.binding)
        _require_idle_thread_database()
        if self.service in SDK_ROLES:
            if local.get('host') is not self.session.host or local.get('binding') is not self.binding:
                return False
            return self._sdk(local, adapter, ApiCallReservation, encode_service_response)
        if self.service == 'service.try_consume_api_call':
            return (len(self.args) == 1 and self.args[0] in BUDGET_ENDPOINTS
                and self.args[0] == local.get('endpoint') and _same(local.get('kwargs'), self.kwargs)
                and self.kwargs == {'return_reservation': True}
                and self.function is local.get('try_consume_api_call'))
        if self.service == 'service.record_api_error':
            if len(self.args) != 2 or self.kwargs or self.args[0] not in BUDGET_ENDPOINTS:
                return False
            reservation = self.args[1]
            cached = self.session.reservation_views.get(id(reservation))
            return (local.get('endpoint') == self.args[0] and local.get('reservation') is reservation
                and self.function is local.get('record_api_error') and type(reservation) is ApiCallReservation
                and cached is not None and cached[0] is reservation
                and _same(cached[1], encode_service_response('service.try_consume_api_call', reservation)))
        return (self.service == 'clock.availability_time_interval_ms' and not self.args and not self.kwargs
            and self.function is local.get('availability_time_interval_ms'))

    def _sdk(self, local, adapter, reservation_type, encode):
        from trading.original_closed_cash_worker_capture import _ClosedCashPortFrame, _NativeClosedCashPortFrame
        from trading.native_training_qualification import _origin
        request_function, request_binding = _origin('ccxt.base.exchange', 'Exchange.request')
        if (len(self.args) != 4 or type(self.args[3]) is not dict
                or not _on_stack(self.collector_frame) or not _on_stack(self.read_frame)
                or not self.collector_binding.matches(self.collector)
                or type(self.function) is not MethodType or self.function.__self__ is not self.binding.client
                or self.function.__func__ is not request_function or not request_binding.matches(request_function)
                or adapter.get('request_function') is not request_function
                or local.get('target') is not self.function or local.get('role') != self.service
                or not _same(local.get('args'), self.args) or not _same(local.get('kwargs'), self.kwargs)):
            return False
        collector, read = self.collector_frame.f_locals, self.read_frame.f_locals
        if (collector.get('exchange') is not self.binding.client
                or collector.get('consume_call') is not adapter.get('consume')
                or collector.get('record_error') is not adapter.get('record_error')
                or collector.get('invoke_leaf') is not adapter.get('leaf')):
            return False
        reservation = read.get('reservation')
        cached = self.session.reservation_views.get(id(reservation))
        if (type(reservation) is not reservation_type or reservation.allowed is not True
                or cached is None or cached[0] is not reservation
                or not _same(cached[1], encode('service.try_consume_api_call', reservation))):
            return False
        identity = adapter.get('identity')
        if (type(identity) is not dict or identity.get('symbol') != self.binding.symbol_full
                or not _same(identity,self.snapshot['entry_identity'])):
            return False
        if type(self) is _CashPortFrame or type(self) is _CurrentCashStreamPortFrame:
            fragments=self.snapshot['carrier']['fragments']
        elif type(self) is _ClosedCashPortFrame:
            fragments=self.snapshot['closing_plan']['fragments']
        elif type(self) is _NativeClosedCashPortFrame:
            from trading.futures_physical_close_pending import FIELD
            fragments=self.snapshot['producer_row'][FIELD]['fragments']
        else:
            return False
        expected_orders=[dict(order_id=f['order_id'],filled_contracts=f['cumulative_filled_contracts'],
                              client_order_id=f['client_id']) for f in fragments]
        if not _same(adapter.get('close_orders'),expected_orders):
            return False
        params = self.args[3]
        native_symbol = self.binding.client.markets[self.binding.symbol_full]['id']
        if native_symbol != identity.get('native_symbol'):
            return False
        if 'symbol' in params and params['symbol'] != native_symbol:
            return False
        if self.service == 'exchange.request_position_activity':
            reads = read.get('self')
            module = sys.modules.get('trading.position_activity')
            from trading.position_activity_v2 import DETAILS_PATH, DEALS_PATH, ORDER_PATH, OPEN_PATH, HISTORY_PATH
            path = read.get('path')
            if (self.args[1:3] != (['contract', 'private'], 'GET')
                    or self.kwargs != {'config': {'cost': 2}}
                    or path not in (DETAILS_PATH, DEALS_PATH, ORDER_PATH, OPEN_PATH, HISTORY_PATH)
                    or collector.get('reads') is not reads):
                return False
            if path in (DETAILS_PATH, ORDER_PATH):
                oid = collector.get('oid')
                if (type(oid) is not str or oid not in collector.get('by_order', {})
                        or read.get('params') != {'order_id': oid}):
                    return False
            return (type(reads) is getattr(module, '_Reads', None)
                and self.reader_binding.matches(type(reads).request)
                and reads.exchange is self.binding.client and reads.latest_reservation is reservation
                and read.get('path') == self.args[0]
                and _same({**read.get('params', {}), 'maxRetriesOnFailure': 0}, params)
                and _same(collector.get('identity'), identity) and collector.get('until_ms') == adapter['first'][1]
                and collector.get('discovery_until_ms') == adapter['first'][1]
                and collector.get('max_pages') == 10 and collector.get('page_size') == 50
                and collector.get('max_requests') == 128 and collector.get('max_bytes') == 8 * 1024 * 1024
                and collector.get('max_seconds') == 30.
                and collector.get('own_close_orders') is adapter.get('close_orders')
                and collector.get('expected_remaining_contracts') == adapter.get('remaining')
                and adapter.get('remaining') == (
                    self.snapshot['carrier']['remaining_contracts'] if (type(self) is _CashPortFrame or type(self) is _CurrentCashStreamPortFrame)
                    else self.snapshot['producer_row'][FIELD]['remaining_contracts'] if type(self) is _NativeClosedCashPortFrame
                    else self.snapshot['closing_plan']['header']['remaining_contracts'])
                and ('positionId' not in params or params['positionId'] == identity['position_id']))
        return (collector.get('symbol_full') == self.binding.symbol_full
            and read.get('request') is self.function
            and collector.get('position_id') == identity['position_id']
            and collector.get('position_type') == identity['position_side']
            and collector.get('since_ms') == adapter.get('funding_since')
            and collector.get('until_ms') == adapter.get('funding_until')
            and params.get('position_id') == identity['position_id'])


def current_cash_stream_invocation_frame_current(invocation):
    """Classify only the original batchless input, not a later SQL/source result."""
    try:
        if not cash_invocation_frame_current(invocation):
            return False
        from trading.futures_physical_close_pending import FIELD
        from trading.native_training_qualification import _origin
        scope = invocation.recorder.scope
        if (type(scope) is not MappingProxyType or type(scope.get('scope_version')) is not int
                or scope['scope_version'] != 2 or type(scope.get('bot')) is not str
                or scope['bot'] != 'FUTREND' or type(scope.get('mode')) is not str
                or scope['mode'] != 'LIVE' or type(scope.get('venue')) is not str
                or scope['venue'] != 'mexc' or type(scope.get('market_type')) is not str
                or scope['market_type'] != 'swap'):
            return False
        guard = invocation.cash_worker_frame
        row = guard.args[2]
        if type(row) is not dict or type(row.get(FIELD)) is not dict or row[FIELD].get('batch') is not None:
            return False
        validate, proof = _origin('trading.futures_physical_close_pending', 'validate_physical_pending')
        if validate.__globals__.get('validate_physical_pending') is not validate or not proof.matches(validate):
            return False
        carrier = validate(row[FIELD], row=row, bot_name='FUTREND', mode_is_sim=False,
            symbol=guard.args[1], runtime_scope=guard.scope)
        return (carrier['batch'] is None and carrier['position_type'] == 'LONG'
            and proof.matches(validate))
    except Exception:
        return False


def current_cash_stream_entry_frame_current(invocation):
    return (current_cash_stream_invocation_frame_current(invocation)
        and cash_entry_frame_current(invocation))


class _CurrentCashStreamPortFrame(_CashPortFrame):
    """Actual Source20 stream only; no new legacy or SQL-ACK permission."""
    pass


def _current_cash_stream_subject_current(port, payload, adapter):
    """Require the executing Source20 producer; a root never predicts its output."""
    invocation = port.session.invocation
    if (port.session.family != 'current_cash_stream_worker'
            or not current_cash_stream_entry_frame_current(invocation)
            or adapter.get('wire_capture') is not True or adapter.get('native_stream') is not True
            or not _on_stack(port.source20_frame) or not _on_stack(port.stream_frame)
            or not port.source20_binding.matches(port.source20)
            or not port.stream_binding.matches(port.stream)):
        return False
    entry = _find(invocation.cash_worker_frame.entry)
    local, stream = port.source20_frame.f_locals, port.stream_frame.f_locals
    snapshot = port.snapshot
    if (port.source20_frame.f_code is not port.source20.__code__
            or port.source20_frame.f_globals is not port.source20.__globals__
            or port.stream_frame.f_code is not port.stream.__code__
            or port.stream_frame.f_globals is not port.stream.__globals__
            or port.source20_frame.f_back is not entry or port.stream_frame.f_back is not port.source20_frame
            or port.adapter_frame.f_back is not port.stream_frame
            or entry.f_locals.get('source20_collector') is not port.source20
            or local.get('collect_futrend_cash_sources_stream') is not port.stream
            or local.get('host') is not port.session.host or stream.get('host') is not port.session.host
            or local.get('symbol') != invocation.cash_worker_frame.args[1]
            or local.get('snapshot') is not snapshot or stream.get('snapshot') is not snapshot
            or type(snapshot) is not dict or type(snapshot.get('schema')) is not int
            or (snapshot['schema'], snapshot.get('kind')) not in (
                (2,'original_futrend_cash_sql_snapshot_v2'),
                (3,'original_futrend_terminal_cash_sql_snapshot_v3'))
            or type(snapshot.get('row')) is not dict
            or any(snapshot['row'].get(key) != payload['caller_facts']['row'].get(key)
                for key in ('entry_id','buy_time','position_type'))):
        return False
    # These are the results already produced by the executing original adapter
    # at its subject call. Bind their live DATA; do not replay its SQL prefix walk.
    from trading.futrend_cash_batch_plan import physical_set_sha256
    scope, identity = adapter.get('scope'), adapter.get('identity')
    orders, remaining, binding = (adapter.get('close_orders'), adapter.get('remaining'),
        adapter.get('source_binding'))
    carrier = snapshot.get('carrier')
    if (type(carrier) is not dict or type(carrier.get('fragments')) is not list
            or carrier.get('batch') is not None or scope is not snapshot.get('scope')
            or not _same(local.get('scope'),scope)
            or snapshot['schema']==3 and (remaining!=0
                or snapshot['row'].get('verified_flat_pending_accounting') is not True)):
        return False
    expected_orders = [dict(order_id=f['order_id'],filled_contracts=f['cumulative_filled_contracts'],
        client_order_id=f['client_id']) for f in carrier['fragments']]
    expected_binding = dict(kind=('original_futrend_terminal_cash_source_facts_v1'
        if snapshot['schema']==3 else 'original_futrend_cash_source_facts_v1'),
        physical_revision=carrier['physical_revision'],physical_set_sha256=physical_set_sha256(carrier),
        snapshot_claim_sha256=snapshot['claim_sha256'],snapshot_bookings_sha256=snapshot['bookings_sha256'],
        snapshot_events_sha256=snapshot['events_sha256'])
    return (port.subject.__globals__.get('_validated_cash_source_subject') is port.subject
        and port.subject_binding.matches(port.subject)
        and _same(scope, invocation.cash_worker_frame.scope)
        and _same(identity, snapshot['entry_identity']) and _same(orders,expected_orders)
        and remaining == carrier['remaining_contracts'] and _same(binding,expected_binding)
        and port.source20_binding.matches(port.source20) and port.stream_binding.matches(port.stream))
