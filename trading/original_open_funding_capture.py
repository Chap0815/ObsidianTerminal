"""Actual regular OPEN worker/SQL/PID/legacy frames; DATA grants no authority."""
import json
import os
import sys
import threading
import time
from types import MethodType, BuiltinFunctionType

from trading.original_cash_worker_capture import _find, _on_stack, _same, _unlocked_callsite

KIND = 'private_open_funding_maintenance'
FAMILY = 'open_funding_worker'
ROOT_SERVICE = 'host.advance_open_funding_row'
SNAPSHOT_SERVICE = 'source.read_open_funding_snapshot'
SNAPSHOT_KEYS = frozenset(('schema','kind','scope','claim','row','claim_sha256'))
SERVICES = frozenset((ROOT_SERVICE,SNAPSHOT_SERVICE,
    'source.collect_open_private_funding','source.collect_open_legacy_funding',
    'exchange.request_position_funding','exchange.fetch_funding_history','exchange.fetch_funding_rate','exchange.market',
    'service.try_consume_api_call','service.record_api_error',
    'clock.availability_time_interval_ms','clock.monotonic_ns'))


class _OpenFundingWorkerFrame:
    def __init__(self, host, args, kwargs, frame):
        from trading.native_training_qualification import _origin
        from trading.futrend_cash_worker import _worker_wrapper
        from trading.futures_reduce_fill_ledger import runtime_scope

        self.selector,self.selector_binding = _origin(
            'trading.futrend_open_funding_maintenance','advance_futrend_open_funding')
        self.entry,self.entry_binding = _origin(
            'trading.futrend_open_funding_maintenance','_advance_futrend_open_funding_row')
        self.cash,self.cash_binding = _origin(
            'trading.futrend_cash_maintenance','advance_futrend_cash_maintenance')
        self.loop,self.loop_binding = _origin(
            'core.futures_bot_reconcile','FuturesReconcileMixin._reconcile_loop')
        self.reader,self.reader_binding = _origin('core.database','read_futrend_open_funding_claim_snapshot_db')
        self.due,self.due_binding = _origin('core.futures_bot_exits','_funding_refresh_active')
        self.get_all,self.get_all_binding = _origin('bot_utils.trade_state','TradeState.get_all')
        self.get_one,self.get_one_binding = _origin('bot_utils.trade_state','TradeState.get')
        self.host,self.args,self.kwargs,self.frame = host,tuple(args),dict(kwargs),frame
        self.cash_frame = frame.f_back
        self.loop_frame = None if self.cash_frame is None else self.cash_frame.f_back
        self.thread,self.process = threading.get_ident(),os.getpid()
        self.wrapper,self.scope = _worker_wrapper(host),runtime_scope(host)
        if self.cash_frame is None or self.loop_frame is None:
            raise ValueError('regular OPEN funding lacks its actual reconcile/cash caller')
        _unlocked_callsite(frame,self.selector,'invoke_original')
        _unlocked_callsite(self.cash_frame,self.cash,'advance_futrend_open_funding')
        _unlocked_callsite(self.loop_frame,self.loop,'advance_futrend_cash_maintenance')
        if not self.matches():
            raise ValueError('regular OPEN funding has another selected row/worker/caller')

    def matches(self):
        from trading import original_runtime_capture as runtime
        from trading.futrend_cash_worker import _worker_wrapper
        from trading.futures_reduce_fill_ledger import runtime_scope

        if len(self.args)!=3 or self.kwargs or type(self.args[2]) is not dict:
            return False
        local,cash,loop = self.frame.f_locals,self.cash_frame.f_locals,self.loop_frame.f_locals
        row = self.args[2]
        return ((threading.get_ident(),os.getpid())==(self.thread,self.process)
            and all(_on_stack(frame) for frame in (self.frame,self.cash_frame,self.loop_frame))
            and self.frame.f_back is self.cash_frame and self.cash_frame.f_back is self.loop_frame
            and self.frame.f_code is self.selector.__code__ and self.frame.f_globals is self.selector.__globals__
            and self.cash_frame.f_code is self.cash.__code__ and self.cash_frame.f_globals is self.cash.__globals__
            and self.loop_frame.f_code is self.loop.__code__ and self.loop_frame.f_globals is self.loop.__globals__
            and local.get('host') is self.host and cash.get('host') is self.host and loop.get('self') is self.host
            and self.args[0] is self.host and self.args[1]==local.get('symbol')
            and self.args[2] is local.get('row') and local.get('rows',{}).get(self.args[1]) is row
            and local.get('invoke_original') is runtime.invoke_original
            and local.get('_funding_refresh_active') is self.due
            and self.frame.f_globals.get('_advance_futrend_open_funding_row') is self.entry
            and cash.get('advance_futrend_open_funding') is self.selector
            and loop.get('advance_futrend_cash_maintenance') is self.cash
            and type(cash.get('max_entries')) is int and cash['max_entries']==1
            and row.get('position_type') in ('LONG','SHORT') and type(row.get('entry_id')) is str and bool(row['entry_id'])
            and getattr(self.host.state,'_bot_name',None)=='FUTREND'
            and getattr(self.host.state,'_is_futures',None) is True
            and getattr(self.host.state,'_carrier_context_mode_is_sim',None) is False
            and _same(getattr(self.host.state,'_carrier_runtime_scope',None),self.scope)
            and 'futures_physical_close_pending_v1' not in row and 'futrend_open_funding_checkpoint_v1' not in row
            and all(binding.matches(function) for function,binding in (
                (self.selector,self.selector_binding),(self.entry,self.entry_binding),
                (self.cash,self.cash_binding),(self.loop,self.loop_binding),(self.reader,self.reader_binding),
                (self.due,self.due_binding),(self.get_all,self.get_all_binding),(self.get_one,self.get_one_binding)))
            and type(self.host.state.get_all) is MethodType and self.host.state.get_all.__self__ is self.host.state
            and self.host.state.get_all.__func__ is self.get_all
            and type(self.host.state.get) is MethodType and self.host.state.get.__self__ is self.host.state
            and self.host.state.get.__func__ is self.get_one
            and _worker_wrapper(self.host) is self.wrapper and _same(runtime_scope(self.host),self.scope))


def open_funding_invocation_frame_current(invocation):
    from trading import original_runtime_capture as runtime
    from trading.original_persistence_receipts import _RUNTIME
    try:
        if (type(invocation) is not runtime._Invocation or _RUNTIME.get() is not invocation
                or type(invocation.recorder) is not runtime.RuntimeCapture
                or invocation.thread_id!=threading.get_ident()
                or not runtime.RuntimeCapture._owner_matches(invocation.recorder)):
            return False
        guard = getattr(invocation,'open_funding_worker_frame',None)
        if type(guard) is not _OpenFundingWorkerFrame or guard.host is not invocation.recorder.owner or not guard.matches():
            return False
        payload,scope = json.loads(invocation.payload),invocation.recorder.scope
        return (payload['caller_kind']==KIND and scope['bot']=='FUTREND' and scope['mode']=='LIVE'
            and scope['venue']=='mexc' and scope['market_type']=='swap'
            and invocation.caller.function is guard.entry and invocation.caller.matches(guard.entry)
            and payload['caller_facts']['symbol']==guard.args[1]+'/USDT:USDT'
            and _same(payload['caller_facts']['row'],guard.args[2])
            and _same({key:scope[key] for key in ('bot','mode','venue','account_scope')},guard.scope))
    except Exception:
        return False


def open_funding_entry_frame_current(invocation):
    if not open_funding_invocation_frame_current(invocation):
        return False
    try:
        guard = invocation.open_funding_worker_frame
        frame = _find(guard.entry)
        local = frame.f_locals
        return (local.get('host') is guard.host and local.get('symbol')==guard.args[1]
            and local.get('expected_row') is guard.args[2]
            and local.get('read_futrend_open_funding_claim_snapshot_db') is guard.reader)
    except Exception:
        return False


def _snapshot_data(snapshot,row,scope,symbol):
    """Check the exact six-key actual SQL return, preserving missing keys."""
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
    from trading.native_training_qualification import _origin

    if (type(snapshot) is not dict or set(snapshot)!=SNAPSHOT_KEYS
            or type(snapshot['schema']) is not int or snapshot['schema']!=1
            or snapshot['kind']!='original_futrend_open_funding_claim_snapshot_v1'
            or not _same(snapshot['scope'],scope) or type(snapshot['claim']) is not dict
            or type(snapshot['row']) is not dict or type(snapshot['claim'].get('extra_json')) is not dict):
        raise ValueError('regular OPEN funding requires its complete actual six-key SQL snapshot')
    claim,actual = snapshot['claim'],snapshot['claim']['extra_json']
    expected = {key:row[key] for key in _CLAIM_EXTRA_FIELDS if key in row and key not in ('highest','last_price')}
    if ('funding_next_check_at' not in actual and 'futrend_open_funding_revision' not in actual
            and 'futrend_open_funding_revision' not in expected):
        expected.pop('funding_next_check_at',None)
    scalar = dict(buy_price=row.get('buy_price') if row.get('buy_price') is not None else row.get('buy'),
        buy_time=row.get('buy_time'),amount=row.get('amount'),invested_usdt=row.get('invested_usdt'),
        leverage=row.get('leverage'),position_type=row.get('position_type'))
    if (claim.get('bot_name')!='FUTREND' or claim.get('state')!='OPEN' or claim.get('symbol')!=symbol
            or not _same({key:value for key,value in actual.items() if key not in ('highest','last_price')},expected)
            or any(claim.get(key)!=value for key,value in scalar.items())
            or snapshot['row'].get('entry_id')!=row.get('entry_id')
            or 'futures_physical_close_pending_v1' in snapshot['row']
            or 'futures_physical_close_pending_v1' in row):
        raise ValueError('actual regular OPEN SQL economic preimage differs')
    digest_function,binding = _origin('core.database','_open_funding_claim_digest')
    if digest_function(claim)!=snapshot['claim_sha256'] or not binding.matches(digest_function):
        raise ValueError('actual regular OPEN SQL snapshot fingerprint differs')


class _OpenFundingPortFrame:
    def __init__(self,session,service,function,args,kwargs):
        from trading.native_training_qualification import _origin
        from trading.original_persistence_receipts import canonical

        self.session,self.service,self.function = session,service,function
        self.args,self.kwargs = tuple(args),dict(kwargs)
        self.worker = session.invocation.open_funding_worker_frame
        self.entry_frame = _find(self.worker.entry)
        self.snapshot_frame = None
        self.collector = self.collector_binding = self.collector_frame = self.binding = None
        self.collector_call = service in ('source.collect_open_private_funding','source.collect_open_legacy_funding')
        if service==SNAPSHOT_SERVICE:
            self.snapshot_frame = _find(self.worker.entry,nested='read_snapshot')
        else:
            row = self.worker.args[2]
            self.pid = row.get('entry_position_identity_v1') is not None
            module,name = (('trading.futrend_open_funding_source','collect_open_private_funding') if self.pid
                else ('trading.futrend_open_funding_legacy','collect_open_legacy_funding'))
            self.collector,self.collector_binding = _origin(module,name)
            if self.collector_call:
                self.snapshot = self.args[3] if len(self.args)==4 else None
            else:
                self.collector_frame = _find(self.collector)
                self.binding = self.collector_frame.f_locals.get('binding')
                self.snapshot = self.collector_frame.f_locals.get('snapshot')
            self.snapshot_bytes = canonical(self.snapshot)
        if not self.matches():
            raise ValueError('OPEN funding leaf lacks its actual worker/SQL/collector binding')

    def matches(self):
        from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
        from trading.futrend_cash_worker import require_current_worker_request
        from trading.futrend_cash_sources import _require_idle_thread_database
        from trading.original_persistence_receipts import canonical

        invocation = self.session.invocation
        if (not open_funding_entry_frame_current(invocation) or not _on_stack(self.entry_frame)
                or invocation.open_funding_worker_frame is not self.worker):
            return False
        job = self.entry_frame.f_locals
        if self.service==SNAPSHOT_SERVICE:
            if not _on_stack(self.snapshot_frame):
                return False
            local = self.snapshot_frame.f_locals
            row = local.get('actual_row')
            if row is not job.get('row') and row is not job.get('current'):
                return False
            _require_idle_thread_database()
            return (self.function is self.worker.reader and self.worker.reader_binding.matches(self.function)
                and local.get('read_futrend_open_funding_claim_snapshot_db') is self.function
                and self.args==() and set(self.kwargs)=={'runtime_scope','symbol','expected_row','expected_claim_extra'}
                and self.kwargs['expected_row'] is row and self.kwargs['symbol']==self.worker.args[1]
                and _same(self.kwargs['runtime_scope'],self.worker.scope)
                and _same(self.kwargs['expected_claim_extra'],
                    {key:row[key] for key in _CLAIM_EXTRA_FIELDS if key in row}))
        cache = getattr(invocation,'open_funding_snapshots',())
        if not any(item[0] is self.snapshot and item[1]==self.snapshot_bytes for item in cache):
            return False
        _snapshot_data(self.snapshot,self.worker.args[2],self.worker.scope,self.worker.args[1])
        if self.collector_call:
            return (self.function is self.collector and self.collector_binding.matches(self.collector)
                and len(self.args)==4 and not self.kwargs and self.args[0] is self.worker.host
                and self.args[1]==self.worker.args[1] and self.args[2] is self.worker.args[2]
                and self.args[3] is job.get('before')
                and self.service==('source.collect_open_private_funding' if self.pid
                    else 'source.collect_open_legacy_funding'))
        if (not _on_stack(self.collector_frame) or not self.collector_binding.matches(self.collector)
                or not self._collector_chain()):
            return False
        local = self.collector_frame.f_locals
        if (local.get('host') is not self.worker.host or local.get('symbol')!=self.worker.args[1]
                or local.get('row') is not self.worker.args[2] or local.get('snapshot') is not self.snapshot
                or job.get('before') is not self.snapshot or local.get('binding') is not self.binding
                or canonical(self.snapshot)!=self.snapshot_bytes):
            return False
        require_current_worker_request(self.worker.host,self.binding)
        _require_idle_thread_database()
        if self.service=='clock.availability_time_interval_ms':
            try:
                clock_frame = _find(self.collector,nested='exchange_interval')
            except ValueError:
                return not self.pid and self._legacy_clock(local)
            from trading.native_training_qualification import _origin
            clock,clock_binding = _origin('core.clock','availability_time_interval_ms')
            sample,sample_binding = _origin('trading.position_cash_runtime','_clock_sample')
            parent = clock_frame.f_back
            return (parent is not None and parent.f_back is self.collector_frame
                and parent.f_code is sample.__code__ and parent.f_globals is sample.__globals__
                and sample_binding.matches(sample)
                and self.collector_frame.f_locals.get('_clock_sample') is sample
                and parent.f_locals.get('clock') is self.collector_frame.f_locals.get('exchange_interval')
                and clock_frame.f_locals.get('availability_time_interval_ms') is clock
                and self.function is clock and clock_binding.matches(clock) and not self.args and not self.kwargs)
        if self.service=='clock.monotonic_ns':
            if self._collector_monotonic(local):
                return True
            return not self.pid and self._legacy_clock(local)
        if self.pid:
            return self._pid(local)
        return self._legacy(local)

    def _collector_monotonic(self,local):
        from trading.native_training_qualification import _origin

        if (type(self.function) is not BuiltinFunctionType or self.function is not time.monotonic_ns
                or self.function.__module__!='time' or self.function.__name__!='monotonic_ns'
                or self.args or self.kwargs):
            return False
        monotonic,monotonic_binding = _origin('trading.position_cash_runtime','_monotonic_ns')
        try:
            frame = _find(monotonic)
        except ValueError:
            # The original public-rate schedule has its separate source gate.
            return False
        if not monotonic_binding.matches(monotonic) or monotonic.__globals__.get('time') is not time:
            return False
        parent = frame.f_back
        sample,sample_binding = _origin('trading.position_cash_runtime','_clock_sample')
        if (parent is not None and parent.f_code is sample.__code__
                and parent.f_globals is sample.__globals__):
            return (sample_binding.matches(sample) and parent.f_back is self.collector_frame
                and sample.__globals__.get('_monotonic_ns') is monotonic
                and local.get('_clock_sample') is sample
                and parent.f_locals.get('clock') is local.get('exchange_interval'))
        if not self.pid or local.get('_monotonic_ns') is not monotonic:
            return False
        check = _find(self.collector,nested='check')
        if (parent is not check or check.f_locals.get('_monotonic_ns') is not monotonic
                or check.f_locals.get('host') is not self.worker.host):
            return False
        if check.f_back is self.collector_frame:
            return True
        native,native_binding = _origin('trading.position_funding','collect_position_funding')
        collector = _find(native)
        read = _find(native,nested='read_page')
        if (not native_binding.matches(native) or collector.f_back is not self.collector_frame
                or read.f_back is not collector):
            return False
        for name in ('consume','leaf'):
            try:
                callback = _find(self.collector,nested=name)
            except ValueError:
                continue
            if check.f_back is callback and callback.f_back is read:
                return (collector.f_locals.get('consume_call' if name=='consume' else 'invoke_leaf')
                    is local.get(name))
        return False

    def _collector_chain(self):
        from trading.native_training_qualification import _origin
        invoke,invoke_binding = _origin('trading.original_close_capture','NativeCloseSession.invoke')
        observe,observe_binding = _origin('trading.original_close_capture','observe_native_close_call')
        parent = self.collector_frame.f_back
        outer = None if parent is None else parent.f_back
        role = 'source.collect_open_private_funding' if self.pid else 'source.collect_open_legacy_funding'
        if (parent is None or outer is None or outer.f_back is not self.entry_frame
                or parent.f_code is not invoke.__code__ or parent.f_globals is not invoke.__globals__
                or outer.f_code is not observe.__code__ or outer.f_globals is not observe.__globals__
                or not invoke_binding.matches(invoke) or not observe_binding.matches(observe)):
            return False
        local = parent.f_locals
        args = local.get('args')
        return (local.get('self') is self.session and local.get('function') is self.collector
            and local.get('service')==role and type(args) is tuple and len(args)==4
            and args[0] is self.worker.host and args[1]==self.worker.args[1]
            and args[2] is self.worker.args[2] and args[3] is self.snapshot and not local.get('kwargs')
            and outer.f_locals.get('native_function') is self.collector and outer.f_locals.get('role')==role)

    def complete(self,result):
        if self.service!=SNAPSHOT_SERVICE and not self.collector_call:
            return
        from trading.original_persistence_receipts import canonical, digest
        from trading.native_training_qualification import _origin
        finish,finish_binding = _origin('trading.original_close_capture','NativeCloseSession.finish')
        invoke,invoke_binding = _origin('trading.original_close_capture','NativeCloseSession.invoke')
        frame = sys._getframe(1)
        parent = frame.f_back
        local = frame.f_locals
        port = local.get('port')
        if (frame.f_code is not finish.__code__ or frame.f_globals is not finish.__globals__
                or parent is None or parent.f_code is not invoke.__code__ or parent.f_globals is not invoke.__globals__
                or not finish_binding.matches(finish) or not invoke_binding.matches(invoke)
                or local.get('self') is not self.session or local.get('open_funding_guard') is not self
                or local.get('result') is not result or local.get('accepted') is not True
                or local.get('status')!='returned' or getattr(port,'open_funding_port_frame',None) is not self
                or parent.f_locals.get('self') is not self.session
                or parent.f_locals.get('function') is not self.function
                or parent.f_locals.get('result') is not result or not self.matches()):
            raise ValueError('OPEN source cache requires the actual accepted original return')
        event = local['validated']
        reference = dict(record_id=event['record_id'],record_sha256=digest(event),
            invocation_id=self.session.invocation.identity,service=self.service)
        if self.collector_call:
            if hasattr(self.session.invocation,'open_funding_source_result'):
                raise ValueError('regular OPEN source returned more than one collector result')
            self.session.invocation.open_funding_source_result=(result,canonical(result),reference)
            return
        row = self.snapshot_frame.f_locals['actual_row']
        _snapshot_data(result,row,self.worker.scope,self.worker.args[1])
        cache = getattr(self.session.invocation,'open_funding_snapshots',None)
        if cache is None:
            cache=[]
            self.session.invocation.open_funding_snapshots=cache
        if len(cache)>=2:
            raise ValueError('regular OPEN funding exceeded its two actual SQL snapshot calls')
        cache.append((result,canonical(result),reference,row))

    def _reservation(self,reservation):
        from bot_utils.api_budget import ApiCallReservation
        from trading.original_service_dto import encode_service_response
        cached = self.session.reservation_views.get(id(reservation))
        return (type(reservation) is ApiCallReservation and reservation.allowed is True
            and cached is not None and cached[0] is reservation
            and _same(cached[1],encode_service_response('service.try_consume_api_call',reservation)))

    def _budget(self,frame,endpoint,*,critical=False,error=False):
        from trading.native_training_qualification import _origin
        name = 'record_api_error' if error else 'try_consume_api_call'
        function,binding = _origin('bot_utils.api_budget',name)
        if self.function is not function or not binding.matches(function):
            return False
        if error:
            return (len(self.args)==2 and not self.kwargs and self.args[0]==endpoint
                and frame.f_locals.get('reservation') is self.args[1] and self._reservation(self.args[1]))
        expected = {'return_reservation':True}
        if critical:
            expected['critical']=False
        return (self.args==(endpoint,) and self.kwargs==expected
            and self.kwargs.get('return_reservation') is True
            and (not critical or self.kwargs.get('critical') is False))

    def _pid(self,local):
        from trading.native_training_qualification import _origin
        from trading.original_position_identity import normalize_entry_position_identity

        if self.service in ('service.try_consume_api_call','service.record_api_error'):
            nested = 'consume' if self.service=='service.try_consume_api_call' else 'error'
            frame = _find(self.collector,nested=nested)
            return (frame.f_locals.get('endpoint')=='fetch_funding_history'
                and self._budget(frame,'fetch_funding_history',error=nested=='error'))
        if self.service!='exchange.request_position_funding':
            return False
        leaf = _find(self.collector,nested='leaf')
        native,native_binding = _origin('trading.position_funding','collect_position_funding')
        collector = _find(native)
        read = _find(native,nested='read_page')
        inner = collector.f_locals
        if (len(self.args)!=4 or self.args[0]!='position/funding_records'
                or self.args[1]!=['contract','private'] or self.args[2]!='GET'
                or self.kwargs!={'config':{'cost':2}}
                or not self._request_origin(self.function)
                or self.function.__self__ is not self.binding.client
                or leaf.f_locals.get('target') is not self.function
                or leaf.f_locals.get('role')!=self.service
                or not _same(leaf.f_locals.get('args'),self.args)
                or not _same(leaf.f_locals.get('kwargs'),self.kwargs)
                or leaf.f_back is not read or read.f_back is not collector
                or collector.f_back is not self.collector_frame
                or inner.get('exchange') is not self.binding.client
                or inner.get('consume_call') is not local.get('consume')
                or inner.get('record_error') is not local.get('error')
                or inner.get('invoke_leaf') is not local.get('leaf')
                or read.f_locals.get('request') is not self.function
                or not native_binding.matches(native) or not self._reservation(read.f_locals.get('reservation'))):
            return False
        identity = normalize_entry_position_identity(self.worker.args[2]['entry_position_identity_v1'],
            entry_id=self.worker.args[2]['entry_id'],symbol=self.binding.symbol_full,
            position_side=self.worker.args[2]['position_type'],contract_size=local.get('size'))
        params = self.args[3]
        return (_same(local.get('identity'),identity) and inner.get('symbol_full')==self.binding.symbol_full
            and inner.get('position_id')==identity['position_id']
            and inner.get('position_type')==self.worker.args[2]['position_type']
            and inner.get('since_ms')==local.get('start') and inner.get('until_ms')==local.get('end')
            and _same(params,read.f_locals.get('adapter_params'))
            and params.get('symbol')==identity['native_symbol'] and params.get('position_id')==identity['position_id']
            and params.get('start_time')==local.get('start') and params.get('end_time')==local.get('end')
            and params.get('maxRetriesOnFailure')==0)

    def _legacy_context(self,local,*,rate=False):
        from trading.native_training_qualification import _origin
        source,binding = _origin('bot_utils.futures_funding','estimate_funding_paid' if rate else 'fetch_realized_funding')
        frame = _find(source)
        pair = local.get('worker_binding')
        if (type(pair) is not tuple or len(pair)!=2 or pair[0] is not self.worker.host or pair[1] is not self.binding
                or frame.f_locals.get('_open_worker_binding') is not pair
                or frame.f_locals.get('ex') is not self.binding.client
                or frame.f_locals.get('symbol_full')!=self.binding.symbol_full
                or frame.f_locals.get('since_time_str')!=self.worker.args[2].get('buy_time')
                or frame.f_locals.get('until_time_str')!=local.get('cutoff')
                or frame.f_locals.get('notional_usdt')!=local.get('notional')
                or frame.f_locals.get('pos_type' if rate else '_expected_position_type')!=self.worker.args[2]['position_type']
                or not binding.matches(source)):
            raise ValueError('legacy funding resolver has another actual worker/basis/window')
        if self.worker.args[2].get('entry_funding_window_unverified') is True:
            if (rate or frame.f_back is not self.collector_frame
                    or local.get('fetch_realized_funding') is not source
                    or frame.f_locals.get('_history_evidence') is not local.get('resolution')):
                raise ValueError('unverified entry window cannot borrow the legacy rate path')
        else:
            resolver,resolver_binding = _origin('bot_utils.futures_funding','fetch_or_estimate_funding')
            parent = _find(resolver)
            if (frame.f_back is not parent or parent.f_back is not self.collector_frame
                    or local.get('fetch_or_estimate_funding') is not resolver
                    or not resolver_binding.matches(resolver)
                    or parent.f_locals.get('_open_worker_binding') is not pair
                    or parent.f_locals.get('_resolution_evidence') is not local.get('resolution')
                    or parent.f_locals.get('ex') is not self.binding.client
                    or parent.f_locals.get('symbol_full')!=self.binding.symbol_full
                    or parent.f_locals.get('notional_usdt')!=local.get('notional')
                    or parent.f_locals.get('pos_type')!=self.worker.args[2]['position_type']):
                raise ValueError('legacy funding lacks its actual resolver-to-collector call')
        return frame

    def _safe_rate(self,local):
        from trading.native_training_qualification import _origin
        estimate = self._legacy_context(local,rate=True)
        function,binding = _origin('config.exchange_config','safe_fetch_funding_rate')
        frame = _find(function)
        values = frame.f_locals
        if (frame.f_back is not estimate or not binding.matches(function)
                or values.get('ex') is not self.binding.client or values.get('symbol')!=self.binding.symbol_full
                or values.get('_open_worker_binding') is not local.get('worker_binding')
                or values.get('endpoint')!='estimate_funding_rate' or values.get('critical') is not False
                or values.get('require_schedule') is not True):
            raise ValueError('legacy rate lacks its actual original safe helper')
        return frame

    def _request_origin(self,function):
        from trading.native_training_qualification import _origin
        from trading.original_close_capture import _position_request_target
        native,binding = _origin('ccxt.base.exchange','Exchange.request')
        return (type(function) is MethodType and function.__self__ is self.binding.client
            and function.__func__ is native and binding.matches(native)
            and _position_request_target(self.worker.host,function))

    def _native_method(self,name):
        from trading.native_training_qualification import _origin
        function,binding = _origin('ccxt.mexc','mexc.'+name)
        return (type(self.function) is MethodType and self.function.__self__ is self.binding.client
            and type(self.binding.client) is function.__globals__.get('mexc')
            and self.function.__func__ is function and binding.matches(function)
            and self._request_origin(self.binding.client.request))

    def _legacy_clock(self,local):
        from trading.native_training_qualification import _origin
        safe = self._safe_rate(local)
        for name in ('_sample','_check_deadline'):
            function,binding = _origin('bot_utils.funding_schedule',name)
            try:
                frame = _find(function)
            except ValueError:
                continue
            if not binding.matches(function) or not _on_stack(safe):
                return False
            parent = frame.f_back
            candidates = ('begin_public_funding_schedule','complete_public_funding_schedule') if name=='_sample' else ('complete_public_funding_schedule',)
            matched = False
            for caller_name in candidates:
                caller,caller_binding = _origin('bot_utils.funding_schedule',caller_name)
                if (parent is not None and parent.f_back is safe and parent.f_code is caller.__code__
                        and parent.f_globals is caller.__globals__ and caller_binding.matches(caller)
                        and safe.f_locals.get(caller_name) is caller):
                    matched = True
            if not matched:
                return False
            if self.service=='clock.monotonic_ns':
                return (type(self.function) is BuiltinFunctionType and self.function is time.monotonic_ns
                    and self.function.__module__=='time' and self.function.__name__=='monotonic_ns'
                    and not self.args and not self.kwargs)
            clock,clock_binding = _origin('core.clock','availability_time_interval_ms')
            return (name=='_sample' and self.function is clock and clock_binding.matches(clock)
                and frame.f_locals.get('availability_time_interval_ms') is clock
                and not self.args and not self.kwargs)
        return False

    def _legacy(self,local):
        from trading.native_training_qualification import _origin
        if self.service=='exchange.market':
            history=self._legacy_context(local)
            matcher,matcher_binding=_origin('bot_utils.futures_funding','_funding_row_matches_symbol')
            frame=_find(matcher)
            market,market_binding=_origin('ccxt.base.exchange','Exchange.market')
            return (type(self.function) is MethodType and self.function.__self__ is self.binding.client
                and self.function.__func__ is market and market_binding.matches(market)
                and self._request_origin(self.binding.client.request)
                and self.args==(self.binding.symbol_full,) and not self.kwargs
                and matcher_binding.matches(matcher) and frame.f_back is history
                and frame.f_locals.get('ex') is self.binding.client
                and frame.f_locals.get('symbol_full')==self.binding.symbol_full
                and type(frame.f_locals.get('row')) is dict
                and frame.f_locals.get('row') is history.f_locals.get('h')
                and history.f_globals.get('_funding_row_matches_symbol') is matcher)
        if self.service in ('service.try_consume_api_call','service.record_api_error'):
            error = self.service=='service.record_api_error'
            endpoint = self.args[0] if self.args else None
            if endpoint=='fetch_funding_history':
                frame = self._legacy_context(local)
                if error:
                    function,_ = _origin('bot_utils.futures_funding','fetch_realized_funding')
                    frame = _find(function,nested='_record_page_error')
                return self._budget(frame,endpoint,error=error)
            if endpoint!='estimate_funding_rate':
                return False
            safe = self._safe_rate(local)
            if error:
                frame=safe
            else:
                function,binding = _origin('config.exchange_config','_safe_fetch_reservation')
                frame=_find(function)
                if (frame.f_back is not safe or not binding.matches(function)
                        or frame.f_locals.get('_open_worker_binding') is not local.get('worker_binding')):
                    return False
            return self._budget(frame,endpoint,critical=True,error=error)
        if self.service=='exchange.fetch_funding_history':
            frame=self._legacy_context(local)
            values=frame.f_locals
            return (self._native_method('fetch_funding_history') and values.get('fn') is self.function
                and self.args==(self.binding.symbol_full,)
                and _same(self.kwargs,dict(since=values.get('next_since'),
                    limit=frame.f_globals['_FUNDING_HISTORY_PAGE_LIMIT'],**values.get('options',{})))
                and self.kwargs.get('params',{}).get('maxRetriesOnFailure')==0
                and self._reservation(values.get('reservation')))
        if self.service=='exchange.fetch_funding_rate':
            frame=self._safe_rate(local)
            values=frame.f_locals
            return (self._native_method('fetch_funding_rate') and values.get('rate_function') is self.function
                and self.args==(self.binding.symbol_full,) and not self.kwargs
                and self._reservation(values.get('reservation'))
                and type(values.get('schedule_state')) is tuple and values['schedule_state'][2]=={})
        return False
