"""Explicit DEV SPOT/TREND capture; no automatic runtime enablement.

The original financial connection remains on its issuer thread. Only the
separate receipt connection belongs to the writer. Capture failure does not
turn software observations into account truth or qualified cash labels.
"""
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
import math
import inspect
import os
from pathlib import Path
import sys
import threading
import time
from uuid import uuid4

from core.original_receipt_store import ReceiptWriter
from trading.original_persistence_receipts import OperationContext, ReceiptQueue, digest
from trading.native_finance_receipt_producer import (
    NativeFinanceReceiptBackend, bind_native_finance_receipts,
    enqueue_original_spot_observation, abandon_unbound_native_finance_receipts,
    enqueue_original_spot_state_observation,enqueue_original_spot_entry_observation,
    enqueue_original_spot_recovery_read_observation,
)


@dataclass
class SpotCapturedOperation:
    context: OperationContext
    finance_session: object = None
    state_session: object = None
    entry_session: object = None
    recovery_read_session: object = None
    feature_capture: object = None
    owner_sessions: list = field(default_factory=list)
    owner_contexts: list = field(default_factory=list)
    bindings: list = field(default_factory=list)
    observations: list = field(default_factory=list)
    receipt_emissions: list = field(default_factory=list)


class OriginalEntryCapturePreparationDeadlineExpired(TimeoutError):
    """Capture could not be prepared before starting the candidate operation."""


class OriginalSpotCaptureService:
    """One explicit DEV actor, bounded shared queue and supervised writer."""
    def __init__(self,host,*,connection,journal_capability,owner_journal_capability,
                 fixture_root,receipt_connection_factory):
        self._pid=os.getpid();self._thread=threading.get_ident()
        self.host=host;self.connection=connection
        self.journal_capability=journal_capability
        self.owner_journal_capability=owner_journal_capability
        self.fixture_root=Path(fixture_root)
        self._exchange=getattr(host,'ex',None);self._state=getattr(host,'state',None)
        simulation=getattr(host,'simulation',None)
        if type(simulation) is not bool:raise ValueError('explicit spot mode required')
        self.scope=self._capture_scope(simulation)
        self._host()
        self.queue=ReceiptQueue(max_items=1024)
        self._service_id=uuid4().hex
        self._pending=[];self._operation=None;self._owner_stack=None
        self.last_operation=None
        self._completed_operation_audit=[];self._completed_operation_audit_overflow=False
        self._owner_epochs={}
        self._stopping=False;self._failures=0
        anchor=self._context('service',None)
        self._public_anchor_context=anchor
        self._anchor=bind_native_finance_receipts(anchor,journal_capability=journal_capability,
            finance_connection=connection)
        self.backend=None
        try:
            self.backend=NativeFinanceReceiptBackend(receipt_connection_factory,binding=self._anchor,
                fixture_root=self.fixture_root,workspace=Path(__file__).resolve().parents[1])
            self.writer=ReceiptWriter(self.queue,backend=self.backend,autostart=False)
        except BaseException as primary:
            try:
                if self.backend is None:abandon_unbound_native_finance_receipts(self._anchor)
                else:self.backend.abandon_unstarted()
            except BaseException as cleanup:
                primary.add_note('Spot capture constructor cleanup: '+type(cleanup).__name__)
            raise

    def _actor(self):
        if (self._pid,self._thread)!=(os.getpid(),threading.get_ident()):
            raise ValueError('spot capture belongs to its original process/thread')

    def _capture_scope(self,simulation):
        return dict(bot=getattr(self.host,'BOT_NAME',None),mode='SIM' if simulation else 'LIVE',
            venue=getattr(self._exchange,'id',None),market_type='spot',account_scope=None)

    def _finance_session(self,deadline,context):
        from trading.native_finance_capture import native_finance_capture_session
        return native_finance_capture_session(self.host,connection=self.connection,
            journal_capability=self.journal_capability,expected_scope=self.scope,
            deadline=deadline,receipt_context=context,
            spot_owner_observations=tuple(self._owner_epochs.values()),
            spot_owner_journal_capability=self.owner_journal_capability)

    def _state_session(self,operation):
        from trading.original_spot_state_capture import original_spot_state_capture_session
        return original_spot_state_capture_session(self.host,context=operation.context,
            fixture_root=self.fixture_root,finance_session=operation.finance_session,
            event_callback=self._on_state_observation)

    def _entry_session(self,operation):
        from trading.original_spot_entry_capture import original_spot_entry_capture_session
        return original_spot_entry_capture_session(self.host,context=operation.context,
            on_observation=self._on_entry_observation,finance_session=operation.finance_session)

    def _recovery_read_session(self,operation):
        from trading.native_training_qualification import _origin
        body,binding=_origin('trading.original_spot_recovery_read_capture',
            'original_spot_recovery_read_session.__wrapped__')
        from trading.original_spot_recovery_read_capture import original_spot_recovery_read_session
        if original_spot_recovery_read_session.__wrapped__ is not body:
            raise ValueError('original recovery session wrapper changed')
        return original_spot_recovery_read_session(self.host,context=operation.context,
            finance_session=operation.finance_session,on_observation=self._on_recovery_read_observation)

    def _on_recovery_read_observation(self,observation):
        self._emit_observation(observation,enqueue_original_spot_recovery_read_observation)

    def _runtime_capture(self,operation):
        from trading.original_spot_runtime_capture import OriginalSpotRuntimeCapture
        return OriginalSpotRuntimeCapture(self.host,scope=self.scope,
            on_feature=self._on_feature,on_observation=self._on_observation,service_owner=self)

    def _receipt_reference(self,*args):
        from core.original_spot_receipt_reader import SpotReceiptReference
        return SpotReceiptReference(*args)

    def _host(self):
        self._actor()
        if (self.scope['bot'] not in ('SPOT','TREND')
                or getattr(self.host,'BOT_NAME',None)!=self.scope['bot']
                or type(getattr(self.host,'simulation',None)) is not bool
                or self.host.simulation!=(self.scope['mode']=='SIM')
                or getattr(self.host,'ex',None) is not self._exchange
                or getattr(self._exchange,'id',None)!=self.scope['venue']
                or getattr(self.host,'state',None) is not self._state
                or getattr(self._state,'_bot_name',None)!=(self.scope['bot'] if self.scope['mode']=='LIVE' else None)
                or getattr(self._state,'_is_futures',None) is not False):
            raise ValueError('original spot capture host scope changed')

    def _context(self,role,entry_id):
        invocation=uuid4().hex
        return OperationContext(operation_id=role+':'+invocation,invocation_id=invocation,
            request_sha256=digest(dict(service=self._service_id,role=role,invocation=invocation)),
            source_policy_sha256=self._source_policy(),
            scope=self.scope,generation=entry_id,sink=self.queue)

    def _source_policy(self):
        return digest('explicit DEV original spot capture orchestration v1')

    def start(self):
        self._host()
        if self._stopping:return False
        return self.writer.start()

    def _reap(self, *, deadline_monotonic=None):
        options = {} if deadline_monotonic is None else {'deadline_monotonic': deadline_monotonic}
        pending = self._pending
        retained=[]
        index = 0
        try:
            for binding in pending:
                status=self.backend.binding_status(binding, **options).to_native()
                if not status['sealed']:
                    self.backend.seal_binding(binding, **options)
                if status['pending']==0:self.backend.release_binding(binding, **options)
                else:retained.append(binding)
                index += 1
        finally:
            self._pending = retained + pending[index:]

    def _on_feature(self,observation):
        self._host()
        if self._operation is None:raise ValueError('spot capture operation is absent')
        from trading.original_spot_entry_capture import bind_original_spot_entry_feature
        bind_original_spot_entry_feature(self._operation.entry_session,observation)
        if self._owner_stack is not None:
            previous=self._owner_stack;self._owner_stack=None
            interruption=self._close_stack(previous,None)
            if interruption is not None:raise interruption
        if self.scope['mode']=='SIM':return
        from trading.original_spot_runtime_capture import inspect_original_spot_observation
        facts=inspect_original_spot_observation(observation).to_native()
        from trading.native_owner_write_capture import native_owner_write_session, native_owner_write_receipt_binding
        stack=ExitStack()
        context=self._context('owner',facts['entry_id'])
        try:
            session=stack.enter_context(native_owner_write_session(self.host,connection=self.connection,
                journal_capability=self.journal_capability,owner_journal_capability=self.owner_journal_capability,
                expected_scope=self.scope,entry_id=facts['entry_id'],
                # Both original spot callers pass their base-symbol operand to
                # claim_symbol_for_entry, while feature/admission use BASE/USDT.
                symbol=facts['symbol'].removesuffix('/USDT'),direction='LONG',
                deadline=self._deadline,receipt_context=context))
            binding=native_owner_write_receipt_binding(session)
            self.backend.register_binding(binding)
        except BaseException as primary:
            self._close_stack(stack,primary)
            raise
        self._operation.owner_sessions.append(session)
        self._operation.owner_contexts.append(context)
        self._operation.bindings.append(binding)
        self._owner_stack=stack

    def _on_observation(self,observation):
        self._emit_observation(observation,enqueue_original_spot_observation)
        closed_handoff_ref=getattr(self,'_closed_publication_handoff',None)
        closed_handoff=None if closed_handoff_ref is None else closed_handoff_ref()
        if closed_handoff is not None:
            from core.original_receipt_handoff import _freeze_closed_spot_route
            try:_freeze_closed_spot_route(closed_handoff,self,observation)
            except Exception:self._failures+=1

    def _on_state_observation(self,observation):
        self._emit_observation(observation,enqueue_original_spot_state_observation)

    def _on_entry_observation(self,observation):
        self._remember_owner_epochs()
        from trading.original_trend_worker_capture import publish_original_trend_entry_progress
        publish_original_trend_entry_progress(self)
        self._emit_observation(observation,enqueue_original_spot_entry_observation)

    def _remember_owner_epochs(self):
        if self._operation is None or not self._operation.owner_sessions:return
        from trading.native_owner_write_capture import native_owner_write_observations
        from trading.native_owner_write_journal import inspect_native_owner_write_observation
        for session in self._operation.owner_sessions:
            for observation in native_owner_write_observations(session):
                facts=inspect_native_owner_write_observation(observation).to_native()
                entry=facts['native_scope']['entry_id']
                prior=self._owner_epochs.get(entry)
                if prior is not None and prior is not observation:
                    raise ValueError('original spot owner epoch identity conflict')
                if prior is None:
                    if len(self._owner_epochs)>=128:raise ValueError('original spot owner epoch registry full')
                    self._owner_epochs[entry]=observation

    def _emit_observation(self,observation,enqueue):
        self._host()
        if self._operation is None:raise ValueError('spot capture operation is absent')
        from trading.native_finance_capture import native_finance_capture_receipt_binding
        binding=native_finance_capture_receipt_binding(self._operation.finance_session)
        result=enqueue(binding,observation).to_native()
        self._operation.observations.append(observation)
        self._operation.receipt_emissions.append(result)
        if result['accepted'] is not True:self._failures+=1

    def _close_stack(self,stack,primary):
        try:
            stack.__exit__(type(primary) if primary is not None else None,
                primary,primary.__traceback__ if primary is not None else None)
        except BaseException as error:
            self._failures+=1
            if primary is not None:primary.add_note('Spot capture close: '+type(error).__name__)
            elif not isinstance(error,Exception):return error
        return None

    @contextmanager
    def observe_operation(self,*,deadline,entry_id=None,prepare_entry_deadline=None):
        """Observe actual entry/exit/recovery calls without owning their txn."""
        self._host()
        if self._stopping or self._operation is not None or self.connection.in_transaction:
            raise ValueError('spot capture needs an idle actor and one operation')
        if (type(deadline) not in (int,float) or not math.isfinite(deadline)
                or not time.monotonic()<deadline):
            raise ValueError('finite future spot capture deadline required')
        if prepare_entry_deadline is None:
            self._reap()
        else:
            reap_deadline = min(prepare_entry_deadline, deadline)
            try:
                self._reap(deadline_monotonic=reap_deadline)
                if time.monotonic() >= reap_deadline:
                    raise TimeoutError('original entry deadline expired before writer start')
            except TimeoutError as error:
                raise OriginalEntryCapturePreparationDeadlineExpired('original entry receipt reap deadline expired') from error
        if prepare_entry_deadline is not None and getattr(self, '_market_sources_enabled', False) is True:
            # The explicit market capture opt-in launched this writer before scan timing.
            try:
                started = self.writer.started(deadline_monotonic=reap_deadline)
            except TimeoutError as error:
                raise OriginalEntryCapturePreparationDeadlineExpired('original entry writer start confirmation deadline expired') from error
        else:
            started = self.start()
        if started is not True:raise ValueError('spot receipt writer could not start')
        operation=SpotCapturedOperation(self._context('native-operation',entry_id))
        self.last_operation=operation
        self._operation=operation;self._deadline=deadline
        stack=ExitStack();operation_completed=False
        try:
            prepared_capture = None
            if prepare_entry_deadline is not None:
                from trading.native_training_qualification import (
                    OriginalQuoteSourceDeadlineExpired, _ORIGINAL_QUOTE_SOURCE_DEADLINE,
                    _require_quote_source_time, original_quote_source_deadline,
                )
                # Source proof must finish before finance/state binds any receipts to this operation.
                try:
                    with original_quote_source_deadline(min(prepare_entry_deadline, deadline)):
                        source_deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
                        _require_quote_source_time(source_deadline)
                        prepared_capture = self._runtime_capture(operation)
                        _require_quote_source_time(source_deadline)
                except OriginalQuoteSourceDeadlineExpired as error:
                    raise OriginalEntryCapturePreparationDeadlineExpired('original entry capture preparation deadline expired') from error
            from trading.native_finance_capture import native_finance_capture_receipt_binding
            if prepare_entry_deadline is None:
                operation.finance_session=stack.enter_context(self._finance_session(deadline,operation.context))
            else:
                with original_quote_source_deadline(source_deadline):
                    try:
                        operation.finance_session = stack.enter_context(self._finance_session(
                            deadline, operation.context, setup_deadline_monotonic=source_deadline))
                    except TimeoutError as error:
                        raise OriginalEntryCapturePreparationDeadlineExpired(
                            'original entry finance session setup deadline expired') from error
                    # The observer only reads source identity until the actual entry starts.
                    # Prepare it before admitting the binding so a setup timeout needs no seal.
                    try:
                        _require_quote_source_time(source_deadline)
                        prepared_state = stack.enter_context(self._state_session(operation))
                        _require_quote_source_time(source_deadline)
                    except TimeoutError as error:
                        operation.finance_session = None
                        raise OriginalEntryCapturePreparationDeadlineExpired(
                            'original entry state session setup deadline expired') from error
            binding=native_finance_capture_receipt_binding(operation.finance_session)
            if prepare_entry_deadline is None:
                operation.bindings.append(binding);self.backend.register_binding(binding)
                operation.state_session=stack.enter_context(self._state_session(operation))
            else:
                try:
                    self.backend.register_binding(binding, deadline_monotonic=source_deadline)
                except TimeoutError as error:
                    # ExitStack closes the unused session. Only admitted bindings need sealing.
                    operation.finance_session = None
                    raise OriginalEntryCapturePreparationDeadlineExpired(
                        'original entry receipt registration deadline expired') from error
                operation.bindings.append(binding)
                operation.state_session=prepared_state
            operation.entry_session=stack.enter_context(self._entry_session(operation))
            if self.scope['bot'] in ('SPOT','TREND'):
                try:
                    operation.recovery_read_session=stack.enter_context(self._recovery_read_session(operation))
                except Exception:
                    self._failures+=1
            if prepared_capture is not None:
                operation.feature_capture = prepared_capture
            yield operation
            operation_completed=True
            # Explicit FUTURES private family only. No default/legacy RPC and
            # never inside the original financial transaction or before return.
            if self.scope['bot']=='FUTURES' and getattr(self,'_futures_private_cost_limits',None)is not None:
                try:
                    from trading.native_training_qualification import _origin
                    native,binding=_origin('core.original_futures_capture_service',
                        'OriginalFuturesCaptureService._collect_futures_private_cost_after_operation')
                    bound=getattr(self,'_collect_futures_private_cost_after_operation',None)
                    if getattr(bound,'__self__',None)is not self or getattr(bound,'__func__',None)is not native:
                        raise ValueError('actual original FUTURES private sidecar target changed')
                    native(self,operation)
                    current,_=_origin('core.original_futures_capture_service',
                        'OriginalFuturesCaptureService._collect_futures_private_cost_after_operation')
                    if current is not native or not binding.matches(current):
                        raise ValueError('actual original FUTURES private sidecar source changed')
                except Exception:self._failures+=1
            # Only after a NORMAL original return, still inside this actual
            # issuer-thread operation. Incoming original exceptions skip it.
            if getattr(self,'_private_cash_capture_limits',None)is not None:
                try:
                    from trading.native_training_qualification import _origin
                    native,binding=_origin('core.original_spot_capture_service',
                        'OriginalSpotCaptureService._collect_private_cash_after_operation')
                    bound=getattr(self,'_collect_private_cash_after_operation',None)
                    if (getattr(bound,'__self__',None)is not self
                            or getattr(bound,'__func__',None)is not native):
                        raise ValueError('original private sidecar target changed')
                    native(self,operation)
                    current,_=_origin('core.original_spot_capture_service',
                        'OriginalSpotCaptureService._collect_private_cash_after_operation')
                    if current is not native or not binding.matches(current):
                        raise ValueError('original private sidecar source changed')
                except Exception:
                    # OPTIONAL collection loss never replays or changes an
                    # original entry/partial/terminal return or financial SQL.
                    self._failures+=1
        finally:
            primary=sys.exception()
            interruption=None
            if self._owner_stack is not None:
                previous=self._owner_stack;self._owner_stack=None
                interruption=self._close_stack(previous,primary)
            try:self._remember_owner_epochs()
            except BaseException as error:
                self._failures+=1
                if primary is not None:primary.add_note('Spot owner epoch retention: '+type(error).__name__)
                elif interruption is not None:interruption.add_note('Spot owner epoch retention: '+type(error).__name__)
                elif not isinstance(error,Exception):interruption=error
            other=self._close_stack(stack,primary if primary is not None else interruption)
            if interruption is None:interruption=other
            self._operation=None
            for binding in operation.bindings:
                try:
                    if prepare_entry_deadline is None:
                        self.backend.seal_binding(binding)
                    else:
                        self.backend.seal_binding(binding, deadline_monotonic=source_deadline)
                    self._pending.append(binding)
                except BaseException as error:
                    if prepare_entry_deadline is not None and isinstance(error, TimeoutError):
                        self._pending.append(binding)
                        continue
                    self._failures+=1
                    if primary is not None:primary.add_note('Spot capture seal: '+type(error).__name__)
                    elif interruption is not None:interruption.add_note('Spot capture seal: '+type(error).__name__)
                    elif not isinstance(error,Exception):interruption=error
            # Bounded weak audit only; never retains a whole host/operation graph.
            try:
                import weakref
                live=[item for item in self._completed_operation_audit if item[0]()is not None]
                if len(live)>=4096:self._completed_operation_audit_overflow=True
                else:
                    capture=operation.feature_capture
                    live.append((weakref.ref(operation),operation_completed and interruption is None,
                        capture is not None,None if capture is None else weakref.ref(capture)))
                self._completed_operation_audit=live
            except BaseException as audit_error:
                self._completed_operation_audit_overflow=True
                earlier=primary if primary is not None else interruption
                if earlier is not None:
                    try:BaseException.add_note(earlier,'Spot operation audit: '+type(audit_error).__name__)
                    except BaseException:pass
                elif not isinstance(audit_error,Exception):raise
            closed_handoff_ref=getattr(self,'_closed_publication_handoff',None)
            closed_handoff=None if closed_handoff_ref is None else closed_handoff_ref()
            if closed_handoff is not None:
                from core.original_receipt_handoff import _complete_closed_spot_operation
                try:_complete_closed_spot_operation(closed_handoff,self,operation)
                except BaseException as error:
                    self._failures+=1
                    earlier=primary if primary is not None else interruption
                    if earlier is not None:earlier.add_note('Original closed SPOT operation: '+type(error).__name__)
                    elif not isinstance(error,Exception):interruption=error
            if primary is None and interruption is not None:raise interruption

    def invoke_entry(self,function,args=(),kwargs=None,*,deadline):
        preparation = {}
        if self.scope['bot'] == 'FUTURES' and type(kwargs) is dict:
            candidate = kwargs.get('deadline_monotonic')
            if type(candidate) in (int, float) and -math.inf < candidate < math.inf:
                preparation['prepare_entry_deadline'] = candidate
        with self.observe_operation(deadline=deadline, **preparation) as operation:
            capture = operation.feature_capture
            if not preparation:
                capture = self._runtime_capture(operation)
                operation.feature_capture = capture
            result=capture.invoke_entry(function,args=args,kwargs=kwargs)
        return result,operation

    def invoke_scan(self,*,deadline):
        """Explicit DEV Main/SPOT/SIM original scan; each entry owns its operation."""
        from trading.native_training_qualification import _origin
        from trading.spot_upstream_capture import original_spot_main_scan_data
        self._host()
        function,binding=_origin('core.spot_bot_scan','ScanMixin._scan_tick')
        actual=getattr(self.host,'_scan_tick',None)
        if (threading.current_thread() is not threading.main_thread()
                or self.scope['bot']!='SPOT' or self.scope['mode']!='SIM'
                or self._operation is not None or self._stopping
                or getattr(actual,'__self__',None)is not self.host
                or getattr(actual,'__func__',None)is not function):
            raise ValueError('actual original Main SPOT SIM scan owner required')
        primary=None
        try:
            with original_spot_main_scan_data(self,deadline=deadline) as scan:
                result=actual()
            return result,tuple(scan['operations'])
        except BaseException as error:primary=error;raise
        finally:
            try:
                current,post=_origin('core.spot_bot_scan','ScanMixin._scan_tick')
                if current is not function or not binding.matches(current):
                    raise ValueError('original Main SPOT scan source changed')
            except BaseException as cleanup:
                if primary is None:raise
                primary.add_note('Original Main SPOT source POST: '+type(cleanup).__name__)

    def completed_operation_audit(self):
        """Actual actor-owned completed operation identities, never caller health DATA."""
        self._actor()
        if self._completed_operation_audit_overflow:raise ValueError('original operation audit capacity/retention unready')
        result=[]
        for reference,normal,capture_present,capture_reference in self._completed_operation_audit:
            operation=reference()
            if operation is not None:
                capture=None if capture_reference is None else capture_reference()
                if ((capture_present and capture is None)or operation.feature_capture is not capture):
                    raise ValueError('original completed operation capture identity changed')
                result.append((operation,normal,capture_present,capture))
        return tuple(result)

    def health(self):
        self._actor()
        writer=self.writer.health()
        return dict(component='original_spot_capture',scope=dict(self.scope),
            writer=writer,capture_failures=self._failures,
            registered_pending_bindings=len(self._pending),
            retained_owner_epochs=len(self._owner_epochs),
            pending_unconfirmed=writer['accepted']-writer['stored'],
            lifetime_evidence_records=self.backend._budget_records,
            lifetime_evidence_bytes=self.backend._budget_bytes,
            source_authority_verified=False,account_truth_verified=False,
            cash_label_qualified=False,all_five_runtime_chains_qualified=False,
            serving_authorized=False)

    def receipt_references(self,operation):
        """Export original process proof references, never rebuild it from JSON.

        A pending delivery remains None. The caller must preserve the operation
        and source objects for as long as original ACK qualification is needed.
        """
        self._actor()
        if type(operation) is not SpotCapturedOperation:
            raise ValueError('original captured spot operation required')
        from trading.native_finance_capture import native_finance_capture_observations,inspect_native_finance_capture_session
        from trading.native_finance_journal import inspect_native_finance_commit_observation
        from trading.native_owner_write_capture import native_owner_write_observations,inspect_native_owner_write_session
        from trading.native_owner_write_journal import inspect_native_owner_write_observation
        result=dict(observations=[],finance=[],owners=[])
        for observation,emission in zip(operation.observations,operation.receipt_emissions,strict=True):
            if emission['accepted']:
                result['observations'].append(self._receipt_reference(emission['record_id'],operation.context,
                    observation,self.backend.delivery_for(emission['record_id'])))
        financial={inspect_native_finance_commit_observation(obs).to_native()['request_frame_id']:obs
            for obs in native_finance_capture_observations(operation.finance_session)}
        for event in inspect_native_finance_capture_session(operation.finance_session).to_native()['events']:
            if event['phase']!='receipt_queued' or not event['detail']['accepted']:continue
            emission=event['detail'];record_id=emission['record_id']
            result['finance'].append(self._receipt_reference(record_id,operation.context,
                financial.get(emission['request_frame_id']),self.backend.delivery_for(record_id)))
        for session,context in zip(operation.owner_sessions,operation.owner_contexts,strict=True):
            owners={inspect_native_owner_write_observation(obs).to_native()['request_frame_id']:obs
                for obs in native_owner_write_observations(session)}
            for event in inspect_native_owner_write_session(session).to_native()['events']:
                if event['phase']!='receipt_queued' or not event['detail']['accepted']:continue
                emission=event['detail'];record_id=emission['record_id']
                result['owners'].append(self._receipt_reference(record_id,context,
                    owners.get(emission['request_frame_id']),self.backend.delivery_for(record_id)))
        if getattr(self,'_private_cash_capture_limits',None)is not None:
            from trading.native_training_qualification import _origin
            from trading.original_spot_entry_capture import OriginalSpotEntryObservation
            inspector,binding=_origin('trading.original_spot_entry_capture',
                'inspect_original_spot_entry_observation')
            ordinary=[];cash=[]
            for reference in result['observations']:
                if type(reference.observation)is OriginalSpotEntryObservation:
                    facts=inspector(reference.observation).to_native()
                    if facts['kind']=='original_spot_cash_read_observation_v1':
                        cash.append(reference);continue
                ordinary.append(reference)
            current,_=_origin('trading.original_spot_entry_capture',
                'inspect_original_spot_entry_observation')
            if current is not inspector or not binding.matches(current):
                raise ValueError('original cash reference inspector changed')
            result['observations']=ordinary;result['cash']=cash
        return {key:tuple(value) for key,value in result.items()}

    def shutdown_resources(self,*,timeout=2.):
        self._actor()
        if self._operation is not None:raise ValueError('spot capture operation is still active')
        self._stopping=True
        closed=self.writer.shutdown_resources(timeout=timeout)
        if closed:
            if not self.backend._closed and self.backend._worker_thread is None:
                self.backend.abandon_unstarted()
            closed_handoff_ref=getattr(self,'_closed_publication_handoff',None)
            closed_handoff=None if closed_handoff_ref is None else closed_handoff_ref()
            if closed_handoff is not None:
                from core.original_receipt_handoff import _publish_closed_spot_namespace
                try:_publish_closed_spot_namespace(closed_handoff,self)
                except Exception:self._failures+=1
            self._pending.clear()
        return closed


    def collect_private_cash_read(self,source_observation,dev_authority,*,limits):
        """Explicit DEV-only sidecar; never invoked by normal trading returns.

        Use inside observe_operation AFTER the original financial call returned.
        A later invocation may reread the same original OID, producing a new
        immutable receipt/time. It never changes an earlier ACK/fee snapshot.
        """
        self._host()
        if self._operation is None or self._stopping or self.connection.in_transaction:
            raise ValueError('private cash sidecar requires idle original finance connection and active DEV operation')
        from trading.spot_cash_native_collect import SpotCashCollectLimits
        from dataclasses import replace
        if type(limits)is not SpotCashCollectLimits:raise ValueError('actual bounded collector limits required')
        remaining=self._deadline-time.monotonic()
        if remaining<=0:raise TimeoutError('original capture operation deadline elapsed')
        effective=replace(limits,deadline_seconds=min(limits.deadline_seconds,remaining))
        effective.validate()
        from trading.native_training_qualification import _origin
        function,_=_origin('trading.original_spot_entry_capture','collect_original_spot_cash_read')
        return function(self.host,source_observation,dev_authority,limits=effective)



    def enable_private_cash_capture(self,limits,*,max_orders_per_operation=4):
        """Explicit isolated DEV opt-in, after caller bound the native service.

        Configuration is data; each read still requires the existing genuine
        finance session, original source token and live native collector cap.
        """
        self._host()
        if (self.scope['bot']not in ('SPOT','TREND')or self.scope['market_type']!='spot'
                or self._stopping or self._operation is not None or self.connection.in_transaction):
            raise ValueError('idle DEV original spot capture service required')
        from trading.spot_cash_native_collect import SpotCashCollectLimits
        if type(limits)is not SpotCashCollectLimits:
            raise TypeError('native closed collector limits required')
        limits.validate()
        if type(max_orders_per_operation)is not int or not 1<=max_orders_per_operation<=4:
            raise ValueError('bounded original private order roster required')
        self._private_cash_capture_limits=limits
        self._private_cash_capture_max_orders=max_orders_per_operation

    def _collect_private_cash_after_operation(self,operation):
        """After normal ORIGINAL return, before the native operation closes.

        No observer financial SQL or body retry. The capture is optional and
        never calls a financial method to manufacture a missing source token.
        """
        self._host()
        limits=getattr(self,'_private_cash_capture_limits',None)
        if limits is None or self.scope['mode']!='LIVE':return
        if self._operation is not operation or self.connection.in_transaction:
            raise ValueError('same live idle original operation required')
        from trading.native_training_qualification import _origin
        compiled={};roles={};profiles={}
        specs={
            'entry':('trading.original_spot_entry_capture','inspect_original_spot_entry_observation'),
            'state':('trading.original_spot_state_capture','inspect_original_spot_state_observation'),
            'runtime':('trading.original_spot_runtime_capture','inspect_original_spot_observation'),
            'recovery':('trading.original_spot_recovery_read_capture','inspect_original_spot_recovery_read_observation'),
            'source':('trading.original_spot_entry_capture','_spot_cash_original_source'),
            'receiver':('trading.spot_cash_native_collect','_receiver'),
            'authorize':('trading.spot_cash_native_collect','authorize_dev_spot_cash_collect'),
            'collect':('core.original_spot_capture_service','OriginalSpotCaptureService.collect_private_cash_read'),
        }
        for key,path in specs.items():
            roles[key],binding=_origin(*path,compiled=compiled);profiles[key]=binding.sha256
        # Inspect native registered observations first; JSON kind strings alone
        # cannot enter this roster. Newly emitted cash receipts are not rescanned.
        sources={}
        if type(operation.observations)is not list or len(operation.observations)>128:
            raise ValueError('bounded original operation observation roster required')
        for token in tuple(operation.observations):
            facts=None
            for key in ('entry','state','runtime','recovery'):
                try:facts=roles[key](token).to_native();break
                except ValueError:continue
            if facts is None:raise ValueError('foreign original source token')
            if facts['kind']=='original_spot_entry_fill_observation_v1':pass
            elif facts['kind']=='original_spot_state_write_observation_v2':
                if facts['stage']not in ('partial_wal','full_partial_wal','recovery_wal',
                        'terminal_wal','recovery_terminal_wal'):continue
            else:continue
            actual,target,origin=roles['source'](self.host,token)
            identity=(actual['entry_id'],target['symbol'],target['side'],target['order_id'])
            current=(token,target,actual['observation_id'])
            if identity in sources:
                # A repeated identical source is one read; independent recovery
                # sources with the same OID require explicit later selection.
                if sources[identity][2]!=actual['observation_id']:
                    raise ValueError('multiple original source generations for one private order')
                continue
            sources[identity]=current
            if len(sources)>self._private_cash_capture_max_orders:
                raise ValueError('original private order roster exceeds operation budget')
        for token,target,_ in sources.values():
            self._host()
            if time.monotonic()>=self._deadline:raise TimeoutError('private sidecar operation deadline')
            receiver,_,_=roles['receiver'](self.host.ex)
            markets=inspect.getattr_static(receiver,'markets',None)
            if type(markets)is not dict:
                raise ValueError('original already-loaded spot market metadata required')
            market=markets.get(target['symbol'])
            if (type(market)is not dict or market.get('spot')is not True
                    or market.get('symbol')!=target['symbol']
                    or any(type(market.get(key))is not str or not 0<len(market[key])<=80
                        for key in ('id','base','quote'))
                    or market['base']+'/'+market['quote']!=target['symbol']):
                raise ValueError('actual original source market scope differs')
            scope=dict(self.scope,symbol=target['symbol'],native_symbol=market['id'],
                base_currency=market['base'],quote_currency=market['quote'])
            cap=roles['authorize'](self.host,self.host.ex,fixture_root=self.fixture_root,scope=scope)
            # Existing genuine collector -> existing source issuer -> callback
            # -> existing Queue/Fact/Witness/Delivery. No new ACK factory.
            actual=getattr(self,'collect_private_cash_read',None)
            if (getattr(actual,'__self__',None)is not self
                    or getattr(actual,'__func__',None)is not roles['collect']):
                raise ValueError('actual original collector service target changed')
            roles['collect'](self,token,cap,limits=limits)
        post={}
        for key,path in specs.items():
            current,binding=_origin(*path,compiled=post)
            if current is not roles[key]or binding.sha256!=profiles[key]:
                raise ValueError('original sidecar consumed role changed')

    def retain_public_producer(self,observation):
        """Own parent thread emits existing anchor binding; not a finance ACK."""
        self._host()
        from trading.original_spot_runtime_capture import inspect_original_spot_observation
        facts=inspect_original_spot_observation(observation).to_native()
        if(facts['kind']!='original_spot_public_producer_observation_v1'
                or facts['entry_id']is not None or facts['scope']!=self.scope):
            raise ValueError('closed own public source DATA required')
        retained=getattr(self,'_public_producer_emissions',None)
        if retained is None:
            retained=[];self._public_producer_emissions=retained
        if len(retained)>=512:raise ValueError('bounded original public producer retention required')
        if self.start()is not True:return None
        result=enqueue_original_spot_observation(self._anchor,observation).to_native()
        if result['accepted']is not True:return None
        retained.append((observation,result))
        return result

    def public_producer_references(self):
        """Actual own observations/deliveries; never recreated from row IDs."""
        self._host()
        context=self._public_anchor_context
        return tuple(self._receipt_reference(result['record_id'],context,observation,
            self.backend.delivery_for(result['record_id']))for observation,result in
            getattr(self,'_public_producer_emissions',()))

