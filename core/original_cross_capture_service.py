"""Explicit DEV orchestration for original CROSS basket and leg observations."""
from contextlib import ExitStack, nullcontext, contextmanager

from core.original_spot_capture_service import OriginalSpotCaptureService


def invoke_topup_capture_or_original(capture, function, *, deadline):
    """Run the original exactly once despite optional capture setup/cleanup faults."""
    call_state = dict(started=False, returned=False, result=None,
                      original_error=None, original_tb=None)
    try:
        capture.invoke_topup(function, deadline=deadline, call_state=call_state)
    except BaseException as capture_error:
        if call_state['original_error'] is not None:
            if capture_error is call_state['original_error']:
                raise
            call_state['original_error'].add_note(
                'CROSS topup capture cleanup: ' + type(capture_error).__name__)
            raise call_state['original_error'].with_traceback(call_state['original_tb'])
        if not isinstance(capture_error, Exception):
            raise  # A control-flow interruption without an original primary is retained.
        if call_state['returned']:
            return call_state['result']
        if call_state['started']:
            raise  # An asynchronous interruption at call entry cannot retry.
        return function()  # Capture failed before the original call.
    if call_state['original_error'] is not None:
        raise call_state['original_error'].with_traceback(call_state['original_tb'])
    if call_state['returned']:
        return call_state['result']
    if call_state['started']:
        raise RuntimeError('original CROSS topup result is unknown; refusing a retry')
    return function()  # A capture with no original call grants no evidence.


class OriginalCrossCaptureService(OriginalSpotCaptureService):
    """Reuse the original bounded writer without conflating basket and leg IDs."""
    @contextmanager
    def capture_scan_topup(self, *, deadline):
        """Explicitly attach this issuer-thread service to the original scan call."""
        previous = getattr(self.host, '_original_cross_topup_scan_capture', None)
        if previous is not None:
            raise ValueError('original CROSS topup capture is already attached')
        self._topup_scan_deadline = deadline
        self.host._original_cross_topup_scan_capture = self
        try:
            yield self
        finally:
            if getattr(self.host, '_original_cross_topup_scan_capture', None) is self:
                del self.host._original_cross_topup_scan_capture
            self._topup_scan_deadline = None

    def invoke_topup(self, function, *, deadline, call_state):
        """Use a distinct source policy for this one actual scan invocation."""
        self._host()
        if getattr(self, '_topup_source_active', False):
            raise ValueError('nested original CROSS topup capture unavailable')
        self._topup_source_active = True
        try:
            with self.observe_operation(deadline=deadline) as operation:
                capture = self._runtime_capture(operation)
                operation.feature_capture = capture
                result = capture.invoke_entry(function, call_state=call_state)
            return result, operation
        finally:
            self._topup_source_active = False

    def _source_policy(self):
        from trading.original_persistence_receipts import digest
        if getattr(self, '_topup_source_active', False) is True:
            return digest('explicit DEV original CROSS topup scope capture v1')
        return digest('explicit DEV original CROSS basket and leg capture v1')

    def _capture_scope(self, simulation):
        return dict(bot=getattr(self.host, 'BOT_NAME', None), mode='SIM' if simulation else 'LIVE',
            venue=getattr(self._exchange, 'id', None), market_type='swap', account_scope=None)

    def _host(self):
        self._actor()
        if (self.scope['bot'] != 'CROSS' or self.scope['market_type'] != 'swap'
                or getattr(self.host, 'BOT_NAME', None) != 'CROSS'
                or type(getattr(self.host, 'simulation', None)) is not bool
                or self.host.simulation != (self.scope['mode'] == 'SIM')
                or self.host.ex is not self._exchange or self._exchange.id != self.scope['venue']
                or self.host.state is not self._state or self._state._is_futures is not True
                or self._state._bot_name != (None if self.host.simulation else 'CROSS')):
            raise ValueError('original CROSS capture host scope changed')

    def _finance_session(self, deadline, context):
        # The shared journal dispatch must recognize the separate CROSS owner
        # checkpoint. A FUTURES checkpoint cannot stand in for this caller.
        from trading.native_finance_capture import native_finance_capture_session
        return native_finance_capture_session(self.host, connection=self.connection,
            journal_capability=self.journal_capability, expected_scope=self.scope,
            deadline=deadline, receipt_context=context,
            cross_owner_observations=tuple(self._owner_epochs.values()),
            cross_owner_journal_capability=self.owner_journal_capability)

    def _state_session(self, operation):
        from trading.original_cross_state_capture import original_cross_state_capture_session
        return original_cross_state_capture_session(self.host, context=operation.context,
            fixture_root=self.fixture_root, finance_session=operation.finance_session,
            event_callback=self._on_state_observation)

    def _entry_session(self, operation):
        return nullcontext(None)

    def _runtime_capture(self, operation):
        from trading.original_cross_runtime_capture import OriginalCrossRuntimeCapture
        return OriginalCrossRuntimeCapture(self.host, context=operation.context,
            on_observation=self._on_observation, on_entry=self._on_entry,
            on_finish=self._on_rebalance_finish, deadline=self._deadline)

    def _on_rebalance_finish(self):
        from trading.native_cross_risk_param_capture import (
            active_native_cross_risk_param_observations, inspect_native_cross_risk_param_observation,
        )
        from trading.native_finance_receipt_producer import (
            enqueue_original_cross_slot_commit, enqueue_original_cross_recovery_claim,
        )

        baskets = self._operation.feature_capture._completed_baskets
        if not baskets:
            return
        tokens = active_native_cross_risk_param_observations(self.host,
            connection=self.connection, journal_capability=self.journal_capability)
        for operation_id, basket in baskets:
            matches = {'finish': [], 'claim': []}
            for token in tokens:
                facts = inspect_native_cross_risk_param_observation(token).to_native()
                if (facts['kind'] == 'native_cross_risk_cas_commit_observation_v1'
                        and facts['phase'] in matches and facts['operation_kind'] == 'rebalance'
                        and facts['apply_operation_id'] == operation_id):
                    matches[facts['phase']].append(token)
            if len(matches['finish']) > 1:
                raise ValueError('one original CROSS slot commit per basket required')
            if matches['finish']:
                self._emit_observation(matches['finish'][0],
                    lambda binding, observation: enqueue_original_cross_slot_commit(binding, observation, basket))
            if len(matches['claim']) == 1:
                self._emit_observation(matches['claim'][0],
                    lambda binding, observation: enqueue_original_cross_recovery_claim(binding, observation, basket))

    def _receipt_reference(self, *args):
        from core.original_cross_receipt_reader import CrossReceiptReference
        return CrossReceiptReference(*args)

    def _on_entry(self, entry):
        self._host()
        if self._operation is None:
            raise ValueError('original CROSS capture operation is absent')
        if self._owner_stack is not None:
            previous, self._owner_stack = self._owner_stack, None
            interruption = self._close_stack(previous, None)
            if interruption is not None:
                raise interruption
        if self.scope['mode'] == 'SIM':
            return
        from trading.native_owner_write_capture import (
            native_owner_write_session, native_owner_write_receipt_binding,
        )
        context = self._context('owner', entry['entry_id'])
        stack = ExitStack()
        try:
            session = stack.enter_context(native_owner_write_session(self.host,
                connection=self.connection, journal_capability=self.journal_capability,
                owner_journal_capability=self.owner_journal_capability,
                expected_scope=self.scope, entry_id=entry['entry_id'], symbol=entry['symbol'],
                direction=entry['direction'], deadline=self._deadline, receipt_context=context))
            binding = native_owner_write_receipt_binding(session)
            self.backend.register_binding(binding)
        except BaseException as primary:
            self._close_stack(stack, primary)
            raise
        self._operation.owner_sessions.append(session)
        self._operation.owner_contexts.append(context)
        self._operation.bindings.append(binding)
        self._owner_stack = stack

    def _on_observation(self, observation):
        from trading.native_finance_receipt_producer import enqueue_original_cross_observation
        self._remember_owner_epochs()
        self._emit_observation(observation, enqueue_original_cross_observation)

    def _on_state_observation(self, observation):
        from trading.native_finance_receipt_producer import enqueue_original_cross_state_observation
        self._emit_observation(observation, enqueue_original_cross_state_observation)

    def health(self):
        result = super().health()
        result['component'] = 'original_cross_capture'
        return result
