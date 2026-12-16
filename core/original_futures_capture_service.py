"""Explicit DEV orchestration around the original FUTURES LONG/SHORT caller."""
from contextlib import ExitStack, nullcontext
from collections import deque
from functools import partial
import math
import time

from core.original_spot_capture_service import OriginalSpotCaptureService
from trading.native_finance_receipt_producer import (
    enqueue_original_futures_observation, enqueue_original_futures_state_observation,
)


class OriginalFuturesCaptureService(OriginalSpotCaptureService):
    """Reuse the bounded writer lifecycle, preserving swap units and callers."""

    def _source_policy(self):
        from trading.original_persistence_receipts import digest
        return digest('explicit DEV original FUTURES swap capture orchestration v1')

    def _capture_scope(self,simulation):
        return dict(bot=getattr(self.host,'BOT_NAME',None),mode='SIM' if simulation else 'LIVE',
            venue=getattr(self._exchange,'id',None),market_type='swap',account_scope=None)

    def _host(self):
        self._actor()
        if (self.scope['bot'] != 'FUTURES' or self.scope['market_type'] != 'swap'
                or getattr(self.host,'BOT_NAME',None) != 'FUTURES'
                or type(getattr(self.host,'simulation',None)) is not bool
                or self.host.simulation != (self.scope['mode']=='SIM')
                or getattr(self.host,'ex',None) is not self._exchange
                or getattr(self._exchange,'id',None) != self.scope['venue']
                or getattr(self.host,'state',None) is not self._state
                or getattr(self._state,'_bot_name',None) != ('FUTURES' if self.scope['mode']=='LIVE' else None)
                or getattr(self._state,'_is_futures',None) is not True):
            raise ValueError('original FUTURES capture host scope changed')

    def _finance_session(self,deadline,context,*,setup_deadline_monotonic=None):
        from trading.native_finance_capture import native_finance_capture_session
        return native_finance_capture_session(self.host,connection=self.connection,
            journal_capability=self.journal_capability,expected_scope=self.scope,
            deadline=deadline,receipt_context=context,
            futures_owner_observations=tuple(self._owner_epochs.values()),
            futures_owner_journal_capability=self.owner_journal_capability,
            futures_cost_callback=(self._on_fragment_cost_observation
                if getattr(self,'_fragment_cost_capture_enabled',False) is True else None),
            setup_deadline_monotonic=setup_deadline_monotonic)

    def _state_session(self,operation):
        from trading.original_futures_state_capture import original_futures_state_capture_session
        return original_futures_state_capture_session(self.host,context=operation.context,
            fixture_root=self.fixture_root,finance_session=operation.finance_session,
            event_callback=self._on_state_observation)

    def _entry_session(self,operation):
        return nullcontext(None)

    def _runtime_capture(self,operation):
        from trading.original_futures_runtime_capture import OriginalFuturesRuntimeCapture
        enabled=getattr(self,'_public_sources_enabled',False) is True
        if enabled and not hasattr(self,'_public_source_cache'):
            from trading.native_training_qualification import _origin
            factory,binding=_origin('trading.original_futures_public_capture','_new_original_futures_source_cache')
            cache=factory(self)
            if not binding.matches(factory):raise ValueError('original FUTURES source cache factory changed')
            self._public_source_cache=cache
        capture=OriginalFuturesRuntimeCapture(self.host,context=operation.context,
            on_feature=self._on_feature,on_observation=self._on_observation,
            public_source_cache=self._public_source_cache if enabled else None,public_sources_enabled=enabled)
        capture.market_sources_enabled=getattr(self,'_market_sources_enabled',False)is True
        capture.entry_admin_enabled=getattr(self,'_entry_admin_capture_enabled',False)is True
        return capture

    def enable_entry_admin_capture(self):
        """Idle DEV opt-in; no setter, claim, network or SQL operation."""
        self._host()
        if self._stopping or self._operation is not None or self.connection.in_transaction:
            raise ValueError('idle original FUTURES service required for entry admin capture')
        self._entry_admin_capture_enabled=True

    def enable_public_source_capture(self):
        """Explicit existing DEV service only; performs no SDK or market call."""
        self._host()
        if self._stopping or self._operation is not None:
            raise ValueError('public sources require an idle original FUTURES service')
        self._public_sources_enabled=True

    def _receipt_reference(self,*args):
        from core.original_futures_receipt_reader import FuturesReceiptReference
        return FuturesReceiptReference(*args)

    def _on_feature(self,observation):
        self._host()
        if self._operation is None:
            raise ValueError('FUTURES capture operation is absent')
        if self._owner_stack is not None:
            previous=self._owner_stack;self._owner_stack=None
            interruption=self._close_stack(previous,None)
            if interruption is not None:
                raise interruption
        if self.scope['mode']=='SIM':
            return
        from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE

        deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError('original FUTURES owner registration deadline expired')
        from trading.original_futures_runtime_capture import inspect_original_futures_observation
        from trading.native_owner_write_capture import (
            native_owner_write_session, native_owner_write_receipt_binding,
        )
        facts=inspect_original_futures_observation(observation).to_native()
        # The original swap caller claims the BASE operand. It keeps the
        # full BASE/USDT:USDT symbol for its exchange SDK, not for the registry.
        full_symbol=facts['symbol']
        if type(full_symbol) is not str or not full_symbol.endswith('/USDT:USDT'):
            raise ValueError('original USDT-margined FUTURES symbol required')
        symbol=full_symbol.removesuffix('/USDT:USDT')
        context=self._context('owner',facts['entry_id'])
        stack=ExitStack()
        try:
            session=stack.enter_context(native_owner_write_session(self.host,
                connection=self.connection,journal_capability=self.journal_capability,
                owner_journal_capability=self.owner_journal_capability,
                expected_scope=self.scope,entry_id=facts['entry_id'],symbol=symbol,
                direction=facts['direction'], deadline=self._deadline, receipt_context=context,
                admission_deadline_monotonic=deadline))
            binding=native_owner_write_receipt_binding(session)
            options = {} if deadline is None else {'deadline_monotonic': deadline}
            self.backend.register_binding(binding, **options)
        except BaseException as primary:
            self._close_stack(stack,primary)
            raise
        self._operation.owner_sessions.append(session)
        self._operation.owner_contexts.append(context)
        self._operation.bindings.append(binding)
        self._owner_stack=stack

    def _on_observation(self,observation):
        from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE

        deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        enqueue = enqueue_original_futures_observation
        if deadline is not None:
            if time.monotonic() >= deadline:
                raise TimeoutError('original FUTURES observation deadline expired')
            enqueue = partial(enqueue, deadline_monotonic=deadline)
        self._remember_owner_epochs()
        self._emit_observation(observation, enqueue)

    def _on_state_observation(self,observation):
        self._emit_observation(observation,enqueue_original_futures_state_observation)

    def health(self):
        health=super().health()
        health['component']='original_futures_capture'
        return health

    def enable_fragment_cost_capture(self):
        """Explicit DEV opt-in; no default runtime or native funding policy change."""
        self._host()
        if self._stopping or self._operation is not None or self.connection.in_transaction:
            raise ValueError('idle original FUTURES capture service required')
        self._fragment_cost_capture_enabled=True

    def _on_fragment_cost_observation(self,observation):
        self._host()
        if getattr(self,'_fragment_cost_capture_enabled',False) is not True or self._operation is None:
            raise ValueError('original FUTURES cost capture is not enabled')
        from trading.native_training_qualification import _origin
        inspector,_=_origin('trading.original_futures_runtime_capture','inspect_original_futures_observation')
        facts=inspector(observation).to_native()
        if (facts['kind']!='original_futures_fragment_cost_observation_v1'
                or facts['invocation_id']!=self._operation.context.invocation_id
                or facts['context_request_sha256']!=self._operation.context.request_sha256):
            raise ValueError('original FUTURES cost operation differs')
        self._emit_observation(observation,enqueue_original_futures_observation)

    def receipt_references(self,operation):
        references=super().receipt_references(operation)
        if getattr(self,'_fragment_cost_capture_enabled',False) is not True:return references
        from trading.native_training_qualification import _origin
        inspector,_=_origin('trading.original_futures_runtime_capture','inspect_original_futures_observation')
        ordinary=[];cost=[];private=[];entry_private=[]
        from trading.original_futures_runtime_capture import OriginalFuturesObservation
        for reference in references['observations']:
            if type(reference.observation) is OriginalFuturesObservation:
                facts=inspector(reference.observation).to_native()
                if facts['kind']=='original_futures_fragment_cost_observation_v1':
                    cost.append(reference);continue
                if facts['kind']=='original_futures_private_cost_read_observation_v1' and getattr(self,'_futures_private_cost_limits',None)is not None:
                    if facts['schema_version']==2:entry_private.append(reference)
                    else:private.append(reference)
                    continue
            ordinary.append(reference)
        references['observations']=tuple(ordinary);references['cost']=tuple(cost)
        if getattr(self,'_futures_private_cost_limits',None)is not None:
            references['private_cost']=tuple(private);references['private_entry']=tuple(entry_private)
        return references


    def enable_private_cost_capture(self,*,limits=None,funding_window=None,max_fragments_per_operation=4):
        """Explicit isolated DEV opt-in, no network/DB read or automatic runtime enable."""
        self._host()
        if self._operation is not None or self._stopping or self.connection.in_transaction:
            raise ValueError('idle original FUTURES service required')
        from trading.native_training_qualification import _origin
        from trading.spot_cash_native_collect import FuturesPrivateCostLimits
        limits=FuturesPrivateCostLimits()if limits is None else limits
        validator,_=_origin('trading.spot_cash_native_collect','FuturesPrivateCostLimits.validate')
        if type(limits)is not FuturesPrivateCostLimits or getattr(type(limits),'validate',None)is not validator:
            raise ValueError('native FUTURES limits type/source required')
        validator(limits)
        if type(max_fragments_per_operation)is not int or not 1<=max_fragments_per_operation<=4:
            raise ValueError('bounded original financial fragment roster required')
        if funding_window is not None and(type(funding_window)is not tuple or len(funding_window)!=2
                or any(type(v)is not int or not 0<v<2**63 for v in funding_window)
                or not funding_window[0]<=funding_window[1]or funding_window[1]-funding_window[0]>7*86400000):
            raise ValueError('funding query bounds are explicit data, not complete coverage')
        self.enable_fragment_cost_capture()
        self._futures_private_cost_limits=limits
        self._futures_private_funding_window=funding_window
        self._futures_private_fragment_max=max_fragments_per_operation

    def _collect_futures_private_cost_after_operation(self,operation):
        """Only after normal original return, before existing contexts/queue seal."""
        self._host()
        if self.scope['mode']!='LIVE':return
        if self._operation is not operation or self.connection.in_transaction:
            raise ValueError('same live original operation with idle SQL required')
        from dataclasses import replace
        from trading.native_training_qualification import _origin
        specs={
            'inspect':('trading.original_futures_runtime_capture','inspect_original_futures_observation'),
            'commits':('trading.native_finance_capture','native_finance_capture_observations'),
            'inspect_commit':('trading.native_finance_journal','inspect_native_finance_commit_observation'),
            'collect':('trading.original_futures_runtime_capture','collect_original_futures_private_cost_read'),
            'collect_entry':('trading.original_futures_runtime_capture','collect_original_futures_entry_private_reads'),
            'enqueue':('trading.native_finance_receipt_producer','enqueue_original_futures_observation'),
        }
        compiled={};roles={};profiles={}
        for key,role in specs.items():
            function,binding=_origin(*role,compiled=compiled);roles[key]=function;profiles[key]=binding.sha256
        if type(operation.observations)is not list or len(operation.observations)>128:
            raise ValueError('bounded current opaque FUTURES operation required')
        sources=[];entries=[]
        for token in tuple(operation.observations):
            try:facts=roles['inspect'](token).to_native()
            except ValueError:continue
            if facts['kind']=='original_futures_fragment_cost_observation_v1':sources.append((token,facts))
            elif facts['kind']=='original_futures_entry_observation_v1':entries.append(token)
        if len(sources)>self._futures_private_fragment_max:raise ValueError('private fragment capture roster budget')
        if len(entries)>1:raise ValueError('one actual original Entry per capture operation required')
        for entry in entries:
            reads=roles['collect_entry'](self.host,entry,connection=self.connection,
                journal_capability=self.journal_capability,fixture_root=self.fixture_root,
                context=operation.context,deadline=self._deadline,limits=self._futures_private_cost_limits)
            for observation in reads:self._emit_observation(observation,roles['enqueue'])
        commits=roles['commits'](operation.finance_session)
        if type(commits)is not tuple or len(commits)>128:raise ValueError('bounded genuine finance ACK roster required')
        actual={}
        for token in commits:
            facts=roles['inspect_commit'](token).to_native();key=facts['request_frame_id']
            if key in actual:raise ValueError('ambiguous original finance request ACK')
            actual[key]=token
        for token,source in sources:
            ack=actual.get(source['request_frame_id'])
            if ack is None:
                # No order retry, no historical ACK minted from a later row.
                self._failures+=1;continue
            remaining=self._deadline-time.monotonic()
            if remaining<=0:raise TimeoutError('private read cannot extend original operation deadline')
            limits=replace(self._futures_private_cost_limits,
                deadline_seconds=min(remaining,self._futures_private_cost_limits.deadline_seconds))
            observation=roles['collect'](self.host,token,ack,connection=self.connection,
                journal_capability=self.journal_capability,fixture_root=self.fixture_root,
                context=operation.context,deadline=self._deadline,limits=limits,funding_window=self._futures_private_funding_window)
            self._emit_observation(observation,roles['enqueue'])
        post={}
        for key,role in specs.items():
            function,binding=_origin(*role,compiled=post)
            if function is not roles[key]or binding.sha256!=profiles[key]:raise ValueError('actual private collector service role changed')


    def enable_market_source_capture(self):
        """Idle explicit DEV opt-in, including writer launch before scan timing."""
        self._host()
        if self._stopping or self._operation is not None or self.connection.in_transaction:
            raise ValueError('idle original FUTURES market service required')
        if self.start() is not True:
            raise ValueError('original FUTURES market writer could not launch')
        self.enable_public_source_capture()
        # Diagnostics only; no observation, ACK, price or authority in this ring.
        try:
            data=getattr(self,'_market_source_data',None)
            if data is None:data={};self._market_source_data=data
            if type(data)is dict and 'native_trace_costs' not in data:
                data['native_trace_costs']=deque(maxlen=64)
        except Exception:pass  # Diagnostics cannot prevent original capture.
        self._market_sources_enabled=True

    def invoke_scan(self,*,deadline):
        """One original scan, preserving separate original entry operations."""
        self._host()
        if getattr(self,'_market_sources_enabled',False)is not True:
            raise ValueError('explicit original FUTURES market capture required')
        from trading.native_training_qualification import (
            OriginalQuoteSourceDeadlineExpired, _ORIGINAL_QUOTE_SOURCE_DEADLINE,
            _origin, _require_quote_source_time,
            original_quote_source_deadline,
        )
        if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= time.monotonic():
            raise ValueError('live unchanged original scan deadline required')
        with original_quote_source_deadline(deadline):
            from trading.original_futures_market_capture import _ScanScope
            native,binding=_origin('core.futures_bot_scan','FuturesScanMixin._scan_tick')
        function=self.host._scan_tick
        if getattr(function,'__self__',None)is not self.host or getattr(function,'__func__',None)is not native:
            raise ValueError('actual original own FUTURES scan required')
        scan_scope=_ScanScope(self,deadline)
        with scan_scope as scope:
            result=function(deadline_monotonic=deadline)
            operations=tuple(scope['operations'])
            child_nodes=tuple(body for _,body,_ in scope['nodes'] if body['entry_id'] is not None)
        post_verified = False
        try:
            with original_quote_source_deadline(deadline):
                post_deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
                _require_quote_source_time(post_deadline)
                if not binding.matches(native):
                    raise ValueError('original FUTURES scan POST changed')
                _require_quote_source_time(post_deadline)
            post_verified = True
        except OriginalQuoteSourceDeadlineExpired:
            self._failures += 1
        if post_verified:
            scan_scope.retain_timed_out_ticker_clone()
        if operations:
            # Transfer bounded ownership before inspecting the DAG. A later
            # reader can retry selection even if this scan's handoff stops.
            roster = tuple(getattr(self, '_market_producer_emissions', {}).values())
            for operation in operations:
                operation._futures_market_producer_emissions = roster
        if post_verified:
            try:
                self._handoff_scan_market_producers(operations, child_nodes, deadline_monotonic=deadline)
            except Exception:
                # A failed handoff must keep the service's evidence for retry.
                self._failures += 1
        return result,operations

    def _sweep_market_producers(self, *, deadline_monotonic=None, protected=(), single_slot=False):
        from trading.native_training_qualification import _require_quote_source_time

        retained = getattr(self, '_market_producer_emissions', {})
        reclaimable = getattr(self, '_market_producer_reclaimable', set())
        options = {} if deadline_monotonic is None else {'deadline_monotonic': deadline_monotonic}
        for identity in tuple(reclaimable):
            if deadline_monotonic is not None:
                _require_quote_source_time(deadline_monotonic)
            if identity in protected:
                continue
            _, result, _ = retained[identity]
            delivery = self.backend.delivery_for(result['record_id'], **options)
            if deadline_monotonic is not None:
                _require_quote_source_time(deadline_monotonic)
            if delivery is not None:
                del retained[identity]
                reclaimable.remove(identity)
                if single_slot:
                    return

    def _handoff_scan_market_producers(self, operations, child_nodes, *, deadline_monotonic=None):
        """Transfer the original tokens, then retire detached writer-confirmed pairs."""
        from trading.native_training_qualification import _require_quote_source_time
        from trading.original_futures_market_capture import _market_reference_dependencies

        retained = getattr(self, '_market_producer_emissions', {})
        if not retained:
            return

        def parent_roster(pending, children):
            selected = set()
            parents = {}
            while pending:
                if deadline_monotonic is not None:
                    _require_quote_source_time(deadline_monotonic)
                identity = pending.pop()
                if identity in selected:
                    continue
                selected.add(identity)
                if identity in children:
                    pending.extend(ref['observation_id']
                                   for ref in _market_reference_dependencies(
                                       children[identity], deadline_monotonic=deadline_monotonic))
                else:
                    emission = retained[identity]
                    pending.extend(emission[2])
                    parents[identity] = emission
            return parents

        data = getattr(self, '_market_source_data', {})
        cache_nodes = [data[key]['node'] for key in ('catalog', 'regime') if key in data]
        cache_nodes.extend(point['node'] for key in ('clone_points', 'ticker_points')
                           for point in data.get(key, ()))
        pinned = parent_roster([node[1]['observation_id'] for node in cache_nodes], {})
        children = {}
        entry_roots = {}
        for body in child_nodes:
            if deadline_monotonic is not None:
                _require_quote_source_time(deadline_monotonic)
            identity = body['observation_id']
            children[identity] = body
            if body['phase'] == 'entry_link':
                context = (body['invocation_id'], body['context_request_sha256'])
                entry_roots.setdefault(context, []).append(identity)
        transfers = []
        for operation in operations:
            if deadline_monotonic is not None:
                _require_quote_source_time(deadline_monotonic)
            context = (operation.context.invocation_id, operation.context.request_sha256)
            parents = parent_roster(list(entry_roots.get(context, ())), children)
            transfers.append((operation, tuple(parents.values())))
        reclaimable = set(retained).difference(pinned)
        if deadline_monotonic is not None:
            _require_quote_source_time(deadline_monotonic)
        for operation, emissions in transfers:
            operation._futures_market_producer_emissions = emissions
        self._market_producer_reclaimable = reclaimable
        self._sweep_market_producers(deadline_monotonic=deadline_monotonic)

    def retain_market_producer(self,observation,*,deadline_monotonic=None):
        """Actual existing anchor emission, retaining genuine native delivery."""
        self._host()
        from trading.native_training_qualification import (
            _ORIGINAL_QUOTE_SOURCE_DEADLINE, original_quote_source_deadline,
        )
        with original_quote_source_deadline(deadline_monotonic):
            deadline_monotonic = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise TimeoutError('original market producer deadline expired')
            from trading.original_futures_market_capture import _market_reference_dependencies
            from trading.original_futures_runtime_capture import inspect_original_futures_observation

            facts=inspect_original_futures_observation(observation).to_native()
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise TimeoutError('original market producer deadline expired')
        if(facts['kind']!='original_futures_market_source_observation_v1'or facts['entry_id']is not None
                or facts['scope']!=self.scope or getattr(self,'_market_sources_enabled',False)is not True):
            raise ValueError('own original FUTURES parent market producer required')
        retained=getattr(self,'_market_producer_emissions',None)
        if retained is None:retained={};self._market_producer_emissions=retained
        identity = facts['observation_id']
        if identity in retained:
            existing, result, _ = retained[identity]
            if existing is not observation:
                raise ValueError('original market producer identity changed')
            return result
        if len(retained) >= 512 and deadline_monotonic is None:
            self._sweep_market_producers()
            if len(retained) >= 512:
                raise ValueError('bounded original market producer retention required')
        dependencies = tuple(ref['observation_id'] for ref in _market_reference_dependencies(
            facts, deadline_monotonic=deadline_monotonic))
        options = {}
        if deadline_monotonic is None:
            if self.start()is not True:return None
        else:
            # Opening a writer thread on the quote path has no bounded start
            # contract. A quote may use only the already launched owner.
            if self._stopping or not self.writer._start_succeeded or self.writer._close_requested:
                return None
            options['deadline_monotonic'] = deadline_monotonic
            if len(retained) >= 512:
                # A previous scan marked these candidates as detached. A
                # newer producer can still reference them before the next handoff.
                protected = set(dependencies)
                for _, _, parents in retained.values():
                    protected.update(parents)
                self._sweep_market_producers(deadline_monotonic=deadline_monotonic,
                                             protected=protected, single_slot=True)
                if len(retained) >= 512:
                    raise ValueError('bounded original market producer retention required')
        result=enqueue_original_futures_observation(self._anchor,observation,**options).to_native()
        if result['accepted']is not True:
            self._failures+=1
            return None
        retained[identity] = (observation, result, dependencies)
        return result

    def market_producer_references(self):
        self._host()
        return self._market_producer_references(getattr(self, '_market_producer_emissions', {}).values())

    def _market_producer_references(self, emissions):
        context=self._public_anchor_context
        return tuple(self._receipt_reference(result['record_id'],context,observation,
            self.backend.delivery_for(result['record_id']))for observation,result,_ in emissions)

    def market_references_for(self,operation):
        """Select the genuine bounded DAG for one captured original Entry.

        Parent contexts remain their own anchor contexts. They are never
        rewritten as a child finance operation or recreated from SQL IDs.
        """
        self._host()
        from trading.original_futures_runtime_capture import inspect_original_futures_observation
        from trading.original_futures_market_capture import _market_reference_dependencies
        from trading.original_persistence_receipts import digest
        child=self.receipt_references(operation)
        emissions = getattr(operation, '_futures_market_producer_emissions', None)
        parent_refs = (self.market_producer_references() if emissions is None
                       else self._market_producer_references(emissions))
        references=(*parent_refs,*child['observations'])
        records={};links=[]
        for reference in references:
            try:body=inspect_original_futures_observation(reference.observation).to_native()
            except ValueError:continue
            if body['kind']!='original_futures_market_source_observation_v1':continue
            identity=body['observation_id']
            if identity in records and records[identity][0]!=reference:
                raise ValueError('ambiguous original market source location')
            records[identity]=(reference,body)
            if(body['phase']=='entry_link'and body['invocation_id']==operation.context.invocation_id
                    and body['context_request_sha256']==operation.context.request_sha256):links.append(body)
        if len(links)!=1:raise ValueError('one actual original market Entry link required')
        pending=[dict(observation_id=links[0]['observation_id'],sha256=digest(links[0]),phase='entry_link')]
        selected={}
        while pending:
            ref=pending.pop();identity=ref['observation_id']
            if identity in selected:continue
            found=records.get(identity)
            if found is None:raise ValueError('original selected market source missing')
            reference,body=found
            if digest(body)!=ref['sha256']or body['phase']!=ref['phase']:
                raise ValueError('original selected source reference differs')
            selected[identity]=reference
            if len(selected)>128:raise ValueError('bounded selected original market receipt DAG required')
            pending.extend(_market_reference_dependencies(body))
        if emissions is not None:
            selected_ids = {reference.record_id for reference in selected.values()}
            operation._futures_market_producer_emissions = tuple(
                emission for emission in emissions if emission[1]['record_id'] in selected_ids
            )
        return tuple(selected.values())
