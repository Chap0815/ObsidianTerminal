"""Original FUTREND reconciliation observations, never restart/issuer authority.

The initial file load, TradeState construction and entry-recovery barriers are
outside this root. Existing native receipt/graph budgets and failure semantics
apply; only actual original calls supply state, position and claim operands.
"""
import os
import dis
import sys
import threading
from types import ModuleType
from contextvars import ContextVar

ROOT_SERVICE = 'host.startup_reconciliation'
STARTUP_GRAPH_KIND = 'original_futrend_startup_graph_event_v1'
STARTUP_GRAPH_SCHEMA = 14
_ROLES = frozenset('''host.C host._get_contract_size host._record_offline_close
host._record_position_integrity_health host._record_private_api_health
host._still_open_on_exchange service._fetch_futures_contracts
service._persist_offline_accounting_replay service._record_futures_external_partial
service._restore_futures_basis_claims service.add_position_if_absent
service.claim_recovery_metadata service.cleanup_accounted_close_state
service.emit_startup_integrity service.get_all_claimed_bases
service.get_maintenance_margin_rate service.get_open_positions_db
service.get_order_intent service.promote_position_generation
service.remove_open_position service.safe_fetch_positions service.try_claim_orphan
source.now_utc state.get state.get_all state.has'''.split())
_BOUND = frozenset(name for name in _ROLES if name.startswith(('host.', 'state.')))
FAMILY = dict(name='startup', schema=STARTUP_GRAPH_SCHEMA, kind=STARTUP_GRAPH_KIND,
    root=ROOT_SERVICE, caller_kind='private_startup_reconciliation',
    facts=('telemetry_phase',), startup_layout=True, root_arity=1,
    services=_ROLES | {ROOT_SERVICE, 'context.factory', 'context.enter', 'context.exit',
        'exchange.fetch_positions', 'service.try_consume_api_call', 'service.record_api_error'},
    bound_services=_BOUND,
    fixed={ROOT_SERVICE: ('core.futures_bot_reconcile', 'FuturesReconcileMixin._startup_reconciliation'),
        **{name: ('bot_utils.trade_state', 'TradeState.' + name.split('.')[1])
           for name in ('state.get', 'state.get_all', 'state.has')},
        **{'service.' + name: ('core.database', name) for name in
           ('get_all_claimed_bases', 'get_open_positions_db', 'get_order_intent',
            'remove_open_position', 'try_claim_orphan')},
        'source.now_utc': ('core.clock', 'now_utc')})


def _callsite_plan(function):
    """Invocation-local points from the origin-matched code, never frame values."""
    from types import CodeType
    helpers = {'_startup_prepare': 'prepare', '_startup_finish': 'finish',
        '_startup_caught': 'caught', '_startup_return': 'return', '_startup_context': 'context'}
    pending = [function.__code__]
    plan = {}
    while pending:
        code = pending.pop()
        if len(plan) >= 64:
            raise ValueError('bounded startup code plan required')
        ops = list(dis.get_instructions(code, show_caches=True))
        if len(ops) > 50000:
            raise ValueError('bounded startup instruction plan required')
        row = dict(code=code, prepare={}, finish={}, caught={}, return_points={}, context={}, enter=set(), exit=set())
        for index, op in enumerate(ops):
            if code is function.__code__ and op.opname in ('STORE_FAST','STORE_DEREF','DELETE_FAST','DELETE_DEREF') and op.argval in ('self','telemetry_phase'):
                raise ValueError('startup frame arguments cannot be rebound')
            if op.opname == 'BEFORE_WITH' and index+1<len(ops) and ops[index+1].argval=='_startup_scope':
                row['enter'].add(op.offset)
                for other in ops[index+1:]:
                    if other.positions==op.positions and other.opname in ('CALL','WITH_EXCEPT_START'):
                        row['exit'].add(other.offset)
                        next_index=ops.index(other)+1
                        while next_index<len(ops) and ops[next_index].opname=='CACHE':
                            row['exit'].add(ops[next_index].offset);next_index+=1
            kind = helpers.get(op.argval) if op.opname in ('LOAD_GLOBAL','LOAD_FAST','LOAD_DEREF') else None
            if kind is None:
                continue
            candidates=[(j,item) for j,item in enumerate(ops[index+1:],index+1)
                if item.opname in ('CALL','CALL_FUNCTION_EX')
                and (item.positions.lineno,item.positions.col_offset)==(op.positions.lineno,op.positions.col_offset)]
            if not candidates:
                raise ValueError('actual startup helper call required')
            # A WITH cleanup can reuse its factory expression's positions;
            # the first following matching CALL is the helper invocation.
            call_index, call = candidates[0]
            between=ops[index+1:call_index]
            role=None;packet=None;ticket=None
            if kind=='prepare':
                role=next((x.argval for x in between if x.opname=='LOAD_CONST' and type(x.argval)is str and x.argval in _ROLES),None)
                packet=next((x.argval for x in between if x.opname.startswith('LOAD_') and type(x.argval)is str and x.argval.startswith('_startup_operands_')),None)
                if role is None or packet is None:
                    raise ValueError('closed startup PRE operands required')
                ticket=packet.replace('_operands_','_ticket_')
            elif kind=='finish':
                ticket=next((x.argval for x in between if x.opname.startswith('LOAD_') and type(x.argval)is str and x.argval.startswith('_startup_ticket_')),None)
                if ticket is None:raise ValueError('closed startup POST ticket required')
                packet=ticket.replace('_ticket_','_operands_')
            mapping=row['return_points' if kind=='return' else kind]
            mapping[call.offset]=(role,packet,ticket)
            j=call_index+1
            while j<len(ops) and ops[j].opname=='CACHE':
                mapping[ops[j].offset]=(role,packet,ticket);j+=1
        plan[id(code)]=row
        pending.extend(value for value in code.co_consts if type(value)is CodeType)
    if len(plan[id(function.__code__)]['enter'])!=1:
        raise ValueError('one actual startup observer scope required')
    return plan


class _StartupRoot:
    """Bracket the executing original method; never call its body indirectly."""
    def __init__(self, host, phase):
        self.host, self.phase = host, phase
        self.frame = self.invocation = self.payload = self.function = self.binding = None
        self.session = self.root = None
        self.tokens = []
        self.pending = []
        self.returned = False
        self.plan = {}

    def matches(self):
        if self.frame is None or self.invocation is None:
            return False
        from core import futures_bot_reconcile as reconcile
        return (self.invocation.payload is self.payload
            and vars(self.invocation).get('startup_payload') is self.payload
            and reconcile.FuturesReconcileMixin._startup_reconciliation is self.function
            and self.frame.f_code is self.function.__code__
            and self.frame.f_globals is self.function.__globals__
            and (threading.get_ident(), os.getpid()) == self.thread_process
            and self.binding.matches(self.function))

    def site(self, frame, kind):
        row=self.plan.get(id(frame.f_code))
        if (row is None or row['code'] is not frame.f_code
                or frame.f_globals is not self.function.__globals__
                or frame is not self.frame and frame.f_back is not self.frame
                or not _StartupRoot.matches(self)):
            return None
        return row['return_points' if kind=='return' else kind].get(frame.f_lasti)

    def exit_caller(self, frame):
        row=self.plan.get(id(frame.f_code))
        return (frame is self.frame and row is not None and row['code'] is frame.f_code
            and frame.f_globals is self.function.__globals__
            and frame.f_lasti in row['exit'])

    def __enter__(self):
        try:
            recorder = getattr(self.host, '_original_runtime_capture', None)
        except Exception:
            recorder = None
        if recorder is None:
            return self
        from trading.original_runtime_capture import RuntimeCapture, _RUNTIME, _note
        if type(recorder) is not RuntimeCapture or recorder.owner is not self.host or not recorder.close_ports:
            return self
        from trading.original_close_capture import NativeCloseSession, _CLOSE
        from trading.original_service_port_capture import _PORT
        try:
            # Qualification is passive before source reads or queue preparation.
            # The original policy still executes on an unqualified caller.
            from _thread import LockType, RLock
            state_module = sys.modules.get('bot_utils.trade_state')
            state_class = vars(state_module).get('TradeState') if type(state_module) is ModuleType else None
            state = self.host.state
            values = object.__getattribute__(state, '__dict__') if type(state) is state_class else {}
            state_lock, registry = values.get('_lock'), values.get('_registry_lock')
            if (type(state_lock) is not LockType or state_lock.locked()
                    or type(registry) is not RLock or registry._is_owned()):
                raise ValueError('startup capture requires unlocked original State/Registry')
            database = sys.modules.get('core.database')
            local = vars(database).get('_conn_local') if type(database) is ModuleType else None
            connection = getattr(local, 'conn', None) if local is not None else None
            if connection is not None and connection.in_transaction:
                raise ValueError('startup capture refuses a borrowed SQL transaction')
            from trading.native_training_qualification import _origin
            self.function, self.binding = _origin('core.futures_bot_reconcile',
                'FuturesReconcileMixin._startup_reconciliation')
            self.plan = _callsite_plan(self.function)
            self.frame = sys._getframe(1)
            self.thread_process = threading.get_ident(), os.getpid()
            if (self.frame.f_code is not self.function.__code__
                    or self.frame.f_globals is not self.function.__globals__
                    or self.frame.f_locals.get('self') is not self.host
                    or self.frame.f_locals.get('telemetry_phase') != self.phase
                    or self.frame.f_lasti not in self.plan[id(self.function.__code__)]['enter']
                    or self.phase not in ('startup', 'reconcile')):
                raise ValueError('startup capture lacks its executing original method')
            # The executing class function has explicit self in its operands.
            # Do not record a bound method plus a second self argument.
            target = self.function
            self.invocation = recorder._begin('private_startup_reconciliation',
                {'telemetry_phase': self.phase}, target)
            self.payload = self.invocation.payload
            self.invocation.startup_caller_frame = self
            self.tokens.append((_RUNTIME, _RUNTIME.set(self.invocation)))
            self.session = NativeCloseSession(self.invocation, self.host, family='startup')
            self.tokens.append((_CLOSE, _CLOSE.set(self.session)))
            self.root = self.session.begin(ROOT_SERVICE, target, (self.host,),
                {'telemetry_phase': self.phase}, graph_role='root')
            self.tokens.append((_PORT, _PORT.set(self.root)))
        except Exception:
            _note(recorder, 'capture_failures')
            self._reset()
            self.session = self.root = None
            # An unqualified root cannot borrow another invocation's receipts.
            for context in (_RUNTIME, _CLOSE, _PORT):
                self.tokens.append((context, context.set(None)))
        except BaseException:
            primary = sys.exception()
            try:
                self._reset()
            except BaseException as cleanup:
                try: BaseException.add_note(primary, 'Startup capture reset: ' + type(cleanup).__name__)
                except BaseException: pass
            self.frame = None
            raise
        return self

    def _reset(self):
        failure = None
        while self.tokens:
            context, token = self.tokens.pop()
            try:
                context.reset(token)
            except BaseException as error:
                if failure is None:
                    failure = error
        if failure is not None:
            raise failure

    def __exit__(self, exc_type, exc, traceback):
        if self.session is not None and not _StartupRoot.exit_caller(self,sys._getframe(1)):
            self.session.loss()
            return False
        try:
            if self.session is not None:
                observed_startup_exception(self, exc)
                if not self.returned:
                    if exc is None:
                        self.session.loss()
                    if self.root is not None:
                        self.session.finish(self.root, None, exc)
                if not self.matches():
                    self.session.loss()
        except Exception:
            if self.session is not None:
                self.session.loss()
        except BaseException as observer:
            if exc is None:
                raise
            try: BaseException.add_note(exc, 'Startup capture completion: ' + type(observer).__name__)
            except BaseException: pass
        finally:
            try:
                try:
                    self._reset()
                except BaseException as cleanup:
                    if exc is None:
                        raise
                    try: BaseException.add_note(exc, 'Startup capture reset: ' + type(cleanup).__name__)
                    except BaseException: pass
            finally:
                if self.invocation is not None:
                    from trading.original_runtime_capture import _note
                    _note(self.invocation.recorder, 'finished')
                    if exc is not None:
                        _note(self.invocation.recorder, 'native_errors')
                self.frame = None
                self.pending.clear()
        return False


def startup_root(host, phase):
    return _StartupRoot(host, phase)


def startup_invocation_current(invocation):
    guard = vars(invocation).get('startup_caller_frame')
    return (type(guard) is _StartupRoot and guard.invocation is invocation
        and invocation.recorder.owner is guard.host and _StartupRoot.matches(guard))


def _active():
    module = sys.modules.get('trading.original_close_capture')
    if type(module) is not ModuleType:
        return None
    namespace = vars(module)
    context = namespace.get('_CLOSE')
    if type(context) is not ContextVar:
        return None
    session = context.get()
    if type(session) is not namespace.get('NativeCloseSession') or vars(session).get('family') != 'startup':
        return None
    return namespace['_active']()


def prepare_startup_call(role, function, args, kwargs):
    session = _active()
    if session is None:
        return None
    scope=session.invocation.startup_caller_frame
    frame=sys._getframe(1)
    site=_StartupRoot.site(scope,frame,'prepare')
    if site is None or type(role)is not str or role!=site[0]:
        session.loss()
        return None
    from trading.original_service_port_capture import _PORT
    port = None
    try:
        port = session.begin(role, function, args, kwargs)
    except Exception:
        session.loss()
    # Keep no carrier/function/argument reference when qualification fails.
    ticket = [session, port, _PORT.set(port), frame, site[1], site[2]]
    scope.pending.append(ticket)
    return ticket


def _caught_caller(scope, frame, error):
    if frame.f_globals is not globals() or frame.f_code is not observed_startup_exception.__code__:
        return False
    caller=frame.f_back
    if caller is None:return False
    if _StartupRoot.site(scope,caller,'caught') is not None:
        return error is sys.exception()
    return (caller.f_code is _StartupRoot.__exit__.__code__ and caller.f_globals is globals()
        and caller.f_locals.get('self') is scope and caller.f_locals.get('exc') is error
        and caller.f_back is not None and _StartupRoot.exit_caller(scope,caller.f_back))


def finish_startup_call(ticket, result, error=None):
    if ticket is None:
        return result
    if type(ticket)is not list or len(ticket)!=6:
        session=_active()
        if session is not None:session.loss()
        return result
    session,port,token,frame,packet_name,ticket_name=ticket
    active=_active()
    if session is not active:
        if active is not None:active.loss()
        return result
    scope=session.invocation.startup_caller_frame
    caller=sys._getframe(1)
    site=_StartupRoot.site(scope,caller,'finish')
    direct=(caller is frame and site is not None and site[1:]==(packet_name,ticket_name) and error is None)
    caught=_caught_caller(scope,caller,error) if error is not None else False
    if (not direct and not caught or not scope.pending or scope.pending[-1] is not ticket):
        session.loss()
        return result
    try:
        if port is not None:
            session.finish(port, result, error)
    except Exception:
        session.loss()
    except BaseException as observer:
        if error is None:raise
        session.loss()
        try: BaseException.add_note(error, 'Startup port completion: ' + type(observer).__name__)
        except BaseException: pass
    finally:
        from trading.original_service_port_capture import _PORT
        scope.pending.pop()
        ticket[3]=None
        try:
            _PORT.reset(token)
        except Exception:
            session.loss()
        except BaseException as cleanup:
            if error is None:raise
            session.loss()
            try: BaseException.add_note(error, 'Startup port reset: ' + type(cleanup).__name__)
            except BaseException: pass
    return result


def observed_startup_exception(scope, error=None):
    active=_active()
    if active is None:return
    if type(scope)is not _StartupRoot or active.invocation.startup_caller_frame is not scope:
        active.loss()
        return
    caller=sys._getframe(1)
    actual=sys.exception()
    direct=_StartupRoot.site(scope,caller,'caught') is not None
    internal=(caller.f_code is _StartupRoot.__exit__.__code__ and caller.f_globals is globals()
        and caller.f_locals.get('self') is scope and caller.f_locals.get('exc') is error
        and caller.f_back is not None and _StartupRoot.exit_caller(scope,caller.f_back))
    if (not direct and not internal or direct and error is not None and error is not actual):
        scope.session.loss()
        return
    if error is None:error=actual
    if error is None:return
    while scope.pending:
        ticket=scope.pending[-1]
        finish_startup_call(ticket, None, error)
        if scope.pending and scope.pending[-1] is ticket:
            scope.session.loss()
            break


def return_startup_result(scope, result):
    active=_active()
    if active is None:return result
    if type(scope)is not _StartupRoot or active.invocation.startup_caller_frame is not scope:
        active.loss()
        return result
    if scope.session is not None:
        if _StartupRoot.site(scope,sys._getframe(1),'return') is None:
            scope.session.loss()
            return result
        try:
            if scope.pending:scope.session.loss()
            if scope.root is not None:scope.session.finish(scope.root, result, None)
            scope.returned = True
        except Exception:
            scope.session.loss()
    return result


def observe_startup_context(factory, args, kwargs):
    session = _active()
    if session is None:
        return factory(*args, **kwargs)
    scope=session.invocation.startup_caller_frame
    if _StartupRoot.site(scope,sys._getframe(1),'context') is None:
        session.loss()
        return factory(*args, **kwargs)
    return session.context(factory, args, kwargs, role='core.symbol_locks.close_lock', owner=None)


def _set_view(value):
    if (type(value) is not set or len(value) > 4096
            or any(type(item) is not str or len(item) > 256 for item in value)):
        raise ValueError('bounded original startup symbol set required')
    return {'builtin_set_values': sorted(value)}


def startup_operands_view(service, args, kwargs):
    # Only this original helper receives a top-level symbol-set operand.
    if service == 'service._restore_futures_basis_claims':
        if len(args) != 5:
            raise ValueError('original startup restore operands differ')
        args = (*args[:4], _set_view(args[4]))
    return args, kwargs


def startup_result_view(service, result):
    if service == 'service.get_all_claimed_bases' and result is not None:
        return _set_view(result)
    return result


def validate_startup_graph_event(value):
    from trading.original_close_graph_contract import validate_close_graph_event
    return validate_close_graph_event(value, _family=FAMILY)


def validate_startup_graph_pair(request, completion):
    from trading.original_close_graph_contract import validate_close_graph_pair
    return validate_close_graph_pair(request, completion, _family=FAMILY)


def read_original_startup_graph(connection, request_event_id, completion_event_id=None, *,
        expected_scope, expected_invocation_id, cutoff_ms=None):
    from core.original_close_graph_reader import read_original_close_graph
    return read_original_close_graph(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _family=sys.modules[__name__])


# The existing shared reader's family protocol retains these historical names.
RECOVERY_GRAPH_KIND = STARTUP_GRAPH_KIND
validate_recovery_graph_event = validate_startup_graph_event
validate_recovery_graph_pair = validate_startup_graph_pair
