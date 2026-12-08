"""DEV-only attachment for original TREND worker threads.

Target: trading/original_trend_worker_capture.py. No new trading engine.
Reuses original start_threads_or_shutdown, Thread objects, loop descriptors,
thread-local core DB, native journal reopening, original capture service/writer
and typed readonly receipt reader. Configuration DATA is never authority: each
actual SpotBot.run start reinspects genuine issuer-thread journal capabilities.

Worker exports below are CLOSED AUDIT DATA. They cannot mint tokens in another
worker. Cross-worker OwnerEpoch/FirstACK/Delivery joins remain explicitly OPEN.
"""
from contextvars import ContextVar
from dataclasses import dataclass, field
import inspect
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from types import MethodType
from uuid import uuid4

from trading.original_persistence_receipts import canonical, digest

_WORKER = ContextVar('original_trend_worker_capture', default=None)
_ROLES = {'scan': ('core.trend_bot', 'TrendBot._scan_loop'),
          'monitor': ('core.trend_bot', 'TrendBot._monitor_loop')}
_FALSE = dict(source_authority_verified=False, account_truth_verified=False,
    native_market_inputs_verified=False, raw_training_qualified=False,
    cash_label_qualified=False, serving_authorized=False,
    cross_worker_native_handoff_verified=False, full_lifecycle_verified=False)


def _origin(module, name):
    from trading.native_training_qualification import _origin as original
    function, manifest = original(module, name)
    return function, manifest.sha256


def _caller(frame, host, module, name):
    function, fingerprint = _origin(module, name)
    if (frame is None or frame.f_code is not function.__code__
            or frame.f_globals is not function.__globals__
            or frame.f_locals.get('self') is not host):
        raise ValueError('actual original caller frame required')
    return fingerprint


def _bound(host, function, module, name):
    original, fingerprint = _origin(module, name)
    if (type(function) is not MethodType or function.__self__ is not host
            or function.__func__ is not original):
        raise ValueError('exact original bound loop descriptor required')
    return fingerprint


def _failure(state, error):
    state['failure_count'] = state.get('failure_count', 0)+1
    if len(state['failures']) < 32:
        state['failures'].append(type(error).__name__)


@dataclass(frozen=True)
class DevTrendWorkerCaptureSettings:
    # Mere configuration, deliberately NOT a new native authority/token class.
    host: object
    connection: object
    journal_capability: object
    owner_journal_capability: object
    registry_connection: object
    workspace: Path
    fixture_root: Path
    registry_root: Path
    receipt_root: Path
    pid: int
    issuer_thread: int
    pass_seconds: float = 180.
    cleanup_seconds: float = 60.
    exports: list = field(default_factory=list, compare=False, repr=False)
    native_run: list = field(default_factory=list, compare=False, repr=False)
    export_lock: object = field(default_factory=threading.Lock, compare=False, repr=False)
    raw_probe: bool = False
    raw_probe_seconds: float = 5.
    closed_source_audit: bool = False


def configure_dev_trend_worker_capture(host, *, connection, journal_capability,
        owner_journal_capability, registry_connection, workspace, fixture_root,
        registry_root, receipt_root, pass_seconds=180., cleanup_seconds=60.,
        raw_probe=False, raw_probe_seconds=5., closed_source_audit=False):
    """Explicit caller opt-in; no file/schema initialization or bot startup."""
    if (getattr(host, 'BOT_NAME', None) != 'TREND'
            or type(getattr(host, 'simulation', None)) is not bool
            or type(pass_seconds) not in (int, float) or not 1 <= pass_seconds <= 180
            or type(cleanup_seconds) not in (int, float) or not 1 <= cleanup_seconds <= 60
            or type(closed_source_audit)is not bool
            or (closed_source_audit and host.simulation is not True)
            or type(raw_probe)is not bool or type(raw_probe_seconds)not in(int,float)
            or not 0<raw_probe_seconds<=10.):
        raise ValueError('explicit bounded DEV TREND configuration required')
    settings = DevTrendWorkerCaptureSettings(host, connection, journal_capability,
        owner_journal_capability, registry_connection, Path(workspace).resolve(),
        Path(fixture_root).resolve(), Path(registry_root).resolve(),
        Path(receipt_root).resolve(), os.getpid(), threading.get_ident(),
        float(pass_seconds), float(cleanup_seconds),raw_probe=raw_probe,raw_probe_seconds=float(raw_probe_seconds),
        closed_source_audit=closed_source_audit)
    _issuer(settings, host)  # Genuine existing caps; configuration alone grants nothing.
    return settings


def _issuer(settings, host):
    from trading import native_finance_journal as finance
    from trading.native_owner_write_journal import inspect_native_owner_write_journal
    if (type(settings) not in (DevTrendWorkerCaptureSettings,DevSpotWorkerCaptureSettings) or settings.host is not host
            or getattr(host,'BOT_NAME',None)!=('SPOT'if type(settings)is DevSpotWorkerCaptureSettings else'TREND')
            or (settings.pid, settings.issuer_thread) != (os.getpid(), threading.get_ident())):
        raise ValueError('genuine issuer-thread DEV settings required')
    if (type(settings.closed_source_audit) is not bool
            or (settings.closed_source_audit and host.simulation is not True)):
        raise ValueError('explicit original SIM closed-source audit opt-in required')
    if(type(settings.raw_probe)is not bool or type(settings.raw_probe_seconds)not in(int,float)
            or not 0<settings.raw_probe_seconds<=10.):raise ValueError('bounded original raw probe DATA required')
    if settings.raw_probe and getattr(host,'_entry_model_pin_session',None)is not None:
        raise ValueError('raw-only worker probe cannot replace an existing model session')
    if settings.connection.in_transaction or settings.registry_connection.in_transaction:
        raise ValueError('idle genuine DEV issuer handles required before worker start')
    # Original finance context validates DEV roots, path identity/reparse chains,
    # actor and exact main/registry native handles; never infer authority from JSON.
    context = finance._cap(settings.journal_capability, settings.connection)
    if (context['registry_connection'] is not settings.registry_connection
            or context['workspace'] != str(settings.workspace)
            or context['fixture_root'] != str(settings.fixture_root)
            or context['registry_root'] != str(settings.registry_root)):
        raise ValueError('actual issuer native finance namespaces differ')
    receipt_root, receipt_identity = finance._owners._plain_path(settings.receipt_root, directory=True)
    if (not receipt_root.is_relative_to(settings.fixture_root)
            or receipt_root.is_relative_to(settings.registry_root)):
        raise ValueError('separate existing DEV receipt directory required')
    registration = finance.inspect_native_finance_journal(
        settings.journal_capability, connection=settings.connection).to_native()
    owner = inspect_native_owner_write_journal(settings.owner_journal_capability,
        connection=settings.connection).to_native()
    if owner['generation_registration']['generation_id'] != registration['generation_id']:
        raise ValueError('actual issuer owner/finance generation differs')
    return dict(registration=registration, main_path=context['main_path'],
        registry_path=context['registry_path'], receipt_root_identity=receipt_identity)


def _start_bindings(settings=None):
    selected=_ROLES if type(settings)is not DevSpotWorkerCaptureSettings else _SPOT_ROLES
    roles = [('core.spot_bot', 'SpotBot.run'),
        ('bot_utils.runtime_threads', 'start_threads_or_shutdown'),
        ('threading', 'Thread.start'), ('threading', 'Thread.run'), *selected.values(),
        ('trading.original_trend_worker_capture', '_worker'),
        ('trading.original_trend_worker_capture', '_open_worker'),
        ('trading.original_trend_worker_capture', '_invoke'),
        ('trading.original_trend_worker_capture', '_invoke_spot'),
        ('trading.original_trend_worker_capture', 'invoke_original_spot_worker_entry'),
        ('trading.original_trend_worker_capture', 'invoke_original_spot_worker_financial'),
        ('trading.original_trend_worker_capture','_worker_target_binding'),
        ('trading.original_trend_worker_capture','_worker_raw_probe'),
        ('trading.original_trend_worker_capture','_worker_scan_model_recipient'),
        ('trading.original_trend_worker_capture','_bind_original_trend_scan_model_recipient')]
    if type(settings)is not DevSpotWorkerCaptureSettings:
        roles.extend([('core.spot_bot','SpotBot._shutdown_handler_once'),('core.spot_bot','SpotBot._emergency_close_all'),
            ('trading.original_trend_worker_capture','_handoff_source_bindings')])
    if type(settings)is DevTrendWorkerCaptureSettings and settings.host.simulation is True and settings.closed_source_audit:
        roles.append(('trading.original_trend_worker_capture','_seal_original_trend_sim_worker'))
    if type(settings) is DevSpotWorkerCaptureSettings and settings.host.simulation is True and settings.closed_source_audit:
        roles.append(('trading.original_trend_worker_capture', '_seal_original_spot_sim_worker'))
    if settings is not None and settings.host.simulation is True and settings.closed_source_audit:
        roles.append(('trading.original_trend_worker_capture', '_collect_sim_worker_closure'))
    return {module+'.'+name: _origin(module, name) for module, name in roles}


def start_original_trend_capture_workers(host, function, threads, shutdown_event, **kwargs):
    """Only the actual SpotBot.run startup may attach its existing two workers."""
    settings = (getattr(host,'_dev_spot_worker_capture',None)if getattr(host,'BOT_NAME',None)=='SPOT'
        else getattr(host,'_dev_trend_worker_capture',None))
    if settings is None:
        return function(threads, shutdown_event, **kwargs)
    frame = inspect.currentframe().f_back
    try:
        run_manifest = _caller(frame, host, 'core.spot_bot', 'SpotBot.run')
        prepared = _issuer(settings, host)
        bindings = _start_bindings(settings)
        selected_roles=_SPOT_ROLES if type(settings)is DevSpotWorkerCaptureSettings else _ROLES
        if function is not bindings['bot_utils.runtime_threads.start_threads_or_shutdown'][0]:
            raise ValueError('original thread lifecycle starter required')
        roster = tuple(threads)
        if (len(roster) != 4 or roster != (host._monitor_thread, host._scan_thread,
                host._reconcile_thread, host._markout_thread)
                or shutdown_event is not host._shutdown_event):
            raise ValueError('actual original four-worker roster required')
        original_start = bindings['threading.Thread.start'][0]
        for thread in roster:
            if (type(thread) is not threading.Thread or thread.ident is not None
                    or type(thread.start) is not MethodType
                    or thread.start.__func__ is not original_start
                    or thread.start.__self__ is not thread):
                raise ValueError('not-yet-started original Thread descriptor required')
        native_roster=None
        if type(settings)is DevTrendWorkerCaptureSettings:
            if settings.native_run:raise ValueError('one actual original run per DEV settings')
            native_roster=_TrendNativeRoster(host,os.getpid())
        elif settings.worker_states:
            raise ValueError('one actual original run per SPOT worker settings')
        attached = []
        for role, thread in (('monitor', host._monitor_thread), ('scan', host._scan_thread)):
            original = thread._target
            module, name = selected_roles[role]
            target_manifest = _bound(host, original, module, name)
            if thread._args != () or thread._kwargs != {}:
                raise ValueError('unchanged original loop arguments required')
            state = dict(settings=settings, host=host, role=role, thread=thread, roles=selected_roles,
                original=original, target_manifest=target_manifest, run_manifest=run_manifest,
                prepared=prepared, start_bindings=bindings, start_ack=threading.Event(),
                start_verified=False, target_calls=0, service=None, operations=[],
                failures=[], connection=None, registry=None, receipt_path=None,
                native_caps=None, cleanup_retained=False)
            def target(_state=state):
                return _worker(_state)
            state['wrapper'] = target
            thread._target = target
            attached.append(state)
        if native_roster is not None:
            native_roster.states=tuple(attached)
            for state in attached:state['native_roster']=native_roster
            settings.native_run.append(native_roster)
            from trading.native_training_qualification import _origin as native
            bind_run,_=native('trading.native_finance_journal','_bind_original_trend_worker_roster')
            bind_run(settings.journal_capability,connection=settings.connection,host=host,roster=native_roster)
            for state in attached:
                if state['role']=='scan':bindings[__name__+'._bind_original_trend_scan_model_recipient'][0](state)
        else:
            if settings.closed_source_audit:
                from weakref import ref
                from trading.native_finance_journal import _cap
                context = _cap(settings.journal_capability, settings.connection)
                if ('original_spot_sim_closure' in context
                        or prepared['registration']['generation_id'] != context['generation']['generation_id']):
                    raise ValueError('one original SPOT SIM generation required')
                context['original_spot_sim_closure'] = (
                    ref(host), ref(settings), tuple(ref(state['thread']) for state in attached), {})
            settings.worker_states.extend(attached)
    except Exception:
        # Optional capture setup cannot skip/replace the original lifecycle.
        # Restore only wrappers installed by this exact attempt before start.
        if locals().get('native_roster') is not None and settings.native_run==[native_roster]:settings.native_run.clear()
        for state in locals().get('attached', ()):
            if state['thread'].ident is None and state['thread']._target is state['wrapper']:
                state['thread']._target = state['original']
        return function(threads, shutdown_event, **kwargs)
    finally:
        del frame
    try:
        result = function(roster, shutdown_event, **kwargs)  # EXACTLY ONCE.
        try:
            bindings_current = _start_bindings(settings) == bindings
        except Exception:
            bindings_current = False
        for state in attached:
            thread = state['thread']
            state['start_verified'] = (bindings_current and thread.ident is not None and thread._started.is_set()
                and thread._target is state['wrapper'] and thread.start.__func__ is original_start)
        return result
    finally:
        # On an original failed start, existing starter owns shutdown/join.
        # Release waiters without a capture grant; no thread or source is rerun.
        for state in attached:
            state['start_ack'].set()


def _open_worker(state):
    from core import database
    from core.original_spot_capture_service import OriginalSpotCaptureService
    from sqlite_safety import open_sqlite_rw
    from trading import native_finance_journal as finance
    from trading.native_owner_write_journal import create_dev_owner_write_journal
    settings = state['settings']; stop = time.monotonic()+settings.cleanup_seconds
    # Main-thread caps are NEVER inspected/used here. Get/reopen the CURRENT
    # original worker's native cached SQL handle and registry on this thread.
    connection = database.get_connection(); state['connection'] = connection
    actual_path, _ = finance._main_database(connection)
    actual_identity = finance._identity(actual_path, directory=False)
    expected = state['prepared']['registration']
    if str(actual_path) != state['prepared']['main_path'] or actual_identity != expected['database_identity']:
        raise ValueError('original worker DB differs from authorized DEV generation')
    registry = open_sqlite_rw(state['prepared']['registry_path'], deadline=stop)
    state['registry'] = registry
    reopened = finance.reopen_native_finance_journal(connection,
        registry_connection=registry, workspace=settings.workspace,
        fixture_root=settings.fixture_root, registry_root=settings.registry_root, deadline=stop)
    if reopened.capability is None:
        raise ValueError('original worker generation reopening unavailable')
    registration = finance.inspect_native_finance_journal(
        reopened.capability, connection=connection).to_native()
    # Read-observation clocks must be FRESH, not copied from the issuer. Every
    # stable closed registration field, including registry namespace, is exact.
    stable = lambda value: {name: item for name, item in value.items()
        if name != 'native_read_observation'}
    if canonical(stable(registration)) != canonical(stable(expected)):
        raise ValueError('fresh worker native registration changed')
    owner = create_dev_owner_write_journal(connection,
        journal_capability=reopened.capability, deadline=stop)
    state['native_caps'] = (reopened.capability, owner)
    if finance._owners._plain_path(settings.receipt_root, directory=True)[1] != state['prepared']['receipt_root_identity']:
        raise ValueError('worker receipt parent changed')
    path = settings.receipt_root/(state['role']+'-'+uuid4().hex+'.sqlite')
    if path.exists():
        raise ValueError('new separate original worker receipt file required')
    state['receipt_path'] = path
    state['service'] = OriginalSpotCaptureService(state['host'], connection=connection,
        journal_capability=reopened.capability, owner_journal_capability=owner,
        fixture_root=settings.fixture_root,
        receipt_connection_factory=lambda: sqlite3.connect(path))
    if type(settings)is DevSpotWorkerCaptureSettings and settings.private_cash_limits is not None:
        state['service'].enable_private_cash_capture(settings.private_cash_limits)
    if settings.raw_probe and state['role']=='scan':
        state['start_bindings'][__name__+'._worker_raw_probe'][0](state)
    state['start_bindings'][__name__+'._worker_scan_model_recipient'][0](state)


def _read_worker(state):
    """Actual readonly typed reads while the issuing worker and tokens exist."""
    # The original service starts its receipt writer only for an operation.
    # No operations therefore has no receipt file or read ownership to acquire.
    if not state['operations']:
        return []
    from core.original_spot_receipt_reader import read_original_spot_receipt
    from trading import expectancy_artifact_store as owners
    from sqlite_safety import harden_sqlite_connection
    result = []
    connection = sqlite3.connect(state['receipt_path'].resolve().as_uri()+'?mode=ro&cache=private', uri=True)
    state['read_connection'] = connection  # Own BEFORE first transaction/cursor.
    deadline = time.monotonic()+state['settings'].cleanup_seconds
    owner = owners._new_owner(connection)
    state['read_setup_owner'] = owner
    try:
        tracked = owners._TrackedConnection(connection, owner)
        harden_sqlite_connection(tracked, close_on_failure=False)
        owners._sql(connection, deadline, 'PRAGMA query_only=ON')
        if owners._sql(connection, deadline, 'PRAGMA query_only').fetchone() != (1,):
            raise ValueError('actual worker query-only snapshot unavailable')
        owner['transaction_owned'] = True
        owners._sql(connection, deadline, 'BEGIN')
        # Public reader requires a caller-owned transaction with no live cursor
        # owner to adopt. Close setup cursors BEFORE handing over; outer state
        # keeps sole native-handle/transaction cleanup ownership on this thread.
        owners._close_cursors(owner)
        owner['transaction_owned'] = False
        owners._OWNERS.pop(id(connection), None)
    except BaseException:
        owner['retained'] = True
        raise
    for operation in state['operations']:
        references = state['service'].receipt_references(operation)
        for reference in (*references['observations'],*references.get('cash',())):
            value = read_original_spot_receipt(connection, reference, deadline=deadline)
            if value is None:
                raise ValueError('actual original worker receipt missing')
            result.append(dict(record_id=reference.record_id, kind=value['record']['kind'],
                observation_sha256=value['record']['observation_sha256'],
                state=value['state'], original_first_ack_verified=value['original_first_ack_verified'],
                available_by_ms=value['available_by_ms']))
        # Their IDs are technical links, NOT a cross-worker OwnerEpoch grant.
        result.append(dict(finance_ids=[ref.record_id for ref in references['finance']],
            owner_ids=[ref.record_id for ref in references['owners']],
            cash_ids=[ref.record_id for ref in references.get('cash',())]))
    return result


def _worker(state):
    thread = threading.current_thread(); settings = state['settings']
    frame = inspect.currentframe().f_back
    # Structural registration is strict, independent of OPTIONAL fresh-source
    # qualification. The Main-run binding already retained this native target.
    # A random direct wrapper call must never invoke somebody else's loop.
    try:
        native_run = state['start_bindings']['threading.Thread.run'][0]
        parent = frame.f_back if frame is not None else None
        if (settings.pid != os.getpid() or thread is not state['thread'] or parent is None
                or frame.f_code is not state['wrapper'].__code__
                or parent.f_code is not native_run.__code__ or parent.f_globals is not native_run.__globals__
                or parent.f_locals.get('self') is not thread or state['target_calls'] != 0):
            raise ValueError('actual original recipient Thread.run required')
        state['target_calls'] += 1
    finally:
        del frame, parent
    primary = None; token = None; output = []; original = state['original']
    try:
        try:
            if not state['start_ack'].wait(settings.cleanup_seconds) or not state['start_verified']:
                raise ValueError('original Thread.start return not verified')
            actual_run, _ = _origin('threading', 'Thread.run')
            if actual_run is not native_run:
                raise ValueError('original worker source no longer current')
            _worker_target_binding(state)
            _open_worker(state)
            token = _WORKER.set(state)  # Fresh worker context, never copy_context.
        except Exception as error:
            _failure(state, error)
        return original()  # Original loop exactly ONCE, including capture loss.
    except BaseException as error:
        primary = error
        raise
    finally:
        cleanup_control = None
        # Keep true owner on THIS worker until every own close is acknowledged.
        # Original runtime joins remain bounded; retained cleanup is UNREADY,
        # never blind close_v2, conn transfer or a false closed export.
        from core import database
        close_deadline = time.monotonic()+settings.cleanup_seconds
        service = state['service']; read_attempted = False
        while True:
            errors = []; writer_closed = service is None; db_closed = False
            owner_reads_closed=False;probe_closed=False;model_closed=False
            try:probe_closed=state['start_bindings'][__name__+'._worker_raw_probe'][0](state,close=True)
            except BaseException as error:errors.append(error)
            try:model_closed=state['start_bindings'][__name__+'._worker_scan_model_recipient'][0](state,close=True)
            except BaseException as error:errors.append(error)
            try:owner_reads_closed=_retire_owner_read_handles(state)
            except BaseException as error:errors.append(error)
            if service is not None:
                try:
                    writer_closed = service.shutdown_resources(timeout=2.)
                    if writer_closed and not read_attempted:
                        read_attempted = True
                        try: output = _read_worker(state); output.extend(_read_worker_accounting(state))
                        except BaseException as error: errors.append(error)
                except BaseException as error: errors.append(error)
            read_connection = state.get('read_connection')
            if read_connection is not None:
                try:
                    from trading import expectancy_artifact_store as owners
                    if id(read_connection) in owners._OWNERS:
                        if not owners.drain_dev_artifact_store(read_connection, close=True):
                            raise ValueError('worker readonly cursor owner retained')
                    else:
                        read_connection.close()
                    state['read_connection'] = None
                except BaseException as error: errors.append(error)
            if model_closed and probe_closed and owner_reads_closed and writer_closed and state.get('read_connection') is None:
                try: db_closed = database.close_thread_local_conn(deadline=time.monotonic()+2.)
                except BaseException as error: errors.append(error)
            if writer_closed and db_closed and state['registry'] is not None:
                try:
                    state['registry'].close(); state['registry'] = None
                except BaseException as error: errors.append(error)
            for error in errors:
                _failure(state, error)
                if not isinstance(error, Exception) and cleanup_control is None:
                    cleanup_control = error
                noted = state.setdefault('noted_cleanup', set())
                if primary is not None and type(error).__name__ not in noted:
                    noted.add(type(error).__name__)
                    primary.add_note('Original worker capture cleanup: '+type(error).__name__)
            if model_closed and probe_closed and owner_reads_closed and writer_closed and db_closed and state['registry'] is None:
                break
            if time.monotonic() >= close_deadline:
                state['cleanup_retained'] = True
            try:
                time.sleep(.05)  # Retained ORIGINAL worker retries; never foreign close.
            except BaseException as error:
                _failure(state, error)
                if not isinstance(error, Exception) and cleanup_control is None:
                    cleanup_control = error
                noted = state.setdefault('noted_cleanup', set())
                if primary is not None and type(error).__name__ not in noted:
                    noted.add(type(error).__name__)
                    primary.add_note('Original worker retained-owner wait: '+type(error).__name__)
        state['worker_closed']=True
        if token is not None:
            try:
                _WORKER.reset(token)
            except BaseException as error:
                _failure(state, error)
                if primary is not None:
                    primary.add_note('Original worker context cleanup: '+type(error).__name__)
                elif not isinstance(error, Exception):
                    cleanup_control = error
        try:
            try:
                _worker_target_binding(state)
            except Exception as error:
                _failure(state, error)
            export = dict(kind=('original_spot_worker_closed_audit_v1'if type(settings)is DevSpotWorkerCaptureSettings
                else'original_trend_worker_closed_audit_v1'), schema_version=1,
                process_id=os.getpid(), thread_id=threading.get_ident(), role=state['role'],
                run_loaded_sha256=state['run_manifest'], original_loop_loaded_sha256=state['target_manifest'],
                native_start_return_verified=state['start_verified'], original_target_calls=state['target_calls'],
                original_loop_completed=primary is None, cleanup_closed=True,
                cleanup_retained_during_drain=state['cleanup_retained'],
                receipt_file=None if state['receipt_path'] is None else str(state['receipt_path']),
                worker_local_read_results=output,
                raw_probe=dict(configured=settings.raw_probe,opened=state.get('raw_probe_opened',False),
                    cleanup_closed=state.get('raw_probe_closed',False),pin_decisions=state.get('raw_probe_pin_decisions',0),
                    model_artifact_or_activation_created=False,raw_or_model_qualified=False),
                capture_errors_total=state.get('failure_count', 0),
                capture_error_types=state['failures'],
                verification_flags=dict(_FALSE))
            raw = canonical(export)
            if len(raw) > 65536:
                raw = canonical(dict(kind=('original_spot_worker_closed_audit_v1'
                    if type(settings)is DevSpotWorkerCaptureSettings else'original_trend_worker_closed_audit_v1'), schema_version=1,
                    role=state['role'], export_unavailable='bounded_audit_limit', verification_flags=dict(_FALSE)))
            with settings.export_lock:
                if len(settings.exports) < (6 if type(settings)is DevTrendWorkerCaptureSettings else 2):
                    settings.exports.append(raw)
        except BaseException as export_error:
            _failure(state, export_error)
            if primary is not None:
                primary.add_note('Original worker closed export: '+type(export_error).__name__)
            elif not isinstance(export_error, Exception):
                if cleanup_control is not None:
                    cleanup_control.add_note('Additional export control: '+type(export_error).__name__)
                    raise cleanup_control
                raise
        if state['host'].simulation is True and settings.closed_source_audit:
            try:
                seal_name = ('_seal_original_spot_sim_worker' if type(settings) is DevSpotWorkerCaptureSettings
                             else '_seal_original_trend_sim_worker')
                state['start_bindings'][__name__ + '.' + seal_name][0](state)
            except BaseException as audit_error:
                # Optional qualification loss is unready, not a new capture/Writer failure.
                state['SIM_source_closed_unready_type']=type(audit_error).__name__
                if primary is not None:
                    try:BaseException.add_note(primary,'Original SIM closed source: '+type(audit_error).__name__)
                    except BaseException:pass
                elif not isinstance(audit_error,Exception):cleanup_control=audit_error
        if primary is None and cleanup_control is not None:
            raise cleanup_control


def _invoke(host, function, *, safety=False, kwargs=None, emergency=False):
    state = _WORKER.get(); kwargs = {} if kwargs is None else kwargs
    if state is None:
        return function(**kwargs)
    role = 'emergency' if emergency else ('monitor' if safety else 'scan')
    loop = None if emergency else _ROLES[role]
    name = 'SpotBot._emergency_close_all' if emergency else ('TrendBot._trend_exit_pass' if safety else 'TrendBot._trend_buy_pass')
    frame = inspect.currentframe().f_back.f_back  # Public adapter -> literal loop.
    try:
        if emergency:
            if frame.f_code is not state['original'].__code__ or frame.f_globals is not state['original'].__globals__:
                raise ValueError('actual original emergency closure required')
        else:_caller(frame, host, *loop)
        if (state['host'] is not host or state['role'] != role
                or threading.current_thread() is not state['thread']):
            raise ValueError('original worker pass actor differs')
        _bound(host, function, 'core.spot_bot' if emergency else 'core.trend_bot', name)
        if len(state['operations']) >= 64:
            raise ValueError('bounded DEV worker operation roster reached')
    except Exception as error:
        _failure(state, error)
        return function(**kwargs)
    finally:
        del frame
    service = state['service']; deadline = time.monotonic()+state['settings'].pass_seconds
    try:_adopt_scan_owner_epochs(state,deadline)
    except Exception as error:_failure(state,error)
    manager = service.observe_operation(deadline=deadline)
    entered = False; primary = None
    def finish(error, *, setup=False):
        try:
            manager.__exit__(None if error is None else type(error), error,
                None if error is None else error.__traceback__)
        except Exception as cleanup:
            _failure(state, cleanup)
            if error is not None:
                error.add_note('Original worker pass cleanup: '+type(cleanup).__name__)
        except BaseException as cleanup:
            if error is None or (setup and isinstance(error, Exception)):
                raise
            error.add_note('Original worker pass cleanup: '+type(cleanup).__name__)
    try:
        operation = manager.__enter__(); entered = True
        capture = None if safety or emergency else service._runtime_capture(operation)
        if capture is not None:
            operation.feature_capture = capture
    except BaseException as error:
        _failure(state, error)
        if entered:
            finish(error, setup=True)
        if not isinstance(error, Exception):
            raise
        return function(**kwargs)  # Setup loss must not skip original protection.
    try:
        if capture is None:
            return function(**kwargs)
        return capture.invoke_entry(function, kwargs=kwargs)  # Exactly-once original wrapper.
    except BaseException as error:
        primary = error
        raise
    finally:
        state['operations'].append(operation)
        finish(primary)
        try:_publish_native_worker_receipts(state)
        except BaseException as error:
            _failure(state,error)
            if primary is not None:primary.add_note('Original worker receipt publication: '+type(error).__name__)
            elif not isinstance(error,Exception):raise


def invoke_original_trend_worker_entry(host, function):
    return _invoke(host, function)


def invoke_original_trend_worker_safety(host, function, *, evaluate_trend, daily_work=None, now=None):
    kwargs = dict(evaluate_trend=evaluate_trend)
    if daily_work is not None:
        kwargs.update(daily_work=daily_work, now=now)
    return _invoke(host, function, safety=True, kwargs=kwargs)



# Explicit SPOT roles: no TREND scope/token/caller alias and no new worker engine.
_SPOT_ROLES={'scan':('core.spot_bot_scan','ScanMixin._scan_loop'),
    'monitor':('core.spot_bot_exits','ExitsMixin._monitor_loop')}
_SPOT_PASSES={
    'entry':(('core.spot_bot_scan','ScanMixin._scan_tick'),
        ('core.spot_bot_scan','ScanMixin._try_open_trade'),'scan'),
    'partial':(('core.spot_bot_exits','ExitsMixin._execute_partial_tp'),
        ('core.spot_bot_exits','ExitsMixin._execute_partial_tp_unlocked'),'monitor'),
    'terminal':(('core.spot_bot_exits','ExitsMixin._execute_full_exit'),
        ('core.spot_bot_exits','ExitsMixin._execute_full_exit_inner'),'monitor'),
}

@dataclass(frozen=True)
class DevSpotWorkerCaptureSettings(DevTrendWorkerCaptureSettings):
    private_cash_limits:object=None
    worker_states: list = field(default_factory=list, compare=False, repr=False)


def configure_dev_spot_worker_capture(host,*,connection,journal_capability,
        owner_journal_capability,registry_connection,workspace,fixture_root,
        registry_root,receipt_root,private_cash_limits=None,pass_seconds=180.,cleanup_seconds=60.,
        raw_probe=False,raw_probe_seconds=5.,closed_source_audit=False):
    """Settings only; original issuer caps/namespace are rechecked at run/start."""
    if (getattr(host,'BOT_NAME',None)!='SPOT'or type(getattr(host,'simulation',None))is not bool
            or type(pass_seconds)not in(int,float)or not 1<=pass_seconds<=180
            or type(cleanup_seconds)not in(int,float)or not 1<=cleanup_seconds<=60
            or type(raw_probe)is not bool or type(raw_probe_seconds)not in(int,float)
            or not 0<raw_probe_seconds<=10.):
        raise ValueError('explicit isolated SPOT worker settings required')
    if private_cash_limits is not None:
        from trading.spot_cash_native_collect import SpotCashCollectLimits
        if type(private_cash_limits)is not SpotCashCollectLimits:raise TypeError('native cash limits required')
        private_cash_limits.validate()
    settings=DevSpotWorkerCaptureSettings(host,connection,journal_capability,
        owner_journal_capability,registry_connection,Path(workspace).resolve(),
        Path(fixture_root).resolve(),Path(registry_root).resolve(),Path(receipt_root).resolve(),
        os.getpid(),threading.get_ident(),float(pass_seconds),float(cleanup_seconds),
        private_cash_limits=private_cash_limits,raw_probe=raw_probe,raw_probe_seconds=float(raw_probe_seconds),
        closed_source_audit=closed_source_audit)
    _issuer(settings,host)
    return settings


def _invoke_spot(host,function,*,stage,args=(),kwargs=None):
    from contextlib import ExitStack

    state=_WORKER.get();kwargs={}if kwargs is None else kwargs
    if state is None or type(state['settings'])is not DevSpotWorkerCaptureSettings:
        return function(*args,**kwargs)
    caller,target,role=_SPOT_PASSES[stage]
    adapter_frame=inspect.currentframe().f_back
    frame=adapter_frame.f_back if adapter_frame is not None else None
    try:
        adapter_name=('invoke_original_spot_worker_entry'if stage=='entry'
            else'invoke_original_spot_worker_financial')
        adapter,adapter_sha=_origin(__name__,adapter_name)
        if (adapter_frame is None or adapter_frame.f_code is not adapter.__code__
                or adapter_frame.f_globals is not adapter.__globals__
                or adapter_frame.f_locals.get('host')is not host
                or adapter_frame.f_locals.get('function')is not function):
            raise ValueError('genuine original SPOT public adapter frame required')
        if state['start_bindings'][__name__+'.'+adapter_name]!=(adapter,adapter_sha):
            raise ValueError('original SPOT adapter source changed since native worker start')
        _caller(frame,host,*caller)
        if (state['host']is not host or state['role']!=role
                or threading.current_thread()is not state['thread']):
            raise ValueError('original SPOT worker actor differs')
        _bound(host,function,*target)
        if len(state['operations'])>=64:raise ValueError('bounded SPOT operations exceeded')
        source = None
        if stage == 'entry' and state['settings'].closed_source_audit:
            prepare, _ = _origin('trading.spot_upstream_capture', 'prepare_original_spot_worker_entry_source')
            source = prepare(state, host, function, args, frame)
    except Exception as error:
        _failure(state,error)
        return function(*args,**kwargs)
    finally:del frame,adapter_frame
    service=state['service'];manager=service.observe_operation(
        deadline=time.monotonic()+state['settings'].pass_seconds)
    sources = ExitStack()
    entered=False;primary=None
    def finish(error,*,setup=False):
        try:
            manager.__exit__(None if error is None else type(error),error,
                None if error is None else error.__traceback__)
        except Exception as cleanup:
            _failure(state,cleanup)
            if error is not None:error.add_note('Original SPOT pass cleanup: '+type(cleanup).__name__)
        except BaseException as cleanup:
            if error is None or(setup and isinstance(error,Exception)):raise
            error.add_note('Original SPOT pass cleanup: '+type(cleanup).__name__)
    try:
        operation=manager.__enter__();entered=True
        capture=service._runtime_capture(operation)if stage=='entry'else None
        if capture is not None:operation.feature_capture=capture
        if source is not None:
            sources.enter_context(source)
    except BaseException as error:
        _failure(state,error)
        if entered:finish(error,setup=True)
        if not isinstance(error,Exception):raise
        return function(*args,**kwargs)
    try:
        with sources:
            if capture is None:return function(*args,**kwargs)
            return capture.invoke_entry(function,args=args,kwargs=kwargs)
    except BaseException as error:
        primary=error;raise
    finally:
        state['operations'].append(operation)
        finish(primary)


def invoke_original_spot_worker_entry(host,function,args=(),kwargs=None):
    return _invoke_spot(host,function,stage='entry',args=args,kwargs=kwargs)


def invoke_original_spot_worker_financial(host,stage,function,args=(),kwargs=None):
    return _invoke_spot(host,function,stage=stage,args=args,kwargs=kwargs)


@dataclass(slots=True, weakref_slot=True, eq=False)
class _TrendNativeRoster:
    host: object
    pid: int
    states: tuple = ()


def _handoff_roster(state, role):
    if type(state) is not dict or _WORKER.get() is not state:
        raise ValueError('actual current native worker required')
    roster=state.get('native_roster')
    if (type(roster) is not _TrendNativeRoster or roster.pid!=os.getpid()
            or roster.host is not state['host'] or not 2<=len(roster.states)<=6
            or state['role']!=role or state['thread'] is not threading.current_thread()
            or state['service'] is None or state['host'].BOT_NAME!='TREND'
            or(state['host'].simulation is not False and not(role=='scan' and _scan_model_registration(state)))
            or not any(item is state for item in roster.states)):
        raise ValueError('actual same-run original LIVE TREND recipient required')
    from trading.native_training_qualification import _origin as native
    registered,registered_binding=native('trading.native_finance_journal','_inspect_original_trend_worker_roster')
    generation=registered(state['settings'].journal_capability,host=state['host'],
        roster=roster,recipient_thread=state['thread'])
    if generation!=state['prepared']['registration']['generation_id']:raise ValueError('original registered generation differs')
    for item in roster.states:
        if (item.get('native_roster') is not roster or item['settings'] is not state['settings']
                or item['host'] is not roster.host or not item['start_verified']):
            raise ValueError('original registered worker roster changed')
        if not item.get('worker_closed',False) and getattr(item['thread'],'_target',None) is not item['wrapper']:
            raise ValueError('actual original worker target changed')
    actual,_=native('trading.native_finance_journal','_inspect_original_trend_worker_roster')
    if actual is not registered or not registered_binding.matches(actual):raise ValueError('original native roster inspector changed')
    return roster


def _handoff_source_bindings():
    # Closed source-owned list; no caller factory/map/JSON can add an issuer.
    from trading.native_training_qualification import _origin as native
    names=('_handoff_roster','_handoff_source_bindings','_publish_native_worker_receipts',
        'publish_original_trend_entry_progress','inspect_original_trend_received_observation',
        '_handoff_specs','_open_owner_read_handle','_retire_owner_read_handles',
        '_read_received_owner','_adopt_scan_owner_epochs','_worker_target_binding','_emergency_target',
        '_read_worker_accounting','start_original_trend_emergency_worker',
        'invoke_original_trend_worker_emergency','original_trend_capture_resources_closed',
        '_capture_worker_states_closed',
        'original_trend_residual_references')
    cache={};out={}
    for name in names:
        function,profile=native('trading.original_trend_worker_capture',name,cache)
        if globals().get(name) is not function:raise ValueError('native worker helper alias changed')
        out[name]=(function,profile)
    for module,name in (
            ('trading.native_owner_write_journal','inspect_native_owner_write_observation'),
            ('trading.native_owner_write_journal','reopen_dev_readonly_owner_write_journal'),
            ('trading.native_finance_journal','inspect_native_finance_commit_observation'),
            ('trading.native_finance_journal','_inspect_original_trend_worker_roster'),
            ('trading.native_finance_journal','_bind_original_trend_emergency_recipient'),
            ('trading.original_spot_entry_capture','inspect_original_spot_entry_observation'),
            ('trading.original_spot_entry_capture','_spot_cash_generation'),
            ('core.original_spot_capture_service','OriginalSpotCaptureService.receipt_references'),
            ('trading.original_spot_state_capture','inspect_original_spot_state_observation'),
            ('core.native_owner_write_receipt_reader','read_native_owner_write_receipt'),
            ('core.original_spot_receipt_reader','read_original_spot_accounting_basis')):
        function,profile=native(module,name,cache);out[module+'.'+name]=(function,profile)
    return out


def _handoff_specs():
    from trading import native_owner_write_journal as owner
    from trading import native_finance_journal as finance
    from trading import original_spot_entry_capture as entry
    from trading import original_spot_state_capture as state
    return (
        (owner,owner.NativeOwnerWriteObservation,owner._OBSERVATIONS,'inspect_native_owner_write_observation',3),
        (finance,finance.NativeFinanceCommitObservation,finance._COMMIT_OBSERVATIONS,'inspect_native_finance_commit_observation',3),
        (entry,entry.OriginalSpotEntryObservation,entry._OBSERVATIONS,'inspect_original_spot_entry_observation',4),
        (state,state.OriginalSpotStateObservation,state._OBSERVATIONS,'inspect_original_spot_state_observation',4))


def _publish_native_worker_receipts(state):
    if state['host'].simulation or state['host'].BOT_NAME!='TREND' or state['role'] not in ('scan','monitor','emergency'):return
    from weakref import ref
    from hashlib import sha256
    from trading.native_training_qualification import _origin as native
    checker,_=native('trading.original_trend_worker_capture','_handoff_source_bindings')
    before=checker();roster=before['_handoff_roster'][0](state,state['role'])
    frame=inspect.currentframe().f_back
    try:
        invoke,_=_origin('trading.original_trend_worker_capture','_invoke')
        progress,_=_origin('trading.original_trend_worker_capture','publish_original_trend_entry_progress')
        if (frame.f_code not in (invoke.__code__,progress.__code__)
                or frame.f_globals is not invoke.__globals__):
            raise ValueError('actual original publication boundary required')
    finally:del frame
    operations=tuple(state['operations'])
    current=state['service']._operation
    if current is not None and not any(op is current for op in operations):operations=(*operations,current)
    owners=[];all_refs=[];pending=[]
    for operation in operations:
        groups=before['core.original_spot_capture_service.OriginalSpotCaptureService.receipt_references'][0](state['service'],operation)
        for reference in (*groups['owners'],*groups['observations'],*groups['finance']):
            spec=next((s for s in before['_handoff_specs'][0]() if type(reference.observation) is s[1]),None)
            if spec is None:continue  # Raw/admission is not a new cash/training grant.
            module,_,registry,inspector,base_len=spec
            function=before[module.__name__+'.'+inspector][0]
            facts=function(reference.observation).to_native()
            if module.__name__=='trading.original_spot_entry_capture' and facts['kind'] not in (
                    'original_spot_entry_fill_observation_v1','original_spot_entry_promotion_observation_v1'):continue
            row=registry.get(reference.observation)
            if (type(row) is not tuple or len(row) not in (base_len,base_len+1)
                    or row[:2]!=(os.getpid(),threading.get_ident()) or row[2]!=canonical(facts)):
                raise ValueError('actual original issuer register row required')
            if base_len==4:
                origin=row[3]
                if (type(origin) is not dict or origin['host']() is not state['host']
                        or origin['state']() is not state['host'].state or origin['exchange']() is not state['host'].ex
                        or origin['connection_id']!=id(state['connection']) or origin['generation'] is None):
                    raise ValueError('original issued Entry/State finance origin required')
                current_generation=before['trading.original_spot_entry_capture._spot_cash_generation'][0](state['prepared']['registration'])
                if origin['generation']!=current_generation:raise ValueError('original issued generation differs')
            scope=facts.get('native_scope',facts.get('scope'))
            if (type(scope) is not dict or {k:scope[k] for k in state['service'].scope}!=state['service'].scope):
                raise ValueError('same closed native TREND receipt scope required')
            entry_id=facts.get('entry_id',scope.get('entry_id'))
            if type(entry_id) is not str:raise ValueError('actual entry generation required')
            binding=('TREND-receipt-recipient-v1',ref(roster),ref(state['thread']),
                sha256(row[2]).hexdigest(),entry_id,state['prepared']['registration']['generation_id'])
            if len(row)==base_len+1:
                old=row[-1]
                if (type(old) is not tuple or len(old)!=6 or old[0]!=binding[0]
                        or old[1]() is not roster or old[2]() is not state['thread'] or old[3:]!=binding[3:]):
                    raise ValueError('original recipient binding cannot be replaced')
            else:pending.append((registry,reference.observation,row,binding))
            all_refs.append(reference)
            if module.__name__=='trading.native_owner_write_journal':owners.append(reference)
    if len(all_refs)>256 or len(owners)>128:raise ValueError('native receipt transfer roster bound')
    if checker()!=before:raise ValueError('native receipt issuer helpers changed')
    for registry,observation,row,binding in pending:
        if registry.get(observation) is not row:raise ValueError('native issuer register changed')
        registry[observation]=(*row,binding)
    state['owner_handoff_references']=tuple(owners)
    state['accounting_handoff_references']=tuple(all_refs)


def publish_original_trend_entry_progress(service):
    state=_WORKER.get()
    if state is None or state['host'].BOT_NAME!='TREND' or state['role']!='scan' or state['service'] is not service:return
    target,_=_origin('core.original_spot_capture_service','OriginalSpotCaptureService._on_entry_observation')
    frame=inspect.currentframe().f_back
    try:
        if frame.f_code is not target.__code__ or frame.f_globals is not target.__globals__ or frame.f_locals.get('self') is not service:
            raise ValueError('actual original entry observation callback required')
    finally:del frame
    _publish_native_worker_receipts(state)


def inspect_original_trend_received_observation(module_name,observation,row):
    if _SIM_CLOSED_READ.get() is not None or _SPOT_SIM_CLOSED_READ.get() is not None:
        return _inspect_original_trend_sim_closed_observation(module_name,observation,row)
    state=_WORKER.get()
    if type(state) is not dict:raise ValueError('no actual original recipient worker')
    from trading.native_training_qualification import _origin as native
    checker,_=native('trading.original_trend_worker_capture','_handoff_source_bindings')
    bindings=checker()
    roster=bindings['_handoff_roster'][0](state,state['role'])
    if state['role'] not in ('monitor','emergency'):raise ValueError('closed actual recipient role required')
    spec=next((s for s in bindings['_handoff_specs'][0]() if s[0].__name__==module_name and type(observation) is s[1]),None)
    if spec is None:raise ValueError('closed original receipt issuer required')
    module,_,registry,inspector,base_len=spec
    actual=bindings[module_name+'.'+inspector][0]
    frame=inspect.currentframe().f_back
    try:
        if (frame.f_code is not actual.__code__ or frame.f_globals is not actual.__globals__
                or frame.f_locals.get('observation') is not observation or registry.get(observation) is not row):
            raise ValueError('actual native inspector and identical stored row required')
    finally:del frame
    if type(row) is not tuple or len(row)!=base_len+1:raise ValueError('untransferred native receipt')
    meta=row[-1]
    from hashlib import sha256
    if (type(meta) is not tuple or len(meta)!=6 or meta[0]!='TREND-receipt-recipient-v1'
            or row[0]!=os.getpid() or meta[1]() is not roster or meta[3]!=sha256(row[2]).hexdigest()
            or meta[5]!=state['prepared']['registration']['generation_id']):
        raise ValueError('same native run/generation/immutable receipt bytes required')
    source=next((s for s in roster.states if s['thread'] is meta[2]()),None)
    if source is None or source['thread'].ident!=row[1] or source['host'] is not state['host']:
        raise ValueError('actual original issuer worker required')
    if state['role']=='monitor' and (source['role']!='scan' or module_name!='trading.native_owner_write_journal'):
        raise ValueError('monitor receives only scan OwnerEpoch')
    facts=json.loads(row[2]);scope=facts.get('native_scope',facts.get('scope'))
    if ({k:scope[k] for k in state['service'].scope}!=state['service'].scope
            or facts.get('entry_id',scope.get('entry_id'))!=meta[4]):
        raise ValueError('same original receipt subject required')
    if checker()!=bindings:raise ValueError('recipient source gate changed')
    return row[2]


def _adopt_scan_owner_epochs(state,deadline):
    if state['host'].simulation or state['host'].BOT_NAME!='TREND' or state['role'] not in ('monitor','emergency'):return
    from trading.native_training_qualification import _origin as native
    checker,_=native('trading.original_trend_worker_capture','_handoff_source_bindings')
    bindings=checker();roster=bindings['_handoff_roster'][0](state,state['role'])
    bindings['_retire_owner_read_handles'][0](state)
    pending=[]
    for source in roster.states:
        if source['role']!='scan':continue
        for reference in source.get('owner_handoff_references',()):
            inspect_owner=bindings['trading.native_owner_write_journal.inspect_native_owner_write_observation'][0]
            entry=inspect_owner(reference.observation).to_native()['native_scope']['entry_id']
            if state['service']._owner_epochs.get(entry) is reference.observation:continue
            result=bindings['_read_received_owner'][0](state,source,reference,deadline)
            if result is None or not result['original_first_ack_verified']:continue
            current=result['current_owner_subject']
            if not current['initial_effect_matches_journal'] or not current['current_claim_matches_entry']:continue
            epochs=state['service']._owner_epochs
            if entry in epochs and epochs[entry] is not reference.observation:raise ValueError('OwnerEpoch conflict')
            if entry not in epochs and len(epochs)>=128:raise ValueError('OwnerEpoch budget')
            pending.append((entry,reference.observation))
    if checker()!=bindings:raise ValueError('OwnerEpoch adoption source changed')
    for entry,observation in pending:state['service']._owner_epochs[entry]=observation


def original_trend_residual_references(service):
    """Original prior same-run receipt references, never persisted JSON tokens."""
    state=_WORKER.get()
    if state is None:return ()
    if state['host'].BOT_NAME!='TREND' or state['role'] not in ('monitor','emergency') or state['service'] is not service:return ()
    from trading.native_training_qualification import _origin as native
    checker,_=native('trading.original_trend_worker_capture','_handoff_source_bindings')
    bindings=checker();roster=bindings['_handoff_roster'][0](state,state['role'])
    caller,_=native('trading.original_spot_state_capture','confirm_original_spot_acquisition_residual')
    frame=inspect.currentframe().f_back
    try:
        if frame.f_code is not caller.__code__ or frame.f_globals is not caller.__globals__:
            raise ValueError('actual original residual durability boundary required')
    finally:del frame
    from core.original_spot_receipt_reader import SpotReceiptReference
    from trading.original_spot_state_capture import OriginalSpotStateObservation
    from trading.native_finance_receipt_producer import NativeFinanceReceiptBackend
    delivery,delivery_manifest=native('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.delivery_for')
    references=[]
    for source in roster.states:
        if source['service'] is None:continue
        if state['role']=='monitor' and source is not state:continue
        backend=source['service'].backend
        if type(backend) is not NativeFinanceReceiptBackend:raise ValueError('original shared receipt backend required')
        if source is state:
            references_for_source=tuple(ref for operation in state['operations']
                for ref in bindings['core.original_spot_capture_service.OriginalSpotCaptureService.receipt_references'][0](service,operation)['observations'])
        else:references_for_source=source.get('accounting_handoff_references',())
        for reference in references_for_source:
            if type(reference.observation) is not OriginalSpotStateObservation:continue
            references.append(SpotReceiptReference(reference.record_id,reference.context,
                reference.observation,delivery(backend,reference.record_id)))
            if len(references)>256:raise ValueError('bounded prior native residual references required')
    actual,_=native('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.delivery_for')
    if actual is not delivery or not delivery_manifest.matches(actual) or checker()!=bindings:
        raise ValueError('original residual recipient source changed')
    return tuple(references)


def _open_owner_read_handle(state, path, identity, deadline):
    from sqlite_safety import harden_sqlite_connection, remaining_sqlite_timeout
    from trading import expectancy_artifact_store as owners
    from trading.native_finance_journal import _identity
    path = Path(path)
    if (_identity(path, directory=False) != identity
            or not path.is_relative_to(state['settings'].fixture_root)):
        raise ValueError('pinned DEV read namespace differs')
    if len(state.get('owner_handoff_read_handles', ())) >= 5:
        raise ValueError('retained original owner reader handles must close first')
    connection = sqlite3.connect(path.as_uri()+'?mode=ro&cache=private', uri=True,
        timeout=remaining_sqlite_timeout(deadline))
    slot = [connection, None, False]
    state.setdefault('owner_handoff_read_handles', []).append(slot)  # before owner/setup can fail
    owner = owners._new_owner(connection); slot[1] = owner
    tracked = owners._TrackedConnection(connection, owner)
    harden_sqlite_connection(tracked, close_on_failure=False)
    owners._sql(connection, deadline, 'PRAGMA query_only=ON')
    if owners._sql(connection, deadline, 'PRAGMA query_only').fetchone() != (1,):
        raise ValueError('actual query-only read unavailable')
    owners._close_cursors(owner)
    owners._OWNERS.pop(id(connection), None)
    return connection, owner




def _retire_owner_read_handles(state):
    from trading import expectancy_artifact_store as owners
    errors=[]
    for slot in tuple(state.get('owner_handoff_read_handles',())):
        connection,initial,cleanup_complete=slot
        try:
            owner=owners._OWNERS.get(id(connection))
            if not cleanup_complete:
                if owner is None:owner=initial if initial is not None else owners._new_owner(connection)
                slot[1]=owner
                if owner['connection'] is not connection or owner['thread']!=threading.get_ident():
                    raise ValueError('foreign reader cleanup prohibited')
                owners._OWNERS[id(connection)]=owner
                owner['transaction_owned']=True  # Our fresh private read handle only.
                owners._cleanup_owned(connection,owner)
                # This phase is recorded BEFORE native close. If close takes
                # effect but its return ACK is lost, retry MUST NOT ask the now
                # closed handle for in_transaction or repeat cursor cleanup.
                slot[2]=True
            else:
                if (initial is None or initial['connection'] is not connection
                        or initial['thread']!=threading.get_ident()):raise ValueError('foreign close-phase owner')
                if owner is not None and owner is not initial:raise ValueError('unexpected owner after confirmed own cleanup')
            if connection.close() is not None:
                raise ValueError('own reader close unconfirmed')
            active=owners._OWNERS.get(id(connection))
            if active is not None and active is not slot[1]:
                raise ValueError('foreign owner cannot be retired')
            owners._OWNERS.pop(id(connection),None)
            state['owner_handoff_read_handles'].remove(slot)
        except BaseException as error:
            retained=owners._OWNERS.get(id(connection),slot[1])
            if retained is not None:retained['retained']=True
            errors.append(error)
    if errors:
        primary=next((error for error in errors if not isinstance(error,Exception)),errors[0])
        for error in errors:
            if error is not primary:primary.add_note('Other own read cleanup: '+type(error).__name__)
        raise primary
    return True


def _read_received_owner(state, source, reference, deadline):
    from trading import native_finance_journal as finance
    from trading import native_owner_write_journal as journal
    from trading import expectancy_artifact_store as owners
    from core.native_owner_write_receipt_reader import read_native_owner_write_receipt
    delivery = source['service'].backend.delivery_for(reference.record_id)
    if delivery is None: return None  # pending queue is NOT original delivery
    from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
    proof = inspect_native_finance_receipt_delivery(delivery).to_native()
    registration = state['prepared']['registration']; settings = state['settings']; primary = None
    try:
        main, main_owner = _open_owner_read_handle(state, state['prepared']['main_path'],
            registration['database_identity'], deadline)
        registry, _ = _open_owner_read_handle(state, state['prepared']['registry_path'],
            registration['registry_identity'], deadline)
        receipt, receipt_owner = _open_owner_read_handle(state, source['receipt_path'],
            proof['receipt_file_identity'], deadline)
        reopened = finance.reopen_native_finance_journal(main, registry_connection=registry,
            workspace=settings.workspace, fixture_root=settings.fixture_root,
            registry_root=settings.registry_root, deadline=deadline)
        if reopened.capability is None: raise ValueError('native reader generation unavailable')
        owner_cap = journal.reopen_dev_readonly_owner_write_journal(main,
            journal_capability=reopened.capability, deadline=deadline)
        for connection, owner in ((main, main_owner), (receipt, receipt_owner)):
            owners._OWNERS[id(connection)] = owner
            owner['transaction_owned'] = True
            owners._sql(connection, deadline, 'BEGIN')
            owners._sql(connection, deadline, 'SELECT count(*) FROM main.sqlite_schema').fetchone()
            owners._close_cursors(owner)
            owners._OWNERS.pop(id(connection), None)
        return read_native_owner_write_receipt(receipt, reference.record_id,
            finance_connection=main, journal_capability=reopened.capability,
            owner_journal_capability=owner_cap, expected_context=reference.context,
            owner_observation=reference.observation, delivery=delivery, deadline=deadline)
    except BaseException as error:
        primary = error
        raise
    finally:
        try: _retire_owner_read_handles(state)
        except BaseException as error:
            if primary is None: raise
            if isinstance(primary, Exception) and not isinstance(error, Exception):
                error.add_note('Earlier optional owner read failure: '+type(primary).__name__)
                raise  # Do not swallow actual cleanup control under optional source loss.
            primary.add_note('Recipient own read cleanup: '+type(error).__name__)




def _emergency_target(host,target,generation,bindings,*,completed=False):
    from types import CodeType,FunctionType
    outer=bindings['core.spot_bot.SpotBot._shutdown_handler_once'][0]
    codes=[c for c in outer.__code__.co_consts if type(c) is CodeType
        and c.co_qualname=='SpotBot._shutdown_handler_once.<locals>._close_runner']
    if (len(codes)!=1 or type(target) is not FunctionType or target.__code__ is not codes[0]
            or target.__globals__ is not outer.__globals__ or target.__closure__ is None):
        raise ValueError('actual original emergency runner closure required')
    cells=dict(zip(target.__code__.co_freevars,(c.cell_contents for c in target.__closure__)))
    if (set(cells)!={'generation','publish_lock','result','self','signum'}
            or cells['self'] is not host or cells['generation'] is not generation
            or cells['result'] is not generation['result']
            or (host._emergency_close_generation is not generation
                and not (completed and generation.get('done') is not None and generation['done'].is_set()))):
        raise ValueError('same live original emergency generation required')
    return outer


def _worker_target_binding(state):
    if state['role'] in ('scan','monitor'):
        return _bound(state['host'],state['original'],*state.get('roles',_ROLES)[state['role']])
    if state['role']!='emergency':raise ValueError('closed original worker role required')
    _emergency_target(state['host'],state['original'],state['emergency_generation'],state['start_bindings'],completed=True)
    return state['start_bindings']['core.spot_bot.SpotBot._shutdown_handler_once'][1]


def start_original_trend_emergency_worker(host,thread,generation):
    """Only original shutdown_handler_once can attach its actual Thread.start."""
    settings=getattr(host,'_dev_trend_worker_capture',None)
    if settings is None:return thread.start()
    roster=settings.native_run[0] if len(settings.native_run)==1 else None
    if type(roster) is not _TrendNativeRoster or roster.host is not host or roster.pid!=os.getpid():
        return thread.start()  # No authorized original run; optional capture absent.
    target=getattr(thread,'_target',None);state=None
    try:
        from trading.native_training_qualification import _origin as native
        checker,_=native('trading.original_trend_worker_capture','_handoff_source_bindings')
        group=checker()
        frame=inspect.currentframe().f_back
        try:
            expected=roster.states[0]['start_bindings']
            outer=expected['core.spot_bot.SpotBot._shutdown_handler_once'][0]
            if (frame.f_code is not outer.__code__ or frame.f_globals is not outer.__globals__
                    or frame.f_locals.get('self') is not host or frame.f_locals.get('runner') is not thread
                    or frame.f_locals.get('generation') is not generation
                    or type(thread) is not threading.Thread or thread.ident is not None
                    or generation['runner'] is not thread or thread._args or thread._kwargs):
                raise ValueError('actual original emergency Thread creation boundary required')
            group['_emergency_target'][0](host,target,generation,expected)
        finally:del frame
        if any(s['role']=='emergency' and not s.get('worker_closed',False) for s in roster.states):
            raise ValueError('one original emergency generation at a time')
        if len(roster.states)>=6:raise ValueError('bounded original emergency attachment roster')
        bindings=_start_bindings()
        state=dict(settings=settings,host=host,role='emergency',thread=thread,
            original=target,target_manifest=expected['core.spot_bot.SpotBot._shutdown_handler_once'][1],
            run_manifest=roster.states[0]['run_manifest'],prepared=roster.states[0]['prepared'],
            start_bindings=bindings,start_ack=threading.Event(),start_verified=False,target_calls=0,
            service=None,operations=[],failures=[],connection=None,registry=None,receipt_path=None,
            native_caps=None,cleanup_retained=False,native_roster=roster,emergency_generation=generation)
        def worker_target(_state=state):return _worker(_state)
        state['wrapper']=worker_target
        if checker()!=group:raise ValueError('emergency attachment source changed')
        register,_=native('trading.native_finance_journal','_bind_original_trend_emergency_recipient')
        register(settings.journal_capability,host=host,roster=roster,thread=thread)
        thread._target=worker_target;roster.states=(*roster.states,state)
    except Exception as error:
        if state is not None and thread.ident is None and thread._target is state.get('wrapper'):
            thread._target=target
            roster.states=tuple(item for item in roster.states if item is not state)
        return thread.start()  # Optional capture loss never skips original close.
    try:
        result=thread.start()  # actual original Thread.start EXACTLY ONCE
        try:state['start_verified']=(_start_bindings()==bindings and thread.ident is not None
            and thread._started.is_set() and thread._target is state['wrapper'])
        except Exception:state['start_verified']=False
        return result
    finally:state['start_ack'].set()


def invoke_original_trend_worker_emergency(host,function,*,reason):
    state=_WORKER.get()
    if state is None:return function(reason=reason)
    if state['role']!='emergency':raise ValueError('actual emergency recipient required')
    frame=inspect.currentframe().f_back
    try:
        if (frame.f_code is not state['original'].__code__ or frame.f_globals is not state['original'].__globals__
                or frame.f_locals.get('self') is not host or state['thread'] is not threading.current_thread()):
            raise ValueError('actual original emergency closure invocation required')
    finally:del frame
    try:
        _emergency_target(host,state['original'],state['emergency_generation'],state['start_bindings'])
        _bound(host,function,'core.spot_bot','SpotBot._emergency_close_all')
    except Exception as error:
        _failure(state,error)
        return function(reason=reason)  # Optional source loss, original once.
    return _invoke(host,function,kwargs={'reason':reason},emergency=True)


def _read_worker_accounting(state):
    """Run genuine typed residual/SQL readers on this actual owning worker."""
    if state['role']!='emergency':return []
    # SIM source closure is received separately on Main; no LIVE accounting claim.
    if state['host'].simulation is True and state['settings'].closed_source_audit:return []
    from trading import native_finance_journal as finance
    from trading import native_owner_write_journal as owner_journal
    from trading import expectancy_artifact_store as owners
    from trading.native_training_qualification import _origin as native
    checker,_=native('trading.original_trend_worker_capture','_handoff_source_bindings')
    group=checker()
    read_original_spot_accounting_basis=group['core.original_spot_receipt_reader.read_original_spot_accounting_basis'][0]
    roster=group['_handoff_roster'][0](state,'emergency')
    sources=tuple(source for source in roster.states if source is not state)
    from core.original_spot_receipt_reader import SpotReceiptReference
    source_refs=tuple(SpotReceiptReference(ref.record_id,ref.context,ref.observation,
        source['service'].backend.delivery_for(ref.record_id)) for source in sources
        if source['service'] is not None for ref in source.get('accounting_handoff_references',()))
    own_refs=[state['service'].receipt_references(operation) for operation in state['operations']]
    observations=tuple(ref for group in own_refs for ref in group['observations'])
    finances=tuple(ref for group in own_refs for ref in group['finance'])
    if not observations and not finances:return []
    group['_retire_owner_read_handles'][0](state)
    deadline=time.monotonic()+state['settings'].cleanup_seconds
    current=state['prepared']['registration'];primary=None
    try:
        main,main_owner=group['_open_owner_read_handle'][0](state,state['prepared']['main_path'],current['database_identity'],deadline)
        registry,_=group['_open_owner_read_handle'][0](state,state['prepared']['registry_path'],current['registry_identity'],deadline)
        receipt_handles=[]
        from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
        all_refs=tuple(source_refs)+observations+finances
        for path in (*tuple(source['receipt_path'] for source in sources if source['receipt_path'] is not None),state['receipt_path']):
            sample=next((ref for ref in all_refs if ref.delivery is not None and
                inspect_native_finance_receipt_delivery(ref.delivery).to_native()['receipt_file_identity']
                    ==finance._identity(path,directory=False)),None)
            if sample is None:continue
            identity=inspect_native_finance_receipt_delivery(sample.delivery).to_native()['receipt_file_identity']
            connection,owner=group['_open_owner_read_handle'][0](state,path,identity,deadline)
            receipt_handles.append((connection,owner))
        reopened=finance.reopen_native_finance_journal(main,registry_connection=registry,
            workspace=state['settings'].workspace,fixture_root=state['settings'].fixture_root,
            registry_root=state['settings'].registry_root,deadline=deadline)
        if reopened.capability is None:raise ValueError('native accounting reader registration unavailable')
        owner_cap=group['trading.native_owner_write_journal.reopen_dev_readonly_owner_write_journal'][0](main,
            journal_capability=reopened.capability,deadline=deadline)
        for connection,owner in ((main,main_owner),*receipt_handles):
            owners._OWNERS[id(connection)]=owner;owner['transaction_owned']=True
            owners._sql(connection,deadline,'BEGIN')
            owners._sql(connection,deadline,'SELECT count(*) FROM main.sqlite_schema').fetchone()
            owners._close_cursors(owner);owners._OWNERS.pop(id(connection),None)
        result=read_original_spot_accounting_basis(tuple(c for c,_ in receipt_handles),
            entry_receipts=tuple(source_refs),accounting_receipts=observations,
            finance_receipts=tuple(ref for ref in source_refs if type(ref.observation) is finance.NativeFinanceCommitObservation)+finances,
            owner_receipts=tuple(ref for ref in source_refs if type(ref.observation) is owner_journal.NativeOwnerWriteObservation),
            finance_connection=main,journal_capability=reopened.capability,owner_journal_capability=owner_cap,
            expected_scope=dict(state['service'].scope),deadline=deadline)
        if checker()!=group:raise ValueError('native acquisition reader source group changed')
        return [result]
    except BaseException as error:
        primary=error;raise
    finally:
        try:group['_retire_owner_read_handles'][0](state)
        except BaseException as cleanup:
            if primary is None or isinstance(primary,Exception) and not isinstance(cleanup,Exception):raise
            primary.add_note('Original acquisition reader cleanup: '+type(cleanup).__name__)


def _capture_worker_states_closed(states):
    from trading.native_training_qualification import _origin

    never_started, binding = _origin('bot_utils.runtime_threads', 'thread_definitely_never_started')
    for state in states:
        thread = state['thread']
        if state.get('worker_closed') is True and not thread.is_alive():
            continue
        if (never_started(thread) and state['target_calls'] == 0 and state['service'] is None
                and state['connection'] is None and state['registry'] is None):
            continue
        return False
    actual, _ = _origin('bot_utils.runtime_threads', 'thread_definitely_never_started')
    return actual is never_started and binding.matches(actual)


def original_trend_capture_resources_closed(host):
    settings = getattr(host, '_dev_trend_worker_capture', None)
    if settings is None:
        return True
    if type(settings) is not DevTrendWorkerCaptureSettings or settings.host is not host or settings.pid != os.getpid():
        return False
    return _capture_worker_states_closed(state for roster in settings.native_run for state in roster.states)


def original_spot_capture_resources_closed(host):
    settings = getattr(host, '_dev_spot_worker_capture', None)
    if settings is None:
        return True
    if type(settings) is not DevSpotWorkerCaptureSettings or settings.host is not host or settings.pid != os.getpid():
        return False
    return _capture_worker_states_closed(settings.worker_states)


# Additive DATA recipient path. No finance/capture token is transferred.
def _spot_pool_codes():
    from types import CodeType
    outer, outer_sha = _origin('trading.screener', '_get_top_momentum_coins_impl')
    wanted = {}
    stack = [outer.__code__]
    while stack:
        code = stack.pop()
        for value in code.co_consts:
            if type(value) is CodeType:
                stack.append(value)
                if value.co_name in ('_fetch_with_clone', '_my_clone'):
                    if value.co_name in wanted:
                        raise ValueError('ambiguous original screener closure')
                    wanted[value.co_name] = value
    if set(wanted) != {'_fetch_with_clone', '_my_clone'}:
        raise ValueError('closed original screener closures required')
    return outer, outer_sha, wanted


def register_original_spot_pool_future(roster, pool, future, function, symbol, timeframe):
    """Bind the actual original submit return, never a serialized recipient."""
    if roster is None:
        return
    from concurrent.futures import Future
    from concurrent.futures.thread import ThreadPoolExecutor
    frame = inspect.currentframe().f_back
    try:
        outer, source_sha, codes = _spot_pool_codes()
        if (frame.f_code is not outer.__code__ or frame.f_globals is not outer.__globals__
                or threading.get_ident() != roster['parent_thread_id']
                or roster['outer_sha256'] != source_sha
                or frame.f_locals.get('upstream') is not roster
                or type(pool) is not ThreadPoolExecutor or type(future) is not Future
                or function.__code__ is not codes['_fetch_with_clone']
                or function.__globals__ is not outer.__globals__
                or frame.f_locals.get('_fetch_with_clone') is not function):
            raise ValueError('actual original screener submit/recipient required')
        submit, submit_sha = _origin('concurrent.futures.thread', 'ThreadPoolExecutor.submit')
        result, result_sha = _origin('concurrent.futures._base', 'Future.result')
        if (getattr(pool.submit, '__func__', None) is not submit
                or getattr(future.result, '__func__', None) is not result
                or getattr(future.result, '__self__', None) is not future
                or getattr(pool.submit, '__self__', None) is not pool):
            raise ValueError('original executor/Future descriptors required')
        with roster['lock']:
            task = roster['tasks'].setdefault((symbol, timeframe), {})
            prior = task.get('future_id')
            if prior is not None and prior != id(future):
                raise ValueError('duplicate original screener recipient')
            actual = task.get('actual_future_id')
            if actual is not None and actual != id(future):
                raise ValueError('original pool task/submit return differs')
            task.update(future_id=id(future), pool_id=id(pool), function_id=id(function),
                submit_sha256=submit_sha, future_result_sha256=result_sha)
    finally:
        del frame


def enter_original_spot_pool_data(roster, symbol, timeframe, clone):
    """Only the actual native WorkItem and closed dispatch may supply data."""
    if roster is None:
        return None
    frame = inspect.currentframe().f_back
    cursor = frame
    try:
        outer, source_sha, codes = _spot_pool_codes()
        work, work_sha = _origin('concurrent.futures.thread', '_WorkItem.run')
        if (frame.f_code is not codes['_fetch_with_clone']
                or frame.f_globals is not outer.__globals__
                or frame.f_locals.get('upstream') is not roster
                or source_sha != roster['outer_sha256']
                or threading.get_ident() == roster['parent_thread_id']):
            raise ValueError('actual original screener dispatch required')
        item = None
        for _ in range(16):
            if cursor is None:
                break
            if cursor.f_code is work.__code__ and cursor.f_globals is work.__globals__:
                item = cursor.f_locals.get('self')
                break
            cursor = cursor.f_back
        if (item is None or item.fn.__code__ is not codes['_fetch_with_clone']
                or item.fn.__globals__ is not outer.__globals__
                or tuple(item.args) != (symbol, timeframe) or item.kwargs != {}):
            raise ValueError('actual original WorkItem operands required')
        cells = dict(zip(item.fn.__code__.co_freevars,
            (cell.cell_contents for cell in item.fn.__closure__ or ())))
        getter = cells.get('_my_clone')
        if (cells.get('upstream') is not roster or getter is None
                or getter.__code__ is not codes['_my_clone']
                or getter.__globals__ is not outer.__globals__):
            raise ValueError('actual original clone-dispatch closure required')
        local = dict(zip(getter.__code__.co_freevars,
            (cell.cell_contents for cell in getter.__closure__ or ())))
        tls = local.get('_tls')
        if type(tls) is not threading.local or getattr(tls, 'clone', None) is not clone:
            raise ValueError('actual original worker-local clone required')
        with roster['lock']:
            task = roster['tasks'].setdefault((symbol, timeframe), {})
            if task.get('started'):
                raise ValueError('original screener task invoked more than once')
            if task.get('future_id') is not None and task['future_id'] != id(item.future):
                raise ValueError('original Future recipient differs')
            if task.get('function_id') is not None and task['function_id'] != id(item.fn):
                raise ValueError('original task closure identity differs')
            task.update(started=True, actual_future_id=id(item.future), function_id=id(item.fn),
                worker_thread_id=threading.get_ident(), clone_id=id(clone),
                work_item_sha256=work_sha, root=roster, losses=set(), nodes=[], result_id=None, returned=False)
            return task
    finally:
        del frame, cursor


def finish_original_spot_pool_data(task, result):
    if task is None:
        return
    frame = inspect.currentframe().f_back
    try:
        _, _, codes = _spot_pool_codes()
        if (threading.get_ident() != task['worker_thread_id']
                or frame.f_code is not codes['_fetch_with_clone']
                or frame.f_globals is not _spot_pool_codes()[0].__globals__
                or frame.f_locals.get('result') is not result or task['returned']):
            raise ValueError('actual original task result required')
        task.update(result_id=id(result), returned=True)
    finally:
        del frame


def consume_original_spot_pool_data(roster, future, result, symbol, timeframe):
    """Join exact original Future.result to the same actual task result object."""
    if roster is None:
        return ()
    frame = inspect.currentframe().f_back
    try:
        outer, source_sha, _ = _spot_pool_codes()
        native, native_sha = _origin('concurrent.futures._base', 'Future.result')
        if (threading.get_ident() != roster['parent_thread_id']
                or frame.f_code is not outer.__code__ or frame.f_globals is not outer.__globals__
                or source_sha != roster['outer_sha256']
                or frame.f_locals.get('upstream') is not roster
                or getattr(future.result, '__func__', None) is not native
                or getattr(future.result, '__self__', None) is not future):
            raise ValueError('actual original screener Future consumption required')
        with roster['lock']:
            task = roster['tasks'].get((symbol, timeframe))
            if (task is None or task.get('future_id') != id(future)
                    or task.get('actual_future_id') != id(future) or not task.get('returned')
                    or task.get('result_id') != id(result) or future._result is not result or task.get('consumed')
                    or native_sha != task['future_result_sha256']
                    or id(frame.f_locals.get('pool')) != task['pool_id']
                    or not any(thread.ident == task['worker_thread_id'] for thread in frame.f_locals['pool']._threads)):
                raise ValueError('exact original task/Future/result association required')
            task['consumed'] = True
            # Canonical DATA and primitive live identity values only. The actual
            # Future/result are inspected here on the original Parent; no
            # foreign opaque observation or actor handle enters this roster.
            rows = tuple(task['nodes'])
            transfer = dict(kind='original_spot_pool_result_transfer_v1',
                outer_sha256=source_sha, work_item_sha256=task['work_item_sha256'],
                submit_sha256=task['submit_sha256'], future_result_sha256=native_sha,
                producer_thread_id=task['worker_thread_id'],
                consumer_thread_id=threading.get_ident(), exact_result_object_observed=True,
                result_sha256=__import__('trading.spot_upstream_capture',fromlist=['public_value_sha256']).public_value_sha256(result))
            from trading.spot_upstream_capture import bind_original_pool_node_data
            for node in rows:
                bind_original_pool_node_data(roster,node,transfer)
            return rows
    finally:
        del frame


def _worker_raw_probe(state,*,close=False):
    """Actual Scan actor's optional raw-only M2 stores and handle lifetime.

    Settings are DATA. Existing original factories still establish every
    authority on this actor. No artifact is staged, activated or fitted.
    """
    settings=state['settings']
    if not settings.raw_probe or state['role']!='scan':return True
    if (settings.pid!=os.getpid()or state['host']is not settings.host
            or threading.current_thread()is not state['thread']):
        raise ValueError('raw-only probe must stay on its original Scan actor')
    if type(close)is not bool:raise ValueError('closed raw probe lifecycle action required')
    frame=inspect.currentframe().f_back;parent=None
    try:
        caller_name='_worker'if close else'_open_worker'
        caller=state['start_bindings'][__name__+'.'+caller_name][0]
        if(frame is None or frame.f_code is not caller.__code__ or frame.f_globals is not caller.__globals__
                or frame.f_locals.get('state')is not state):
            raise ValueError('actual original worker raw-probe lifecycle caller required')
        if not close:
            parent=frame.f_back;worker=state['start_bindings'][__name__+'._worker'][0]
            if(parent is None or parent.f_code is not worker.__code__ or parent.f_globals is not worker.__globals__
                    or parent.f_locals.get('state')is not state):
                raise ValueError('actual original worker must open its own raw probe')
    finally:del frame,parent
    probe=state.get('raw_probe')
    if close and(probe is None or probe.get('closed')):return True
    from trading.native_training_qualification import _origin as original_origin
    from trading import expectancy_artifact_store as owners
    roles=(('trading.original_trend_worker_capture','_worker_raw_probe'),
        ('trading.original_trend_worker_capture','_worker'),
        ('trading.original_trend_worker_capture','_open_worker'),
        ('trading.original_trend_worker_capture','_failure'),
        ('sqlite_safety','open_sqlite_rw'),
        ('trading.entry_model_pin_store','authorize_dev_entry_pins'),
        ('trading.entry_model_pin_store','initialize_dev_entry_pins'),
        ('trading.expectancy_artifact_store','authorize_dev_artifact_store'),
        ('trading.expectancy_artifact_store','initialize_dev_artifact_store'),
        ('trading.expectancy_artifact_store','drain_dev_artifact_store'),
        ('core.original_receipt_handoff','authorize_dev_receipt_handoff'),
        ('core.original_receipt_handoff','retire_dev_spot_receipt_handoff'),
        ('trading.native_entry_namespace','authorize_dev_native_capture_namespace'),
        ('trading.native_entry_namespace','drain_dev_native_entry_namespace'),
        ('trading.native_entry_namespace','retire_dev_native_capture_namespace'),
        ('trading.entry_model_pin','authorize_dev_entry_model_session'))
    compiled={};heads={role:original_origin(*role,compiled=compiled)for role in roles}
    current_self=state['start_bindings'][__name__+'._worker_raw_probe']
    if current_self[0]is not heads[roles[0]][0]or current_self[1]!=heads[roles[0]][1].sha256:
        raise ValueError('raw-only worker source changed since its actual start')
    if not close:
        if probe is not None:raise ValueError('one raw-only probe per original Scan worker required')
        if getattr(state['host'],'_entry_model_pin_session',None)is not None:
            raise ValueError('raw-only probe cannot replace a foreign model session')
        state['raw_probe']=probe=dict(pin=None,model=None,namespace=None,handoff=None,session=None,
            attached=False,pin_initialized=False,model_initialized=False,closed=False)
        deadline=time.monotonic()+settings.cleanup_seconds
        scope=state['service'].scope
        model_scope=dict(bot=scope['bot'],venue=scope['venue'],market_type='spot',
            execution_mode=scope['mode'],account_scope=scope['account_scope'],allowed_directions=['LONG'],
            settlement_currency='USDT',consumer_policy_ref=dict(status='unknown',value=None,
                evidence_refs=[],reason_code='raw_probe_has_no_consumer_profile'))
        scope_sha=digest(model_scope)
        for name in('pin','model'):
            path=settings.receipt_root/('raw-probe-'+name+'-'+uuid4().hex+'.sqlite')
            if path.exists():raise ValueError('new own raw-probe store required')
            # Supported on_open owns the native handle BEFORE hardening; a
            # failed setup stays on this worker for the same cleanup path.
            def own(connection,name=name):probe[name]=connection
            heads[('sqlite_safety','open_sqlite_rw')][0](path,deadline=deadline,
                on_open=own,close_on_failure=False)
        pin_authority=heads[('trading.entry_model_pin_store','authorize_dev_entry_pins')][0](probe['pin'],
            workspace=settings.workspace,fixture_root=settings.fixture_root,scope_sha256=scope_sha,
            authorization_reference='original-worker-raw-probe')
        result=heads[('trading.entry_model_pin_store','initialize_dev_entry_pins')][0](probe['pin'],
            dev_authority=pin_authority,deadline=deadline)
        if result.state!='initialized':raise ValueError('original raw-probe pin initialization unavailable')
        probe['pin_initialized']=True
        model_authority=heads[('trading.expectancy_artifact_store','authorize_dev_artifact_store')][0](probe['model'],
            workspace=settings.workspace,fixture_root=settings.fixture_root,scope_sha256=scope_sha,
            operations=('initialize','read'),authorization_reference='original-worker-raw-probe')
        result=heads[('trading.expectancy_artifact_store','initialize_dev_artifact_store')][0](probe['model'],
            dev_authority=model_authority,deadline=deadline)
        if result.state!='initialized':raise ValueError('original raw-probe model initialization unavailable')
        probe['model_initialized']=True
        probe['handoff']=heads[('core.original_receipt_handoff','authorize_dev_receipt_handoff')][0](state['host'],
            workspace=settings.workspace,fixture_root=settings.fixture_root,
            authorization_reference='original-worker-raw-probe',spot_service=state['service'])
        probe['namespace']=heads[('trading.native_entry_namespace','authorize_dev_native_capture_namespace')][0](probe['handoff'],
            workspace=settings.workspace,fixture_root=settings.fixture_root,
            authorization_reference='original-worker-raw-probe')
        probe['session']=heads[('trading.entry_model_pin','authorize_dev_entry_model_session')][0](
            pin_connection=probe['pin'],pin_authority=pin_authority,scope=model_scope,source='active',
            model_connection=probe['model'],model_authority=model_authority,
            deadline_seconds=settings.raw_probe_seconds,native_feature_namespace=probe['namespace'])
        post={}
        for role,(function,binding)in heads.items():
            current,current_binding=original_origin(*role,compiled=post)
            if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
                raise ValueError('original raw-probe opening source group changed')
        if getattr(state['host'],'_entry_model_pin_session',None)is not None:
            raise ValueError('original raw-probe model session owner changed during setup')
        state['host']._entry_model_pin_session=probe['session'];probe['attached']=True
        state['raw_probe_opened']=True
        return True
    # No new read can start after our own original Scan loop returned. Preserve
    # any foreign replacement field, but retire our exact handles and report
    # the capture loss through the existing original worker health counter.
    if probe['attached']:
        current=getattr(state['host'],'_entry_model_pin_session',None)
        if current is probe['session']:del state['host']._entry_model_pin_session
        else:heads[('trading.original_trend_worker_capture','_failure')][0](
            state,ValueError('raw-only worker model session alias changed'))
        probe['attached']=False
    if probe['namespace']is not None:
        if not heads[('trading.native_entry_namespace','drain_dev_native_entry_namespace')][0](probe['namespace']):return False
        if not heads[('trading.native_entry_namespace','retire_dev_native_capture_namespace')][0](probe['namespace']):return False
        probe['namespace']=None
    if probe['handoff']is not None:
        if not heads[('core.original_receipt_handoff','retire_dev_spot_receipt_handoff')][0](probe['handoff']):return False
        probe['handoff']=None
    probe['session']=None
    for name in('pin','model'):
        connection=probe[name]
        if connection is None:continue
        if id(connection)not in owners._OWNERS:
            if connection.in_transaction:raise ValueError('unowned raw-probe transaction retained')
            if probe[name+'_initialized']:
                tables=('entry_model_decisions_v1',)if name=='pin'else(
                    'model_artifacts_v1','model_activation_slots_v1','model_activation_events_v1')
                counts=[]
                for table in tables:
                    cursor=connection.execute('SELECT COUNT(*) FROM '+table)
                    try:counts.append(cursor.fetchone()[0])
                    finally:cursor.close()
                if name=='pin':state['raw_probe_pin_decisions']=counts[0]
                elif any(counts):raise ValueError('raw-only probe must not publish or activate a model')
            if connection.close()is not None:raise ValueError('original raw-probe store close unconfirmed')
        elif not heads[('trading.expectancy_artifact_store','drain_dev_artifact_store')][0](connection,close=True):return False
        probe[name]=None
    post={}
    for role,(function,binding)in heads.items():
        current,current_binding=original_origin(*role,compiled=post)
        if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
            raise ValueError('original raw-probe cleanup source group changed')
    probe['closed']=True;state['raw_probe_closed']=True
    return True


@dataclass(frozen=True, slots=True, weakref_slot=True)
class TrendSimSourceClosedAudit:
    """Typed DATA. Accepted only from its original registered closed worker.

    Never serialized/reconstructed as Delivery, FirstACK or training authority.
    Weak operation/capture pointers add no second retained Host/operation graph.
    """
    canonical_bytes: bytes
    completed_operations: tuple = field(repr=False, compare=False)
    operation_references: tuple = field(repr=False, compare=False)
    public_references: tuple = field(repr=False, compare=False)
    exchange_reference: object = field(repr=False, compare=False)
    state_reference: object = field(repr=False, compare=False)

    def to_native(self):
        return json.loads(self.canonical_bytes)


class SpotSimSourceClosedAudit(TrendSimSourceClosedAudit):
    """SPOT worker evidence with no TREND receiver or training authority."""
    __slots__ = ()


def _sim_closed_source_bindings():
    from trading.native_training_qualification import _origin as native
    roles=(('trading.original_trend_worker_capture','_sim_closed_source_bindings'),
        ('trading.original_trend_worker_capture','TrendSimSourceClosedAudit.to_native'),
        ('trading.original_trend_worker_capture','_closed_audit_facts'),
        ('trading.original_trend_worker_capture','OriginalTrendSimClosedSourceRead.__init__'),
        ('trading.original_trend_worker_capture','OriginalTrendSimClosedSourceRead.__enter__'),
        ('trading.original_trend_worker_capture','OriginalTrendSimClosedSourceRead._check'),
        ('trading.original_trend_worker_capture','OriginalTrendSimClosedSourceRead.__exit__'),
        ('trading.original_trend_worker_capture','_current_original_trend_sim_closed_read'),
        ('trading.original_trend_worker_capture', 'OriginalSpotSimClosedSourceRead.__enter__'),
        ('trading.original_trend_worker_capture', 'OriginalSpotSimClosedSourceRead.__exit__'),
        ('trading.original_trend_worker_capture', '_current_original_spot_sim_closed_read'),
        ('trading.original_trend_worker_capture','_inspect_original_trend_sim_closed_observation'),
        ('trading.original_trend_worker_capture','inspect_original_trend_received_observation'),
        ('trading.original_trend_worker_capture','_handoff_specs'),
        ('trading.original_trend_worker_capture','_worker'),
        ('trading.original_trend_worker_capture','_seal_original_trend_sim_worker'),
        ('trading.original_trend_worker_capture', '_seal_original_spot_sim_worker'),
        ('trading.original_trend_worker_capture', '_collect_sim_worker_closure'),
        ('trading.original_trend_worker_capture', '_spot_closed_receipt_identity'),
        ('trading.original_trend_worker_capture','read_original_trend_sim_closed_source'),
        ('trading.original_trend_worker_capture', 'read_original_spot_sim_closed_source'),
        ('trading.original_trend_worker_capture', '_read_final_sim_worker_sources'),
        ('trading.original_trend_worker_capture','_worker_target_binding'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService._actor'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService.health'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService.completed_operation_audit'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService.receipt_references'),
        ('core.original_spot_capture_service','OriginalSpotCaptureService.public_producer_references'),
        ('core.original_receipt_store','ReceiptWriter.health'),
        ('trading.original_spot_runtime_capture','OriginalSpotRuntimeCapture._matches'),
        ('trading.original_spot_runtime_capture','OriginalSpotRuntimeCapture.health'),
        ('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.delivery_for'),
        ('trading.original_raw_training','sample_native_fit_clock'),
        ('trading.original_persistence_receipts','canonical'),
        ('trading.native_finance_journal','_record_original_trend_sim_closed_audit'),
        ('trading.native_finance_journal','_inspect_original_trend_sim_closed_roster'))
    heads={module+'.'+name:native(module,name) for module,name in roles}
    if canonical is not heads['trading.original_persistence_receipts.canonical'][0]:
        raise ValueError('original closed-source canonical alias changed')
    return heads


def _collect_sim_worker_closure(state, frame, *, bot):
    """Own-worker source/health completion AFTER existing cleanup/POST/export."""
    from weakref import ref
    from core.original_spot_capture_service import OriginalSpotCaptureService,SpotCapturedOperation
    from trading.original_spot_runtime_capture import OriginalSpotRuntimeCapture
    from trading.native_training_qualification import _origin as native
    binder,binder_manifest=native(__name__,'_sim_closed_source_bindings')
    heads=binder();canonical_fn=heads['trading.original_persistence_receipts.canonical'][0]
    worker=heads[__name__+'._worker'][0]
    if(frame is None or frame.f_code is not worker.__code__ or frame.f_globals is not worker.__globals__
                or frame.f_locals.get('state') is not state or frame.f_locals.get('primary') is not None
                or frame.f_locals.get('cleanup_control') is not None
                or state['thread'] is not threading.current_thread()
                or state['worker_closed'] is not True or state.get('failure_count',0)!=0
                or state['host'].BOT_NAME!=bot or state['host'].simulation is not True
                or state['settings'].closed_source_audit is not True
                or state['service'] is None or state['connection'] is None
                or state['registry'] is not None or state.get('read_connection') is not None
                or state['cleanup_retained'] or not state['start_verified'] or state['target_calls']!=1):
        raise ValueError('normal fully closed original SIM worker required')
    service=state['service']
    if type(service)is not OriginalSpotCaptureService or service.host is not state['host']:
        raise ValueError('actual source worker service required')
    def call(role,obj,name,*args):
        function=heads[role][0];method=getattr(obj,name)
        if getattr(method,'__self__',None)is not obj or getattr(method,'__func__',None)is not function:
            raise ValueError('original worker closed-source method changed')
        return function(obj,*args)
    prefix='core.original_spot_capture_service.OriginalSpotCaptureService.'
    call(prefix+'_actor',service,'_actor')
    health=call(prefix+'health',service,'health');writer=health['writer']
    if(service._operation is not None or service._stopping is not True
            or health['capture_failures']!=0 or health['pending_unconfirmed']!=0
            or any(type(writer[key])is not int or writer[key]<0 for key in('accepted','stored','failures','dropped','queued'))
            or writer['accepted']!=writer['stored'] or any(writer[k]!=0 for k in('failures','dropped','queued'))
            or writer['resources_closed']is not True or writer['worker_alive']is not False):
        raise ValueError('actual final original SIM worker writer/service health unready')
    audit=call(prefix+'completed_operation_audit',service,'completed_operation_audit')
    if len(audit)>64 or len(audit)!=len(state['operations']):
        raise ValueError('bounded complete source operation roster required')
    completed=[];references=[];capture_health=[];reference_count=0
    for operation,normal,present,capture in audit:
        if(type(operation)is not SpotCapturedOperation or normal is not True
                or sum(item is operation for item in state['operations'])!=1
                or operation.feature_capture is not capture or present!=(capture is not None)):
            raise ValueError('unchanged normally completed source operation required')
        if capture is not None:
            if(type(capture)is not OriginalSpotRuntimeCapture or capture._upstream_service_owner is not service
                    or capture.host is not state['host'] or capture.scope!=service.scope
                    or call('trading.original_spot_runtime_capture.OriginalSpotRuntimeCapture._matches',capture,'_matches')is not True):
                raise ValueError('original worker capture identity/actor differs')
            row=call('trading.original_spot_runtime_capture.OriginalSpotRuntimeCapture.health',capture,'health')
            if(row['failures']!=0 or row.get('upstream_failures',0)!=0 or type(row['started'])is not int
                    or row['started']<=0 or row['started']!=row['finished']):
                raise ValueError('actual final worker entry capture health unready')
            capture_health.append(canonical_fn(row))
        else:capture_health.append(None)
        groups=call(prefix+'receipt_references',service,'receipt_references',operation)
        group=tuple((key,tuple(values))for key,values in groups.items())
        reference_count+=sum(len(values)for _,values in group)
        if reference_count>4096:raise ValueError('bounded closed source reference capacity reached')
        for _,values in group:
            for reference in values:
                delivery=call('trading.native_finance_receipt_producer.NativeFinanceReceiptBackend.delivery_for',
                    service.backend,'delivery_for',reference.record_id)
                if reference.observation is None or reference.delivery is None or delivery is not reference.delivery:
                    raise ValueError('closed source requires its genuine retained original delivery')
        completed.append((ref(operation),normal,present,None if capture is None else ref(capture)))
        references.append(group)
    public_refs=call(prefix+'public_producer_references',service,'public_producer_references')
    if len(public_refs)>512 or reference_count+len(public_refs)>4096:
        raise ValueError('bounded original public source reference capacity reached')
    for reference in public_refs:
        actual=call('trading.native_finance_receipt_producer.NativeFinanceReceiptBackend.delivery_for',
            service.backend,'delivery_for',reference.record_id)
        if reference.observation is None or reference.delivery is None or actual is not reference.delivery:
            raise ValueError('genuine closed public producer delivery required')
    clock=heads['trading.original_raw_training.sample_native_fit_clock'][0]()
    if clock['interval']is None:raise ValueError('actual closure availability clock unknown')
    for role,(function,manifest)in heads.items():
        # Resolve using the function's defining module and qualname, including methods.
        actual,_=native(function.__module__,function.__qualname__)
        if actual is not function or not manifest.matches(actual):raise ValueError('closed worker source POST changed')
    current,_=native(__name__,'_sim_closed_source_bindings')
    if current is not binder or not binder_manifest.matches(current):raise ValueError('closed worker binder changed')
    facts=dict(kind=f'original_{bot.lower()}_SIM_source_closed_audit_v1',schema_version=1,role=state['role'],
        scope=service.scope,writer=writer,service_capture_failures=health['capture_failures'],
        operation_count=len(completed),entry_capture_health=[None if row is None else json.loads(row)for row in capture_health],
        closure_clock=clock,source_POST_verified=True,
        source_bindings=[dict(role=role,sha256=manifest.sha256)for role,(_,manifest)in heads.items()],
        durable_cross_process_qualified=False,training_qualified=False,serving_authorized=False)
    raw=canonical_fn(facts)
    if len(raw)>262144:raise ValueError('bounded closed source audit bytes exceeded')
    if state.get('SIM_source_closed_audit')is not None:raise ValueError('source closure is single assignment')
    state['SIM_source_closed_capture_health']=tuple(capture_health)
    state['SIM_source_closed_service_health']=canonical_fn(health)
    current_canonical,_=native('trading.original_persistence_receipts','canonical')
    if(canonical is not canonical_fn or current_canonical is not canonical_fn
            or not heads['trading.original_persistence_receipts.canonical'][1].matches(current_canonical)):
        raise ValueError('original closed-source canonical alias changed')
    values=(raw,tuple(completed),tuple(references),tuple(public_refs),ref(service._exchange),ref(service._state))
    return heads, values


def _spot_closed_receipt_identity(path, audit):
    from trading.expectancy_artifact_store import _plain_path_chain

    try:
        return _plain_path_chain(path, directory=False)
    except FileNotFoundError:
        # Receipt storage is lazy. No file is expected for a worker that made no writes.
        if audit.public_references or any(refs for group in audit.operation_references for _, refs in group):
            raise
        parent, _, chain = _plain_path_chain(path.parent, directory=True)
        return parent / path.name, None, chain


def _seal_original_spot_sim_worker(state):
    from hashlib import sha256
    from weakref import ref
    from trading.native_finance_journal import _CAPS

    settings = state['settings']
    if (type(settings) is not DevSpotWorkerCaptureSettings
            or not any(item is state for item in settings.worker_states)):
        raise ValueError('retained original SPOT worker required')
    start = state['start_bindings'][__name__ + '._collect_sim_worker_closure']
    collect = _collect_sim_worker_closure
    if collect is not start[0] or _origin(__name__, '_collect_sim_worker_closure') != start:
        raise ValueError('original SPOT closed-source collector changed')
    heads, values = collect(state, inspect.currentframe().f_back, bot='SPOT')
    if collect is not _collect_sim_worker_closure or _origin(__name__, '_collect_sim_worker_closure') != start:
        raise ValueError('original SPOT closed-source collector POST changed')
    audit = SpotSimSourceClosedAudit(*values)
    names = ('canonical_bytes', 'completed_operations', 'operation_references',
             'public_references', 'exchange_reference', 'state_reference')
    if (type(audit) is not SpotSimSourceClosedAudit
            or any(getattr(audit, name) is not value for name, value in zip(names, values, strict=True))):
        raise ValueError('original SPOT source audit constructor changed operands')
    context = _CAPS.get(settings.journal_capability)
    anchored = None if context is None else context.get('original_spot_sim_closure')
    thread = state['thread']
    if (anchored is None or anchored[0]() is not state['host'] or anchored[1]() is not settings
            or not any(original() is thread for original in anchored[2])
            or context['generation']['generation_id'] != state['prepared']['registration']['generation_id']):
        raise ValueError('original SPOT SIM closure roster absent')
    receipt_identity = heads[__name__ + '._spot_closed_receipt_identity'][0]
    receipt = receipt_identity(state['receipt_path'], audit)
    with settings.export_lock:
        sealed = anchored[3]
        if id(thread) in sealed:
            raise ValueError('original SPOT worker closure already anchored')
        sealed[id(thread)] = (ref(audit), ref(state['service']), sha256(audit.canonical_bytes).hexdigest(), receipt)
        state['SIM_source_closed_audit'] = audit


def _seal_original_trend_sim_worker(state):
    start = state['start_bindings'][__name__ + '._collect_sim_worker_closure']
    collect = _collect_sim_worker_closure
    if collect is not start[0] or _origin(__name__, '_collect_sim_worker_closure') != start:
        raise ValueError('original TREND closed-source collector changed')
    heads, values = collect(state, inspect.currentframe().f_back, bot='TREND')
    if collect is not _collect_sim_worker_closure or _origin(__name__, '_collect_sim_worker_closure') != start:
        raise ValueError('original TREND closed-source collector POST changed')
    raw = values[0]
    audit=TrendSimSourceClosedAudit(*values)
    names=('canonical_bytes','completed_operations','operation_references','public_references','exchange_reference','state_reference')
    if type(audit)is not TrendSimSourceClosedAudit or any(getattr(audit,key)is not value for key,value in zip(names,values,strict=True)):
        raise ValueError('original source audit constructor changed operands')
    record=heads['trading.native_finance_journal._record_original_trend_sim_closed_audit'][0]
    record(state['settings'].journal_capability,state=state,audit=audit,raw=raw)
    state['SIM_source_closed_audit']=audit


def read_original_trend_sim_closed_source(host,*,connection,journal_capability,as_of_ms):
    """Fresh Main receiver handshake; no historical JSON or foreign SQL adoption.

    This returns genuine retained source objects for a subsequent closed Reader
    integration. The DATA result alone does not qualify cash, raw or a fitter.
    """
    from trading.native_training_qualification import _origin as native
    if(threading.current_thread()is not threading.main_thread() or host.BOT_NAME!='TREND'
            or host.simulation is not True or type(as_of_ms)is not int or not 0<as_of_ms<2**63):
        raise ValueError('actual Main TREND SIM closed-source receiver required')
    settings=getattr(host,'_dev_trend_worker_capture',None)
    if(type(settings)is not DevTrendWorkerCaptureSettings or settings.pid!=os.getpid()
            or settings.host is not host or settings.issuer_thread!=threading.get_ident()
            or settings.closed_source_audit is not True
            or len(settings.native_run)!=1):raise ValueError('one original opted-in registered SIM run required')
    roster=settings.native_run[0]
    binder,binder_manifest=native(__name__,'_sim_closed_source_bindings');heads=binder()
    inspect_roster=heads['trading.native_finance_journal._inspect_original_trend_sim_closed_roster'][0]
    generation=inspect_roster(settings.journal_capability,host=host,roster=roster,
        connection=connection,recipient_capability=journal_capability)
    read = heads[__name__ + '._read_final_sim_worker_sources'][0]
    return read(host, states=roster.states, generation=generation, bot='TREND',
                audit_type=TrendSimSourceClosedAudit, as_of_ms=as_of_ms,
                binder=binder, binder_manifest=binder_manifest, heads=heads)


def read_original_spot_sim_closed_source(host, *, connection, journal_capability, as_of_ms):
    """Read retained same-process SPOT worker DATA through a fresh Main handle."""
    from hashlib import sha256
    from trading.native_finance_journal import _CAPS, _cap, inspect_native_finance_journal
    from trading.native_training_qualification import _origin as native

    if (threading.current_thread() is not threading.main_thread() or host.BOT_NAME != 'SPOT'
            or host.simulation is not True or type(as_of_ms) is not int or not 0 < as_of_ms < 2**63):
        raise ValueError('actual Main SPOT SIM closed-source receiver required')
    settings = getattr(host, '_dev_spot_worker_capture', None)
    if (type(settings) is not DevSpotWorkerCaptureSettings or settings.host is not host
            or (settings.pid, settings.issuer_thread) != (os.getpid(), threading.get_ident())
            or settings.closed_source_audit is not True or settings.native_run
            or connection is settings.connection or journal_capability is settings.journal_capability):
        raise ValueError('fresh Main and original SPOT SIM settings required')
    original = _CAPS.get(settings.journal_capability)
    anchored = None if original is None else original.get('original_spot_sim_closure')
    if anchored is None or anchored[0]() is not host or anchored[1]() is not settings:
        raise ValueError('original SPOT SIM closure roster absent')
    recipient = _cap(journal_capability, connection)
    if any(recipient[key] != original[key] for key in ('generation', 'main_identity', 'registry_identity')):
        raise ValueError('fresh same physical SPOT SIM native generation required')
    cursor = connection.execute('PRAGMA query_only')
    try:
        if cursor.fetchone() != (1,):
            raise ValueError('original SPOT SIM Main must be query-only')
    finally:
        cursor.close()
    generation = inspect_native_finance_journal(journal_capability, connection=connection).to_native()['generation_id']
    if generation != original['generation']['generation_id']:
        raise ValueError('original SPOT SIM read generation changed')
    states = tuple(settings.worker_states)
    if (tuple(state['role'] for state in states) != ('monitor', 'scan')
            or len(anchored[2]) != len(states)
            or any(state['settings'] is not settings or state['thread'] is not thread()
                   or state['thread'].is_alive() for state, thread in zip(states, anchored[2], strict=True))):
        raise ValueError('actual joined SPOT SIM worker roster required')
    with settings.export_lock:
        sealed = anchored[3].copy()
    if len(sealed) != len(states):
        raise ValueError('complete original SPOT SIM audit anchors required')
    binder, binder_manifest = native(__name__, '_sim_closed_source_bindings')
    heads = binder()
    receipt_identity = heads[__name__ + '._spot_closed_receipt_identity'][0]
    expected = []
    for state in states:
        audit = state.get('SIM_source_closed_audit')
        service = state['service']
        anchor = sealed.get(id(state['thread']))
        if (type(audit) is not SpotSimSourceClosedAudit or anchor is None or anchor[0]() is not audit
                or anchor[1]() is not service
                or sha256(audit.canonical_bytes).hexdigest() != anchor[2]
                or receipt_identity(state['receipt_path'], audit) != anchor[3]):
            raise ValueError('original SPOT SIM worker audit anchor differs')
        expected.append((service, audit))
    read = heads[__name__ + '._read_final_sim_worker_sources'][0]
    sources = read(host, states=states, generation=generation, bot='SPOT',
                   audit_type=SpotSimSourceClosedAudit, as_of_ms=as_of_ms,
                   binder=binder, binder_manifest=binder_manifest, heads=heads)
    current_states = tuple(settings.worker_states)
    if (len(current_states) != len(states)
            or any(actual is not state for actual, state in zip(current_states, states, strict=True))
            or len(sources) != len(expected)):
        raise ValueError('original SPOT SIM source roster changed during read')
    for state, (service, audit), (original_service, original_audit) in zip(states, sources, expected, strict=True):
        if (service is not original_service or audit is not original_audit
                or state['service'] is not service or state.get('SIM_source_closed_audit') is not audit
                or receipt_identity(state['receipt_path'], audit) != sealed[id(state['thread'])][3]):
            raise ValueError('original SPOT SIM source changed during read')
    return sources


def _read_final_sim_worker_sources(host, *, states, generation, bot, audit_type,
                                   as_of_ms, binder, binder_manifest, heads):
    from trading.native_training_qualification import _origin as native

    canonical_fn = heads['trading.original_persistence_receipts.canonical'][0]
    clock=heads['trading.original_raw_training.sample_native_fit_clock'][0]()
    if clock['interval']is None or as_of_ms>clock['interval'][0]:
        raise ValueError('original Main receiver cutoff is unknown or future')
    result=[]
    for state in states:
        audit=state.get('SIM_source_closed_audit');service=state['service']
        if(state['thread'].is_alive() or state.get('worker_closed')is not True
                or state.get('failure_count',0)!=0 or state['cleanup_retained']
                or state['host']is not host
                or state['prepared']['registration']['generation_id']!=generation
                or type(audit)is not audit_type or service is None):
            raise ValueError('actual final joined original SIM source unready')
        facts=heads[__name__+'.TrendSimSourceClosedAudit.to_native'][0](audit)
        expected_bindings=[dict(role=role,sha256=manifest.sha256)for role,(_,manifest)in heads.items()]
        if (facts['role'] != state['role']
                or canonical_fn(facts['source_bindings']) != canonical_fn(expected_bindings)):
            raise ValueError('original worker closure source profile changed')
        if facts['closure_clock']['interval'][1]>as_of_ms:
            raise ValueError('closed source audit was unavailable at requested cutoff')
        # Never call a foreign service._actor or capture._matches. These current
        # immutable ownership links and genuine health counters are rechecked
        # after thread join against the own-worker source-sampled audit.
        if(service.host is not host or canonical_fn(service.scope)!=canonical_fn(facts['scope'])
                or facts['scope']['bot']!=bot or facts['scope']['mode']!='SIM'
                or facts['scope']['market_type']!='spot'
                or service._exchange is not audit.exchange_reference() or service._exchange is not host.ex
                or service._state is not audit.state_reference() or service._state is not host.state
                or service._pid!=os.getpid() or service._thread!=state['thread'].ident
                or service._operation is not None or service._stopping is not True
                or service._failures!=facts['service_capture_failures']):
            raise ValueError('closed source service changed after audit')
        writer_head=heads['core.original_receipt_store.ReceiptWriter.health'][0]
        if getattr(service.writer.health,'__func__',None)is not writer_head:
            raise ValueError('original writer health accessor changed')
        if canonical_fn(writer_head(service.writer))!=canonical_fn(facts['writer']):
            raise ValueError('late original writer health changed')
        if len(audit.completed_operations)!=len(state['operations']):raise ValueError('source operation roster changed')
        for index,(operation_ref,normal,present,capture_ref)in enumerate(audit.completed_operations):
            operation=operation_ref();capture=None if capture_ref is None else capture_ref()
            if(operation is None or not any(item is operation for item in state['operations'])
                    or (present and capture is None)or operation.feature_capture is not capture):
                raise ValueError('original completed operation capture identity changed')
            if capture is not None:
                if(capture.host is not host or capture._upstream_service_owner is not service
                        or canonical_fn(capture.scope)!=canonical_fn(facts['scope'])
                        or capture.exchange is not audit.exchange_reference()
                        or capture.state is not audit.state_reference()
                        or capture.pid!=os.getpid() or capture.thread!=state['thread'].ident):
                    raise ValueError('closed capture source owner changed')
                health_head=heads['trading.original_spot_runtime_capture.OriginalSpotRuntimeCapture.health'][0]
                if(getattr(capture.health,'__func__',None)is not health_head
                        or canonical_fn(health_head(capture))!=state['SIM_source_closed_capture_health'][index]):
                    raise ValueError('late original entry capture health changed')
        result.append((service,audit))
    for function,manifest in heads.values():
        actual,_=native(function.__module__,function.__qualname__)
        if actual is not function or not manifest.matches(actual):raise ValueError('Main closed-source POST changed')
    current,_=native(__name__,'_sim_closed_source_bindings')
    if current is not binder or not binder_manifest.matches(current):raise ValueError('Main receiver binder changed')
    if canonical is not canonical_fn:raise ValueError('original closed-source canonical alias changed')
    return tuple(result)


def _closed_audit_facts(audit):
    from trading.native_training_qualification import _origin
    function,binding=_origin(__name__,'TrendSimSourceClosedAudit.to_native')
    if type(audit)is not TrendSimSourceClosedAudit or getattr(type(audit),'to_native')is not function:
        raise ValueError('original closed source audit accessor changed')
    result=function(audit)
    actual,_=_origin(__name__,'TrendSimSourceClosedAudit.to_native')
    if actual is not function or not binding.matches(actual):raise ValueError('closed audit DATA accessor POST changed')
    return result


_SIM_CLOSED_READ=ContextVar('original_TREND_SIM_closed_source_read',default=None)
_SPOT_SIM_CLOSED_READ=ContextVar('original_SPOT_SIM_closed_source_read', default=None)


class OriginalTrendSimClosedSourceRead:
    """One bounded Main read scope, not a new authority/token registry.

    Supply the original host plus a fresh original Main read-generation cap.
    __enter__ accepts only the actual already-joined same-process roster.
    JSON audits and old-process tokens cannot construct that registered roster.
    """
    def __init__(self,host,*,connection,journal_capability,as_of_ms):
        self.host=host;self.connection=connection;self.journal_capability=journal_capability
        self.as_of_ms=as_of_ms;self.sources=();self.token=None;self.active=False

    def __enter__(self):
        if (_SIM_CLOSED_READ.get() is not None or _SPOT_SIM_CLOSED_READ.get() is not None
                or self.active or self.token is not None):
            raise ValueError('one genuine original SIM closed-source read scope required')
        from trading.native_training_qualification import _origin as native
        binder,binder_manifest=native(__name__,'_sim_closed_source_bindings')
        self.bindings=binder()
        read=self.bindings[__name__+'.read_original_trend_sim_closed_source'][0]
        self.sources=read(self.host,connection=self.connection,journal_capability=self.journal_capability,
            as_of_ms=self.as_of_ms)
        for name in('__init__','__enter__','_check','__exit__'):
            function,manifest=native(__name__,'OriginalTrendSimClosedSourceRead.'+name)
            if getattr(type(self),name)is not function:raise ValueError('original closed-source scope method changed')
        actual,_=native(__name__,'_sim_closed_source_bindings')
        if actual is not binder or not binder_manifest.matches(actual):raise ValueError('original receiver binder changed')
        self.active=True;self.token=_SIM_CLOSED_READ.set(self)
        return self

    def _check(self,*,refresh=False):
        if(type(self)is not OriginalTrendSimClosedSourceRead or not self.active or self.token is None
                or _SIM_CLOSED_READ.get()is not self or threading.current_thread()is not threading.main_thread()):
            raise ValueError('actual original Main closed-source read scope required')
        settings=getattr(self.host,'_dev_trend_worker_capture',None)
        if(type(settings)is not DevTrendWorkerCaptureSettings or len(settings.native_run)!=1
                or settings.host is not self.host or settings.pid!=os.getpid()
                or settings.issuer_thread!=threading.get_ident()):
            raise ValueError('original Main receiver settings changed')
        roster=settings.native_run[0]
        if not 2<=len(roster.states)<=6 or len(self.sources)!=len(roster.states):
            raise ValueError('bounded complete original source roster required')
        for service,audit in self.sources:
            actual=[state for state in roster.states if state['service']is service
                and state.get('SIM_source_closed_audit')is audit]
            if(len(actual)!=1 or actual[0]['thread'].is_alive()or not actual[0].get('worker_closed')
                    or actual[0].get('failure_count',0)!=0):raise ValueError('closed source scope changed')
        if refresh:
            from trading.native_training_qualification import _origin as native
            for function,manifest in self.bindings.values():
                actual,_=native(function.__module__,function.__qualname__)
                if actual is not function or not manifest.matches(actual):raise ValueError('closed-source read source changed')
            read=self.bindings[__name__+'.read_original_trend_sim_closed_source'][0]
            current=read(self.host,connection=self.connection,journal_capability=self.journal_capability,
                as_of_ms=self.as_of_ms)
            if len(current)!=len(self.sources)or any(s is not t or a is not b for(s,a),(t,b)in zip(current,self.sources,strict=True)):
                raise ValueError('original receiver handshake changed during read')
        return roster

    def __exit__(self,error_type,error,traceback):
        try:
            try:
                check=self.bindings[__name__+'.OriginalTrendSimClosedSourceRead._check'][0]
                if getattr(type(self),'_check')is not check:raise ValueError('original receiver check alias changed')
                check(self,refresh=True)
            finally:
                if _SIM_CLOSED_READ.get()is not self:raise ValueError('original receiver context changed')
                _SIM_CLOSED_READ.reset(self.token);self.token=None;self.active=False
        except BaseException as cleanup:
            if error is None:raise
            try:BaseException.add_note(error,'Original closed-source read cleanup: '+type(cleanup).__name__)
            except BaseException:pass
        return False  # Incoming OriginalControl/KeyboardInterrupt/SystemExit unchanged.


def _current_original_trend_sim_closed_read(*,refresh=False):
    current=_SIM_CLOSED_READ.get()
    if current is None:return None
    from trading.native_training_qualification import _origin
    check,manifest=_origin(__name__,'OriginalTrendSimClosedSourceRead._check')
    if type(current)is not OriginalTrendSimClosedSourceRead or getattr(type(current),'_check')is not check:
        raise ValueError('original Main source-read accessor changed')
    check(current,refresh=refresh)
    actual,_=_origin(__name__,'OriginalTrendSimClosedSourceRead._check')
    if actual is not check or not manifest.matches(actual):raise ValueError('source-read accessor POST changed')
    return current


class OriginalSpotSimClosedSourceRead:
    """Bound same-process SPOT read scope for genuine original receipts."""

    def __init__(self, host, *, connection, journal_capability, as_of_ms):
        self.host = host
        self.connection = connection
        self.journal_capability = journal_capability
        self.as_of_ms = as_of_ms
        self.sources = ()
        self._token = None

    def __enter__(self):
        from trading.native_training_qualification import _origin as native

        if (type(self) is not OriginalSpotSimClosedSourceRead or self._token is not None
                or _SPOT_SIM_CLOSED_READ.get() is not None or _SIM_CLOSED_READ.get() is not None):
            raise ValueError('one original SPOT SIM closed-source read scope required')
        binder, manifest = native(__name__, '_sim_closed_source_bindings')
        heads = binder()
        for name in ('__enter__', '__exit__'):
            if getattr(type(self), name) is not heads[__name__ + '.OriginalSpotSimClosedSourceRead.' + name][0]:
                raise ValueError('original SPOT SIM context method changed')
        read = heads[__name__ + '.read_original_spot_sim_closed_source'][0]
        self.sources = read(self.host, connection=self.connection,
                            journal_capability=self.journal_capability, as_of_ms=self.as_of_ms)
        actual, _ = native(__name__, '_sim_closed_source_bindings')
        if actual is not binder or not manifest.matches(actual):
            raise ValueError('original SPOT SIM receiver binder changed')
        self._token = _SPOT_SIM_CLOSED_READ.set(
            (self, self.host, self.connection, self.journal_capability, self.as_of_ms, self.sources))
        return self

    def __exit__(self, error_type, error, traceback):
        from trading.native_training_qualification import _origin as native

        try:
            try:
                current, binding = native(__name__, '_current_original_spot_sim_closed_read')
                if current(refresh=True) is not self or not binding.matches(current):
                    raise ValueError('original SPOT SIM receiver changed')
            finally:
                _SPOT_SIM_CLOSED_READ.reset(self._token)
                self._token = None
        except BaseException as cleanup:
            if error is None:
                raise
            try:
                BaseException.add_note(error, 'Original SPOT closed-source read cleanup: ' + type(cleanup).__name__)
            except BaseException:
                pass
        return False


def _current_original_spot_sim_closed_read(*, refresh=False):
    scope = _SPOT_SIM_CLOSED_READ.get()
    if scope is None:
        return None
    receiver, host, connection, capability, as_of_ms, sources = scope
    if (type(receiver) is not OriginalSpotSimClosedSourceRead or receiver._token is None
            or _SIM_CLOSED_READ.get() is not None or threading.current_thread() is not threading.main_thread()
            or receiver.host is not host or receiver.connection is not connection
            or receiver.journal_capability is not capability or receiver.as_of_ms != as_of_ms
            or receiver.sources is not sources):
        raise ValueError('actual active original SPOT SIM Main read required')
    if refresh:
        from trading.native_training_qualification import _origin as native

        read, binding = native(__name__, 'read_original_spot_sim_closed_source')
        current = read(host, connection=connection, journal_capability=capability, as_of_ms=as_of_ms)
        actual, _ = native(__name__, 'read_original_spot_sim_closed_source')
        if (actual is not read or not binding.matches(actual) or _SPOT_SIM_CLOSED_READ.get() is not scope
                or receiver.sources is not sources or len(current) != len(sources)
                or any(s is not t or a is not b for (s, a), (t, b) in zip(current, sources, strict=True))):
            raise ValueError('original SPOT SIM source changed during read')
    return receiver


def _inspect_original_trend_sim_closed_observation(module_name,observation,row):
    """Only the actual native inspector and an exact retained source reference."""
    from trading.native_training_qualification import _origin as native
    from trading import original_spot_runtime_capture as runtime
    binder,binder_manifest=native(__name__,'_sim_closed_source_bindings')
    heads=binder()
    spot = _SPOT_SIM_CLOSED_READ.get() is not None
    accessor = '_current_original_spot_sim_closed_read' if spot else '_current_original_trend_sim_closed_read'
    current = heads[__name__ + '.' + accessor][0]()
    if current is None:raise ValueError('no genuine Main SIM closed-source read scope')
    if spot and module_name == 'trading.native_owner_write_journal':
        raise ValueError('SPOT SIM closed-source owner observations are unsupported')
    specs=(*heads[__name__+'._handoff_specs'][0](),(runtime,runtime.OriginalSpotObservation,runtime._OBSERVATIONS,
        'inspect_original_spot_observation',3))
    spec=next((value for value in specs if value[0].__name__==module_name and type(observation)is value[1]),None)
    if spec is None:raise ValueError('closed SIM source observation domain required')
    module,_,registry,inspector,base_len=spec
    inspect_fn,inspect_manifest=native(module_name,inspector)
    dispatch,dispatch_manifest=native(__name__,'inspect_original_trend_received_observation')
    frame=inspect.currentframe().f_back
    try:
        caller=frame.f_back if frame is not None else None
        if(frame is None or frame.f_code is not dispatch.__code__ or frame.f_globals is not dispatch.__globals__
                or caller is None or caller.f_code is not inspect_fn.__code__ or caller.f_globals is not inspect_fn.__globals__
                or caller.f_locals.get('handle'if module is runtime else'observation')is not observation
                or registry.get(observation)is not row or type(row)is not tuple or len(row)!=base_len
                or row[0]!=os.getpid()):raise ValueError('actual original inspector and identical source registry row required')
    finally:del frame,caller
    matches=[]
    for service,audit in current.sources:
        references=(*audit.public_references,*(reference for group in audit.operation_references
            for _,values in group for reference in values))
        refs=[ref for ref in references if ref.observation is observation]
        if refs:
            if(any(ref.delivery is None or service.backend.delivery_for(ref.record_id)is not ref.delivery for ref in refs)
                    or service._thread!=row[1]):raise ValueError('genuine source original delivery/thread changed')
            if any(dict(ref.context.scope)!=service.scope for ref in refs):
                raise ValueError('same immutable original SIM receipt context scope required')
            matches.append((service,audit,tuple(refs)))
    if len(matches)!=1:raise ValueError('observation has no unique actual closed source owner')
    service,audit,matched_refs=matches[0]
    facts=json.loads(row[2]);scope=facts.get('native_scope',facts.get('scope'))
    # Original SIM SQL without an owner checkpoint does not know venue,
    # market type or account. Keep these genuine Finance None fields unknown;
    # every retained receipt Context above still binds the complete source scope.
    native_finance=(module_name=='trading.native_finance_journal'
        and facts.get('kind')=='native_finance_commit_observation_v1')
    if type(scope)is not dict or any(key not in scope or(scope[key]!=value and not(
            native_finance and key in('venue','market_type','account_scope')and scope[key]is None))
            for key,value in service.scope.items()):
        raise ValueError('same immutable original SIM source scope required')
    entry_id=facts.get('entry_id',scope.get('entry_id'))
    if any(ref.context.generation is not None and ref.context.generation!=entry_id for ref in matched_refs):
        raise ValueError('same immutable original SIM receipt generation required')
    actual,_=native(module_name,inspector);actual_dispatch,_=native(__name__,'inspect_original_trend_received_observation')
    if(actual is not inspect_fn or not inspect_manifest.matches(actual)
            or actual_dispatch is not dispatch or not dispatch_manifest.matches(actual_dispatch)):
        raise ValueError('original SIM receipt inspector POST changed')
    for function,manifest in heads.values():
        actual,_=native(function.__module__,function.__qualname__)
        if actual is not function or not manifest.matches(actual):raise ValueError('closed receipt helper POST changed')
    actual_binder,_=native(__name__,'_sim_closed_source_bindings')
    if actual_binder is not binder or not binder_manifest.matches(actual_binder):raise ValueError('closed receipt binder changed')
    if spot and heads[__name__ + '.' + accessor][0]() is not current:
        raise ValueError('original SPOT SIM receipt context changed')
    return row[2]


# Explicit Main registrations, weak settings OBJECT identity, never DTO equality.
_SCAN_MODEL_PLANS={}


def _scan_model_plan(settings):
    plan=_SCAN_MODEL_PLANS.get(id(settings))
    if plan is not None and plan['settings']() is not settings:
        raise ValueError('original Scan model settings identity changed')
    return plan


def _scan_model_bindings():
    from trading.native_training_qualification import _origin as native
    names=('_scan_model_plan','_scan_model_bindings','authorize_dev_trend_scan_model_recipient',
        'revoke_dev_trend_scan_model_recipient','_bind_original_trend_scan_model_recipient',
        '_scan_model_registration','_current_original_trend_scan_model_recipient',
        '_inspect_original_trend_scan_model_qualification','_worker_scan_model_recipient',
        '_retire_original_trend_scan_model_resources','_retire_owner_read_handles','_failure',
        '_issuer','_handoff_roster','_worker_target_binding','_open_worker','_worker',
        'start_original_trend_capture_workers')
    roles=tuple((__name__,name) for name in names)+(
        ('trading.native_training_qualification','inspect_native_training_qualification'),
        ('trading.native_model_consumer','create_native_consumer_profile'),
        ('trading.native_model_consumer','inspect_native_consumer_profile'),
        ('trading.native_model_consumer','qualify_original_futrend_artifact'),
        ('trading.native_model_consumer','qualify_native_model_use'),
        ('trading.expectancy_artifact_store','authorize_dev_artifact_store'),
        ('trading.expectancy_artifact_store','read_active_model_snapshot'),
        ('trading.expectancy_artifact_store','_authorize'),
        ('trading.expectancy_artifact_store','_database'),
        ('trading.expectancy_artifact_store','drain_dev_artifact_store'),
        ('trading.expectancy_artifact_store','_new_owner'),
        ('trading.entry_model_pin_store','authorize_dev_entry_pins'),
        ('trading.entry_model_pin_store','_authority'),
        ('trading.entry_model_pin','authorize_dev_entry_model_session'),
        ('trading.entry_model_pin','evaluate_original_spot_sim_shadow_entry'),
        ('trading.entry_model_pin','current_entry_model_context'),
        ('core.original_receipt_handoff','authorize_dev_receipt_handoff'),
        ('core.original_receipt_handoff','retire_dev_spot_receipt_handoff'),
        ('trading.native_entry_namespace','authorize_dev_native_capture_namespace'),
        ('trading.native_entry_namespace','drain_dev_native_entry_namespace'),
        ('trading.native_entry_namespace','retire_dev_native_capture_namespace'),
        ('trading.expectancy_contract_codec','decode_bound_expectancy_artifact'),
        ('trading.original_persistence_receipts','canonical'),
        ('trading.original_persistence_receipts','digest'),
        ('sqlite_safety','open_sqlite_rw'),('sqlite_safety','harden_sqlite_connection'),
        ('sqlite_safety','require_sqlite_rw_policy'))
    compiled={};heads={role:native(*role,compiled=compiled) for role in roles}
    if(any(fn.__globals__.get(role[1]) is not fn for role,(fn,_) in heads.items())
            or canonical is not heads[('trading.original_persistence_receipts','canonical')][0]
            or digest is not heads[('trading.original_persistence_receipts','digest')][0]):
        raise ValueError('original Scan model protocol alias changed')
    return heads


def authorize_dev_trend_scan_model_recipient(settings):
    """Main registers ONE original Scan to consume, never to activate a model."""
    from weakref import ref
    from trading.entry_model_pin import DevEntryModelSession,_SEAL as session_seal
    from trading.native_training_qualification import _origin as native
    if(type(settings) is not DevTrendWorkerCaptureSettings
            or threading.current_thread() is not threading.main_thread()
            or settings.host.simulation is not True or settings.raw_probe
            or settings.native_run or _scan_model_plan(settings) is not None
            or len(_SCAN_MODEL_PLANS)>=128):
        raise ValueError('fresh original Main TREND SIM model recipient settings required')
    from trading.native_training_qualification import _origin as native
    binder,_=native(__name__,'_scan_model_bindings')
    heads=binder();host=settings.host
    heads[(__name__,'_issuer')][0](settings,host)
    session=getattr(host,'_entry_model_pin_session',None)
    if(type(session) is not DevEntryModelSession or session._seal is not session_seal
            or session.source!='active' or session.native_training_qualification is None
            or session.native_consumer_profile is None or session.native_feature_namespace is None):
        raise ValueError('actual original qualified Main model session required')
    scope=session.scope
    if(scope['bot']!='TREND' or scope['execution_mode']!='SIM' or scope['market_type']!='spot'
            or scope['allowed_directions']!=['LONG']):
        raise ValueError('closed original TREND SIM model recipient scope required')
    call=lambda role,*args,**kw:heads[role][0](*args,**kw)
    call(('trading.native_model_consumer','inspect_native_consumer_profile'),session.native_consumer_profile)
    if session.native_consumer_profile.sha256!=scope['consumer_policy_ref']['value']:
        raise ValueError('Main original consumer profile differs from model session')
    call(('trading.expectancy_artifact_store','_authorize'),session.model_connection,session.model_authority,'read')
    pin_native=call(('trading.entry_model_pin_store','_authority'),session.pin_authority,'read')
    call(('trading.expectancy_artifact_store','_authorize'),session.pin_connection,pin_native,'read')
    if session.pin_authority.scope_sha256!=session.scope_sha256:
        raise ValueError('Main original pin scope differs')
    result=call(('trading.expectancy_artifact_store','read_active_model_snapshot'),session.model_connection,
        scope_sha256=session.scope_sha256,dev_authority=session.model_authority,
        deadline=time.monotonic()+session.deadline_seconds)
    if result.state!='snapshot':raise ValueError('Main original active model snapshot unavailable')
    artifact=call(('trading.expectancy_contract_codec','decode_bound_expectancy_artifact'),
        canonical(result.to_native()['data']['artifact']))
    a=artifact.to_native()
    expected=call(('trading.native_model_consumer','qualify_original_futrend_artifact'),artifact,
        training_qualification=session.native_training_qualification,consumer_profile=session.native_consumer_profile)
    if expected.canonical_bytes!=artifact.canonical_bytes or a['scope']!=scope or a['scope_sha256']!=session.scope_sha256:
        raise ValueError('Main original model artifact or scope differs')
    subjects=dict(report_sha256=a['training_contract']['training_report_sha256'],
        dataset_sha256=a['training_contract']['dataset_sha256'],numeric_payload_sha256=a['payload_sha256'])
    facts=call(('trading.native_training_qualification','inspect_native_training_qualification'),
        session.native_training_qualification,**subjects).to_native()
    if facts['domain'] not in('original_spot_sim_same_actor_v1','original_spot_sim_closed_worker_v1'):
        raise ValueError('original TREND SIM qualification domain required')
    consumer_domain='TREND_SIM_CLOSED_WORKER' if facts['domain']=='original_spot_sim_closed_worker_v1' else 'TREND_SIM'
    for role,(fn,binding) in heads.items():
        current,_=native(*role,compiled={})
        if current is not fn or not binding.matches(current):
            raise ValueError('Main original model recipient sources changed')
    identity=lambda conn:call(('trading.expectancy_artifact_store','_database'),conn)
    model_path,model_id=identity(session.model_connection);pin_path,pin_id=identity(session.pin_connection)
    key=id(settings)
    def retired(weak):
        current=_SCAN_MODEL_PLANS.get(key)
        if current is not None and current['settings'] is weak:_SCAN_MODEL_PLANS.pop(key,None)
    _SCAN_MODEL_PLANS[key]=dict(settings=ref(settings,retired),host=ref(host),
        pid=os.getpid(),issuer_thread=threading.get_ident(),roster=None,thread=None,
        closed=False,revoked=False,qualification=session.native_training_qualification,
        subjects=subjects,artifact_sha256=a['artifact_sha256'],scope_bytes=canonical(scope),
        scope_sha256=session.scope_sha256,consumer_sha256=session.native_consumer_profile.sha256,
        consumer_domain=consumer_domain,model_path=model_path,model_identity=model_id,
        pin_path=pin_path,pin_identity=pin_id,bindings=heads,deadline_seconds=session.deadline_seconds,
        authorization_reference=session.model_authority.authorization_reference)
    return True  # A DATA return cannot register a copied/reconstructed settings object.


def revoke_dev_trend_scan_model_recipient(settings):
    plan=_scan_model_plan(settings)
    if(plan is None or plan['pid']!=os.getpid() or plan['issuer_thread']!=threading.get_ident()
            or threading.current_thread() is not threading.main_thread()):
        raise ValueError('actual Main Scan-model issuer required')
    plan['revoked']=True
    return True  # Worker retains sole handle cleanup ownership.


def _bind_original_trend_scan_model_recipient(state):
    from weakref import ref
    plan=_scan_model_plan(state['settings'])
    if plan is None:return
    from trading.native_training_qualification import _origin as native
    binder,_=native(__name__,'_scan_model_bindings')
    heads=binder();startup=heads[(__name__,'start_original_trend_capture_workers')][0]
    frame=inspect.currentframe().f_back
    try:
        if(frame is None or frame.f_code is not startup.__code__ or frame.f_globals is not startup.__globals__
                or frame.f_locals.get('state') is not state):
            raise ValueError('actual original model recipient startup caller required')
        roster=state['native_roster']
        if(frame.f_locals.get('native_roster') is not roster or state['role']!='scan'
                or plan['host']() is not state['host'] or plan['pid']!=os.getpid()
                or plan['issuer_thread']!=threading.get_ident()
                or threading.current_thread() is not threading.main_thread()
                or plan['roster'] is not None or plan['closed'] or plan['revoked']
                or not any(item is state for item in roster.states)):
            raise ValueError('one current original Main-to-Scan roster registration required')
        for role,(fn,binding) in plan['bindings'].items():
            if heads[role][0] is not fn or not binding.matches(heads[role][0]):
                raise ValueError('Main-to-Scan original registration sources changed')
        plan['roster']=ref(roster);plan['thread']=ref(state['thread'])
    finally:del frame


def _scan_model_registration(state,*,live=True):
    if type(live) is not bool:return False
    plan=_scan_model_plan(state['settings'])
    return bool(plan is not None and plan['pid']==os.getpid()
        and plan['settings']() is state['settings'] and plan['host']() is state['host']
        and plan['roster'] is not None and plan['roster']() is state.get('native_roster')
        and plan['thread'] is not None and plan['thread']() is state['thread']
        and state['thread'] is threading.current_thread() and state['role']=='scan'
        and state['host'].BOT_NAME=='TREND' and state['host'].simulation is True
        and (not live or state['start_verified']) and state['target_calls']==1
        and (not live or not(plan['closed'] or plan['revoked'])))


def _current_original_trend_scan_model_recipient(host):
    state=_WORKER.get()
    if type(state) is not dict or state['host'] is not host or not _scan_model_registration(state):
        raise ValueError('actual current original qualified Scan-model recipient required')
    from trading.native_training_qualification import _origin as native
    binder,_=native(__name__,'_scan_model_bindings')
    heads=binder();frame=inspect.currentframe().f_back
    allowed=(heads[('trading.entry_model_pin','evaluate_original_spot_sim_shadow_entry')][0],
        heads[(__name__,'_inspect_original_trend_scan_model_qualification')][0])
    try:
        if not any(frame.f_code is fn.__code__ and frame.f_globals is fn.__globals__ for fn in allowed):
            raise ValueError('actual original Scan-model protocol caller required')
        heads[(__name__,'_handoff_roster')][0](state,'scan')
        probe=state.get('model_recipient')
        if(probe is None or probe['closed'] or not probe['attached']
                or getattr(host,'_entry_model_pin_session',None) is not probe['session']):
            raise ValueError('actual original Scan-model session unavailable')
        for role,(fn,binding) in _scan_model_plan(state['settings'])['bindings'].items():
            if heads[role][0] is not fn or not binding.matches(heads[role][0]):
                raise ValueError('actual original Scan-model recipient source changed')
        return state
    finally:del frame


def _inspect_original_trend_scan_model_qualification(handle,row):
    """View the SAME Main-issued opaque handle in the registered current entry."""
    from trading.native_training_qualification import _origin as native
    binder,_=native(__name__,'_scan_model_bindings')
    heads=binder()
    inspect_fn=heads[('trading.native_training_qualification','inspect_native_training_qualification')][0]
    frame=inspect.currentframe().f_back
    try:
        if(frame is None or frame.f_code is not inspect_fn.__code__ or frame.f_globals is not inspect_fn.__globals__
                or frame.f_locals.get('handle') is not handle or frame.f_locals.get('row') is not row):
            raise ValueError('actual original training inspector required')
        state=_WORKER.get()
        if type(state) is not dict:raise ValueError('actual original Scan-model recipient required')
        _current_original_trend_scan_model_recipient(state['host'])
        plan=_scan_model_plan(state['settings'])
        context=heads[('trading.entry_model_pin','current_entry_model_context')][0]()
        if(handle is not plan['qualification'] or row[0]!=plan['pid'] or row[1]!=plan['issuer_thread']
                or context is None or context.session is not state['model_recipient']['session']
                or context._host is not state['host']):
            raise ValueError('original Main qualification differs from current Scan entry')
        return row[3]
    finally:del frame


def _worker_scan_model_recipient(state,*,close=False):
    plan=_scan_model_plan(state['settings'])
    if plan is None or state['role']!='scan':return True
    if type(close) is not bool:raise ValueError('explicit Scan-model cleanup action required')
    from trading.native_training_qualification import _origin as native
    binder,_=native(__name__,'_scan_model_bindings')
    heads=binder();caller=heads[(__name__,'_worker' if close else '_open_worker')][0]
    frame=inspect.currentframe().f_back
    try:
        if(frame is None or frame.f_code is not caller.__code__ or frame.f_globals is not caller.__globals__
                or frame.f_locals.get('state') is not state or not _scan_model_registration(state,live=not close)):
            raise ValueError('actual original Scan-model handle owner required')
    finally:del frame
    call=lambda role,*args,**kw:heads[role][0](*args,**kw)
    probe=state.get('model_recipient')
    if not close:
        if probe is not None or getattr(state['host'],'_entry_model_pin_session',None) is not None:
            raise ValueError('one original Scan-model session without foreign replacement required')
        state['model_recipient']=probe=dict(model=None,pin=None,namespace=None,handoff=None,
            session=None,attached=False,closed=False,owner_pid=os.getpid(),owner_thread=threading.get_ident(),
            close_slots={},namespace_retire_pending=False,handoff_retire_pending=False,
            cleanup_retained_reason=None,foreign_host_session_seen=False)
        stop=time.monotonic()+plan['deadline_seconds']
        probe['model']=sqlite3.connect(plan['model_path'].resolve().as_uri()+'?mode=ro&cache=private',uri=True)
        call(('sqlite_safety','harden_sqlite_connection'),probe['model'],close_on_failure=False)
        call(('sqlite_safety','require_sqlite_rw_policy'),probe['model'],
            deadline=stop,close_on_failure=False)
        probe['model'].execute('PRAGMA query_only=ON').close()
        if probe['model'].execute('PRAGMA query_only').fetchone()!=(1,):
            raise ValueError('original Scan model connection must be query-only')
        def own(conn):probe['pin']=conn
        call(('sqlite_safety','open_sqlite_rw'),plan['pin_path'],deadline=stop,on_open=own,close_on_failure=False)
        for name in('model','pin'):
            path,identity=call(('trading.expectancy_artifact_store','_database'),probe[name])
            if path!=plan[name+'_path'] or identity!=plan[name+'_identity']:
                raise ValueError('original Scan model/pin database identity differs')
        model_auth=call(('trading.expectancy_artifact_store','authorize_dev_artifact_store'),probe['model'],
            workspace=state['settings'].workspace,fixture_root=state['settings'].fixture_root,
            operations=('read',),authorization_reference=plan['authorization_reference'],
            scope_sha256=plan['scope_sha256'],artifact_sha256s=(plan['artifact_sha256'],),
            validation_report_sha256=plan['subjects']['report_sha256'])
        pin_auth=call(('trading.entry_model_pin_store','authorize_dev_entry_pins'),probe['pin'],
            workspace=state['settings'].workspace,fixture_root=state['settings'].fixture_root,
            scope_sha256=plan['scope_sha256'],authorization_reference=plan['authorization_reference'],
            operations=('persist','read'))
        profile=call(('trading.native_model_consumer','create_native_consumer_profile'),domain=plan['consumer_domain'])
        if profile.sha256!=plan['consumer_sha256']:
            raise ValueError('original Scan consumer source/profile differs from Main')
        probe['handoff']=call(('core.original_receipt_handoff','authorize_dev_receipt_handoff'),state['host'],
            workspace=state['settings'].workspace,fixture_root=state['settings'].fixture_root,
            authorization_reference=plan['authorization_reference'],spot_service=state['service'])
        probe['namespace']=call(('trading.native_entry_namespace','authorize_dev_native_capture_namespace'),probe['handoff'],
            workspace=state['settings'].workspace,fixture_root=state['settings'].fixture_root,
            authorization_reference=plan['authorization_reference'])
        probe['session']=call(('trading.entry_model_pin','authorize_dev_entry_model_session'),
            pin_connection=probe['pin'],pin_authority=pin_auth,scope=json.loads(plan['scope_bytes']),
            source='active',model_connection=probe['model'],model_authority=model_auth,
            native_training_qualification=plan['qualification'],native_consumer_profile=profile,
            native_feature_namespace=probe['namespace'],deadline_seconds=plan['deadline_seconds'])
        for role,(fn,binding) in plan['bindings'].items():
            if heads[role][0] is not fn or not binding.matches(heads[role][0]):
                raise ValueError('original Scan model setup source changed')
        if not _scan_model_registration(state) or getattr(state['host'],'_entry_model_pin_session',None) is not None:
            raise ValueError('original Scan-model session changed during setup')
        state['host']._entry_model_pin_session=probe['session'];probe['attached']=True
        return True
    plan['closed']=True
    if probe is None or probe['closed']:return True
    if not call((__name__,'_retire_original_trend_scan_model_resources'),state['host'],probe):return False
    if probe['foreign_host_session_seen']:
        call((__name__,'_failure'),state,ValueError('original Scan-model session alias changed'))
    probe['session']=None;probe['closed']=True
    for role,(fn,binding) in plan['bindings'].items():
        if heads[role][0] is not fn or not binding.matches(heads[role][0]):
            raise ValueError('original Scan model cleanup source changed')
    return True



def _retire_original_trend_scan_model_resources(host,probe):
    """Cleanup only own resources; this returns no model or training authority."""
    if(probe['owner_pid']!=os.getpid()or probe['owner_thread']!=threading.get_ident()):
        raise ValueError('original Scan-model resource cleanup left its owner')
    from trading.native_training_qualification import _origin as native
    binder,_=native(__name__,'_scan_model_bindings');heads=binder()
    call=lambda role,*args,**kw:heads[role][0](*args,**kw)
    session=probe['session'];current=getattr(host,'_entry_model_pin_session',None)
    # The host assignment can have taken effect before attached=True. Pointer
    # identity, not that lost bookkeeping ACK, determines what we may detach.
    if session is not None and current is session:
        del host._entry_model_pin_session
    elif session is not None and current is not None:
        probe['foreign_host_session_seen']=True  # Never delete a foreign value.
    probe['attached']=False
    for name in('namespace','handoff'):
        handle=probe[name]
        if handle is None:continue
        pending=name+'_retire_pending'
        if probe[pending]:
            # Existing APIs have no identity-bound retired tombstone ACK.
            # Missing registry membership is NOT evidence of our prior success.
            probe['cleanup_retained_reason']='original_'+name+'_retire_ack_unknown'
            return False
        if name=='namespace':
            if not call(('trading.native_entry_namespace','drain_dev_native_entry_namespace'),handle):
                probe['cleanup_retained_reason']='original_namespace_owned_snapshot_retained'
                return False
            role=('trading.native_entry_namespace','retire_dev_native_capture_namespace')
        else:role=('core.original_receipt_handoff','retire_dev_spot_receipt_handoff')
        probe[pending]=True
        probe['cleanup_retained_reason']='original_'+name+'_retire_ack_pending'
        acknowledged=call(role,handle)
        if acknowledged is False:
            probe[pending]=False
            probe['cleanup_retained_reason']='original_'+name+'_retire_waiting'
            return False
        if acknowledged is not True:raise ValueError('original Scan-model retire ACK invalid')
        probe[name]=None  # Record acknowledged absence before clearing pending.
        probe[pending]=False
    from trading import expectancy_artifact_store as owners
    for name in('pin','model'):
        connection=probe[name]
        if connection is None:
            probe['close_slots'].pop(name,None);continue
        slot=probe['close_slots'].get(name)
        if slot is None:
            owner=owners._OWNERS.get(id(connection))
            if owner is not None:
                if owner['connection']is not connection or owner['thread']!=threading.get_ident():
                    raise ValueError('foreign Scan-model SQLite cleanup owner')
            else:
                # Only this first phase may query the open handle. Never
                # adopt an unowned transaction, particularly on the pin store.
                if connection.in_transaction:
                    probe['cleanup_retained_reason']='unowned_original_'+name+'_transaction'
                    raise ValueError('unowned original Scan model transaction retained')
                owner=call(('trading.expectancy_artifact_store','_new_owner'),connection)
            if not call(('trading.expectancy_artifact_store','drain_dev_artifact_store'),connection,close=False):
                probe['cleanup_retained_reason']='original_'+name+'_owned_cleanup_unacknowledged'
                return False
            # Original backend positively confirmed its OWN cleanup and popped
            # its owner. Ready=True avoids the reader helper's ownership phase.
            slot=[connection,owner,True];probe['close_slots'][name]=slot
        if(slot[0]is not connection or slot[1]['connection']is not connection
                or slot[1]['thread']!=threading.get_ident()or slot[2]is not True):
            raise ValueError('original Scan model close-slot identity changed')
        probe['cleanup_retained_reason']='original_'+name+'_close_ack_pending'
        call((__name__,'_retire_owner_read_handles'),dict(owner_handoff_read_handles=[slot]))
        probe[name]=None;probe['close_slots'].pop(name,None)
    probe['cleanup_retained_reason']=None
    return True
