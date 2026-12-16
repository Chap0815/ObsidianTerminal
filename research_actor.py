"""Provision original SIM hosts and own their isolated DEV resources.

The caller configures research_runtime and cwd in a fresh dedicated child.
Use actor.run() for the supported single original run. Direct host.run() is
unsupported; inspecting actor.host never changes ownership/lifecycle state.
Provision requires a quiet Main thread; run permits LAB/driver/control threads.
Close verifies owned resources; callers separately finish their external threads.
Original init_db is synchronous and cannot be preempted by this deadline.
"""
from __future__ import annotations
import ast
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import sys
import threading
import time
import types

_ATTEMPTED = False
_KEEP_ALIVE = []  # Failed cleanup must not discard the sole native-handle owner.
_FORCED = dict(SIMULATION=True, LEARNING_DISABLED=True, USE_LLM=False,
               TELEGRAM_ENABLED=False)
_POLICY = {
    'POSITION_SIZE': (int, float), 'POSITION_SIZE_MAX': (int, float),
    'MAX_OPEN_TRADES': (int,), 'INITIAL_STOP_LOSS': (int, float),
    'MAX_DAILY_LOSS': (int, float), 'TREND_UNIVERSE': (str,),
    'TREND_SMA_FAST': (int,), 'TREND_SMA_SLOW': (int,),
    'TREND_CROSS_FAST': (int,), 'TREND_CROSS_SLOW': (int,),
    'TREND_VOTE_MIN': (int,), 'TREND_EXIT_VOTE': (int,),
    'TREND_CHECK_HOURS': (int,), 'TREND_VOL_TARGET': (int, float),
    'TREND_VOL_TARGET_LOOKBACK': (int,), 'TREND_VOL_TARGET_MODE': (str,),
    'TIME_DECAY_MAX_AGE_MINUTES': (int,), 'TIME_DECAY_MIN_MFE_PCT': (int, float),
    'COOLDOWN_AFTER_SL': (int,), 'SCAN_INTERVAL': (int,),
    'MONITOR_INTERVAL': (int,), 'PORTFOLIO_RISK_MODE': (str,),
    'NET_EXPECTANCY_MODE': (str,), 'MAKER_FIRST_MODE': (str,),
}
_CROSS_OVERRIDES = {
    'XSEC_LOOKBACK_HOURS': (int,), 'XSEC_REBALANCE_HOURS': (int, float),
    'XSEC_K': (int, float), 'XSEC_UNIVERSE_SIZE': (int, float),
    'CRASH_FILTER': (int,), 'CRASH_WINDOW': (int,),
    'MIN_VOLUME': (int, float), 'LEVERAGE': (int, float),
    'BASE_CAPITAL_USDT': (int, float), 'MAX_GROSS_EXPOSURE_PCT': (int, float),
}
_RUNTIME_ONLY = frozenset(('COOLDOWN_AFTER_SL', 'SCAN_INTERVAL',
                           'MONITOR_INTERVAL', 'MAKER_FIRST_MODE'))
_RUNTIME_BOUNDS = {'COOLDOWN_AFTER_SL': (0, 1440), 'SCAN_INTERVAL': (30, 600),
                   'MONITOR_INTERVAL': (5, 120)}
_RUNTIME_MODES = frozenset(('PORTFOLIO_RISK_MODE', 'NET_EXPECTANCY_MODE',
                            'MAKER_FIRST_MODE'))


def _budget(deadline):
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError('finite absolute monotonic deadline required')
    if time.monotonic() >= deadline:
        raise TimeoutError('provision/close deadline expired')


def _backends_loaded():
    return any(n == p or n.startswith(p + '.') for n in tuple(sys.modules)
        for p in ('core', 'bots', 'config', 'bot_utils', 'trading', 'launcher', 'sqlite_safety'))


def _annotate(error, actor, note=None):
    # Annotation must never replace the primary/control exception or skip cleanup.
    try:
        BaseException.__setattr__(error, 'actor', actor)
    except BaseException:
        pass
    if note is not None:
        try:
            BaseException.add_note(error, note)
        except BaseException:
            pass


def _quiet():
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError('dedicated Main thread required')
    if any(t is not threading.main_thread() for t in threading.enumerate()):
        raise RuntimeError('other live Python threads: ownership not established')


def _defaults(source, bot='TREND'):
    module, class_name = {
        'SPOT': ('main_bot_aggressive.py', 'AggressiveBot'),
        'TREND': ('main_bot_balanced.py', 'BalancedBot'),
        'CROSS': ('main_bot_cross.py', 'CrossMomentumBot'),
        'FUTURES': ('main_bot_futures.py', 'FuturesExchangeBot'),
    }[bot]
    path = source / 'bots' / module
    with path.open('rb') as stream:
        raw = stream.read(131073)
    if len(raw) > 131072:
        raise ValueError('original bot source exceeds bounded read')
    tree = ast.parse(raw.decode('utf-8-sig'), filename=str(path))
    values = []
    for cls in tree.body:
        if isinstance(cls, ast.ClassDef) and cls.name == class_name:
            for node in cls.body:
                if isinstance(node, ast.Assign) and any(
                        isinstance(t, ast.Name) and t.id == 'DEFAULTS' for t in node.targets):
                    values.append(ast.literal_eval(node.value))
    if len(values) != 1 or type(values[0]) is not dict:
        raise ValueError('one literal original bot DEFAULTS required')
    result = values[0]
    if any(type(k) is not str or type(v) not in (str, int, float, bool, type(None))
           or type(v) is float and not math.isfinite(v) for k, v in result.items()):
        raise ValueError('primitive finite original defaults required')
    return result, hashlib.sha256(raw).hexdigest()


def _config(defaults, overrides, bot='TREND'):
    if overrides is None:
        overrides = {}
    if type(overrides) is not dict:
        raise ValueError('plain override dictionary required')
    result = dict(defaults)
    policy = _POLICY | _CROSS_OVERRIDES if bot == 'CROSS' else _POLICY
    for key, value in overrides.items():
        if (type(key) is not str or key not in policy
                or key not in defaults and key not in _RUNTIME_ONLY
                or type(value) not in policy[key]):
            raise ValueError('unsupported key or exact primitive override type')
        if type(value) in (int, float) and not math.isfinite(value):
            raise ValueError('finite numeric override required')
        if key in _RUNTIME_BOUNDS:
            minimum, maximum = _RUNTIME_BOUNDS[key]
            if not minimum <= value <= maximum:
                raise ValueError('original runtime integer bounds required')
        if key in _RUNTIME_MODES and value not in ('disabled', 'shadow', 'enforce'):
            raise ValueError('unsupported original runtime mode')
        if key == 'TREND_UNIVERSE' and (len(value) > 256 or not re.fullmatch(
                r'[A-Z0-9]{2,12}(?:,[A-Z0-9]{2,12}){0,23}', value)):
            raise ValueError('bounded uppercase TREND symbols required')
        if key == 'TREND_VOL_TARGET_MODE' and value not in ('disabled', 'shadow', 'enforce'):
            raise ValueError('unsupported trend volatility mode')
        result[key] = value
    result.update(_FORCED)
    return {bot: result}


class ActorCleanupPending(RuntimeError):
    def __init__(self, message, actor):
        super().__init__(message)
        self.actor = actor


class OwnedActor:
    """Retains native handles on all failures; close never drains or starts work."""
    def __init__(self, record):
        self.record = record
        self.pid, self.thread = os.getpid(), threading.get_ident()
        self._host = self.settings = self.database = self.capture = None
        self.registry = None
        self._main_handles = []
        self.has_run = self._run_active = self.closed = False
        self._database_initializing = False
        self.connection = self.journal_capability = self.owner_journal_capability = None
        self.defaults_sha256 = None

    @property
    def host(self):
        if self.closed:
            raise ActorCleanupPending('actor already closed', self)
        return self._host

    @property
    def registry_connection(self):
        return self.registry

    def run(self):
        """Run once on original Main; existing LAB/driver threads are permitted."""
        if (threading.current_thread() is not threading.main_thread()
                or (os.getpid(), threading.get_ident()) != (self.pid, self.thread)):
            raise ActorCleanupPending('original Main process/thread required', self)
        import research_runtime
        if (research_runtime.research_runtime_paths(self.record.source_root) is not self.record
                or Path.cwd().resolve(strict=True) != self.record.runtime_root):
            raise ActorCleanupPending('research namespace or dedicated cwd changed', self)
        if self.closed or self.has_run or self._host is None:
            raise ActorCleanupPending('actor unavailable or original run already attempted', self)
        self.has_run = self._run_active = True
        try:
            return self._host.run()
        finally:
            self._run_active = False

    def _adopt_database_handles(self):
        if self.database is None:
            return
        for name in ('_conn_local', '_tight_conn_local', '_retired_conn_local',
                     '_retired_tight_conn_local'):
            owner = getattr(self.database, name, None)
            handle = getattr(owner, 'conn', None)
            if handle is not None and not any(handle is h for h in self._main_handles):
                self._main_handles.append(handle)

    def drain(self, deadline):
        """Try original teardown on issuer Main; False retains ownership.

        This is no hard deadline: original closers retain their own timeouts.
        No position decision is manufactured; callers retain Main on False.
        """
        primary = sys.exception()
        try:
            if (threading.current_thread() is not threading.main_thread()
                    or (os.getpid(), threading.get_ident()) != (self.pid, self.thread)):
                raise RuntimeError('actor drain requires original Main process/thread')
            if type(deadline) not in (int, float) or not math.isfinite(deadline):
                raise ValueError('finite absolute monotonic deadline required')
            if self.closed:
                return True
            _budget(deadline)
            if self._run_active:
                raise RuntimeError('actor original run remains active')
            host = self._host
            if host is not None:
                code = type(host).run.__code__
                for frame in sys._current_frames().values():
                    while frame:
                        if frame.f_code is code and frame.f_locals.get('self') is host:
                            raise RuntimeError('original run remains active')
                        frame = frame.f_back
            if not self.has_run:
                return self.close(deadline)
            if host is None or self.database is None:
                raise RuntimeError('original host/database ownership absent')
            import research_runtime
            if (research_runtime.research_runtime_paths(self.record.source_root) is not self.record
                    or Path.cwd().resolve(strict=True) != self.record.runtime_root):
                raise RuntimeError('research namespace or dedicated cwd changed')
            if self.capture is not None and (self.capture._SIM_CLOSED_READ.get() is not None
                    or self.capture._SPOT_SIM_CLOSED_READ.get() is not None):
                raise RuntimeError('Main closed-source read scope active')
            # Never adopt new handles here: the shared DB closer closes all Main TLS slots.
            for name in ('_conn_local', '_tight_conn_local', '_retired_conn_local',
                         '_retired_tight_conn_local'):
                handle = getattr(getattr(self.database, name, None), 'conn', None)
                if handle is not None and not any(handle is h for h in self._main_handles):
                    raise RuntimeError('foreign Main database handle; close separately')
            for handle in (*self._main_handles, self.registry):
                if handle is None:
                    continue
                try:
                    if handle.in_transaction:
                        raise RuntimeError('owned SQL transaction active; no implicit rollback')
                except sqlite3.ProgrammingError as error:
                    if type(handle) is not sqlite3.Connection or str(error) != 'Cannot operate on a closed database.':
                        raise
            if self._failed_connect_before_workers():
                if host._failed_startup_exchange_closed is True:
                    return self.close(deadline)
                if self not in _KEEP_ALIVE:
                    _KEEP_ALIVE.append(self)
                return False
            if getattr(host, 'BOT_NAME', None) in ('CROSS', 'FUTURES'):
                # FuturesBot.run owns ticker and venue shutdown. Only its
                # completed finalization can authorize closing this actor.
                return self.close(deadline)
            from bot_utils.runtime_threads import finalize_runtime_shutdown, shared_runtime_resource_closers
            from core.runtime_status import write_runtime_status
            from core.logger import log_event
            closers = shared_runtime_resource_closers()
            if getattr(host, '_dev_trend_worker_capture', None) is not None:
                from trading.original_trend_worker_capture import original_trend_capture_resources_closed
                closers['native_trend_capture'] = lambda: original_trend_capture_resources_closed(host)
            if getattr(host, '_dev_spot_worker_capture', None) is not None:
                from trading.original_trend_worker_capture import original_spot_capture_resources_closed
                closers['native_spot_capture'] = lambda: original_spot_capture_resources_closed(host)
            feed = getattr(host, '_ws_feed', None)
            if feed is not None:
                closers['price_feed_resources'] = lambda: feed.stop(timeout=0.0) is True
            state_flush = getattr(host.state, 'finalize_pending', None)
            if callable(state_flush):
                closers['trade_state_persistence'] = state_flush
            if host.safe_mode is not None:
                closers['safe_mode_persistence'] = lambda: host.safe_mode.shutdown_alert_state_persistence(timeout=0.0)
            if not finalize_runtime_shutdown(host, write_runtime_status, log_event,
                    resource_closers=closers, _schedule_retry=False):
                if self not in _KEEP_ALIVE:
                    _KEEP_ALIVE.append(self)
                return False
            return self.close(deadline)
        except BaseException as error:
            if self not in _KEEP_ALIVE:
                _KEEP_ALIVE.append(self)
            if primary is not None and primary is not error:
                _annotate(primary, self, 'Actor drain incomplete: ' + type(error).__name__)
                return False
            if not isinstance(error, Exception):
                _annotate(error, self, 'Actor drain incomplete; same actor retained')
                raise
            raise ActorCleanupPending('actor drain refused/failed: ' + type(error).__name__, self) from error

    def _check_owned_main_database_handles(self):
        if self.database is None:
            raise RuntimeError('original database ownership absent')
        for name in ('_conn_local', '_tight_conn_local', '_retired_conn_local',
                     '_retired_tight_conn_local'):
            handle = getattr(getattr(self.database, name, None), 'conn', None)
            if handle is not None and not any(handle is h for h in self._main_handles):
                raise RuntimeError('foreign Main database handle; close separately')

    def _failed_connect_before_workers(self):
        host = self._host
        return (
            self.has_run and not self._run_active and host is not None
            and getattr(host, 'simulation', None) is True
            and type(getattr(host, '_failed_startup_exchange_closed', None)) is bool
            and self.settings is not None and not self.settings.native_run
            and not getattr(self.settings, 'worker_states', ())
            and all(getattr(host, name, None) is None for name in (
                'ex', 'state', 'safe_mode', '_runtime_shutdown_finalization_state',
                '_scan_thread', '_monitor_thread', '_reconcile_thread', '_markout_thread',
            ))
        )

    def _idle(self):
        if (threading.current_thread() is not threading.main_thread()
                or (os.getpid(), threading.get_ident()) != (self.pid, self.thread)):
            raise RuntimeError('actor cleanup requires original Main process/thread')
        if self._run_active:
            raise RuntimeError('actor original run remains active')
        host = self._host
        if host is not None:
            code = type(host).run.__code__
            for frame in sys._current_frames().values():
                while frame:
                    if frame.f_code is code and frame.f_locals.get('self') is host:
                        raise RuntimeError('original run remains active')
                    frame = frame.f_back
            if any(isinstance(value, threading.Thread) and value.is_alive()
                   for value in vars(host).values()):
                raise RuntimeError('host thread remains active')
            if self.capture is not None:
                if (self.capture._SIM_CLOSED_READ.get() is not None
                        or self.capture._SPOT_SIM_CLOSED_READ.get() is not None):
                    raise RuntimeError('Main closed-source read scope active')
                if (not self.capture.original_trend_capture_resources_closed(host)
                        or not self.capture.original_spot_capture_resources_closed(host)):
                    raise RuntimeError('capture resources are not confirmed closed')
            final = getattr(host, '_runtime_shutdown_finalization_state', None)
            ran = self.has_run or final is not None or any(
                getattr(host, name, None) is not None for name in ('ex', 'state', 'safe_mode')) or bool(
                self.settings is not None and self.settings.native_run)
            failed_connect_closed = (self._failed_connect_before_workers()
                                     and host._failed_startup_exchange_closed is True)
            if ran and not failed_connect_closed:
                from bot_utils.runtime_threads import _RuntimeShutdownFinalizationState
                if type(final) is not _RuntimeShutdownFinalizationState:
                    raise RuntimeError('original shutdown finalization proof absent')
                with final.lock:
                    if final.complete is not True:
                        raise RuntimeError('original shutdown finalization incomplete')
                    if final.retry_thread is not None and final.retry_thread.is_alive():
                        raise RuntimeError('original shutdown retry remains active')
        for handle in (*self._main_handles, self.registry):
            if handle is None:
                continue
            try:
                active = handle.in_transaction
            except sqlite3.ProgrammingError as error:
                if type(handle) is not sqlite3.Connection or str(error) != 'Cannot operate on a closed database.':
                    raise
                active = False  # Original finalizer already confirmed native close.
            if active:
                raise RuntimeError('owned SQL transaction active; no implicit rollback')

    def close(self, deadline):
        try:
            if (os.getpid(), threading.get_ident()) != (self.pid, self.thread):
                raise RuntimeError('actor close requires original Main process/thread')
            if self.closed:
                return True
            _budget(deadline)
            if self._database_initializing:
                self._adopt_database_handles()  # Original failed init/open retains these.
            self._idle()
            if self.has_run:
                import research_runtime
                if (research_runtime.research_runtime_paths(self.record.source_root) is not self.record
                        or Path.cwd().resolve(strict=True) != self.record.runtime_root):
                    raise RuntimeError('research namespace or dedicated cwd changed')
                self._check_owned_main_database_handles()
                from bot_utils.runtime_threads import shared_runtime_resource_closers
                closers = shared_runtime_resource_closers()
                order = ('news_resources', 'screener_resources', 'llm_resources',
                         'expectancy_telemetry', 'cooldown_persistence',
                         'symbol_tracker_persistence', 'event_bus', 'state_json_writers',
                         'database_background_workers', 'logger_queues')
                if set(closers) != set(order) or not all(callable(closers[n]) for n in order):
                    raise RuntimeError('original shared resource closer set differs')
                # Finalization may predate a Main training job: recheck original
                # shared owners afresh, producer before sink, without cached ACKs.
                for name in order:
                    _budget(deadline)
                    if name == 'database_background_workers':
                        self._check_owned_main_database_handles()
                        self._idle()  # Refuse newly active owned SQL transactions.
                    if closers[name]() is not True:
                        raise RuntimeError('original shared resource remains open: ' + name)
            for handle in tuple(self._main_handles):
                _budget(deadline)
                handle.close()
                self._main_handles.remove(handle)  # Only after confirmed close.
                if self.connection is handle:
                    self.connection = None
                for name in ('_conn_local', '_tight_conn_local', '_retired_conn_local',
                             '_retired_tight_conn_local'):
                    owner = getattr(self.database, name, None)
                    if getattr(owner, 'conn', None) is handle:
                        del owner.conn
            if self.registry is not None:
                _budget(deadline)
                self.registry.close()
                self.registry = None
            self.closed = True
            if self in _KEEP_ALIVE:
                _KEEP_ALIVE.remove(self)
            return True
        except BaseException as error:
            if self not in _KEEP_ALIVE:
                _KEEP_ALIVE.append(self)
            if not isinstance(error, Exception):
                _annotate(error, self, 'Actor close incomplete; same actor retained for retry')
                raise
            raise ActorCleanupPending('actor close refused/failed: ' + type(error).__name__, self) from error


def provision_original_trend_sim_actor(*, runtime_root, registration_request_id,
        deadline, config_overrides=None, exchange_factory=None, pass_seconds=180.,
        cleanup_seconds=60.) -> OwnedActor:
    return provision_original_sim_actor(
        bot='TREND', runtime_root=runtime_root, registration_request_id=registration_request_id,
        deadline=deadline, config_overrides=config_overrides, exchange_factory=exchange_factory,
        pass_seconds=pass_seconds, cleanup_seconds=cleanup_seconds,
    )


def provision_original_sim_actor(*, bot, runtime_root, registration_request_id,
        deadline, config_overrides=None, exchange_factory=None, pass_seconds=180.,
        cleanup_seconds=60., cross_policy=None, futures_policy=None) -> OwnedActor:
    global _ATTEMPTED
    if type(bot) is not str or bot not in ('SPOT', 'TREND', 'CROSS', 'FUTURES'):
        raise ValueError('SPOT, TREND, CROSS or FUTURES research bot required')
    _quiet()
    _budget(deadline)
    if _ATTEMPTED:
        raise RuntimeError('one provision attempt per dedicated process')
    if _backends_loaded():
        raise RuntimeError('provision before backend imports')
    if exchange_factory is not None and type(exchange_factory) is not types.FunctionType:
        raise ValueError('genuine in-process Python callback required')
    if bot == 'CROSS':
        if (type(cross_policy) is not str or cross_policy not in ('baseline', 'retention_buffer3')
                or exchange_factory is None):
            raise ValueError('explicit CROSS research policy and exchange callback required')
    elif cross_policy is not None:
        raise ValueError('CROSS research policy only applies to CROSS')
    if bot == 'FUTURES':
        if (type(futures_policy) is not str or futures_policy not in ('baseline', 'spread5')
                or exchange_factory is None):
            raise ValueError('explicit FUTURES research policy and exchange callback required')
    elif futures_policy is not None:
        raise ValueError('FUTURES research policy only applies to FUTURES')
    if type(registration_request_id) is not str or not re.fullmatch(
            r'[A-Za-z0-9._:-]{1,128}', registration_request_id):
        raise ValueError('bounded explicit registration request id required')
    for value, maximum in ((pass_seconds, 180), (cleanup_seconds, 60)):
        if type(value) not in (int, float) or not math.isfinite(value) or not 1 <= value <= maximum:
            raise ValueError('bounded finite pass/cleanup seconds required')
    import research_runtime
    source = Path(research_runtime.__file__).resolve(strict=True).parent
    record = research_runtime.research_runtime_paths(source)
    if record is None or type(record) is not research_runtime.ResearchRuntimePaths:
        raise RuntimeError('already configured original research_runtime required')
    root = Path(runtime_root)
    if (not root.is_absolute() or root.resolve(strict=True) != record.runtime_root
            or Path.cwd().resolve(strict=True) != record.runtime_root):
        raise RuntimeError('runtime root and dedicated child cwd must match namespace')
    checked, identity = research_runtime._validate_runtime_root(root, source)
    if checked != record.runtime_root or identity != record.root_identity:
        raise RuntimeError('empty runtime root identity mismatch')
    defaults, digest = _defaults(source, bot)
    root_config = _config(defaults, config_overrides, bot)
    payload = json.dumps(root_config, allow_nan=False, sort_keys=True).encode('utf-8')
    actor = OwnedActor(record)
    actor.defaults_sha256 = digest
    _ATTEMPTED = True  # Never reuse even after partial startup/cleanup.
    _KEEP_ALIVE.append(actor)
    try:
        _budget(deadline)
        _quiet()
        if research_runtime.research_runtime_paths(source) is not record:
            raise RuntimeError('namespace replaced')
        checked, identity = research_runtime._validate_runtime_root(root, source)
        if identity != record.root_identity or checked != record.runtime_root:
            raise RuntimeError('runtime identity changed before first write')
        if Path.cwd().resolve(strict=True) != root.resolve(strict=True):
            raise RuntimeError('cwd changed before first write')
        if _backends_loaded():
            raise RuntimeError('backend imported during preflight')
        if bot in ('SPOT', 'CROSS', 'FUTURES'):
            os.environ['BOT_NAME'] = bot
        with (root / 'bot_config.json').open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        from core import paths
        if paths.BOT_CONFIG != root / 'bot_config.json' or paths.DB_PATH.exists():
            raise RuntimeError('fresh original config/DB namespace required')
        from bot_utils.config import merge_runtime_config
        from trading.risk_manager import validate_config_or_die
        merged = merge_runtime_config(bot, defaults, root_config)
        if any(merged.get(k, v) is not v for k, v in _FORCED.items()):
            raise RuntimeError('forced SIM safety settings were altered by merge')
        validate_config_or_die(bot)
        _budget(deadline)
        if bot == 'TREND':
            from bots.main_bot_balanced import BalancedBot as original_host
        elif bot == 'CROSS':
            from bots.main_bot_cross import CrossMomentumBot as original_host
        elif bot == 'FUTURES':
            from bots.main_bot_futures import FuturesExchangeBot as original_host
        else:
            from bots.main_bot_aggressive import AggressiveBot as original_host
            if exchange_factory is None:
                from config.exchange_config import get_public_spot_exchange_connection
                exchange_factory = get_public_spot_exchange_connection
        if original_host.DEFAULTS != defaults or _defaults(source, bot)[1] != digest:
            raise RuntimeError('original defaults changed during provisioning')
        host_type = original_host
        if exchange_factory is not None:
            class LocalResearchBot(original_host):
                EXCHANGE_FACTORY = staticmethod(exchange_factory)
            host_type = LocalResearchBot
        actor._host = host_type.__new__(host_type)
        if bot == 'CROSS':
            host_type.__init__(actor._host, simulation=True, record_slot_boundaries=True,
                               retention_buffer3=(cross_policy == 'retention_buffer3'))
        elif bot == 'FUTURES':
            host_type.__init__(actor._host, simulation=True, research_entry_cost_filter=(futures_policy == 'spread5'))
        else:
            host_type.__init__(actor._host, simulation=True)
        from core import database
        actor.database = database
        if database._INIT_DB_DONE:
            raise RuntimeError('fresh dedicated database module required')
        _budget(deadline)
        paths.ensure_runtime_dirs()
        with paths.DB_PATH.open('xb'):
            pass  # Reserve an exclusively new file before the original schema initializer.
        actor._database_initializing = True
        database.init_db(start_background_workers=False)
        actor._adopt_database_handles()
        main = database.get_connection()
        actor.connection = main
        # The startup API gate uses a separate Main-thread connection.
        database._tight_connection(deadline=deadline)
        actor._adopt_database_handles()
        actor._database_initializing = False
        registry_root, receipts = root / 'registry', root / 'worker-receipts'
        registry_root.mkdir()
        receipts.mkdir()
        from sqlite_safety import open_sqlite_rw
        def retain(handle):
            actor.registry = handle
        _budget(deadline)
        with (registry_root / 'registry.sqlite').open('xb'):
            pass
        registry = open_sqlite_rw(registry_root / 'registry.sqlite', deadline=deadline,
                                  on_open=retain, close_on_failure=False)
        from trading.native_finance_journal import create_dev_finance_journal_generation
        registered = create_dev_finance_journal_generation(main, registry_connection=registry,
            workspace=source, fixture_root=root, registry_root=registry_root,
            registration_request_id=registration_request_id, deadline=deadline)
        if registered.capability is None:
            raise RuntimeError('original finance generation not ready')
        actor.journal_capability = registered.capability
        from trading.native_owner_write_journal import create_dev_owner_write_journal
        owner = create_dev_owner_write_journal(main, journal_capability=registered.capability,
                                               deadline=deadline)
        actor.owner_journal_capability = owner
        if bot in ('CROSS', 'FUTURES'):
            _budget(deadline)
            return actor
        from trading import original_trend_worker_capture as capture
        actor.capture = capture
        configure_capture = (capture.configure_dev_spot_worker_capture if bot == 'SPOT'
                             else capture.configure_dev_trend_worker_capture)
        actor.settings = configure_capture(actor._host, connection=main,
            journal_capability=registered.capability, owner_journal_capability=owner,
            registry_connection=registry, workspace=source, fixture_root=root,
            registry_root=registry_root, receipt_root=receipts, pass_seconds=pass_seconds,
            cleanup_seconds=cleanup_seconds, closed_source_audit=True)
        if bot == 'SPOT':
            actor._host._dev_spot_worker_capture = actor.settings
        else:
            actor._host._dev_trend_worker_capture = actor.settings
        _budget(deadline)
        return actor
    except BaseException as primary:
        _annotate(primary, actor)
        try:
            actor.close(min(deadline, time.monotonic() + float(cleanup_seconds)))
        except BaseException as cleanup:
            _annotate(primary, actor, 'Provision cleanup incomplete: ' + type(cleanup).__name__ +
                      '; original exception.actor retains the same actor')
        raise
