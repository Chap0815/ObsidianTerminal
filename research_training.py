"""Original Main research coordinator; retains every own resource on failure.

Imported only after namespace provisioning. Requests contain DATA; the genuine
closed-source receiver independently decides whether training is admissible.
"""
import os
from pathlib import Path
import sqlite3
import threading
import time


def _note(error, text):
    try:
        BaseException.add_note(error, text)
    except BaseException:
        pass


def original_closed(actor):
    """Fresh resource evidence, never an ACK inferred from run() returning."""
    from bot_utils.runtime_threads import _RuntimeShutdownFinalizationState
    from trading.original_trend_worker_capture import (
        DevSpotWorkerCaptureSettings, DevTrendWorkerCaptureSettings,
        SpotSimSourceClosedAudit, TrendSimSourceClosedAudit)
    if (not actor.has_run or actor.closed or actor._run_active
            or (actor.pid, actor.thread) != (os.getpid(), threading.get_ident())):
        return False
    final = getattr(actor.host, '_runtime_shutdown_finalization_state', None)
    if type(final) is not _RuntimeShutdownFinalizationState:
        return False
    with final.lock:
        if final.complete is not True or (final.retry_thread is not None
                                         and final.retry_thread.is_alive()):
            return False
    settings = actor.settings
    host = actor.host
    if host.simulation is not True or settings.host is not host:
        return False
    if host.BOT_NAME == 'SPOT' and type(settings) is DevSpotWorkerCaptureSettings:
        states = tuple(settings.worker_states)
        if settings.native_run or tuple(state['role'] for state in states) != ('monitor', 'scan'):
            return False
        audit_type = SpotSimSourceClosedAudit
        resources_closed = actor.capture.original_spot_capture_resources_closed
    elif host.BOT_NAME == 'TREND' and type(settings) is DevTrendWorkerCaptureSettings:
        if len(settings.native_run) != 1:
            return False
        states = settings.native_run[0].states
        if not 2 <= len(states) <= 6:
            return False
        audit_type = TrendSimSourceClosedAudit
        resources_closed = actor.capture.original_trend_capture_resources_closed
    else:
        return False
    for state in states:
        if (state['thread'].is_alive() or state.get('worker_closed') is not True
                or state.get('failure_count', 0) or state['cleanup_retained']
                or type(state.get('SIM_source_closed_audit')) is not audit_type):
            return False
    return resources_closed(host) is True


class TrainingCoordinator:
    def __init__(self, actor, session, request, max_job_seconds):
        self.actor, self.session, self.request = actor, session, request
        self.deadline = min(request.deadline_ns / 1_000_000_000,
                            time.monotonic() + max_job_seconds)
        self.main = self.backup = self.ticket = None
        self.result = None
        self._qualification_handles = []

    @property
    def qualification_handles(self):
        """Read-only view of this Main coordinator's ephemeral opaque handles."""
        return tuple(self._qualification_handles)

    @property
    def closed(self):
        return self.main is None and self.backup is None and self.ticket is None

    def checkpoint(self):
        self._namespace()
        from trading.original_spot_sim_training_job import SIMJobInterrupted
        if getattr(self.actor.host, '_research_external_stop_seen', False):
            self.session.cancel('runtime_signal')
        current = self.session.eligible_request()
        if time.monotonic() >= self.deadline:
            self.session.cancel('request_expired')
        if current != self.request or self.session.snapshot().cancelled:
            raise SIMJobInterrupted('private research request no longer eligible')

    def _namespace(self):
        import research_runtime
        record = self.actor.record
        if (research_runtime.research_runtime_paths(record.source_root) is not record
                or Path.cwd().resolve(strict=True) != record.runtime_root):
            raise RuntimeError('own original research namespace or cwd changed')

    def run(self):
        from sqlite_safety import harden_sqlite_connection, open_sqlite_rw, remaining_sqlite_timeout
        from trading.native_finance_journal import reopen_native_finance_journal
        from trading.native_owner_write_journal import reopen_dev_readonly_owner_write_journal
        from trading.original_raw_training import sample_native_fit_clock
        from trading.original_trend_worker_capture import OriginalTrendSimClosedSourceRead
        from trading.original_spot_sim_training_job import (
            run_original_spot_sim_worker_corpus_job, run_original_trend_sim_training_job, SIMJobCleanupError)
        actor = self.actor
        spot = getattr(actor.host, 'BOT_NAME', None) == 'SPOT'
        if spot and self.request.mode != 'corpus':
            raise ValueError('SPOT research supports corpus only')
        if not original_closed(actor):
            raise RuntimeError('genuine original joined closure required')
        self.checkpoint()
        # All paths come from the provisioner's own immutable namespace record.
        root, settings = actor.record.runtime_root, actor.settings
        path = root / 'data' / 'trading_bot.db'
        self.checkpoint()
        self.main = sqlite3.connect(path.as_uri() + '?mode=ro&cache=private',
            uri=True, timeout=remaining_sqlite_timeout(self.deadline))
        harden_sqlite_connection(self.main, close_on_failure=False)
        self.main.execute('PRAGMA query_only=ON').close()
        cursor = self.main.execute('PRAGMA query_only')
        try:
            if cursor.fetchone()[0] != 1:
                raise RuntimeError('private Main must remain query-only')
        finally:
            cursor.close()
        registration = reopen_native_finance_journal(self.main,
            registry_connection=actor.registry_connection, workspace=actor.record.source_root,
            fixture_root=root, registry_root=settings.registry_root, deadline=self.deadline)
        if registration.capability is None:
            raise RuntimeError('original Main read-generation unavailable')
        research, saved = root / 'research', root / 'saved'
        self.checkpoint()
        (research / 'data').mkdir(parents=True, exist_ok=False)
        def own_backup(connection):
            self.backup = connection

        open_sqlite_rw(research / 'data' / 'trading_bot.db', deadline=self.deadline,
                       on_open=own_backup, close_on_failure=False)
        self.checkpoint()
        self.main.backup(self.backup, pages=128,
                         progress=lambda *_: self.checkpoint())
        self.backup.close()
        self.backup = None
        states = settings.worker_states if spot else settings.native_run[0].states
        if not spot:
            owner = reopen_dev_readonly_owner_write_journal(self.main,
                journal_capability=registration.capability, deadline=self.deadline)
        latest = max(state['SIM_source_closed_audit'].to_native()['closure_clock']['interval'][1]
                     for state in states)
        pause = threading.Event()
        while True:
            self.checkpoint()
            clock = sample_native_fit_clock()
            if clock['interval'] is not None and clock['interval'][0] >= latest:
                cutoff = clock['interval'][0]
                break
            pause.wait(.01)
        # Genuine receiver independently checks the original closed roster.
        if not spot:
            with OriginalTrendSimClosedSourceRead(actor.host, connection=self.main,
                    journal_capability=registration.capability, as_of_ms=cutoff):
                self.checkpoint()
        self.checkpoint()
        (saved / 'data').mkdir(parents=True, exist_ok=False)
        self.main.execute('BEGIN').close()
        primary = None
        try:
            options = dict(
                connection=self.main, journal_capability=registration.capability,
                as_of_ms=cutoff, deadline=self.deadline, output=root / 'main-job-export',
                ui_status_root=saved, checkpoint=self.checkpoint)
            if spot:
                self.result = run_original_spot_sim_worker_corpus_job(actor.host, **options)
            else:
                fit = self.request.mode == 'fit'
                self.result = run_original_trend_sim_training_job(actor.host, **options,
                    owner_journal_capability=owner, fit=fit, registry_root=research,
                    trial_id='research-' + self.request.request_id,
                    native_training_qualification_callback=self._qualification_handles.append if fit else None)
        except BaseException as error:
            primary = error
            if isinstance(error, SIMJobCleanupError):
                self.ticket = error  # Retain before any own Main rollback or close.
                original = error
                for _ in range(8):
                    if not isinstance(original, SIMJobCleanupError) or original.__cause__ is None:
                        break
                    original = original.__cause__
                if not isinstance(original, Exception):
                    primary = original
                    _note(original, 'SIM cleanup ticket retained by own Main coordinator')
                    raise original from None
            raise
        finally:
            if self.ticket is None:
                try:
                    self.main.rollback()
                except BaseException as cleanup:
                    # Keep this exact Main reachable for drain(). Never let a
                    # rollback failure replace an incoming KI/SystemExit.
                    if primary is None:
                        raise
                    if isinstance(primary, Exception) and not isinstance(cleanup, Exception):
                        _note(cleanup, 'Earlier job failure: ' + type(primary).__name__)
                        raise
                    _note(primary, 'Own Main rollback retained: ' + type(cleanup).__name__)
        self.checkpoint()
        return self.result

    def drain(self):
        """Same issuer Main only; a retained private job drains before Main."""
        if (self.actor.pid, self.actor.thread) != (os.getpid(), threading.get_ident()):
            raise RuntimeError('coordinator cleanup requires original Main')
        if self.ticket is not None:
            if self.ticket.drain() is not True:
                return False
            self.ticket = None
        for name in ('backup', 'main'):
            handle = getattr(self, name)
            if handle is not None:
                try:
                    handle.in_transaction
                except sqlite3.ProgrammingError as error:
                    if (type(handle) is not sqlite3.Connection
                            or str(error) != 'Cannot operate on a closed database.'):
                        raise
                    # Native close is idempotent; an interrupt between its
                    # prior return and clearing our slot must not retain forever.
                    handle.close()
                    setattr(self, name, None)
                    continue
                handle.rollback()
                if handle.in_transaction:
                    return False
                handle.close()
                setattr(self, name, None)
        return self.closed
