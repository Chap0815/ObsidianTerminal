"""Dedicated original Main child; private control contains scalar DATA only.

No backend import or thread starts before namespace provisioning. Never kill a
retained actor, treat run-return as closure, or close another thread's SQL.
"""
import argparse
import atexit
import os
from pathlib import Path
import re
import signal
import sys
import threading
import time
from types import MethodType


def _arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runtime-root', required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--request-id', required=True)
    parser.add_argument('--max-job-seconds', type=int, default=900)
    parser.add_argument('--bot', choices=('TREND', 'SPOT'))
    parser.add_argument('--serving-gui', action='store_true')
    parser.add_argument('--serving-bot', action='store_true')
    parser.add_argument('--lab-manifest')
    parser.add_argument('--lab-sha256')
    parser.add_argument('--startup-gate', type=int)
    parser.add_argument('--control-read-handle', type=int)
    parser.add_argument('--control-write-handle', type=int)
    args = parser.parse_args(argv)
    if re.fullmatch('[0-9a-f]{32}', args.run_id) is None:
        parser.error('--run-id requires 32 lowercase hexadecimal characters')
    if re.fullmatch('[0-9a-f]{32}', args.request_id) is None:
        parser.error('--request-id requires 32 lowercase hexadecimal characters')
    if not Path(args.runtime_root).is_absolute():
        parser.error('--runtime-root requires an absolute empty own directory')
    if not 1 <= args.max_job_seconds <= 900:
        parser.error('--max-job-seconds must be in 1..900')
    return args


def _private_run_started(actor):
    """Check the owned original SIM run independently of capture qualification."""
    if actor.pid != os.getpid() or actor._run_active is not True:
        return False
    host = actor.host
    if (host.simulation is not True or getattr(host, 'ex', None) is None
            or getattr(host, 'state', None) is None):
        return False
    return all(
        type(thread) is threading.Thread and thread.ident is not None
        for thread in (getattr(host, '_scan_thread', None), getattr(host, '_monitor_thread', None))
    )


def _note(error, text):
    try:
        BaseException.add_note(error, text)
    except BaseException:
        pass


def _preserve(primary, error):
    if primary is None:
        return error
    if error is not primary:
        if isinstance(primary, Exception) and not isinstance(error, Exception):
            _note(error, 'Earlier failure: ' + type(primary).__name__)
            return error
        _note(primary, 'Additional cleanup: ' + type(error).__name__)
    return primary


class ChildControl:
    def __init__(self, actor, session, reader, writer):
        self.actor, self.session, self.reader, self.writer = actor, session, reader, writer
        self.reader_stop, self.run_finished = threading.Event(), threading.Event()
        self.stop_done = threading.Event()
        self.handler = actor.host._shutdown_handler
        if type(self.handler) is not MethodType or self.handler.__self__ is not actor.host:
            raise RuntimeError('genuine bound original shutdown handler required')
        self.private_stop_marker = object()
        actor.host._research_private_stop_marker = self.private_stop_marker
        actor.host._research_external_stop_seen = False
        self.reader_thread = threading.Thread(target=self._read, name='research-control-reader')
        self.stop_thread = threading.Thread(target=self._stop, name='research-original-stop')

    def send(self, message):
        try:
            self.writer.send(message)
        except Exception:
            self.session.cancel('control_write_failed')
            return False
        return True

    def result(self, state, closed):
        snapshot = self.session.snapshot()
        control_id = snapshot.request.request_id if snapshot.request else snapshot.control_id
        if control_id is not None:
            self.send(dict(kind='result', schema_version=1, run_id=snapshot.run_id,
                runtime_pid=os.getpid(), request_id=control_id,
                state=state, resources_closed=closed))

    def _read(self):
        from research_control_protocol import decode_frame
        try:
            while not self.reader_stop.is_set():
                raw = self.reader.next_frame(self.reader_stop)
                if raw is None:
                    if not self.reader_stop.is_set():
                        self.session.cancel('control_eof')
                    break
                self.session.accept(decode_frame(raw))
        except Exception:
            self.session.cancel('control_read_failed')

    def _stop(self):
        try:
            while not self.run_finished.is_set():
                snapshot = self.session.snapshot()
                if (snapshot.cancelled or snapshot.request is not None) and _private_run_started(self.actor):
                    current = self.actor.host._shutdown_handler
                    if (type(current) is not MethodType or current.__self__ is not self.handler.__self__
                            or current.__func__ is not self.handler.__func__):
                        self.session.cancel('shutdown_handler_changed')
                        return
                    self.session.begin_quiesce()  # One anchor, directly before original call.
                    self.handler(signum=self.private_stop_marker)
                    return
                self.run_finished.wait(.02)
        except BaseException:
            self.session.cancel('original_stop_failed')
        finally:
            self.stop_done.set()

    def start(self):
        self.reader_thread.start()
        self.stop_thread.start()

    def join_stop(self):
        self.run_finished.set()
        while self.stop_thread.is_alive():
            self.stop_thread.join(.1)  # Original handler may keep its own 45 s timeout.

    def join_reader(self):
        self.reader_stop.set()
        while self.reader_thread.is_alive():
            self.reader_thread.join(.1)

    def observe_runtime_signal(self):
        if getattr(self.actor.host, '_research_external_stop_seen', False):
            self.session.cancel('runtime_signal')

    def install_job_signals(self):
        # Actual Main registrations after separately proven original closure;
        # cooperative cancellation never injects an exception into the fitter.
        def cancelled(signum, frame):
            self.session.cancel('runtime_signal')
        for name in ('SIGINT', 'SIGTERM', 'SIGBREAK'):
            signum = getattr(signal, name, None)
            if signum is not None:
                signal.signal(signum, cancelled)

def main(argv=None):
    args = _arguments(argv)
    if args.serving_gui and args.serving_bot:
        raise ValueError('one explicit serving role required')
    if args.bot is not None and (args.serving_gui or args.serving_bot):
        raise ValueError('training bot selection cannot alter serving')
    if args.serving_bot:
        if args.lab_manifest is not None or args.lab_sha256 is not None or any(type(v) is not int or v <= 0 for v in (
                args.startup_gate, args.control_read_handle, args.control_write_handle)):
            raise ValueError('closed direct bot bootstrap arguments required')
        from research_serving import bot_child_main
        return bot_child_main(args.runtime_root, args.run_id, args.request_id,
            args.startup_gate, args.control_read_handle, args.control_write_handle)
    if args.serving_gui:
        if (args.lab_manifest is None or re.fullmatch('[0-9a-f]{64}', args.lab_sha256 or '') is None
                or any(v is not None for v in (
                    args.startup_gate, args.control_read_handle, args.control_write_handle))):
            raise ValueError('closed GUI LAB bootstrap arguments required')
        from research_serving import gui_child_main
        return gui_child_main(args.runtime_root, args.run_id, args.request_id, args.lab_manifest,
                              lab_sha256=args.lab_sha256)
    if args.lab_manifest is not None or args.lab_sha256 is not None or any(v is not None for v in (
            args.startup_gate, args.control_read_handle, args.control_write_handle)):
        raise ValueError('serving arguments cannot alter the training worker')
    # Transport must duplicate original FD1, make it private/noninheritable and
    # redirect FD1 to stderr here, before any application/backend imports.
    from research_control_transport import open_child_endpoint
    reader, writer = open_child_endpoint()
    from research_control_state import ChildSession
    from research_child import prepare_research_child, current_research_actor
    spot = args.bot == 'SPOT'
    modes = ('corpus',) if spot else ('corpus', 'fit')
    session = ChildSession(args.run_id, os.getpid(), expected_request_id=args.request_id,
                           **({'allowed_modes': modes} if spot else {}))
    actor = control = coordinator = primary = None
    terminal = 'failed'
    try:
        actor = prepare_research_child(runtime_root=args.runtime_root,
            registration_request_id='research-' + args.run_id,
            deadline=time.monotonic() + 180., **({'bot': 'SPOT'} if spot else {}))
        if spot and (actor.host.BOT_NAME != 'SPOT' or actor.host.simulation is not True):
            raise RuntimeError('original SPOT SIM actor required')
        control = ChildControl(actor, session, reader, writer)
        control.start()  # Bootstrap's genuine quiet-thread requirement has ended.
        control.send(dict(kind='ready', schema_version=1, run_id=args.run_id,
                          runtime_pid=os.getpid(), allowed_modes=list(modes)))
        if session.begin_run():  # Atomic DATA lifecycle point; no lock across run.
            actor.run()  # Always the actual original process Main.
        control.run_finished.set()
        control.join_stop()
        from research_training import TrainingCoordinator, original_closed
        control.observe_runtime_signal()
        closed = original_closed(actor)
        if closed:
            control.install_job_signals()
        control.observe_runtime_signal()
        request = session.eligible_request()
        if request is not None and closed and session.finish_quiesce():
            # OriginalClosedReadMain independently checks source identity/POST.
            from trading.original_spot_sim_training_job import SIMJobInterrupted
            coordinator = TrainingCoordinator(actor, session, request, args.max_job_seconds)
            control.result('running', False)
            coordinator.run()
            terminal = 'completed'
    except BaseException as error:
        expected_cancel = (coordinator is not None and type(error) is SIMJobInterrupted
                           and session.snapshot().cancelled)
        if not expected_cancel:
            primary = error
            session.cancel('primary_' + type(error).__name__)
        if actor is None:
            try:
                actor = current_research_actor()
            except BaseException:
                pass
    finally:
        if control is not None:
            control.run_finished.set()
            while control.stop_thread.is_alive():
                try:
                    control.join_stop()
                except BaseException as error:
                    primary = _preserve(primary, error)
                    session.cancel('cleanup_interrupted')
        # No unknown retained owner exits. Cleanup deadlines are retry budgets,
        # never a promise to preempt an original closer's own timeout.
        announced = False
        while ((actor is not None and not actor.closed)
               or (coordinator is not None and not coordinator.closed)):
            try:
                if coordinator is not None and coordinator.drain() is not True:
                    raise RuntimeError('private Main/job cleanup remains retained')
                if actor is not None and actor.drain(time.monotonic() + 60.) is not True:
                    raise RuntimeError('original actor cleanup remains retained')
            except BaseException as error:
                primary = _preserve(primary, error)
                session.cancel('cleanup_pending')
                if control is not None and not announced:
                    control.result('cleanup_pending', False)
                    announced = True
                try:
                    time.sleep(.25)
                except BaseException as error:
                    primary = _preserve(primary, error)
        if control is not None:
            while control.reader_thread.is_alive():
                try:
                    control.join_reader()
                except BaseException as error:
                    primary = _preserve(primary, error)
                    session.cancel('cleanup_interrupted')
            while True:
                try:
                    # Genuine actor closure now precedes removing its atexit
                    # registration and replacing any remaining runtime signal.
                    atexit.unregister(control.handler)
                    control.install_job_signals()
                    break
                except BaseException as error:
                    primary = _preserve(primary, error)
                    session.cancel('cleanup_interrupted')
            while True:
                try:
                    reader.close()
                    break
                except BaseException as error:
                    primary = _preserve(primary, error)
                    try:
                        time.sleep(.25)
                    except BaseException as interrupted:
                        primary = _preserve(primary, interrupted)
        snapshot = session.snapshot()
        if snapshot.cancelled:
            if snapshot.reason in {'request_expired', 'stop_budget_expired'}:
                terminal = 'expired'
            elif snapshot.reason.startswith('primary_') or snapshot.reason == 'cleanup_pending':
                terminal = 'failed'
            else:
                terminal = 'cancelled'
        if primary is not None and terminal == 'completed':
            terminal = 'failed'
        if control is not None:
            # The frame covers actor/job/threads plus the reader endpoint. The
            # still-open writer is required to send it; Parent additionally
            # requires exact EOF, dead process tree and Exit0 before any ACK.
            control.result(terminal, True)
        # Keep either endpoint reachable if its close is interrupted/refused.
        for endpoint in ((writer,) if control is not None else (reader, writer)):
            while True:
                try:
                    endpoint.close()
                    break
                except BaseException as error:
                    primary = _preserve(primary, error)
                    try:
                        time.sleep(.25)
                    except BaseException as interrupted:
                        primary = _preserve(primary, interrupted)
    if primary is not None:
        raise primary
    return 0


if __name__ == '__main__':
    # -I omits the script directory. Admit only this actual source directory;
    # application imports still wait until namespace provisioning in main().
    sys.path.insert(0, str(Path(__file__).resolve(strict=True).parent))
    raise SystemExit(main())
