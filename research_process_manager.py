"""Own one private research process tree; protocol DATA never grants authority."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading
import time
import uuid

_THREAD_TYPE = threading.Thread


class ResearchProcessManager:
    def __init__(self, project_root: Path):
        self.project_root = Path(project_root).resolve(strict=True)
        self._lock = threading.RLock()
        self._proc = self._reader = self._writer = None
        self._job = None
        self._threads = []
        self._run_id = self._request_id = self._runtime_root = None
        self._bot = 'TREND'
        self._runtime_pid = self._terminal = self._error = None
        self._deadline_reason = None
        self._state = 'idle'
        self._cancelled = self._closing = self._accepted = False
        self._cancel_before_ready = False
        self._dead = True
        self._job_deadline = self._stop_deadline = None
        self._pending = None
        self._allowed = ()
        self._gui_actions_sent = 0

    def _retired(self) -> bool:
        # Call under the manager lock. The watcher exits on _dead separately.
        return self._dead and not any(thread.is_alive() for thread in self._threads)

    def start(self, workspace_base: Path, *, bot: str | None = None, gui_lab_manifest: Path | None = None,
              gui_lab_sha256: str | None = None) -> str:
        """Explicitly create a fresh empty namespace; never adopt existing state."""
        from research_runtime import _resolve_without_reparse, _validate_runtime_root
        from research_control_protocol import decode_frame
        from research_control_transport import PipeReader, PipeWriter
        from research_serving import LAB_PROFILE_ENV

        if gui_lab_manifest is None and gui_lab_sha256 is not None:
            raise ValueError('a serving LAB digest requires a selected manifest')
        if bot is not None and (type(bot) is not str or bot not in ('TREND', 'SPOT') or gui_lab_manifest is not None):
            raise ValueError('explicit TREND or SPOT training bot required')
        with self._lock:
            self._refresh()
            if not self._retired():
                raise RuntimeError('previous research ownership remains retained')
            base = _resolve_without_reparse(Path(workspace_base))
            source = self.project_root
            if not base.is_dir() or source == base or source in base.parents or base in source.parents:
                raise ValueError('workspace must be an existing real directory disjoint from source')
            if gui_lab_manifest is not None:
                from research_serving import _load_lab_profile, _read_lab_manifest
                lab_profile = _load_lab_profile()
                gui_lab_manifest = _resolve_without_reparse(Path(gui_lab_manifest))
                _, _, lab_raw = _read_lab_manifest(gui_lab_manifest, lab_profile, gui_lab_sha256, base)
                gui_lab_sha256 = hashlib.sha256(lab_raw).hexdigest()
            if _resolve_without_reparse(base) != base or not base.is_dir():
                raise ValueError('workspace changed before allocation')
            tmp = base / 'tmp'
            try:
                tmp.lstat()
            except FileNotFoundError:
                pass
            else:
                if not _resolve_without_reparse(tmp).is_dir():
                    raise ValueError('real workspace tmp directory required')
            run_id = uuid.uuid4().hex
            runtime = base / ('run_' + run_id)
            runtime.mkdir()  # Exclusive: no old DB, state or captures can be adopted.
            _validate_runtime_root(runtime, source)
            tmp.mkdir(exist_ok=True)
            if not _resolve_without_reparse(tmp).is_dir():
                raise ValueError('real workspace tmp directory required')
            self._serving_gui = gui_lab_manifest is not None
            self._bot = None if self._serving_gui else (bot or 'TREND')
            self._allowed = ()
            self._gui_actions_sent = 0
            self._run_id, self._request_id, self._runtime_root = run_id, uuid.uuid4().hex, runtime
            self._runtime_pid = self._terminal = self._error = self._pending = None
            self._deadline_reason = None
            self._job_deadline = self._stop_deadline = None
            self._cancelled = self._closing = self._accepted = False
            self._cancel_before_ready = False
            self._gate_release_attempted = False
            self._startup_gate = None
            self._state, self._dead, self._proc = 'starting', False, None
            self._reader = self._writer = None
            self._threads = []
            self._outgoing, self._wake, self._reader_stop = queue.Queue(3), threading.Event(), threading.Event()
            self._writer_done = threading.Event()
            self._reader_done = threading.Event()
            self._fallback_reader_owner = None
            self._eof = False
            self._startup_deadline = time.monotonic_ns() + 180_000_000_000
            self._decode = decode_frame
            env = os.environ.copy()
            env.pop(LAB_PROFILE_ENV, None)
            env.update(TEMP=str(tmp), TMP=str(tmp), TMPDIR=str(tmp))
            executable = sys.executable
            selection = []
            if gui_lab_manifest is not None:
                env[LAB_PROFILE_ENV] = str(lab_profile.path)
                from launcher.config.settings import _get_python_exe
                executable = _get_python_exe()  # Console pipe semantics, hidden by CREATE_NO_WINDOW.
                selection = ['--serving-gui', '--lab-manifest', str(gui_lab_manifest), '--lab-sha256', gui_lab_sha256]
            elif self._bot == 'SPOT':
                selection = ['--bot', 'SPOT']
            try:
                proc = self._spawn(
                    command=[executable, '-I', '-B', '-X', 'utf8',
                             str(source / 'research_worker.py'), '--runtime-root', str(runtime),
                             '--run-id', run_id, '--request-id', self._request_id] + selection,
                    cwd=source,
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                    close_fds=True, env=env,
                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
                self._reader, self._writer = PipeReader(proc.stdout.fileno()), PipeWriter(proc.stdin.fileno())
                self._threads = [threading.Thread(target=target, name=name, daemon=True)
                    for target, name in ((self._read, 'research-parent-read'),
                                         (self._write, 'research-parent-write'),
                                         (self._watch, 'research-parent-watch'))]
                for thread in self._threads:
                    thread.start()
            except BaseException:
                self._fail('StartFailed')
                # EOF remains a cooperative cancellation even if transport setup failed.
                writers = [t for t in self._threads if t.name == 'research-parent-write']
                if self._proc is not None and not any(t.is_alive() for t in writers):
                    stream = self._proc.stdin
                    try:
                        if stream is not None:
                            stream.close()
                    except Exception:
                        self._error = self._error or 'ControlCloseFailed'
                    finally:
                        self._writer_done.set()
                if self._proc is None:
                    self._dead, self._state = True, 'unconfirmed'
                self._refresh()
                raise
            return run_id

    def _spawn(self, command, **kwargs):
        """Only a provably unopened gate permits generic rollback of its wrapper."""
        from bot_utils.subprocess_capture import _new_process_job, _prepare_windows_gated_spawn
        from launcher.tool_processes import stop_tool_processes
        from update_barrier import process_start_guard

        if os.name != 'nt':
            raise RuntimeError('Windows job containment required')
        job = _new_process_job()
        if job is None:
            raise RuntimeError('Windows process job unavailable')
        self._job = job
        proc = gate = None
        attached = False
        try:
            # The serving wrapper itself must be a real interpreter, not a
            # venv redirector which could create a child before Job assignment.
            # The original selected GUI command still starts AFTER this gate
            # and inherits the Job, including its ordinary venv redirector hop.
            wrapper = sys._base_executable if getattr(self, '_serving_gui', False) else None
            argv, prepared, gate = _prepare_windows_gated_spawn(command, kwargs, wrapper_python=wrapper)
            self._startup_gate = gate  # Retain even a failed CloseHandle owner.
            with process_start_guard(self.project_root):
                proc = subprocess.Popen(argv, **prepared)
                self._proc = proc
                gate.disable_inheritance()
                job.assign(proc)
                setattr(proc, '_obsidian_tool_process_job', job)
                attached = True
                for stream in (proc.stdin, proc.stdout):
                    os.set_inheritable(stream.fileno(), False)
                if self.register(proc) is not True:
                    raise RuntimeError('research manager closing')
                # Even a failed SetEvent may have released the child: no kill thereafter.
                self._gate_release_attempted = True
                gate.signal()
                gate.close()
                self._startup_gate = None
            return proc
        except BaseException:
            if not self._gate_release_attempted:
                # Source proves no actor can have started behind this unopened gate.
                try:
                    if proc is not None:
                        stop_tool_processes([proc])
                    if attached and getattr(proc, '_obsidian_tool_process_job', None) is None:
                        self._job = None  # Original rollback already released its empty job.
                    elif job.has_live_processes() is False:
                        job.close()
                        self._job = None
                except Exception:
                    self._error = self._error or 'GatedRollbackUnconfirmed'
            # After release attempt, ownership remains reachable and only EOF cancels.
            if gate is not None:
                try:
                    gate.close()
                    self._startup_gate = None
                except Exception:
                    pass
            raise

    def register(self, proc) -> bool:
        """Called before the owned Windows startup gate is opened."""
        with self._lock:
            if proc is not self._proc:
                return False
            self._accepted = not self._closing
            return self._accepted

    def stop(self, proc, **_kwargs) -> bool:
        """Request cancellation and report retirement of the tree and its threads."""
        with self._lock:
            if proc is not self._proc:
                return False
            self.cancel()
            self._refresh()
            return self._retired()

    def unregister(self, proc) -> None:
        with self._lock:
            if proc is self._proc:
                self._refresh()

    def request_gui_action(self, action):
        """Two operator DATA requests to real widgets, never a success ACK."""
        if type(action) is not str or action not in ('start', 'stop'):
            raise ValueError('closed GUI action required')
        with self._lock:
            self._refresh()
            if (getattr(self, '_serving_gui', False) is not True or self._dead
                    or self._cancelled or self._closing or self._state != 'ready'
                    or self._allowed or self._pending is not None or self._job_deadline is not None
                    or not self._pid_bound(self._runtime_pid)):
                raise RuntimeError('actual ready serving GUI peer required')
            ordinal = self._gui_actions_sent + 1
            if ordinal > 2 or action != ('start', 'stop')[ordinal - 1]:
                raise ValueError('GUI actions require one START followed by one STOP')
            # Reserve before the native write wakeup. An uncertain enqueue is
            # cancelled, never replayed as a second operator action.
            self._gui_actions_sent = ordinal
            try:
                self._enqueue(self._frame('gui_action', ordinal=ordinal, action=action))
            except BaseException as primary:
                try:
                    self._fail('GUIActionEnqueueFailed')
                except BaseException:
                    primary.add_note('GUI action cancellation remains unconfirmed; owner retained')
                raise

    def request(self, mode='corpus', max_job_seconds=900):
        if getattr(self, '_serving_gui', False):
            raise RuntimeError('GUI serving conveys no training request capability')
        if mode not in ('corpus', 'fit') or type(max_job_seconds) is not int or not 1 <= max_job_seconds <= 900:
            raise ValueError('corpus/fit and integer job duration 1..900 required')
        with self._lock:
            self._refresh()
            if self._bot == 'SPOT' and mode != 'corpus':
                raise ValueError('SPOT research supports corpus only')
            if self._dead or self._cancelled or self._pending is not None or self._job_deadline is not None:
                raise RuntimeError('one live uncancelled request per run required')
            now = time.monotonic_ns()
            self._job_deadline = now + max_job_seconds * 1_000_000_000
            self._anchor(now)
            self._pending = mode
            if self._runtime_pid is not None:
                self._send_request()

    def _anchor(self, now):
        if self._stop_deadline is None:
            self._stop_deadline = now + 75_000_000_000

    def _frame(self, kind, **fields):
        return dict(kind=kind, schema_version=1, run_id=self._run_id,
                    target_pid=self._runtime_pid, request_id=self._request_id, **fields)

    def _enqueue(self, frame):
        self._outgoing.put_nowait(frame)
        self._wake.set()

    def _send_request(self):
        if self._pending not in self._allowed:
            self._fail('UnsupportedMode')
            return
        self._enqueue(self._frame('stop_budget', deadline_ns=self._stop_deadline))
        self._enqueue(self._frame('request', mode=self._pending, deadline_ns=self._job_deadline))
        self._pending = None
        self._state = 'requested'

    def cancel(self) -> None:
        with self._lock:
            if self._dead or self._cancelled:
                return
            self._cancelled = self._closing = True
            self._cancel_before_ready = self._runtime_pid is None
            self._anchor(time.monotonic_ns())
            self._state = 'cancelling'
            if self._runtime_pid is not None:
                self._enqueue(self._frame('cancel'))
            self._wake.set()  # Before READY the writer closes stdin: permanent EOF.

    def _fail(self, error):
        self._error = self._error or error
        self.cancel()

    def _pid_bound(self, pid):
        proc = self._proc
        if proc is None or proc.poll() is not None:
            return False
        job = getattr(proc, '_obsidian_tool_process_job', None)
        if os.name == 'nt':
            return job is not None and pid in job._active_process_ids()
        return pid == proc.pid

    def _accept(self, message):
        if message['run_id'] != self._run_id:
            raise ValueError('wrong run')
        kind = message['kind']
        if kind == 'ready':
            if time.monotonic_ns() >= self._startup_deadline:
                self._fail('StartupDeadlineExpired')
                raise ValueError('late ready')
            if self._runtime_pid is not None or not self._pid_bound(message['runtime_pid']):
                raise ValueError('unbound or replayed ready')
            if getattr(self, '_serving_gui', False) and message['allowed_modes'] != []:
                raise ValueError('serving GUI has no training modes')
            if self._bot == 'SPOT' and message['allowed_modes'] != ['corpus']:
                raise ValueError('SPOT child must advertise only corpus')
            self._runtime_pid = message['runtime_pid']
            self._allowed = tuple(message['allowed_modes'])
            self._state = 'cancelling' if self._cancelled else 'ready'
            if self._pending is not None and not self._cancelled:
                self._send_request()
            return
        if (kind != 'result' or self._runtime_pid is None
                or message['runtime_pid'] != self._runtime_pid
                or message['request_id'] != self._request_id
                or self._terminal is not None):
            raise ValueError('unbound, unsolicited or replayed result')
        state = message['state']
        if getattr(self, '_serving_gui', False):
            if self._allowed or self._pending is not None or self._job_deadline is not None:
                raise ValueError('serving cannot adopt a training request')
            if state == 'completed':
                if self._cancelled or self._state != 'ready' or message['resources_closed'] is not True:
                    raise ValueError('unbound serving completion')
            elif state == 'cancelled':
                if not self._cancelled or message['resources_closed'] is not True:
                    raise ValueError('unsolicited serving cancellation')
            elif state != 'cleanup_pending' or self._state == 'cleanup_pending':
                raise ValueError('unsupported or replayed serving result')
            if message['resources_closed']:
                self._terminal, self._state = state, 'awaiting_exit'
            else:
                self._state = state
            return
        if self._job_deadline is None and state in ('running', 'completed'):
            raise ValueError('job result without a request')
        if state == 'completed' and (self._cancelled or time.monotonic_ns() >= self._job_deadline):
            raise ValueError('late completion')
        if ((state == 'running' and self._state != 'requested')
                or (state == 'cleanup_pending' and self._state == 'cleanup_pending')):
            raise ValueError('replayed result')
        if message['resources_closed']:
            self._terminal = state
            self._state = 'awaiting_exit'
        else:
            self._state = state

    def _read(self):
        try:
            while True:
                raw = self._reader.next_frame(self._reader_stop)
                with self._lock:
                    if raw is None:
                        self._eof = not self._reader_stop.is_set()
                        if not self._reader_stop.is_set() and self._terminal is None:
                            self._fail('ControlEOF')
                        break
                    self._accept(self._decode(raw))
        except Exception:
            with self._lock:
                self._fail('ControlReadFailed')
        finally:
            with self._lock:
                self._reader_done.set()

    def _write(self):
        try:
            sent = 0
            while not self._reader_stop.is_set():
                self._wake.wait(.05)
                with self._lock:
                    if self._cancel_before_ready:
                        break
                    try:
                        frame = self._outgoing.get_nowait()
                    except queue.Empty:
                        self._wake.clear()
                        continue
                if sent >= 3:
                    raise ValueError('control write count exceeded')
                self._writer.send(frame)
                sent += 1
                if frame['kind'] == 'cancel':
                    break
        except Exception:
            with self._lock:
                self._fail('ControlWriteFailed')
        finally:
            # Sole write owner closes stdin; EOF cancels even on broken control.
            try:
                self._proc.stdin.close()
            except Exception:
                with self._lock:
                    self._error = self._error or 'ControlCloseFailed'
            finally:
                self._writer_done.set()

    def _watch(self):
        while True:
            time.sleep(.1)
            with self._lock:
                self._refresh()
                if self._dead:
                    return

    def _drain_unstarted_reader(self):
        """Only exact never-started Thread ownership permits a bounded fallback."""
        readers = [t for t in self._threads if t.name == 'research-parent-read']
        if readers and not (len(readers) == 1 and type(readers[0]) is _THREAD_TYPE
                and readers[0].ident is None and not readers[0].is_alive()
                and not readers[0]._started.is_set()):
            return
        identity = threading.get_ident()
        if self._fallback_reader_owner not in (None, identity):
            return
        self._fallback_reader_owner = identity
        deadline = time.monotonic() + .1
        class Bound:
            def is_set(self):
                return time.monotonic() >= deadline
            def wait(self, seconds):
                time.sleep(min(seconds, max(0., deadline - time.monotonic())))
        bound = Bound()
        try:
            for _ in range(4):
                raw = self._reader.next_frame(bound)
                if raw is None:
                    if not bound.is_set():
                        self._eof = True
                        self._reader_done.set()
                    return
                self._accept(self._decode(raw))
        except Exception:
            self._error = self._error or 'FallbackDrainFailed'
            self._reader_done.set()

    def _refresh(self):
        proc = self._proc
        if proc is None or self._dead:
            return
        try:
            exitcode = proc.poll()
            job = getattr(proc, '_obsidian_tool_process_job', None)
            if job is None and self._job is not None:
                job = self._job
            live = exitcode is None or (job is not None and job.has_live_processes() is not False)
            if os.name == 'nt' and job is None and self._gate_release_attempted:
                self._error = self._error or 'MissingProcessJob'
                return  # Unknown ownership never becomes fake completion.
            if live:
                now = time.monotonic_ns()
                if ((self._runtime_pid is None and now >= self._startup_deadline)
                        or (self._job_deadline is not None and now >= self._job_deadline)
                        or (self._stop_deadline is not None and now >= self._stop_deadline
                            and self._state not in ('running', 'awaiting_exit'))):
                    self._deadline_reason = self._deadline_reason or 'DeadlineExpired'
                    self.cancel()
                return
            # Drain the bounded final frame before deciding whether native closure was proved.
            if self._reader is not None and not self._reader_done.is_set():
                self._drain_unstarted_reader()
                if not self._reader_done.is_set():
                    return
            self._reader_stop.set()
            self._wake.set()
            if not self._writer_done.is_set():
                return
            if self._startup_gate is not None:
                self._startup_gate.close()
                self._startup_gate = None
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
            if job is not None:
                job.close()  # KILL_ON_CLOSE handle is released only after exact tree death.
                if getattr(proc, '_obsidian_tool_process_job', None) is job:
                    delattr(proc, '_obsidian_tool_process_job')
                self._job = None
            self._dead = True
            if self._terminal is not None and self._eof and exitcode == 0 and self._error is None:
                self._state = self._terminal
            else:
                self._state, self._error = 'unconfirmed', self._error or 'UnexpectedExit'
        except Exception:
            self._error = self._error or 'TreeObservationFailed'

    def snapshot(self) -> dict:
        with self._lock:
            self._refresh()
            retired = self._retired()
            return dict(state=self._state, bot=self._bot, run_id=self._run_id, runtime_pid=self._runtime_pid,
                resources_closed=retired and self._terminal is not None and self._eof and self._error is None,
                active=not retired, error_type=self._error or self._deadline_reason,
                job_deadline_ns=self._job_deadline, stop_deadline_ns=self._stop_deadline)

    @property
    def review_root(self) -> Path | None:
        with self._lock:
            self._refresh()
            if self._retired() and self._state == 'completed':
                return self._runtime_root / 'saved'
            return None

    def shutdown_complete(self) -> bool:
        with self._lock:
            self.cancel()
            self._refresh()
            return self._retired()
