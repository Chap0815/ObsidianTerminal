"""Owned private-pipe framing; no actor, finance or sender authority here."""
from __future__ import annotations
import errno
import os
import select
import stat
import sys
import threading

from research_control_protocol import MAX_FRAME_BYTES, encode_frame


def _close_owned_fd(endpoint):
    """Never repeat an uncertain native close against a possibly reused FD.

    After an interrupted/failed attempt, only EBADF discharges ownership. A
    still-open descriptor is unknown: it may be our pipe or a replacement.
    This is fail-closed bookkeeping, not identity proof under foreign FD races.
    """
    if not endpoint._own:
        return
    if endpoint._close_attempted:
        try:
            os.fstat(endpoint._fd)
        except OSError as error:
            if error.errno != errno.EBADF:
                raise
            endpoint._own = False
            return
        raise RuntimeError('private descriptor close outcome remains unknown')
    endpoint._close_attempted = True
    os.close(endpoint._fd)
    endpoint._own = False


def _pipe_handle(fd):
    if type(fd) is not int or fd < 0:
        raise ValueError('nonnegative descriptor required')
    if os.name == 'nt':
        import ctypes
        import msvcrt
        from ctypes import wintypes
        handle = msvcrt.get_osfhandle(fd)
        kernel = ctypes.WinDLL('kernel32', use_last_error=True)
        kernel.GetFileType.argtypes = [wintypes.HANDLE]
        kernel.GetFileType.restype = wintypes.DWORD
        if kernel.GetFileType(handle) != 3:  # FILE_TYPE_PIPE
            raise ValueError('private pipe descriptor required')
        return kernel, handle
    if not stat.S_ISFIFO(os.fstat(fd).st_mode):
        raise ValueError('private pipe descriptor required')
    return None, fd


class PipeReader:
    """One reader only; never close its descriptor from another read thread.

    Windows peeks available bytes before each read. This is not a hard native
    I/O deadline: synchronous Windows handles retain platform limitations.
    """
    def __init__(self, fd, *, own_fd=False):
        self._kernel, self._handle = _pipe_handle(fd)
        self._fd, self._own = fd, own_fd
        self._buffer = bytearray()
        self._closed = False
        self._close_attempted = False
        self._reader_thread = None
        if self._kernel is not None:
            import ctypes
            from ctypes import wintypes
            self._kernel.PeekNamedPipe.argtypes = [wintypes.HANDLE, ctypes.c_void_p,
                wintypes.DWORD, ctypes.c_void_p, ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p]
            self._kernel.PeekNamedPipe.restype = wintypes.BOOL

    def _available(self):
        if self._kernel is None:
            return MAX_FRAME_BYTES if select.select([self._fd], [], [], 0)[0] else 0
        import ctypes
        from ctypes import wintypes
        count = wintypes.DWORD()
        if not self._kernel.PeekNamedPipe(self._handle, None, 0, None, ctypes.byref(count), None):
            error = ctypes.get_last_error()
            if error in (109, 232):  # BROKEN_PIPE / NO_DATA
                return -1
            raise ctypes.WinError(error)
        return int(count.value)

    def next_frame(self, stop_event):
        identity = threading.current_thread()
        if self._reader_thread is None:
            self._reader_thread = identity
        if identity is not self._reader_thread:
            raise RuntimeError('one private pipe reader thread required')
        while not self._closed and not stop_event.is_set():
            end = self._buffer.find(b'\n')
            if end >= 0:
                frame = bytes(self._buffer[:end+1])
                del self._buffer[:end+1]
                return frame
            if len(self._buffer) >= MAX_FRAME_BYTES:
                raise ValueError('private frame exceeds byte bound')
            available = self._available()
            if available < 0:
                if self._buffer:
                    raise ValueError('private pipe EOF inside frame')
                return None
            if available:
                data = os.read(self._fd, min(available, MAX_FRAME_BYTES-len(self._buffer)))
                if not data:
                    if self._buffer:
                        raise ValueError('private pipe EOF inside frame')
                    return None
                self._buffer.extend(data)
            else:
                stop_event.wait(.025)
        return None

    def close(self):
        self._closed = True
        _close_owned_fd(self)


class PipeWriter:
    def __init__(self, fd, *, own_fd=False):
        _pipe_handle(fd)
        self._fd, self._own = fd, own_fd
        self._lock = threading.Lock()
        self._closed = False
        self._close_attempted = False

    def send(self, message):
        payload = encode_frame(message)
        with self._lock:
            if self._closed:
                raise BrokenPipeError('private writer closed')
            view = memoryview(payload)
            while view:
                count = os.write(self._fd, view)
                if count <= 0:
                    raise BrokenPipeError('private write unconfirmed')
                view = view[count:]

    def close(self):
        with self._lock:
            self._closed = True
            _close_owned_fd(self)


class _OwnedServingFD:
    """A raw pre-endpoint descriptor obeys the existing no-repeat-close rule."""
    def __init__(self, fd):
        self._fd, self._own, self._close_attempted = fd, True, False

    def close(self):
        _close_owned_fd(self)


def _close_serving_owners(owners, primary=None):
    first = None
    for owner in owners:
        if owner is None:
            continue
        try:
            owner.close()
        except BaseException as error:
            if first is None:
                first = error
    if first is not None:
        if primary is not None:
            primary.add_note('Research pipe cleanup remains unconfirmed; owned resources retained')
        else:
            raise RuntimeError('Research pipe cleanup remains unconfirmed') from first


class ServingSpawn:
    """One direct Windows child and exactly two internally created pipe ends.

    This is an owned spawn resource, not another process manager. BotProcess
    publishes its Popen before gate release and retains this object on failure.
    The original generic gated wrapper and stdout reader are not involved.
    """
    def __init__(self):
        self.proc = None
        self.job = None
        self.gate = None
        self.reader = self.writer = None
        self._fds = []
        self._child_ends = []
        self.release_attempted = False
        self.product_release_attempted = False
        self.closed_confirmed = False
        self.attached = False
        try:
            if os.name != 'nt':
                raise RuntimeError('research serving requires Windows containment')
            from bot_utils.subprocess_capture import _new_process_job, _WindowsStartGate
            self.job = _new_process_job()
            if self.job is None:
                raise RuntimeError('research serving Job unavailable')
            self.gate = _WindowsStartGate()
            child_read, parent_write = os.pipe()
            child_read, parent_write = _OwnedServingFD(child_read), _OwnedServingFD(parent_write)
            self._fds.extend((child_read, parent_write))
            parent_read, child_write = os.pipe()
            parent_read, child_write = _OwnedServingFD(parent_read), _OwnedServingFD(child_write)
            self._fds.extend((parent_read, child_write))
            for owned in self._fds:
                os.set_inheritable(owned._fd, False)
                _pipe_handle(owned._fd)
            self._child_ends = [child_read, child_write]
            self.reader = PipeReader(parent_read._fd, own_fd=True)
            parent_read._own = False  # The endpoint owns this exact descriptor now.
            self.writer = PipeWriter(parent_write._fd, own_fd=True)
            parent_write._own = False
        except BaseException as primary:
            primary._research_serving_owner = self
            try:
                self.close_unspawned()
            except BaseException:
                primary.add_note('Research construction cleanup remains retained on exception/owner')
            raise

    def spawn(self, executable, worker, runtime_root, run_id, request_id, kwargs):
        import msvcrt
        import subprocess
        from pathlib import Path
        if self.proc is not None or self.release_attempted or len(self._child_ends) != 2:
            raise RuntimeError('one original serving spawn required')
        prepared = dict(kwargs)
        if prepared.get('shell') or prepared.get('close_fds') is False:
            raise ValueError('closed direct serving spawn required')
        info = prepared.get('startupinfo')
        info = subprocess.STARTUPINFO() if info is None else info.copy()
        attrs = dict(info.lpAttributeList or {})
        if attrs.get('handle_list'):
            raise ValueError('foreign handle lists are not supported')
        handles = [msvcrt.get_osfhandle(owned._fd) for owned in self._child_ends]
        attrs['handle_list'] = [self.gate.handle_value, *handles]
        info.lpAttributeList = attrs
        prepared.update(startupinfo=info, close_fds=True, stdin=subprocess.DEVNULL)
        # Original Windows venv launchers create a second process before our
        # gate. Start this process's REAL interpreter at the gate instead and
        # preserve exactly its selected venv using CPython's own redirector
        # contract (3.12 launcher.c1855 / getpath.py264). No PID is rewritten.
        selected = Path(executable).resolve(strict=True)
        if selected != Path(sys.executable).resolve(strict=True):
            raise ValueError('serving child must use its GUI owner interpreter environment')
        base = Path(sys._base_executable).resolve(strict=True)
        if selected.name.lower() != 'python.exe' or base.name.lower() != 'python.exe':
            raise ValueError('explicit console interpreter required for private pipes')
        env = dict(prepared.get('env', os.environ))
        env.pop('PYTHONEXECUTABLE', None)
        env.pop('__PYVENV_LAUNCHER__', None)
        if base != selected:
            env['__PYVENV_LAUNCHER__'] = str(selected)
        prepared['env'] = env
        argv = [str(base), '-I', '-B', '-X', 'utf8', str(worker),
                '--runtime-root', str(runtime_root), '--run-id', run_id,
                '--request-id', request_id, '--serving-bot',
                '--startup-gate', str(self.gate.handle_value),
                '--control-read-handle', str(handles[0]),
                '--control-write-handle', str(handles[1])]
        primary = None
        try:
            for owned in self._child_ends:
                os.set_inheritable(owned._fd, True)
            self.proc = subprocess.Popen(argv, **prepared)
        except BaseException as error:
            primary = error
            raise
        finally:
            # Parent ends never became inheritable. No parent duplicate of a
            # child end may survive a successful spawn and mask EOF.
            # close() itself enforces first attempt / unknown / EBADF. Never
            # retry os.close on an integer which may already have been reused.
            first = None
            for owned in self._child_ends:
                if owned._own and not owned._close_attempted:
                    try:
                        os.set_inheritable(owned._fd, False)
                    except BaseException as error:
                        if first is None:
                            first = error
                try:
                    owned.close()
                except BaseException as error:
                    if first is None:
                        first = error
            self._child_ends = [owned for owned in self._child_ends if owned._own]
            if first is not None:
                if primary is not None:
                    primary.add_note('Research child-end cleanup unconfirmed; ownership retained')
                else:
                    raise RuntimeError('Research child-end cleanup unconfirmed') from first
        return self.proc

    def release(self):
        if self.proc is None or self.gate is None or self.release_attempted:
            raise RuntimeError('unreleased owned child required')
        self.gate.disable_inheritance()
        self.job.assign(self.proc)
        self.attached = True
        setattr(self.proc, '_obsidian_tool_process_job', self.job)
        if self.proc.pid not in self.job._active_process_ids():
            raise RuntimeError('actual serving child is not in its owned Job')
        self.release_attempted = True
        self.gate.signal()
        self.gate.close()
        self.gate = None

    def cancel(self):
        # Before product release, EOF is a complete bootstrap cancellation.
        # Afterwards the original run-bound shutdown channel remains required.
        if self.writer is not None:
            self.writer.close()

    def peer_current(self, pid):
        """Runtime may be the venv redirector's child, never a rewritten Popen."""
        return (type(pid) is int and pid > 0 and pid != os.getpid()
            and self.proc is not None and self.proc.poll() is None
            and self.job is not None and pid in self.job._active_process_ids())

    def abort_unreleased(self):
        if self.release_attempted:
            raise RuntimeError('released serving child requires cooperative stop')
        if self.proc is None:
            self.close_unspawned()
            return True
        from launcher.tool_processes import stop_tool_processes
        stop_tool_processes([self.proc])  # Source proves no actor passed the unopened gate.
        if self.proc.poll() is None:
            return False
        if self.attached and getattr(self.proc, '_obsidian_tool_process_job', None) is None:
            # Existing rollback closed the proven-empty Job itself.
            self.job = None
            _close_serving_owners((*self._fds, self.reader, self.writer, self.gate))
            self.gate = None
            self.closed_confirmed = True
            return True
        return self.close_dead()

    def close_unspawned(self):
        if self.proc is not None:
            raise RuntimeError('spawned serving ownership must remain retained')
        _close_serving_owners((*self._fds, self.reader, self.writer, self.gate))
        if self.job is not None:
            self.job.close()
        self.gate = self.job = None
        self.closed_confirmed = True

    def close_dead(self):
        if self.closed_confirmed:
            return True
        if (self.proc is None or self.proc.poll() is None
                or self.job is None or self.job.has_live_processes() is not False):
            return False
        _close_serving_owners((*self._fds, self.reader, self.writer, self.gate))
        self.job.close()
        self.gate = None
        self.job = None
        self.closed_confirmed = True
        return True


def wait_serving_gate(handle):
    """The direct child waits before configuring paths or importing products."""
    if os.name != 'nt' or type(handle) is not int or handle <= 0:
        raise ValueError('owned Windows startup gate required')
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    result = kernel.WaitForSingleObject(handle, 180000)
    closed = kernel.CloseHandle(handle)
    if result != 0 or not closed:
        raise RuntimeError('serving startup gate did not release cleanly')


def open_serving_child_endpoint(read_handle, write_handle):
    """Private handles only; no changes to CRT/stdin/stdout/stderr."""
    if (os.name != 'nt' or type(read_handle) is not int or type(write_handle) is not int
            or read_handle <= 0 or write_handle <= 0 or read_handle == write_handle):
        raise ValueError('two distinct owned private pipe handles required')
    import msvcrt
    read_fd = write_fd = reader = writer = None
    try:
        read_fd = _OwnedServingFD(msvcrt.open_osfhandle(read_handle, os.O_RDONLY | os.O_BINARY))
        write_fd = _OwnedServingFD(msvcrt.open_osfhandle(write_handle, os.O_WRONLY | os.O_BINARY))
        os.set_inheritable(read_fd._fd, False)
        os.set_inheritable(write_fd._fd, False)
        reader = PipeReader(read_fd._fd, own_fd=True)
        read_fd._own = False
        writer = PipeWriter(write_fd._fd, own_fd=True)
        write_fd._own = False
        return reader, writer
    except BaseException as primary:
        primary._research_serving_pipe_owners = (read_fd, write_fd, reader, writer)
        _close_serving_owners(primary._research_serving_pipe_owners, primary)
        raise


def handoff_serving_reader(reader):
    """Transfer unread bytes after the bootstrap thread's final frame read."""
    if reader._closed or reader._reader_thread is not threading.current_thread():
        raise RuntimeError('serving reader handoff requires the active reader thread')
    owned = _OwnedServingFD(os.dup(reader._fd))
    try:
        os.set_inheritable(owned._fd, False)
        result = PipeReader(owned._fd, own_fd=True)
        result._buffer, reader._buffer = reader._buffer, result._buffer
        reader._closed = True
        owned._own = False
        return result
    except BaseException as primary:
        primary._research_serving_pipe_owners = (owned,)
        _close_serving_owners((owned,), primary)
        raise


def open_child_endpoint():
    """Reserve original stdout for frames; all application output goes stderr.

    Call before backend imports. The saved writer is noninheritable. Redirect
    both CRT fd1 and the Windows standard handle before native code loads.
    """
    reader = PipeReader(sys.stdin.fileno())
    _pipe_handle(sys.stdout.fileno())
    private = None
    try:
        sys.stdout.flush()
        private = os.dup(sys.stdout.fileno())
        os.set_inheritable(private, False)
        os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
        if os.name == 'nt':
            import ctypes
            import msvcrt
            from ctypes import wintypes
            kernel = ctypes.WinDLL('kernel32', use_last_error=True)
            kernel.SetStdHandle.argtypes = [wintypes.DWORD, wintypes.HANDLE]
            kernel.SetStdHandle.restype = wintypes.BOOL
            if not kernel.SetStdHandle(wintypes.DWORD(-11), msvcrt.get_osfhandle(sys.stderr.fileno())):
                raise ctypes.WinError(ctypes.get_last_error())
        return reader, PipeWriter(private, own_fd=True)
    except BaseException:
        if private is not None:
            os.close(private)
        raise
