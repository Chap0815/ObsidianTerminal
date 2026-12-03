"""Observed offline training jobs with an OS lease and independent heartbeats.

A heartbeat proves that this observer ran, never that fitting made progress.
Export commitment and process exit are separate facts. All status is advisory.
"""
from __future__ import annotations

from datetime import datetime, timezone
import errno
import hashlib
import json
import os
from pathlib import Path
import stat
import threading
import time

from trading.file_paths import checked_path, io_path

HEARTBEAT_SECONDS = 2.0
FRESHNESS_SECONDS = 15.0
JOIN_SECONDS = 2.0
MAX_STATUS_BYTES = 8192
_FILE = "capture_training_job.json"
_FLAGS = {"research_only": True, "promotion_eligible": False, "runtime_model_changed": False}
_HISTORY_FIELDS = {"job_id", "mode", "finished_utc", "report_sha256", "export_sha256",
    "accepted_campaigns", "training_state"}
_FIELDS = {"schema_version", "producer", "job_id", "mode", "state", "stage",
    "owner_pid", "owner_creation_filetime", "started_utc", "updated_utc", "finished_utc",
    "heartbeat_monotonic_ns", "export_committed", "report_sha256", "export_sha256",
    "accepted_campaigns", "training_state", "last_successful_export", "observer_exit_code", *_FLAGS}
_TERMINAL = {"completed", "not_ready", "failed", "interrupted"}


class CaptureTrainingJobBusy(RuntimeError):
    """Another job owns this status namespace; no new evaluator was started."""


def _utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _clock_ns():
    return time.monotonic_ns()


def _hex(value):
    return type(value) is str and len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _utc(value):
    if type(value) is not str or not value.endswith("Z") or len(value) > 32:
        raise ValueError("invalid job UTC time")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise ValueError("invalid job UTC time")
    if parsed.isoformat(timespec="microseconds").replace("+00:00", "Z") != value:
        raise ValueError("noncanonical job UTC time")
    return parsed


def _count(value):
    if type(value) is not int or not 0 <= value <= 100_000:
        raise ValueError("invalid job campaign count")


def _history(value):
    if value is None:
        return
    if type(value) is not dict or set(value) != _HISTORY_FIELDS:
        raise ValueError("invalid job export history")
    for name in ("job_id", "report_sha256", "export_sha256"):
        if not _hex(value[name]):
            raise ValueError("invalid job history identity")
    _utc(value["finished_utc"])
    _count(value["accepted_campaigns"])
    if (value["mode"], value["training_state"]) not in {("corpus", "not_requested"), ("fit", "fitted")}:
        raise ValueError("job history is not a successful export")


def _validate(value):
    if (type(value) is not dict or set(value) != _FIELDS
            or type(value["schema_version"]) is not int or value["schema_version"] != 1
            or value["producer"] != "capture_research_training_job_v1"):
        raise ValueError("invalid capture training job schema")
    for key, expected in _FLAGS.items():
        if type(value[key]) is not bool or value[key] is not expected:
            raise ValueError("invalid capture training job scope")
    if not _hex(value["job_id"]) or value["mode"] not in ("corpus", "fit"):
        raise ValueError("invalid capture training job identity")
    if value["state"] not in {"processing", *_TERMINAL} or value["stage"] not in ("processing", "exporting", "terminal"):
        raise ValueError("invalid capture training lifecycle")
    for name, maximum in (("owner_pid", 2**32 - 1), ("owner_creation_filetime", 2**64 - 1)):
        if type(value[name]) is not int or not 1 <= value[name] <= maximum:
            raise ValueError("invalid native job owner")
    if type(value["heartbeat_monotonic_ns"]) is not int or not 0 <= value["heartbeat_monotonic_ns"] < 2**63:
        raise ValueError("invalid job monotonic heartbeat")
    _utc(value["started_utc"])
    _utc(value["updated_utc"])
    if value["state"] == "processing":
        if value["stage"] == "terminal" or value["finished_utc"] is not None:
            raise ValueError("processing job claims termination")
    else:
        if value["stage"] != "terminal" or value["finished_utc"] is None:
            raise ValueError("terminal job is incomplete")
        _utc(value["finished_utc"])
    if type(value["export_committed"]) is not bool or value["observer_exit_code"] is not None:
        raise ValueError("self-reported job cannot confirm its process exit")
    if value["export_committed"]:
        if value["state"] not in ("completed", "not_ready"):
            raise ValueError("failed job cannot claim a committed export")
        for name in ("report_sha256", "export_sha256"):
            if not _hex(value[name]):
                raise ValueError("missing committed job export identity")
        _count(value["accepted_campaigns"])
        pair = (value["mode"], value["training_state"])
        if value["state"] == "completed" and pair not in {("corpus", "not_requested"), ("fit", "fitted")}:
            raise ValueError("completed job result differs from mode")
        if value["state"] == "not_ready" and pair != ("fit", "not_ready"):
            raise ValueError("invalid not-ready job result")
    elif (value["state"] in ("completed", "not_ready")
            or any(value[key] is not None for key in ("report_sha256", "export_sha256", "accepted_campaigns", "training_state"))):
        raise ValueError("uncommitted job claims result metadata")
    _history(value["last_successful_export"])
    if value["state"] == "completed":
        expected = {key: value[key] for key in _HISTORY_FIELDS}
        if value["last_successful_export"] != expected:
            raise ValueError("completed export differs from its history")
    return value


def _process_info(pid):
    """Observe one Windows process through one retained native handle."""
    unknown = {"state": "unknown", "creation_filetime": None, "exit_code": None}
    if os.name != "nt" or type(pid) is not int or not 1 <= pid <= 2**32 - 1:
        return unknown
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.GetProcessTimes.argtypes = (wintypes.HANDLE, *(ctypes.POINTER(wintypes.FILETIME),) * 4)
    kernel.GetProcessTimes.restype = wintypes.BOOL
    kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
    kernel.GetExitCodeProcess.restype = wintypes.BOOL
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel.CloseHandle.restype = wintypes.BOOL
    handle = kernel.OpenProcess(0x00100000 | 0x1000, False, pid)
    if not handle:
        return {**unknown, "state": "dead"} if ctypes.get_last_error() == 87 else unknown
    result = unknown
    try:
        created, exited, kernel_time, user_time = (wintypes.FILETIME() for _ in range(4))
        if kernel.GetProcessTimes(handle, ctypes.byref(created), ctypes.byref(exited),
                ctypes.byref(kernel_time), ctypes.byref(user_time)):
            birth = (int(created.dwHighDateTime) << 32) | int(created.dwLowDateTime)
            wait, code = kernel.WaitForSingleObject(handle, 0), wintypes.DWORD()
            if kernel.GetExitCodeProcess(handle, ctypes.byref(code)) and birth > 0:
                if wait == 0:
                    result = {"state": "dead", "creation_filetime": birth, "exit_code": int(code.value)}
                elif wait == 258 and code.value == 259:
                    result = {"state": "live", "creation_filetime": birth, "exit_code": None}
    except (OSError, ValueError, OverflowError):
        result = unknown
    finally:
        if not kernel.CloseHandle(handle):
            result = unknown
    return result


def _probe_process(pid, creation_filetime):
    result = _process_info(pid)
    if result["creation_filetime"] is not None and result["creation_filetime"] != creation_filetime:
        return {**result, "state": "reused", "exit_code": None}
    return result


def _local_root(root):
    path = checked_path(root, label="local training status root")
    if os.name != "nt":
        raise OSError("native capture training job observation requires Windows")
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetDriveTypeW.argtypes = (wintypes.LPCWSTR,)
    kernel.GetDriveTypeW.restype = wintypes.UINT
    if str(path).startswith("\\\\") or kernel.GetDriveTypeW(path.anchor) not in (2, 3, 6):
        raise ValueError("training status requires a local filesystem")
    return path


def _within(path, directory):
    try:
        path.relative_to(directory)
        return True
    except ValueError:
        return False


def validate_capture_training_status_root(root, *, phase2_output, dataset_path, workspace, registry_root=None):
    """Allow the real UI root, but protect all supplied research evidence."""
    root = _local_root(root)
    data = checked_path(root / "data", label="training status data namespace")
    original = checked_path(phase2_output, label="training job phase2 export")
    protected = [checked_path(dataset_path, label="training job dataset"),
        checked_path(workspace, label="training job workspace"),
        checked_path(original.with_name(original.name + ".research"), label="training job publication")]
    if registry_root is not None:
        protected.append(checked_path(registry_root, label="training job registry"))
    if (any(_within(data, item) or _within(item, data) for item in protected)
            or _within(original, data)):
        raise ValueError("training status data namespace overlaps research evidence")
    return root


def validate_original_training_status_root(root, *, segments, output, registry_root=None,
                                          artifact_contract=None):
    """Protect original receipts and exclusive exports from advisory UI writes."""
    root = _local_root(root)
    if type(segments) not in (list, tuple) or not 1 <= len(segments) <= 128:
        raise ValueError("original training status needs bounded explicit receipt paths")
    data = checked_path(root / "data", label="original training status data")
    protected = [checked_path(path, label="original training receipt") for path in segments]
    protected.append(checked_path(output, label="original training export"))
    if registry_root is not None:
        protected.append(checked_path(registry_root, label="original training registry"))
    if artifact_contract is not None:
        protected.append(checked_path(artifact_contract, label="original training contract"))
    if any(_within(data, path) or _within(path, data) for path in protected):
        raise ValueError("original training status overlaps receipt, export, registry or contract evidence")
    return root


def _read_raw(root):
    from trading.training_status import _read_bounded_status
    return _validate(_read_bounded_status(root, _FILE))


def _owner(value):
    return value["job_id"], value["owner_pid"], value["owner_creation_filetime"]


def _lease_open(root):
    from trading.training_status import _status_path, _file_info, _identity, _check_chain
    path, chain = _status_path(root, _FILE)
    lease = path.with_suffix(".lock")
    _check_chain(chain)
    try:
        descriptor = os.open(io_path(lease), os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        before = None
    except FileExistsError:
        before = _file_info(lease)
        descriptor = os.open(io_path(lease), os.O_RDWR)
    try:
        opened = os.fstat(descriptor)
        after = _file_info(lease)
        if (not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1 or opened.st_size > 513
                or _identity(after) != _identity(opened)
                or (before is not None and _identity(before) != _identity(opened))):
            raise ValueError("capture training lease changed")
        import msvcrt
        os.lseek(descriptor, 0, os.SEEK_SET)
        try:
            msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        except OSError as error:
            if error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise CaptureTrainingJobBusy("capture training status namespace is busy") from None
            raise
        _check_chain(chain)
        if _identity(_file_info(lease)) != _identity(opened):
            raise ValueError("capture training lease changed after acquisition")
        return descriptor, chain
    except BaseException:
        os.close(descriptor)
        raise


def _packet(descriptor):
    """Read only the unlocked suffix of an already opened lease file."""
    before = os.fstat(descriptor)
    if not 1 < before.st_size <= 513 or before.st_nlink != 1 or not stat.S_ISREG(before.st_mode):
        raise ValueError("invalid training lease owner packet size")
    os.lseek(descriptor, 1, os.SEEK_SET)
    raw = os.read(descriptor, 513)
    after = os.fstat(descriptor)
    if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
            != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
            or len(raw) != before.st_size - 1):
        raise ValueError("training lease owner packet changed")
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate training lease owner field")
            result[key] = value
        return result
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    if (type(value) is not dict or set(value) != {"job_id", "pid", "creation_filetime"}
            or not _hex(value["job_id"]) or type(value["pid"]) is not int
            or not 1 <= value["pid"] <= 2**32 - 1
            or type(value["creation_filetime"]) is not int
            or not 1 <= value["creation_filetime"] <= 2**64 - 1):
        raise ValueError("invalid training lease owner packet")
    return value["job_id"], value["pid"], value["creation_filetime"]


def _lease_held(root, expected_owner=None):
    from trading.training_status import _status_path, _file_info, _identity, _check_chain
    descriptor, acquired = None, False
    try:
        path, chain = _status_path(root, _FILE)
        path = path.with_suffix(".lock")
        before = _file_info(path)
        descriptor = os.open(io_path(path), os.O_RDWR)
        opened = os.fstat(descriptor)
        if opened.st_size > 513 or _identity(opened) != _identity(before) or opened.st_nlink != 1:
            return None
        import msvcrt
        os.lseek(descriptor, 0, os.SEEK_SET)
        try:
            msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        except OSError as error:
            if error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                packet = _packet(descriptor)
                _check_chain(chain)
                if _identity(_file_info(path)) != _identity(os.fstat(descriptor)):
                    return None
                return True if expected_owner is None or packet == expected_owner else None
            return None
        acquired = True
        _check_chain(chain)
        return False if _identity(_file_info(path)) == _identity(opened) else None
    except FileNotFoundError:
        return False
    except (OSError, ValueError):
        return None
    finally:
        if descriptor is not None:
            if acquired:
                import msvcrt
                try:
                    os.lseek(descriptor, 0, os.SEEK_SET)
                    msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
                finally:
                    os.close(descriptor)
            else:
                os.close(descriptor)


def _empty(state="unknown"):
    return {"schema_version": 1, "state": state, "observation": "not_run" if state == "not_run" else "unknown",
        "unavailable": True, "job_id": None, "mode": None, "stage": None,
        "started_utc": None, "updated_utc": None, "finished_utc": None,
        "owner_verified": False, "freshness_known": False, "heartbeat_age_seconds": None,
        "lease_held": None, "export_committed": False, "report_sha256": None,
        "export_sha256": None, "accepted_campaigns": None, "training_state": None,
        "observer_exit_code": None, "last_successful_export": None, **_FLAGS}


def read_capture_training_job(root):
    """Observe status without restarting jobs or refreshing their heartbeat."""
    try:
        _local_root(root)
        raw = _read_raw(root)
    except FileNotFoundError:
        return _empty("not_run")
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        return _empty()
    result = {**_empty(), **{key: raw[key] for key in (
        "state", "job_id", "mode", "stage", "started_utc", "updated_utc", "finished_utc",
        "export_committed", "report_sha256", "export_sha256", "accepted_campaigns",
        "training_state", "last_successful_export")}, "unavailable": False}
    try:
        process = _probe_process(raw["owner_pid"], raw["owner_creation_filetime"])
        lease = _lease_held(root, _owner(raw))
        result["lease_held"] = lease
        matched = process["creation_filetime"] == raw["owner_creation_filetime"]
        result["owner_verified"] = matched and process["state"] in ("live", "dead")
        if matched and process["state"] == "dead":
            result["observer_exit_code"] = process["exit_code"]
        if raw["state"] in _TERMINAL:
            result["observation"] = "terminal"
            return result
        if process["state"] in ("dead", "reused"):
            result.update(state="interrupted", observation=process["state"])
            return result
        if process["state"] != "live" or not matched:
            result.update(state="unknown", observation="unknown", unavailable=True)
            return result
        now = _clock_ns()
        if type(now) is not int or now < raw["heartbeat_monotonic_ns"]:
            result.update(state="unknown", observation="unknown", unavailable=True)
            return result
        age = (now - raw["heartbeat_monotonic_ns"]) / 1_000_000_000
        result.update(freshness_known=True, heartbeat_age_seconds=age)
        if lease is True and age <= FRESHNESS_SECONDS:
            if _read_raw(root) == raw:
                result["observation"] = "live"
            else:
                result.update(state="unknown", observation="unknown", unavailable=True)
        else:
            result.update(state="unknown", observation="stale" if lease is False or age > FRESHNESS_SECONDS else "unknown",
                unavailable=True)
        return result
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        result.update(state="unknown", observation="unknown", unavailable=True)
        return result


class CaptureTrainingJob:
    """One leased job; its worker owns publication and final lease release."""
    def __init__(self, root, mode):
        if type(mode) is not str or mode not in ("corpus", "fit"):
            raise ValueError("capture training job mode must be corpus or fit")
        self.root = _local_root(root)
        self._descriptor, self._chain = _lease_open(self.root)
        try:
            try:
                previous = _read_raw(self.root)
            except FileNotFoundError:
                previous = None
            process = _process_info(os.getpid())
            if process["state"] != "live" or process["creation_filetime"] is None:
                raise OSError("native training job owner could not be established")
            now = _utc_now()
            self._value = dict(schema_version=1, producer="capture_research_training_job_v1",
                job_id=hashlib.sha256(os.urandom(32)).hexdigest(), mode=mode,
                state="processing", stage="processing", owner_pid=os.getpid(),
                owner_creation_filetime=process["creation_filetime"], started_utc=now, updated_utc=now,
                finished_utc=None, heartbeat_monotonic_ns=_clock_ns(), export_committed=False,
                report_sha256=None, export_sha256=None, accepted_campaigns=None, training_state=None,
                last_successful_export=previous["last_successful_export"] if previous else None,
                observer_exit_code=None, **_FLAGS)
            _validate(self._value)
            self._expected = _owner(previous) if previous else None
            self._mutex, self._wake, self._stop, self._initial = threading.Lock(), threading.Event(), threading.Event(), threading.Event()
            self._cancelled, self._writer_claimed = False, False
            self._terminal_published = False
            packet = json.dumps(dict(job_id=self._value["job_id"], pid=self._value["owner_pid"],
                creation_filetime=self._value["owner_creation_filetime"]), separators=(",", ":"), sort_keys=True).encode("utf-8")
            if len(packet) > 512:
                raise ValueError("training lease owner packet byte limit")
            os.lseek(self._descriptor, 0, os.SEEK_SET)
            written = os.write(self._descriptor, b"\0" + packet)
            if written != len(packet) + 1:
                raise OSError("short training lease owner write")
            os.ftruncate(self._descriptor, written)
            os.fsync(self._descriptor)
            if _packet(self._descriptor) != _owner(self._value):
                raise ValueError("training lease owner write changed")
            self._thread = threading.Thread(target=self._run, name="capture-training-heartbeat", daemon=True)
            self._thread.start()
            self._initial.wait(JOIN_SECONDS)
        except BaseException as original_error:
            thread = getattr(self, "_thread", None)
            mutex = getattr(self, "_mutex", None)
            descriptor, claimed = None, False
            if mutex is not None:
                try:
                    finished = _utc_now()
                except BaseException:
                    finished = None
                with mutex:
                    self._cancelled = True
                    self._stop.set()
                    self._wake.set()
                    if finished is not None and self._value["state"] == "processing":
                        self._value.update(state="interrupted" if not isinstance(original_error, Exception) else "failed",
                            stage="terminal", finished_utc=finished)
                    claimed = self._writer_claimed
                    if not claimed:
                        descriptor, self._descriptor = self._descriptor, None
            else:
                descriptor, self._descriptor = self._descriptor, None
            if descriptor is not None:
                try:
                    os.close(descriptor)
                except OSError:
                    pass
            if claimed and thread is not None and thread.ident is not None:
                try:
                    thread.join(JOIN_SECONDS)
                except BaseException:
                    pass
            raise

    def _publish(self, value):
        from trading.training_status import _status_path, _file_info, _check_chain
        from bot_utils.atomic_publish import atomic_write_bytes
        path, _chain = _status_path(self.root, _FILE)
        _check_chain(self._chain)
        if _packet(self._descriptor) != _owner(value):
            raise ValueError("training lease owner generation changed")
        try:
            actual = _owner(_read_raw(self.root))
        except FileNotFoundError:
            actual = None
        if actual != self._expected and actual != _owner(value):
            raise ValueError("training job generation changed")
        if actual is None and self._expected is not None:
            raise ValueError("training job status disappeared")
        if io_path(path).exists():
            _file_info(path)
        _validate(value)
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        if len(raw) > MAX_STATUS_BYTES:
            raise ValueError("capture training status byte limit")
        atomic_write_bytes(path, raw)
        _check_chain(self._chain)
        if _read_raw(self.root) != value:
            raise ValueError("capture training status publication changed")
        if _packet(self._descriptor) != _owner(value):
            raise ValueError("training lease owner changed during publication")
        self._expected = _owner(value)

    def _run(self):
        # Native Thread.start can be interrupted after OS dispatch but before
        # the bootstrap has published ident. Claim ownership atomically with
        # constructor cancellation; a pending cancelled worker performs no I/O.
        with self._mutex:
            if self._cancelled:
                return
            self._writer_claimed = True
        try:
            while True:
                with self._mutex:
                    value = {**self._value, "updated_utc": _utc_now(), "heartbeat_monotonic_ns": _clock_ns()}
                try:
                    self._publish(value)
                    if value["state"] in _TERMINAL:
                        self._terminal_published = True
                except Exception:
                    self._terminal_published = False
                finally:
                    self._initial.set()
                if self._stop.is_set():
                    # A terminal update may have arrived during the write.
                    with self._mutex:
                        changed = _owner(value) != _owner(self._value) or value["state"] != self._value["state"]
                    if not changed:
                        break
                    continue
                self._wake.wait(HEARTBEAT_SECONDS)
                self._wake.clear()
        finally:
            # Never release this OS lease while the heartbeat writer is alive.
            descriptor, self._descriptor = self._descriptor, None
            if descriptor is not None:
                import msvcrt
                try:
                    if _packet(descriptor) != _owner(self._value):
                        self._terminal_published = False
                except Exception:
                    self._terminal_published = False
                try:
                    os.lseek(descriptor, 0, os.SEEK_SET)
                    msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
                except OSError:
                    self._terminal_published = False
                finally:
                    os.close(descriptor)

    def stage_exporting(self):
        with self._mutex:
            if self._value["state"] == "processing":
                self._value["stage"] = "exporting"
        self._wake.set()

    def commit_export(self, *, training_state, report_sha256, export_sha256, accepted_campaigns):
        if training_state not in ("not_requested", "not_ready", "fitted"):
            raise ValueError("invalid capture training result state")
        with self._mutex:
            if self._value["state"] != "processing":
                raise ValueError("capture training job is already terminal")
            value = {**self._value, "state": "not_ready" if training_state == "not_ready" else "completed",
                "stage": "terminal", "finished_utc": _utc_now(), "export_committed": True,
                "training_state": training_state, "report_sha256": report_sha256,
                "export_sha256": export_sha256, "accepted_campaigns": accepted_campaigns}
            value["updated_utc"] = value["finished_utc"]
            if value["state"] == "completed":
                value["last_successful_export"] = {key: value[key] for key in _HISTORY_FIELDS}
            _validate(value)
            self._value = value
        self._wake.set()
        return True

    def wait_for_export_commit(self, *, timeout=JOIN_SECONDS):
        """Confirm terminal publication under the original worker's OS lease."""
        if type(timeout) not in (int, float) or not 0 < timeout <= JOIN_SECONDS:
            raise ValueError("bounded export publication wait required")
        with self._mutex:
            if not self._value["export_committed"] or self._value["state"] not in ("completed", "not_ready"):
                raise ValueError("no committed export pending publication")
            fields = (*_HISTORY_FIELDS, "state", "export_committed", "last_successful_export")
            expected = {name: self._value[name] for name in fields}
            owner = _owner(self._value)
        deadline = time.monotonic() + timeout
        self._wake.set()
        while True:
            if self._terminal_published:
                try:
                    from trading.training_status import _check_chain
                    _check_chain(self._chain)
                    if _packet(self._descriptor) != owner:
                        return False
                    actual = _read_raw(self.root)
                    if (_owner(actual) == owner
                            and all(actual[name] == value for name, value in expected.items())):
                        _check_chain(self._chain)
                        return _packet(self._descriptor) == owner
                except (OSError, ValueError, TypeError):
                    return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(.01, remaining))

    def fail(self, *, interrupted=False):
        if type(interrupted) is not bool:
            raise ValueError("invalid interrupted flag")
        with self._mutex:
            if self._value["state"] == "processing":
                self._value.update(state="interrupted" if interrupted else "failed", stage="terminal", finished_utc=_utc_now())
        self._wake.set()

    def close(self):
        with self._mutex:
            if self._value["state"] == "processing":
                self._value.update(state="interrupted", stage="terminal", finished_utc=_utc_now())
        self._stop.set()
        self._wake.set()
        self._thread.join(JOIN_SECONDS)
        return not self._thread.is_alive() and self._terminal_published


def start_capture_training_job(root, *, mode):
    """Start observation. Busy is a veto; other start faults are caller policy."""
    return CaptureTrainingJob(root, mode)
