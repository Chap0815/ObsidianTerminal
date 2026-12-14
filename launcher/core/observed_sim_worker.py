"""Launcher ownership and bounded observations of the opt-in FUTURES SIM worker."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import threading

from launcher.config.settings import subprocess_no_window_kwargs
from launcher.tool_processes import start_registered_tool_process
from trading.file_paths import checked_path, io_path


_STATES = frozenset(("not_ready", "busy", "fitted", "exported", "started_without_local_export"))
_PATHS = ("snapshot_root", "workspace", "output_root", "registry_root")
_MAX_LINE = 16 * 1024
_DATABASE_LABELS = {"snapshot_root": "Snapshot folder", "registry_root": "Fit registry"}


def _digest(value):
    return value if type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) else None


def _count(value):
    return value if type(value) is int and 0 <= value <= 10_000 else None


def _gap_counts(gaps):
    if type(gaps) is not dict:
        return ()
    return tuple((key, count) for key, count in gaps.items()
                 if type(key) is str and re.fullmatch(r"[a-z_]{1,96}", key)
                 and type(count) is int and 0 <= count < 2**63)[:8]


def _worker_observation(raw):
    value = json.loads(raw)
    if value in ({"state": "snapshot_busy"}, {"state": "snapshot_changed"}, {"state": "snapshot_invalid"}):
        return value
    if type(value) is dict and set(value) == {"state", "limit_kind"}:
        if value["state"] == "snapshot_read_budget" and value["limit_kind"] in ("rows_or_bytes", "time"):
            return value
        return None
    if type(value) is dict and set(value) == {"state", "terminal_row_limit"}:
        if value["state"] == "snapshot_limit" and _count(value["terminal_row_limit"]):
            return value
        return None
    if type(value) is not dict or type(value.get("state")) is not str or value["state"] not in _STATES:
        return None
    stand = _digest(value.get("input_sha256"))
    if stand is None:
        return None
    readiness = value.get("readiness")
    if type(readiness) is not dict:
        readiness = {}
    report = _digest(value.get("report_sha256"))
    accepted = _count(readiness.get("accepted_rows", value.get("accepted_campaigns")))
    trial_id = value.get("trial_id")
    if value["state"] in {"fitted", "exported"} and report is None:
        return None
    if value["state"] == "not_ready":
        if accepted is None:
            return None
    elif trial_id != "observed-futures-sim-" + stand:
        return None
    reasons = readiness.get("reason_codes")
    if type(reasons) is not list:
        reasons = []
    coverage = value.get("coverage")
    if type(coverage) is not dict:
        coverage = {}
    missing_tables = coverage.get("missing_tables")
    return {
        "state": value["state"],
        "input_sha256": stand,
        "report_sha256": report,
        "accepted": accepted,
        "trial_id": trial_id if value["state"] != "not_ready" else None,
        "eligible_folds": _count(readiness.get("eligible_folds")),
        "missing_tables": len(missing_tables) if type(missing_tables) is list and len(missing_tables) <= 32 else None,
        "reason_codes": tuple(code for code in reasons[:8] if type(code) is str
                              and re.fullmatch(r"[a-zA-Z0-9_ -]{1,96}", code)),
        "journal_gaps": _gap_counts(coverage.get("gaps")),
        "gaps": _gap_counts(value.get("qualification_gaps")),
    }


def _command(python, settings, ui_status_root):
    if type(settings) is not dict or set(settings) != {*_PATHS, "manifest_sha256"}:
        raise ValueError("Invalid FUTURES SIM worker settings")
    manifest = _digest(settings["manifest_sha256"])
    if manifest is None:
        raise ValueError("A complete deployment SHA-256 is required")
    command = [str(python), "-E", "-s", "-B", "-u", "-m", "tools.futures_capture_train",
               "observed-sim-worker", "--enable", "--manifest-sha256", manifest,
               "--ui-status-root", str(ui_status_root)]
    for name in _PATHS:
        raw = settings[name]
        if type(raw) is not str or not raw or not Path(raw).is_absolute():
            raise ValueError("Select four absolute research directories")
        directory = checked_path(raw, label="FUTURES SIM " + name)
        if not io_path(directory).is_dir():
            raise ValueError("Research directories must already exist")
        if name in _DATABASE_LABELS:
            database = checked_path(directory / "data" / "trading_bot.db", label=_DATABASE_LABELS[name])
            if not io_path(database).is_file():
                raise ValueError(f"{_DATABASE_LABELS[name]} must contain data/trading_bot.db")
        command.extend(("--" + name.replace("_", "-"), str(directory)))
    return command


class ObservedSimWorker:
    """One managed child per Launcher, with no startup or account side effects."""

    def __init__(self, registry, *, python, project_root, status_root=None):
        self._registry = registry
        self._python = python
        self._project_root = Path(project_root)
        self._status_root = Path(status_root) if status_root is not None else self._project_root
        self._lock = threading.Lock()
        self._process = None
        self._status = {"state": "idle"}
        self._stop_requested = False

    def start(self, settings):
        command = _command(self._python, settings, self._status_root)
        with self._lock:
            if self._stop_requested:
                raise RuntimeError("FUTURES SIM worker shutdown is still in progress")
            previous = self._process
            if previous is not None:
                if previous.poll() is None or not self._registry.stop(previous):
                    raise RuntimeError("The previous FUTURES SIM worker is still owned")
            env = dict(os.environ, OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1", OMP_NUM_THREADS="1")
            proc = start_registered_tool_process(self._registry, command, root=self._project_root,
                cwd=self._project_root, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, **subprocess_no_window_kwargs())
            self._process = proc
            self._status = {"state": "checking"}
            self._stop_requested = False
        try:
            threading.Thread(target=self._read, args=(proc,), name="observed-sim-worker-output", daemon=True).start()
        except BaseException:
            self.stop(proc)
            raise

    def _read(self, proc):
        stream = proc.stdout
        if stream is None:
            return
        discard = False
        try:
            while line := stream.readline(_MAX_LINE + 1):
                if discard or len(line) > _MAX_LINE or not line.endswith(b"\n"):
                    discard = not line.endswith(b"\n")
                    continue
                try:
                    delta = _worker_observation(line)
                except (ValueError, RecursionError):
                    continue
                if delta is None:
                    continue
                with self._lock:
                    if self._process is not proc:
                        return
                    if self._stop_requested:
                        continue
                    stand = delta.get("input_sha256")
                    if stand is not None and self._status.get("input_sha256") == stand:
                        self._status.update({key: value for key, value in delta.items() if value is not None})
                    else:
                        self._status = delta
        except (OSError, ValueError):
            pass  # The process owner may close the pipe while stopping.
        finally:
            try:
                stream.close()
            except OSError:
                pass

    def stop_target(self):
        with self._lock:
            return self._process

    def stop(self, expected=None):
        with self._lock:
            proc = self._process
            if proc is None or (expected is not None and proc is not expected):
                return True
            if self._stop_requested:
                return False
            self._stop_requested = True
        stopped = False
        try:
            stopped = self._registry.stop(proc) is True
        finally:
            with self._lock:
                if self._process is proc:
                    if stopped:
                        self._process = None
                        self._status["state"] = "stopped"
                    self._stop_requested = False
        return stopped

    def snapshot(self):
        with self._lock:
            result = dict(self._status, active=False)
            if self._process is not None:
                code = self._process.poll()
                result["active"] = code is None
                if self._stop_requested:
                    result["state"] = "stopping"
                elif code is not None:
                    result["state"] = "stopped" if code == 0 else "failed"
            return result
