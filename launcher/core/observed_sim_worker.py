"""Launcher ownership and bounded observations of the opt-in SIM fit worker."""

from __future__ import annotations

import json
from hashlib import sha256
import os
from pathlib import Path
import re
import subprocess
from tempfile import mkdtemp
import threading

from launcher.config.settings import subprocess_no_window_kwargs
from launcher.tool_processes import start_registered_tool_process
from trading.file_paths import checked_path, io_path


_STATES = frozenset(("not_ready", "busy", "fitting", "fitted", "exported", "export_invalid",
                     "started_without_local_export"))
_PATHS = ("snapshot_root", "workspace", "output_root", "registry_root")
_MAX_LINE = 16 * 1024
_DATABASE_LABELS = {"snapshot_root": "Snapshot folder", "registry_root": "Fit registry"}


def installation_journal_source(project_root):
    """Identify the local database and disk manifest without opening SQLite."""
    from trading.futures_sim_entry_build import _MANIFEST_LIMIT, _bounded_bytes

    root = checked_path(project_root, label="SIM installation")
    database = checked_path(root / "data" / "trading_bot.db", label="installation journal")
    if not io_path(database).is_file():
        raise FileNotFoundError("The installation does not contain data/trading_bot.db")
    manifest = _bounded_bytes(root / "DEPLOY_MANIFEST.json", _MANIFEST_LIMIT)
    return root, sha256(manifest).hexdigest()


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


def _worker_observation(raw, *, bot="FUTURES"):
    value = json.loads(raw)
    if (type(value) is dict and set(value) == {"state"}
            and value["state"] in ("snapshot_busy", "snapshot_unavailable",
                                   "snapshot_changed", "snapshot_invalid", "registry_busy")):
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
    if stand is None and (bot != "CROSS" or value["state"] != "not_ready" or value.get("input_sha256") is not None):
        return None
    readiness = value.get("readiness")
    if type(readiness) is not dict:
        readiness = {}
    report = _digest(value.get("report_sha256"))
    accepted = (_count(value.get("accepted_slots")) if bot == "CROSS"
                else _count(readiness.get("accepted_rows", value.get("accepted_campaigns"))))
    trial_id = value.get("trial_id")
    if value["state"] in {"fitted", "exported"} and report is None:
        return None
    if value["state"] == "fitting" and (accepted is None or value.get("report_sha256") is not None):
        return None
    if value["state"] == "not_ready":
        if accepted is None:
            return None
    elif trial_id != f"observed-{bot.lower()}-sim-{stand}":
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
    if type(settings) is not dict:
        raise ValueError("Invalid SIM worker settings")
    bot = settings.get("bot", "FUTURES")
    if bot not in ("FUTURES", "CROSS"):
        raise ValueError("Choose FUTURES SIM or CROSS SIM")
    cross = bot == "CROSS"
    local = settings.get("local_journal") is True
    paths = ("snapshot_root", "output_root", "registry_root") if cross else _PATHS
    parameters = {"venue", "strategy", "slot_hours"} if cross else set()
    if local:
        paths = ("workspace", "output_root", "registry_root")
        parameters.add("local_journal")
    if set(settings) - {"bot"} != {*paths, "manifest_sha256", *parameters}:
        raise ValueError(f"Invalid {bot} SIM worker settings")
    manifest = _digest(settings["manifest_sha256"])
    if manifest is None:
        raise ValueError("A complete deployment SHA-256 is required")
    directories = {}
    for name in paths:
        raw = settings[name]
        if type(raw) is not str or not raw or not Path(raw).is_absolute():
            raise ValueError("Select absolute research directories")
        directory = checked_path(raw, label=f"{bot} SIM {name}")
        if not io_path(directory).is_dir():
            raise ValueError("Research directories must already exist")
        if name in _DATABASE_LABELS:
            database = checked_path(directory / "data" / "trading_bot.db", label=_DATABASE_LABELS[name])
            if not io_path(database).is_file():
                raise ValueError(f"{_DATABASE_LABELS[name]} must contain data/trading_bot.db")
        directories[name] = str(directory)
    if local:
        from trading.capture_training_jobs import _local_root

        try:
            _local_root(directories["workspace"])
        except ValueError as exc:
            raise ValueError("Choose a private local workspace for the installation journal copy") from exc
    command = [str(python), "-E", "-s", "-B", "-u", "-m"]
    if cross:
        hours, strategy, venue = settings["slot_hours"], settings["strategy"], settings["venue"]
        if (type(hours) is not int or not 6 <= hours <= 336 or strategy not in ("baseline", "retention_buffer3")
                or type(venue) is not str or re.fullmatch(r"[a-z0-9_-]{1,32}", venue) is None):
            raise ValueError("Invalid CROSS SIM venue, strategy or slot cadence")
        root = str(ui_status_root) if local else directories.pop("snapshot_root")
        command.extend(("tools.profit_research", "--root", root, "observed-cross-sim-worker",
                        "--venue", venue, "--strategy", strategy, "--slot-interval-seconds", str(hours * 3600)))
    else:
        command.extend(("tools.futures_capture_train", "observed-sim-worker", "--ui-status-root", str(ui_status_root)))
    if local:
        command.append("--local-journal")
    command.extend(("--enable", "--manifest-sha256", manifest))
    for name, directory in directories.items():
        command.extend(("--" + name.replace("_", "-"), directory))
    return command


class _ManagedSnapshotWorkspace:
    def __init__(self, settings, project_root, status_root):
        from sqlite_snapshot import _identity
        from trading.observed_sim_snapshot import MANAGED_SNAPSHOT_WORKSPACE_PREFIX

        self.workspace = checked_path(settings["workspace"], label="local SIM workspace")
        for directory in (project_root, status_root, settings["registry_root"], settings["output_root"]):
            protected = checked_path(directory, label="protected SIM worker directory")
            if self.workspace.is_relative_to(protected) or protected.is_relative_to(self.workspace):
                raise ValueError("Local SIM workspace must be separate from source, installation, registry and reports")
        self.path = checked_path(
            mkdtemp(dir=io_path(self.workspace), prefix=MANAGED_SNAPSHOT_WORKSPACE_PREFIX),
            label="owned SIM snapshot workspace",
        )
        self.identity = _identity(io_path(self.path).lstat(), directory=True)

    def remove(self, *, empty_only=False):
        from sqlite_safety import SQLiteWritePolicyError
        from sqlite_snapshot import _identity, _owned_windows_delete_handle
        from trading.observed_sim_snapshot import SNAPSHOT_COPY_DIRECTORY_PREFIX

        path = checked_path(self.path, label="owned SIM snapshot workspace")
        if path != self.path or path.parent != self.workspace:
            raise ValueError("Managed SIM snapshot workspace moved")

        def remove_sqlite_files(folder):
            stage = r"\.sqlite-copy-[0-9a-f]{32}\.tmp"
            files = {}
            for entry in io_path(folder).iterdir():
                item = checked_path(entry, label="owned SIM snapshot file")
                if not re.fullmatch(rf"(?:trading_bot\.db|{stage})(?:-wal|-shm|-journal)?", item.name):
                    raise ValueError("Unexpected file in managed SIM snapshot workspace")
                info = io_path(item).lstat()
                files[item] = (_identity(info), info.st_nlink)

            linked = {item: facts for item, facts in files.items() if facts[1] != 1}
            publish_pair = None
            if linked:
                target = folder / "trading_bot.db"
                stages = [item for item in linked if re.fullmatch(stage, item.name)]
                if (len(linked) != 2 or len(stages) != 1 or target not in linked
                        or linked[target] != linked[stages[0]] or linked[target][1] != 2):
                    raise ValueError("Unexpected hard links in managed SIM snapshot workspace")
                # Hard stop between native publication and stage removal.
                publish_pair = linked[target][0]

            pair_links = 2
            for item, (identity, _) in files.items():
                is_publish_link = identity == publish_pair
                with _owned_windows_delete_handle(item, identity, links=pair_links if is_publish_link else 1):
                    pass
                if is_publish_link:
                    pair_links -= 1

        def remove_contents(folder, depth):
            if depth == 2:
                remove_sqlite_files(folder)
                return
            for entry in io_path(folder).iterdir():
                item = checked_path(entry, label="owned SIM snapshot entry")
                info = io_path(item).lstat()
                expected_name = (item.name.startswith(SNAPSHOT_COPY_DIRECTORY_PREFIX) if depth == 0
                                 else item.name == "data")
                if not expected_name:
                    raise ValueError("Unexpected directory in managed SIM snapshot workspace")
                with _owned_windows_delete_handle(item, _identity(info, directory=True), directory=True):
                    remove_contents(item, depth + 1)

        try:
            # Each directory stays bound and cannot be renamed during traversal.
            with _owned_windows_delete_handle(path, self.identity, directory=True):
                if not empty_only:
                    remove_contents(path, 0)
        except SQLiteWritePolicyError as error:
            raise ValueError("Managed SIM snapshot workspace identity could not be verified") from error


class ObservedSimWorker:
    """One managed child per Launcher, with no startup or account side effects."""

    def __init__(self, registry, *, python, project_root, status_root=None):
        self._registry = registry
        self._python = python
        self._project_root = Path(project_root)
        self._status_root = Path(status_root) if status_root is not None else self._project_root
        self._lock = threading.Lock()
        self._process = None
        self._bot = "FUTURES"
        self._status = {"state": "idle"}
        self._stop_state = None
        self._snapshot_workspace = None

    def start(self, settings):
        command = _command(self._python, settings, self._status_root)
        with self._lock:
            if self._stop_state is not None:
                raise RuntimeError("Finish stopping the previous SIM worker before starting another")
            previous = self._process
            if previous is not None:
                if previous.poll() is None:
                    raise RuntimeError("The previous SIM worker is still owned")
                self._stop_state = "stop_unconfirmed"
                if self._registry.stop(previous) is not True:
                    raise RuntimeError("Retry Stop worker to finish cleaning up the previous SIM worker")
                self._stop_state = "cleanup_unconfirmed"
                self._remove_snapshot_workspace()
                self._process = None
                self._stop_state = None
                self._status["state"] = "stopped"
            env = dict(os.environ, OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1", OMP_NUM_THREADS="1")
            from trading.observed_sim_snapshot import MANAGED_SNAPSHOT_WORKSPACE_ENV

            stdin = subprocess.DEVNULL
            env.pop(MANAGED_SNAPSHOT_WORKSPACE_ENV, None)
            scratch = None
            if settings.get("local_journal") is True:
                scratch = _ManagedSnapshotWorkspace(settings, self._project_root, self._status_root)
                stdin = subprocess.PIPE
                env[MANAGED_SNAPSHOT_WORKSPACE_ENV] = "1"
            try:
                proc = start_registered_tool_process(self._registry, command, root=self._project_root,
                    cwd=self._project_root, env=env, stdin=stdin, stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL, **subprocess_no_window_kwargs())
            except BaseException as error:
                # No child received the scratch path, even if launch failed
                # after releasing the process start gate.
                if scratch is not None:
                    try:
                        scratch.remove(empty_only=True)
                    except (OSError, ValueError):
                        error.add_note("Empty SIM snapshot workspace removal was not confirmed")
                raise
            self._process = proc
            self._snapshot_workspace = scratch
            self._bot = settings.get("bot", "FUTURES")
            self._status = {"state": "checking"}
        try:
            if scratch is not None:
                with proc.stdin as stream:
                    stream.write(json.dumps([str(scratch.path), scratch.identity]).encode("ascii") + b"\n")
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
                    delta = _worker_observation(line, bot=self._bot)
                except (ValueError, RecursionError):
                    continue
                if delta is None:
                    continue
                with self._lock:
                    if self._process is not proc:
                        return
                    if self._stop_state is not None:
                        continue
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

    def _remove_snapshot_workspace(self):
        if self._snapshot_workspace is not None:
            self._snapshot_workspace.remove()
            self._snapshot_workspace = None

    def stop(self, expected=None):
        with self._lock:
            proc = self._process
            if proc is None or (expected is not None and proc is not expected):
                return True
            if self._stop_state == "stopping":
                return False
            process_exited = self._stop_state == "cleanup_unconfirmed"
            self._stop_state = "stopping"
        next_state = "stop_unconfirmed"
        try:
            if not process_exited and self._registry.stop(proc) is not True:
                return False
            next_state = "cleanup_unconfirmed"
            try:
                self._remove_snapshot_workspace()
            except (OSError, ValueError):
                return False
            next_state = None
            return True
        finally:
            with self._lock:
                if self._process is proc:
                    if next_state is None:
                        self._process = None
                        self._status["state"] = "stopped"
                    self._stop_state = next_state

    def snapshot(self):
        with self._lock:
            result = dict(self._status, active=False)
            if self._bot == "CROSS":
                result["bot"] = self._bot
            if self._process is not None:
                code = self._process.poll()
                result["active"] = code is None or self._stop_state is not None
                if self._stop_state is not None:
                    result["state"] = self._stop_state
                elif code is not None:
                    result["state"] = "stopped" if code == 0 else "failed"
            return result
