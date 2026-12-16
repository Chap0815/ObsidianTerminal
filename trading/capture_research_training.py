"""Offline fitting on sealed capture campaigns, with explicit model-time proxies.

These labels describe independent simulated accounts. They are never database
trade labels, historical forward receipts, or a deployable runtime model.
"""
from __future__ import annotations

from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import stat
import time
from uuid import uuid4

from trading.file_paths import checked_path, io_path

FEATURE_SCHEMA = "capture_scan_proxy_v1"
FEATURE_ORDER = (
    "capture_change_pct", "capture_btc_change_pct", "capture_spread_bps",
    "capture_funding_rate_pct", "capture_rsi_1h", "capture_atr_pct",
    "capture_entry_direction",
)
MAX_ROWS = 100_000
MAX_SOURCE_BYTES = 16 * 1024 * 1024
MAX_REPORT_BYTES = 16 * 1024 * 1024
MAX_SECONDS = 120.0
_FLAGS = {
    "research_only": True, "promotion_eligible": False,
    "runtime_model_changed": False, "account_truth_verified": False,
    "source_authority_verified": False, "forward_availability_verified": False,
    "original_decision_receipt_verified": False,
    "continuous_runtime_pnl_verified": False,
    "statistical_independence_verified": False,
}


class ObservedSimReportSharingBusy(OSError):
    """The worker could not publish its report before the sharing retry ended."""


def _number(value):
    if type(value) not in (int, float):
        raise ValueError("capture research requires finite native numbers")
    try:
        number = float(value)
    except OverflowError as error:
        raise ValueError("capture research requires finite native numbers") from error
    if not math.isfinite(number):
        raise ValueError("capture research requires finite native numbers")
    return number


def _dt(value):
    if type(value) is str:
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("capture research requires explicit UTC times")
    return value.astimezone(timezone.utc)


def _plain(value):
    if type(value) is datetime:
        return _dt(value).isoformat().replace("+00:00", "Z")
    if type(value) is dict:
        return {key: _plain(item) for key, item in value.items()}
    if type(value) in (list, tuple):
        return [_plain(item) for item in value]
    if value is None or type(value) in (str, bool, int):
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise ValueError("capture research output contains unsupported evidence")


def _sha(value):
    digest, size = hashlib.sha256(), 0
    encoder = json.JSONEncoder(sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    for part in encoder.iterencode(_plain(value)):
        raw = part.encode("utf-8")
        size += len(raw)
        if size > MAX_REPORT_BYTES:
            raise ValueError("capture research evidence byte limit")
        digest.update(raw)
    return digest.hexdigest()


def _sources(paths):
    result, total = {}, 0
    for relative, raw_path in paths.items():
        path = checked_path(raw_path, label="capture training source")
        before = io_path(path).stat(follow_symlinks=False)
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= MAX_SOURCE_BYTES:
            raise ValueError("capture training source byte limit")
        total += before.st_size
        if total > 64 * 1024 * 1024:
            raise ValueError("capture training aggregate source byte limit")
        with io_path(path).open("rb") as stream:
            opened = os.fstat(stream.fileno())
            raw = stream.read(MAX_SOURCE_BYTES + 1)
        after = io_path(checked_path(path, label="capture training source")).stat(follow_symlinks=False)
        identity = lambda item: (item.st_dev, item.st_ino, item.st_size, item.st_mtime_ns)
        if (identity(before) != identity(opened) or identity(before) != identity(after)
                or len(raw) != before.st_size):
            raise ValueError("capture training source changed during read")
        result[relative] = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
    return result


def _controls(min_train, test_size, purge_seconds, ridge, calibration_fraction, min_calibration):
    from trading.expectancy_training import normalize_walk_forward_sizes, normalize_calibration_controls
    for value in (min_train, test_size, min_calibration):
        if type(value) is not int:
            raise ValueError("capture research row controls require exact integers")
    min_train, test_size = normalize_walk_forward_sizes(min_train, test_size)
    calibration_fraction, min_calibration = normalize_calibration_controls(
        _number(calibration_fraction), min_calibration)
    purge_seconds, ridge = _number(purge_seconds), _number(ridge)
    if purge_seconds < 0 or purge_seconds > 3650 * 86400 or ridge < 0:
        raise ValueError("invalid capture research fitting controls")
    return dict(min_train=min_train, test_size=test_size, purge_seconds=purge_seconds,
        ridge=ridge, calibration_fraction=calibration_fraction,
        min_calibration=min_calibration, skip_unready_folds=True,
        grouping_policy="entry_utc_day_v1")


def _features(tick, side):
    if type(tick) is not dict or "next_time" in tick:
        raise ValueError("capture research requires the current-snapshot scan decision proxy")
    fields = ("change", "btc_change", "spread_pct", "funding_rate_pct", "rsi", "atr_pct")
    try:
        values = [_number(tick.get(key)) for key in fields]
    except ValueError:
        return None
    values[2] *= 100.0
    values.append(1.0 if side == "LONG" else -1.0)
    if not all(math.isfinite(item) for item in values):
        raise ValueError("capture research feature conversion overflow")
    return dict(zip(FEATURE_ORDER, values))


def _within(path, directory):
    try:
        path.relative_to(directory)
        return True
    except ValueError:
        return False


def _validate_namespaces(phase2_output, dataset_path, workspace, registry_root=None, *, output=None):
    """Veto writes into evidence before loading data or registering a trial."""
    phase2_output = checked_path(phase2_output, label="confirmed phase2 output")
    dataset_path = checked_path(dataset_path, label="sealed capture dataset")
    workspace = checked_path(workspace, label="existing research workspace")
    source = checked_path(Path(__file__).resolve().parents[1], label="capture training project")
    publication = checked_path(phase2_output.with_name(phase2_output.name + ".research"),
        label="confirmed phase2 publication")
    protected = (source, dataset_path, workspace, publication)
    registry = None
    if registry_root is not None:
        registry = checked_path(registry_root, label="separate offline research registry")
        if any(_within(registry, item) or _within(item, registry) for item in protected):
            raise ValueError("research registry must be separate from source and input evidence")
    if output is not None:
        output = checked_path(output, label="new capture research output")
        if (output == phase2_output or any(_within(output, item) for item in protected)
                or (registry is not None and _within(output, registry))):
            raise ValueError("capture research output must be separate from source, inputs and registry")
    return phase2_output, dataset_path, workspace, registry


def _trial_identity(path, *, directory=False):
    path = checked_path(path, label="registered capture fit namespace")
    info = io_path(path).stat(follow_symlinks=False)
    valid = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode) and info.st_nlink == 1
    if not valid or not info.st_ino:
        raise ValueError("registered capture fit namespace has no unique file identity")
    return [info.st_dev, info.st_ino]


@contextmanager
def _preserve_primary(manager):
    resource = manager.__enter__()
    try:
        yield resource
    except BaseException as primary:
        try:
            manager.__exit__(type(primary), primary, primary.__traceback__)
        except BaseException as cleanup:
            if cleanup is not primary:
                BaseException.add_note(primary, "Registered capture fit cleanup: " + type(cleanup).__name__)
        raise
    else:
        manager.__exit__(None, None, None)


class _CaptureFitTrial:
    def __init__(self, mode, registry, trial_id, workspace, output, directory, database_identity):
        from tools import futures_capture_phase2 as phase2
        self.output_boundary = phase2._windows_phase2_publication_boundary(output) if os.name == "nt" else (None, None)
        self.mode = mode
        self.trial_id = trial_id
        self.database = registry / "data" / "trading_bot.db"
        self.workspace = workspace
        self.output = output
        self.output_anchor = output.parent
        while not io_path(self.output_anchor).exists():
            parent = self.output_anchor.parent
            if parent == self.output_anchor:
                raise ValueError("registered fit output has no existing namespace")
            self.output_anchor = parent
        self.output_anchor_identity = _trial_identity(self.output_anchor, directory=True)
        self.directory = directory
        self.database_identity = database_identity
        self.workspace_identity = _trial_identity(workspace, directory=True)
        self.directory_identity = _trial_identity(directory, directory=True)
        self.lock_identity = _trial_identity(directory / "publication.lock")
        self.prepared = directory / "prepared.json"
        self.started = directory / "started.json"
        self.owner = None
        self.marker_identity = None
        self.active = False

    def check_namespace(self):
        if (not self.active or _trial_identity(self.database) != self.database_identity
                or _trial_identity(self.workspace, directory=True) != self.workspace_identity
                or _trial_identity(self.output_anchor, directory=True) != self.output_anchor_identity
                or _trial_identity(self.directory, directory=True) != self.directory_identity
                or _trial_identity(self.directory / "publication.lock") != self.lock_identity):
            raise ValueError("registered capture fit namespace changed")
        checked_path(self.output, label="registered capture fit output")

    def prepare(self, plan):
        from tools import futures_capture_phase2 as phase2
        self.check_unstarted()
        fields = dict(kind="capture_fit_owner_v1", trial_id=self.trial_id,
            registry_path=os.path.normcase(str(self.database)), registry_identity=self.database_identity,
            workspace=os.path.normcase(str(self.workspace)), workspace_identity=self.workspace_identity,
            output=os.path.normcase(str(self.output)), output_anchor=os.path.normcase(str(self.output_anchor)),
            output_anchor_identity=self.output_anchor_identity, directory_identity=self.directory_identity,
            lock_identity=self.lock_identity, plan_sha256=_sha(plan))
        checked_path(self.prepared, label="prepared capture fit")
        if self.mode == "plan-new" and not io_path(self.prepared).exists():
            phase2._atomic_json(self.prepared, {**fields, "generation": uuid4().hex})
        owner, _ = phase2._publication_read(self.prepared, maximum_bytes=64 * 1024)
        generation = owner.get("generation")
        if (type(generation) is not str or len(generation) != 32
                or any(char not in "0123456789abcdef" for char in generation)
                or owner != {**fields, "generation": generation}):
            raise ValueError("prepared capture fit differs from requested ownership or plan")
        self.owner = owner
        self.marker_identity = _trial_identity(self.prepared)
        return {**owner, "prepared_file_identity": self.marker_identity}

    def check_unstarted(self):
        self.check_namespace()
        if io_path(self.output).exists() or io_path(checked_path(self.started, label="fit start")).exists():
            raise FileExistsError("registered capture fit already started or exported")

    def consume(self, receipt):
        from tools import futures_capture_phase2 as phase2
        self.check_namespace()
        if (self.owner is None or receipt["trial_id"] != self.trial_id
                or receipt["status"] != "PLANNED"
                or receipt["registration_reused"] is not (self.mode == "resume-registered")):
            raise ValueError("registered capture fit has no matching original receipt")
        if io_path(self.output).exists() or io_path(checked_path(self.started, label="fit start")).exists():
            raise FileExistsError("registered capture fit already started or exported")
        if (_trial_identity(self.prepared) != self.marker_identity
                or phase2._publication_read(self.prepared, maximum_bytes=64 * 1024)[0] != self.owner):
            raise ValueError("prepared capture fit owner changed")
        # Holding the per-trial lock, move the sole positive authorization.
        # After a crash, neither an absent marker nor STARTED grants another fit.
        os.rename(io_path(self.prepared), io_path(self.started))
        phase2._sync_phase2_output_directory(self.directory)
        self.check_started()

    def check_started(self):
        from tools import futures_capture_phase2 as phase2
        self.check_namespace()
        if (io_path(checked_path(self.prepared, label="prepared capture fit")).exists()
                or _trial_identity(self.started) != self.marker_identity
                or phase2._publication_read(self.started, maximum_bytes=64 * 1024)[0] != self.owner):
            raise ValueError("capture fit start is unconfirmed")

    def confirm_export(self):
        from tools import futures_capture_phase2 as phase2
        self.check_started()
        boundary, identity = self.output_boundary
        if boundary is not None and tuple(_trial_identity(boundary, directory=True)) != identity:
            raise ValueError("registered fit output durability boundary changed")
        phase2._sync_phase2_publication_chain(self.output.parent, stop_at=boundary)

    def publish_worker_report(self, raw):
        from sqlite_snapshot import _windows_file_lease
        from tools.simulation_workspace import _atomic_write

        def link_report(source, target):
            lease = (_windows_file_lease(source, access=0x80000000, share=1, creation=3)
                     if os.name == "nt" else source.open("rb"))
            with lease:
                identity = os.fstat(lease.fileno())
                if lease.read(len(raw) + 1) != raw:
                    raise ValueError("staged SIM report bytes changed before publication")
                for delay in (.05, .10, None):
                    self.check_started()
                    if _trial_identity(source) != [identity.st_dev, identity.st_ino]:
                        raise ValueError("staged SIM report identity changed before publication")
                    try:
                        os.link(source, target)
                    except OSError as exc:
                        if getattr(exc, "winerror", None) not in (32, 33) or target.exists():
                            raise
                        if delay is None:
                            raise ObservedSimReportSharingBusy("observed SIM report sharing retry exhausted") from exc
                        time.sleep(delay)
                    else:
                        return

        _atomic_write(self.output, raw, existing="veto", publish_link=link_report)


def capture_fit_registry_paths(registry_root, trial_id):
    from tools.simulation_workspace import validate_trial_registry_options

    validate_trial_registry_options(registry_root, trial_id)
    registry = checked_path(registry_root, label="explicit fit registry")
    database = checked_path(registry / "data" / "trading_bot.db", label="registered fit database")
    trial_key = hashlib.sha256(trial_id.encode("ascii")).hexdigest()
    directory = checked_path(database.parent / "capture-fit-trials" / trial_key,
        label="registered fit lock directory")
    return registry, database, directory


class CaptureFitRegistryBusy(TimeoutError):
    """SQLite contention prevented access to the dedicated fit registry."""


@contextmanager
def capture_fit_registry_access():
    try:
        yield
    except sqlite3.OperationalError as exc:
        code = getattr(exc, "sqlite_errorcode", None)
        if type(code) is int and (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise CaptureFitRegistryBusy("capture fit registry is locked") from exc
        raise


def read_capture_fit_registry_plan(database, trial_id):
    from sqlite_safety import _preflight_write_file
    from trading.capture_replay_validation import _read_connection

    # Read the same DELETE-mode registry the fit writer owns. A WAL read can
    # require SQLite to create or update shared-memory sidecars.
    _preflight_write_file(io_path(database), time.monotonic() + 1.0)
    with capture_fit_registry_access(), closing(_read_connection(database)) as connection:
        return connection.execute("""SELECT experiment_name,status,
            CASE WHEN length(CAST(params_json AS BLOB))<=131072 THEN params_json END
            FROM experiment_registry WHERE trial_id=?""", (trial_id,)).fetchone()


@contextmanager
def capture_fit_trial(mode, *, fit, registry_root, trial_id, workspace, output):
    """Hold the exclusive registration through fitting and immutable report publication."""
    if mode is None:
        yield None
        return
    from tools import futures_capture_phase2 as phase2
    if mode not in ("plan-new", "resume-registered", "auto") or fit is not True or registry_root is None:
        raise ValueError("registered capture fit requires --fit, --registry-root and --trial-id")
    registry, database, directory = capture_fit_registry_paths(registry_root, trial_id)
    workspace = checked_path(workspace, label="registered fit workspace")
    output = checked_path(output, label="registered fit output")
    database_identity = _trial_identity(database)
    if mode == "resume-registered":
        _trial_identity(directory, directory=True)
        _trial_identity(directory / "publication.lock")
    with _preserve_primary(io_path(database).open("rb")) as handle:
        info = os.fstat(handle.fileno())
        if [info.st_dev, info.st_ino] != database_identity:
            raise ValueError("registered fit database changed while opening")
        with _preserve_primary(phase2._publication_lock(directory)):
            if mode == "auto":
                existing = read_capture_fit_registry_plan(database, trial_id)
                mode = "plan-new" if existing is None else "resume-registered"
            trial = _CaptureFitTrial(mode, registry, trial_id, workspace, output, directory, database_identity)
            trial.active = True
            try:
                trial.check_namespace()
                yield trial
            finally:
                trial.active = False


def train_capture_research(phase2_output, dataset_path, workspace, *, cost_profile,
        fit=False, min_train=1000, test_size=200, purge_seconds=691200,
        ridge=1.0, calibration_fraction=0.20, min_calibration=30,
        registry_root=None, trial_id=None, _registered_fit=None):
    """Validate a confirmed Phase2 head and optionally fit the real UTC-day fitter.

    ``workspace`` and ``dataset_path`` are explicit trusted offline namespaces.
    Only one initial-train task is consumed. Folds and final holdout remain
    reserved. Availability in the returned rows is simulated model time.
    """
    from tools import futures_capture_phase2 as phase2
    from tools.simulation_workspace import ReproducibleRun, register_planned_trial, validate_trial_registry_options
    from trading.capture_replay_cohorts import validate_cohort_report
    from trading.expectancy_training import GroupedCandidateLabel, expanding_walk_forward_fit

    started = time.monotonic()
    def check():
        if time.monotonic() - started > MAX_SECONDS:
            raise ValueError("capture research operation time budget exceeded")
    if type(cost_profile) is not str or cost_profile not in ("normal", "stressed") or type(fit) is not bool:
        raise ValueError("capture research requires one explicit cost profile and boolean fit")
    validate_trial_registry_options(registry_root, trial_id)
    if fit and registry_root is None:
        raise ValueError("capture research fitting requires an explicit offline registry and trial id")
    if not fit and registry_root is not None:
        raise ValueError("capture corpus reads do not register a fitting trial")
    controls = _controls(min_train, test_size, purge_seconds, ridge, calibration_fraction, min_calibration)
    phase2_output, dataset_path, workspace, registry_root = _validate_namespaces(
        phase2_output, dataset_path, workspace, registry_root)
    if _registered_fit is not None:
        if (type(_registered_fit) is not _CaptureFitTrial or not fit
                or _registered_fit.database != registry_root / "data" / "trading_bot.db"
                or _registered_fit.trial_id != trial_id or _registered_fit.workspace != workspace):
            raise ValueError("registered capture fit does not own this invocation")
        _registered_fit.check_namespace()
    observed = datetime.now(timezone.utc)
    latest = phase2._read_phase2_latest(phase2_output)
    report = latest["report"]
    if (report.get("method") != "mexc_futures_capture_phase2_v1"
            or report.get("research_only") is not True or report.get("changes_runtime") is not False
            or type(report.get("cohort_research")) is not dict):
        raise ValueError("capture research requires a confirmed cohort Phase2 export")
    root = Path(__file__).resolve().parents[1]
    paths = {path.relative_to(root).as_posix(): path for path in phase2._phase2_code_files()}
    for name in ("trading/capture_research_training.py", "trading/expectancy_training.py",
                 "trading/profit_experiments.py", "trading/experiment_registry.py",
                 "trading/experiment_registry_contract.py", "tools/futures_capture_train.py",
                 "launcher/tool_processes.py", "trading/capture_training_jobs.py", "requirements.lock.txt"):
        paths[name] = root / name
    sources = _sources(paths)
    workspace = checked_path(workspace, label="capture training workspace")
    run_root = checked_path(workspace / "runs" / report["run_id"], label="capture training existing run")
    checkpoints = checked_path(run_root / "checkpoints", label="capture training existing checkpoints")
    if not io_path(run_root).is_dir() or not io_path(checkpoints).is_dir():
        raise ValueError("capture training refuses a missing run or checkpoint directory")
    manifest_path = run_root / "run_manifest.json"
    manifest, manifest_raw = phase2._publication_read(manifest_path, maximum_bytes=16 * 1024 * 1024)
    spec = manifest["run_spec"]
    dataset = phase2.load_replay_dataset(dataset_path)
    config = phase2._validated_config(report["candidate_params"])
    config_evidence = phase2._validated_config_evidence(report["config_evidence"])
    indexed, all_times, dataset_report = phase2.build_capture_replay_index(dataset,
        min_pump=float(config.get("min_pump", 1.0)))
    split_spec = report["splits"]
    splits = phase2.build_temporal_replay_splits(all_times,
        walk_forward_steps=split_spec["walk_forward_steps"],
        holdout_fraction=split_spec["holdout_fraction"], embargo_bars=split_spec["embargo_bars"])
    if phase2._json_safe(splits.specification) != split_spec:
        raise ValueError("capture research split timeline differs")
    if _sha(phase2._json_safe(dataset_report)) != _sha(report["dataset"]):
        raise ValueError("capture research dataset report differs")
    phase2.require_cost_calibration_scope(report["validation_cost_evidence"], bot_name="FUTURES",
        venue="mexc", market_type="swap", not_after=splits.initial_train[-1], replay_symbols=indexed)
    profiles = phase2.calibrated_cost_profiles(report["validation_cost_evidence"],
        default_round_trip_bps=phase2.calc_round_trip(False, "FUTURES") * 10000.0)
    if profiles != report["cost_profiles"]:
        raise ValueError("capture research cost profile differs")
    gap_policy = dataset.manifest["fingerprint_payload"].get("gap_policy")
    run_config = dict(method="mexc_futures_capture_phase2_v1", strategy_config=config,
        config_evidence=config_evidence, cost_profiles=profiles,
        cost_evidence_sha256=report["validation_cost_evidence"]["evidence_sha256"])
    run_config["cohort_continuation_policy"] = report["cohort_research"]["continuation_policy"]
    if "trial_registration" in spec["config"]:
        run_config["trial_registration"] = spec["config"]["trial_registration"]
    run = ReproducibleRun(workspace, dataset_path, run_config=run_config,
        splits=splits.specification, seed=spec["seeds"]["optimizer"], workers=spec["workers"],
        code_files=phase2._phase2_code_files(), dependency_lock_file=phase2._phase2_dependency_lock_file(),
        resume=True, dataset_verifier=phase2.verify_replay_dataset)
    tasks = phase2._tasks(splits, profiles)
    heads = phase2._publication_heads(run, report, tasks)
    if heads != report["cohort_research"]["latest_heads"] or run.root != run_root:
        raise ValueError("capture research confirmed heads differ from workspace")
    selected = [task for task in tasks if task["scope"] == "initial_train" and task["cost_profile"] == cost_profile]
    if len(selected) != 1:
        raise ValueError("capture research requires exactly one initial training task")
    task = selected[0]
    evaluation = report["evaluations"][task["candidate_index"]]
    cohort_report = evaluation["cohort_research"]
    params = phase2._params(config, dataset.funding, cost_bps=task["round_trip_cost_bps"], gap_policy=gap_policy)
    task_binding = phase2._json_safe({key: value for key, value in task.items() if key != "times"})
    validate_cohort_report(cohort_report, phase2._period_index(indexed, task["times"]),
        task["times"], params, dataset_fingerprint=dataset_report["dataset_fingerprint"], task_binding=task_binding)
    check()
    rows, labels, seen, rejected = [], [], set(), Counter()
    native_count = 0
    start, end = task["times"][0], task["times"][-1]
    allowed_times = set(task["times"])
    for cohort in cohort_report["cohorts"]:
        by_position = {}
        for fill in cohort["result"]["closed_trades"]:
            by_position.setdefault(fill["position_id"], []).append(fill)
        for sample in cohort["campaign_samples"]:
            check()
            native_count += 1
            if native_count > MAX_ROWS:
                raise ValueError("capture research campaign record limit")
            identity = sample["campaign_id"]
            if identity in seen:
                raise ValueError("capture research duplicate campaign")
            seen.add(identity)
            entry, exit_ = _dt(sample["entry_time"]), _dt(sample["exit_time"])
            if entry not in allowed_times or exit_ not in allowed_times or not start <= entry <= exit_ < end:
                rejected["outside_initial_train"] += 1
                continue
            fills = by_position[sample["position_id"]]
            sides = {fill.get("side") for fill in fills}
            if len(sides) != 1 or not sides <= {"LONG", "SHORT"}:
                raise ValueError("capture research campaign entry direction differs")
            side = next(iter(sides))
            tick = indexed.get(sample["symbol"], {}).get(entry)
            features = _features(tick, side)
            if features is None:
                rejected["missing_scan_feature"] += 1
                continue
            notional = math.fsum(_number(fill["notional"]) for fill in fills)
            net = math.fsum(_number(fill["net"]) for fill in fills)
            bps = _number(sample["net_pct"]) * 100.0
            if notional <= 0 or not phase2._values_match(bps, 10000.0 * net / notional):
                raise ValueError("capture research native campaign cost accounting differs")
            cluster = "utc-day:" + entry.strftime("%Y-%m-%d")
            row = dict(entry_id=identity, campaign_id=identity, cohort_id=sample["cohort_id"],
                symbol=sample["symbol"], side=side, candidate_time=entry, decision_lower_time=entry,
                label_closed_time=exit_, label_available_time=exit_, cluster_id=cluster,
                features=features, net_return_bps=bps)
            rows.append(row)
            labels.append(GroupedCandidateLabel(candidate_time=entry, label_closed_time=exit_,
                features=features, net_return_bps=bps, label_available_time=exit_,
                decision_lower_time=entry, entry_id=identity, cluster_id=cluster))
    rows.sort(key=lambda row: (row["candidate_time"], row["entry_id"]))
    labels.sort(key=lambda row: (row.candidate_time, row.entry_id))
    groups = len({row["cluster_id"] for row in rows})
    reasons = []
    if len(rows) < controls["min_train"] + controls["test_size"]:
        reasons.append("insufficient_labeled_campaigns")
    if groups < 3:
        reasons.append("insufficient_disjoint_utc_days")
    if len({row["net_return_bps"] > 0 for row in rows}) < 2:
        reasons.append("both_outcome_classes_required")
    training = dict(requested=fit, state="not_requested" if not fit else "not_ready",
        reason_codes=list(reasons), model=None, folds=[], predictions=[], calibration=None,
        grouping_audit=[], final_grouping=None)
    bindings = dict(run_id=run.run_id, report_sha256=latest["report_sha256"],
        dataset_fingerprint=dataset_report["dataset_fingerprint"], entity=task["candidate_index"],
        head_set_sha256=_sha(heads), selected_head=heads[task["candidate_index"] + 1],
        cohort_report_sha256=cohort_report["report_sha256"], task_binding=task_binding,
        strategy_config_sha256=_sha(config), cost_profile=cost_profile, sources=sources)
    trial_receipt = None
    if fit:
        check()
        registration = dict(
            experiment_name="capture_research_grouped_training", sources=sources,
            dataset={key: value for key, value in bindings.items() if key != "sources"},
            controls={**controls, "feature_schema": FEATURE_SCHEMA, "feature_order": list(FEATURE_ORDER),
                "label_time_mode": "simulated_model_time_with_sealed_scan_proxy_v1",
                "corpus_sha256": _sha(rows)},
            baseline={"basis": "one_immutable_initial_train_task", "task": task_binding},
            split_policy={"initial_train": split_spec["initial_train"],
                "reserved_phase2_splits": split_spec, "grouping_policy": "entry_utc_day_v1",
                "historical_forward_availability_verified": False,
                "cost_policy": "exogenous_fixed_research_scenario_calibrated_by_initial_train_end",
                "calibration_purge": "whole_utc_day_overlap_purge_without_extra_embargo"})
        if _registered_fit is not None:
            registration["controls"]["capture_fit_owner"] = _registered_fit.prepare(registration)
            if _registered_fit.mode == "resume-registered":
                registration["existing"] = "required"
        trial_receipt = register_planned_trial(registry_root, trial_id, **registration)
        if _registered_fit is not None:
            _registered_fit.consume(trial_receipt)
    if fit and not reasons:
        try:
            fitted = expanding_walk_forward_fit(labels, feature_order=FEATURE_ORDER,
                min_train=controls["min_train"], test_size=controls["test_size"],
                purge=timedelta(seconds=controls["purge_seconds"]), ridge=controls["ridge"],
                calibration_fraction=controls["calibration_fraction"], min_calibration=controls["min_calibration"],
                final_as_of=end, skip_unready_folds=True, grouping_policy="entry_utc_day_v1",
                checkpoint=check)
        except ValueError as error:
            known = {
                "purge leaves no valid grouped walk-forward folds": "no_ready_grouped_walk_forward_fold",
                "probability calibration requires both outcome classes": "calibration_requires_both_classes",
                "insufficient rows for grouped disjoint calibration": "insufficient_disjoint_calibration_rows",
                "grouped calibration purge leaves too few fitting rows": "calibration_purge_insufficient_fit_rows",
            }
            if str(error) not in known:
                raise
            training["reason_codes"] = [known[str(error)]]
        else:
            training.update(state="fitted", reason_codes=[], model=dict(kind="capture_research_model_v1",
                feature_schema=FEATURE_SCHEMA, **_FLAGS, parameters=asdict(fitted.final_model)),
                folds=[asdict(value) for value in fitted.folds],
                predictions=[asdict(value) for value in fitted.predictions],
                calibration=asdict(fitted.calibration), grouping_audit=fitted.grouping_audit,
                final_grouping=fitted.final_grouping)
    check()
    run._revalidate_sources()
    if (phase2._publication_heads(run, report, tasks) != heads
            or phase2._read_phase2_latest(phase2_output)["report_sha256"] != latest["report_sha256"]
            or phase2.verify_replay_dataset(dataset_path)["dataset_fingerprint"] != dataset_report["dataset_fingerprint"]
            or phase2._publication_read(manifest_path, maximum_bytes=16 * 1024 * 1024)[1] != manifest_raw
            or _sources(paths) != sources):
        raise ValueError("capture research source, dataset or confirmed heads changed")
    result = dict(schema_version=1, kind="capture_research_training_v1", **_FLAGS,
        bindings=bindings, trial_registration=trial_receipt,
        feature_schema=FEATURE_SCHEMA, feature_order=list(FEATURE_ORDER),
        time_axes=dict(mode="simulated_model_time_with_sealed_scan_proxy_v1",
            candidate="sealed_capture_scan_at_native_entry", decision_lower="same_sealed_scan_proxy",
            label_available="simulated_native_campaign_exit", export_observed_at=observed,
            historical_forward_availability_verified=False),
        scope=dict(selected="initial_train", start=start, end=end,
            oos_and_final_holdout_reserved=True, selected_cohort_complete=cohort_report["complete"],
            reservation_basis="no_fit_rows_from_phase2_oos_or_holdout_timestamps",
            boundary_utc_day_independence_verified=False,
            cost_policy="exogenous_fixed_research_scenario_calibrated_by_initial_train_end",
            outer_purge="whole_utc_day_max_label_ready_before_min_test_decision_minus_purge",
            calibration_purge="whole_utc_day_max_label_ready_before_min_calibration_decision_no_extra_embargo"),
        counts=dict(native_complete_campaigns=native_count, accepted=len(rows), utc_day_groups=groups,
            excluded=dict(rejected), unresolved_campaigns=cohort_report["aggregate"]["unresolved_campaigns"],
            nonselected_task_accounts=len(tasks) - 1,
            reserved_oos_campaigns=sum(value["cohort_research"]["aggregate"]["complete_campaigns"]
                for value in report["evaluations"] if value["task"]["scope"] != "initial_train")),
        rows=rows, controls=controls, readiness=dict(
            preconditions_satisfied=not reasons, precondition_reason_codes=reasons,
            ready_for_fit=(training["state"] == "fitted") if fit else (False if reasons else None),
            reason_codes=training["reason_codes"]),
        training=training, limitations=["scan_features_are_research_proxies_not_original_decision_receipts",
            "model_time_label_availability_is_not_actual_historical_forward_availability",
            "complete_campaign_selection_and_gap_flatstarts_can_bias_results",
            "shared_portfolio_campaigns_are_not_statistically_independent",
            "prior_strategy_and_cost_selection_are_not_verified_independent",
            "runtime_feature_schema_and_model_activation_are_out_of_scope"])
    result = _plain(result)
    return {**result, "report_sha256": _sha(result)}
