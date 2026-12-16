"""Prepare fit inputs from booked FUTURES SIM campaigns in an explicit snapshot."""

from collections import Counter
from contextlib import nullcontext
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import math
from pathlib import Path
import re
import os
import sqlite3
import time

from trading.candidate_feature_evidence import FEATURE_ORDER
from trading.capture_research_training import (
    MAX_REPORT_BYTES, MAX_SECONDS, _controls, _plain, _sha, _sources, _trial_identity,
    capture_fit_registry_access, capture_fit_registry_paths, read_capture_fit_registry_plan,
)
from trading.expectancy_training import (
    GroupedCandidateLabel, expanding_walk_forward_fit, grouped_walk_forward_readiness,
)
from trading.observed_futures_sim_campaign import (
    FuturesSimJournalUnavailable, ObservedFuturesSimEvidenceConflict, _scan_observed_futures_sim,
)
from trading.profit_experiments import LinearExpectancyModel


class ObservedFuturesSimSnapshotBusy(TimeoutError):
    """SQLite contention prevented a consistent read of the SIM snapshot."""


class ObservedFuturesSimFitBudgetExceeded(TimeoutError):
    """The registered fit reached its own computation deadline."""


class ObservedFuturesSimStandChanged(ValueError):
    """A complete observation no longer matches the expected fit input."""


class ObservedFuturesSimExportConflict(ValueError):
    """The local export cannot be verified against the registered attempt."""


# The FUTURES SIM decision supplies the default zero for the LIVE-only spread
# input. The later SIM arrival spread is measured but unavailable at decision.
_FIT_FEATURE_ORDER = tuple(name for name in FEATURE_ORDER if name != "spread_bps")
_FIT_FEATURE_POLICY = "original_prefill_without_spread_v2"
_LABEL_POLICY = "booked_net_over_entry_notional_bps_v1"


@dataclass(frozen=True)
class ObservedFuturesSimResearchModel:
    """Verified published research output for one registered input stand."""

    trial_id: str
    input_sha256: str
    report_sha256: str
    model_sha256: str
    deploy_manifest_sha256: str
    deploy_build_id: str
    training_as_of: datetime
    model: LinearExpectancyModel
    publication_observation: dict | None = None


_SOURCE_FILES = (
    "trading/observed_futures_sim_training.py",
    "trading/observed_futures_sim_campaign.py",
    "trading/futures_entry_cost_research.py",
    "trading/candidate_feature_evidence.py",
    "trading/capture_replay_validation.py",
    "trading/capture_research_training.py",
    "trading/execution_cost_model.py",
    "trading/fee_math.py",
    "trading/expectancy_training.py",
    "trading/profit_experiments.py",
    "trading/profit_research_runner.py",
    "trading/sim_evidence_availability.py",
    "trading/sim_trade_fragment_availability.py",
    "trading/futures_sim_close_build.py",
    "trading/futures_sim_exit_quote.py",
    "trading/funding_evidence.py",
    "trading/funding_forward_corpus.py",
    "trading/settled_funding_model.py",
    "trading/capture_training_jobs.py",
    "trading/experiment_registry.py",
    "trading/experiment_registry_contract.py",
    "tools/futures_capture_train.py",
    "tools/futures_capture_phase2.py",
    "tools/simulation_workspace.py",
    "core/database.py",
    "core/constants.py",
    "sqlite_safety.py",
    "sqlite_snapshot.py",
    "trading/observed_sim_snapshot.py",
    "requirements.lock.txt",
)


def _observed_sources():
    root = Path(__file__).resolve().parents[1]
    return _sources({name: root / name for name in _SOURCE_FILES})


def observed_futures_sim_trial_id(input_sha256):
    if type(input_sha256) is not str or re.fullmatch(r"[0-9a-f]{64}", input_sha256) is None:
        raise ValueError("observed FUTURES SIM requires one full input SHA-256")
    return "observed-futures-sim-" + input_sha256


def _label(observation):
    receipt = observation.get("entry_arrival_receipt_ms")
    filled = observation.get("entry_fill_time_ms")
    if any(type(value) not in (int, float) or not math.isfinite(value) for value in (receipt, filled)):
        raise FuturesSimJournalUnavailable("missing_entry_quote_timing")
    lower = observation["decision_lower_ms"]
    if not lower <= receipt <= filled or filled - receipt > 1000:
        raise FuturesSimJournalUnavailable("inconsistent_entry_quote_timing")
    spread = observation.get("entry_spread_bps")
    if type(spread) not in (int, float) or not math.isfinite(spread) or spread < 0:
        raise FuturesSimJournalUnavailable("missing_entry_arrival_spread")

    # The later execution quote qualifies the cost evidence and anchors the
    # campaign split. It is not an input to the original expectancy decision.
    # Represent the receipt without rounding into the next UTC day.
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    numerator, denominator = receipt.as_integer_ratio()
    candidate = epoch + timedelta(microseconds=numerator * 1000 // denominator)
    closed = datetime.fromisoformat(observation["label_closed_time"])
    if closed.timestamp() * 1000 <= filled:
        # Same-second booking timestamps are lower bounds. Purge conservatively
        # through the end of that second rather than inventing a close instant.
        closed += timedelta(seconds=1)
        if closed.timestamp() * 1000 <= filled:
            raise FuturesSimJournalUnavailable("closed_second_precedes_entry_fill")
    # Preserve the direction of the bounds when datetime cannot represent
    # the measured fraction. Neither bound may make the purge less strict.
    numerator, denominator = observation["label_available_by_ms"].as_integer_ratio()
    available = epoch + timedelta(microseconds=-(-numerator * 1000 // denominator))
    numerator, denominator = lower.as_integer_ratio()
    decision_lower = epoch + timedelta(microseconds=numerator * 1000 // denominator)
    return GroupedCandidateLabel(candidate_time=candidate, decision_lower_time=decision_lower,
        label_closed_time=closed, label_available_time=available, entry_id=observation["entry_id"],
        features={name: observation["features"][name] for name in _FIT_FEATURE_ORDER},
        cluster_id="utc-day:" + candidate.strftime("%Y-%m-%d"),
        net_return_bps=10_000 * observation["booked_net_usdt"] / observation["entry_notional_usdt"])


def prepare_observed_futures_sim_inputs(snapshot_root, *, as_of, manifest_sha256):
    """Return read-only readiness and labels; the caller must separately own any fit."""
    if type(manifest_sha256) is not str or re.fullmatch(r"[0-9a-f]{64}", manifest_sha256) is None:
        raise ValueError("observed FUTURES SIM requires one full deployment manifest SHA-256")
    sources = _observed_sources()
    accepted, rejected, booking_builds = [], Counter(), Counter()
    corpus = sha256()
    entry_build_id = None
    build_ids = {}
    role_fingerprints = {}

    def consume(observation):
        nonlocal entry_build_id
        scope = observation["scope"]
        entry_build = scope.get("entry_process_build")
        if entry_build is None or entry_build["deploy_manifest_sha256"] != manifest_sha256:
            rejected["missing_or_other_entry_manifest"] += 1
            return
        if (scope["bot_name"], scope["mode"], scope["venue"], scope["market_type"]) != ("FUTURES", "SIM", "mexc", "swap"):
            rejected["other_execution_scope"] += 1
            return
        if observation["missing_evidence"]:
            rejected.update(observation["missing_evidence"])
            return
        fragments = observation["fragments"]
        build_id = entry_build["deploy_build_id"]
        process_builds = [entry_build]
        for fragment in fragments:
            origin = fragment["close_origin_process_build"]["process_build"]
            if origin["deploy_manifest_sha256"] != manifest_sha256:
                rejected["economic_close_manifest_differs"] += 1
                return
            if origin["deploy_build_id"] != build_id:
                rejected["economic_close_build_id_conflict"] += 1
                return
            booking = fragment["booking_process_build"]["process_build"]
            # A restarted writer can have a different manifest. The same
            # manifest cannot establish two different build identities.
            if (booking["deploy_manifest_sha256"] == manifest_sha256
                    and booking["deploy_build_id"] != build_id):
                rejected["booking_build_id_conflict"] += 1
                return
            process_builds.extend((origin, booking))
        try:
            label = _label(observation)
        except FuturesSimJournalUnavailable as exc:
            rejected[str(exc)] += 1
            return
        if max(label.label_closed_time, label.label_available_time) > as_of:
            rejected["label_not_ready_at_observed_cutoff"] += 1
            return
        for build in process_builds:
            manifest = build["deploy_manifest_sha256"]
            identity = build["deploy_build_id"]
            if build_ids.setdefault(manifest, identity) != identity:
                raise ObservedFuturesSimEvidenceConflict("one deployment manifest has conflicting build identities")
            for role, digest in build["loaded_roles"].items():
                if role_fingerprints.setdefault((manifest, role), digest) != digest:
                    raise ObservedFuturesSimEvidenceConflict("one deployment manifest has a conflicting execution role")
        entry_build_id = build_id
        accepted.append(label)
        corpus.update(bytes.fromhex(_sha(observation)))
        for fragment in fragments:
            booking = fragment["booking_process_build"]["process_build"]["deploy_manifest_sha256"]
            booking_builds[booking] += 1

    try:
        coverage = _scan_observed_futures_sim(
            snapshot_root, as_of=as_of, consume=consume, manifest_sha256=manifest_sha256)
    except sqlite3.DatabaseError as exc:
        code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
        if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise ObservedFuturesSimSnapshotBusy("observed FUTURES SIM snapshot is busy") from exc
        if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
            raise ObservedFuturesSimEvidenceConflict("invalid observed FUTURES SIM snapshot database") from exc
        raise
    coverage.pop("fit_qualified")
    controls = _controls(1000, 200, 8 * 86400, 1.0, .20, 30)
    readiness = grouped_walk_forward_readiness(accepted, feature_order=_FIT_FEATURE_ORDER,
        min_train=controls["min_train"], test_size=controls["test_size"],
        purge=timedelta(seconds=controls["purge_seconds"]),
        calibration_fraction=controls["calibration_fraction"], min_calibration=controls["min_calibration"],
        final_as_of=as_of)
    if _observed_sources() != sources:
        raise ValueError("observed FUTURES SIM training sources changed during readiness")
    binding = dict(kind="observed_futures_sim_inputs_v1", bot_name="FUTURES", mode="SIM",
        venue="mexc", market_type="swap", deploy_build_id=entry_build_id, deploy_manifest_sha256=manifest_sha256,
        feature_order=list(_FIT_FEATURE_ORDER), label_policy=_LABEL_POLICY,
        feature_policy=_FIT_FEATURE_POLICY,
        corpus_sha256=corpus.hexdigest(), sources=sources,
        controls={**controls, "require_full_test_folds": True})
    # Membership and verified receipts identify the stand. A later scan of the
    # same closed campaigns must not create a new registered fit.
    input_sha256 = _sha(binding)
    report = dict(kind="observed_futures_sim_training_readiness_v1", inputs=binding,
        input_sha256=input_sha256, trial_id=observed_futures_sim_trial_id(input_sha256),
        as_of=coverage["as_of"], coverage=coverage,
        readiness=readiness, qualification_gaps=dict(sorted(rejected.items())),
        booking_fragments_by_manifest=dict(sorted(booking_builds.items())),
        ready_for_fit=not readiness["reason_codes"], research_only=True, runtime_model_changed=False,
        promotion_eligible=False)
    return report, accepted


def fit_registered_observed_futures_sim(snapshot_root, *, as_of, manifest_sha256, input_sha256,
                                        expected_sources, trial, on_fit_started=None):
    """Consume the existing trial owner, fit once, and recheck the original inputs."""
    from tools.simulation_workspace import register_planned_trial

    if trial.trial_id != observed_futures_sim_trial_id(input_sha256):
        raise ValueError("registered observed FUTURES SIM trial does not match the input stand")
    prepared, labels = prepare_observed_futures_sim_inputs(snapshot_root, as_of=as_of,
                                                            manifest_sha256=manifest_sha256)
    if prepared["inputs"]["sources"] != expected_sources:
        raise ValueError("observed FUTURES SIM training sources changed before fit")
    if prepared["input_sha256"] != input_sha256:
        raise ObservedFuturesSimStandChanged("observed FUTURES SIM inputs changed before fit")
    if not prepared["ready_for_fit"]:
        raise ValueError("observed FUTURES SIM inputs are not fit ready")
    binding = prepared["inputs"]
    controls = binding["controls"]
    start = time.monotonic()

    def check():
        if time.monotonic() - start > MAX_SECONDS:
            raise ObservedFuturesSimFitBudgetExceeded("observed FUTURES SIM fit exceeded its time budget")

    registration = dict(experiment_name="observed_futures_sim_grouped_training",
        sources=binding["sources"],
        dataset=dict(input_sha256=prepared["input_sha256"], corpus_sha256=binding["corpus_sha256"],
                     deploy_manifest_sha256=manifest_sha256),
        controls={**controls, "feature_order": binding["feature_order"], "label_policy": binding["label_policy"],
                  "feature_policy": binding["feature_policy"]},
        baseline={"basis": "original_booked_futures_sim_positions"},
        split_policy={"grouping_policy": controls["grouping_policy"], "require_full_test_folds": True,
                      "outer_purge_seconds": controls["purge_seconds"]})
    registration["controls"]["capture_fit_owner"] = trial.prepare(registration)
    if trial.mode == "resume-registered":
        registration["existing"] = "required"
    with capture_fit_registry_access():
        receipt = register_planned_trial(trial.database.parent.parent, trial.trial_id, **registration)
    trial.consume(receipt)
    if on_fit_started is not None:
        on_fit_started()
    config = {**controls, "purge": timedelta(seconds=controls["purge_seconds"])}
    del config["purge_seconds"]
    fitted = expanding_walk_forward_fit(labels, feature_order=_FIT_FEATURE_ORDER, final_as_of=as_of,
                                        checkpoint=check, **config)
    current, _ = prepare_observed_futures_sim_inputs(snapshot_root, as_of=as_of, manifest_sha256=manifest_sha256)
    if current["inputs"]["sources"] != binding["sources"]:
        raise ValueError("observed FUTURES SIM training sources changed during fit")
    if current["input_sha256"] != prepared["input_sha256"]:
        raise ObservedFuturesSimStandChanged("observed FUTURES SIM inputs changed during fit")
    check()
    result = dict(kind="observed_futures_sim_training_v1", input_sha256=prepared["input_sha256"],
        inputs=binding, as_of=prepared["as_of"], trial_registration=receipt,
        research_only=True, promotion_eligible=False, runtime_model_changed=False,
        funding_basis="booked_public_rate_model",
        training=dict(state="fitted", model=asdict(fitted.final_model), calibration=asdict(fitted.calibration),
            folds=[asdict(fold) for fold in fitted.folds], predictions=[asdict(row) for row in fitted.predictions],
            grouping_audit=fitted.grouping_audit, final_grouping=fitted.final_grouping),
        counts=dict(accepted=prepared["readiness"]["accepted_rows"]))
    result = _plain(result)
    return {**result, "report_sha256": _sha(result)}


def _observed_export_binding(owner, raw):
    return dict(kind="observed_futures_sim_export_binding_v1", trial_id=owner["trial_id"],
                generation=owner["generation"], plan_sha256=owner["plan_sha256"],
                export_sha256=sha256(raw).hexdigest())


def bind_observed_futures_sim_export(trial, raw):
    """Bind the exact bytes under the STARTED owner's publication lock."""
    from tools.futures_capture_phase2 import _atomic_json

    trial.check_started()
    _atomic_json(trial.directory / "export-binding.json", _observed_export_binding(trial.owner, raw))


def observe_observed_futures_sim_publication(trial, raw):
    """Record a bounded observation of the durable export in the publishing process."""
    from tools.futures_capture_phase2 import _atomic_json, _publication_read
    from trading.entry_model_pin import _sample

    trial.check_started()
    _, published = _publication_read(trial.output, maximum_bytes=MAX_REPORT_BYTES)
    if raw != published:
        raise ValueError("observed SIM report changed during publication")
    interval = _sample()
    if interval["status"] == "known":
        observation = dict(kind="observed_futures_sim_publication_observation_v1",
            export_binding=_observed_export_binding(trial.owner, published), observed_interval=interval)
        _atomic_json(trial.directory / "publication-observation.json",
                     {**observation, "observation_sha256": _sha(observation)})


def observed_futures_sim_attempt(registry, output, *, input_sha256):
    """A durable STARTED marker cannot grant another evaluation."""
    return _observed_futures_sim_attempt(registry, output, input_sha256=input_sha256)


def read_observed_futures_sim_research_model(registry, output, *, input_sha256, manifest_sha256):
    """Read the verified model for isolated FUTURES SIM shadow research."""
    if type(manifest_sha256) is not str or re.fullmatch(r"[0-9a-f]{64}", manifest_sha256) is None:
        raise ValueError("explicit FUTURES SIM model manifest required")
    attempt = _observed_futures_sim_attempt(registry, output, input_sha256=input_sha256,
                                            model_manifest=manifest_sha256)
    if attempt["state"] != "exported":
        raise FuturesSimJournalUnavailable(attempt["state"])
    return attempt["research_model"]


def _observed_futures_sim_attempt(registry, output, *, input_sha256, model_manifest=None):
    from tools.futures_capture_phase2 import Phase2PublicationBusy, _publication_lock
    from trading.file_paths import checked_path, io_path

    trial_id = observed_futures_sim_trial_id(input_sha256)
    _, database, directory = capture_fit_registry_paths(registry, trial_id)
    started = checked_path(directory / "started.json", label="observed SIM started trial")
    exported = io_path(output).exists()
    started_present = io_path(started).is_file()
    lock = nullcontext()
    if started_present:
        # A report can be visible while its original publisher still owns it.
        lock = _publication_lock(directory, existing_only=True)
    try:
        with lock as lock_identity:
            if started_present:
                exported = io_path(output).exists()
            return _read_observed_futures_sim_attempt(
                database, started, output, trial_id, input_sha256, started_present, exported,
                model_manifest=model_manifest, lock_identity=lock_identity)
    except Phase2PublicationBusy:
        return {"state": "busy", "trial_id": trial_id}


def _read_observed_futures_sim_attempt(database, started, output, trial_id, input_sha256,
                                      started_present, exported, *, model_manifest, lock_identity):
    import json

    row = read_capture_fit_registry_plan(database, trial_id)
    params = None
    if row is not None:
        if row[0] != "observed_futures_sim_grouped_training" or row[1] != "PLANNED" or row[2] is None:
            raise ValueError("existing observed SIM trial has an invalid plan")
        params = json.loads(row[2])
        if params["dataset"]["input_sha256"] != input_sha256:
            raise ValueError("existing observed SIM trial does not match the input stand")
    if exported:
        try:
            return _read_observed_futures_sim_export(
                database, started, output, trial_id, input_sha256, started_present,
                params, model_manifest=model_manifest, lock_identity=lock_identity)
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError, FileNotFoundError) as exc:
            raise ObservedFuturesSimExportConflict(str(exc)) from exc
    if started_present:
        return {"state": "started_without_local_export", "trial_id": trial_id}
    return {"state": "pending", "trial_id": trial_id}


def _read_observed_futures_sim_export(database, started, output, trial_id, input_sha256,
                                    started_present, params, *, model_manifest, lock_identity):
    from tools.futures_capture_phase2 import _publication_read
    from trading.file_paths import checked_path, io_path

    report, raw = _publication_read(output, maximum_bytes=MAX_REPORT_BYTES)
    report_hash = report.pop("report_sha256", None)
    receipt = report.get("trial_registration", {})
    if (params is None or not started_present or type(receipt) is not dict
            or report_hash != _sha(report)
            or report.get("kind") != "observed_futures_sim_training_v1"
            or report.get("input_sha256") != input_sha256
            or _sha(report.get("inputs")) != input_sha256
            or report["training"]["state"] != "fitted"
            or receipt.get("trial_id") != trial_id or receipt.get("planned_params_sha256") != _sha(params)):
        raise ValueError("observed SIM export and original registration do not match")
    owner, _ = _publication_read(started, maximum_bytes=64 * 1024)
    expected_owner = dict(params["controls"]["capture_fit_owner"])
    identity = expected_owner.pop("prepared_file_identity")
    info = io_path(started).stat(follow_symlinks=False)
    if ((info.st_dev, info.st_ino) != tuple(identity) or owner != expected_owner
            or owner["output"] != os.path.normcase(str(output))):
        raise ValueError("observed SIM export owner is unconfirmed")
    binding_path = checked_path(started.with_name("export-binding.json"), label="observed SIM export binding")
    if not io_path(binding_path).is_file():
        raise ValueError("observed SIM export has no durable attempt binding")
    binding, _ = _publication_read(binding_path, maximum_bytes=64 * 1024)
    if binding != _observed_export_binding(owner, raw):
        raise ValueError("observed SIM export bytes differ from the registered attempt")
    result = {"state": "exported", "trial_id": trial_id, "report_sha256": report_hash}
    if model_manifest is not None or report["inputs"].get("feature_policy") == _FIT_FEATURE_POLICY:
        manifest = model_manifest if model_manifest is not None else params["dataset"]["deploy_manifest_sha256"]
        try:
            observation, _ = _publication_read(started.with_name("publication-observation.json"),
                                               maximum_bytes=64 * 1024)
        except FileNotFoundError:
            observation = None
        if observation is not None:
            _validate_publication_observation(observation, binding)
        research_model = _observed_research_model(report, report_hash, params, trial_id, manifest, observation)
        result["model_sha256"] = research_model.model_sha256
        if model_manifest is not None:
            result["research_model"] = research_model
    if (lock_identity != tuple(owner["lock_identity"])
            or _trial_identity(started.with_name("publication.lock")) != owner["lock_identity"]
            or _trial_identity(started.parent, directory=True) != owner["directory_identity"]
            or _trial_identity(database) != owner["registry_identity"]
            or _trial_identity(Path(owner["output_anchor"]), directory=True) != owner["output_anchor_identity"]):
        raise ValueError("observed SIM publication namespace differs from the registered attempt")
    return result


def _validate_publication_observation(observation, binding):
    from trading import expectancy_contract_codec as codec

    if (set(observation) != {"kind", "export_binding", "observed_interval", "observation_sha256"}
            or observation["kind"] != "observed_futures_sim_publication_observation_v1"
            or observation["export_binding"] != binding
            or observation["observation_sha256"] != _sha({key: value for key, value in observation.items()
                                                          if key != "observation_sha256"})):
        raise ValueError("registered FUTURES SIM publication observation differs")
    interval = observation["observed_interval"]
    codec._tree(interval)
    codec._shape(interval, codec._DEFS["ClockInterval"])
    codec._facts_and_clocks(interval)
    if interval["status"] != "known":
        raise ValueError("registered FUTURES SIM publication observation requires a bounded clock")


def _observed_research_model(report, report_hash, params, trial_id, manifest, observation):
    inputs = report["inputs"]
    controls = params["controls"]
    build_id = inputs.get("deploy_build_id")
    expected = dict(bot_name="FUTURES", mode="SIM", venue="mexc", market_type="swap",
        deploy_manifest_sha256=manifest, feature_order=list(_FIT_FEATURE_ORDER),
        feature_policy=_FIT_FEATURE_POLICY, label_policy=_LABEL_POLICY)
    required_controls = dict(min_train=1000, test_size=200, purge_seconds=8 * 86400,
                             require_full_test_folds=True)
    if (any(inputs.get(key) != value for key, value in expected.items())
            or type(build_id) is not str or re.fullmatch(r"[0-9a-f]{16}", build_id) is None
            or params["dataset"].get("deploy_manifest_sha256") != manifest
            or params["dataset"].get("corpus_sha256") != inputs.get("corpus_sha256")
            or any(controls.get(key) != expected[key] for key in ("feature_order", "feature_policy", "label_policy"))
            or any(controls.get(key) != value or inputs["controls"].get(key) != value
                   for key, value in required_controls.items())
            or report.get("funding_basis") != "booked_public_rate_model"
            or report.get("research_only") is not True
            or report.get("promotion_eligible") is not False
            or report.get("runtime_model_changed") is not False):
        raise ValueError("registered FUTURES SIM research model contract differs")
    training_as_of = datetime.fromisoformat(report["as_of"])
    if training_as_of.utcoffset() != timedelta(0):
        raise ValueError("registered FUTURES SIM model cutoff must be UTC")
    payload = report["training"]["model"]
    model = LinearExpectancyModel(**payload)
    model_sha256 = _sha(payload)
    if model.feature_order != _FIT_FEATURE_ORDER or _sha(asdict(model)) != model_sha256:
        raise ValueError("registered FUTURES SIM numeric model payload differs")
    return ObservedFuturesSimResearchModel(trial_id, report["input_sha256"], report_hash,
        model_sha256, manifest, build_id, training_as_of, model, observation)
