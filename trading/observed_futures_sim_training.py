"""Prepare fit inputs from booked FUTURES SIM campaigns in an explicit snapshot."""

from collections import Counter
from dataclasses import asdict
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
    MAX_REPORT_BYTES, MAX_SECONDS, _controls, _plain, _sha, _sources,
    capture_fit_registry_paths, read_capture_fit_registry_plan,
)
from trading.expectancy_training import (
    GroupedCandidateLabel, expanding_walk_forward_fit, grouped_walk_forward_readiness,
)
from trading.observed_futures_sim_campaign import (
    FuturesSimJournalUnavailable, ObservedFuturesSimEvidenceConflict, _scan_observed_futures_sim,
)


class ObservedFuturesSimSnapshotBusy(TimeoutError):
    """SQLite contention prevented a consistent read of the SIM snapshot."""


class ObservedFuturesSimStandChanged(ValueError):
    """A complete observation no longer matches the expected fit input."""


_SOURCE_FILES = (
    "trading/observed_futures_sim_training.py",
    "trading/observed_futures_sim_campaign.py",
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

    # Represent the receipt at datetime precision without rounding into the next UTC day.
    numerator, denominator = receipt.as_integer_ratio()
    candidate = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(
        microseconds=numerator * 1000 // denominator)
    closed = datetime.fromisoformat(observation["label_closed_time"])
    if closed.timestamp() * 1000 <= filled:
        # Same-second booking timestamps are lower bounds. Purge conservatively
        # through the end of that second rather than inventing a close instant.
        closed += timedelta(seconds=1)
        if closed.timestamp() * 1000 <= filled:
            raise FuturesSimJournalUnavailable("closed_second_precedes_entry_fill")
    available = datetime.fromtimestamp(observation["label_available_by_ms"] / 1000, timezone.utc)
    decision_lower = datetime.fromtimestamp(lower / 1000, timezone.utc)
    return GroupedCandidateLabel(candidate_time=candidate, decision_lower_time=decision_lower,
        label_closed_time=closed, label_available_time=available, entry_id=observation["entry_id"],
        features={**observation["features"], "spread_bps": spread},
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
    except sqlite3.OperationalError as exc:
        code = getattr(exc, "sqlite_errorcode", None)
        if type(code) is int and (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise ObservedFuturesSimSnapshotBusy("observed FUTURES SIM snapshot is busy") from exc
        raise
    coverage.pop("fit_qualified")
    controls = _controls(1000, 200, 8 * 86400, 1.0, .20, 30)
    readiness = grouped_walk_forward_readiness(accepted, feature_order=FEATURE_ORDER,
        min_train=controls["min_train"], test_size=controls["test_size"],
        purge=timedelta(seconds=controls["purge_seconds"]),
        calibration_fraction=controls["calibration_fraction"], min_calibration=controls["min_calibration"],
        final_as_of=as_of)
    if _observed_sources() != sources:
        raise ValueError("observed FUTURES SIM training sources changed during readiness")
    binding = dict(kind="observed_futures_sim_inputs_v1", bot_name="FUTURES", mode="SIM",
        venue="mexc", market_type="swap", deploy_build_id=entry_build_id, deploy_manifest_sha256=manifest_sha256,
        feature_order=list(FEATURE_ORDER), label_policy="booked_net_over_entry_notional_bps_v1",
        feature_policy="original_prefill_plus_arrival_bbo_v1",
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
                                        expected_sources, trial):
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
            raise TimeoutError("observed FUTURES SIM fit exceeded its time budget")

    registration = dict(experiment_name="observed_futures_sim_grouped_training",
        sources=binding["sources"],
        dataset=dict(input_sha256=prepared["input_sha256"], corpus_sha256=binding["corpus_sha256"],
                     deploy_manifest_sha256=manifest_sha256),
        controls={**controls, "feature_order": list(FEATURE_ORDER), "label_policy": binding["label_policy"],
                  "feature_policy": binding["feature_policy"]},
        baseline={"basis": "original_booked_futures_sim_positions"},
        split_policy={"grouping_policy": controls["grouping_policy"], "require_full_test_folds": True,
                      "outer_purge_seconds": controls["purge_seconds"]})
    registration["controls"]["capture_fit_owner"] = trial.prepare(registration)
    if trial.mode == "resume-registered":
        registration["existing"] = "required"
    receipt = register_planned_trial(trial.database.parent.parent, trial.trial_id, **registration)
    trial.consume(receipt)
    config = {**controls, "purge": timedelta(seconds=controls["purge_seconds"])}
    del config["purge_seconds"]
    fitted = expanding_walk_forward_fit(labels, feature_order=FEATURE_ORDER, final_as_of=as_of,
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


def observed_futures_sim_attempt(registry, output, *, input_sha256):
    """A durable STARTED marker cannot grant another evaluation."""
    import json

    from tools.futures_capture_phase2 import Phase2PublicationBusy, _publication_lock, _publication_read
    from trading.file_paths import checked_path, io_path

    trial_id = observed_futures_sim_trial_id(input_sha256)
    _, database, directory = capture_fit_registry_paths(registry, trial_id)
    started = checked_path(directory / "started.json", label="observed SIM started trial")
    exported = io_path(output).exists()
    started_present = io_path(started).is_file()
    if started_present:
        # STARTED precedes fitting, and the report becomes visible before
        # confirm_export. Neither state is final while the writer owns it.
        if not io_path(checked_path(directory / "publication.lock", label="observed SIM fit lock")).is_file():
            raise ValueError("observed SIM started trial has no publication lock")
        try:
            with _publication_lock(directory):
                exported = io_path(output).exists()
        except Phase2PublicationBusy:
            return {"state": "busy", "trial_id": trial_id}
    row = read_capture_fit_registry_plan(database, trial_id)
    if row is not None:
        if row[0] != "observed_futures_sim_grouped_training" or row[1] != "PLANNED" or row[2] is None:
            raise ValueError("existing observed SIM trial has an invalid plan")
        params = json.loads(row[2])
        if params["dataset"]["input_sha256"] != input_sha256:
            raise ValueError("existing observed SIM trial does not match the input stand")
    if exported:
        report, _ = _publication_read(output, maximum_bytes=MAX_REPORT_BYTES)
        report_hash = report.pop("report_sha256", None)
        receipt = report.get("trial_registration", {})
        if (row is None or not started_present or report_hash != _sha(report)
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
        return {"state": "exported", "trial_id": trial_id, "report_sha256": report_hash}
    if started_present:
        return {"state": "started_without_local_export", "trial_id": trial_id}
    return {"state": "pending", "trial_id": trial_id}
