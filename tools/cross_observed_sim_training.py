"""Read-only research inputs for forecasting a marked CROSS SIM basket."""

from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import time

from tools.cross_retention_holdout import CrossSnapshotChanged, _closed_snapshot_identity, _scheduled_decision_grid, _utc
from trading.expectancy_training import (
    GROUPED_UTC_DAY_POLICY, GroupedCandidateLabel, expanding_walk_forward_fit, grouped_walk_forward_readiness,
)
from trading.file_paths import checked_path, io_path
from trading.observed_cross_sim_campaign import summarize_observed_cross_sim


FEATURE_ORDER = ("prior_long_rank_mean", "prior_short_rank_mean", "prior_rank_spread", "prior_ranked_universe")
MIN_TRAIN = 1000
TEST_SIZE = 200
PURGE = timedelta(days=8)
CALIBRATION_FRACTION = 0.20
MIN_CALIBRATION = 30
RIDGE = 1.0
_EXPERIMENT = "observed_cross_sim_grouped_training"
_REPORT_KIND = "observed_cross_sim_training_v1"
_SOURCE_PATHS = (
    "bot_utils/__init__.py", "bot_utils/atomic_publish.py", "bot_utils/futures_exits.py",
    "bot_utils/futures_funding.py", "bot_utils/futures_order.py", "bot_utils/network_retry.py",
    "core/cross_bot.py", "core/database.py", "core/futures_bot.py", "core/futures_bot_exits.py",
    "core/futures_bot_reconcile.py", "core/futures_bot_scan.py", "core/logger.py",
    "research_runtime.py", "sqlite_safety.py", "sqlite_snapshot.py", "requirements.lock.txt",
    "tools/cross_observed_sim_training.py", "tools/cross_retention_holdout.py", "tools/futures_capture_phase2.py",
    "tools/profit_research.py", "tools/simulation_workspace.py",
    "trading/candidate_feature_evidence.py", "trading/candidate_microstructure.py", "trading/capture_replay_validation.py",
    "trading/carry_sim.py",
    "trading/capture_research_training.py", "trading/experiment_registry.py", "trading/experiment_registry_contract.py",
    "trading/cross_execution_policy.py", "trading/cross_rebalance_evidence.py",
    "trading/cross_rebalance_journal.py", "trading/cross_rebalance_recovery.py",
    "trading/cross_sim_boundary_marks.py", "trading/cross_sim_exit_depth.py", "trading/cross_sim_funding_schedule.py",
    "trading/cross_sim_slot_ranking.py", "trading/cross_sim_slot_time.py", "trading/cross_slot_returns.py",
    "trading/entry_executor.py", "trading/entry_quality.py", "trading/execution_cost_model.py", "trading/execution_policy.py",
    "trading/execution_quality.py", "trading/expectancy_telemetry.py", "trading/expectancy_training.py",
    "trading/file_paths.py", "trading/funding_evidence.py", "trading/funding_forward_corpus.py",
    "trading/futures_reduce_fill_ledger.py", "trading/futures_sim_close_build.py", "trading/futures_sim_entry_build.py",
    "trading/loaded_code_identity.py", "trading/native_training_qualification.py", "trading/observed_cross_sim_campaign.py",
    "trading/observed_sim_snapshot.py",
    "trading/orderflow_experiment.py", "trading/original_close_capture.py", "trading/original_cross_runtime_capture.py",
    "trading/original_futures_public_capture.py", "trading/original_persistence_receipts.py",
    "trading/original_recovery_capture.py", "trading/profit_research_runner.py", "trading/promotion_gate.py",
    "trading/settled_funding_model.py", "trading/sim_evidence_availability.py",
    "trading/sim_trade_fragment_availability.py", "trading/xsec_signal.py",
)


class CrossSimSnapshotInvalid(ValueError):
    pass


class CrossSimSnapshotUnavailable(FileNotFoundError):
    """The training snapshot could not be opened for reading."""


class CrossSimExportInvalid(ValueError):
    """The local report does not verify against the registered CROSS fit."""


class CrossSimFitBudgetExceeded(TimeoutError):
    """The registered fit reached its own computation deadline."""


def _digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _training_snapshot_identity(database):
    try:
        return _closed_snapshot_identity(database)
    except CrossSnapshotChanged as exc:
        if not isinstance(exc.__cause__, FileNotFoundError):
            raise
        raise CrossSimSnapshotUnavailable("CROSS SIM snapshot unavailable") from exc
    except (FileNotFoundError, PermissionError) as exc:
        raise CrossSimSnapshotUnavailable("CROSS SIM snapshot unavailable") from exc


def _ordered_slots(rows):
    indexed = defaultdict(list)
    for row in rows:
        indexed[row["start_ms"]].append(row)
    return indexed


def _source_pins():
    workspace = Path(__file__).resolve().parents[1]
    return {name: sha256((workspace / name).read_bytes()).hexdigest() for name in _SOURCE_PATHS}


def _prior_rank_features(decision):
    scores = [score for _, score in decision["ranked"]]
    k = min(decision["params"]["k_per_side"], len(scores) // 2)
    if k <= 0:
        raise ValueError("CROSS slot features require both sides of the prior ranking")
    return dict(prior_long_rank_mean=math.fsum(scores[:k]) / k,
                prior_short_rank_mean=math.fsum(scores[-k:]) / k,
                prior_rank_spread=scores[0] - scores[-1],
                prior_ranked_universe=decision["universe_count"])


def prepare_observed_cross_sim_inputs(snapshot_root, *, venue, strategy, manifest_sha256,
                                      as_of, slot_start, slot_end, slot_interval_seconds):
    """Use prior-slot evidence for the next basket's marked outcome."""
    if strategy not in ("baseline", "retention_buffer3"):
        raise ValueError("choose one original CROSS SIM strategy")
    if type(manifest_sha256) is not str or re.fullmatch(r"[0-9a-f]{64}", manifest_sha256) is None:
        raise ValueError("CROSS SIM readiness requires one execution manifest SHA-256")
    start, end, as_of = map(_utc, (slot_start, slot_end, as_of))
    if start.microsecond or end.microsecond or end > as_of:
        raise ValueError("CROSS SIM readiness requires a complete slot window before the cutoff")
    grid = _scheduled_decision_grid(start, end, slot_interval_seconds)
    prior_start = start - timedelta(seconds=slot_interval_seconds)
    sources = _source_pins()

    root = checked_path(snapshot_root, label="CROSS SIM research snapshot")
    database = checked_path(root / "data" / "trading_bot.db", label="CROSS SIM research database")
    before = _training_snapshot_identity(database)
    try:
        report = summarize_observed_cross_sim(root, venue=venue, as_of=as_of,
            slot_window=(prior_start, end), marked_slot_net=True, slot_decision_strategy=strategy,
            immutable_snapshot=True)
    except ValueError as exc:
        raise CrossSimSnapshotInvalid(str(exc)) from exc
    except FileNotFoundError as exc:
        raise CrossSimSnapshotUnavailable("CROSS SIM snapshot unavailable") from exc
    except sqlite3.DatabaseError as exc:
        code = (getattr(exc, "sqlite_errorcode", None) or 0) & 255
        if code == sqlite3.SQLITE_CANTOPEN:
            raise CrossSimSnapshotUnavailable("CROSS SIM snapshot unavailable") from exc
        if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
            raise CrossSimSnapshotInvalid("Invalid CROSS SIM snapshot database") from exc
        raise
    if _training_snapshot_identity(database) != before:
        raise CrossSnapshotChanged("CROSS SIM research snapshot changed during the read")
    if _source_pins() != sources:
        raise ValueError("CROSS SIM training sources changed during the read")

    inventory = report["slot_decision_inventory"]
    marked = report["marked_slot_net_evidence"]
    decisions, outcomes = map(_ordered_slots, (inventory["slots"], marked["slots"]))
    samples, members, gaps = [], [], Counter()
    build_ids, role_digests = set(), {}
    for slot in grid:
        prior = decisions[slot - grid.step]
        current = decisions[slot]
        target = outcomes[slot]
        residual = []
        if len(prior) != 1 or prior[0]["end_ms"] != slot or prior[0]["decision"] is None:
            residual.append("prior_slot_rank_unproven")
        if len(current) != 1 or current[0]["end_ms"] != slot + grid.step or current[0]["decision"] is None:
            residual.append("target_slot_strategy_unproven")
        if len(target) != 1 or target[0]["end_ms"] != slot + grid.step:
            residual.append("marked_basket_outcome_unproven")
        if residual:
            gaps.update(residual)
            continue
        rank, target_rank, outcome = prior[0]["decision"], current[0]["decision"], target[0]
        if rank.get("available_by_ms") is None or rank["available_by_ms"] >= slot:
            gaps["prior_rank_unavailable_before_forecast"] += 1
            continue
        if (outcome["strategy"] != strategy
                or rank.get("target_risk_sha256") != outcome["preceding_target_sha256"]):
            gaps["marked_basket_prior_journal_binding_differs"] += 1
            continue
        if target_rank.get("target_risk_sha256") != outcome.get("target_risk_sha256") or not target_rank.get("target_risk_sha256"):
            gaps["marked_basket_target_journal_binding_differs"] += 1
            continue
        if outcome["execution_manifest_sha256"] != manifest_sha256:
            gaps["marked_basket_execution_manifest_differs"] += 1
            continue
        rank_build = rank.get("rank_process_build")
        if rank_build is None:
            gaps["prior_rank_execution_build_unproven"] += 1
            continue
        if (rank_build["deploy_manifest_sha256"] != manifest_sha256
                or rank_build["deploy_build_id"] != outcome["execution_build_id"]):
            gaps["prior_rank_execution_build_differs"] += 1
            continue
        target_build = target_rank.get("rank_process_build")
        if target_build is None or (target_build["deploy_manifest_sha256"], target_build["deploy_build_id"]) != (
                manifest_sha256, outcome["execution_build_id"]):
            gaps["target_rank_execution_build_unproven_or_differs"] += 1
            continue
        available_by = outcome["label_available_by_ms"]
        if not outcome["end_ms"] <= available_by <= as_of.timestamp() * 1000:
            gaps["marked_basket_label_availability_unproven"] += 1
            continue
        target_available_by = target_rank.get("available_by_ms")
        if target_available_by is None or target_available_by > available_by:
            gaps["target_rank_unavailable_at_label_cutoff"] += 1
            continue
        gross = math.fsum(v["opening_mark_usdt"] + v["opens_usdt"] for v in outcome["sides"].values())
        if not math.isfinite(gross) or gross <= 0:
            gaps["marked_basket_has_no_gross_exposure"] += 1
            continue

        for roles in (outcome["loaded_roles"], rank_build["loaded_roles"], target_build["loaded_roles"]):
            for role, fingerprint in roles.items():
                if role_digests.setdefault(role, fingerprint) != fingerprint:
                    raise ValueError("one CROSS SIM manifest has conflicting execution role fingerprints")
        build_ids.add(outcome["execution_build_id"])
        forecast = datetime.fromtimestamp(slot / 1000, timezone.utc)
        closes = datetime.fromtimestamp(outcome["end_ms"] / 1000, timezone.utc)
        numerator, denominator = available_by.as_integer_ratio()
        ceiling_us = -(-numerator * 1000 // denominator)
        label_available = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=ceiling_us)
        identity = _digest([venue, "CROSS", "SIM", strategy, slot])
        features = _prior_rank_features(rank)
        label = outcome["net_usdt"] * 10000 / gross
        samples.append(GroupedCandidateLabel(entry_id=identity, cluster_id=forecast.strftime("utc-day:%Y-%m-%d"),
            candidate_time=forecast, decision_lower_time=forecast, label_closed_time=closes,
            label_available_time=label_available, features=features, net_return_bps=label))
        members.append(dict(slot_start_ms=slot, entry_id=identity, prior_rank_sha256=rank["rank_receipt_sha256"],
            prior_rank_available_by_ms=rank["available_by_ms"], prior_rank_build=rank_build,
            target_rank_sha256=target_rank["rank_receipt_sha256"], target_rank_build=target_build,
            target_rank_available_by_ms=target_available_by,
            marked_outcome_sha256=_digest(outcome), features=features, net_return_bps=label))
    if len(build_ids) > 1:
        raise ValueError("one CROSS SIM manifest has conflicting execution build identities")
    readiness = grouped_walk_forward_readiness(samples, feature_order=FEATURE_ORDER,
        min_train=MIN_TRAIN, test_size=TEST_SIZE, purge=PURGE, final_as_of=as_of,
        calibration_fraction=CALIBRATION_FRACTION, min_calibration=MIN_CALIBRATION)
    stand = dict(venue=venue, bot_name="CROSS", mode="SIM", strategy=strategy,
        execution_manifest_sha256=manifest_sha256, build_id=next(iter(build_ids), None),
        execution_roles=role_digests, cadence_seconds=slot_interval_seconds, feature_order=list(FEATURE_ORDER),
        feature_policy="prior_acknowledged_slot_ranking_v1", label_policy="marked_net_over_gross_basis_bps_v1",
        corpus_sha256=_digest(members), sources=sources,
        controls=dict(min_train=MIN_TRAIN, test_size=TEST_SIZE, purge_seconds=int(PURGE.total_seconds()),
                      calibration_fraction=CALIBRATION_FRACTION, min_calibration=MIN_CALIBRATION, ridge=RIDGE,
                      grouping_policy=GROUPED_UTC_DAY_POLICY, require_full_test_folds=True, skip_unready_folds=True))
    # Keep the requested window in the readback while keying future fit admission to accepted evidence.
    inputs = dict(stand, window=[start.isoformat(), end.isoformat()])
    return dict(kind="observed_cross_sim_training_readiness_v1", inputs=inputs, input_sha256=_digest(inputs),
        training_stand_sha256=_digest(["observed_cross_sim_training_stand_v1", stand]) if members else None,
        snapshot_sha256=before[0]["sha256"], as_of=as_of.isoformat(), readiness=readiness,
        expected_slots=len(grid), accepted_slots=len(samples), qualification_gaps=dict(sorted(gaps.items())),
        scan_marked_outcome_gaps_including_prior_slot=marked["gaps"],
        unresolved_schedules=inventory["unresolved_slot_schedules"],
        research_only=True, fit_executed=False, prior_rank_execution_build_attested=bool(samples),
        promotion_eligible=False, ready_for_fit=not readiness["reason_codes"]), samples


def _existing_fit(trial):
    from tools.futures_capture_phase2 import _publication_read
    from trading.capture_research_training import MAX_REPORT_BYTES, _sha, _trial_identity, read_capture_fit_registry_plan

    started = checked_path(trial.started, label="CROSS SIM started trial")
    if not io_path(started).exists():
        trial.check_unstarted()
        return None
    row = read_capture_fit_registry_plan(trial.database, trial.trial_id)
    if row is None or row[:2] != (_EXPERIMENT, "PLANNED") or row[2] is None:
        raise ValueError("CROSS SIM started fit has no original registration")
    plan = json.loads(row[2])
    owner, _ = _publication_read(started, maximum_bytes=64 * 1024)
    expected_owner = dict(plan["controls"]["capture_fit_owner"])
    marker_identity = expected_owner.pop("prepared_file_identity")
    if (plan["dataset"]["trial_id"] != trial.trial_id or owner != expected_owner
            or owner["registry_identity"] != trial.database_identity or owner["directory_identity"] != trial.directory_identity
            or owner["lock_identity"] != trial.lock_identity
            or owner["output"] != os.path.normcase(str(trial.output))):
        raise ValueError("CROSS SIM started fit owner differs from its registration")
    original_anchor = checked_path(owner["output_anchor"], label="registered CROSS SIM report directory")
    if (not trial.output.parent.is_relative_to(original_anchor)
            or _trial_identity(original_anchor, directory=True) != owner["output_anchor_identity"]):
        raise CrossSimExportInvalid("CROSS SIM report directory differs from its registration")
    trial.owner = owner
    trial.marker_identity = marker_identity
    trial.check_started()
    if not io_path(trial.output).exists():
        return dict(state="started_without_local_export", trial_id=trial.trial_id)
    try:
        report, raw = _publication_read(trial.output, maximum_bytes=MAX_REPORT_BYTES)
        binding = checked_path(trial.directory / "export-binding.json", label="CROSS SIM fit export binding")
        proof, _ = _publication_read(binding, maximum_bytes=64 * 1024)
        report_sha256 = report.pop("report_sha256", None)
        receipt = report.get("trial_registration")
        differs = (proof != {"export_sha256": sha256(raw).hexdigest(), "generation": owner["generation"]}
                or report_sha256 != _sha(report) or report.get("kind") != _REPORT_KIND
                or report.get("training_stand_sha256") != plan["dataset"]["training_stand_sha256"]
                or report.get("state") != "fitted" or type(receipt) is not dict
                or receipt.get("trial_id") != trial.trial_id or receipt.get("planned_params_sha256") != _sha(plan))
    except (ValueError, TypeError, OverflowError, RecursionError, FileNotFoundError) as exc:
        raise CrossSimExportInvalid("CROSS SIM export could not be verified") from exc
    if differs:
        raise CrossSimExportInvalid("CROSS SIM export differs from the registered fit")
    trial.confirm_export()
    return dict(state="exported", trial_id=trial.trial_id, report_sha256=report_sha256)


def _fit_and_export(trial, prepared, labels, verify_export_inputs, on_fit_started=None, *, worker=False):
    from tools.futures_capture_phase2 import _atomic_json
    from tools.simulation_workspace import _atomic_write, register_planned_trial
    from trading.capture_research_training import MAX_REPORT_BYTES, MAX_SECONDS, _plain, _sha, capture_fit_registry_access

    stand_sha256 = prepared["training_stand_sha256"]
    inputs = prepared["inputs"]
    controls = inputs["controls"]
    registration = dict(experiment_name=_EXPERIMENT, sources=inputs["sources"],
        dataset=dict(trial_id=trial.trial_id, training_stand_sha256=stand_sha256, corpus_sha256=inputs["corpus_sha256"],
                     venue=inputs["venue"], strategy=inputs["strategy"], manifest_sha256=inputs["execution_manifest_sha256"]),
        controls={**controls, "feature_order": list(FEATURE_ORDER), "feature_policy": inputs["feature_policy"],
                  "label_policy": inputs["label_policy"]},
        baseline={"basis": "original_booked_and_marked_cross_sim_slots"},
        split_policy={key: controls[key] for key in ("grouping_policy", "purge_seconds", "require_full_test_folds")})
    registration["controls"]["capture_fit_owner"] = trial.prepare(registration)
    with capture_fit_registry_access():
        receipt = register_planned_trial(trial.database.parent.parent, trial.trial_id, **registration,
                                         existing="required" if trial.mode == "resume-registered" else "veto")
    trial.consume(receipt)
    if on_fit_started is not None:
        on_fit_started(trial.trial_id)
    started = time.monotonic()

    def checkpoint():
        if time.monotonic() - started > MAX_SECONDS:
            raise CrossSimFitBudgetExceeded("CROSS SIM research fit exceeded its time budget")

    config = dict(controls)
    config["purge"] = timedelta(seconds=config.pop("purge_seconds"))
    fitted = expanding_walk_forward_fit(labels, feature_order=FEATURE_ORDER,
        final_as_of=datetime.fromisoformat(prepared["as_of"]), checkpoint=checkpoint, **config)
    verify_export_inputs()
    checkpoint()
    report = _plain(dict(kind=_REPORT_KIND, state="fitted", training_stand_sha256=stand_sha256,
        input_sha256=prepared["input_sha256"], inputs=inputs, snapshot_sha256=prepared["snapshot_sha256"],
        as_of=prepared["as_of"], trial_registration=receipt, research_only=True,
        promotion_eligible=False, runtime_model_changed=False, accepted_slots=len(labels),
        training=dict(model=asdict(fitted.final_model), calibration=asdict(fitted.calibration),
            folds=[asdict(fold) for fold in fitted.folds], predictions=[asdict(row) for row in fitted.predictions],
            grouping_audit=fitted.grouping_audit, final_grouping=fitted.final_grouping)))
    report_sha256 = _sha(report)
    raw = (json.dumps({**report, "report_sha256": report_sha256}, sort_keys=True, allow_nan=False) + "\n").encode()
    if len(raw) > MAX_REPORT_BYTES:
        raise ValueError("CROSS SIM training report exceeds the export byte limit")
    trial.check_started()
    _atomic_json(trial.directory / "export-binding.json",
                 {"export_sha256": sha256(raw).hexdigest(), "generation": trial.owner["generation"]})
    if worker:
        trial.publish_worker_report(raw)
    else:
        _atomic_write(trial.output, raw, existing="veto")
    trial.confirm_export()
    return dict(state="fitted", trial_id=trial.trial_id, report_sha256=report_sha256)


def _fit_namespaces(snapshot_root, registry_root, output_root, *, dedicated_snapshot=False):
    snapshot = checked_path(snapshot_root, label="CROSS SIM snapshot")
    registry = checked_path(registry_root, label="CROSS SIM research registry")
    output_dir = checked_path(output_root, label="CROSS SIM research reports")
    source = checked_path(Path(__file__).resolve().parents[1], label="TradingBot source")
    pairs = ((registry, snapshot), (output_dir, snapshot), (registry, source),
             (output_dir, source), (registry, output_dir))
    if dedicated_snapshot:
        pairs += ((snapshot, source),)
    for path, protected in pairs:
        if path.is_relative_to(protected) or protected.is_relative_to(path):
            raise ValueError("CROSS SIM fit requires separate source, snapshot, registry and report namespaces")
    return snapshot, registry, output_dir


def run_observed_cross_sim_fit(snapshot_root, *, registry_root, output_root, training_stand_sha256,
                               expected_sources=None, **options):
    """Fit at most once per ready stand in an explicit offline registry."""
    if type(training_stand_sha256) is not str or re.fullmatch(r"[0-9a-f]{64}", training_stand_sha256) is None:
        raise ValueError("CROSS SIM fit requires the full training stand SHA-256")
    snapshot, registry, output_dir = _fit_namespaces(snapshot_root, registry_root, output_root)
    prepared, labels = prepare_observed_cross_sim_inputs(snapshot, **options)
    if expected_sources is not None and prepared["inputs"]["sources"] != expected_sources:
        raise ValueError("observed CROSS SIM worker sources changed since startup")
    if prepared["training_stand_sha256"] != training_stand_sha256:
        raise CrossSnapshotChanged("CROSS SIM inputs differ from the requested training stand")
    if not prepared["ready_for_fit"]:
        return {**prepared, "state": "not_ready"}
    return _fit_prepared_cross_sim(snapshot, registry, output_dir, prepared, labels,
                                   options=options, worker=expected_sources is not None)


def _fit_prepared_cross_sim(snapshot, registry, output_dir, prepared, labels, *, options, worker,
                            workspace=None, on_fit_started=None):
    from sqlite_safety import _preflight_write_file
    from tools.futures_capture_phase2 import Phase2PublicationBusy
    from trading.capture_replay_validation import _read_connection
    from trading.capture_research_training import ObservedSimReportSharingBusy, capture_fit_registry_access, capture_fit_trial
    from trading.experiment_registry import _require_dedicated_registry

    training_stand_sha256 = prepared["training_stand_sha256"]

    def recheck():
        current, _ = prepare_observed_cross_sim_inputs(snapshot, **options)
        if (current["training_stand_sha256"] != training_stand_sha256
                or current["snapshot_sha256"] != prepared["snapshot_sha256"]):
            raise CrossSnapshotChanged("CROSS SIM snapshot or training inputs changed during fit")

    def recheck_sources():
        if _source_pins() != prepared["inputs"]["sources"]:
            raise ValueError("CROSS SIM worker sources changed during fit")

    def recheck_worker_snapshot():
        database = checked_path(snapshot / "data" / "trading_bot.db", label="CROSS SIM research database")
        if _training_snapshot_identity(database)[0]["sha256"] != prepared["snapshot_sha256"]:
            raise CrossSnapshotChanged("CROSS SIM snapshot changed before fit admission")
        recheck_sources()

    trial_id = "observed-cross-sim-" + training_stand_sha256
    output = output_dir / f"{trial_id}.json"
    database = checked_path(registry / "data" / "trading_bot.db", label="CROSS SIM registry database")
    _preflight_write_file(io_path(database), time.monotonic() + 1.0)
    with capture_fit_registry_access(), closing(_read_connection(database)) as connection:
        connection.row_factory = None
        _require_dedicated_registry(connection)
    try:
        with capture_fit_trial("auto", fit=True, registry_root=registry, trial_id=trial_id,
                               workspace=snapshot if workspace is None else workspace, output=output) as trial:
            result = _existing_fit(trial)
            if result is None:
                (recheck_worker_snapshot if worker else recheck)()
                # The polling worker fits the materialized labels with their admitted snapshot hash.
                # Replacing the input file after admission must not discard this export.
                verify_export_inputs = recheck_sources if worker else recheck
                try:
                    result = _fit_and_export(trial, prepared, labels, verify_export_inputs, on_fit_started, worker=worker)
                except (CrossSimFitBudgetExceeded, ObservedSimReportSharingBusy):
                    if not worker:
                        raise
                    result = _existing_fit(trial)
                    if result is None:
                        raise
    except Phase2PublicationBusy:
        result = dict(state="busy", trial_id=trial_id)
    except CrossSimExportInvalid:
        if not worker:
            raise
        result = dict(state="export_invalid", trial_id=trial_id)
    return {**result, "training_stand_sha256": training_stand_sha256, "accepted_slots": len(labels),
            "research_only": True, "promotion_eligible": False}


def _cross_worker_step(snapshot, registry, output, *, venue, strategy, manifest_sha256,
                       interval, lookback_slots, as_of, expected_sources, workspace=None, emit=None):
    from trading.capture_replay_validation import EvidenceReadBudgetExceeded
    from trading.capture_research_training import CaptureFitRegistryBusy
    from tools.cross_retention_holdout import CrossSnapshotBusy

    end = datetime.fromtimestamp(int(as_of.timestamp()) // interval * interval, timezone.utc)
    options = dict(venue=venue, strategy=strategy, manifest_sha256=manifest_sha256, as_of=as_of,
                   slot_start=end - timedelta(seconds=interval * lookback_slots), slot_end=end,
                   slot_interval_seconds=interval)
    try:
        prepared, labels = prepare_observed_cross_sim_inputs(snapshot, **options)
        if prepared["inputs"]["sources"] != expected_sources:
            raise ValueError("observed CROSS SIM worker sources changed since startup")
        stand = prepared["training_stand_sha256"]
        observation = dict(input_sha256=stand, accepted_slots=prepared["accepted_slots"])
        if not prepared["ready_for_fit"]:
            return dict(state="not_ready", readiness=prepared["readiness"],
                        qualification_gaps=prepared["qualification_gaps"], **observation)
        snapshot, registry, output = _fit_namespaces(snapshot, registry, output)
        on_fit_started = None if emit is None else lambda trial_id: emit(
            dict(state="fitting", trial_id=trial_id, **observation))
        fit = _fit_prepared_cross_sim(snapshot, registry, output, prepared, labels,
                                      options=options, worker=True, workspace=workspace,
                                      on_fit_started=on_fit_started)
        return dict(state=fit["state"], trial_id=fit.get("trial_id"), report_sha256=fit.get("report_sha256"),
                    **observation)
    except CrossSnapshotBusy:
        return {"state": "snapshot_busy"}
    except CaptureFitRegistryBusy:
        return {"state": "registry_busy"}
    except CrossSimSnapshotUnavailable:
        return {"state": "snapshot_unavailable"}
    except CrossSnapshotChanged:
        return {"state": "snapshot_changed"}
    except CrossSimSnapshotInvalid:
        return {"state": "snapshot_invalid"}
    except EvidenceReadBudgetExceeded as exc:
        return {"state": "snapshot_read_budget", "limit_kind": exc.limit_kind}


def observed_cross_sim_worker(snapshot_root, *, registry_root, output_root, venue, strategy, manifest_sha256,
                              interval, lookback_slots, poll_seconds, once, local_workspace=None):
    """Poll a dedicated snapshot or read-only installation journal for registered research."""
    from trading.cross_rebalance_evidence import risk_scope

    risk_scope(simulation=True, exchange_id=venue)
    if not 21600 <= interval <= 1209600 or interval % 3600 or not 1 <= lookback_slots < 10000:
        raise ValueError("CROSS SIM worker requires a supported slot cadence and read window")
    if not 5 <= poll_seconds <= 300:
        raise ValueError("CROSS SIM worker poll interval must be between 5 and 300 seconds")
    snapshot, registry, output = _fit_namespaces(
        snapshot_root, registry_root, output_root, dedicated_snapshot=local_workspace is None)
    if not all(io_path(root).is_dir() for root in (snapshot, registry, output)):
        raise ValueError("CROSS SIM worker requires existing research directories")
    workspace = None
    if local_workspace is not None:
        from trading.capture_training_jobs import _local_root
        from trading.observed_sim_snapshot import local_snapshot_workspace, read_local_sim_snapshot

        workspace, _, _ = _fit_namespaces(local_workspace, registry, output, dedicated_snapshot=True)
        if workspace.is_relative_to(snapshot) or snapshot.is_relative_to(workspace):
            raise ValueError("CROSS SIM local workspace must be separate from the installation")
        _local_root(workspace)
        if not io_path(workspace).is_dir():
            raise ValueError("CROSS SIM worker requires an existing local workspace")
        snapshot_workspace, workspace_identity = local_snapshot_workspace(workspace)
    sources = _source_pins()
    previous = None

    def publish(result):
        nonlocal previous
        raw = json.dumps(result, sort_keys=True, allow_nan=False)
        if raw != previous:
            print(raw, flush=True)
            previous = raw

    emit = None if once else publish
    while True:
        options = dict(venue=venue, strategy=strategy, manifest_sha256=manifest_sha256, interval=interval,
                       lookback_slots=lookback_slots, as_of=datetime.now(timezone.utc), expected_sources=sources,
                       emit=emit)
        if workspace is None:
            result = _cross_worker_step(snapshot, registry, output, **options)
        else:
            def consume(root):
                return _cross_worker_step(root, registry, output, workspace=workspace, **options)

            result = read_local_sim_snapshot(snapshot, snapshot_workspace, consume, workspace_identity=workspace_identity)
        publish(result)
        if once:
            return 0
        time.sleep(poll_seconds)
