"""Verify a prospective CROSS SIM holdout and inspect its booked baseline evidence."""

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import sqlite3
import sys
import time

_ROOT = str(Path(__file__).resolve().parents[1])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from launcher.tool_processes import guard_tool_entrypoint

guard_tool_entrypoint(__file__, __name__)

from sqlite_safety import _preflight_write_file, harden_sqlite_connection
from tools.simulation_workspace import FileFingerprintChanged, _encode_planned_trial, _stable_file_fingerprint, _stat_identity
from trading.experiment_registry import _require_dedicated_registry
from trading.experiment_registry_contract import normalize_experiment_metadata
from trading.file_paths import checked_path, io_path, sqlite_file_uri


_REQUIRED_EVALUATOR_SOURCES = frozenset({
    "tools/cross_retention_holdout.py",
    "trading/candidate_microstructure.py",
    "trading/cross_retention_baseline_roles.py",
    "trading/cross_frozen_slot_evidence.py",
    "trading/cross_sim_exit_depth.py",
    "trading/cross_sim_slot_ranking.py",
    "trading/execution_cost_model.py",
    "trading/execution_quality.py",
    "trading/futures_sim_entry_build.py",
    "trading/loaded_code_identity.py",
    "trading/observed_cross_sim_campaign.py",
    "trading/sim_evidence_availability.py",
})
_SOURCE_PATH = re.compile(r"(?:[A-Za-z0-9_]+/)*[A-Za-z0-9_]+\.py")
_MARKED_RISK_COST_BPS = (5, 10)


def _utc(value):
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("CROSS retention holdout requires explicit timezones")
    return value.astimezone(timezone.utc)


def _read_plan(path):
    with io_path(path).open("rb") as stream:
        raw = stream.read(128 * 1024 + 1)
    if len(raw) > 128 * 1024:
        raise ValueError("CROSS retention plan exceeds read budget")
    plan = json.loads(raw)
    if type(plan) is not dict or plan.get("kind") != "cross_bitget_sim_retention_study_plan_v1":
        raise ValueError("unsupported CROSS retention plan")
    if any(type(plan.get(key)) is not dict for key in (
        "split", "dataset", "baseline", "evaluation_policies", "sources",
    )):
        raise ValueError("invalid CROSS retention plan fields")
    return plan, sha256(raw).hexdigest()


def _source_digest(path, *, maximum_bytes, label="frozen CROSS baseline"):
    digest = sha256()
    with io_path(checked_path(path, label=label)).open("rb") as stream:
        remaining = maximum_bytes
        while chunk := stream.read(min(65536, remaining + 1)):
            remaining -= len(chunk)
            if remaining < 0:
                raise ValueError(f"{label} exceeds read budget")
            digest.update(chunk)
    return digest.hexdigest()


def _verify_evaluator_sources(sources):
    if not _REQUIRED_EVALUATOR_SOURCES <= sources.keys():
        raise ValueError("CROSS evaluator source pins do not cover the holdout CLI and reader")
    for name, identity in sources.items():
        if name != "requirements.lock.txt" and _SOURCE_PATH.fullmatch(name) is None:
            raise ValueError("CROSS evaluator source pin must identify a repository source file")
        expected = identity["sha256"] if type(identity) is dict else identity
        actual = _source_digest(Path(_ROOT) / name, maximum_bytes=4 * 1024 * 1024,
                                label="CROSS evaluator source")
        if actual != expected:
            raise ValueError(f"CROSS evaluator source differs from registration: {name}")


def _verify_family(registry, plan, start):
    experiment = "observed_cross_sim_prospective_retention"
    path = checked_path(registry / "data" / "trading_bot.db", label="CROSS retention registry")
    _preflight_write_file(io_path(path), time.monotonic() + 1.0)
    with closing(harden_sqlite_connection(sqlite3.connect(
        sqlite_file_uri(path, mode="ro"), uri=True, timeout=1,
    ))) as connection:
        connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 256 * 1024)
        connection.execute("BEGIN")
        _require_dedicated_registry(connection)
        stored_trials = {row[0] for row in connection.execute("SELECT trial_id FROM experiment_registry LIMIT 3")}
        if stored_trials != set(plan["evaluation_policies"]):
            raise ValueError("CROSS retention registry does not contain exactly the prospective pair")
        stamps = set()
        for trial_id, controls in plan["evaluation_policies"].items():
            normalize_experiment_metadata(trial_id, experiment, "PLANNED")
            encoded = _encode_planned_trial(plan["sources"], plan["dataset"], controls,
                                            plan["baseline"], plan["split"])
            row = connection.execute("""SELECT experiment_name,status,
                CASE WHEN length(CAST(params_json AS BLOB))<=131072 THEN params_json END,
                CASE WHEN length(CAST(created_at AS BLOB))=19 THEN created_at END
                FROM experiment_registry WHERE trial_id=?""", (trial_id,)).fetchone()
            if row is None or row[:3] != (experiment, "PLANNED", encoded):
                raise ValueError("CROSS retention registration differs from the prospective plan")
            try:
                stamp = datetime.strptime(row[3], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
            except (ValueError, TypeError) as exc:
                raise ValueError("invalid CROSS retention registration timestamp") from exc
            if stamp.strftime("%Y-%m-%d %H:%M:%S") != row[3] or stamp >= start:
                raise ValueError("CROSS retention registration does not precede the prospective window")
            stamps.add(stamp)
        if len(stamps) != 1:
            raise ValueError("CROSS retention policies do not share one registration timestamp")


def verify_holdout_admission(plan_path, *, as_of):
    """Require a closed window and the exact pre-holdout baseline and variants."""
    path = checked_path(plan_path, label="prospective CROSS retention plan")
    plan, plan_digest = _read_plan(path)
    split = plan["split"]
    development, start, end = (_utc(datetime.fromisoformat(split[key])) for key in (
        "development_cutoff", "holdout_start", "holdout_end_exclusive",
    ))
    cutoff = _utc(as_of)
    if not start < end <= cutoff <= datetime.now(timezone.utc):
        raise ValueError("CROSS comparison requires a completed holdout and a nonfuture cutoff")
    if (start - development < timedelta(days=8) or end - start < timedelta(days=30)
            or any(day != day.replace(hour=0, minute=0, second=0, microsecond=0) for day in (start, end))
            or split.get("min_valid_days") != 30 or split.get("min_independent_positions") != 300
            or split.get("cohort_clock") != "rebalance_slot_start_utc"
            or split.get("cluster_key") != "scope_and_original_slot"
            or split.get("topups") != "same_original_slot" or split.get("whole_slot_only") is not True):
        raise ValueError("CROSS holdout split does not match the registered study")
    dataset = plan["dataset"]
    if (tuple(dataset.get(key) for key in ("bot", "mode", "venue", "market_type", "cohort"))
            != ("CROSS", "SIM", "bitget", "swap", "laboratory")):
        raise ValueError("unsupported CROSS retention evidence scope")
    plans = plan["evaluation_policies"]
    if len(plans) != 2 or any(type(value) is not dict for value in plans.values()):
        raise ValueError("CROSS retention requires two prospective policies")
    policies = {value["policy"]: value for value in plans.values()}
    if (set(policies) != {"original_compute_target_book", "retention_buffer3_book"}
            or policies["retention_buffer3_book"].get("hold_rank_buffer") != 3
            or policies["retention_buffer3_book"].get("variant_only_actions")
            != "require_independently_qualified_execution"):
        raise ValueError("CROSS retention policies do not match the prospective pair")

    baseline = plan["baseline"]
    rank_observer = policies["original_compute_target_book"].get("legacy_rank_observer")
    if rank_observer is not None and (
        type(rank_observer) is not dict or set(rank_observer) != {"rank_observer_sha256", "cadence_observer_sha256"}
        or any(type(pin) is not str or re.fullmatch(r"[a-f0-9]{64}", pin) is None for pin in rank_observer.values())
    ):
        raise ValueError("invalid prospective CROSS legacy ranking observer identity")
    boundary_observer = policies["original_compute_target_book"].get("legacy_boundary_observer")
    boundary_pins = {"boundary_observer_sha256", "cadence_observer_sha256", "sdk_fetch_ohlcv_sha256"}
    if boundary_observer is not None and (
        type(boundary_observer) is not dict or set(boundary_observer) != boundary_pins | {"sdk_version"}
        or boundary_observer["sdk_version"] != "4.5.64"
        or any(type(boundary_observer[key]) is not str or re.fullmatch(r"[a-f0-9]{64}", boundary_observer[key]) is None
               for key in boundary_pins)
    ):
        raise ValueError("invalid prospective CROSS legacy boundary observer identity")
    funding_observer = policies["original_compute_target_book"].get("legacy_funding_observer_sha256")
    if funding_observer is not None and (
            boundary_observer is None or type(funding_observer) is not str
            or re.fullmatch(r"[a-f0-9]{64}", funding_observer) is None
            or "trading/cross_sim_funding_schedule.py" not in plan["sources"]):
        raise ValueError("invalid prospective CROSS legacy funding observer identity")
    variant_build = policies["retention_buffer3_book"].get("execution_build")
    if variant_build is not None and (
        type(variant_build) is not dict or set(variant_build) not in (
            {"deploy_build_id", "deploy_manifest_sha256"},
            {"deploy_build_id", "deploy_manifest_sha256", "source_bundle_sha256"},
        )
        or any(type(variant_build[key]) is not str or re.fullmatch(pattern, variant_build[key]) is None
               for key, pattern in (("deploy_build_id", r"[a-f0-9]{16}"),
                                    ("deploy_manifest_sha256", r"[a-f0-9]{64}"),
                                    ("source_bundle_sha256", r"[a-f0-9]{64}")) if key in variant_build)
    ):
        raise ValueError("invalid prospective CROSS variant execution build")
    _verify_family(path.parent / "registry", plan, start)
    if (_source_digest(path.parent / "baseline-manifest.json", maximum_bytes=262144)
            != baseline["deploy_manifest_sha256"]
            or _source_digest(path.parent / "baseline-sources.zip", maximum_bytes=64 * 1024 * 1024)
            != baseline["source_bundle_sha256"]):
        raise ValueError("frozen CROSS baseline differs from the registration")
    if variant_build is not None and "source_bundle_sha256" in variant_build and (
        _source_digest(path.parent / "variant-manifest.json", maximum_bytes=262144)
        != variant_build["deploy_manifest_sha256"]
        or _source_digest(path.parent / "variant-sources.zip", maximum_bytes=64 * 1024 * 1024)
        != variant_build["source_bundle_sha256"]
    ):
        raise ValueError("frozen CROSS variant differs from the registration")
    return {
        "kind": "cross_retention_holdout_admission_v1",
        "plan_sha256": plan_digest,
        "as_of": cutoff.isoformat(),
        "split": split,
        "dataset": dataset,
        "baseline": baseline,
        "legacy_rank_observer": rank_observer,
        "legacy_boundary_observer": boundary_observer,
        "legacy_funding_observer_sha256": funding_observer,
        "variant_execution_build": variant_build,
        "sources": plan["sources"],
        "trial_ids": list(plans),
        "execution_data_read": False,
        "net_comparison_verified": False,
        "promotion_eligible": False,
    }


def _baseline_observations(study, build, slot_observations, slot_observations_sha256, slot_observer_sha256):
    observation_inputs = slot_observations, slot_observations_sha256, slot_observer_sha256
    observations = None
    if any(value is not None for value in observation_inputs):
        if None in observation_inputs:
            raise ValueError("separate CROSS slot observations require the artifact and both SHA-256 pins")
        path = checked_path(slot_observations, label="frozen CROSS slot observations")
        if path.is_relative_to(study):
            raise ValueError("CROSS slot observations must be separate from the plan and registry")
        from trading.cross_frozen_slot_evidence import load_frozen_slot_observations

        observations = load_frozen_slot_observations(
            path, artifact_sha256=slot_observations_sha256, observer_sha256=slot_observer_sha256,
            expected_build=build,
        )
    return observations


def _baseline_rank_observations(study, admission, build, observations, slot_observer_sha256,
                               rank_observations, rank_observations_sha256):
    if rank_observations is None and rank_observations_sha256 is None:
        return None
    observer = admission.get("legacy_rank_observer")
    if rank_observations is None or rank_observations_sha256 is None or observations is None:
        raise ValueError("separate CROSS rank observations require a pinned artifact and cadence observations")
    if observer is None or observer["cadence_observer_sha256"] != slot_observer_sha256:
        raise ValueError("frozen CROSS rank and cadence observers must match the prospective registration")
    for name, pin in (("capture_legacy_rank.py", observer["rank_observer_sha256"]),
                      ("capture_cadence.py", observer["cadence_observer_sha256"])):
        if _source_digest(study / "legacy-observer" / name, maximum_bytes=256 * 1024,
                          label="frozen CROSS observer source") != pin:
            raise ValueError("frozen CROSS observer source differs from the prospective registration")
    path = checked_path(rank_observations, label="frozen CROSS rank observations")
    if path.is_relative_to(study):
        raise ValueError("CROSS rank observations must be separate from the plan and registry")
    from trading.cross_frozen_slot_evidence import load_frozen_rank_observations
    from trading.cross_retention_baseline_roles import frozen_cross_observer_rank_roles

    roles = frozen_cross_observer_rank_roles(study / "baseline-manifest.json", study / "baseline-sources.zip",
                                             build=admission["baseline"])
    return load_frozen_rank_observations(path, artifact_sha256=rank_observations_sha256,
        observer_sha256=observer["rank_observer_sha256"], expected_build=build, expected_roles=roles)


def _baseline_boundary_observations(study, admission, build, cadence, cadence_sha256, path, artifact_sha256):
    if path is None and artifact_sha256 is None:
        return None
    observer = admission["legacy_boundary_observer"]
    if path is None or artifact_sha256 is None or cadence is None:
        raise ValueError("frozen CROSS boundaries require an artifact pin and cadence observations")
    if observer is None or observer["cadence_observer_sha256"] != cadence_sha256:
        raise ValueError("frozen CROSS boundary and cadence observers must match the prospective registration")
    for name, key in (("capture_legacy_boundary.py", "boundary_observer_sha256"),
                      ("capture_cadence.py", "cadence_observer_sha256")):
        if _source_digest(study / "legacy-observer" / name, maximum_bytes=256 * 1024,
                          label="frozen CROSS observer source") != observer[key]:
            raise ValueError("frozen CROSS observer source differs from the prospective registration")
    path = checked_path(path, label="frozen CROSS boundary observations")
    if path.is_relative_to(study):
        raise ValueError("frozen CROSS boundary observation artifact must be separate from its registration")
    from trading.cross_frozen_slot_evidence import load_frozen_boundary_observations
    from trading.cross_retention_baseline_roles import frozen_cross_observer_boundary_roles

    roles = frozen_cross_observer_boundary_roles(
        study / "baseline-manifest.json", study / "baseline-sources.zip", build=admission["baseline"])
    return load_frozen_boundary_observations(path, artifact_sha256=artifact_sha256, observer=observer,
                                             expected_build=build, expected_roles=roles)


def _baseline_funding_observations(study, admission, build, boundary, snapshot_sha256, path, artifact_sha256):
    if path is None and artifact_sha256 is None:
        return None
    observer_sha256 = admission["legacy_funding_observer_sha256"]
    if path is None or artifact_sha256 is None or boundary is None or observer_sha256 is None:
        raise ValueError("frozen CROSS funding requires a registered observer, artifact pin and boundary observations")
    if _source_digest(study / "legacy-observer" / "capture_legacy_funding.py", maximum_bytes=256 * 1024,
                      label="frozen CROSS funding observer source") != observer_sha256:
        raise ValueError("frozen CROSS funding observer source differs from the prospective registration")
    path = checked_path(path, label="frozen CROSS funding observations")
    if path.is_relative_to(study):
        raise ValueError("frozen CROSS funding observation artifact must be separate from its registration")
    from trading.cross_frozen_slot_evidence import load_frozen_funding_observations
    from trading.cross_retention_baseline_roles import frozen_cross_observer_funding_roles

    roles = frozen_cross_observer_funding_roles(
        study / "baseline-manifest.json", study / "baseline-sources.zip", build=admission["baseline"])
    return load_frozen_funding_observations(path, artifact_sha256=artifact_sha256,
        observer_sha256=observer_sha256, snapshot_sha256=snapshot_sha256, expected_build=build, expected_roles=roles)


def _separate_observation_coverage(coverage, observations, artifact_sha256, grid, *, kind):
    inventory = coverage["slot_decision_inventory"]
    rows, outside = [], 0
    for row in inventory["slots"]:
        start, end = row["start_ms"], row["end_ms"]
        if start not in grid or end != start + grid.step:
            outside += 1
            continue
        record = dict(start_ms=start, end_ms=end, evidence=row[f"separate_frozen_{kind}"])
        if kind == "rank":
            record["gap"] = row.get("separate_frozen_rank_gap")
        else:
            record["gaps"] = row[f"separate_frozen_{kind}_gaps"]
        rows.append(record)
    result = dict(sha256=artifact_sha256, artifact_records=len(observations),
        matched_slots=sum(row["evidence"] is not None for row in rows), off_grid_schedules=outside,
        unresolved_slot_schedules=inventory["unresolved_slot_schedules"],
        observer_runtime_independently_verified=False, slots=rows)
    if kind == "boundary":
        result["fill_boundary_basis"] = "exit_quote_to_fragment_availability"
    if kind == "cash":
        result["observed_funding_fragments"] = result.pop("artifact_records")
        result["funding_basis"] = "frozen_original_public_schedule_model"
        result["evidence_scope"] = "frozen_cross_sim_lab"
    return result


def _separate_rank_coverage(coverage, observations, artifact_sha256, grid):
    return _separate_observation_coverage(coverage, observations, artifact_sha256, grid, kind="rank")


def _snapshot_root(path, study):
    snapshot = checked_path(path, label="CROSS SIM holdout snapshot")
    if snapshot.is_relative_to(study) or study.is_relative_to(snapshot):
        raise ValueError("CROSS execution evidence must be separate from the plan and registry")
    return snapshot


def inspect_holdout_snapshot(plan_path, snapshot_root, *, as_of, slot_observations=None,
                             slot_observations_sha256=None, slot_observer_sha256=None,
                             rank_observations=None, rank_observations_sha256=None,
                             boundary_observations=None, boundary_observations_sha256=None,
                             funding_observations=None, funding_observations_sha256=None):
    """Inspect the admitted scope without assigning counterfactual fills or returns."""
    admission = verify_holdout_admission(plan_path, as_of=as_of)
    _verify_evaluator_sources(admission["sources"])
    study = checked_path(plan_path, label="CROSS retention plan").parent
    snapshot = _snapshot_root(snapshot_root, study)
    from trading.cross_retention_baseline_roles import frozen_cross_baseline_roles
    from trading.observed_cross_sim_campaign import summarize_observed_cross_sim

    split = admission["split"]
    window = tuple(datetime.fromisoformat(split[key]) for key in ("holdout_start", "holdout_end_exclusive"))
    baseline = admission["baseline"]
    build = baseline["deploy_build_id"], baseline["deploy_manifest_sha256"]
    observations = _baseline_observations(study, build, slot_observations, slot_observations_sha256, slot_observer_sha256)
    rank_witnesses = _baseline_rank_observations(study, admission, build, observations, slot_observer_sha256,
                                                rank_observations, rank_observations_sha256)
    boundary_witnesses = _baseline_boundary_observations(study, admission, build, observations, slot_observer_sha256,
                                                         boundary_observations, boundary_observations_sha256)
    inspect_observers = rank_witnesses is not None or boundary_witnesses is not None
    database = (checked_path(snapshot / "data/trading_bot.db", label="frozen CROSS baseline database")
                if inspect_observers else None)
    cadence = split.get("slot_interval_seconds")
    grid = _scheduled_decision_grid(*window, cadence) if inspect_observers or cadence is not None else None
    before = _closed_snapshot_identity(database) if database is not None else None
    funding_witnesses = _baseline_funding_observations(study, admission, build, boundary_witnesses,
        before[0]["sha256"] if before else None, funding_observations, funding_observations_sha256)
    roles = frozen_cross_baseline_roles(
        study / "baseline-manifest.json", study / "baseline-sources.zip", baseline=baseline,
        require_legacy_schedule=observations is not None,
    )
    coverage = summarize_observed_cross_sim(
        snapshot, venue=admission["dataset"]["venue"], as_of=as_of,
        slot_window=window,
        comparison_build=build, expected_roles=roles, comparison_slot_grid=grid,
        frozen_slot_observations=observations,
        frozen_rank_observations=rank_witnesses, frozen_boundary_observations=boundary_witnesses,
        frozen_boundary_grid=grid,
        frozen_funding_observations=funding_witnesses,
        slot_decision_strategy="baseline" if inspect_observers else None, immutable_snapshot=inspect_observers,
    )
    if database is not None and _closed_snapshot_identity(database) != before:
        raise ValueError("CROSS baseline snapshot changed during the observer evidence read")
    if verify_holdout_admission(plan_path, as_of=as_of) != admission:
        raise ValueError("CROSS retention admission changed during the snapshot read")
    _verify_evaluator_sources(admission["sources"])
    evidence = coverage["baseline_manifest_tag_coverage"]
    exact_roles = coverage["baseline_role_coverage"]
    group_counts = {key: coverage[key] for key in (
        "scope", "inventory_basis", "slots", "topups", "missing_tables", "slot_window_gaps", "slot_gaps",
        "whole_basket_booking_evidence",
    )}
    if observations is not None:
        group_counts["separate_slot_observation_artifact"] = {
            "sha256": slot_observations_sha256, "observer_sha256": slot_observer_sha256,
            "records": len(observations), "provenance_verified": False,
        }
    if rank_witnesses is not None:
        group_counts["separate_frozen_rank_coverage"] = _separate_rank_coverage(coverage, rank_witnesses, rank_observations_sha256, grid)
        group_counts["separate_frozen_rank_coverage"]["snapshot_sha256"] = before[0]["sha256"]
    if boundary_witnesses is not None:
        group_counts["separate_frozen_boundary_coverage"] = _separate_observation_coverage(
            coverage, boundary_witnesses, boundary_observations_sha256, grid, kind="boundary")
        group_counts["separate_frozen_boundary_coverage"]["snapshot_sha256"] = before[0]["sha256"]
    if funding_witnesses is not None:
        group_counts["separate_frozen_cash_coverage"] = _separate_observation_coverage(
            coverage, funding_witnesses, funding_observations_sha256, grid, kind="cash")
        group_counts["separate_frozen_cash_coverage"]["snapshot_sha256"] = before[0]["sha256"]
    return {**admission, "kind": "cross_retention_holdout_baseline_inventory_v1",
            "execution_data_read": True,
            "evaluator_source_identity_basis": "registered_file_bytes_before_and_after_snapshot_read",
            # These diagnostics cover the selected snapshot window. Only the
            # separate baseline inventory is filtered by build and exact roles.
            "snapshot_evidence_gaps": {
                "execution_costs": coverage["slot_execution_cost_evidence"]["evidence_gaps"],
                "funding": coverage["slot_booked_funding_estimate"]["evidence_gaps"],
                "allocation": coverage["slot_committed_allocation_evidence"]["evidence_gaps"],
            },
            "baseline_coverage": {**group_counts,
                "baseline_manifest_tag_coverage": evidence,
                "baseline_role_coverage": exact_roles,
                "registered_slot_grid_applied": grid is not None,
                "independent_positions_verified": False,
                "valid_days_verified": False,
                "exact_role_count_minima_met": (
                    exact_roles["booked_position_ids"] >= split["min_independent_positions"]
                    and exact_roles["utc_slot_days"] >= split["min_valid_days"]
                ),
                "manifest_tag_count_minima_met": (
                    evidence["booked_position_ids"] >= split["min_independent_positions"]
                    and evidence["utc_slot_days"] >= split["min_valid_days"]
                )}}


def _scheduled_decision_grid(start, end, interval_seconds):
    if type(interval_seconds) is not int or not 21600 <= interval_seconds <= 1209600 or interval_seconds % 3600:
        raise ValueError("CROSS paired evidence requires a registered UTC slot cadence")
    start_ms, end_ms, interval_ms = int(start.timestamp() * 1000), int(end.timestamp() * 1000), interval_seconds * 1000
    if start_ms % interval_ms or end_ms % interval_ms or not 0 < (end_ms - start_ms) // interval_ms <= 10000:
        raise ValueError("CROSS holdout does not fit its registered UTC slot grid")
    return range(start_ms, end_ms, interval_ms)


def compare_rank_inventories(baseline, variant, grid):
    """Preserve every scheduled slot, including unilateral and unverified observations."""
    indexed, outside, unresolved, crossing = {}, {}, {}, {}
    for arm, inventory in (("baseline", baseline), ("retention", variant)):
        strategy = "baseline" if arm == "baseline" else "retention_buffer3"
        if inventory["strategy"] != strategy:
            raise ValueError("CROSS paired inventory strategy differs from its arm")
        indexed[arm] = {}
        outside[arm] = 0
        unresolved[arm] = inventory["unresolved_slot_schedules"]
        crossing[arm] = inventory["overlapping_window_boundaries"]
        for row in inventory["slots"]:
            start = row["start_ms"]
            if start not in grid or row["end_ms"] != start + grid.step:
                outside[arm] += 1
            else:
                indexed[arm].setdefault(start, []).append(row)

    rows, matched = [], 0
    for start in grid:
        gaps, observed, receipts = {}, {}, {}
        for arm in indexed:
            candidates = indexed[arm].get(start, [])
            if not candidates:
                gaps[arm] = ["missing_scheduled_slot"]
            elif len(candidates) != 1:
                gaps[arm] = ["ambiguous_scheduled_slot"]
            elif candidates[0]["decision"] is None:
                gaps[arm] = candidates[0]["gaps"] or ["original_rebalance_decision_unproven"]
            else:
                observed[arm] = candidates[0]["decision"]
                receipts[arm] = observed[arm]["rank_receipt_sha256"]
        if not gaps:
            left, right = observed["baseline"], observed["retention"]
            if (left["ranked"], left["universe_count"]) != (right["ranked"], right["universe_count"]):
                gaps.setdefault("pair", []).append("ranked_universe_differs")
            if left["params"] != right["params"]:
                gaps.setdefault("pair", []).append("signal_parameters_differ")
        matched += int(not gaps)
        rows.append(dict(start_ms=start, end_ms=start + grid.step, gaps=gaps, rank_receipts=receipts))
    return dict(expected_slots=len(grid), matched_rank_slots=matched, off_grid_schedules=outside,
                full_rank_grid_verified=matched == len(grid) and not any(outside.values())
                and not any(unresolved.values()) and not any(crossing.values()),
                unresolved_schedules=unresolved, overlapping_window_boundaries=crossing, slots=rows)


class CrossSnapshotBusy(ValueError):
    pass


class CrossSnapshotChanged(ValueError):
    pass


def _closed_snapshot_identity(database):
    for suffix in ("-wal", "-journal"):
        sidecar = database.with_name(database.name + suffix)
        if sidecar.exists() and checked_path(sidecar, label="CROSS snapshot sidecar").stat().st_size:
            raise CrossSnapshotBusy("CROSS paired snapshots require committed standalone database files")
    try:
        path = io_path(database)
        before = path.stat()
        try:
            return _stable_file_fingerprint(database, public_path="data/trading_bot.db", label="CROSS paired snapshot",
                                            maximum_bytes=before.st_size)
        except FileFingerprintChanged:
            raise
        except ValueError as exc:
            if _stat_identity(path.stat()) != _stat_identity(before):
                raise FileFingerprintChanged("CROSS snapshot file changed during fingerprint") from exc
            raise
    except (FileNotFoundError, FileFingerprintChanged) as exc:
        raise CrossSnapshotChanged("CROSS snapshot changed during fingerprint") from exc


def _marked_arm_slots(report, expected_build, profile):
    expected_roles, expected_rank_roles = profile
    decisions = {row["start_ms"]: row["decision"] for row in report["slot_decision_inventory"]["slots"]}
    outcomes, gaps = {}, {}
    for outcome in report["marked_slot_net_evidence"]["slots"]:
        start = outcome["start_ms"]
        if start in outcomes or start in gaps:
            outcomes.pop(start, None)
            gaps[start] = "ambiguous_marked_slot"
            continue
        if expected_build is None:
            gaps[start] = "execution_build_not_preregistered"
            continue
        build_id, manifest_sha = expected_build
        if (outcome["execution_build_id"], outcome["execution_manifest_sha256"]) != expected_build:
            gaps[start] = "marked_execution_build_differs"
            continue
        roles = outcome["loaded_roles"]
        if expected_roles is None:
            gaps[start] = "execution_role_archive_unavailable"
            continue
        if not roles or any(expected_roles.get(key) != value for key, value in roles.items()):
            gaps[start] = "marked_execution_roles_differ"
            continue
        decision = decisions.get(start)
        if (decision is None or decision.get("target_risk_sha256") != outcome["target_risk_sha256"]
                or decision["strategy"] != outcome["strategy"]):
            gaps[start] = "marked_slot_rank_journal_differs"
            continue
        rank_build = decision.get("rank_process_build")
        if rank_build is None:
            gaps[start] = "rank_execution_build_unproven"
            continue
        if rank_build["deploy_build_id"] != build_id or rank_build["deploy_manifest_sha256"] != manifest_sha:
            gaps[start] = "rank_execution_build_differs"
            continue
        if expected_rank_roles is None:
            gaps[start] = "rank_role_archive_unavailable"
            continue
        if rank_build["loaded_roles"] != expected_rank_roles:
            gaps[start] = "marked_rank_execution_roles_differ"
            continue
        outcomes[start] = outcome
    return outcomes, gaps


def _marked_cashflow_path(cashflows):
    pnl = peak = drawdown = 0.0
    for cashflow in cashflows:
        pnl = math.fsum((pnl, cashflow))
        peak = max(peak, pnl)
        drawdown = max(drawdown, peak - pnl)
    return dict(net_usdt=math.fsum(cashflows), max_boundary_drawdown_usdt=drawdown)


def _marked_risk_segment(slots):
    """Measure the marked PnL path from zero at this segment's first boundary."""
    from trading.observed_cross_sim_campaign import aggregate_marked_quote_references

    result = {}
    for arm in slots[0]["arms"]:
        outcomes = [slot["arms"][arm] for slot in slots]
        sides = [value["sides"] for value in outcomes]
        marks = [(sides[0]["LONG"]["opening_mark_usdt"], sides[0]["SHORT"]["opening_mark_usdt"])]
        marks.extend((side["LONG"]["closing_mark_usdt"], side["SHORT"]["closing_mark_usdt"]) for side in sides)
        turnover = [math.fsum(side[direction][key] for direction in ("LONG", "SHORT")
                              for key in ("opens_usdt", "exits_usdt")) for side in sides]
        scenarios = {}
        for bps in (0, *_MARKED_RISK_COST_BPS):
            cashflows = [math.fsum((outcome["net_usdt"], -flow * (bps / 10000)))
                         for outcome, flow in zip(outcomes, turnover, strict=True)]
            scenarios[bps] = _marked_cashflow_path(cashflows)
        metrics = dict(**scenarios.pop(0), turnover_usdt=math.fsum(turnover),
            max_boundary_long_notional_usdt=max(long for long, _ in marks),
            max_boundary_short_notional_usdt=max(short for _, short in marks),
            max_boundary_gross_notional_usdt=max(math.fsum(mark) for mark in marks),
            max_boundary_abs_net_notional_usdt=max(abs(long - short) for long, short in marks),
            additional_turnover_cost_sensitivity={str(bps): risk for bps, risk in scenarios.items()})
        references = aggregate_marked_quote_references(outcomes)
        if references is not None:
            metrics.update(execution_quote_references=references, quote_references_deducted_from_net=False)
        stress_fields = ("fees_usdt", "funding_debits_usdt", "funding_credits_usdt")
        if all(all(key in values for key in stress_fields) for slot in sides for values in slot.values()):
            # Double fees and modeled debits, and remove the modeled credits.
            # Apply this to flows in each slot before measuring drawdown.
            stressed = [math.fsum((outcome["net_usdt"], -math.fsum(
                values[key] for values in slot.values() for key in stress_fields)))
                for outcome, slot in zip(outcomes, sides, strict=True)]
            metrics["fee_funding_cost_sensitivity"] = _marked_cashflow_path(stressed)
        cashflow_fields = ("price_pnl_usdt", "fees_usdt", "funding_usdt", "booking_rounding_usdt", "net_usdt")
        if all(all(key in values for key in cashflow_fields) for slot in sides for values in slot.values()):
            metrics["side_cashflows"] = {direction: {
                key: math.fsum(slot[direction][key] for slot in sides) for key in cashflow_fields
            } for direction in ("LONG", "SHORT")}
        if all("displayed_liquidity" in value for value in outcomes):
            liquidity = {}
            count_keys = ("entries_without_displayed_quantity", "exit_fills_with_displayed_depth",
                          "exit_fills_without_displayed_depth")
            for direction in ("LONG", "SHORT"):
                samples = [value["displayed_liquidity"][direction] for value in outcomes]
                maxima = (sample["max_exit_participation_rate"] for sample in samples)
                liquidity[direction] = dict(
                    **{key: sum(sample[key] for sample in samples) for key in count_keys},
                    max_exit_participation_rate=max((rate for rate in maxima if rate is not None), default=None),
                    exit_fills_exceeding_retained_depth={percent: sum(
                        sample["exit_fills_exceeding_retained_depth"][percent] for sample in samples
                    ) for percent in ("25", "50")},
                )
                if all("entry_fills_with_displayed_depth" in sample for sample in samples):
                    entry_rates = [sample["max_entry_participation_rate"] for sample in samples
                                   if sample["max_entry_participation_rate"] is not None]
                    liquidity[direction].update(
                        entry_fills_with_displayed_depth=sum(sample["entry_fills_with_displayed_depth"] for sample in samples),
                        max_entry_participation_rate=max(entry_rates, default=None),
                        entry_fills_exceeding_retained_depth={percent: sum(
                            sample["entry_fills_exceeding_retained_depth"][percent] for sample in samples
                        ) for percent in ("25", "50")},
                    )
            metrics["displayed_liquidity"] = liquidity
        if all("exit_breakdown" in value for value in outcomes):
            exit_breakdown = {}
            for direction in ("LONG", "SHORT"):
                buckets = defaultdict(list)
                for value in outcomes:
                    for kind, reasons in value["exit_breakdown"][direction].items():
                        for reason, amounts in reasons.items():
                            buckets[kind, reason].append(amounts)
                exit_breakdown[direction] = {}
                for (kind, reason), amounts in sorted(buckets.items()):
                    exit_breakdown[direction].setdefault(kind, {})[reason] = {
                        key: (sum(row[key] for row in amounts) if key == "fragments"
                              else math.fsum(row[key] for row in amounts)) for key in amounts[0]
                    }
            metrics["exit_breakdown"] = exit_breakdown
        result[arm] = metrics
    return dict(start_ms=slots[0]["start_ms"], end_ms=slots[-1]["end_ms"], slot_count=len(slots), arms=result)


def _marked_slot_seam_gaps(previous, current):
    gaps = {}
    for arm in current:
        left, right = previous[arm], current[arm]
        issues = []
        if any(left[key] != right[key] for key in ("execution_build_id", "execution_manifest_sha256")):
            issues.append("execution_build_changed")
        if left["target_risk_sha256"] != right["preceding_target_sha256"]:
            issues.append("preceding_target_differs")
        if any(left["sides"][side]["closing_mark_usdt"] != right["sides"][side]["opening_mark_usdt"]
               for side in ("LONG", "SHORT")):
            issues.append("boundary_marks_differ")
        if left.get("ending_boundary_sha256") != right.get("opening_boundary_sha256"):
            issues.append("boundary_receipts_differ")
        if issues:
            gaps[arm] = issues
    return gaps


def _paired_marked_risk(slots):
    """Keep priced pairs contiguous. Never carry drawdown across missing or conflicting marks."""
    segments, pending, discontinuities = [], [], []
    for slot in slots:
        if pending:
            previous = pending[-1]
            contiguous = not slot["gaps"] and previous["end_ms"] == slot["start_ms"]
            if contiguous:
                gaps = _marked_slot_seam_gaps(previous["arms"], slot["arms"])
                if gaps:
                    discontinuities.append(dict(boundary_ms=slot["start_ms"], arms=gaps))
                    contiguous = False
            if not contiguous:
                segments.append(_marked_risk_segment(pending))
                pending = []
        if not slot["gaps"]:
            pending.append(slot)
    if pending:
        segments.append(_marked_risk_segment(pending))
    return dict(basis="paired_marked_cashflows_at_slot_boundaries",
                exit_breakdown_basis="booked_entry_to_exit_fragment_cashflows_grouped_by_fill_slot",
                additional_turnover_cost_bps=list(_MARKED_RISK_COST_BPS),
                coverage_complete=bool(slots) and len(segments) == 1 and segments[0]["slot_count"] == len(slots),
                boundary_discontinuities=discontinuities, segments=segments)


def _paired_marked_slots(rank_coverage, baseline_report, variant_report, *, baseline_build, baseline_profile,
                         variant_build, variant_profile):
    reports = dict(baseline=baseline_report, retention=variant_report)
    indexed = {"baseline": _marked_arm_slots(baseline_report, baseline_build, baseline_profile),
               "retention": _marked_arm_slots(variant_report, variant_build, variant_profile)}
    slots, matched = [], 0
    for slot in rank_coverage["slots"]:
        start, end = slot["start_ms"], slot["end_ms"]
        gaps = {}
        candidate = {}
        for arm, (outcomes, arm_gaps) in indexed.items():
            outcome = outcomes.get(start)
            if outcome is None or outcome["end_ms"] != end:
                gaps[arm] = arm_gaps.get(start, "marked_slot_outcome_unproven")
            else:
                candidate[arm] = outcome
        if slot["gaps"]:
            gaps["pair"] = "paired_rank_unproven"
        row = dict(start_ms=start, end_ms=end, gaps=gaps)
        if not gaps:
            matched += 1
            row["arms"] = {arm: dict(net_usdt=value["net_usdt"], sides=value["sides"],
                turnover_usdt=math.fsum(side[key] for side in value["sides"].values() for key in ("opens_usdt", "exits_usdt")),
                execution_build_id=value["execution_build_id"], execution_manifest_sha256=value["execution_manifest_sha256"],
                target_risk_sha256=value["target_risk_sha256"], preceding_target_sha256=value["preceding_target_sha256"],
                mark_and_booking_available_by_ms=value["label_available_by_ms"]) for arm, value in candidate.items()}
            for arm, value in candidate.items():
                for field in ("exit_breakdown", "displayed_liquidity", "execution_quote_references",
                              "quote_references_deducted_from_net", "opening_boundary_sha256", "ending_boundary_sha256"):
                    if field in value:
                        row["arms"][arm][field] = value[field]
        slots.append(row)
    return dict(basis="paired_observed_marked_slots_with_booked_public_funding_model", matched_slots=matched,
        reader_gaps={arm: report["marked_slot_net_evidence"]["gaps"] for arm, report in reports.items()},
        rank_role_fingerprints_archive_verified=bool(slots) and matched == len(slots),
        same_market_tape_verified=False, slots=slots, marked_risk=_paired_marked_risk(slots))


def _paired_frozen_cash(rank_coverage, baseline_report, variant_report, *, variant_build, variant_profile):
    """Pair the separate baseline lab witness with the native variant ledger."""
    baseline = {(row["start_ms"], row["end_ms"]): row for row in baseline_report["slot_decision_inventory"]["slots"]}
    retention, retention_gaps = _marked_arm_slots(variant_report, variant_build, variant_profile)
    slots, matched = [], 0
    for slot in rank_coverage["slots"]:
        start, end = slot["start_ms"], slot["end_ms"]
        row = dict(start_ms=start, end_ms=end, gaps={})
        slots.append(row)
        if slot["gaps"]:
            row["gaps"]["pair"] = "paired_rank_unproven"
            continue
        left = baseline[start, end]
        cash = left["separate_frozen_cash"]
        if left.get("separate_frozen_rank") is None:
            row["gaps"]["baseline"] = ["frozen_rank_observation_unproven"]
        elif cash is None or cash["end_ms"] != end:
            row["gaps"]["baseline"] = sorted(left["separate_frozen_cash_gaps"] or {"frozen_cash_slot_unproven"})
        elif (left["decision"].get("target_risk_sha256") != cash["target_risk_sha256"]
              or left["decision"]["strategy"] != cash["strategy"]):
            row["gaps"]["baseline"] = ["frozen_cash_rank_journal_differs"]
        right = retention.get(start)
        if right is None or right["end_ms"] != end:
            row["gaps"]["retention"] = [retention_gaps.get(start, "marked_slot_outcome_unproven")]
        if row["gaps"]:
            continue
        row["arms"] = {"baseline": cash, "retention": right}
        row["evidence_available_by_ms"] = max(cash["evidence_available_by_ms"], right["label_available_by_ms"],
                                             left["separate_frozen_rank"]["available_by_ms"])
        matched += 1
    return dict(evidence_scope="frozen_baseline_and_native_retention_cross_sim_lab",
                matched_slots=matched, same_market_tape_verified=False, strategy_effect_verified=False,
                slots=slots, marked_risk=_paired_marked_risk(slots))


def inspect_holdout_pair(plan_path, baseline_root, variant_root, *, as_of, slot_observations=None,
                         slot_observations_sha256=None, slot_observer_sha256=None,
                         rank_observations=None, rank_observations_sha256=None,
                         boundary_observations=None, boundary_observations_sha256=None,
                         funding_observations=None, funding_observations_sha256=None):
    """Audit the paired ranked opportunities before using either arm for a net comparison."""
    admission = verify_holdout_admission(plan_path, as_of=as_of)
    _verify_evaluator_sources(admission["sources"])
    split = admission["split"]
    window = tuple(datetime.fromisoformat(split[key]) for key in ("holdout_start", "holdout_end_exclusive"))
    grid = _scheduled_decision_grid(*window, split.get("slot_interval_seconds"))
    study = checked_path(plan_path, label="CROSS retention plan").parent
    snapshots = tuple(_snapshot_root(root, study) for root in (baseline_root, variant_root))
    databases = tuple(checked_path(root / "data/trading_bot.db", label="CROSS paired database") for root in snapshots)
    if snapshots[0].is_relative_to(snapshots[1]) or snapshots[1].is_relative_to(snapshots[0]) or databases[0].samefile(databases[1]):
        raise ValueError("CROSS paired arms require separate snapshot roots and databases")
    before = tuple(_closed_snapshot_identity(path) for path in databases)
    if before[0][0]["sha256"] == before[1][0]["sha256"]:
        raise ValueError("CROSS paired snapshot contents are identical")

    from trading.cross_retention_baseline_roles import _ROLE_SOURCES, frozen_cross_execution_profiles
    from trading.observed_cross_sim_campaign import summarize_observed_cross_sim

    baseline = admission["baseline"]
    build = baseline["deploy_build_id"], baseline["deploy_manifest_sha256"]
    observations = _baseline_observations(study, build, slot_observations, slot_observations_sha256, slot_observer_sha256)
    rank_witnesses = _baseline_rank_observations(study, admission, build, observations, slot_observer_sha256,
                                                rank_observations, rank_observations_sha256)
    boundary_witnesses = _baseline_boundary_observations(study, admission, build, observations, slot_observer_sha256,
                                                         boundary_observations, boundary_observations_sha256)
    funding_witnesses = _baseline_funding_observations(study, admission, build, boundary_witnesses,
        before[0][0]["sha256"], funding_observations, funding_observations_sha256)
    baseline_profile = frozen_cross_execution_profiles(study / "baseline-manifest.json", study / "baseline-sources.zip",
                                                       build=baseline, require_legacy_schedule=observations is not None)
    variant = admission.get("variant_execution_build")
    variant_build = (variant["deploy_build_id"], variant["deploy_manifest_sha256"]) if variant else None
    variant_profile = (None, None)
    if variant and "source_bundle_sha256" in variant:
        variant_profile = frozen_cross_execution_profiles(study / "variant-manifest.json", study / "variant-sources.zip",
                                                          build=variant)
    scope = dict(venue=admission["dataset"]["venue"], as_of=as_of, slot_window=window,
                 immutable_snapshot=True, marked_slot_net=True)
    baseline_roles = {role: value for role, value in baseline_profile[0].items() if role in _ROLE_SOURCES}
    baseline_report = summarize_observed_cross_sim(snapshots[0], **scope, comparison_build=build,
        expected_roles=baseline_roles, comparison_slot_grid=grid,
        frozen_slot_observations=observations, slot_decision_strategy="baseline",
        frozen_rank_observations=rank_witnesses, frozen_boundary_observations=boundary_witnesses,
        frozen_boundary_grid=grid, frozen_funding_observations=funding_witnesses)
    variant_report = summarize_observed_cross_sim(snapshots[1], **scope, slot_decision_strategy="retention_buffer3")
    after = tuple(_closed_snapshot_identity(path) for path in databases)
    if before != after or verify_holdout_admission(plan_path, as_of=as_of) != admission:
        raise ValueError("CROSS paired scope changed during the snapshot read")
    _verify_evaluator_sources(admission["sources"])
    ranked = compare_rank_inventories(baseline_report["slot_decision_inventory"], variant_report["slot_decision_inventory"], grid)
    marked = _paired_marked_slots(ranked, baseline_report, variant_report, baseline_build=build,
                                 baseline_profile=baseline_profile, variant_build=variant_build,
                                 variant_profile=variant_profile)
    report = {**admission, "kind": "cross_retention_holdout_paired_rank_inventory_v1", "execution_data_read": True,
              "snapshot_identities": dict(baseline=before[0][0], retention=before[1][0]),
              "baseline_role_coverage": baseline_report["baseline_role_coverage"], "paired_rank_coverage": ranked,
              "paired_marked_inventory": marked,
              "paired_execution_verified": False, "training_qualified": False}
    if observations is not None:
        report["separate_baseline_slot_observations"] = dict(sha256=slot_observations_sha256,
            observer_sha256=slot_observer_sha256, records=len(observations), provenance_verified=False)
    if rank_witnesses is not None:
        report["separate_frozen_rank_coverage"] = _separate_rank_coverage(baseline_report, rank_witnesses, rank_observations_sha256, grid)
    if boundary_witnesses is not None:
        report["separate_frozen_boundary_coverage"] = _separate_observation_coverage(
            baseline_report, boundary_witnesses, boundary_observations_sha256, grid, kind="boundary")
        report["separate_frozen_boundary_coverage"]["snapshot_sha256"] = before[0][0]["sha256"]
    if funding_witnesses is not None:
        report["separate_frozen_cash_coverage"] = _separate_observation_coverage(
            baseline_report, funding_witnesses, funding_observations_sha256, grid, kind="cash")
        report["separate_frozen_cash_coverage"]["snapshot_sha256"] = before[0][0]["sha256"]
        report["separate_frozen_paired_cash"] = _paired_frozen_cash(ranked, baseline_report, variant_report,
            variant_build=variant_build, variant_profile=variant_profile)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--snapshot-root", type=Path)
    parser.add_argument("--variant-snapshot-root", type=Path, help="Separate retained-strategy snapshot for the paired slot audit")
    parser.add_argument("--slot-observations", type=Path, help="Pinned JSON lines from the frozen baseline observer")
    parser.add_argument("--slot-observations-sha256")
    parser.add_argument("--slot-observer-sha256")
    parser.add_argument("--rank-observations", type=Path, help="Pinned rank JSON lines from the registered frozen baseline observer")
    parser.add_argument("--rank-observations-sha256")
    parser.add_argument("--boundary-observations", type=Path, help="Pinned candle observations for the frozen baseline")
    parser.add_argument("--boundary-observations-sha256")
    parser.add_argument("--funding-observations", type=Path, help="Pinned funding model operands for the frozen baseline")
    parser.add_argument("--funding-observations-sha256")
    parser.add_argument("--as-of", required=True, type=datetime.fromisoformat)
    args = parser.parse_args(argv)
    try:
        if args.snapshot_root is None:
            if any(value is not None for value in (
                args.slot_observations, args.slot_observations_sha256, args.slot_observer_sha256, args.variant_snapshot_root,
                args.rank_observations, args.rank_observations_sha256,
                args.boundary_observations, args.boundary_observations_sha256,
                args.funding_observations, args.funding_observations_sha256,
            )):
                raise ValueError("slot observations require a snapshot root")
            result = verify_holdout_admission(args.plan, as_of=args.as_of)
        elif args.variant_snapshot_root is not None:
            result = inspect_holdout_pair(
                args.plan, args.snapshot_root, args.variant_snapshot_root, as_of=args.as_of,
                slot_observations=args.slot_observations, slot_observations_sha256=args.slot_observations_sha256,
                slot_observer_sha256=args.slot_observer_sha256,
                rank_observations=args.rank_observations, rank_observations_sha256=args.rank_observations_sha256,
                boundary_observations=args.boundary_observations, boundary_observations_sha256=args.boundary_observations_sha256,
                funding_observations=args.funding_observations, funding_observations_sha256=args.funding_observations_sha256,
            )
        else:
            result = inspect_holdout_snapshot(
                args.plan, args.snapshot_root, as_of=args.as_of, slot_observations=args.slot_observations,
                slot_observations_sha256=args.slot_observations_sha256, slot_observer_sha256=args.slot_observer_sha256,
                rank_observations=args.rank_observations, rank_observations_sha256=args.rank_observations_sha256,
                boundary_observations=args.boundary_observations, boundary_observations_sha256=args.boundary_observations_sha256,
                funding_observations=args.funding_observations, funding_observations_sha256=args.funding_observations_sha256,
            )
    except (OSError, ValueError, TypeError, KeyError, RecursionError, sqlite3.Error) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
