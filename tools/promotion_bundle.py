"""Strict extraction and atomic persistence of complete promotion bundles."""

from __future__ import annotations

import argparse
import itertools
import json
import math
import os
import re
import sys
import uuid
from pathlib import Path
from typing import Any

from tools.simulation_workspace import _read_json as _read_workspace_json
from tools.simulation_workspace import RUN_SCHEMA_VERSION, ReproducibleRun, canonical_evidence_sha256
from trading.file_paths import checked_path, io_path
from trading.promotion_assembly import (
    FRAGMENT_SCHEMA,
    assemble_promotion_envelope,
    verify_promotion_envelope,
    verify_promotion_fragment,
)
from trading.promotion_producers import load_forward_shadow_promotion_artifact

MAX_PROMOTION_SOURCE_BYTES = 16 * 1024 * 1024
MAX_PROMOTION_BUNDLE_BYTES = 16 * 1024 * 1024
MAX_PROMOTION_APPLY_ARTIFACT_BYTES = 40 * 1024 * 1024
OPTIMIZER_PROMOTION_ARTIFACT_SCHEMA = 2
PROMOTION_BUNDLE_SCHEMA = 5
PROMOTION_APPLY_ARTIFACT_SCHEMA = 1
PROMOTION_APPLY_ARTIFACT_KIND = "optimizer_promotion_apply"


def _is_linklike(path: Path) -> bool:
    return path.is_symlink() or (
        hasattr(path, "is_junction") and path.is_junction()
    )


def _absolute_without_links(source: str | Path, *, label: str) -> Path:
    requested = Path(source).expanduser().absolute()
    if any(_is_linklike(component) for component in (requested, *requested.parents)):
        raise ValueError(f"{label} path must not contain links")
    return requested


def _fsync_directory(path: Path) -> None:
    try:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        directory_fd = os.open(str(path), flags)
    except AttributeError:
        return
    except OSError as exc:
        if os.name == "nt":
            if isinstance(exc, PermissionError):
                return
            if (
                isinstance(exc, FileNotFoundError)
                and path == Path(path.anchor)
                and path.is_dir()
            ):
                return
        raise
    primary_error: BaseException | None = None
    try:
        os.fsync(directory_fd)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            os.close(directory_fd)
        except BaseException as close_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "promotion bundle directory close failed: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _mkdir_with_parent_fsync(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    parent = path.parent
    while True:
        _fsync_directory(parent)
        if parent == parent.parent:
            break
        parent = parent.parent


def _load_unique_json_object(
    source: str | Path, *, maximum_bytes: int, label: str
) -> dict:
    try:
        path = _absolute_without_links(source, label=label)
    except ValueError as exc:
        raise ValueError(f"{label} must be a real file") from exc
    if not path.is_file():
        raise ValueError(f"{label} must be a real file")
    with path.open("rb") as handle:
        raw = handle.read(maximum_bytes + 1)
    if len(raw) > maximum_bytes:
        raise ValueError(f"{label} is oversized")

    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"{label} contains duplicate keys")
            result[key] = value
        return result

    def reject_constant(_value):
        raise ValueError(f"{label} contains a non-finite JSON constant")

    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=unique_object,
            parse_constant=reject_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"{label} is invalid JSON") from exc
    if not isinstance(value, dict):
        raise TypeError(f"{label} must contain an object")
    return value


def _verify_optimizer_grid_scope(payload: dict, raw_inputs: dict) -> None:
    from tools.optimizer import (
        FULL_SPACE, MAX_PBO_CSCV_FOLDS, MIN_PBO_TIME_BLOCKS, PBO_ROUNDING_STRESS_POLICY, QUICK_SPACE,
        _optimizer_time_number,
    )

    grid = payload.get("optimizer_grid_scope")
    if type(grid) is not dict or set(grid) != {
        "run_spec", "evaluated_grid_sha256", "selected_candidate_index", "diagnostics_sha256",
    }:
        raise ValueError("optimizer artifact lacks its planned candidate grid evidence")
    spec = grid["run_spec"]
    if (type(spec) is not dict or spec.get("schema_version") != RUN_SCHEMA_VERSION
            or canonical_evidence_sha256(spec) != payload["reproducible_run_id"]
            or spec.get("dataset_fingerprint") != payload["dataset_fingerprint"]):
        raise ValueError("optimizer grid is not bound to its reproducible run")
    config = spec.get("config")
    plan = config.get("evaluation_plan") if type(config) is dict else None
    if (type(plan) is not dict or plan.get("status") != "PLANNED"
            or config.get("strategy") != payload["strategy"]):
        raise ValueError("optimizer run has no matching planned grid")
    planned = plan.get("ordered_grid_sha256")
    strategy = config["strategy"]
    maximum_candidates = max((math.prod(map(len, space[strategy].values()))
                              for space in (FULL_SPACE, QUICK_SPACE) if strategy in space), default=0)
    if (type(planned) is not list or not 2 <= len(planned) <= maximum_candidates
            or any(type(item) is not str or re.fullmatch(r"[a-f0-9]{64}", item) is None for item in planned)
            or len(set(planned)) != len(planned)
            or canonical_evidence_sha256(planned) != grid["evaluated_grid_sha256"]):
        raise ValueError("optimizer evaluated grid differs from the planned grid")
    index = grid["selected_candidate_index"]
    if (type(index) is not int or not 0 <= index < len(planned)
            or planned[index] != payload["optimizer_candidate_fingerprint"]):
        raise ValueError("optimizer selected candidate differs from the grid")
    dsr, pbo = raw_inputs["dsr"], raw_inputs["pbo"]
    if (type(dsr) is not dict or type(pbo) is not dict
            or type(dsr.get("n_trials")) is not int or dsr["n_trials"] != len(planned)
            or type(pbo.get("config_count")) is not int or pbo["config_count"] != len(planned)):
        raise ValueError("optimizer diagnostic candidate scopes differ from the planned grid")
    stress = plan.get("pbo_rounding_stress")
    if (stress not in (None, PBO_ROUNDING_STRESS_POLICY)
            or ("rounding_stress" in pbo) != (stress is not None)):
        raise ValueError("optimizer PBO rounding stress differs from the planned grid")
    splits = spec.get("splits")
    folds = splits.get("validation_folds") if type(splits) is dict else None
    minimum_blocks = plan.get("pbo_minimum_blocks")
    if (type(folds) is not list or len(folds) < 2
            or any(type(fold) is not dict or set(fold) != {"start", "end", "timestamps"} for fold in folds)
            or type(minimum_blocks) is not int or minimum_blocks != MIN_PBO_TIME_BLOCKS
            or type(pbo.get("fold_count")) is not int
            or pbo["fold_count"] > MAX_PBO_CSCV_FOLDS
            or pbo["fold_count"] != len(folds) * math.ceil(minimum_blocks / len(folds))):
        raise ValueError("optimizer PBO block count differs from the planned validation folds")
    previous_end = None
    for fold in folds:
        start, end = (_optimizer_time_number(fold[key]) for key in ("start", "end"))
        if (start is None or end is None or start >= end or (previous_end is not None and start <= previous_end)
                or type(fold["timestamps"]) is not int or fold["timestamps"] < 2):
            raise ValueError("optimizer planned validation folds must be ordered and nonoverlapping")
        previous_end = end
    if canonical_evidence_sha256({"dsr": dsr, "pbo": pbo}) != grid["diagnostics_sha256"]:
        raise ValueError("optimizer diagnostics differ from the evaluated grid evidence")


def extract_optimizer_fragment(payload: Any) -> dict:
    if type(payload) is not dict:
        raise ValueError("optimizer artifact must be an object")
    fragment = verify_promotion_fragment(payload.get("optimizer_promotion_fragment"))
    params = payload.get("optimizer_candidate_params")
    raw_inputs = payload.get("optimizer_promotion_inputs")
    expected_inputs = {"dsr", "pbo", "monte_carlo", "sensitivity"}
    if fragment["fragment_schema"] == 1:
        expected_inputs.add("outlier")
    if (
        type(payload.get("optimizer_artifact_schema")) is not int
        or payload.get("optimizer_artifact_schema")
        != OPTIMIZER_PROMOTION_ARTIFACT_SCHEMA
        or payload.get("research_only") is not True
        or payload.get("promotion_eligible") is not False
        or payload.get("changes_runtime") is not False
        or payload.get("optimizer_promotion_fragment_error") is not None
        or type(params) is not dict
        or type(raw_inputs) is not dict
        or set(raw_inputs) != expected_inputs
        or canonical_evidence_sha256(params)
        != payload.get("optimizer_candidate_fingerprint")
        or fragment["source_type"] != "optimizer"
        or fragment["strategy"] != payload.get("strategy")
        or fragment["source_run_id"] != payload.get("reproducible_run_id")
        or fragment["dataset_fingerprint"] != payload.get("dataset_fingerprint")
        or fragment["candidate_fingerprint"]
        != payload.get("optimizer_candidate_fingerprint")
    ):
        raise ValueError("optimizer fragment provenance does not match its artifact")
    _verify_optimizer_grid_scope(payload, raw_inputs)
    from tools.optimizer import build_optimizer_promotion_fragment

    try:
        rebuilt = build_optimizer_promotion_fragment(
            strategy=payload.get("strategy"),
            run_id=payload.get("reproducible_run_id"),
            dataset_fingerprint=payload.get("dataset_fingerprint"),
            candidate_fingerprint=payload.get("optimizer_candidate_fingerprint"),
            fragment_schema=fragment["fragment_schema"],
            **raw_inputs,
        )
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("optimizer fragment raw inputs are invalid") from exc
    if _canonical_bytes(fragment) != _canonical_bytes(rebuilt):
        raise ValueError("optimizer fragment does not match its raw inputs")
    return fragment


def load_optimizer_fragment(source: str | Path) -> dict:
    payload = load_optimizer_promotion_artifact(source)
    fragment = payload["optimizer_promotion_fragment"]
    if fragment["fragment_schema"] != FRAGMENT_SCHEMA:
        raise ValueError("legacy optimizer fragment is research-only")
    _verify_optimizer_checkpoint_grid(payload)
    _verify_optimizer_holdout(payload)
    return fragment


def load_optimizer_promotion_artifact(source: str | Path) -> dict:
    payload = _load_unique_json_object(
        source,
        maximum_bytes=MAX_PROMOTION_SOURCE_BYTES,
        label="optimizer promotion artifact",
    )
    extract_optimizer_fragment(payload)
    return payload


def _optimizer_evidence_period(period) -> tuple[float, float]:
    from tools.optimizer import _optimizer_time_number

    if (type(period) is not dict or set(period) != {"start", "end", "timestamps"}
            or type(period["timestamps"]) is not int or period["timestamps"] < 2):
        raise ValueError("optimizer evidence period is incomplete")
    start, end = (_optimizer_time_number(period[key]) for key in ("start", "end"))
    if start is None or end is None or start >= end:
        raise ValueError("optimizer evidence period is invalid")
    return start, end


def _optimizer_positions_within_period(positions: list[dict], bounds: tuple[float, float]) -> bool:
    from tools.optimizer import _optimizer_time_number

    start, end = bounds
    for position in positions:
        entry = _optimizer_time_number(position.get("entry_time"))
        exit_time = _optimizer_time_number(position.get("exit_time"))
        if entry is None or exit_time is None or not start <= entry <= exit_time <= end:
            return False
    return True


def _optimizer_sensitivity_plan(root: Path, payload: dict) -> tuple[list, str]:
    from tools.optimizer import _finite_optimizer_number, _sensitivity_variants

    scope = payload["optimizer_grid_scope"]
    config = scope["run_spec"]["config"]
    plan = config["evaluation_plan"]
    axes = plan.get("parameter_axis_order")
    raw_space = config.get("parameter_space")
    if (config.get("do_sensitivity") is not True or type(axes) is not list or not axes
            or any(type(axis) is not str for axis in axes) or type(raw_space) is not dict
            or len(axes) != len(raw_space) or set(axes) != set(raw_space)):
        raise ValueError("optimizer run lacks its registered sensitivity axes")
    space = {axis: raw_space[axis] for axis in axes}
    if any(type(values) is not list or not values or any(_finite_optimizer_number(value) is None for value in values)
           or len(set(values)) != len(values) for values in space.values()):
        raise ValueError("optimizer sensitivity axes contain invalid grid values")

    selected = payload["optimizer_candidate_params"]
    fixed = {key: value for key, value in selected.items() if key not in space}
    planned = plan["ordered_grid_sha256"]
    if (math.prod(len(values) for values in space.values()) != len(planned)
            or any(canonical_evidence_sha256({**fixed, **dict(zip(axes, values, strict=True))}) != expected
                   for expected, values in zip(planned, itertools.product(*space.values()), strict=True))):
        raise ValueError("optimizer registered sensitivity axes differ from its complete grid")

    saved = _read_workspace_json(root / "evaluation_plans" / "sensitivity.json")
    body = ReproducibleRun._verify_evidence(saved, label="optimizer sensitivity plan")
    controls = body.get("controls")
    if (body != {"kind": "optimizer_evaluation_plan_v1", "status": "PLANNED",
                 "run_id": payload["reproducible_run_id"], "stage": "sensitivity", "controls": controls}
            or type(controls) is not dict or set(controls) != {"scope", "source", "candidates"}
            or controls["scope"] != "tuning" or controls["source"] != "grid_checkpoints"):
        raise ValueError("optimizer sensitivity plan is not bound to the tuning grid")
    candidates = controls["candidates"]
    if type(candidates) is not list or not 1 <= len(candidates) <= min(3, len(planned)):
        raise ValueError("optimizer sensitivity plan has an invalid candidate roster")
    seen = set()
    for index, row in enumerate(candidates):
        if type(row) is not dict or set(row) != {"base", "variants"} or type(row["base"]) is not dict:
            raise ValueError("optimizer sensitivity plan contains an invalid candidate")
        base = row["base"]
        fingerprint = canonical_evidence_sha256(base)
        if fingerprint not in planned or fingerprint in seen or (index == 0 and fingerprint != planned[scope["selected_candidate_index"]]):
            raise ValueError("optimizer sensitivity plan does not match its planned candidates")
        seen.add(fingerprint)
        variants = [variant[-1] for variant in _sensitivity_variants(base, space)]
        if canonical_evidence_sha256(row["variants"]) != canonical_evidence_sha256(variants):
            raise ValueError("optimizer sensitivity plan does not contain the complete ordered neighbors")
    return list(_sensitivity_variants(selected, space)), saved["evidence_sha256"]


def _optimizer_checkpoint_evidence(payload: dict) -> tuple[str, str]:
    from tools.optimizer import (
        OPTIMIZER_MONTE_CARLO_RUNS, _grid_diagnostics_from_ordered_records, _optimizer_checkpoint_monte_carlo,
        _sensitivity_checkpoint_net, _sensitivity_from_grid,
    )

    root_value = payload.get("optimizer_run_root")
    if (type(root_value) is not str or root_value.replace("\\", "/").startswith("//")
            or not Path(root_value).is_absolute()):
        raise ValueError("optimizer promotion requires a local absolute checkpoint run path")
    root = checked_path(root_value, label="optimizer checkpoint run")
    run_id = payload["reproducible_run_id"]
    scope = payload["optimizer_grid_scope"]
    spec = scope["run_spec"]
    manifest = _read_workspace_json(root / "run_manifest.json")
    if (root.name != run_id or manifest.get("run_id") != run_id
            or canonical_evidence_sha256(manifest.get("run_spec")) != run_id):
        raise ValueError("optimizer checkpoint run identity differs")

    evaluation_plan = spec["config"]["evaluation_plan"]
    seeds = spec.get("seeds")
    seed = seeds.get("optimizer") if type(seeds) is dict else None
    runs = evaluation_plan.get("monte_carlo_runs")
    if type(seed) is not int or type(runs) is not int or runs != OPTIMIZER_MONTE_CARLO_RUNS:
        raise ValueError("optimizer run lacks its registered Monte Carlo controls")
    tune_bounds = _optimizer_evidence_period(spec["splits"].get("train_validation"))
    selected_index = scope["selected_candidate_index"]
    digests = []
    planned = evaluation_plan["ordered_grid_sha256"]
    variants, sensitivity_plan_digest = _optimizer_sensitivity_plan(root, payload)
    sensitivity_candidates = {canonical_evidence_sha256(variant[-1]) for variant in variants}
    sensitivity_candidates.add(planned[selected_index])
    sensitivity_nets = {}

    def ordered_records():
        for index, candidate in enumerate(planned):
            checkpoint = _read_workspace_json(root / "checkpoints" / f"{index:08d}.json")
            sealed = ReproducibleRun._verify_evidence(checkpoint, label=f"optimizer checkpoint {index}")
            record = sealed.get("record")
            if (sealed.get("run_id") != run_id or type(sealed.get("candidate_index")) is not int
                    or sealed["candidate_index"] != index or sealed.get("params_hash") != candidate
                    or type(record) is not dict or type(record.get("candidate_index")) is not int
                    or record["candidate_index"] != index or type(record.get("params")) is not dict
                    or canonical_evidence_sha256(record["params"]) != candidate):
                raise ValueError(f"optimizer checkpoint {index} differs from the planned candidate")
            if index == selected_index:
                stats = record.get("stats")
                monte_carlo = _optimizer_checkpoint_monte_carlo(stats, seed=seed)
                expected = payload["optimizer_promotion_inputs"]["monte_carlo"]
                if (monte_carlo["evidence_valid"] is not True
                        or canonical_evidence_sha256(monte_carlo) != canonical_evidence_sha256(expected)):
                    raise ValueError("optimizer monte_carlo differs from the selected position checkpoint")
                if not _optimizer_positions_within_period(stats["closed_positions"], tune_bounds):
                    raise ValueError("optimizer Monte Carlo positions fall outside the registered tuning period")
            if candidate in sensitivity_candidates:
                stats = record.get("stats")
                net = _sensitivity_checkpoint_net(stats)
                if net is None or not _optimizer_positions_within_period(stats["closed_positions"], tune_bounds):
                    raise ValueError("optimizer sensitivity lacks booked positions in its registered tuning period")
                sensitivity_nets[candidate] = net
            digests.append(checkpoint["evidence_sha256"])
            yield record

    periods = [[fold["start"], fold["end"]] for fold in spec["splits"]["validation_folds"]]
    dsr, pbo = _grid_diagnostics_from_ordered_records(ordered_records(), selected_index, periods)
    if evaluation_plan.get("pbo_rounding_stress") is None:
        pbo.pop("rounding_stress", None)
    if canonical_evidence_sha256({"dsr": dsr, "pbo": pbo}) != scope["diagnostics_sha256"]:
        raise ValueError("optimizer diagnostics differ from the source checkpoints")
    sensitivity = _sensitivity_from_grid(payload["optimizer_candidate_params"], variants, sensitivity_nets)
    if canonical_evidence_sha256(sensitivity) != canonical_evidence_sha256(payload["optimizer_promotion_inputs"]["sensitivity"]):
        raise ValueError("optimizer sensitivity differs from the planned tuning checkpoints")
    return canonical_evidence_sha256(digests), sensitivity_plan_digest


def _verify_optimizer_checkpoint_grid(payload: dict) -> None:
    expected = payload.get("optimizer_checkpoint_grid_sha256")
    if type(expected) is not str or re.fullmatch(r"[a-f0-9]{64}", expected) is None:
        raise ValueError("optimizer artifact lacks its source checkpoint grid")
    expected_plan = payload.get("optimizer_sensitivity_plan_sha256")
    if type(expected_plan) is not str or re.fullmatch(r"[a-f0-9]{64}", expected_plan) is None:
        raise ValueError("optimizer artifact lacks its original sensitivity plan commitment")
    grid, plan = _optimizer_checkpoint_evidence(payload)
    if grid != expected:
        raise ValueError("optimizer artifact differs from its source checkpoint grid")
    if plan != expected_plan:
        raise ValueError("optimizer artifact differs from its original sensitivity plan")


def _optimizer_final_holdout_directory(run_root: Path, strategy: str, dataset_fingerprint: str) -> Path:
    scope = canonical_evidence_sha256({"strategy": strategy, "dataset_fingerprint": dataset_fingerprint})
    return run_root.parent.parent / "final_holdouts" / scope


def _optimizer_holdout_digest(payload: dict) -> str:
    from tools.optimizer import _assess_final_holdout, _verified_position_nets

    spec = payload["optimizer_grid_scope"]["run_spec"]
    splits = spec["splits"]

    start, end = _optimizer_evidence_period(splits.get("final_holdout"))
    tune_start, tune_end = _optimizer_evidence_period(splits.get("train_validation"))
    if tune_end >= start or any(fold_start < tune_start or fold_end > tune_end for fold_start, fold_end in
                               map(_optimizer_evidence_period, splits["validation_folds"])):
        raise ValueError("optimizer final holdout overlaps its tuning scope")

    root = checked_path(payload["optimizer_run_root"], label="optimizer checkpoint run")
    strategy, dataset = payload["strategy"], payload["dataset_fingerprint"]
    directory = _optimizer_final_holdout_directory(root, strategy, dataset)
    policy = _read_workspace_json(directory / "split_policy.json")
    verified_policy = ReproducibleRun._verify_evidence(policy, label="optimizer split policy")
    expected_policy = {
        "kind": "optimizer_dataset_split_policy_v1",
        "strategy": strategy, "dataset_fingerprint": dataset,
        "splits": {key: splits[key] for key in ("train_validation", "final_holdout")},
    }
    if canonical_evidence_sha256(verified_policy) != canonical_evidence_sha256(expected_policy):
        raise ValueError("optimizer final holdout differs from the reserved split policy")
    subject = {"run_id": payload["reproducible_run_id"], "params_hash": payload["optimizer_candidate_fingerprint"]}
    plan = _read_workspace_json(directory / "plan.json")
    if ReproducibleRun._verify_evidence(plan, label="final holdout plan") != subject:
        raise ValueError("final holdout was reserved for a different run or candidate")
    result_path = directory / "result.json"
    if not io_path(result_path).exists():
        raise ValueError("final holdout evaluation was started without a durable result")
    saved = _read_workspace_json(result_path)
    outcome = ReproducibleRun._verify_evidence(saved, label="final holdout result")
    result = outcome.pop("result", None)
    if outcome != subject or type(result) is not dict:
        raise ValueError("final holdout result differs from its plan")
    assessment, passed = _assess_final_holdout(result)
    if not assessment["holdout_evidence_valid"] or result.get("invalid_reason") is not None:
        raise ValueError("optimizer final holdout lacks consistent booked results")
    if _verified_position_nets(result) is None:
        raise ValueError("optimizer final holdout fills do not reconcile with the position summary")
    if not _optimizer_positions_within_period(result["closed_positions"], (start, end)):
        raise ValueError("optimizer booked position falls outside its reserved holdout")
    for key, value in assessment.items():
        if key not in payload or canonical_evidence_sha256(payload[key]) != canonical_evidence_sha256(value):
            raise ValueError(f"optimizer holdout claim differs from the booked result: {key}")
    if payload.get("final_holdout_pass") is True and not passed:
        raise ValueError("optimizer booked holdout does not meet the net, sample and cost stress requirements")
    return canonical_evidence_sha256([record["evidence_sha256"] for record in (policy, plan, saved)])


def _verify_optimizer_holdout(payload: dict, *, required: bool = False) -> None:
    expected = payload.get("optimizer_holdout_sha256")
    if required and (payload.get("final_holdout_pass") is not True or payload.get("deployment_validated") is not True):
        raise ValueError("manual apply requires a passed optimizer final holdout")
    if (not required and expected is None and payload.get("final_holdout_pass") is not True
            and payload.get("holdout_evidence_valid") is not True):
        return
    if type(expected) is not str or re.fullmatch(r"[a-f0-9]{64}", expected) is None:
        raise ValueError("optimizer artifact lacks its original final holdout evidence")
    if _optimizer_holdout_digest(payload) != expected:
        raise ValueError("optimizer artifact differs from its original final holdout evidence")


def _read_validation_run_records(report: dict, cost_hash: str, profiles: dict) -> list[dict]:
    root_value = report.get("run_root")
    if (type(root_value) is not str or root_value.replace("\\", "/").startswith("//")
            or not Path(root_value).is_absolute()):
        raise ValueError("validation requires a local absolute source run path")
    root = checked_path(root_value, label="validation source run")
    manifest = _read_workspace_json(root / "run_manifest.json")
    run_id = report["run_id"]
    spec = manifest["run_spec"]
    if (manifest["run_id"] != run_id or root.name != run_id
            or canonical_evidence_sha256(spec) != run_id
            or spec["dataset_fingerprint"] != report["dataset"]["dataset_fingerprint"]):
        raise ValueError("validation source run identity differs")
    config = spec["config"]
    for key, expected in (
        ("method", report["method"]), ("strategy_config", report["candidate_params"]),
        ("config_evidence", report["config_evidence"]), ("cost_evidence_sha256", cost_hash),
        ("cost_profiles", profiles),
    ):
        if _canonical_bytes(config[key]) != _canonical_bytes(expected):
            raise ValueError("validation source run configuration differs")

    splits = spec["splits"]
    folds = splits["walk_forward"]
    if (type(folds) is not list or len(folds) < 2 or type(splits["walk_forward_steps"]) is not int
            or splits["walk_forward_steps"] != len(folds)
            or _canonical_bytes(splits) != _canonical_bytes(report["splits"])):
        raise ValueError("validation source run splits differ")
    periods = [("initial_train", None, splits["initial_train"]),
               *(("walk_forward", index, item["test"]) for index, item in enumerate(folds)),
               ("final_holdout", None, splits["final_holdout"])]
    evaluations = report["evaluations"]
    if len(evaluations) != 2 * len(periods):
        raise ValueError("validation source run task roster differs")

    records = []
    seen = set()
    for row in evaluations:
        task = row["task"]
        index = task["candidate_index"]
        if type(index) is not int or not 0 <= index < len(evaluations) or index in seen:
            raise ValueError("validation source run task index differs")
        seen.add(index)
        scope, fold, bounds = periods[index % len(periods)]
        profile = "normal" if index < len(periods) else "stressed"
        period = row["period"]
        if (_canonical_bytes((task["scope"], task["fold_index"], task["cost_profile"]))
                != _canonical_bytes((scope, fold, profile))
                or any(_canonical_bytes(period[key]) != _canonical_bytes(bounds[key])
                       for key in ("start", "end", "timestamps"))):
            raise ValueError("validation source run task period differs")
        checkpoint = _read_workspace_json(root / "checkpoints" / f"{index:08d}.json")
        saved = ReproducibleRun._verify_evidence(checkpoint, label="validation checkpoint")
        task_params = {"strategy_config": config["strategy_config"], "scope": scope, "fold_index": fold,
                       "cost_profile": profile, "round_trip_cost_bps": task["round_trip_cost_bps"],
                       "period_start": period["start"], "period_end": period["end"],
                       "period_timestamps": period["timestamps"]}
        original = saved["record"]
        if (saved["run_id"] != run_id or type(saved["candidate_index"]) is not int
                or saved["candidate_index"] != index or saved["params_hash"] != canonical_evidence_sha256(task_params)
                or type(original) is not dict):
            raise ValueError("validation source run checkpoint binding differs")
        # Continuation advances research-only diagnostics without changing the
        # metrics and position evidence that promotion uses from generation zero.
        ignored = ({"cohort_research", "cohort_continuation"}
                   if "cohort_continuation_policy" in config and "cohort_research" in original else set())
        if _canonical_bytes({key: value for key, value in row.items() if key not in ignored}) != _canonical_bytes(
            {key: value for key, value in original.items() if key not in ignored}
        ):
            raise ValueError("validation source run checkpoint record differs")
        records.append(original)
    return records


def extract_validation_fragment(report: Any) -> dict:
    if type(report) is not dict:
        raise ValueError("validation artifact must be an object")
    fragment = verify_promotion_fragment(report.get("validation_promotion_fragment"))
    dataset = report.get("dataset")
    params = report.get("candidate_params")
    evaluations = report.get("evaluations")
    cost_evidence = report.get("validation_cost_evidence")
    cost_profiles = report.get("cost_profiles")
    if (
        report.get("method") != "mexc_futures_capture_phase2_v1"
        or report.get("strategy") != "FUTURES"
        or report.get("research_only") is not True
        or report.get("changes_runtime") is not False
        or report.get("validation_promotion_fragment_error") is not None
        or type(dataset) is not dict
        or type(params) is not dict
        or type(evaluations) is not list
        or type(cost_evidence) is not dict
        or type(cost_profiles) is not dict
        or canonical_evidence_sha256(params)
        != report.get("candidate_fingerprint")
        or fragment["source_type"] != "validation"
        or fragment["strategy"] != report.get("strategy")
        or fragment["source_run_id"] != report.get("run_id")
        or fragment["dataset_fingerprint"] != dataset.get("dataset_fingerprint")
        or fragment["candidate_fingerprint"] != report.get("candidate_fingerprint")
    ):
        raise ValueError("validation fragment provenance does not match its artifact")
    from tools.futures_capture_phase2 import _snapshot_cost_evidence, build_validation_fragment_inputs

    cost_evidence = _snapshot_cost_evidence(cost_evidence)
    expected_cost_hash = cost_evidence.get("evidence_sha256")
    cost_body = {
        key: value
        for key, value in cost_evidence.items()
        if key != "evidence_sha256"
    }
    from trading.capture_replay_validation import (
        COST_EVIDENCE_SCHEMA,
        calibrated_cost_profiles,
    )

    if (
        cost_body.get("schema_version") != COST_EVIDENCE_SCHEMA
        or cost_body.get("kind") != "mexc_sim_execution_cost_calibration"
        or not isinstance(expected_cost_hash, str)
        or expected_cost_hash != canonical_evidence_sha256(cost_body)
    ):
        raise ValueError("validation cost evidence integrity check failed")
    try:
        rebuilt_profiles = calibrated_cost_profiles(
            cost_evidence,
            default_round_trip_bps=cost_profiles.get("default_round_trip_bps"),
        )
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("validation cost profiles are invalid") from exc
    if _canonical_bytes(cost_profiles) != _canonical_bytes(rebuilt_profiles):
        raise ValueError("validation cost profiles do not match their evidence")
    round_trip_by_profile = {
        "normal": rebuilt_profiles["normal_round_trip_bps"],
        "stressed": rebuilt_profiles["stressed_round_trip_bps"],
    }
    for record in evaluations:
        task = record.get("task") if type(record) is dict else None
        if type(task) is not dict:
            raise ValueError("validation evaluation cost is missing its task")
        profile = task.get("cost_profile")
        cost = task.get("round_trip_cost_bps")
        if (type(profile) is not str or profile not in round_trip_by_profile
                or (type(cost) is not int and type(cost) is not float)
                or cost != round_trip_by_profile[profile]):
            raise ValueError("validation evaluation cost does not match its calibrated profile")
    try:
        evaluations = _read_validation_run_records(report, expected_cost_hash, rebuilt_profiles)
    except (KeyError, OSError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("validation fragment raw evidence differs from its source run") from exc
    from trading.futures_capture_replay import build_capture_replay_index, load_replay_dataset
    from trading.promotion_producers import build_validation_promotion_fragment

    try:
        replay_dataset_root = report.get("replay_dataset_root")
        if (
            type(replay_dataset_root) is not str
            or replay_dataset_root.replace("\\", "/").startswith("//")
            or not Path(replay_dataset_root).is_absolute()
        ):
            raise ValueError("validation requires a local absolute replay dataset path")
        replay = load_replay_dataset(replay_dataset_root)
        if replay.manifest["dataset_fingerprint"] != dataset["dataset_fingerprint"]:
            raise ValueError("validation replay dataset fingerprint differs")
        indexed, _, _ = build_capture_replay_index(replay, min_pump=float(params.get("min_pump", 1.0)))
        if dataset.get("indexed_symbols") != sorted(indexed) or dataset.get("symbols_indexed") != len(indexed):
            raise ValueError("validation replay symbol roster differs")
        raw_inputs = build_validation_fragment_inputs(evaluations, cost_evidence, replay_symbols=indexed)
        rebuilt = build_validation_promotion_fragment(
            strategy=report.get("strategy"),
            run_id=report.get("run_id"),
            dataset_fingerprint=dataset.get("dataset_fingerprint"),
            candidate_fingerprint=report.get("candidate_fingerprint"),
            fragment_schema=fragment["fragment_schema"],
            **raw_inputs,
        )
    except (KeyError, OSError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("validation fragment raw evidence is invalid") from exc
    if _canonical_bytes(fragment) != _canonical_bytes(rebuilt):
        raise ValueError("validation fragment does not match its raw evidence")
    return fragment


def _load_validation_artifact(source: str | Path) -> dict:
    try:
        path = checked_path(source, label="validation promotion artifact")
    except ValueError as exc:
        raise ValueError("validation promotion artifact must be a real file") from exc
    return _load_unique_json_object(
        path,
        maximum_bytes=MAX_PROMOTION_SOURCE_BYTES,
        label="validation promotion artifact",
    )


def load_validation_fragment(source: str | Path) -> dict:
    return extract_validation_fragment(_load_validation_artifact(source))


def extract_forward_fragment(path: str | Path) -> dict:
    return _load_forward_artifact(path)["fragment"]


def _load_forward_artifact(source: str | Path) -> dict:
    try:
        path = checked_path(source, label="forward shadow promotion artifact")
    except ValueError as exc:
        raise ValueError("forward shadow promotion artifact must be a real file") from exc
    return load_forward_shadow_promotion_artifact(path)


def _canonical_bytes(value: Any) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _read_existing_bytes(path: Path, *, maximum_bytes: int, label: str) -> bytes:
    if _is_linklike(path) or not path.is_file():
        raise ValueError(f"{label} destination conflicts with a non-file")
    with path.open("rb") as handle:
        existing = handle.read(maximum_bytes + 1)
    if len(existing) > maximum_bytes:
        raise ValueError(f"{label} destination is oversized")
    return existing


def _write_immutable_json(
    value: dict,
    destination: str | Path,
    *,
    maximum_bytes: int,
    label: str,
) -> None:
    encoded = _canonical_bytes(value) + b"\n"
    if len(encoded) > maximum_bytes:
        raise ValueError(f"{label} is oversized")
    path = _absolute_without_links(destination, label=f"{label} destination")
    _mkdir_with_parent_fsync(path.parent)
    path = _absolute_without_links(path, label=f"{label} destination")
    if path.exists():
        if _read_existing_bytes(
            path, maximum_bytes=maximum_bytes, label=label
        ) != encoded:
            raise ValueError(f"{label} destination conflicts with existing evidence")
        _fsync_directory(path.parent)
        return

    temporary: Path | None = None
    primary_error: BaseException | None = None
    temporary_owned = False
    handle = None
    try:
        for attempt in range(3):
            candidate = path.with_name(
                f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
            )
            try:
                handle = candidate.open("xb")
            except FileExistsError:
                if attempt == 2:
                    raise
                continue
            temporary = candidate
            temporary_owned = True
            break
        if handle is None or temporary is None:
            raise RuntimeError("promotion bundle temporary allocation failed")
        try:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException as exc:
            primary_error = exc
            raise
        finally:
            try:
                handle.close()
            except BaseException as close_error:
                if primary_error is None:
                    primary_error = close_error
                    raise
                try:
                    primary_error.add_note(
                        "promotion bundle temporary close failed: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        try:
            os.link(temporary, path)
        except FileExistsError:
            if _read_existing_bytes(
                path, maximum_bytes=maximum_bytes, label=label
            ) != encoded:
                raise ValueError(
                    f"{label} destination conflicts with concurrently written evidence"
                )
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        else:
            temporary_owned = False
        _fsync_directory(path.parent)
    except BaseException as exc:
        if primary_error is None:
            primary_error = exc
        raise
    finally:
        if temporary_owned and temporary is not None:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
            except BaseException as cleanup_error:
                if primary_error is None:
                    raise
                try:
                    primary_error.add_note(
                        "promotion bundle temporary cleanup failed: "
                        f"{type(cleanup_error).__name__}: {cleanup_error}"
                    )
                except BaseException:
                    pass


def write_optimizer_promotion_artifact(
    payload: dict, destination: str | Path
) -> dict:
    """Verify and immutably persist one reproducible optimizer source artifact."""
    normalized = json.loads(_canonical_bytes(payload))
    extract_optimizer_fragment(normalized)
    if "optimizer_run_root" in normalized:
        digest, sensitivity_plan = _optimizer_checkpoint_evidence(normalized)
        if normalized.get("optimizer_checkpoint_grid_sha256", digest) != digest:
            raise ValueError("optimizer artifact differs from its source checkpoint grid")
        normalized["optimizer_checkpoint_grid_sha256"] = digest
        if normalized.get("optimizer_sensitivity_plan_sha256", sensitivity_plan) != sensitivity_plan:
            raise ValueError("optimizer artifact differs from its original sensitivity plan")
        normalized["optimizer_sensitivity_plan_sha256"] = sensitivity_plan
        if (normalized.get("holdout_evidence_valid") is True or normalized.get("final_holdout_pass") is True
                or "optimizer_holdout_sha256" in normalized):
            digest = _optimizer_holdout_digest(normalized)
            if normalized.get("optimizer_holdout_sha256", digest) != digest:
                raise ValueError("optimizer artifact differs from its original final holdout evidence")
            normalized["optimizer_holdout_sha256"] = digest
    _write_immutable_json(
        normalized,
        destination,
        maximum_bytes=MAX_PROMOTION_SOURCE_BYTES,
        label="optimizer promotion artifact",
    )
    return normalized


def _write_promotion_bundle(
    fragments: list[dict], destination: str | Path, *,
    minimum_samples: int, manual_live_approval: bool, optimizer_source_sha256: str,
    optimizer_source_path: str, validation_source: dict, forward_source: dict,
) -> dict:
    envelope = assemble_promotion_envelope(
        fragments, minimum_samples=minimum_samples,
        manual_live_approval=manual_live_approval,
    )
    artifact = {"artifact_schema": PROMOTION_BUNDLE_SCHEMA, "promotion_envelope": envelope,
                "optimizer_source_sha256": optimizer_source_sha256, "optimizer_source_path": optimizer_source_path,
                "validation_source": validation_source,
                "forward_source": forward_source}
    _write_immutable_json(
        artifact,
        destination,
        maximum_bytes=MAX_PROMOTION_BUNDLE_BYTES,
        label="promotion bundle artifact",
    )
    return artifact


def write_promotion_bundle(
    optimizer_source: str | Path,
    validation_source: str | Path,
    forward_source: str | Path,
    destination: str | Path,
    *,
    minimum_samples: int,
    manual_live_approval: bool,
) -> dict:
    """Verify all three source artifacts and atomically persist their envelope."""
    optimizer_path = checked_path(optimizer_source, label="promotion optimizer artifact")
    validation_path = checked_path(validation_source, label="promotion validation artifact")
    forward_path = checked_path(forward_source, label="promotion forward shadow artifact")
    if any(str(path).replace("\\", "/").startswith("//") for path in (optimizer_path, validation_path, forward_path)):
        raise ValueError("promotion requires local optimizer, validation and forward shadow artifacts")
    optimizer = load_optimizer_promotion_artifact(optimizer_path)
    if optimizer["optimizer_promotion_fragment"]["fragment_schema"] != FRAGMENT_SCHEMA:
        raise ValueError("legacy optimizer fragment is research-only")
    _verify_optimizer_checkpoint_grid(optimizer)
    _verify_optimizer_holdout(optimizer)
    validation = _load_validation_artifact(validation_path)
    validation_fragment = extract_validation_fragment(validation)
    forward = _load_forward_artifact(forward_path)
    _verify_forward_time_window(forward["raw_report"], validation, optimizer=optimizer)
    fragments = [
        optimizer["optimizer_promotion_fragment"],
        validation_fragment,
        forward["fragment"],
    ]
    return _write_promotion_bundle(
        fragments,
        destination,
        minimum_samples=minimum_samples,
        manual_live_approval=manual_live_approval,
        optimizer_source_sha256=canonical_evidence_sha256(optimizer),
        optimizer_source_path=str(optimizer_path),
        validation_source={"path": str(validation_path), "sha256": canonical_evidence_sha256(validation)},
        forward_source={"path": str(forward_path), "sha256": canonical_evidence_sha256(forward)},
    )


def load_promotion_bundle(source: str | Path) -> dict:
    artifact = _load_unique_json_object(
        source,
        maximum_bytes=MAX_PROMOTION_BUNDLE_BYTES,
        label="promotion bundle artifact",
    )
    return _verify_promotion_bundle_artifact(artifact)


def _verify_promotion_bundle_artifact(artifact: Any, *, require_current: bool = False) -> dict:
    if not isinstance(artifact, dict) or type(artifact.get("artifact_schema")) is not int:
        raise ValueError("promotion bundle structure is invalid")
    schema = artifact["artifact_schema"]
    if require_current and schema != PROMOTION_BUNDLE_SCHEMA:
        raise ValueError("manual apply requires a bundle bound to its validation and forward shadow sources")
    expected = {"artifact_schema": schema}
    if schema in (2, 3, 4, PROMOTION_BUNDLE_SCHEMA):
        optimizer_hash = artifact.get("optimizer_source_sha256")
        if type(optimizer_hash) is not str or re.fullmatch(r"[a-f0-9]{64}", optimizer_hash) is None:
            raise ValueError("promotion bundle lacks its optimizer source commitment")
        expected["optimizer_source_sha256"] = optimizer_hash
    elif schema != 1:
        raise ValueError("promotion bundle structure is invalid")
    if schema == PROMOTION_BUNDLE_SCHEMA or (schema == 4 and "optimizer_source_path" in artifact):
        path = artifact.get("optimizer_source_path")
        if type(path) is not str or path.replace("\\", "/").startswith("//") or not Path(path).is_absolute():
            raise ValueError("promotion bundle optimizer source path is invalid")
        expected["optimizer_source_path"] = path
    reference_names = {3: ("validation_source",), 4: ("validation_source", "forward_source"),
                       PROMOTION_BUNDLE_SCHEMA: ("validation_source", "forward_source")}
    for name in reference_names.get(schema, ()):
        reference = artifact.get(name)
        if type(reference) is not dict or set(reference) != {"path", "sha256"}:
            raise ValueError(f"promotion bundle lacks its {name.replace('_', ' ')} commitment")
        path, digest = reference["path"], reference["sha256"]
        if (type(path) is not str or path.replace("\\", "/").startswith("//") or not Path(path).is_absolute()
                or type(digest) is not str or re.fullmatch(r"[a-f0-9]{64}", digest) is None):
            raise ValueError(f"promotion bundle {name.replace('_', ' ')} commitment is invalid")
        expected[name] = reference
    rebuilt = verify_promotion_envelope(artifact.get("promotion_envelope"), require_current=schema == PROMOTION_BUNDLE_SCHEMA)
    expected["promotion_envelope"] = rebuilt
    if _canonical_bytes(artifact) != _canonical_bytes(expected):
        raise ValueError("promotion bundle does not match its sealed sources")
    return expected


def _verify_bound_validation_fragment(bundle: dict) -> dict:
    source = bundle["validation_source"]
    validation = _load_validation_artifact(source["path"])
    if canonical_evidence_sha256(validation) != source["sha256"]:
        raise ValueError("promotion bundle is bound to a different validation source")
    bundle_validation = next(fragment for fragment in bundle["promotion_envelope"]["source_fragments"]
                             if fragment["source_type"] == "validation")
    if _canonical_bytes(extract_validation_fragment(validation)) != _canonical_bytes(bundle_validation):
        raise ValueError("promotion bundle validation differs from its original OOS positions")
    return validation


def _verify_forward_time_window(forward: dict, validation: dict, *, optimizer: dict) -> None:
    latest_end = _optimizer_evidence_period(validation["splits"]["final_holdout"])[1]
    splits = optimizer["optimizer_grid_scope"]["run_spec"]["splits"]
    latest_end = max(latest_end, _optimizer_evidence_period(splits["train_validation"])[1])
    if splits.get("final_holdout") is not None:
        latest_end = max(latest_end, _optimizer_evidence_period(splits["final_holdout"])[1])
    if forward["period_start"] <= latest_end:
        raise ValueError("forward shadow must start after the optimizer and validation periods")


def _verify_bound_forward_fragment(bundle: dict, validation: dict, *, optimizer: dict) -> None:
    source = bundle["forward_source"]
    forward = _load_forward_artifact(source["path"])
    if canonical_evidence_sha256(forward) != source["sha256"]:
        raise ValueError("promotion bundle is bound to a different forward shadow source")
    bundle_forward = next(fragment for fragment in bundle["promotion_envelope"]["source_fragments"]
                          if fragment["source_type"] == "forward_shadow")
    if _canonical_bytes(forward["fragment"]) != _canonical_bytes(bundle_forward):
        raise ValueError("promotion bundle forward shadow differs from its original raw report")
    _verify_forward_time_window(forward["raw_report"], validation, optimizer=optimizer)


def _verify_bound_optimizer_fragment(bundle: dict, optimizer: dict, *, require_holdout: bool) -> None:
    if bundle["optimizer_source_sha256"] != canonical_evidence_sha256(optimizer):
        raise ValueError("promotion bundle is bound to a different optimizer source")
    bundle_optimizer = next(fragment for fragment in bundle["promotion_envelope"]["source_fragments"]
                            if fragment["source_type"] == "optimizer")
    if _canonical_bytes(extract_optimizer_fragment(optimizer)) != _canonical_bytes(bundle_optimizer):
        raise ValueError("promotion bundle is bound to a different optimizer source")
    _verify_optimizer_checkpoint_grid(optimizer)
    _verify_optimizer_holdout(optimizer, required=require_holdout)


def _build_promotion_apply_artifact(
    optimizer_source: dict, promotion_bundle: dict
) -> dict:
    normalized_optimizer = json.loads(_canonical_bytes(optimizer_source))
    normalized_bundle = _verify_promotion_bundle_artifact(
        json.loads(_canonical_bytes(promotion_bundle)), require_current=True,
    )
    _verify_bound_optimizer_fragment(normalized_bundle, normalized_optimizer, require_holdout=True)
    envelope = normalized_bundle["promotion_envelope"]
    validation = _verify_bound_validation_fragment(normalized_bundle)
    _verify_bound_forward_fragment(normalized_bundle, validation, optimizer=normalized_optimizer)

    from trading.profit_research_runner import check_promotion

    decision = check_promotion(
        envelope["evidence"],
        minimum_samples=envelope["minimum_samples"],
        manual_live_approval=envelope["manual_live_approval"],
    )
    if (
        decision.get("research_passed") is not True
        or decision.get("live_allowed") is not True
        or decision.get("deployment_performed") is not False
        or decision.get("decision_input_schema")
        != envelope.get("decision_input_schema")
        or decision.get("decision_input_sha256")
        != envelope.get("decision_input_sha256")
    ):
        raise ValueError("promotion bundle is not approved for manual apply")

    apply_payload = dict(normalized_optimizer)
    apply_payload.pop("optimizer_promotion_artifact_path", None)
    apply_payload.pop("optimizer_promotion_artifact_error", None)
    apply_payload.update({
        "research_only": False,
        "promotion_eligible": True,
        "changes_runtime": False,
        "promotion_envelope": envelope,
    })
    artifact = {
        "artifact_schema": PROMOTION_APPLY_ARTIFACT_SCHEMA,
        "artifact_kind": PROMOTION_APPLY_ARTIFACT_KIND,
        "optimizer_source_sha256": canonical_evidence_sha256(
            normalized_optimizer
        ),
        "promotion_bundle_sha256": canonical_evidence_sha256(
            normalized_bundle
        ),
        "optimizer_source": normalized_optimizer,
        "promotion_bundle": normalized_bundle,
    }
    apply_payload["promotion_apply_provenance"] = {
        "artifact_schema": PROMOTION_APPLY_ARTIFACT_SCHEMA,
        "artifact_kind": PROMOTION_APPLY_ARTIFACT_KIND,
        "promotion_apply_artifact_sha256": canonical_evidence_sha256(artifact),
        "optimizer_source_sha256": artifact["optimizer_source_sha256"],
        "promotion_bundle_sha256": artifact["promotion_bundle_sha256"],
    }
    return {"artifact": artifact, "apply_payload": apply_payload}


def write_promotion_apply_artifact(
    optimizer_source: str | Path,
    promotion_bundle: str | Path,
    destination: str | Path,
) -> dict:
    """Bind one verified optimizer source to one positive promotion bundle."""
    result = _build_promotion_apply_artifact(
        load_optimizer_promotion_artifact(optimizer_source),
        load_promotion_bundle(promotion_bundle),
    )
    _write_immutable_json(
        result["artifact"],
        destination,
        maximum_bytes=MAX_PROMOTION_APPLY_ARTIFACT_BYTES,
        label="promotion apply artifact",
    )
    return result


def load_promotion_apply_artifact(source: str | Path) -> dict:
    artifact = _load_unique_json_object(
        source,
        maximum_bytes=MAX_PROMOTION_APPLY_ARTIFACT_BYTES,
        label="promotion apply artifact",
    )
    if (
        set(artifact)
        != {
            "artifact_schema",
            "artifact_kind",
            "optimizer_source_sha256",
            "promotion_bundle_sha256",
            "optimizer_source",
            "promotion_bundle",
        }
        or type(artifact.get("artifact_schema")) is not int
        or artifact.get("artifact_schema") != PROMOTION_APPLY_ARTIFACT_SCHEMA
        or artifact.get("artifact_kind") != PROMOTION_APPLY_ARTIFACT_KIND
        or type(artifact.get("optimizer_source")) is not dict
        or type(artifact.get("promotion_bundle")) is not dict
        or artifact.get("optimizer_source_sha256")
        != canonical_evidence_sha256(artifact.get("optimizer_source"))
        or artifact.get("promotion_bundle_sha256")
        != canonical_evidence_sha256(artifact.get("promotion_bundle"))
    ):
        raise ValueError("promotion apply artifact structure is invalid")
    rebuilt = _build_promotion_apply_artifact(
        artifact["optimizer_source"], artifact["promotion_bundle"]
    )
    if _canonical_bytes(artifact) != _canonical_bytes(rebuilt["artifact"]):
        raise ValueError("promotion apply artifact does not match its sources")
    return rebuilt


def _positive_integer(value: str) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise argparse.ArgumentTypeError("must be a positive integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def _cli_summary(operation: str, artifact: dict) -> dict:
    envelope = artifact["promotion_envelope"]
    from trading.profit_research_runner import check_promotion

    decision = check_promotion(
        envelope["evidence"],
        minimum_samples=envelope["minimum_samples"],
        manual_live_approval=envelope["manual_live_approval"],
    )
    return {
        "operation": operation,
        "artifact_schema": artifact["artifact_schema"],
        "strategy": envelope["evidence"]["optimizer_strategy"],
        "candidate_fingerprint": envelope["evidence"][
            "optimizer_candidate_fingerprint"
        ],
        "source_bundle_sha256": envelope["source_bundle_sha256"],
        "decision_input_sha256": envelope["decision_input_sha256"],
        "research_passed": decision["research_passed"],
        "live_allowed": operation in {"finalize", "verify-apply"} and decision["live_allowed"],
        "deployment_performed": decision["deployment_performed"],
    }


def _apply_cli_summary(operation: str, result: dict) -> dict:
    summary = _cli_summary(operation, result["artifact"]["promotion_bundle"])
    summary.update({
        "artifact_schema": result["artifact"]["artifact_schema"],
        "artifact_kind": result["artifact"]["artifact_kind"],
        "optimizer_source_sha256": result["artifact"][
            "optimizer_source_sha256"
        ],
        "promotion_bundle_sha256": result["artifact"][
            "promotion_bundle_sha256"
        ],
    })
    return summary


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    assemble = commands.add_parser(
        "assemble", help="verify three source artifacts and create one bundle"
    )
    assemble.add_argument("--optimizer", type=Path, required=True)
    assemble.add_argument("--validation", type=Path, required=True)
    assemble.add_argument("--forward", type=Path, required=True)
    assemble.add_argument("--output", type=Path, required=True)
    assemble.add_argument(
        "--minimum-samples", type=_positive_integer, required=True
    )
    assemble.add_argument("--manual-live-approval", action="store_true")
    verify = commands.add_parser(
        "verify", help="rebuild and verify an existing promotion bundle"
    )
    verify.add_argument("--bundle", type=Path, required=True)
    finalize = commands.add_parser(
        "finalize", help="bind one positive bundle to its optimizer source"
    )
    finalize.add_argument("--optimizer", type=Path, required=True)
    finalize.add_argument("--bundle", type=Path, required=True)
    finalize.add_argument("--output", type=Path, required=True)
    verify_apply = commands.add_parser(
        "verify-apply", help="rebuild and verify a promotion apply artifact"
    )
    verify_apply.add_argument("--artifact", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "assemble":
            artifact = write_promotion_bundle(
                args.optimizer,
                args.validation,
                args.forward,
                args.output,
                minimum_samples=args.minimum_samples,
                manual_live_approval=args.manual_live_approval,
            )
            summary = _cli_summary(args.command, artifact)
        elif args.command == "verify":
            artifact = load_promotion_bundle(args.bundle)
            if artifact["artifact_schema"] == PROMOTION_BUNDLE_SCHEMA:
                optimizer_path = checked_path(artifact["optimizer_source_path"], label="promotion optimizer artifact")
                optimizer = load_optimizer_promotion_artifact(optimizer_path)
                _verify_bound_optimizer_fragment(artifact, optimizer, require_holdout=False)
                validation = _verify_bound_validation_fragment(artifact)
                _verify_bound_forward_fragment(artifact, validation, optimizer=optimizer)
            summary = _cli_summary(args.command, artifact)
        elif args.command == "finalize":
            result = write_promotion_apply_artifact(
                args.optimizer, args.bundle, args.output
            )
            summary = _apply_cli_summary(args.command, result)
        else:
            result = load_promotion_apply_artifact(args.artifact)
            summary = _apply_cli_summary(args.command, result)
    except (OSError, TypeError, ValueError, OverflowError) as exc:
        print(
            f"ERROR: {type(exc).__name__}: {str(exc)[:240]}",
            file=sys.stderr,
        )
        return 2
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
