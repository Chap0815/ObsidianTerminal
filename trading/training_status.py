"""Bounded offline-training observations for UI display; never model authority."""
from __future__ import annotations

from datetime import datetime, timezone
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import time

MAX_STATUS_BYTES = 8192
MAX_STATUS_COUNT = 1_000_000
_PRODUCER = "funding_forward_corpus_v1"
_KEYS = frozenset({"schema_version", "producer", "state", "reason", "recorded_at_utc",
    "dataset_as_of_utc", "qualified_labels", "fold_count", "skipped_count", "report_sha256",
    "research_only", "promotion_eligible", "runtime_model_changed"})
_REASONS = {"completed": "training_completed", "blocked": "training_blocked", "failed": "training_failed"}
_RESEARCH_FILE = "capture_research_ui_status.json"
_MODEL_REVIEW_FILE = "model_review_ui_status.json"
_RESEARCH_PRODUCER = "futures_capture_phase2_v1"
_RESEARCH_REASONS = {"unknown": "cohort_research_not_recorded", "partial": "cohort_research_partial",
    "complete": "cohort_research_complete", "budget_blocked": "cohort_research_budget_blocked"}
_RESEARCH_COUNTS = ("total_entities", "completed_entities", "pending_entities",
                    "remaining_timestamps", "saved_generations")
_BUDGET_REASONS = frozenset({"run_budget", "input_work_budget", "deadline_budget",
                             "deadline_before_native_call"})
_RESEARCH_KEYS = frozenset({"schema_version", "producer", "state", "reason", "recorded_at_utc",
    "dataset_as_of_utc", "run_id", "dataset_fingerprint", "head_set_sha256", "report_sha256",
    "budget_reasons", "research_only", "promotion_eligible", "runtime_model_changed", *_RESEARCH_COUNTS})


def _hex(value):
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _research_count(value):
    if type(value) is not int or not 0 <= value <= 2**63 - 1:
        raise ValueError("invalid research count")
    return value


def _validate_research(value):
    if (type(value) is not dict or set(value) != _RESEARCH_KEYS
            or type(value["schema_version"]) is not int or value["schema_version"] != 1
            or value["producer"] != _RESEARCH_PRODUCER or type(value["state"]) is not str
            or value["state"] not in _RESEARCH_REASONS
            or value["reason"] != _RESEARCH_REASONS[value["state"]]):
        raise ValueError("invalid research status contract")
    for key, expected in (("research_only", True), ("promotion_eligible", False), ("runtime_model_changed", False)):
        if value[key] is not expected:
            raise ValueError("invalid research status scope")
    _utc(value["recorded_at_utc"])
    if value["dataset_as_of_utc"] is not None:
        _utc(value["dataset_as_of_utc"])
    for name in ("run_id", "dataset_fingerprint", "report_sha256"):
        if not _hex(value[name]):
            raise ValueError("invalid research status identity")
    reasons = value["budget_reasons"]
    if (type(reasons) is not list or len(reasons) > len(_BUDGET_REASONS)
            or any(type(item) is not str or item not in _BUDGET_REASONS for item in reasons)
            or reasons != sorted(set(reasons))):
        raise ValueError("invalid research budget reasons")
    if value["state"] == "unknown":
        if any(value[key] is not None for key in (*_RESEARCH_COUNTS, "head_set_sha256")) or reasons:
            raise ValueError("unknown research cannot claim saved work")
        return value
    counts = {name: _research_count(value[name]) for name in _RESEARCH_COUNTS}
    if (not _hex(value["head_set_sha256"]) or not 1 <= counts["total_entities"] <= 4097
            or counts["completed_entities"] + counts["pending_entities"] != counts["total_entities"]
            or (counts["remaining_timestamps"] == 0) != (counts["pending_entities"] == 0)
            or counts["saved_generations"] > 256 * counts["total_entities"]
            or (value["state"] == "complete") != (counts["pending_entities"] == 0)):
        raise ValueError("inconsistent research progress")
    if value["state"] == "budget_blocked" and not reasons:
        raise ValueError("blocked research requires an observed budget reason")
    return value


def _utc(value):
    if type(value) is not str or len(value) > 40 or not value.isascii():
        raise ValueError("invalid status time")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
        raise ValueError("status time must be explicit UTC")
    # Accept only the writer's canonical ISO representation, not permissive
    # fromisoformat alternatives such as a date/space or missing UTC offset.
    if parsed.isoformat().replace("+00:00", "Z") != value:
        raise ValueError("noncanonical status time")
    return value


def _validate(value):
    if type(value) is not dict or set(value) != _KEYS:
        raise ValueError("invalid status fields")
    if type(value["schema_version"]) is not int or value["schema_version"] != 1:
        raise ValueError("unsupported status schema")
    if value["producer"] != _PRODUCER or type(value["state"]) is not str or value["state"] not in _REASONS:
        raise ValueError("invalid status producer or state")
    if value["reason"] != _REASONS[value["state"]]:
        raise ValueError("invalid status reason")
    for key, expected in (("research_only", True), ("promotion_eligible", False), ("runtime_model_changed", False)):
        if type(value[key]) is not bool or value[key] is not expected:
            raise ValueError("invalid status scope")
    _utc(value["recorded_at_utc"])
    if value["dataset_as_of_utc"] is not None:
        _utc(value["dataset_as_of_utc"])
    for key in ("qualified_labels", "fold_count", "skipped_count"):
        count = value[key]
        if count is not None and (type(count) is not int or not 0 <= count <= MAX_STATUS_COUNT):
            raise ValueError("invalid status count")
    digest = value["report_sha256"]
    if digest is not None and (type(digest) is not str or not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise ValueError("invalid report identity")
    if value["state"] == "completed":
        if (value["dataset_as_of_utc"] is None or value["qualified_labels"] in (None, 0)
                or value["fold_count"] is None or value["skipped_count"] is None):
            raise ValueError("completed status requires exported result metadata")
    elif any(value[key] is not None for key in ("qualified_labels", "fold_count", "skipped_count", "report_sha256")):
        raise ValueError("incomplete status cannot claim completed results")
    return value


def _unlinked(info):
    return not (stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0)
                & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _identity(info):
    # Windows lstat and handle-fstat can expose different ctime semantics.
    # Compare ctime only within the same API, retaining inode/size/mtime across
    # both APIs rather than rejecting every atomically published Windows file.
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)


def _generation(info):
    return (*_identity(info), info.st_ctime_ns)


def _status_path(project_root, filename="training_ui_status.json"):
    if filename not in {"training_ui_status.json", _RESEARCH_FILE, "capture_training_job.json", _MODEL_REVIEW_FILE}:
        raise ValueError("unsupported status filename")
    raw = Path(project_root)
    if ".." in raw.parts:
        raise ValueError("status path traversal")
    root = Path(os.path.abspath(raw))
    path = root / "data" / filename
    parents = list(path.parents)
    if len(parents) > 256:
        raise ValueError("status path depth")
    chain = []
    for parent in reversed(parents):
        info = parent.lstat()
        if not _unlinked(info) or not stat.S_ISDIR(info.st_mode):
            raise ValueError("status parent must be an unlinked directory")
        chain.append((parent, info.st_dev, info.st_ino))
    return path, chain


def _check_chain(chain):
    for parent, device, inode in chain:
        info = parent.lstat()
        if not _unlinked(info) or not stat.S_ISDIR(info.st_mode) or (info.st_dev, info.st_ino) != (device, inode):
            raise ValueError("status parent changed")


def _file_info(path):
    info = path.lstat()
    if not _unlinked(info) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("status must be an unlinked regular file")
    return info


def _read_bounded_status(project_root, filename):
    """Read one whitelisted bounded observation before its domain validation."""
    path, chain = _status_path(project_root, filename)
    before = _file_info(path)
    if not 0 < before.st_size <= MAX_STATUS_BYTES:
        raise ValueError("status byte budget")
    with path.open("rb") as stream:
        opened = os.fstat(stream.fileno())
        if _identity(opened) != _identity(before):
            raise ValueError("status changed before read")
        raw = stream.read(MAX_STATUS_BYTES + 1)
        if _generation(os.fstat(stream.fileno())) != _generation(opened):
            raise ValueError("status changed during read")
    _check_chain(chain)
    if len(raw) != before.st_size or _generation(_file_info(path)) != _generation(before):
        raise ValueError("status changed after read")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate status field")
            result[key] = value
        return result

    def invalid(_value):
        raise ValueError("nonfinite status field")
    return json.loads(raw, object_pairs_hook=unique, parse_constant=invalid)


def _read_status(project_root, *, research=False):
    validate = _validate_research if research else _validate
    return validate(_read_bounded_status(project_root,
        _RESEARCH_FILE if research else "training_ui_status.json"))


def _unavailable(reason):
    return {"schema_version": 1, "unavailable": True, "reason": reason,
        "data_status": "Not assessed", "data_detail": "No verified training report is available.",
        "last_run_utc": None, "result_status": "Not run",
        "result_detail": "Run offline training after the data checks pass.",
        "approval_status": "No approval recorded",
        "approval_detail": "Training completion does not confirm live activation.",
        "dataset_as_of_utc": None, "qualified_labels": None, "research_only": True}


def _read_training_ui_status(project_root) -> dict:
    """Read a small observational summary without SQLite, config, SDK or I/O writes."""
    try:
        value = _read_status(project_root)
    except FileNotFoundError:
        return _unavailable("status_missing")
    except OSError:
        return _unavailable("status_unreadable")
    except (ValueError, TypeError, OverflowError, RecursionError):
        return _unavailable("status_invalid")
    result = _unavailable(value["reason"])
    result.update(unavailable=False, last_run_utc=value["recorded_at_utc"],
                  dataset_as_of_utc=value["dataset_as_of_utc"], qualified_labels=value["qualified_labels"])
    if value["state"] == "completed":
        result.update(data_status="Assessed for training",
            data_detail=f"Reported {value['qualified_labels']} qualified offline labels at the recorded cutoff.",
            result_status="Completed", result_detail="Offline model and report exported; research only.")
    else:
        result.update(data_detail="No completed offline training result is recorded for this attempt.",
            result_status="Blocked" if value["state"] == "blocked" else "Failed",
            result_detail="Offline training did not complete. Review the offline command result.")
    return result


def _research_unavailable(reason):
    return {"schema_version": 1, "unavailable": True,
        "state": "not_run" if reason == "status_missing" else "unknown", "reason": reason,
        "run_id": None, "dataset_fingerprint": None, "head_set_sha256": None,
        "report_sha256": None, "last_update_utc": None, "dataset_as_of_utc": None,
        **{name: None for name in _RESEARCH_COUNTS}, "budget_reasons": [],
        "research_only": True, "promotion_eligible": False, "runtime_model_changed": False}


def read_capture_research_ui_status(project_root):
    """Read only the bounded observational handoff, never a workspace or DB."""
    try:
        value = _read_status(project_root, research=True)
    except FileNotFoundError:
        return _research_unavailable("status_missing")
    except OSError:
        return _research_unavailable("status_unreadable")
    except (ValueError, TypeError, OverflowError, RecursionError):
        return _research_unavailable("status_invalid")
    result = {key: item for key, item in value.items() if key not in {"producer", "recorded_at_utc"}}
    return {**result, "unavailable": False, "last_update_utc": value["recorded_at_utc"]}


def read_training_ui_status(project_root) -> dict:
    """Read separate model, saved research and observed job state."""
    from trading.capture_training_jobs import read_capture_training_job
    return {**_read_training_ui_status(project_root),
            "capture_research": read_capture_research_ui_status(project_root),
            "capture_training_job": read_capture_training_job(project_root),
            "original_model_review": read_model_review_ui_status(project_root)}


def read_model_review_ui_status(project_root):
    """File-only saved observation; no model DB, training, or activation I/O."""
    from trading.model_review_status import validate_original_model_review
    try:
        value = validate_original_model_review(_read_bounded_status(project_root, _MODEL_REVIEW_FILE))
    except FileNotFoundError:
        return {"unavailable": True, "reason": "model_review_missing"}
    except OSError:
        return {"unavailable": True, "reason": "model_review_unreadable"}
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return {"unavailable": True, "reason": "model_review_invalid"}
    now = datetime.now(timezone.utc)
    def age(stamp):
        seconds = (now - datetime.fromisoformat(stamp.replace("Z", "+00:00"))).total_seconds()
        return seconds if 0 <= seconds <= 10**12 else None
    return {**value, "unavailable": False, "saved_age_seconds": age(value["saved_at_utc"]),
            "dataset_age_seconds": age(value["report"]["dataset_as_of_utc"])}


def publish_model_review_ui_status(project_root, *, review):
    """Publish one bounded saved view, never stage or approve a model."""
    from trading.model_review_status import validate_original_model_review
    value = validate_original_model_review(review)
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf8")
    if len(raw) > MAX_STATUS_BYTES:
        raise ValueError("model review status byte budget")
    path, chain = _status_path(project_root, _MODEL_REVIEW_FILE)
    if path.exists() or path.is_symlink():
        _file_info(path)
    _check_chain(chain)
    from bot_utils.atomic_publish import atomic_write_bytes
    atomic_write_bytes(path, raw)
    _check_chain(chain)


def publish_training_ui_status(project_root, *, state, dataset_as_of_utc=None,
                               qualified_labels=None, fold_count=None, skipped_count=None, report_sha256=None):
    """Record one explicit terminal offline attempt, without activating any model."""
    value = _validate({"schema_version": 1, "producer": _PRODUCER, "state": state,
        "reason": _REASONS.get(state),
        "recorded_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "dataset_as_of_utc": dataset_as_of_utc, "qualified_labels": qualified_labels,
        "fold_count": fold_count, "skipped_count": skipped_count, "report_sha256": report_sha256,
        "research_only": True, "promotion_eligible": False, "runtime_model_changed": False})
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(data) > MAX_STATUS_BYTES:
        raise ValueError("status byte budget")
    path, chain = _status_path(project_root)
    if path.exists() or path.is_symlink():
        _file_info(path)
    _check_chain(chain)
    from bot_utils.atomic_publish import atomic_write_bytes
    atomic_write_bytes(path, data)
    _check_chain(chain)


def _research_export_sha(report):
    """Hash the exact Phase2 export encoding within finite JSON/work budgets."""
    remaining, active = [2_000_000], set()
    deadline = time.monotonic() + 5.

    def visit(value, depth=0):
        remaining[0] -= 1
        if remaining[0] < 0 or depth > 96 or time.monotonic() >= deadline:
            raise ValueError("research report exceeds its inspection budget")
        kind = type(value)
        if value is None or kind in (bool, int, float):
            return
        if kind is str:
            if len(value) > 1024 * 1024:
                raise ValueError("research report string exceeds its budget")
            return
        if kind not in (dict, list) or id(value) in active or len(value) > remaining[0]:
            raise ValueError("research report must be bounded acyclic plain JSON")
        active.add(id(value))
        try:
            if kind is dict:
                for key, item in value.items():
                    if type(key) is not str:
                        raise ValueError("research report keys must be plain strings")
                    visit(key, depth + 1)
                    visit(item, depth + 1)
            else:
                for item in value:
                    visit(item, depth + 1)
        finally:
            active.remove(id(value))

    visit(report)
    encoder = json.JSONEncoder(indent=2, sort_keys=True, ensure_ascii=False, allow_nan=False)
    digest, size = hashlib.sha256(), 1
    for part in encoder.iterencode(report):
        encoded = part.encode("utf-8")
        size += len(encoded)
        if size > 64 * 1024 * 1024 or time.monotonic() >= deadline:
            raise ValueError("research report exceeds its export budget")
        digest.update(encoded)
    digest.update(b"\n")
    return digest.hexdigest()


def _capture_research_projection(report, report_sha256):
    """Project an exported Phase2 report without promoting its research claims."""
    if (type(report) is not dict or report.get("method") != "mexc_futures_capture_phase2_v1"
            or report.get("research_only") is not True or report.get("changes_runtime") is not False
            or not _hex(report.get("run_id")) or not _hex(report_sha256)):
        raise ValueError("invalid exported research report")
    if _research_export_sha(report) != report_sha256:
        raise ValueError("research report differs from its exported bytes")
    dataset = report.get("dataset")
    if type(dataset) is not dict or not _hex(dataset.get("dataset_fingerprint")):
        raise ValueError("invalid research dataset identity")
    cutoff = dataset.get("last_scan")
    if cutoff is not None:
        if type(cutoff) is not str or len(cutoff) > 40:
            raise ValueError("invalid research data window")
        parsed = datetime.fromisoformat(cutoff.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
            raise ValueError("research data window must be UTC")
        cutoff = _utc(parsed.isoformat().replace("+00:00", "Z"))
    result = {"schema_version": 1, "producer": _RESEARCH_PRODUCER,
        "state": "unknown", "reason": _RESEARCH_REASONS["unknown"],
        "recorded_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "dataset_as_of_utc": cutoff, "run_id": report["run_id"],
        "dataset_fingerprint": dataset["dataset_fingerprint"], "report_sha256": report_sha256,
        "head_set_sha256": None, **{name: None for name in _RESEARCH_COUNTS},
        "budget_reasons": [], "research_only": True, "promotion_eligible": False,
        "runtime_model_changed": False}
    research = report.get("cohort_research")
    if research is None:
        return _validate_research(result)
    if (type(research) is not dict
            or research.get("reference_metrics_unchanged") is not True
            or research.get("included_in_promotion_gates") is not False
            or research.get("statistical_independence_verified") is not False):
        raise ValueError("invalid cohort research scope")
    evaluations, heads = report.get("evaluations"), research.get("latest_heads")
    if (type(evaluations) is not list or len(evaluations) > 4096
            or type(heads) is not list or len(heads) != len(evaluations) + 1):
        raise ValueError("research requires the published current head vector")
    entities = ["baseline", *range(len(evaluations))]
    head_keys = {"entity", "generation", "head_token", "base_evidence_sha256", "evidence_sha256"}
    for entity, head in zip(entities, heads):
        if (type(head) is not dict or set(head) != head_keys or type(head["entity"]) is not type(entity)
                or head["entity"] != entity or type(head["generation"]) is not int
                or not 0 <= head["generation"] <= 256
                or any(not _hex(head[key]) for key in head_keys - {"entity", "generation"})
                or (head["generation"] == 0 and head["base_evidence_sha256"] != head["evidence_sha256"])):
            raise ValueError("invalid research head identity")
    baseline = research.get("baseline_head")
    if type(baseline) is not dict or type(baseline.get("report")) is not dict:
        raise ValueError("research baseline head is missing")
    records = [baseline["report"]]
    for index, evaluation in enumerate(evaluations):
        if (type(evaluation) is not dict or type(evaluation.get("task")) is not dict
                or type(evaluation["task"].get("candidate_index")) is not int
                or evaluation["task"]["candidate_index"] != index
                or type(evaluation.get("cohort_research")) is not dict):
            raise ValueError("research task roster differs")
        records.append(evaluation["cohort_research"])
    pending, remaining = 0, 0
    for entity, head, record in zip(entities, heads, records):
        from trading.capture_replay_cohorts import _sha as cohort_sha
        if (not _hex(record.get("report_sha256")) or record["report_sha256"] != cohort_sha(
                {key: item for key, item in record.items() if key != "report_sha256"})):
            raise ValueError("research cohort differs from its saved report")
        if type(record.get("complete")) is not bool:
            raise ValueError("research completion must be explicit")
        left = _research_count(record.get("remaining_timestamps"))
        if (left == 0) != record["complete"]:
            raise ValueError("research has inconsistent remaining work")
        remaining = _research_count(remaining + left)
        pending += not record["complete"]
        metadata = baseline if entity == "baseline" else evaluations[entity].get("cohort_continuation")
        if metadata is not None:
            if type(metadata) is not dict or any(type(metadata.get(key)) is not type(head[key])
                    or metadata.get(key) != head[key]
                    for key in head_keys - {"entity"}):
                raise ValueError("research head differs from its reported generation")
        elif head["generation"] != 0:
            raise ValueError("research continuation metadata is missing")
    invocation, policy = research.get("invocation"), research.get("continuation_policy")
    if (type(invocation) is not dict or type(policy) is not dict
            or type(invocation.get("pending_entities")) is not int
            or invocation["pending_entities"] != pending
            or type(research.get("all_evaluations_complete")) is not bool
            or research["all_evaluations_complete"] != all(record["complete"] for record in records[1:])
            or type(research.get("baseline_complete")) is not bool
            or research["baseline_complete"] != records[0]["complete"]):
        raise ValueError("research invocation and saved progress differ")
    if (type(policy.get("max_runs")) is not int or not 0 <= policy["max_runs"] <= 4096
            or (policy.get("max_input_work") is not None
                and (type(policy["max_input_work"]) is not int or policy["max_input_work"] < 0))):
        raise ValueError("invalid bound research budget")
    deferred = invocation.get("deferred")
    if type(deferred) is not list or len(deferred) > len(entities):
        raise ValueError("invalid deferred research work")
    reasons, seen = set(), set()
    for entry in deferred:
        if (type(entry) is not dict or set(entry) != {"entity", "reason"}
                or type(entry["entity"]) not in (str, int) or type(entry["entity"]) is bool
                or entry["entity"] not in entities or entry["entity"] in seen
                or type(entry["reason"]) is not str or entry["reason"] not in _BUDGET_REASONS):
            raise ValueError("invalid deferred research reason")
        seen.add(entry["entity"])
        reasons.add(entry["reason"])
    blocked = pending and (policy.get("max_runs") == 0 or policy.get("max_input_work") == 0)
    state = "complete" if not pending else "budget_blocked" if blocked else "partial"
    encoded = json.dumps(heads, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    result.update(state=state, reason=_RESEARCH_REASONS[state], total_entities=len(entities),
        completed_entities=len(entities) - pending, pending_entities=pending,
        remaining_timestamps=remaining, saved_generations=sum(head["generation"] for head in heads),
        head_set_sha256=hashlib.sha256(encoded).hexdigest(), budget_reasons=sorted(reasons))
    return _validate_research(result)


@contextmanager
def _research_publication_lock(path, chain):
    """Serialize only this small status CAS; contention never stalls research."""
    lock_path = path.with_suffix(".lock")
    _check_chain(chain)
    try:
        descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        before = _file_info(lock_path)
        descriptor = os.open(lock_path, os.O_RDWR)
    else:
        try:
            before = _file_info(lock_path)
        except BaseException:
            os.close(descriptor)
            raise
    with os.fdopen(descriptor, "r+b", buffering=0) as stream:
        opened = os.fstat(stream.fileno())
        if (_identity(opened) != _identity(before) or opened.st_nlink != 1
                or not stat.S_ISREG(opened.st_mode)):
            raise ValueError("research status lock changed before acquisition")
        if os.name == "nt":
            import msvcrt
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            _check_chain(chain)
            if _identity(_file_info(lock_path)) != _identity(opened):
                raise ValueError("research status lock changed after acquisition")
            yield
        finally:
            if os.name == "nt":
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def publish_capture_research_ui_status(project_root, *, report, report_sha256):
    """Publish saved research separately; this does not fit or activate a model."""
    value = _capture_research_projection(report, report_sha256)
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(data) > MAX_STATUS_BYTES:
        raise ValueError("research status byte budget")
    path, chain = _status_path(project_root, _RESEARCH_FILE)
    with _research_publication_lock(path, chain):
        if path.exists() or path.is_symlink():
            previous = _read_status(project_root, research=True)
            if previous["run_id"] == value["run_id"] and previous["dataset_fingerprint"] != value["dataset_fingerprint"]:
                raise ValueError("research run changed dataset identity")
            if previous["run_id"] == value["run_id"] and previous["state"] != "unknown":
                old, new = previous["saved_generations"], value["saved_generations"]
                if (new is None or new < old or (new == old
                        and value["head_set_sha256"] != previous["head_set_sha256"])):
                    raise ValueError("research status cannot roll back saved progress")
                if (value["head_set_sha256"] == previous["head_set_sha256"]
                        and any(value[key] != previous[key] for key in (*_RESEARCH_COUNTS, "state"))):
                    raise ValueError("unchanged research heads cannot change saved progress")
        from bot_utils.atomic_publish import atomic_write_bytes
        atomic_write_bytes(path, data)
        _check_chain(chain)
