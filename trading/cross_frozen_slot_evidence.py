"""Load explicitly pinned, separate laboratory observations of a frozen CROSS build."""

from dataclasses import dataclass
from hashlib import sha256
import json
import re
from sys import float_info

from trading.file_paths import checked_path, io_path


_MAX_RECORDS = 10_000
_MAX_LINE_BYTES = 2_048
_FIELDS = {
    "kind", "build_id", "manifest_sha256", "scope", "observer_sha256", "operation_id",
    "revision", "journal_sha256", "slot", "cadence_seconds", "slot_start_ms", "slot_end_ms",
    "commit_lower_ms", "commit_upper_ms", "observed_by_ms",
}


@dataclass(frozen=True)
class FrozenSlotObservation:
    revision: int
    slot: int
    bounds: tuple[int, int]
    commit: tuple[int, int, str]
    observed_by_ms: int
    record_sha256: str | None = None


@dataclass(frozen=True)
class FrozenRankObservation:
    revision: int
    journal_sha256: str
    rank_sha256: str
    cadence_artifact_sha256: str
    observed_by_ms: int
    record_sha256: str


@dataclass(frozen=True)
class FrozenBoundaryObservation:
    revision: int
    journal_sha256: str
    cadence_artifact_sha256: str
    boundary_ms: int
    observed_by_ms: int
    record_sha256: str
    marks_by_entry: dict


@dataclass(frozen=True)
class FrozenFundingObservation:
    facts_sha256: str
    evidence_sha256: str
    observed_by_ms: int
    schedule: dict


def load_frozen_slot_observations(path, *, artifact_sha256, observer_sha256, expected_build):
    """Read bounded JSON lines as a single externally pinned artifact."""
    for pin in (artifact_sha256, observer_sha256):
        if type(pin) is not str or not re.fullmatch("[a-f0-9]{64}", pin):
            raise ValueError("CROSS slot observations require explicit SHA-256 pins")
    records = {}
    digest = sha256()
    with io_path(checked_path(path, label="frozen CROSS slot observations")).open("rb") as stream:
        while raw := stream.readline(_MAX_LINE_BYTES + 1):
            if len(raw) > _MAX_LINE_BYTES or len(records) == _MAX_RECORDS:
                raise ValueError("CROSS slot observation artifact exceeds read budget")
            digest.update(raw)
            data = json.loads(raw)
            canonical = (json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n")
            if (type(data) is not dict or set(data) != _FIELDS or raw != canonical.encode("ascii")
                    or data["kind"] != "cross_frozen_slot_observation_lab_v1" or data["scope"] != "SIM:bitget"
                    or (data["build_id"], data["manifest_sha256"]) != expected_build
                    or data["observer_sha256"] != observer_sha256
                    or any(type(data[key]) is not int for key in (
                        "revision", "slot", "cadence_seconds", "slot_start_ms", "slot_end_ms",
                        "commit_lower_ms", "commit_upper_ms", "observed_by_ms"))
                    or any(type(data[key]) is not str or not re.fullmatch(pattern, data[key]) for key, pattern in (
                        ("operation_id", "[a-f0-9]{32}"), ("journal_sha256", "[a-f0-9]{64}")))):
                raise ValueError("invalid frozen CROSS slot observation identity or schema")
            start, end = data["slot_start_ms"], data["slot_end_ms"]
            lower, upper, by = data["commit_lower_ms"], data["commit_upper_ms"], data["observed_by_ms"]
            interval, slot = data["cadence_seconds"], data["slot"]
            if (not 21600 <= interval <= 1209600 or interval % 3600 or start != slot * interval * 1000
                    or end != start + interval * 1000 or not 0 <= start <= lower <= upper < end
                    or not upper <= by <= 253402300799000 or end > 253402300799000
                    or data["revision"] < 1):
                raise ValueError("invalid frozen CROSS slot observation time")
            identity = data["operation_id"]
            if identity in records:
                raise ValueError("duplicate frozen CROSS slot observation operation")
            records[identity] = FrozenSlotObservation(
                data["revision"], slot, (start, end), (lower, upper, data["journal_sha256"]), by,
                sha256(raw).hexdigest(),
            )
    if not records or digest.hexdigest() != artifact_sha256:
        raise ValueError("frozen CROSS slot observations differ from the pinned artifact")
    return records


_RANK_FIELDS = {"kind", "scope", "operation_id", "revision", "journal_sha256", "rank_sha256",
                "cadence_artifact_sha256", "observed_by_ms", "observer_sha256", "process_build"}


def load_frozen_rank_observations(path, *, artifact_sha256, observer_sha256, expected_build, expected_roles):
    """Verify pinned historical rank records without granting a native rank-process receipt."""
    for pin in (artifact_sha256, observer_sha256):
        if type(pin) is not str or re.fullmatch("[a-f0-9]{64}", pin) is None:
            raise ValueError("frozen CROSS ranking requires explicit SHA-256 pins")
    if not expected_roles:
        raise ValueError("frozen CROSS ranking requires archived role fingerprints")
    expected_process = dict(deploy_build_id=expected_build[0], deploy_manifest_sha256=expected_build[1],
                            loaded_roles=expected_roles)
    records, digest = {}, sha256()
    with io_path(checked_path(path, label="frozen CROSS rank observations")).open("rb") as stream:
        while raw := stream.readline(4097):
            if len(raw) > 4096 or len(records) == _MAX_RECORDS:
                raise ValueError("frozen CROSS rank observations exceed read budget")
            digest.update(raw)
            data = json.loads(raw)
            canonical = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
            if (type(data) is not dict or set(data) != _RANK_FIELDS or raw != canonical.encode("ascii")
                    or data["kind"] != "cross_frozen_rank_observer_lab_v1" or data["scope"] != "SIM:bitget"
                    or data["observer_sha256"] != observer_sha256 or data["process_build"] != expected_process
                    or type(data["revision"]) is not int or data["revision"] < 1
                    or type(data["observed_by_ms"]) is not int or not 0 < data["observed_by_ms"] <= 253402300799000
                    or any(type(data[key]) is not str or re.fullmatch(pattern, data[key]) is None
                           for key, pattern in (("operation_id", r"[a-f0-9]{32}"), ("journal_sha256", r"[a-f0-9]{64}"),
                                                ("rank_sha256", r"[a-f0-9]{64}"), ("cadence_artifact_sha256", r"[a-f0-9]{64}")))):
                raise ValueError("invalid frozen CROSS rank observation identity or schema")
            operation = data["operation_id"]
            if operation in records:
                raise ValueError("duplicate frozen CROSS rank observation operation")
            records[operation] = FrozenRankObservation(
                data["revision"], data["journal_sha256"], data["rank_sha256"], data["cadence_artifact_sha256"],
                data["observed_by_ms"], sha256(raw).hexdigest(),
            )
    if not records or digest.hexdigest() != artifact_sha256:
        raise ValueError("frozen CROSS rank observations differ from the pinned artifact")
    return records


_BOUNDARY_FIELDS = {"kind", "scope", "operation_id", "revision", "journal_sha256", "cadence_artifact_sha256",
                    "boundary_ms", "observed_by_ms", "observer_sha256", "process_build", "marks_by_entry",
                    "sdk_version", "sdk_fetch_ohlcv_sha256"}
_BOUNDARY_MARK_FIELDS = {"symbol", "price", "candle_open_ms", "requested_after_ms", "observed_by_ms"}


def _validate_boundary_mark(mark, boundary, observation_time):
    if (type(mark) is not dict or set(mark) != _BOUNDARY_MARK_FIELDS
            or type(mark["symbol"]) is not str or re.fullmatch(r"[A-Z0-9]{1,32}/USDT:USDT", mark["symbol"]) is None
            or type(mark["price"]) not in (int, float) or not 0 < mark["price"] <= float_info.max
            or any(type(mark[key]) is not int for key in ("candle_open_ms", "requested_after_ms", "observed_by_ms"))
            or mark["candle_open_ms"] != boundary - 3_600_000
            or not boundary <= mark["requested_after_ms"] <= mark["observed_by_ms"] <= observation_time
            or mark["observed_by_ms"] >= boundary + 3_600_000):
        raise ValueError("invalid frozen CROSS boundary candle or timing")


def load_frozen_boundary_observations(path, *, artifact_sha256, observer, expected_build, expected_roles):
    """Verify the external candle witness. Position quantities are deliberately absent."""
    if type(artifact_sha256) is not str or re.fullmatch(r"[a-f0-9]{64}", artifact_sha256) is None or not expected_roles:
        raise ValueError("frozen CROSS boundaries require artifact and archived role pins")
    expected_process = dict(deploy_build_id=expected_build[0], deploy_manifest_sha256=expected_build[1],
                            loaded_roles=expected_roles)
    records, digest, remaining = {}, sha256(), 32 * 1024 * 1024
    with io_path(checked_path(path, label="frozen CROSS boundary observations")).open("rb") as stream:
        while raw := stream.readline(65_537):
            remaining -= len(raw)
            if len(raw) > 65_536 or remaining < 0 or len(records) == _MAX_RECORDS:
                raise ValueError("frozen CROSS boundary observations exceed read budget")
            digest.update(raw)
            data = json.loads(raw)
            canonical = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
            if (type(data) is not dict or set(data) != _BOUNDARY_FIELDS or raw != canonical.encode("ascii")
                    or data["kind"] != "cross_frozen_boundary_observer_lab_v1" or data["scope"] != "SIM:bitget"
                    or data["observer_sha256"] != observer["boundary_observer_sha256"]
                    or data["process_build"] != expected_process or data["sdk_version"] != observer["sdk_version"]
                    or data["sdk_fetch_ohlcv_sha256"] != observer["sdk_fetch_ohlcv_sha256"]
                    or any(type(data[key]) is not int for key in ("revision", "boundary_ms", "observed_by_ms"))
                    or data["revision"] < 1 or data["boundary_ms"] < 3_600_000 or data["boundary_ms"] % 3_600_000
                    or not data["boundary_ms"] <= data["observed_by_ms"] <= 253402300799000
                    or any(type(data[key]) is not str or re.fullmatch(pattern, data[key]) is None
                           for key, pattern in (("operation_id", r"[a-f0-9]{32}"), ("journal_sha256", r"[a-f0-9]{64}"),
                                                ("cadence_artifact_sha256", r"[a-f0-9]{64}")))):
                raise ValueError("invalid frozen CROSS boundary observation identity or schema")
            marks = data["marks_by_entry"]
            if type(marks) is not dict or not 1 <= len(marks) <= 128:
                raise ValueError("invalid frozen CROSS boundary mark count")
            for entry, mark in marks.items():
                if not 1 <= len(entry) <= 64:
                    raise ValueError("invalid frozen CROSS boundary generation")
                _validate_boundary_mark(mark, data["boundary_ms"], data["observed_by_ms"])
            operation = data["operation_id"]
            if operation in records:
                raise ValueError("duplicate frozen CROSS boundary observation operation")
            records[operation] = FrozenBoundaryObservation(
                data["revision"], data["journal_sha256"], data["cadence_artifact_sha256"], data["boundary_ms"],
                data["observed_by_ms"], sha256(raw).hexdigest(), marks,
            )
    if not records or digest.hexdigest() != artifact_sha256:
        raise ValueError("frozen CROSS boundary observations differ from the pinned artifact")
    return records


def load_frozen_funding_observations(path, *, artifact_sha256, observer_sha256, snapshot_sha256,
                                     expected_build, expected_roles):
    """Read a snapshot-bound ledger of observed legacy funding model operands."""
    for pin in (artifact_sha256, observer_sha256, snapshot_sha256):
        if type(pin) is not str or re.fullmatch(r"[a-f0-9]{64}", pin) is None:
            raise ValueError("frozen CROSS funding requires artifact, observer and snapshot pins")
    with io_path(checked_path(path, label="frozen CROSS funding observations")).open("rb") as stream:
        raw = stream.read(16 * 1024 * 1024 + 1)
    if not raw or len(raw) > 16 * 1024 * 1024 or sha256(raw).hexdigest() != artifact_sha256:
        raise ValueError("frozen CROSS funding observations differ from the pinned artifact")
    data = json.loads(raw)
    expected_process = dict(deploy_build_id=expected_build[0], deploy_manifest_sha256=expected_build[1],
                            loaded_roles=expected_roles)
    fields = {"kind", "scope", "observer_sha256", "snapshot_sha256", "process_build", "fragments", "missing"}
    if (type(data) is not dict or set(data) != fields
            or (json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("ascii") != raw
            or data["kind"] != "cross_frozen_funding_observer_lab_v1" or data["scope"] != "SIM:bitget"
            or data["observer_sha256"] != observer_sha256 or data["snapshot_sha256"] != snapshot_sha256
            or not expected_roles or data["process_build"] != expected_process
            or any(type(data[key]) is not list for key in ("fragments", "missing"))
            or not 1 <= len(data["fragments"]) + len(data["missing"]) <= _MAX_RECORDS):
        raise ValueError("invalid frozen CROSS funding observer, snapshot or schema")

    records, seen = {}, set()
    for key, fields in (("fragments", {"trade_id", "facts_sha256", "evidence_sha256", "observed_by_ms", "schedule"}),
                        ("missing", {"trade_id", "status"})):
        for row in data[key]:
            if (type(row) is not dict or set(row) != fields or type(row["trade_id"]) is not int
                    or not 0 < row["trade_id"] < 2**63 or row["trade_id"] in seen):
                raise ValueError("invalid or duplicate frozen CROSS funding trade")
            trade_id = row["trade_id"]
            seen.add(trade_id)
            if key == "missing":
                if row["status"] not in ("unknown", "estimated_public_model"):
                    raise ValueError("invalid frozen CROSS funding gap")
                continue
            if (any(type(row[name]) is not str or re.fullmatch(r"[a-f0-9]{64}", row[name]) is None
                    for name in ("facts_sha256", "evidence_sha256"))
                    or type(row["observed_by_ms"]) is not int or not 0 < row["observed_by_ms"] <= 253402300799000
                    or type(row["schedule"]) is not dict):
                raise ValueError("invalid frozen CROSS funding fragment")
            records[trade_id] = FrozenFundingObservation(row["facts_sha256"], row["evidence_sha256"],
                                                          row["observed_by_ms"], row["schedule"])
    return records
