"""Load explicitly pinned, separate laboratory observations of a frozen CROSS build."""

from dataclasses import dataclass
from hashlib import sha256
import json
import re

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
            )
    if not records or digest.hexdigest() != artifact_sha256:
        raise ValueError("frozen CROSS slot observations differ from the pinned artifact")
    return records
