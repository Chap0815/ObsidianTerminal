"""Immutable optimizer datasets and restart-safe reproducible run state.

This module is deliberately independent from the live runtime.  It freezes the
exact, already-loaded OHLCV frames used by the optimizer, verifies every byte
before reuse and binds baseline/checkpoint evidence to the dataset, code,
configuration, split boundaries, seed and worker count.
"""

from __future__ import annotations

import hashlib
import importlib.metadata
import itertools
import json
import math
import os
import platform
import shutil
import stat
import sys
import threading
import time
import uuid
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from trading.file_paths import checked_path, io_path, is_linklike, logical_path, sqlite_file_uri


DATASET_SCHEMA_VERSION = 1
RUN_SCHEMA_VERSION = 4
MANIFEST_MAX_BYTES = 16 * 1024 * 1024
RUN_FINGERPRINT_MAX_FILES = 256
RUN_FINGERPRINT_FILE_MAX_BYTES = 32 * 1024 * 1024
RUN_FINGERPRINT_TOTAL_MAX_BYTES = 256 * 1024 * 1024
_HOUR_MS = 3_600_000
_HISTORY_COLUMNS = (
    "ts",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "rsi",
    "macd_h",
)


def add_trial_registry_arguments(parser) -> None:
    """Opt in to the existing journal registry; never select a runtime default."""
    parser.add_argument("--registry-root", type=Path,
                        help="explicit existing offline project with an experiment registry")
    parser.add_argument("--trial-id", help="unique immutable planned evaluation id")


def validate_trial_registry_options(registry_root, trial_id) -> None:
    if (registry_root is None) != (trial_id is None):
        raise ValueError("registry-root and trial-id must be supplied together")
    if trial_id is not None and (
            type(trial_id) is not str or not 1 <= len(trial_id) <= 128
            or trial_id != trial_id.strip()
            or any(not (char.isascii() and (char.isalnum() or char in "._:-"))
                   for char in trial_id)):
        raise ValueError("trial-id must be a bounded canonical evaluation identity")


def _encode_planned_trial(sources, dataset, controls, baseline, split_policy):
    from trading.experiment_registry_contract import encode_experiment_params

    fields = {"sources": sources, "dataset": dataset, "controls": controls,
              "baseline": baseline, "split_policy": split_policy}
    if any(type(value) is not dict or not value for value in fields.values()):
        raise ValueError("planned evaluation requires explicit sources, dataset, controls, baseline and split policy")
    if not 1 <= len(sources) <= RUN_FINGERPRINT_MAX_FILES:
        raise ValueError("planned evaluation source count exceeds its budget")
    for name, value in sources.items():
        digest = value.get("sha256") if type(value) is dict else value
        if (type(name) is not str or not 1 <= len(name) <= 256
                or type(digest) is not str or len(digest) != 64
                or any(char not in "0123456789abcdef" for char in digest)):
            raise ValueError("planned evaluation source identity is invalid")
    plan = {"schema_version": 1, "kind": "planned_research_evaluation", **fields,
            "registration_basis": "original_commit_before_this_evaluator_call",
            "historical_preregistration_verified": False,
            "independent_trial_count_verified": False}
    encoded = encode_experiment_params(plan)
    if len(encoded.encode("utf-8")) > 128 * 1024:
        raise ValueError("planned evaluation exceeds its byte budget")
    return encoded


def _read_planned_trial_receipts(registry_root, experiment_name, plans, *, required, prospective_before=None):
    import sqlite3
    from sqlite_safety import _preflight_write_file, harden_sqlite_connection
    from trading.capture_replay_validation import _finish_read_transaction

    project = _absolute_without_links(registry_root, label="explicit trial registry")
    path = _absolute_without_links(project / "data/trading_bot.db", label="trial registry database")
    if not io_path(path).is_file():
        raise FileNotFoundError(path)
    _preflight_write_file(io_path(path), time.monotonic() + 1.0)
    conn = harden_sqlite_connection(sqlite3.connect(
        sqlite_file_uri(path, mode="ro"), uri=True, timeout=1))
    primary = None
    try:
        conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 256 * 1024)
        conn.execute("BEGIN")
        if prospective_before is not None:
            from trading.experiment_registry import _require_dedicated_registry

            _require_dedicated_registry(conn)
        receipts = []
        for trial_id, encoded in plans:
            row = conn.execute("""SELECT experiment_name,status,
                CASE WHEN length(CAST(params_json AS BLOB))<=131072 THEN params_json END,
                CASE WHEN length(CAST(created_at AS BLOB))=19 THEN created_at END
                FROM experiment_registry WHERE trial_id=?""", (trial_id,)).fetchone()
            if row is None:
                if required:
                    raise ValueError("evaluation resume has no original registry receipt")
                receipts.append(None)
                continue
            if row[:3] != (experiment_name, "PLANNED", encoded):
                raise ValueError("existing planned evaluation does not match immutable inputs")
            if prospective_before is not None and (
                row[3] is None or row[3] >= prospective_before.strftime("%Y-%m-%d %H:%M:%S")
            ):
                raise ValueError("stored registration does not precede the prospective window")
            receipts.append({"trial_id": trial_id, "experiment_name": experiment_name,
                             "status": "PLANNED", "trading_changed": False})
        return receipts
    except BaseException as exc:
        primary = exc
        raise
    finally:
        _finish_read_transaction(conn, primary)


def _planned_trial_receipt(receipt, encoded, *, reused):
    return {**receipt, "planned_params_sha256": _sha256_bytes(_canonical_bytes(json.loads(encoded))),
            "registration_reused": reused,
            "registered_before_evaluation": True,
            "historical_preregistration_verified": False,
            "independent_trial_count_verified": False}


def register_planned_trial(
    registry_root, trial_id, *, experiment_name, sources, dataset,
    controls, baseline, split_policy, existing="veto",
):
    """Commit an immutable plan before evaluation, without a holdout/PIT grant.

    Callers freeze sources/data before this call and recheck them before
    publishing. Failed evaluations remain PLANNED. Duplicate ids use veto.
    """
    validate_trial_registry_options(registry_root, trial_id)
    if type(existing) is not str or existing not in {"veto", "resume", "required"}:
        raise ValueError("unsupported planned evaluation reuse policy")
    if registry_root is None:
        return None
    from trading.experiment_registry_contract import normalize_experiment_metadata
    from trading.experiment_registry import register_experiment_trial

    _, experiment_name, _ = normalize_experiment_metadata(trial_id, experiment_name, "PLANNED")
    encoded = _encode_planned_trial(sources, dataset, controls, baseline, split_policy)
    receipt = None
    if existing != "veto":
        receipt, = _read_planned_trial_receipts(registry_root, experiment_name,
            [(trial_id, encoded)], required=existing == "required")
    reused = receipt is not None
    if receipt is None:
        receipt = register_experiment_trial(registry_root, trial_id=trial_id,
            experiment_name=experiment_name, params=json.loads(encoded), status="PLANNED")
    return _planned_trial_receipt(receipt, encoded, reused=reused)


def register_planned_trial_family(
    registry_root, *, experiment_name, sources, dataset, plans, baseline, split_policy, resume,
    prospective_before=None,
):
    """Commit a fresh family atomically or verify the complete original family."""
    from trading.experiment_registry import register_experiment_trial_family
    from trading.experiment_registry_contract import normalize_experiment_metadata

    encoded_plans = {}
    for trial_id, controls in plans:
        validate_trial_registry_options(registry_root, trial_id)
        _, name, _ = normalize_experiment_metadata(trial_id, experiment_name, "PLANNED")
        if trial_id in encoded_plans:
            raise ValueError("experiment trial family ids are immutable and unique")
        encoded_plans[trial_id] = _encode_planned_trial(
            sources, dataset, controls, baseline, split_policy)
    if not encoded_plans:
        raise ValueError("experiment trial family must contain at least one plan")
    if resume:
        receipts = _read_planned_trial_receipts(registry_root, name, encoded_plans.items(), required=True,
                                                 prospective_before=prospective_before)
    else:
        receipts = register_experiment_trial_family(registry_root, experiment_name=name,
            plans=((trial_id, json.loads(encoded)) for trial_id, encoded in encoded_plans.items()),
            prospective_before=prospective_before)
    return [_planned_trial_receipt(receipt, encoded, reused=bool(resume))
            for receipt, encoded in zip(receipts, encoded_plans.values(), strict=True)]


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("reproducible evidence must contain finite numbers")
        return value
    if isinstance(value, dict):
        normalized = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("reproducible evidence keys must be strings")
            normalized[key] = _jsonable(item)
        return normalized
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return str(isoformat())
    item = getattr(value, "item", None)
    if callable(item):
        return _jsonable(item())
    raise ValueError(f"unsupported reproducible evidence type: {type(value).__name__}")


def _canonical_bytes(value: Any) -> bytes:
    return json.dumps(
        _jsonable(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def canonical_evidence_sha256(value: Any) -> str:
    """Hash one finite JSON-compatible evidence value canonically."""
    return _sha256_bytes(_canonical_bytes(value))


def _is_linklike(path: Path) -> bool:
    return is_linklike(path)

def _absolute_without_links(path: str | os.PathLike, *, label: str) -> Path:
    return checked_path(path, label=label)

def _sha256_file(path: Path, *, maximum_bytes: int | None = None) -> str:
    digest = hashlib.sha256()
    total = 0
    with io_path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            total += len(chunk)
            if maximum_bytes is not None and total > maximum_bytes:
                raise ValueError(f"fingerprint file exceeds {maximum_bytes} bytes")
            digest.update(chunk)
    return digest.hexdigest()


def _stat_identity(value: os.stat_result) -> tuple[int, ...]:
    return (
        int(value.st_mode),
        int(value.st_size),
        int(value.st_mtime_ns),
        int(value.st_ctime_ns),
        int(value.st_dev),
        int(value.st_ino),
    )


def _same_file_object(left: tuple[int, ...], right: tuple[int, ...]) -> bool:
    # Windows may expose a slightly different ctime through fstat() and stat()
    # for the same open file. Size, mtime and native file identity remain stable.
    return all(left[index] == right[index] for index in (0, 1, 2, 4, 5))


class FileFingerprintChanged(ValueError):
    pass


def _stable_file_fingerprint(
    path: Path,
    *,
    public_path: str,
    label: str,
    maximum_bytes: int = RUN_FINGERPRINT_FILE_MAX_BYTES,
) -> tuple[dict, dict]:
    """Hash one regular, link-free file and reject concurrent replacement/write."""
    try:
        verified_path = _absolute_without_links(path, label=label)
        with io_path(verified_path).open("rb") as identity_handle:
            before = os.fstat(identity_handle.fileno())
            if not stat.S_ISREG(before.st_mode):
                raise ValueError(f"{label} must be a regular file")
            if before.st_size > maximum_bytes:
                raise ValueError(
                    f"{label} exceeds {maximum_bytes} bytes"
                )
            digest = _sha256_file(
                verified_path, maximum_bytes=maximum_bytes
            )
            identity_handle.seek(0)
            confirmed_digest = hashlib.sha256()
            confirmed_bytes = 0
            for chunk in iter(lambda: identity_handle.read(1024 * 1024), b""):
                confirmed_bytes += len(chunk)
                if confirmed_bytes > maximum_bytes:
                    raise ValueError(
                        f"{label} exceeds {RUN_FINGERPRINT_FILE_MAX_BYTES} bytes"
                    )
                confirmed_digest.update(chunk)
            after = os.fstat(identity_handle.fileno())
        current_path = _absolute_without_links(verified_path, label=label)
        current = io_path(current_path).stat()
    except (OSError, ValueError) as exc:
        if isinstance(exc, ValueError) and "exceeds" in str(exc):
            raise
        raise FileFingerprintChanged(f"{label} changed during fingerprint") from exc
    before_identity = _stat_identity(before)
    after_identity = _stat_identity(after)
    current_identity = _stat_identity(current)
    if (
        before_identity != after_identity
        or not _same_file_object(after_identity, current_identity)
        or not stat.S_ISREG(current.st_mode)
        or confirmed_bytes != before.st_size
        or confirmed_digest.hexdigest() != digest
    ):
        raise FileFingerprintChanged(f"{label} changed during fingerprint")
    public = {
        "path": public_path,
        "bytes": int(before.st_size),
        "sha256": digest,
    }
    observation = {
        "path": verified_path,
        "identity": current_identity,
        "expected": public,
        "label": label,
    }
    return public, observation


def _environment_fingerprint() -> dict:
    packages = {}
    for name in ("numpy", "pandas"):
        try:
            packages[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            packages[name] = None
    return {
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "python_build": list(platform.python_build()),
        "byteorder": sys.byteorder,
        "system": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "packages": packages,
    }


def _read_json(path: Path) -> dict:
    try:
        path = _absolute_without_links(path, label="JSON manifest")
    except ValueError as exc:
        raise ValueError("JSON manifest must be a real file") from exc
    if not io_path(path).is_file():
        raise ValueError("JSON manifest must be a real file")
    with io_path(path).open("rb") as handle:
        raw = handle.read(MANIFEST_MAX_BYTES + 1)
    if len(raw) > MANIFEST_MAX_BYTES:
        raise ValueError(f"manifest exceeds {MANIFEST_MAX_BYTES} bytes")

    def unique_object(pairs):
        result = {}
        for key, item in pairs:
            if key in result:
                raise ValueError("reproducible JSON contains duplicate keys")
            result[key] = item
        return result

    def reject_constant(_value):
        raise ValueError("reproducible JSON contains a non-finite constant")

    try:
        value = json.loads(
            raw.decode("utf-8-sig"),
            object_pairs_hook=unique_object,
            parse_constant=reject_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid JSON manifest: {path}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"manifest must be a JSON object: {path}")
    try:
        _jsonable(value)
    except ValueError as exc:
        raise ValueError("reproducible JSON contains a non-finite number") from exc
    return value


def _fsync_directory(path: Path) -> None:
    try:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        directory_fd = os.open(str(io_path(path)), flags)
    except AttributeError:
        return
    except OSError as exc:
        if os.name == "nt":
            if isinstance(exc, PermissionError):
                return
            if (
                isinstance(exc, FileNotFoundError)
                and path == Path(path.anchor)
                and io_path(path).is_dir()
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
                    "simulation directory close failed: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _mkdir_with_parent_fsync(path: Path) -> None:
    io_path(path).mkdir(parents=True, exist_ok=True)
    parent = path.parent
    while True:
        _fsync_directory(parent)
        if parent == parent.parent:
            break
        parent = parent.parent


def _atomic_write(path: Path, raw: bytes, *, existing: str = "match", publish_link=None) -> None:
    """Publish immutable bytes; veto mode also rejects an identical race winner."""
    if type(existing) is not str or existing not in {"match", "veto"}:
        raise ValueError("unsupported immutable evidence reuse policy")
    if len(raw) > MANIFEST_MAX_BYTES:
        raise ValueError(f"manifest exceeds {MANIFEST_MAX_BYTES} bytes")
    path = _absolute_without_links(path, label="immutable evidence path")
    _mkdir_with_parent_fsync(path.parent)
    path = _absolute_without_links(path, label="immutable evidence path")
    if _is_linklike(path):
        raise ValueError("immutable evidence conflict")

    def existing_matches() -> bool:
        if _is_linklike(path) or not io_path(path).is_file():
            return False
        try:
            if io_path(path).stat().st_size != len(raw):
                return False
            with io_path(path).open("rb") as handle:
                return handle.read(len(raw) + 1) == raw
        except OSError:
            return False

    if io_path(path).exists():
        if existing == "match" and existing_matches():
            _fsync_directory(path.parent)
            return
        raise ValueError("immutable evidence conflict")
    temp: Path | None = None
    temporary_owned = False
    primary_error: BaseException | None = None
    handle = None
    try:
        for attempt in range(3):
            candidate = path.with_name(
                f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
            )
            try:
                handle = io_path(candidate).open("xb")
            except FileExistsError:
                if attempt == 2:
                    raise
                continue
            temp = candidate
            temporary_owned = True
            break
        if handle is None or temp is None:
            raise RuntimeError("simulation temporary allocation failed")
        try:
            handle.write(raw)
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
                        "simulation temporary close failed: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        try:
            (os.link if publish_link is None else publish_link)(io_path(temp), io_path(path))
        except FileExistsError as exc:
            if existing == "match" and existing_matches():
                pass
            else:
                raise ValueError("immutable evidence conflict") from exc
        try:
            io_path(temp).unlink()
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
        if temporary_owned and temp is not None:
            try:
                io_path(temp).unlink()
            except FileNotFoundError:
                pass
            except BaseException as cleanup_error:
                if primary_error is None:
                    raise
                try:
                    primary_error.add_note(
                        "simulation temporary cleanup failed: "
                        f"{type(cleanup_error).__name__}: {cleanup_error}"
                    )
                except BaseException:
                    pass


def _utc_cutoff(value: str | datetime) -> datetime:
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("cutoff_utc must be an ISO-8601 timestamp") from exc
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise ValueError("cutoff_utc must be an ISO-8601 timestamp")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("cutoff_utc must include a UTC offset")
    parsed = parsed.astimezone(timezone.utc)
    if parsed.microsecond:
        raise ValueError("cutoff_utc must use whole seconds")
    return parsed


def _validated_history_rows(raw_rows, cutoff_ms: int) -> list[list[float | int]]:
    rows = []
    previous = None
    for raw in raw_rows:
        if not isinstance(raw, (list, tuple)) or len(raw) != len(_HISTORY_COLUMNS):
            raise ValueError("OHLCV rows must match the dataset column contract")
        timestamp = raw[0]
        if isinstance(timestamp, bool):
            raise ValueError("OHLCV timestamp must be an integer")
        try:
            timestamp_number = float(timestamp)
            values = [float(item) for item in raw[1:]]
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("OHLCV evidence must be numeric") from exc
        if (
            not math.isfinite(timestamp_number)
            or not timestamp_number.is_integer()
            or timestamp_number <= 0
            or timestamp_number >= cutoff_ms
            or any(not math.isfinite(item) for item in values)
        ):
            raise ValueError("OHLCV evidence must be finite and precede cutoff_utc")
        timestamp_int = int(timestamp_number)
        if previous is not None and timestamp_int - previous != _HOUR_MS:
            raise ValueError("OHLCV timestamps must be contiguous 1h candles")
        open_, high, low, close, volume = values[:5]
        if (
            min(open_, high, low, close) <= 0.0
            or volume < 0.0
            or low > min(open_, close)
            or high < max(open_, close)
        ):
            raise ValueError("OHLCV candle geometry is invalid")
        rows.append([timestamp_int, *values])
        previous = timestamp_int
    if not rows:
        raise ValueError("history frame must not be empty")
    return rows


def _history_rows(frame, cutoff_ms: int) -> list[list[float | int]]:
    missing = [column for column in _HISTORY_COLUMNS if column not in frame.columns]
    if missing:
        raise ValueError(f"history frame is missing columns: {', '.join(missing)}")
    return _validated_history_rows(
        frame.loc[:, _HISTORY_COLUMNS].itertuples(index=False, name=None),
        cutoff_ms,
    )


def _series_filename(symbol: str) -> str:
    digest = hashlib.sha256(symbol.encode("utf-8")).hexdigest()
    return f"series/{digest}.json"


def _canonical_dataset_exchange(value) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("dataset exchange provenance is missing or invalid")
    normalized = "".join(char for char in value.strip().lower() if char.isalnum())
    if not normalized:
        raise ValueError("dataset exchange provenance is missing or invalid")
    return {
        "mexcglobal": "mexc", "gate": "gateio", "kucoinfutures": "kucoin",
    }.get(normalized, normalized)


def read_dataset_market_identity(
    manifest: dict, *, expected_exchange: str,
) -> dict:
    """Read current/legacy identity without rewriting verified dataset evidence.

    File-backed consumers must still load through verify_history_dataset first.
    Unknown survivorship is None, not a claim of an unbiased universe.
    """
    if not isinstance(manifest, dict):
        raise ValueError("dataset manifest is invalid")
    sources = []
    if "fingerprint_payload" in manifest:
        payload = manifest["fingerprint_payload"]
        if not isinstance(payload, dict):
            raise ValueError("dataset fingerprint payload is invalid")
        if "market_identity" in payload:
            identity = payload["market_identity"]
            if not isinstance(identity, dict):
                raise ValueError("dataset market identity is invalid")
            sources.append(identity)
    if "provenance" in manifest:
        legacy = manifest["provenance"]
        if not isinstance(legacy, dict):
            raise ValueError("dataset provenance is invalid")
        sources.append(legacy)

    result = {}

    def accept(field: str, value) -> None:
        if field in result and result[field] != value:
            raise ValueError(f"dataset {field} provenance conflict")
        result[field] = value

    for source in sources:
        for field in ("exchange_id", "exchange"):
            if field in source:
                accept("exchange", _canonical_dataset_exchange(source[field]))
        if "market_type" in source:
            market_type = source["market_type"]
            if not isinstance(market_type, str) or not market_type.strip():
                raise ValueError("dataset market_type provenance is invalid")
            accept("market_type", market_type.strip().lower())
        if "survivorship_bias" in source:
            bias = source["survivorship_bias"]
            if not isinstance(bias, bool):
                raise ValueError("dataset survivorship_bias provenance is invalid")
            accept("survivorship_bias", bias)

    if "exchange" not in result:
        raise ValueError("dataset exchange provenance is missing")
    expected = _canonical_dataset_exchange(expected_exchange)
    if result["exchange"] != expected:
        raise ValueError(
            f"dataset exchange mismatch: expected {expected}, found {result['exchange']}"
        )
    result.setdefault("survivorship_bias", None)
    return result


def _market_identity_provenance(provenance: dict | None) -> dict:
    if not isinstance(provenance, dict):
        return {}
    raw_exchange = provenance.get("exchange_id") or provenance.get("exchange")
    identity = {}
    if isinstance(raw_exchange, str) and raw_exchange.strip():
        identity["exchange"] = "".join(
            char for char in raw_exchange.strip().lower() if char.isalnum()
        )
    market_type = provenance.get("market_type")
    if isinstance(market_type, str) and market_type.strip():
        identity["market_type"] = market_type.strip().lower()
    return identity


def freeze_history_dataset(
    history: dict,
    workspace_root: str | os.PathLike,
    *,
    cutoff_utc: str | datetime,
    provenance: dict | None = None,
) -> Path:
    """Freeze exact optimizer frames below ``workspace_root/datasets``.

    The returned directory name is the SHA-256 fingerprint of all normalized
    series plus the cutoff and universe.  Existing content is never overwritten.
    """
    if not isinstance(history, dict) or not history:
        raise ValueError("history must be a non-empty symbol mapping")
    cutoff = _utc_cutoff(cutoff_utc)
    cutoff_ms = int(cutoff.timestamp() * 1000)
    try:
        workspace = _absolute_without_links(
            workspace_root, label="dataset workspace"
        )
    except ValueError as exc:
        raise ValueError("dataset workspace must be a real path") from exc
    datasets = workspace / "datasets"
    _mkdir_with_parent_fsync(datasets)
    datasets = _absolute_without_links(datasets, label="dataset workspace")
    staging = datasets / f".staging-{os.getpid()}-{uuid.uuid4().hex}"
    io_path(staging).mkdir()
    primary_error: BaseException | None = None
    result: Path | None = None
    try:
        series = []
        for symbol in sorted(history):
            if not isinstance(symbol, str) or not symbol.strip():
                raise ValueError("history symbols must be non-empty strings")
            rows = _history_rows(history[symbol], cutoff_ms)
            relative = _series_filename(symbol)
            raw = _canonical_bytes(rows)
            target = staging / relative
            io_path(target.parent).mkdir(parents=True, exist_ok=True)
            with io_path(target).open("xb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            series.append(
                {
                    "symbol": symbol,
                    "timeframe": "1h",
                    "path": relative,
                    "sha256": _sha256_bytes(raw),
                    "bytes": len(raw),
                    "rows": len(rows),
                    "first_ts": rows[0][0],
                    "last_ts": rows[-1][0],
                }
            )
        payload = {
            "schema_version": DATASET_SCHEMA_VERSION,
            "kind": "optimizer_ohlcv_1h",
            "cutoff_utc": cutoff.isoformat(),
            "market_identity": _market_identity_provenance(provenance),
            "universe": [item["symbol"] for item in series],
            "series": series,
        }
        fingerprint = _sha256_bytes(_canonical_bytes(payload))
        manifest = {
            "dataset_fingerprint": fingerprint,
            "fingerprint_payload": payload,
        }
        _atomic_write(staging / "dataset_manifest.json", _canonical_bytes(manifest))
        final = datasets / fingerprint
        if io_path(final).exists():
            verify_history_dataset(final)
            result = final
        else:
            _fsync_directory(staging / "series")
            _fsync_directory(staging)
            try:
                os.rename(io_path(staging), io_path(final))
            except OSError:
                # Another local worker may have published the identical immutable
                # dataset between the existence check and the atomic rename.
                if io_path(final).is_dir():
                    verify_history_dataset(final)
                    result = final
                else:
                    raise
            else:
                result = final
        if result is None:
            raise RuntimeError("history dataset publish did not select a result")
        _fsync_directory(datasets)
        for path in io_path(result).rglob("*"):
            if io_path(path).is_file():
                try:
                    io_path(path).chmod(stat.S_IREAD)
                except OSError:
                    pass
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        staging_removed = False
        try:
            staging = _absolute_without_links(staging, label="owned dataset staging cleanup")
            staging.relative_to(datasets)
            shutil.rmtree(io_path(staging))
        except FileNotFoundError:
            pass
        except BaseException as cleanup_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "history dataset staging cleanup failed: "
                    f"{type(cleanup_error).__name__}: {cleanup_error}"
                )
            except BaseException:
                pass
        else:
            staging_removed = True
        if staging_removed:
            try:
                _fsync_directory(datasets)
            except BaseException as cleanup_sync_error:
                if primary_error is None:
                    raise
                try:
                    primary_error.add_note(
                        "history dataset staging parent sync failed: "
                        f"{type(cleanup_sync_error).__name__}: {cleanup_sync_error}"
                    )
                except BaseException:
                    pass
    return result


def verify_history_dataset(dataset_root: str | os.PathLike) -> dict:
    return _verify_history_dataset(dataset_root)


def _verify_history_dataset(dataset_root: str | os.PathLike, *, accept_series=None) -> dict:
    try:
        root = _absolute_without_links(dataset_root, label="dataset root")
    except ValueError as exc:
        raise ValueError("dataset root must be a real directory") from exc
    if not io_path(root).is_dir():
        raise ValueError("dataset root must be a real directory")
    manifest = _read_json(root / "dataset_manifest.json")
    payload = manifest.get("fingerprint_payload")
    fingerprint = manifest.get("dataset_fingerprint")
    if not isinstance(payload, dict) or payload.get("schema_version") != DATASET_SCHEMA_VERSION:
        raise ValueError("unsupported dataset manifest schema")
    expected_fingerprint = _sha256_bytes(_canonical_bytes(payload))
    if fingerprint != expected_fingerprint or root.name != fingerprint:
        raise ValueError("dataset fingerprint does not match manifest or directory")
    series = payload.get("series")
    if not isinstance(series, list) or not series:
        raise ValueError("dataset series manifest must not be empty")
    cutoff = _utc_cutoff(payload.get("cutoff_utc"))
    cutoff_ms = int(cutoff.timestamp() * 1000)
    expected = {"dataset_manifest.json"}
    for item in series:
        if not isinstance(item, dict):
            raise ValueError("dataset series entry must be an object")
        relative = item.get("path")
        if not isinstance(relative, str):
            raise ValueError("dataset series path is invalid")
        relative_path = Path(relative)
        if relative_path.is_absolute() or ".." in relative_path.parts:
            raise ValueError("dataset series path escapes root")
        try:
            path = _absolute_without_links(
                root / relative_path, label="dataset series"
            )
        except ValueError as exc:
            raise ValueError(
                f"dataset series is missing or linked: {relative}"
            ) from exc
        try:
            path.relative_to(root)
        except ValueError as exc:
            raise ValueError("dataset series path escapes root") from exc
        if not io_path(path).is_file():
            raise ValueError(f"dataset series is missing or linked: {relative}")
        rows = _read_series(path, item)
        normalized = _validated_history_rows(rows, cutoff_ms)
        if (
            item.get("timeframe") != "1h"
            or item.get("rows") != len(normalized)
            or item.get("first_ts") != normalized[0][0]
            or item.get("last_ts") != normalized[-1][0]
        ):
            raise ValueError(f"dataset series metadata mismatch: {relative}")
        expected.add(relative.replace("\\", "/"))
        if accept_series is not None:
            accept_series(item, rows)
    discovered = [logical_path(path, label="dataset entry")
                  for path in io_path(root).rglob("*")]
    if any(_is_linklike(path) for path in discovered):
        raise ValueError("dataset contains linked paths")
    actual = {
        path.relative_to(root).as_posix()
        for path in discovered
        if io_path(path).is_file()
    }
    if actual != expected:
        raise ValueError("dataset contains missing or unmanifested files")
    return manifest


def load_history_dataset(dataset_root: str | os.PathLike) -> tuple[dict, dict]:
    history = {}

    def accept_series(item, rows):
        try:
            import pandas as pd
        except ImportError as exc:
            raise RuntimeError("pandas is required to load optimizer datasets") from exc
        frame = pd.DataFrame(rows, columns=_HISTORY_COLUMNS)
        # Epoch milliseconds are UTC by contract; keep the timezone explicit so
        # every persisted train/validation/holdout boundary is unambiguous.
        frame["dt"] = pd.to_datetime(frame["ts"], unit="ms", utc=True)
        history[item["symbol"]] = frame
    manifest = _verify_history_dataset(dataset_root, accept_series=accept_series)
    return history, manifest


def _read_series(path: Path, manifest_item: dict) -> list:
    size = manifest_item.get("bytes")
    mismatch = f"dataset series fingerprint mismatch: {manifest_item['path']}"
    if type(size) is not int or size <= 0:
        raise ValueError(mismatch)
    with io_path(path).open("rb") as handle:
        opened = os.fstat(handle.fileno())
        if not stat.S_ISREG(opened.st_mode) or opened.st_size != size:
            raise ValueError(mismatch)
        raw = handle.read(size + 1)
    if len(raw) != size or _sha256_bytes(raw) != manifest_item.get("sha256"):
        raise ValueError(mismatch)
    try:
        rows = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid dataset series: {path.name}") from exc
    if not isinstance(rows, list) or not rows:
        raise ValueError(f"empty dataset series: {path.name}")
    return rows


def split_boundaries(
    train_validation_times: Iterable,
    validation_folds: Iterable[Iterable],
    holdout_times: Iterable,
) -> dict:
    tune = list(train_validation_times)
    holdout = list(holdout_times)

    def bounds(values: list) -> dict | None:
        if not values:
            return None
        return {
            "start": _jsonable(values[0]),
            "end": _jsonable(values[-1]),
            "timestamps": len(values),
        }

    return {
        "train_validation": bounds(tune),
        "validation_folds": [bounds(list(fold)) for fold in validation_folds],
        "final_holdout": bounds(holdout),
    }


class ReproducibleRun:
    """Run manifest plus atomically persisted baseline and grid checkpoints."""

    def __init__(
        self,
        workspace_root: str | os.PathLike,
        dataset_root: str | os.PathLike,
        *,
        run_config: dict,
        splits: dict,
        seed: int,
        workers: int,
        code_files: Iterable[str | os.PathLike],
        dependency_lock_file: str | os.PathLike | None = None,
        resume: bool = False,
        dataset_verifier=None,
        reserve_optimizer_split: bool = False,
    ) -> None:
        if isinstance(seed, bool) or not isinstance(seed, int):
            raise ValueError("seed must be an integer")
        if isinstance(workers, bool) or not isinstance(workers, int) or not 1 <= workers <= 256:
            raise ValueError("workers must be an integer between 1 and 256")
        verifier = dataset_verifier or verify_history_dataset
        if not callable(verifier):
            raise ValueError("dataset_verifier must be callable")
        try:
            verified_dataset_root = _absolute_without_links(
                dataset_root, label="dataset root"
            )
        except ValueError as exc:
            raise ValueError("dataset root must be a real directory") from exc
        if not io_path(verified_dataset_root).is_dir():
            raise ValueError("dataset root must be a real directory")
        dataset = verifier(verified_dataset_root)
        if (
            not isinstance(dataset, dict)
            or not isinstance(dataset.get("dataset_fingerprint"), str)
            or not dataset["dataset_fingerprint"]
        ):
            raise ValueError("dataset verifier returned an invalid manifest")
        if isinstance(code_files, (str, bytes, os.PathLike)):
            raise ValueError("code fingerprint files must be an iterable of paths")
        try:
            raw_code_files = list(itertools.islice(
                iter(code_files), RUN_FINGERPRINT_MAX_FILES + 1
            ))
        except TypeError as exc:
            raise ValueError(
                "code fingerprint files must be an iterable of paths"
            ) from exc
        if len(raw_code_files) > RUN_FINGERPRINT_MAX_FILES:
            raise ValueError("run fingerprint file limit exceeded")
        resolved_code_files = []
        for raw_path in raw_code_files:
            try:
                path = _absolute_without_links(
                    raw_path, label="code fingerprint file"
                )
            except ValueError as exc:
                raise ValueError(
                    f"code fingerprint file is missing: {raw_path}"
                ) from exc
            if not io_path(path).is_file():
                raise ValueError(f"code fingerprint file is missing: {path}")
            resolved_code_files.append(path)
        if not resolved_code_files:
            raise ValueError("code fingerprint files must not be empty")
        if len(set(resolved_code_files)) != len(resolved_code_files):
            raise ValueError("code fingerprint files must be unique")
        resolved_dependency_lock = None
        if dependency_lock_file is not None:
            try:
                resolved_dependency_lock = _absolute_without_links(
                    dependency_lock_file, label="dependency lock file"
                )
            except ValueError as exc:
                raise ValueError("dependency lock file is missing") from exc
            if not io_path(resolved_dependency_lock).is_file():
                raise ValueError(
                    f"dependency lock file is missing: {resolved_dependency_lock}"
                )
            if resolved_dependency_lock in resolved_code_files:
                raise ValueError("dependency lock file must be separate from code files")
            if len(resolved_code_files) + 1 > RUN_FINGERPRINT_MAX_FILES:
                raise ValueError("run fingerprint file limit exceeded")
        try:
            code_root = Path(os.path.commonpath(
                [str(path.parent) for path in resolved_code_files]
            ))
        except ValueError as exc:
            raise ValueError(
                "code fingerprint files must share a stable root"
            ) from exc
        code = []
        source_observations = []
        total_fingerprint_bytes = 0
        for path in resolved_code_files:
            relative = path.relative_to(code_root).as_posix()
            public, observation = _stable_file_fingerprint(
                path,
                public_path=relative,
                label="code fingerprint file",
            )
            code.append(public)
            observation["kind"] = "code"
            source_observations.append(observation)
            total_fingerprint_bytes += int(public["bytes"])
            if total_fingerprint_bytes > RUN_FINGERPRINT_TOTAL_MAX_BYTES:
                raise ValueError(
                    "run fingerprint files exceed "
                    f"{RUN_FINGERPRINT_TOTAL_MAX_BYTES} bytes"
                )
        if len({item["path"] for item in code}) != len(code):
            raise ValueError("code fingerprint identities must be unique")
        code.sort(key=lambda item: (item["path"], item["sha256"]))
        dependency_lock = None
        if resolved_dependency_lock is not None:
            dependency_lock, observation = _stable_file_fingerprint(
                resolved_dependency_lock,
                public_path=resolved_dependency_lock.name,
                label="dependency lock file",
            )
            observation["kind"] = "dependency lock"
            source_observations.append(observation)
            total_fingerprint_bytes += int(dependency_lock["bytes"])
            if total_fingerprint_bytes > RUN_FINGERPRINT_TOTAL_MAX_BYTES:
                raise ValueError(
                    "run fingerprint files exceed "
                    f"{RUN_FINGERPRINT_TOTAL_MAX_BYTES} bytes"
                )
        spec = {
            "schema_version": RUN_SCHEMA_VERSION,
            "dataset_fingerprint": dataset["dataset_fingerprint"],
            "code": code,
            "dependency_lock": dependency_lock,
            "environment": _environment_fingerprint(),
            "config": _jsonable(run_config),
            "splits": _jsonable(splits),
            "seeds": {"optimizer": seed},
            "workers": workers,
        }
        run_id = _sha256_bytes(_canonical_bytes(spec))
        try:
            workspace = _absolute_without_links(
                workspace_root, label="reproducible workspace"
            )
        except ValueError as exc:
            raise ValueError(
                "reproducible workspace must be a real path"
            ) from exc
        runs_root = workspace / "runs"
        self.root = runs_root / run_id
        self.run_id = run_id
        self.spec = spec
        self._lock = threading.Lock()
        self._source_lock = threading.Lock()
        self._source_observations = source_observations
        self._revalidate_sources()
        manifest_path = self.root / "run_manifest.json"
        manifest = {
            "run_id": run_id,
            "run_spec": spec,
        }
        existing_run = io_path(self.root).exists()
        if existing_run:
            existing = _read_json(manifest_path)
            if (
                existing.get("run_id") != run_id
                or _canonical_bytes(existing.get("run_spec"))
                != _canonical_bytes(spec)
            ):
                raise ValueError("existing run manifest conflicts with requested run")
            if not resume:
                raise FileExistsError("run already exists; pass resume=True to continue")
            _fsync_directory(runs_root)
        elif resume:
            raise FileNotFoundError("resume requested but reproducible run does not exist")
        if reserve_optimizer_split:
            self._reserve_optimizer_split()
        if not existing_run:
            _mkdir_with_parent_fsync(runs_root)
            staging = runs_root / f".staging-{os.getpid()}-{uuid.uuid4().hex}"
            try:
                io_path(staging).mkdir()
                _atomic_write(
                    staging / "run_manifest.json", _canonical_bytes(manifest)
                )
                (io_path(staging / "checkpoints")).mkdir()
                _fsync_directory(staging / "checkpoints")
                _fsync_directory(staging)
                try:
                    os.rename(io_path(staging), io_path(self.root))
                except OSError as exc:
                    if io_path(self.root).is_dir():
                        existing = _read_json(manifest_path)
                        if (
                            existing.get("run_id") != run_id
                            or _canonical_bytes(existing.get("run_spec"))
                            != _canonical_bytes(spec)
                        ):
                            raise ValueError(
                                "existing run manifest conflicts with requested run"
                            ) from exc
                        raise FileExistsError(
                            "run already exists; pass resume=True to continue"
                        ) from exc
                    raise
                _fsync_directory(runs_root)
            finally:
                if io_path(staging).exists():
                    staging = _absolute_without_links(staging, label="owned run staging cleanup")
                    staging.relative_to(runs_root)
                    shutil.rmtree(io_path(staging), ignore_errors=True)
        (io_path(self.root / "checkpoints")).mkdir(exist_ok=True)

    @staticmethod
    def _params_hash(params: dict) -> str:
        return canonical_evidence_sha256(params)

    def _revalidate_sources(self) -> None:
        with self._source_lock:
            for observation in self._source_observations:
                kind = observation["kind"]
                path = observation["path"]
                try:
                    verified_path = _absolute_without_links(
                        path, label=observation["label"]
                    )
                    current = io_path(verified_path).stat()
                    if (
                        stat.S_ISREG(current.st_mode)
                        and _stat_identity(current) == observation["identity"]
                    ):
                        continue
                    public, refreshed = _stable_file_fingerprint(
                        verified_path,
                        public_path=observation["expected"]["path"],
                        label=observation["label"],
                    )
                except (OSError, ValueError) as exc:
                    raise ValueError(f"{kind} fingerprint changed") from exc
                if public != observation["expected"]:
                    raise ValueError(f"{kind} fingerprint changed")
                observation["identity"] = refreshed["identity"]

    @staticmethod
    def _seal_evidence(value: dict) -> dict:
        sealed = dict(value)
        sealed["evidence_sha256"] = _sha256_bytes(_canonical_bytes(value))
        return sealed

    @staticmethod
    def _verify_evidence(value: dict, *, label: str) -> dict:
        expected = value.get("evidence_sha256")
        body = {key: item for key, item in value.items() if key != "evidence_sha256"}
        actual = _sha256_bytes(_canonical_bytes(body))
        if not isinstance(expected, str) or expected != actual:
            raise ValueError(f"{label} evidence integrity check failed")
        return body

    def baseline(self, expected_params: dict | None = None) -> dict | None:
        self._revalidate_sources()
        path = self.root / "baseline.json"
        if not io_path(path).exists():
            return None
        value = self._verify_evidence(_read_json(path), label="baseline")
        if value.get("run_id") != self.run_id:
            raise ValueError("baseline is bound to a different run")
        stored_params = value.get("params")
        result = value.get("result")
        if (
            not isinstance(stored_params, dict)
            or not isinstance(result, dict)
            or value.get("params_hash") != self._params_hash(stored_params)
        ):
            raise ValueError("baseline evidence contract is invalid")
        if expected_params is not None:
            if not isinstance(expected_params, dict):
                raise ValueError("expected baseline params must be an object")
            if value["params_hash"] != self._params_hash(expected_params):
                raise ValueError("baseline conflicts with expected parameters")
        return self._seal_evidence(value)

    def record_baseline(self, params: dict, result: dict) -> dict:
        if not isinstance(params, dict) or not isinstance(result, dict):
            raise ValueError("baseline params and result must be objects")
        value = self._seal_evidence({
            "run_id": self.run_id,
            "params_hash": self._params_hash(params),
            "params": _jsonable(params),
            "result": _jsonable(result),
        })
        path = self.root / "baseline.json"
        with self._lock:
            self._revalidate_sources()
            if io_path(path).exists():
                existing = _read_json(path)
                if _canonical_bytes(existing) != _canonical_bytes(value):
                    raise ValueError("baseline evidence conflicts with existing run")
                return existing
            _atomic_write(path, _canonical_bytes(value))
        return value

    def record_evaluation_plan(self, stage: str, controls: dict) -> None:
        """Seal an adaptive evaluation before the first call in that stage."""
        if stage not in {"deep_validation", "sensitivity"} or not isinstance(controls, dict):
            raise ValueError("unsupported optimizer evaluation plan")
        self._revalidate_sources()
        directory = self.root / "evaluation_plans"
        plan_path = directory / (stage + ".json")
        if not io_path(plan_path).exists():
            downstream = [self.root / "optimizer_promotion_artifact.json"]
            if stage == "deep_validation":
                downstream.append(directory / "sensitivity.json")
                holdout = self._final_holdout_directory(self.spec["config"]["strategy"])
                for name in ("plan.json", "result.json"):
                    path = holdout / name
                    if io_path(path).exists() and _read_json(path).get("run_id") == self.run_id:
                        downstream.append(path)
            if any(io_path(path).exists() for path in downstream):
                raise ValueError("completed optimizer evidence lacks its original evaluation plan")
        body = self._seal_evidence({
            "kind": "optimizer_evaluation_plan_v1",
            "status": "PLANNED",
            "run_id": self.run_id,
            "stage": stage,
            "controls": controls,
        })
        _atomic_write(plan_path, _canonical_bytes(body))

    def _final_holdout_directory(self, strategy: str) -> Path:
        scope = canonical_evidence_sha256({
            "strategy": strategy, "dataset_fingerprint": self.spec["dataset_fingerprint"],
        })
        return self.root.parent.parent / "final_holdouts" / scope

    def _reserve_optimizer_split(self) -> None:
        """Bind the tuning and final holdout split before any optimizer evaluates it."""
        strategy = self.spec["config"].get("strategy")
        if not isinstance(strategy, str) or not strategy:
            raise ValueError("optimizer split requires a strategy")
        split_keys = ("train_validation", "final_holdout")
        split = {key: self.spec["splits"][key] for key in split_keys}
        directory = self._final_holdout_directory(strategy)
        policy_path = directory / "split_policy.json"
        if not io_path(policy_path).exists():
            # Pre-policy runs may already have evaluated any times their
            # manifests assigned to tuning, even without a saved result.
            runs_root = _absolute_without_links(self.root.parent, label="optimizer run history")
            compatible_runs = set()
            if io_path(runs_root).exists():
                for child in io_path(runs_root).iterdir():
                    name = child.name.lower()
                    if len(name) != 64 or any(c not in "0123456789abcdef" for c in name):
                        continue
                    prior = _read_json(runs_root / child.name / "run_manifest.json")
                    spec = prior.get("run_spec")
                    if (not isinstance(spec, dict) or prior.get("run_id") != name
                            or _sha256_bytes(_canonical_bytes(spec)) != name):
                        raise ValueError("optimizer run history contains an invalid manifest")
                    if (spec["dataset_fingerprint"] != self.spec["dataset_fingerprint"]
                            or spec["config"].get("strategy") != strategy):
                        continue
                    prior_split = spec.get("splits", {})
                    if (not isinstance(prior_split, dict) or any(key not in prior_split for key in split_keys)
                            or any(prior_split[key] != split[key] for key in split_keys)):
                        raise ValueError("optimizer split conflicts with workspace history")
                    compatible_runs.add(name)
            plan_path = directory / "plan.json"
            result_path = directory / "result.json"
            if io_path(plan_path).exists():
                plan = self._verify_evidence(_read_json(plan_path), label="final holdout plan")
                if split["final_holdout"] is None or plan.get("run_id") not in compatible_runs:
                    raise ValueError("final holdout plan lacks a compatible optimizer run")
            elif io_path(result_path).exists():
                raise ValueError("final holdout result exists without its original plan")

        policy = self._seal_evidence({
            "kind": "optimizer_dataset_split_policy_v1",
            "strategy": strategy,
            "dataset_fingerprint": self.spec["dataset_fingerprint"],
            "splits": split,
        })
        try:
            _atomic_write(policy_path, _canonical_bytes(policy))
        except ValueError as exc:
            raise ValueError("optimizer split conflicts with workspace history") from exc

    def evaluate_final_holdout(self, strategy: str, params: dict, evaluator) -> dict:
        """Consume the dataset's final holdout once per strategy in this workspace."""
        if (
            not isinstance(strategy, str) or not strategy
            or self.spec["config"].get("strategy") != strategy
            or not isinstance(params, dict)
        ):
            raise ValueError("final holdout requires the strategy of the run and a candidate")
        params = _jsonable(params)
        self._revalidate_sources()
        directory = self._final_holdout_directory(strategy)
        subject = {
            "run_id": self.run_id,
            "params_hash": self._params_hash(params),
        }
        plan_path = directory / "plan.json"
        result_path = directory / "result.json"
        if io_path(plan_path).exists():
            plan = self._verify_evidence(_read_json(plan_path), label="final holdout plan")
            if plan != subject:
                raise ValueError("final holdout was reserved for a different run or candidate")
            if not io_path(result_path).exists():
                raise RuntimeError("final holdout evaluation was started without a durable result")
            outcome = self._verify_evidence(_read_json(result_path), label="final holdout result")
            result = outcome.pop("result", None)
            if outcome != subject or not isinstance(result, dict):
                raise ValueError("final holdout result differs from its plan")
            _fsync_directory(directory)
            return result

        if io_path(result_path).exists():
            raise ValueError("final holdout result exists without its original plan")
        _atomic_write(plan_path, _canonical_bytes(self._seal_evidence(subject)), existing="veto")
        result = evaluator(params)
        if not isinstance(result, dict):
            raise ValueError("final holdout evaluator must return an object")
        self._revalidate_sources()
        outcome = self._seal_evidence({**subject, "result": _jsonable(result)})
        _atomic_write(result_path, _canonical_bytes(outcome), existing="veto")
        return outcome["result"]

    def checkpoint(self, index: int, params: dict) -> dict | None:
        if not isinstance(params, dict):
            raise ValueError("checkpoint params must be an object")
        self._revalidate_sources()
        path = self._checkpoint_path(index)
        if not io_path(path).exists():
            return None
        value = self._verify_evidence(
            _read_json(path), label=f"checkpoint {index}"
        )
        if (
            value.get("run_id") != self.run_id
            or value.get("candidate_index") != index
            or value.get("params_hash") != self._params_hash(params)
        ):
            raise ValueError(f"checkpoint {index} conflicts with deterministic grid")
        record = value.get("record")
        if not isinstance(record, dict):
            raise ValueError(f"checkpoint {index} record contract is invalid")
        return record

    def record_checkpoint(self, index: int, params: dict, record: dict) -> None:
        if not isinstance(params, dict) or not isinstance(record, dict):
            raise ValueError("checkpoint params and record must be objects")
        if self.baseline() is None:
            raise RuntimeError("production baseline must complete before optimization")
        value = self._seal_evidence({
            "run_id": self.run_id,
            "candidate_index": index,
            "params_hash": self._params_hash(params),
            "record": _jsonable(record),
        })
        raw = _canonical_bytes(value)
        path = self._checkpoint_path(index)
        with self._lock:
            self._revalidate_sources()
            if io_path(path).exists():
                existing = _read_json(path)
                if _canonical_bytes(existing) != raw:
                    raise ValueError(
                        f"checkpoint {index} conflicts with existing evidence"
                    )
            _atomic_write(path, raw)

    def _checkpoint_path(self, index: int) -> Path:
        if isinstance(index, bool) or not isinstance(index, int) or index < 0:
            raise ValueError("candidate index must be a non-negative integer")
        return self.root / "checkpoints" / f"{index:08d}.json"
