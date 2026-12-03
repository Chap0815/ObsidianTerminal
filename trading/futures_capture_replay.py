"""Reproducible 150-second FUTURES replay from MEXC overview captures.

Overview observations define the historical point-in-time universe, prices,
spreads and funding.  Native 15m/1h/4h candles define indicators only after a
candle has closed.  The resulting index plugs into ``tools.backtester`` so the
existing position lifecycle and accounting remain authoritative.
"""

from __future__ import annotations

import bisect
import hashlib
import json
import math
import os
import shutil
import sqlite3
import tempfile
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

import pandas as pd

from sqlite_safety import harden_sqlite_connection
from sqlite_snapshot import copy_sqlite_snapshot
from trading.file_paths import checked_path, io_path, is_linklike, logical_path, sqlite_file_uri
from bot_utils.indicators import atr, ema, macd_signal, rsi
from core.constants import (
    MAX_24H_PUMP_PCT,
    MIN_VOLUME_USDT_FUTURES_LIVE,
    NONCRYPTO_BASES,
    STOCK_TOKEN_BASES,
)
from trading.historical_futures_evidence import (
    FundingPeriod,
    HistoricalFundingTimeline,
    OverviewSnapshot,
    load_overview_snapshots,
    validate_funding_collection_cycle,
)


REPLAY_DATASET_SCHEMA = 5
REPLAY_GAP_POLICY = "segment_warmup_censor_v1"
MODELED_NATIVE_SOURCE = "native_mexc_snapshot_replay_diagnostic_v1"
_REPLAY_KIND = "mexc_futures_capture_replay"
REPLAY_SCAN_SECONDS = 150
REPLAY_MAX_SNAPSHOT_AGE_SECONDS = 120
REPLAY_MANIFEST_MAX_BYTES = 16 * 1024 * 1024
REPLAY_JSON_ARTIFACT_MAX_BYTES = 256 * 1024 * 1024
REPLAY_OVERVIEW_ARTIFACT_MAX_BYTES = 16 * 1024 * 1024 * 1024
_TIMEFRAME_MS = {"15m": 900_000, "1h": 3_600_000, "4h": 14_400_000}


@dataclass(frozen=True)
class ReplayDataset:
    root: Path
    manifest: dict
    snapshots: tuple[OverviewSnapshot, ...]
    ohlcv: dict[tuple[str, str], tuple[tuple[float, ...], ...]]
    funding: HistoricalFundingTimeline


def _canonical_bytes(value) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _is_linklike(path: Path) -> bool:
    return is_linklike(path)


def _absolute_without_links(path: str | Path, *, label: str) -> Path:
    return checked_path(path, label=label)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with io_path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_write(path: Path, raw: bytes) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    primary_error: BaseException | None = None
    temporary_owned = False
    handle = None
    try:
        handle = io_path(temporary).open("xb")
        temporary_owned = True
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
                        "replay atomic-write close failed: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        os.replace(io_path(temporary), io_path(path))
    except BaseException as exc:
        if primary_error is None:
            primary_error = exc
        raise
    finally:
        if temporary_owned:
            try:
                io_path(temporary).unlink()
            except FileNotFoundError:
                pass
            except BaseException as cleanup_error:
                if primary_error is None:
                    raise
                try:
                    primary_error.add_note(
                        "replay atomic-write cleanup failed: "
                        f"{type(cleanup_error).__name__}: {cleanup_error}"
                    )
                except BaseException:
                    pass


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
                    "replay directory close failed: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _fsync_file(path: Path) -> None:
    flags = os.O_RDWR if os.name == "nt" else os.O_RDONLY
    file_fd = os.open(str(io_path(path)), flags)
    primary_error: BaseException | None = None
    try:
        os.fsync(file_fd)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            os.close(file_fd)
        except BaseException as close_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "replay file close failed: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _fsync_replay_tree(root: Path, *, sync_files: bool) -> None:
    if sync_files:
        for path in sorted((logical_path(item, label="replay tree entry") for item in io_path(root).rglob("*")),
                           key=lambda item: item.as_posix()):
            if not io_path(path).is_file():
                continue
            _fsync_file(path)
    for name in ("overview", "series", "funding"):
        _fsync_directory(root / name)
    _fsync_directory(root)


def _mark_replay_files_readonly(root: Path) -> None:
    for path in (logical_path(item, label="replay tree entry") for item in io_path(root).rglob("*")):
        if not io_path(path).is_file():
            continue
        try:
            io_path(path).chmod(0o400)
        except OSError:
            pass


def _mkdir_with_parent_fsync(path: Path) -> None:
    io_path(path).mkdir(parents=True, exist_ok=True)
    parent = path.parent
    while True:
        _fsync_directory(parent)
        if parent == parent.parent:
            break
        parent = parent.parent


def _normalized_bars(raw_rows, timeframe: str, *, gap_policy=None) -> list[list[float | int]]:
    interval = _TIMEFRAME_MS.get(timeframe)
    if interval is None:
        raise ValueError(f"unsupported replay timeframe: {timeframe}")
    rows = []
    previous = None
    for raw in raw_rows:
        if not isinstance(raw, (list, tuple)) or len(raw) < 6:
            raise ValueError("OHLCV row must contain timestamp/OHLCV")
        if isinstance(raw[0], bool):
            raise ValueError("OHLCV timestamp must be an integer")
        try:
            timestamp_number = float(raw[0])
            values = [float(value) for value in raw[1:6]]
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("OHLCV evidence must be numeric") from exc
        if (
            not math.isfinite(timestamp_number)
            or not timestamp_number.is_integer()
            or timestamp_number <= 0.0
            or any(not math.isfinite(value) for value in values)
        ):
            raise ValueError("OHLCV evidence must be finite")
        timestamp = int(timestamp_number)
        if gap_policy is not None and timestamp % interval:
            raise ValueError("OHLCV timestamp must lie on its timeframe grid")
        if previous is not None and (
            timestamp <= previous or (gap_policy is None and timestamp - previous != interval)
        ):
            raise ValueError(f"{timeframe} OHLCV must be contiguous and ordered")
        opening, high, low, close, volume = values
        if (
            min(opening, high, low, close) <= 0.0
            or volume < 0.0
            or low > min(opening, close)
            or high < max(opening, close)
        ):
            raise ValueError("OHLCV candle geometry is invalid")
        rows.append([timestamp, opening, high, low, close, volume])
        previous = timestamp
    if len(rows) < 60:
        raise ValueError(f"{timeframe} OHLCV requires at least 60 bars")
    return rows


def _normalized_funding(raw_rows, *, gap_policy=None) -> list[list[float | int]]:
    by_timestamp = {}
    for raw in raw_rows:
        if not isinstance(raw, (list, tuple)) or len(raw) not in (2, 3, 4):
            raise ValueError("funding row must contain timestamp and rate")
        if isinstance(raw[0], bool) or isinstance(raw[1], bool):
            raise ValueError("funding timestamp/rate must be numeric")
        try:
            timestamp_number = float(raw[0])
            rate = float(raw[1])
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("funding evidence must be numeric") from exc
        if (
            not math.isfinite(timestamp_number)
            or not timestamp_number.is_integer()
            or timestamp_number <= 0.0
            or not math.isfinite(rate)
        ):
            raise ValueError("funding evidence must be finite")
        values = [rate]
        if len(raw) >= 3 and raw[2] is not None:
            if isinstance(raw[2], bool):
                raise ValueError("funding settlement mark must be numeric")
            try:
                mark = float(raw[2])
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("funding settlement mark must be numeric") from exc
            if not math.isfinite(mark) or mark <= 0.0:
                raise ValueError("funding settlement mark must be finite and positive")
            values.append(mark)
        if len(raw) == 4:
            if len(values) != 2:
                raise ValueError("verified funding settlement requires a positive mark")
            values.append(validate_funding_collection_cycle(raw[3]))
        timestamp = int(timestamp_number)
        if timestamp in by_timestamp and (gap_policy is not None or by_timestamp[timestamp] != values):
            raise ValueError("conflicting funding settlement evidence")
        by_timestamp[timestamp] = values
    rows = [[timestamp, *by_timestamp[timestamp]] for timestamp in sorted(by_timestamp)]
    if len(rows) < 2:
        raise ValueError("funding history requires at least two settlements")
    if any(len(row) == 4 for row in rows):
        if not all(len(row) == 4 for row in rows):
            raise ValueError("funding settlement cycle evidence must cover every row")
        if gap_policy is None and any(
            left[3] != right[3]
            or right[0] - left[0] != right[3] * 3_600_000
            for left, right in zip(rows, rows[1:])
        ):
            raise ValueError("funding settlement history or cycle transition is incomplete")
    return rows


def _is_sha256(value) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _require_modeled_funding_rows(rows, economic_cutoff_ms: int) -> None:
    if any(len(row) != 4 or row[0] + 60_000 > economic_cutoff_ms for row in rows):
        raise ValueError("modeled funding requires marks and cycles with a closed fair-price minute")


def _modeled_native_windows(source: dict, symbols) -> dict[str, tuple[int, int]] | None:
    if source.get("kind") != MODELED_NATIVE_SOURCE:
        return None
    cutoff = source.get("evidence_as_of_ms")
    ohlcv = source.get("ohlcv")
    funding = source.get("funding")
    if (
        type(cutoff) is not int or not 0 < cutoff <= 253402300799999
        or not isinstance(ohlcv, dict)
        or not _is_sha256(ohlcv.get("manifest_sha256"))
        or any(type(ohlcv.get(key)) is not int for key in ("start_ms", "end_ms", "as_of_ms"))
        or not 0 < ohlcv["start_ms"] < ohlcv["end_ms"] <= ohlcv["as_of_ms"] <= cutoff
        or not isinstance(funding, list)
        or any(source.get(flag) is not False for flag in (
            "historical_publication_times_verified", "storage_availability_verified",
            "account_payment_verified", "training_eligible", "promotion_eligible",
        ))
    ):
        raise ValueError("invalid modeled native replay provenance")
    windows = {}
    for item in funding:
        if not isinstance(item, dict):
            raise ValueError("invalid modeled native funding provenance")
        symbol = item.get("symbol")
        start, end, economic_cutoff, receipt = (
            item.get(key) for key in ("start_ms", "end_ms", "cutoff_ms", "receipt_upper_ms")
        )
        if (
            not isinstance(symbol, str) or symbol in windows
            or not _is_sha256(item.get("source_sha256"))
            or item.get("model_basis") != "last_closed_fair_min1_close_v1"
            or any(type(bound) is not int for bound in (start, end, economic_cutoff, receipt))
            or not 0 < start < end <= economic_cutoff <= receipt <= cutoff
        ):
            raise ValueError("invalid modeled native funding receipt bound")
        windows[symbol] = economic_cutoff, receipt
    if set(windows) != set(symbols):
        raise ValueError("modeled native funding receipts must cover the replay symbols")
    return windows


def _require_modeled_overview_bound(snapshots, cutoff_ms: int) -> None:
    cutoff = datetime.fromtimestamp(cutoff_ms / 1000, tz=timezone.utc)
    if len(snapshots) < 2 or any(row.received_time > cutoff for row in snapshots):
        raise ValueError("modeled replay requires two overview snapshots received by as_of")


def freeze_replay_dataset(
    overview_partitions: Iterable[str | Path],
    ohlcv: dict[tuple[str, str], Iterable],
    funding_history: dict[str, Iterable],
    workspace_root: str | Path,
    *,
    venue: str,
    source: dict | None = None,
    gap_policy: str | None = REPLAY_GAP_POLICY,
) -> Path:
    """Publish a byte-verified immutable replay dataset below ``datasets``."""
    if gap_policy not in {None, REPLAY_GAP_POLICY}:
        raise ValueError("unsupported replay gap policy")
    normalized_venue = "".join(char for char in venue.lower() if char.isalnum())
    if normalized_venue != "mexc":
        raise ValueError("FUTURES capture replay currently requires venue=mexc")
    if source is not None and not isinstance(source, dict):
        raise ValueError("replay source provenance must be an object")
    source = source or {}
    native_windows = _modeled_native_windows(source, funding_history)
    overview = []
    for raw_path in overview_partitions:
        try:
            path = _absolute_without_links(raw_path, label="overview partition")
        except ValueError as exc:
            raise ValueError(
                f"overview partition is missing or linked: {raw_path}"
            ) from exc
        if not io_path(path).is_file():
            raise ValueError(f"overview partition is missing or linked: {path}")
        overview.append(path)
    overview.sort(key=lambda path: str(path).casefold())
    if not overview:
        raise ValueError("overview_partitions must not be empty")
    try:
        workspace = _absolute_without_links(
            workspace_root, label="replay workspace"
        )
    except ValueError as exc:
        raise ValueError("replay workspace must be a real path") from exc
    datasets = workspace / "datasets"
    _mkdir_with_parent_fsync(datasets)
    datasets = _absolute_without_links(datasets, label="replay workspace")
    staging = datasets / f".replay-{os.getpid()}-{uuid.uuid4().hex}"
    io_path(staging).mkdir()
    primary_error: BaseException | None = None
    result: Path | None = None
    try:
        overview_manifest = []
        overview_dir = staging / "overview"
        io_path(overview_dir).mkdir()
        for index, path in enumerate(overview):
            target = overview_dir / f"{index:04d}-{path.name}"
            destination_connection = None
            primary_error: BaseException | None = None
            try:
                copy_sqlite_snapshot(path, target, timeout=30.)
                destination_connection = harden_sqlite_connection(sqlite3.connect(
                    sqlite_file_uri(target, mode="ro"), uri=True))
                integrity = destination_connection.execute(
                    "PRAGMA quick_check"
                ).fetchone()
                if integrity != ("ok",):
                    raise ValueError(f"overview partition failed quick_check: {path}")
            except sqlite3.Error as exc:
                primary_error = ValueError(
                    f"overview partition backup failed: {path}"
                )
                raise primary_error from exc
            except BaseException as exc:
                primary_error = exc
                raise
            finally:
                close_error: BaseException | None = None
                for label, connection in (
                    ("destination", destination_connection),
                ):
                    if connection is None:
                        continue
                    try:
                        connection.close()
                    except BaseException as exc:
                        owner = primary_error or close_error
                        if owner is None:
                            close_error = exc
                            continue
                        try:
                            owner.add_note(
                                f"overview {label} connection close failed: "
                                f"{type(exc).__name__}: {exc}"
                            )
                        except BaseException:
                            pass
                if primary_error is None and close_error is not None:
                    raise close_error
            _fsync_file(target)
            overview_manifest.append({
                "path": target.relative_to(staging).as_posix(),
                "bytes": io_path(target).stat().st_size,
                "sha256": _sha256_file(target),
            })

        if native_windows is not None:
            snapshots = load_overview_snapshots(staging / item["path"] for item in overview_manifest)
            _require_modeled_overview_bound(snapshots, source["evidence_as_of_ms"])

        series_manifest = []
        series_dir = staging / "series"
        io_path(series_dir).mkdir()
        normalized_series = {}
        for key in sorted(ohlcv):
            if not isinstance(key, tuple) or len(key) != 2:
                raise ValueError("OHLCV keys must be (symbol, timeframe)")
            symbol, timeframe = key
            if not isinstance(symbol, str) or not symbol.strip():
                raise ValueError("OHLCV symbol must be a non-empty string")
            rows = _normalized_bars(ohlcv[key], timeframe, gap_policy=gap_policy)
            normalized_series[(symbol, timeframe)] = rows
            raw = _canonical_bytes(rows)
            identity = hashlib.sha256(f"{symbol}\0{timeframe}".encode()).hexdigest()
            relative = f"series/{identity}.json"
            target = staging / relative
            with io_path(target).open("xb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            series_manifest.append({
                "symbol": symbol,
                "timeframe": timeframe,
                "path": relative,
                "bytes": len(raw),
                "sha256": _sha256_bytes(raw),
                "rows": len(rows),
                "first_ts": rows[0][0],
                "last_ts": rows[-1][0],
            })
        symbols = {item["symbol"] for item in series_manifest}
        for symbol in symbols:
            missing = set(_TIMEFRAME_MS) - {
                item["timeframe"]
                for item in series_manifest
                if item["symbol"] == symbol
            }
            if missing:
                raise ValueError(
                    f"{symbol} is missing replay timeframes: {', '.join(sorted(missing))}"
                )
        if not isinstance(funding_history, dict) or not funding_history:
            raise ValueError("funding_history must be a non-empty symbol mapping")
        funding_manifest = []
        funding_dir = staging / "funding"
        io_path(funding_dir).mkdir()
        for symbol in sorted(funding_history):
            if symbol not in symbols:
                raise ValueError(f"funding symbol has no OHLCV evidence: {symbol}")
            rows = _normalized_funding(funding_history[symbol], gap_policy=gap_policy)
            if native_windows is not None:
                economic_cutoff, _receipt = native_windows[symbol]
                _require_modeled_funding_rows(rows, economic_cutoff)
            raw = _canonical_bytes(rows)
            identity = hashlib.sha256(symbol.encode("utf-8")).hexdigest()
            relative = f"funding/{identity}.json"
            target = staging / relative
            with io_path(target).open("xb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            funding_manifest.append({
                "symbol": symbol,
                "path": relative,
                "bytes": len(raw),
                "sha256": _sha256_bytes(raw),
                "rows": len(rows),
                "first_ts": rows[0][0],
                "last_ts": rows[-1][0],
            })
        funding_symbols = {item["symbol"] for item in funding_manifest}
        if funding_symbols != symbols:
            missing = sorted(symbols - funding_symbols)
            raise ValueError(
                "missing funding history for OHLCV symbols: "
                + ", ".join(missing[:5])
            )
        payload = {
            "schema_version": REPLAY_DATASET_SCHEMA if gap_policy is not None else 4,
            **({"gap_policy": gap_policy} if gap_policy is not None else {}),
            "kind": MODELED_NATIVE_SOURCE if native_windows is not None else _REPLAY_KIND,
            "venue": normalized_venue,
            "scan_interval_seconds": REPLAY_SCAN_SECONDS,
            "overview": overview_manifest,
            "series": series_manifest,
            "funding": funding_manifest,
            "source": source or {},
        }
        fingerprint = _sha256_bytes(_canonical_bytes(payload))
        manifest = {
            "dataset_fingerprint": fingerprint,
            "fingerprint_payload": payload,
        }
        _atomic_write(staging / "dataset_manifest.json", _canonical_bytes(manifest))
        final = datasets / fingerprint
        if io_path(final).exists():
            verify_replay_dataset(final)
            _fsync_replay_tree(final, sync_files=False)
            result = final
        else:
            _fsync_replay_tree(staging, sync_files=True)
            try:
                os.rename(io_path(staging), io_path(final))
            except OSError:
                if io_path(final).is_dir():
                    verify_replay_dataset(final)
                    _fsync_replay_tree(final, sync_files=False)
                    result = final
                else:
                    raise
            else:
                result = final
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            cleanup = checked_path(staging, label="owned replay staging cleanup")
            if cleanup.parent != datasets or not cleanup.name.startswith(".replay-"):
                raise ValueError("replay staging cleanup escaped its owned workspace")
            shutil.rmtree(io_path(cleanup))
        except FileNotFoundError:
            pass
        except BaseException as cleanup_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "replay staging cleanup failed: "
                    f"{type(cleanup_error).__name__}: {cleanup_error}"
                )
            except BaseException:
                pass
    if result is None:
        raise RuntimeError("replay dataset publish did not select a result")
    _mark_replay_files_readonly(result)
    _fsync_directory(datasets)
    return result


def _read_manifest(path: Path) -> dict:
    try:
        path = _absolute_without_links(path, label="replay manifest")
    except ValueError as exc:
        raise ValueError("replay manifest must be a real file") from exc
    if not io_path(path).is_file():
        raise ValueError("replay manifest must be a real file")
    with io_path(path).open("rb") as handle:
        raw = handle.read(REPLAY_MANIFEST_MAX_BYTES + 1)
    if len(raw) > REPLAY_MANIFEST_MAX_BYTES:
        raise ValueError("replay manifest is oversized")
    def unique_object(pairs):
        result = {}
        for key, item in pairs:
            if key in result:
                raise ValueError("replay manifest contains duplicate keys")
            result[key] = item
        return result

    def reject_constant(_value):
        raise ValueError("replay manifest contains a non-finite constant")

    try:
        value = json.loads(
            raw.decode("utf-8-sig"),
            object_pairs_hook=unique_object,
            parse_constant=reject_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("replay manifest is invalid JSON") from exc
    if not isinstance(value, dict):
        raise ValueError("replay manifest must be an object")

    def require_finite(item):
        if isinstance(item, float) and not math.isfinite(item):
            raise ValueError("replay manifest contains a non-finite number")
        if isinstance(item, dict):
            for nested in item.values():
                require_finite(nested)
        elif isinstance(item, list):
            for nested in item:
                require_finite(nested)

    require_finite(value)
    return value


def _artifact_contract(item: dict, *, group: str) -> tuple[int, str]:
    expected_bytes = item.get("bytes")
    expected_sha256 = item.get("sha256")
    maximum = (
        REPLAY_OVERVIEW_ARTIFACT_MAX_BYTES
        if group == "overview"
        else REPLAY_JSON_ARTIFACT_MAX_BYTES
    )
    if (
        isinstance(expected_bytes, bool)
        or not isinstance(expected_bytes, int)
        or expected_bytes <= 0
        or expected_bytes > maximum
    ):
        raise ValueError(f"invalid replay {group} artifact size")
    if (
        not isinstance(expected_sha256, str)
        or len(expected_sha256) != 64
        or any(character not in "0123456789abcdef" for character in expected_sha256)
    ):
        raise ValueError(f"invalid replay {group} artifact fingerprint")
    return expected_bytes, expected_sha256


def _artifact_path(root: Path, item: dict) -> Path:
    relative = item["path"]
    try:
        path = _absolute_without_links(
            root / Path(relative),
            label="replay dataset file",
        )
        path.relative_to(root)
    except ValueError as exc:
        raise ValueError(
            f"replay dataset file missing or linked: {relative}"
        ) from exc
    if not io_path(path).is_file():
        raise ValueError(f"replay dataset file missing: {relative}")
    return path


def _read_verified_artifact(root: Path, item: dict, *, group: str) -> bytes:
    expected_bytes, expected_sha256 = _artifact_contract(item, group=group)
    path = _artifact_path(root, item)
    with io_path(path).open("rb") as handle:
        raw = handle.read(expected_bytes + 1)
    if (
        len(raw) != expected_bytes
        or _sha256_bytes(raw) != expected_sha256
    ):
        raise ValueError(
            f"replay dataset file fingerprint mismatch: {item['path']}"
        )
    return raw


def _copy_verified_artifact(
    root: Path,
    item: dict,
    destination: Path,
) -> Path:
    expected_bytes, expected_sha256 = _artifact_contract(
        item,
        group="overview",
    )
    source = _artifact_path(root, item)
    digest = hashlib.sha256()
    copied = 0
    with io_path(source).open("rb") as reader, io_path(destination).open("xb") as writer:
        while chunk := reader.read(
            min(1024 * 1024, expected_bytes - copied + 1)
        ):
            copied += len(chunk)
            if copied > expected_bytes:
                break
            digest.update(chunk)
            writer.write(chunk)
    if copied != expected_bytes or digest.hexdigest() != expected_sha256:
        raise ValueError(
            f"replay dataset file fingerprint mismatch: {item['path']}"
        )
    return destination


def verify_replay_dataset(dataset_root: str | Path) -> dict:
    try:
        root = _absolute_without_links(dataset_root, label="replay dataset root")
    except ValueError as exc:
        raise ValueError("replay dataset root must be a real directory") from exc
    if not io_path(root).is_dir():
        raise ValueError("replay dataset root must be a real directory")
    manifest = _read_manifest(root / "dataset_manifest.json")
    if set(manifest) != {"dataset_fingerprint", "fingerprint_payload"}:
        raise ValueError("replay manifest structure is invalid")
    payload = manifest.get("fingerprint_payload")
    fingerprint = manifest.get("dataset_fingerprint")
    if (
        not isinstance(payload, dict)
        or type(payload.get("schema_version")) is not int
        or payload.get("schema_version") not in {4, REPLAY_DATASET_SCHEMA}
        or (payload.get("schema_version") == 5 and payload.get("gap_policy") != REPLAY_GAP_POLICY)
        or (payload.get("schema_version") == 4 and "gap_policy" in payload)
        or payload.get("kind") not in (_REPLAY_KIND, MODELED_NATIVE_SOURCE)
        or payload.get("venue") != "mexc"
        or payload.get("scan_interval_seconds") != REPLAY_SCAN_SECONDS
        or not isinstance(payload.get("source"), dict)
    ):
        raise ValueError("unsupported replay dataset contract")
    modeled = payload["kind"] == MODELED_NATIVE_SOURCE
    if modeled != (payload["source"].get("kind") == MODELED_NATIVE_SOURCE):
        raise ValueError("modeled native replay kind conflicts with source provenance")
    if fingerprint != _sha256_bytes(_canonical_bytes(payload)) or root.name != fingerprint:
        raise ValueError("replay dataset fingerprint mismatch")
    expected = {"dataset_manifest.json"}
    manifest_paths = set()
    series_identities = set()
    series_timeframes = {}
    funding_symbols = set()
    for group in ("overview", "series", "funding"):
        items = payload.get(group)
        if not isinstance(items, list) or not items:
            raise ValueError(f"replay dataset {group} must not be empty")
        for item in items:
            if not isinstance(item, dict) or not isinstance(item.get("path"), str):
                raise ValueError(f"invalid replay {group} manifest entry")
            relative = item["path"]
            relative_path = Path(relative)
            if relative_path.is_absolute() or ".." in relative_path.parts:
                raise ValueError("replay dataset path escapes root")
            if relative in manifest_paths:
                raise ValueError("replay dataset manifest paths must be unique")
            manifest_paths.add(relative)
            expected_bytes, expected_sha256 = _artifact_contract(
                item,
                group=group,
            )
            if group == "series":
                symbol = item.get("symbol")
                timeframe = item.get("timeframe")
                if (
                    not isinstance(symbol, str)
                    or not symbol.strip()
                    or timeframe not in _TIMEFRAME_MS
                ):
                    raise ValueError("invalid replay series identity")
                identity = (symbol, timeframe)
                if identity in series_identities:
                    raise ValueError("replay series identities must be unique")
                series_identities.add(identity)
                series_timeframes.setdefault(symbol, set()).add(timeframe)
                expected_name = hashlib.sha256(
                    f"{symbol}\0{timeframe}".encode()
                ).hexdigest()
                if relative != f"series/{expected_name}.json":
                    raise ValueError("replay series path conflicts with identity")
            elif group == "funding":
                symbol = item.get("symbol")
                if not isinstance(symbol, str) or not symbol.strip():
                    raise ValueError("invalid replay funding identity")
                if symbol in funding_symbols:
                    raise ValueError("replay funding identities must be unique")
                funding_symbols.add(symbol)
                expected_name = hashlib.sha256(symbol.encode("utf-8")).hexdigest()
                if relative != f"funding/{expected_name}.json":
                    raise ValueError("replay funding path conflicts with identity")
            elif not relative.startswith("overview/"):
                raise ValueError("replay overview path conflicts with group")
            try:
                path = _absolute_without_links(
                    root / relative_path, label="replay dataset file"
                )
            except ValueError:
                raise ValueError(f"replay dataset file missing or linked: {relative}")

            try:
                path.relative_to(root)
            except ValueError as exc:
                raise ValueError("replay dataset path escapes root") from exc
            if not io_path(path).is_file():
                raise ValueError(f"replay dataset file missing: {relative}")
            if (
                io_path(path).stat().st_size != expected_bytes
                or _sha256_file(path) != expected_sha256
            ):
                raise ValueError(f"replay dataset file fingerprint mismatch: {relative}")
            expected.add(relative)
    required_timeframes = set(_TIMEFRAME_MS)
    if not series_timeframes or any(
        timeframes != required_timeframes
        for timeframes in series_timeframes.values()
    ):
        raise ValueError("replay dataset timeframe coverage is incomplete")
    if funding_symbols != set(series_timeframes):
        raise ValueError("replay funding symbols must match OHLCV symbols")
    if modeled:
        _modeled_native_windows(payload["source"], funding_symbols)
    discovered = [logical_path(item, label="replay tree entry") for item in io_path(root).rglob("*")]
    if any(_is_linklike(path) for path in discovered):
        raise ValueError("replay dataset contains linked paths")
    actual = {
        path.relative_to(root).as_posix()
        for path in discovered
        if io_path(path).is_file()
    }
    if actual != expected:
        raise ValueError("replay dataset contains unmanifested files")
    return manifest


def load_replay_dataset(
    dataset_root: str | Path, *, allow_modeled_native_snapshots: bool = False,
) -> ReplayDataset:
    manifest = verify_replay_dataset(dataset_root)
    root = _absolute_without_links(dataset_root, label="replay dataset root")
    payload = manifest["fingerprint_payload"]
    gap_policy = payload.get("gap_policy")
    source = payload["source"]
    native_windows = _modeled_native_windows(source, (item["symbol"] for item in payload["funding"]))
    if native_windows is not None and allow_modeled_native_snapshots is not True:
        raise ValueError("modeled native snapshot dataset is diagnostic only")
    with tempfile.TemporaryDirectory(prefix="tradingbot-replay-") as temporary:
        temporary_root = Path(temporary)
        overview_paths = [
            _copy_verified_artifact(
                root,
                item,
                temporary_root / f"{index:04d}.sqlite3",
            )
            for index, item in enumerate(payload["overview"])
        ]
        snapshots = tuple(load_overview_snapshots(overview_paths))
    if len(snapshots) < 2:
        raise ValueError("replay dataset requires at least two overview snapshots")
    if native_windows is not None:
        _require_modeled_overview_bound(snapshots, source["evidence_as_of_ms"])
    ohlcv = {}
    for item in payload["series"]:
        rows = json.loads(
            _read_verified_artifact(root, item, group="series").decode("utf-8")
        )
        normalized = _normalized_bars(rows, item["timeframe"], gap_policy=gap_policy)
        if (
            len(normalized) != item["rows"]
            or normalized[0][0] != item["first_ts"]
            or normalized[-1][0] != item["last_ts"]
        ):
            raise ValueError(f"replay OHLCV metadata mismatch: {item['path']}")
        ohlcv[(item["symbol"], item["timeframe"])] = tuple(
            tuple(row) for row in normalized
        )
    funding_history = {}
    native_periods = []
    for item in payload["funding"]:
        rows = json.loads(
            _read_verified_artifact(root, item, group="funding").decode("utf-8")
        )
        normalized = _normalized_funding(rows, gap_policy=gap_policy)
        if (
            len(normalized) != item["rows"]
            or normalized[0][0] != item["first_ts"]
            or normalized[-1][0] != item["last_ts"]
        ):
            raise ValueError(f"replay funding metadata mismatch: {item['path']}")
        symbol = item["symbol"]
        if native_windows is not None:
            economic_cutoff, receipt = native_windows[symbol]
            _require_modeled_funding_rows(normalized, economic_cutoff)
            for stamp, rate, mark, cycle in normalized:
                native_periods.append(FundingPeriod(
                    symbol=symbol,
                    settlement_time=datetime.fromtimestamp(stamp / 1000, tz=timezone.utc),
                    rate=rate,
                    observed_time=datetime.fromtimestamp(receipt / 1000, tz=timezone.utc),
                    event_id=f"native-model:{symbol}:{stamp}",
                    mark_price=mark,
                    collection_cycle_hours=cycle,
                ))
            continue
        funding_history[symbol] = tuple(
            (
                datetime.fromtimestamp(row[0] / 1000.0, tz=timezone.utc),
                row[1],
                *row[2:],
            )
            for row in normalized
        )
    return ReplayDataset(
        root=root,
        manifest=manifest,
        snapshots=snapshots,
        ohlcv=ohlcv,
        funding=(
            HistoricalFundingTimeline(native_periods, settled_history=True)
            if native_windows is not None
            else HistoricalFundingTimeline.from_settled_history(funding_history)
        ),
    )


def _indicator_panel(rows, timeframe: str, *, gap_policy=None) -> tuple[list[datetime], list[dict]]:
    if gap_policy is not None:
        # A missing candle restarts indicator state; gaps are never compressed.
        times, values, segment = [], [], []
        interval = _TIMEFRAME_MS[timeframe]
        for row in rows:
            if segment and row[0] - segment[-1][0] != interval:
                segment_times, segment_values = _indicator_panel(segment, timeframe)
                times.extend(segment_times)
                values.extend(value if index >= 59 else {} for index, value in enumerate(segment_values))
                segment = []
            segment.append(row)
        if segment:
            segment_times, segment_values = _indicator_panel(segment, timeframe)
            times.extend(segment_times)
            values.extend(value if index >= 59 else {} for index, value in enumerate(segment_values))
        return times, values
    frame = pd.DataFrame(
        rows, columns=["timestamp", "open", "high", "low", "close", "volume"]
    )
    rsi_values = rsi(frame["close"], length=14)
    macd_values = macd_signal(frame["close"], fast=12, slow=26, signal=9)
    atr_values = atr(frame["high"], frame["low"], frame["close"], length=14)
    ema_values = ema(frame["close"], length=50)
    vol_average = frame["volume"].shift(1).rolling(20, min_periods=20).mean()
    interval = _TIMEFRAME_MS[timeframe]
    times = []
    values = []
    for index, row in frame.iterrows():
        available = datetime.fromtimestamp(
            (int(row["timestamp"]) + interval) / 1000.0,
            tz=timezone.utc,
        )
        close = float(row["close"])
        candle_range = float(row["high"] - row["low"])
        body = abs(float(row["close"] - row["open"]))
        average = vol_average.iloc[index]
        surge = (
            float(row["volume"] / average)
            if pd.notna(average) and float(average) > 0.0
            else 1.0
        )
        current_ema = ema_values.iloc[index]
        current_atr = atr_values.iloc[index]
        values.append({
            "rsi": float(rsi_values.iloc[index]) if pd.notna(rsi_values.iloc[index]) else None,
            "macd_h": float(macd_values.iloc[index]) if pd.notna(macd_values.iloc[index]) else None,
            "atr_pct": float(current_atr / close * 100.0) if pd.notna(current_atr) else None,
            "ema_ratio": float(close / current_ema - 1.0) * 100.0 if pd.notna(current_ema) and current_ema > 0.0 else None,
            "vol_surge": surge,
            "body_ratio": body / candle_range if candle_range > 0.0 else 1.0,
            "candle_dir": -1.0 if row["close"] < row["open"] else (1.0 if row["close"] > row["open"] else 0.0),
        })
        times.append(available)
    return times, values


def _asof(times: list[datetime], values: list[dict], when: datetime,
          *, max_age: timedelta | None = None) -> dict | None:
    index = bisect.bisect_right(times, when) - 1
    if index >= 0 and max_age is not None and when - times[index] >= max_age:
        return None
    return values[index] if index >= 0 else None


def _is_crypto_symbol(symbol: str) -> bool:
    base = symbol.split("/", 1)[0].upper()
    return (
        base not in NONCRYPTO_BASES
        and base not in STOCK_TOKEN_BASES
        and not base.endswith("STOCK")
    )


def build_capture_replay_index(
    dataset: ReplayDataset,
    *,
    min_pump: float,
    maximum_snapshot_age_seconds: int = REPLAY_MAX_SNAPSHOT_AGE_SECONDS,
) -> tuple[dict, list, dict]:
    """Create a sparse 150-second backtester index without future evidence."""
    if not math.isfinite(float(min_pump)) or float(min_pump) <= 0.0:
        raise ValueError("min_pump must be finite and positive")
    gap_policy = dataset.manifest.get("fingerprint_payload", {}).get("gap_policy")
    snapshots = dataset.snapshots
    available_times = [snapshot.received_time for snapshot in snapshots]
    start = available_times[0] + timedelta(hours=24)
    end = available_times[-1]
    anchor = available_times[0]
    elapsed = max(0.0, (start - anchor).total_seconds())
    step = REPLAY_SCAN_SECONDS
    first_step = math.ceil(elapsed / step)
    scan = anchor + timedelta(seconds=first_step * step)
    scan_times = []
    while scan <= end:
        scan_times.append(scan)
        scan += timedelta(seconds=step)

    indicator_panels = {}
    incomplete_funding_symbols = []
    symbols = sorted({key[0] for key in dataset.ohlcv})
    for symbol in symbols:
        if not all((symbol, timeframe) in dataset.ohlcv for timeframe in _TIMEFRAME_MS):
            continue
        if not dataset.funding.has_complete_coverage(symbol, start, end):
            incomplete_funding_symbols.append(symbol)
            if gap_policy is None:
                continue
        indicator_panels[symbol] = {
            timeframe: _indicator_panel(dataset.ohlcv[(symbol, timeframe)], timeframe, gap_policy=gap_policy)
            for timeframe in _TIMEFRAME_MS
        }

    indexed = {symbol: {} for symbol in indicator_panels}
    usable_scans = stale_scans = 0
    market_observations = 0
    prior_scan = None
    snapshot_cursor = 0
    window_snapshots: list[OverviewSnapshot] = []
    for when in scan_times:
        while snapshot_cursor < len(snapshots) and available_times[snapshot_cursor] <= when:
            snapshot = snapshots[snapshot_cursor]
            if prior_scan is None or snapshot.received_time > prior_scan:
                window_snapshots.append(snapshot)
            snapshot_cursor += 1
        latest_index = bisect.bisect_right(available_times, when) - 1
        if latest_index < 0:
            prior_scan = when
            window_snapshots.clear()
            continue
        latest = snapshots[latest_index]
        if (when - latest.received_time).total_seconds() > maximum_snapshot_age_seconds:
            stale_scans += 1
            prior_scan = when
            window_snapshots.clear()
            continue
        prior_index = bisect.bisect_right(
            available_times, when - timedelta(hours=24)
        ) - 1
        prior = snapshots[prior_index] if prior_index >= 0 else None
        if prior is None or abs(
            (when - timedelta(hours=24) - prior.received_time).total_seconds()
        ) > maximum_snapshot_age_seconds:
            prior_scan = when
            window_snapshots.clear()
            continue
        usable_scans += 1
        btc_now = latest.markets.get("BTC/USDT:USDT")
        btc_prior = prior.markets.get("BTC/USDT:USDT")
        btc_change = (
            (btc_now.last / btc_prior.last - 1.0) * 100.0
            if btc_now is not None and btc_prior is not None
            else None
        )
        for symbol, panels in indicator_panels.items():
            market = latest.markets.get(symbol)
            old_market = prior.markets.get(symbol)
            if market is None or old_market is None or not _is_crypto_symbol(symbol):
                continue
            market_observations += 1
            prices = [
                snap.markets[symbol].last
                for snap in window_snapshots
                if symbol in snap.markets
            ]
            last = market.last
            change = (last / old_market.last - 1.0) * 100.0
            tf_values = {
                timeframe: _asof(*panels[timeframe], when,
                                 max_age=timedelta(milliseconds=_TIMEFRAME_MS[timeframe]))
                for timeframe in _TIMEFRAME_MS
            }
            one = tf_values["1h"]
            multi_ready = all(
                value is not None and value.get("rsi") is not None
                for value in tf_values.values()
            )
            is_candidate = bool(
                market.quote_volume >= MIN_VOLUME_USDT_FUTURES_LIVE
                and float(min_pump) <= abs(change) <= MAX_24H_PUMP_PCT
                and multi_ready
                and one is not None
                and all(
                    one.get(field) is not None
                    for field in (
                        "macd_h", "atr_pct", "ema_ratio", "vol_surge",
                        "body_ratio", "candle_dir",
                    )
                )
            )
            tick = {
                "price": last,
                "high": max(prices, default=last),
                "low": min(prices, default=last),
                "next_open": last,
                "long_entry_price": market.ask,
                "short_entry_price": market.bid,
                "change": change if is_candidate else None,
                "rsi": one["rsi"] if one else None,
                "macd_h": one["macd_h"] if one else None,
                "ema_ratio": one["ema_ratio"] if one else None,
                "vol_surge": one["vol_surge"] if one else None,
                "atr_pct": one["atr_pct"] if one else None,
                "body_ratio": one["body_ratio"] if one else None,
                "candle_dir": one["candle_dir"] if one else None,
                "rsi_15m": tf_values["15m"]["rsi"] if tf_values["15m"] else None,
                "rsi_4h": tf_values["4h"]["rsi"] if tf_values["4h"] else None,
                "btc_change": btc_change,
                "funding_rate_pct": (
                    market.funding_rate * 100.0
                    if market.funding_rate is not None else None
                ),
                "spread_pct": (
                    (market.ask - market.bid) / market.last * 100.0
                    if market.ask is not None and market.bid is not None
                    else None
                ),
                "scan_due": True,
            }
            if gap_policy is not None:
                # Declared observed cadence, not continuous exchange-price proof.
                left = prior_scan if prior_scan is not None else when
                points = [(snap.received_time, symbol in snap.markets)
                          for snap in snapshots[max(0, bisect.bisect_right(available_times, left) - 1):snapshot_cursor]]
                tick["capture_path_observed"] = bool(
                    points and points[0][0] <= left
                    and all(present for _, present in points)
                    and (when - points[-1][0]).total_seconds() <= maximum_snapshot_age_seconds
                    and all((right[0] - prior[0]).total_seconds() <= maximum_snapshot_age_seconds
                            for prior, right in zip(points, points[1:]))
                )
            # Missing executable quotes fail closed for entry, but the mark is
            # still retained so an already-open position can be monitored.
            indexed[symbol][when] = tick
        prior_scan = when
        window_snapshots.clear()
    indexed = {symbol: ticks for symbol, ticks in indexed.items() if ticks}
    report = {
        "dataset_fingerprint": dataset.manifest["dataset_fingerprint"],
        "scan_interval_seconds": REPLAY_SCAN_SECONDS,
        "scheduled_scans": len(scan_times),
        "usable_scans": usable_scans,
        "stale_scans": stale_scans,
        "symbols_with_mtf_history": len(indicator_panels),
        "symbols_excluded_incomplete_funding": len(incomplete_funding_symbols) if gap_policy is None else 0,
        **({"gap_policy": gap_policy,
            "symbols_with_incomplete_funding": len(incomplete_funding_symbols),
            "execution_coverage": "campaign_and_dependent_portfolio_censoring",
            "continuous_runtime_pnl_verified": False,
        } if gap_policy is not None else {}),
        "symbols_indexed": len(indexed),
        "indexed_symbols": sorted(indexed),
        "market_observations": market_observations,
        "funding_evidence": dataset.funding.summary(start, end),
        "first_scan": scan_times[0].isoformat() if scan_times else None,
        "last_scan": scan_times[-1].isoformat() if scan_times else None,
        "causality": {
            "snapshot_selector": "latest received_time <= scan_time",
            "change_24h": "latest received snapshots at scan and scan-24h",
            "indicators": "native candle close <= scan_time; age < one timeframe interval",
            "historical_universe": True,
            "future_ticker_access": False,
        },
        "known_parity_gaps": [
            "historical database win-rate gates are not reconstructed",
            "open-interest history is unavailable in overview captures",
            "historical listing/active/RWA metadata predating recorder schema is unavailable",
            "intra-scan extrema use captured last prices, not continuous trades",
            "runtime risk/bad-hour/regime gates are not reconstructed",
        ],
    }
    return indexed, (scan_times if gap_policy is not None else sorted(
        {time for ticks in indexed.values() for time in ticks}
    )), report
