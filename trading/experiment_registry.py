"""Canonical immutable experiment writer, independent of live bot imports."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3

from sqlite_safety import open_sqlite_rw
from trading.file_paths import checked_path, io_path, is_linklike, sqlite_file_uri
from trading.experiment_registry_contract import (
    encode_experiment_params,
    normalize_experiment_metadata,
)


def _is_linklike(path: Path) -> bool:
    return is_linklike(path)


def _absolute_without_links(path: Path, *, label: str) -> Path:
    return checked_path(path, label=label)


def _real_project_root(root: str | Path) -> Path:
    try:
        project = _absolute_without_links(Path(root), label="project root")
    except ValueError as exc:
        raise ValueError("project root must be a real directory without links") from exc
    if not io_path(project).is_dir():
        raise ValueError("project root must be a real directory without links")
    return project


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone() is not None


def _require_dedicated_registry(conn):
    tables = conn.execute("""SELECT name FROM sqlite_schema
        WHERE type='table' AND name NOT GLOB 'sqlite_*' LIMIT 2""").fetchall()
    if tables != [("experiment_registry",)]:
        raise ValueError("prospective plans require a dedicated offline experiment registry")


def _append_experiment_rows(root: str | Path, rows, *, prospective_before=None) -> None:
    project = _real_project_root(root)
    try:
        db_path = _absolute_without_links(
            project / "data" / "trading_bot.db",
            label="experiment registry database",
        )
    except ValueError as exc:
        raise ValueError(
            "experiment registry database must be a real file without links"
        ) from exc
    if not io_path(db_path).is_file():
        raise FileNotFoundError(db_path)
    conn = open_sqlite_rw(sqlite_file_uri(db_path, mode="rw"), uri=True, timeout=15)
    try:
        conn.execute("PRAGMA busy_timeout=15000")
        if not _table_exists(conn, "experiment_registry"):
            raise ValueError("experiment registry is unavailable")
        conn.execute("BEGIN IMMEDIATE")
        if prospective_before is not None:
            _require_dedicated_registry(conn)
        registered_at = datetime.now(timezone.utc)
        if prospective_before is not None and registered_at >= prospective_before:
            raise ValueError("prospective registration window elapsed")
        created_at = registered_at.strftime("%Y-%m-%d %H:%M:%S")
        conn.executemany(
            "INSERT INTO experiment_registry "
            "(trial_id, experiment_name, params_json, status, created_at) "
            "VALUES (?,?,?,?,?)",
            ((*row, created_at) for row in rows),
        )
        if prospective_before is not None and datetime.now(timezone.utc) >= prospective_before:
            raise ValueError("prospective registration window elapsed before commit")
        conn.commit()
    except sqlite3.IntegrityError as exc:
        conn.rollback()
        raise ValueError("experiment trial ids are immutable and unique") from exc
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def _trial_receipt(trial_id, experiment_name, status) -> dict:
    return {
        "trial_id": trial_id,
        "experiment_name": experiment_name,
        "status": status,
        "trading_changed": False,
    }


def register_experiment_trial(
    root: str | Path,
    *,
    trial_id: str,
    experiment_name: str,
    params: dict,
    status: str,
) -> dict:
    """Explicitly append one immutable research trial; never changes trading."""
    trial_id, experiment_name, status = normalize_experiment_metadata(
        trial_id, experiment_name, status
    )
    encoded = encode_experiment_params(params)
    _append_experiment_rows(root, [(trial_id, experiment_name, encoded, status)])
    return _trial_receipt(trial_id, experiment_name, status)


def register_experiment_trial_family(root: str | Path, *, experiment_name: str, plans,
                                     prospective_before=None) -> list[dict]:
    """Append all members in one commit under the original unique trial IDs."""
    rows = []
    for trial_id, params in plans:
        trial_id, name, status = normalize_experiment_metadata(trial_id, experiment_name, "PLANNED")
        rows.append((trial_id, name, encode_experiment_params(params), status))
    if not rows:
        raise ValueError("experiment trial family must contain at least one plan")
    _append_experiment_rows(root, rows, prospective_before=prospective_before)
    return [_trial_receipt(trial_id, name, status) for trial_id, name, _encoded, status in rows]
