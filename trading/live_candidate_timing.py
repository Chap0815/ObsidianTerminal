"""Exchange-clock timing for the feature vector emitted before LIVE admission."""
from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
import json


def ensure_live_candidate_timing_schema(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS live_candidate_timing (
        entry_id TEXT PRIMARY KEY REFERENCES expectancy_candidates(entry_id) ON DELETE CASCADE,
        feature_sha256 TEXT NOT NULL CHECK(length(feature_sha256)=64),
        observed_lower_ms INTEGER NOT NULL CHECK(typeof(observed_lower_ms)='integer' AND observed_lower_ms>0),
        observed_upper_ms INTEGER NOT NULL CHECK(typeof(observed_upper_ms)='integer'
            AND observed_upper_ms>=observed_lower_ms)
    )""")


def _candidate_digest(values, direction, interval):
    payload = json.dumps([*values, direction, *interval], ensure_ascii=False, separators=(",", ":"))
    return sha256(b"live_pre_admission_candidate_v1\x00" + payload.encode("utf-8")).hexdigest()


def _timing_interval(interval):
    if (type(interval) is not tuple or len(interval) != 2
            or any(type(stamp) is not int for stamp in interval)
            or not 0 < interval[0] <= interval[1]):
        raise ValueError("invalid LIVE candidate interval")
    return interval


def stage_live_candidate_timing(conn, values, direction, interval):
    entry_id, bot_name, _symbol, mode, *_ = values
    if bot_name not in {"FUTURES", "CROSS"} or mode != "LIVE" or direction not in {"LONG", "SHORT"}:
        raise ValueError("unsupported LIVE pre-admission candidate")
    lower, upper = _timing_interval(interval)
    conn.execute("""INSERT INTO main.live_candidate_timing
        (entry_id,feature_sha256,observed_lower_ms,observed_upper_ms) VALUES (?,?,?,?)""",
                 (entry_id, _candidate_digest(values, direction, interval), lower, upper))


def read_live_candidate_timing(conn, entry_id, *, bot, symbol, direction):
    record = conn.execute("""SELECT c.entry_id,c.bot_name,c.symbol,c.mode,c.candidate_time,c.schema_version,
        c.features_json,d.direction,r.feature_sha256,r.observed_lower_ms,r.observed_upper_ms
        FROM main.live_candidate_timing r JOIN main.expectancy_candidates c USING(entry_id)
        JOIN main.expectancy_candidate_context d USING(entry_id) WHERE c.entry_id=?
        AND length(CAST(c.features_json AS BLOB))<=8192""", (entry_id,)).fetchone()
    if record is None:
        return None
    values = tuple(record[:7])
    original_direction, digest, lower, upper = record[7:]
    if values[1:4] != (bot, symbol, "LIVE") or original_direction != direction or direction not in {"LONG", "SHORT"}:
        return None
    try:
        interval = _timing_interval((lower, upper))
        if _candidate_digest(values, direction, interval) == digest:
            return datetime.fromtimestamp(lower / 1000, timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        pass
    return None
