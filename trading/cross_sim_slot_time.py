"""Best-effort measured UTC bounds for the original CROSS SIM journal commit."""

import sys
import threading
import time
from hashlib import sha256

from core.clock import availability_time_interval_ms

_SLOT_SCAN = threading.local()
_RETENTION_SCAN = threading.local()
_SCAN_WINDOW = 128


def slot_witness_schema_gap(connection, table, fields, kind):
    from trading.capture_replay_validation import _table_exists

    if not _table_exists(connection, table):
        return f"missing_{kind}_witness"
    columns = {row[1] for row in connection.execute(f"PRAGMA main.table_info({table})")}
    if not fields <= columns:
        return f"invalid_{kind}_witness"
    return None


def sample_slot_clock():
    try:
        return availability_time_interval_ms(deadline_monotonic=time.monotonic() + .005)
    except Exception:
        return None


def _digest(row, lower, upper):
    from trading.cross_rebalance_journal import _digest, _plain

    return _digest(_plain([lower, upper, *(row[key] for key in (
        "operation_id", "scope", "owner_nonce", "revision", "phase", "plan_sha256",
        "target_risk", "progress_json"))], limit=131072))


def _slot_schedule(row, interval_seconds, commit_upper):
    from trading.cross_rebalance_journal import _risk

    if (row["plan"]["kind"] != "rebalance" or type(interval_seconds) is not int
            or not 21600 <= interval_seconds <= 1209600 or interval_seconds % 3600):
        raise ValueError("invalid original CROSS rebalance cadence")
    slot = _risk(row["target_risk"])["slot"]
    start = slot * interval_seconds * 1000
    end = start + interval_seconds * 1000
    if not 0 <= start <= commit_upper or end > 253402300799000:
        raise ValueError("invalid original CROSS rebalance slot bounds")
    return start, end


def _schedule_digest(receipt_digest, interval_seconds):
    return sha256(f"cross_sim_slot_schedule_v1:{receipt_digest}:{interval_seconds}".encode("ascii")).hexdigest()


def publish_slot_commit(connection, row, *, before):
    """Publish only after the current owner completes the original commit."""
    from trading import cross_rebalance_journal as journal

    caller = sys._getframe(1)
    if (caller.f_globals is not vars(journal) or caller.f_code is not journal.finish.__code__
            or caller.f_locals.get("connection") is not connection
            or caller.f_locals.get("slot_commit_before") is not before):
        return
    after = sample_slot_clock()
    if before is None or after is None or connection.in_transaction:
        return
    lower, upper = before[0], after[1]
    if not 0 < lower <= upper or not row["scope"].startswith("SIM:"):
        return
    if row["plan"]["version"] == 3:
        _publish_retention_receipts(connection, row, upper)
        return
    timeout, began = None, False
    try:
        timeout = int(connection.execute("PRAGMA busy_timeout").fetchone()[0])
        connection.execute("PRAGMA busy_timeout=0")
        connection.execute("BEGIN IMMEDIATE")
        began = True
        digest = _digest(row, lower, upper)
        result = connection.execute("""INSERT INTO main.sim_cross_slot_commit
            (operation_id,journal_sha256,lower_ms,upper_ms)
            SELECT operation_id,?,?,? FROM main.cross_rebalance_operations
            WHERE operation_id=? AND revision=? AND phase='COMMITTED' AND scope=? AND owner_nonce=?
              AND plan_sha256=? AND target_risk=? AND progress_json=?""",
            (digest, lower, upper, *(row[key] for key in (
                "operation_id", "revision", "scope", "owner_nonce", "plan_sha256", "target_risk", "progress_json"))))
        if result.rowcount == 1:
            from core.database import _stage_feature_savepoint_db

            owner = caller.f_locals["owner"]
            captured = owner.sim_rank_observation
            schedule = owner.sim_slot_schedule
            ranking = captured[1] if captured is not None and captured[0] == row["operation_id"] else None
            interval_seconds = schedule[1] if schedule is not None and schedule[0] == row["operation_id"] else None
            if ranking:
                def stage_ranking():
                    from trading.cross_sim_slot_ranking import stage_slot_rank

                    stage_slot_rank(connection, row, ranking, digest)

                _stage_feature_savepoint_db(connection, stage_ranking)
        connection.commit()
        began = False
        if result.rowcount == 1:
            if interval_seconds is not None:
                # A trigger can roll back its whole transaction. Keep a cadence
                # failure from removing the original time and ranking receipts.
                _slot_schedule(row, interval_seconds, upper)
                connection.execute("BEGIN IMMEDIATE")
                began = True
                connection.execute("""INSERT INTO main.sim_cross_slot_schedule
                    (operation_id,interval_seconds,proof_sha256)
                    SELECT operation_id,?,? FROM main.sim_cross_slot_commit
                    WHERE operation_id=? AND journal_sha256=?""",
                    (interval_seconds, _schedule_digest(digest, interval_seconds), row["operation_id"], digest))
                connection.commit()
                began = False
    except Exception:
        pass  # Observational evidence cannot authorize or veto the committed slot.
    finally:
        try:
            if began:
                connection.rollback()
            if timeout is not None:
                connection.execute(f"PRAGMA busy_timeout={timeout}")
        except Exception as exc:
            from core.database import _discard_feature_connection_db

            _discard_feature_connection_db(connection, exc)


def _retention_commit_floor(row):
    from trading.cross_rebalance_journal import _progress

    if row["plan"]["version"] == 3:
        return _progress(row["progress_json"])["legs"].get("retention_slot_commit_floor_ms")
    return None


def _publish_retention_receipts(connection, row, observed_upper):
    """Publish against the exact committed row and preserve earlier measured receipts."""
    from sqlite3 import Error
    from core.database import _discard_feature_connection_db
    from trading.cross_sim_slot_ranking import frozen_research_rank, read_slot_rank, stage_slot_rank

    lower = _retention_commit_floor(row)
    if type(lower) is not int or not 0 < lower <= observed_upper <= 253402300799000:
        return
    ranking = frozen_research_rank(row["plan"])
    interval = row["plan"]["sim_retention"]["schedule_seconds"]
    timeout = None
    try:
        timeout = int(connection.execute("PRAGMA busy_timeout").fetchone()[0])
        connection.execute("PRAGMA busy_timeout=0")
        with connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("""INSERT INTO main.sim_cross_slot_commit
                (operation_id,journal_sha256,lower_ms,upper_ms)
                SELECT operation_id,?,?,? FROM main.cross_rebalance_operations
                WHERE operation_id=? AND revision=? AND phase='COMMITTED' AND scope=? AND owner_nonce=?
                  AND plan_sha256=? AND target_risk=? AND progress_json=?
                ON CONFLICT(operation_id) DO NOTHING""",
                (_digest(row, lower, observed_upper), lower, observed_upper, *(row[key] for key in (
                    "operation_id", "revision", "scope", "owner_nonce", "plan_sha256", "target_risk", "progress_json"))))
        receipt = read_slot_commit(connection, row)
        if receipt is None:
            return
        if ranking:
            try:
                with connection:
                    connection.execute("BEGIN IMMEDIATE")
                    if read_slot_rank(connection, row, receipt) is None:
                        stage_slot_rank(connection, row, ranking, receipt[2])
            except (Error, ValueError):
                pass
        if interval is not None:
            _slot_schedule(row, interval, receipt[1])
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute("""INSERT INTO main.sim_cross_slot_schedule
                    (operation_id,interval_seconds,proof_sha256) VALUES (?,?,?)
                    ON CONFLICT(operation_id) DO NOTHING""",
                    (row["operation_id"], interval, _schedule_digest(receipt[2], interval)))
    except (Error, ValueError):
        pass  # This transaction is separate from the trade journal commit and may be retried.
    finally:
        try:
            if timeout is not None:
                connection.execute(f"PRAGMA busy_timeout={timeout}")
        except Exception as exc:
            _discard_feature_connection_db(connection, exc)


def read_slot_commit(connection, row):
    records = connection.execute("""SELECT
        CASE WHEN length(CAST(journal_sha256 AS BLOB))=64 THEN journal_sha256 END,
        CASE WHEN typeof(lower_ms)='integer' THEN lower_ms END,
        CASE WHEN typeof(upper_ms)='integer' THEN upper_ms END
        FROM main.sim_cross_slot_commit WHERE operation_id=? LIMIT 2""", (row["operation_id"],)).fetchall()
    if not records:
        return None
    if len(records) != 1:
        raise ValueError("duplicate CROSS SIM slot commit witness")
    digest, lower, upper = records[0]
    floor = _retention_commit_floor(row)
    requires_floor = row["plan"].get("sim_retention", {}).get("receipt_floor_required") is True
    if (type(lower) is not int or type(upper) is not int
            or not 0 < lower <= upper <= 253402300799000
            or ((requires_floor or floor is not None) and (type(floor) is not int or floor != lower))
            or digest != _digest(row, lower, upper)):
        raise ValueError("invalid CROSS SIM slot commit witness")
    return lower, upper, digest


def read_slot_schedule(connection, row, receipt):
    witnessed = _read_slot_schedule(connection, row, receipt)
    return witnessed[0] if witnessed is not None else None


def _read_slot_schedule(connection, row, receipt):
    records = connection.execute("""SELECT
        CASE WHEN typeof(interval_seconds)='integer' THEN interval_seconds END,
        CASE WHEN length(CAST(proof_sha256 AS BLOB))=64 THEN proof_sha256 END
        FROM main.sim_cross_slot_schedule WHERE operation_id=? LIMIT 2""", (row["operation_id"],)).fetchall()
    if not records:
        return None
    if len(records) != 1:
        raise ValueError("duplicate CROSS SIM slot schedule witness")
    interval_seconds, digest = records[0]
    if row["plan"]["version"] == 3 and interval_seconds != row["plan"]["sim_retention"]["schedule_seconds"]:
        raise ValueError("CROSS SIM slot schedule differs from frozen plan")
    bounds = _slot_schedule(row, interval_seconds, receipt[1])
    if digest != _schedule_digest(receipt[2], interval_seconds):
        raise ValueError("CROSS SIM slot schedule has no matching commit")
    return bounds, digest


def _availability_digest(digest, observed_by):
    return sha256(f"{digest}:{observed_by}".encode("ascii")).hexdigest()


def _recover_retention_receipts(connection, scope, owner, limit):
    from trading.cross_rebalance_journal import read_operation

    cursor = _RETENTION_SCAN.cursor if getattr(_RETENTION_SCAN, "owner", None) == owner else 0
    rank_supported = slot_witness_schema_gap(connection, "sim_cross_slot_rank", {"operation_id"}, "retention") is None
    cadence_supported = slot_witness_schema_gap(connection, "sim_cross_slot_schedule", {"operation_id"}, "retention") is None
    rank_join = "LEFT JOIN main.sim_cross_slot_rank r ON r.operation_id=scan.operation_id" if rank_supported else ""
    cadence_join = "LEFT JOIN main.sim_cross_slot_schedule s ON s.operation_id=scan.operation_id" if cadence_supported else ""
    rank_due = "r.operation_id IS NULL AND instr(o.plan_json, '\"rank_json\":null')=0" if rank_supported else "0"
    cadence_due = "s.operation_id IS NULL AND instr(o.plan_json, '\"schedule_seconds\":null')=0" if cadence_supported else "0"
    rows = connection.execute(f"""WITH scan AS MATERIALIZED (
            SELECT rowid, operation_id FROM main.cross_rebalance_operations
            WHERE rowid>? ORDER BY rowid LIMIT ?)
        SELECT scan.rowid, CASE WHEN o.scope=? AND o.phase='COMMITTED'
            AND instr(o.progress_json, '"retention_slot_commit_floor_ms":')>0
            AND (t.operation_id IS NULL OR ({rank_due}) OR ({cadence_due}))
            THEN o.operation_id END
        FROM scan JOIN main.cross_rebalance_operations o ON o.rowid=scan.rowid
        LEFT JOIN main.sim_cross_slot_commit t ON t.operation_id=scan.operation_id
        {rank_join}
        {cadence_join}
        ORDER BY scan.rowid""", (cursor, _SCAN_WINDOW, scope)).fetchall()
    selected = [(index, identity) for index, identity in rows if identity is not None][:limit]
    if len(selected) == limit:
        next_cursor = selected[-1][0]
    else:
        next_cursor = rows[-1][0] if len(rows) == _SCAN_WINDOW else 0
    _RETENTION_SCAN.owner, _RETENTION_SCAN.cursor = owner, next_cursor
    for _, identity in selected:
        try:
            row = read_operation(connection, identity)
            if row is None or row["phase"] != "COMMITTED" or row["scope"] != scope or row["plan"]["version"] != 3:
                continue
            observed = sample_slot_clock()
            if observed is not None:
                _publish_retention_receipts(connection, row, observed[1])
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
            pass


def acknowledge_slot_commits(*, limit):
    """Witness a bounded batch of already durable receipts on the existing worker."""
    from core import database, paths
    from trading import cross_rebalance_journal as journal, execution_quality
    from trading.cross_rebalance_evidence import risk_scope
    from trading.cross_sim_slot_ranking import read_slot_rank

    caller = sys._getframe(1)
    if (caller.f_code not in (execution_quality.process_due_tca_markouts.__code__,
                              execution_quality.run_tca_markout_worker.__code__)
            or caller.f_globals is not vars(execution_quality)
            or caller.f_locals.get("family") != "futures"):
        return
    venue = getattr(caller.f_locals.get("exchange"), "id", None)
    requested = caller.f_locals.get("sim_swap_venue")
    if type(venue) is not str or (requested is not None and venue != requested):
        return
    scope = risk_scope(simulation=True, exchange_id=venue)
    connection = getattr(database._conn_local, "conn", None)
    if connection is None or connection.in_transaction:
        return
    timeout, began = None, False
    owner = (str(database.DB_PATH), scope)
    cursor = _SLOT_SCAN.cursor if getattr(_SLOT_SCAN, "owner", None) == owner else 0
    batch_size = min(5, max(1, limit))
    try:
        timeout = int(connection.execute("PRAGMA busy_timeout").fetchone()[0])
        connection.execute("PRAGMA busy_timeout=0")
        if (paths._RESEARCH is not None and slot_witness_schema_gap(
                connection, "sim_cross_slot_commit", {"operation_id"}, "retention") is None):
            _recover_retention_receipts(connection, scope, owner, batch_size)
        connection.execute("BEGIN")
        began = True
        rank_supported = (
            slot_witness_schema_gap(connection, "sim_cross_slot_rank",
                                   {"operation_id", "ranking_json", "proof_sha256"}, "slot_ranking") is None
            and slot_witness_schema_gap(connection, "sim_cross_slot_rank_availability",
                {"operation_id", "available_by_ms", "proof_sha256"}, "ranking_availability") is None
        )
        rank_due = "r.operation_id IS NOT NULL AND ra.operation_id IS NULL" if rank_supported else "0"
        rank_join = """
            LEFT JOIN main.sim_cross_slot_rank r ON r.operation_id=t.operation_id
            LEFT JOIN main.sim_cross_slot_rank_availability ra ON ra.operation_id=t.operation_id
        """ if rank_supported else ""
        schedule_supported = (
            slot_witness_schema_gap(connection, "sim_cross_slot_schedule",
                {"operation_id", "interval_seconds", "proof_sha256"}, "slot_schedule") is None
            and slot_witness_schema_gap(connection, "sim_cross_slot_schedule_availability",
                {"operation_id", "available_by_ms", "proof_sha256"}, "slot_schedule_availability") is None
        )
        schedule_due = """
            EXISTS (SELECT 1 FROM main.sim_cross_slot_schedule s WHERE s.operation_id=t.operation_id)
            AND NOT EXISTS (SELECT 1 FROM main.sim_cross_slot_schedule_availability sa
                            WHERE sa.operation_id=t.operation_id)
        """ if schedule_supported else "0"
        rows = connection.execute(f"""WITH scan AS MATERIALIZED (
                SELECT rowid,operation_id FROM main.sim_cross_slot_commit
                WHERE rowid>? ORDER BY rowid LIMIT ?)
            SELECT t.rowid, CASE WHEN o.scope=? AND o.phase='COMMITTED'
                         AND (a.operation_id IS NULL OR ({rank_due}) OR ({schedule_due}))
                        AND length(CAST(t.operation_id AS BLOB))=32 THEN t.operation_id END,
                    a.operation_id IS NULL, ({rank_due}), ({schedule_due})
            FROM scan t LEFT JOIN main.cross_rebalance_operations o ON o.operation_id=t.operation_id
            LEFT JOIN main.sim_cross_slot_commit_availability a ON a.operation_id=t.operation_id
            {rank_join}
            ORDER BY t.rowid""", (cursor, _SCAN_WINDOW, scope)).fetchall()
        selected = [row for row in rows if row[1] is not None][:batch_size]
        # Walk past invalid or not yet attestable rows so they cannot starve
        # later valid receipts. A later full pass can revisit those rows.
        if len(selected) == batch_size:
            next_cursor = selected[-1][0]
        elif len(rows) == _SCAN_WINDOW:
            next_cursor = rows[-1][0]
        else:
            next_cursor = 0
        receipts = []
        schedules = []
        for _, identity, need_time, need_rank, need_schedule in selected:
            try:
                row = journal.read_operation(connection, identity)
                if row is None or row["phase"] != "COMMITTED" or row["scope"] != scope:
                    continue
                receipt = read_slot_commit(connection, row)
            except (ValueError, TypeError, KeyError, OverflowError):
                continue
            if receipt is None:
                continue
            rank = None
            if need_rank:
                try:
                    rank = read_slot_rank(connection, row, receipt)
                except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
                    pass
            if need_time or rank is not None:
                receipts.append((identity, receipt, need_time, rank))
            if need_schedule:
                try:
                    schedule = _read_slot_schedule(connection, row, receipt)
                    if schedule is not None:
                        schedules.append((identity, receipt[1], schedule[1]))
                except (ValueError, TypeError, KeyError, OverflowError):
                    pass
        observed = sample_slot_clock() if receipts or schedules else None
        if observed is None:
            _SLOT_SCAN.owner, _SLOT_SCAN.cursor = owner, next_cursor
            return
        by = observed[1]

        def append_observations(sql, bindings):
            # A rejected insert can be retried without losing other slots in the batch.
            for params in bindings:
                database._stage_feature_savepoint_db(connection, lambda: connection.execute(sql, params).close())

        append_observations("""INSERT INTO main.sim_cross_slot_commit_availability
            (operation_id,available_by_ms,proof_sha256) VALUES (?,?,?)""",
            ((identity, by, _availability_digest(receipt[2], by))
             for identity, receipt, need_time, _ in receipts if need_time and by >= receipt[1]))
        append_observations("""INSERT INTO main.sim_cross_slot_rank_availability
            (operation_id,available_by_ms,proof_sha256) VALUES (?,?,?)""",
            ((identity, by, _availability_digest(rank.digest, by))
             for identity, receipt, _, rank in receipts if rank is not None and by >= receipt[1]))
        connection.commit()
        began = False
        _SLOT_SCAN.owner, _SLOT_SCAN.cursor = owner, next_cursor
        if schedules:
            # Isolate the new witness from the existing time and rank ACKs,
            # including when a trigger rolls back the schedule transaction.
            connection.execute("BEGIN IMMEDIATE")
            began = True
            append_observations("""INSERT INTO main.sim_cross_slot_schedule_availability
                (operation_id,available_by_ms,proof_sha256)
                SELECT operation_id,?,? FROM main.sim_cross_slot_schedule
                WHERE operation_id=? AND proof_sha256=?
                ON CONFLICT(operation_id) DO NOTHING""",
                ((by, _availability_digest(digest, by), identity, digest)
                 for identity, commit_upper, digest in schedules if by >= commit_upper))
            connection.commit()
            began = False
    finally:
        database._finish_feature_transaction_db(connection, began, timeout)


def read_slot_availability(connection, identity, receipt):
    return _read_availability(connection, identity, receipt[1], receipt[2], "sim_cross_slot_commit_availability")


def read_slot_rank_availability(connection, identity, receipt, ranking):
    return _read_availability(connection, identity, receipt[1], ranking.digest, "sim_cross_slot_rank_availability")


def read_slot_schedule_availability(connection, identity, receipt, schedule):
    start, end = schedule
    digest = _schedule_digest(receipt[2], (end - start) // 1000)
    return _read_availability(connection, identity, receipt[1], digest, "sim_cross_slot_schedule_availability")


def _read_availability(connection, identity, lower_bound, predecessor_digest, table):
    rows = connection.execute(f"""SELECT
        CASE WHEN typeof(available_by_ms)='integer' THEN available_by_ms END,
        CASE WHEN length(CAST(proof_sha256 AS BLOB))=64 THEN proof_sha256 END
        FROM main.{table} WHERE operation_id=? LIMIT 2""",
        (identity,)).fetchall()
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError("duplicate CROSS SIM slot availability witness")
    by, digest = rows[0]
    if (type(by) is not int or not lower_bound <= by <= 253402300799000
            or digest != _availability_digest(predecessor_digest, by)):
        raise ValueError("invalid CROSS SIM slot availability witness")
    return by
