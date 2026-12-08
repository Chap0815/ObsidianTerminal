"""Same-process advisory export of genuine original SIM training DATA.

Receipt paths select fresh private read snapshots; subjects, their cash
connections and closed owner services remain the original caller's objects.
The job and saved review do not issue a training or serving capability.
"""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import threading
import time

def _note(error, text):
    try:
        BaseException.add_note(error, text)
    except BaseException:
        pass


class SIMJobInterrupted(Exception):
    """Cooperative research cancellation; never inject across a worker/fitter."""


def _checkpoint(checkpoint):
    if checkpoint is not None:
        checkpoint()


class SIMJobCleanupError(RuntimeError):
    """Explicitly retained own resources; the original exception is __cause__."""
    def __init__(self, connections, job):
        super().__init__('original SIM owned cleanup is unconfirmed')
        self._connections = list(connections)
        self._job = job
        self._pid = os.getpid()
        self._thread = threading.get_ident()

    def drain(self):
        """Retry only our retained closes; release the job lease last."""
        if (self._pid, self._thread) != (os.getpid(), threading.get_ident()):
            raise ValueError('same-actor retained SIM cleanup required')
        errors = []
        for conn in tuple(self._connections):
            error, retained = _release(conn)
            if not retained:
                self._connections.remove(conn)
            if error is not None:
                errors.append(error)
        if not self._connections and self._job is not None:
            try:
                if self._job.close() is not True:
                    raise ValueError('SIM job lease close unconfirmed')
                self._job = None
            except BaseException as error:
                errors.append(error)
        if errors:
            for error in errors[1:]:
                _note(errors[0], 'Additional SIM cleanup: ' + type(error).__name__)
            raise errors[0]
        return not self._connections and self._job is None

def _paths(receipt_paths, output, ui_status_root, registry_root, *, allow_unwritten=False):
    from trading.file_paths import checked_path, io_path
    if type(receipt_paths) not in (tuple, list) or not 1 <= len(receipt_paths) <= 128:
        raise ValueError('1..128 explicit original receipt paths required')
    paths = tuple(checked_path(p, label='original SIM receipt') for p in receipt_paths)
    present = []
    identities = []
    for path in paths:
        try:
            value = io_path(path).stat()
        except FileNotFoundError:
            if not allow_unwritten:
                raise
            continue  # The SPOT closure context independently anchors any unwritten partition.
        if not stat.S_ISREG(value.st_mode) or value.st_nlink != 1:
            raise ValueError('regular unaliased original SIM receipt required')
        present.append(path)
        identities.append((value.st_dev, value.st_ino))
    if len(set(identities)) != len(identities):
        raise ValueError('original SIM receipt identity repeats')
    output = checked_path(output, label='original SIM export')
    workspace = Path(__file__).resolve().parents[1]
    if output == workspace or workspace in output.parents:
        raise ValueError('original SIM export must be outside repository')
    if io_path(output).exists():
        raise FileExistsError('original SIM export must be fresh')
    if any(output == path or output in path.parents or path in output.parents for path in paths):
        raise ValueError('original SIM export overlaps receipt evidence')
    if registry_root is not None:
        registry = checked_path(registry_root, label='original SIM registry')
        if output == registry or output in registry.parents or registry in output.parents:
            raise ValueError('original SIM export overlaps registry')
        if any(path == registry or registry in path.parents or path in registry.parents for path in paths):
            raise ValueError('original SIM receipt overlaps registry')
    if ui_status_root is not None:
        ui = checked_path(ui_status_root, label='original SIM status root')
        data = ui / 'data'
        if output == data or output in data.parents or data in output.parents:
            raise ValueError('original SIM export overlaps status data')
        if any(path == data or data in path.parents or path in data.parents for path in paths):
            raise ValueError('original SIM receipt overlaps status data')
        if registry_root is not None and (registry == data or registry in data.parents or data in registry.parents):
            raise ValueError('original SIM registry overlaps status data')
    return tuple(present), output, tuple(identities)


def _check_receipts(paths, identities):
    from trading.file_paths import checked_path, io_path
    for path, identity in zip(paths, identities, strict=True):
        actual = io_path(checked_path(path, label='original SIM receipt')).stat()
        if (not stat.S_ISREG(actual.st_mode) or actual.st_nlink != 1
                or (actual.st_dev, actual.st_ino) != identity):
            raise ValueError('original SIM receipt replaced during read')


def _campaign_export_sources():
    workspace = Path(__file__).resolve().parents[1]
    paths = ('trading/original_spot_sim_training_job.py', 'trading/native_spot_data_publication.py')
    return {name: hashlib.sha256((workspace / name).read_bytes()).hexdigest() for name in paths}


def _campaign_manifest_bytes(value):
    """Keep canonical batch bytes within the original report-manifest budget."""
    from tools.simulation_workspace import MANIFEST_MAX_BYTES

    encoder = json.JSONEncoder(sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    result = bytearray()
    for chunk in encoder.iterencode(value):
        encoded = chunk.encode('utf-8')
        if len(encoded) > MANIFEST_MAX_BYTES - len(result):
            raise ValueError('original SIM campaign DATA byte budget exceeded')
        result.extend(encoded)
    return bytes(result)


def _publish_sim_campaign_export(output, exports, *, deadline, checkpoint, sources):
    from tempfile import TemporaryDirectory
    from sqlite_safety import remaining_sqlite_timeout
    from tools.original_futrend_train import _export_digest
    from tools.simulation_workspace import _atomic_write, _fsync_directory, _mkdir_with_parent_fsync
    from trading.file_paths import checked_path, io_path

    _mkdir_with_parent_fsync(output.parent)
    with TemporaryDirectory(prefix='.spot-campaign-', dir=io_path(output.parent)) as path:
        stage = checked_path(path, label='original SIM campaign staging')
        for name, raw in exports.items():
            _checkpoint(checkpoint)
            remaining_sqlite_timeout(deadline)
            _atomic_write(stage / name, raw, existing='veto')
        staged_sha = _export_digest(stage, exports)
        _checkpoint(checkpoint)
        remaining_sqlite_timeout(deadline)
        if _campaign_export_sources() != sources:
            raise ValueError('original campaign export source changed')
        output = checked_path(output, label='original SIM campaign publication')
        if io_path(output).exists():
            raise FileExistsError('original SIM export must be fresh')
        os.rename(io_path(stage), io_path(output))
        _fsync_directory(output.parent)
    export_sha = _export_digest(output, exports)
    if export_sha != staged_sha:
        raise ValueError('original campaign export differs from its staged bytes')
    return export_sha


def _release(connection):
    """Close only our private handle, preserving a rollback failure."""
    primary = None
    try:
        if connection.in_transaction:
            connection.rollback()
        if connection.in_transaction:
            raise ValueError('original SIM private read rollback unconfirmed')
    except BaseException as error:
        primary = error
    retained = False
    try:
        if connection.close() is not None:
            raise ValueError('private receipt close unconfirmed')
    except BaseException as error:
        retained = True
        if primary is None:
            primary = error
        else:
            _note(primary, 'Private receipt close: ' + type(error).__name__)
    return primary, retained


@contextmanager
def _private_receipts(paths, deadline, cleanup):
    from sqlite_safety import harden_sqlite_connection, remaining_sqlite_timeout
    connections = []
    primary = None
    try:
        for path in paths:
            remaining_sqlite_timeout(deadline)
            conn = sqlite3.connect(path.as_uri() + '?mode=ro&cache=private',
                uri=True, timeout=remaining_sqlite_timeout(deadline))
            connections.append(conn)
            harden_sqlite_connection(conn, close_on_failure=False)
            conn.execute('PRAGMA query_only=ON').close()
            cursor = conn.execute('PRAGMA query_only')
            try:
                if cursor.fetchone()[0] != 1:
                    raise ValueError('private SIM receipt must be query-only')
            finally:
                cursor.close()
            cursor = conn.execute('PRAGMA read_uncommitted')
            try:
                if cursor.fetchone()[0] != 0:
                    raise ValueError('private SIM receipt cannot use uncommitted data')
            finally:
                cursor.close()
            conn.execute('BEGIN').close()
            cursor = conn.execute('SELECT count(*) FROM main.sqlite_schema')
            try:
                cursor.fetchone()
            finally:
                cursor.close()
        yield tuple(connections)
    except BaseException as error:
        primary = error
        raise
    finally:
        errors = []
        for conn in reversed(connections):
            error, retained = _release(conn)
            if retained:
                cleanup['connections'].append(conn)
            if error is not None:
                errors.append(error)
        if errors:
            if cleanup['connections']:
                cause = primary if primary is not None else errors[0]
                pending = SIMJobCleanupError(cleanup['connections'], cleanup['job'])
                cleanup['pending'] = pending
                for error in errors:
                    _note(pending, 'Private receipt cleanup: ' + type(error).__name__)
                raise pending from cause
            if primary is not None:
                for error in errors:
                    _note(primary, 'Private receipt cleanup: ' + type(error).__name__)
            else:
                for error in errors[1:]:
                    _note(errors[0], 'Additional receipt cleanup: ' + type(error).__name__)
                raise errors[0]


@contextmanager
def _original_sim_input_context(receipt_paths, subjects, scope, closed_owner_services):
    yield dict(receipt_paths=receipt_paths, subjects=subjects, scope=scope,
        closed_owner_services=closed_owner_services)


@contextmanager
def _original_trend_sim_input_context(host, connection, journal_capability,
        owner_journal_capability, as_of_ms, deadline):
    from trading.original_trend_worker_capture import OriginalTrendSimClosedSourceRead
    from trading.original_trend_sim_training_inputs import select_original_trend_sim_training_inputs
    with OriginalTrendSimClosedSourceRead(host, connection=connection,
            journal_capability=journal_capability, as_of_ms=as_of_ms) as receiver:
        yield select_original_trend_sim_training_inputs(receiver,
            owner_journal_capability=owner_journal_capability, deadline=deadline)


@contextmanager
def _original_spot_sim_worker_input_context(host, connection, journal_capability, as_of_ms, deadline):
    from trading.original_trend_worker_capture import OriginalSpotSimClosedSourceRead
    from trading.original_trend_sim_training_inputs import select_original_spot_sim_corpus_inputs

    with OriginalSpotSimClosedSourceRead(host, connection=connection,
            journal_capability=journal_capability, as_of_ms=as_of_ms) as receiver:
        selection = select_original_spot_sim_corpus_inputs(receiver, deadline=deadline)
        yield dict(selection, spot_worker=True)


def run_original_spot_sim_worker_corpus_job(host, *, connection, journal_capability,
        as_of_ms, deadline, output, ui_status_root, checkpoint=None):
    """Export a corpus-only report and the two original SPOT receipt partitions."""
    return _run_original_spot_sim_training_job(
        _original_spot_sim_worker_input_context(host, connection, journal_capability, as_of_ms, deadline),
        as_of_ms=as_of_ms, deadline=deadline, output=output, ui_status_root=ui_status_root,
        checkpoint=checkpoint, export_campaign_data=True)


def run_original_spot_sim_training_job(receipt_paths, *, subjects, scope, as_of_ms,
        deadline, output, ui_status_root, closed_owner_services=(), fit=False,
        min_train=1000, test_size=200, purge_seconds=691200., ridge=1.,
        calibration_fraction=.20, min_calibration=30, registry_root=None,
        trial_id=None, raw_policy_sha256=None, native_training_qualification_callback=None,
        checkpoint=None, export_campaign_data=False):
    """Run the original trainer once; publish its report as advisory DATA."""
    return _run_original_spot_sim_training_job(
        _original_sim_input_context(receipt_paths, subjects, scope, closed_owner_services),
        as_of_ms=as_of_ms, deadline=deadline, output=output, ui_status_root=ui_status_root,
        fit=fit, min_train=min_train, test_size=test_size, purge_seconds=purge_seconds,
        ridge=ridge, calibration_fraction=calibration_fraction, min_calibration=min_calibration,
        registry_root=registry_root, trial_id=trial_id, raw_policy_sha256=raw_policy_sha256,
        native_training_qualification_callback=native_training_qualification_callback, checkpoint=checkpoint,
        export_campaign_data=export_campaign_data)


def run_original_trend_sim_training_job(host, *, connection, journal_capability,
        owner_journal_capability, as_of_ms,
        deadline, output, ui_status_root, fit=False,
        min_train=1000, test_size=200, purge_seconds=691200., ridge=1.,
        calibration_fraction=.20, min_calibration=30, registry_root=None,
        trial_id=None, raw_policy_sha256=None, native_training_qualification_callback=None,
        checkpoint=None, export_campaign_data=False):
    """Train from the genuine Main closed-source scope; export after its exit."""
    return _run_original_spot_sim_training_job(
        _original_trend_sim_input_context(host, connection, journal_capability,
            owner_journal_capability, as_of_ms, deadline),
        as_of_ms=as_of_ms, deadline=deadline, output=output, ui_status_root=ui_status_root,
        fit=fit, min_train=min_train, test_size=test_size, purge_seconds=purge_seconds,
        ridge=ridge, calibration_fraction=calibration_fraction, min_calibration=min_calibration,
        registry_root=registry_root, trial_id=trial_id, raw_policy_sha256=raw_policy_sha256,
        native_training_qualification_callback=native_training_qualification_callback, checkpoint=checkpoint,
        export_campaign_data=export_campaign_data)


def _run_original_spot_sim_training_job(input_context, *, as_of_ms,
        deadline, output, ui_status_root, fit=False,
        min_train=1000, test_size=200, purge_seconds=691200., ridge=1.,
        calibration_fraction=.20, min_calibration=30, registry_root=None,
        trial_id=None, raw_policy_sha256=None, native_training_qualification_callback=None,
        checkpoint=None, export_campaign_data=False):
    """Shared pipeline; only the input scope differs between original callers."""
    from sqlite_safety import remaining_sqlite_timeout
    from trading.file_paths import io_path
    from trading.original_spot_sim_training import train_original_spot_sim, _sources
    from trading.capture_training_jobs import (JOIN_SECONDS, CaptureTrainingJobBusy, start_capture_training_job,
        validate_original_training_status_root)
    from tools.original_futrend_train import _export_digest
    from tools.simulation_workspace import _atomic_write

    if checkpoint is not None and not callable(checkpoint):
        raise TypeError('optional cooperative checkpoint must be callable')
    _checkpoint(checkpoint)
    remaining_sqlite_timeout(deadline)
    if type(fit) is not bool:
        raise ValueError('explicit SIM fit mode required')
    if type(export_campaign_data) is not bool or (export_campaign_data and fit):
        raise ValueError('explicit corpus-only campaign DATA export required')
    job = None
    status_published = review_published = False
    ui_export_sha = None
    primary = None
    campaigns = None
    campaign_sources = _campaign_export_sources() if export_campaign_data else None
    cleanup = dict(connections=[], job=None, pending=None)
    try:
        _checkpoint(checkpoint)
        with input_context as selection:
            receipt_paths = selection['receipt_paths']
            subjects = selection['subjects']
            scope = selection['scope']
            closed_owner_services = selection['closed_owner_services']
            spot_worker = selection.get('spot_worker') is True
            if export_campaign_data and (scope.get('bot') not in ('SPOT', 'TREND') or scope.get('mode') != 'SIM'
                    or type(closed_owner_services) is not tuple
                    or (spot_worker and (scope['bot'] != 'SPOT' or len(closed_owner_services) != 2))
                    or (not spot_worker and not 1 <= len(closed_owner_services) <= (6 if scope['bot'] == 'TREND' else 1))
                    or any(service.scope != scope for service in closed_owner_services)):
                raise ValueError('campaign DATA export requires original closed SIM owners')
            worker_export = export_campaign_data and len(closed_owner_services) > 1
            paths, output, identities = _paths(receipt_paths, output, ui_status_root, registry_root,
                allow_unwritten=spot_worker)
            sources = _sources()
            if ui_status_root is not None:
                try:
                    root = validate_original_training_status_root(ui_status_root, segments=receipt_paths,
                        output=output, registry_root=registry_root)
                    job = start_capture_training_job(root, mode='fit' if fit else 'corpus')
                except CaptureTrainingJobBusy:
                    raise
                except Exception:
                    job = None  # Advisory status cannot replace the original operation.
            cleanup['job'] = job
            # The private context releases only handles created here. Original
            # subject/owner connections remain with the original caller.
            with _private_receipts(paths, deadline, cleanup) as connections:
                _check_receipts(paths, identities)
                _checkpoint(checkpoint)
                report = train_original_spot_sim(connections, subjects=subjects, scope=scope,
                    as_of_ms=as_of_ms, deadline=deadline, closed_owner_services=closed_owner_services,
                    fit=fit, min_train=min_train, test_size=test_size, purge_seconds=purge_seconds,
                    ridge=ridge, calibration_fraction=calibration_fraction, min_calibration=min_calibration,
                    registry_root=registry_root, trial_id=trial_id, raw_policy_sha256=raw_policy_sha256,
                    native_training_qualification_callback=native_training_qualification_callback)
                if export_campaign_data:
                    from trading.native_spot_data_publication import (
                        collect_closed_same_actor_sim_campaigns_data, collect_closed_spot_sim_worker_campaigns_data,
                        collect_closed_trend_sim_campaigns_data,
                    )
                    _checkpoint(checkpoint)
                    projections = report['corpus']['campaign_projections']
                    if worker_export:
                        collect = (collect_closed_spot_sim_worker_campaigns_data if spot_worker
                                   else collect_closed_trend_sim_campaigns_data)
                        if projections or not spot_worker:
                            selected = {projection['entry_id'] for projection in projections}
                            qualified = (tuple(subject for subject in subjects if subject['entry_id'] in selected)
                                         if spot_worker else subjects)
                            campaigns = collect(services=closed_owner_services,
                                subjects=qualified, projections=projections, scope=scope, receipt_paths=paths,
                                deadline=deadline, checkpoint=checkpoint)
                    else:
                        campaigns = collect_closed_same_actor_sim_campaigns_data(connections,
                            service=closed_owner_services[0], subjects=subjects, as_of_ms=as_of_ms,
                            deadline=deadline, raw_policy_sha256=raw_policy_sha256, checkpoint=checkpoint)
                    expected = {item['entry_id']: item for item in projections}
                    if {item['projection']['entry_id']: item['projection'] for item in (campaigns or ())} != expected:
                        raise ValueError('campaign DATA differs from the original job corpus')
                _check_receipts(paths, identities)
                if _sources() != sources or report['sources'] != sources:
                    raise ValueError('original SIM source changed before export')
                remaining_sqlite_timeout(deadline)
        # The closed-source context has completed its genuine POST even on cancellation.
        _checkpoint(checkpoint)
        # All own private read handles must be closed before any export ACK.
        _check_receipts(paths, identities)
        if _sources() != sources:
            raise ValueError('original SIM source changed after private read cleanup')
        remaining_sqlite_timeout(deadline)
        encoded = json.dumps(report, sort_keys=True, ensure_ascii=False, allow_nan=False).encode('utf8')
        if len(encoded) > 16 * 1024 * 1024:
            raise ValueError('original SIM report byte budget exceeded')
        report_sha = hashlib.sha256(encoded).hexdigest()
        campaign_bytes = None
        if campaigns is not None:
            version = 3 if worker_export else 2
            kind = f"closed_{scope['bot'].lower()}_sim_campaign_batch_data_v{version}"
            campaign_bytes = _campaign_manifest_bytes(dict(kind=kind,
                schema_version=version, report_sha256=report_sha, source_pins=campaign_sources,
                campaigns=list(campaigns)))
        if job is not None:
            try:
                job.stage_exporting()
            except Exception:
                pass
        _checkpoint(checkpoint)
        report_path = output / 'original_spot_sim.report.json'
        if campaign_bytes is None:
            if spot_worker:
                export_sha = _publish_sim_campaign_export(
                    output, {report_path.name: encoded}, deadline=deadline, checkpoint=checkpoint,
                    sources=campaign_sources)
            else:
                io_path(output).mkdir(parents=True, exist_ok=False)
                _atomic_write(report_path, encoded, existing='veto')
                export_sha = _export_digest(output, {report_path.name: encoded})
        else:
            campaign_path = output / 'original_spot_sim.campaigns.json'
            export_sha = _publish_sim_campaign_export(
                output, {report_path.name: encoded, campaign_path.name: campaign_bytes},
                deadline=deadline, checkpoint=checkpoint, sources=campaign_sources)
        remaining_sqlite_timeout(deadline)
        _checkpoint(checkpoint)  # Before export ACK, outside advisory exception suppression.
        if job is not None:
            try:
                training_state = {'corpus_only': 'not_requested', 'fit_unready': 'not_ready',
                    'fitted': 'fitted'}[report['state']]
                job.commit_export(training_state=training_state, report_sha256=report_sha,
                    export_sha256=export_sha, accepted_campaigns=report['corpus']['modeled_campaign_rows'])
                remaining = deadline - time.monotonic()
                if remaining > 0 and job.wait_for_export_commit(timeout=min(JOIN_SECONDS, remaining)):
                    ui_export_sha = export_sha
            except Exception:
                pass
            if ui_export_sha is not None:
                _checkpoint(checkpoint)  # Before saved review publication.
                try:
                    from trading.model_review_status import build_original_model_review
                    from trading.training_status import publish_model_review_ui_status
                    review = build_original_model_review(report, report_sha256=report_sha)
                    publish_model_review_ui_status(ui_status_root, review=review)
                    review_published = True
                except Exception:
                    pass
    except BaseException as error:
        primary = error
        if job is not None:
            try:
                original = error.__cause__ if isinstance(error, SIMJobCleanupError) else error
                job.fail(interrupted=isinstance(original, SIMJobInterrupted)
                    or not isinstance(original, Exception))
            except BaseException as cleanup_error:
                _note(error, 'Advisory job failure publication: ' + type(cleanup_error).__name__)
        raise
    finally:
        if job is not None and cleanup['pending'] is None:
            try:
                status_published = job.close()
                if status_published is not True:
                    raise ValueError('SIM job lease close unconfirmed')
            except BaseException as error:
                pending = SIMJobCleanupError((), job)
                _note(pending, 'Advisory job close: ' + type(error).__name__)
                raise pending from (primary if primary is not None else error)
    result = dict(report=report, report_path=str(report_path), report_sha256=report_sha,
        export_sha256=export_sha, ui_export_sha256=ui_export_sha,
        status_published=status_published, model_review_published=review_published,
        cleanup_ticket=None)
    if campaign_bytes is not None:
        result.update(campaign_data_path=str(campaign_path),
            campaign_data_sha256=hashlib.sha256(campaign_bytes).hexdigest())
    return result
