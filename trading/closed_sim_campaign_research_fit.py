"""Original grouped evaluation of verified, persisted SIM campaign DATA."""

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import math
from pathlib import Path

from core.paths import DB_PATH
from sqlite_safety import remaining_sqlite_timeout
from tools.simulation_workspace import register_planned_trial, validate_trial_registry_options
from trading.closed_spot_sim_campaign_reader import read_closed_sim_campaign_fit_data
from trading.expectancy_training import (
    CalibrationDataUnavailableError,
    GROUPED_UTC_DAY_POLICY,
    expanding_walk_forward_fit,
    normalize_calibration_controls,
    normalize_walk_forward_sizes,
)
from trading.file_paths import checked_path, io_path
from trading.original_persistence_receipts import digest
from trading.original_spot_sim_training import _plain, _sources
from trading.original_spot_sim_training_job import _campaign_manifest_bytes


def _research_sources():
    root = Path(__file__).resolve().parents[1]
    sources = _sources()
    for name in ('core/paths.py', 'trading/file_paths.py', 'trading/closed_sim_campaign_research_fit.py',
                 'trading/closed_spot_sim_campaign_reader.py', 'trading/model_review_status.py',
                 'trading/original_spot_sim_training_job.py', 'tools/original_futrend_train.py',
                 'tools/closed_sim_campaign_fit.py'):
        raw = (root / name).read_bytes()
        sources[name] = dict(sha256=sha256(raw).hexdigest(), bytes=len(raw))
    return sources


def _same_file(left, right):
    left, right = io_path(left), io_path(right)
    return left == right or (left.exists() and right.exists() and left.samefile(right))


def _fold_prediction_support(fitted):
    """Report exact counts and sizes of out-of-sample score differences."""
    summaries = []
    offset = 0
    for fold in fitted.folds:
        end = offset + fold.test_rows
        predictions = fitted.predictions[offset:end]
        if not predictions:
            raise ValueError('original SIM prediction count differs from the completed folds')
        net_scores = {row.predicted_net_bps for row in predictions}
        probabilities = {row.probability_positive for row in predictions}
        net_span = max(net_scores) - min(net_scores)
        summaries.append(dict(test_start=fold.test_start, test_rows=fold.test_rows,
            distinct_net_scores=len(net_scores),
            distinct_positive_probabilities=len(probabilities),
            net_score_span_bps=net_span if math.isfinite(net_span) else None,
            positive_probability_span=max(probabilities) - min(probabilities)))
        offset = end
    if offset != len(fitted.predictions):
        raise ValueError('original SIM prediction count differs from the completed folds')
    return summaries


def fit_closed_sim_campaign_research(exports, *, expected_scope, as_of_ms, deadline, registry_root, trial_id,
                                     min_train=1000, test_size=200, purge_seconds=691200.0, ridge=1.0,
                                     calibration_fraction=0.20, min_calibration=30, resume=False):
    """Register and evaluate an explicit offline SIM trial using the original fitter."""
    remaining_sqlite_timeout(deadline)
    validate_trial_registry_options(registry_root, trial_id)
    if type(resume) is not bool:
        raise ValueError('offline campaign fit resume must be boolean')
    if registry_root is None:
        raise ValueError('explicit research registry required for a durable campaign fit')
    registry_root = checked_path(registry_root, label='offline closed SIM trial registry')
    registry_db = checked_path(registry_root / 'data/trading_bot.db', label='offline closed SIM trial database')
    if _same_file(registry_db, DB_PATH):
        raise ValueError('durable campaign fit requires a registry outside the runtime database')
    min_train, test_size = normalize_walk_forward_sizes(min_train, test_size)
    calibration_fraction, min_calibration = normalize_calibration_controls(calibration_fraction, min_calibration)
    if any(type(value) not in (int, float) or not math.isfinite(value) or value < 0
           for value in (purge_seconds, ridge)):
        raise ValueError('finite nonnegative original purge/ridge required')
    purge = timedelta(seconds=purge_seconds)
    sources = _research_sources()
    data = read_closed_sim_campaign_fit_data(exports, expected_scope=expected_scope, as_of_ms=as_of_ms,
                                             deadline=deadline)
    for export in exports:
        directory = checked_path(export['output'], label='closed SIM campaign export')
        paths = export['receipt_paths'] if 'receipt_paths' in export else (export['receipt_path'],)
        receipts = tuple(checked_path(path, label='closed SIM campaign receipt') for path in paths)
        if (registry_db == directory or directory in registry_db.parents
                or any(_same_file(registry_db, path) for path in receipts)):
            raise ValueError('research registry overlaps the original SIM export or receipt database')

    labels, corpus = data['labels'], data['corpus']
    final_as_of = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=as_of_ms)
    feature_order = tuple(corpus['target_domain']['feature_order'])
    controls = dict(feature_order=list(feature_order), min_train=min_train, test_size=test_size,
        purge_seconds=purge.total_seconds(), ridge=float(ridge), calibration_fraction=calibration_fraction,
        min_calibration=min_calibration, grouping_policy=GROUPED_UTC_DAY_POLICY,
        skip_unready_folds=True, final_as_of=final_as_of.isoformat())
    groups = len({row.cluster_id for row in labels})
    campaigns_after_cutoff = corpus['coverage']['unknown_rows']
    vectors = {tuple(float(row.features[name]) for name in feature_order) for row in labels}
    support = dict(distinct_vectors=len(vectors),
        distinct_values={name: len({vector[index] for vector in vectors})
                         for index, name in enumerate(feature_order)})
    dataset = dict(sha256=corpus['dataset_sha256'], scope=corpus['scope'], raw_policy_sha256=corpus['raw_policy_sha256'],
        target_domain=corpus['target_domain'], export_sha256s=data['export_sha256s'],
        selected_basis_sha256=digest(data['selected_basis']), rows=len(labels), utc_day_groups=groups,
        campaigns_after_cutoff=campaigns_after_cutoff, feature_support=support)
    result = dict(kind='closed_sim_campaign_research_fit_v1', schema_version=1, state='fit_unready',
        dataset=dataset, sources=sources, controls=controls, trial_registration=None, model=None,
        training_qualified=False, serving_authorized=False, promotion_eligible=False)
    unready_reason = ('campaigns_not_yet_available_at_cutoff' if not labels and campaigns_after_cutoff
                      else 'insufficient_real_campaign_rows_or_utc_day_groups')
    enough_data = len(labels) >= min_train + test_size and groups >= 3
    if resume and not enough_data:
        raise ValueError('closed SIM fit resume requires the original eligible dataset')
    if enough_data:
        remaining_sqlite_timeout(deadline)
        if _research_sources() != sources:
            raise ValueError('original SIM research source changed before registration')
        planned = register_planned_trial(registry_root, trial_id,
            experiment_name='closed_sim_campaign_research_fit', sources=sources, dataset=dataset, controls=controls,
            baseline=dict(basis='fixed_original_grouped_estimator', prior_performance_verified=False),
            split_policy=dict(method='whole_utc_day_grouped_availability_purged',
                independent_holdout_verified=False), existing='required' if resume else 'veto')
        result['trial_registration'] = planned
        remaining_sqlite_timeout(deadline)
        try:
            fitted = expanding_walk_forward_fit(labels, feature_order=feature_order, min_train=min_train,
                test_size=test_size, purge=purge, ridge=ridge, calibration_fraction=calibration_fraction,
                min_calibration=min_calibration, final_as_of=final_as_of, skip_unready_folds=True,
                grouping_policy=GROUPED_UTC_DAY_POLICY, checkpoint=lambda: remaining_sqlite_timeout(deadline))
        except CalibrationDataUnavailableError:
            unready_reason = 'insufficient_grouped_calibration_rows'
        except ValueError as error:
            unready_reason = {
                'purge leaves no valid grouped walk-forward folds': 'no_ready_grouped_walk_forward_fold',
                'probability calibration requires both outcome classes': 'calibration_requires_both_classes',
            }.get(str(error))
            if type(error) is not ValueError or unready_reason is None:
                raise
        else:
            result.update(state='fitted', model=asdict(fitted.final_model),
                folds=[asdict(fold) for fold in fitted.folds], predictions=[asdict(row) for row in fitted.predictions],
                fold_prediction_support=_fold_prediction_support(fitted),
                calibration=asdict(fitted.calibration), grouping_audit=fitted.grouping_audit,
                final_grouping=fitted.final_grouping,
                skipped_unready_folds=[asdict(fold) for fold in fitted.skipped_unready_folds])
    if result['state'] == 'fit_unready':
        result['fit_gaps'] = dict(reason_code=unready_reason, actual_rows=len(labels),
            required_rows=min_train + test_size, actual_utc_day_groups=groups, minimum_utc_day_groups=3)
    if _research_sources() != sources:
        raise ValueError('original SIM research source changed before result')
    remaining_sqlite_timeout(deadline)
    plain = _plain(result)
    plain['experiment_sha256'] = sha256(_campaign_manifest_bytes(plain)).hexdigest()
    remaining_sqlite_timeout(deadline)
    return plain
