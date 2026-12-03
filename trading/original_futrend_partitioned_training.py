"""Explicit complete native partitions, one global original training corpus.

Per-read limits are untouched. Accounting writer labels do not identify a DB
generation: colliding SQL IDs across groups are therefore unsupported.
"""
from __future__ import annotations

from collections import Counter
from contextvars import ContextVar
from copy import deepcopy
import json
import math
from pathlib import Path
import sqlite3
import sys
import time

_ACTIVE = ContextVar('original_partitioned_native_read', default=None)
_LIMITS = frozenset(('max_partitions', 'max_records', 'max_enumeration_bytes',
    'max_cumulative_bytes', 'max_lookups', 'max_seconds', 'max_buffer_bytes'))
_BUFFER_POLICY = 'canonical_native_facts_witnesses_campaigns_identity_indexes_v1'


def _trainer():
    from trading import original_futrend_training
    return original_futrend_training


def _bytes(value):
    return json.dumps(_trainer()._plain(value), sort_keys=True, ensure_ascii=False,
                      allow_nan=False, separators=(',', ':')).encode('utf-8')


class PartitionedTrainingAborted(ValueError):
    """Resource diagnostics only; a partial job is never a fit-ready corpus."""
    def __init__(self, resource_usage):
        super().__init__('native partitioned assembly aborted before a complete global corpus')
        self.resource_usage = deepcopy(resource_usage)


def _limits(value):
    if type(value) is not dict or set(value) != _LIMITS:
        raise ValueError('explicit closed partition workflow limits required')
    for key, item in value.items():
        if key == 'max_seconds':
            if type(item) not in (int, float) or not math.isfinite(item) or not 0 < item <= 86400:
                raise ValueError('finite positive partition job duration required')
        elif type(item) is not int or not 1 <= item < 2**63:
            raise ValueError('positive signed64 partition resource limits required')
    if value['max_partitions'] > 128:
        raise ValueError('partition workflow supports at most 128 complete source groups')
    return dict(value)


def _usage(job):
    return dict(partitions_completed=len(job['parts']), records=job['records'],
        enumeration_bytes=job['enumeration_bytes'], cumulative_bytes=job['cumulative_bytes'],
        lookups=job['lookups'], seconds=time.monotonic() - job['start'],
        peak_buffer_bytes=job['peak_buffer_bytes'], buffer_policy_id=_BUFFER_POLICY,
        python_heap_or_rss_verified=False)


def _native_budget(index, operation, size=0):
    """Incremental native accounting includes failed/over-budget reads too."""
    job = _ACTIVE.get()
    if job is None:
        return
    trainer = _trainer()
    caller = sys._getframe(1)
    function = getattr(trainer._Index, {'start': '__init__', 'charge': 'charge', 'lookup': 'lookup', 'record': '__init__'}[operation])
    if type(index) is not trainer._Index or caller.f_code is not function.__code__ or caller.f_globals is not vars(trainer):
        raise ValueError('partition accounting requires its actual native index budget')
    if operation == 'start':
        if job['index'] is not None:
            raise ValueError('concurrent or nested partition indexes are unsupported')
        job['index'] = index
    elif index is not job['index']:
        raise ValueError('partition accounting left its actual native index')
    elif operation == 'charge':
        job['cumulative_bytes'] += size
        if not index._cache_ready:
            job['enumeration_bytes'] += size
            job['current_enumeration'] += size
        job['peak_buffer_bytes'] = max(job['peak_buffer_bytes'],
            job['retained_bytes'] + job['current_enumeration'] + job['identity_bytes'])
    elif operation == 'lookup':
        job['lookups'] += 1
    elif operation == 'record':
        job['records'] += 1
    _check(job)


def _check(job):
    usage = _usage(job)
    if (usage['records'] > job['limits']['max_records']
            or usage['enumeration_bytes'] > job['limits']['max_enumeration_bytes']
            or usage['cumulative_bytes'] > job['limits']['max_cumulative_bytes']
            or usage['lookups'] > job['limits']['max_lookups']
            or usage['seconds'] > job['limits']['max_seconds']
            or usage['peak_buffer_bytes'] > job['limits']['max_buffer_bytes']):
        raise PartitionedTrainingAborted(usage)


def _groups(partitions, limits):
    if type(partitions) not in (list, tuple) or not 1 <= len(partitions) <= limits['max_partitions']:
        raise ValueError('explicit bounded native source partition sequence required')
    groups, handles, sources = [], set(), set()
    for partition in partitions:
        group = tuple(partition) if type(partition) in (list, tuple) else (partition,)
        if not 1 <= len(group) <= 128:
            raise ValueError('each source partition requires a bounded complete source group')
        bound = []
        for connection in group:
            if (not isinstance(connection, sqlite3.Connection) or id(connection) in handles
                    or not connection.in_transaction
                    or connection.execute('PRAGMA query_only').fetchone()[0] != 1
                    or connection.execute('PRAGMA read_uncommitted').fetchone()[0] != 0):
                raise ValueError('each native partition owns distinct pinned query-only SQLite handles')
            rows = connection.execute('PRAGMA database_list').fetchall()
            main = [row[2] for row in rows if row[1] == 'main']
            if len(main) != 1 or not main[0]:
                raise ValueError('native source partitions require actual on-disk receipt stores')
            path = Path(main[0]).resolve(strict=True)
            stat = path.stat()
            identity = (stat.st_dev, stat.st_ino)
            if identity in sources:
                raise ValueError('source partitions must not alias the same physical receipt store')
            sources.add(identity); handles.add(id(connection))
            bound.append((connection, path, identity))
        groups.append(tuple(bound))
    return groups


def _generation_ids(record):
    result = set()
    for value in (record.get('generation'), record.get('request', {}).get('state_generation'),
                  record.get('observation', {}).get('entry_id')):
        if type(value) is str and value:
            result.add(value)
    invocation = record.get('close_invocation')
    if type(invocation) is dict:
        row = invocation.get('caller_facts', {}).get('row')
        if type(row) is dict and type(row.get('entry_id')) is str and row['entry_id']:
            result.add(row['entry_id'])
    return result


def _observe_native_partition(index, cash_campaigns, campaigns, metadata):
    """Called only inside the finished actual Originalreader, never by rows."""
    job = _ACTIVE.get()
    if job is None:
        return
    from trading.native_training_qualification import _origin
    reader, _ = _origin('trading.original_futrend_training', 'read_original_futrend_campaigns.__wrapped__')
    frame = sys._getframe(1)
    if frame.f_code is not reader.__code__ or frame.f_globals is not reader.__globals__ or job['current'] is not None:
        raise ValueError('partition evidence requires exactly one original native reader completion')
    local_generations, local_cash = set(), {}
    enumeration = sum(index._validated_bytes.values())
    for identity, retained in index.rows.items():
        index.check(); _check(job)
        if identity in job['record_ids']:
            raise ValueError('native record identity occurs in more than one source partition')
        record = retained['record']
        local_generations.update(_generation_ids(record))
        if record['kind'] in _trainer()._ACCOUNTING:
            scope, trade_id = record['scope'], record['facts']['trade_id']
            key = (scope['venue'], scope['account_scope'], scope['mode'], trade_id)
            digest = record['facts']['trade_sha256']
            if key in local_cash and local_cash[key] != digest:
                raise ValueError('native SQL cash identity aliases different financial facts')
            local_cash[key] = digest
    if (metadata['label_cost_policy'] == 'native_closed_receipt_pit_v1'
            and index.scope.get('scope_version') == 2):
        cash_identities, proof = _origin('trading.original_futrend_training', '_physical_cash_identities')
        if cash_identities is not _trainer()._physical_cash_identities or not proof.matches(cash_identities):
            raise ValueError('native physical cash identity source differs')
        physical_ids = set()
        for campaign in cash_campaigns:
            index.check(); _check(job)
            for key, digest in cash_identities(campaign, index.scope, index.cutoff).items():
                if key in physical_ids or (key in local_cash and local_cash[key] != digest):
                    raise ValueError('native physical SQL identity occurs in more than one cash source')
                physical_ids.add(key)
                local_cash[key] = digest
        if cash_identities is not _trainer()._physical_cash_identities or not proof.matches(cash_identities):
            raise ValueError('native physical cash identity source changed')
    if job['entry_ids'].intersection(local_generations):
        raise ValueError('native entry generation occurs in more than one source partition')
    if job['cash_ids'].intersection(local_cash):
        raise ValueError('cross-partition SQL identity requires missing native database generation evidence')
    job['record_ids'].update(index.rows)
    job['entry_ids'].update(local_generations)
    job['cash_ids'].update(local_cash)
    native_metadata = _trainer()._plain(metadata)
    native_cash = _trainer()._plain(cash_campaigns)
    payload = len(_bytes(native_metadata)) + len(_bytes(native_cash))
    job['retained_bytes'] += payload
    identity_bytes = len(_bytes(dict(record_ids=sorted(job['record_ids']),
        entry_ids=sorted(job['entry_ids']), cash_ids=sorted(job['cash_ids'], key=repr))))
    job['peak_buffer_bytes'] = max(job['peak_buffer_bytes'], enumeration + job['retained_bytes'] + identity_bytes)
    job['identity_bytes'] = identity_bytes
    _check(job)
    job['current'] = dict(metadata=native_metadata, cash_campaigns=native_cash,
        fingerprint=index.fingerprint, records=len(index.rows), enumeration_bytes=enumeration,
        cumulative_bytes=index.bytes, lookups=index.lookups)


def _combine(parts, *, scope, as_of, cost_policy, raw_feature_mode, raw_policy_sha256):
    trainer = _trainer()
    campaigns = sorted((row for part in parts for row in part['metadata']['campaigns']),
                       key=lambda row: (trainer._utc(row['candidate_time']), row['entry_id']))
    cash = sorted((row for part in parts for row in part['cash_campaigns']),
                  key=lambda row: (trainer._utc(row['candidate_time']), row['entry_id']))
    corpus = deepcopy(parts[0]['metadata'])
    corpus.update(campaigns=campaigns, qualified_labels=len(campaigns),
        excluded_campaigns=dict(sorted(sum((Counter(part['metadata']['excluded_campaigns']) for part in parts), Counter()).items())))
    preimage = dict(scope=scope, as_of=as_of, feature_schema=trainer.FEATURE_SCHEMA,
                    label_basis=trainer.LABEL_BASIS, cost_policy=cost_policy, campaigns=campaigns)
    if raw_feature_mode != 'legacy':
        from trading.original_raw_training import SELECTION_POLICY, MODE
        raws = [part['metadata']['raw_training'] for part in parts]
        policies = {raw['raw_policy_sha256']: raw['producer_policy'] for raw in raws if raw['producer_policy'] is not None}
        if len(policies) > 1:
            raise ValueError('global native raw cohorts require one explicit selector before fitting')
        resolved = next(iter(policies)) if policies else None
        if raw_policy_sha256 is not None and resolved not in (None, raw_policy_sha256):
            raise ValueError('global native raw selection contradicts its explicit selector')
        producer_id = None if resolved is None else 'futrend_raw_' + resolved
        coverage = dict(known_rows=len(campaigns), unknown_rows=0, producer_policy_id=producer_id)
        identifiers = [row['entry_id'] for row in campaigns]
        basis = dict(selection_policy_id=SELECTION_POLICY, raw_policy_sha256=resolved,
            coverage=coverage, selected_entry_ids=identifiers, rows=[row['raw_training_row'] for row in campaigns])
        audits = [raw['cash_audit'] for raw in raws]
        reasons = sum((Counter(audit['reasons']) for audit in audits), Counter())
        cash_dataset = trainer._hash(dict(scope=scope, as_of=as_of, feature_schema=trainer.FEATURE_SCHEMA,
            label_basis=trainer.LABEL_BASIS, cost_policy=cost_policy, campaigns=cash))
        audit = {key: sum(item[key] for item in audits) for key in
                 ('cash_qualified_rows', 'strict_qualified_rows', 'raw_unavailable_cash_rows', 'other_policy_cash_rows')}
        audit.update(reasons=dict(sorted(reasons.items())), cash_dataset_sha256=cash_dataset)
        raw = dict(schema_version=1, kind='original_futrend_raw_training_basis_v1', mode=MODE,
            state='qualified' if campaigns else 'unready', selection_policy_id=SELECTION_POLICY,
            raw_policy_sha256=resolved, producer_policy_id=producer_id, producer_policy=policies.get(resolved),
            coverage=coverage, selected_entry_ids=identifiers, cash_audit=audit, raw_basis_sha256=trainer._hash(basis))
        corpus.update(schema_version=2, raw_training=raw)
        preimage.update(raw_feature_mode=raw_feature_mode, raw_basis_sha256=raw['raw_basis_sha256'])
    corpus['dataset_sha256'] = trainer._hash(preimage)
    from trading.expectancy_training import GroupedCandidateLabel
    labels = [GroupedCandidateLabel(candidate_time=trainer._utc(row['candidate_time']),
        label_closed_time=trainer._utc(row['label_closed_time']), features=row['features'],
        net_return_bps=row['net_return_bps'], label_available_time=trainer._utc(row['label_available_time']),
        decision_lower_time=trainer._utc(row['decision_lower_time']), entry_id=row['entry_id'],
        cluster_id='utc-day:' + trainer._utc(row['candidate_time']).date().isoformat()) for row in campaigns]
    return labels, trainer._plain(corpus)


def read_partitioned_original_futrend_campaigns(partitions, *, scope, as_of, cost_policy,
        raw_feature_mode='legacy', raw_policy_sha256=None, job_limits, finance_connection=None):
    limits = _limits(job_limits)
    trainer = _trainer()
    from trading.original_raw_training import validate_raw_training_options
    validate_raw_training_options(raw_feature_mode, raw_policy_sha256)
    scope, as_of = trainer._scope(scope), trainer._utc(as_of)
    start = time.monotonic()
    groups = _groups(partitions, limits)
    job = dict(limits=limits, start=start, parts=[], current=None, index=None,
        record_ids=set(), entry_ids=set(), cash_ids=set(), records=0, enumeration_bytes=0,
        cumulative_bytes=0, lookups=0, retained_bytes=0, peak_buffer_bytes=0,
        identity_bytes=0, current_enumeration=0)
    if _ACTIVE.get() is not None:
        raise ValueError('nested native partition jobs are unsupported')
    token = _ACTIVE.set(job)
    try:
        for ordinal, group in enumerate(groups):
            _check(job)
            identities = []
            for connection, path, identity in group:
                if not connection.in_transaction or (path.stat().st_dev, path.stat().st_ino) != identity:
                    raise ValueError('native source partition changed its pinned physical identity')
                identities.append(list(identity))
            _, metadata = trainer.read_original_futrend_campaigns(tuple(item[0] for item in group),
                scope=scope, as_of=as_of, cost_policy=cost_policy,
                raw_feature_mode=raw_feature_mode, raw_policy_sha256=raw_policy_sha256,
                finance_connection=finance_connection)
            observed = job['current']
            if observed is None or observed['metadata'] != metadata:
                raise ValueError('native partition reader completion was missing or changed')
            observed.update(ordinal=ordinal, source_identities=identities)
            job['parts'].append(observed); job['current'] = None; job['index'] = None; job['current_enumeration'] = 0
            for connection, path, identity in group:
                if not connection.in_transaction or (path.stat().st_dev, path.stat().st_ino) != identity:
                    raise ValueError('native source partition lost its original pinned snapshot')
            _check(job)
        labels, corpus = _combine(job['parts'], scope=scope, as_of=as_of, cost_policy=cost_policy,
            raw_feature_mode=raw_feature_mode, raw_policy_sha256=raw_policy_sha256)
        job['peak_buffer_bytes'] = max(job['peak_buffer_bytes'], job['retained_bytes'] + len(_bytes(corpus)))
        _check(job)
        workflow = dict(schema_version=1, kind='original_futrend_partitioned_workflow_v1', status='complete',
            limits=limits, resource_usage=_usage(job), partitions=[{key: part[key] for key in
                ('ordinal', 'source_identities', 'fingerprint', 'records', 'enumeration_bytes', 'cumulative_bytes', 'lookups')}
                for part in job['parts']], database_generation_verified=False,
            cross_partition_sql_id_collision_policy='refuse_without_native_database_generation_v1',
            dataset_sha256=corpus['dataset_sha256'])
        workflow['workflow_sha256'] = trainer._hash(workflow)
        return labels, corpus, workflow
    except (KeyboardInterrupt, SystemExit):
        raise
    except PartitionedTrainingAborted:
        raise
    except Exception as error:
        raise PartitionedTrainingAborted(_usage(job)) from error
    finally:
        _ACTIVE.reset(token)


def train_partitioned_original_futrend(partitions, *, job_limits, **options):
    if 'connections' in options or 'source_partitions' in options:
        raise ValueError('partitioned trainer accepts only its explicit native source groups')
    return _trainer().train_original_futrend(None, source_partitions=partitions,
        job_limits=job_limits, **options)
