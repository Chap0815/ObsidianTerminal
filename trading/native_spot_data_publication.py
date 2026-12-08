"""DEV-only bounded SPOT closure data; no issuer or continuation authority."""
import hashlib
import inspect
import json
import os
import threading
from contextlib import contextmanager
from pathlib import Path
from trading.original_persistence_receipts import canonical, digest

def _flags():
    return dict(durable_original_issuer='UNKNOWN', capability_recovered=False,
        original_first_ack_verified=False, receipt_delivery_verified=False,
        cross_database_atomic=False, continuation_verified=False,
        training_qualified=False, serving_authorized=False, available_by_ms=None)


def _schema(sql, *, create):
    table = 'spot_closed_data_v1'
    ddl = "CREATE TABLE spot_closed_data_v1 (publication_id TEXT PRIMARY KEY, payload BLOB NOT NULL, payload_sha256 TEXT NOT NULL)"
    triggers = {
        'spot_closed_data_v1_no_update': "CREATE TRIGGER spot_closed_data_v1_no_update BEFORE UPDATE ON spot_closed_data_v1 BEGIN SELECT RAISE(ABORT,'immutable SPOT data'); END",
        'spot_closed_data_v1_no_delete': "CREATE TRIGGER spot_closed_data_v1_no_delete BEFORE DELETE ON spot_closed_data_v1 BEGIN SELECT RAISE(ABORT,'immutable SPOT data'); END",
    }
    rows = sql("SELECT CASE WHEN typeof(name)='text' AND length(CAST(name AS BLOB))<=128 THEN name END,CASE WHEN typeof(sql)='text' AND length(CAST(sql AS BLOB))<=2048 THEN sql END FROM main.sqlite_master WHERE name IN (?,?,?)",
               (table, *triggers)).fetchmany(4)
    actual = dict(rows)
    if not actual and create:
        sql(ddl)
        for statement in triggers.values(): sql(statement)
        actual = dict(sql("SELECT CASE WHEN typeof(name)='text' AND length(CAST(name AS BLOB))<=128 THEN name END,CASE WHEN typeof(sql)='text' AND length(CAST(sql AS BLOB))<=2048 THEN sql END FROM main.sqlite_master WHERE name IN (?,?,?)",
                          (table, *triggers)).fetchmany(4))
    if actual != {table: ddl, **triggers}:
        raise ValueError('SPOT data publication schema unavailable')
    actual_triggers = sql("SELECT CASE WHEN typeof(name)='text' AND length(CAST(name AS BLOB))<=128 THEN name END FROM main.sqlite_master WHERE type='trigger' AND tbl_name=? LIMIT 4", (table,)).fetchmany(4)
    if {row[0] for row in actual_triggers} != set(triggers):
        raise ValueError('SPOT data trigger set differs')

def _quota(sql, registry_path, added_bytes):
    # Aggregate only a bounded prefix; every payload length stays in SQLite.
    row = sql("SELECT COUNT(*),COALESCE(SUM(n),0),COALESCE(MAX(n),0),COALESCE(SUM(bad),0) "
        "FROM (SELECT length(payload) AS n, CASE WHEN typeof(payload)='blob' AND "
        "length(payload) BETWEEN 1 AND 65536 THEN 0 ELSE 1 END AS bad "
        "FROM main.spot_closed_data_v1 LIMIT 129)").fetchone()
    if (row is None or len(row) != 4 or row[0] > 128 or (added_bytes > 0 and row[0] >= 128) or row[1] + added_bytes > 4194304
            or row[2] > 65536 or row[3] != 0 or os.stat(registry_path).st_size > 33554432):
        raise ValueError('SPOT DATA namespace quota exceeded')


def _projection(state, ctx):
    closure = state['closed_spot']
    if closure['phase'] != 'completed' or not closure.get('proofs'):
        raise ValueError('original completed SPOT proofs required')
    records = []
    for reference, delivery, fact in closure['proofs']:
        source = fact['source_record']
        context = reference.context
        row = dict(record_id=reference.record_id, record_sha256=fact['record_sha256'],
            witness_sha256=fact['witness_sha256'], operation_id=context.operation_id,
            invocation_id=context.invocation_id, request_sha256=context.request_sha256,
            source_policy_sha256=context.source_policy_sha256, producer_id=context.producer_id,
            generation=context.generation)
        if (source['record_id'] != row['record_id'] or source['scope'] != json.loads(state['scope'])
                or any(source[key] != row[key] for key in ('operation_id', 'invocation_id',
                    'request_sha256', 'source_policy_sha256', 'producer_id', 'generation'))):
            raise ValueError('original fact context differs')
        if fact['receipt_file_identity'] != closure['receipt_identity']:
            raise ValueError('original receipt physical identity differs')
        records.append(row)
    records.sort(key=lambda row: row['record_id'])
    if not 2 <= len(records) <= 130 or len({row['record_id'] for row in records}) != len(records):
        raise ValueError('SPOT data inventory invalid')
    source_roles = (('core.original_receipt_handoff', '_freeze_closed_spot_route'),
        ('core.original_receipt_handoff', '_complete_closed_spot_operation'),
        ('core.original_receipt_handoff', '_publish_closed_spot_namespace'),
        *tuple((__name__, name) for name in ('_flags', '_schema', '_quota', '_projection',
            'publish_original_spot_data', '_verify_finance_fact', '_read_heads', '_check_read_heads', 'read_current_spot_data')))
    sources = {module + ':' + name: closure['roles'][(module, name)][1].sha256
        for module, name in source_roles}
    payload = dict(schema_version=1, kind='spot_closed_persistent_data_v1', source_pins=sources,
        scope=json.loads(state['scope']), finance_generation=dict(ctx['generation']),
        finance_identity=dict(ctx['main_identity']), registry_identity=dict(ctx['registry_identity']),
        registry_root_identity=dict(ctx['registry_root_identity']),
        receipt_identity=dict(closure['receipt_identity']), records=records)
    raw = canonical(payload)
    if len(raw) > 65536: raise ValueError('SPOT data projection too large')
    return payload, raw


def publish_original_spot_data(state, service, *, deadline):
    """Called only from the original verified SPOT writer-close publisher."""
    from trading import native_finance_journal as journal
    closure = state['closed_spot']
    source = closure['roles'][('core.original_receipt_handoff', '_publish_closed_spot_namespace')][0]
    frame = inspect.currentframe().f_back
    try:
        if (frame.f_code is not source.__code__ or frame.f_globals is not source.__globals__
                or frame.f_locals.get('state') is not state or frame.f_locals.get('service') is not service):
            raise ValueError('original SPOT publication caller required')
    finally:
        del frame
    closure['roles'][('core.original_receipt_handoff', '_closed_check')][0](state)
    if (canonical is not closure['roles'][('trading.original_persistence_receipts','canonical')][0]
            or digest is not closure['roles'][('trading.original_persistence_receipts','digest')][0]):
        raise ValueError('SPOT DATA digest alias changed')
    ctx = journal._cap(service.journal_capability, service.connection)
    journal.inspect_native_finance_journal(service.journal_capability, connection=service.connection)
    if (ctx['generation'] != closure['generation'] or ctx['main_identity'] != closure['finance_identity']
            or ctx['registry_identity'] != closure['registry_identity']):
        raise ValueError('original finance registration changed')
    closure['receipt_identity'] = journal._identity(state['backend']._path, directory=False)
    payload, raw = _projection(state, ctx)
    pub_id = digest(payload)
    connection = ctx['registry_connection']
    from core.native_finance_receipt_reader import _SnapshotCursor
    def sql(statement, params=()): return _SnapshotCursor(journal._sql(connection, deadline, statement, params))
    def body():
        journal._check_context(ctx)
        _schema(sql, create=True)
        _quota(sql, ctx['registry_path'], len(raw))
        prior = sql("SELECT CASE WHEN typeof(payload)='blob' AND length(payload)<=? THEN payload END,CASE WHEN typeof(payload_sha256)='text' AND length(CAST(payload_sha256 AS BLOB))=64 THEN payload_sha256 END FROM main.spot_closed_data_v1 WHERE publication_id=?", (65536, pub_id)).fetchone()
        if prior is not None:
            if prior[0] is None or bytes(prior[0]) != raw or prior[1] != pub_id: raise ValueError('publication identity conflict')
            return {'inserted': False}
        sql('INSERT INTO main.spot_closed_data_v1 VALUES(?,?,?)', (pub_id, raw, pub_id))
        return {'inserted': True}
    from trading import expectancy_artifact_store as owners
    closure['registry_connection'] = connection
    # Never adopt an owner that existed before this exact synchronous operation.
    if owners._OWNERS.get(id(connection)) is not None:
        result = dict(state='unknown', publication_id=pub_id, commit_status='not_attempted',
            owner_retained=False, foreign_owner_present=True, cleanup_retry=None, **_flags())
        closure['persistent_data'] = result
        return result
    closure['persistent_data'] = dict(state='unknown', publication_id=pub_id, commit_status='unknown',
        owner_retained=False, foreign_owner_present=False, cleanup_retry=None, **_flags())
    try:
        operation = journal._operation(connection, deadline, body, write=True)
    finally:
        owner = owners._OWNERS.get(id(connection))
        if owner is not None:
            if (owner.get('connection') is connection and owner.get('thread') == threading.get_ident()
                    and owner.get('finance_backend_owner') is True and owner.get('retained') is True):
                closure['registry_owner'] = owner
                closure['cleanup_owner'] = closure['handoff']()
                closure['persistent_data']['owner_retained'] = True
                closure['persistent_data']['cleanup_retry'] = 'drain_closed_spot_publication(handoff)'
            else:
                closure['persistent_data']['foreign_owner_present'] = True
    if operation['state'] != 'ok':
        closure['persistent_data']['commit_status'] = operation['commit_status']
    try:
        closure['roles'][('core.original_receipt_handoff', '_closed_check')][0](state)
        journal._check_context(ctx)
        if os.stat(ctx['registry_path']).st_size > 33554432:
            raise ValueError('SPOT DATA physical file quota exceeded after commit')
    except BaseException:
        # The write may already be durable, but post-validation was not complete.
        closure['persistent_data']['commit_status'] = 'unknown'
        raise
    if operation['state'] != 'ok':
        return closure['persistent_data']
    result = dict(state='written' if operation['data']['inserted'] else 'already_present',
        publication_id=pub_id, commit_status=operation['commit_status'] if operation['data']['inserted'] else 'not_original_ack',
        owner_retained=False, foreign_owner_present=False, cleanup_retry=None, **_flags())
    closure['persistent_data'] = result
    return result


def _verify_finance_fact(connection, capability, fact, item, generation, deadline):
    from trading import native_finance_account_read as private
    from core.native_finance_receipt_reader import read_native_finance_request_envelope
    trade_id = fact['observation']['commit_result']['data']['trade_id']
    handle = private.open_private_finance_read_snapshot(connection,
        parent_journal_capability=capability, deadline=deadline)
    try:
        with handle as snapshot:
            current = read_native_finance_request_envelope(snapshot, trade_id=trade_id, deadline=deadline)
            if current['state'] != 'KNOWN' or current['generation_id'] != generation['generation_id']:
                raise ValueError('current original finance context unavailable')
            context = current['envelope']['context']
            if any(context[key] != item[key] for key in
                    ('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id')):
                raise ValueError('current original finance context differs')
    except BaseException as error:
        if handle in private._SNAPSHOTS:
            error.private_read_cleanup_handle = handle
        raise

def _read_heads():
    from trading.native_training_qualification import _origin
    from trading.native_entry_namespace import _CLOSED_SPOT_ROLES
    roles = tuple(dict.fromkeys((*_CLOSED_SPOT_ROLES,
        *tuple(('trading.original_persistence_receipts', name) for name in ('canonical', 'digest')),
        *tuple(('trading.native_finance_journal', name) for name in
            ('_cap', '_check_context', '_identity', 'inspect_native_finance_journal')),
        *tuple(('core.original_receipt_handoff', name) for name in
            ('_freeze_closed_spot_route', '_complete_closed_spot_operation', '_publish_closed_spot_namespace')),
        *tuple((__name__, name) for name in ('_flags', '_schema', '_quota', '_projection', 'publish_original_spot_data', '_verify_finance_fact', '_read_heads', '_check_read_heads', 'read_current_spot_data')))))
    compiled = {}
    return {role: _origin(*role, compiled=compiled) for role in roles}


def _check_read_heads(heads):
    from trading.native_training_qualification import _origin
    compiled = {}
    for role, (function, binding) in heads.items():
        actual, current = _origin(*role, compiled=compiled)
        if actual is not function or not binding.matches(actual) or current.sha256 != binding.sha256:
            raise ValueError('SPOT current DATA source changed')

def read_current_spot_data(finance_connection, *, journal_capability, receipt_path,
                           publication_id, scope, authorization_reference, deadline):
    """Reopen current DATA through new owned read-only snapshots; grants no authority."""
    from trading import native_finance_journal as journal
    from trading import native_entry_namespace as namespace
    from core.native_finance_receipt_reader import _receipt_rows, _SnapshotCursor
    from core.original_receipt_store import _validate_record, _validate_witness
    if type(publication_id) is not str or len(publication_id) != 64 or any(c not in '0123456789abcdef' for c in publication_id):
        raise ValueError('publication id invalid')
    heads = _read_heads()
    _check_read_heads(heads)
    if contextmanager is not heads[('contextlib','contextmanager')][0]:
        raise ValueError('SPOT DATA contextmanager alias changed')
    if (canonical is not heads[('trading.original_persistence_receipts','canonical')][0]
            or digest is not heads[('trading.original_persistence_receipts','digest')][0]):
        raise ValueError('SPOT DATA digest alias changed')
    ctx = journal._cap(journal_capability, finance_connection)
    journal.inspect_native_finance_journal(journal_capability, connection=finance_connection)
    path = Path(receipt_path)
    receipt_identity = journal._identity(path, directory=False)
    # Scope is a DATA operand, not a credential or a namespace issuer.
    if type(scope) is not dict or scope.get('bot') != 'SPOT' or scope.get('mode') != 'SIM':
        raise ValueError('explicit SPOT SIM data scope required')
    handle = namespace.authorize_dev_native_entry_namespace(
        (ctx['registry_path'], path), workspace=ctx['workspace'], fixture_root=ctx['fixture_root'],
        receipt_scope=scope, authorization_reference=authorization_reference)
    try:
        factory = heads[('contextlib','contextmanager')][0]
        with factory(namespace._open_dev_native_entry_snapshot_body)(handle, deadline=deadline) as (connections, _):
            registry, receipts = connections
            def rsql(statement, params=()): return _SnapshotCursor(registry.execute(statement, params))
            _schema(rsql, create=False)
            _quota(rsql, ctx['registry_path'], 0)
            rows = rsql("SELECT CASE WHEN typeof(payload)='blob' AND length(payload)<=? THEN payload END,CASE WHEN typeof(payload_sha256)='text' AND length(CAST(payload_sha256 AS BLOB))=64 THEN payload_sha256 END FROM main.spot_closed_data_v1 WHERE publication_id=?", (65536, publication_id)).fetchmany(2)
            if len(rows) != 1 or type(rows[0][0]) is not bytes or len(rows[0][0]) > 65536:
                raise ValueError('SPOT data row unavailable')
            raw, row_hash = rows[0]
            payload = json.loads(raw)
            if canonical(payload) != raw or digest(payload) != publication_id or row_hash != publication_id:
                raise ValueError('SPOT data row digest differs')
            if (type(payload) is not dict or set(payload) != {'schema_version','kind','scope','finance_generation',
                    'finance_identity','registry_identity','registry_root_identity','receipt_identity','source_pins','records'}
                    or type(payload['schema_version']) is not int or payload['schema_version'] != 1 or payload['kind'] != 'spot_closed_persistent_data_v1'
                    or payload['scope'] != scope or payload['finance_generation'] != ctx['generation']
                    or payload['finance_identity'] != ctx['main_identity'] or payload['registry_identity'] != ctx['registry_identity']
                    or payload['registry_root_identity'] != ctx['registry_root_identity'] or payload['receipt_identity'] != receipt_identity):
                raise ValueError('SPOT data scope or physical identity differs')
            from trading.native_training_qualification import _origin
            source_roles = (('core.original_receipt_handoff', '_freeze_closed_spot_route'),
                ('core.original_receipt_handoff', '_complete_closed_spot_operation'),
                ('core.original_receipt_handoff', '_publish_closed_spot_namespace'),
                *tuple((__name__, name) for name in ('_flags', '_schema', '_quota', '_projection',
                    'publish_original_spot_data', '_verify_finance_fact', '_read_heads', '_check_read_heads', 'read_current_spot_data')))
            pins = payload['source_pins']
            if (type(pins) is not dict or set(pins) != {module + ':' + name for module, name in source_roles}
                    or any(type(pins[module + ':' + name]) is not str
                           or len(pins[module + ':' + name]) != 64
                           or _origin(module, name)[1].sha256 != pins[module + ':' + name]
                           for module, name in source_roles)):
                raise ValueError('current SPOT source pins differ')
            records = payload['records']
            fields = {'record_id','record_sha256','witness_sha256','operation_id','invocation_id','request_sha256',
                      'source_policy_sha256','producer_id','generation'}
            if (type(records) is not list or not 2 <= len(records) <= 130
                    or any(type(row) is not dict or set(row) != fields for row in records)
                    or [row['record_id'] for row in records] != sorted({row['record_id'] for row in records})):
                raise ValueError('SPOT data record inventory invalid')
            finance_checked = 0
            for item in records:
                matches = _receipt_rows(lambda q,p=(): _SnapshotCursor(receipts.execute(q,p)), item['record_id'])
                if len(matches) != 1: raise ValueError('current receipt missing')
                row = matches[0]
                if (row[0] is None or row[4] is None or row[2] != row[3]
                        or row[1] != item['record_sha256'] or hashlib.sha256(row[0]).hexdigest() != row[1] or row[5] != item['witness_sha256'] or row[6] != item['record_id']):
                    raise ValueError('current fact/witness differs')
                fact = _validate_record(row[0])
                _validate_witness(row[4], row[5], item['record_id'], row[1])
                if (fact['scope'] != scope or any(fact[key] != item[key] for key in
                        ('record_id','operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id','generation'))):
                    raise ValueError('current original record context differs')
                if fact['kind'] == 'native_finance_commit_receipt_v1':
                    _verify_finance_fact(finance_connection, journal_capability, fact, item, ctx['generation'], deadline)
                    finance_checked += 1
            journal._cap(journal_capability, finance_connection)
            journal.inspect_native_finance_journal(journal_capability, connection=finance_connection)
            if journal._identity(path, directory=False) != receipt_identity:
                raise ValueError('receipt physical identity changed')
    except BaseException as error:
        if handle._retained:
            error.spot_data_cleanup_handle = handle
        raise
    _check_read_heads(heads)
    if contextmanager is not heads[('contextlib','contextmanager')][0]:
        raise ValueError('SPOT DATA contextmanager alias changed')
    if (canonical is not heads[('trading.original_persistence_receipts','canonical')][0]
            or digest is not heads[('trading.original_persistence_receipts','digest')][0]):
        raise ValueError('SPOT DATA digest alias changed')
    return dict(state='current_data', publication_id=publication_id, record_count=len(records), finance_contexts_checked=finance_checked, **_flags())


def collect_closed_spot_sim_campaign_data(connections, *, service, subject, as_of_ms, deadline):
    """Project one verified same-actor SPOT SIM campaign into bounded DATA."""
    campaigns = collect_closed_spot_sim_campaigns_data(
        connections, service=service, subjects=(subject,), as_of_ms=as_of_ms, deadline=deadline,
    )
    return campaigns[0]


def collect_closed_spot_sim_campaigns_data(connections, *, service, subjects, as_of_ms, deadline,
                                         raw_policy_sha256=None, checkpoint=None):
    """Read one actual closed owner's corpus and bind each campaign's original deliveries."""
    from core.original_spot_capture_service import OriginalSpotCaptureService

    if type(service) is not OriginalSpotCaptureService or service.scope.get('bot') != 'SPOT':
        raise ValueError('actual closed SPOT SIM service required')
    return collect_closed_same_actor_sim_campaigns_data(connections, service=service, subjects=subjects,
        as_of_ms=as_of_ms, deadline=deadline, raw_policy_sha256=raw_policy_sha256, checkpoint=checkpoint)


def collect_closed_same_actor_sim_campaigns_data(connections, *, service, subjects, as_of_ms, deadline,
                                                raw_policy_sha256=None, checkpoint=None):
    """Read one closed original SPOT or TREND SIM owner in the Main actor."""
    from core.original_spot_capture_service import OriginalSpotCaptureService
    from sqlite_safety import remaining_sqlite_timeout
    from trading.original_raw_training import read_original_spot_sim_campaigns
    from trading.original_spot_sim_training import _closed_owner_basis

    if (type(service) is not OriginalSpotCaptureService or service.scope['bot'] not in ('SPOT', 'TREND')
            or service.scope['mode'] != 'SIM'):
        raise ValueError('actual closed same-actor SIM service required')
    if type(subjects) is not tuple or not 1 <= len(subjects) <= 4096:
        raise ValueError('bounded explicit original SPOT SIM subjects required')
    if any(subject['cash_options'].get('owner_receipt') is not None for subject in subjects):
        raise ValueError('SPOT SIM campaign DATA cannot include a LIVE owner receipt')
    remaining_sqlite_timeout(deadline)
    scope = service.scope
    owners = _closed_owner_basis((service,), subjects, scope)
    if owners['kind'] != 'original_spot_sim_closed_same_actor_owner_basis_v1':
        raise ValueError('actual same-actor SIM owner basis required')
    labels, corpus = read_original_spot_sim_campaigns(
        connections, subjects=subjects, scope=scope, as_of_ms=as_of_ms, deadline=deadline,
        raw_policy_sha256=raw_policy_sha256,
    )
    projections = {projection['entry_id']: projection for projection in corpus['campaign_projections']}
    if (len(labels) != len(subjects) or len(projections) != len(subjects)
            or set(projections) != {subject['entry_id'] for subject in subjects}):
        raise ValueError('complete original SPOT SIM campaigns required')
    campaigns = []
    for subject in subjects:
        if checkpoint is not None:
            checkpoint()
        campaigns.append(_closed_sim_campaign_projection(
            (service,), subject, projections[subject['entry_id']], owners, deadline))
    return tuple(campaigns)


def collect_closed_trend_sim_campaigns_data(*, services, subjects, projections, scope, receipt_paths,
                                            deadline, checkpoint=None):
    """Project the active Main TREND SIM closed-worker selection as advisory DATA."""
    return _collect_closed_sim_worker_campaigns(services=services, subjects=subjects, projections=projections,
        scope=scope, receipt_paths=receipt_paths, deadline=deadline, checkpoint=checkpoint, bot='TREND')


def collect_closed_spot_sim_worker_campaigns_data(*, services, subjects, projections, scope, receipt_paths,
                                                  deadline, checkpoint=None):
    """Project the two source-born SPOT worker partitions as corpus DATA."""
    return _collect_closed_sim_worker_campaigns(services=services, subjects=subjects, projections=projections,
        scope=scope, receipt_paths=receipt_paths, deadline=deadline, checkpoint=checkpoint, bot='SPOT')


def _collect_closed_sim_worker_campaigns(*, services, subjects, projections, scope, receipt_paths,
                                         deadline, checkpoint, bot):
    from sqlite_safety import remaining_sqlite_timeout
    from trading.native_finance_journal import _identity
    from trading.original_spot_sim_training import _closed_spot_worker_corpus_owner_basis, _closed_worker_owner_basis
    from trading.original_trend_worker_capture import (
        _closed_audit_facts, _current_original_spot_sim_closed_read, _current_original_trend_sim_closed_read)

    spot = bot == 'SPOT'
    if (scope.get('bot') != bot or type(services) is not tuple or type(receipt_paths) is not tuple
            or not 2 <= len(services) == len(receipt_paths) <= (2 if spot else 6)):
        raise ValueError('bounded original SIM worker partitions required')
    if (type(subjects) is not tuple or not 1 <= len(subjects) <= 4096
            or type(projections) not in (tuple, list) or len(projections) != len(subjects)):
        raise ValueError('bounded explicit original SIM worker subjects and projections required')
    selected_entries = {subject['entry_id'] for subject in subjects}
    by_entry = {projection['entry_id']: projection for projection in projections}
    if (len(by_entry) != len(subjects) or by_entry.keys() != selected_entries
            or any(projection['scope'] != scope for projection in projections)):
        raise ValueError('complete original SIM worker campaign projections required')
    if any(subject['cash_options'].get('owner_receipt') is not None for subject in subjects):
        raise ValueError('SIM worker campaign DATA cannot include a LIVE owner receipt')

    if checkpoint is not None:
        checkpoint()
    remaining_sqlite_timeout(deadline)
    owner_basis = _closed_spot_worker_corpus_owner_basis if spot else _closed_worker_owner_basis
    source_scope = _current_original_spot_sim_closed_read if spot else _current_original_trend_sim_closed_read
    owners = owner_basis(services, subjects, scope)
    current = source_scope(refresh=True)
    if (current is None or len(current.sources) != len(services)
            or any(source is not service for (source, _), service in zip(current.sources, services, strict=True))):
        raise ValueError('original SIM closed worker roster changed')
    audits = [audit.to_native() if spot else _closed_audit_facts(audit) for _, audit in current.sources]
    if [digest(audit) for audit in audits] != owners['closed_source_audit_sha256']:
        raise ValueError('original SIM worker partition audits changed')
    roles = [audit['role'] for audit in audits]
    identities = []
    for service, path in zip(services, receipt_paths, strict=True):
        remaining_sqlite_timeout(deadline)
        identity = _identity(path, directory=False)
        if identity != service.backend._receipt_identity() or identity in identities:
            raise ValueError('original SIM worker receipt partition differs')
        identities.append(identity)

    campaigns = []
    for subject in subjects:
        if checkpoint is not None:
            checkpoint()
        campaigns.append(_closed_sim_campaign_projection(
            services, subject, by_entry[subject['entry_id']], owners, deadline,
            receipt_identities=identities, receipt_roles=roles))
    if identities != [_identity(path, directory=False) for path in receipt_paths]:
        raise ValueError('original SIM worker receipt partitions changed')
    remaining_sqlite_timeout(deadline)
    return tuple(campaigns)


def _closed_sim_campaign_projection(services, subject, projection, owners, deadline, *,
                                    receipt_identities=None, receipt_roles=None):
    from datetime import datetime, timezone

    from core.native_finance_receipt_reader import _persistence, _span_upper
    from sqlite_safety import remaining_sqlite_timeout
    from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery

    scope = services[0].scope
    options = subject['cash_options']
    available = datetime.fromisoformat(projection['label_available_time'])
    elapsed = available - datetime(1970, 1, 1, tzinfo=timezone.utc)
    if elapsed.microseconds % 1000:
        raise ValueError('exact original campaign millisecond bound required')
    available_by_ms = (elapsed.days * 86400 + elapsed.seconds) * 1000 + elapsed.microseconds // 1000

    references = {}
    for reference in (
        subject['feature_reference'], subject['upstream_reference'], *subject['producer_references'],
        *options['observation_receipts'], *options['finance_receipts'],
    ):
        prior = references.setdefault(reference.record_id, reference)
        if (prior.context is not reference.context or prior.observation is not reference.observation
                or prior.delivery is not reference.delivery):
            raise ValueError('conflicting original campaign receipt references')
    if not 2 <= len(references) <= 130:
        raise ValueError('bounded original campaign receipt inventory required')

    records = []
    receipt_identity = None
    for record_id, reference in sorted(references.items()):
        remaining_sqlite_timeout(deadline)
        matches = [index for index, service in enumerate(services)
                   if reference.delivery is not None and service.backend.delivery_for(record_id) is reference.delivery]
        if len(matches) != 1:
            raise ValueError('actual closed campaign delivery required')
        proof = inspect_native_finance_receipt_delivery(reference.delivery).to_native()
        persistence = _persistence(proof)
        if (proof['record_id'] != record_id or proof['witness']['witness_kind'] != 'fact_commit_ack'
                or not persistence['first_fact_commit_verified'] or not persistence['first_witness_commit_verified']):
            raise ValueError('original campaign requires both first commit observations')
        observations = {
            key: persistence[key]
            for key in ('fact_commit_observation', 'witness_commit_observation', 'readback_observation')
        }
        bounds = {key: _span_upper(span) for key, span in observations.items()}
        if any(type(value) is not int or not 0 < value <= available_by_ms for value in bounds.values()):
            raise ValueError('original campaign persistence exceeds its availability')
        witness_upper = proof['witness']['available_by_ms']
        if witness_upper is not None and witness_upper > available_by_ms:
            raise ValueError('original campaign persisted witness exceeds its availability')
        identity = proof['receipt_file_identity']
        record = dict(record_id=record_id, record_sha256=proof['record_sha256'],
            witness_sha256=proof['witness_sha256'], persistence_upper_ms=bounds,
            persistence_observations=observations)
        if receipt_identities is None:
            if receipt_identity is None:
                receipt_identity = identity
            elif receipt_identity != identity:
                raise ValueError('original campaign receipt file changed')
        else:
            index, = matches
            if identity != receipt_identities[index] or proof['source_record']['scope'] != scope:
                raise ValueError('original SIM campaign delivery partition or scope differs')
            record['receipt_index'] = index
        records.append(record)

    remaining_sqlite_timeout(deadline)
    if receipt_identities is None:
        result = dict(kind=f"closed_{scope['bot'].lower()}_sim_campaign_data_v2", schema_version=2,
            scope=dict(scope), receipt_identity=receipt_identity)
    else:
        result = dict(kind=f"closed_{scope['bot'].lower()}_sim_campaign_data_v3", schema_version=3,
            scope=dict(scope), receipt_identities=receipt_identities, receipt_roles=receipt_roles)
    result.update(records=records, writer=owners,
        projection=projection, available_by_ms=available_by_ms, training_qualified=False,
        serving_authorized=False)
    if len(canonical(result)) > 256 * 1024:
        raise ValueError('bounded original campaign DATA required')
    return result
