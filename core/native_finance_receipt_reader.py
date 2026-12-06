"""Read schema3 against real finance and receipt snapshots, without reminting ACKs."""
import hashlib
import json
import sqlite3
import time

from core.original_receipt_store import _FACTS, _WITNESSES, _validate_record, _validate_witness
from trading.original_persistence_receipts import (
    MAX_FACT_BYTES, OperationContext, canonical, digest)
from trading.native_finance_receipt_contract import validate_native_file_identity


def _same(left, right):
    if canonical(left) != canonical(right):
        raise ValueError('native finance receipt does not match its source')


class _SnapshotCursor:
    """Bounded fetchmany using the original native owner's close semantics."""
    def __init__(self, owned):
        self.owned = owned

    def fetchone(self):
        return self.owned.fetchone()

    def fetchmany(self, size):
        if type(size) is not int or not 1 <= size <= 64:
            raise ValueError('bounded native snapshot fetch required')
        return self.owned._fetch(lambda: self.owned.cursor.fetchmany(size))


def _snapshot(connection, deadline, body):
    """Borrow only cursors. The caller always owns BEGIN/COMMIT/ROLLBACK."""
    from trading import expectancy_artifact_store as owners
    if not isinstance(connection, sqlite3.Connection):
        from trading.native_entry_namespace import _DeadlineConnection
        if type(connection)is _DeadlineConnection:
            from trading.native_training_qualification import _origin
            roles=('_snapshot','_borrow_native_entry_snapshot');compiled={}
            heads={name:_origin(__name__,name,compiled=compiled)for name in roles}
            if any(globals().get(name)is not heads[name][0]for name in roles):
                raise ValueError('original native namespace reader group alias changed')
            result=heads['_borrow_native_entry_snapshot'][0](connection,deadline,body)
            post_compiled={}
            for name,(function,binding)in heads.items():
                current,current_binding=_origin(__name__,name,compiled=post_compiled)
                if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
                    raise ValueError('original native namespace reader group changed')
            return result
    if not isinstance(connection, sqlite3.Connection) or not connection.in_transaction:
        raise ValueError('explicit native caller-owned read snapshot required')
    if type(deadline) not in (int, float) or not time.monotonic() < deadline < float('inf'):
        raise ValueError('finite future native reader deadline required')
    if id(connection) in owners._OWNERS:
        raise ValueError('native receipt reader cannot adopt a cursor owner')
    owner = owners._new_owner(connection)
    tracked = owners._TrackedConnection(connection, owner)
    previous_timeout = None
    primary = None
    try:
        previous_timeout = tracked.execute('PRAGMA busy_timeout').fetchone()[0]
        if owners._sql(connection, deadline, 'PRAGMA read_uncommitted').fetchone()[0] != 0:
            raise ValueError('native receipt read cannot use uncommitted data')
        result = body(lambda statement, params=(): _SnapshotCursor(
            owners._sql(connection, deadline, statement, params)))
        if time.monotonic() >= deadline:
            raise TimeoutError('native receipt read deadline elapsed')
        return result
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            owners._close_cursors(owner)
            if previous_timeout is not None:
                tracked.execute(f'PRAGMA busy_timeout={previous_timeout}')
            owners._cleanup_owned(connection, owner)
            owners._OWNERS.pop(id(connection), None)
        except BaseException as cleanup:
            owner['retained'] = True
            if primary is not None:
                primary.add_note('Native receipt read owner retained: '+type(cleanup).__name__)
            else:
                raise


def _receipt_rows(sql, record_id):
    for name, expected in (
        (_FACTS, [('record_id', 'TEXT', 1), ('payload', 'BLOB', 0),
                  ('payload_sha256', 'TEXT', 0), ('payload_bytes', 'INTEGER', 0)]),
        (_WITNESSES, [('record_id', 'TEXT', 1), ('payload', 'BLOB', 0), ('payload_sha256', 'TEXT', 0)]),
    ):
        rows = [tuple(row) for row in sql(f'PRAGMA main.table_info({name})').fetchmany(8)]
        columns = [(i, column, kind, 1, None, pk) for i, (column, kind, pk) in enumerate(expected)]
        if rows != columns:
            raise ValueError('native receipt table schema changed')
        native = sql('SELECT type FROM main.sqlite_master WHERE name=?', (name,)).fetchmany(2)
        if len(native) != 1 or native[0][0] != 'table' or sql(
                'SELECT 1 FROM main.sqlite_master WHERE type=? AND tbl_name=? LIMIT 1',
                ('trigger', name)).fetchone() is not None:
            raise ValueError('native receipt table or trigger changed')
    foreign = [tuple(row) for row in sql(f'PRAGMA main.foreign_key_list({_WITNESSES})').fetchmany(2)]
    if foreign != [(0, 0, _FACTS, 'record_id', 'record_id', 'NO ACTION', 'NO ACTION', 'NONE')]:
        raise ValueError('native receipt witness foreign key changed')
    return sql(f'''SELECT CASE WHEN length(f.payload)<=? THEN f.payload END,
        f.payload_sha256,length(f.payload),f.payload_bytes,
        CASE WHEN length(w.payload)<=? THEN w.payload END,w.payload_sha256,w.record_id
        FROM main.{_FACTS} f LEFT JOIN main.{_WITNESSES} w USING(record_id)
        WHERE f.record_id=? LIMIT 2''', (MAX_FACT_BYTES, MAX_FACT_BYTES, record_id)).fetchmany(2)


def _current_finance(sql, record):
    from trading.native_finance_journal import TRADE_COLUMNS
    observation = record['observation']
    data = observation['commit_result']['data']
    rows = sql('''SELECT l.generation_id,l.trade_id,l.request_sha256,r.params_sha256,
        CASE WHEN length(r.actual_params)<=65536 THEN r.actual_params END,
        CASE WHEN length(r.scope_json)<=65536 THEN r.scope_json END,
        r.owner_checkpoint_sha256,r.frame_manifest_sha256,r.generation_id
        FROM main.finance_trade_links_v1 l JOIN main.finance_requests_v1 r
        ON r.request_sha256=l.request_sha256
        WHERE l.generation_id=? AND l.trade_id=? LIMIT 2''',
        (data['generation_id'], data['trade_id'])).fetchmany(2)
    if len(rows) != 1:
        raise ValueError('native finance request/link is missing or ambiguous')
    row = rows[0]
    expected = (data['generation_id'], data['trade_id'], data['request_sha256'],
        data['actual_params_sha256'], canonical(observation['actual_params']),
        canonical(observation['native_scope']), data['owner_checkpoint_sha256'],
        observation['frame_manifest_sha256'], data['generation_id'])
    if tuple(row) != expected:
        raise ValueError('native finance request/link differs from the receipt')
    # Bound each text/blob operand before the row can be materialized.
    sizes = '+'.join(f'COALESCE(length(CAST({name} AS BLOB)),0)' for name in TRADE_COLUMNS)
    trades = sql('SELECT '+','.join(TRADE_COLUMNS)+
        f' FROM main.trades WHERE id=? AND ({sizes})<=65536 LIMIT 2',
        (data['trade_id'],)).fetchmany(2)
    if len(trades) != 1:
        raise ValueError('native original trade is missing or oversized')
    _same(list(trades[0]), observation['actual_params'])
    return dict(generation_id=data['generation_id'], trade_id=data['trade_id'],
                request_sha256=data['request_sha256'])


def read_native_finance_request_envelope(finance_connection, *, journal_capability=None, trade_id, deadline):
    """Current registered-file DATA only; never recreate an original process ACK."""
    from trading.native_finance_journal import (inspect_native_finance_journal,
        _validate_highlevel_envelope, _HIGHLEVEL_REQUEST_SQL, TRADE_COLUMNS)
    from sqlite_safety import remaining_sqlite_timeout
    from trading.native_finance_receipt_contract import _scope as validate_native_scope
    from trading.native_finance_account_read import PrivateFinanceReadSnapshot
    from trading.native_training_qualification import _origin
    private=type(finance_connection)is PrivateFinanceReadSnapshot
    if type(trade_id)is not int or not 0<trade_id<2**63:raise ValueError('native trade identity required')
    if private:
        if journal_capability is not None:raise ValueError('private read owns a separate read registration, not an original journal cap')
        resolve,binding=_origin('trading.native_finance_account_read','_resolve_for_current_reader')
        read_capability,deadline=resolve(finance_connection,deadline=deadline)
        current,current_binding=_origin('trading.native_finance_account_read','_resolve_for_current_reader')
        if current is not resolve or not binding.matches(current)or current_binding.sha256!=binding.sha256:
            raise ValueError('private read resolver changed')
        inspector,registration_binding=_origin('trading.native_finance_journal','inspect_native_finance_read_registration')
        registration=inspector(read_capability,deadline=deadline).to_native()
        if not registration_binding.matches(inspector):raise ValueError('private registration source changed')
    else:
        if not isinstance(finance_connection,sqlite3.Connection)or not finance_connection.in_transaction:
            raise ValueError('explicit current finance snapshot and native trade identity required')
        registration=inspect_native_finance_journal(journal_capability,connection=finance_connection).to_native()
    remaining_sqlite_timeout(deadline)
    generation = registration['generation_id']
    def body(sql):
        # Registration inspection already validates all immutable schema objects.
        schema = sql("SELECT sql FROM main.sqlite_master WHERE type='table' AND name='finance_requests_v1'").fetchone()
        if schema is None or schema[0] != _HIGHLEVEL_REQUEST_SQL:
            return None
        rows = sql("""SELECT l.generation_id,l.trade_id,l.request_sha256,r.generation_id,r.params_sha256,
            CASE WHEN length(r.actual_params)<=65536 THEN r.actual_params END,
            CASE WHEN length(r.highlevel_envelope)<=16384 THEN r.highlevel_envelope END,
            r.highlevel_envelope_sha256,r.frame_manifest_sha256,length(r.highlevel_envelope),
            CASE WHEN length(r.scope_json)<=65536 THEN r.scope_json END,length(r.scope_json)
            FROM main.finance_trade_links_v1 l JOIN main.finance_requests_v1 r
            ON r.request_sha256=l.request_sha256 WHERE l.generation_id=? AND l.trade_id=? LIMIT 2""",
            (generation, trade_id)).fetchmany(2)
        if not rows:
            return None
        if len(rows) != 1:
            raise ValueError('ambiguous current highlevel request link')
        row = rows[0]
        if row[6] is None and row[7] is None and row[9] is None:
            return None  # A legacy NULL row is never retrospectively filled.
        if (type(row[5]) is not bytes or type(row[6]) is not bytes or type(row[7]) is not str
                or row[9] != len(row[6]) or hashlib.sha256(row[6]).hexdigest() != row[7]):
            raise ValueError('current highlevel envelope pair or digest differs')
        envelope = _validate_highlevel_envelope(row[6])
        params = json.loads(row[5])
        if (type(params) is not list or len(params) != 37 or canonical(params) != row[5]
                or hashlib.sha256(row[5]).hexdigest() != row[4]
                or row[0] != generation or row[3] != generation
                or envelope['sql_request_sha256'] != row[2] or envelope['actual_params_sha256'] != row[4]
                or envelope['frame_loaded_manifest_sha256'] != row[8]
                or any(envelope[key] != registration[key] for key in
                    ('generation_id', 'registration_ref', 'registry_namespace_sha256'))
                or hashlib.sha256(canonical(dict(generation_id=generation, actual_params=params))).hexdigest() != row[2]):
            raise ValueError('current highlevel envelope differs from registered request')
        sizes = '+'.join(f'COALESCE(length(CAST({name} AS BLOB)),0)' for name in TRADE_COLUMNS)
        trades = sql('SELECT '+','.join(TRADE_COLUMNS)+
            f' FROM main.trades WHERE id=? AND ({sizes})<=65536 LIMIT 2', (trade_id,)).fetchmany(2)
        if len(trades) != 1 or canonical(list(trades[0])) != row[5]:
            raise ValueError('current highlevel request differs from original trade operands')
        if type(row[10]) is not bytes or row[11] != len(row[10]):
            raise ValueError('bounded original request scope bytes required')
        request_scope = json.loads(row[10])
        if canonical(request_scope) != row[10]:
            raise ValueError('canonical original request scope bytes required')
        validate_native_scope(request_scope, native=True)
        context = envelope['context']
        if (type(params[20]) is not int or params[20] not in (0,1)
                or type(params[30]) is not int or params[30] not in (0,1)):
            raise ValueError('known original SQL market and mode flags required')
        expected_mode = 'SIM' if params[30] == 1 else 'LIVE'
        expected_market = 'swap' if params[20] == 1 else 'spot'
        if (context['scope']['bot'] != params[0].removesuffix(' (SIM)')
                or context['scope']['mode'] != expected_mode
                or context['scope']['market_type'] != expected_market
                or context['generation'] is not None and context['generation'] != params[35]
                or request_scope['symbol'] != params[1] or request_scope['entry_id'] != params[35]
                or params[21] in ('LONG','SHORT') and request_scope['direction'] is not None
                    and request_scope['direction'] != params[21]
                or any(request_scope[key] is not None and request_scope[key] != context['scope'][key]
                    for key in ('bot','mode','venue','market_type','account_scope'))):
            raise ValueError('current highlevel context contradicts accounting or stored request scope')
        if ('scope_version' in context['scope'] or 'scope_version' in request_scope) and (
                type(context['scope'].get('scope_version')) is not int or context['scope'].get('scope_version') != 2
                or type(request_scope.get('scope_version')) is not int or request_scope.get('scope_version') != 2):
            raise ValueError('current highlevel credential scope version differs')
        return envelope
    if private:
        read_body,read_binding=_origin('trading.native_finance_account_read','_read_current_envelope_body')
        envelope=read_body(finance_connection,deadline,body)
        actual,actual_binding=_origin('trading.native_finance_account_read','_read_current_envelope_body')
        if actual is not read_body or not read_binding.matches(actual)or actual_binding.sha256!=read_binding.sha256:
            raise ValueError('private envelope body loan changed')
    else:envelope = _snapshot(finance_connection, deadline, body)
    if time.monotonic() >= deadline:
        raise TimeoutError('current highlevel request reader deadline elapsed')
    return dict(kind='current_native_finance_request_envelope_read_v1', state='KNOWN' if envelope else 'UNKNOWN',
        generation_id=generation, trade_id=trade_id, envelope=envelope,
        database_generation_verified=True, current_persisted_context_verified=envelope is not None,
        original_preinsert_observed=False, original_first_ack_verified=False, receipt_delivery_verified=False,
        available_by_ms=None, available_at_cutoff=False, continuation_verified=False,
        source_authority_verified=False, account_truth_verified=False, serving_authorized=False)


def _clock_upper(clock, sampled_ns):
    if clock['status'] != 'known':
        return None
    # A syntactically valid clock digest cannot mint an as-of bound. For this
    # live-process proof require the actual loaded original clock source and
    # the original sampler's process nonce as well as the measured interval.
    try:
        from trading.native_training_qualification import _origin
        from trading.original_feature_observation import _PROCESS_ID
        function, binding = _origin('core.clock', 'availability_time_interval_ms')
        if (clock['clock_loaded_manifest_sha256'] != binding.sha256
                or clock['process_nonce'] != _PROCESS_ID):
            return None
    except (ValueError, TypeError, AttributeError, KeyError):
        return None
    elapsed = sampled_ns - clock['monotonic_before_ns']
    if elapsed < 0:
        return None
    upper = clock['upper_ms'] + (elapsed + 999999)//1000000
    return upper if 0 < upper < 2**63 else None


def _span_upper(span):
    from trading.native_finance_receipt_contract import _clock, _integer, _shape, _hex
    fields = {'kind', 'monotonic_before_ns', 'monotonic_after_ns', 'monotonic_sampled_ns',
              'capture_before', 'capture_after', 'caller_loaded_manifest_sha256'}
    _shape(span, fields)
    if type(span['kind']) is not str or not 0 < len(span['kind']) <= 128:
        raise ValueError('native receipt persistence span kind required')
    _hex(span['caller_loaded_manifest_sha256'])
    for key in ('monotonic_before_ns', 'monotonic_after_ns', 'monotonic_sampled_ns'):
        _integer(span[key])
    if not span['monotonic_before_ns'] <= span['monotonic_after_ns'] <= span['monotonic_sampled_ns']:
        raise ValueError('native receipt persistence span reversed')
    for key in ('capture_before', 'capture_after'):
        _clock(span[key])
        clock = span[key]
        if clock['status'] == 'known' and not (span['monotonic_before_ns'] <= clock['monotonic_before_ns'] <= clock['monotonic_after_ns'] <= span['monotonic_sampled_ns']):
            raise ValueError('native receipt clock sample outside persistence span')
    return _clock_upper(span['capture_after'], span['monotonic_sampled_ns'])


def _persistence(proof):
    from trading.native_finance_receipt_contract import _shape
    value = proof['persistence_observation']
    _shape(value, ('append_outcome', 'first_fact_commit_verified', 'first_witness_commit_verified',
                   'fact_commit_observation', 'witness_commit_observation', 'readback_observation'))
    if value['append_outcome'] not in ('inserted', 'existing', 'recovery_read'):
        raise ValueError('actual native receipt append outcome required')
    for key in ('first_fact_commit_verified', 'first_witness_commit_verified'):
        if type(value[key]) is not bool:
            raise ValueError('native persistence provenance flag required')
    for flag, field in (('first_fact_commit_verified', 'fact_commit_observation'),
                        ('first_witness_commit_verified', 'witness_commit_observation')):
        if value[flag] != (value[field] is not None):
            raise ValueError('native receipt persistence provenance is incomplete')
        if value[field] is not None:
            _span_upper(value[field])
    if value['first_fact_commit_verified'] and value['append_outcome'] != 'inserted':
        raise ValueError('existing fact cannot acquire a first insertion ACK')
    _span_upper(value['readback_observation'])
    spans = [value[key] for key in ('fact_commit_observation', 'witness_commit_observation', 'readback_observation') if value[key] is not None]
    if any(left['monotonic_sampled_ns'] > right['monotonic_before_ns'] for left, right in zip(spans, spans[1:])):
        raise ValueError('native receipt commit/readback order reversed')
    return value


def _availability(record, persistence):
    """An observed clock bound can be extended only by its measured interval."""
    ack = record['observation']['commit_result']['commit_ack_observation']
    upper = _clock_upper(ack['capture_after'], ack['monotonic_sampled_ns'])
    if upper is None:
        return None
    bounds = [_span_upper(persistence[key]) for key in
              ('fact_commit_observation', 'witness_commit_observation', 'readback_observation')]
    if any(bound is None for bound in bounds):
        return None
    # Legacy witness.available_by_ms was sampled BEFORE its own COMMIT. It
    # remains untouched and cannot date schema3 witness persistence.
    result = max(upper, *bounds)
    return result if 0 < result < 2**63 else None


def read_native_finance_receipt(connection, record_id, *, finance_connection,
        journal_capability, expected_context, commit_observation=None, delivery=None,
        cutoff_ms=None, deadline):
    """Verify current data; old bytes alone cannot restore original process proof.

    Both connections must already be in explicit caller-owned read snapshots.
    Native SQL-origin qualification additionally requires the original opaque
    commit observation AND the original writer's opaque receipt delivery.
    """
    if connection is finance_connection or type(expected_context) is not OperationContext:
        raise ValueError('separate native receipt/finance snapshots and frozen context required')
    if type(record_id) is not str or len(record_id) != 32 or any(c not in '0123456789abcdef' for c in record_id):
        raise ValueError('native receipt record identity required')
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63):
        raise ValueError('native receipt cutoff must be a positive integer')
    if not isinstance(finance_connection, sqlite3.Connection) or not finance_connection.in_transaction:
        raise ValueError('explicit original finance read snapshot required')
    from trading.native_finance_journal import inspect_native_finance_journal, _identity
    registration = inspect_native_finance_journal(journal_capability, connection=finance_connection).to_native()
    rows = _snapshot(connection, deadline, lambda sql: _receipt_rows(sql, record_id))
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('native receipt fact is ambiguous')
    raw, fingerprint, size, declared_size, witness_raw, witness_sha, witness_id = rows[0]
    if raw is None or size != declared_size or len(raw) != size or hashlib.sha256(raw).hexdigest() != fingerprint:
        raise ValueError('native receipt fact bytes changed or exceed their budget')
    record = _validate_record(raw)
    if record['kind'] not in ('native_finance_commit_receipt_v1', 'native_finance_commit_receipt_v2') or record['record_id'] != record_id:
        raise ValueError('native reader requires its exact schema3 record')
    for key in ('operation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256',
                'scope', 'generation', 'producer_id'):
        expected = dict(expected_context.scope) if key == 'scope' else getattr(expected_context, key)
        _same(record[key], expected)
    if expected_context.binding_evidence is not None:
        raise ValueError('legacy runtime binding cannot substitute for native finance binding')
    old = record['observation']['generation_registration']
    for key in ('generation_id', 'registration_ref', 'registry_namespace_sha256',
                'database_identity', 'registry_identity'):
        _same(old[key], registration[key])
    current = _snapshot(finance_connection, deadline, lambda sql: _current_finance(sql, record))
    if witness_id is not None and witness_raw is None:
        raise ValueError('native receipt witness exceeds its budget')
    witness = None if witness_raw is None else _validate_witness(witness_raw, witness_sha, record_id, fingerprint)
    original_observed = False
    if commit_observation is not None:
        from trading.native_finance_journal import inspect_native_finance_commit_observation
        source = inspect_native_finance_commit_observation(commit_observation).to_native()
        _same(source, record['observation'])
        original_observed = True
    delivery_verified = False
    persistence = None
    if delivery is not None:
        from trading.native_finance_receipt_producer import inspect_native_finance_receipt_delivery
        proof = inspect_native_finance_receipt_delivery(delivery).to_native()
        _same(proof['source_record'], record)
        _same(proof['record_id'], record_id); _same(proof['record_sha256'], fingerprint)
        _same(proof['witness'], witness); _same(proof['witness_sha256'], witness_sha)
        persistence = _persistence(proof)
        def location(sql):
            rows = sql('PRAGMA database_list').fetchmany(8)
            paths = [row[2] for row in rows if row[1] == 'main']
            if len(paths) != 1 or not paths[0]:
                raise ValueError('file-backed native receipt snapshot required')
            return paths[0]
        path = _snapshot(connection, deadline, location)
        identity = _identity(path, directory=False)
        validate_native_file_identity(proof['receipt_file_identity'])
        _same(identity, proof['receipt_file_identity'])
        delivery_verified = True
    first = (original_observed and delivery_verified and witness is not None
             and witness['witness_kind'] == 'fact_commit_ack'
             and persistence['first_fact_commit_verified']
             and persistence['first_witness_commit_verified'])
    available = _availability(record, persistence) if first else None
    if time.monotonic() >= deadline:
        raise TimeoutError('native receipt reader deadline elapsed')
    return dict(record=record, witness=witness, state='PENDING' if witness is None else 'RECORDED',
        current_finance_subject=current, database_generation_verified=True,
        original_commit_observed=original_observed, receipt_delivery_verified=delivery_verified,
        original_first_ack_verified=first, available_by_ms=available,
        available_at_cutoff=available is not None and (cutoff_ms is None or available <= cutoff_ms),
        source_authority_verified=False, account_truth_verified=False,
        original_owner_write_verified=False, cash_label_qualified=False,
        serving_authorized=False, full_goal_complete=False)



def _borrow_native_entry_snapshot(connection,deadline,body):
    """Borrow this exact namespace owner; never adopt or finish its transaction."""
    import threading
    from trading import expectancy_artifact_store as owners
    from trading.native_entry_namespace import _DeadlineConnection
    if type(connection)is not _DeadlineConnection:
        raise ValueError('exact original native namespace snapshot required')
    raw,owner=connection.connection,connection.owner
    if (not isinstance(raw,sqlite3.Connection)or not raw.in_transaction
            or owners._OWNERS.get(id(raw))is not owner
            or owner.get('connection')is not raw or owner.get('thread')!=threading.get_ident()
            or owner.get('transaction_owned')is not True or owner.get('retained')is not False
            or owner.get('unknown_cursor')is not False or owner.get('foreign_cursors')):
        raise ValueError('original caller-owned namespace transaction unavailable')
    if (type(deadline)not in(int,float)or type(connection.deadline)not in(int,float)
            or not time.monotonic()<deadline<float('inf')
            or not time.monotonic()<connection.deadline<float('inf')):
        raise ValueError('finite future original namespace deadline required')
    deadline=min(deadline,connection.deadline)
    prior=set(owner['cursors']);plain=owners._TrackedConnection(raw,owner)
    primary=None;previous_timeout=None
    try:
        previous_timeout=plain.execute('PRAGMA busy_timeout').fetchone()[0]
        if owners._sql(raw,deadline,'PRAGMA read_uncommitted').fetchone()[0]!=0:
            raise ValueError('native namespace receipt read cannot use uncommitted data')
        result=body(lambda statement,params=():_SnapshotCursor(owners._sql(raw,deadline,statement,params)))
        if time.monotonic()>=deadline:raise TimeoutError('native namespace reader deadline elapsed')
        return result
    except BaseException as error:
        primary=error
        raise
    finally:
        errors=[]
        # Existing namespace cursors remain owned by the namespace even if a
        # later reader fails. Only cursors opened by this call are retried here.
        for identity,cursor in tuple(owner['cursors'].items()):
            if identity in prior:continue
            try:
                if cursor.close()is not None:raise ValueError('borrowed cursor close unconfirmed')
                owner['cursors'].pop(identity,None)
            except BaseException as error:errors.append(error)
        try:
            if previous_timeout is not None:plain.execute(f'PRAGMA busy_timeout={previous_timeout}')
            if owner['unknown_cursor']or owner['foreign_cursors']:
                raise ValueError('borrowed native reader retained an unknown cursor')
        except BaseException as error:errors.append(error)
        if errors:
            owner['retained']=True
            if primary is not None:
                for error in errors:primary.add_note('Borrowed native receipt cursor retained: '+type(error).__name__)
            else:
                for error in errors[1:]:errors[0].add_note('Additional borrowed native cursor cleanup: '+type(error).__name__)
                raise errors[0]
