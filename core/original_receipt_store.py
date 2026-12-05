"""Bounded append-only storage for original persistence-hook observations.

The financial write, fact commit, and witness commit are separate boundaries.
Missing witnesses remain pending. Recovery dates a current read, never an old
ACK. Connections belong to the worker/caller, never to a financial transaction.
"""
from __future__ import annotations

import hashlib
import inspect
import json
import math
from queue import Empty
import sys
import threading
from types import ModuleType
from uuid import uuid4

from trading.original_persistence_receipts import (
    CLOCK_KIND, MAX_FACT_BYTES, ClockSample, OperationContext, ReceiptQueue,
    canonical, digest, receipt_admission_lock, runtime_clock_sample,
)

_FACTS = 'original_persistence_facts_v1'
_WITNESSES = 'original_persistence_witnesses_v1'
_JOURNAL_MODES = {'delete', 'persist', 'truncate', 'wal'}
_THREAD_TYPE = threading.Thread
_THREAD_START = threading.Thread.start
_THREAD_START_CODE = threading.Thread.start.__code__
_FUTREND_GRAPH_KINDS = frozenset((
    'original_futrend_monitor_row_graph_event_v1',
    'original_futrend_physical_partial_graph_event_v1',
    'original_futrend_physical_partial_recovery_graph_event_v1',
    'original_futrend_physical_offline_graph_event_v1',
    'original_futrend_cash_maintenance_graph_event_v1',
    'original_futrend_current_cash_stream_graph_event_v1',
    'original_futrend_closed_cash_maintenance_graph_event_v1',
    'original_futrend_native_closed_cash_maintenance_graph_event_v1',
    'original_futrend_open_funding_graph_event_v1',
    'original_futrend_startup_graph_event_v1',
))


def _identity(value):
    return (type(value) is str and len(value) == 32
            and all(char in '0123456789abcdef' for char in value))


def _unique(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError('duplicate receipt record field')
        result[name] = value
    return result


def _decode(raw):
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_FACT_BYTES:
        raise ValueError('invalid receipt record size')
    value = json.loads(raw, object_pairs_hook=_unique)
    if canonical(value) != raw:
        raise ValueError('receipt record must preserve its canonical bytes')
    return value


def _validate_record(raw):
    value = _decode(raw)
    if type(value) is dict and value.get('kind') in {
            'original_cross_basket_receipt_v1', 'original_cross_entry_receipt_v1',
            'original_cross_topup_scope_receipt_v1',
            'original_cross_feature_receipt_v1', 'original_cross_admission_receipt_v1',
            'original_cross_candidate_commit_receipt_v1',
            'original_cross_market_receipt_v1',
            'original_cross_state_receipt_v1', 'original_cross_slot_commit_receipt_v1',
            'original_cross_recovery_claim_receipt_v1'}:
        from trading.original_cross_receipt_contract import validate_original_cross_receipt
        return validate_original_cross_receipt(value)
    if type(value) is dict and value.get('kind') in {
            'original_futures_entry_admin_receipt_v1',
            'original_futures_public_source_receipt_v1', 'original_futures_market_source_receipt_v1', 'original_futures_public_source_link_receipt_v1',
            'original_futures_feature_receipt_v1', 'original_futures_decision_receipt_v1',
            'original_futures_entry_receipt_v1', 'original_futures_promotion_receipt_v1',
            'original_futures_fragment_cost_receipt_v1', 'original_futures_private_cost_read_receipt_v1', 'original_futures_state_receipt_v1'}:
        from trading.original_futures_receipt_contract import validate_original_futures_receipt
        return validate_original_futures_receipt(value)
    if type(value) is dict and value.get('kind') in ('original_futrend_entry_fetch_receipt_v1', 'original_futrend_entry_fetch_receipt_v2'):
        from trading.original_futrend_entry_fetch_receipt_contract import validate_original_futrend_entry_fetch_receipt
        return validate_original_futrend_entry_fetch_receipt(value)
    if type(value) is dict and value.get('kind') in ('original_futrend_entry_admin_receipt_v1', 'original_futrend_entry_admin_receipt_v2'):
        from trading.original_futrend_admin_receipt_contract import validate_original_futrend_admin_receipt
        return validate_original_futrend_admin_receipt(value)
    if type(value) is dict and value.get('kind') in ('native_finance_commit_receipt_v1', 'native_finance_commit_receipt_v2'):
        from trading.native_finance_receipt_contract import validate_native_finance_receipt_record
        return validate_native_finance_receipt_record(value)
    if type(value) is dict and value.get('kind') in ('native_owner_write_receipt_v1', 'native_owner_write_receipt_v2'):
        from trading.native_owner_write_receipt_contract import validate_native_owner_write_receipt_record
        return validate_native_owner_write_receipt_record(value)
    if type(value) is dict and value.get('kind') in {
            'original_spot_public_producer_receipt_v1', 'original_spot_upstream_receipt_v1',
            'original_spot_feature_receipt_v1', 'original_spot_admission_receipt_v1',
            'original_spot_state_receipt_v1', 'original_spot_acquisition_state_receipt_v1', 'original_spot_entry_fill_receipt_v1',
            'original_spot_entry_promotion_receipt_v1', 'original_spot_cash_read_receipt_v1',
            'original_spot_recovery_read_receipt_v1'}:
        from trading.original_spot_receipt_contract import validate_original_spot_receipt
        return validate_original_spot_receipt(value)
    if type(value) is dict and value.get('kind') == 'original_feature_observation_record_v1':
        from trading.original_feature_record_contract import validate_original_feature_observation_record
        return validate_original_feature_observation_record(value)
    if type(value) is dict and value.get('kind') == 'original_recovery_graph_event_v1':
        from trading.original_recovery_graph_contract import validate_recovery_graph_event
        return validate_recovery_graph_event(value)
    if type(value) is dict and value.get('kind') == 'original_close_graph_event_v1':
        from trading.original_close_graph_contract import validate_close_graph_event
        return validate_close_graph_event(value)
    if type(value) is dict and (value.get('kind') in {
            'original_private_port_event_v1', 'original_service_port_event_v2',
            'original_retry_port_event_v1', 'original_fetch_port_event_v1',
            'original_entry_feature_port_event_v1', 'original_partial_effect_port_event_v1',
            'original_futrend_monitor_port_event_v1'}
            or value.get('kind') in _FUTREND_GRAPH_KINDS):
        from trading.original_service_port_contract import validate_port_event
        return validate_port_event(value)
    fields = {'schema_version', 'record_id', 'kind', 'producer_id', 'process_id', 'writer_id',
        'operation_id', 'activation_id', 'invocation_id', 'request_sha256', 'source_policy_sha256',
        'scope', 'generation', 'generation_binding', 'facts', 'facts_sha256',
        'original_ack_monotonic_ns', 'original_ack_upper_ms', 'original_clock_bound_kind',
        'account_truth_verified'}
    if type(value) is dict and type(value.get('schema_version')) is int and value['schema_version'] == 2:
        fields |= {'binding_evidence', 'binding_evidence_sha256'}
    if (type(value) is not dict or set(value) != fields or type(value['schema_version']) is not int
            or value['schema_version'] not in (1, 2) or value['kind'] not in {
                'state_file_write_ack', 'accounting_insert_commit_ack', 'accounting_existing_trade_read_ack',
                'accounting_cash_event_insert_commit_ack', 'accounting_existing_cash_event_read_ack'}
            or value['account_truth_verified'] is not False
            or value['generation_binding'] != 'declared_operation_context'
            or digest(value['facts']) != value['facts_sha256']):
        raise ValueError('invalid original persistence record')
    # Reuse the frozen context validator without deriving missing scope.
    OperationContext(operation_id=value['operation_id'], invocation_id=value['invocation_id'],
        request_sha256=value['request_sha256'], source_policy_sha256=value['source_policy_sha256'],
        scope=value['scope'], generation=value['generation'], sink=ReceiptQueue(max_items=1),
        producer_id=value['producer_id'])
    for key in ('record_id', 'process_id', 'activation_id'):
        if not _identity(value[key]):
            raise ValueError('invalid original writer identity')
    # State writers carry an object-lifetime nonce. Accounting has no native
    # database generation: its writer label is the declared producer identity,
    # which OperationContext intentionally permits as an opaque token.
    if ((value['kind'] == 'state_file_write_ack' and not _identity(value['writer_id']))
            or (value['kind'] in ('accounting_insert_commit_ack', 'accounting_existing_trade_read_ack',
                'accounting_cash_event_insert_commit_ack', 'accounting_existing_cash_event_read_ack')
                and value['writer_id'] != value['producer_id'])):
        raise ValueError('invalid original writer binding')
    upper = value['original_ack_upper_ms']
    monotonic = value['original_ack_monotonic_ns']
    if monotonic is not None and (type(monotonic) is not int or monotonic < 0):
        raise ValueError('invalid original monotonic latch')
    if ((upper is None) != (value['original_clock_bound_kind'] is None)
            or (upper is not None and (type(upper) is not int or not 0 < upper < 2**63
                or value['original_clock_bound_kind'] != CLOCK_KIND or monotonic is None))):
        raise ValueError('invalid original availability observation')
    facts = value['facts']
    recovery_read = value['kind'] == 'accounting_existing_trade_read_ack'
    if recovery_read:
        from trading.original_persistence_receipts import validate_accounting_recovery_facts
        validate_accounting_recovery_facts(facts)
        if value['schema_version'] != 2:
            raise ValueError('native accounting recovery read requires its actual schema6 binding')
    cash_event = value['kind'] in ('accounting_cash_event_insert_commit_ack', 'accounting_existing_cash_event_read_ack')
    if cash_event:
        from trading.futrend_cash_receipt_schema import validate_cash_event_persistence_facts
        validate_cash_event_persistence_facts(facts,
            recovery_read=value['kind'] == 'accounting_existing_cash_event_read_ack')
        if value['schema_version'] != 2:
            raise ValueError('cash event requires actual native runtime binding evidence')
        event, scope = facts['event'], value['scope']
        if (scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE' or scope['market_type'] != 'swap'
                or scope['venue'] != event['venue'] or value['generation'] != event['entry_id']
                or digest({k: scope[k] for k in ('bot', 'mode', 'venue', 'account_scope')}) != event['scope_sha256']):
            raise ValueError('actual cash event contradicts native scope/generation')
    elif value['kind'] == 'state_file_write_ack':
        if (type(facts) is not dict or set(facts) != {'revision', 'snapshot', 'snapshot_sha256', 'durability'}
                or type(facts['revision']) is not int or facts['revision'] < 0
                or type(facts['snapshot']) is not dict or digest(facts['snapshot']) != facts['snapshot_sha256']
                or facts['durability'] != 'atomic_save_json_file_and_parent_flush_ack'):
            raise ValueError('invalid original snapshot binding')
    else:
        from trading.sim_trade_fragment_availability import TRADE_FIELDS
        if (type(facts) is not dict or set(facts) != {'trade_id', 'trade', 'trade_sha256', 'durability',
                'sqlite_synchronous', 'database_generation_verified'} | ({'dedup_read'} if recovery_read else set())
                or type(facts['trade_id']) is not int or facts['trade_id'] <= 0
                or type(facts['trade']) is not dict or set(facts['trade']) != set(TRADE_FIELDS)
                or type(facts['trade']['id']) is not int or facts['trade']['id'] != facts['trade_id']
                or digest(facts['trade']) != facts['trade_sha256']
                or facts['durability'] != ('sqlite_existing_trade_read_ack' if recovery_read else 'sqlite_commit_ack') or facts['database_generation_verified'] is not False
                or type(facts['sqlite_synchronous']) is not int or not 0 <= facts['sqlite_synchronous'] <= 3):
            raise ValueError('invalid original accounting binding')
        trade, scope = facts['trade'], value['scope']
        if (trade['bot_name'] != scope['bot'] + (' (SIM)' if scope['mode'] == 'SIM' else '')
                or type(trade['is_sim']) is not int or trade['is_sim'] != int(scope['mode'] == 'SIM')
                or type(trade['is_futures']) is not int
                or trade['is_futures'] != int(scope['market_type'] == 'swap')
                or type(trade['is_partial']) is not int or trade['is_partial'] not in (0, 1)
                or (value['generation'] is not None and trade['entry_id'] != value['generation'])):
            raise ValueError('original accounting facts contradict their declared scope')
    if value['schema_version'] == 2:
        from trading.original_runtime_capture import validate_binding_evidence
        if digest(value['binding_evidence']) != value['binding_evidence_sha256']:
            raise ValueError('original native binding evidence was changed')
        validate_binding_evidence(value['binding_evidence'], value)
    return value


class ReceiptStore:
    """Caller-owned connection, two commits, immutable first witness."""
    def __init__(self, connection, *, clock=runtime_clock_sample,
                 max_records=100000, max_bytes=256 * 1024 * 1024):
        if connection.in_transaction or not callable(clock):
            raise ValueError('receipt store needs its own idle connection and clock')
        if type(max_records) is not int or not 1 <= max_records <= 1000000:
            raise ValueError('invalid receipt record limit')
        if type(max_bytes) is not int or not 1 <= max_bytes <= 1024**3:
            raise ValueError('invalid receipt storage limit')
        self.connection, self.clock = connection, clock
        self.max_records, self.max_bytes = max_records, max_bytes
        self.writer_id = uuid4().hex
        from sqlite_safety import (harden_sqlite_connection, require_sqlite_rw_policy,
                                   SQLiteMigrationRequired, SQLiteWritePolicyError)
        harden_sqlite_connection(connection, close_on_failure=False)
        connection.execute('PRAGMA busy_timeout=25')
        try:
            require_sqlite_rw_policy(connection, close_on_failure=False)
        except SQLiteMigrationRequired:
            raise
        except SQLiteWritePolicyError as error:
            raise ValueError('receipt store requires DELETE/EXTRA write capability') from error
        connection.execute('PRAGMA foreign_keys=ON')
        connection.execute('PRAGMA read_uncommitted=OFF')
        self.journal_mode = connection.execute('PRAGMA main.journal_mode').fetchone()[0]
        self.sqlite_synchronous = connection.execute('PRAGMA synchronous').fetchone()[0]
        if (self.journal_mode != 'delete'
                or self.sqlite_synchronous != 3
                or connection.execute('PRAGMA foreign_keys').fetchone()[0] != 1
                or connection.execute('PRAGMA read_uncommitted').fetchone()[0] != 0):
            raise ValueError('receipt store requires file-backed durable isolated commits')
        connection.execute(f'''CREATE TABLE IF NOT EXISTS main.{_FACTS} (
            record_id TEXT PRIMARY KEY NOT NULL, payload BLOB NOT NULL,
            payload_sha256 TEXT NOT NULL, payload_bytes INTEGER NOT NULL)''')
        connection.execute(f'''CREATE TABLE IF NOT EXISTS main.{_WITNESSES} (
            record_id TEXT PRIMARY KEY NOT NULL REFERENCES {_FACTS}(record_id),
            payload BLOB NOT NULL, payload_sha256 TEXT NOT NULL)''')
        connection.commit()
        self._check_schema()

    def _check_schema(self):
        conn = self.connection
        for name, columns in (
            (_FACTS, [('record_id', 'TEXT', 1), ('payload', 'BLOB', 0),
                      ('payload_sha256', 'TEXT', 0), ('payload_bytes', 'INTEGER', 0)]),
            (_WITNESSES, [('record_id', 'TEXT', 1), ('payload', 'BLOB', 0),
                          ('payload_sha256', 'TEXT', 0)]),
        ):
            info = conn.execute(f'PRAGMA main.table_info({name})').fetchmany(8)
            expected = [(index, column, kind, 1, None, primary)
                        for index, (column, kind, primary) in enumerate(columns)]
            if (info != expected or conn.execute(
                    'SELECT type FROM main.sqlite_master WHERE name=?', (name,)).fetchone() != ('table',)
                    or conn.execute('SELECT 1 FROM main.sqlite_master WHERE type=? AND tbl_name=? LIMIT 1',
                                    ('trigger', name)).fetchone() is not None):
                raise ValueError('incompatible original receipt schema or trigger')
        if conn.execute(f'PRAGMA main.foreign_key_list({_WITNESSES})').fetchmany(2) != [
                (0, 0, _FACTS, 'record_id', 'record_id', 'NO ACTION', 'NO ACTION', 'NONE')]:
            raise ValueError('incompatible original receipt witness foreign key')

    def _check_commit_settings(self):
        conn = self.connection
        synchronous = conn.execute('PRAGMA main.synchronous').fetchone()[0]
        journal_mode = conn.execute('PRAGMA main.journal_mode').fetchone()[0]
        if (synchronous != 3 or synchronous != self.sqlite_synchronous
                or journal_mode != 'delete' or journal_mode != self.journal_mode
                or conn.execute('PRAGMA read_uncommitted').fetchone()[0] != 0):
            raise ValueError('receipt store commit settings changed')
        return journal_mode, synchronous

    def append(self, raw):
        record = _validate_record(raw)
        record_id, fingerprint = record['record_id'], hashlib.sha256(raw).hexdigest()
        conn = self.connection
        if conn.in_transaction:
            raise ValueError('receipt append cannot join a financial transaction')
        try:
            self._check_commit_settings()
            conn.execute('BEGIN IMMEDIATE')
            self._check_schema()
            existing = conn.execute(f'''SELECT CASE WHEN length(payload)<=? THEN payload END,
                payload_sha256,length(payload),payload_bytes FROM main.{_FACTS} WHERE record_id=?''',
                                    (MAX_FACT_BYTES, record_id)).fetchone()
            inserted = existing is None
            if inserted:
                rows, size = conn.execute(
                    f'SELECT COUNT(*),COALESCE(SUM(length(payload)),0) FROM main.{_FACTS}').fetchone()
                if rows >= self.max_records or size + len(raw) > self.max_bytes:
                    raise ValueError('receipt store capacity reached')
                conn.execute(f'INSERT INTO main.{_FACTS} VALUES (?,?,?,?)', (record_id, raw, fingerprint, len(raw)))
            elif (existing[0] != raw or existing[1] != fingerprint or existing[2] != len(raw)
                  or existing[3] != len(raw)):
                raise ValueError('original receipt identity conflict')
            prior = self._prior_witness(record_id)
            committed_mode, committed_sync = self._check_commit_settings()
            conn.commit()
            if prior is not None:
                _validate_witness(prior[0], prior[1], record_id, fingerprint)
                return 'existing'
            try:
                sample = self.clock()
            except Exception:
                sample = None
            upper = sample.upper_ms if type(sample) is ClockSample else None
            witness = {'schema_version': 1, 'record_id': record_id, 'record_sha256': fingerprint,
                'witness_kind': 'fact_commit_ack' if inserted else 'recovery_read',
                'writer_id': self.writer_id, 'available_by_ms': upper,
                'clock_bound_kind': CLOCK_KIND if upper is not None else None,
                'monotonic_ns': sample.monotonic_ns if type(sample) is ClockSample else None,
                'sqlite_synchronous': committed_sync, 'journal_mode': committed_mode}
            payload = canonical(witness)
            self._check_commit_settings()
            conn.execute('BEGIN IMMEDIATE')
            self._check_schema()
            # Another scoped writer may have published the first witness while
            # the clock was sampled. Preserve it; never overwrite/backdate it.
            prior = self._prior_witness(record_id)
            if prior is None:
                conn.execute(f'INSERT INTO main.{_WITNESSES} VALUES (?,?,?)',
                             (record_id, payload, hashlib.sha256(payload).hexdigest()))
            else:
                _validate_witness(prior[0], prior[1], record_id, fingerprint)
            self._check_commit_settings()
            conn.commit()
            return 'inserted' if inserted else 'recovery_read'
        except Exception as primary:
            try:
                conn.rollback()
            except Exception as cleanup:
                try:
                    BaseException.add_note(primary, 'Receipt append rollback: ' + type(cleanup).__name__)
                except Exception:
                    pass  # A diagnostic note must not replace the append failure.
            raise

    def _batch_witness_payload(self, record_id, fingerprint, inserted, committed_mode, committed_sync):
        try:
            sample = self.clock()
        except Exception:
            sample = None
        upper = sample.upper_ms if type(sample) is ClockSample else None
        witness = {'schema_version': 1, 'record_id': record_id, 'record_sha256': fingerprint,
            'witness_kind': 'fact_commit_ack' if inserted else 'recovery_read',
            'writer_id': self.writer_id, 'available_by_ms': upper,
            'clock_bound_kind': CLOCK_KIND if upper is not None else None,
            'monotonic_ns': sample.monotonic_ns if type(sample) is ClockSample else None,
            'sqlite_synchronous': committed_sync, 'journal_mode': committed_mode}
        return canonical(witness)

    def _append_new_batch(self, facts, *, reservations, segment_bytes, page_size):
        # The original segment owner validated these wires. A refusal occurs
        # before any insert so the caller may use the existing single append.
        conn = self.connection
        if conn.in_transaction:
            raise ValueError('receipt append cannot join a financial transaction')
        ids = tuple(fact[0] for fact in facts)
        placeholders = ','.join('?' for _ in ids)
        try:
            self._check_commit_settings()
            conn.execute('BEGIN IMMEDIATE')
            self._check_schema()
            present = conn.execute(f'SELECT 1 FROM main.{_FACTS} WHERE record_id IN ({placeholders}) LIMIT 1',
                                   ids).fetchone()
            used = conn.execute('PRAGMA main.page_count').fetchone()[0] * page_size
            incoming = sum(fact[3] for fact in facts)
            row_limit = min(self.max_records, 100000)
            actual_page_size = conn.execute('PRAGMA main.page_size').fetchone()[0]
            # BLOB and TEXT lengths are bounded by the space on database pages.
            # Allow 32 extra characters per row for SQLite's numeric conversion
            # in this non-STRICT table. Near the cap, apply the exact original sum.
            if actual_page_size == page_size and used + incoming + 32 * row_limit <= self.max_bytes:
                rows, = conn.execute(f'SELECT COUNT(*) FROM main.{_FACTS}').fetchone()
                excess_bytes = False
            else:
                rows, size = conn.execute(
                    f'SELECT COUNT(*),COALESCE(SUM(length(payload)),0) FROM main.{_FACTS}'
                ).fetchone()
                excess_bytes = size + incoming > self.max_bytes
            if present is not None or rows + len(facts) > row_limit or excess_bytes:
                conn.rollback()
                return 0

            # Physical capacity can admit a shorter FIFO prefix. Select it in
            # the same write transaction using the original per-record reserve.
            reserve = sum(reservations)
            count = len(facts)
            while count >= 2 and used + reserve > segment_bytes:
                count -= 1
                reserve -= reservations[count]
            if count < 2:
                conn.rollback()
                return 0
            facts = facts[:count]
            conn.executemany(f'INSERT INTO main.{_FACTS} VALUES (?,?,?,?)', facts)
            mode, sync = self._check_commit_settings()
            conn.commit()

            witnesses = []
            for record_id, _, fingerprint, _ in facts:
                payload = self._batch_witness_payload(record_id, fingerprint, True, mode, sync)
                witnesses.append((record_id, payload, hashlib.sha256(payload).hexdigest(), fingerprint))
            self._check_commit_settings()
            conn.execute('BEGIN IMMEDIATE')
            self._check_schema()
            for record_id, payload, payload_sha, fingerprint in witnesses:
                prior = self._prior_witness(record_id)
                if prior is None:
                    conn.execute(f'INSERT INTO main.{_WITNESSES} VALUES (?,?,?)', (record_id, payload, payload_sha))
                else:
                    _validate_witness(prior[0], prior[1], record_id, fingerprint)
            self._check_commit_settings()
            conn.commit()
            return count
        except BaseException as primary:
            try:
                conn.rollback()
            except BaseException as cleanup:
                try:
                    BaseException.add_note(primary, 'Receipt batch rollback: ' + type(cleanup).__name__)
                except BaseException:
                    pass
            raise

    def _prior_witness(self, record_id):
        row = self.connection.execute(f'''SELECT CASE WHEN length(payload)<=? THEN payload END,
            payload_sha256 FROM main.{_WITNESSES} WHERE record_id=?''',
            (MAX_FACT_BYTES, record_id)).fetchone()
        if row is not None and row[0] is None:
            raise ValueError('receipt witness exceeds its byte limit')
        return row


def _validate_witness(raw, fingerprint, record_id, record_sha):
    witness = _decode(raw)
    if (hashlib.sha256(raw).hexdigest() != fingerprint or type(witness) is not dict
            or set(witness) != {'schema_version', 'record_id', 'record_sha256', 'witness_kind',
                'writer_id', 'available_by_ms', 'clock_bound_kind', 'monotonic_ns',
                'sqlite_synchronous', 'journal_mode'}
            or type(witness['schema_version']) is not int or witness['schema_version'] != 1
            or witness['record_id'] != record_id or witness['record_sha256'] != record_sha
            or witness['witness_kind'] not in {'fact_commit_ack', 'recovery_read'}
            or not _identity(witness['writer_id'])
            or type(witness['sqlite_synchronous']) is not int
            or witness['sqlite_synchronous'] not in (2, 3)
            or witness['sqlite_synchronous'] == 3 and witness['journal_mode'] != 'delete'
            or witness['journal_mode'] not in _JOURNAL_MODES):
        raise ValueError('original receipt witness conflicts with its fact')
    upper = witness['available_by_ms']
    monotonic = witness['monotonic_ns']
    if ((upper is None) != (witness['clock_bound_kind'] is None)
            or (monotonic is not None and (type(monotonic) is not int or monotonic < 0))
            or (upper is not None and (type(upper) is not int or not 0 < upper < 2**63
                or witness['clock_bound_kind'] != CLOCK_KIND or monotonic is None))):
        raise ValueError('invalid receipt store availability bound')
    return witness


def read_receipt(connection, record_id, *, expected_context, cutoff_ms=None):
    """Read fact and first witness in ONE caller-owned explicit read snapshot.

    This validates bindings and availability, not authenticated account truth
    or trusted code provenance. It cannot enable the replay's global grant.
    """
    if not connection.in_transaction or type(expected_context) is not OperationContext:
        raise ValueError('receipt read requires an explicit snapshot and frozen expected context')
    if connection.execute('PRAGMA read_uncommitted').fetchone()[0] != 0:
        raise ValueError('receipt snapshot cannot read uncommitted facts')
    row = connection.execute(f'''SELECT CASE WHEN length(f.payload)<=? THEN f.payload END,
        f.payload_sha256,CASE WHEN length(w.payload)<=? THEN w.payload END,w.payload_sha256,
        length(f.payload),f.payload_bytes,w.record_id
        FROM main.{_FACTS} f LEFT JOIN main.{_WITNESSES} w USING(record_id) WHERE f.record_id=?''',
        (MAX_FACT_BYTES, MAX_FACT_BYTES, record_id)).fetchone()
    if row is None:
        return None
    if row[0] is None or row[4] != row[5] or (row[6] is not None and row[2] is None):
        raise ValueError('original receipt payload is oversized or inconsistent')
    record = _validate_record(row[0])
    if record['kind'] in {'original_futrend_entry_fetch_receipt_v1', 'original_futrend_entry_admin_receipt_v1', 'native_finance_commit_receipt_v1', 'native_owner_write_receipt_v1',
            'original_cross_basket_receipt_v1', 'original_cross_entry_receipt_v1',
            'original_cross_topup_scope_receipt_v1',
            'original_cross_feature_receipt_v1', 'original_cross_admission_receipt_v1',
            'original_cross_candidate_commit_receipt_v1',
            'original_cross_market_receipt_v1',
            'original_cross_state_receipt_v1', 'original_cross_slot_commit_receipt_v1',
            'original_cross_recovery_claim_receipt_v1',
            'original_futures_entry_admin_receipt_v1',
            'original_futures_public_source_receipt_v1', 'original_futures_market_source_receipt_v1', 'original_futures_public_source_link_receipt_v1',
            'original_futures_feature_receipt_v1', 'original_futures_decision_receipt_v1',
            'original_futures_entry_receipt_v1', 'original_futures_promotion_receipt_v1',
            'original_futures_fragment_cost_receipt_v1', 'original_futures_private_cost_read_receipt_v1', 'original_futures_state_receipt_v1',
            'original_spot_public_producer_receipt_v1', 'original_spot_upstream_receipt_v1',
            'original_spot_feature_receipt_v1', 'original_spot_admission_receipt_v1',
            'original_spot_state_receipt_v1', 'original_spot_acquisition_state_receipt_v1', 'original_spot_entry_fill_receipt_v1',
            'original_spot_entry_promotion_receipt_v1', 'original_spot_cash_read_receipt_v1',
            'original_spot_recovery_read_receipt_v1'}:
        raise ValueError('native finance schema3 requires its generation-bound native reader')
    if (record['kind'] in {'original_private_port_event_v1', 'original_service_port_event_v2',
                           'original_retry_port_event_v1', 'original_fetch_port_event_v1',
                           'original_futrend_monitor_port_event_v1'}
            or record['kind'] in _FUTREND_GRAPH_KINDS):
        raise ValueError('private port observations are not persistence acknowledgements')
    fingerprint = hashlib.sha256(row[0]).hexdigest()
    if fingerprint != row[1] or record['record_id'] != record_id:
        raise ValueError('original receipt facts were changed')
    context = expected_context
    expected = {'operation_id': context.operation_id, 'invocation_id': context.invocation_id,
        'request_sha256': context.request_sha256, 'source_policy_sha256': context.source_policy_sha256,
        'producer_id': context.producer_id, 'generation': context.generation, 'scope': dict(context.scope)}
    if any(canonical(record[key]) != canonical(value) for key, value in expected.items()):
        raise ValueError('original receipt scope or operation mismatch')
    if (context.binding_evidence is not None and (record['schema_version'] != 2
            or canonical(record['binding_evidence']) != context.binding_evidence)):
        raise ValueError('original receipt binding evidence differs from the expected context')
    witness = None if row[2] is None else _validate_witness(row[2], row[3], record_id, fingerprint)
    qualified = (witness is not None and record['original_ack_upper_ms'] is not None
                 and witness['available_by_ms'] is not None and record['scope']['account_scope'] is not None)
    available = max(record['original_ack_upper_ms'], witness['available_by_ms']) if qualified else None
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63):
        raise ValueError('invalid receipt research cutoff')
    return {'record': record, 'witness': witness, 'state': 'PENDING' if witness is None else 'RECORDED',
        'available_by_ms': available, 'timing_and_declared_scope_qualified': qualified,
        'available_at_cutoff': qualified and (cutoff_ms is None or available <= cutoff_ms),
        'original_first_ack_verified': False, 'source_authority_verified': False,
        'account_truth_verified': False, 'promotion_eligible': False}


class ReceiptWriter:
    """One owner thread; bounded queue; explicit drain/close acknowledgement."""
    def __init__(self, queue, connection_factory=None, *, backend=None,
                 clock=runtime_clock_sample, autostart=True, _batch_segments=False):
        if (type(queue) is not ReceiptQueue or not callable(clock)
                or type(autostart) is not bool or type(_batch_segments) is not bool):
            raise ValueError('receipt writer needs the bounded queue and an owned connection factory')
        if (connection_factory is None) == (backend is None):
            raise ValueError('receipt writer needs exactly one owned storage mode')
        if backend is None:
            if not callable(connection_factory):
                raise ValueError('receipt writer connection factory must be callable')
        else:
            # Validate without executing properties or custom attribute getters
            # on the producer thread. Resource acquisition belongs to initialize.
            for name in ('initialize', 'append', 'close'):
                method = inspect.getattr_static(backend, name, None)
                if isinstance(method, (staticmethod, classmethod)):
                    method = method.__func__
                if not callable(method):
                    raise ValueError('receipt backend needs initialize, append and close methods')
        self.queue, self.connection_factory, self.clock = queue, connection_factory, clock
        self.backend = backend
        self._batch_segments = _batch_segments
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._close_condition = threading.Condition(self._lock)
        self._close_requests = 0
        self._start_lock = threading.Lock()
        self._finished = threading.Event()
        self._start_attempted = self._launch_in_progress = self._start_succeeded = False
        self._close_requested = self._ready = False
        self._never_started = True
        self._connection_close_confirmed = False
        self._stored, self._failed = 0, 0
        self._first_failure = None
        self._thread = threading.Thread(target=self._run, name='original-receipt-writer', daemon=True)
        if autostart:
            self.start()

    def _remember_failure(self, error, phase):
        """With the writer lock held, retain only the first failure's class and phase."""
        if self._first_failure is not None:
            return
        failure_class = None
        try:
            name = type.__getattribute__(type(error), '__name__')
            if type(name) is str and 0 < len(name) <= 80 and name.isidentifier():
                failure_class = name
        except BaseException:
            pass  # Diagnostic metadata must not prevent cleanup.
        self._first_failure = (failure_class, phase)

    def start(self):
        """Launch once; explicit ownership before launch is supported by autostart=False."""
        with self._start_lock:
            with self._lock:
                if self._close_requested:
                    return False
                if self._start_attempted:
                    return self._start_succeeded
                self._start_attempted = self._launch_in_progress = True
                # An arbitrary launcher may launch and then raise. Until proven
                # otherwise, ownership must survive every such exception.
                self._never_started = False
            launch = self._thread.start
            try:
                launch()
            except BaseException as error:
                trace = error.__traceback__
                while trace.tb_next is not None:
                    trace = trace.tb_next
                never_started = (
                    type(self._thread) is _THREAD_TYPE
                    and getattr(launch, '__func__', None) is _THREAD_START
                    and trace.tb_frame.f_code is _THREAD_START_CODE
                    and trace.tb_frame.f_locals.get('self') is self._thread
                    and type(error) is RuntimeError
                    and error.args == ('thread.__init__() not called',)
                    and self._thread._ident is None and not self._thread._started.is_set())
                with self._lock:
                    self._never_started = never_started
                    self._failed += 1
                    self._remember_failure(error, 'launch')
                    self._close_requested = True
                self.queue.close()
                self._stop.set()
                if not isinstance(error, Exception):
                    raise
                return False
            else:
                with self._lock:
                    self._start_succeeded = True
                return True
            finally:
                with self._lock:
                    self._launch_in_progress = False

    def started(self, *, deadline_monotonic):
        """Confirm a previous launch without starting or waiting for the store."""
        with receipt_admission_lock(self._lock, deadline_monotonic) as acquired:
            if not acquired:
                raise TimeoutError('original receipt writer start confirmation deadline expired')
            return self._start_succeeded and not self._close_requested

    def _run(self):
        connection = None
        failure_phase = 'initialize'
        try:
            if self.backend is None:
                connection = self.connection_factory()
                store = ReceiptStore(connection, clock=self.clock)
            else:
                store = self.backend
                if store.initialize() is not True:
                    raise ValueError('receipt backend initialization was not confirmed')
            native_module = sys.modules.get('trading.native_finance_receipt_producer')
            native_type = (vars(native_module).get('NativeFinanceReceiptBackend')
                           if type(native_module) is ModuleType else None)
            native_append = None
            if type(store) is native_type:
                from trading.native_training_qualification import _origin
                writer_run, _ = _origin(__name__, 'ReceiptWriter._run')
                if (type(self) is not ReceiptWriter or writer_run.__code__ is not sys._getframe().f_code
                        or writer_run.__globals__ is not globals()):
                    raise ValueError('original native receipt writer caller required')
                native_append, _ = _origin(native_module.__name__, 'NativeFinanceReceiptBackend.append')
            batch_append = None
            if self._batch_segments:
                from core.original_receipt_segments import SegmentedReceiptBackend
                if type(store) is not SegmentedReceiptBackend:
                    raise ValueError('receipt batching requires the original segment backend')
                batch_append = store._try_append_batch
            with self._lock:
                self._ready = True
            failure_phase = 'queue'
            while not self._stop.is_set() or self.queue.health()['queued']:
                try:
                    raw = self.queue.take(timeout=.05)
                except Empty:
                    continue
                failure_phase = 'append'
                try:
                    if native_append is None:
                        following = () if batch_append is None else self.queue._peek(7)
                        confirmed = batch_append((raw, *following)) if following else 0
                        if confirmed:
                            with self._lock:
                                self._stored += confirmed
                            failure_phase = 'queue_done'
                            for expected in following[:confirmed - 1]:
                                taken = self.queue.take(timeout=0.)
                                if taken is not expected:
                                    raise ValueError('receipt queue lost its original single consumer')
                                self.queue.task_done()
                        else:
                            store.append(raw)
                            with self._lock:
                                self._stored += 1
                    else:
                        bound_append = store.append
                        if (getattr(bound_append, '__self__', None) is not store
                                or getattr(bound_append, '__func__', None) is not native_append):
                            raise ValueError('original native receipt append alias changed')
                        # The native append confirms delivery and stored together.
                        # An interruption after confirmation still fails the worker,
                        # but cannot undo the already confirmed count.
                        bound_append(raw, _writer=self)
                except BaseException as error:
                    # Preserve the first append failure before task_done can
                    # itself fail. The outer supervisor still counts once.
                    with self._lock:
                        self._remember_failure(error, failure_phase)
                    raise
                finally:
                    failure_phase = 'queue_done'
                    self.queue.task_done()
                    failure_phase = 'append'
                failure_phase = 'queue'
        except BaseException as error:
            # This supervised capture thread must report every abnormal exit,
            # including interrupts. No exception is intercepted on a bot thread.
            with self._lock:
                self._failed += 1
                self._remember_failure(error, failure_phase)
            self.queue.close()
        finally:
            with self._lock:
                self._ready = False
            close_confirmed = self.backend is None and connection is None
            if self.backend is not None:
                close_confirmed = self._close_backend_resources()
            elif connection is not None:
                try:
                    connection.close()
                    close_confirmed = True
                except BaseException:
                    with self._lock:
                        self._failed += 1
                    self.queue.close()
            with self._lock:
                self._ready = False
                self._connection_close_confirmed = close_confirmed
            self._finished.set()

    def _close_backend_resources(self):
        """Keep the original owner available for explicitly requested retries."""
        while True:
            with self._lock:
                request = self._close_requests
            try:
                if self.backend.close() is True:
                    return True
            except BaseException:
                # Supervisor-only, including abnormal native close exits.
                pass
            with self._lock:
                self._failed += 1
            self.queue.close()
            with self._close_condition:
                # No timed retry/busy loop. One newer request permits at most
                # one further attempt; concurrent requests may coalesce.
                self._close_condition.wait_for(lambda: self._close_requests > request)

    def _worker_alive(self):
        # Thread.is_alive() asserts initialization, including on a proven
        # pre-launch stdlib rejection. No launch authority is inferred here.
        return bool(self._thread._initialized and self._thread.is_alive())

    def _resources_closed(self, alive):
        return (self._close_requested and not self._launch_in_progress and not alive
                and (self._never_started
                     or (self._finished.is_set() and self._connection_close_confirmed)))

    def health(self):
        with self._lock:
            alive = self._worker_alive()
            return {**self.queue.health(), 'stored': self._stored, 'failures': self._failed,
                    'worker_alive': alive, 'ready': self._ready,
                    'start_attempted': self._start_attempted,
                    'first_failure_class': None if self._first_failure is None else self._first_failure[0],
                    'first_failure_phase': None if self._first_failure is None else self._first_failure[1],
                    'resources_closed': self._resources_closed(alive)}

    def shutdown_resources(self, *, timeout=2.0):
        """Confirm resource termination independently of historical capture loss."""
        if (type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 <= timeout <= 60
                or threading.current_thread() is self._thread):
            raise ValueError('invalid receipt writer shutdown timeout or thread')
        with self._lock:
            self._close_requested = True
            launching = self._launch_in_progress
            never_started = self._never_started
            if self.backend is not None:
                self._close_requests += 1
                self._close_condition.notify_all()
        self.queue.close()
        self._stop.set()
        if launching:
            return False
        if not never_started:
            try:
                self._thread.join(timeout=timeout)
            except RuntimeError:
                # An unconfirmed launcher is not a resource-close ACK.
                return False
        return self.health()['resources_closed']

    def close(self, *, timeout=2.0):
        resources_closed = self.shutdown_resources(timeout=timeout)
        health = self.health()
        return resources_closed and not health['failures'] and not health['dropped'] and not health['queued']
