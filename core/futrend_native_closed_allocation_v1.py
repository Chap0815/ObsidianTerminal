"""Claimless native closed allocation storage, separate from Claim admissions.

Schema statements are administrative DATA only. Runtime Source/R1/receipt
producers must independently prove the original worker, anchor and operation.
"""

ADMISSIONS='futrend_native_closed_source_admissions_v1'
RESULTS='futrend_native_closed_allocation_results_v1'
COMPONENTS='futrend_native_closed_allocation_components_v1'
SEALS='futrend_native_closed_allocation_seals_v1'
HEADS='futrend_native_closed_allocation_heads_v1'
MEMBERS='futrend_native_closed_source_members_v1'
RECEIPTS='futrend_native_closed_allocation_read_receipts_v1'
PROGRESS='futrend_native_closed_source_progress_v1'
COMPLETIONS='futrend_native_closed_source_completions_v1'
EPOCHS='futrend_native_closed_allocation_epoch_v1'
TABLES=(ADMISSIONS,RESULTS,COMPONENTS,SEALS,HEADS,MEMBERS,RECEIPTS,PROGRESS,COMPLETIONS,EPOCHS)
_CLOSED_PHASES={}


class _ClosedPhase:
    __slots__=('host','thread','conn','anchor','snapshot','generator','token','plan','source_root',
        'source_plan_sha256','scope_sha256','nodes','admission_id','recollect_required')


def _validate_constants():
    expected=('futrend_native_closed_source_admissions_v1','futrend_native_closed_allocation_results_v1',
        'futrend_native_closed_allocation_components_v1','futrend_native_closed_allocation_seals_v1',
        'futrend_native_closed_allocation_heads_v1','futrend_native_closed_source_members_v1',
        'futrend_native_closed_allocation_read_receipts_v1','futrend_native_closed_source_progress_v1',
        'futrend_native_closed_source_completions_v1','futrend_native_closed_allocation_epoch_v1')
    if (type(TABLES) is not tuple or TABLES!=expected or any(type(name) is not str for name in TABLES)
            or (ADMISSIONS,RESULTS,COMPONENTS,SEALS,HEADS,MEMBERS,RECEIPTS,PROGRESS,COMPLETIONS,EPOCHS)!=expected):
        raise ValueError('actual original closed allocation table identities differ')


def schema_statements_v1():
    """Exact prospective schema25 owner; never call from a runtime reader."""
    _validate_constants()
    statements=[
        '''CREATE TABLE futrend_native_closed_source_admissions_v1 (
            admission_id INTEGER PRIMARY KEY AUTOINCREMENT,
            anchor_id INTEGER NOT NULL REFERENCES futrend_native_terminal_anchors_v1(anchor_id),
            source_operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_summaries_v1(operation_id),
            uid_receipt_id INTEGER NOT NULL REFERENCES futrend_settlement_uid_read_receipts_v2(receipt_id),
            source_plan_sha256 TEXT NOT NULL UNIQUE CHECK(typeof(source_plan_sha256)='text' AND length(source_plan_sha256)=64),
            source_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            operation_subject_sha256 TEXT NOT NULL CHECK(typeof(operation_subject_sha256)='text' AND length(operation_subject_sha256)=64),
            anchor_payload_sha256 TEXT NOT NULL CHECK(typeof(anchor_payload_sha256)='text' AND length(anchor_payload_sha256)=64),
            scope_sha256 TEXT NOT NULL CHECK(typeof(scope_sha256)='text' AND length(scope_sha256)=64),
            entry_id TEXT NOT NULL CHECK(typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 256),
            position_id TEXT NOT NULL CHECK(typeof(position_id)='text' AND length(CAST(position_id AS BLOB)) BETWEEN 1 AND 20),
            native_uid_sha256 TEXT NOT NULL CHECK(typeof(native_uid_sha256)='text' AND length(native_uid_sha256)=64),
            native_count INTEGER NOT NULL CHECK(typeof(native_count)='integer' AND native_count>=0),
            prefix_epoch INTEGER NOT NULL CHECK(typeof(prefix_epoch)='integer' AND prefix_epoch>0),
            schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=0),
            admission_body BLOB NOT NULL CHECK(typeof(admission_body)='blob' AND length(admission_body) BETWEEN 1 AND 32768),
            UNIQUE(anchor_id,source_operation_id,source_plan_sha256),UNIQUE(admission_id,anchor_id))''',
        'CREATE INDEX idx_futrend_native_closed_admissions_anchor_v1 ON futrend_native_closed_source_admissions_v1(anchor_id,admission_id)',
        '''CREATE TRIGGER futrend_native_closed_source_admissions_v1_actual BEFORE INSERT
            ON futrend_native_closed_source_admissions_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_funding_source_operations_v1 o
            JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=o.operation_id
            JOIN futrend_funding_source_native_anchors_v1 n ON n.operation_id=o.operation_id
            JOIN futrend_native_terminal_anchors_v1 a ON a.anchor_id=n.anchor_id
            JOIN futrend_settlement_uid_read_receipts_v2 u ON u.source_operation_id=o.operation_id
            WHERE o.operation_id=NEW.source_operation_id AND o.closed_anchor_id IS NULL
                AND n.anchor_id=NEW.anchor_id AND a.anchor_payload_sha256=NEW.anchor_payload_sha256
                AND n.anchor_payload_sha256=NEW.anchor_payload_sha256 AND o.subject_sha256=NEW.operation_subject_sha256
                AND a.scope_sha256=NEW.scope_sha256 AND o.scope_sha256=NEW.scope_sha256
                AND a.entry_id=NEW.entry_id AND o.entry_id=NEW.entry_id
                AND a.position_id=NEW.position_id AND o.position_id=NEW.position_id
                AND u.receipt_id=NEW.uid_receipt_id AND u.native_uid_sha256=NEW.native_uid_sha256
                AND u.scope_sha256=NEW.scope_sha256 AND s.native_count=NEW.native_count
                AND o.prefix_epoch=NEW.prefix_epoch AND o.schema_cookie=NEW.schema_cookie)
            BEGIN SELECT RAISE(ABORT,'actual immutable closed source/UID/anchor admission required'); END''',
        '''CREATE TABLE futrend_native_closed_allocation_results_v1 (
            result_id INTEGER PRIMARY KEY AUTOINCREMENT,
            admission_id INTEGER NOT NULL,anchor_id INTEGER NOT NULL,
            native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0),
            native_event_id TEXT NOT NULL CHECK(typeof(native_event_id)='text' AND length(CAST(native_event_id AS BLOB)) BETWEEN 1 AND 20),
            head_revision INTEGER NOT NULL CHECK(typeof(head_revision)='integer' AND head_revision>0),
            previous_result_id INTEGER REFERENCES futrend_native_closed_allocation_results_v1(result_id),
            source_input_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            cash_record_id INTEGER NOT NULL REFERENCES futrend_native_settlement_cash_v2(record_id),
            cash_admission_id INTEGER NOT NULL REFERENCES futrend_settlement_wire_admissions_v2(admission_id),
            cash_receipt_id INTEGER NOT NULL REFERENCES futrend_settlement_cash_receipts_v2(receipt_id),
            request_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            request_sha256 TEXT NOT NULL CHECK(typeof(request_sha256)='text' AND length(request_sha256)=64),
            result_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            result_sha256 TEXT NOT NULL CHECK(typeof(result_sha256)='text' AND length(result_sha256)=64),
            semantic_sha256 TEXT NOT NULL CHECK(typeof(semantic_sha256)='text' AND length(semantic_sha256)=64),
            baseline_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            baseline_sha256 TEXT NOT NULL CHECK(typeof(baseline_sha256)='text' AND length(baseline_sha256)=64),
            component_count INTEGER NOT NULL CHECK(typeof(component_count)='integer' AND component_count BETWEEN 2 AND 129),
            resolution_status TEXT NOT NULL CHECK(typeof(resolution_status)='text' AND length(resolution_status) BETWEEN 1 AND 64),
            unresolved_num TEXT NOT NULL,unresolved_den TEXT NOT NULL,
            UNIQUE(admission_id,native_index),UNIQUE(admission_id,native_event_id),
            UNIQUE(result_id,anchor_id,native_event_id,head_revision),
            FOREIGN KEY(admission_id,anchor_id) REFERENCES futrend_native_closed_source_admissions_v1(admission_id,anchor_id))''',
        '''CREATE TRIGGER futrend_native_closed_allocation_results_v1_actual BEFORE INSERT
            ON futrend_native_closed_allocation_results_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_native_closed_source_admissions_v1 a
            JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=a.source_operation_id
            JOIN futrend_prefix_sequence_event_index_v2 i ON i.sequence_root=s.native_root
            JOIN futrend_settlement_wire_admissions_v2 w ON w.source_operation_id=a.source_operation_id
            JOIN futrend_native_settlement_cash_v2 c ON c.record_id=w.cash_record_id
            JOIN futrend_settlement_cash_receipts_v2 r ON r.cash_record_id=c.record_id AND r.admission_id=w.admission_id
            JOIN futrend_native_closed_source_progress_v1 p ON p.admission_id=a.admission_id
            WHERE a.admission_id=NEW.admission_id AND a.anchor_id=NEW.anchor_id AND NEW.native_index<a.native_count
                AND w.native_event_id=NEW.native_event_id AND w.source_input_root=NEW.source_input_root
                AND i.event_id=NEW.native_event_id AND i.ordinal=NEW.native_index AND i.record_root=NEW.source_input_root
                AND w.admission_id=NEW.cash_admission_id AND c.record_id=NEW.cash_record_id
                AND r.receipt_id=NEW.cash_receipt_id AND c.native_account_uid_sha256=a.native_uid_sha256
                AND c.venue='mexc' AND c.position_id=a.position_id AND c.event_id=NEW.native_event_id AND c.economic_owner='native_cash_v2'
                AND p.next_native_index=NEW.native_index)
            BEGIN SELECT RAISE(ABORT,'actual closed source/native cash input and progress required'); END''',
        '''CREATE TRIGGER futrend_native_closed_allocation_results_v1_previous BEFORE INSERT
            ON futrend_native_closed_allocation_results_v1 WHEN
            (NEW.previous_result_id IS NULL AND (NEW.head_revision!=1 OR EXISTS(
                SELECT 1 FROM futrend_native_closed_allocation_heads_v1 h
                WHERE h.anchor_id=NEW.anchor_id AND h.native_event_id=NEW.native_event_id)))
            OR (NEW.previous_result_id IS NOT NULL AND NOT EXISTS(
                SELECT 1 FROM futrend_native_closed_allocation_heads_v1 h
                WHERE h.anchor_id=NEW.anchor_id AND h.native_event_id=NEW.native_event_id
                    AND h.result_id=NEW.previous_result_id AND NEW.head_revision=h.head_revision+1))
            BEGIN SELECT RAISE(ABORT,'actual previous closed R1 head CAS required'); END''',
        '''CREATE TABLE futrend_native_closed_allocation_components_v1 (
            result_id INTEGER NOT NULL REFERENCES futrend_native_closed_allocation_results_v1(result_id),
            ordinal INTEGER NOT NULL CHECK(typeof(ordinal)='integer' AND ordinal BETWEEN 0 AND 128),
            consumer_id TEXT NOT NULL CHECK(typeof(consumer_id)='text' AND length(CAST(consumer_id AS BLOB)) BETWEEN 1 AND 2048),
            consumer_kind TEXT NOT NULL CHECK(consumer_kind IN ('trade','open')),
            exact_cost_num TEXT,exact_cost_den TEXT,
            component_body BLOB NOT NULL CHECK(typeof(component_body)='blob' AND length(component_body) BETWEEN 1 AND 16384),
            CHECK((exact_cost_num IS NULL)=(exact_cost_den IS NULL)),
            PRIMARY KEY(result_id,consumer_id),UNIQUE(result_id,ordinal))''',
        '''CREATE TABLE futrend_native_closed_allocation_seals_v1 (
            result_id INTEGER PRIMARY KEY REFERENCES futrend_native_closed_allocation_results_v1(result_id),
            component_count INTEGER NOT NULL CHECK(typeof(component_count)='integer' AND component_count BETWEEN 2 AND 129),
            component_sha256 TEXT NOT NULL CHECK(typeof(component_sha256)='text' AND length(component_sha256)=64))''',
        '''CREATE TRIGGER futrend_native_closed_allocation_seals_v1_actual BEFORE INSERT
            ON futrend_native_closed_allocation_seals_v1 WHEN NOT EXISTS(
            SELECT 1 FROM futrend_native_closed_allocation_results_v1 r WHERE r.result_id=NEW.result_id
                AND r.component_count=NEW.component_count
                AND NEW.component_count=(SELECT COUNT(*) FROM futrend_native_closed_allocation_components_v1 c WHERE c.result_id=NEW.result_id)
                AND (SELECT MIN(ordinal) FROM futrend_native_closed_allocation_components_v1 c WHERE c.result_id=NEW.result_id)=0
                AND (SELECT MAX(ordinal) FROM futrend_native_closed_allocation_components_v1 c WHERE c.result_id=NEW.result_id)=NEW.component_count-1)
            BEGIN SELECT RAISE(ABORT,'actual complete bounded R1 component seal required'); END''',
        '''CREATE TRIGGER futrend_native_closed_allocation_components_v1_sealed BEFORE INSERT
            ON futrend_native_closed_allocation_components_v1 WHEN EXISTS(
            SELECT 1 FROM futrend_native_closed_allocation_seals_v1 s WHERE s.result_id=NEW.result_id)
            BEGIN SELECT RAISE(ABORT,'sealed closed R1 components cannot grow'); END''',
        '''CREATE TABLE futrend_native_closed_allocation_heads_v1 (
            anchor_id INTEGER NOT NULL,native_event_id TEXT NOT NULL,
            head_revision INTEGER NOT NULL CHECK(typeof(head_revision)='integer' AND head_revision>0),
            result_id INTEGER NOT NULL REFERENCES futrend_native_closed_allocation_seals_v1(result_id),
            PRIMARY KEY(anchor_id,native_event_id),
            FOREIGN KEY(result_id,anchor_id,native_event_id,head_revision)
                REFERENCES futrend_native_closed_allocation_results_v1(result_id,anchor_id,native_event_id,head_revision))''',
        'CREATE UNIQUE INDEX idx_futrend_native_closed_heads_result_v1 ON futrend_native_closed_allocation_heads_v1(result_id)',
        '''CREATE TRIGGER futrend_native_closed_allocation_heads_v1_initial BEFORE INSERT
            ON futrend_native_closed_allocation_heads_v1 WHEN NEW.head_revision!=1 OR EXISTS(
            SELECT 1 FROM futrend_native_closed_allocation_heads_v1 h WHERE h.anchor_id=NEW.anchor_id AND h.native_event_id=NEW.native_event_id)
            BEGIN SELECT RAISE(ABORT,'closed R1 head starts once at one'); END''',
        '''CREATE TRIGGER futrend_native_closed_allocation_heads_v1_monotone BEFORE UPDATE
            ON futrend_native_closed_allocation_heads_v1 WHEN NEW.anchor_id!=OLD.anchor_id
                OR NEW.native_event_id!=OLD.native_event_id OR NEW.head_revision!=OLD.head_revision+1
                OR NOT EXISTS(SELECT 1 FROM futrend_native_closed_allocation_results_v1 r
                    WHERE r.result_id=NEW.result_id AND r.previous_result_id=OLD.result_id)
            BEGIN SELECT RAISE(ABORT,'closed R1 head must CAS its actual predecessor'); END''',
        '''CREATE TRIGGER futrend_native_closed_allocation_heads_v1_no_delete BEFORE DELETE
            ON futrend_native_closed_allocation_heads_v1 BEGIN SELECT RAISE(ABORT,'closed R1 head cannot be removed'); END''',
        '''CREATE TABLE futrend_native_closed_allocation_read_receipts_v1 (
            receipt_id INTEGER PRIMARY KEY AUTOINCREMENT,
            result_id INTEGER NOT NULL REFERENCES futrend_native_closed_allocation_seals_v1(result_id),
            admission_id INTEGER NOT NULL REFERENCES futrend_native_closed_source_admissions_v1(admission_id),
            kind TEXT NOT NULL CHECK(kind='existing_read_ack_v1'),
            available_lower_ms INTEGER NOT NULL CHECK(typeof(available_lower_ms)='integer' AND available_lower_ms>0),
            available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>=available_lower_ms),
            vector_sha256 TEXT NOT NULL CHECK(typeof(vector_sha256)='text' AND length(vector_sha256)=64),
            result_sha256 TEXT NOT NULL CHECK(typeof(result_sha256)='text' AND length(result_sha256)=64),
            result_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            receipt_body BLOB NOT NULL CHECK(typeof(receipt_body)='blob' AND length(receipt_body) BETWEEN 1 AND 4194304),
            receipt_sha256 TEXT NOT NULL CHECK(typeof(receipt_sha256)='text' AND length(receipt_sha256)=64),
            UNIQUE(result_id,kind),UNIQUE(receipt_id,result_id))''',
        '''CREATE TRIGGER futrend_native_closed_allocation_read_receipts_v1_actual BEFORE INSERT
            ON futrend_native_closed_allocation_read_receipts_v1 WHEN NOT EXISTS(
            SELECT 1 FROM futrend_native_closed_allocation_results_v1 r
            JOIN futrend_native_closed_allocation_heads_v1 h ON h.result_id=r.result_id
            WHERE r.result_id=NEW.result_id AND r.admission_id=NEW.admission_id
                AND r.result_sha256=NEW.result_sha256 AND r.result_root=NEW.result_root)
            BEGIN SELECT RAISE(ABORT,'actual committed current closed R1 readback required'); END''',
        '''CREATE TABLE futrend_native_closed_source_members_v1 (
            admission_id INTEGER NOT NULL REFERENCES futrend_native_closed_source_admissions_v1(admission_id),
            native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0),
            native_event_id TEXT NOT NULL CHECK(typeof(native_event_id)='text' AND length(CAST(native_event_id AS BLOB)) BETWEEN 1 AND 20),
            kind TEXT NOT NULL CHECK(kind IN ('native_r1','retained_legacy_reference')),
            source_input_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
            cash_record_id INTEGER NOT NULL REFERENCES futrend_native_settlement_cash_v2(record_id),
            cash_admission_id INTEGER NOT NULL REFERENCES futrend_settlement_wire_admissions_v2(admission_id),
            cash_receipt_id INTEGER NOT NULL REFERENCES futrend_settlement_cash_receipts_v2(receipt_id),
            result_id INTEGER REFERENCES futrend_native_closed_allocation_seals_v1(result_id),
            CHECK((kind='native_r1')=(result_id IS NOT NULL)),
            PRIMARY KEY(admission_id,native_index),UNIQUE(admission_id,native_event_id))''',
        '''CREATE TRIGGER futrend_native_closed_source_members_v1_actual BEFORE INSERT
            ON futrend_native_closed_source_members_v1 WHEN NOT EXISTS(
            SELECT 1 FROM futrend_native_closed_source_admissions_v1 a
            JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=a.source_operation_id
            JOIN futrend_prefix_sequence_event_index_v2 i ON i.sequence_root=s.native_root AND i.event_id=NEW.native_event_id
            JOIN futrend_settlement_wire_admissions_v2 w ON w.source_operation_id=a.source_operation_id AND w.native_event_id=NEW.native_event_id
            JOIN futrend_native_settlement_cash_v2 c ON c.record_id=w.cash_record_id
            JOIN futrend_settlement_cash_receipts_v2 r ON r.admission_id=w.admission_id AND r.cash_record_id=c.record_id
            JOIN futrend_native_closed_source_progress_v1 p ON p.admission_id=a.admission_id
            WHERE a.admission_id=NEW.admission_id AND NEW.native_index=p.next_native_index AND NEW.native_index<a.native_count
                AND i.ordinal=NEW.native_index AND i.record_root=NEW.source_input_root
                AND w.source_input_root=NEW.source_input_root AND w.admission_id=NEW.cash_admission_id
                AND c.record_id=NEW.cash_record_id AND r.receipt_id=NEW.cash_receipt_id
                AND c.native_account_uid_sha256=a.native_uid_sha256 AND c.position_id=a.position_id
                AND c.event_id=NEW.native_event_id AND c.venue='mexc'
                AND ((NEW.kind='retained_legacy_reference' AND c.economic_owner='retained_legacy_reference' AND NEW.result_id IS NULL)
                    OR (NEW.kind='native_r1' AND c.economic_owner='native_cash_v2' AND EXISTS(
                        SELECT 1 FROM futrend_native_closed_allocation_results_v1 v
                        JOIN futrend_native_closed_allocation_heads_v1 h ON h.result_id=v.result_id
                        WHERE v.result_id=NEW.result_id AND v.admission_id=NEW.admission_id
                            AND v.anchor_id=a.anchor_id AND v.native_index=NEW.native_index
                            AND v.native_event_id=NEW.native_event_id AND v.source_input_root=NEW.source_input_root
                            AND v.cash_record_id=NEW.cash_record_id AND v.cash_admission_id=NEW.cash_admission_id
                            AND v.cash_receipt_id=NEW.cash_receipt_id))))
            BEGIN SELECT RAISE(ABORT,'actual sealed native result or explicit retained legacy source member required'); END''',
        '''CREATE TABLE futrend_native_closed_source_progress_v1 (
            admission_id INTEGER PRIMARY KEY REFERENCES futrend_native_closed_source_admissions_v1(admission_id),
            next_native_index INTEGER NOT NULL CHECK(typeof(next_native_index)='integer' AND next_native_index>=0),
            legacy_retained_count INTEGER NOT NULL CHECK(typeof(legacy_retained_count)='integer' AND legacy_retained_count>=0),
            last_member_index INTEGER CHECK(last_member_index IS NULL OR (typeof(last_member_index)='integer' AND last_member_index>=0)),
            last_result_id INTEGER REFERENCES futrend_native_closed_allocation_results_v1(result_id))''',
        '''CREATE TRIGGER futrend_native_closed_source_progress_v1_initial BEFORE INSERT
            ON futrend_native_closed_source_progress_v1 WHEN NEW.next_native_index!=0 OR NEW.last_result_id IS NOT NULL
                OR NEW.last_member_index IS NOT NULL OR NEW.legacy_retained_count!=0
            OR EXISTS(SELECT 1 FROM futrend_native_closed_source_progress_v1 p WHERE p.admission_id=NEW.admission_id)
            BEGIN SELECT RAISE(ABORT,'actual closed source progress starts once at zero'); END''',
        '''CREATE TRIGGER futrend_native_closed_source_progress_v1_monotone BEFORE UPDATE
            ON futrend_native_closed_source_progress_v1 WHEN NEW.admission_id!=OLD.admission_id
                OR NEW.next_native_index!=OLD.next_native_index+1 OR NEW.last_member_index IS NOT OLD.next_native_index OR NOT EXISTS(
                SELECT 1 FROM futrend_native_closed_source_members_v1 m
                WHERE m.admission_id=NEW.admission_id AND m.native_index=OLD.next_native_index
                    AND m.result_id IS NEW.last_result_id
                    AND NEW.legacy_retained_count=OLD.legacy_retained_count+(m.kind='retained_legacy_reference')
                    AND (m.kind='retained_legacy_reference' OR EXISTS(
                        SELECT 1 FROM futrend_native_closed_allocation_results_v1 r
                        JOIN futrend_native_closed_allocation_seals_v1 s ON s.result_id=r.result_id
                        JOIN futrend_native_closed_allocation_heads_v1 h ON h.result_id=r.result_id
                        WHERE r.result_id=m.result_id AND r.admission_id=NEW.admission_id AND r.native_index=m.native_index)))
            BEGIN SELECT RAISE(ABORT,'actual consecutive closed R1 result progress required'); END''',
        '''CREATE TRIGGER futrend_native_closed_source_progress_v1_no_delete BEFORE DELETE
            ON futrend_native_closed_source_progress_v1 BEGIN SELECT RAISE(ABORT,'closed source progress cannot be removed'); END''',
        '''CREATE TABLE futrend_native_closed_source_completions_v1 (
            admission_id INTEGER PRIMARY KEY REFERENCES futrend_native_closed_source_admissions_v1(admission_id),
            native_count INTEGER NOT NULL CHECK(typeof(native_count)='integer' AND native_count>=0),
            legacy_retained_count INTEGER NOT NULL CHECK(typeof(legacy_retained_count)='integer' AND legacy_retained_count>=0),
            last_member_index INTEGER CHECK(last_member_index IS NULL OR (typeof(last_member_index)='integer' AND last_member_index>=0)),
            last_result_id INTEGER REFERENCES futrend_native_closed_allocation_results_v1(result_id))''',
        '''CREATE TRIGGER futrend_native_closed_source_completions_v1_actual BEFORE INSERT
            ON futrend_native_closed_source_completions_v1 WHEN NOT EXISTS(
            SELECT 1 FROM futrend_native_closed_source_admissions_v1 a
            JOIN futrend_native_closed_source_progress_v1 p ON p.admission_id=a.admission_id
            WHERE a.admission_id=NEW.admission_id AND a.native_count=NEW.native_count
                AND p.next_native_index=NEW.native_count AND p.last_result_id IS NEW.last_result_id
                AND p.legacy_retained_count=NEW.legacy_retained_count AND p.last_member_index IS NEW.last_member_index
                AND ((NEW.native_count=0 AND NEW.last_member_index IS NULL) OR NEW.last_member_index=NEW.native_count-1))
            BEGIN SELECT RAISE(ABORT,'actual complete consecutive closed source required'); END''',
        '''CREATE TABLE futrend_native_closed_allocation_epoch_v1 (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0))''',
        'INSERT INTO futrend_native_closed_allocation_epoch_v1(singleton,revision) VALUES(1,1)',
        '''CREATE TRIGGER futrend_native_closed_allocation_epoch_v1_monotone BEFORE UPDATE
            ON futrend_native_closed_allocation_epoch_v1 WHEN NEW.singleton!=OLD.singleton OR NEW.revision!=OLD.revision+1
            BEGIN SELECT RAISE(ABORT,'closed R1 epoch must advance monotonically'); END''',
        '''CREATE TRIGGER futrend_native_closed_allocation_epoch_v1_no_delete BEFORE DELETE
            ON futrend_native_closed_allocation_epoch_v1 BEGIN SELECT RAISE(ABORT,'closed R1 epoch cannot be removed'); END''',
        '''CREATE TRIGGER futrend_native_closed_allocation_epoch_v1_no_replace BEFORE INSERT
            ON futrend_native_closed_allocation_epoch_v1 WHEN EXISTS(SELECT 1 FROM futrend_native_closed_allocation_epoch_v1)
            BEGIN SELECT RAISE(ABORT,'closed R1 epoch replacement prohibited'); END''',
    ]
    primary={ADMISSIONS:('admission_id','source_plan_sha256'),RESULTS:('result_id',),
        COMPONENTS:('result_id','consumer_id'),SEALS:('result_id',),RECEIPTS:('receipt_id',),MEMBERS:('admission_id','native_index'),COMPLETIONS:('admission_id',)}
    for table in (ADMISSIONS,RESULTS,COMPONENTS,SEALS,RECEIPTS,MEMBERS,COMPLETIONS):
        for action in ('UPDATE','DELETE'):
            statements.append('CREATE TRIGGER '+table+'_no_'+action.lower()+' BEFORE '+action+' ON '+table+
                " BEGIN SELECT RAISE(ABORT,'immutable native closed allocation'); END")
        # Explicit bounded unique conflicts: do not rely on implicit REPLACE
        # deletions firing DELETE triggers on another connection configuration.
        if table==ADMISSIONS:keys=(('admission_id',),('source_plan_sha256',))
        elif table==RESULTS:keys=(('result_id',),('admission_id','native_index'),('admission_id','native_event_id'))
        elif table==COMPONENTS:keys=(('result_id','consumer_id'),('result_id','ordinal'))
        elif table==RECEIPTS:keys=(('receipt_id',),('result_id','kind'))
        elif table==MEMBERS:keys=(('admission_id','native_index'),('admission_id','native_event_id'))
        else:keys=(primary[table],)
        conflicts=' OR '.join('EXISTS(SELECT 1 FROM '+table+' p WHERE '+
            ' AND '.join('p.'+column+'=NEW.'+column for column in columns)+')' for columns in keys)
        statements.append('CREATE TRIGGER '+table+'_no_replace BEFORE INSERT ON '+table+' WHEN '+conflicts+
            " BEGIN SELECT RAISE(ABORT,'native closed allocation replacement prohibited'); END")
    for table in (ADMISSIONS,RESULTS,HEADS,RECEIPTS,COMPLETIONS):
        statements.append('CREATE TRIGGER '+table+'_epoch AFTER '+('UPDATE' if table==HEADS else 'INSERT')+' ON '+table+
            ' BEGIN UPDATE '+EPOCHS+' SET revision=revision+1 WHERE singleton=1; END')
    return tuple(statements)


def _schema_inventory_db(conn):
    """Finite owned metadata, with no exceptions for unknown owned triggers."""
    _validate_constants()
    marks=','.join('?' for _ in TABLES)
    rows=conn.execute("SELECT type,name,tbl_name,CASE WHEN sql IS NULL OR length(CAST(sql AS BLOB))<=32768 THEN sql END "
        'FROM main.sqlite_master WHERE tbl_name IN ('+marks+') ORDER BY type,name LIMIT 129',TABLES).fetchmany(129)
    if len(rows)>128:raise ValueError('closed allocation schema object count exceeds bound')
    values=tuple(tuple(row) for row in rows)
    if any(any(type(value) is not str for value in row[:3]) or (row[3] is None and row[0]!='index')
            or row[3] is not None and type(row[3]) is not str for row in values):
        raise ValueError('actual bounded closed allocation schema metadata differs')
    return values


def verify_schema25_db(conn):
    """Verify all original schema25 objects plus exact optional DAY side objects."""
    import sqlite3
    from core import futrend_cash_day_v4 as day_owner
    from trading.native_training_qualification import _origin
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual closed allocation schema snapshot required')
    _validate_constants()
    marker=conn.execute('SELECT version FROM main.schema_versions WHERE version=25 LIMIT 2').fetchall()
    if len(marker)!=1 or tuple(marker[0])!=(25,):raise ValueError('administrative closed allocation schema25 marker required')
    creator,proof=_origin(__name__,'schema_statements_v1')
    inventory,inventory_proof=_origin(__name__,'_schema_inventory_db')
    extension,extension_proof=_origin(day_owner.__name__,'verified_closed_schema25_extensions_db')
    if (creator is not schema_statements_v1 or inventory is not _schema_inventory_db
            or extension is not day_owner.verified_closed_schema25_extensions_db
            or not proof.matches(creator) or not inventory_proof.matches(inventory)
            or not extension_proof.matches(extension)):
        raise ValueError('actual original closed allocation schema owners required')
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    extensions=extension(conn)
    if (type(extensions) is not tuple or len(extensions) not in (0,6)
            or any(type(row) is not tuple or len(row)!=4
                or any(type(value) is not str for value in row)
                or row[0]!='trigger' or row[2] not in (HEADS,RECEIPTS) for row in extensions)
            or extensions and (len({row[1] for row in extensions})!=6
                or any(sum(row[2]==table for row in extensions)!=3 for table in (HEADS,RECEIPTS)))):
        raise ValueError('actual finite closed DAY side-object inventory differs')
    from sqlite_safety import open_sqlite_schema_reference
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        for statement in creator():reference.execute(statement)
        expected=tuple(sorted(inventory(reference)+extensions,key=lambda row:row[:2]))
        if inventory(conn)!=expected:raise ValueError('actual complete closed allocation schema25 differs')
    finally:reference.close()
    names=tuple(row[1].lower() for row in expected)
    tables=tuple(table.lower() for table in TABLES)
    if conn.execute('SELECT 1 FROM temp.sqlite_master WHERE lower(name) IN ('+
            ','.join('?' for _ in names)+") OR (type='trigger' AND lower(tbl_name) IN ("+
            ','.join('?' for _ in tables)+')) LIMIT 1',names+tables).fetchone() is not None:
        raise ValueError('actual closed allocation temporary shadow or trigger differs')
    epoch=conn.execute('SELECT revision FROM main.'+EPOCHS+' WHERE singleton=1').fetchone()
    if epoch is None or type(epoch[0]) is not int or epoch[0]<=0:
        raise ValueError('actual positive closed allocation epoch required')
    if (cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],conn.execute('PRAGMA temp.schema_version').fetchone()[0])
            or not proof.matches(creator) or not inventory_proof.matches(inventory)
            or extension is not day_owner.verified_closed_schema25_extensions_db
            or not extension_proof.matches(extension)):
        raise ValueError('actual closed allocation schema changed during verification')
    return True


def _closed_transaction_db(conn,body,*,write=False):
    """Own one real transaction; preserve the first error and retire failed TXs."""
    import sqlite3
    from core import database as db
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or db.get_connection() is not conn
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1
            or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual idle isolated FK-on closed transaction required')
    try:
        conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
        result=body()
        conn.commit()
        if conn.in_transaction:raise RuntimeError('actual closed transaction commit remains active')
        return result
    except BaseException as error:
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            try:BaseException.add_note(error,'Closed writer rollback: '+type(failure).__name__)
            except BaseException:pass
            try:db._retire_failed_native_publication_connection_db(conn,error)
            except BaseException as retirement:
                try:BaseException.add_note(error,'Closed writer retirement: '+type(retirement).__name__)
                except BaseException:pass
        raise


def _closed_phase_check(phase,host,symbol,expected_anchor):
    import threading
    from types import GeneratorType
    from trading import futrend_cash_allocation_plan_v3 as plans
    from trading.futrend_cash_batch_plan import canonical,digest
    from trading.native_training_qualification import _origin
    generator,proof=_origin('trading.futrend_cash_allocation_plan_v3','closed_source30_request_phase_data')
    frame=phase.generator.gi_frame if type(phase) is _ClosedPhase and type(phase.generator) is GeneratorType else None
    if (type(phase) is not _ClosedPhase or phase.host is not host or phase.thread is not threading.current_thread()
            or _CLOSED_PHASES.get((id(host),expected_anchor['anchor_id'])) is not phase
            or canonical(phase.anchor,32768)!=canonical(expected_anchor,32768) or expected_anchor['symbol']!=symbol
            or generator is not plans.closed_source30_request_phase_data or not proof.matches(generator)
            or frame is None or phase.generator.gi_code is not generator.__code__ or frame.f_globals is not generator.__globals__
            or frame.f_locals.get('token') is not phase.token or frame.f_locals.get('thread') is not phase.thread
            or frame.f_locals.get('plan') is not phase.plan or digest(phase.plan)!=phase.source_plan_sha256):
        raise ValueError('actual held closed Source30 generator/host/thread/plan required')


def _closed_subject_snapshot_db(conn,phase):
    """Finite original anchor/operation/prefix/cookie CAS, with no DAG decode."""
    from core import futrend_allocation_prefix_epoch_v1 as prefix
    if not conn.in_transaction:raise ValueError('actual closed subject snapshot required')
    h=phase.plan['header'];funding=phase.plan['source_facts']['funding'];binding=h['closed_snapshot_binding']
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    anchor=conn.execute('SELECT anchor_id,scope_sha256,entry_id,position_id,symbol,publication_sha256,anchor_payload_sha256,'
        "CASE WHEN typeof(anchor_body)='blob' AND length(anchor_body)<=32768 THEN anchor_body END "
        'FROM main.futrend_native_terminal_anchors_v1 WHERE anchor_id=?',(phase.anchor['anchor_id'],)).fetchone()
    operation=conn.execute('SELECT o.scope_sha256,o.entry_id,o.position_id,o.subject_sha256,o.closed_anchor_id,'
        'o.prefix_epoch,o.schema_cookie,n.anchor_id,n.anchor_payload_sha256,s.facts_sha256,s.native_count,s.native_root '
        'FROM main.futrend_funding_source_operations_v1 o '
        'JOIN main.futrend_funding_source_summaries_v1 s ON s.operation_id=o.operation_id '
        'JOIN main.futrend_funding_source_native_anchors_v1 n ON n.operation_id=o.operation_id '
        'WHERE o.operation_id=?',(funding['source_operation_id'],)).fetchone()
    epoch=prefix._read_actual_prefix_epoch_db(conn,h['entry_id'],phase.scope_sha256,'mexc',h['position_id'])
    if (anchor is None or operation is None or epoch!=binding['prefix_epoch'] or cookies[0]!=binding['schema_cookie']
            or tuple(operation)!=(phase.scope_sha256,h['entry_id'],h['position_id'],binding['operation_subject_sha256'],None,
                binding['prefix_epoch'],binding['schema_cookie'],phase.anchor['anchor_id'],phase.anchor['anchor_payload_sha256'],
                funding['facts_sha256'],h['payment_count'],funding['native_sequence']['sequence_root'])):
        raise ValueError('actual current closed source subject/epoch changed')
    return tuple(anchor),tuple(operation),epoch,cookies


def _stage_closed_nodes_db(conn,phase,nodes,subject):
    from core import futrend_allocation_dag_sql_v1 as dag
    for page in dag._iter_prepared_replay_sql_pages(nodes):
        def write():
            if _closed_subject_snapshot_db(conn,phase)!=subject:raise ValueError('actual closed node stage subject CAS changed')
            dag._stage_replay_node_page_db(conn,page)
        _closed_transaction_db(conn,write,write=True)


def _retain_closed_read_receipt_db(conn,phase,selected_event,result_id,subject):
    """Witness a real committed current vector, then persist that read interval."""
    import hashlib
    from core import funding_settlement_cash_sql_v2 as money
    from trading.futrend_cash_batch_plan import canonical,digest
    result=selected_event['result'];h=phase.plan['header'];admission_id=phase.admission_id
    expected_components=tuple(canonical(component,16384) for component in result['components'])
    def read():
        if _closed_subject_snapshot_db(conn,phase)!=subject:raise ValueError('actual closed receipt source CAS changed')
        row=conn.execute('SELECT r.admission_id,r.anchor_id,r.native_event_id,r.head_revision,r.request_root,r.request_sha256,'
            'r.result_root,r.result_sha256,r.component_count,s.component_count,s.component_sha256 '
            'FROM main.'+RESULTS+' r JOIN main.'+SEALS+' s ON s.result_id=r.result_id '
            'JOIN main.'+HEADS+' h ON h.result_id=r.result_id WHERE r.result_id=?',(result_id,)).fetchone()
        components=tuple(tuple(row) for row in conn.execute('SELECT ordinal,consumer_id,consumer_kind,exact_cost_num,exact_cost_den,component_body '
            'FROM main.'+COMPONENTS+' WHERE result_id=? ORDER BY ordinal LIMIT 130',(result_id,)))
        existing=conn.execute("SELECT receipt_id FROM main."+RECEIPTS+" WHERE result_id=? AND kind='existing_read_ack_v1'",(result_id,)).fetchone()
        return None if row is None else tuple(row),components,None if existing is None else existing[0]
    before=money._allocation_clock()
    row,components,existing=_closed_transaction_db(conn,read)
    after=money._allocation_clock();money._owner()._clock_pair(before,after)
    if (row is None or row[:3]!=(admission_id,phase.anchor['anchor_id'],selected_event['native']['event_id'])
            or row[4:8]!=(selected_event['request_root'],digest(selected_event['request']),selected_event['result_root'],digest(result))
            or row[8:10]!=(len(expected_components),len(expected_components))
            or row[10]!=digest(result['components']) or len(components)!=len(expected_components)
            or tuple(component[0] for component in components)!=tuple(range(len(expected_components)))
            or tuple(component[5] for component in components)!=expected_components):
        raise ValueError('actual committed closed vector differs from original held R1 result')
    for stored,component in zip(components,result['components']):
        cost=component['exact_cost']
        if stored[1:5]!=(component['consumer_id'],component['kind'],None if cost is None else cost['num'],None if cost is None else cost['den']):
            raise ValueError('actual closed receipt component projection differs')
    if existing is not None:return existing
    vector=dict(result_id=result_id,admission_id=admission_id,anchor_id=phase.anchor['anchor_id'],scope_sha256=digest(h['scope']),
        position_id=h['position_id'],native_event_id=selected_event['native']['event_id'],head_revision=row[3],
        result_sha256=digest(result),result_root=selected_event['result_root'],components=result['components'])
    receipt=dict(schema=1,kind='existing_read_ack_v1',result_id=result_id,admission_id=admission_id,
        vector=vector,clock_before=list(before),clock_after=list(after),available_lower_ms=before[0],available_by_ms=after[1],
        original_commit_ack_verified=False)
    raw=canonical(receipt,4194304);receipt_sha=hashlib.sha256(raw).hexdigest()
    vector_sha=digest(vector);result_sha=digest(result)
    def write():
        if read()!=(row,components,None):raise ValueError('actual committed closed vector changed before read receipt')
        return conn.execute('INSERT INTO main.'+RECEIPTS+'(result_id,admission_id,kind,available_lower_ms,available_by_ms,'
            'vector_sha256,result_sha256,result_root,receipt_body,receipt_sha256) VALUES(?,?,?,?,?,?,?,?,?,?)',
            (result_id,admission_id,'existing_read_ack_v1',before[0],after[1],vector_sha,result_sha,
                selected_event['result_root'],raw,receipt_sha)).lastrowid
    return _closed_transaction_db(conn,write,write=True)


def advance_actual_native_closed_allocation_db(host,symbol,expected_anchor,*,source_packet=None):
    """Advance one real claimless source event through commit, receipt and Apply.

    The original worker is the only entry. A held original Source30 generator
    supplies each R1 result; restart reopens the genuinely admitted source root.
    Neither Claim recreation nor price/trade edits occur in this actor.
    """
    import sys,threading
    from core import database as db,futrend_cash_publication_sql_v1 as publication
    from core import futrend_allocation_dag_sql_v1 as dag,futrend_funding_source_stage_v1 as stage
    from core import futrend_native_closed_baseline_v1 as baseline_owner
    from core import funding_settlement_cash_sql_v2 as money
    from core import futrend_allocation_native_batches_v2 as native
    from trading import futrend_cash_allocation_plan_v3 as plans
    from trading.futrend_cash_batch_plan import canonical,digest
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.futures_reduce_fill_ledger import runtime_scope as actual_scope
    from trading.native_training_qualification import _origin
    parent,parent_proof=_origin('trading.futrend_native_terminal_late_maintenance','_advance_futrend_native_closed_cash_anchor')
    frame=sys._getframe(1)
    if (frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
            or frame.f_locals.get('host') is not host or frame.f_locals.get('symbol')!=symbol
            or frame.f_locals.get('expected_anchor') is not expected_anchor
            or source_packet is not None and frame.f_locals.get('source_packet') is not source_packet
            or not parent_proof.matches(parent)):
        raise ValueError('actual original closed worker allocation frame required')
    runtime_scope=actual_scope(host);_require_worker_context(host,runtime_scope)
    conn=db.get_connection()
    specs=((__name__,'advance_actual_native_closed_allocation_db'),(__name__,'_closed_transaction_db'),
        (__name__,'_closed_phase_check'),(__name__,'_closed_subject_snapshot_db'),(__name__,'_stage_closed_nodes_db'),
        (__name__,'_retain_closed_read_receipt_db'),(__name__,'prepare_native_closed_result_read_db'),
        (__name__,'verify_schema25_db'),(__name__,'_cache_original_closed_phase'),(__name__,'_close_original_closed_phase'),
        ('core.database','read_futrend_native_closed_cash_source_snapshot_db'),
        ('core.database','_retire_failed_native_publication_connection_db'),('core.database','_close_failed_connection_init'),
        ('core.futrend_cash_publication_sql_v1','verify_schema23'),('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db'),
        ('core.futrend_allocation_dag_sql_v1','_verify_actual_native_schema_db'),
        ('core.futrend_allocation_dag_sql_v1','_iter_prepared_replay_sql_pages'),('core.futrend_allocation_dag_sql_v1','_stage_replay_node_page_db'),
        ('core.futrend_allocation_dag_sql_v1','_read_actual_replay_values_db'),
        ('core.futrend_allocation_prefix_epoch_v1','_read_actual_prefix_epoch_db'),
        ('core.futrend_funding_source_stage_v1','source_snapshot_subject_sha256_data'),
        ('trading.futrend_cash_allocation_plan_v3','closed_source30_request_phase_data'),
        ('trading.futrend_cash_allocation_plan_v3','read_closed_source30_selected_event_data'),
        ('core.futrend_native_closed_baseline_v1','read_actual_native_closed_baseline'),
        ('core.futrend_native_closed_baseline_v1','apply_actual_native_closed_result'))
    owners=tuple((module,name,*_origin(module,name)) for module,name in specs)
    def check_owners():
        _require_worker_context(host,runtime_scope)
        for module,name,function,proof in owners:
            if vars(sys.modules[module]).get(name) is not function or not proof.matches(function):
                raise ValueError('actual closed actor source owner changed')
        if not parent_proof.matches(parent):raise ValueError('actual closed actor parent changed')
    def schema_read():
        publication.verify_schema23(conn);dag._verify_actual_native_schema_db(conn)
        publication._verify_temporary_sql_profile_db(conn);money._check_schema(conn);stage._check_schema(conn)
        verify_schema25_db(conn);baseline_owner.verify_applied_schema_db(conn)
    key=(id(host),expected_anchor['anchor_id']);phase=_CLOSED_PHASES.get(key);primary=None
    try:
        check_owners();_closed_transaction_db(conn,schema_read)
        if phase is not None:
            _closed_phase_check(phase,host,symbol,expected_anchor)
            if phase.conn is not conn:raise ValueError('actual closed phase connection changed; restart required')
            if phase.recollect_required:
                if source_packet is None:
                    return dict(status='closed_source_required',financial_debt=True,admission_id=phase.admission_id)
                _close_original_closed_phase(phase);_CLOSED_PHASES.pop(key,None);phase=None
        if phase is None:
            snapshot=db.read_futrend_native_closed_cash_source_snapshot_db(runtime_scope=runtime_scope,symbol=symbol,
                entry_id=expected_anchor['entry_id'],expected_anchor_sha256=expected_anchor['anchor_payload_sha256'])
            if canonical(snapshot['anchor'],32768)!=canonical(expected_anchor,32768):
                raise ValueError('actual selected closed allocation anchor differs')
            def latest():
                row=conn.execute('SELECT a.admission_id,a.source_root,a.source_plan_sha256,c.admission_id '
                    'FROM main.'+ADMISSIONS+' a LEFT JOIN main.'+COMPLETIONS+' c ON c.admission_id=a.admission_id '
                    'WHERE a.anchor_id=? ORDER BY a.admission_id DESC LIMIT 1',(expected_anchor['anchor_id'],)).fetchone()
                return None if row is None else tuple(row)
            old=_closed_transaction_db(conn,latest)
            if source_packet is None:
                if old is None or old[3] is not None:return dict(status='closed_source_required')
                source_plan=dag._read_actual_replay_values_db(conn,(old[1],))[0]
                if digest(source_plan)!=old[2]:raise ValueError('actual restart closed source root differs')
                source_binding=source_plan['header']['closed_snapshot_binding']
                if (source_binding['snapshot_subject_sha256']!=stage.source_snapshot_subject_sha256_data(snapshot)
                        or source_binding['anchor_id']!=expected_anchor['anchor_id']):
                    return dict(status='closed_source_required')
            else:
                if (type(source_packet) is not dict or source_packet.get('status')!='closed_source_plan_ready'
                        or canonical(source_packet['prepared']['snapshot'],8388608)!=canonical(snapshot,8388608)
                        or digest(source_packet['source_plan'])!=source_packet['source_plan_sha256']):
                    raise ValueError('actual completed original closed source packet differs')
                source_plan=source_packet['source_plan']
            generator=plans.closed_source30_request_phase_data(source_plan,prefix_lookup=dag._ActualPrefixSequenceNodeLookup(conn))
            try:ready=next(generator)
            except BaseException:
                generator.close();raise
            phase=_ClosedPhase();phase.host=host;phase.thread=threading.current_thread();phase.conn=conn
            phase.anchor=expected_anchor;phase.snapshot=snapshot;phase.generator=generator;phase.token=ready['phase_identity']
            phase.plan=generator.gi_frame.f_locals['plan'];phase.source_root=ready['source_root']
            phase.source_plan_sha256=ready['source_plan_sha256'];phase.scope_sha256=digest(runtime_scope)
            phase.nodes=ready['nodes'];phase.admission_id=None;phase.recollect_required=False
            _cache_original_closed_phase(phase)
            _closed_phase_check(phase,host,symbol,expected_anchor)
        h=phase.plan['header'];funding=phase.plan['source_facts']['funding'];binding=h['closed_snapshot_binding']
        if h['scope']!=runtime_scope or phase.scope_sha256!=digest(runtime_scope):
            raise ValueError('actual closed phase runtime account scope changed')
        subject=_closed_transaction_db(conn,lambda:_closed_subject_snapshot_db(conn,phase))
        if phase.admission_id is None:
            _stage_closed_nodes_db(conn,phase,phase.nodes,subject);phase.nodes=None
            def admission_pre():
                if _closed_subject_snapshot_db(conn,phase)!=subject:raise ValueError('actual closed admission subject changed')
                uid=conn.execute('SELECT receipt_id,native_uid_sha256,scope_sha256,credential_scope_sha256 '
                    'FROM main.'+money.UID_RECEIPT+' WHERE source_operation_id=?',(funding['source_operation_id'],)).fetchone()
                previous=conn.execute('SELECT admission_id,source_root,admission_body FROM main.'+ADMISSIONS+
                    ' WHERE source_plan_sha256=?',(phase.source_plan_sha256,)).fetchone()
                return None if uid is None else tuple(uid),None if previous is None else tuple(previous)
            uid,previous=_closed_transaction_db(conn,admission_pre)
            if uid is None or uid[1:]!=(funding['native_account_uid_sha256'],phase.scope_sha256,runtime_scope['account_scope']):
                raise ValueError('actual fully drained source UID read receipt required')
            body=dict(schema=1,kind='actual_closed30_source_admission_v1',anchor_id=expected_anchor['anchor_id'],
                source_operation_id=funding['source_operation_id'],uid_receipt_id=uid[0],source_plan_sha256=phase.source_plan_sha256,
                source_root=phase.source_root,scope_sha256=phase.scope_sha256,entry_id=h['entry_id'],position_id=h['position_id'],
                native_uid_sha256=funding['native_account_uid_sha256'],native_count=h['payment_count'],
                operation_subject_sha256=binding['operation_subject_sha256'],anchor_payload_sha256=expected_anchor['anchor_payload_sha256'],
                prefix_epoch=binding['prefix_epoch'],schema_cookie=binding['schema_cookie'],
                available_lower_ms=h['source_windows']['observation_lower_ms'],available_by_ms=h['source_windows']['observation_upper_ms'])
            body_raw=canonical(body,32768)
            if previous is not None and previous[1:]!=(phase.source_root,body_raw):
                raise ValueError('actual immutable closed admission conflicts')
            columns=('anchor_id','source_operation_id','uid_receipt_id','source_plan_sha256','source_root','operation_subject_sha256',
                'anchor_payload_sha256','scope_sha256','entry_id','position_id','native_uid_sha256','native_count','prefix_epoch','schema_cookie')
            values=tuple(body[name] for name in columns)+(body_raw,)
            def admit():
                if admission_pre()!=(uid,previous):raise ValueError('actual closed admission UID/head CAS changed')
                if previous is not None:return previous[0]
                admission_id=conn.execute('INSERT INTO main.'+ADMISSIONS+'('+','.join(columns)+',admission_body) VALUES('
                    +','.join('?' for _ in values)+')',values).lastrowid
                conn.execute('INSERT INTO main.'+PROGRESS+'(admission_id,next_native_index,legacy_retained_count,last_member_index,last_result_id) '
                    'VALUES(?,0,0,NULL,NULL)',(admission_id,))
                return admission_id
            check_owners();_closed_phase_check(phase,host,symbol,expected_anchor)
            phase.admission_id=_closed_transaction_db(conn,admit,write=True)
        admission_id=phase.admission_id
        def progress_read():
            if _closed_subject_snapshot_db(conn,phase)!=subject:raise ValueError('actual closed progress subject changed')
            row=conn.execute('SELECT next_native_index,legacy_retained_count,last_member_index,last_result_id '
                'FROM main.'+PROGRESS+' WHERE admission_id=?',(admission_id,)).fetchone()
            if row is None:raise ValueError('actual closed admission progress absent')
            return tuple(row)
        progress=_closed_transaction_db(conn,progress_read)
        # First finish a real prior commit interrupted before receipt/Apply.
        # This also covers a process restart at the final native ordinal.
        if progress[3] is not None:
            selected_event=phase.generator.send((phase.token,'derive',progress[2]))
            result_id=progress[3]
            _retain_closed_read_receipt_db(conn,phase,selected_event,result_id,subject)
            current_read=prepare_native_closed_result_read_db(conn,result_id,runtime_scope=runtime_scope)
            if current_read is None:raise ValueError('actual prior committed closed read receipt absent')
            applied=baseline_owner.apply_actual_native_closed_result(host,runtime_scope=runtime_scope,symbol=symbol,entry_id=h['entry_id'],
                expected_anchor_sha256=expected_anchor['anchor_payload_sha256'],result_id=result_id,current_read=current_read)
            if applied is None:
                phase.recollect_required=True
                return dict(status='closed_source_required',financial_debt=True,admission_id=admission_id,result_id=result_id)
            if type(applied) is dict and applied.get('status')=='witness_pending':
                return dict(status='closed_applied_witness_pending',admission_id=admission_id,result_id=result_id)
            if (type(applied) is not dict or applied.get('status')!='applied'
                    or type(applied.get('generation')) is not int or applied['generation']<=0):
                raise ValueError('actual closed Applied outcome differs')
        if progress[0]==h['payment_count']:
            def complete():
                if progress_read()!=progress:raise ValueError('actual closed source completion CAS changed')
                old=conn.execute('SELECT native_count,legacy_retained_count,last_member_index,last_result_id FROM main.'+COMPLETIONS+
                    ' WHERE admission_id=?',(admission_id,)).fetchone()
                expected=(h['payment_count'],progress[1],progress[2],progress[3])
                if old is None:
                    conn.execute('INSERT INTO main.'+COMPLETIONS+'(admission_id,native_count,legacy_retained_count,last_member_index,last_result_id) '
                        'VALUES(?,?,?,?,?)',(admission_id,*expected))
                elif tuple(old)!=expected:raise ValueError('actual closed source completion differs')
            check_owners();_closed_transaction_db(conn,complete,write=True)
            try:phase.generator.send((phase.token,'finish'))
            except StopIteration as stopped:
                if stopped.value!=phase.source_plan_sha256:raise ValueError('actual closed source phase POST differs')
            else:raise ValueError('actual closed source phase did not finish')
            _close_original_closed_phase(phase);_CLOSED_PHASES.pop(key,None)
            return dict(status='closed_source_coverage_complete',admission_id=admission_id,native_count=h['payment_count'],
                legacy_retained_count=progress[1])
        selected_event=phase.generator.send((phase.token,'derive',progress[0]))
        event_id=selected_event['native']['event_id'];result=selected_event['result']
        original_baseline=baseline_owner.read_actual_native_closed_baseline(host,runtime_scope=runtime_scope,symbol=symbol,
            entry_id=h['entry_id'],expected_anchor_sha256=expected_anchor['anchor_payload_sha256'],native_event_id=event_id)
        baseline_writer=__import__('trading.allocation_replay_basis_v1',fromlist=['NodeWriter']).NodeWriter()
        baseline_root=baseline_writer.encode(original_baseline)['ref'];baseline_sha=digest(original_baseline)
        _stage_closed_nodes_db(conn,phase,selected_event['nodes'],subject)
        _stage_closed_nodes_db(conn,phase,baseline_writer.nodes,subject)
        def event_pre():
            if progress_read()!=progress:raise ValueError('actual closed selected source cursor changed')
            head=conn.execute('SELECT head_revision,result_id FROM main.'+HEADS+' WHERE anchor_id=? AND native_event_id=?',
                (expected_anchor['anchor_id'],event_id)).fetchone()
            cash=conn.execute('SELECT c.record_id,w.admission_id,r.receipt_id,c.economic_owner '
                'FROM main.futrend_settlement_wire_admissions_v2 w '
                'JOIN main.futrend_native_settlement_cash_v2 c ON c.record_id=w.cash_record_id '
                'JOIN main.futrend_settlement_cash_receipts_v2 r ON r.admission_id=w.admission_id AND r.cash_record_id=c.record_id '
                'WHERE w.source_operation_id=? AND w.native_event_id=? ORDER BY r.receipt_id LIMIT 3',
                (funding['source_operation_id'],event_id)).fetchmany(3)
            if not cash or len(cash)>2:raise ValueError('actual closed selected cash/read receipt absent or ambiguous')
            # Commit+read receipts may coexist for one immutable economic row.
            if any(tuple(row[:2])!=tuple(cash[0][:2]) or row[3]!=cash[0][3] for row in cash):
                raise ValueError('actual closed selected economic owner conflicts')
            return None if head is None else tuple(head),tuple(cash[0])
        prior_head,cash=_closed_transaction_db(conn,event_pre)
        legacy=cash[3]=='retained_legacy_reference'
        if legacy!=(selected_event['locked'] is not None) or legacy!=(result is None):
            raise ValueError('actual closed retained/native R1 owner differs')
        components=() if legacy else tuple((i,component['consumer_id'],component['kind'],
            None if component['exact_cost'] is None else component['exact_cost']['num'],
            None if component['exact_cost'] is None else component['exact_cost']['den'],canonical(component,16384))
            for i,component in enumerate(result['components']))
        if not legacy and not 2<=len(components)<=129:raise ValueError('actual complete closed R1 vector required')
        revision=1 if prior_head is None else prior_head[0]+1
        result_columns=('admission_id','anchor_id','native_index','native_event_id','head_revision','previous_result_id','source_input_root',
            'cash_record_id','cash_admission_id','cash_receipt_id','request_root','request_sha256','result_root','result_sha256',
            'semantic_sha256','baseline_root','baseline_sha256','component_count','resolution_status','unresolved_num','unresolved_den')
        result_values=None if legacy else (admission_id,expected_anchor['anchor_id'],progress[0],event_id,revision,
            None if prior_head is None else prior_head[1],selected_event['source_input_root'],*cash[:3],selected_event['request_root'],
            digest(selected_event['request']),selected_event['result_root'],digest(result),digest(plans.allocation_resolution_semantics(result)),
            baseline_root,baseline_sha,len(components),result['status'],result['unresolved']['exact_cost']['num'],result['unresolved']['exact_cost']['den'])
        component_sha=None if legacy else digest(result['components'])
        def write_event():
            if event_pre()!=(prior_head,cash):raise ValueError('actual closed selected Head/cash/progress CAS changed')
            result_id=None
            if not legacy:
                result_id=conn.execute('INSERT INTO main.'+RESULTS+'('+','.join(result_columns)+') VALUES('
                    +','.join('?' for _ in result_values)+')',result_values).lastrowid
                conn.executemany('INSERT INTO main.'+COMPONENTS+'(result_id,ordinal,consumer_id,consumer_kind,exact_cost_num,exact_cost_den,component_body) '
                    'VALUES(?,?,?,?,?,?,?)',((result_id,*component) for component in components))
                conn.execute('INSERT INTO main.'+SEALS+'(result_id,component_count,component_sha256) VALUES(?,?,?)',
                    (result_id,len(components),component_sha))
                if prior_head is None:
                    conn.execute('INSERT INTO main.'+HEADS+'(anchor_id,native_event_id,head_revision,result_id) VALUES(?,?,?,?)',
                        (expected_anchor['anchor_id'],event_id,revision,result_id))
                else:
                    updated=conn.execute('UPDATE main.'+HEADS+' SET head_revision=?,result_id=? WHERE anchor_id=? AND native_event_id=? '
                        'AND head_revision=? AND result_id=?',(revision,result_id,expected_anchor['anchor_id'],event_id,*prior_head)).rowcount
                    if updated!=1:raise ValueError('actual closed previous Head CAS failed')
            conn.execute('INSERT INTO main.'+MEMBERS+'(admission_id,native_index,native_event_id,kind,source_input_root,'
                'cash_record_id,cash_admission_id,cash_receipt_id,result_id) VALUES(?,?,?,?,?,?,?,?,?)',
                (admission_id,progress[0],event_id,'retained_legacy_reference' if legacy else 'native_r1',selected_event['source_input_root'],*cash[:3],result_id))
            updated=conn.execute('UPDATE main.'+PROGRESS+' SET next_native_index=?,legacy_retained_count=?,last_member_index=?,last_result_id=? '
                'WHERE admission_id=? AND next_native_index=?',(progress[0]+1,progress[1]+int(legacy),progress[0],result_id,admission_id,progress[0])).rowcount
            if updated!=1:raise ValueError('actual closed source progress CAS failed')
            return result_id
        check_owners();_closed_phase_check(phase,host,symbol,expected_anchor)
        result_id=_closed_transaction_db(conn,write_event,write=True)
        if result_id is not None:
            _retain_closed_read_receipt_db(conn,phase,selected_event,result_id,subject)
            current_read=prepare_native_closed_result_read_db(conn,result_id,runtime_scope=runtime_scope)
            if current_read is None:raise ValueError('actual newly committed closed read receipt absent')
            applied=baseline_owner.apply_actual_native_closed_result(host,runtime_scope=runtime_scope,symbol=symbol,entry_id=h['entry_id'],
                expected_anchor_sha256=expected_anchor['anchor_payload_sha256'],result_id=result_id,current_read=current_read)
            if applied is None:
                phase.recollect_required=True
                return dict(status='closed_source_required',financial_debt=True,admission_id=admission_id,result_id=result_id)
            if type(applied) is dict and applied.get('status')=='witness_pending':
                return dict(status='closed_applied_witness_pending',admission_id=admission_id,result_id=result_id)
            if (type(applied) is not dict or applied.get('status')!='applied'
                    or type(applied.get('generation')) is not int or applied['generation']<=0):
                raise ValueError('actual closed Applied outcome differs')
        check_owners()
        return dict(status='closed_native_event_advanced',admission_id=admission_id,native_index=progress[0],
            result_id=result_id,retained_legacy=legacy)
    except BaseException as error:
        primary=error
        held=_CLOSED_PHASES.pop(key,None)
        if held is not None:
            try:_close_original_closed_phase(held)
            except BaseException as cleanup:
                try:BaseException.add_note(error,'Closed source phase cleanup: '+type(cleanup).__name__)
                except BaseException:pass
        raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):raise RuntimeError('closed actor cleanup unconfirmed; source POST skipped')
            check_owners()
        except BaseException as cleanup:
            if primary is None:raise
            try:BaseException.add_note(primary,'Closed actor source POST: '+type(cleanup).__name__)
            except BaseException:pass


def prepare_native_closed_result_read_db(conn,result_id,*,runtime_scope):
    """Read the actual current Closed25 head and its existing receipt."""
    from trading.native_training_qualification import _origin
    reader,proof=_origin(__name__,'_prepare_native_closed_result_read_db')
    if reader is not _prepare_native_closed_result_read_db or not proof.matches(reader):
        raise ValueError('actual original closed result reader required')
    return reader(conn,result_id,runtime_scope=runtime_scope,historical_receipt_id=None)


def prepare_historical_native_closed_result_read_db(conn,result_id,*,runtime_scope,receipt_id):
    """Read an immutable, previously receipted result without a current-head grant.

    The caller supplies the receipt PK stored by its genuine Applied predecessor.
    This neither issues a receipt nor promotes an old result to the current head.
    """
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_batch_plan import integer
    integer(receipt_id,1)
    reader,proof=_origin(__name__,'_prepare_native_closed_result_read_db')
    if reader is not _prepare_native_closed_result_read_db or not proof.matches(reader):
        raise ValueError('actual original historical closed result reader required')
    return reader(conn,result_id,runtime_scope=runtime_scope,historical_receipt_id=receipt_id)


def _prepare_native_closed_result_read_db(conn,result_id,*,runtime_scope,historical_receipt_id):
    """Read actual committed Closed25 DATA; missing real read receipt stays None.

    This does not create an ACK, admission, reservation or financial permission.
    Decode/hash runs idle; a fresh complete scalar/body preimage read closes CAS.
    """
    import json,sqlite3,hashlib
    from core import database as db,futrend_native_terminal_v1 as terminal
    from core import futrend_cash_publication_sql_v1 as publication
    from core import futrend_allocation_dag_sql_v1 as dag
    from core import futrend_allocation_sql_v3 as source
    from core import futrend_allocation_native_batches_v2 as native
    from core import funding_settlement_cash_sql_v2 as money
    from core import futrend_funding_source_stage_v1 as stage
    from trading import funding_allocation_v3_r1 as r1
    from trading import futrend_cash_allocation_plan_v3 as plans
    from trading.futrend_cash_batch_plan import canonical,digest,integer
    from trading.funding_allocation_v3_r1 import rational
    from trading.native_training_qualification import _origin
    integer(result_id,1)
    if historical_receipt_id is not None:integer(historical_receipt_id,1)
    if (type(conn) is not sqlite3.Connection or conn.in_transaction or db.get_connection() is not conn
            or type(runtime_scope) is not dict or set(runtime_scope)!={'bot','mode','venue','account_scope'}
            or tuple(runtime_scope[k] for k in ('bot','mode','venue'))!=('FUTREND','LIVE','mexc')):
        raise ValueError('actual idle native closed result connection/scope required')
    scope_sha=digest(runtime_scope)
    specs=((__name__,'_validate_constants'),(__name__,'verify_schema25_db'),('core.futrend_native_terminal_v1','read_actual_native_terminal_anchor_db'),
        ('core.futrend_cash_publication_sql_v1','_read_transaction'),('core.futrend_cash_publication_sql_v1','_cash_receipt_data'),
        ('core.futrend_allocation_native_batches_v2','_validate_original_result_components_data'),
        ('core.futrend_allocation_dag_sql_v1','_read_actual_replay_values_db'),
        ('core.futrend_allocation_sql_v3','_resolution_semantics'),('core.futrend_allocation_sql_v3','_typed_sql_row'),
        ('core.futrend_cash_publication_sql_v1','verify_schema23'),('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db'),
        ('core.futrend_allocation_dag_sql_v1','_verify_actual_native_schema_db'),
        ('core.funding_settlement_cash_sql_v2','_check_schema'),('core.futrend_funding_source_stage_v1','_check_schema'),
        ('trading.funding_allocation_v3_r1','_validate'),('trading.futrend_cash_allocation_plan_v3','_payment_request'),
        ('trading.futrend_cash_allocation_plan_v3','read_closed_source30_selected_event_data'),
        ('core.futrend_cash_publication_sql_v1','_native_source_post_cleanup_clear'),
        ('core.database','_retire_failed_native_publication_connection_db'),('core.database','_close_failed_connection_init'))
    owners=tuple((module,name,*_origin(module,name)) for module,name in specs)
    import sys
    for module,name,fn,proof in owners:
        if vars(sys.modules[module]).get(name) is not fn or not proof.matches(fn):
            raise ValueError('actual closed result read dependency differs')
    columns=('result_id','admission_id','anchor_id','native_index','native_event_id','head_revision','previous_result_id',
        'source_input_root','cash_record_id','cash_admission_id','cash_receipt_id','request_root','request_sha256',
        'result_root','result_sha256','semantic_sha256','baseline_root','baseline_sha256','component_count',
        'resolution_status','unresolved_num','unresolved_den')
    def bounded(connection,table,predicate,args,fields,caps):
        projections=[]
        for field in fields:
            if field in caps:
                projections.append('CASE WHEN length(CAST('+field+' AS BLOB))<='+str(caps[field])+' THEN '+field+' END')
            else:projections.append(field)
        rows=connection.execute('SELECT '+','.join(projections)+' FROM main.'+table+' WHERE '+predicate+' LIMIT 2',args).fetchmany(2)
        if len(rows)!=1:raise ValueError('actual unique closed result dependency missing')
        return tuple(rows[0])
    def read():
        _validate_constants()
        if (conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1
                or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
            raise ValueError('actual isolated FK-on closed result snapshot required')
        publication.verify_schema23(conn);dag._verify_actual_native_schema_db(conn)
        money._check_schema(conn);stage._check_schema(conn)
        publication._verify_temporary_sql_profile_db(conn)
        verify_schema25_db(conn)
        row=bounded(conn,RESULTS,'result_id=?',(result_id,),columns,{k:4096 for k in columns if k.endswith(('sha256','num','den'))})
        r=dict(zip(columns,row))
        a=bounded(conn,ADMISSIONS,'admission_id=?',(r['admission_id'],),
            ('admission_id','anchor_id','source_operation_id','uid_receipt_id','source_plan_sha256','source_root',
             'scope_sha256','entry_id','position_id','native_uid_sha256','native_count','admission_body',
             'operation_subject_sha256','anchor_payload_sha256','prefix_epoch','schema_cookie'),
            {'admission_body':32768,'entry_id':256,'position_id':20})
        if a[1]!=r['anchor_id'] or a[6]!=scope_sha:raise ValueError('actual closed result scope/anchor differs')
        symbol=conn.execute('SELECT symbol FROM main.futrend_native_terminal_anchors_v1 WHERE anchor_id=?',(a[1],)).fetchone()
        if symbol is None:raise ValueError('actual immutable closed result anchor absent')
        anchor=terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,symbol=symbol[0],entry_id=a[7])
        if anchor is None or anchor['anchor_id']!=a[1]:raise ValueError('actual immutable closed result anchor changed')
        head=None if historical_receipt_id is not None else bounded(conn,HEADS,
            'anchor_id=? AND native_event_id=?',(a[1],r['native_event_id']),
            ('anchor_id','native_event_id','head_revision','result_id'),{})
        seal=bounded(conn,SEALS,'result_id=?',(result_id,),('result_id','component_count','component_sha256'),{})
        if ((head is not None and head[2:]!=(r['head_revision'],result_id))
                or seal[1]!=r['component_count']):
            raise ValueError('actual current complete closed result head differs')
        raw_components=conn.execute("SELECT ordinal,consumer_id,consumer_kind,exact_cost_num,exact_cost_den,"
            "CASE WHEN typeof(component_body)='blob' AND length(component_body)<=16384 THEN component_body END "
            'FROM main.'+COMPONENTS+' WHERE result_id=? ORDER BY ordinal LIMIT 130',(result_id,)).fetchmany(130)
        components=tuple(tuple(x) for x in raw_components)
        if len(components)!=r['component_count'] or len(components)>129:raise ValueError('actual complete closed result components missing')
        receipt=conn.execute("SELECT receipt_id,result_id,admission_id,kind,available_lower_ms,available_by_ms,vector_sha256,"
            "result_sha256,result_root,CASE WHEN typeof(receipt_body)='blob' AND length(receipt_body)<=4194304 THEN receipt_body END,receipt_sha256 "
            'FROM main.'+RECEIPTS+' WHERE result_id=? AND kind=\'existing_read_ack_v1\' LIMIT 2',(result_id,)).fetchmany(2)
        if len(receipt)>1:raise ValueError('ambiguous actual closed result read receipt')
        cash=bounded(conn,money.CASH,'record_id=?',(r['cash_record_id'],),
            ('record_id','event_body','event_sha256','economic_time_ms','legacy_event_record_id','economic_owner'),{'event_body':16384})
        wire=bounded(conn,money.ADMISSION,'admission_id=?',(r['cash_admission_id'],),
            ('admission_id','cash_record_id','source_input_root'),{})
        payment=bounded(conn,'futrend_funding_source_payments_v1','operation_id=? AND event_id=?',(a[2],r['native_event_id']),
            ('event_id','record_root'),{})
        cash_receipt=bounded(conn,money.RECEIPT,'receipt_id=?',(r['cash_receipt_id'],),
            ('receipt_id','cash_record_id','admission_id','kind','available_lower_ms','available_by_ms','receipt_body','receipt_sha256'),{'receipt_body':16384})
        uid=bounded(conn,money.UID_RECEIPT,'receipt_id=?',(a[3],),
            ('source_operation_id','uid_record_id','native_uid_sha256','scope_sha256','credential_scope_sha256','kind',
             'available_lower_ms','available_by_ms','receipt_body','receipt_sha256'),{'receipt_body':16384})
        summary=bounded(conn,'futrend_funding_source_summaries_v1','operation_id=?',(a[2],),
            ('facts_sha256','final_uid_id','native_root','native_count'),{})
        member=conn.execute('SELECT ordinal,record_root FROM main.futrend_prefix_sequence_event_index_v2 '
            'WHERE sequence_root=? AND event_id=?',(summary[2],r['native_event_id'])).fetchone()
        source_seal=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 '
            'WHERE sequence_root=?',(summary[2],)).fetchone()
        if (uid[1]!=summary[1] or a[10]!=summary[3] or member is None
                or tuple(member)!=(r['native_index'],r['source_input_root'])
                or source_seal is None or tuple(source_seal)!=(summary[3],)):
            raise ValueError('actual Stage UID/final native sequence ordinal seal differs')
        return row,a,anchor,head,seal,components,None if not receipt else tuple(receipt[0]),cash,wire,payment,cash_receipt,uid,summary,(
            conn.execute('PRAGMA main.schema_version').fetchone()[0],conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    primary=None
    try:
        before=publication._read_transaction(conn,read)
        row,a,anchor,head,seal,components,receipt,cash,wire,payment,cash_receipt,uid,summary,cookies=before
        if receipt is None:
            if historical_receipt_id is not None:
                raise ValueError('actual historical closed read receipt absent')
            return None
        if historical_receipt_id is not None and receipt[0]!=historical_receipt_id:
            raise ValueError('actual Applied predecessor closed receipt differs')
        r=dict(zip(columns,row))
        source_plan=dag._read_actual_replay_values_db(conn,(a[5],))[0]
        h=source_plan['header'];binding=h['closed_snapshot_binding'];funding=source_plan['source_facts']['funding']
        admission_body=json.loads(a[11])
        expected_admission=dict(schema=1,kind='actual_closed30_source_admission_v1',anchor_id=a[1],
            source_operation_id=a[2],uid_receipt_id=a[3],source_plan_sha256=a[4],source_root=a[5],
            scope_sha256=a[6],entry_id=a[7],position_id=a[8],native_uid_sha256=a[9],native_count=a[10],
            operation_subject_sha256=a[12],anchor_payload_sha256=a[13],prefix_epoch=a[14],schema_cookie=a[15],
            available_lower_ms=h['source_windows']['observation_lower_ms'],available_by_ms=h['source_windows']['observation_upper_ms'])
        if (canonical(admission_body,32768)!=a[11] or canonical(admission_body)!=canonical(expected_admission)
                or digest(source_plan)!=a[4] or h['scope']!=runtime_scope or h['entry_id']!=a[7]
                or h['position_id']!=a[8] or h['payment_count']!=a[10]
                or funding['source_operation_id']!=a[2] or funding['native_account_uid_sha256']!=a[9]
                or binding['anchor_id']!=a[1] or binding['anchor_payload_sha256']!=a[13]
                or binding['operation_subject_sha256']!=a[12]
                or binding['prefix_epoch']!=a[14] or binding['schema_cookie']!=a[15]):
            raise ValueError('actual committed Source30 admission body/root/subject differs')
        integer(expected_admission['available_lower_ms'],1);integer(expected_admission['available_by_ms'],1)
        if expected_admission['available_lower_ms']>expected_admission['available_by_ms']:
            raise ValueError('actual Closed30 source observation interval differs')
        selected=plans.read_closed_source30_selected_event_data(source_plan,r['native_index'],
            prefix_lookup=dag._ActualPrefixSequenceNodeLookup(conn))
        request,result,native_payment=dag._read_actual_replay_values_db(conn,(r['request_root'],r['result_root'],r['source_input_root']))
        original_fingerprint=r1._validate(request)[-1]
        if (digest(request)!=r['request_sha256'] or digest(result)!=r['result_sha256']
                or selected['locked'] is not None or canonical(selected['request'])!=canonical(request)
                or canonical(selected['native'])!=canonical(native_payment) or selected['source_input_root']!=r['source_input_root']
                or result.get('input_sha256')!=original_fingerprint
                or result.get('entry_id')!=anchor['entry_id'] or request.get('scope')!=runtime_scope
                or any(request['identity'][key]!=anchor['entry_identity'][key]
                    for key in ('entry_id','position_id','symbol'))
                or request['payment']!=plans._payment_request(anchor['entry_identity'],native_payment,summary[0])
                or digest(source._resolution_semantics(result))!=r['semantic_sha256']
                or result['scope']!=runtime_scope or result['status']!=r['resolution_status']
                or result['unresolved']['exact_cost']!=dict(num=r['unresolved_num'],den=r['unresolved_den'])
                or native_payment['event_id']!=r['native_event_id'] or result['native_cash']['event_id']!=r['native_event_id']):
            raise ValueError('actual original closed request/result/native node differs')
        baseline=dag._read_actual_replay_values_db(conn,(r['baseline_root'],))[0]
        if digest(baseline)!=r['baseline_sha256']:
            raise ValueError('actual persisted closed baseline root/hash differs')
        identity=(a[6],a[8],r['native_event_id'],r['head_revision'])
        vectors=tuple(identity+tuple(component[1:]) for component in components)
        native._validate_original_result_components_data(result,tuple(source._typed_sql_row(x) for x in vectors),
            head=dict(zip(('scope_sha256','position_id','native_event_id','revision'),identity)))
        canonical_components=[json.loads(x[5]) for x in components]
        if digest(canonical_components)!=seal[2]:raise ValueError('actual coupled closed component digest differs')
        cash_body,selected_cash_receipt=publication._cash_receipt_data(dict(cash=cash,admission=wire,payment=payment,receipts=(cash_receipt,)),
            operation=a[2],native_uid=a[9],position_id=a[8],native=native_payment)
        if (rational(result['native_cash']['exact_signed_cost'])!=rational(cash_body['signed_cost_exact'])
                or any(result['native_cash'][key]!=cash_body[key] for key in ('event_id','position_id','symbol','settle_time_ms'))):
            raise ValueError('actual closed original R1 and native cash differ')
        uid_body=json.loads(uid[8]);uid_fields=('source_operation_id','uid_record_id','native_uid_sha256','scope_sha256',
            'credential_scope_sha256','kind','available_lower_ms','available_by_ms')
        if (tuple(uid_body.get(k) for k in uid_fields)!=uid[:8] or uid[0]!=a[2] or uid[2]!=a[9] or uid[3]!=scope_sha
                or uid[4]!=runtime_scope['account_scope'] or uid_body.get('summary_facts_sha256')!=summary[0]
                or uid_body.get('schema')!=2 or uid_body.get('kind')!='existing_read_ack_v2'
                or uid_body.get('original_commit_ack_verified') is not False
                or canonical(uid_body,16384)!=uid[8] or hashlib.sha256(uid[8]).hexdigest()!=uid[9]
                or uid_body['clock_before'][0]!=uid[6] or uid_body['clock_after'][1]!=uid[7]):
            raise ValueError('actual closed UID read receipt differs')
        money._owner()._clock_pair(tuple(uid_body['clock_before']),tuple(uid_body['clock_after']))
        receipt_body=json.loads(receipt[9])
        vector=dict(result_id=result_id,admission_id=a[0],anchor_id=a[1],scope_sha256=scope_sha,
            position_id=a[8],native_event_id=r['native_event_id'],head_revision=r['head_revision'],
            result_sha256=r['result_sha256'],result_root=r['result_root'],components=canonical_components)
        if (type(receipt_body.get('schema')) is not int or receipt_body['schema']!=1
                or receipt[1:4]!=(result_id,a[0],'existing_read_ack_v1') or receipt[6]!=digest(vector)
                or receipt[7:9]!=(r['result_sha256'],r['result_root'])
                or receipt_body.get('vector')!=vector or receipt_body.get('original_commit_ack_verified') is not False
                or tuple(receipt_body.get(k) for k in ('result_id','admission_id','kind','available_lower_ms','available_by_ms'))!=receipt[1:6]
                or canonical(receipt_body,4194304)!=receipt[9] or hashlib.sha256(receipt[9]).hexdigest()!=receipt[10]
                or receipt_body['clock_before'][0]!=receipt[4] or receipt_body['clock_after'][1]!=receipt[5]):
            raise ValueError('actual closed result read receipt/vector differs')
        money._owner()._clock_pair(tuple(receipt_body['clock_before']),tuple(receipt_body['clock_after']))
        if publication._read_transaction(conn,read)!=before:raise ValueError('actual closed result/receipt/anchor changed across idle decode')
        kind=('actual_native_closed_result_read_data_v1' if historical_receipt_id is None
            else 'actual_historical_native_closed_result_read_data_v1')
        return dict(schema=1,kind=kind,anchor=anchor,admission_id=a[0],
            source_operation_id=a[2],result_id=result_id,result_revision=r['head_revision'],result=result,
            result_root=r['result_root'],result_sha256=r['result_sha256'],baseline_root=r['baseline_root'],baseline_sha256=r['baseline_sha256'],
            baseline_data=baseline,
            native_payment=native_payment,uid_receipt_id=a[3],cash_receipt_id=r['cash_receipt_id'],
            allocation_receipt_id=receipt[0],available_by_ms=max(uid[7],selected_cash_receipt[5],receipt[5],
                expected_admission['available_by_ms']))
    except BaseException as error:
        primary=error
        try:
            if getattr(db._conn_local,'conn',None) is conn and conn.in_transaction:
                try:conn.rollback()
                except BaseException as failure:
                    try:BaseException.add_note(error,'Closed result read rollback: '+type(failure).__name__)
                    except BaseException:pass
                    db._retire_failed_native_publication_connection_db(conn,error)
        except BaseException as failure:
            try:BaseException.add_note(error,'Closed result read retirement: '+type(failure).__name__)
            except BaseException:pass
        raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):raise RuntimeError('closed result cleanup unconfirmed; source POST skipped')
            for module,name,fn,proof in owners:
                if vars(sys.modules[module]).get(name) is not fn or not proof.matches(fn):raise ValueError('actual closed result source changed')
        except BaseException as failure:
            if primary is None:raise
            try:BaseException.add_note(primary,'Closed result source POST: '+type(failure).__name__)
            except BaseException:pass


# A bounded cache of resumable DATA, never a limit on historical SQL evidence.
_MAX_HELD_CLOSED_PHASES_PER_HOST=4


def _close_original_closed_phase(phase):
    """Release an actual idle phase, leaving the worker connection and SQL alone."""
    import threading
    from types import GeneratorType
    from trading import futrend_cash_allocation_plan_v3 as plans
    if (type(phase) is not _ClosedPhase or type(phase.generator) is not GeneratorType
            or phase.generator.gi_code is not plans.closed_source30_request_phase_data.__code__
            or phase.generator.gi_running):
        raise ValueError('actual idle original closed phase cleanup required')
    if phase.thread is not threading.current_thread() and phase.thread.is_alive():
        raise ValueError('active foreign worker closed phase cannot be released')
    frame=phase.generator.gi_frame
    if frame is not None and frame.f_globals is not vars(plans):
        raise ValueError('actual original closed phase globals required for cleanup')
    phase.generator.close()
    # Closing the generator releases its real lookup/cache. These fields hold
    # the other large DATA/host/thread/connection references, not SQL ownership.
    for name in _ClosedPhase.__slots__:setattr(phase,name,None)


def _cache_original_closed_phase(phase):
    """Keep at most four idle source phases per host; evicted work resumes in SQL."""
    import threading
    cache=_CLOSED_PHASES
    if (type(cache) is not dict or type(phase) is not _ClosedPhase
            or phase.thread is not threading.current_thread()
            or type(_MAX_HELD_CLOSED_PHASES_PER_HOST) is not int or _MAX_HELD_CLOSED_PHASES_PER_HOST!=4):
        raise ValueError('actual bounded original closed phase cache required')
    key=(id(phase.host),phase.anchor['anchor_id'])
    try:
        if key in cache:raise ValueError('actual closed phase already retained')
        owned=[]
        for oldkey,old in tuple(cache.items()):
            if type(oldkey) is not tuple or len(oldkey)!=2 or type(old) is not _ClosedPhase:
                raise ValueError('actual original closed phase cache entry differs')
            if oldkey[0]==key[0]:
                if old.host is not phase.host:raise ValueError('actual closed cached host identity differs')
                owned.append((oldkey,old))
        while len(owned)>=_MAX_HELD_CLOSED_PHASES_PER_HOST:
            oldkey,old=owned.pop(0)
            _close_original_closed_phase(old)
            if cache.get(oldkey) is not old:raise ValueError('actual closed cache changed during release')
            del cache[oldkey]
        cache[key]=phase
    except BaseException as error:
        if cache.get(key) is not phase:
            try:_close_original_closed_phase(phase)
            except BaseException as cleanup:
                try:BaseException.add_note(error,'New closed phase release: '+type(cleanup).__name__)
                except BaseException:pass
        raise


def discard_actual_native_closed_host_phases(host):
    """Departing-worker cleanup only: no connection close, SQL or account action."""
    cache=_CLOSED_PHASES
    if type(cache) is not dict:raise ValueError('actual original closed phase cache required')
    errors=[]
    for key,phase in tuple(cache.items()):
        if type(key) is not tuple or len(key)!=2 or type(phase) is not _ClosedPhase:
            raise ValueError('actual original closed phase cache entry differs')
        if key[0]!=id(host):continue
        if phase.host is not host:raise ValueError('actual departing closed phase host differs')
        try:
            _close_original_closed_phase(phase)
            if cache.get(key) is not phase:raise ValueError('actual departing closed cache changed')
            del cache[key]
        except BaseException as error:errors.append(error)
    if errors:raise BaseExceptionGroup('Native closed host phase cleanup failed',errors)
