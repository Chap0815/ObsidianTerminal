"""Versioned Source20 native scans/batches; integrity DATA, never authority.

The complete signed native inventory N is distinct from a work batch K<=500.
Old native_index rows retain version 1 and the original 0..499 semantics.
"""
HEAD_TABLES=('futrend_native_payment_inputs_v3','futrend_native_payment_inputs_v4',
    'futrend_native_legacy_suppressions_v3','futrend_native_legacy_suppressions_v4',
    'futrend_allocation_revisions_v3','futrend_allocation_revisions_v4',
    'futrend_allocation_components_v3','futrend_allocation_components_v4',
    'futrend_allocation_v19_backfills_v1','futrend_allocation_v19_input_backfills_v1',
    'futrend_allocation_head_domains_v1')
TABLES=('futrend_allocation_head_epochs_v2','futrend_allocation_native_sequences_v2',
    'futrend_allocation_native_workbatches_v2','futrend_allocation_native_batch_seals_v3',
    'futrend_allocation_native_delta_epochs_v2','futrend_allocation_native_head_comparisons_v2','futrend_allocation_native_head_rebindings_v2','futrend_open_prefix_snapshots_v2','futrend_allocation_original_result_seals_v2','futrend_allocation_native_coverage_seals_v3','futrend_allocation_native_abort_comparisons_v3')
SEQUENCE_COLUMNS=('admission_id','native_sequence_root','native_count','initial_head_epoch','assessment_root','initial_inventory_sha256','coverage_root')
BATCH_COLUMNS=('admission_id','batch_index','scan_from','scan_to','work_count','head_epoch','assessment_root')
SEAL_COLUMNS=('admission_id','batch_index','head_epoch_after','previous_batch_index','scan_from','scan_to',
    'work_count','cumulative_work_count','workitems_sha256','workitems_root')
COVERAGE_COLUMNS=('coverage_root','scope_sha256','position_id','native_sequence_root','native_count',
    'head_epoch','prefix_epoch','schema_cookie','coverage_pages','covered_rows')
HEAD_COVERAGE_KEYS=(('native_event_id',),('native_event_id',),('native_event_id',),('native_event_id',),
    ('native_event_id','revision'),('native_event_id','revision'),
    ('native_event_id','revision','consumer_id'),('native_event_id','revision','consumer_id'),
    ('native_event_id','revision'),('native_event_id',),('native_event_id','head_version','head_revision'))


def _validate_native_batch_constants():
    expected_tables=('futrend_allocation_head_epochs_v2','futrend_allocation_native_sequences_v2',
        'futrend_allocation_native_workbatches_v2','futrend_allocation_native_batch_seals_v3',
        'futrend_allocation_native_delta_epochs_v2','futrend_allocation_native_head_comparisons_v2','futrend_allocation_native_head_rebindings_v2','futrend_open_prefix_snapshots_v2','futrend_allocation_original_result_seals_v2','futrend_allocation_native_coverage_seals_v3','futrend_allocation_native_abort_comparisons_v3')
    expected_heads=('futrend_native_payment_inputs_v3','futrend_native_payment_inputs_v4',
        'futrend_native_legacy_suppressions_v3','futrend_native_legacy_suppressions_v4',
        'futrend_allocation_revisions_v3','futrend_allocation_revisions_v4','futrend_allocation_components_v3','futrend_allocation_components_v4',
        'futrend_allocation_v19_backfills_v1','futrend_allocation_v19_input_backfills_v1','futrend_allocation_head_domains_v1')
    if TABLES!=expected_tables or HEAD_TABLES!=expected_heads or SEQUENCE_COLUMNS!=('admission_id','native_sequence_root','native_count',
            'initial_head_epoch','assessment_root','initial_inventory_sha256','coverage_root') or BATCH_COLUMNS!=('admission_id','batch_index','scan_from',
            'scan_to','work_count','head_epoch','assessment_root') or SEAL_COLUMNS!=('admission_id','batch_index','head_epoch_after',
            'previous_batch_index','scan_from','scan_to','work_count','cumulative_work_count','workitems_sha256','workitems_root') or COVERAGE_COLUMNS!=(
            'coverage_root','scope_sha256','position_id','native_sequence_root','native_count','head_epoch','prefix_epoch',
            'schema_cookie','coverage_pages','covered_rows') or HEAD_COVERAGE_KEYS!=(('native_event_id',),('native_event_id',),
            ('native_event_id',),('native_event_id',),('native_event_id','revision'),('native_event_id','revision'),
            ('native_event_id','revision','consumer_id'),('native_event_id','revision','consumer_id'),
            ('native_event_id','revision'),('native_event_id',),('native_event_id','head_version','head_revision')):
        raise ValueError('actual closed native batch constants differ')


def _create_native_batch_schema_v2(conn):
    _validate_native_batch_constants()
    if not conn.in_transaction:raise ValueError('actual native batch schema transaction required')
    conn.execute("""CREATE TABLE futrend_allocation_head_epochs_v2 (
        scope_sha256 TEXT NOT NULL CHECK(typeof(scope_sha256)='text' AND length(scope_sha256)=64),
        position_id TEXT NOT NULL CHECK(typeof(position_id)='text' AND length(CAST(position_id AS BLOB)) BETWEEN 1 AND 20),
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
        PRIMARY KEY(scope_sha256,position_id))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_head_epoch_initial BEFORE INSERT ON futrend_allocation_head_epochs_v2
        WHEN NEW.revision!=1 OR EXISTS (SELECT 1 FROM futrend_allocation_head_epochs_v2 h
          WHERE h.scope_sha256=NEW.scope_sha256 AND h.position_id=NEW.position_id) BEGIN SELECT RAISE(ABORT,'actual head epoch must start once'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_head_epoch_monotone BEFORE UPDATE ON futrend_allocation_head_epochs_v2
        WHEN NEW.scope_sha256!=OLD.scope_sha256 OR NEW.position_id!=OLD.position_id
          OR typeof(NEW.revision)!='integer' OR NEW.revision!=OLD.revision+1
        BEGIN SELECT RAISE(ABORT,'actual head epoch must advance monotonically'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_head_epoch_no_delete BEFORE DELETE ON futrend_allocation_head_epochs_v2
        BEGIN SELECT RAISE(ABORT,'actual head epoch cannot be deleted'); END""")
    for number,table in enumerate(HEAD_TABLES):
        for operation in ('INSERT','UPDATE','DELETE'):
            aliases=('OLD','NEW') if operation=='UPDATE' else (('NEW',) if operation=='INSERT' else ('OLD',))
            body=''.join('UPDATE futrend_allocation_head_epochs_v2 SET revision=revision+1 WHERE scope_sha256='+
                alias+'.scope_sha256 AND position_id='+alias+'.position_id; ' for alias in aliases)
            conn.execute('CREATE TRIGGER futrend_native_head_epoch_'+str(number)+'_'+operation.lower()+' AFTER '+
                operation+' ON '+table+' BEGIN '+body+'END')
    conn.execute("""CREATE TABLE futrend_allocation_native_sequences_v2 (
        admission_id INTEGER PRIMARY KEY REFERENCES futrend_allocation_admissions_v1(admission_id),
        native_sequence_root TEXT NOT NULL REFERENCES futrend_prefix_sequence_event_index_seals_v2(sequence_root),
        native_count INTEGER NOT NULL CHECK(typeof(native_count)='integer' AND native_count>=0),
        initial_head_epoch INTEGER NOT NULL CHECK(typeof(initial_head_epoch)='integer' AND initial_head_epoch>0),
        assessment_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        initial_inventory_sha256 TEXT NOT NULL CHECK(typeof(initial_inventory_sha256)='text' AND length(initial_inventory_sha256)=64),
        coverage_root TEXT NOT NULL REFERENCES futrend_allocation_native_coverage_seals_v3(coverage_root))""")
    conn.execute("""CREATE TRIGGER futrend_native_sequence_actual_source BEFORE INSERT ON futrend_allocation_native_sequences_v2
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_admissions_v1 a
            JOIN futrend_allocation_plans_v4 p ON p.plan_sha256=a.plan_sha256
            JOIN futrend_prefix_sequence_event_index_seals_v2 s ON s.sequence_root=p.native_index_root
            JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=a.scope_sha256 AND h.position_id=a.position_id
            JOIN futrend_allocation_native_coverage_seals_v3 c ON c.coverage_root=NEW.coverage_root
            WHERE a.admission_id=NEW.admission_id AND p.source_plan_version=20
              AND p.native_index_root=NEW.native_sequence_root AND s.event_count=NEW.native_count
              AND c.scope_sha256=a.scope_sha256 AND c.position_id=a.position_id AND c.native_sequence_root=NEW.native_sequence_root
              AND c.native_count=NEW.native_count AND c.head_epoch=NEW.initial_head_epoch
              AND c.prefix_epoch=a.prefix_epoch AND c.schema_cookie=a.schema_cookie
              AND h.revision=NEW.initial_head_epoch AND EXISTS (SELECT 1 FROM futrend_replay_nodes_v1 n WHERE n.node_sha256=NEW.assessment_root
                AND json_extract(CAST(n.node_body AS TEXT),'$.schema')=2
                AND json_extract(CAST(n.node_body AS TEXT),'$.kind')='actual_prefix_sequence_node_v2'
                AND json_extract(CAST(n.node_body AS TEXT),'$.count')=NEW.native_count))
        BEGIN SELECT RAISE(ABORT,'actual selected native sequence and head epoch required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_native_workbatches_v2 (
        admission_id INTEGER NOT NULL REFERENCES futrend_allocation_native_sequences_v2(admission_id),
        batch_index INTEGER NOT NULL CHECK(typeof(batch_index)='integer' AND batch_index>=0),
        scan_from INTEGER NOT NULL CHECK(typeof(scan_from)='integer' AND scan_from>=0),
        scan_to INTEGER NOT NULL CHECK(typeof(scan_to)='integer' AND scan_to>=scan_from),
        work_count INTEGER NOT NULL CHECK(typeof(work_count)='integer' AND work_count BETWEEN 0 AND 500),
        head_epoch INTEGER NOT NULL CHECK(typeof(head_epoch)='integer' AND head_epoch>0),
        assessment_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        PRIMARY KEY(admission_id,batch_index))""")
    conn.execute("""CREATE TABLE futrend_allocation_native_batch_seals_v3 (
        admission_id INTEGER NOT NULL,batch_index INTEGER NOT NULL,
        head_epoch_after INTEGER NOT NULL CHECK(typeof(head_epoch_after)='integer' AND head_epoch_after>0),
        previous_batch_index INTEGER,
        scan_from INTEGER NOT NULL CHECK(typeof(scan_from)='integer' AND scan_from>=0),
        scan_to INTEGER NOT NULL CHECK(typeof(scan_to)='integer' AND scan_to>=scan_from),
        work_count INTEGER NOT NULL CHECK(typeof(work_count)='integer' AND work_count BETWEEN 0 AND 500),
        cumulative_work_count INTEGER NOT NULL CHECK(typeof(cumulative_work_count)='integer' AND cumulative_work_count>=work_count),
        workitems_sha256 TEXT NOT NULL CHECK(typeof(workitems_sha256)='text' AND length(workitems_sha256)=64),
        workitems_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        CHECK((batch_index=0 AND previous_batch_index IS NULL AND scan_from=0)
            OR (batch_index>0 AND previous_batch_index=batch_index-1)),
        PRIMARY KEY(admission_id,batch_index),
        FOREIGN KEY(admission_id,batch_index) REFERENCES futrend_allocation_native_workbatches_v2(admission_id,batch_index),
        FOREIGN KEY(admission_id,previous_batch_index) REFERENCES futrend_allocation_native_batch_seals_v3(admission_id,batch_index))""")
    conn.execute("""CREATE TRIGGER futrend_native_workbatch_contiguous BEFORE INSERT ON futrend_allocation_native_workbatches_v2
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_native_sequences_v2 s
            JOIN futrend_allocation_admissions_v1 a ON a.admission_id=s.admission_id
            JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=a.scope_sha256 AND h.position_id=a.position_id
            WHERE s.admission_id=NEW.admission_id AND NEW.scan_to<=s.native_count
              AND NEW.head_epoch=h.revision AND NOT EXISTS (
                SELECT 1 FROM futrend_allocation_source_completion_v4 c WHERE c.admission_id=a.admission_id)
              AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_aborts_v1 z WHERE z.admission_id=a.admission_id)
              AND ((NEW.batch_index=0 AND NEW.scan_from=0 AND NEW.head_epoch=s.initial_head_epoch)
                OR (NEW.batch_index>0 AND EXISTS (SELECT 1 FROM futrend_allocation_native_workbatches_v2 p
                    JOIN futrend_allocation_native_batch_seals_v3 c ON c.admission_id=p.admission_id AND c.batch_index=p.batch_index
                    WHERE p.admission_id=NEW.admission_id AND p.batch_index=NEW.batch_index-1
                      AND p.scan_to=NEW.scan_from AND p.scan_to<s.native_count
                      AND (c.head_epoch_after=NEW.head_epoch OR EXISTS (SELECT 1 FROM futrend_allocation_native_head_rebindings_v2 r
                        WHERE r.admission_id=NEW.admission_id AND r.head_epoch=NEW.head_epoch AND r.head_epoch>c.head_epoch_after))))))
        BEGIN SELECT RAISE(ABORT,'actual contiguous complete native scan batches required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_native_delta_epochs_v2 (
        admission_id INTEGER NOT NULL,native_index INTEGER NOT NULL,
        head_epoch_after INTEGER NOT NULL CHECK(typeof(head_epoch_after)='integer' AND head_epoch_after>0),
        event_inventory_sha256 TEXT NOT NULL CHECK(typeof(event_inventory_sha256)='text' AND length(event_inventory_sha256)=64),
        PRIMARY KEY(admission_id,native_index),
        FOREIGN KEY(admission_id,native_index) REFERENCES futrend_allocation_source_delta_v4(admission_id,native_index))""")
    conn.execute('CREATE INDEX futrend_native_workitem_batch_cursor_v3 ON '
        'futrend_allocation_source_workitems_v4(admission_id,native_batch_index,native_index)')
    conn.execute("""CREATE TRIGGER futrend_native_delta_epoch_actual BEFORE INSERT ON futrend_allocation_native_delta_epochs_v2
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_admissions_v1 a
            JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=a.scope_sha256 AND h.position_id=a.position_id
            WHERE a.admission_id=NEW.admission_id AND h.revision=NEW.head_epoch_after)
        BEGIN SELECT RAISE(ABORT,'actual postimage head epoch required'); END""")
    conn.execute("""CREATE TRIGGER futrend_native_batch_complete BEFORE INSERT ON futrend_allocation_native_batch_seals_v3
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_native_workbatches_v2 b
            JOIN futrend_allocation_admissions_v1 a ON a.admission_id=b.admission_id
            JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=a.scope_sha256 AND h.position_id=a.position_id
            WHERE b.admission_id=NEW.admission_id AND b.batch_index=NEW.batch_index
              AND h.revision=NEW.head_epoch_after
              AND NEW.scan_from=b.scan_from AND NEW.scan_to=b.scan_to AND NEW.work_count=b.work_count
              AND ((NEW.batch_index=0 AND NEW.cumulative_work_count=NEW.work_count)
                OR EXISTS (SELECT 1 FROM futrend_allocation_native_batch_seals_v3 p
                    WHERE p.admission_id=NEW.admission_id AND p.batch_index=NEW.previous_batch_index
                      AND p.scan_to=NEW.scan_from AND p.cumulative_work_count+NEW.work_count=NEW.cumulative_work_count
                      AND p.head_epoch_after<=NEW.head_epoch_after))
              AND (NEW.head_epoch_after=COALESCE((SELECT e.head_epoch_after
                FROM futrend_allocation_source_workitems_v4 i INDEXED BY futrend_native_workitem_batch_cursor_v3
                CROSS JOIN futrend_allocation_native_delta_epochs_v2 e
                WHERE i.admission_id=b.admission_id AND i.native_batch_index=b.batch_index
                  AND e.admission_id=i.admission_id AND e.native_index=i.native_index
                ORDER BY i.native_index DESC LIMIT 1),b.head_epoch)
                OR EXISTS (SELECT 1 FROM futrend_allocation_native_head_rebindings_v2 r
                  WHERE r.admission_id=b.admission_id AND r.head_epoch=NEW.head_epoch_after
                    AND r.head_epoch>COALESCE((SELECT e.head_epoch_after
                      FROM futrend_allocation_source_workitems_v4 i INDEXED BY futrend_native_workitem_batch_cursor_v3
                      CROSS JOIN futrend_allocation_native_delta_epochs_v2 e
                      WHERE i.admission_id=b.admission_id AND i.native_batch_index=b.batch_index
                        AND e.admission_id=i.admission_id AND e.native_index=i.native_index
                      ORDER BY i.native_index DESC LIMIT 1),b.head_epoch)))
              AND b.work_count=(SELECT COUNT(*) FROM futrend_allocation_source_workitems_v4 i INDEXED BY futrend_native_workitem_batch_cursor_v3
                WHERE i.admission_id=b.admission_id AND i.native_batch_index=b.batch_index AND i.native_index_version=2)
              AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_workitems_v4 i INDEXED BY futrend_native_workitem_batch_cursor_v3
                WHERE i.admission_id=b.admission_id AND i.native_batch_index=b.batch_index
                  AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_delta_v4 d
                    JOIN futrend_allocation_native_delta_epochs_v2 e ON e.admission_id=d.admission_id AND e.native_index=d.native_index
                    WHERE d.admission_id=i.admission_id AND d.native_index=i.native_index)))
        BEGIN SELECT RAISE(ABORT,'actual complete native workbatch required'); END""")
    conn.execute("""CREATE TRIGGER futrend_native_membership_actual_index BEFORE INSERT ON futrend_allocation_native_memberships_v4
        WHEN NEW.native_index_version=2 AND NOT EXISTS (
            SELECT 1 FROM futrend_allocation_plans_v4 p
            JOIN futrend_prefix_sequence_event_index_seals_v2 s ON s.sequence_root=p.native_index_root
            JOIN futrend_prefix_sequence_event_index_v2 i ON i.sequence_root=s.sequence_root
            WHERE p.plan_sha256=NEW.plan_sha256 AND p.scope_sha256=NEW.scope_sha256
              AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id
              AND i.event_id=NEW.native_event_id AND i.ordinal=NEW.native_index AND i.record_root=NEW.native_root)
        BEGIN SELECT RAISE(ABORT,'actual complete native index membership required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_native_head_comparisons_v2 (
        admission_id INTEGER NOT NULL REFERENCES futrend_allocation_native_sequences_v2(admission_id),
        head_epoch INTEGER NOT NULL CHECK(typeof(head_epoch)='integer' AND head_epoch>0),
        expected_inventory_sha256 TEXT NOT NULL CHECK(length(expected_inventory_sha256)=64),
        actual_inventory_sha256 TEXT NOT NULL CHECK(length(actual_inventory_sha256)=64),
        actual_assessment_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        coverage_root TEXT NOT NULL REFERENCES futrend_allocation_native_coverage_seals_v3(coverage_root),
        PRIMARY KEY(admission_id,head_epoch))""")
    conn.execute("""CREATE TABLE futrend_allocation_native_head_rebindings_v2 (
        admission_id INTEGER NOT NULL,head_epoch INTEGER NOT NULL,
        PRIMARY KEY(admission_id,head_epoch),
        FOREIGN KEY(admission_id,head_epoch) REFERENCES futrend_allocation_native_head_comparisons_v2(admission_id,head_epoch))""")
    conn.execute("""CREATE TRIGGER futrend_native_head_rebind_same_data BEFORE INSERT ON futrend_allocation_native_head_rebindings_v2
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_native_head_comparisons_v2 c
            JOIN futrend_allocation_admissions_v1 a ON a.admission_id=c.admission_id
            JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=a.scope_sha256 AND h.position_id=a.position_id
            WHERE c.admission_id=NEW.admission_id AND c.head_epoch=NEW.head_epoch AND c.head_epoch=h.revision
              AND c.actual_inventory_sha256=c.expected_inventory_sha256)
        BEGIN SELECT RAISE(ABORT,'only genuinely equal native inventory can rebind'); END""")
    conn.execute("""CREATE TABLE futrend_open_prefix_snapshots_v2 (
        scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL,carrier_revision INTEGER NOT NULL,claim_sha256 TEXT NOT NULL,
        prefix_epoch INTEGER NOT NULL,schema_cookie INTEGER NOT NULL,bookings_sha256 TEXT NOT NULL,
        events_root TEXT NOT NULL REFERENCES futrend_prefix_sequence_event_index_seals_v2(sequence_root),
        events_count INTEGER NOT NULL CHECK(typeof(events_count)='integer' AND events_count>=0),
        events_sha256 TEXT NOT NULL,raw_v1_node_sha256 TEXT NOT NULL,
        PRIMARY KEY(scope_sha256,entry_id,position_id,physical_revision,carrier_revision,claim_sha256,prefix_epoch,schema_cookie))""")
    conn.execute("""CREATE TRIGGER futrend_open_prefix_snapshot_actual BEFORE INSERT ON futrend_open_prefix_snapshots_v2
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_prefix_epochs_v1 p
            JOIN futrend_prefix_sequence_event_index_seals_v2 s ON s.sequence_root=NEW.events_root
            WHERE p.entry_id=NEW.entry_id AND p.scope_sha256=NEW.scope_sha256 AND p.position_id=NEW.position_id
                AND p.revision=NEW.prefix_epoch AND s.event_count=NEW.events_count)
        BEGIN SELECT RAISE(ABORT,'actual complete OPEN prefix snapshot required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_original_result_seals_v2 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        head_revision INTEGER NOT NULL CHECK(typeof(head_revision)='integer' AND head_revision>0),
        result_sha256 TEXT NOT NULL CHECK(typeof(result_sha256)='text' AND length(result_sha256)=64),
        request_sha256 TEXT NOT NULL CHECK(typeof(request_sha256)='text' AND length(request_sha256)=64),
        context_sha256 TEXT NOT NULL CHECK(typeof(context_sha256)='text' AND length(context_sha256)=64),
        event_record_sha256 TEXT NOT NULL REFERENCES futrend_replay_events_v1(event_record_sha256),
        result_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        derivation TEXT NOT NULL CHECK(derivation IN ('original_selected_phase','historical_original_replay')),
        sealed_at_unix_ms INTEGER NOT NULL DEFAULT (CAST((julianday('now')-2440587.5)*86400000 AS INTEGER))
            CHECK(typeof(sealed_at_unix_ms)='integer' AND sealed_at_unix_ms>0),
        PRIMARY KEY(scope_sha256,position_id,native_event_id,head_revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,head_revision)
            REFERENCES futrend_allocation_revisions_v4(scope_sha256,position_id,native_event_id,revision))""")
    conn.execute("""CREATE TRIGGER futrend_original_result_seal_actual BEFORE INSERT ON futrend_allocation_original_result_seals_v2
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 h
            JOIN futrend_replay_events_v1 e ON e.event_record_sha256=h.event_record_sha256
            WHERE h.scope_sha256=NEW.scope_sha256 AND h.position_id=NEW.position_id
              AND h.native_event_id=NEW.native_event_id AND h.revision=NEW.head_revision
              AND h.resolution_sha256=NEW.result_sha256 AND h.event_record_sha256=NEW.event_record_sha256
              AND json_extract(CAST(e.event_body AS TEXT),'$.provenance.original_request_sha256')=NEW.request_sha256
              AND json_extract(CAST(e.event_body AS TEXT),'$.provenance.original_context_sha256')=NEW.context_sha256
              AND json_extract(CAST(e.event_body AS TEXT),'$.provenance.original_result_sha256')=NEW.result_sha256)
        BEGIN SELECT RAISE(ABORT,'actual original R1 request context result lineage required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_native_coverage_seals_v3 (
        coverage_root TEXT PRIMARY KEY NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,
        native_sequence_root TEXT NOT NULL REFERENCES futrend_prefix_sequence_event_index_seals_v2(sequence_root),
        native_count INTEGER NOT NULL CHECK(typeof(native_count)='integer' AND native_count>=0),
        head_epoch INTEGER NOT NULL CHECK(typeof(head_epoch)='integer' AND head_epoch>0),
        prefix_epoch INTEGER NOT NULL CHECK(typeof(prefix_epoch)='integer' AND prefix_epoch>0),
        schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=0),
        coverage_pages INTEGER NOT NULL CHECK(typeof(coverage_pages)='integer' AND coverage_pages>=11),
        covered_rows INTEGER NOT NULL CHECK(typeof(covered_rows)='integer' AND covered_rows>=0))""")
    conn.execute("""CREATE TRIGGER futrend_native_coverage_current BEFORE INSERT ON futrend_allocation_native_coverage_seals_v3
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_head_epochs_v2 h
            JOIN futrend_prefix_sequence_event_index_seals_v2 s ON s.sequence_root=NEW.native_sequence_root
            WHERE h.scope_sha256=NEW.scope_sha256 AND h.position_id=NEW.position_id
              AND h.revision=NEW.head_epoch AND s.event_count=NEW.native_count)
        BEGIN SELECT RAISE(ABORT,'actual complete native membership coverage epoch required'); END""")
    conn.execute("""CREATE TRIGGER futrend_native_comparison_current_coverage BEFORE INSERT ON futrend_allocation_native_head_comparisons_v2
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_native_sequences_v2 s
            JOIN futrend_allocation_admissions_v1 a ON a.admission_id=s.admission_id
            JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=a.scope_sha256 AND h.position_id=a.position_id
            JOIN futrend_allocation_native_coverage_seals_v3 c ON c.coverage_root=NEW.coverage_root
            WHERE s.admission_id=NEW.admission_id AND c.scope_sha256=a.scope_sha256 AND c.position_id=a.position_id
              AND c.native_sequence_root=s.native_sequence_root AND c.native_count=s.native_count
              AND c.head_epoch=NEW.head_epoch AND h.revision=NEW.head_epoch)
        BEGIN SELECT RAISE(ABORT,'actual full membership coverage comparison required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_native_abort_comparisons_v3 (
        admission_id INTEGER PRIMARY KEY REFERENCES futrend_allocation_source_aborts_v1(admission_id),
        head_epoch INTEGER NOT NULL CHECK(typeof(head_epoch)='integer' AND head_epoch>0),
        FOREIGN KEY(admission_id,head_epoch) REFERENCES futrend_allocation_native_head_comparisons_v2(admission_id,head_epoch))""")
    conn.execute("""CREATE TRIGGER futrend_native_abort_actual_comparison BEFORE INSERT ON futrend_allocation_native_abort_comparisons_v3
        WHEN NOT EXISTS (SELECT 1 FROM futrend_allocation_source_aborts_v1 z
            JOIN futrend_allocation_admissions_v1 a ON a.admission_id=z.admission_id
            JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=a.scope_sha256 AND h.position_id=a.position_id
            JOIN futrend_allocation_native_head_comparisons_v2 c ON c.admission_id=z.admission_id AND c.head_epoch=NEW.head_epoch
            WHERE z.admission_id=NEW.admission_id AND z.native_index_version=2 AND h.revision=NEW.head_epoch
              AND c.actual_inventory_sha256=z.actual_headset_sha256)
        BEGIN SELECT RAISE(ABORT,'actual native abort current comparison required'); END""")
    keys={TABLES[1]:('admission_id',),TABLES[2]:('admission_id','batch_index'),TABLES[3]:('admission_id','batch_index'),
        TABLES[4]:('admission_id','native_index'),TABLES[5]:('admission_id','head_epoch'),TABLES[6]:('admission_id','head_epoch'),TABLES[7]:('scope_sha256','entry_id','position_id','physical_revision','carrier_revision','claim_sha256','prefix_epoch','schema_cookie')}
    keys[TABLES[8]]=('scope_sha256','position_id','native_event_id','head_revision')
    keys[TABLES[9]]=('coverage_root',)
    keys[TABLES[10]]=('admission_id',)
    for table,columns in keys.items():
        where=' AND '.join('old.'+column+'=NEW.'+column for column in columns)
        conn.execute('CREATE TRIGGER '+table+'_no_replace BEFORE INSERT ON '+table+' WHEN EXISTS (SELECT 1 FROM '+table+
            ' old WHERE '+where+") BEGIN SELECT RAISE(ABORT,'immutable native batch identity'); END")
    for table in TABLES[1:]:
        for operation in ('UPDATE','DELETE'):
            conn.execute('CREATE TRIGGER '+table+'_no_'+operation.lower()+' BEFORE '+operation+' ON '+table+
                " BEGIN SELECT RAISE(ABORT,'immutable native batch data'); END")


ORIGINAL_RESULT_COLUMNS=('scope_sha256','position_id','native_event_id','head_revision','result_sha256',
    'request_sha256','context_sha256','event_record_sha256','result_root','derivation')


def _prepare_original_result_seal_data(result,record,head_revision,*,historical=False):
    """Encode the complete genuine R1 return, never reconstruct it from rows."""
    from trading.allocation_replay_basis_v1 import NodeWriter
    from trading.futrend_cash_batch_plan import digest,hash_text
    if (type(result) is not dict or type(record) is not dict or type(head_revision) is not int or head_revision<=0
            or type(historical) is not bool or record.get('legacy_root') is not None):
        raise ValueError('actual complete original R1 result and event required')
    provenance=record['provenance'];sha=digest(result)
    for key in ('original_request_sha256','original_context_sha256','original_result_sha256'):hash_text(provenance[key])
    if sha!=provenance['original_result_sha256']:raise ValueError('original R1 full result hash differs')
    writer=NodeWriter();root=writer.encode(result)['ref']
    row=(record['scope_sha256'],record['position_id'],record['event_id'],head_revision,sha,
        provenance['original_request_sha256'],provenance['original_context_sha256'],digest(record),root,
        'historical_original_replay' if historical else 'original_selected_phase')
    return dict(row=row,nodes=writer.nodes,result=result)


def _read_original_result_seal_data(conn,head,*,record=None):
    """Return the actual original complete R1 result, or an honest missing seal."""
    from core import database as db
    from trading.allocation_replay_basis_v1 import NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualReplayNodeLookup
    from trading.futrend_cash_batch_plan import digest
    from core.futrend_allocation_sql_v3 import _resolution_semantics
    if conn.in_transaction:raise ValueError('actual original-result read refuses borrowed transaction')
    identity=tuple(head[key] for key in ('scope_sha256','position_id','native_event_id','revision'))
    conn.execute('BEGIN')
    try:
        raw=conn.execute('SELECT '+','.join(ORIGINAL_RESULT_COLUMNS)+',sealed_at_unix_ms '
            'FROM futrend_allocation_original_result_seals_v2 WHERE scope_sha256=? AND position_id=? '
            'AND native_event_id=? AND head_revision=?',identity).fetchone();conn.commit()
    except BaseException as primary:
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as cleanup:
            try:BaseException.add_note(primary,'Original result seal rollback: '+type(cleanup).__name__)
            except BaseException:pass
            try:
                if db._retire_failed_native_publication_connection_db(conn,primary) is not True:
                    raise RuntimeError('original result seal handle close remains unconfirmed')
            except BaseException as failure:
                try:BaseException.add_note(primary,'Original result seal retirement: '+type(failure).__name__)
                except BaseException:pass
        raise
    if raw is None:return None
    row=dict(zip(ORIGINAL_RESULT_COLUMNS+('sealed_at_unix_ms',),raw))
    if (row['result_sha256']!=head['resolution_sha256'] or row['event_record_sha256']!=head['event_record_sha256']
            or type(row['sealed_at_unix_ms']) is not int or row['sealed_at_unix_ms']<=0):
        raise ValueError('actual original-result seal Head lineage differs')
    if record is not None:
        provenance=record['provenance']
        if (digest(record)!=row['event_record_sha256'] or row['request_sha256']!=provenance['original_request_sha256']
                or row['context_sha256']!=provenance['original_context_sha256']
                or row['result_sha256']!=provenance['original_result_sha256']):
            raise ValueError('actual original-result seal request/context lineage differs')
    result=NodeReader(_ActualReplayNodeLookup(conn)).value(dict(ref=row['result_root']))
    if (type(result) is not dict or digest(result)!=row['result_sha256']
            or digest(_resolution_semantics(result))!=head['semantic_sha256']
            or result['status']!=head['resolution_status']
            or result['unresolved']['exact_cost']!=dict(num=head['unresolved_num'],den=head['unresolved_den'])):
        raise ValueError('actual full original R1 result differs from retained Head')
    return dict(row=tuple(raw[:len(ORIGINAL_RESULT_COLUMNS)]),result=result)


def _validate_original_result_components_data(result,components,*,head):
    """Compare every original consumer, including OPEN and its exact payload."""
    from core import database as db
    from trading.futrend_cash_batch_plan import canonical
    columns=('scope_sha256','position_id','native_event_id','revision','consumer_id','consumer_kind',
        'exact_cost_num','exact_cost_den','component_body')
    expected={value['consumer_id']:value for value in result['components']}
    if len(expected)!=len(result['components']) or len(components)!=len(expected):
        raise ValueError('actual original R1 complete consumer vector differs')
    identity=tuple(head[key] for key in ('scope_sha256','position_id','native_event_id','revision'))
    for raw in components:
        row=dict(zip(columns,raw[1::2]));value=expected.pop(row['consumer_id'],None)
        if type(row['component_body']) is not bytes:raise ValueError('actual original R1 component BLOB required')
        body=db._batch_plan_json_db(row['component_body'].decode('utf8'),16384)
        if value is None or canonical(body)!=canonical(value):raise ValueError('actual original R1 consumer body differs')
        cost=value['exact_cost']
        if (tuple(row[key] for key in columns[:4])!=identity or row['consumer_kind']!=value['kind']
                or (row['exact_cost_num'],row['exact_cost_den'])!=(None if cost is None else cost['num'],None if cost is None else cost['den'])):
            raise ValueError('actual original R1 consumer SQL projection differs')
    if expected:raise ValueError('actual original R1 consumer omitted')


def _insert_original_result_seal_db(conn,package):
    if not conn.in_transaction:raise ValueError('actual original-result writer transaction required')
    row=package['row'];identity=row[:4]
    old=conn.execute('SELECT '+','.join(ORIGINAL_RESULT_COLUMNS)+' FROM futrend_allocation_original_result_seals_v2 '
        'WHERE scope_sha256=? AND position_id=? AND native_event_id=? AND head_revision=?',identity).fetchone()
    if old is None:
        conn.execute('INSERT INTO futrend_allocation_original_result_seals_v2 ('+','.join(ORIGINAL_RESULT_COLUMNS)+') '
            'VALUES (?,?,?,?,?,?,?,?,?,?)',row)
    elif tuple(old)!=row:raise ValueError('immutable original R1 result seal differs')


def _read_native_head_epoch_db(conn, scope_sha256, position_id):
    _validate_native_batch_constants()
    if not conn.in_transaction:raise ValueError('actual native epoch transaction required')
    row=conn.execute('SELECT revision FROM futrend_allocation_head_epochs_v2 WHERE scope_sha256=? AND position_id=?',
        (scope_sha256,position_id)).fetchone()
    if row is None:return 0
    if type(row[0]) is not int or row[0]<=0:raise ValueError('actual native head epoch malformed')
    return row[0]


def _read_native_batch_db(conn, admission_id):
    """One actual immutable sequence and latest bounded batch, no history cut."""
    if not conn.in_transaction or type(admission_id) is not int or admission_id<=0:
        raise ValueError('actual native batch transaction and admission required')
    sequence=conn.execute('SELECT '+','.join(SEQUENCE_COLUMNS)+' FROM futrend_allocation_native_sequences_v2 WHERE admission_id=?',
        (admission_id,)).fetchone()
    if sequence is None:return None
    batch=conn.execute('SELECT '+','.join(BATCH_COLUMNS)+' FROM futrend_allocation_native_workbatches_v2 '
        'WHERE admission_id=? ORDER BY batch_index DESC LIMIT 1',(admission_id,)).fetchone()
    seal=None if batch is None else conn.execute('SELECT admission_id,batch_index,head_epoch_after '
        'FROM futrend_allocation_native_batch_seals_v3 WHERE admission_id=? AND batch_index=?',
        (admission_id,batch[1])).fetchone()
    last=conn.execute('SELECT native_index,head_epoch_after FROM futrend_allocation_native_delta_epochs_v2 '
        'WHERE admission_id=? ORDER BY native_index DESC LIMIT 1',(admission_id,)).fetchone()
    rebinding=conn.execute('SELECT head_epoch FROM futrend_allocation_native_head_rebindings_v2 WHERE admission_id=? ORDER BY head_epoch DESC LIMIT 1',(admission_id,)).fetchone()
    first=conn.execute('SELECT work_count FROM futrend_allocation_native_workbatches_v2 WHERE admission_id=? AND batch_index=0',(admission_id,)).fetchone()
    return dict(schema=2,sequence=tuple(sequence),batch=None if batch is None else tuple(batch),rebinding=None if rebinding is None else tuple(rebinding),initial_batch_count=None if first is None else first[0],
        seal=None if seal is None else tuple(seal),last_delta_epoch=None if last is None else tuple(last))

class _ActualSequenceRecordMap:
    """Lazy immutable DATA mapping backed by one actual complete sealed index."""
    def __init__(self,conn,root,count,*,legacy=False):
        from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
        self.conn=conn;self.root=root;self.count=count;self.legacy=legacy
        self.lookup=_ActualPrefixSequenceNodeLookup(conn)
    def __len__(self):return self.count
    def __iter__(self):
        from trading.allocation_replay_basis_v1 import iter_prefix_sequence_handles_data,NodeReader
        for handle in iter_prefix_sequence_handles_data(self.root,self.count,self.lookup):
            record=NodeReader(self.lookup).value(handle)
            yield record['event_id']
    def __getitem__(self,event_id):
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        from trading.allocation_replay_basis_v1 import NodeReader
        handle=read_prefix_sequence_event_handle_db(self.conn,self.root,self.count,event_id)
        if handle is None:raise KeyError(event_id)
        record=NodeReader(self.lookup).value(handle)
        if type(record) is not dict or record.get('event_id')!=event_id:
            raise ValueError('actual indexed native record identity differs')
        if self.legacy:
            from trading.futrend_cash_event_schema import validate_event_record
            validate_event_record(record)
        return record
    def get(self,event_id,default=None):
        try:return self[event_id]
        except KeyError:return default
    def __contains__(self,event_id):
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        return read_prefix_sequence_event_handle_db(self.conn,self.root,self.count,event_id) is not None


def _source_native_record_map(source,conn):
    funding=source['source_facts']['funding']
    if funding.get('schema_version')==3:
        sequence=funding['native_sequence']
        return _ActualSequenceRecordMap(conn,sequence['sequence_root'],sequence['event_count'])
    native=funding['payments'];result={record['event_id']:record for record in native}
    if len(result)!=len(native):raise ValueError('actual native source inventory duplicated')
    return result


def _source_legacy_record_map(source,conn):
    prefix=source['legacy_prefix']
    if prefix.get('schema')==2:
        return _ActualSequenceRecordMap(conn,prefix['events_root'],prefix['events_count'],legacy=True)
    result={record['event_id']:record for record in prefix['events']}
    if len(result)!=len(prefix['events']):raise ValueError('actual legacy source inventory duplicated')
    return result


def _register_native_head_epoch_db(conn,scope_sha256,position_id):
    epoch=_read_native_head_epoch_db(conn,scope_sha256,position_id)
    if not epoch:
        conn.execute('INSERT INTO futrend_allocation_head_epochs_v2(scope_sha256,position_id,revision) VALUES (?,?,1)',
            (scope_sha256,position_id));epoch=1
    return epoch

def _assert_native_scan_fence_db(conn,source,guards,stream,*,head_epoch):
    from core import database as db
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    from core.futrend_allocation_sql_v3 import _typed_sql_row,_same_raw_snapshot
    from trading.futrend_cash_batch_plan import digest
    h=source['header'];scope=digest(h['scope'])
    cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    claims=db._select_futrend_owned_claim_rows_db(conn,symbol=guards['symbol'])
    claim=tuple(_typed_sql_row(tuple(row[key] for key in cols)) for row in claims)
    if (not _same_raw_snapshot(claim,stream['base_raw']['claim'])
            or _read_actual_prefix_epoch_db(conn,h['entry_id'],scope,h['scope']['venue'],h['position_id'])!=stream['epoch']
            or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=stream['schema_cookie']
            or _read_native_head_epoch_db(conn,scope,h['position_id'])!=head_epoch):
        raise ValueError('actual native scan Claim/Prefix/Head/Schema changed; retry')


def _prepare_actual_native_coverage_data(plan,source,guards,source20_owners,stream,head_epoch):
    """Read every actual retained identity through bounded primary-key pages.

    Each membership is a point lookup into the complete sealed source index.
    An actual empty terminal page closes every table; no LIMIT-1 antijoin is
    mistaken for a bound on history work. Reads hold no State/writer lock.
    """
    from core import database as db
    from core.futrend_allocation_sql_v3 import (_stage_actual_source20_prefix_stream_nodes_data,
        _stage_actual_source20_prefix_merkle_sequence_data)
    from trading.allocation_replay_basis_v1 import NodeWriter
    from trading.futrend_cash_batch_plan import digest,hash_text
    _validate_native_batch_constants();conn=db.get_connection();h=source['header'];scope=digest(h['scope'])
    sequence=source['source_facts']['funding']['native_sequence'];root=hash_text(sequence['sequence_root'])
    summaries=[];pages=0;covered=0
    def handles():
        nonlocal pages,covered
        for table,keys in zip(HEAD_TABLES,HEAD_COVERAGE_KEYS):
            cursor=None;table_rows=0;table_pages=0
            while True:
                if conn.in_transaction:raise ValueError('actual native coverage page refuses borrowed transaction')
                predicate='r.scope_sha256=? AND r.position_id=?';params=(root,scope,h['position_id'])
                if cursor is not None:
                    predicate+=' AND ('+','.join('r.'+key for key in keys)+')>('+','.join('?' for key in keys)+')'
                    params+=cursor
                conn.execute('BEGIN')
                try:
                    _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=head_epoch)
                    rows=tuple(tuple(row) for row in conn.execute('SELECT '+','.join('r.'+key for key in keys)+
                        ',(SELECT i.record_root FROM futrend_prefix_sequence_event_index_v2 i '
                        'WHERE i.sequence_root=? AND i.event_id=r.native_event_id) FROM '+table+' r WHERE '+predicate+
                        ' ORDER BY '+','.join('r.'+key for key in keys)+' LIMIT 128',params).fetchall())
                    _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=head_epoch);conn.commit()
                except BaseException:
                    conn.rollback();raise
                prior=cursor
                for row in rows:
                    key=tuple(row[:-1]);member=row[-1]
                    if len(key)!=len(keys) or prior is not None and key<=prior:
                        raise ValueError('actual native coverage primary-key cursor regressed')
                    if type(key[0]) is not str or not 1<=len(key[0].encode('utf8'))<=20:
                        raise ValueError('actual native coverage EventID malformed')
                    hash_text(member)  # A missing actual source member is rejected.
                    prior=key
                page=dict(schema=3,kind='actual_retained_native_membership_page_v3',table=table,
                    key_columns=list(keys),after=None if cursor is None else list(cursor),rows=[list(row) for row in rows],
                    scope_sha256=scope,position_id=h['position_id'],native_sequence_root=root,head_epoch=head_epoch)
                writer=NodeWriter();handle=writer.encode(page)
                _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
                pages+=1;table_pages+=1;covered+=len(rows);table_rows+=len(rows)
                yield handle['ref']
                if not rows:
                    summaries.append(dict(table=table,key_columns=list(keys),rows=table_rows,pages=table_pages,
                        final_after=None if cursor is None else list(cursor)))
                    break
                cursor=prior
    sequence_pages=_stage_actual_source20_prefix_merkle_sequence_data(plan,handles(),guards,source20_owners)
    if len(summaries)!=len(HEAD_TABLES) or sequence_pages['count']!=pages:
        raise ValueError('actual full native coverage terminal pages absent')
    record=dict(schema=3,kind='actual_complete_native_membership_coverage_v3',scope_sha256=scope,
        position_id=h['position_id'],native_sequence_root=root,native_count=sequence['event_count'],
        head_epoch=head_epoch,prefix_epoch=stream['epoch'],schema_cookie=stream['schema_cookie'],
        coverage_pages=pages,covered_rows=covered,pages_root=sequence_pages['root'],tables=summaries)
    writer=NodeWriter();proof_root=writer.encode(record)['ref']
    _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
    return dict(row=(proof_root,scope,h['position_id'],root,sequence['event_count'],head_epoch,
        stream['epoch'],stream['schema_cookie'],pages,covered),record=record)


def _commit_actual_native_coverage_db(plan,source,guards,source20_owners,stream,coverage,head_epoch):
    """Seal only the genuine completed page walk under constant actual fences."""
    import inspect
    from core import database as db
    from core.futrend_allocation_sql_v3 import (_actual_prefix_worker_binding_data,_source20_owners_unchanged,
        _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation)
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    parent,proof=_origin('core.futrend_allocation_native_batches_v2','_prepare_actual_native_scan_data')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or any(frame.f_locals.get(key) is not value for key,value in
                    dict(plan=plan,source=source,guards=guards,source20_owners=source20_owners,stream=stream,coverage=coverage).items())
                or frame.f_locals.get('epoch')!=head_epoch):
            raise ValueError('actual complete native coverage producer required')
    finally:del frame
    _,_,host=_actual_prefix_worker_binding_data(plan,guards,source20_owners);conn=db.get_connection()
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if not flush_proof.matches(flush) or flush(host.state) is not True:raise ValueError('actual native coverage State flush required')
    bindings=_bind_actual_allocation_state_guard();reservation=bindings[2](host.state,guards['symbol'],expected_row=guards['expected_row'])
    primary=None;started=False
    try:
        owner,row,generation=next(reservation);_assert_actual_allocation_reservation(host,guards,bindings,owner,row,generation)
        conn.execute('BEGIN IMMEDIATE');started=True
        _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=head_epoch)
        stored=conn.execute('SELECT '+','.join(COVERAGE_COLUMNS)+' FROM futrend_allocation_native_coverage_seals_v3 '
            'WHERE coverage_root=?',(coverage['row'][0],)).fetchone()
        if stored is None:
            conn.execute('INSERT INTO futrend_allocation_native_coverage_seals_v3 ('+','.join(COVERAGE_COLUMNS)+') '
                'VALUES (?,?,?,?,?,?,?,?,?,?)',coverage['row'])
        elif tuple(stored)!=coverage['row']:raise ValueError('actual native coverage seal differs')
        _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=head_epoch)
        _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
        _assert_actual_allocation_reservation(host,guards,bindings,owner,row,generation)
        conn.commit();started=False
    except BaseException as error:
        primary=error
        if started:db._rollback_transaction_preserving(conn,error,'actual complete native coverage seal')
        raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise


def _prepare_actual_native_scan_data(plan,source,guards,source20_owners,stream):
    """Read/validate every genuine native event under one monotone head fence.

    Complete N is streamed into the existing sealed sequence mechanism. Work
    masks describe required DATA work; historical equals acquire no current
    replay qualification and no financial/ACK authority.
    """
    from hashlib import sha256
    from core import database as db
    from core.futrend_allocation_sql_v3 import (_actual_prefix_worker_binding_data,_source20_owners_unchanged,
        _capture_source20_inventory_raw,_prepare_source20_inventory_data,_source20_actual_inventory_digest,
        _prepare_source20_domain_work_data,_stage_actual_source20_prefix_stream_nodes_data,
        _stage_actual_source20_prefix_merkle_sequence_data)
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from trading.allocation_replay_basis_v1 import iter_native_funding_payments_data,NodeWriter,native_funding_count_data
    from trading.allocation_domain_equivalence_v1 import prepare_current_domain_basis_data,finish_current_domain_basis_data
    from trading.futrend_cash_batch_plan import digest
    _actual_prefix_worker_binding_data(plan,guards,source20_owners);_source20_owners_unchanged(source20_owners)
    conn=db.get_connection();h=source['header'];scope=digest(h['scope']);pid=h['position_id']
    funding=source['source_facts']['funding'];sequence=funding['native_sequence'];root=sequence['sequence_root']
    total=native_funding_count_data(funding);begun=False
    try:
        conn.execute('BEGIN IMMEDIATE');begun=True
        epoch=_register_native_head_epoch_db(conn,scope,pid)
        _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=epoch)
        conn.commit();begun=False
    except BaseException as error:
        if begun:db._rollback_transaction_preserving(conn,error,'actual native scan registration')
        raise
    coverage=_prepare_actual_native_coverage_data(plan,source,guards,source20_owners,stream,epoch)
    lookup=_ActualPrefixSequenceNodeLookup(conn)
    basis=prepare_current_domain_basis_data(source,prefix_lookup=lookup)
    inventory_sha=sha256(b'futrend-source20-actual-inventory-v2\x00')
    inventory_sha.update(bytes.fromhex(scope));inventory_sha.update(len(pid.encode('utf8')).to_bytes(8,'big')+pid.encode('utf8'))
    inventory_sha.update(bytes.fromhex(root));inventory_sha.update(total.to_bytes(8,'big'));observed=0
    def assessment_handles():
        nonlocal observed
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        for native in iter_native_funding_payments_data(funding,lookup):
            begun=False;event=native['event_id']
            try:
                conn.execute('BEGIN');begun=True
                _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=epoch)
                raw=_capture_source20_inventory_raw(conn,scope_sha256=scope,position_id=pid,native_event_id=event)
                conn.commit();begun=False
            except BaseException as error:
                if begun:db._rollback_transaction_preserving(conn,error,'actual native event inventory page')
                raise
            actual=_prepare_source20_inventory_data(source,raw)
            scan=_prepare_source20_domain_work_data(source,actual,conn=conn,native_events=(native,),basis=basis)
            mask=scan['reason_masks'].get(event,0);head=actual['heads'].get(event)
            native_handle=read_prefix_sequence_event_handle_db(conn,root,total,event)
            if native_handle is None:raise ValueError('actual full native index member absent')
            raw_sha=_source20_actual_inventory_digest(raw)
            event_bytes=event.encode('utf8');inventory_sha.update(observed.to_bytes(8,'big'))
            inventory_sha.update(len(event_bytes).to_bytes(8,'big')+event_bytes+bytes.fromhex(raw_sha))
            record=dict(schema=2,kind='actual_native_source_assessment_v2',native_index=observed,event_id=event,
                native_root=native_handle['ref'],inventory_sha256=raw_sha,reason_mask=mask,
                expected_head_version=0 if head is None else head['version'],
                expected_head_revision=None if head is None else head['row']['revision'],
                expected_result_sha256=None if head is None else head['row']['resolution_sha256'])
            writer=NodeWriter();handle=writer.encode(record)
            _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
            observed+=1;yield handle['ref']
    try:
        assessment=_stage_actual_source20_prefix_merkle_sequence_data(plan,assessment_handles(),guards,source20_owners)
        finish_current_domain_basis_data(basis)
        if observed!=total or assessment['count']!=total:raise ValueError('actual complete native scan shortened')
        conn.execute('BEGIN');begun=True
        _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=epoch)
        conn.commit();begun=False
    except BaseException as error:
        if begun:db._rollback_transaction_preserving(conn,error,'actual native scan completion')
        raise
    _source20_owners_unchanged(source20_owners)
    _commit_actual_native_coverage_db(plan,source,guards,source20_owners,stream,coverage,epoch)
    return dict(schema=2,kind='actual_complete_native_assessment_v2',native_sequence_root=root,native_count=total,
        head_epoch=epoch,assessment_root=assessment['root'],initial_inventory_sha256=inventory_sha.hexdigest(),
        coverage_root=coverage['row'][0],
        source_authority=False,financial_authority=False,original_ack=False)


def _prepare_native_workbatch_data(source,scan,*,scan_from,batch_index,lookup):
    """Select at most K=500 genuine changed ordinals from complete sealed N."""
    from trading.allocation_replay_basis_v1 import prefix_sequence_item_handle_data,NodeReader
    from trading.futrend_cash_batch_plan import digest
    h=source['header'];key=digest(source);scope=digest(h['scope']);total=scan['native_count']
    if (type(scan_from) is not int or not 0<=scan_from<=total or type(batch_index) is not int or batch_index<0):
        raise ValueError('actual native workbatch cursor required')
    items=[];members=[];cursor=scan_from
    while cursor<total:
        handle=prefix_sequence_item_handle_data(scan['assessment_root'],total,cursor,lookup)
        record=NodeReader(lookup).value(handle)
        if (record.get('schema')!=2 or record.get('kind')!='actual_native_source_assessment_v2'
                or record.get('native_index')!=cursor or type(record.get('reason_mask')) is not int
                or not 0<=record['reason_mask']<=63):
            raise ValueError('actual ordered native assessment differs')
        mask=record['reason_mask'];event=record['event_id']
        if mask:
            ordinal=len(items);native_root=record['native_root']
            members.append((key,scope,h['entry_id'],h['position_id'],event,cursor,native_root,2))
            items.append((key,scope,h['entry_id'],h['position_id'],event,cursor,native_root,
                record['expected_head_version'],record['expected_head_revision'],record['expected_result_sha256'],
                mask,ordinal,2,batch_index))
        cursor+=1
        if len(items)==500:break
    return dict(schema=2,batch_index=batch_index,scan_from=scan_from,scan_to=cursor,work_count=len(items),
        items=tuple(items),memberships=tuple(members),assessment_root=scan['assessment_root'],
        head_epoch=scan['head_epoch'],native_count=total,native_sequence_root=scan['native_sequence_root'],
        initial_inventory_sha256=scan['initial_inventory_sha256'])

def _read_actual_open_source_snapshot_v2_db(*,host,runtime_scope,symbol,expected_row,expected_claim_extra):
    """Actual OPEN-only pre-plan snapshot, with short State/SQL prefix pages."""
    import inspect
    import sqlite3
    from copy import deepcopy
    from hashlib import sha256
    from core import database as db
    from core.futrend_allocation_sql_v3 import (_bind_actual_source20_owners,_source20_owners_unchanged,
        _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation,_typed_sql_row,_same_raw_snapshot,
        _actual_prefix_v1_node_digest_data)
    from core.futrend_allocation_prefix_epoch_v1 import (_read_actual_prefix_epoch_db,_register_prefix_subject_db,
        _verify_actual_prefix_epoch_schema_db,prepare_actual_prefix_registration_page_db)
    from core.futrend_allocation_dag_sql_v1 import _prepare_replay_node_page,_stage_replay_node_page_db
    from core import futrend_allocation_prefix_epoch_v1 as epoch_owner
    from core import futrend_cash_publication_sql_v1 as publication_owner
    from core.futrend_publication_recovery_seeks_v4 import (EVENT_COLUMNS,require_actual_seek_indexes_db,
        read_actual_seek_page_db,merge_actual_event_seek_pages_data)
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.allocation_domain_equivalence_v1 import _direct_owner_witness
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.futrend_cash_batch_plan import canonical,digest,TRADE_FIELDS,hash_text
    from trading.futrend_cash_event_schema import validate_event_record
    from trading.allocation_replay_basis_v1 import NodeWriter,PrefixSequenceWriter,iter_prefix_sequence_handles_data,NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    wrapper,wrapper_proof=_origin('core.database','read_futrend_cash_source_snapshot_v2_db')
    parent,parent_proof=_origin('trading.futrend_cash_maintenance','_actual_source20_cash_snapshot')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not wrapper.__code__ or frame.f_globals is not wrapper.__globals__
                or not wrapper_proof.matches(wrapper) or frame.f_locals.get('host') is not host
                or frame.f_locals.get('expected_row') is not expected_row
                or frame.f_locals.get('expected_claim_extra') is not expected_claim_extra
                or frame.f_back is None or frame.f_back.f_code is not parent.__code__
                or frame.f_back.f_globals is not parent.__globals__ or not parent_proof.matches(parent)):
            raise ValueError('actual original OPEN snapshot Worker boundary required')
    finally:del frame
    _require_worker_context(host,runtime_scope);owners=_bind_actual_source20_owners()
    # Full original source proofs are acquired before State/SQL writes. Writer
    # fences below use the established Source20 identity/default checks only.
    extra_paths=(('core.futrend_allocation_prefix_epoch_v1','prepare_actual_prefix_registration_page_db'),
        *tuple(('core.futrend_allocation_prefix_epoch_v1',name) for name in
            ('_registration_sha','_registration_index','_registration_indexes','_registration_index_sql',
             '_registration_epoch','_registration_event_pages','_registration_merge','_registration_scalar_rows',
             '_registration_cookies','_validate_prefix_epoch_constants')),
        ('core.futrend_publication_recovery_seeks_v4','require_actual_seek_indexes_db'),
        ('core.futrend_publication_recovery_seeks_v4','read_actual_seek_page_db'),
        ('core.futrend_publication_recovery_seeks_v4','merge_actual_event_seek_pages_data'),
        ('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db'),
        ('core.futrend_cash_publication_sql_v1','_native_source_post_cleanup_clear'),
        ('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init'),
        ('trading.allocation_domain_equivalence_v1','_direct_owner_witness'),
        ('trading.futrend_cash_worker','_worker_wrapper'),
        ('trading.futrend_cash_commit_recovery','_require_worker_context'),
        ('trading.futures_reduce_fill_ledger','runtime_scope'))
    extra=[]
    import sys
    for module_name,name in extra_paths:
        fn,proof=_origin(module_name,name);module=sys.modules[module_name]
        if vars(module).get(name) is not fn or not proof.matches(fn):raise ValueError('actual OPEN source dependency differs')
        extra.append((module_name,module,module,name,fn,fn.__code__,fn.__globals__,fn.__defaults__,fn.__kwdefaults__,
            deepcopy(fn.__defaults__),deepcopy(fn.__kwdefaults__),proof,fn))
    owners=owners+tuple(extra)
    prefix_witness=_direct_owner_witness(epoch_owner)
    classes=[item for item in prefix_witness[5] if item[0]=='_PreparedPrefixRegistrationPage']
    if len(classes)!=1:raise ValueError('actual compiled OPEN registration class required')
    _,registration_class,registration_bases,registration_keys,registration_methods,registration_slots,registration_descriptors,registration_metadata=classes[0]
    if registration_methods:raise ValueError('actual OPEN registration requires original slot-only class')
    worker_wrapper=_worker_wrapper(host);worker_namespace=vars(worker_wrapper)
    worker_base=worker_namespace.get('_base');base_namespace=vars(worker_base)
    scope_venue=base_namespace.get('id');scope_key=base_namespace.get('apiKey')
    if type(scope_venue) is not str or scope_venue!=runtime_scope['venue'] or type(scope_key) is not str or not scope_key:
        raise ValueError('actual original OPEN worker scope operands absent')
    conn=db.get_connection();begun=False;epoch=None;cookie=None;primary_error=None;cleanup_confirmed=True
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1 or conn.execute('PRAGMA read_uncommitted').fetchone()[0]!=0):
        raise ValueError('actual idle isolated OPEN SQLite/FK connection required')
    temporary_cookie=publication_owner._verify_temporary_sql_profile_db(conn)
    def source_identity():
        _source20_owners_unchanged(owners)
        if (vars(epoch_owner).get('_PreparedPrefixRegistrationPage') is not registration_class
                or type(registration_class) is not type or registration_class.__bases__!=registration_bases
                or registration_bases!=(object,) or tuple(vars(registration_class))!=registration_keys
                or type(vars(registration_class).get('__slots__')) is not tuple
                or vars(registration_class)['__slots__']!=registration_slots
                or registration_class.__new__ is not object.__new__ or registration_class.__init__ is not object.__init__
                or (registration_class.__module__,registration_class.__name__,registration_class.__qualname__)!=registration_metadata
                or any(vars(registration_class).get(name) is not descriptor for name,descriptor in registration_descriptors)
                or _worker_wrapper(host) is not worker_wrapper or vars(worker_wrapper) is not worker_namespace
                or worker_namespace.get('_base') is not worker_base or vars(worker_base) is not base_namespace
                or base_namespace.get('id') is not scope_venue or base_namespace.get('apiKey') is not scope_key):
            raise ValueError('actual OPEN worker/registration identity changed')
    def note(primary,label,error):
        try:BaseException.add_note(primary,label+type(error).__name__)
        except BaseException:pass
    def rollback_read(primary):
        nonlocal cleanup_confirmed
        try:
            if getattr(db._conn_local,'conn',None) is conn and conn.in_transaction:conn.rollback()
        except BaseException as failure:
            note(primary,'OPEN read rollback: ',failure)
            try:
                source_identity()
                if db._retire_failed_native_publication_connection_db(conn,primary) is not True:cleanup_confirmed=False
            except BaseException as failure:
                cleanup_confirmed=False;note(primary,'OPEN read retirement: ',failure)
    claimcols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    def claim_raw():
        rows=db._select_futrend_owned_claim_rows_db(conn,symbol=symbol)
        if len(rows)!=1:raise ValueError('actual OPEN source Claim absent or conflicted')
        return tuple(_typed_sql_row(tuple(row[key] for key in claimcols)) for row in rows)
    try:
        conn.execute('BEGIN');begun=True;before=claim_raw();cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
        _verify_actual_prefix_epoch_schema_db(conn);require_actual_seek_indexes_db(conn);conn.commit();begun=False
        actual=db._validate_futrend_actual_cash_claim_raw_db(dict(zip(claimcols,before[0][1::2])),
            runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,expected_claim_extra=expected_claim_extra)
        carrier=actual['carrier'];row=actual['row']
        if carrier['batch'] is not None or carrier['remaining_contracts']==0:
            raise ValueError('versioned source snapshot requires actual OPEN batchless carrier')
        identity=normalize_entry_position_identity(row.get('entry_position_identity_v1'),entry_id=carrier['entry_id'],
            symbol=carrier['symbol'],contract_size=carrier['contract_size'])
        scope=digest(runtime_scope);entry=carrier['entry_id'];pid=identity['position_id'];venue=runtime_scope['venue']
        header=dict(scope=runtime_scope,entry_id=entry,symbol=symbol,position_id=pid,buy_time=carrier['buy_time'])
        conn.execute('BEGIN');begun=True
        current_epoch=_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)
        cache_key=(scope,entry,pid,carrier['physical_revision'],carrier['revision'],actual['claim_sha256'],current_epoch,cookie)
        cached=conn.execute('SELECT bookings_sha256,events_root,events_count,events_sha256,raw_v1_node_sha256 '
            'FROM main.futrend_open_prefix_snapshots_v2 WHERE scope_sha256=? AND entry_id=? AND position_id=? AND '
            'physical_revision=? AND carrier_revision=? AND claim_sha256=? AND prefix_epoch=? AND schema_cookie=?',cache_key).fetchone()
        if cached is not None:
            if not _same_raw_snapshot(before,claim_raw()):raise ValueError('actual cached OPEN Claim changed')
            rows=read_actual_seek_page_db(conn,'bookings',entry_id=entry)
            reference=row.get('futrend_cash_abort_fence_v1')
            if reference is not None:db._verify_futrend_cash_abort_fence_reference_db(conn,reference,runtime_scope=runtime_scope,entry_id=entry)
        conn.commit();begun=False
        if cached is not None:
            if conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie:
                raise ValueError('actual cached OPEN temporary schema changed')
            source_identity()
            verified=db._validate_futrend_batch_prefix_pages_data(header,[raw[1::2] for raw in rows],())
            if verified['bookings_sha256']!=cached[0]:raise ValueError('actual cached OPEN booking prefix differs')
            for value in (cached[1],cached[3],cached[4]):hash_text(value)
            return dict(schema=2,kind='original_futrend_cash_sql_snapshot_v2',scope=runtime_scope,entry_identity=identity,
                claim=actual['claim'],row=row,carrier=carrier,claim_sha256=actual['claim_sha256'],carrier_sha256=digest(carrier),
                bookings=verified['bookings'],bookings_sha256=verified['bookings_sha256'],events_sha256=cached[3],
                event_sequence=dict(events_root=cached[1],events_count=cached[2],events_sha256=cached[3],raw_v1_node_sha256=cached[4]),
                prefix_epoch=current_epoch,schema_cookie=cookie)
        # A new cookie is never accepted as a cache grant. Compare the actual
        # complete original DDL, including immutable DAG/index/epoch owners,
        # outside every State reservation before any prefix requalification.
        from core.futrend_allocation_dag_sql_v1 import _verify_actual_native_schema_db
        conn.execute('BEGIN');begun=True
        _verify_actual_native_schema_db(conn)
        previous_cookie=conn.execute('SELECT schema_cookie FROM main.futrend_open_prefix_snapshots_v2 WHERE '
            'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND carrier_revision=? '
            'AND claim_sha256=? AND prefix_epoch=? ORDER BY schema_cookie DESC LIMIT 1',cache_key[:7]).fetchone()
        if previous_cookie is None:
            # A Legacy20 -> Native21 structural upgrade preserves old admissions
            # but naturally has no new OPEN-v2 cache yet. Its real stored cookie
            # still requires fresh qualification before a retained phase resumes.
            previous_cookie=conn.execute('SELECT a.schema_cookie FROM main.futrend_allocation_selections_v4 s '
                'JOIN main.futrend_allocation_admissions_v1 a ON a.scope_sha256=s.scope_sha256 AND a.entry_id=s.entry_id '
                'AND a.position_id=s.position_id AND a.physical_revision=s.physical_revision '
                'AND a.base_carrier_revision=s.base_carrier_revision AND a.selection_revision=s.selection_revision '
                'WHERE s.scope_sha256=? AND s.entry_id=? AND s.position_id=? AND s.physical_revision=? '
                'AND s.base_carrier_revision=? AND a.claim_sha256=? ORDER BY s.selection_revision DESC LIMIT 1',
                (scope,entry,pid,carrier['physical_revision'],carrier['revision'],actual['claim_sha256'])).fetchone()
        advance_schema_epoch=previous_cookie is not None and previous_cookie[0]!=cookie
        conn.commit();begun=False
        bindings=_bind_actual_allocation_state_guard();guard_args=dict(symbol=symbol)
        def fence():
            source_identity()
            if (conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie
                    or not _same_raw_snapshot(before,claim_raw()) or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie):
                raise ValueError('actual OPEN snapshot Claim/Schema changed')
            if epoch is not None and _read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)!=epoch:
                raise ValueError('actual complete OPEN prefix changed')
            source_identity()
        def writer(prepared=(),index_rows=(),sequence_root=None,event_count=None,registration_after=None,registration_prepared=None,snapshot_row=None,advance_epoch=False):
            nonlocal cleanup_confirmed
            reservation=bindings[2](host.state,symbol,expected_row=expected_row);primary=None;started=False
            rollback_failed=False
            try:
                owner,state_row,generation=next(reservation)
                _assert_actual_allocation_reservation(host,guard_args,bindings,owner,state_row,generation)
                conn.execute('BEGIN IMMEDIATE');started=True;fence()
                result=None
                if advance_epoch:
                    changed=conn.execute('UPDATE main.futrend_allocation_prefix_epochs_v1 SET revision=revision+1 WHERE entry_id=? AND revision=?',(entry,current_epoch))
                    if changed.rowcount!=1:raise ValueError('actual OPEN schema epoch rebind changed')
                    result=_read_actual_prefix_epoch_db(conn,entry,scope,venue,pid)
                    if result!=current_epoch+1:raise ValueError('actual OPEN schema epoch successor differs')
                if registration_after is not None:
                    result=_register_prefix_subject_db(conn,entry,scope,venue,pid,carrier['physical_revision'],carrier['revision'],
                        after_record_id=registration_after,prepared=registration_prepared)
                if prepared:_stage_replay_node_page_db(conn,prepared)
                for ordinal,event_id,record_root,batch_sha in index_rows:
                    old=conn.execute('SELECT ordinal,record_root FROM main.futrend_prefix_sequence_event_index_v2 '
                        'WHERE sequence_root=? AND event_id=?',(sequence_root,event_id)).fetchone()
                    if old is None:conn.execute('INSERT INTO main.futrend_prefix_sequence_event_index_v2 VALUES (?,?,?,?)',
                        (sequence_root,event_id,ordinal,record_root))
                    elif tuple(old)!=(ordinal,record_root):raise ValueError('actual OPEN event index differs')
                    member=conn.execute('SELECT batch_sha256 FROM main.futrend_prefix_sequence_batch_memberships_v2 '
                        'WHERE sequence_root=? AND event_id=?',(sequence_root,event_id)).fetchone()
                    if member is None:conn.execute('INSERT INTO main.futrend_prefix_sequence_batch_memberships_v2 VALUES (?,?,?)',
                        (sequence_root,batch_sha,event_id))
                    elif tuple(member)!=(batch_sha,):raise ValueError('actual OPEN event batch differs')
                if event_count is not None:
                    old=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
                        (sequence_root,)).fetchone()
                    if old is None:conn.execute('INSERT INTO main.futrend_prefix_sequence_event_index_seals_v2 VALUES (?,?)',
                        (sequence_root,event_count))
                    elif tuple(old)!=(event_count,):raise ValueError('actual OPEN complete index seal differs')
                if snapshot_row is not None:
                    conn.execute('INSERT INTO main.futrend_open_prefix_snapshots_v2 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',snapshot_row)
                fence();_assert_actual_allocation_reservation(host,guard_args,bindings,owner,state_row,generation)
                conn.commit();started=False;return result
            except BaseException as error:
                primary=error
                try:
                    if started or conn.in_transaction:conn.rollback()
                except BaseException as failure:
                    rollback_failed=True;note(error,'OPEN writer rollback: ',failure)
                raise
            finally:
                failures=[]
                try:reservation.close()
                except BaseException as failure:failures.append(failure);cleanup_confirmed=False
                if rollback_failed:
                    try:
                        source_identity()
                        if db._retire_failed_native_publication_connection_db(conn,primary) is not True:cleanup_confirmed=False
                    except BaseException as failure:failures.append(failure);cleanup_confirmed=False
                if failures:
                    if primary is None:raise failures[0]
                    for failure in failures:note(primary,'OPEN writer cleanup: ',failure)
        if advance_schema_epoch:
            # Bump under the original actual State/Claim CAS before creating PRE.
            epoch=writer(advance_epoch=True)
        cursor=0
        while True:
            source_identity()
            registration_prepared=prepare_actual_prefix_registration_page_db(conn,entry_id=entry,scope_sha256=scope,
                venue=venue,position_id=pid,physical_revision=carrier['physical_revision'],
                base_carrier_revision=carrier['revision'],after_record_id=cursor)
            source_identity()
            if type(registration_prepared) is not registration_class:raise ValueError('actual OPEN registration PRE type differs')
            page_epoch,next_cursor,finished=writer(registration_after=cursor,registration_prepared=registration_prepared)
            if epoch is None:epoch=page_epoch
            if page_epoch!=epoch:raise ValueError('actual OPEN dependency registration epoch changed')
            if finished:break
            if next_cursor<=cursor:raise ValueError('actual OPEN dependency cursor did not advance')
            cursor=next_cursor
        conn.execute('BEGIN');begun=True;fence()
        bookings=read_actual_seek_page_db(conn,'bookings',entry_id=entry)
        reference=row.get('futrend_cash_abort_fence_v1')
        if reference is not None:db._verify_futrend_cash_abort_fence_reference_db(conn,reference,runtime_scope=runtime_scope,entry_id=entry)
        conn.commit();begun=False
        prefixes=db._validate_futrend_batch_prefix_pages_data(header,[r[1::2] for r in bookings],())
        columns=('committed_record_id','scope_sha256','venue','position_id','event_id','entry_id','symbol','position_type',
            'settle_time_ms','signed_cost_decimal','native_payment_sha256','canonical_payload_sha256','policy_id','disposition',
            'allocation_consumer_id','trade_id','batch_sha256','source_facts_sha256','activity_facts_sha256','observation_lower_ms','observation_upper_ms')
        canonical_sha=sha256();canonical_sha.update(b'[')
        frontier=[];leaf=[];observed=0;cursor=0
        def put(tag,children,total,height):
            node_writer=PrefixSequenceWriter();handle=node_writer.put_node(tag,[dict(ref=child) for child in children],total,height)
            prepared,_=_prepare_replay_node_page([dict(sha256=handle['ref'],body=node_writer.nodes[handle['ref']])]);writer(prepared)
            return handle['ref'],total,height
        def carry(item):
            height=item[2]
            while True:
                while len(frontier)<=height:frontier.append([])
                frontier[height].append(item)
                if len(frontier[height])<16:return
                group=frontier[height];frontier[height]=[]
                item=put('array_branch',tuple(child[0] for child in group),sum(child[1] for child in group),height+1);height+=1
        while True:
            conn.execute('BEGIN');begun=True;fence()
            if columns!=EVENT_COLUMNS:raise ValueError('actual OPEN event seek column ABI differs')
            entry_rows=read_actual_seek_page_db(conn,'entry_events',entry_id=entry,after_record_id=cursor or None)
            scope_rows=read_actual_seek_page_db(conn,'scope_events',scope_sha256=scope,
                venue=venue,position_id=pid,after_record_id=cursor or None)
            rows=merge_actual_event_seek_pages_data(entry_rows,scope_rows)
            conn.commit();begun=False
            for raw in rows:
                event=dict(zip(columns,raw[1::2]));validate_event_record(event)
                if (event['committed_record_id']<=cursor or event['scope_sha256']!=scope or event['venue']!=venue
                        or event['position_id']!=pid or event['entry_id']!=entry or event['symbol']!=symbol or event['position_type']!='LONG'):
                    raise ValueError('actual complete OPEN event identity/order differs')
                encoded=canonical(event,4096)
                if observed:canonical_sha.update(b',')
                canonical_sha.update(encoded);observed+=1
                node_writer=NodeWriter();handle=node_writer.encode(event)
                prepared,_=_prepare_replay_node_page([dict(sha256=handle['ref'],body=node_writer.nodes[handle['ref']])]);writer(prepared)
                leaf.append(handle['ref']);cursor=event['committed_record_id']
                if len(leaf)==16:carry(put('array_leaf',tuple(leaf),16,0));leaf=[]
            if len(rows)<128:break
        if leaf or not observed:carry(put('array_leaf',tuple(leaf),len(leaf),0))
        while sum(len(group) for group in frontier)>1:
            height=next(i for i,group in enumerate(frontier) if group);group=frontier[height];frontier[height]=[]
            carry(put('array_branch',tuple(child[0] for child in group),sum(child[1] for child in group),height+1))
        sequence=next(item for group in frontier for item in group);canonical_sha.update(b']')
        count=observed
        if sequence[1]!=count:raise ValueError('actual complete OPEN event inventory shortened')
        # Reconstruct the exact original SQL-type tuple from the genuine sealed
        # event values during the already required index pass, after count is known.
        typed_sha=sha256(b'futrend-actual-prefix-node-v1\x00');typed_sha.update(b't'+count.to_bytes(8,'big'))
        lookup=_ActualPrefixSequenceNodeLookup(conn);index_rows=[];ordinal=0;last=0
        for handle in iter_prefix_sequence_handles_data(sequence[0],count,lookup):
            event=NodeReader(lookup).value(handle);validate_event_record(event)
            typed_sha.update(_actual_prefix_v1_node_digest_data(_typed_sql_row(tuple(event[key] for key in columns))))
            if event['committed_record_id']<=last:raise ValueError('actual OPEN index ordering differs')
            last=event['committed_record_id'];index_rows.append((ordinal,event['event_id'],hash_text(handle['ref']),event['batch_sha256']));ordinal+=1
            if len(index_rows)==128:writer(index_rows=tuple(index_rows),sequence_root=sequence[0]);index_rows=[]
        if ordinal!=count:raise ValueError('actual complete OPEN index shortened')
        writer(index_rows=tuple(index_rows),sequence_root=sequence[0],event_count=count,
            snapshot_row=(scope,entry,pid,carrier['physical_revision'],carrier['revision'],actual['claim_sha256'],epoch,cookie,
                prefixes['bookings_sha256'],sequence[0],count,canonical_sha.hexdigest(),typed_sha.hexdigest()))
        return dict(schema=2,kind='original_futrend_cash_sql_snapshot_v2',scope=runtime_scope,entry_identity=identity,
            claim=actual['claim'],row=row,carrier=carrier,claim_sha256=actual['claim_sha256'],carrier_sha256=digest(carrier),
            bookings=prefixes['bookings'],bookings_sha256=prefixes['bookings_sha256'],events_sha256=canonical_sha.hexdigest(),
            event_sequence=dict(events_root=sequence[0],events_count=count,events_sha256=canonical_sha.hexdigest(),
                raw_v1_node_sha256=typed_sha.hexdigest()),prefix_epoch=epoch,schema_cookie=cookie)
    except BaseException as error:
        primary_error=error;rollback_read(error)
        raise
    finally:
        try:
            if not cleanup_confirmed or not publication_owner._native_source_post_cleanup_clear(conn):
                raise RuntimeError('OPEN prefix cleanup unconfirmed; source POST skipped')
            source_identity();_source20_owners_unchanged(owners,revalidate=True)
            fresh_prefix_witness=_direct_owner_witness(epoch_owner);source_identity()
            if fresh_prefix_witness[1:3]!=prefix_witness[1:3]:raise ValueError('actual OPEN compiled registration source changed')
            _require_worker_context(host,runtime_scope)
        except BaseException as failure:
            if primary_error is None:raise
            note(primary_error,'OPEN source POST unavailable: ',failure)

def _read_actual_versioned_orphan_db(*,host,snapshot,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):
    """Read the same legacy selection slot from a verified OPEN or terminal prefix."""
    import inspect
    from core import database as db
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from trading.allocation_replay_basis_v1 import iter_legacy_prefix_events_data
    from trading.futrend_cash_batch_plan import digest,hash_text,physical_set_sha256
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_commit_recovery import _require_worker_context
    wrapper,proof=_origin('core.database','read_selected_futrend_cash_batch_plan_v2_db')
    worker,worker_proof=_origin('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not wrapper.__code__ or frame.f_globals is not wrapper.__globals__
                or not proof.matches(wrapper) or frame.f_locals.get('snapshot') is not snapshot
                or frame.f_back is None or frame.f_back.f_code is not worker.__code__
                or frame.f_back.f_globals is not worker.__globals__ or not worker_proof.matches(worker)
                or frame.f_back.f_locals.get('host') is not host
                or frame.f_back.f_locals.get('snapshot') is not snapshot
                or frame.f_back.f_locals.get('row') is not expected_row
                or frame.f_back.f_locals.get('extra') is not expected_claim_extra
                or frame.f_back.f_locals.get('scope') is not runtime_scope
                or frame.f_back.f_locals.get('symbol') != symbol):
            raise ValueError('actual original orphan Worker boundary required')
    finally:del frame
    _require_worker_context(host,runtime_scope)
    for sha in (expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):hash_text(sha)
    if (type(snapshot) is not dict or type(snapshot.get('schema')) is not int or snapshot.get('scope') != runtime_scope
            or (snapshot['schema'], snapshot.get('kind')) not in (
                (2, 'original_futrend_cash_sql_snapshot_v2'),
                (3, 'original_futrend_terminal_cash_sql_snapshot_v3'))
            or snapshot['claim_sha256']!=expected_claim_sha256 or snapshot['carrier_sha256']!=expected_carrier_sha256
            or snapshot['bookings_sha256']!=expected_bookings_sha256 or snapshot['events_sha256']!=expected_events_sha256):
        raise ValueError('actual complete versioned orphan prefix required')
    terminal = snapshot['schema'] == 3
    scope_key = digest(runtime_scope)
    if terminal:
        from core.futrend_cash_publication_sql_v1 import _verify_temporary_sql_profile_db
        verifier,verifier_proof = _origin('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db')
        if verifier is not _verify_temporary_sql_profile_db or not verifier_proof.matches(verifier):
            raise ValueError('actual original terminal TEMP profile verifier differs')
    conn=db.get_connection();begun=False;plan=None
    try:
        conn.execute('BEGIN');begun=True
        if terminal:
            temporary_cookie = verifier(conn)
        actual=db._read_futrend_actual_cash_claim_db(conn,runtime_scope=runtime_scope,symbol=symbol,
            expected_row=expected_row,expected_claim_extra=expected_claim_extra)
        carrier=actual['carrier'];identity=snapshot['entry_identity'];sequence=snapshot['event_sequence']
        if (actual['claim_sha256']!=expected_claim_sha256 or digest(carrier)!=expected_carrier_sha256
                or carrier['batch'] is not None or (carrier['remaining_contracts']==0) != terminal
                or _read_actual_prefix_epoch_db(conn,carrier['entry_id'],scope_key,runtime_scope['venue'],identity['position_id'])!=snapshot['prefix_epoch']
                or conn.execute('PRAGMA main.schema_version').fetchone()[0]!=snapshot['schema_cookie']):
            raise ValueError('actual orphan Claim/Prefix/Schema changed')
        slot = (scope_key,carrier['entry_id'],identity['position_id'],carrier['physical_revision'],carrier['revision'])
        if terminal:
            if actual['row'].get('verified_flat_pending_accounting') is not True:
                raise ValueError('actual terminal orphan requires a verified flat generation')
            retained = conn.execute(
                'SELECT bookings_sha256,events_root,events_count,events_sha256,raw_v1_node_sha256 '
                'FROM main.futrend_native_terminal_prefix_snapshots_v1 '
                'WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND carrier_revision=? '
                'AND claim_sha256=? AND prefix_epoch=? AND schema_cookie=?',
                (*slot,expected_claim_sha256,snapshot['prefix_epoch'],snapshot['schema_cookie'])).fetchone()
            if (retained is None or tuple(retained) != (
                    expected_bookings_sha256,sequence['events_root'],sequence['events_count'],
                    expected_events_sha256,sequence['raw_v1_node_sha256'])
                    or sequence['events_sha256'] != expected_events_sha256):
                raise ValueError('actual terminal orphan prefix binding changed')
        seal=conn.execute('SELECT event_count FROM main.futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?',
            (sequence['events_root'],)).fetchone()
        if seal is None or tuple(seal)!=(sequence['events_count'],):raise ValueError('actual complete orphan prefix index absent')
        rows=conn.execute('SELECT physical_set_sha256,plan_sha256 FROM main.futrend_cash_batch_selection_v1 '
            'WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=? LIMIT 2',
            slot).fetchall()
        if rows:
            if len(rows)!=1 or rows[0][0]!=physical_set_sha256(carrier):raise ValueError('actual selected orphan physical slot differs')
            key=hash_text(rows[0][1]);original=db._read_futrend_cash_batch_plan_rows_db(conn,key)
            if original is None:raise ValueError('actual selected original orphan plan absent')
            from core.futrend_cash_orphan_sql import active_open_plan_key
            key=active_open_plan_key(conn,original['header'],key);plan=db._read_futrend_cash_batch_plan_rows_db(conn,key)
            if plan is None:raise ValueError('actual selected active orphan plan absent')
        if terminal and (conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temporary_cookie
                or not verifier_proof.matches(verifier)):
            raise ValueError('actual terminal TEMP profile changed during orphan selection')
        conn.commit();begun=False
    except BaseException as error:
        if begun:db._rollback_transaction_preserving(conn,error,'actual versioned orphan read')
        raise
    if plan is None:return None
    if sequence['events_count']>500:
        # Prove a real violated original membership invariant; count alone is
        # not interpreted as a stale/orphan decision or as authority to abort.
        members={payment['event_id'] for payment in plan['payments'] if payment['committed_at_plan_start']}
        prefix=dict(schema=2,bookings=snapshot['bookings'],events_count=sequence['events_count'],events_root=sequence['events_root'])
        for event in iter_legacy_prefix_events_data(prefix,_ActualPrefixSequenceNodeLookup(conn)):
            if event['event_id'] not in members:
                raise ValueError('actual committed prefix contains an event outside selected V1 orphan initial membership')
        raise ValueError('selected V1 orphan complete initial membership is inconsistent')
    if terminal and (db.get_connection() is not conn or not verifier_proof.matches(verifier)
            or verifier(conn) != temporary_cookie):
        raise ValueError('actual terminal legacy orphan reader lost its SQL handle or TEMP profile')
    return db.read_selected_futrend_cash_batch_plan_db(runtime_scope=runtime_scope,symbol=symbol,
        expected_row=expected_row,expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
        expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
        expected_events_sha256=expected_events_sha256)

def _actual_native_handle_db(conn,manifest,index,event_id=None):
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup,read_prefix_sequence_event_handle_db
    from trading.allocation_replay_basis_v1 import NodeReader,prefix_sequence_item_handle_data,native_funding_count_data
    lookup=_ActualPrefixSequenceNodeLookup(conn);reader=NodeReader(lookup)
    funding=reader.value(dict(ref=manifest['funding_root']))
    if funding.get('schema_version')==3:
        sequence=funding['native_sequence'];count=native_funding_count_data(funding)
        if sequence['sequence_root']!=manifest['native_index_root']:raise ValueError('actual full native source root differs')
        handle=prefix_sequence_item_handle_data(sequence['sequence_root'],count,index,lookup)
        native=NodeReader(lookup).value(handle)
        indexed=read_prefix_sequence_event_handle_db(conn,sequence['sequence_root'],count,native['event_id'])
        if indexed!=handle:raise ValueError('actual global native ordinal and EventID membership differ')
    else:
        if reader.object_field(manifest['funding_root'],'payments')!=dict(ref=manifest['native_index_root']):
            raise ValueError('actual original native source root differs')
        handle=reader.array_item(manifest['native_index_root'],index);native=reader.value(handle)
    if event_id is not None and native['event_id']!=event_id:raise ValueError('actual native index identity differs')
    return handle,native


def _source_native_at_data(source,index,conn):
    funding=source['source_facts']['funding']
    if funding.get('schema_version')!=3:return funding['payments'][index]
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup,read_prefix_sequence_event_handle_db
    from trading.allocation_replay_basis_v1 import NodeReader,prefix_sequence_item_handle_data,native_funding_count_data
    sequence=funding['native_sequence'];count=native_funding_count_data(funding);lookup=_ActualPrefixSequenceNodeLookup(conn)
    handle=prefix_sequence_item_handle_data(sequence['sequence_root'],count,index,lookup);native=NodeReader(lookup).value(handle)
    if read_prefix_sequence_event_handle_db(conn,sequence['sequence_root'],count,native['event_id'])!=handle:
        raise ValueError('actual source native ordinal and index differ')
    return native

def _selected_prefix_snapshot_proof_data(conn,source,snapshot,before):
    """Reuse only a real unchanged admitted prefix against an actual V2 snapshot."""
    from core.futrend_allocation_sql_v3 import _validate_actual_v2_admission_stage_db,_typed_sql_row
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from trading.allocation_replay_basis_v1 import NodeReader
    from trading.futrend_cash_batch_plan import TRADE_FIELDS,canonical,digest
    cols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256',
        'prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
    if len(before['admission'])!=1:raise ValueError('actual selected prefix admission absent')
    admission=dict(zip(cols,before['admission'][0][1::2]))
    if admission['prefix_fingerprint_version']!=2 or snapshot.get('schema')!=2:
        raise ValueError('actual V2 admitted prefix and current snapshot required')
    completion=_validate_actual_v2_admission_stage_db(admission)
    reader=NodeReader(_ActualPrefixSequenceNodeLookup(conn));base=reader.value(dict(ref=completion['base_root']))
    h=source['header'];subject=[digest(h['scope']),h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],h['scope']['venue']]
    trades=[list(_typed_sql_row(tuple(row[key] for key in ('id',)+TRADE_FIELDS))) for row in snapshot['bookings']]
    epoch=admission['prefix_epoch'];cookie=admission['schema_cookie']
    if before.get('rebinding'):
        epoch=before['rebinding'][0][3];cookie=before['rebinding'][0][5]
    if (base.get('subject')!=subject or canonical(base['event_sequence'])!=canonical(snapshot['event_sequence'])
            or canonical(base['trades'])!=canonical(trades) or snapshot['prefix_epoch']!=epoch or snapshot['schema_cookie']!=cookie
            or any(snapshot[key]!=admission[key] for key in ('claim_sha256','carrier_sha256','bookings_sha256','events_sha256'))):
        raise ValueError('actual current complete prefix differs from admitted sealed prefix')
    return (admission['prefix_stage_operation_id'],admission['prefix_fingerprint_sha256'],
        completion['legacy_v1_sha256'],completion['legacy_orphan_plan_sha256']),base['descriptor_count']

def _capture_native_metadata_db(conn,source,guards,admission_id):
    from core import database as db
    from core.futrend_allocation_sql_v3 import _typed_sql_row,_SOURCE20_INSERT_SPECS
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    from trading.futrend_cash_batch_plan import digest
    if not conn.in_transaction:raise ValueError('actual native metadata transaction required')
    h=source['header'];scope=digest(h['scope']);pid=h['position_id'];slot=(scope,h['entry_id'],pid,h['physical_revision'],h['base_carrier_revision'])
    cols=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt','position_type','leverage',
        'state','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_trend','fear_greed','extra_json','opened_at')
    claims=db._select_futrend_owned_claim_rows_db(conn,symbol=guards['symbol'])
    claim=tuple(_typed_sql_row(tuple(row[key] for key in cols)) for row in claims)
    if len(claim)!=1:raise ValueError('actual native Claim absent or conflicted')
    selected_cols=_SOURCE20_INSERT_SPECS['futrend_allocation_selections_v4'][0]
    rows=conn.execute('SELECT '+','.join(selected_cols)+' FROM futrend_allocation_selections_v4 WHERE '
        'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=? '
        'ORDER BY selection_revision DESC LIMIT 1',slot).fetchall()
    selected=tuple(_typed_sql_row(tuple(row)) for row in rows)
    oldcols=('scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
        'selection_revision','plan_sha256','legacy_plan_sha256','previous_plan_sha256')
    old=conn.execute('SELECT '+','.join(oldcols)+' FROM futrend_allocation_selections_v3 WHERE '
        'scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=? AND base_carrier_revision=? '
        'ORDER BY selection_revision DESC LIMIT 2',slot).fetchall()
    admission=work=abort=completion=()
    if admission_id is not None:
        admcols=('admission_id','plan_sha256','scope_sha256','entry_id','position_id','physical_revision','base_carrier_revision',
            'selection_revision','claim_sha256','carrier_sha256','bookings_sha256','events_sha256','initial_headset_sha256',
            'prefix_epoch','schema_cookie','prefix_fingerprint_version','prefix_fingerprint_sha256','prefix_stage_operation_id')
        ar=conn.execute('SELECT '+','.join(admcols)+' FROM futrend_allocation_admissions_v1 WHERE admission_id=?',(admission_id,)).fetchall()
        admission=tuple(_typed_sql_row(tuple(row)) for row in ar)
        for table,target in (('futrend_allocation_source_workplans_v4','work'),('futrend_allocation_source_aborts_v1','abort'),
                ('futrend_allocation_source_completion_v4','completion')):
            tablecols=_SOURCE20_INSERT_SPECS[table][0]
            got=conn.execute('SELECT '+','.join(tablecols)+' FROM '+table+' WHERE admission_id=?',(admission_id,)).fetchall()
            value=tuple(_typed_sql_row(tuple(row)) for row in got)
            if target=='work':work=value
            elif target=='abort':abort=value
            else:completion=value
    return dict(claim=claim,selection=selected,original_selections=tuple(_typed_sql_row(tuple(row)) for row in old),
        admission=admission,workplan=work,abort=abort,completion=completion,
        prefix_epoch=_read_actual_prefix_epoch_db(conn,h['entry_id'],scope,h['scope']['venue'],pid),
        schema_cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0],
        head_epoch=_read_native_head_epoch_db(conn,scope,pid),
        native_batch=None if admission_id is None else _read_native_batch_db(conn,admission_id))


def _effective_native_head_epoch(info):
    values=[info['sequence'][3]]
    if info.get('last_delta_epoch') is not None:values.append(info['last_delta_epoch'][1])
    if info.get('rebinding') is not None:values.append(info['rebinding'][0])
    return max(values)


def _validated_native_abort_data(conn,aborted):
    """An immutable genuine Head comparison explains a same-prefix V2 abort."""
    if conn.in_transaction:raise ValueError('actual native abort proof refuses borrowed transaction')
    conn.execute('BEGIN')
    try:
        row=conn.execute('SELECT z.native_index_version FROM futrend_allocation_source_aborts_v1 z '
            'JOIN futrend_allocation_native_abort_comparisons_v3 proof ON proof.admission_id=z.admission_id '
            'JOIN futrend_allocation_native_head_comparisons_v2 c ON c.admission_id=proof.admission_id AND c.head_epoch=proof.head_epoch '
            'WHERE z.admission_id=? AND z.actual_headset_sha256=? '
            'AND c.actual_inventory_sha256=z.actual_headset_sha256 AND c.actual_inventory_sha256!=c.expected_inventory_sha256',
            (aborted['admission_id'],aborted['actual_headset_sha256'])).fetchone();conn.commit()
    except BaseException:
        conn.rollback();raise
    return row is not None and tuple(row)==(2,)


def _expected_native_inventory_sha256(source,info,conn):
    from hashlib import sha256
    from trading.futrend_cash_batch_plan import digest
    from trading.allocation_replay_basis_v1 import iter_prefix_sequence_handles_data,NodeReader
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    row=dict(zip(SEQUENCE_COLUMNS,info['sequence']));h=source['header'];pid=h['position_id'];lookup=_ActualPrefixSequenceNodeLookup(conn)
    result=sha256(b'futrend-source20-actual-inventory-v2\x00');result.update(bytes.fromhex(digest(h['scope'])))
    raw_pid=pid.encode('utf8');result.update(len(raw_pid).to_bytes(8,'big')+raw_pid)
    result.update(bytes.fromhex(row['native_sequence_root']));result.update(row['native_count'].to_bytes(8,'big'));ordinal=0
    for handle in iter_prefix_sequence_handles_data(row['assessment_root'],row['native_count'],lookup):
        record=NodeReader(lookup).value(handle)
        if record['native_index']!=ordinal:raise ValueError('actual original native assessment ordering differs')
        if conn.in_transaction:raise ValueError('actual independent delta lookup required')
        conn.execute('BEGIN')
        try:
            delta=conn.execute('SELECT event_inventory_sha256 FROM futrend_allocation_native_delta_epochs_v2 '
                'WHERE admission_id=? AND native_index=?',(row['admission_id'],ordinal)).fetchone();conn.commit()
        except BaseException:
            conn.rollback();raise
        original=record['inventory_sha256'] if delta is None else delta[0]
        event=record['event_id'].encode('utf8');result.update(ordinal.to_bytes(8,'big'))
        result.update(len(event).to_bytes(8,'big')+event+bytes.fromhex(original));ordinal+=1
    if ordinal!=row['native_count']:raise ValueError('actual original native assessment shortened')
    return result.hexdigest()


def _prepare_actual_native_batch_seal_data(plan,source,guards,source20_owners,stream,before):
    """Bind all genuine K<=500 workitems and their actual complete deltas.

    The read and node preparation run outside State/writer locks. The final
    writer checks the unchanged monotone Head/Prefix/Claim/cursor preimage.
    """
    from core import database as db
    from core.futrend_allocation_sql_v3 import _stage_actual_source20_prefix_stream_nodes_data
    from trading.allocation_replay_basis_v1 import NodeWriter
    from trading.futrend_cash_batch_plan import digest
    conn=db.get_connection();info=before['native_batch'];b=info['batch'];aid=b[0];number=b[1];epoch=before['head_epoch']
    itemcols=('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root',
        'expected_head_version','expected_head_revision','expected_result_sha256','reason_mask','work_ordinal',
        'admission_id','native_index_version','native_batch_index')
    deltacols=('plan_sha256','native_index','scope_sha256','position_id','native_event_id','native_root',
        'completed_v19_revision','completed_v20_revision','legacy_cash_record_id','disposition','admission_id')
    epochcols=('admission_id','native_index','head_epoch_after','event_inventory_sha256')
    membercols=('plan_sha256','scope_sha256','entry_id','position_id','native_event_id','native_index','native_root','native_index_version')
    if conn.in_transaction:raise ValueError('actual native batch proof refuses borrowed transaction')
    conn.execute('BEGIN')
    try:
        _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=epoch)
        actual=_read_native_batch_db(conn,aid)
        if actual!=info or info['seal'] is not None:raise ValueError('actual native batch changed before its full closure read')
        items=tuple(tuple(row) for row in conn.execute('SELECT '+','.join(itemcols)+
            ' FROM futrend_allocation_source_workitems_v4 INDEXED BY futrend_native_workitem_batch_cursor_v3 '
            'WHERE admission_id=? AND native_batch_index=? ORDER BY native_index LIMIT 501',(aid,number)).fetchall())
        def joined(table,columns,condition):
            return tuple(tuple(row) for row in conn.execute('SELECT '+','.join('v.'+key for key in columns)+
                ' FROM futrend_allocation_source_workitems_v4 i INDEXED BY futrend_native_workitem_batch_cursor_v3 '
                'CROSS JOIN '+table+' v WHERE i.admission_id=? AND i.native_batch_index=? AND '+condition+
                ' ORDER BY i.native_index LIMIT 501',(aid,number)).fetchall())
        deltas=joined('futrend_allocation_source_delta_v4',deltacols,'v.admission_id=i.admission_id AND v.native_index=i.native_index')
        epochs=joined('futrend_allocation_native_delta_epochs_v2',epochcols,'v.admission_id=i.admission_id AND v.native_index=i.native_index')
        memberships=joined('futrend_allocation_native_memberships_v4',membercols,
            'v.plan_sha256=i.plan_sha256 AND v.native_index=i.native_index')
        prior=None if number==0 else conn.execute('SELECT '+','.join(SEAL_COLUMNS)+
            ' FROM futrend_allocation_native_batch_seals_v3 WHERE admission_id=? AND batch_index=?',(aid,number-1)).fetchone()
        _assert_native_scan_fence_db(conn,source,guards,stream,head_epoch=epoch);conn.commit()
    except BaseException:
        conn.rollback();raise
    if not 0<=b[4]<=500 or any(len(rows)!=b[4] for rows in (items,deltas,epochs,memberships)):
        raise ValueError('actual full native batch workitem delta membership closure differs')
    for ordinal,(item,delta,post,member) in enumerate(zip(items,deltas,epochs,memberships)):
        if (item[11]!=ordinal or item[12:]!=(aid,2,number) or not b[2]<=item[5]<b[3]
                or delta[0]!=item[0] or delta[1]!=item[5] or delta[2:6]!=(item[1],item[3],item[4],item[6])
                or delta[-1]!=aid or post[:2]!=(aid,item[5]) or not b[5]<=post[2]<=epoch
                or member!=(item[0],item[1],item[2],item[3],item[4],item[5],item[6],2)):
            raise ValueError('actual native batch original workitem and completed delta differ')
    if number:
        if prior is None or tuple(prior[:2])!=(aid,number-1) or prior[5]!=b[2] or prior[2]>epoch:
            raise ValueError('actual immediately preceding native batch seal absent')
        cumulative=prior[7]+b[4]
    else:
        if b[2]!=0:raise ValueError('actual first native scan must start at zero')
        cumulative=b[4]
    record=dict(schema=3,kind='actual_complete_native_workbatch_closure_v3',batch=list(b),head_epoch_after=epoch,
        previous_seal=None if prior is None else list(prior),items=[list(row) for row in items],
        deltas=[list(row) for row in deltas],delta_epochs=[list(row) for row in epochs],
        memberships=[list(row) for row in memberships],cumulative_work_count=cumulative)
    writer=NodeWriter();root=writer.encode(record)['ref']
    _stage_actual_source20_prefix_stream_nodes_data(plan,writer.nodes,guards,source20_owners)
    return dict(row=(aid,number,epoch,None if number==0 else number-1,b[2],b[3],b[4],cumulative,digest(record),root),record=record)


def _commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition):
    """Fresh actual State/Claim/Prefix/Head SQL CAS for one explicit transition."""
    import inspect
    from core import database as db
    from core.futrend_allocation_sql_v3 import (_actual_prefix_worker_binding_data,_source20_owners_unchanged,
        _bind_actual_allocation_state_guard,_assert_actual_allocation_reservation,_same_raw_snapshot,_typed_sql_row,
        _insert_source20_exact_row_db,_retain_source20_content_row_db,_insert_actual_source20_admission_db)
    from trading.futrend_cash_commit_recovery import _require_worker_context
    from trading.native_training_qualification import _origin
    parent,proof=_origin('core.futrend_allocation_native_batches_v2','_retain_actual_native_sequence_v2')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or any(frame.f_locals.get(key) is not value for key,value in
                    dict(plan=plan,source=source,guards=guards,source20_owners=source20_owners,stream=stream,
                        prefix_proof=prefix_proof,before=before,transition=transition).items())):
            raise ValueError('actual original native controller transition required')
    finally:del frame
    _,_,host=_actual_prefix_worker_binding_data(plan,guards,source20_owners);conn=db.get_connection()
    flush,flush_proof=_origin('bot_utils.trade_state','TradeState.flush_pending')
    if not flush_proof.matches(flush) or flush(host.state) is not True:raise ValueError('actual native State flush required')
    bindings=_bind_actual_allocation_state_guard();reservation=bindings[2](host.state,guards['symbol'],expected_row=guards['expected_row'])
    primary=None;begun=False;aid=transition.get('admission_id');kind=transition['kind']
    try:
        owner,state_row,generation=next(reservation);_assert_actual_allocation_reservation(host,guards,bindings,owner,state_row,generation)
        conn.execute('BEGIN IMMEDIATE');begun=True
        fresh=_capture_native_metadata_db(conn,source,guards,transition.get('prior_admission_id',aid))
        if not _same_raw_snapshot(fresh,before):raise ValueError('actual native transition preimage changed; retry')
        if not _same_raw_snapshot(fresh['claim'],stream['base_raw']['claim']) or fresh['prefix_epoch']!=stream['epoch'] or fresh['schema_cookie']!=stream['schema_cookie']:
            raise ValueError('actual native transition complete prefix changed')
        _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
        if kind=='admit':
            scan=transition['scan'];batch=transition['batch'];data=transition['admission_data']
            if fresh['head_epoch']!=scan['head_epoch']:raise ValueError('actual complete native assessment became stale')
            _retain_source20_content_row_db(conn,data['plan_row'])
            _insert_source20_exact_row_db(conn,'futrend_allocation_selections_v4',data['selection'])
            aid=_insert_actual_source20_admission_db(conn,data['selection'],claim_sha256=guards['expected_claim_sha256'],
                carrier_sha256=guards['expected_carrier_sha256'],bookings_sha256=guards['expected_bookings_sha256'],
                events_sha256=guards['expected_events_sha256'],initial_headset_sha256=scan['initial_inventory_sha256'],
                prefix_epoch=stream['epoch'],schema_cookie=stream['schema_cookie'],prefix_fingerprint_sha256=prefix_proof[1],
                prefix_fingerprint_version=2,prefix_stage_operation_id=prefix_proof[0])
            conn.execute('INSERT INTO futrend_allocation_native_sequences_v2 ('+','.join(SEQUENCE_COLUMNS)+') VALUES (?,?,?,?,?,?,?)',
                (aid,scan['native_sequence_root'],scan['native_count'],scan['head_epoch'],scan['assessment_root'],scan['initial_inventory_sha256'],scan['coverage_root']))
            _insert_source20_exact_row_db(conn,'futrend_allocation_source_workplans_v4',data['workplan']+(aid,))
        elif kind=='batch':batch=transition['batch']
        elif kind=='seal_batch':
            seal=transition['batch_seal']['row']
            if seal[:3]!=(aid,transition['batch_index'],fresh['head_epoch']):raise ValueError('actual complete batch seal epoch changed')
            conn.execute('INSERT INTO futrend_allocation_native_batch_seals_v3 ('+','.join(SEAL_COLUMNS)+') VALUES (?,?,?,?,?,?,?,?,?,?)',seal)
        elif kind in ('rebind','abort'):
            comparison=transition['comparison']
            if comparison[1]!=fresh['head_epoch']:raise ValueError('actual native comparison head epoch changed')
            conn.execute('INSERT INTO futrend_allocation_native_head_comparisons_v2 VALUES (?,?,?,?,?,?)',comparison)
            if kind=='rebind':
                conn.execute('INSERT INTO futrend_allocation_native_head_rebindings_v2 VALUES (?,?)',comparison[:2])
            else:
                _insert_source20_exact_row_db(conn,'futrend_allocation_source_aborts_v1',transition['abort_row'])
                conn.execute('INSERT INTO futrend_allocation_native_abort_comparisons_v3 VALUES (?,?)',comparison[:2])
        elif kind=='complete':
            comparison=transition['comparison']
            old=conn.execute('SELECT * FROM futrend_allocation_native_head_comparisons_v2 WHERE admission_id=? AND head_epoch=?',comparison[:2]).fetchone()
            if old is None:conn.execute('INSERT INTO futrend_allocation_native_head_comparisons_v2 VALUES (?,?,?,?,?,?)',comparison)
            elif tuple(old)!=comparison:raise ValueError('actual complete native comparison postimage differs')
            if transition['head_epoch']!=fresh['head_epoch']:raise ValueError('actual complete native head inventory became stale')
            _insert_source20_exact_row_db(conn,'futrend_allocation_source_completion_v4',transition['completion_row'])
        else:raise ValueError('closed actual native transition required')
        if kind in ('admit','batch'):
            conn.execute('INSERT INTO futrend_allocation_native_workbatches_v2 ('+','.join(BATCH_COLUMNS)+') VALUES (?,?,?,?,?,?,?)',
                (aid,batch['batch_index'],batch['scan_from'],batch['scan_to'],batch['work_count'],batch['head_epoch'],batch['assessment_root']))
            for member in batch['memberships']:_insert_source20_exact_row_db(conn,'futrend_allocation_native_memberships_v4',member)
            for item in batch['items']:_insert_source20_exact_row_db(conn,'futrend_allocation_source_workitems_v4',item[:12]+(aid,)+item[12:])
        after=_capture_native_metadata_db(conn,source,guards,aid)
        if (not _same_raw_snapshot(after['claim'],fresh['claim']) or after['prefix_epoch']!=fresh['prefix_epoch']
                or after['schema_cookie']!=fresh['schema_cookie'] or after['head_epoch']!=fresh['head_epoch']):
            raise ValueError('actual native control transition changed Claim/Prefix/Head facts')
        if kind in ('admit','batch'):
            expected=(aid,batch['batch_index'],batch['scan_from'],batch['scan_to'],batch['work_count'],batch['head_epoch'],batch['assessment_root'])
            if after['native_batch'] is None or after['native_batch']['batch']!=expected:raise ValueError('actual native batch postimage differs')
        if kind=='complete' and after['completion']!=(_typed_sql_row(transition['completion_row']),):
            raise ValueError('actual native completion postimage differs')
        if kind=='seal_batch':
            stored=conn.execute('SELECT '+','.join(SEAL_COLUMNS)+' FROM futrend_allocation_native_batch_seals_v3 '
                'WHERE admission_id=? AND batch_index=?',(aid,transition['batch_index'])).fetchone()
            if stored is None or tuple(stored)!=transition['batch_seal']['row']:raise ValueError('actual native batch seal postimage differs')
        if kind=='abort' and after['abort']!=(_typed_sql_row(transition['abort_row'][:-1]),):
            raise ValueError('actual native abort postimage differs')
        _assert_actual_allocation_reservation(host,guards,bindings,owner,state_row,generation)
        _source20_owners_unchanged(source20_owners);_require_worker_context(host,guards['runtime_scope'])
        conn.commit();begun=False;return aid
    except BaseException as error:
        primary=error
        if begun:db._rollback_transaction_preserving(conn,error,'actual native controller transition')
        raise
    finally:
        try:reservation.close()
        except BaseException:
            if primary is None:raise

def _retain_actual_native_sequence_v2(plan,source,guards,source20_owners,stream,raw,choice,prefix_proof):
    """Actual complete-N admission, bounded work batches and durable resume."""
    import inspect
    from core import database as db
    from core import futrend_allocation_sql_v3 as sql
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    from trading.allocation_replay_basis_v1 import (prepare_source_plan20_basis_data,iter_prefix_sequence_handles_data,NodeReader)
    from trading.futrend_cash_batch_plan import digest
    from trading.funding_allocation_v3_r1 import authority_flags
    from trading.native_training_qualification import _origin
    parent,proof=_origin('core.futrend_allocation_sql_v3','retain_futrend_source20_event_db')
    frame=inspect.currentframe().f_back
    try:
        if (frame is None or frame.f_code is not parent.__code__ or frame.f_globals is not parent.__globals__
                or not proof.matches(parent) or any(frame.f_locals.get(key) is not value for key,value in
                    dict(plan=plan,source=source,guards=guards,source20_owners=source20_owners,stream=stream,
                        raw=raw,choice=choice,prefix_proof=prefix_proof).items())):
            raise ValueError('actual original complete native controller parent required')
    finally:del frame
    sql._actual_prefix_worker_binding_data(plan,guards,source20_owners)
    if source['header'].get('header_abi_version')!=2 or source['source_facts']['funding'].get('schema_version')!=3:
        raise ValueError('explicit versioned complete native source required')
    conn=db.get_connection();source_key=digest(source);h=source['header'];scope=digest(h['scope'])
    def take(aid):
        begun=False
        try:
            conn.execute('BEGIN');begun=True;value=_capture_native_metadata_db(conn,source,guards,aid)
            conn.commit();begun=False;return value
        except BaseException as error:
            if begun:db._rollback_transaction_preserving(conn,error,'actual native controller metadata')
            raise
    def result(status,**extra):
        return dict(status=status,plan_sha256=source_key,publication_ready=False,authority_flags=authority_flags(),**extra)
    if choice['mode']=='resume_retained':
        return result('source20_resume_actual_selection',source_plan=choice['source_plan'])
    admission=choice.get('admission');aid=None if admission is None else admission['admission_id']
    if choice['mode']=='new':
        scan=_prepare_actual_native_scan_data(plan,source,guards,source20_owners,stream)
        package=prepare_source_plan20_basis_data(source,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
        sql._stage_source20_worker_node_data(plan,package['nodes'],guards)
        batch=_prepare_native_workbatch_data(source,scan,scan_from=0,batch_index=0,lookup=_ActualPrefixSequenceNodeLookup(conn))
        workplan=(source_key,scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],
            guards['expected_claim_sha256'],guards['expected_carrier_sha256'],guards['expected_bookings_sha256'],
            guards['expected_events_sha256'],scan['initial_inventory_sha256'],scan['native_sequence_root'],batch['work_count'])
        data=dict(plan_row=sql._prepare_source20_plan_row_data(source,package['manifest'],actual_claim_sha256=guards['expected_claim_sha256']),
            selection=choice['selection'],workplan=workplan)
        prior=raw['replay_head']['admission'];prior_id=None if not prior else prior[0][1]
        before=take(prior_id)
        if (before['claim']!=raw['shared']['claim'] or before['selection']!=raw['replay_head']['selections'][:1]
                or before['admission']!=raw['replay_head']['admission']):
            raise ValueError('actual native admission selection changed during complete scan')
        transition=dict(kind='admit',prior_admission_id=prior_id,scan=scan,batch=batch,admission_data=data)
        new_id=_commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition)
        return result('source20_native_batch_admitted_data_only',admission_id=new_id,batch_index=0)
    if aid is None:raise ValueError('actual selected native admission absent')
    before=take(aid);info=before['native_batch']
    if info is None:
        # Genuine old admissions remain on their original path. A new source
        # does not turn their old membership rows into global ordinals.
        if choice['mode']=='supersede_required':
            conn.execute('BEGIN')
            try:raw['inventory']=sql._capture_source20_inventory_raw(conn,scope_sha256=scope,position_id=h['position_id']);conn.commit()
            except BaseException as error:
                db._rollback_transaction_preserving(conn,error,'actual legacy admission inventory');raise
            sql._abort_actual_source20_admission(plan,source,guards,source20_owners,None,raw=raw,choice=choice,prefix_proof=prefix_proof)
            return result('source20_superseded_retry')
        return result('source20_resume_actual_selection',source_plan=choice.get('source_plan',source))
    seq=dict(zip(SEQUENCE_COLUMNS,info['sequence']));funding=source['source_facts']['funding']['native_sequence']
    if seq['native_sequence_root']!=funding['sequence_root'] or seq['native_count']!=funding['event_count']:
        raise ValueError('actual selected native inventory differs from retained source')
    effective=_effective_native_head_epoch(info)
    need_comparison=before['head_epoch']!=effective or choice['mode']=='supersede_required'
    if need_comparison:
        current_scan=_prepare_actual_native_scan_data(plan,source,guards,source20_owners,stream)
        expected=_expected_native_inventory_sha256(source,info,conn);before=take(aid)
        if before['head_epoch']!=current_scan['head_epoch']:raise ValueError('actual native comparison changed; retry')
        comparison=(aid,current_scan['head_epoch'],expected,current_scan['initial_inventory_sha256'],current_scan['assessment_root'],current_scan['coverage_root'])
        if expected==current_scan['initial_inventory_sha256'] and choice['mode']!='supersede_required':
            transition=dict(kind='rebind',admission_id=aid,comparison=comparison)
            _commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition)
            return result('source20_native_heads_rebound_retry')
        if choice.get('completed'):
            # A completed admission remains immutable history. Genuine later
            # Head changes require a fresh selected admission, never its abort.
            package=prepare_source_plan20_basis_data(source,prefix_lookup=_ActualPrefixSequenceNodeLookup(conn))
            sql._stage_source20_worker_node_data(plan,package['nodes'],guards)
            scan=current_scan
            batch=_prepare_native_workbatch_data(source,scan,scan_from=0,batch_index=0,lookup=_ActualPrefixSequenceNodeLookup(conn))
            previous=choice['head']['selection_revision']
            selection=(scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],
                previous+1,source_key,prefix_proof[3],None,previous)
            workplan=(source_key,scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],
                guards['expected_claim_sha256'],guards['expected_carrier_sha256'],guards['expected_bookings_sha256'],
                guards['expected_events_sha256'],scan['initial_inventory_sha256'],scan['native_sequence_root'],batch['work_count'])
            data=dict(plan_row=sql._prepare_source20_plan_row_data(source,package['manifest'],actual_claim_sha256=guards['expected_claim_sha256']),
                selection=selection,workplan=workplan)
            before=take(aid)
            transition=dict(kind='admit',prior_admission_id=aid,scan=scan,batch=batch,admission_data=data)
            new_id=_commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition)
            return result('source20_native_batch_admitted_data_only',admission_id=new_id,batch_index=0)
        work=choice['workplan'];head=choice['head'];last=-1 if info['last_delta_epoch'] is None else info['last_delta_epoch'][0]
        version=admission['prefix_fingerprint_version'];prefix_sha=prefix_proof[1] if version==2 else prefix_proof[2]
        abort=(work['plan_sha256'],scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],
            head['selection_revision'],work['claim_sha256'],guards['expected_claim_sha256'],guards['expected_carrier_sha256'],
            guards['expected_bookings_sha256'],guards['expected_events_sha256'],current_scan['initial_inventory_sha256'],
            stream['epoch'],stream['schema_cookie'],last,version,prefix_sha,aid,2)
        transition=dict(kind='abort',admission_id=aid,comparison=comparison,abort_row=abort)
        _commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition)
        return result('source20_superseded_retry')
    if choice.get('completed'):return result('source20_complete_data_only')
    batch_row=info['batch']
    if batch_row is None:raise ValueError('actual native workbatch absent')
    if choice.get('pending_item') is not None:
        return result('source20_resume_actual_selection',source_plan=source)
    if info['seal'] is None:
        batch_seal=_prepare_actual_native_batch_seal_data(plan,source,guards,source20_owners,stream,before)
        transition=dict(kind='seal_batch',admission_id=aid,batch_index=batch_row[1],batch_seal=batch_seal)
        _commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition)
        return result('source20_native_batch_complete_retry',batch_index=batch_row[1])
    if batch_row[3]<seq['native_count']:
        scan=dict(native_sequence_root=seq['native_sequence_root'],native_count=seq['native_count'],head_epoch=before['head_epoch'],
            assessment_root=seq['assessment_root'],initial_inventory_sha256=seq['initial_inventory_sha256'])
        batch=_prepare_native_workbatch_data(source,scan,scan_from=batch_row[3],batch_index=batch_row[1]+1,
            lookup=_ActualPrefixSequenceNodeLookup(conn))
        transition=dict(kind='batch',admission_id=aid,batch=batch)
        _commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition)
        return result('source20_native_batch_admitted_data_only',batch_index=batch['batch_index'])
    current_scan=_prepare_actual_native_scan_data(plan,source,guards,source20_owners,stream)
    if current_scan['head_epoch']!=effective:raise ValueError('actual final native head inventory changed; retry')
    expected=_expected_native_inventory_sha256(source,info,conn)
    if current_scan['initial_inventory_sha256']!=expected:raise ValueError('actual final native inventory differs from genuine own deltas')
    for handle in iter_prefix_sequence_handles_data(current_scan['assessment_root'],seq['native_count'],_ActualPrefixSequenceNodeLookup(conn)):
        if NodeReader(_ActualPrefixSequenceNodeLookup(conn)).value(handle)['reason_mask']:
            raise ValueError('actual complete native source still requires original DATA work')
    work=choice['workplan'];completion=(source_key,scope,h['entry_id'],h['position_id'],h['physical_revision'],h['base_carrier_revision'],
        work['claim_sha256'],work['carrier_sha256'],work['bookings_sha256'],work['events_sha256'],work['initial_headset_sha256'],
        current_scan['initial_inventory_sha256'],seq['native_sequence_root'],aid)
    before=take(aid);transition=dict(kind='complete',admission_id=aid,head_epoch=current_scan['head_epoch'],completion_row=completion,
        comparison=(aid,current_scan['head_epoch'],expected,current_scan['initial_inventory_sha256'],current_scan['assessment_root'],current_scan['coverage_root']))
    _commit_native_transition(plan,source,guards,source20_owners,stream,prefix_proof,before,transition)
    return result('source20_complete_data_only')
