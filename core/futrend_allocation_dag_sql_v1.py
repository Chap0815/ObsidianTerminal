"""Schema20 replay DAG staging. No money, receipt, ACK or source authority.

Draft only: this module must not be wired into runtime until the independently
reviewed DATA/node ABI, provenance links and bounded worker are complete.
"""
import inspect

NODE_TABLES = ('futrend_replay_nodes_v1', 'futrend_replay_edges_v1',
    'futrend_replay_node_seals_v1')
GROWTH_TABLES = ('futrend_replay_events_v1','futrend_allocation_plans_v4',
    'futrend_allocation_plan_events_v4','futrend_allocation_native_memberships_v4','futrend_allocation_selections_v4',
    'futrend_native_payment_inputs_v4','futrend_native_legacy_suppressions_v4','futrend_allocation_revisions_v4',
    'futrend_allocation_components_v4','futrend_allocation_v19_backfills_v1',
    'futrend_allocation_v19_input_backfills_v1','futrend_allocation_head_domains_v1',
    'futrend_allocation_admissions_v1','futrend_allocation_prefix_rebindings_v1',
    'futrend_allocation_prefix_stage_ops_v2','futrend_allocation_prefix_stage_plans_v2',
    'futrend_allocation_prefix_stage_descriptors_v2','futrend_allocation_prefix_stage_completions_v2',
    'futrend_prefix_sequence_event_index_v2','futrend_prefix_sequence_event_index_seals_v2','futrend_prefix_sequence_batch_memberships_v2',
    'futrend_allocation_source_workplans_v4',
    'futrend_allocation_source_workitems_v4','futrend_allocation_source_delta_v4',
    'futrend_allocation_source_completion_v4','futrend_allocation_source_aborts_v1')
TABLES = NODE_TABLES + GROWTH_TABLES + ('futrend_allocation_prefix_epochs_v1','futrend_allocation_prefix_plan_dependencies_v1',
    'futrend_allocation_head_epochs_v2','futrend_allocation_native_sequences_v2',
    'futrend_allocation_native_workbatches_v2','futrend_allocation_native_batch_seals_v3','futrend_allocation_native_delta_epochs_v2',
    'futrend_allocation_native_head_comparisons_v2','futrend_allocation_native_head_rebindings_v2','futrend_open_prefix_snapshots_v2',
    'futrend_allocation_original_result_seals_v2','futrend_allocation_native_coverage_seals_v3','futrend_allocation_native_abort_comparisons_v3')


def _validate_schema20_constants():
    """Reject changed defining tuples before constructing or comparing schema."""
    nodes=('futrend_replay_nodes_v1','futrend_replay_edges_v1','futrend_replay_node_seals_v1')
    growth=('futrend_replay_events_v1','futrend_allocation_plans_v4','futrend_allocation_plan_events_v4',
        'futrend_allocation_native_memberships_v4','futrend_allocation_selections_v4',
        'futrend_native_payment_inputs_v4','futrend_native_legacy_suppressions_v4','futrend_allocation_revisions_v4',
        'futrend_allocation_components_v4','futrend_allocation_v19_backfills_v1',
        'futrend_allocation_v19_input_backfills_v1','futrend_allocation_head_domains_v1',
        'futrend_allocation_admissions_v1','futrend_allocation_prefix_rebindings_v1',
        'futrend_allocation_prefix_stage_ops_v2','futrend_allocation_prefix_stage_plans_v2',
        'futrend_allocation_prefix_stage_descriptors_v2','futrend_allocation_prefix_stage_completions_v2',
        'futrend_prefix_sequence_event_index_v2','futrend_prefix_sequence_event_index_seals_v2','futrend_prefix_sequence_batch_memberships_v2',
        'futrend_allocation_source_workplans_v4','futrend_allocation_source_workitems_v4',
        'futrend_allocation_source_delta_v4','futrend_allocation_source_completion_v4',
        'futrend_allocation_source_aborts_v1')
    fences=('futrend_v19_selection_after_v20_fence','futrend_v19_input_after_v20_fence',
        'futrend_v19_revision_after_v20_fence','futrend_v19_suppression_after_v20_fence',
        'futrend_v19_component_after_v20_fence')
    for actual,expected in ((NODE_TABLES,nodes),(GROWTH_TABLES,growth),
            (TABLES,nodes+growth+('futrend_allocation_prefix_epochs_v1','futrend_allocation_prefix_plan_dependencies_v1',
    'futrend_allocation_head_epochs_v2','futrend_allocation_native_sequences_v2',
    'futrend_allocation_native_workbatches_v2','futrend_allocation_native_batch_seals_v3','futrend_allocation_native_delta_epochs_v2',
    'futrend_allocation_native_head_comparisons_v2','futrend_allocation_native_head_rebindings_v2','futrend_open_prefix_snapshots_v2',
    'futrend_allocation_original_result_seals_v2','futrend_allocation_native_coverage_seals_v3','futrend_allocation_native_abort_comparisons_v3')),(V19_FENCE_NAMES,fences)):
        if type(actual) is not tuple or any(type(item) is not str for item in actual) or actual!=expected:
            raise ValueError('actual closed schema20 constants differ')
    return True


def _create_node_schema(conn):
    _validate_schema20_constants()
    if not conn.in_transaction:
        raise ValueError('schema20 requires the original migration transaction')
    conn.execute("""CREATE TABLE futrend_replay_nodes_v1 (
        node_sha256 TEXT PRIMARY KEY NOT NULL
            CHECK(typeof(node_sha256)='text' AND length(node_sha256)=64
                AND node_sha256 NOT GLOB '*[^0-9a-f]*'),
        node_body BLOB NOT NULL CHECK(typeof(node_body)='blob' AND length(node_body) BETWEEN 1 AND 16777216),
        child_count INTEGER NOT NULL CHECK(typeof(child_count)='integer' AND child_count BETWEEN 0 AND 128))""")
    conn.execute("""CREATE TABLE futrend_replay_edges_v1 (
        parent_sha256 TEXT NOT NULL REFERENCES futrend_replay_nodes_v1(node_sha256),
        child_slot INTEGER NOT NULL CHECK(typeof(child_slot)='integer' AND child_slot BETWEEN 0 AND 127),
        child_sha256 TEXT NOT NULL REFERENCES futrend_replay_nodes_v1(node_sha256),
        PRIMARY KEY(parent_sha256,child_slot))""")
    conn.execute("""CREATE TABLE futrend_replay_node_seals_v1 (
        node_sha256 TEXT PRIMARY KEY NOT NULL REFERENCES futrend_replay_nodes_v1(node_sha256))""")
    conn.execute("""CREATE TRIGGER futrend_replay_edge_no_append_after_seal
        BEFORE INSERT ON futrend_replay_edges_v1 WHEN EXISTS (
            SELECT 1 FROM futrend_replay_node_seals_v1 WHERE node_sha256=NEW.parent_sha256)
        BEGIN SELECT RAISE(ABORT,'sealed replay node cannot acquire new edges'); END""")
    conn.execute("""CREATE TRIGGER futrend_replay_node_seal_requires_children
        BEFORE INSERT ON futrend_replay_node_seals_v1
        WHEN NOT EXISTS (SELECT 1 FROM futrend_replay_nodes_v1 n WHERE n.node_sha256=NEW.node_sha256
            AND n.child_count=(SELECT COUNT(*) FROM futrend_replay_edges_v1 e WHERE e.parent_sha256=n.node_sha256)
            AND NOT EXISTS (SELECT 1 FROM futrend_replay_edges_v1 e WHERE e.parent_sha256=n.node_sha256
                AND NOT EXISTS (SELECT 1 FROM futrend_replay_node_seals_v1 s WHERE s.node_sha256=e.child_sha256)))
        BEGIN SELECT RAISE(ABORT,'replay node children are missing or unsealed'); END""")
    for table in NODE_TABLES:
        for op in ('UPDATE','DELETE'):
            conn.execute(f"""CREATE TRIGGER {table}_no_{op.lower()} BEFORE {op} ON {table}
                BEGIN SELECT RAISE(ABORT,'immutable replay staging'); END""")
    conn.execute("""CREATE TABLE futrend_prefix_sequence_event_index_v2 (
        sequence_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        event_id TEXT NOT NULL CHECK(typeof(event_id)='text' AND length(CAST(event_id AS BLOB)) BETWEEN 1 AND 20),
        ordinal INTEGER NOT NULL CHECK(typeof(ordinal)='integer' AND ordinal>=0),
        record_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        PRIMARY KEY(sequence_root,event_id),UNIQUE(sequence_root,ordinal))""")
    conn.execute("""CREATE TRIGGER futrend_prefix_sequence_index_no_replace BEFORE INSERT
        ON futrend_prefix_sequence_event_index_v2 WHEN EXISTS (
            SELECT 1 FROM futrend_prefix_sequence_event_index_v2 i WHERE i.sequence_root=NEW.sequence_root
                AND (i.event_id=NEW.event_id OR i.ordinal=NEW.ordinal))
        BEGIN SELECT RAISE(ABORT,'actual event index identities are immutable before seal'); END""")
    conn.execute("""CREATE TABLE futrend_prefix_sequence_batch_memberships_v2 (
        sequence_root TEXT NOT NULL,batch_sha256 TEXT NOT NULL CHECK(typeof(batch_sha256)='text' AND length(batch_sha256)=64),
        event_id TEXT NOT NULL,PRIMARY KEY(sequence_root,batch_sha256,event_id),UNIQUE(sequence_root,event_id),
        FOREIGN KEY(sequence_root,event_id) REFERENCES futrend_prefix_sequence_event_index_v2(sequence_root,event_id))""")
    conn.execute("""CREATE TRIGGER futrend_prefix_sequence_batch_no_replace BEFORE INSERT ON futrend_prefix_sequence_batch_memberships_v2
        WHEN EXISTS (SELECT 1 FROM futrend_prefix_sequence_batch_memberships_v2 i
            WHERE i.sequence_root=NEW.sequence_root AND i.event_id=NEW.event_id)
        BEGIN SELECT RAISE(ABORT,'actual event batch membership is immutable'); END""")
    for operation in ('UPDATE','DELETE'):
        conn.execute('CREATE TRIGGER futrend_prefix_sequence_batch_no_'+operation.lower()+' BEFORE '+operation+
            " ON futrend_prefix_sequence_batch_memberships_v2 BEGIN SELECT RAISE(ABORT,'immutable event batch membership'); END")
    conn.execute("""CREATE TABLE futrend_prefix_sequence_event_index_seals_v2 (
        sequence_root TEXT PRIMARY KEY NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        event_count INTEGER NOT NULL CHECK(typeof(event_count)='integer' AND event_count>=0))""")
    conn.execute("""CREATE TRIGGER futrend_prefix_sequence_index_complete BEFORE INSERT
        ON futrend_prefix_sequence_event_index_seals_v2 WHEN
        NEW.event_count!=(SELECT COUNT(*) FROM futrend_prefix_sequence_event_index_v2 i WHERE i.sequence_root=NEW.sequence_root)
        OR (NEW.event_count>0 AND ((SELECT MIN(ordinal) FROM futrend_prefix_sequence_event_index_v2 i WHERE i.sequence_root=NEW.sequence_root)!=0
            OR (SELECT MAX(ordinal) FROM futrend_prefix_sequence_event_index_v2 i WHERE i.sequence_root=NEW.sequence_root)!=NEW.event_count-1))
        BEGIN SELECT RAISE(ABORT,'complete actual event index closure required'); END""")
    conn.execute("""CREATE TRIGGER futrend_prefix_sequence_index_no_append BEFORE INSERT
        ON futrend_prefix_sequence_event_index_v2 WHEN EXISTS (
            SELECT 1 FROM futrend_prefix_sequence_event_index_seals_v2 s WHERE s.sequence_root=NEW.sequence_root)
        BEGIN SELECT RAISE(ABORT,'sealed actual event index cannot grow'); END""")
    for table in ('futrend_prefix_sequence_event_index_v2','futrend_prefix_sequence_event_index_seals_v2'):
        for operation in ('UPDATE','DELETE'):
            conn.execute('CREATE TRIGGER '+table+'_no_'+operation.lower()+' BEFORE '+operation+' ON '+table+
                " BEGIN SELECT RAISE(ABORT,'immutable actual sequence index'); END")



def _create_growth_schema(conn):
    """New-only replay roots, immutable V19 backfill and V19/V20 continuity."""
    _validate_schema20_constants()
    if not conn.in_transaction:
        raise ValueError('schema20 requires the original migration transaction')
    conn.execute("""CREATE TABLE "futrend_replay_events_v1" (
        event_record_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(event_record_sha256)=64),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 64),
        position_id TEXT NOT NULL CHECK(length(position_id) BETWEEN 1 AND 20),
        native_event_id TEXT NOT NULL CHECK(length(native_event_id) BETWEEN 1 AND 20),
        native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0 AND (native_index_version=2 OR native_index<=499)),
        native_index_version INTEGER NOT NULL DEFAULT 1 CHECK(typeof(native_index_version)='integer' AND native_index_version IN (1,2)),
        basis_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        native_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        payment_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        request_root TEXT REFERENCES futrend_replay_node_seals_v1(node_sha256),
        resolution_root TEXT REFERENCES futrend_replay_node_seals_v1(node_sha256),
        legacy_root TEXT REFERENCES futrend_replay_node_seals_v1(node_sha256),
        context_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        source_funding_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        native_index_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        event_body BLOB NOT NULL CHECK(typeof(event_body)='blob' AND length(event_body) BETWEEN 1 AND 262144),
        UNIQUE(event_record_sha256,scope_sha256,entry_id,position_id,native_event_id))""")
    conn.execute("""CREATE TABLE futrend_allocation_plans_v4 (
        plan_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(plan_sha256)=64),
        source_plan_version INTEGER NOT NULL CHECK(typeof(source_plan_version)='integer' AND source_plan_version IN (3,20)),
        legacy_original_plan_sha256 TEXT REFERENCES futrend_allocation_plans_v3(plan_sha256),
        semantic_sha256 TEXT NOT NULL CHECK(length(semantic_sha256)=64),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 64),
        position_id TEXT NOT NULL CHECK(length(position_id) BETWEEN 1 AND 20),
        physical_revision INTEGER NOT NULL CHECK(typeof(physical_revision)='integer' AND physical_revision>0),
        base_carrier_revision INTEGER NOT NULL CHECK(typeof(base_carrier_revision)='integer' AND base_carrier_revision>=physical_revision),
        physical_set_sha256 TEXT NOT NULL CHECK(length(physical_set_sha256)=64),
        claim_sha256 TEXT NOT NULL CHECK(length(claim_sha256)=64),
        bookings_sha256 TEXT NOT NULL CHECK(length(bookings_sha256)=64),
        events_sha256 TEXT NOT NULL CHECK(length(events_sha256)=64),
        header_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        basis_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        funding_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        native_index_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        legacy_prefix_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        source_facts_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        publication_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        replay_policy_root TEXT REFERENCES futrend_replay_node_seals_v1(node_sha256),
        manifest_body BLOB NOT NULL CHECK(typeof(manifest_body)='blob' AND length(manifest_body) BETWEEN 1 AND 262144),
        CHECK((source_plan_version=20 AND legacy_original_plan_sha256 IS NULL AND replay_policy_root IS NOT NULL)
            OR (source_plan_version=3 AND legacy_original_plan_sha256 IS NOT NULL AND replay_policy_root IS NULL)),
        UNIQUE(plan_sha256,scope_sha256,entry_id,position_id),
        UNIQUE(plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision))""")
    conn.execute("""CREATE TABLE "futrend_allocation_plan_events_v4" (
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        scope_sha256 TEXT NOT NULL, entry_id TEXT NOT NULL, position_id TEXT NOT NULL,
        native_event_id TEXT NOT NULL, event_record_sha256 TEXT NOT NULL,
        native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0 AND (native_index_version=2 OR native_index<=499)),
        native_index_version INTEGER NOT NULL DEFAULT 1 CHECK(typeof(native_index_version)='integer' AND native_index_version IN (1,2)),
        native_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        PRIMARY KEY(plan_sha256,native_event_id),
        UNIQUE(plan_sha256,native_index),
        UNIQUE(plan_sha256,native_index,native_event_id,event_record_sha256),
        UNIQUE(plan_sha256,native_event_id,event_record_sha256),
        UNIQUE(plan_sha256,scope_sha256,position_id,native_event_id,event_record_sha256),
        FOREIGN KEY(plan_sha256,scope_sha256,entry_id,position_id)
            REFERENCES futrend_allocation_plans_v4(plan_sha256,scope_sha256,entry_id,position_id),
        FOREIGN KEY(event_record_sha256,scope_sha256,entry_id,position_id,native_event_id)
            REFERENCES futrend_replay_events_v1(event_record_sha256,scope_sha256,entry_id,position_id,native_event_id),
        FOREIGN KEY(plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root)
            REFERENCES futrend_allocation_native_memberships_v4(plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root))""")
    conn.execute("""CREATE TABLE "futrend_allocation_native_memberships_v4" (
        plan_sha256 TEXT NOT NULL, scope_sha256 TEXT NOT NULL, entry_id TEXT NOT NULL, position_id TEXT NOT NULL,
        native_event_id TEXT NOT NULL, native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0 AND (native_index_version=2 OR native_index<=499)),
        native_index_version INTEGER NOT NULL DEFAULT 1 CHECK(typeof(native_index_version)='integer' AND native_index_version IN (1,2)),
        native_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        PRIMARY KEY(plan_sha256,native_event_id), UNIQUE(plan_sha256,native_index),
        UNIQUE(plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root),
        FOREIGN KEY(plan_sha256,scope_sha256,entry_id,position_id)
            REFERENCES futrend_allocation_plans_v4(plan_sha256,scope_sha256,entry_id,position_id))""")
    conn.execute("""CREATE TABLE futrend_allocation_selections_v4 (
        scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL,base_carrier_revision INTEGER NOT NULL,
        selection_revision INTEGER NOT NULL CHECK(typeof(selection_revision)='integer' AND selection_revision>0),
        plan_sha256 TEXT NOT NULL,
        legacy_plan_sha256 TEXT REFERENCES futrend_cash_batch_plans_v1(plan_sha256),
        previous_v19_revision INTEGER,previous_v20_revision INTEGER,
        CHECK((selection_revision=1 AND previous_v19_revision IS NULL AND previous_v20_revision IS NULL)
            OR (selection_revision>1 AND ((previous_v19_revision IS NOT NULL AND previous_v19_revision=selection_revision-1 AND previous_v20_revision IS NULL)
                OR (previous_v20_revision IS NOT NULL AND previous_v20_revision=selection_revision-1 AND previous_v19_revision IS NULL)))),
        PRIMARY KEY(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision),
        FOREIGN KEY(plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision)
            REFERENCES futrend_allocation_plans_v4(plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision),
        FOREIGN KEY(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,previous_v19_revision)
            REFERENCES futrend_allocation_selections_v3(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision),
        FOREIGN KEY(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,previous_v20_revision)
            REFERENCES futrend_allocation_selections_v4(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision))""")
    conn.execute("""CREATE TABLE futrend_native_payment_inputs_v4 (
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        position_id TEXT NOT NULL CHECK(length(position_id) BETWEEN 1 AND 20),
        native_event_id TEXT NOT NULL CHECK(length(native_event_id) BETWEEN 1 AND 20),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 64),
        settle_time_ms INTEGER NOT NULL CHECK(typeof(settle_time_ms)='integer' AND settle_time_ms>0),
        settlement_economic_day TEXT NOT NULL CHECK(length(settlement_economic_day)=10),
        signed_cost_num TEXT NOT NULL CHECK(typeof(signed_cost_num)='text' AND length(signed_cost_num) BETWEEN 1 AND 1024),
        signed_cost_den TEXT NOT NULL CHECK(typeof(signed_cost_den)='text' AND length(signed_cost_den) BETWEEN 1 AND 1024),
        native_payment_sha256 TEXT NOT NULL CHECK(length(native_payment_sha256)=64),
        first_plan_sha256 TEXT NOT NULL,
        legacy_event_record_id INTEGER REFERENCES futrend_position_cash_events_v1(committed_record_id),
        input_state TEXT NOT NULL CHECK(input_state IN ('exact_unprojected','legacy_suppressed')),
        scalar_basis TEXT NOT NULL CHECK(scalar_basis='ccxt_decoded_normalized_no_wire_witness'),
        source_witness_state TEXT NOT NULL CHECK(source_witness_state='absent'),
        admission_id INTEGER NOT NULL REFERENCES futrend_allocation_admissions_v1(admission_id),
        CHECK((input_state='exact_unprojected' AND legacy_event_record_id IS NULL) OR
              (input_state='legacy_suppressed' AND typeof(legacy_event_record_id)='integer' AND legacy_event_record_id>0)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(first_plan_sha256,scope_sha256,entry_id,position_id)
            REFERENCES futrend_allocation_plans_v4(plan_sha256,scope_sha256,entry_id,position_id),
        FOREIGN KEY(first_plan_sha256,native_event_id)
            REFERENCES futrend_allocation_native_memberships_v4(plan_sha256,native_event_id))""")
    conn.execute("""CREATE TRIGGER futrend_v20_input_no_v19_shadow
        BEFORE INSERT ON futrend_native_payment_inputs_v4 WHEN EXISTS (
            SELECT 1 FROM futrend_native_payment_inputs_v3 p WHERE p.scope_sha256=NEW.scope_sha256
                AND p.position_id=NEW.position_id AND p.native_event_id=NEW.native_event_id)
        BEGIN SELECT RAISE(ABORT,'actual original V19 input already exists'); END""")
    conn.execute("""CREATE TABLE futrend_native_legacy_suppressions_v4 (
        scope_sha256 TEXT NOT NULL, position_id TEXT NOT NULL, native_event_id TEXT NOT NULL,
        legacy_event_record_id INTEGER NOT NULL REFERENCES futrend_position_cash_events_v1(committed_record_id),
        legacy_payload_sha256 TEXT NOT NULL CHECK(length(legacy_payload_sha256)=64),
        first_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        legacy_input_event_id TEXT, new_input_event_id TEXT,
        admission_id INTEGER NOT NULL REFERENCES futrend_allocation_admissions_v1(admission_id),
        CHECK((legacy_input_event_id IS NOT NULL AND legacy_input_event_id=native_event_id AND new_input_event_id IS NULL)
            OR (new_input_event_id IS NOT NULL AND new_input_event_id=native_event_id AND legacy_input_event_id IS NULL)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(scope_sha256,position_id,legacy_input_event_id)
            REFERENCES futrend_native_payment_inputs_v3(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(scope_sha256,position_id,new_input_event_id)
            REFERENCES futrend_native_payment_inputs_v4(scope_sha256,position_id,native_event_id))""")
    conn.execute("""CREATE TRIGGER futrend_v20_suppression_no_v19_shadow
        BEFORE INSERT ON futrend_native_legacy_suppressions_v4 WHEN EXISTS (
            SELECT 1 FROM futrend_native_legacy_suppressions_v3 p WHERE p.scope_sha256=NEW.scope_sha256
                AND p.position_id=NEW.position_id AND p.native_event_id=NEW.native_event_id)
        BEGIN SELECT RAISE(ABORT,'actual original V19 suppression already exists'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_revisions_v4 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
        previous_v19_revision INTEGER,previous_v20_revision INTEGER,previous_resolution_sha256 TEXT,
        legacy_input_event_id TEXT,new_input_event_id TEXT,
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        event_record_sha256 TEXT NOT NULL REFERENCES futrend_replay_events_v1(event_record_sha256),
        claim_sha256 TEXT NOT NULL,resolution_status TEXT NOT NULL,resolution_sha256 TEXT NOT NULL,
        semantic_sha256 TEXT NOT NULL,unresolved_num TEXT NOT NULL,unresolved_den TEXT NOT NULL,
        admission_id INTEGER NOT NULL REFERENCES futrend_allocation_admissions_v1(admission_id),
        CHECK((revision=1 AND previous_v19_revision IS NULL AND previous_v20_revision IS NULL AND previous_resolution_sha256 IS NULL)
            OR (revision>1 AND previous_resolution_sha256 IS NOT NULL
                AND typeof(previous_resolution_sha256)='text' AND length(previous_resolution_sha256)=64 AND
                ((previous_v19_revision IS NOT NULL AND previous_v19_revision=revision-1 AND previous_v20_revision IS NULL)
                 OR (previous_v20_revision IS NOT NULL AND previous_v20_revision=revision-1 AND previous_v19_revision IS NULL)))),
        CHECK((legacy_input_event_id IS NOT NULL AND legacy_input_event_id=native_event_id AND new_input_event_id IS NULL)
            OR (new_input_event_id IS NOT NULL AND new_input_event_id=native_event_id AND legacy_input_event_id IS NULL)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(plan_sha256,scope_sha256,position_id,native_event_id,event_record_sha256)
            REFERENCES futrend_allocation_plan_events_v4(plan_sha256,scope_sha256,position_id,native_event_id,event_record_sha256),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,previous_v19_revision)
            REFERENCES futrend_allocation_revisions_v3(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,previous_v20_revision)
            REFERENCES futrend_allocation_revisions_v4(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,legacy_input_event_id)
            REFERENCES futrend_native_payment_inputs_v3(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(scope_sha256,position_id,new_input_event_id)
            REFERENCES futrend_native_payment_inputs_v4(scope_sha256,position_id,native_event_id))""")
    conn.execute("""CREATE TABLE futrend_allocation_components_v4 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
        consumer_id TEXT NOT NULL CHECK(length(CAST(consumer_id AS BLOB)) BETWEEN 1 AND 256),
        consumer_kind TEXT NOT NULL CHECK(consumer_kind IN ('trade','open')),
        exact_cost_num TEXT,exact_cost_den TEXT,
        component_body BLOB NOT NULL CHECK(typeof(component_body)='blob' AND length(component_body) BETWEEN 1 AND 16384),
        CHECK((exact_cost_num IS NULL AND exact_cost_den IS NULL) OR
            (typeof(exact_cost_num)='text' AND typeof(exact_cost_den)='text' AND
                length(exact_cost_num) BETWEEN 1 AND 1024 AND length(exact_cost_den) BETWEEN 1 AND 1024)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id,revision,consumer_id),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,revision)
            REFERENCES futrend_allocation_revisions_v4(scope_sha256,position_id,native_event_id,revision))""")
    conn.execute("""CREATE TABLE futrend_allocation_v19_backfills_v1 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        revision INTEGER NOT NULL,entry_id TEXT NOT NULL,
        old_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v3(plan_sha256),
        result_sha256 TEXT NOT NULL CHECK(length(result_sha256)=64),
        source_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        event_record_sha256 TEXT NOT NULL REFERENCES futrend_replay_events_v1(event_record_sha256),
        PRIMARY KEY(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,revision)
            REFERENCES futrend_allocation_revisions_v3(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(event_record_sha256,scope_sha256,entry_id,position_id,native_event_id)
            REFERENCES futrend_replay_events_v1(event_record_sha256,scope_sha256,entry_id,position_id,native_event_id),
        FOREIGN KEY(source_plan_sha256,native_event_id,event_record_sha256)
            REFERENCES futrend_allocation_plan_events_v4(plan_sha256,native_event_id,event_record_sha256))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_v19_backfill_requires_actual_head
        BEFORE INSERT ON futrend_allocation_v19_backfills_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_revisions_v3 r WHERE r.scope_sha256=NEW.scope_sha256
                AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id
                AND r.revision=NEW.revision AND r.plan_sha256=NEW.old_plan_sha256
                AND r.resolution_sha256=NEW.result_sha256
                AND EXISTS (SELECT 1 FROM futrend_allocation_plans_v3 p
                    WHERE p.plan_sha256=r.plan_sha256 AND p.scope_sha256=NEW.scope_sha256
                        AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id)
                AND EXISTS (SELECT 1 FROM futrend_allocation_plans_v4 a
                    WHERE a.plan_sha256=NEW.source_plan_sha256 AND a.source_plan_version=3
                        AND a.legacy_original_plan_sha256=r.plan_sha256 AND a.scope_sha256=NEW.scope_sha256
                        AND a.entry_id=NEW.entry_id AND a.position_id=NEW.position_id))
        BEGIN SELECT RAISE(ABORT,'backfill must reference its actual original revision and plan'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_v19_input_backfills_v1 (
        scope_sha256 TEXT NOT NULL, position_id TEXT NOT NULL, native_event_id TEXT NOT NULL,
        entry_id TEXT NOT NULL, old_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v3(plan_sha256),
        source_plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        event_record_sha256 TEXT NOT NULL REFERENCES futrend_replay_events_v1(event_record_sha256),
        PRIMARY KEY(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(scope_sha256,position_id,native_event_id)
            REFERENCES futrend_native_payment_inputs_v3(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(event_record_sha256,scope_sha256,entry_id,position_id,native_event_id)
            REFERENCES futrend_replay_events_v1(event_record_sha256,scope_sha256,entry_id,position_id,native_event_id),
        FOREIGN KEY(source_plan_sha256,native_event_id,event_record_sha256)
            REFERENCES futrend_allocation_plan_events_v4(plan_sha256,native_event_id,event_record_sha256))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_v19_input_backfill_requires_actual_input
        BEFORE INSERT ON futrend_allocation_v19_input_backfills_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_native_payment_inputs_v3 i JOIN futrend_allocation_plans_v4 p
                ON p.plan_sha256=NEW.source_plan_sha256 WHERE i.scope_sha256=NEW.scope_sha256
                AND i.position_id=NEW.position_id AND i.native_event_id=NEW.native_event_id
                AND i.entry_id=NEW.entry_id AND i.first_plan_sha256=NEW.old_plan_sha256
                AND p.source_plan_version=3 AND p.legacy_original_plan_sha256=i.first_plan_sha256
                AND p.scope_sha256=i.scope_sha256 AND p.entry_id=i.entry_id AND p.position_id=i.position_id)
        BEGIN SELECT RAISE(ABORT,'backfill must reference actual original V19 input and first plan'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_head_domains_v1 (
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        head_version INTEGER NOT NULL CHECK(typeof(head_version)='integer' AND head_version IN (3,20)),
        head_revision INTEGER NOT NULL CHECK(typeof(head_revision)='integer' AND head_revision>0),
        v19_revision INTEGER,v20_revision INTEGER,
        input_version INTEGER NOT NULL CHECK(typeof(input_version)='integer' AND input_version IN (3,20)),
        v19_input_event_id TEXT,v20_input_event_id TEXT,
        resolution_sha256 TEXT NOT NULL CHECK(length(resolution_sha256)=64),
        domain_sha256 TEXT NOT NULL CHECK(length(domain_sha256)=64),
        domain_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        common_domain_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        event_domain_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        CHECK((head_version=3 AND v19_revision IS NOT NULL AND v19_revision=head_revision AND v20_revision IS NULL)
            OR (head_version=20 AND v20_revision IS NOT NULL AND v20_revision=head_revision AND v19_revision IS NULL)),
        CHECK((input_version=3 AND v19_input_event_id IS NOT NULL AND v19_input_event_id=native_event_id AND v20_input_event_id IS NULL)
            OR (input_version=20 AND v20_input_event_id IS NOT NULL AND v20_input_event_id=native_event_id AND v19_input_event_id IS NULL)),
        PRIMARY KEY(scope_sha256,position_id,native_event_id,head_version,head_revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,v19_revision)
            REFERENCES futrend_allocation_revisions_v3(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,v20_revision)
            REFERENCES futrend_allocation_revisions_v4(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,v19_input_event_id)
            REFERENCES futrend_native_payment_inputs_v3(scope_sha256,position_id,native_event_id),
        FOREIGN KEY(scope_sha256,position_id,v20_input_event_id)
            REFERENCES futrend_native_payment_inputs_v4(scope_sha256,position_id,native_event_id))""")
    # The source body is content-addressed once. Each actual selection has its
    # own immutable Claim/State admission and generated SQL identity.
    conn.execute("""CREATE TABLE futrend_allocation_admissions_v1 (
        admission_id INTEGER PRIMARY KEY CHECK(admission_id>0),
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL,base_carrier_revision INTEGER NOT NULL,selection_revision INTEGER NOT NULL,
        claim_sha256 TEXT NOT NULL CHECK(typeof(claim_sha256)='text' AND length(claim_sha256)=64),
        carrier_sha256 TEXT NOT NULL CHECK(typeof(carrier_sha256)='text' AND length(carrier_sha256)=64),
        bookings_sha256 TEXT NOT NULL CHECK(typeof(bookings_sha256)='text' AND length(bookings_sha256)=64),
        events_sha256 TEXT NOT NULL CHECK(typeof(events_sha256)='text' AND length(events_sha256)=64),
        initial_headset_sha256 TEXT NOT NULL CHECK(typeof(initial_headset_sha256)='text' AND length(initial_headset_sha256)=64),
        prefix_epoch INTEGER NOT NULL CHECK(typeof(prefix_epoch)='integer' AND prefix_epoch>0),
        schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=0),
        prefix_fingerprint_version INTEGER NOT NULL CHECK(typeof(prefix_fingerprint_version)='integer' AND prefix_fingerprint_version IN (1,2)),
        prefix_fingerprint_sha256 TEXT NOT NULL CHECK(typeof(prefix_fingerprint_sha256)='text'
            AND length(prefix_fingerprint_sha256)=64 AND prefix_fingerprint_sha256 NOT GLOB '*[^0-9a-f]*'),
        prefix_stage_operation_id INTEGER,
        CHECK((prefix_fingerprint_version=1 AND prefix_stage_operation_id IS NULL)
            OR (prefix_fingerprint_version=2 AND typeof(prefix_stage_operation_id)='integer' AND prefix_stage_operation_id>0)),
        UNIQUE(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision),
        UNIQUE(admission_id,plan_sha256),
        FOREIGN KEY(prefix_stage_operation_id,prefix_fingerprint_sha256)
            REFERENCES futrend_allocation_prefix_stage_completions_v2(operation_id,prefix_root),
        FOREIGN KEY(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision)
            REFERENCES futrend_allocation_selections_v4(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_admission_no_replace
        BEFORE INSERT ON futrend_allocation_admissions_v1 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_admissions_v1 a WHERE a.admission_id=NEW.admission_id
                OR (a.scope_sha256=NEW.scope_sha256 AND a.entry_id=NEW.entry_id AND a.position_id=NEW.position_id
                    AND a.physical_revision=NEW.physical_revision AND a.base_carrier_revision=NEW.base_carrier_revision
                    AND a.selection_revision=NEW.selection_revision))
        BEGIN SELECT RAISE(ABORT,'actual source20 admission is immutable'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_admission_actual_selection
        BEFORE INSERT ON futrend_allocation_admissions_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_selections_v4 s JOIN futrend_allocation_plans_v4 p
                ON p.plan_sha256=s.plan_sha256 AND p.source_plan_version=20
                    AND p.scope_sha256=s.scope_sha256 AND p.entry_id=s.entry_id AND p.position_id=s.position_id
                    AND p.physical_revision=s.physical_revision AND p.base_carrier_revision=s.base_carrier_revision
            WHERE s.plan_sha256=NEW.plan_sha256
                AND s.scope_sha256=NEW.scope_sha256 AND s.entry_id=NEW.entry_id
                AND s.position_id=NEW.position_id AND s.physical_revision=NEW.physical_revision
                AND s.base_carrier_revision=NEW.base_carrier_revision AND s.selection_revision=NEW.selection_revision
                AND (NEW.prefix_fingerprint_version=1 OR EXISTS (
                    SELECT 1 FROM futrend_allocation_prefix_stage_completions_v2 c
                    JOIN futrend_allocation_prefix_stage_ops_v2 o ON o.operation_id=c.operation_id
                    WHERE c.operation_id=NEW.prefix_stage_operation_id AND c.prefix_root=NEW.prefix_fingerprint_sha256
                        AND o.scope_sha256=NEW.scope_sha256 AND o.entry_id=NEW.entry_id AND o.position_id=NEW.position_id
                        AND o.physical_revision=NEW.physical_revision AND o.base_carrier_revision=NEW.base_carrier_revision
                        AND o.source_sha256=NEW.plan_sha256 AND o.claim_sha256=NEW.claim_sha256
                        AND o.prefix_epoch=NEW.prefix_epoch AND o.schema_cookie=NEW.schema_cookie)))
        BEGIN SELECT RAISE(ABORT,'actual source20 admission selection required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_prefix_rebindings_v1 (
        admission_id INTEGER NOT NULL REFERENCES futrend_allocation_admissions_v1(admission_id),
        prefix_epoch INTEGER NOT NULL CHECK(typeof(prefix_epoch)='integer' AND prefix_epoch>0),
        schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=0),
        prefix_fingerprint_sha256 TEXT NOT NULL CHECK(typeof(prefix_fingerprint_sha256)='text'
            AND length(prefix_fingerprint_sha256)=64 AND prefix_fingerprint_sha256 NOT GLOB '*[^0-9a-f]*'),
        PRIMARY KEY(admission_id,prefix_epoch))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_prefix_rebind_actual
        BEFORE INSERT ON futrend_allocation_prefix_rebindings_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_admissions_v1 a JOIN futrend_allocation_prefix_epochs_v1 e
                ON e.entry_id=a.entry_id AND e.scope_sha256=a.scope_sha256 AND e.position_id=a.position_id AND e.venue='mexc'
            WHERE a.admission_id=NEW.admission_id AND NEW.prefix_epoch>a.prefix_epoch
                AND e.revision=NEW.prefix_epoch AND NEW.prefix_fingerprint_sha256=a.prefix_fingerprint_sha256
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_aborts_v1 x WHERE x.admission_id=a.admission_id)
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_completion_v4 x WHERE x.admission_id=a.admission_id))
        BEGIN SELECT RAISE(ABORT,'actual unchanged Source20 prefix required'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_prefix_rebind_no_replace
        BEFORE INSERT ON futrend_allocation_prefix_rebindings_v1 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_prefix_rebindings_v1 x
                WHERE x.admission_id=NEW.admission_id AND x.prefix_epoch=NEW.prefix_epoch)
        BEGIN SELECT RAISE(ABORT,'immutable Source20 prefix rebind'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_prefix_stage_ops_v2 (
        operation_id INTEGER PRIMARY KEY CHECK(operation_id>0),
        scope_sha256 TEXT NOT NULL CHECK(typeof(scope_sha256)='text' AND length(scope_sha256)=64 AND scope_sha256 NOT GLOB '*[^0-9a-f]*'),
        entry_id TEXT NOT NULL CHECK(typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 256),
        position_id TEXT NOT NULL CHECK(typeof(position_id)='text' AND length(CAST(position_id AS BLOB)) BETWEEN 1 AND 20),
        venue TEXT NOT NULL CHECK(venue='mexc'),
        physical_revision INTEGER NOT NULL CHECK(typeof(physical_revision)='integer' AND physical_revision>0),
        base_carrier_revision INTEGER NOT NULL CHECK(typeof(base_carrier_revision)='integer' AND base_carrier_revision>=physical_revision),
        source_sha256 TEXT NOT NULL CHECK(typeof(source_sha256)='text' AND length(source_sha256)=64 AND source_sha256 NOT GLOB '*[^0-9a-f]*'),
        claim_sha256 TEXT NOT NULL CHECK(typeof(claim_sha256)='text' AND length(claim_sha256)=64 AND claim_sha256 NOT GLOB '*[^0-9a-f]*'),
        state_generation INTEGER NOT NULL CHECK(typeof(state_generation)='integer' AND state_generation>=0),
        prefix_epoch INTEGER NOT NULL CHECK(typeof(prefix_epoch)='integer' AND prefix_epoch>0),
        schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=0))""")
    conn.execute("""CREATE TABLE futrend_allocation_prefix_stage_plans_v2 (
        operation_id INTEGER NOT NULL REFERENCES futrend_allocation_prefix_stage_ops_v2(operation_id),
        plan_sha256 TEXT NOT NULL REFERENCES futrend_cash_batch_plans_v1(plan_sha256),
        summary_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        PRIMARY KEY(operation_id,plan_sha256))""")
    conn.execute("""CREATE TABLE futrend_allocation_prefix_stage_descriptors_v2 (
        operation_id INTEGER NOT NULL REFERENCES futrend_allocation_prefix_stage_ops_v2(operation_id),
        batch_sha256 TEXT NOT NULL REFERENCES futrend_cash_batch_descriptors_v1(batch_sha256),
        plan_sha256 TEXT NOT NULL,descriptor_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        PRIMARY KEY(operation_id,batch_sha256),
        FOREIGN KEY(operation_id,plan_sha256) REFERENCES futrend_allocation_prefix_stage_plans_v2(operation_id,plan_sha256))""")
    conn.execute("""CREATE TRIGGER futrend_prefix_stage_descriptor_actual_plan
        BEFORE INSERT ON futrend_allocation_prefix_stage_descriptors_v2 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_cash_batch_descriptors_v1 d
            WHERE d.batch_sha256=NEW.batch_sha256 AND d.plan_sha256=NEW.plan_sha256)
        BEGIN SELECT RAISE(ABORT,'actual original descriptor/plan edge required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_prefix_stage_completions_v2 (
        operation_id INTEGER PRIMARY KEY REFERENCES futrend_allocation_prefix_stage_ops_v2(operation_id),
        prefix_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        base_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        plan_sequence_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        descriptor_sequence_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        plan_count INTEGER NOT NULL CHECK(typeof(plan_count)='integer' AND plan_count>=0),
        descriptor_count INTEGER NOT NULL CHECK(typeof(descriptor_count)='integer' AND descriptor_count>=0),
        legacy_v1_sha256 TEXT NOT NULL CHECK(typeof(legacy_v1_sha256)='text' AND length(legacy_v1_sha256)=64
            AND legacy_v1_sha256 NOT GLOB '*[^0-9a-f]*'),
        legacy_orphan_plan_sha256 TEXT REFERENCES futrend_cash_batch_plans_v1(plan_sha256),
        UNIQUE(operation_id,prefix_root))""")
    conn.execute("""CREATE TRIGGER futrend_prefix_stage_completion_exact_counts
        BEFORE INSERT ON futrend_allocation_prefix_stage_completions_v2 WHEN
            NEW.plan_count!=(SELECT COUNT(*) FROM futrend_allocation_prefix_stage_plans_v2 p WHERE p.operation_id=NEW.operation_id)
            OR NEW.descriptor_count!=(SELECT COUNT(*) FROM futrend_allocation_prefix_stage_descriptors_v2 d WHERE d.operation_id=NEW.operation_id)
        BEGIN SELECT RAISE(ABORT,'actual complete prefix stage counts required'); END""")
    for table,keys in (
            ('futrend_allocation_prefix_stage_ops_v2','operation_id'),
            ('futrend_allocation_prefix_stage_plans_v2','operation_id,plan_sha256'),
            ('futrend_allocation_prefix_stage_descriptors_v2','operation_id,batch_sha256'),
            ('futrend_allocation_prefix_stage_completions_v2','operation_id')):
        predicate=' AND '.join('x.'+key+'=NEW.'+key for key in keys.split(','))
        conn.execute(f"""CREATE TRIGGER {table}_no_replace BEFORE INSERT ON {table}
            WHEN EXISTS (SELECT 1 FROM {table} x WHERE {predicate})
            BEGIN SELECT RAISE(ABORT,'immutable Source20 prefix staging'); END""")
    for table in ('futrend_allocation_prefix_stage_plans_v2','futrend_allocation_prefix_stage_descriptors_v2'):
        conn.execute(f"""CREATE TRIGGER {table}_no_append_after_completion BEFORE INSERT ON {table}
            WHEN EXISTS (SELECT 1 FROM futrend_allocation_prefix_stage_completions_v2 c
                WHERE c.operation_id=NEW.operation_id)
            BEGIN SELECT RAISE(ABORT,'completed Source20 prefix stage is sealed'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_source_workplans_v4 (
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL,base_carrier_revision INTEGER NOT NULL,
        claim_sha256 TEXT NOT NULL CHECK(length(claim_sha256)=64),
        carrier_sha256 TEXT NOT NULL CHECK(length(carrier_sha256)=64),
        bookings_sha256 TEXT NOT NULL CHECK(length(bookings_sha256)=64),
        events_sha256 TEXT NOT NULL CHECK(length(events_sha256)=64),
        initial_headset_sha256 TEXT NOT NULL CHECK(length(initial_headset_sha256)=64),
        native_index_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        work_count INTEGER NOT NULL CHECK(typeof(work_count)='integer' AND work_count BETWEEN 0 AND 500),
        admission_id INTEGER PRIMARY KEY REFERENCES futrend_allocation_admissions_v1(admission_id),
        UNIQUE(admission_id,plan_sha256,scope_sha256,entry_id,position_id),
        FOREIGN KEY(plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision)
            REFERENCES futrend_allocation_plans_v4(plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision))""")
    conn.execute("""CREATE TABLE "futrend_allocation_source_workitems_v4" (
        plan_sha256 TEXT NOT NULL,scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
        native_event_id TEXT NOT NULL,native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0 AND (native_index_version=2 OR native_index<=499)),
        native_index_version INTEGER NOT NULL DEFAULT 1 CHECK(typeof(native_index_version)='integer' AND native_index_version IN (1,2)),
        native_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        expected_head_version INTEGER NOT NULL CHECK(typeof(expected_head_version)='integer' AND expected_head_version IN (0,3,20)),
        expected_head_revision INTEGER,expected_result_sha256 TEXT,
        reason_mask INTEGER NOT NULL CHECK(typeof(reason_mask)='integer' AND reason_mask BETWEEN 1 AND 63),
        work_ordinal INTEGER NOT NULL CHECK(typeof(work_ordinal)='integer' AND work_ordinal BETWEEN 0 AND 499),
        native_batch_index INTEGER NOT NULL DEFAULT 0 CHECK(typeof(native_batch_index)='integer' AND native_batch_index>=0 AND (native_index_version=2 OR native_batch_index=0)),
        admission_id INTEGER NOT NULL,
        CHECK((expected_head_version=0 AND expected_head_revision IS NULL AND expected_result_sha256 IS NULL)
            OR (expected_head_version IN (3,20) AND typeof(expected_head_revision)='integer' AND expected_head_revision>0
                AND typeof(expected_result_sha256)='text' AND length(expected_result_sha256)=64)),
        PRIMARY KEY(admission_id,native_index), UNIQUE(admission_id,native_event_id), UNIQUE(admission_id,native_batch_index,work_ordinal),
        UNIQUE(admission_id,plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root),
        FOREIGN KEY(admission_id,plan_sha256,scope_sha256,entry_id,position_id)
            REFERENCES futrend_allocation_source_workplans_v4(admission_id,plan_sha256,scope_sha256,entry_id,position_id),
        FOREIGN KEY(plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root)
            REFERENCES futrend_allocation_native_memberships_v4(plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_workitems_no_append_after_count
        BEFORE INSERT ON futrend_allocation_source_workitems_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_source_workplans_v4 w WHERE w.admission_id=NEW.admission_id AND w.plan_sha256=NEW.plan_sha256
                AND ((NEW.native_index_version=1 AND NEW.native_batch_index=0
                    AND NEW.work_ordinal<w.work_count AND NEW.work_ordinal=1+COALESCE(
                        (SELECT MAX(i.work_ordinal) FROM futrend_allocation_source_workitems_v4 i
                            WHERE i.admission_id=w.admission_id AND i.native_batch_index=0),-1))
                  OR (NEW.native_index_version=2 AND EXISTS (
                    SELECT 1 FROM futrend_allocation_native_workbatches_v2 b
                    WHERE b.admission_id=w.admission_id AND b.batch_index=NEW.native_batch_index
                      AND NEW.native_index>=b.scan_from AND NEW.native_index<b.scan_to
                      AND NEW.work_ordinal<b.work_count AND NEW.work_ordinal=1+COALESCE(
                        (SELECT MAX(i.work_ordinal) FROM futrend_allocation_source_workitems_v4 i
                            WHERE i.admission_id=b.admission_id AND i.native_batch_index=b.batch_index),-1)
                      AND NOT EXISTS (SELECT 1 FROM futrend_allocation_native_batch_seals_v3 z
                        WHERE z.admission_id=b.admission_id AND z.batch_index=b.batch_index)))))
        BEGIN SELECT RAISE(ABORT,'source20 worklist ordinal is invalid or already complete'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_workitem_actual_head
        BEFORE INSERT ON futrend_allocation_source_workitems_v4 WHEN NOT (
            (NEW.expected_head_version=0 AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r
                WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id)
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r
                    WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id))
            OR (NEW.expected_head_version=3 AND EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r
                WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id
                    AND r.revision=NEW.expected_head_revision AND r.resolution_sha256=NEW.expected_result_sha256)
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r WHERE r.scope_sha256=NEW.scope_sha256
                    AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id AND r.revision>NEW.expected_head_revision)
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r WHERE r.scope_sha256=NEW.scope_sha256
                    AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id))
            OR (NEW.expected_head_version=20 AND EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r
                WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id
                    AND r.revision=NEW.expected_head_revision AND r.resolution_sha256=NEW.expected_result_sha256)
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r WHERE r.scope_sha256=NEW.scope_sha256
                    AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id AND r.revision>NEW.expected_head_revision)
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r WHERE r.scope_sha256=NEW.scope_sha256
                    AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id AND r.revision>=NEW.expected_head_revision)))
        BEGIN SELECT RAISE(ABORT,'actual latest original event head differs from workitem'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_workplan_actual_source
        BEFORE INSERT ON futrend_allocation_source_workplans_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_plans_v4 p JOIN futrend_allocation_admissions_v1 a ON a.plan_sha256=p.plan_sha256
                WHERE a.admission_id=NEW.admission_id AND p.plan_sha256=NEW.plan_sha256 AND p.source_plan_version=20
                AND p.scope_sha256=NEW.scope_sha256 AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id
                AND p.physical_revision=NEW.physical_revision AND p.base_carrier_revision=NEW.base_carrier_revision
                AND a.claim_sha256=NEW.claim_sha256 AND a.carrier_sha256=NEW.carrier_sha256
                AND a.bookings_sha256=NEW.bookings_sha256 AND a.events_sha256=NEW.events_sha256
                AND a.initial_headset_sha256=NEW.initial_headset_sha256 AND p.native_index_root=NEW.native_index_root)
        BEGIN SELECT RAISE(ABORT,'actual selected source20 workplan differs'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_source_delta_v4 (
        plan_sha256 TEXT NOT NULL, native_index INTEGER NOT NULL, scope_sha256 TEXT NOT NULL,
        position_id TEXT NOT NULL, native_event_id TEXT NOT NULL, native_root TEXT NOT NULL,
        completed_v19_revision INTEGER, completed_v20_revision INTEGER,
        legacy_cash_record_id INTEGER REFERENCES futrend_position_cash_events_v1(committed_record_id),
        disposition TEXT NOT NULL CHECK(disposition IN ('new_head_data_only','historical_head_not_requalified','legacy_suppressed')),
        admission_id INTEGER NOT NULL,
        CHECK((completed_v19_revision IS NOT NULL AND completed_v20_revision IS NULL AND legacy_cash_record_id IS NULL
                AND disposition='historical_head_not_requalified')
            OR (completed_v19_revision IS NULL AND completed_v20_revision IS NOT NULL AND legacy_cash_record_id IS NULL
                AND disposition IN ('new_head_data_only','historical_head_not_requalified'))
            OR (completed_v19_revision IS NULL AND completed_v20_revision IS NULL AND legacy_cash_record_id IS NOT NULL
                AND disposition='legacy_suppressed')),
        PRIMARY KEY(admission_id,native_index),
        FOREIGN KEY(admission_id,plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root)
            REFERENCES futrend_allocation_source_workitems_v4(admission_id,plan_sha256,native_index,scope_sha256,position_id,native_event_id,native_root),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,completed_v19_revision)
            REFERENCES futrend_allocation_revisions_v3(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,completed_v20_revision)
            REFERENCES futrend_allocation_revisions_v4(scope_sha256,position_id,native_event_id,revision))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_source_delta_ordered
        BEFORE INSERT ON futrend_allocation_source_delta_v4 WHEN
            COALESCE((SELECT MAX(i.native_index) FROM futrend_allocation_source_workitems_v4 i
                WHERE i.admission_id=NEW.admission_id AND i.native_index<NEW.native_index),-1)
            != COALESCE((SELECT MAX(d.native_index) FROM futrend_allocation_source_delta_v4 d
                WHERE d.admission_id=NEW.admission_id),-1)
        BEGIN SELECT RAISE(ABORT,'actual preceding source20 workitem delta required'); END""")
    conn.execute("""CREATE TRIGGER futrend_v20_input_requires_workitem
        BEFORE INSERT ON futrend_native_payment_inputs_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_source_workitems_v4 i WHERE i.admission_id=NEW.admission_id AND i.plan_sha256=NEW.first_plan_sha256
                AND i.scope_sha256=NEW.scope_sha256 AND i.entry_id=NEW.entry_id
                AND i.position_id=NEW.position_id AND i.native_event_id=NEW.native_event_id)
        BEGIN SELECT RAISE(ABORT,'actual source20 native input workitem required'); END""")
    conn.execute("""CREATE TRIGGER futrend_v20_suppression_requires_workitem
        BEFORE INSERT ON futrend_native_legacy_suppressions_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_source_workitems_v4 i WHERE i.admission_id=NEW.admission_id AND i.plan_sha256=NEW.first_plan_sha256
                AND i.scope_sha256=NEW.scope_sha256 AND i.position_id=NEW.position_id AND i.native_event_id=NEW.native_event_id)
        BEGIN SELECT RAISE(ABORT,'actual source20 suppression workitem required'); END""")
    conn.execute("""CREATE TRIGGER futrend_v20_revision_requires_workitem
        BEFORE INSERT ON futrend_allocation_revisions_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_source_workitems_v4 i WHERE i.admission_id=NEW.admission_id AND i.plan_sha256=NEW.plan_sha256
                AND i.scope_sha256=NEW.scope_sha256 AND i.position_id=NEW.position_id AND i.native_event_id=NEW.native_event_id)
        BEGIN SELECT RAISE(ABORT,'actual source20 revision workitem required'); END""")
    conn.execute("""CREATE TRIGGER futrend_v20_revision_actual_admission_claim
        BEFORE INSERT ON futrend_allocation_revisions_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_admissions_v1 a
            WHERE a.admission_id=NEW.admission_id AND a.plan_sha256=NEW.plan_sha256
                AND a.scope_sha256=NEW.scope_sha256 AND a.position_id=NEW.position_id
                AND a.claim_sha256=NEW.claim_sha256)
        BEGIN SELECT RAISE(ABORT,'actual source20 admission Claim required'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_progress_actual_legacy
        BEFORE INSERT ON futrend_allocation_source_delta_v4 WHEN NEW.legacy_cash_record_id IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM futrend_position_cash_events_v1 e
                WHERE e.committed_record_id=NEW.legacy_cash_record_id AND e.scope_sha256=NEW.scope_sha256
                    AND e.position_id=NEW.position_id AND e.event_id=NEW.native_event_id
                    AND (EXISTS (SELECT 1 FROM futrend_native_legacy_suppressions_v3 s WHERE
                        s.scope_sha256=NEW.scope_sha256 AND s.position_id=NEW.position_id
                        AND s.native_event_id=NEW.native_event_id AND s.legacy_event_record_id=e.committed_record_id)
                    OR EXISTS (SELECT 1 FROM futrend_native_legacy_suppressions_v4 s WHERE
                        s.scope_sha256=NEW.scope_sha256 AND s.position_id=NEW.position_id
                        AND s.native_event_id=NEW.native_event_id AND s.legacy_event_record_id=e.committed_record_id)))
        BEGIN SELECT RAISE(ABORT,'actual original cash event and suppression required'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_progress_requires_selection
        BEFORE INSERT ON futrend_allocation_source_delta_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_admissions_v1 s WHERE s.admission_id=NEW.admission_id AND s.plan_sha256=NEW.plan_sha256
                AND s.scope_sha256=NEW.scope_sha256 AND s.position_id=NEW.position_id)
        BEGIN SELECT RAISE(ABORT,'actual selected source20 plan required'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_progress_actual_head
        BEFORE INSERT ON futrend_allocation_source_delta_v4 WHEN
            (NEW.disposition='new_head_data_only' AND NOT EXISTS (
                SELECT 1 FROM futrend_allocation_revisions_v4 r WHERE r.scope_sha256=NEW.scope_sha256
                    AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id
                    AND r.revision=NEW.completed_v20_revision AND r.plan_sha256=NEW.plan_sha256 AND r.admission_id=NEW.admission_id))
            OR (NEW.disposition IN ('new_head_data_only','historical_head_not_requalified') AND (
                EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r WHERE r.scope_sha256=NEW.scope_sha256
                    AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id
                    AND r.revision>COALESCE(NEW.completed_v19_revision,NEW.completed_v20_revision))
                OR EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r WHERE r.scope_sha256=NEW.scope_sha256
                    AND r.position_id=NEW.position_id AND r.native_event_id=NEW.native_event_id
                    AND r.revision>COALESCE(NEW.completed_v19_revision,NEW.completed_v20_revision))))
        BEGIN SELECT RAISE(ABORT,'actual latest original allocation head required'); END""")
    conn.execute("""CREATE TABLE futrend_allocation_source_completion_v4 (
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        scope_sha256 TEXT NOT NULL, entry_id TEXT NOT NULL, position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL, base_carrier_revision INTEGER NOT NULL,
        claim_sha256 TEXT NOT NULL CHECK(length(claim_sha256)=64),
        carrier_sha256 TEXT NOT NULL CHECK(length(carrier_sha256)=64),
        bookings_sha256 TEXT NOT NULL CHECK(length(bookings_sha256)=64),
        events_sha256 TEXT NOT NULL CHECK(length(events_sha256)=64),
        initial_headset_sha256 TEXT NOT NULL CHECK(length(initial_headset_sha256)=64),
        actual_headset_sha256 TEXT NOT NULL CHECK(length(actual_headset_sha256)=64),
        native_index_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        admission_id INTEGER PRIMARY KEY REFERENCES futrend_allocation_admissions_v1(admission_id),
        FOREIGN KEY(plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision)
            REFERENCES futrend_allocation_plans_v4(plan_sha256,scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision))""")
    # An abort is immutable DATA about an actually superseded unfinished
    # selection. Its current Claim, State, epoch and complete head preimages
    # are independently captured and compared by the original writer actor.
    conn.execute("""CREATE TABLE "futrend_allocation_source_aborts_v1" (
        plan_sha256 TEXT NOT NULL REFERENCES futrend_allocation_plans_v4(plan_sha256),
        scope_sha256 TEXT NOT NULL,entry_id TEXT NOT NULL,position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL,base_carrier_revision INTEGER NOT NULL,selection_revision INTEGER NOT NULL,
        old_claim_sha256 TEXT NOT NULL CHECK(length(old_claim_sha256)=64),
        current_claim_sha256 TEXT NOT NULL CHECK(length(current_claim_sha256)=64),
        current_carrier_sha256 TEXT NOT NULL CHECK(length(current_carrier_sha256)=64),
        current_bookings_sha256 TEXT NOT NULL CHECK(length(current_bookings_sha256)=64),
        current_events_sha256 TEXT NOT NULL CHECK(length(current_events_sha256)=64),
        actual_headset_sha256 TEXT NOT NULL CHECK(length(actual_headset_sha256)=64),
        prefix_epoch INTEGER NOT NULL CHECK(typeof(prefix_epoch)='integer' AND prefix_epoch>0),
        schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=0),
        last_delta_index INTEGER NOT NULL CHECK(typeof(last_delta_index)='integer' AND last_delta_index>=-1 AND (native_index_version=2 OR last_delta_index<=499)),
        native_index_version INTEGER NOT NULL DEFAULT 1 CHECK(typeof(native_index_version)='integer' AND native_index_version IN (1,2)),
        prefix_fingerprint_version INTEGER NOT NULL CHECK(prefix_fingerprint_version IN (1,2)),
        prefix_fingerprint_sha256 TEXT NOT NULL CHECK(typeof(prefix_fingerprint_sha256)='text'
            AND length(prefix_fingerprint_sha256)=64 AND prefix_fingerprint_sha256 NOT GLOB '*[^0-9a-f]*'),
        admission_id INTEGER PRIMARY KEY REFERENCES futrend_allocation_admissions_v1(admission_id),
        CHECK(typeof(plan_sha256)='text' AND length(plan_sha256)=64
            AND typeof(scope_sha256)='text' AND length(scope_sha256)=64
            AND typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 64
            AND typeof(position_id)='text' AND length(CAST(position_id AS BLOB)) BETWEEN 1 AND 20
            AND typeof(physical_revision)='integer' AND physical_revision>0
            AND typeof(base_carrier_revision)='integer' AND base_carrier_revision>=physical_revision
            AND typeof(selection_revision)='integer' AND selection_revision>0
            AND typeof(old_claim_sha256)='text' AND typeof(current_claim_sha256)='text'
            AND typeof(current_carrier_sha256)='text' AND typeof(current_bookings_sha256)='text'
            AND typeof(current_events_sha256)='text' AND typeof(actual_headset_sha256)='text'),
        FOREIGN KEY(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision)
            REFERENCES futrend_allocation_selections_v4(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,selection_revision))""")
    conn.execute("""CREATE TRIGGER futrend_allocation_abort_actual_unfinished_selection
        BEFORE INSERT ON futrend_allocation_source_aborts_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_selections_v4 s
            JOIN futrend_allocation_admissions_v1 a ON a.plan_sha256=s.plan_sha256 AND a.selection_revision=s.selection_revision AND a.scope_sha256=s.scope_sha256 AND a.entry_id=s.entry_id AND a.position_id=s.position_id AND a.physical_revision=s.physical_revision AND a.base_carrier_revision=s.base_carrier_revision
            JOIN futrend_allocation_source_workplans_v4 w ON w.admission_id=a.admission_id
            WHERE a.admission_id=NEW.admission_id AND s.plan_sha256=NEW.plan_sha256 AND s.scope_sha256=NEW.scope_sha256
                AND s.entry_id=NEW.entry_id AND s.position_id=NEW.position_id
                AND s.physical_revision=NEW.physical_revision AND s.base_carrier_revision=NEW.base_carrier_revision
                AND s.selection_revision=NEW.selection_revision AND w.claim_sha256=NEW.old_claim_sha256
                AND NEW.prefix_fingerprint_version=a.prefix_fingerprint_version
                AND (NEW.prefix_fingerprint_version=1 OR EXISTS (
                    SELECT 1 FROM futrend_allocation_prefix_stage_completions_v2 pc
                    JOIN futrend_allocation_prefix_stage_ops_v2 po ON po.operation_id=pc.operation_id
                    WHERE pc.prefix_root=NEW.prefix_fingerprint_sha256 AND po.scope_sha256=NEW.scope_sha256
                        AND po.entry_id=NEW.entry_id AND po.position_id=NEW.position_id
                        AND po.physical_revision=NEW.physical_revision AND po.base_carrier_revision=NEW.base_carrier_revision
                        AND po.claim_sha256=NEW.current_claim_sha256 AND po.prefix_epoch=NEW.prefix_epoch
                        AND po.schema_cookie=NEW.schema_cookie))
                AND (NEW.current_claim_sha256!=w.claim_sha256 OR NEW.current_carrier_sha256!=w.carrier_sha256
                    OR NEW.current_bookings_sha256!=w.bookings_sha256 OR NEW.current_events_sha256!=w.events_sha256
                    OR NEW.prefix_fingerprint_sha256!=a.prefix_fingerprint_sha256
                    OR (NEW.native_index_version=2 AND EXISTS (
                        SELECT 1 FROM futrend_allocation_native_head_comparisons_v2 c
                        JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=NEW.scope_sha256 AND h.position_id=NEW.position_id
                        WHERE c.admission_id=NEW.admission_id AND c.head_epoch=h.revision
                          AND c.actual_inventory_sha256=NEW.actual_headset_sha256
                          AND c.actual_inventory_sha256!=c.expected_inventory_sha256)))
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_selections_v4 later
                    WHERE later.scope_sha256=s.scope_sha256 AND later.entry_id=s.entry_id
                    AND later.position_id=s.position_id AND later.physical_revision=s.physical_revision
                    AND later.base_carrier_revision=s.base_carrier_revision AND later.selection_revision>s.selection_revision)
                AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_completion_v4 c WHERE c.admission_id=a.admission_id)
                AND NEW.last_delta_index=COALESCE((SELECT MAX(d.native_index) FROM futrend_allocation_source_delta_v4 d
                    WHERE d.admission_id=a.admission_id),-1))
        BEGIN SELECT RAISE(ABORT,'actual unfinished latest source20 selection required'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_abort_no_further_delta
        BEFORE INSERT ON futrend_allocation_source_delta_v4 WHEN EXISTS
            (SELECT 1 FROM futrend_allocation_source_aborts_v1 a WHERE a.admission_id=NEW.admission_id)
        BEGIN SELECT RAISE(ABORT,'aborted source20 selection is sealed'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_abort_no_completion
        BEFORE INSERT ON futrend_allocation_source_completion_v4 WHEN EXISTS
            (SELECT 1 FROM futrend_allocation_source_aborts_v1 a WHERE a.admission_id=NEW.admission_id)
        BEGIN SELECT RAISE(ABORT,'aborted source20 selection cannot complete'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_plan_v4_no_replace
        BEFORE INSERT ON futrend_allocation_plans_v4 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_plans_v4 p WHERE p.plan_sha256=NEW.plan_sha256)
        BEGIN SELECT RAISE(ABORT,'immutable original Source plan'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_selection_v4_no_replace
        BEFORE INSERT ON futrend_allocation_selections_v4 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_selections_v4 p WHERE p.scope_sha256=NEW.scope_sha256
                AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id
                AND p.physical_revision=NEW.physical_revision AND p.base_carrier_revision=NEW.base_carrier_revision
                AND p.selection_revision=NEW.selection_revision)
        BEGIN SELECT RAISE(ABORT,'immutable original Source selection'); END""")
    # SQLite REPLACE can bypass DELETE triggers with recursive_triggers OFF.
    # These checks preserve immutable per-admission lifecycle roots as well.
    for table in ('futrend_allocation_source_workplans_v4','futrend_allocation_source_completion_v4',
            'futrend_allocation_source_aborts_v1'):
        conn.execute(f"""CREATE TRIGGER {table}_no_replace BEFORE INSERT ON {table}
            WHEN EXISTS (SELECT 1 FROM {table} old WHERE old.admission_id=NEW.admission_id)
            BEGIN SELECT RAISE(ABORT,'immutable source20 admission lifecycle root'); END""")
    # Exact historical event evidence must also survive REPLACE with FK checks
    # and recursive triggers disabled; this is an insert fence, not a grant.
    for table,keys in (
            ('futrend_native_payment_inputs_v4',('scope_sha256','position_id','native_event_id')),
            ('futrend_native_legacy_suppressions_v4',('scope_sha256','position_id','native_event_id')),
            ('futrend_allocation_revisions_v4',('scope_sha256','position_id','native_event_id','revision'))):
        where=' AND '.join('old.'+key+'=NEW.'+key for key in keys)
        conn.execute(f"""CREATE TRIGGER {table}_no_replace BEFORE INSERT ON {table}
            WHEN EXISTS (SELECT 1 FROM {table} old WHERE {where})
            BEGIN SELECT RAISE(ABORT,'immutable source20 event evidence'); END""")
    # Abort cannot fence reusable Source bodies; only this actual admission.
    for table in ('futrend_allocation_source_workitems_v4',
            'futrend_native_payment_inputs_v4','futrend_native_legacy_suppressions_v4',
            'futrend_allocation_revisions_v4'):
        conn.execute(f"""CREATE TRIGGER {table}_abort_no_insert
            BEFORE INSERT ON {table} WHEN EXISTS (
                SELECT 1 FROM futrend_allocation_source_aborts_v1 a WHERE a.admission_id=NEW.admission_id)
            BEGIN SELECT RAISE(ABORT,'aborted source20 admission is sealed'); END""")
    conn.execute("""CREATE TRIGGER futrend_v20_component_after_delta_fence
        BEFORE INSERT ON futrend_allocation_components_v4 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_source_delta_v4 d WHERE d.scope_sha256=NEW.scope_sha256
                AND d.position_id=NEW.position_id AND d.native_event_id=NEW.native_event_id
                AND d.completed_v20_revision=NEW.revision)
        BEGIN SELECT RAISE(ABORT,'actual published source20 component set is sealed'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_source_completion_requires_selection
        BEFORE INSERT ON futrend_allocation_source_completion_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_admissions_v1 s WHERE s.admission_id=NEW.admission_id AND s.plan_sha256=NEW.plan_sha256
                AND s.scope_sha256=NEW.scope_sha256 AND s.entry_id=NEW.entry_id
                AND s.position_id=NEW.position_id AND s.physical_revision=NEW.physical_revision
                AND s.base_carrier_revision=NEW.base_carrier_revision)
        BEGIN SELECT RAISE(ABORT,'actual selected source20 completion required'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_source_completion_actual_plan
        BEFORE INSERT ON futrend_allocation_source_completion_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_plans_v4 p WHERE p.plan_sha256=NEW.plan_sha256
                AND p.source_plan_version=20 AND p.scope_sha256=NEW.scope_sha256 AND p.entry_id=NEW.entry_id
                AND p.position_id=NEW.position_id AND p.physical_revision=NEW.physical_revision
                AND p.base_carrier_revision=NEW.base_carrier_revision AND p.bookings_sha256=NEW.bookings_sha256 AND p.events_sha256=NEW.events_sha256
                AND p.native_index_root=NEW.native_index_root
                AND EXISTS (SELECT 1 FROM futrend_allocation_source_workplans_v4 w
                    WHERE w.admission_id=NEW.admission_id AND w.plan_sha256=p.plan_sha256
                    AND w.claim_sha256=NEW.claim_sha256 AND w.carrier_sha256=NEW.carrier_sha256
                    AND w.initial_headset_sha256=NEW.initial_headset_sha256
                    AND CASE WHEN EXISTS (SELECT 1 FROM futrend_allocation_native_sequences_v2 n WHERE n.admission_id=w.admission_id)
                      THEN EXISTS (SELECT 1 FROM futrend_allocation_native_sequences_v2 n
                        JOIN futrend_allocation_native_workbatches_v2 b ON b.admission_id=n.admission_id
                        JOIN futrend_allocation_native_batch_seals_v3 z ON z.admission_id=b.admission_id AND z.batch_index=b.batch_index
                        JOIN futrend_allocation_head_epochs_v2 h ON h.scope_sha256=NEW.scope_sha256 AND h.position_id=NEW.position_id
                        WHERE n.admission_id=w.admission_id AND n.native_sequence_root=NEW.native_index_root
                          AND b.batch_index=(SELECT latest.batch_index FROM futrend_allocation_native_workbatches_v2 latest
                            WHERE latest.admission_id=n.admission_id ORDER BY latest.batch_index DESC LIMIT 1)
                          AND z.scan_to=n.native_count AND z.scan_from=b.scan_from AND z.scan_to=b.scan_to
                          AND z.work_count=b.work_count AND (z.head_epoch_after=h.revision OR EXISTS (
                            SELECT 1 FROM futrend_allocation_native_head_rebindings_v2 r WHERE r.admission_id=n.admission_id
                              AND r.head_epoch=h.revision AND r.head_epoch>z.head_epoch_after))
                          AND EXISTS (SELECT 1 FROM futrend_allocation_native_head_comparisons_v2 c
                            JOIN futrend_allocation_native_coverage_seals_v3 coverage ON coverage.coverage_root=c.coverage_root
                            WHERE c.admission_id=n.admission_id AND c.head_epoch=h.revision
                              AND c.actual_inventory_sha256=NEW.actual_headset_sha256
                              AND c.actual_inventory_sha256=c.expected_inventory_sha256
                              AND coverage.scope_sha256=NEW.scope_sha256 AND coverage.position_id=NEW.position_id
                              AND coverage.native_sequence_root=n.native_sequence_root AND coverage.native_count=n.native_count
                              AND coverage.head_epoch=h.revision))
                      ELSE w.work_count=(SELECT COUNT(*) FROM futrend_allocation_source_workitems_v4 i WHERE i.admission_id=w.admission_id)
                        AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_workitems_v4 i WHERE i.admission_id=w.admission_id
                        AND NOT EXISTS (SELECT 1 FROM futrend_allocation_source_delta_v4 d
                            WHERE d.admission_id=i.admission_id AND d.native_index=i.native_index)) END))
        BEGIN SELECT RAISE(ABORT,'actual original source20 completion plan differs'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_plan_event_shared_roots
        BEFORE INSERT ON futrend_allocation_plan_events_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_plans_v4 p JOIN futrend_replay_events_v1 e
                ON e.event_record_sha256=NEW.event_record_sha256
            WHERE p.plan_sha256=NEW.plan_sha256 AND p.scope_sha256=NEW.scope_sha256
                AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id
                AND e.scope_sha256=p.scope_sha256 AND e.entry_id=p.entry_id AND e.position_id=p.position_id
                AND e.native_event_id=NEW.native_event_id AND e.native_index=NEW.native_index
                AND e.native_root=NEW.native_root AND e.basis_root=p.basis_root
                AND e.source_funding_root=p.funding_root AND e.native_index_root=p.native_index_root)
        BEGIN SELECT RAISE(ABORT,'actual source plan/event subject or roots differ'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_selection_requires_source20
        BEFORE INSERT ON futrend_allocation_selections_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_plans_v4 p WHERE p.plan_sha256=NEW.plan_sha256 AND p.source_plan_version=20)
        BEGIN SELECT RAISE(ABORT,'new selection requires actual source20 plan'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_revision_requires_source20
        BEFORE INSERT ON futrend_allocation_revisions_v4 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_plans_v4 p WHERE p.plan_sha256=NEW.plan_sha256 AND p.source_plan_version=20)
        BEGIN SELECT RAISE(ABORT,'new revision requires actual source20 plan'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_selection_predecessor_legacy
        BEFORE INSERT ON futrend_allocation_selections_v4 WHEN
            (NEW.previous_v19_revision IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM futrend_allocation_selections_v3 p WHERE p.scope_sha256=NEW.scope_sha256
                    AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id
                    AND p.physical_revision=NEW.physical_revision AND p.base_carrier_revision=NEW.base_carrier_revision
                    AND p.selection_revision=NEW.previous_v19_revision AND p.legacy_plan_sha256 IS NEW.legacy_plan_sha256))
            OR (NEW.previous_v20_revision IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM futrend_allocation_selections_v4 p WHERE p.scope_sha256=NEW.scope_sha256
                    AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id
                    AND p.physical_revision=NEW.physical_revision AND p.base_carrier_revision=NEW.base_carrier_revision
                    AND p.selection_revision=NEW.previous_v20_revision AND p.legacy_plan_sha256 IS NEW.legacy_plan_sha256))
        BEGIN SELECT RAISE(ABORT,'actual selection predecessor legacy lineage differs'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_selection_previous_completed
        BEFORE INSERT ON futrend_allocation_selections_v4 WHEN NEW.previous_v20_revision IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM futrend_allocation_selections_v4 p
                WHERE p.scope_sha256=NEW.scope_sha256 AND p.entry_id=NEW.entry_id AND p.position_id=NEW.position_id
                    AND p.physical_revision=NEW.physical_revision AND p.base_carrier_revision=NEW.base_carrier_revision
                    AND p.selection_revision=NEW.previous_v20_revision
                    AND (EXISTS (SELECT 1 FROM futrend_allocation_admissions_v1 q JOIN futrend_allocation_source_completion_v4 c ON c.admission_id=q.admission_id WHERE q.scope_sha256=p.scope_sha256 AND q.entry_id=p.entry_id AND q.position_id=p.position_id AND q.physical_revision=p.physical_revision AND q.base_carrier_revision=p.base_carrier_revision AND q.selection_revision=p.selection_revision)
                        OR EXISTS (SELECT 1 FROM futrend_allocation_admissions_v1 q JOIN futrend_allocation_source_aborts_v1 a ON a.admission_id=q.admission_id WHERE q.scope_sha256=p.scope_sha256 AND q.entry_id=p.entry_id AND q.position_id=p.position_id AND q.physical_revision=p.physical_revision AND q.base_carrier_revision=p.base_carrier_revision AND q.selection_revision=p.selection_revision)))
        BEGIN SELECT RAISE(ABORT,'actual previous source20 workplan is incomplete'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_revision_predecessor_result
        BEFORE INSERT ON futrend_allocation_revisions_v4 WHEN
            (NEW.previous_v19_revision IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM futrend_allocation_revisions_v3 p WHERE p.scope_sha256=NEW.scope_sha256
                    AND p.position_id=NEW.position_id AND p.native_event_id=NEW.native_event_id
                    AND p.revision=NEW.previous_v19_revision AND p.resolution_sha256=NEW.previous_resolution_sha256))
            OR (NEW.previous_v20_revision IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM futrend_allocation_revisions_v4 p WHERE p.scope_sha256=NEW.scope_sha256
                    AND p.position_id=NEW.position_id AND p.native_event_id=NEW.native_event_id
                    AND p.revision=NEW.previous_v20_revision AND p.resolution_sha256=NEW.previous_resolution_sha256))
        BEGIN SELECT RAISE(ABORT,'actual allocation predecessor result differs'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_head_domain_actual_head
        BEFORE INSERT ON futrend_allocation_head_domains_v1 WHEN NOT (
            (NEW.head_version=3 AND EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r
                WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id
                    AND r.native_event_id=NEW.native_event_id AND r.revision=NEW.head_revision
                    AND r.resolution_sha256=NEW.resolution_sha256)
                AND EXISTS (SELECT 1 FROM futrend_allocation_v19_backfills_v1 b
                    WHERE b.scope_sha256=NEW.scope_sha256 AND b.position_id=NEW.position_id
                        AND b.native_event_id=NEW.native_event_id AND b.revision=NEW.head_revision
                        AND b.result_sha256=NEW.resolution_sha256))
            OR (NEW.head_version=20 AND EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 r
                WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id
                    AND r.native_event_id=NEW.native_event_id AND r.revision=NEW.head_revision
                    AND r.resolution_sha256=NEW.resolution_sha256)
                AND EXISTS (SELECT 1 FROM futrend_allocation_source_delta_v4 d
                    WHERE d.scope_sha256=NEW.scope_sha256 AND d.position_id=NEW.position_id
                        AND d.native_event_id=NEW.native_event_id AND d.completed_v20_revision=NEW.head_revision
                        AND d.disposition='new_head_data_only')))
        BEGIN SELECT RAISE(ABORT,'actual original qualified allocation head required'); END""")
    conn.execute("""CREATE TRIGGER futrend_allocation_head_domain_original_input
        BEFORE INSERT ON futrend_allocation_head_domains_v1 WHEN NEW.input_version=3 AND NOT EXISTS (
            SELECT 1 FROM futrend_allocation_v19_input_backfills_v1 b
                WHERE b.scope_sha256=NEW.scope_sha256 AND b.position_id=NEW.position_id
                    AND b.native_event_id=NEW.native_event_id)
        BEGIN SELECT RAISE(ABORT,'actual original V19 input adapter required'); END""")
    for table in GROWTH_TABLES:
        # These exact immutable triggers already belong to _create_node_schema.
        if table in ('futrend_prefix_sequence_event_index_v2','futrend_prefix_sequence_event_index_seals_v2'):
            continue
        for op in ('UPDATE','DELETE'):
            conn.execute(f"""CREATE TRIGGER {table}_no_{op.lower()} BEFORE {op} ON {table}
                BEGIN SELECT RAISE(ABORT,'immutable allocation replay history'); END""")



V19_FENCE_NAMES = (
    'futrend_v19_selection_after_v20_fence','futrend_v19_input_after_v20_fence',
    'futrend_v19_revision_after_v20_fence','futrend_v19_suppression_after_v20_fence',
    'futrend_v19_component_after_v20_fence')


def _create_v19_fences(conn):
    """Exact additive triggers keep concurrently running old writers from forking."""
    _validate_schema20_constants()
    if not conn.in_transaction:raise ValueError('schema20 fence migration transaction required')
    conn.execute("""CREATE TRIGGER futrend_v19_selection_after_v20_fence
        BEFORE INSERT ON futrend_allocation_selections_v3 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_selections_v4 n WHERE n.scope_sha256=NEW.scope_sha256
                AND n.entry_id=NEW.entry_id AND n.position_id=NEW.position_id
                AND n.physical_revision=NEW.physical_revision AND n.base_carrier_revision=NEW.base_carrier_revision)
        BEGIN SELECT RAISE(ABORT,'schema20 owns this actual selection slot'); END""")
    conn.execute("""CREATE TRIGGER futrend_v19_input_after_v20_fence
        BEFORE INSERT ON futrend_native_payment_inputs_v3 WHEN EXISTS (
            SELECT 1 FROM futrend_native_payment_inputs_v4 n WHERE n.scope_sha256=NEW.scope_sha256
                AND n.position_id=NEW.position_id AND n.native_event_id=NEW.native_event_id)
            OR EXISTS (SELECT 1 FROM futrend_allocation_revisions_v4 n WHERE n.scope_sha256=NEW.scope_sha256
                AND n.position_id=NEW.position_id AND n.native_event_id=NEW.native_event_id)
            OR EXISTS (SELECT 1 FROM futrend_allocation_plans_v3 p JOIN futrend_allocation_selections_v4 v
                ON v.scope_sha256=p.scope_sha256 AND v.entry_id=p.entry_id AND v.position_id=p.position_id
                AND v.physical_revision=p.physical_revision AND v.base_carrier_revision=p.base_carrier_revision
                WHERE p.plan_sha256=NEW.first_plan_sha256 AND p.scope_sha256=NEW.scope_sha256 AND p.position_id=NEW.position_id)
        BEGIN SELECT RAISE(ABORT,'schema20 owns this actual native input'); END""")
    conn.execute("""CREATE TRIGGER futrend_v19_revision_after_v20_fence
        BEFORE INSERT ON futrend_allocation_revisions_v3 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_revisions_v4 n WHERE n.scope_sha256=NEW.scope_sha256
                AND n.position_id=NEW.position_id AND n.native_event_id=NEW.native_event_id)
            OR EXISTS (SELECT 1 FROM futrend_allocation_plans_v3 p JOIN futrend_allocation_selections_v4 v
                ON v.scope_sha256=p.scope_sha256 AND v.entry_id=p.entry_id AND v.position_id=p.position_id
                AND v.physical_revision=p.physical_revision AND v.base_carrier_revision=p.base_carrier_revision
                WHERE p.plan_sha256=NEW.plan_sha256 AND p.scope_sha256=NEW.scope_sha256 AND p.position_id=NEW.position_id)
        BEGIN SELECT RAISE(ABORT,'schema20 owns this actual event revision'); END""")
    conn.execute("""CREATE TRIGGER futrend_v19_suppression_after_v20_fence
        BEFORE INSERT ON futrend_native_legacy_suppressions_v3 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_revisions_v4 n WHERE n.scope_sha256=NEW.scope_sha256
                AND n.position_id=NEW.position_id AND n.native_event_id=NEW.native_event_id)
            OR EXISTS (SELECT 1 FROM futrend_native_legacy_suppressions_v4 n WHERE n.scope_sha256=NEW.scope_sha256
                AND n.position_id=NEW.position_id AND n.native_event_id=NEW.native_event_id)
            OR EXISTS (SELECT 1 FROM futrend_allocation_plans_v3 p JOIN futrend_allocation_selections_v4 v
                ON v.scope_sha256=p.scope_sha256 AND v.entry_id=p.entry_id AND v.position_id=p.position_id
                AND v.physical_revision=p.physical_revision AND v.base_carrier_revision=p.base_carrier_revision
                WHERE p.plan_sha256=NEW.first_plan_sha256 AND p.scope_sha256=NEW.scope_sha256 AND p.position_id=NEW.position_id)
        BEGIN SELECT RAISE(ABORT,'schema20 owns this actual suppression subject'); END""")
    conn.execute("""CREATE TRIGGER futrend_v19_component_after_v20_fence
        BEFORE INSERT ON futrend_allocation_components_v3 WHEN EXISTS (
            SELECT 1 FROM futrend_allocation_revisions_v4 n WHERE n.scope_sha256=NEW.scope_sha256
                AND n.position_id=NEW.position_id AND n.native_event_id=NEW.native_event_id)
            OR EXISTS (SELECT 1 FROM futrend_allocation_v19_backfills_v1 b WHERE b.scope_sha256=NEW.scope_sha256
                AND b.position_id=NEW.position_id AND b.native_event_id=NEW.native_event_id AND b.revision=NEW.revision)
            OR EXISTS (SELECT 1 FROM futrend_allocation_revisions_v3 r
                JOIN futrend_allocation_plans_v3 p ON p.plan_sha256=r.plan_sha256
                JOIN futrend_allocation_selections_v4 v ON v.scope_sha256=p.scope_sha256
                    AND v.entry_id=p.entry_id AND v.position_id=p.position_id
                    AND v.physical_revision=p.physical_revision AND v.base_carrier_revision=p.base_carrier_revision
                WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id
                    AND r.native_event_id=NEW.native_event_id AND r.revision=NEW.revision)
        BEGIN SELECT RAISE(ABORT,'actual original component snapshot is sealed'); END""")


def _read_v19_fences(conn):
    """Bounded exact sqlite_master DATA; no interpretation as authority."""
    _validate_schema20_constants()
    placeholders=','.join('?' for _ in V19_FENCE_NAMES)
    rows=conn.execute(f"""SELECT
        CASE WHEN length(CAST(type AS BLOB))<=128 THEN type END,
        CASE WHEN length(CAST(name AS BLOB))<=128 THEN name END,
        CASE WHEN length(CAST(tbl_name AS BLOB))<=128 THEN tbl_name END,
        CASE WHEN typeof(sql)='text' AND length(CAST(sql AS BLOB))<=65536 THEN sql END
        FROM main.sqlite_master WHERE name IN ({placeholders}) LIMIT ?""",
        (*V19_FENCE_NAMES,len(V19_FENCE_NAMES)+1)).fetchall()
    if len(rows)>len(V19_FENCE_NAMES):raise ValueError('unexpected schema20 fence count')
    result=[tuple(row) for row in rows]
    if any(any(type(x) is not str for x in row) for row in result):
        raise ValueError('invalid or oversized actual schema20 fence metadata')
    return tuple(sorted(result))

def _create_schema20(conn):
    """Build the syntax-corrected Schema20 reference from archived source361."""
    from core.futrend_allocation_schema20_legacy import _create_schema20 as original
    from trading.native_training_qualification import _origin
    owner,proof=_origin('core.futrend_allocation_schema20_legacy','_create_schema20')
    if owner is not original or not proof.matches(owner):raise ValueError('actual original schema20 owner differs')
    original(conn)
    if not proof.matches(owner):raise ValueError('actual original schema20 owner changed')


def _create_schema21(conn):
    _validate_schema20_constants()
    from core.futrend_allocation_prefix_epoch_v1 import _create_prefix_epoch_schema
    _create_node_schema(conn)
    _create_growth_schema(conn)
    _create_prefix_epoch_schema(conn)
    from core.futrend_allocation_native_batches_v2 import _create_native_batch_schema_v2
    from trading.native_training_qualification import _origin
    native_owner,native_proof=_origin('core.futrend_allocation_native_batches_v2','_create_native_batch_schema_v2')
    if native_owner is not _create_native_batch_schema_v2 or not native_proof.matches(native_owner):
        raise ValueError('actual original native schema owner differs')
    _create_native_batch_schema_v2(conn)
    if not native_proof.matches(native_owner):raise ValueError('actual original native schema owner changed')
    from core.futrend_funding_source_stage_v1 import initialize_funding_source_stage_schema_db
    initialize_funding_source_stage_schema_db(conn)
    from core.funding_settlement_cash_sql_v2 import initialize_settlement_cash_schema_v2_db
    initialize_settlement_cash_schema_v2_db(conn)


def _prepare_complete_source20_data(source_plan, package):
    """Validate full source20 and selected result outside SQL and State locks.

    This checks DATA consistency only. The actual worker/source-frame admission,
    fresh State and SQL preimages, and final root CAS remain mandatory.
    """
    from trading import futrend_cash_batch_plan as codec
    from trading import futrend_cash_allocation_plan_v3 as owner
    from trading.allocation_replay_basis_v1 import (
        reconstruct_source_plan_v20_data, validate_event_replay_package_data)
    if type(source_plan) is not dict or type(package) is not dict:
        raise ValueError('actual complete source and event DATA required')
    if set(package) != {'schema', 'kind', 'manifest', 'event_record', 'nodes', 'selected_result', 'authority_flags'}:
        raise ValueError('closed selected event DATA required')
    manifest = package['manifest']
    if type(manifest) is not dict or manifest.get('source_plan_version') != 20:
        raise ValueError('new source20 manifest required')
    actual = owner.validate_shared_source_plan_v20(source_plan)
    reconstructed = reconstruct_source_plan_v20_data(manifest, package['nodes'])
    if (codec.canonical(actual) != codec.canonical(reconstructed)
            or codec.digest(actual) != manifest.get('source_plan_sha256')):
        raise ValueError('full source20 DATA identity differs from retained roots')
    replay = validate_event_replay_package_data(package)
    return dict(schema=1, kind='prepared_complete_source20_data_v1',
        source_plan_sha256=manifest['source_plan_sha256'],
        event_record_sha256=codec.digest(package['event_record']),
        source_plan=actual, replay=replay,
        source_authority=False, original_ack=False, financial_authority=False)


def _prepare_replay_node_page(page):
    """Canonicalize untrusted DATA before any SQL transaction or State lock."""
    from trading.allocation_replay_basis_v1 import node_bytes,node_key,node_child_keys,prefix_sequence_child_keys
    if type(page) is not list or not 1<=len(page)<=128:
        raise ValueError('bounded nonempty genuine node DATA page required')
    prepared=[];total=0;seen=set()
    for record in page:
        if type(record) is not dict or set(record)!={'sha256','body'}:
            raise ValueError('closed replay node DATA record required')
        body=record['body'];raw=node_bytes(body);key=node_key(body)
        children=(prefix_sequence_child_keys(body)
            if type(body) is dict and body.get('schema')==2 and body.get('kind')=='actual_prefix_sequence_node_v2'
            else node_child_keys(body))
        if (type(raw) is not bytes or not 1<=len(raw)<=16777216 or type(key) is not str
                or len(key)!=64 or key!=record['sha256'] or key in seen or type(children) is not tuple
                or len(children)>128):
            raise ValueError('bounded canonical node identity or children differs')
        previous=-1
        for edge in children:
            if (type(edge) is not tuple or len(edge)!=2 or type(edge[0]) is not int
                    or not previous<edge[0]<=127 or type(edge[1]) is not str or len(edge[1])!=64):
                raise ValueError('strictly ordered original handle slot and SHA required')
            previous=edge[0]
        total+=len(raw)+len(children)*160+256
        if total>16777216:
            raise ValueError('split this node DATA page; no total-history cap')
        seen.add(key);prepared.append((key,raw,tuple(children)))
    return tuple(prepared),total



def _iter_prepared_replay_sql_pages(nodes):
    """Split real topological DATA pages again for SQL edge/row overhead."""
    from trading.allocation_replay_basis_v1 import iter_node_pages
    prepared=[];total=0
    for source_page in iter_node_pages(nodes):
        for record in source_page:
            single,size=_prepare_replay_node_page([record])
            if prepared and (len(prepared)>=128 or total+size>16777216):
                yield tuple(prepared)
                prepared=[];total=0
            prepared.extend(single);total+=size
    if prepared:yield tuple(prepared)

def _stage_replay_node_page_db(conn, prepared):
    """Insert precomputed immutable DATA only; no source/financial grant.

    Private worker admission and original provenance CAS remain mandatory.
    The caller owns BEGIN IMMEDIATE, COMMIT and rollback; never commits here.
    """
    import sqlite3
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or conn.execute('PRAGMA foreign_keys').fetchone()[0]!=1):
        raise ValueError('actual writer transaction with native FK enforcement required')
    if type(prepared) is not tuple or not 1<=len(prepared)<=128:
        raise ValueError('one already-prepared bounded node DATA page required')
    for key,raw,children in prepared:
        node=conn.execute("SELECT CASE WHEN typeof(node_body)='blob' AND length(node_body)<=16777216 THEN node_body END,child_count FROM futrend_replay_nodes_v1 WHERE node_sha256=? LIMIT 2",(key,)).fetchall()
        if len(node)>1:raise ValueError('ambiguous actual immutable replay node')
        if not node:
            conn.execute('INSERT INTO futrend_replay_nodes_v1(node_sha256,node_body,child_count) VALUES (?,?,?)',
                (key,raw,len(children)))
        elif tuple(node[0])!=(raw,len(children)):
            raise ValueError('actual immutable node bytes or child count conflict')
        seals=conn.execute('SELECT node_sha256 FROM futrend_replay_node_seals_v1 WHERE node_sha256=? LIMIT 2',(key,)).fetchall()
        if len(seals)>1:raise ValueError('ambiguous actual replay node seal')
        edge_rows=conn.execute("SELECT CASE WHEN typeof(child_slot)='integer' AND child_slot BETWEEN 0 AND 127 THEN child_slot END, CASE WHEN typeof(child_sha256)='text' AND length(CAST(child_sha256 AS BLOB))=64 THEN child_sha256 END FROM futrend_replay_edges_v1 WHERE parent_sha256=? ORDER BY child_slot LIMIT ?",
            (key,len(children)+1)).fetchall()
        if edge_rows:
            if tuple(tuple(x) for x in edge_rows)!=children:
                raise ValueError('actual immutable node edges differ')
        elif children:
            if seals:raise ValueError('sealed node is missing actual child edges')
            conn.executemany('INSERT INTO futrend_replay_edges_v1(parent_sha256,child_slot,child_sha256) VALUES (?,?,?)',
                [(key,index,child) for index,child in children])
        if not seals:
            conn.execute('INSERT INTO futrend_replay_node_seals_v1(node_sha256) VALUES (?)',(key,))
        result=conn.execute('SELECT node_sha256 FROM futrend_replay_node_seals_v1 WHERE node_sha256=? LIMIT 2',(key,)).fetchall()
        if len(result)!=1 or result[0][0]!=key:raise ValueError('actual node seal postimage differs')
    return dict(schema=1,kind='staged_replay_node_data_page_v1',node_count=len(prepared),
        source_authority=False,original_ack=False,financial_authority=False)


def _read_replay_node_page_db(conn, keys):
    """Bounded actual sealed node/edge DATA; validation happens after SQL read."""
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('one actual SQLite read snapshot required')
    if (type(keys) is not tuple or not 1<=len(keys)<=128 or len(set(keys))!=len(keys)
            or any(type(x) is not str or len(x)!=64 or any(c not in '0123456789abcdef' for c in x) for x in keys)):
        raise ValueError('closed unique bounded node keys required')
    result=[];budget=16777216
    for key in keys:
        meta=conn.execute("""SELECT typeof(n.node_body),length(n.node_body),typeof(n.child_count),n.child_count,
            EXISTS(SELECT 1 FROM futrend_replay_node_seals_v1 s WHERE s.node_sha256=n.node_sha256)
            FROM futrend_replay_nodes_v1 n WHERE n.node_sha256=? LIMIT 2""",(key,)).fetchall()
        if len(meta)!=1:raise ValueError('actual replay node absent or ambiguous')
        typ,size,kind,count,sealed=tuple(meta[0])
        if (typ!='blob' or type(size) is not int or not 1<=size<=16777216
                or kind!='integer' or type(count) is not int or not 0<=count<=128 or sealed!=1):
            raise ValueError('actual replay node metadata not bounded or sealed')
        amount=size+count*160+256
        if amount>budget:raise ValueError('split actual replay DATA read page; no history cap')
        budget-=amount
        body=conn.execute("""SELECT CASE WHEN typeof(node_body)='blob' AND length(node_body)<=? THEN node_body END
            FROM futrend_replay_nodes_v1 WHERE node_sha256=? LIMIT 2""",(size,key)).fetchall()
        if len(body)!=1 or type(body[0][0]) is not bytes or len(body[0][0])!=size:
            raise ValueError('actual immutable node body differs')
        edges=conn.execute("""SELECT CASE WHEN typeof(child_slot)='integer' AND child_slot BETWEEN 0 AND 127 THEN child_slot END,
            CASE WHEN typeof(child_sha256)='text' AND length(CAST(child_sha256 AS BLOB))=64 THEN child_sha256 END
            FROM futrend_replay_edges_v1 WHERE parent_sha256=? ORDER BY child_slot LIMIT 129""",(key,)).fetchall()
        if len(edges)!=count:raise ValueError('actual sealed node edge count differs')
        values=tuple(tuple(x) for x in edges)
        if any(type(slot) is not int or type(child) is not str or any(c not in '0123456789abcdef' for c in child)
                for slot,child in values):raise ValueError('actual bounded edge field differs')
        result.append(dict(sha256=key,body=body[0][0],children=values))
    return tuple(result)

def _read_actual_replay_closure_db(conn, root_keys):
    """Read a sealed node closure in separate bounded actual SQL transactions.

    Metadata/edges are DATA only. Immutable no-delete node/edge seals preserve
    each already-read page; original roots, State and SQL CAS must be checked
    freshly before and after this read. Canonical decoding and source validation
    occur after each SQL transaction ends, never inside the read lock.
    """
    import sqlite3
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or type(root_keys) is not tuple or not root_keys
            or any(type(key) is not str or len(key)!=64 or
                any(c not in '0123456789abcdef' for c in key) for key in root_keys)):
        raise ValueError('actual bounded replay closure roots required')
    from trading.allocation_replay_basis_v1 import MAX_DAG_NODES, MAX_DAG_BYTES
    from core import database as db
    if conn.execute('PRAGMA read_uncommitted').fetchone()[0] != 0:
        raise ValueError('actual isolated replay read required')
    pending=list(dict.fromkeys(root_keys));scheduled=set(pending);seen=set();rows=[];total=0;started=False
    try:
        while pending:
            # Probe only bounded numeric metadata, then transfer at most one
            # 16-MiB page in this short read transaction. Never load the full
            # closure while DELETE-mode readers hold one uninterrupted lock.
            conn.execute('BEGIN');started=True
            batch=[];page_budget=16777216
            for key in reversed(pending[-128:]):
                meta=conn.execute("""SELECT CASE WHEN typeof(node_body)='blob' AND length(node_body) BETWEEN 1 AND 16777216 THEN length(node_body) END,
                    CASE WHEN typeof(child_count)='integer' AND child_count BETWEEN 0 AND 128 THEN child_count END
                    FROM futrend_replay_nodes_v1 WHERE node_sha256=? LIMIT 2""",(key,)).fetchall()
                if len(meta)!=1 or type(meta[0][0]) is not int or type(meta[0][1]) is not int:
                    raise ValueError('actual bounded replay node metadata unavailable')
                needed=meta[0][0]+meta[0][1]*160+256
                if needed>page_budget:
                    if not batch:raise ValueError('single replay node exceeds SQL page budget')
                    break
                batch.append(key);page_budget-=needed
            page=_read_replay_node_page_db(conn,tuple(batch))
            conn.commit();started=False
            del pending[-len(batch):]
            for row in page:
                key=row['sha256'];total+=len(row['body'])
                if len(seen)>=MAX_DAG_NODES or total>MAX_DAG_BYTES:
                    raise ValueError('actual original replay closure exceeds source bound')
                seen.add(key);rows.append(row)
                for _,child in row['children']:
                    if child not in scheduled:
                        if len(scheduled)>=MAX_DAG_NODES:
                            raise ValueError('actual replay node frontier exceeds source bound')
                        scheduled.add(child);pending.append(child)
        return tuple(rows)
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual replay closure read')
        raise


def _decode_actual_replay_closure_data(rows):
    """Canonicalize actual bounded SQL DATA only after its read transaction."""
    import json
    from trading.allocation_replay_basis_v1 import node_bytes,node_key,node_child_keys,prefix_sequence_child_keys
    if type(rows) is not tuple:
        raise ValueError('actual replay closure rows required')
    result={}
    for row in rows:
        if type(row) is not dict or set(row)!={'sha256','body','children'} or type(row['body']) is not bytes:
            raise ValueError('actual bounded replay node row required')
        body=json.loads(row['body'].decode('utf8'))
        if (node_bytes(body)!=row['body'] or node_key(body)!=row['sha256']
                or (prefix_sequence_child_keys(body)
                    if body.get('schema')==2 and body.get('kind')=='actual_prefix_sequence_node_v2'
                    else node_child_keys(body))!=row['children'] or row['sha256'] in result):
            raise ValueError('actual replay node body/hash/child projection differs')
        result[row['sha256']]=body
    return result


class _ActualReplayNodeLookup:
    """Bounded original selected-event lookup; unchanged V1 replay budgets."""
    def __init__(self, conn):
        import sqlite3
        if (type(conn) is not sqlite3.Connection or conn.in_transaction
                or conn.execute('PRAGMA read_uncommitted').fetchone()[0] != 0):
            raise ValueError('actual isolated SQLite connection required')
        self.conn=conn;self.nodes={};self.bytes=0

    def __call__(self, key):
        from trading.allocation_replay_basis_v1 import MAX_DAG_NODES,MAX_DAG_BYTES
        from core import database as db
        if key in self.nodes:return self.nodes[key]
        if len(self.nodes)>=MAX_DAG_NODES or self.conn.in_transaction:
            raise ValueError('actual targeted replay lookup exceeds node bound')
        started=False
        try:
            self.conn.execute('BEGIN');started=True
            raw=_read_replay_node_page_db(self.conn,(key,))
            self.conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(self.conn,error,'targeted replay node read')
            raise
        self.bytes+=len(raw[0]['body'])
        if self.bytes>MAX_DAG_BYTES:
            raise ValueError('actual targeted replay exceeds original source bound')
        body=_decode_actual_replay_closure_data(raw)[key]
        self.nodes[key]=body
        return body


def _read_actual_replay_values_db(conn, root_keys):
    """Read one to three sealed DATA roots through one original idle reader.

    Each original node read owns its short SQL transaction; decoding remains
    outside it. Callers must independently qualify schema, immutable subjects
    and current metadata before using these values. No financial or snapshot
    authority is returned, and no caller transaction is borrowed or changed.
    """
    import sqlite3
    from trading.allocation_replay_basis_v1 import NodeReader
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or type(root_keys) is not tuple or not 1 <= len(root_keys) <= 3
            or any(type(key) is not str or len(key) != 64
                or any(char not in '0123456789abcdef' for char in key) for key in root_keys)):
        raise ValueError('original idle SQLite connection and one to three sealed roots required')
    reader = NodeReader(_ActualReplayNodeLookup(conn))
    values = tuple(reader.value(dict(ref=key)) for key in root_keys)
    if conn.in_transaction:
        raise ValueError('original replay DATA read left a transaction active')
    return values


class _ActualPrefixSequenceNodeLookup:
    """Read only nodes actually requested by one original selected-event replay.

    Every cache miss owns and ends a short real SQL read transaction before
    decoding/hash checks. Immutable sealed node DATA does not grant provenance;
    the actual selected root/head and State/claim must still pass final CAS.
    """
    def __init__(self, conn):
        import sqlite3
        from collections import OrderedDict
        if (type(conn) is not sqlite3.Connection or conn.in_transaction
                or conn.execute('PRAGMA read_uncommitted').fetchone()[0] != 0):
            raise ValueError('actual isolated SQLite connection required')
        self.conn=conn;self.nodes=OrderedDict();self.bytes=0

    def __call__(self, key):
        from trading.allocation_replay_basis_v1 import MAX_NODE_BYTES
        from core import database as db
        if key in self.nodes:
            self.nodes.move_to_end(key)
            return self.nodes[key]
        if self.conn.in_transaction:raise ValueError('actual targeted replay lookup refuses borrowed transaction')
        started=False
        try:
            self.conn.execute('BEGIN');started=True
            raw=_read_replay_node_page_db(self.conn,(key,))
            self.conn.commit();started=False
        except BaseException as error:
            if started:db._rollback_transaction_preserving(self.conn,error,'targeted replay node read')
            raise
        if len(raw)!=1 or len(raw[0]['body'])>32768:
            raise ValueError('actual targeted replay node exceeds original transport bound')
        body=_decode_actual_replay_closure_data(raw)[key]
        # Only retained cache bytes are bounded. Historical traversal length is
        # not confused with the original per-node or selected-event budget.
        while self.nodes and (len(self.nodes)>=64 or self.bytes+len(raw[0]['body'])>1048576):
            _,previous=self.nodes.popitem(last=False)
            from trading.allocation_replay_basis_v1 import node_bytes
            self.bytes-=len(node_bytes(previous))
        self.bytes+=len(raw[0]['body'])
        self.nodes[key]=body
        return body


def read_prefix_sequence_event_handle_db(conn, sequence_root, event_count, event_id):
    """Read one genuine sealed index membership; returned DATA grants nothing."""
    import sqlite3
    from trading.futrend_cash_batch_plan import hash_text
    from core import database as db
    hash_text(sequence_root)
    if (type(conn) is not sqlite3.Connection or conn.in_transaction
            or type(event_count) is not int or not 0<=event_count<=9223372036854775807
            or type(event_id) is not str or not 1<=len(event_id.encode('utf8'))<=20):
        raise ValueError('actual bounded prefix event lookup required')
    started=False
    try:
        conn.execute('BEGIN');started=True
        seal=conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 '
            'WHERE sequence_root=?',(sequence_root,)).fetchone()
        row=conn.execute('SELECT ordinal,record_root FROM futrend_prefix_sequence_event_index_v2 '
            'WHERE sequence_root=? AND event_id=?',(sequence_root,event_id)).fetchone()
        if seal is None or tuple(seal)!=(event_count,):raise ValueError('actual complete prefix event index absent')
        if row is not None:
            if type(row[0]) is not int or not 0<=row[0]<event_count:raise ValueError('actual prefix ordinal differs')
            hash_text(row[1])
        conn.commit();started=False
    except BaseException as error:
        if started:db._rollback_transaction_preserving(conn,error,'actual prefix event membership')
        raise
    return None if row is None else dict(ref=row[1])


def _native_schema21_subjects_data():
    """Include the declared native epoch triggers on original V19 Head tables."""
    from core.futrend_allocation_native_batches_v2 import HEAD_TABLES,_validate_native_batch_constants
    _validate_schema20_constants();_validate_native_batch_constants()
    return TABLES+tuple('futrend_native_head_epoch_'+str(index)+'_'+operation.lower()
        for index,table in enumerate(HEAD_TABLES) for operation in ('INSERT','UPDATE','DELETE'))


def _verify_actual_native_schema_db(conn):
    """Fresh exact original DDL comparison for an OPEN schema-cookie change."""
    import sqlite3
    from core import database as db
    from core import futrend_allocation_sql_v3 as schema19
    from core.futrend_allocation_sql_v3 import _create_schema as create_schema19
    from core.futrend_allocation_prefix_epoch_v1 import (_read_actual_prefix_owner_table_ddl,
        _create_reference_trade_unique_index,_verify_actual_prefix_unique_indexes,_read_prefix_epoch_trigger_schema)
    from trading.native_training_qualification import _origin
    from core.futrend_allocation_schema21 import _schema_reference_definition_db,_schema_objects_for_definition_db
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual native DDL verification transaction required')
    from core.futrend_prefix_index_schema24 import (has_prefix_index_schema24_db,
        apply_prefix_index_schema24_reference_db,verify_prefix_index_schema24_db,
        prefix_index_schema24_statements_data,_validate_prefix_index_schema24_constants_data)
    _validate_schema20_constants();checked=[]
    # Runtime cookie requalification must include the entire original Head
    # owner. Keep this separate from the Native21 upgrade object inventory:
    # original V19 tables must never be treated as newly created Native tables.
    schema19_subjects=('futrend_allocation_plans_v3','futrend_allocation_selections_v3',
        'futrend_native_payment_inputs_v3','futrend_native_legacy_suppressions_v3',
        'futrend_allocation_revisions_v3','futrend_allocation_components_v3')
    if schema19.TABLES!=schema19_subjects:raise ValueError('actual complete original schema19 ownership changed')
    for module,name,actual in (
            ('core.futrend_prefix_index_schema24','has_prefix_index_schema24_db',has_prefix_index_schema24_db),
            ('core.futrend_prefix_index_schema24','apply_prefix_index_schema24_reference_db',apply_prefix_index_schema24_reference_db),
            ('core.futrend_prefix_index_schema24','verify_prefix_index_schema24_db',verify_prefix_index_schema24_db),
            ('core.futrend_prefix_index_schema24','prefix_index_schema24_statements_data',prefix_index_schema24_statements_data),
            ('core.futrend_prefix_index_schema24','_validate_prefix_index_schema24_constants_data',_validate_prefix_index_schema24_constants_data),
            ('core.futrend_allocation_schema21','_schema_reference_definition_db',_schema_reference_definition_db),
            ('core.futrend_allocation_schema21','_schema_objects_for_definition_db',_schema_objects_for_definition_db),
            ('core.futrend_allocation_dag_sql_v1','_native_schema21_subjects_data',_native_schema21_subjects_data),
            ('core.futrend_allocation_sql_v3','_create_schema',create_schema19),
            ('core.futrend_allocation_dag_sql_v1','_validate_schema20_constants',_validate_schema20_constants),
            ('core.futrend_allocation_dag_sql_v1','_create_node_schema',_create_node_schema),
            ('core.futrend_allocation_dag_sql_v1','_create_growth_schema',_create_growth_schema),
            ('core.futrend_allocation_dag_sql_v1','_create_schema21',_create_schema21),
            ('core.futrend_allocation_dag_sql_v1','_create_v19_fences',_create_v19_fences),
            ('core.futrend_allocation_dag_sql_v1','_read_v19_fences',_read_v19_fences)):
        genuine,proof=_origin(module,name)
        if genuine is not actual or not proof.matches(genuine):raise ValueError('actual native DDL owner differs')
        checked.append((genuine,proof))
    if tuple(tuple(row) for row in conn.execute('SELECT version FROM schema_versions WHERE version=21 LIMIT 2').fetchall())!=((21,),):
        raise ValueError('actual initialized schema21 required')
    schema24=has_prefix_index_schema24_db(conn)
    if schema24:verify_prefix_index_schema24_db(conn)
    from sqlite_safety import open_sqlite_schema_reference
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        for _name,ddl in _read_actual_prefix_owner_table_ddl(conn):reference.execute(ddl)
        _create_reference_trade_unique_index(reference);_verify_actual_prefix_unique_indexes(conn,reference)
        create_schema19(reference);_create_schema21(reference);_create_v19_fences(reference)
        if schema24:apply_prefix_index_schema24_reference_db(reference)
        definition=_schema_reference_definition_db(reference,_native_schema21_subjects_data())
        definition19=_schema_reference_definition_db(reference,schema19_subjects)
        if (_schema_objects_for_definition_db(conn,definition)!=definition['objects']
                or _schema_objects_for_definition_db(conn,definition19)!=definition19['objects']
                or _read_v19_fences(conn)!=_read_v19_fences(reference)
                or _read_prefix_epoch_trigger_schema(conn)!=_read_prefix_epoch_trigger_schema(reference)
                or schema19.TABLES!=schema19_subjects
                or any(not proof.matches(genuine) for genuine,proof in checked)):
            raise ValueError('actual fresh complete native DDL differs')
    finally:reference.close()
    return True


def migrate_futrend_allocation_dag_schema20(conn):
    """Actual init_db hook; exact existing schema19, no implicit repair."""
    from sqlite_safety import open_sqlite_schema_reference
    from core import database as db
    from trading.native_training_qualification import _origin
    from core.futrend_allocation_schema20_legacy import (TABLES,_validate_schema20_constants,
        _create_node_schema,_create_growth_schema,_create_schema20,_create_v19_fences,_read_v19_fences)
    from core.futrend_allocation_schema21 import _schema_reference_definition_db,_schema_objects_for_definition_db
    _validate_schema20_constants()
    owner,binding=_origin('core.database','_run_migrations')
    frame=inspect.currentframe().f_back
    try:
        if (frame.f_code is not owner.__code__ or frame.f_globals is not owner.__globals__
                or frame.f_locals.get('conn') is not conn or not binding.matches(owner)
                or not conn.in_transaction):
            raise ValueError('actual original migration frame/transaction required')
    finally:
        del frame
    upgraded=conn.execute('SELECT version FROM schema_versions WHERE version=21 LIMIT 2').fetchall()
    if upgraded:
        if tuple(tuple(row) for row in upgraded)!=((21,),):raise ValueError('ambiguous native schema21 marker')
        _verify_actual_native_schema_db(conn)
        return
    from core.futrend_allocation_sql_v3 import _create_schema as create_schema19
    from core.futrend_allocation_prefix_epoch_v1 import (_validate_prefix_epoch_constants,_subject_expression,_bump_subject_sql,_bump_event_subject_sql,
        _replace_old_subject_query,_bump_replaced_old_subjects_sql,_create_reference_trade_unique_index,
        _read_prefix_unique_indexes,_verify_actual_prefix_unique_indexes,
        _create_prefix_epoch_schema,_read_actual_prefix_owner_table_ddl,_read_prefix_epoch_trigger_schema)
    checked=[]
    for module,name,actual in (
            ('core.futrend_allocation_schema21','_schema_reference_definition_db',_schema_reference_definition_db),
            ('core.futrend_allocation_schema21','_schema_objects_for_definition_db',_schema_objects_for_definition_db),
            ('core.futrend_allocation_sql_v3','_create_schema',create_schema19),
            ('core.futrend_allocation_schema20_legacy','_validate_schema20_constants',_validate_schema20_constants),
            ('core.futrend_allocation_schema20_legacy','_create_node_schema',_create_node_schema),
            ('core.futrend_allocation_schema20_legacy','_create_growth_schema',_create_growth_schema),
            ('core.futrend_allocation_schema20_legacy','_create_schema20',_create_schema20),
            ('core.futrend_allocation_schema20_legacy','_create_v19_fences',_create_v19_fences),
            ('core.futrend_allocation_schema20_legacy','_read_v19_fences',_read_v19_fences),
            ('core.futrend_allocation_prefix_epoch_v1','_validate_prefix_epoch_constants',_validate_prefix_epoch_constants),
            ('core.futrend_allocation_prefix_epoch_v1','_bump_event_subject_sql',_bump_event_subject_sql),
            ('core.futrend_allocation_prefix_epoch_v1','_subject_expression',_subject_expression),
            ('core.futrend_allocation_prefix_epoch_v1','_bump_subject_sql',_bump_subject_sql),
            ('core.futrend_allocation_prefix_epoch_v1','_replace_old_subject_query',_replace_old_subject_query),
            ('core.futrend_allocation_prefix_epoch_v1','_bump_replaced_old_subjects_sql',_bump_replaced_old_subjects_sql),
            ('core.futrend_allocation_prefix_epoch_v1','_create_reference_trade_unique_index',_create_reference_trade_unique_index),
            ('core.futrend_allocation_prefix_epoch_v1','_read_prefix_unique_indexes',_read_prefix_unique_indexes),
            ('core.futrend_allocation_prefix_epoch_v1','_verify_actual_prefix_unique_indexes',_verify_actual_prefix_unique_indexes),
            ('core.futrend_allocation_prefix_epoch_v1','_create_prefix_epoch_schema',_create_prefix_epoch_schema),
            ('core.futrend_allocation_prefix_epoch_v1','_read_actual_prefix_owner_table_ddl',_read_actual_prefix_owner_table_ddl),
            ('core.futrend_allocation_prefix_epoch_v1','_read_prefix_epoch_trigger_schema',_read_prefix_epoch_trigger_schema)):
        genuine,proof=_origin(module,name)
        if genuine is not actual or not proof.matches(genuine):
            raise ValueError('actual schema20 migration dependency differs')
        checked.append((module,name,genuine,proof))
    predecessor=conn.execute('SELECT version FROM schema_versions WHERE version=19 LIMIT 2').fetchall()
    if len(predecessor)!=1:
        raise ValueError('genuine schema19 predecessor required')
    original_prefix_ddl=_read_actual_prefix_owner_table_ddl(conn)
    reference=open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        for _name,ddl in original_prefix_ddl:reference.execute(ddl)
        _create_reference_trade_unique_index(reference)
        _verify_actual_prefix_unique_indexes(conn,reference)
        # Original V19 tables exist here only as an isolated DDL reference;
        # no original production data or source authority is manufactured.
        create_schema19(reference)
        _create_schema20(reference)
        _create_v19_fences(reference)
        definition=_schema_reference_definition_db(reference,TABLES);expected=definition['objects']
        expected_fences=_read_v19_fences(reference)
        expected_epoch_triggers=_read_prefix_epoch_trigger_schema(reference)
        present=_schema_objects_for_definition_db(conn,definition)
        fences=_read_v19_fences(conn)
        epoch_triggers=_read_prefix_epoch_trigger_schema(conn)
        recorded=conn.execute('SELECT version FROM schema_versions WHERE version=20 LIMIT 2').fetchall()
        if len(recorded)>1 or (recorded and (present!=expected or fences!=expected_fences or epoch_triggers!=expected_epoch_triggers)):
            raise ValueError('recorded schema20 or actual V19 fences differ')
        if not recorded and (present or fences or epoch_triggers):
            raise ValueError('partial schema20 or V19 fences require explicit recovery')
        if not recorded:
            _create_schema20(conn)
            _create_v19_fences(conn)
        if (_schema_objects_for_definition_db(conn,definition)!=expected
                or _read_v19_fences(conn)!=expected_fences
                or _read_prefix_epoch_trigger_schema(conn)!=expected_epoch_triggers
                or _read_actual_prefix_owner_table_ddl(conn)!=original_prefix_ddl):
            raise ValueError('exact schema20 tables or actual V19 fences differ')
        conn.execute('INSERT OR IGNORE INTO schema_versions(version,applied_at) VALUES (?,?)',(20,db._utcnow_str()))
        if (not binding.matches(owner) or any(not proof.matches(genuine) or
                __import__(module,fromlist=[name]).__dict__.get(name) is not genuine
                for module,name,genuine,proof in checked)):
            raise ValueError('actual migration owner or schema dependency changed')
    finally:
        reference.close()

