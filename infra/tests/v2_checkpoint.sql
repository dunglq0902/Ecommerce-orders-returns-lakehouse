BEGIN;

INSERT INTO shoplake_v2.datasets (dataset_id, warehouse_key, snapshot_id, snapshot_high_watermark, snapshot_row_count)
VALUES ('tiny', 'test-warehouse', 'snapshot-100', 100, 1);

CREATE FUNCTION pg_temp.confirm(p_group text, p_event jsonb, p_snapshot bigint)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO shoplake_v2.commit_groups (dataset_id, commit_group_id, expected_rows, group_hash, status)
    VALUES ('tiny', p_group, 1, repeat('a', 64), 'COMMIT_UNKNOWN');
    PERFORM shoplake_v2.confirm_bronze_commit('tiny', p_group, p_snapshot,
        jsonb_build_array(jsonb_build_object('dataset_id', 'tiny', 'entity_type', 'order',
            'payload_hash', repeat('1', 64)) || p_event));
END;
$$;

DO $$
DECLARE
    second_event jsonb := '{"event_id":"cdc-102","entity_id":"order-1","source_version":3,
        "source_position":102,"transaction_id":"tx-101","transaction_sequence":2,"transaction_event_count":2}';
BEGIN
    PERFORM pg_temp.confirm('cdc-102', second_event, 1);
    IF shoplake_v2.advance_contiguous('tiny') IS NOT NULL THEN
        RAISE EXCEPTION 'CDC advanced before snapshot';
    END IF;

    PERFORM pg_temp.confirm('snapshot', '{"event_id":"snapshot-1","entity_id":"order-1","source_version":1,
        "snapshot_id":"snapshot-100","snapshot_sequence":1}', 2);
    IF shoplake_v2.mark_snapshot_ready('tiny') <> 100 OR shoplake_v2.advance_contiguous('tiny') <> 100 THEN
        RAISE EXCEPTION 'Incomplete transaction advanced checkpoint';
    END IF;

    PERFORM pg_temp.confirm('cdc-104', '{"event_id":"cdc-104","entity_id":"order-1","source_version":5,
        "source_position":104,"transaction_id":"tx-104","transaction_sequence":1,"transaction_event_count":1}', 3);
    PERFORM pg_temp.confirm('cdc-101', '{"event_id":"cdc-101","entity_id":"order-1","source_version":2,
        "source_position":101,"transaction_id":"tx-101","transaction_sequence":1,"transaction_event_count":2}', 4);
    IF shoplake_v2.advance_contiguous('tiny', 1) <> 102 OR shoplake_v2.advance_contiguous('tiny') <> 102 THEN
        RAISE EXCEPTION 'Checkpoint split a transaction or crossed a source gap';
    END IF;

    PERFORM pg_temp.confirm('cdc-103', '{"event_id":"cdc-103","entity_id":"order-1","source_version":4,
        "source_position":103,"transaction_id":"tx-103","transaction_sequence":1,"transaction_event_count":1}', 5);
    IF shoplake_v2.advance_contiguous('tiny') <> 104 THEN
        RAISE EXCEPTION 'Checkpoint did not advance after filling source gap';
    END IF;

    PERFORM pg_temp.confirm('redelivery', second_event, 6);
    PERFORM shoplake_v2.confirm_bronze_commit('tiny', 'redelivery', 6, NULL);
    IF (SELECT count(*) FROM shoplake_v2.event_registry WHERE dataset_id = 'tiny') <> 5 THEN
        RAISE EXCEPTION 'Redelivery altered registry cardinality';
    END IF;

    BEGIN
        PERFORM pg_temp.confirm('conflict', second_event || '{"payload_hash":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"}', 7);
        RAISE EXCEPTION 'Expected conflict to fail' USING ERRCODE = 'assert_failure';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'Conflicting redelivery in commit group conflict' THEN RAISE; END IF;
    END;

    BEGIN
        PERFORM pg_temp.confirm('overlap', '{"event_id":"bad-cdc-105","entity_id":"order-2","source_version":1,
            "source_position":105,"transaction_id":"overlap","transaction_sequence":2,"transaction_event_count":2}', 7);
        RAISE EXCEPTION 'Expected overlapping transaction to fail' USING ERRCODE = 'assert_failure';
    EXCEPTION WHEN unique_violation THEN
        NULL;
    END;
END;
$$;

DO $$
DECLARE
    bootstrap shoplake_v2.pipeline_runs%ROWTYPE;
    incremental shoplake_v2.pipeline_runs%ROWTYPE;
    manifest_hash text := repeat('c', 64);
BEGIN
    bootstrap := shoplake_v2.open_run('tiny', 'r1', 'v2_tiny', 6);
    IF bootstrap.w_start IS NOT NULL OR bootstrap.w_end <> 100 THEN
        RAISE EXCEPTION 'Bootstrap did not freeze the initial snapshot watermark';
    END IF;
    PERFORM shoplake_v2.complete_transform_stage('tiny', 'r1', 'PREPARED');
    PERFORM shoplake_v2.complete_transform_stage('tiny', 'r1', 'SILVER_APPLIED');
    PERFORM shoplake_v2.complete_transform_stage('tiny', 'r1', 'GOLD_APPLIED', 11, 12);
    PERFORM shoplake_v2.publish_run('tiny', 'r1', 's3://reports/r1/manifest.json', manifest_hash);

    BEGIN
        PERFORM shoplake_v2.open_run('tiny', 'foreign_scope', 'v2_wrong', 6);
        RAISE EXCEPTION 'Expected immutable scope check to fail' USING ERRCODE = 'assert_failure';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'V2 dataset is already assigned to schema prefix v2_tiny' THEN RAISE; END IF;
    END;

    incremental := shoplake_v2.open_run('tiny', 'r2', 'v2_tiny', 6);
    IF incremental.w_start <> 100 OR incremental.w_end <> 104 THEN
        RAISE EXCEPTION 'Incremental run did not freeze the available CDC window';
    END IF;
    PERFORM shoplake_v2.complete_transform_stage('tiny', 'r2', 'PREPARED');
    PERFORM shoplake_v2.complete_transform_stage('tiny', 'r2', 'SILVER_APPLIED');
    PERFORM shoplake_v2.complete_transform_stage('tiny', 'r2', 'GOLD_APPLIED', 21, 22);
    IF (SELECT source_checkpoint FROM shoplake_v2.latest_publications WHERE dataset_id = 'tiny') <> 100 THEN
        RAISE EXCEPTION 'Applying Gold advanced the publication pointer';
    END IF;
    PERFORM shoplake_v2.publish_run('tiny', 'r2', 's3://reports/r2/manifest.json', manifest_hash);
    PERFORM shoplake_v2.publish_run('tiny', 'r1', 's3://reports/r1/manifest.json', manifest_hash);
    IF (SELECT source_checkpoint FROM shoplake_v2.latest_publications WHERE dataset_id = 'tiny') <> 104 THEN
        RAISE EXCEPTION 'Retry rolled back the publication pointer';
    END IF;
END;
$$;

ROLLBACK;
