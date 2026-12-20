CREATE TABLE shoplake.pipeline_runs (
    dataset_id text NOT NULL REFERENCES shoplake.datasets,
    run_key text NOT NULL CHECK (run_key ~ '^[a-z][a-z0-9_]{0,31}$'),
    warehouse_key text NOT NULL,
    schema_prefix text NOT NULL CHECK (schema_prefix ~ '^[a-z][a-z0-9_]{0,39}$'),
    w_start bigint,
    w_end bigint NOT NULL CHECK (w_end >= 0),
    bronze_snapshot_id bigint NOT NULL CHECK (bronze_snapshot_id > 0),
    stage text NOT NULL DEFAULT 'CREATED' CHECK (stage IN (
        'CREATED', 'PREPARED', 'SILVER_APPLIED', 'GOLD_APPLIED', 'PUBLISHED'
    )),
    daily_snapshot_id bigint CHECK (daily_snapshot_id > 0),
    product_snapshot_id bigint CHECK (product_snapshot_id > 0),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dataset_id, run_key),
    UNIQUE (warehouse_key, schema_prefix, run_key),
    CHECK (w_start IS NULL OR w_start < w_end),
    CHECK (stage IN ('GOLD_APPLIED', 'PUBLISHED') OR (daily_snapshot_id IS NULL AND product_snapshot_id IS NULL))
);

CREATE UNIQUE INDEX one_unpublished_run_per_warehouse ON shoplake.pipeline_runs (warehouse_key)
WHERE stage <> 'PUBLISHED';

CREATE TABLE shoplake.publications (
    dataset_id text NOT NULL,
    run_key text NOT NULL,
    source_checkpoint bigint NOT NULL CHECK (source_checkpoint >= 0),
    manifest_uri text NOT NULL CHECK (manifest_uri LIKE 's3://%'),
    manifest_hash text NOT NULL CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dataset_id, run_key),
    UNIQUE (dataset_id, source_checkpoint),
    FOREIGN KEY (dataset_id, run_key) REFERENCES shoplake.pipeline_runs
);

CREATE VIEW shoplake.latest_publications AS
SELECT p.dataset_id, p.run_key, p.source_checkpoint, p.manifest_uri, p.manifest_hash, p.published_at,
    r.schema_prefix, r.daily_snapshot_id, r.product_snapshot_id
FROM shoplake.datasets d
JOIN shoplake.publications p ON p.dataset_id = d.dataset_id AND p.source_checkpoint = d.published_checkpoint
JOIN shoplake.pipeline_runs r ON r.dataset_id = p.dataset_id AND r.run_key = p.run_key;

CREATE TABLE shoplake.writer_ownership (
    warehouse_key text PRIMARY KEY,
    owner_token uuid NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE FUNCTION shoplake.open_run(p_dataset text, p_run text, p_schema_prefix text, p_bronze_snapshot_id bigint)
RETURNS shoplake.pipeline_runs LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake.datasets%ROWTYPE;
    pipeline_run shoplake.pipeline_runs%ROWTYPE;
    run_end bigint;
BEGIN
    SELECT * INTO STRICT dataset FROM shoplake.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    SELECT * INTO pipeline_run FROM shoplake.pipeline_runs WHERE dataset_id = p_dataset AND run_key = p_run;
    IF FOUND THEN
        IF pipeline_run.schema_prefix IS DISTINCT FROM p_schema_prefix
            OR pipeline_run.bronze_snapshot_id IS DISTINCT FROM p_bronze_snapshot_id THEN
            RAISE EXCEPTION 'Run % already has another schema or Bronze snapshot', p_run;
        END IF;
        RETURN pipeline_run;
    END IF;

    run_end := CASE WHEN dataset.applied_checkpoint IS NULL THEN dataset.snapshot_high_watermark
        ELSE dataset.contiguous_position END;
    IF NOT dataset.snapshot_ready OR run_end <= dataset.applied_checkpoint THEN
        RETURN NULL;
    END IF;
    IF p_bronze_snapshot_id IS NULL OR p_bronze_snapshot_id IS DISTINCT FROM dataset.last_bronze_snapshot_id THEN
        RAISE EXCEPTION 'Bronze snapshot is not the latest confirmed intent for dataset %', p_dataset;
    END IF;

    INSERT INTO shoplake.pipeline_runs (
        dataset_id, run_key, warehouse_key, schema_prefix, w_start, w_end, bronze_snapshot_id
    ) VALUES (p_dataset, p_run, dataset.warehouse_key, p_schema_prefix,
        dataset.applied_checkpoint, run_end, p_bronze_snapshot_id)
    RETURNING * INTO pipeline_run;
    RETURN pipeline_run;
END;
$$;

CREATE FUNCTION shoplake.complete_transform_stage(
    p_dataset text, p_run text, p_stage text,
    p_daily_snapshot_id bigint DEFAULT NULL, p_product_snapshot_id bigint DEFAULT NULL
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake.datasets%ROWTYPE;
    pipeline_run shoplake.pipeline_runs%ROWTYPE;
    previous_stage text;
BEGIN
    SELECT * INTO STRICT dataset FROM shoplake.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    SELECT * INTO STRICT pipeline_run FROM shoplake.pipeline_runs
    WHERE dataset_id = p_dataset AND run_key = p_run FOR UPDATE;
    previous_stage := CASE p_stage
        WHEN 'PREPARED' THEN 'CREATED'
        WHEN 'SILVER_APPLIED' THEN 'PREPARED'
        WHEN 'GOLD_APPLIED' THEN 'SILVER_APPLIED'
    END;
    IF previous_stage IS NULL THEN
        RAISE EXCEPTION 'Invalid transformation stage %', p_stage;
    END IF;
    IF pipeline_run.stage = p_stage AND pipeline_run.daily_snapshot_id IS NOT DISTINCT FROM p_daily_snapshot_id
        AND pipeline_run.product_snapshot_id IS NOT DISTINCT FROM p_product_snapshot_id THEN
        RETURN;
    END IF;
    IF pipeline_run.stage <> previous_stage THEN
        RAISE EXCEPTION 'Run % must be in stage % before %', p_run, previous_stage, p_stage;
    END IF;

    UPDATE shoplake.pipeline_runs
    SET stage = p_stage, daily_snapshot_id = p_daily_snapshot_id,
        product_snapshot_id = p_product_snapshot_id, updated_at = clock_timestamp()
    WHERE dataset_id = p_dataset AND run_key = p_run;
    IF p_stage = 'GOLD_APPLIED' THEN
        IF dataset.applied_checkpoint IS DISTINCT FROM pipeline_run.w_start THEN
            RAISE EXCEPTION 'Applied checkpoint changed during run %', p_run;
        END IF;
        UPDATE shoplake.datasets SET applied_checkpoint = pipeline_run.w_end WHERE dataset_id = p_dataset;
    END IF;
END;
$$;

CREATE FUNCTION shoplake.publish_run(p_dataset text, p_run text, p_manifest_uri text, p_manifest_hash text)
RETURNS shoplake.publications LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake.datasets%ROWTYPE;
    pipeline_run shoplake.pipeline_runs%ROWTYPE;
    publication shoplake.publications%ROWTYPE;
BEGIN
    SELECT * INTO STRICT dataset FROM shoplake.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    SELECT * INTO STRICT pipeline_run FROM shoplake.pipeline_runs
    WHERE dataset_id = p_dataset AND run_key = p_run FOR UPDATE;

    IF pipeline_run.stage = 'PUBLISHED' THEN
        SELECT * INTO STRICT publication FROM shoplake.publications WHERE dataset_id = p_dataset AND run_key = p_run;
        IF publication.manifest_uri IS DISTINCT FROM p_manifest_uri OR publication.manifest_hash IS DISTINCT FROM p_manifest_hash THEN
            RAISE EXCEPTION 'Publication differs from the immutable manifest for run %', p_run;
        END IF;
        RETURN publication;
    END IF;
    IF pipeline_run.stage <> 'GOLD_APPLIED' OR pipeline_run.w_end IS DISTINCT FROM dataset.applied_checkpoint
        OR pipeline_run.w_end <= dataset.published_checkpoint THEN
        RAISE EXCEPTION 'Run % cannot advance the publication pointer', p_run;
    END IF;

    INSERT INTO shoplake.publications (dataset_id, run_key, source_checkpoint, manifest_uri, manifest_hash)
    VALUES (p_dataset, p_run, pipeline_run.w_end, p_manifest_uri, p_manifest_hash)
    RETURNING * INTO publication;
    UPDATE shoplake.datasets SET published_checkpoint = pipeline_run.w_end WHERE dataset_id = p_dataset;
    UPDATE shoplake.pipeline_runs SET stage = 'PUBLISHED', updated_at = clock_timestamp()
    WHERE dataset_id = p_dataset AND run_key = p_run;
    RETURN publication;
END;
$$;
