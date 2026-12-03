CREATE SCHEMA shoplake_v2;

CREATE TABLE shoplake_v2.datasets (
    dataset_id text PRIMARY KEY CHECK (dataset_id ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
    warehouse_key text NOT NULL CHECK (warehouse_key <> ''),
    snapshot_id text NOT NULL CHECK (snapshot_id <> ''),
    snapshot_high_watermark bigint NOT NULL CHECK (snapshot_high_watermark >= 0),
    snapshot_row_count bigint NOT NULL CHECK (snapshot_row_count > 0),
    received_snapshot_rows bigint NOT NULL DEFAULT 0 CHECK (received_snapshot_rows BETWEEN 0 AND snapshot_row_count),
    snapshot_ready boolean NOT NULL DEFAULT false,
    last_bronze_snapshot_id bigint CHECK (last_bronze_snapshot_id > 0),
    max_received_position bigint,
    contiguous_position bigint,
    applied_checkpoint bigint,
    published_checkpoint bigint,
    CHECK (max_received_position IS NULL OR max_received_position > snapshot_high_watermark),
    CHECK (snapshot_ready = (contiguous_position IS NOT NULL)),
    CHECK (contiguous_position BETWEEN snapshot_high_watermark
        AND coalesce(max_received_position, snapshot_high_watermark)),
    CHECK (applied_checkpoint IS NULL OR applied_checkpoint BETWEEN snapshot_high_watermark AND contiguous_position),
    CHECK (published_checkpoint IS NULL OR published_checkpoint BETWEEN snapshot_high_watermark AND applied_checkpoint),
    CHECK (applied_checkpoint IS NULL OR contiguous_position IS NOT NULL),
    CHECK (published_checkpoint IS NULL OR applied_checkpoint IS NOT NULL)
);

CREATE TABLE shoplake_v2.commit_groups (
    dataset_id text NOT NULL REFERENCES shoplake_v2.datasets,
    commit_group_id text NOT NULL CHECK (commit_group_id <> ''),
    expected_rows integer NOT NULL CHECK (expected_rows > 0),
    group_hash text NOT NULL CHECK (group_hash ~ '^[0-9a-f]{64}$'),
    status text NOT NULL DEFAULT 'PREPARED'
        CHECK (status IN ('PREPARED', 'COMMITTING', 'COMMIT_UNKNOWN', 'BRONZE_COMMITTED')),
    bronze_snapshot_id bigint,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dataset_id, commit_group_id),
    CHECK ((status = 'BRONZE_COMMITTED') = (bronze_snapshot_id IS NOT NULL)),
    CHECK (bronze_snapshot_id > 0)
);

CREATE TABLE shoplake_v2.source_batches (
    dataset_id text NOT NULL,
    batch_id text NOT NULL CHECK (batch_id <> ''),
    commit_group_id text NOT NULL,
    checksum text NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
    row_count integer NOT NULL CHECK (row_count BETWEEN 1 AND 25000),
    raw_manifest_uri text NOT NULL CHECK (raw_manifest_uri <> ''),
    PRIMARY KEY (dataset_id, batch_id),
    FOREIGN KEY (dataset_id, commit_group_id) REFERENCES shoplake_v2.commit_groups
);

CREATE TABLE shoplake_v2.event_registry (
    dataset_id text NOT NULL,
    event_id text NOT NULL CHECK (event_id <> ''),
    entity_type text NOT NULL CHECK (entity_type IN ('customer', 'product', 'order', 'order_item', 'return')),
    entity_id text NOT NULL CHECK (entity_id <> ''),
    source_version bigint NOT NULL CHECK (source_version > 0),
    payload_hash text NOT NULL CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    source_position bigint,
    transaction_id text,
    transaction_sequence integer,
    transaction_event_count integer,
    snapshot_sequence bigint,
    commit_group_id text NOT NULL,
    PRIMARY KEY (dataset_id, event_id),
    UNIQUE (dataset_id, source_position),
    UNIQUE (dataset_id, snapshot_sequence),
    UNIQUE (dataset_id, transaction_id, transaction_sequence),
    UNIQUE (dataset_id, entity_type, entity_id, source_version),
    FOREIGN KEY (dataset_id, commit_group_id) REFERENCES shoplake_v2.commit_groups,
    CHECK (
        (source_position IS NULL AND transaction_id IS NULL AND transaction_sequence IS NULL
            AND transaction_event_count IS NULL AND snapshot_sequence IS NOT NULL AND snapshot_sequence > 0)
        OR
        (source_position IS NOT NULL AND transaction_id IS NOT NULL AND transaction_id <> ''
            AND transaction_sequence IS NOT NULL AND transaction_event_count IS NOT NULL
            AND transaction_sequence BETWEEN 1 AND transaction_event_count
            AND source_position >= transaction_sequence AND snapshot_sequence IS NULL)
    )
);

CREATE TABLE shoplake_v2.source_transactions (
    dataset_id text NOT NULL REFERENCES shoplake_v2.datasets,
    transaction_id text NOT NULL CHECK (transaction_id <> ''),
    first_position bigint NOT NULL CHECK (first_position > 0),
    last_position bigint NOT NULL CHECK (last_position >= first_position),
    PRIMARY KEY (dataset_id, transaction_id),
    UNIQUE (dataset_id, first_position)
);

CREATE FUNCTION shoplake_v2.confirm_bronze_commit(
    p_dataset text, p_group text, p_snapshot_id bigint, p_events jsonb
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake_v2.datasets%ROWTYPE;
    commit_group shoplake_v2.commit_groups%ROWTYPE;
    received_position bigint;
    new_snapshot_rows bigint;
BEGIN
    SELECT * INTO STRICT dataset FROM shoplake_v2.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    SELECT * INTO STRICT commit_group FROM shoplake_v2.commit_groups
    WHERE dataset_id = p_dataset AND commit_group_id = p_group FOR UPDATE;

    IF commit_group.status = 'BRONZE_COMMITTED' AND commit_group.bronze_snapshot_id = p_snapshot_id THEN
        RETURN;
    END IF;
    IF commit_group.status NOT IN ('COMMITTING', 'COMMIT_UNKNOWN') OR p_snapshot_id IS NULL OR p_snapshot_id <= 0 THEN
        RAISE EXCEPTION 'Cannot confirm Bronze commit for group % in state %', p_group, commit_group.status;
    END IF;
    IF jsonb_typeof(p_events) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'Commit events must be a JSON array';
    END IF;
    IF jsonb_array_length(p_events) <> commit_group.expected_rows THEN
        RAISE EXCEPTION 'Incorrect event count for commit group %', p_group;
    END IF;

    IF EXISTS (
        SELECT 1 FROM jsonb_to_recordset(p_events) AS event(
            dataset_id text, snapshot_id text, snapshot_sequence bigint, source_position bigint
        )
        WHERE event.dataset_id IS DISTINCT FROM p_dataset
           OR (event.source_position IS NULL AND (
               event.snapshot_id IS DISTINCT FROM dataset.snapshot_id
               OR event.snapshot_sequence > dataset.snapshot_row_count
           ))
           OR (event.source_position IS NOT NULL AND (
               event.source_position <= dataset.snapshot_high_watermark OR event.snapshot_id IS NOT NULL
           ))
    ) THEN
        RAISE EXCEPTION 'Event is outside the dataset or snapshot boundary for group %', p_group;
    END IF;

    INSERT INTO shoplake_v2.source_transactions (dataset_id, transaction_id, first_position, last_position)
    SELECT DISTINCT p_dataset, transaction_id, source_position - transaction_sequence + 1,
        (source_position::numeric - transaction_sequence + transaction_event_count)::bigint
    FROM jsonb_populate_recordset(NULL::shoplake_v2.event_registry, p_events)
    WHERE source_position IS NOT NULL
    ON CONFLICT (dataset_id, transaction_id) DO NOTHING;

    IF EXISTS (
        SELECT 1
        FROM jsonb_populate_recordset(NULL::shoplake_v2.event_registry, p_events) AS event
        JOIN shoplake_v2.source_transactions AS tx USING (dataset_id, transaction_id)
        LEFT JOIN LATERAL (
            SELECT prior.last_position FROM shoplake_v2.source_transactions AS prior
            WHERE prior.dataset_id = p_dataset AND prior.first_position < tx.first_position
            ORDER BY prior.first_position DESC LIMIT 1
        ) AS previous ON true
        WHERE event.source_position IS NOT NULL AND (
            tx.first_position IS DISTINCT FROM event.source_position - event.transaction_sequence + 1
            OR tx.last_position IS DISTINCT FROM event.source_position::numeric
                - event.transaction_sequence + event.transaction_event_count
            OR tx.first_position <= dataset.snapshot_high_watermark
            OR previous.last_position >= tx.first_position
            OR EXISTS (
                SELECT 1 FROM shoplake_v2.source_transactions AS later
                WHERE later.dataset_id = p_dataset AND later.first_position > tx.first_position
                    AND later.first_position <= tx.last_position
            )
        )
    ) THEN
        RAISE EXCEPTION 'Conflicting transaction boundary in commit group %', p_group;
    END IF;

    WITH inserted AS (INSERT INTO shoplake_v2.event_registry (
        dataset_id, event_id, entity_type, entity_id, source_version, payload_hash,
        source_position, transaction_id, transaction_sequence, transaction_event_count,
        snapshot_sequence, commit_group_id
    )
    SELECT p_dataset, event_id, entity_type, entity_id, source_version, payload_hash,
        source_position, transaction_id, transaction_sequence, transaction_event_count,
        snapshot_sequence, p_group
    FROM jsonb_populate_recordset(NULL::shoplake_v2.event_registry, p_events)
    ON CONFLICT (dataset_id, event_id) DO NOTHING
    RETURNING snapshot_sequence)
    SELECT count(snapshot_sequence) INTO new_snapshot_rows FROM inserted;

    IF EXISTS (
        SELECT 1 FROM jsonb_populate_recordset(NULL::shoplake_v2.event_registry, p_events) AS event
        JOIN shoplake_v2.event_registry AS registered USING (dataset_id, event_id)
        WHERE ROW(event.entity_type, event.entity_id, event.source_version, event.payload_hash,
                  event.source_position, event.transaction_id, event.transaction_sequence,
                  event.transaction_event_count, event.snapshot_sequence)
              IS DISTINCT FROM
              ROW(registered.entity_type, registered.entity_id, registered.source_version, registered.payload_hash,
                  registered.source_position, registered.transaction_id, registered.transaction_sequence,
                  registered.transaction_event_count, registered.snapshot_sequence)
    ) THEN
        RAISE EXCEPTION 'Conflicting redelivery in commit group %', p_group;
    END IF;

    SELECT max(event.source_position) INTO received_position
    FROM jsonb_to_recordset(p_events) AS event(source_position bigint);
    UPDATE shoplake_v2.datasets
    SET max_received_position = greatest(max_received_position, received_position),
        last_bronze_snapshot_id = p_snapshot_id,
        received_snapshot_rows = received_snapshot_rows + new_snapshot_rows
    WHERE dataset_id = p_dataset;

    UPDATE shoplake_v2.commit_groups
    SET status = 'BRONZE_COMMITTED', bronze_snapshot_id = p_snapshot_id
    WHERE dataset_id = p_dataset AND commit_group_id = p_group;
END;
$$;

CREATE FUNCTION shoplake_v2.mark_snapshot_ready(p_dataset text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake_v2.datasets%ROWTYPE;
    row_total bigint;
    first_sequence bigint;
    last_sequence bigint;
BEGIN
    SELECT * INTO STRICT dataset FROM shoplake_v2.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    IF dataset.snapshot_ready THEN
        RETURN dataset.snapshot_high_watermark;
    END IF;

    SELECT count(*), min(snapshot_sequence), max(snapshot_sequence)
    INTO row_total, first_sequence, last_sequence
    FROM shoplake_v2.event_registry
    WHERE dataset_id = p_dataset AND snapshot_sequence IS NOT NULL;

    IF row_total <> dataset.snapshot_row_count OR first_sequence <> 1
        OR last_sequence <> dataset.snapshot_row_count THEN
        RAISE EXCEPTION 'Snapshot sequence is incomplete for dataset %', p_dataset;
    END IF;

    UPDATE shoplake_v2.datasets
    SET snapshot_ready = true, contiguous_position = dataset.snapshot_high_watermark
    WHERE dataset_id = p_dataset;
    RETURN dataset.snapshot_high_watermark;
END;
$$;

CREATE FUNCTION shoplake_v2.advance_contiguous(p_dataset text, p_window integer DEFAULT 25000)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake_v2.datasets%ROWTYPE;
    leading_count integer;
    next_position bigint;
BEGIN
    IF p_window IS NULL OR p_window < 1 THEN
        RAISE EXCEPTION 'Checkpoint window must be positive';
    END IF;
    SELECT * INTO STRICT dataset FROM shoplake_v2.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    IF NOT dataset.snapshot_ready OR dataset.max_received_position IS NULL
        OR dataset.contiguous_position = dataset.max_received_position THEN
        RETURN dataset.contiguous_position;
    END IF;

    SELECT transaction_event_count INTO leading_count
    FROM shoplake_v2.event_registry
    WHERE dataset_id = p_dataset AND source_position = dataset.contiguous_position + 1
        AND transaction_sequence = 1;
    IF NOT FOUND THEN
        RETURN dataset.contiguous_position;
    END IF;

    WITH transaction_members AS (
        SELECT source_position - transaction_sequence + 1 AS first_position,
            min(transaction_id) AS first_id, max(transaction_id) AS last_id,
            min(transaction_event_count) AS first_count, max(transaction_event_count) AS last_count,
            count(*) AS member_count, max(source_position) AS last_position
        FROM shoplake_v2.event_registry
        WHERE dataset_id = p_dataset AND source_position > dataset.contiguous_position
            AND source_position <= least(dataset.max_received_position::numeric,
                dataset.contiguous_position::numeric + greatest(p_window, leading_count))::bigint
        GROUP BY source_position - transaction_sequence + 1
    ), complete AS (
        SELECT first_position, last_position,
            lag(last_position, 1, dataset.contiguous_position) OVER (ORDER BY first_position) AS previous_end
        FROM transaction_members
        WHERE first_id = last_id AND first_count = last_count AND first_count = member_count
    ), bounded AS (
        SELECT first_position, last_position,
            min(first_position) FILTER (WHERE first_position <> previous_end + 1) OVER () AS first_gap
        FROM complete
    )
    SELECT coalesce(max(last_position), dataset.contiguous_position) INTO next_position
    FROM bounded WHERE first_gap IS NULL OR first_position < first_gap;

    UPDATE shoplake_v2.datasets SET contiguous_position = next_position WHERE dataset_id = p_dataset;
    RETURN next_position;
END;
$$;
