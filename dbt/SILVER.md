# Silver

Silver stores one current entity row per dataset, entity type and entity ID. Versions and timestamps come from the source. A higher source version replaces the row, including a tombstone. An older source version can remain in Bronze without replacing current state. The core dataset_id, entity_type, entity_id, source_version, event_id and payload_json columns feed Gold. Silver also stores the canonical content hash, operation and microsecond timestamp.

## Run order

The [runtime](../src/shoplake/runtime.py) invokes the macros with `dbt run-operation`. Its `cycle` command includes ingestion. Use `transform` for batches already registered in Bronze. The [naming macros](macros/names.sql) resolve `<prefix>_bronze.events` and `<prefix>_transform` for Silver, Gold and per-run tables.

The PostgreSQL control plane obtains the writer lock, confirms Bronze and its event registry, and freezes a complete transaction window and the corresponding Iceberg snapshot ID. It owns cross-window event identity and position conflicts, snapshot completeness at H, and the validity of checkpoint boundaries. A fenced run uses a new schema-scoped run key and the same arguments on retry.

1. Call prepare_silver with schema_prefix, run_key, dataset_id, w_start, w_end and bronze_snapshot_id. If w_start is null, w_end is the verified snapshot boundary H and Silver loads the snapshot only. For CDC, supply the previous applied checkpoint as w_start and a strictly larger w_end. Silver reads CDC positions in (w_start, w_end] from the pinned Bronze version, and verifies the selected coverage.
2. Call prepare_gold before applying Silver. Gold captures the affected order and group keys from the frozen input and the current state.
3. Call apply_silver with schema_prefix, run_key and dataset_id. It detects conflicts inside the window and against current entity versions, checks status transitions and immutable sale attributes across new versions, and validates the prospective active parents and refund limits. It then merges only the newest version per changed entity.
4. Call verify_silver with the same arguments. It checks that the merged state contains the newest version for every key in the frozen delta or an already newer version. Call `apply_gold` and `verify_gold` with the same arguments. The coordinator records both Gold snapshot IDs before publication.

The delta and window metadata persist in Iceberg. An existing run key can reuse these tables only for the same dataset, window and Bronze snapshot. For snapshot loading the control registry supplies the expected snapshot identity and total. Silver verifies sequence coverage within the pinned snapshot. For CDC, duplicate delivery rows with identical content and positions collapse in the delta. There must be exactly one projected row per position. Quality checks use the affected keys and current state, including sibling refunds at the affected sale items. These checks may query Silver partitions for relationships such as product deletion and current order items, regardless of the size of the Bronze history.

An operator may expire run tables only after the control plane closes the replay or retry window. The runner keeps the warehouse writer lock across Silver, Gold, and publication. Old runs require the control plane's explicit replay path.

## Live acceptance

Run from the repository root in the dbt environment with pytest and the Trino Python client. Set SHOPLAKE_TEST_TRINO_PORT to an active localhost Trino endpoint and optionally SHOPLAKE_TEST_TRINO_CATALOG if the catalog differs from lakehouse.

    python -m pytest -q tests/integration/test_incremental_silver.py

The test uses unique silver_* schemas. It verifies bootstrap, a missing position, a late refund that affects the original sale day, retries, stale versions, conflicting versions and refund limits. Its direct test Bronze inserts exercise Silver and Gold separately from Java ingestion and PostgreSQL control.
