# ShopLake source contracts

The JSON Schemas pin the JSON shapes for [v1](schemas/v1) and [v2](schemas/v2). Resolve schema references from the checked-in files by their $id values. The identifiers are local registry keys and require no network access. The [Bronze projection](schemas/v2/bronze-projection.json) uses Iceberg field IDs, preserves the v1 columns, and includes the v2 lineage and ordering fields. See [canonicalization](canonicalization.md) for byte-level requirements and [strict checkpoints](checkpoints.md) for the cross-record rules.

A source batch consists of a manifest and the exact UTF-8 JSONL object it names. The producer uploads data first and makes the manifest discoverable last. Keep the 64 KiB manifest, 32 MiB data, and 25,000-row limits. Smaller source batches may share one bounded Iceberg append commit, as long as each batch retains its own identity, checksum and physical row numbers. File names are relative JSONL paths under the manifest directory, and prefix escape through relative paths or links is invalid. Empty lines, duplicate JSON keys, extra fields, non-finite numbers and fractional representations of integer fields are invalid. A single final LF is allowed.

## Source versions

| Field | V1 | V2 |
|---|---|---|
| Version selector | Event schema_version 1, unversioned manifest | schema_version 2 on events and manifests |
| Batch checksum | checksum or legacy sha256 | checksum only |
| Entity types | Product, order, order item, return | V1 entities plus customer |
| Order ownership | No customer field | Required customer_id |
| Delivery identity | Batch and physical row | Dataset, batch and physical row, with snapshot or CDC metadata |
| Mutations | Full-state payload | Full-state payload including the final state on DELETE |

Each line belongs to exactly the dataset, record type, and source system declared by its v2 manifest. A CDC manifest records the minimum and maximum positions actually present. The range can contain holes. A snapshot manifest records a consecutive interval of global snapshot sequences. In its JSONL file the rows are in sequence order.

The source SQL keys are dataset-scoped. A dataset ID is a lowercase path segment of up to 63 characters and may contain hyphens. Pass it as a data value in SQL. A changed seed, configuration, source contract or snapshot boundary requires a newly identified dataset. Within a dataset, use customer segments prospect, regular, frequent and vip. Treat all customer example contact fields as synthetic.

Schema validation covers the shape and range rules. Readers apply the remaining semantic checks before committing a batch:

- Match the envelope entity ID to the payload primary key and match the envelope, payload and manifest source systems.
- Validate calendar timestamps and normalize their offsets. Check payload chronology with created_at ≤ updated_at. A deletion, order completion or return timestamp lies within that interval. completed_at is present exactly for completed orders.
- Check that the sale amount is an exact signed 64-bit result equal to quantity × unit_price_vnd. A JSON token such as 1.0 or true cannot stand for an integer even when a schema validator interprets numeric equality permissively.
- SNAPSHOT captures a full active entity. CDC INSERT or UPDATE carries an active full state with deleted_at null. DELETE is a full-state tombstone with a deletion timestamp. Validate sequence and position arithmetic without overflow.
- Verify exact object byte checksum, row count, source metadata and sequence or position bounds. Deduplicate and reconcile identities across deliveries before making rows eligible for strict processing. FK integrity, status transitions and aggregate refund limits are checked against the relevant source state before publishing.

## Bronze projection

The 15 v1 Iceberg fields retain their IDs, names, types and nullability. V1 compatibility writes set the ten added fields to null. V2 writes require dataset_id, record_type, operation and commit_group_id, then populate either snapshot_id and snapshot_sequence or the CDC source position and transaction fields. Iceberg long and int map to Trino BIGINT and INTEGER. Iceberg timestamptz maps to TIMESTAMP(6) WITH TIME ZONE. source_row starts at 1 and batch_checksum is the exact source object SHA-256. occurred_at comes from the source event, received_at comes from the manifest, and ingested_at is assigned at ingest.

Run the verification suite from the repository root with PYTHONPATH set to src and an environment with the project's Python ingestion dependencies plus pytest and jsonschema 4.x.

    python -m pytest -q contracts/test_contract_fixtures.py
