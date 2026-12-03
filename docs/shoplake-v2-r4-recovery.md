# ShopLake v2 ingestion recovery acceptance

Verified on 2026-12-04 on the k3d ShopLake lab with Java 21, Maven 3.9.12, Lakekeeper, SeaweedFS, Trino, and PostgreSQL. Java commit `7841b2a` ran against migrations V001 and V002 from `d346199`. The drill used PostgreSQL database `shoplake_r4_live`, datasets `shoplake-r4-live` and `shoplake-r4-group`, and the isolated Bronze namespaces `v2_r4live_bronze` and `v2_r4group_bronze`.

## Prepare a fresh scope

Use the [Java build and environment setup](../java/README.md). The commands below assume the three files under `fixtures/v2/` and a fresh dataset. These fixtures contain a snapshot of four entities at H=100 and two batches carrying one member each of a CDC transaction at positions 101 and 102.

Create a separate control database and apply both PostgreSQL migrations. Initialize dataset `shoplake-tiny-v2` in that database with the Lakekeeper warehouse UUID, snapshot ID `H100`, H=100 and snapshot row count 4.

```sql
INSERT INTO shoplake_v2.datasets (
    dataset_id, warehouse_key, snapshot_id, snapshot_high_watermark, snapshot_row_count
) VALUES ('shoplake-tiny-v2', '<warehouse UUID>', 'H100', 100, 4);
```

Use a fresh Bronze namespace for each drill. On a shared warehouse that already holds this dataset's Raw objects, assign a new dataset ID for the drill. Replace the ID in each manifest and its JSONL bytes, recompute each manifest checksum over the new JSONL bytes, and initialize the matching dataset ID in PostgreSQL.

## Interrupt before the Iceberg commit

```bash
JAR=java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar
SHOPLAKE_V2_TEST_FAILURE=after_parquet \
  java -jar "$JAR" ingest-v2 --namespace v2_r4live_bronze \
  --manifest fixtures/v2/S01.manifest.json
```

The command exits nonzero after writing Parquet. Check that the group is `PREPARED`, with zero registered events and zero durable writer owners. Run the command again with the fault variable unset. It commits four Bronze rows and registers the snapshot. The validation path permits a fresh append here because the prior execution stopped before the catalog commit.

```sql
SELECT status, expected_rows, bronze_snapshot_id FROM shoplake_v2.commit_groups;
SELECT count(*) FROM shoplake_v2.event_registry;
SELECT count(*) FROM shoplake_v2.writer_ownership;
SELECT shoplake_v2.mark_snapshot_ready('shoplake-tiny-v2');
```

The last query returns 100 once the complete snapshot is registered.

## Interrupt after the Iceberg commit

```bash
SHOPLAKE_V2_TEST_FAILURE=after_iceberg_commit \
  java -jar "$JAR" ingest-v2 --namespace v2_r4live_bronze \
  --manifest fixtures/v2/C102.manifest.json
```

The command exits nonzero with the commit group ID and durable owner UUID. Inspect the group and confirm it is `COMMIT_UNKNOWN`. A regular retry is blocked while the durable claim exists. After the previous execution has stopped, rerun the identical manifest with the owner UUID and the fault variable unset.

```bash
java -jar "$JAR" ingest-v2 --namespace v2_r4live_bronze \
  --manifest fixtures/v2/C102.manifest.json --recover-owner "$EXISTING_OWNER"
```

Call `advance_contiguous` after recovery. It returns 100 because C102 is the second member of a transaction whose first member has yet to arrive.

```sql
SELECT shoplake_v2.advance_contiguous('shoplake-tiny-v2');
```

Commit C101 and run the query again. It returns 102 after observing both transaction members.

```bash
java -jar "$JAR" ingest-v2 --namespace v2_r4live_bronze \
  --manifest fixtures/v2/C101.manifest.json
```

Recovery returned the original C102 snapshot, registered its row and released the durable claim. Replaying all three batches returned the three original snapshots and left six unique registry rows.

## Verify grouped writes and immutable Raw

In a fresh dataset and namespace, pass S01, C101 and C102 to one `ingest-v2` command. Trino returned six rows and one distinct commit group. The database recorded three source batch identities pointing at that group. Replaying just C102 returned the original grouped snapshot. Modifying the C102 manifest by adding whitespace caused an immutable-object conflict before another Iceberg append.

```sql
SELECT count(*) AS bronze_rows, count(DISTINCT commit_group_id) AS commit_groups
FROM lakehouse.v2_r4group_bronze.events;
```

Download both Raw objects per batch from the following paths and compare each against its original bytes. The drill verified all six byte comparisons.

```text
v2/dataset_id=<dataset>/snapshot/snapshot_id=H100/batch_id=S01/events.jsonl
v2/dataset_id=<dataset>/snapshot/snapshot_id=H100/batch_id=S01/manifest.json
v2/dataset_id=<dataset>/cdc/batch_id=C101/events.jsonl
v2/dataset_id=<dataset>/cdc/batch_id=C101/manifest.json
v2/dataset_id=<dataset>/cdc/batch_id=C102/events.jsonl
v2/dataset_id=<dataset>/cdc/batch_id=C102/manifest.json
```

## Restore the control database and Raw objects

The restore drill copied the entire `shoplake_v2` control schema to a new PostgreSQL database named `shoplake_r4_restore` and uploaded the backed-up Raw bytes to a separate SeaweedFS prefix.

```bash
pg_dump --schema=shoplake_v2 --no-owner --no-acl shoplake_r4_live > control-schema.sql
psql -X -v ON_ERROR_STOP=1 -d shoplake_r4_restore -f control-schema.sql
```

Compare dataset metadata, ordered event registry rows, batch rows, commit group rows and transaction rows between the databases. The restored dataset had six event rows, three confirmed commit groups, no pending writer claim, the same Bronze snapshot IDs, and a contiguous checkpoint of 102. For Raw, record the key, byte count and SHA-256 for each original object, upload the checked backup bytes to the isolated prefix, and verify all six restored byte counts and hashes. This drill restores the PostgreSQL control schema and Raw objects. It does not cover rebuilding Iceberg catalog metadata or restoring a published Gold report.
