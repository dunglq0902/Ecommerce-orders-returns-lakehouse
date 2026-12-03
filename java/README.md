# ShopLake Java ingestion

The Maven reactor contains the Java 21 v1 compatibility reader, Iceberg writer and CLI. The wrapper pins Maven 3.9.12 and verifies the distribution checksum.

## Build and test

From the repository root, use `./java/mvnw -B -f java/pom.xml verify` on Linux or `.\java\mvnw.cmd -B -f java/pom.xml verify` on Windows. The executable jar is `java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar`.

The tests compare all ten tiny event hashes with the existing Python implementation and exercise an actual Parquet append, retry and conflicting batch in a local Iceberg catalog.

## Validate a tiny fixture

```text
java -jar java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar validate --manifest fixtures/tiny/B01.manifest.json --manifest fixtures/tiny/B02.manifest.json --manifest fixtures/tiny/B03.manifest.json --events
```

The output identifies each batch, its raw-byte SHA-256 checksum, row count and optional canonical event hashes. Manifests are limited to 64 KiB, payloads to 32 MiB and each batch to 25,000 rows. All specified manifests must pass validation before the catalog is accessed.

## Ingest into an isolated Bronze namespace

Supply an initialized Lakekeeper warehouse and static SeaweedFS credentials in the process environment.

| Variable | Purpose |
| --- | --- |
| `CATALOG_URI` | Iceberg REST endpoint, including the `/catalog` context path |
| `CATALOG_WAREHOUSE` | Lakekeeper warehouse name. Defaults to `shoplake`. |
| `WAREHOUSE_ID` | Optional expected Lakekeeper warehouse UUID |
| `CATALOG_TOKEN` or `CATALOG_CREDENTIAL` | Optional catalog authentication |
| `S3_ENDPOINT_URL` | SeaweedFS S3 endpoint reachable from the Java process |
| `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` | Static S3 credentials |
| `S3_REGION` | S3 signing region. Defaults to `us-east-1`. |

```text
java -jar java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar ingest --namespace shoplake_v2_bronze --manifest fixtures/tiny/B01.manifest.json --manifest fixtures/tiny/B02.manifest.json --manifest fixtures/tiny/B03.manifest.json
```

This writes `shoplake_v2_bronze.events` as an Iceberg v2 table, with one Parquet append and snapshot per new batch. It preserves the original 15 field IDs and adds nullable v2 lineage fields, which are empty for these v1 events. The command reports the snapshot ID for each batch. An identical rerun verifies checksum, physical row number, event ID and payload hash against Bronze and returns the original snapshot with `replayed=true`.

With the lab Trino catalog, verify the visible counts using:

```sql
SELECT batch_id, count(*)
FROM lakehouse.shoplake_v2_bronze.events
GROUP BY batch_id
ORDER BY batch_id;
```

Use a single writer per compatibility namespace, process small groups of local fixtures, and retain their Iceberg snapshots while verifying replay. This compatibility entry point records the local file URI. The durable commit-intent, immutable Raw upload and strict checkpoint protocols belong to the v2 ingestion path.

## V2 ingestion

Initialize the dataset with the v2 coordinator before running Java. Apply PostgreSQL control and orchestration migrations in the same database first. Select at most 16 manifests from one dataset, with at most 25,000 rows and 64 MiB of combined source bytes. The command validates the entire selection before writing and derives the group checksum from the sorted batch IDs, JSONL checksums and exact manifest bytes.

```text
java -jar java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar validate-v2 --manifest fixtures/v2/S01.manifest.json
java -jar java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar ingest-v2 --namespace v2_tiny_bronze --manifest fixtures/v2/S01.manifest.json
```

V2 additionally uses `S3_RAW_BUCKET` and `OPS_POSTGRES_DSN`. The PostgreSQL connection accepts a standard `postgresql://` URI with URI-encoded credentials or an explicit `--jdbc-url`. JDBC usernames and passwords can be passed through `OPS_POSTGRES_USER` and `OPS_POSTGRES_PASSWORD`. The table is bound to the initialized dataset and warehouse and keeps that binding in its Iceberg table properties.

Each batch stores its exact source data and manifest under `s3://<raw-bucket>/v2/dataset_id=<dataset>/`, with the manifest made visible last. PostgreSQL records the immutable group and batch membership before the Iceberg append starts. An append writes one snapshot for the group. The registry becomes eligible for checkpoint processing only after Java verifies the snapshot summary and every expected Bronze row. Known batches retain their original group. The coordinator owns snapshot readiness, strict CDC checkpoints and publication.

### Restart and recovery

The PostgreSQL advisory session lock serializes cooperative warehouse writers. A durable owner row keeps another writer from taking over if a process dies during a commit. A failed or missing response can leave a group in `COMMITTING` or `COMMIT_UNKNOWN`. Verify that the previous process and remote commit have stopped. Retrieve the owner UUID from `shoplake_v2.writer_ownership` and repeat the original manifest selection with `--recover-owner <UUID>`. Java verifies the original Iceberg snapshot and registers it without writing another one.

If the original commit is definitively absent and its execution has stopped, `--retry-uncommitted` with the owner UUID permits a fresh append after checking Iceberg again. Keep the original manifests and referenced snapshots available throughout recovery. A change in manifest membership, content or Raw location fails verification.

On an isolated fixture dataset, `SHOPLAKE_V2_TEST_FAILURE=after_parquet` interrupts before the commit and `SHOPLAKE_V2_TEST_FAILURE=after_iceberg_commit` interrupts before PostgreSQL registration. Unset the variable when retrying. Failure before a commit may leave an unreferenced Parquet file for Iceberg maintenance.
