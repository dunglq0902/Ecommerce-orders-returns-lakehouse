# ShopLake Java

Build the Java 21 reactor with `java/mvnw.cmd -f java/pom.xml verify` on Windows or `./java/mvnw -f java/pom.xml verify` on Linux.

## Ingestion

For the H=100 [fixture](../fixtures/README.md), export the [application settings](../.env.example) with `SCHEMA_PREFIX=tiny` and `TRINO_SCHEMA=tiny_bronze`. Use the same warehouse, ops database and environment for initialization and Java ingestion.

```text
shoplake migrate
shoplake init-dataset --dataset shoplake-tiny --snapshot-id H100 --high-watermark 100 --snapshot-rows 4
```

`validate` checks the local files offline. Select at most 16 manifests from one dataset, with at most 25,000 rows and 64 MiB of combined source bytes. The command validates the entire selection before writing and derives the group checksum from the sorted batch IDs, JSONL checksums and exact manifest bytes.

```text
java -jar java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar validate --manifest fixtures/S01.manifest.json
java -jar java/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar ingest --namespace tiny_bronze --manifest fixtures/S01.manifest.json
```

Ingestion requires `S3_RAW_BUCKET` and `OPS_POSTGRES_DSN`. The PostgreSQL connection accepts a standard `postgresql://` URI with URI-encoded credentials or an explicit `--jdbc-url`. JDBC usernames and passwords can be passed through `OPS_POSTGRES_USER` and `OPS_POSTGRES_PASSWORD`. The table is bound to the initialized dataset and warehouse and keeps that binding in its Iceberg table properties.

Each batch stores its exact source data and manifest under `s3://<raw-bucket>/dataset_id=<dataset>/`, with the manifest made visible last. PostgreSQL records the immutable group and batch membership before the Iceberg append starts. An append writes one snapshot for the group. The registry becomes eligible for checkpoint processing only after Java verifies the snapshot summary and every expected Bronze row. Known batches retain their original group. The coordinator owns snapshot readiness, strict CDC checkpoints and publication.

### Restart and recovery

The PostgreSQL advisory session lock serializes cooperative warehouse writers. A durable owner row keeps another writer from taking over if a process dies during a commit. A failed or missing response can leave a group in `COMMITTING` or `COMMIT_UNKNOWN`. Verify that the previous process and remote commit have stopped. Retrieve the owner UUID from `shoplake.writer_ownership` and repeat the original manifest selection with `--recover-owner <UUID>`. Java verifies the original Iceberg snapshot and registers it without writing another one.

If the original commit is definitively absent and its execution has stopped, `--retry-uncommitted` with the owner UUID permits a fresh append after checking Iceberg again. Keep the original manifests and referenced snapshots available throughout recovery. A change in manifest membership, content or Raw location fails verification.

On an isolated fixture dataset, `SHOPLAKE_TEST_FAILURE=after_parquet` interrupts before the commit and `SHOPLAKE_TEST_FAILURE=after_iceberg_commit` interrupts before PostgreSQL registration. Unset the variable when retrying. Failure before a commit may leave an unreferenced Parquet file for Iceberg maintenance.
