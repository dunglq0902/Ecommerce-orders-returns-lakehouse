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
