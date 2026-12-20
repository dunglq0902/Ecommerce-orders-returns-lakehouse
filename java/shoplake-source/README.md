# ShopLake Java source

This module writes seed-reproducible JSONL batches to a local spool and delivers exact bytes to an S3-compatible landing prefix. Generator and producer can run separately. The continuous command runs them in sequence one chunk at a time and persists the next position after all completed manifests have landed.

## Build and run

From the repository root, use the Maven wrapper with Java 21.

    java/mvnw.cmd -f java/shoplake-source/pom.xml package

    java -jar java/shoplake-source/target/shoplake-source-0.1.0-SNAPSHOT.jar generate snapshot --profile tiny --dataset example-tiny --spool data/source
    java -jar java/shoplake-source/target/shoplake-source-0.1.0-SNAPSHOT.jar generate history --profile tiny --dataset example-tiny --spool data/source --events 10
    java -jar java/shoplake-source/target/shoplake-source-0.1.0-SNAPSHOT.jar produce --spool data/source --landing-uri s3://landing/example-tiny/
    java -jar java/shoplake-source/target/shoplake-source-0.1.0-SNAPSHOT.jar generate continuous --profile tiny --dataset example-tiny --spool data/source --landing-uri s3://landing/example-tiny/ --from-position 11 --chunk-events 1000 --rate 200

Use S3_ENDPOINT_URL, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY and S3_REGION for the pre-provisioned destination. Source summaries print JSON with dataset_id, snapshot_id, snapshot_high_watermark, snapshot_row_count, batch and row counts, and CDC interval bounds when available.

## Profiles

| Profile | Customers | Products | Orders | Snapshot rows | Default CDC rows |
|---|---:|---:|---:|---:|---:|
| Tiny | 5 | 3 | 3 | 23 | 10 |
| Development | 1,000 | 100 | 10,000 | 51,100 | 50,000 |
| Pilot | 10,000 | 1,000 | 100,000 | 511,000 | 500,000 |
| Standard | 100,000 | 10,000 | 1,000,000 | 5,110,000 | 5,000,000 |

Snapshot H defaults to 0, and seed defaults to 42. All paths in a spool share one dataset, seed, profile and H. Use a new dataset ID and a new spool for a new configuration. Snapshot orders produce four sale items each. Standard seeds preserve the 20k/50k/25k/5k customer segment counts and assign snapshot orders 150k/500k/350k across the purchasing segments. The SKU mix favors a small group of products.

CDC cycles across a two-event order/item transaction, a return request, a late partial refund and a product category update. Historical generation defaults to H+1, and --from-position recreates any later interval from the same seed. A source interval or batch can split the order/item transaction. The strict checkpoint waits for both positions. Default profile counts and the default continuous chunk size end on complete transaction boundaries when started at H+1 or after a complete default history.

## Delivery and restart

Source batches are limited to 25,000 rows and 32 MiB. The generator writes and closes the data file before atomically finalizing its manifest. An existing file at the same source interval must have identical bytes. The producer verifies the local data hash, uses a destination-scoped spool cursor and uploads the data before the manifest. It verifies the raw bytes of existing S3 objects during retries. The destination must support conditional PutObject for safe concurrent writes. Use one writer per spool. An incomplete remote handoff leaves the cursor unadvanced and can be retried by rerunning the same command.

Use --rate for average events per second and smaller --batch-rows or --chunk-events to reduce publication bursts. Use --max-batches for finite handoffs or --watch to wait for new input. An optional --ack-dir with --max-unacked-batches caps the number of unacknowledged manifests. If configured, the collector must create <batch_id>.ack files once batches are durably accepted. The continuous command bounds generation ahead of S3 delivery to a single chunk and advances its cursor after delivery. Store the spool and cursor on a persistent volume and allocate disk for the retained source files.

For continuous generation, pass both `--ack-dir` and `--max-unacked-batches N` to bound outstanding batches. The direct CLI defaults to 0 (unlimited). A full window pauses new chunks and delivery until the collector acknowledges a committed batch. A restart resumes at the persisted cursor and retries unfinished delivery. Keep the same seed, batch and chunk sizes when resuming. Retained files still require disk space.
