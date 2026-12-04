# ShopLake V2 load acceptance

The driver generates deterministic events with the Java source jar. It distributes CDC batches over an exact monotonic schedule and uploads event bytes followed by each manifest to SeaweedFS. It runs the normal Java ingestion, PostgreSQL checkpoint, dbt/Trino and report publication path through `shoplake.v2_runtime cycle`.

## Modes

| Mode | Default source profile | Rate | Offered window | CDC events | Gate |
|---|---|---:|---:|---:|---|
| `smoke` | Tiny | 5 EPS | 10 s | 50 | Verify complete delivery and publication |
| `normal` | Development | 50 EPS | 60 min | 180,000 | p95 publication lag < 600 s |
| `peak` | Development | 200 EPS | 30 min | 360,000 | Full publication within 1,800 s after the offered window |

The Development snapshot has 51,100 rows, with seed 42 unless supplied otherwise. Snapshot publication at W=0 completes before the timed CDC window. Normal and peak stage a batch every 30 seconds. The driver starts a cycle every 60 seconds and catches up on schedule when an earlier cycle overruns. Each cycle consumes up to four batches. All timestamps used for acceptance come from S3 `LastModified` and the publication transaction timestamp in PostgreSQL.

The gate checks the exact expected count and each batch's position range and arrival schedule. The allowed arrival offset is between one second early for S3 timestamp granularity and five seconds late for storage jitter. p95 weights each event by the first checkpoint that covers its position. Peak drain uses the end of the offered window as its origin. A bulk upload or a shortened smoke cannot satisfy either release gate.

## Isolated Compose run

Build the V2 worker image and run the trials serially. Use a new output directory each time. The driver starts a fresh Compose project per mode with its own loopback ports, database and object volumes. It stops each project at the end of its mode and retains its volumes, result logs and private configuration. Record the image digest, mounted runtime revision and resource limits from `environment.json`.

```powershell
docker build -f infra/docker/v2-worker.Dockerfile -t shoplake-v2-worker:r7 .
$env:PYTHONPATH = 'src'
python infra/scripts/v2_load_lab.py --mode smoke --worker-image shoplake-v2-worker:r7 --output evidence/load-smoke
python infra/scripts/v2_load_lab.py --mode normal --mode peak --worker-image shoplake-v2-worker:r7 --output evidence/load-acceptance
```

The result JSON records S3 arrival ranges, publication checkpoints, delivery bytes, Bronze file count and size, commit groups, report row counts and the worker's peak child RSS on Linux. Save the per-mode logs and identify the worker image and host resource limits in acceptance records. Measure server working sets separately when comparing cluster resource claims.

To recalculate a gate against the retained lab, use `python -m benchmarks.v2_publication_lag` with the same dataset, landing prefix, source positions and `--load-start` value from the driver's `load_window` record.

## Verified smoke

The isolated Compose trial `shoplake-load-a13c36ee70` published W=0, then W=25 and W=50. Its two manifests landed 32 ms and 48 ms after their scheduled offers. It verified 73 Bronze records in three files, both report files at W=50 and no remaining writer owner or pending CDC. The 50-event smoke's p95 was 81.958 s from S3 landing to publication.
