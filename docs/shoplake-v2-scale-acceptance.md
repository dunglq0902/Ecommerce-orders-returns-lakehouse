# ShopLake V2 acceptance at scale

The Standard gate needs 5,110,000 snapshot records, 5,000,000 CDC records, an Iceberg Bronze count of 10,110,000 at the published snapshot, and both immutable Gold CSVs matching the SQLite oracle at the same checkpoint. The acceptance program pins the Bronze and Gold snapshots and validates the manifest and report checksums. It streams copies of the CSVs to scratch disk for independent comparison.

## Run in an isolated Compose project

Use a dedicated checkout with a fresh `infra/.runtime` directory so credentials, warehouse discovery, and catalog configuration belong to the acceptance cluster. The overlay changes the loopback endpoints to `15432`, `18333`, `18181`, and `18080`. The `shoplake-r7-standard` project name isolates the networks and volumes. The ordinary 64-volume lab has approximately 8 GiB of nominal object capacity. Landing and Raw copies alone need 13.14 GB before Iceberg or reports. The overlay provides 48 GiB of nominal SeaweedFS capacity and a separate Trino spill volume. Check free Docker disk for objects, database indexes, reports, and up to 32 GB of query spill. Run one heavy acceptance cluster at a time.

The Trino overlay uses a 3 GiB JVM heap within a 3.75 GiB container limit, a 2.2 GB query memory limit, and partitioned joins. This profile is a measured configuration only after the run records its results. The spill settings follow [Trino's spilling properties](https://trino.io/docs/current/admin/properties-spilling.html). Compose needs support for [port list replacement](https://docs.docker.com/reference/compose-file/merge/#replace-value).

```powershell
$root = (Resolve-Path .).Path
$spool = (Resolve-Path '<verified Standard spool>').Path
$compose = @('-p', 'shoplake-r7-standard', '--env-file', 'infra/.runtime/compose.env',
    '-f', 'infra/compose.yaml', '-f', 'infra/compose.standard.yaml')
python infra/scripts/bootstrap.py prepare
docker compose @compose config --quiet
docker compose @compose up -d --wait postgres seaweedfs lakekeeper
python infra/scripts/bootstrap.py initialize --catalog-url http://127.0.0.1:18181 --s3-url http://127.0.0.1:18333
docker compose @compose up -d --wait trino
docker compose @compose --profile tools build v2-worker
docker compose @compose run --rm -e SCHEMA_PREFIX=v2_r7_standard -e PYTHONPATH=/acceptance `
    -v "${root}:/acceptance:ro" -v "${spool}:/source:ro" `
    --entrypoint python v2-worker -m benchmarks.v2_scale_acceptance `
    --source /source --scratch /app/data --profile standard `
    --landing-prefix s3://raw/v2/r7/standard/
```

The worker uses service DNS names and credentials generated in that checkout. For source-only validation use `--inspect`. `--through snapshot` stops after the snapshot is published, while `--through cdc` stops after the final CDC checkpoint and pinned Bronze row count. Run again with `--through verify` to compare both reports. The intermediate results carry `gate_complete: false`. Restart with the same dataset, schema, and prefix to reuse committed batches. A durable writer intent after a failed run must be reconciled with the existing ShopLake recovery procedure. The program preserves the Compose volumes. `docker compose @compose stop` releases resources without removing the run data.

The checkpoint window defaults to 250,000 CDC events for this backfill. The per-cycle group limit defaults to eight, and the runtime caps each group at 25,000 rows and 64 MiB. The program emits per-cycle checkpoint and confirmed-batch progress, elapsed and CPU time, the runner container's peak memory when the cgroup reports it, and the available scratch disk. It records the pinned Bronze count, physical file count and size, report checksums, Gold snapshots, and oracle totals for the final point.
