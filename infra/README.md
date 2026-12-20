# Run ShopLake on Docker Compose

Use Docker Desktop with Linux containers and the [repository virtual environment](../README.md#verify-the-checkout). Run PowerShell from the repository root. Use a fresh lab with free loopback ports 5432, 8333, 8181 and 8080. Keep the generated credentials and data private.

```powershell
./infra/scripts/compose.ps1 up
./infra/scripts/compose.ps1 status
./infra/scripts/compose.ps1 build
```

The wrapper uses `.venv/Scripts/python.exe` to prepare credentials, start PostgreSQL, SeaweedFS and Lakekeeper, initialize the warehouse and start Trino. It generates `infra/.runtime/host.env` and `container.env` and creates a root `.env` only if absent. Existing settings can affect credential generation. For external services, use [the settings template](../.env.example) and pass `shoplake --env-file .env` before the subcommand.

## Publish generated Tiny data

Use an unused dataset, spool and landing prefix. This demo uses `lab` and the generated Tiny profile (23 snapshot rows at H=0). The [recovery fixture](../fixtures/README.md) has separate metadata. Stop on any failed command and follow the [recovery guide](../docs/shoplake-operations.md) before retrying.

```powershell
$compose = @('--env-file', 'infra/.runtime/compose.env', '-f', 'infra/compose.yaml')
$source = @('run', '--rm', '--entrypoint', 'java', 'worker', '-jar', '/app/source.jar')
$dataset = 'demo-tiny'
$spool = "/app/data/$dataset"
$landing = "s3://raw/landing/$dataset/"

docker compose @compose run --rm worker migrate
docker compose @compose run --rm worker init-dataset --dataset $dataset --snapshot-id H0 --high-watermark 0 --snapshot-rows 23
docker compose @compose @source generate snapshot --dataset $dataset --profile tiny --spool $spool
docker compose @compose @source produce --spool $spool --landing-uri $landing
docker compose @compose run --rm worker cycle --dataset $dataset --landing-prefix $landing --run-key demo_snapshot
```

Check for `PUBLISHED` at checkpoint 0. Reuse the spool and producer cursor to deliver positions 1 through 10.

```powershell
docker compose @compose @source generate history --dataset $dataset --profile tiny --spool $spool --events 10
docker compose @compose @source produce --spool $spool --landing-uri $landing
docker compose @compose run --rm worker cycle --dataset $dataset --landing-prefix $landing --run-key demo_history
docker compose @compose run --rm worker maintenance --dataset $dataset --metrics
python oracle/reports.py --source "data/$dataset" --checkpoint 10
```

Check for publication at 10 and compare the [dashboard](../dashboard/README.md) with the independent oracle. Use a new run key for each new window. Stop the stack with `./infra/scripts/compose.ps1 down` to retain named volumes. Keep `infra/.runtime` with the lab so the credentials and catalog encryption key stay available.
