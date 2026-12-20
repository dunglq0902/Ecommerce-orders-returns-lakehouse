# ShopLake

ShopLake turns ecommerce snapshots and change data capture (CDC) events into daily and product sales reports. Late refunds update the original sale date. A split transaction waits for all its events before the published checkpoint advances.

```mermaid
flowchart LR
    Source[Java generator and producer] --> Landing[S3 landing on SeaweedFS]
    Landing --> Java[Java ingestion]
    Java --> Raw[Immutable Raw]
    Java --> Bronze[Iceberg Bronze]
    Bronze --> DBT[dbt macros on Trino]
    DBT --> Gold[Iceberg Silver and Gold]
    Gold --> Publisher[Python publisher]
    Publisher --> Reports[Manifest and two CSVs]
    Publisher --> PG[(PostgreSQL)]
    PG --> UI[Streamlit]
    Reports --> UI
```

[The Python coordinator](src/shoplake/runtime.py) uses PostgreSQL for writer ownership, the ingestion registry, checkpoints and the current publication. Lakekeeper catalogs Iceberg tables on SeaweedFS. Each run pins a Bronze snapshot, [applies and verifies Silver and Gold](dbt/SILVER.md) and publishes reports from pinned Gold snapshots. Kubernetes Jobs and Airflow DAGs use the same worker.

## Repository map

| Area | Location |
|---|---|
| Pipeline | [Python worker](src/shoplake/), [Java source and ingestion](java/), [dbt](dbt/) |
| Scheduling and deployment | [Airflow DAGs](infra/airflow/dags/), [Kubernetes](infra/k8s/), [operations scripts](infra/scripts/) |
| Observability | [Monitoring configuration](infra/monitoring/), [Streamlit dashboard](dashboard/) |
| Verification | [Unit tests](tests/unit/), [infrastructure tests](tests/infra/), [integration tests](tests/integration/) |

Start with [CLI arguments](src/shoplake/cli.py) and [run orchestration](src/shoplake/runtime.py) to trace a worker command. [Dataset registration and writer locks](src/shoplake/control.py), [schema upgrades](src/shoplake/migrations.py), [publication](src/shoplake/publication.py) and [maintenance](src/shoplake/maintenance.py) each have their own module.

## Verify the checkout

Run from the repository root in PowerShell with Python 3.12. The [fixture](fixtures/README.md) and SQLite oracle work offline after installation.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]" -r dashboard/requirements.txt
python -m pytest -q tests
python oracle/reports.py --source fixtures --checkpoint 102
```

Expect 250,000 VND gross sales, a 100,000 VND refund and 150,000 VND net sales. See [tests](tests/README.md) for live checks and [Java](java/README.md) for the JDK 21 build.

## Run the pipeline

Start with the [Compose demo](infra/README.md) to generate a Tiny snapshot and publish ten CDC events. For an existing cluster, follow the [k3d and Airflow guide](docs/shoplake-k3d.md). Configure the [dashboard](dashboard/README.md) for the same dataset and schema prefix.

| Task | Reference |
|---|---|
| Supply batches | [Data contracts](contracts/README.md) and [source CLI](java/shoplake-source/README.md) |
| Monitor, replay or recover | [Operations](docs/shoplake-operations.md), [ingestion recovery](docs/shoplake-r4-recovery.md) and [failover](docs/shoplake-failover.md) |
| Evaluate a release | [Readiness and evidence](docs/shoplake-release-readiness.md), [scale](docs/shoplake-scale-acceptance.md) and [load](docs/shoplake-load-validation.md) |
