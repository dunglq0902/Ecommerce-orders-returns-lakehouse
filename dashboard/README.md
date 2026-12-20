# Read published ShopLake reports

Streamlit reads `shoplake.latest_publications` from PostgreSQL, verifies the manifest and both CSV checksums, and displays sales and refund metrics. Refresh the report in the UI to clear the 60-second cache.

## Local dashboard

Finish the [Compose demo](../infra/README.md) first. Provision a reader with database connection, schema usage and view select permissions. Set `SHOPLAKE_READ_DSN` in the process environment to its PostgreSQL URI for the ops database. Bootstrap supplies the application's other connection settings. Keep the reader credentials private.

```powershell
python -m pip install -e . -r dashboard/requirements.txt
$env:SHOPLAKE_ENV_FILE = "infra/.runtime/host.env"
$env:SHOPLAKE_DATASET_ID = "demo-tiny"
python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

Open [localhost:8501](http://127.0.0.1:8501). For other environments, use an explicit application settings file and align the dataset and schemas with the published run. Process variables override file values.

## Kubernetes

The [dashboard manifest](../infra/k8s/dashboard.yaml) expects the `shoplake-dashboard-reader` Secret with key `SHOPLAKE_READ_DSN` in namespace `shoplake`. Use a database endpoint reachable from the pod. The manifest defaults to `lab`. For the [k3d example and Airflow defaults](../docs/shoplake-k3d.md), set `SCHEMA_PREFIX=tiny`, `TRINO_SCHEMA=tiny_bronze` and `SHOPLAKE_DATASET_ID=shoplake-tiny` in the deployment before applying it.
