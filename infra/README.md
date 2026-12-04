# ShopLake V2 platform

Docker Compose starts PostgreSQL, SeaweedFS, Lakekeeper and Trino. From the repository root, install the Python package, then run `infra/scripts/compose.ps1 up` to prepare credentials and initialize the warehouse. Use `infra/scripts/compose.ps1 build` to build the V2 worker and dashboard images.

See the [k3d guide](../docs/shoplake-v2-k3d.md) to run snapshot, incremental and replay jobs with the V2 worker, or deploy the Airflow DAGs.
