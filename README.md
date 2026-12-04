# ShopLake

ShopLake is an ecommerce lakehouse for order and return events. SeaweedFS holds
source data and Apache Iceberg files. Lakekeeper manages the catalog, Trino and
dbt transform the data, and Streamlit reads published daily and product reports.

The `shoplake-v1-baseline` tag preserves the Python batch pipeline. The V2
branch adds Java ingestion, source positions, PostgreSQL checkpoint state, and
incremental dbt transformations. Use the [V2 proposal](SHOPLAKE_V2_REARCHITECTURE_PROPOSAL.md)
for the target architecture and the [source contract](contracts/README.md) for
the accepted formats and fixture checks.

## Local development

- [V1 infrastructure and Kubernetes lab](infra/README.md)
- [V1 tests, recovery, and scale acceptance](tests/README.md)
- [Java CLI build and compatibility tests](java/README.md)
- [V2 snapshot, CDC, and late-refund fixture](fixtures/v2/README.md)
- [V2 operations and acceptance](docs/shoplake-v2-operations.md)
- [V2 on k3d](docs/shoplake-v2-k3d.md)
- [V2 release readiness and replay evidence](docs/shoplake-v2-release-readiness.md)

Copy `.env.example` to a local `.env` and set connection details for your lab.
Run V2 in a dedicated `v2_` schema prefix to isolate its Bronze, transform, and
report objects from V1. V2 stores run checkpoints and publication state in the
`shoplake_v2` PostgreSQL schema.
