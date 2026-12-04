# ShopLake V2

ShopLake processes ecommerce snapshots and CDC events. Java generates and ingests source data into Apache Iceberg on SeaweedFS. Lakekeeper manages the catalog, Trino and dbt update Silver and Gold, and PostgreSQL stores checkpoints and publication state. Streamlit reads the published daily and product CSVs.

- [V2 source contracts](contracts/README.md)
- [Java ingestion and recovery](java/README.md)
- [Source generator and producer](java/shoplake-source/README.md)
- [Local platform setup](infra/README.md)
- [V2 on k3d](docs/shoplake-v2-k3d.md)
- [Operations and acceptance](docs/shoplake-v2-operations.md)
- [Release readiness and replay evidence](docs/shoplake-v2-release-readiness.md)
- [Iceberg failover drill](docs/shoplake-v2-failover.md)

Copy `.env.example` to a local `.env` and enter the connection settings for your lab. Use a dedicated `v2_` schema prefix for each dataset.
