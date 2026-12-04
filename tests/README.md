# ShopLake V2 tests

Run `python -m pytest -q tests infra/tests contracts/test_contract_fixtures.py` with the repository installed. Include the dashboard dependencies for its Streamlit test, and `jsonschema==4.26.0` for contract tests.

- [Silver and Gold against Trino](../dbt_v2/SILVER.md#live-acceptance)
- [PostgreSQL checkpoints](../infra/tests/v2_checkpoint.sql)
- [Live Tiny and restored publication](../docs/shoplake-v2-release-readiness.md)
