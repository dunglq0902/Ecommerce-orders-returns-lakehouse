# ShopLake tests

Follow the [checkout setup](../README.md#verify-the-checkout) for Python dependencies and offline checks. Live tests skip unless their service settings are supplied. The [CI workflow](../.github/workflows/ci.yml) also verifies PostgreSQL migrations and parses dbt in a separate Linux environment.

- Run `python -m pytest -q tests/unit tests/infra` for the offline checks, including contract fixtures and deployment scripts.
- Set `SHOPLAKE_TEST_MIGRATION_DSN` to an empty disposable PostgreSQL database named `migration_*` and run `python -m pytest -q tests/integration/test_migration.py` to verify migrations and [checkpoints](infra/checkpoint.sql).
- [Silver and Gold against Trino](../dbt/SILVER.md#live-acceptance)
- [Live Tiny and restored publication](../docs/shoplake-release-readiness.md)
