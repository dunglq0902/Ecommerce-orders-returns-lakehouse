"""Opt into PostgreSQL tests with SHOPLAKE_TEST_MIGRATION_DSN (empty migration_* DB)."""

import os
import re
from hashlib import sha256
from pathlib import Path
from shutil import copytree

import psycopg
import pytest
from psycopg.rows import dict_row

from shoplake.errors import LakehouseError
from shoplake.runtime import migrate

pytestmark = pytest.mark.integration
INFRA = Path(__file__).resolve().parents[2] / "infra"
MIGRATIONS = INFRA / "postgres/migrations"


@pytest.fixture
def database():
    dsn = os.environ.get("SHOPLAKE_TEST_MIGRATION_DSN")
    if not dsn:
        pytest.skip("Set SHOPLAKE_TEST_MIGRATION_DSN to an empty disposable migration_* database")
    with psycopg.connect(dsn, autocommit=True, row_factory=dict_row) as db, db.transaction(force_rollback=True):
        if not re.fullmatch(r"migration_[a-z0-9_]{1,53}", db.info.dbname):
            pytest.fail("Migration tests require a disposable migration_* database")
        assert db.execute("""SELECT 1 WHERE to_regnamespace('shoplake') IS NULL
            AND to_regnamespace('shoplake_v2') IS NULL
            AND to_regclass('public.shoplake_schema_migrations') IS NULL
            AND to_regclass('public.shoplake_v2_schema_migrations') IS NULL""").fetchone()
        yield db


def install_legacy(db, count=3):
    # Reconstruct the exact pre-rename scripts, including old validation and error text.
    # The runtime checks their historical digests independently of these replacements.
    db.execute("CREATE TABLE public.shoplake_v2_schema_migrations (version text PRIMARY KEY, checksum text NOT NULL)")
    for path in sorted(MIGRATIONS.glob("V*.sql"))[:count]:
        sql = path.read_text(encoding="utf-8").replace("shoplake", "shoplake_v2")
        sql = sql.replace("^[a-z][a-z0-9_]{0,39}$", "^v2_[a-z0-9][a-z0-9_]{0,39}$")
        sql = sql.replace("Invalid dataset prefix", "Invalid V2 dataset prefix")
        sql = sql.replace("'Dataset is ", "'V2 dataset is ")
        db.execute(sql, prepare=False)
        db.execute("INSERT INTO public.shoplake_v2_schema_migrations VALUES (%s, %s)",
                   (path.name.replace("shoplake", "shoplake_v2"), sha256(sql.encode()).hexdigest()))
    db.execute("""INSERT INTO shoplake_v2.datasets
        (dataset_id, warehouse_key, snapshot_id, snapshot_high_watermark, snapshot_row_count,
         received_snapshot_rows, snapshot_ready, contiguous_position, applied_checkpoint, published_checkpoint)
        VALUES ('existing', 'wh', 'snapshot', 42, 1, 1, true, 42, 42, 42)""")
    db.execute("CREATE INDEX custom_snapshot ON shoplake_v2.datasets (snapshot_id)")
    if count >= 2:
        db.execute("""INSERT INTO shoplake_v2.pipeline_runs
            (dataset_id, run_key, warehouse_key, schema_prefix, w_end, bronze_snapshot_id, stage)
            VALUES ('existing', 'first', 'wh', 'v2_dev', 42, 1, 'PUBLISHED')""")
        db.execute("""INSERT INTO shoplake_v2.publications
            VALUES ('existing', 'first', 42, 's3://reports/first/manifest.json', repeat('a', 64))""")


@pytest.mark.parametrize("legacy_count", [0, 1, 2, 3])
def test_fresh_or_upgraded_control_plane_and_rerun(database, legacy_count):
    if legacy_count:
        install_legacy(database, legacy_count)
        original = database.execute("""SELECT 'shoplake_v2.datasets'::regclass::oid AS table_id,
            'shoplake_v2.custom_snapshot'::regclass::oid AS index_id""").fetchone()
    migrate(database, MIGRATIONS)
    migrate(database, MIGRATIONS)
    assert database.execute("""SELECT 1 WHERE to_regnamespace('shoplake_v2') IS NULL
        AND to_regclass('public.shoplake_v2_schema_migrations') IS NULL""").fetchone()
    assert database.execute("SELECT count(*) AS n FROM public.shoplake_schema_migrations").fetchone()["n"] == len(
        list(MIGRATIONS.glob("V*.sql"))
    )
    if legacy_count:
        assert database.execute("""SELECT 'shoplake.datasets'::regclass::oid AS table_id,
            'shoplake.custom_snapshot'::regclass::oid AS index_id""").fetchone() == original
        assert database.execute("SELECT dataset_id, published_checkpoint FROM shoplake.datasets").fetchall() == [
            {"dataset_id": "existing", "published_checkpoint": 42}
        ]
    if legacy_count >= 2:
        assert database.execute("SELECT schema_prefix, source_checkpoint FROM shoplake.latest_publications").fetchall() == [
            {"schema_prefix": "v2_dev", "source_checkpoint": 42}
        ]
        with pytest.raises(psycopg.errors.ForeignKeyViolation), database.transaction():
            database.execute("DELETE FROM shoplake.datasets WHERE dataset_id = 'existing'")
    # Exercise all PL/pgSQL bodies, including the trigger and canonical prefix checks,
    # within the fixture's existing rollback boundary.
    checkpoint = (Path(__file__).resolve().parents[1] / "infra/checkpoint.sql").read_text(encoding="utf-8").strip()
    assert checkpoint.startswith("BEGIN;") and checkpoint.endswith("ROLLBACK;")
    database.execute(checkpoint.removeprefix("BEGIN;").removesuffix("ROLLBACK;"), prepare=False)


@pytest.mark.parametrize("legacy_count", [2, 3])
def test_long_legacy_scope_survives_backfill_and_rerun(database, legacy_count):
    install_legacy(database, legacy_count)
    prefix = "v2_" + "a" * 40
    if legacy_count == 3:
        database.execute("UPDATE shoplake_v2.datasets SET schema_prefix = %s", (prefix,))
    database.execute("UPDATE shoplake_v2.pipeline_runs SET schema_prefix = %s", (prefix,))
    migrate(database, MIGRATIONS)
    migrate(database, MIGRATIONS)
    database.execute("SELECT shoplake.bind_dataset_scope('existing', 'wh', %s)", (prefix,))
    assert database.execute("SELECT schema_prefix, source_checkpoint FROM shoplake.latest_publications").fetchone() == {
        "schema_prefix": prefix, "source_checkpoint": 42,
    }
    with pytest.raises(psycopg.errors.CheckViolation), database.transaction():
        database.execute("UPDATE shoplake.datasets SET schema_prefix = %s", ("a" * 41,))


@pytest.mark.parametrize("conflict", [
    "CREATE SCHEMA shoplake",
    "CREATE TABLE public.shoplake_schema_migrations (version text, checksum text)",
    "UPDATE public.shoplake_v2_schema_migrations SET checksum = 'changed'",
    "DELETE FROM public.shoplake_v2_schema_migrations WHERE version LIKE 'V002%'",
    "ALTER TABLE public.shoplake_v2_schema_migrations RENAME TO unrelated",
])
def test_ambiguous_or_unverified_legacy_state_is_untouched(database, conflict):
    install_legacy(database)
    database.execute(conflict)
    with pytest.raises(LakehouseError):
        migrate(database, MIGRATIONS)
    assert database.execute("SELECT published_checkpoint FROM shoplake_v2.datasets").fetchone()["published_checkpoint"] == 42
    assert database.execute("SELECT to_regclass('shoplake.datasets') IS NULL AS absent").fetchone()["absent"]


def test_failed_followup_rolls_back_rename_functions_and_history(database, tmp_path):
    install_legacy(database)
    history = "SELECT * FROM public.shoplake_v2_schema_migrations ORDER BY version"
    before = database.execute(history).fetchall()
    scripts = copytree(MIGRATIONS, tmp_path / "scripts")
    (scripts / "V999__failure.sql").write_text("SELECT 1 / 0", encoding="utf-8")
    with pytest.raises(psycopg.errors.DivisionByZero):
        migrate(database, scripts)
    assert database.execute(history).fetchall() == before
    assert database.execute("SELECT to_regnamespace('shoplake') IS NULL AS absent").fetchone()["absent"]
    database.execute("SELECT shoplake_v2.bind_dataset_scope('existing', 'wh', 'v2_dev')")
    migrate(database, MIGRATIONS)
    assert database.execute("SELECT source_checkpoint FROM shoplake.latest_publications").fetchone()["source_checkpoint"] == 42
