"""Drive a checkpointed dbt run from the V2 PostgreSQL control plane."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from uuid import UUID, uuid4

from psycopg import connect
from psycopg.rows import dict_row

from shoplake.config import load_config
from shoplake.errors import LakehouseError
from shoplake.object_store import ObjectStore
from shoplake.v2_reports import current_gold_snapshots, export_v2, v2_identity


def migrate(database, directory):
    scripts = sorted(directory.glob("V*.sql"))
    if not scripts:
        raise LakehouseError("No V2 migration SQL files found")
    with database.transaction():
        database.execute("SELECT pg_advisory_xact_lock(hashtextextended('shoplake-v2-schema', 0))")
        database.execute("""CREATE TABLE IF NOT EXISTS public.shoplake_v2_schema_migrations (
            version text PRIMARY KEY, checksum text NOT NULL
        )""")
        for path in scripts:
            contents = path.read_text(encoding="utf-8")
            checksum = sha256(contents.encode("utf-8")).hexdigest()
            existing = database.execute(
                "SELECT checksum FROM public.shoplake_v2_schema_migrations WHERE version = %s", (path.name,),
            ).fetchone()
            if existing is not None:
                if existing["checksum"] != checksum:
                    raise LakehouseError(f"Applied migration has changed: {path.name}")
                continue
            database.execute(contents, prepare=False)
            database.execute("INSERT INTO public.shoplake_v2_schema_migrations VALUES (%s, %s)", (path.name, checksum))


def initialize_dataset(database, warehouse, dataset, snapshot, watermark, snapshot_count):
    with database.transaction():
        database.execute("""INSERT INTO shoplake_v2.datasets (
            dataset_id, warehouse_key, snapshot_id, snapshot_high_watermark, snapshot_row_count
        ) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (dataset_id) DO NOTHING""",
                         (dataset, warehouse, snapshot, watermark, snapshot_count))
        row = database.execute("SELECT * FROM shoplake_v2.datasets WHERE dataset_id = %s FOR UPDATE", (dataset,)).fetchone()
        if tuple(row[key] for key in ("warehouse_key", "snapshot_id", "snapshot_high_watermark", "snapshot_row_count")) != (
            warehouse, snapshot, watermark, snapshot_count
        ):
            raise LakehouseError("Dataset already exists with another warehouse, snapshot, watermark or row count")


def _writer_lock(database, warehouse):
    row = database.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired", (warehouse,)).fetchone()
    if not row["acquired"]:
        raise LakehouseError("Another V2 writer is active for the warehouse")


def _claim_writer(database, warehouse):
    _writer_lock(database, warehouse)
    owner = uuid4()
    row = database.execute("""INSERT INTO shoplake_v2.writer_ownership (warehouse_key, owner_token)
        VALUES (%s, %s) ON CONFLICT (warehouse_key) DO NOTHING RETURNING owner_token""", (warehouse, owner)).fetchone()
    if row is None:
        current = database.execute("SELECT owner_token FROM shoplake_v2.writer_ownership WHERE warehouse_key = %s",
                                   (warehouse,)).fetchone()
        raise LakehouseError(f"Unresolved V2 writer {current['owner_token']}. Verify its execution has stopped before recovery.")
    return owner


def _release_writer(database, warehouse, owner):
    cursor = database.execute("DELETE FROM shoplake_v2.writer_ownership WHERE warehouse_key = %s AND owner_token = %s",
                              (warehouse, owner))
    if cursor.rowcount != 1:
        raise LakehouseError("V2 writer ownership changed")


def _run_dbt(config, project, executable, macro, args):
    env = {**os.environ, "TRINO_HOST": config.trino_host, "TRINO_PORT": str(config.trino_port),
           "TRINO_HTTP_SCHEME": config.trino_http_scheme, "TRINO_CATALOG": config.trino_catalog,
           "TRINO_USER": config.trino_user, "SCHEMA_PREFIX": config.schema_prefix,
           "TRINO_PASSWORD": config.trino_password.get_secret_value() if config.trino_password else ""}
    command = [executable, "run-operation", macro, "--project-dir", str(project), "--profiles-dir",
               str(config.dbt_profiles_dir), "--target", config.dbt_target, "--args", json.dumps(args)]
    subprocess.run(command, env=env, check=True)


def _transform(config, database, dataset_id, run_key, project, dbt):
    dataset = database.execute("SELECT * FROM shoplake_v2.datasets WHERE dataset_id = %s", (dataset_id,)).fetchone()
    if dataset is None or dataset["warehouse_key"] != str(config.warehouse_id):
        raise LakehouseError("V2 dataset is outside the configured warehouse")
    previous = database.execute("""SELECT * FROM shoplake_v2.pipeline_runs
        WHERE dataset_id = %s AND run_key = %s""", (dataset_id, run_key)).fetchone()
    if previous is None:
        if not dataset["snapshot_ready"]:
            database.execute("SELECT shoplake_v2.mark_snapshot_ready(%s)", (dataset_id,))
        database.execute("SELECT shoplake_v2.advance_contiguous(%s)", (dataset_id,))
    snapshot = previous["bronze_snapshot_id"] if previous else dataset["last_bronze_snapshot_id"]
    run = database.execute("SELECT * FROM shoplake_v2.open_run(%s, %s, %s, %s)",
                           (dataset_id, run_key, config.schema_prefix, snapshot)).fetchone()
    if run is None or run["run_key"] is None:
        return {"stage": "NO_CHANGES"}

    def dbt_run(macro, **kwargs):
        _run_dbt(config, project, dbt, macro,
                 {"schema_prefix": config.schema_prefix, "run_key": run_key, "dataset_id": dataset_id, **kwargs})

    def complete(stage, daily=None, product=None):
        database.execute("SELECT shoplake_v2.complete_transform_stage(%s, %s, %s, %s, %s)",
                         (dataset_id, run_key, stage, daily, product))
        run.update(stage=stage, daily_snapshot_id=daily, product_snapshot_id=product)

    if run["stage"] == "CREATED":
        dbt_run("v2_prepare_silver", w_start=run["w_start"], w_end=run["w_end"], bronze_snapshot_id=snapshot)
        dbt_run("v2_prepare_gold")
        complete("PREPARED")
    if run["stage"] == "PREPARED":
        dbt_run("v2_apply_silver")
        dbt_run("v2_verify_silver")
        complete("SILVER_APPLIED")
    if run["stage"] == "SILVER_APPLIED":
        dbt_run("v2_apply_gold")
        dbt_run("v2_verify_gold")
        complete("GOLD_APPLIED", *current_gold_snapshots(config))
    if run["stage"] == "GOLD_APPLIED":
        uri, checksum = export_v2(config, ObjectStore(config), run)
        database.execute("SELECT shoplake_v2.publish_run(%s, %s, %s, %s)", (dataset_id, run_key, uri, checksum))
    return {"stage": "PUBLISHED", "run_key": run_key, "source_checkpoint": run["w_end"]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", default=os.environ.get("SHOPLAKE_ENV_FILE"))
    commands = parser.add_subparsers(dest="command", required=True)
    migration = commands.add_parser("migrate")
    migration.add_argument("--directory", type=Path, default=Path("infra/postgres/migrations"))
    init = commands.add_parser("init-dataset")
    init.add_argument("--dataset", required=True)
    init.add_argument("--snapshot-id", required=True)
    init.add_argument("--high-watermark", type=int, required=True)
    init.add_argument("--snapshot-rows", type=int, required=True)
    transform = commands.add_parser("transform")
    transform.add_argument("--dataset", required=True)
    transform.add_argument("--run-key", required=True)
    transform.add_argument("--project", type=Path, default=Path("dbt_v2"))
    transform.add_argument("--dbt", default="dbt")
    clear = commands.add_parser("clear-stopped-writer", help="Release ownership after the old job and all its queries have terminated")
    clear.add_argument("--owner-token", type=UUID, required=True)
    args = parser.parse_args(argv)
    config = load_config(env_file=args.env_file)
    warehouse = str(config.warehouse_id)

    with connect(config.ops_postgres_dsn.get_secret_value(), autocommit=True, row_factory=dict_row) as database:
        if args.command == "migrate":
            migrate(database, args.directory)
        elif args.command == "clear-stopped-writer":
            _writer_lock(database, warehouse)
            _release_writer(database, warehouse, args.owner_token)
        else:
            v2_identity(config.schema_prefix, args.dataset)
            if args.command == "init-dataset":
                initialize_dataset(database, warehouse, args.dataset, args.snapshot_id, args.high_watermark, args.snapshot_rows)
            else:
                if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", args.run_key):
                    raise LakehouseError("Invalid V2 run key")
                owner = _claim_writer(database, warehouse)
                print(json.dumps({"warehouse": warehouse, "owner_token": str(owner)}), flush=True)
                result = _transform(config, database, args.dataset, args.run_key, args.project, args.dbt)
                _release_writer(database, warehouse, owner)
                print(json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (LakehouseError, ValueError, subprocess.CalledProcessError) as exc:
        sys.exit(str(exc))
