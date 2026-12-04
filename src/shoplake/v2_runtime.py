"""Drive a checkpointed dbt run from the V2 PostgreSQL control plane."""

import argparse
from hashlib import sha256
from itertools import islice
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from psycopg import connect
from psycopg.rows import dict_row

from shoplake.config import load_config
from shoplake.errors import LakehouseError
from shoplake.object_store import ObjectStore, s3_location
from shoplake.v2_reports import MARTS, current_gold_snapshots, export_v2, trino_connection, v2_identity, v2_mart


MAX_BATCH_BYTES = 32 * 1024 * 1024
MAX_MANIFEST_BYTES = 64 * 1024
MAX_GROUP_BYTES = 64 * 1024 * 1024
MAX_GROUP_ROWS = 25_000


def _confirmed_batches(database, dataset):
    return database.execute("""SELECT b.batch_id, b.checksum, b.raw_manifest_uri FROM shoplake_v2.source_batches b
        JOIN shoplake_v2.commit_groups g USING (dataset_id, commit_group_id)
        WHERE b.dataset_id = %s AND g.status = 'BRONZE_COMMITTED' ORDER BY b.batch_id""", (dataset,))


def restore_landing(database, store, dataset, destination):
    bucket, prefix = s3_location(destination)
    prefix = prefix.rstrip("/") + "/"
    restored = 0
    for row in _confirmed_batches(database, dataset):
        source_bucket, manifest_key = s3_location(row["raw_manifest_uri"])
        folder, separator, basename = manifest_key.rpartition("/")
        if not separator or not folder.startswith(f"v2/dataset_id={dataset}/") or basename != "manifest.json":
            raise LakehouseError("Raw manifest is outside the registered V2 dataset")
        manifest_bytes = store.bounded_get(source_bucket, manifest_key, MAX_MANIFEST_BYTES)
        manifest = json.loads(manifest_bytes)
        if not isinstance(manifest, dict):
            raise LakehouseError("Raw manifest must be a JSON object")
        filename = manifest.get("file_name", "")
        if (manifest.get("dataset_id") != dataset or manifest.get("batch_id") != row["batch_id"]
                or manifest.get("checksum") != row["checksum"]
                or not isinstance(filename, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*\.jsonl", filename)
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", row["batch_id"])):
            raise LakehouseError("Raw manifest does not match the registered V2 batch")
        data = store.bounded_get(source_bucket, f"{folder}/events.jsonl", MAX_BATCH_BYTES)
        if sha256(data).hexdigest() != row["checksum"]:
            raise LakehouseError("Raw data checksum does not match the registered V2 batch")
        store.immutable_put(bucket, prefix + filename, data, "application/x-ndjson")
        store.immutable_put(bucket, prefix + row["batch_id"] + ".manifest.json", manifest_bytes, "application/json")
        restored += 1
    if not restored:
        raise LakehouseError("No confirmed Raw batches available for V2 landing restore")
    return restored


def _landing_groups(store, database, dataset, location, batch_limit):
    bucket, prefix = s3_location(location)
    prefix = prefix.rstrip("/") + "/"
    known = {row["batch_id"]: row["checksum"] for row in _confirmed_batches(database, dataset)}
    group = []
    group_rows = group_bytes = 0
    for page in store.client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for item in page.get("Contents", []):
            key = item["Key"]
            leaf = key.removeprefix(prefix)
            if not leaf.endswith(".manifest.json"):
                continue
            manifest_bytes = store.bounded_get(bucket, key, MAX_MANIFEST_BYTES)
            manifest = json.loads(manifest_bytes)
            if not isinstance(manifest, dict):
                raise LakehouseError(f"Invalid V2 manifest at {key}")
            batch = manifest.get("batch_id", "")
            file = manifest.get("file_name", "")
            if (manifest.get("schema_version") != 2 or manifest.get("dataset_id") != dataset
                    or not isinstance(batch, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", batch)
                    or leaf != f"{batch}.manifest.json" or not isinstance(file, str)
                    or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*\.jsonl", file)):
                raise LakehouseError(f"Invalid V2 manifest identity at {key}")
            if batch in known:
                if known[batch] != manifest.get("checksum"):
                    raise LakehouseError(f"V2 landing checksum changed for batch {batch}")
                continue
            rows = manifest.get("row_count")
            if type(rows) is not int or not 1 <= rows <= MAX_GROUP_ROWS:
                raise LakehouseError(f"Invalid V2 row count in manifest {key}")
            data = store.bounded_get(bucket, prefix + file, MAX_BATCH_BYTES)
            batch_bytes = len(data) + len(manifest_bytes)
            if group and (group_rows + rows > MAX_GROUP_ROWS or group_bytes + batch_bytes > MAX_GROUP_BYTES):
                yield group
                group = []
                group_rows = group_bytes = 0
            group.append((file, data, manifest_bytes))
            group_rows += rows
            group_bytes += batch_bytes
            if len(group) == batch_limit or group_rows == MAX_GROUP_ROWS or group_bytes == MAX_GROUP_BYTES:
                yield group
                group = []
                group_rows = group_bytes = 0
    if group:
        yield group


def _ingest_landing(config, database, dataset, location, jar, batch_limit, group_limit, ack_dir):
    store = ObjectStore(config)
    env = {**os.environ, "CATALOG_URI": str(config.catalog_uri), "CATALOG_WAREHOUSE": config.catalog_warehouse,
           "WAREHOUSE_ID": str(config.warehouse_id), "S3_ENDPOINT_URL": str(config.s3_endpoint_url),
           "S3_REGION": config.s3_region, "S3_ACCESS_KEY_ID": config.s3_access_key_id.get_secret_value(),
           "S3_SECRET_ACCESS_KEY": config.s3_secret_access_key.get_secret_value(), "S3_RAW_BUCKET": config.s3_raw_bucket,
           "OPS_POSTGRES_DSN": config.ops_postgres_dsn.get_secret_value(),
           "CATALOG_TOKEN": config.catalog_token.get_secret_value() if config.catalog_token else ""}
    groups = _landing_groups(store, database, dataset, location, batch_limit)
    for group in islice(groups, group_limit):
        with TemporaryDirectory(prefix="shoplake-v2-") as temporary:
            cmd = ["java", "-jar", str(jar), "ingest-v2", "--namespace", f"{config.schema_prefix}_bronze"]
            for index, (filename, data, manifest_bytes) in enumerate(group):
                batch_dir = Path(temporary) / str(index)
                batch_dir.mkdir()
                (batch_dir / filename).write_bytes(data)
                manifest = batch_dir / "batch.manifest.json"
                manifest.write_bytes(manifest_bytes)
                cmd.extend(("--manifest", str(manifest)))
            subprocess.run(cmd, env=env, check=True)
    if ack_dir:
        ack_dir.mkdir(parents=True, exist_ok=True)
        for row in _confirmed_batches(database, dataset):
            filename = row["batch_id"]
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", filename):
                raise LakehouseError("Confirmed V2 batch has an invalid ID")
            (ack_dir / f"{filename}.ack").touch(exist_ok=True)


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


def _bind_dataset_scope(database, warehouse, dataset, schema_prefix):
    database.execute("SELECT shoplake_v2.bind_dataset_scope(%s, %s, %s)", (dataset, warehouse, schema_prefix))


def initialize_dataset(database, warehouse, dataset, schema_prefix, snapshot, watermark, snapshot_count):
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
        _bind_dataset_scope(database, warehouse, dataset, schema_prefix)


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


def _transform(config, database, dataset_id, run_key, project, dbt, checkpoint_window=25_000):
    dataset = database.execute("SELECT * FROM shoplake_v2.datasets WHERE dataset_id = %s", (dataset_id,)).fetchone()
    if dataset is None or dataset["warehouse_key"] != str(config.warehouse_id):
        raise LakehouseError("V2 dataset is outside the configured warehouse")
    previous = database.execute("""SELECT * FROM shoplake_v2.pipeline_runs
        WHERE dataset_id = %s AND run_key = %s""", (dataset_id, run_key)).fetchone()
    if previous is None:
        if not dataset["snapshot_ready"]:
            if dataset["received_snapshot_rows"] != dataset["snapshot_row_count"]:
                return {"stage": "AWAITING_SNAPSHOT", "received_rows": dataset["received_snapshot_rows"]}
            database.execute("SELECT shoplake_v2.mark_snapshot_ready(%s)", (dataset_id,))
        database.execute("SELECT shoplake_v2.advance_contiguous(%s, %s)", (dataset_id, checkpoint_window))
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


def _expire_snapshots(config, database, cursor, table, days):
    snapshot_column = "daily_snapshot_id" if table == MARTS["daily"] else "product_snapshot_id"
    pinned = {row["snapshot_id"] for row in database.execute(f"""SELECT {snapshot_column} AS snapshot_id
        FROM shoplake_v2.latest_publications WHERE schema_prefix = %s AND {snapshot_column} IS NOT NULL""",
                                                              (config.schema_prefix,))}
    metadata = v2_mart(config, table + "$snapshots")
    cursor.execute(f"""SELECT snapshot_id FROM {metadata}
        WHERE committed_at <= current_timestamp - INTERVAL '{days - 1:d}' DAY""")
    if pinned.intersection(row[0] for row in cursor.fetchall()):
        return False
    cursor.execute(f"ALTER TABLE {v2_mart(config, table)} EXECUTE expire_snapshots(retention_threshold => '{days:d}d')")
    cursor.fetchall()
    return True


def _maintenance(config, database, dataset_id, compact, expire_days):
    dataset = database.execute("""SELECT * FROM shoplake_v2.datasets
        WHERE dataset_id = %s AND warehouse_key = %s AND schema_prefix = %s""",
        (dataset_id, str(config.warehouse_id), config.schema_prefix)).fetchone()
    if dataset is None:
        raise LakehouseError("No V2 dataset in the configured warehouse")
    publication = database.execute("""SELECT extract(epoch FROM clock_timestamp() - published_at)::bigint AS age_seconds
        FROM shoplake_v2.latest_publications WHERE dataset_id = %s""", (dataset_id,)).fetchone()
    unknown = database.execute("""SELECT count(*) AS count FROM shoplake_v2.commit_groups
        WHERE dataset_id = %s AND status IN ('COMMITTING', 'COMMIT_UNKNOWN')""", (dataset_id,)).fetchone()["count"]

    expired_tables = 0
    if compact or expire_days:
        warehouse = dataset["warehouse_key"]
        owner = _claim_writer(database, warehouse)
        in_flight = database.execute("""SELECT EXISTS (SELECT 1 FROM shoplake_v2.pipeline_runs
            WHERE warehouse_key = %s AND stage <> 'PUBLISHED') AS pending""", (warehouse,)).fetchone()["pending"]
        if in_flight or unknown or publication is None:
            _release_writer(database, warehouse, owner)
            raise LakehouseError("Iceberg maintenance requires a publication and no unfinished run or commit")
        with trino_connection(config) as trino:
            cursor = trino.cursor()
            if compact:
                bronze = f'"{config.trino_catalog}"."{config.schema_prefix}_bronze"."events"'
                cursor.execute(f"ALTER TABLE {bronze} EXECUTE optimize(file_size_threshold => '128MB')")
                cursor.fetchall()
            for table in MARTS.values():
                if compact:
                    cursor.execute(f"ALTER TABLE {v2_mart(config, table)} EXECUTE optimize(file_size_threshold => '128MB')")
                    cursor.fetchall()
                if expire_days and _expire_snapshots(config, database, cursor, table, expire_days):
                    expired_tables += 1
        _release_writer(database, warehouse, owner)

    return {
        "max_received_position": dataset["max_received_position"],
        "contiguous_position": dataset["contiguous_position"],
        "applied_checkpoint": dataset["applied_checkpoint"],
        "published_checkpoint": dataset["published_checkpoint"],
        "unresolved_commits": unknown,
        "publication_age_seconds": publication["age_seconds"] if publication else None,
        "snapshot_rows_received": dataset["received_snapshot_rows"],
        "snapshot_rows_expected": dataset["snapshot_row_count"],
        "gold_tables_expired": expired_tables,
    }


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
    cycle = commands.add_parser("cycle")
    for command in (transform, cycle):
        command.add_argument("--dataset", required=True)
        command.add_argument("--run-key", required=True)
        command.add_argument("--project", type=Path, default=Path("dbt_v2"))
        command.add_argument("--dbt", default="dbt")
        command.add_argument("--checkpoint-window", type=int, default=25_000,
                             help="Target CDC window size (1 through 250000), preserving transaction boundaries")
    cycle.add_argument("--landing-prefix", required=True)
    cycle.add_argument("--jar", type=Path, default=Path("/app/v2.jar"))
    cycle.add_argument("--batch-limit", type=int, default=2, choices=range(1, 17))
    cycle.add_argument("--group-limit", type=int, default=1, help="Maximum ingestion groups before applying the checkpoint")
    cycle.add_argument("--ack-dir", type=Path, default=os.environ.get("SHOPLAKE_V2_ACK_DIR"))
    maintenance = commands.add_parser("maintenance")
    maintenance.add_argument("--dataset", required=True)
    maintenance.add_argument("--compact", action="store_true")
    maintenance.add_argument("--expire-after-days", type=int, choices=range(14, 366), metavar="DAYS")
    maintenance.add_argument("--metrics", action="store_true")
    restore = commands.add_parser("restore-landing", help="Stage confirmed Raw batches into an isolated replay prefix")
    restore.add_argument("--dataset", required=True)
    restore.add_argument("--destination", required=True)
    clear = commands.add_parser("clear-stopped-writer", help="Release ownership after the old job and all its queries have terminated")
    clear.add_argument("--owner-token", type=UUID, required=True)
    args = parser.parse_args(argv)
    if args.command in {"cycle", "transform"} and not 1 <= args.checkpoint_window <= 250_000:
        parser.error("--checkpoint-window must be between 1 and 250000")
    if args.command == "cycle" and args.group_limit < 1:
        parser.error("--group-limit must be positive")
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
                initialize_dataset(database, warehouse, args.dataset, config.schema_prefix,
                                   args.snapshot_id, args.high_watermark, args.snapshot_rows)
            elif args.command == "restore-landing":
                scope = database.execute("""SELECT 1 FROM shoplake_v2.datasets
                    WHERE dataset_id = %s AND warehouse_key = %s AND schema_prefix = %s""",
                    (args.dataset, warehouse, config.schema_prefix)).fetchone()
                if scope is None:
                    raise LakehouseError("V2 replay source is outside the configured warehouse and prefix")
                count = restore_landing(database, ObjectStore(config), args.dataset, args.destination)
                print(json.dumps({"restored_batches": count, "dataset_id": args.dataset}))
            elif args.command == "maintenance":
                result = _maintenance(config, database, args.dataset, args.compact, args.expire_after_days)
                if args.metrics:
                    for name, value in result.items():
                        if value is not None:
                            print(f'shoplake_v2_{name}{{dataset="{args.dataset}"}} {value}')
                else:
                    print(json.dumps(result))
            else:
                if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", args.run_key):
                    raise LakehouseError("Invalid V2 run key")
                _bind_dataset_scope(database, warehouse, args.dataset, config.schema_prefix)
                if args.command == "cycle":
                    in_flight = database.execute("""SELECT run_key, dataset_id, schema_prefix FROM shoplake_v2.pipeline_runs
                        WHERE warehouse_key = %s AND stage <> 'PUBLISHED'""", (warehouse,)).fetchone()
                    if in_flight is None:
                        _ingest_landing(config, database, args.dataset, args.landing_prefix, args.jar,
                                        args.batch_limit, args.group_limit, args.ack_dir)
                    elif in_flight["dataset_id"] == args.dataset and in_flight["schema_prefix"] == config.schema_prefix:
                        args.run_key = in_flight["run_key"]
                    else:
                        raise LakehouseError("Another dataset has an unfinished run in the V2 warehouse")
                owner = _claim_writer(database, warehouse)
                print(json.dumps({"warehouse": warehouse, "owner_token": str(owner)}), flush=True)
                result = _transform(config, database, args.dataset, args.run_key, args.project, args.dbt,
                                    args.checkpoint_window)
                _release_writer(database, warehouse, owner)
                print(json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (LakehouseError, ValueError, subprocess.CalledProcessError) as exc:
        sys.exit(str(exc))
