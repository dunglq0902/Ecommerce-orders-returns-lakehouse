"""Drive a checkpointed dbt run from the PostgreSQL control plane."""

import json
import os
import re
import subprocess
import sys
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

from psycopg import connect
from psycopg.rows import dict_row

from shoplake.cli import parse_args
from shoplake.config import load_config
from shoplake.control import (
    _bind_dataset_scope,
    _claim_writer,
    _release_writer,
    _writer_lock,
    initialize_dataset,
)
from shoplake.errors import LakehouseError
from shoplake.hashing import sha256_bytes
from shoplake.maintenance import _maintenance
from shoplake.migrations import migrate
from shoplake.object_store import ObjectStore, s3_location
from shoplake.publication import current_gold_snapshots, export_reports, validate_identity

MAX_BATCH_BYTES = 32 * 1024 * 1024
MAX_MANIFEST_BYTES = 64 * 1024
MAX_GROUP_BYTES = 64 * 1024 * 1024
MAX_GROUP_ROWS = 25_000
_BATCH_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_EVENT_FILE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\.jsonl")
_RAW_MANIFEST = re.compile(
    r"(?:v2/)?dataset_id=(?P<dataset>[a-z0-9][a-z0-9_-]{0,62})/"
    r"(?:cdc|snapshot/snapshot_id=(?P<snapshot>[A-Za-z0-9][A-Za-z0-9_.-]{0,63}))/"
    rf"batch_id=(?P<batch>{_BATCH_ID.pattern})/manifest\.json"
)


def _confirmed_batches(database, dataset):
    return database.execute("""SELECT b.batch_id, b.checksum, b.raw_manifest_uri FROM shoplake.source_batches b
        JOIN shoplake.commit_groups g USING (dataset_id, commit_group_id)
        WHERE b.dataset_id = %s AND g.status = 'BRONZE_COMMITTED' ORDER BY b.batch_id""", (dataset,))


def restore_landing(database, store, dataset, destination):
    bucket, prefix = s3_location(destination)
    prefix = prefix.rstrip("/") + "/"
    restored = 0
    for row in _confirmed_batches(database, dataset):
        source_bucket, manifest_key = s3_location(row["raw_manifest_uri"])
        # The registry selects one exact pair even when both layouts exist.
        path = _RAW_MANIFEST.fullmatch(manifest_key)
        if (not path or path["dataset"] != dataset or path["batch"] != row["batch_id"]
                or row["raw_manifest_uri"] != f"s3://{source_bucket}/{manifest_key}"):
            raise LakehouseError("Raw manifest is outside the registered dataset or batch")
        manifest_bytes = store.bounded_get(source_bucket, manifest_key, MAX_MANIFEST_BYTES)
        manifest = json.loads(manifest_bytes)
        if not isinstance(manifest, dict):
            raise LakehouseError("Raw manifest must be a JSON object")
        filename = manifest.get("file_name", "")
        if (manifest.get("dataset_id") != dataset or manifest.get("batch_id") != row["batch_id"]
                or manifest.get("checksum") != row["checksum"]
                or manifest.get("snapshot_id") != path["snapshot"]
                or manifest.get("record_type", "CDC") != ("SNAPSHOT" if path["snapshot"] else "CDC")
                or not isinstance(filename, str) or not _EVENT_FILE.fullmatch(filename)):
            raise LakehouseError("Raw manifest does not match the registered batch")
        data_key = manifest_key.removesuffix("manifest.json") + "events.jsonl"
        data = store.bounded_get(source_bucket, data_key, MAX_BATCH_BYTES)
        if sha256_bytes(data) != row["checksum"]:
            raise LakehouseError("Raw data checksum does not match the registered batch")
        store.immutable_put(bucket, prefix + filename, data, "application/x-ndjson")
        store.immutable_put(bucket, prefix + row["batch_id"] + ".manifest.json", manifest_bytes, "application/json")
        restored += 1
    if not restored:
        raise LakehouseError("No confirmed Raw batches available for landing restore")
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
                raise LakehouseError(f"Invalid manifest at {key}")
            batch = manifest.get("batch_id", "")
            file = manifest.get("file_name", "")
            if (manifest.get("schema_version") != 2 or manifest.get("dataset_id") != dataset
                    or not isinstance(batch, str) or not _BATCH_ID.fullmatch(batch)
                    or leaf != f"{batch}.manifest.json" or not isinstance(file, str)
                    or not _EVENT_FILE.fullmatch(file)):
                raise LakehouseError(f"Invalid manifest identity at {key}")
            if batch in known:
                if known[batch] != manifest.get("checksum"):
                    raise LakehouseError(f"Landing checksum changed for batch {batch}")
                continue
            rows = manifest.get("row_count")
            if type(rows) is not int or not 1 <= rows <= MAX_GROUP_ROWS:
                raise LakehouseError(f"Invalid row count in manifest {key}")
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
           "CATALOG_TOKEN": config.catalog_token.get_secret_value() if config.catalog_token else "",
           "CATALOG_CREDENTIAL": config.catalog_credential.get_secret_value() if config.catalog_credential else ""}
    groups = _landing_groups(store, database, dataset, location, batch_limit)
    for group in islice(groups, group_limit):
        with TemporaryDirectory(prefix="shoplake-") as temporary:
            cmd = ["java", "-jar", str(jar), "ingest", "--namespace", f"{config.schema_prefix}_bronze"]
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
            if not _BATCH_ID.fullmatch(filename):
                raise LakehouseError("Confirmed batch has an invalid ID")
            (ack_dir / f"{filename}.ack").touch(exist_ok=True)


def _run_dbt(config, project, executable, macro, args):
    env = {**os.environ, "TRINO_HOST": config.trino_host, "TRINO_PORT": str(config.trino_port),
           "TRINO_HTTP_SCHEME": config.trino_http_scheme, "TRINO_CATALOG": config.trino_catalog,
           "TRINO_USER": config.trino_user, "SCHEMA_PREFIX": config.schema_prefix,
           "TRINO_PASSWORD": config.trino_password.get_secret_value() if config.trino_password else ""}
    command = [executable, "run-operation", macro, "--project-dir", str(project), "--profiles-dir",
               str(config.dbt_profiles_dir), "--target", config.dbt_target, "--args", json.dumps(args)]
    subprocess.run(command, env=env, check=True)


def _transform(config, database, dataset_id, run_key, project, dbt, checkpoint_window=25_000):
    dataset = database.execute("SELECT * FROM shoplake.datasets WHERE dataset_id = %s", (dataset_id,)).fetchone()
    if dataset is None or dataset["warehouse_key"] != str(config.warehouse_id):
        raise LakehouseError("Dataset is outside the configured warehouse")
    previous = database.execute("""SELECT * FROM shoplake.pipeline_runs
        WHERE dataset_id = %s AND run_key = %s""", (dataset_id, run_key)).fetchone()
    if previous is None:
        if not dataset["snapshot_ready"]:
            if dataset["received_snapshot_rows"] != dataset["snapshot_row_count"]:
                return {"stage": "AWAITING_SNAPSHOT", "received_rows": dataset["received_snapshot_rows"]}
            database.execute("SELECT shoplake.mark_snapshot_ready(%s)", (dataset_id,))
        database.execute("SELECT shoplake.advance_contiguous(%s, %s)", (dataset_id, checkpoint_window))
    snapshot = previous["bronze_snapshot_id"] if previous else dataset["last_bronze_snapshot_id"]
    run = database.execute("SELECT * FROM shoplake.open_run(%s, %s, %s, %s)",
                           (dataset_id, run_key, config.schema_prefix, snapshot)).fetchone()
    if run is None or run["run_key"] is None:
        return {"stage": "NO_CHANGES"}

    def dbt_run(macro, **kwargs):
        _run_dbt(config, project, dbt, macro,
                 {"schema_prefix": config.schema_prefix, "run_key": run_key, "dataset_id": dataset_id, **kwargs})

    def complete(stage, daily=None, product=None):
        database.execute("SELECT shoplake.complete_transform_stage(%s, %s, %s, %s, %s)",
                         (dataset_id, run_key, stage, daily, product))
        run.update(stage=stage, daily_snapshot_id=daily, product_snapshot_id=product)

    if run["stage"] == "CREATED":
        dbt_run("prepare_silver", w_start=run["w_start"], w_end=run["w_end"], bronze_snapshot_id=snapshot)
        dbt_run("prepare_gold")
        complete("PREPARED")
    if run["stage"] == "PREPARED":
        dbt_run("apply_silver")
        dbt_run("verify_silver")
        complete("SILVER_APPLIED")
    if run["stage"] == "SILVER_APPLIED":
        dbt_run("apply_gold")
        dbt_run("verify_gold")
        complete("GOLD_APPLIED", *current_gold_snapshots(config))
    if run["stage"] == "GOLD_APPLIED":
        uri, checksum = export_reports(config, ObjectStore(config), run)
        database.execute("SELECT shoplake.publish_run(%s, %s, %s, %s)", (dataset_id, run_key, uri, checksum))
    return {"stage": "PUBLISHED", "run_key": run_key, "source_checkpoint": run["w_end"]}


def main(argv=None):
    args = parse_args(argv)
    config = load_config(env_file=args.env_file)
    warehouse = str(config.warehouse_id)

    with connect(config.ops_postgres_dsn.get_secret_value(), autocommit=True, row_factory=dict_row) as database:
        if args.command == "migrate":
            migrate(database, args.directory)
        elif args.command == "clear-stopped-writer":
            _writer_lock(database, warehouse)
            _release_writer(database, warehouse, args.owner_token)
        else:
            validate_identity(config.schema_prefix, args.dataset)
            if args.command == "init-dataset":
                initialize_dataset(database, warehouse, args.dataset, config.schema_prefix,
                                   args.snapshot_id, args.high_watermark, args.snapshot_rows)
            elif args.command == "restore-landing":
                scope = database.execute("""SELECT 1 FROM shoplake.datasets
                    WHERE dataset_id = %s AND warehouse_key = %s AND schema_prefix = %s""",
                    (args.dataset, warehouse, config.schema_prefix)).fetchone()
                if scope is None:
                    raise LakehouseError("Replay source is outside the configured warehouse and prefix")
                count = restore_landing(database, ObjectStore(config), args.dataset, args.destination)
                print(json.dumps({"restored_batches": count, "dataset_id": args.dataset}))
            elif args.command == "maintenance":
                result = _maintenance(config, database, args.dataset, args.compact, args.expire_after_days)
                if args.metrics:
                    for name, value in result.items():
                        if value is not None:
                            print(f'shoplake_{name}{{dataset="{args.dataset}"}} {value}')
                else:
                    print(json.dumps(result))
            else:
                if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", args.run_key):
                    raise LakehouseError("Invalid run key")
                _bind_dataset_scope(database, warehouse, args.dataset, config.schema_prefix)
                if args.command == "cycle":
                    in_flight = database.execute("""SELECT run_key, dataset_id, schema_prefix FROM shoplake.pipeline_runs
                        WHERE warehouse_key = %s AND stage <> 'PUBLISHED'""", (warehouse,)).fetchone()
                    if in_flight is None:
                        _ingest_landing(config, database, args.dataset, args.landing_prefix, args.jar,
                                        args.batch_limit, args.group_limit, args.ack_dir or config.shoplake_ack_dir)
                    elif in_flight["dataset_id"] == args.dataset and in_flight["schema_prefix"] == config.schema_prefix:
                        args.run_key = in_flight["run_key"]
                    else:
                        raise LakehouseError("Another dataset has an unfinished run in the warehouse")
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
