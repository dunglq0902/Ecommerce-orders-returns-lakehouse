"""Publish checkpointed CSV reports from a fixed pair of Iceberg snapshots."""

import csv
from hashlib import file_digest, sha256
from io import TextIOWrapper
import json
import re
from tempfile import TemporaryFile

from botocore.exceptions import ClientError
from psycopg import connect as postgres_connect
from psycopg.rows import dict_row
from trino.auth import BasicAuthentication
from trino.dbapi import connect as trino_connect

from shoplake.errors import ConflictError, LakehouseError, QualityError
from shoplake.object_store import digest, json_bytes
from shoplake.reports import AUDIT, SCHEMAS, Reports, _cell


MARTS = {"daily": "mart_daily_sales", "product": "mart_product_sales"}
DATASET_PATTERN = r"[a-z0-9][a-z0-9_-]{0,62}"
PREFIX_PATTERN = r"v2_[a-z0-9][a-z0-9_]{0,39}"


def v2_identity(schema_prefix, dataset_id):
    if not re.fullmatch(PREFIX_PATTERN, schema_prefix):
        raise ValueError("Invalid V2 schema prefix")
    if not re.fullmatch(DATASET_PATTERN, dataset_id):
        raise ValueError("Invalid V2 dataset ID")


def trino_connection(config):
    return trino_connect(
        host=config.trino_host, port=config.trino_port, user=config.trino_user,
        http_scheme=config.trino_http_scheme, catalog=config.trino_catalog,
        schema=config.trino_schema, timezone="UTC", source="shoplake-v2",
        auth=BasicAuthentication(config.trino_user, config.trino_password.get_secret_value())
        if config.trino_password else None,
        request_timeout=60, max_attempts=3,
    )


def v2_mart(config, table):
    return f'"{config.trino_catalog}"."{config.schema_prefix}_transform"."{table}"'


def current_gold_snapshots(config):
    with trino_connection(config) as trino:
        cursor = trino.cursor()
        snapshots = []
        for table in MARTS.values():
            metadata = v2_mart(config, table + "$refs")
            cursor.execute(f"SELECT snapshot_id FROM {metadata} WHERE name = 'main'")
            row = cursor.fetchone()
            snapshots.append(row[0] if row else None)
        return snapshots


def _upload_csv(store, bucket, key, binary_stream, checksum):
    try:
        store.client.put_object(Bucket=bucket, Key=key, Body=binary_stream,
                                ContentType="text/csv; charset=utf-8", IfNoneMatch="*",
                                Metadata={"sha256": checksum})
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"PreconditionFailed", "ConditionalRequestConflict", "412", "409"}:
            raise

    body = store.client.get_object(Bucket=bucket, Key=key)["Body"]
    actual = sha256()
    try:
        while block := body.read(1024 * 1024):
            actual.update(block)
    finally:
        body.close()
    if actual.hexdigest() != checksum:
        raise ConflictError("Immutable V2 report differs from the pinned Iceberg snapshot")


def _export_csv(config, store, cursor, run, name, key):
    columns = SCHEMAS[name]
    measures = columns[:-len(AUDIT)]
    snapshot_id = run[f"{name}_snapshot_id"]
    count = 0
    audit = (run["run_key"], run["started_at"], run["started_at"], "synthetic_shop", None, 1)

    with TemporaryFile() as spool:
        text = TextIOWrapper(spool, encoding="utf-8", newline="")
        try:
            writer = csv.writer(text, lineterminator="\n")
            writer.writerow(columns)
            if snapshot_id is not None:
                table = v2_mart(config, MARTS[name])
                grain = "order_created_date" if name == "daily" else "order_created_date, product_id"
                cursor.execute(
                    f"SELECT {', '.join(measures)} FROM {table} FOR VERSION AS OF {snapshot_id:d} "
                    f"WHERE dataset_id = ? ORDER BY {grain}", (run["dataset_id"],),
                )
                while rows := cursor.fetchmany(4096):
                    for row in rows:
                        writer.writerow([_cell(value, name) for name, value in zip(columns, (*row, *audit), strict=True)])
                    count += len(rows)
            text.flush()
        finally:
            text.detach()
        spool.seek(0)
        checksum = file_digest(spool, "sha256").hexdigest()
        spool.seek(0)
        _upload_csv(store, config.s3_reports_bucket, key, spool, checksum)
    return {"key": key, "sha256": checksum, "columns": columns, "row_count": count}


def export_v2(config, store, run):
    v2_identity(config.schema_prefix, run["dataset_id"])
    if run["schema_prefix"] != config.schema_prefix or run["stage"] != "GOLD_APPLIED":
        raise QualityError("V2 report requires verified Gold in the configured schema")
    run_id = run["run_key"]
    manifest_key = Reports(config, store, None).manifest_key(run_id)
    folder = manifest_key.rsplit("/", 1)[0]
    # Keep the CSV format version shared with v1 readers. The V2 data protocol
    # is identified separately and the database owns the only V2 latest pointer.
    manifest = {
        "schema_version": 1, "data_protocol_version": 2,
        "warehouse_id": str(config.warehouse_id), "schema_prefix": config.schema_prefix,
        "dataset_id": run["dataset_id"], "source_checkpoint": run["w_end"], "run_id": run_id,
        "started_at": run["started_at"].isoformat(), "files": {},
        "tables": {table: {"snapshot_id": run[f"{name}_snapshot_id"]} for name, table in MARTS.items()},
    }
    with trino_connection(config) as trino:
        cursor = trino.cursor()
        for name in MARTS:
            manifest["files"][name] = _export_csv(config, store, cursor, run, name, f"{folder}/{name}.csv")
    encoded = json_bytes(manifest)
    store.immutable_put(config.s3_reports_bucket, manifest_key, encoded, "application/json")
    return f"s3://{config.s3_reports_bucket}/{manifest_key}", digest(encoded)


def read_v2_report(config, store, dataset_id, read_dsn):
    v2_identity(config.schema_prefix, dataset_id)
    with postgres_connect(read_dsn, row_factory=dict_row) as connection:
        row = connection.execute(
            "SELECT * FROM shoplake_v2.latest_publications WHERE dataset_id = %s AND schema_prefix = %s",
            (dataset_id, config.schema_prefix),
        ).fetchone()
    if row is None:
        raise LakehouseError("No V2 report has been published for this dataset")

    reports = Reports(config, store, None)
    manifest_key = reports.manifest_key(row["run_key"])
    expected_uri = f"s3://{config.s3_reports_bucket}/{manifest_key}"
    if row["manifest_uri"] != expected_uri:
        raise QualityError("V2 manifest URI does not match its publication")
    manifest, tables, checksum = reports.verify(row["run_key"])
    pinned = {table: {"snapshot_id": row[f"{name}_snapshot_id"]} for name, table in MARTS.items()}
    if (checksum != row["manifest_hash"] or manifest.get("data_protocol_version") != 2
            or manifest.get("dataset_id") != dataset_id or manifest.get("source_checkpoint") != row["source_checkpoint"]
            or manifest.get("tables") != pinned):
        raise QualityError("V2 report does not match its published checkpoint and snapshots")
    return {"publication": {**row, "published_at": row["published_at"].isoformat()}, "manifest": manifest, **tables}
