"""One immutable batch per Iceberg commit, recovered by inspecting actual data."""

from datetime import datetime, timezone
import json

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError, NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.expressions import EqualTo
from pyiceberg.io import load_file_io
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, LongType, NestedField, StringType, TimestamptzType

from shoplake.errors import ConflictError, fail_at

FIELDS = [
    ("batch_id", StringType()), ("source_row", LongType()), ("source_uri", StringType()),
    ("event_id", StringType()), ("entity_type", StringType()), ("entity_id", StringType()),
    ("source_version", LongType()), ("schema_version", IntegerType()),
    ("payload_json", StringType()), ("payload_hash", StringType()),
    ("occurred_at", TimestamptzType()), ("received_at", TimestamptzType()), ("ingested_at", TimestamptzType()),
    ("source_system", StringType()), ("batch_checksum", StringType()),
]


def catalog_for(config):
    properties = {
        "type": "rest", "uri": str(config.catalog_uri).rstrip("/"),
        "warehouse": config.catalog_warehouse,
        "s3.endpoint": str(config.s3_endpoint_url).rstrip("/"),
        "s3.access-key-id": config.s3_access_key_id.get_secret_value(),
        "s3.secret-access-key": config.s3_secret_access_key.get_secret_value(),
        "s3.region": config.s3_region, "s3.force-virtual-addressing": "false",
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    }
    if config.catalog_token:
        properties["token"] = config.catalog_token.get_secret_value()
    if config.catalog_credential:
        properties["credential"] = config.catalog_credential.get_secret_value()
    catalog = load_catalog("shoplake", **properties)
    if catalog.properties.get("prefix") != str(config.warehouse_id):
        raise ConflictError("Catalog warehouse name resolves to a different warehouse UUID")
    return catalog


class Bronze:
    def __init__(self, config):
        self.config = config
        self.catalog = catalog_for(config)
        self.identifier = (f"{config.schema_prefix}_bronze", "events")
        self._table = None

    def table(self):
        # A Bronze instance lives inside one warehouse advisory-lock scope.
        # Reuse parsed metadata across its batches; append refreshes this same
        # object after each commit. New/retried ingestion gets a new instance.
        if getattr(self, "_table", None) is not None:
            return self._table
        try:
            table = self.catalog.load_table(self.identifier)
        except NoSuchTableError:
            try:
                self.catalog.create_namespace(self.identifier[0])
            except NamespaceAlreadyExistsError:
                pass
            schema = Schema(*[NestedField(i, name, dtype, required=True) for i, (name, dtype) in enumerate(FIELDS, 1)])
            try:
                table = self.catalog.create_table(self.identifier, schema, properties={"format-version": "2"})
            except TableAlreadyExistsError:
                table = self.catalog.load_table(self.identifier)
        self._table = self.client_io(table)
        return self._table

    def client_io(self, table):
        """Use the configured endpoint from this client's network namespace.

        Lakekeeper advertises the service DNS used by its own storage profile.
        Host clients reach that same S3 storage through localhost published ports.
        This lab deliberately uses static credentials, never STS vending.
        """
        if hasattr(self, "config"):
            table.io = load_file_io({
                **table.io.properties,
                "s3.endpoint": str(self.config.s3_endpoint_url).rstrip("/"),
                "s3.access-key-id": self.config.s3_access_key_id.get_secret_value(),
                "s3.secret-access-key": self.config.s3_secret_access_key.get_secret_value(),
                "s3.region": self.config.s3_region, "s3.force-virtual-addressing": "false",
                "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            })
        return table

    def reconcile(self, table, manifest):
        rows = table.scan(
            row_filter=EqualTo("batch_id", manifest.batch_id),
            selected_fields=("batch_checksum", "source_row"),
        ).to_arrow().to_pylist()
        if not rows:
            return False
        if (len(rows) != manifest.row_count
                or {row["batch_checksum"] for row in rows} != {manifest.checksum}
                or {row["source_row"] for row in rows} != set(range(1, manifest.row_count + 1))):
            raise ConflictError("Bronze batch checksum/count/row identity mismatch; reconciliation required")
        return True

    def append(self, batch, run_id, started_at, fault=None):
        table = self.table()
        if not self.reconcile(table, batch.manifest):
            rows = []
            for number, event in enumerate(batch.events, 1):
                rows.append({
                    "batch_id": batch.manifest.batch_id, "source_row": number,
                    "source_uri": batch.source_uri, "event_id": event.event_id,
                    "entity_type": event.entity_type, "entity_id": event.entity_id,
                    "source_version": event.source_version, "schema_version": event.schema_version,
                    "payload_json": event.payload_json, "payload_hash": event.payload_hash,
                    "occurred_at": event.occurred_at, "received_at": batch.manifest.received_at,
                    "ingested_at": started_at,
                    "source_system": batch.manifest.source_system, "batch_checksum": batch.manifest.checksum,
                })
            fail_at("before_commit", fault)
            table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()), snapshot_properties={
                "batch_id": batch.manifest.batch_id, "batch_checksum": batch.manifest.checksum,
                "pipeline_run_id": run_id,
            })
            fail_at("after_commit", fault)
            table.refresh()
            self.client_io(table)
            if not self.reconcile(table, batch.manifest):
                raise ConflictError("Committed batch was not found")
        # The batch may be older than current snapshot. Locate its actual commit.
        snapshot = next(
            (s for s in reversed(table.snapshots())
             if s.summary and s.summary.get("batch_id") == batch.manifest.batch_id), None,
        )
        return snapshot.snapshot_id if snapshot else table.current_snapshot().snapshot_id


def ingest_batch(config, ops, store, bronze, batch, run_id, fault=None):
    """Caller holds the warehouse advisory lock across this operation."""
    run = ops.assert_owner(run_id)
    ops.stage(run_id, "INGEST")
    base = f"{config.schema_prefix}/{batch.manifest.batch_id}"
    # Exact source bytes (including manifest) are retained, never regenerated.
    store.immutable_put(config.s3_raw_bucket, f"{base}/{batch.manifest.file_name}", batch.data_bytes, "application/x-ndjson")
    store.immutable_put(config.s3_raw_bucket, f"{base}/manifest.json", batch.manifest_bytes, "application/json")
    ops.received(run_id, batch.manifest)
    snapshot_id = bronze.append(batch, run_id, run["started_at"], fault)
    ops.committed(run_id, batch.manifest, snapshot_id)
    return {"batch_id": batch.manifest.batch_id, "rows": batch.manifest.row_count, "snapshot_id": snapshot_id}
