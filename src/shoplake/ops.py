"""PostgreSQL run ownership and batch audit, separate from Iceberg commits."""

from contextlib import contextmanager
from hashlib import sha256
import re

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from shoplake.errors import ConflictError, LakehouseError

DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
 run_id text PRIMARY KEY,
 warehouse_id uuid NOT NULL,
 schema_prefix text NOT NULL,
 batch_ids jsonb NOT NULL DEFAULT '[]',
 status text NOT NULL CHECK (status IN ('RUNNING','SUCCEEDED','FAILED')),
 stage text NOT NULL DEFAULT 'BEGIN',
 started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 finished_at timestamptz,
 snapshot_ids jsonb NOT NULL DEFAULT '{}',
 report_manifest_uri text,
 error_message text
);
CREATE UNIQUE INDEX IF NOT EXISTS one_running_per_warehouse
 ON ops.pipeline_runs(warehouse_id) WHERE status = 'RUNNING';
CREATE TABLE IF NOT EXISTS ops.ingestion_batches (
 warehouse_id uuid NOT NULL,
 schema_prefix text NOT NULL,
 batch_id text NOT NULL,
 checksum text NOT NULL,
 expected_rows bigint NOT NULL CHECK(expected_rows > 0),
 committed_rows bigint,
 status text NOT NULL CHECK (status IN ('RECEIVED','COMMITTED','FAILED')),
 snapshot_id bigint,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 error_stage text,
 error_message text,
 PRIMARY KEY (warehouse_id,schema_prefix,batch_id)
);
"""


def safe_run_id(run_id: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", run_id):
        raise LakehouseError("run_id must contain 1–128 letters, digits, dots, underscores or hyphens")
    return run_id


class Ops:
    def __init__(self, config):
        self.config = config

    def connect(self):
        return psycopg.connect(self.config.ops_postgres_dsn.get_secret_value(), row_factory=dict_row,
                               connect_timeout=10)

    def init(self):
        with self.connect() as conn:
            conn.execute(DDL)

    @contextmanager
    def lock(self):
        # Session lock spans independently committed audit writes and external I/O.
        # It is released by PostgreSQL if the worker dies, but RUNNING is retained.
        key = int.from_bytes(sha256(str(self.config.warehouse_id).encode()).digest()[:8], "big", signed=True)
        with self.connect() as conn:
            if not conn.execute("SELECT pg_try_advisory_lock(%s) AS locked", (key,)).fetchone()["locked"]:
                raise ConflictError("A warehouse writer is active; retry after it stops")
            try:
                yield
            finally:
                conn.execute("SELECT pg_advisory_unlock(%s)", (key,))

    def get(self, run_id):
        safe_run_id(run_id)
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM ops.pipeline_runs WHERE run_id=%s", (run_id,)).fetchone()
        if row is None:
            raise LakehouseError("Unknown run ID; begin the run first")
        if str(row["warehouse_id"]) != str(self.config.warehouse_id) or row["schema_prefix"] != self.config.schema_prefix:
            raise ConflictError("Run belongs to another warehouse or namespace")
        return row

    def begin(self, run_id):
        safe_run_id(run_id)
        try:
            with self.connect() as conn:
                conn.execute(
                    """INSERT INTO ops.pipeline_runs(run_id,warehouse_id,schema_prefix,status)
                       VALUES (%s,%s,%s,'RUNNING') ON CONFLICT(run_id) DO NOTHING""",
                    (run_id, self.config.warehouse_id, self.config.schema_prefix),
                )
        except psycopg.errors.UniqueViolation:
            raise ConflictError("Warehouse already has a RUNNING owner; reconcile it before a new run") from None
        row = self.get(run_id)
        if row["status"] == "FAILED":
            raise ConflictError("This owner is FAILED; manual retry requires a new run ID")
        return row

    def assert_owner(self, run_id):
        row = self.get(run_id)
        if row["status"] != "RUNNING":
            raise ConflictError("Writer requires the active RUNNING owner")
        return row

    def stage(self, run_id, stage):
        self.assert_owner(run_id)
        with self.connect() as conn:
            conn.execute("UPDATE ops.pipeline_runs SET stage=%s WHERE run_id=%s AND status='RUNNING'", (stage, run_id))

    def received(self, run_id, manifest):
        self.assert_owner(run_id)
        params = (self.config.warehouse_id, self.config.schema_prefix, manifest.batch_id)
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO ops.ingestion_batches(warehouse_id,schema_prefix,batch_id,checksum,expected_rows,status)
                   VALUES (%s,%s,%s,%s,%s,'RECEIVED') ON CONFLICT DO NOTHING""",
                (*params, manifest.checksum, manifest.row_count),
            )
            row = conn.execute(
                "SELECT * FROM ops.ingestion_batches WHERE warehouse_id=%s AND schema_prefix=%s AND batch_id=%s FOR UPDATE",
                params,
            ).fetchone()
            if row["checksum"] != manifest.checksum or row["expected_rows"] != manifest.row_count:
                raise ConflictError("Batch ID already exists with a different checksum or row count")
            conn.execute(
                """UPDATE ops.pipeline_runs SET batch_ids=batch_ids || %s
                   WHERE run_id=%s AND NOT batch_ids @> %s""",
                (Jsonb([manifest.batch_id]), run_id, Jsonb([manifest.batch_id])),
            )

    def committed(self, run_id, manifest, snapshot_id):
        self.assert_owner(run_id)
        with self.connect() as conn:
            conn.execute(
                """UPDATE ops.ingestion_batches SET status='COMMITTED',committed_rows=%s,snapshot_id=%s,
                   updated_at=clock_timestamp(),error_stage=NULL,error_message=NULL
                   WHERE warehouse_id=%s AND schema_prefix=%s AND batch_id=%s""",
                (manifest.row_count, snapshot_id, self.config.warehouse_id, self.config.schema_prefix, manifest.batch_id),
            )
            conn.execute(
                "UPDATE ops.pipeline_runs SET snapshot_ids=snapshot_ids || %s WHERE run_id=%s",
                (Jsonb({"bronze": str(snapshot_id)}), run_id),
            )

    def finish(self, run_id, status, manifest_uri=None):
        if status not in {"SUCCEEDED", "FAILED"}:
            raise ValueError("Invalid terminal status")
        row = self.get(run_id)
        if row["status"] == status:
            return
        if row["status"] != "RUNNING":
            raise ConflictError("Cannot change a terminal owner")
        with self.connect() as conn:
            conn.execute(
                """UPDATE ops.pipeline_runs SET status=%s,stage=%s,finished_at=clock_timestamp(),
                   report_manifest_uri=%s WHERE run_id=%s AND status='RUNNING'""",
                (status, status, manifest_uri, run_id),
            )

    def list_runs(self, limit=20):
        with self.connect() as conn:
            return conn.execute(
                """SELECT run_id,status,stage,started_at,finished_at,batch_ids,report_manifest_uri
                   FROM ops.pipeline_runs WHERE warehouse_id=%s AND schema_prefix=%s
                   ORDER BY started_at DESC LIMIT %s""", (self.config.warehouse_id, self.config.schema_prefix, limit),
            ).fetchall()
