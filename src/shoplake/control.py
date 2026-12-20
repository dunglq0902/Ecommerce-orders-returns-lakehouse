"""Manage PostgreSQL dataset scope and warehouse writer ownership."""

from uuid import uuid4

from shoplake.errors import LakehouseError


def _bind_dataset_scope(database, warehouse, dataset, schema_prefix):
    database.execute("SELECT shoplake.bind_dataset_scope(%s, %s, %s)", (dataset, warehouse, schema_prefix))


def initialize_dataset(database, warehouse, dataset, schema_prefix, snapshot, watermark, snapshot_count):
    with database.transaction():
        database.execute("""INSERT INTO shoplake.datasets (
            dataset_id, warehouse_key, snapshot_id, snapshot_high_watermark, snapshot_row_count
        ) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (dataset_id) DO NOTHING""",
                         (dataset, warehouse, snapshot, watermark, snapshot_count))
        row = database.execute("SELECT * FROM shoplake.datasets WHERE dataset_id = %s FOR UPDATE", (dataset,)).fetchone()
        if tuple(row[key] for key in ("warehouse_key", "snapshot_id", "snapshot_high_watermark", "snapshot_row_count")) != (
            warehouse, snapshot, watermark, snapshot_count
        ):
            raise LakehouseError("Dataset already exists with another warehouse, snapshot, watermark or row count")
        _bind_dataset_scope(database, warehouse, dataset, schema_prefix)


def _writer_lock(database, warehouse):
    row = database.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired", (warehouse,)).fetchone()
    if not row["acquired"]:
        raise LakehouseError("Another writer is active for the warehouse")


def _claim_writer(database, warehouse):
    _writer_lock(database, warehouse)
    owner = uuid4()
    row = database.execute("""INSERT INTO shoplake.writer_ownership (warehouse_key, owner_token)
        VALUES (%s, %s) ON CONFLICT (warehouse_key) DO NOTHING RETURNING owner_token""", (warehouse, owner)).fetchone()
    if row is None:
        current = database.execute("SELECT owner_token FROM shoplake.writer_ownership WHERE warehouse_key = %s",
                                   (warehouse,)).fetchone()
        raise LakehouseError(f"Unresolved writer {current['owner_token']}. Verify its execution has stopped before recovery.")
    return owner


def _release_writer(database, warehouse, owner):
    cursor = database.execute("DELETE FROM shoplake.writer_ownership WHERE warehouse_key = %s AND owner_token = %s",
                              (warehouse, owner))
    if cursor.rowcount != 1:
        raise LakehouseError("Writer ownership changed")
