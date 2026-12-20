"""Report pipeline progress and maintain Iceberg tables and snapshots."""

from shoplake.control import _claim_writer, _release_writer
from shoplake.errors import LakehouseError
from shoplake.publication import MARTS, mart_table, trino_connection


def _expire_snapshots(config, database, cursor, table, days):
    snapshot_column = "daily_snapshot_id" if table == MARTS["daily"] else "product_snapshot_id"
    pinned = {row["snapshot_id"] for row in database.execute(f"""SELECT {snapshot_column} AS snapshot_id
        FROM shoplake.latest_publications WHERE schema_prefix = %s AND {snapshot_column} IS NOT NULL""",
                                                              (config.schema_prefix,))}
    metadata = mart_table(config, table + "$snapshots")
    cursor.execute(f"""SELECT snapshot_id FROM {metadata}
        WHERE committed_at <= current_timestamp - INTERVAL '{days - 1:d}' DAY""")
    if pinned.intersection(row[0] for row in cursor.fetchall()):
        return False
    cursor.execute(f"ALTER TABLE {mart_table(config, table)} EXECUTE expire_snapshots(retention_threshold => '{days:d}d')")
    cursor.fetchall()
    return True


def _maintenance(config, database, dataset_id, compact, expire_days):
    dataset = database.execute("""SELECT * FROM shoplake.datasets
        WHERE dataset_id = %s AND warehouse_key = %s AND schema_prefix = %s""",
        (dataset_id, str(config.warehouse_id), config.schema_prefix)).fetchone()
    if dataset is None:
        raise LakehouseError("No dataset in the configured warehouse")
    publication = database.execute("""SELECT extract(epoch FROM clock_timestamp() - published_at)::bigint AS age_seconds
        FROM shoplake.latest_publications WHERE dataset_id = %s""", (dataset_id,)).fetchone()
    unknown = database.execute("""SELECT count(*) AS count FROM shoplake.commit_groups
        WHERE dataset_id = %s AND status IN ('COMMITTING', 'COMMIT_UNKNOWN')""", (dataset_id,)).fetchone()["count"]

    expired_tables = 0
    if compact or expire_days:
        warehouse = dataset["warehouse_key"]
        owner = _claim_writer(database, warehouse)
        in_flight = database.execute("""SELECT EXISTS (SELECT 1 FROM shoplake.pipeline_runs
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
                    cursor.execute(f"ALTER TABLE {mart_table(config, table)} EXECUTE optimize(file_size_threshold => '128MB')")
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
