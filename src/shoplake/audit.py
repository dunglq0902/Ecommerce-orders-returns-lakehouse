"""Read-only reconciliation and explicit single-table time-travel demonstrations."""

import json
import re

from shoplake.errors import LakehouseError, QualityError


def identifier(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
        raise LakehouseError("SQL namespace must be a lowercase identifier, at most 63 characters")
    return value


def qualified(config, layer, table, prefix=None):
    return f'"{identifier(config.trino_catalog)}"."{identifier(prefix or config.schema_prefix)}_{layer}"."{table}"'


def compare(config, other_prefix):
    from shoplake.pipeline import trino_query
    ignored = {"pipeline_run_id", "created_at", "updated_at", "ingested_at", "source_event_id"}
    counts = {}
    for layer, table in [
        ("silver", "silver_products"), ("silver", "silver_orders"),
        ("silver", "silver_order_items"), ("silver", "silver_returns"),
        ("gold", "gold_daily_sales"), ("gold", "gold_product_sales"),
    ]:
        left = trino_query(config, f"SELECT * FROM {qualified(config, layer, table)}")
        right = trino_query(config, f"SELECT * FROM {qualified(config, layer, table, other_prefix)}")
        # Preserve business created_at/updated_at in Silver. Gold has run audit.
        exclusions = ignored if layer == "gold" else {"ingested_at", "source_event_id"}
        normalize = lambda rows: sorted(json.dumps(
            {k: v for k, v in row.items() if k not in exclusions}, sort_keys=True, default=str,
        ) for row in rows)
        if normalize(left) != normalize(right):
            raise QualityError(f"Rebuild differs in {table}")
        counts[table] = len(left)
    return {"match": True, "source_prefix": config.schema_prefix, "other_prefix": other_prefix, "rows": counts}


def snapshots(config, table):
    from shoplake.pipeline import trino_query
    if table not in {"silver_products", "silver_orders", "silver_order_items", "silver_returns"}:
        raise LakehouseError("Time travel is restricted to persistent Silver tables")
    return trino_query(config, f"SELECT snapshot_id,committed_at,operation FROM {qualified(config, 'silver', table + '$snapshots')} ORDER BY committed_at")


def time_travel_returns(config, snapshot_id):
    """Orders/items must be unchanged between the requested and current snapshot."""
    from shoplake.pipeline import trino_query
    if not isinstance(snapshot_id, int) or snapshot_id <= 0:
        raise LakehouseError("snapshot-id must be a positive Iceberg snapshot ID")
    sql = f"""
    WITH refunds AS (
      SELECT order_item_id, sum(refund_amount_vnd) AS refund
      FROM {qualified(config, 'silver', 'silver_returns')} FOR VERSION AS OF {snapshot_id}
      WHERE status='refunded' AND deleted_at IS NULL GROUP BY order_item_id
    )
    SELECT coalesce(sum(i.line_amount_vnd),0) AS gross_sales_vnd,
           coalesce(sum(coalesce(r.refund,0)),0) AS refund_amount_vnd,
           coalesce(sum(i.line_amount_vnd-coalesce(r.refund,0)),0) AS net_sales_vnd
    FROM {qualified(config, 'silver', 'silver_order_items')} i
    JOIN {qualified(config, 'silver', 'silver_orders')} o ON i.order_id=o.order_id
    LEFT JOIN refunds r ON i.order_item_id=r.order_item_id
    WHERE i.deleted_at IS NULL AND o.deleted_at IS NULL AND o.status='completed'
    """
    return {"snapshot_id": snapshot_id, "reference_tables": "current unchanged orders/items", **trino_query(config, sql)[0]}
