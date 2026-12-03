"""Live PyIceberg -> Trino -> MERGE -> time-travel compatibility check.

Creates an isolated namespace; leaves the small table for inspection. No dev
table or published report is modified. Exit zero requires every assertion.
"""
import json
from uuid import uuid4

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from shoplake.bronze import Bronze
from shoplake.config import load_config
from shoplake.pipeline import trino_query


def main():
    config = load_config()
    namespace = f"test_platform_{uuid4().hex[:12]}"
    bronze = Bronze(config)
    catalog = bronze.catalog
    catalog.create_namespace(namespace)
    table = catalog.create_table((namespace, "compatibility"),
        schema=Schema(NestedField(1, "id", LongType(), required=True),
                      NestedField(2, "value", StringType(), required=True)),
        properties={"format-version": "2"})
    bronze.client_io(table)
    initial = [{"id": 1, "value": "before"}, {"id": 2, "value": "retained"}]
    table.append(pa.Table.from_pylist(initial, schema=table.schema().as_arrow()))
    snapshot = table.current_snapshot().snapshot_id
    qualified = f"{config.trino_catalog}.{namespace}.compatibility"
    assert trino_query(config, f"SELECT id, value FROM {qualified} ORDER BY id") == initial
    merge = f"""MERGE INTO {qualified} t USING (VALUES (BIGINT '1', 'after'), (BIGINT '3', 'new')) s(id, value)
        ON t.id = s.id WHEN MATCHED THEN UPDATE SET value=s.value
        WHEN NOT MATCHED THEN INSERT (id, value) VALUES(s.id, s.value)"""
    expected = [{"id": 1, "value": "after"}, {"id": 2, "value": "retained"}, {"id": 3, "value": "new"}]
    for _ in range(2):
        trino_query(config, merge)
        assert trino_query(config, f"SELECT id, value FROM {qualified} ORDER BY id") == expected
    assert trino_query(config, f"SELECT id, value FROM {qualified} FOR VERSION AS OF {snapshot} ORDER BY id") == initial
    table.refresh()
    bronze.client_io(table)
    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == expected
    print(json.dumps({"status": "PASS", "namespace": namespace,
        "checks": ["pyiceberg_append", "trino_read", "trino_merge_replay", "time_travel", "pyiceberg_read_after_merge"],
        "initial_snapshot": snapshot, "current_snapshot": table.current_snapshot().snapshot_id}))


if __name__ == "__main__":
    main()
