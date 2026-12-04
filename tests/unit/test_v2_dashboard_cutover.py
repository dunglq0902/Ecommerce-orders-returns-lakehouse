"""Exercise the V2 report reader through the Streamlit dashboard."""

from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

st = pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest

from oracle.v2 import evaluate, product_rows
from shoplake import config, object_store, v2_reports
from shoplake.object_store import digest, json_bytes
from shoplake.reports import SCHEMAS, csv_bytes


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "fixtures"
PUBLISHED_AT = datetime(2026, 12, 4, tzinfo=timezone.utc)


class FixtureStore:
    def __init__(self):
        self.objects = {}

    def get(self, bucket, key):
        assert bucket == "reports"
        return self.objects.get(key)

    def require(self, bucket, key):
        assert bucket == "reports"
        return self.objects[key]

    def add(self, prefix, run_id, daily, product, **attributes):
        folder = f"{prefix}/runs/{run_id}"
        manifest_key = f"{folder}/manifest.json"
        audit = {"pipeline_run_id": run_id, "created_at": PUBLISHED_AT, "updated_at": PUBLISHED_AT,
                 "source_system": "synthetic_shop", "deleted_at": None, "dq_score": 1}
        files = {}
        for name, rows in (("daily", daily), ("product", product)):
            rows = [_with_rates({**row, **audit}) for row in rows]
            body = csv_bytes(rows, SCHEMAS[name])
            key = f"{folder}/{name}.csv"
            self.objects[key] = body
            files[name] = {"key": key, "columns": SCHEMAS[name], "sha256": digest(body), "row_count": len(rows)}
        manifest = json_bytes({"schema_version": 1, "schema_prefix": prefix, "warehouse_id": "warehouse",
                               "run_id": run_id, "files": files, **attributes})
        self.objects[manifest_key] = manifest
        return manifest_key, digest(manifest)


def _with_rates(row):
    completed = row["completed_order_count"]
    row["returned_order_rate"] = Decimal(row["returned_order_count"]) / completed if completed else None
    if "created_order_count" in row:
        total = row["created_order_count"]
        row["cancelled_order_rate"] = Decimal(row["cancelled_order_count"]) / total if total else None
    return row


def test_dashboard_tracks_the_verified_publication(monkeypatch):
    store = FixtureStore()
    expected = json.loads((FIXTURES / "v2/expected.json").read_text(encoding="utf-8"))
    windows = {}
    for step in (expected["delivery_steps"][0], expected["delivery_steps"][-1]):
        checkpoint = step["published_checkpoint"]
        with closing(sqlite3.connect(":memory:")) as db:
            shadow = evaluate(db, FIXTURES / "v2", checkpoint)
            products = [dict(row) for row in product_rows(db)]
        assert all(amount == step[measure] for measure, amount in shadow["totals"].items())
        run = f"v2_w{checkpoint}"
        snapshots = {"mart_daily_sales": {"snapshot_id": checkpoint + 1000},
                     "mart_product_sales": {"snapshot_id": checkpoint + 2000}}
        key, manifest_hash = store.add("v2_shadow", run, shadow["daily"], products,
                                       dataset_id=expected["dataset_id"], source_checkpoint=checkpoint,
                                       data_protocol_version=2, tables=snapshots)
        windows[checkpoint] = {
            "run_key": run, "source_checkpoint": checkpoint, "manifest_uri": f"s3://reports/{key}",
            "manifest_hash": manifest_hash, "published_at": PUBLISHED_AT,
            "daily_snapshot_id": snapshots["mart_daily_sales"]["snapshot_id"],
            "product_snapshot_id": snapshots["mart_product_sales"]["snapshot_id"],
        }

    original = dict(store.objects)
    control = SimpleNamespace(row=windows[100], reads=0)

    class ReadOnlyControl:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def execute(self, sql, parameters):
            assert sql.startswith("SELECT * FROM shoplake_v2.latest_publications")
            assert parameters == (expected["dataset_id"], "v2_shadow")
            control.reads += 1
            return SimpleNamespace(fetchone=lambda: control.row)

    def read_connection(dsn, **kwargs):
        assert dsn == "isolated-read-only"
        return ReadOnlyControl()

    monkeypatch.setattr(v2_reports, "postgres_connect", read_connection)
    monkeypatch.setattr(config, "load_config", lambda **_: SimpleNamespace(
        s3_reports_bucket="reports", schema_prefix=os.environ["SCHEMA_PREFIX"], warehouse_id="warehouse",
        shoplake_v2_dataset_id=os.environ["SHOPLAKE_V2_DATASET_ID"],
        shoplake_v2_read_dsn=SimpleNamespace(get_secret_value=lambda: os.environ["SHOPLAKE_V2_READ_DSN"])))
    monkeypatch.setattr(object_store, "ObjectStore", lambda _: store)

    def display(dataset):
        monkeypatch.setenv("SCHEMA_PREFIX", "v2_shadow")
        monkeypatch.setenv("SHOPLAKE_V2_DATASET_ID", dataset)
        monkeypatch.setenv("SHOPLAKE_V2_READ_DSN", "isolated-read-only")
        st.cache_resource.clear()
        app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=30).run()
        assert not app.exception
        return app

    def assert_metrics(app, run, values):
        assert not app.error
        assert [metric.value for metric in app.metric] == values
        assert any(f"Run: {run} ·" in caption.value for caption in app.caption)

    try:
        dataset = expected["dataset_id"]
        assert_metrics(display(dataset), "v2_w100", ["250.000 ₫", "1", "0.00%", "0.00%"])
        control.row = windows[102]
        assert_metrics(display(dataset), "v2_w102", ["150.000 ₫", "1", "0.00%", "100.00%"])
        control.row = {**windows[102], "product_snapshot_id": 999}
        invalid = display(dataset)
        assert not invalid.metric
        assert any("published checkpoint and snapshots" in error.value for error in invalid.error)

        assert control.reads == 3
        assert store.objects == original
    finally:
        st.cache_resource.clear()
