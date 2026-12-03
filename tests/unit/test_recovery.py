"""Failure-boundary tests use controllable stores, never claim service integration."""

from contextlib import contextmanager
from datetime import date, datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField
import pytest

from shoplake.bronze import Bronze, FIELDS, ingest_batch
from shoplake.contracts import validate_batch
from shoplake.errors import ConflictError, InjectedFailure, QualityError
from shoplake.object_store import ObjectStore, digest
from shoplake.reports import Reports, check_gold, summarize, csv_bytes, DAILY

START = datetime(2026, 9, 10, 2, 0, tzinfo=timezone.utc)
ROOT = Path(__file__).resolve().parents[2]


class MemoryStore:
    require = ObjectStore.require

    def __init__(self):
        self.objects = {}

    def get(self, bucket, key):
        return self.objects.get((bucket, key))

    def immutable_put(self, bucket, key, data, content_type=None):
        current = self.get(bucket, key)
        if current is not None and current != data:
            raise ConflictError("Immutable object differs")
        self.objects[bucket, key] = data

    def replace(self, bucket, key, data):
        self.objects[bucket, key] = data


class MemoryOps:
    def __init__(self, stage="QUALITY_PASSED"):
        self.row = {"run_id": "test", "status": "RUNNING", "stage": stage, "started_at": START}
        self.batches = {}

    def get(self, run_id):
        return dict(self.row)

    def assert_owner(self, run_id):
        if self.row["status"] != "RUNNING":
            raise ConflictError("Not running")
        return dict(self.row)

    def stage(self, run_id, value):
        self.row["stage"] = value

    def finish(self, run_id, status, manifest_uri):
        self.row["status"] = status

    def received(self, run_id, manifest):
        self.batches.setdefault(manifest.batch_id, {"status": "RECEIVED"})

    def committed(self, run_id, manifest, snapshot_id):
        self.batches[manifest.batch_id] = {"status": "COMMITTED", "snapshot_id": snapshot_id}


@pytest.fixture
def context():
    config = SimpleNamespace(schema_prefix="test", warehouse_id="warehouse", s3_reports_bucket="reports", s3_raw_bucket="raw")
    store, ops = MemoryStore(), MemoryOps()
    return config, store, ops, Reports(config, store, ops)


def gold(run_id="test"):
    audit = dict(pipeline_run_id=run_id, created_at=START, updated_at=START,
                 source_system="synthetic_shop", deleted_at=None, dq_score=1.0)
    common = dict(order_created_date=date(2026, 9, 1), **audit)
    daily = [dict(common, created_order_count=3, completed_order_count=2, cancelled_order_count=1,
                  returned_order_count=1, gross_sales_vnd=250000, refund_amount_vnd=100000,
                  net_sales_vnd=150000, cancelled_order_rate=1/3, returned_order_rate=0.5)]
    product = [
        dict(common, product_id="P1", category="A", completed_order_count=1, returned_order_count=1,
             sold_quantity=2, returned_quantity=1, gross_sales_vnd=200000, refund_amount_vnd=100000,
             net_sales_vnd=100000, returned_order_rate=1.0),
        dict(common, product_id="P2", category="B", completed_order_count=1, returned_order_count=0,
             sold_quantity=1, returned_quantity=0, gross_sales_vnd=50000, refund_amount_vnd=0,
             net_sales_vnd=50000, returned_order_rate=0.0),
    ]
    return daily, product


@pytest.mark.parametrize("fault", ["after_daily", "after_product", "before_promote", "after_promote"])
def test_publication_fault_recovery(context, fault):
    config, store, ops, reports = context
    previous = b'{"run_id":"old"}\n'
    store.replace("reports", "test/latest.json", previous)
    daily, product = gold()
    with pytest.raises(InjectedFailure):
        reports.export("test", daily, product, fault)
        reports.promote("test", fault)
    immutable_before = {key: value for key, value in store.objects.items() if "/runs/" in key[1]}
    if fault != "after_promote":
        assert store.get("reports", "test/latest.json") == previous
    else:
        assert reports.latest()["manifest"]["run_id"] == "test"
    assert ops.row["status"] == "RUNNING"
    reports.export("test", daily, product)
    reports.promote("test")
    assert ops.row["status"] == "SUCCEEDED"
    for key, value in immutable_before.items():
        assert store.objects[key] == value
    result = summarize(reports.latest())
    assert result["net_sales_vnd"] == 150000
    assert result["returned_order_rate"] == "0.5"


def test_export_rejects_unverified_or_wrong_run(context):
    _, _, ops, reports = context
    daily, product = gold()
    ops.row["stage"] = "DBT_QUALITY"
    with pytest.raises(QualityError):
        reports.export("test", daily, product)
    ops.row["stage"] = "QUALITY_PASSED"
    with pytest.raises(QualityError):
        reports.export("test", *gold("other"))


def test_timestamp_is_fixed_and_reexport_is_immutable(context):
    _, store, _, reports = context
    daily, product = gold()
    daily[0]["created_at"] = START.replace(hour=4)
    with pytest.raises(QualityError, match="timestamp"):
        reports.export("test", daily, product)
    daily, product = gold()
    reports.export("test", daily, product, fault=None)
    before = dict(store.objects)
    reports.export("test", daily, product)
    assert store.objects == before


def test_partial_export_rejects_changed_bytes(context):
    _, _, _, reports = context
    daily, product = gold()
    with pytest.raises(InjectedFailure):
        reports.export("test", daily, product, "after_daily")
    daily[0]["created_order_count"] = 4
    daily[0]["cancelled_order_rate"] = .25
    with pytest.raises(ConflictError):
        reports.export("test", daily, product)


def test_reader_rejects_corruption_and_wrong_manifest(context):
    _, store, _, reports = context
    reports.export("test", *gold())
    reports.promote("test")
    store.objects["reports", "test/runs/test/daily.csv"] += b"corruption"
    with pytest.raises(QualityError, match="checksum"):
        reports.latest()


@pytest.mark.parametrize("change", [
    {"net_sales_vnd": 1}, {"returned_order_count": 3}, {"returned_order_rate": .1},
    {"gross_sales_vnd": 250000.0}, {"dq_score": .9}, {"deleted_at": START},
    {"created_order_count": 1}, {"cancelled_order_rate": None},
])
def test_gold_boundary_rejects_invalid_finance(change):
    daily, product = gold()
    daily[0].update(change)
    with pytest.raises(QualityError):
        check_gold(daily, product, "test")


def test_zero_denominator_is_null_and_csv_is_fixed():
    daily, _ = gold()
    daily[0].update(created_order_count=1, completed_order_count=0, cancelled_order_count=0,
                    returned_order_count=0, gross_sales_vnd=0, refund_amount_vnd=0, net_sales_vnd=0,
                    cancelled_order_rate=0, returned_order_rate=None)
    check_gold(daily, [], "test")
    data = csv_bytes(daily, DAILY)
    assert b"\r\n" not in data
    assert b"\\N" in data
    assert b"2026-09-10T02:00:00.000000Z" in data
    assert data == csv_bytes(daily, DAILY)


class IcebergTestDouble:
    """Model external commit boundaries; actual Iceberg is tested separately."""
    def __init__(self):
        self.rows = []
        self.commits = []

    def schema(self):
        return Schema(*[NestedField(i, name, dtype, required=True) for i, (name, dtype) in enumerate(FIELDS, 1)])

    def scan(self, row_filter, selected_fields):
        selected = [{key: row[key] for key in selected_fields} for row in self.rows
                    if row["batch_id"] == row_filter.literal.value]
        return SimpleNamespace(to_arrow=lambda: pa.Table.from_pylist(selected))

    def append(self, arrow, snapshot_properties):
        self.rows.extend(arrow.to_pylist())
        self.commits.append(SimpleNamespace(snapshot_id=len(self.commits) + 1, summary=snapshot_properties))

    def refresh(self):
        pass

    def snapshots(self):
        return self.commits

    def current_snapshot(self):
        return self.commits[-1]


@pytest.mark.parametrize("fault", ["before_commit", "after_commit"])
def test_bronze_commit_failure_reconciles_actual_rows(context, fault):
    config, store, ops, _ = context
    batch = validate_batch(ROOT / "fixtures/tiny/B01.manifest.json")
    table = IcebergTestDouble()
    bronze = object.__new__(Bronze)
    bronze.table = lambda: table
    with pytest.raises(InjectedFailure):
        ingest_batch(config, ops, store, bronze, batch, "test", fault)
    assert ops.batches["B01"]["status"] == "RECEIVED"
    assert len(table.rows) == (0 if fault == "before_commit" else 8)
    ingest_batch(config, ops, store, bronze, batch, "test")
    ingest_batch(config, ops, store, bronze, batch, "test")
    assert len(table.rows) == 8
    assert len(table.commits) == 1
    assert ops.batches["B01"]["status"] == "COMMITTED"


def test_bronze_detects_partial_commit(context):
    config, store, ops, _ = context
    batch = validate_batch(ROOT / "fixtures/tiny/B01.manifest.json")
    table = IcebergTestDouble()
    bronze = object.__new__(Bronze)
    bronze.table = lambda: table
    ingest_batch(config, ops, store, bronze, batch, "test")
    table.rows.pop()
    with pytest.raises(ConflictError, match="mismatch"):
        ingest_batch(config, ops, store, bronze, batch, "test")


def test_raw_is_byte_exact(context):
    config, store, ops, _ = context
    batch = validate_batch(ROOT / "fixtures/tiny/B01.manifest.json")
    bronze = object.__new__(Bronze)
    table = IcebergTestDouble()
    bronze.table = lambda: table
    ingest_batch(config, ops, store, bronze, batch, "test")
    assert store.require("raw", "test/B01/B01.jsonl") == batch.data_bytes
    assert store.require("raw", "test/B01/manifest.json") == batch.manifest_bytes
    assert {row["payload_hash"] for row in table.rows} == {event.payload_hash for event in batch.events}
