"""Deterministic exports and a verified, atomic publication pointer."""

import csv
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_EVEN
from io import BytesIO, StringIO, TextIOWrapper
import json

from shoplake.errors import ConflictError, LakehouseError, QualityError, fail_at
from shoplake.object_store import digest, json_bytes
from shoplake.ops import safe_run_id

AUDIT = ["pipeline_run_id", "created_at", "updated_at", "source_system", "deleted_at", "dq_score"]
DAILY = [
    "order_created_date", "created_order_count", "completed_order_count",
    "cancelled_order_count", "returned_order_count", "gross_sales_vnd",
    "refund_amount_vnd", "net_sales_vnd", "cancelled_order_rate", "returned_order_rate",
] + AUDIT
PRODUCT = [
    "order_created_date", "product_id", "category", "completed_order_count",
    "returned_order_count", "sold_quantity", "returned_quantity", "gross_sales_vnd",
    "refund_amount_vnd", "net_sales_vnd", "returned_order_rate",
] + AUDIT
SCHEMAS = {"daily": DAILY, "product": PRODUCT}
NULL = "\\N"


def _cell(value, column):
    if value is None:
        return NULL
    if column.endswith("_vnd") or column.endswith("_count") or column.endswith("_quantity"):
        if isinstance(value, bool) or not isinstance(value, int):
            raise QualityError(f"Expected integer at {column}")
        return str(value)
    if column.endswith("_rate") or column == "dq_score":
        number = Decimal(str(value))
        if not number.is_finite() or not 0 <= number <= 1:
            raise QualityError(f"Invalid rate at {column}")
        return str(number.quantize(Decimal("0.000000"), rounding=ROUND_HALF_EVEN))
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise QualityError(f"Timestamp requires timezone at {column}")
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def csv_bytes(rows, columns):
    stream = StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(columns)
    for row in sorted(rows, key=lambda r: (str(r["order_created_date"]), str(r.get("product_id", "")))):
        writer.writerow([_cell(row[column], column) for column in columns])
    return stream.getvalue().encode("utf-8")


def check_gold(daily, product, run_id):
    """Defense at the export boundary in addition to named dbt tests."""
    for rows, grain in ((daily, ["order_created_date"]), (product, ["order_created_date", "product_id"])):
        keys = set()
        for row in rows:
            key = tuple(row[name] for name in grain)
            if any(x is None for x in key) or key in keys:
                raise QualityError("Null or duplicate Gold grain")
            keys.add(key)
            if row["pipeline_run_id"] != run_id or Decimal(str(row["dq_score"])) != 1:
                raise QualityError("Gold is not from this verified run")
            if row["deleted_at"] is not None or row["source_system"] != "synthetic_shop":
                raise QualityError("Invalid Gold audit metadata")
            for name, value in row.items():
                if name.endswith(("_vnd", "_count", "_quantity")):
                    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                        raise QualityError(f"Invalid nonnegative integer: {name}")
            if row["net_sales_vnd"] != row["gross_sales_vnd"] - row["refund_amount_vnd"]:
                raise QualityError("Net does not equal gross minus refunds")
            if row["returned_order_count"] > row["completed_order_count"]:
                raise QualityError("Returned order count exceeds completed order count")
            pairs = [("returned_order_rate", "returned_order_count", "completed_order_count")]
            if "created_order_count" in row:
                if row["completed_order_count"] + row["cancelled_order_count"] > row["created_order_count"]:
                    raise QualityError("Completed and cancelled counts exceed created")
                pairs.append(("cancelled_order_rate", "cancelled_order_count", "created_order_count"))
            elif row["returned_quantity"] > row["sold_quantity"]:
                raise QualityError("Returned quantity exceeds sold quantity")
            for rate, numerator, denominator in pairs:
                expected = None if row[denominator] == 0 else Decimal(row[numerator]) / Decimal(row[denominator])
                actual = row[rate]
                if ((expected is None) != (actual is None)
                        or (expected is not None and abs(Decimal(str(actual)) - expected) > Decimal("0.000001"))):
                    raise QualityError(f"Rate denominator mismatch: {rate}")
    for metric in ("gross_sales_vnd", "refund_amount_vnd", "net_sales_vnd"):
        by_day = {}
        for row in product:
            by_day[row["order_created_date"]] = by_day.get(row["order_created_date"], 0) + row[metric]
        for row in daily:
            if row[metric] != by_day.pop(row["order_created_date"], 0):
                raise QualityError(f"Product/daily reconciliation failed: {metric}")
        if by_day:
            raise QualityError("Product day missing in daily report")


class Reports:
    def __init__(self, config, store, ops):
        self.config, self.store, self.ops = config, store, ops
        self.bucket = config.s3_reports_bucket
        self.prefix = config.schema_prefix

    def manifest_key(self, run_id):
        return f"{self.prefix}/runs/{safe_run_id(run_id)}/manifest.json"

    def exists(self, run_id):
        return self.store.get(self.bucket, self.manifest_key(run_id)) is not None

    def verify(self, run_id):
        raw = self.store.require(self.bucket, self.manifest_key(run_id))
        try:
            manifest = json.loads(raw)
            if (manifest["schema_version"] != 1 or manifest["run_id"] != run_id
                    or manifest["schema_prefix"] != self.prefix
                    or manifest["warehouse_id"] != str(self.config.warehouse_id)
                    or set(manifest["files"]) != set(SCHEMAS)):
                raise ValueError("Manifest identity")
            tables = {}
            for name, columns in SCHEMAS.items():
                info = manifest["files"][name]
                expected_key = f"{self.prefix}/runs/{run_id}/{name}.csv"
                if info["key"] != expected_key or info["columns"] != columns:
                    raise ValueError("Manifest path/schema")
                data = self.store.require(self.bucket, expected_key)
                if digest(data) != info["sha256"]:
                    raise ValueError("CSV checksum")
                # Decode incrementally: StringIO of a full Unicode CSV can
                # retain several copies of a large report during UI reruns.
                # Share repeated dimensions/audit strings within this report;
                # each pool is bounded and is discarded after parsing.
                pools = {field: {} for field in ["order_created_date", "product_id", "category", *AUDIT] if field in columns}
                rows = []
                with TextIOWrapper(BytesIO(data), encoding="utf-8", newline="") as stream:
                    reader = csv.DictReader(stream)
                    if reader.fieldnames != columns:
                        raise ValueError("CSV header")
                    for row in reader:
                        if None in row or None in row.values():
                            raise ValueError("CSV row shape")
                        for field, pool in pools.items():
                            value = row[field]
                            if value in pool:
                                row[field] = pool[value]
                            elif len(pool) < 4096:
                                pool[value] = value
                        rows.append(row)
                tables[name] = rows
                if len(rows) != info["row_count"]:
                    raise ValueError("CSV row count/shape")
            return manifest, tables, digest(raw)
        except (KeyError, ValueError, TypeError, UnicodeError, csv.Error):
            raise QualityError("Report manifest, schema, row count or checksum is invalid") from None

    def export(self, run_id, daily, product, fault=None):
        run = self.ops.assert_owner(run_id)
        if self.exists(run_id):
            return self.verify(run_id)[0]
        if run["stage"] != "QUALITY_PASSED":
            raise QualityError("All dbt quality tests must pass before export")
        check_gold(daily, product, run_id)
        manifest = {
            "schema_version": 1, "warehouse_id": str(self.config.warehouse_id),
            "schema_prefix": self.prefix, "run_id": run_id,
            "started_at": run["started_at"].astimezone(timezone.utc).isoformat(),
            "files": {},
        }
        for name, rows in (("daily", daily), ("product", product)):
            for row in rows:
                for field in ("created_at", "updated_at"):
                    if _cell(row[field], field) != _cell(run["started_at"], field):
                        raise QualityError("Gold audit timestamp differs from fixed run started_at")
            data = csv_bytes(rows, SCHEMAS[name])
            key = f"{self.prefix}/runs/{run_id}/{name}.csv"
            self.store.immutable_put(self.bucket, key, data, "text/csv; charset=utf-8")
            manifest["files"][name] = {
                "key": key, "sha256": digest(data), "row_count": len(rows), "columns": SCHEMAS[name],
            }
            fail_at(f"after_{name}", fault)
        self.store.immutable_put(self.bucket, self.manifest_key(run_id), json_bytes(manifest), "application/json")
        self.verify(run_id)
        return manifest

    def promote(self, run_id, fault=None):
        self.ops.assert_owner(run_id)
        manifest, _, checksum = self.verify(run_id)
        fail_at("before_promote", fault)
        latest_key = f"{self.prefix}/latest.json"
        current = self.store.get(self.bucket, latest_key)
        pointer = {
            "run_id": run_id, "manifest_key": self.manifest_key(run_id), "manifest_sha256": checksum,
            "published_at": datetime.now(timezone.utc).isoformat(),
        }
        if current is None or json.loads(current).get("run_id") != run_id:
            self.store.replace(self.bucket, latest_key, json_bytes(pointer))
        else:
            existing = json.loads(current)
            if existing.get("manifest_sha256") != checksum or existing.get("manifest_key") != pointer["manifest_key"]:
                raise ConflictError("Published pointer differs from this immutable report")
        fail_at("after_promote", fault)
        uri = f"s3://{self.bucket}/{self.manifest_key(run_id)}"
        self.ops.finish(run_id, "SUCCEEDED", uri)
        return manifest

    def latest(self):
        raw = self.store.get(self.bucket, f"{self.prefix}/latest.json")
        if raw is None:
            raise LakehouseError("No report has been published yet")
        try:
            pointer = json.loads(raw)
            run_id = safe_run_id(pointer["run_id"])
            if pointer["manifest_key"] != self.manifest_key(run_id):
                raise ValueError
            manifest, tables, checksum = self.verify(run_id)
            if pointer["manifest_sha256"] != checksum:
                raise ValueError
        except (KeyError, ValueError, TypeError):
            raise QualityError("Invalid publication pointer") from None
        return {"publication": pointer, "manifest": manifest, **tables}


def summarize(report):
    daily = report["daily"]
    result = {column: sum(int(row[column]) for row in daily) for column in DAILY
              if column.endswith(("_vnd", "_count"))}
    for name, numerator, denominator in (
        ("cancelled_order_rate", "cancelled_order_count", "created_order_count"),
        ("returned_order_rate", "returned_order_count", "completed_order_count"),
    ):
        result[name] = None if not result[denominator] else str(Decimal(result[numerator]) / Decimal(result[denominator]))
    return {"run_id": report["manifest"]["run_id"], **result}
