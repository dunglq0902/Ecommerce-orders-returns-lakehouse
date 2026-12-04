"""ShopLake V2 CSV schema and immutable report verification."""

import csv
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_EVEN
from io import BytesIO, StringIO, TextIOWrapper
import json

from shoplake.errors import QualityError
from shoplake.object_store import digest
import re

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


class Reports:
    def __init__(self, config, store):
        self.config, self.store = config, store
        self.bucket = config.s3_reports_bucket
        self.prefix = config.schema_prefix

    def manifest_key(self, run_id):
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", run_id):
            raise QualityError("Invalid V2 report run key")
        return f"{self.prefix}/runs/{run_id}/manifest.json"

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
