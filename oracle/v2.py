"""Independent disk-backed ShopLake V2 report oracle for a frozen source checkpoint."""

import argparse
import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from itertools import zip_longest
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory


BANGKOK = timezone(timedelta(hours=7))
MEASURES = ("gross_sales_vnd", "refund_amount_vnd", "net_sales_vnd")


def _day(timestamp):
    return datetime.fromisoformat(timestamp).astimezone(BANGKOK).date().isoformat()


def _open_source(database, source, checkpoint):
    database.executescript("""
        PRAGMA temp_store = FILE;
        PRAGMA cache_size = -16384;
        CREATE TABLE seen (event_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, position INTEGER UNIQUE,
            sequence INTEGER UNIQUE, tx TEXT, tx_sequence INTEGER, tx_count INTEGER);
        CREATE TABLE current (kind TEXT NOT NULL, id TEXT NOT NULL, version INTEGER NOT NULL, payload TEXT NOT NULL,
            PRIMARY KEY (kind, id));
    """)
    manifests = sorted(source.glob("*.manifest.json"))
    headers = [(path, json.loads(path.read_bytes())) for path in manifests]
    dataset_ids = {header["dataset_id"] for _, header in headers}
    snapshots = {(header["snapshot_id"], header["snapshot_high_watermark"], header["snapshot_row_count"])
                 for _, header in headers if header["record_type"] == "SNAPSHOT"}
    if len(dataset_ids) != 1 or len(snapshots) != 1:
        raise ValueError("Oracle requires exactly one complete dataset snapshot")
    dataset = dataset_ids.pop()
    snapshot_id, watermark, snapshot_rows = snapshots.pop()
    if checkpoint < watermark:
        raise ValueError("Checkpoint precedes snapshot")

    for manifest_path, header in headers:
        filename = header["file_name"]
        if filename != Path(filename).name:
            raise ValueError("Oracle source files must be siblings of their manifests")
        digest = sha256()
        count = 0
        with (manifest_path.parent / filename).open("rb") as stream:
            for line in stream:
                count += 1
                digest.update(line)
                event = json.loads(line)
                position = event["source_position"]
                if position is not None and position > checkpoint:
                    continue
                if event["dataset_id"] != dataset or event["record_type"] != header["record_type"]:
                    raise ValueError("Event is outside its source manifest scope")
                if position is None and event["snapshot_id"] != snapshot_id:
                    raise ValueError("Unexpected snapshot ID")
                canonical = json.dumps(event, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                fingerprint = sha256(canonical.encode()).hexdigest()
                previous = database.execute("SELECT fingerprint FROM seen WHERE event_id=?", (event["event_id"],)).fetchone()
                if previous is not None:
                    if previous[0] != fingerprint:
                        raise ValueError("Event content changed during redelivery")
                    continue
                database.execute("INSERT INTO seen VALUES(?,?,?,?,?,?,?)", (
                    event["event_id"], fingerprint, position, event.get("snapshot_sequence"),
                    event.get("transaction_id"), event.get("transaction_sequence"), event.get("transaction_event_count"),
                ))
                payload = json.dumps(event["payload"], ensure_ascii=False, sort_keys=True)
                current = database.execute("SELECT version, payload FROM current WHERE kind=? AND id=?",
                                           (event["entity_type"], event["entity_id"])).fetchone()
                if current is not None and current["version"] == event["source_version"]:
                    if current["payload"] != payload:
                        raise ValueError("Entity version contains conflicting values")
                database.execute("""INSERT INTO current VALUES(?,?,?,?)
                    ON CONFLICT(kind,id) DO UPDATE SET version=excluded.version, payload=excluded.payload
                    WHERE excluded.version>current.version""", (
                    event["entity_type"], event["entity_id"], event["source_version"], payload,
                ))
        if count != header["row_count"] or digest.hexdigest() != header["checksum"]:
            raise ValueError(f"Checksum or row count differs: {manifest_path.name}")
        database.commit()

    snapshot_shape = database.execute("SELECT count(sequence), min(sequence), max(sequence) FROM seen").fetchone()
    cdc_shape = database.execute("SELECT count(position), min(position), max(position) FROM seen").fetchone()
    expected_cdc = (checkpoint - watermark, watermark + 1, checkpoint) if checkpoint > watermark else (0, None, None)
    if tuple(snapshot_shape) != (snapshot_rows, 1, snapshot_rows) or tuple(cdc_shape) != expected_cdc:
        raise ValueError("Source prefix has a gap")
    if database.execute("""SELECT tx FROM seen WHERE position IS NOT NULL GROUP BY tx
        HAVING min(tx_count)<>max(tx_count) OR count(*)<>max(tx_count) OR min(tx_sequence)<>1
            OR max(tx_sequence)<>max(tx_count) OR min(position-tx_sequence)<>max(position-tx_sequence) LIMIT 1""").fetchone():
        raise ValueError("Checkpoint splits a source transaction")
    return dataset


def evaluate(database, source, checkpoint):
    database.row_factory = sqlite3.Row
    database.create_function("bangkok_day", 1, _day, deterministic=True)
    dataset = _open_source(database, source, checkpoint)
    database.executescript("""
        CREATE TABLE orders AS SELECT id, json_extract(payload,'$.status') AS status,
            bangkok_day(json_extract(payload,'$.created_at')) AS order_created_date
            FROM current WHERE kind='order' AND json_extract(payload,'$.deleted_at') IS NULL;
        CREATE UNIQUE INDEX order_id ON orders(id);
        CREATE TABLE refunds AS SELECT json_extract(payload,'$.order_item_id') AS id,
            sum(json_extract(payload,'$.refund_amount_vnd')) AS amount,
            sum(json_extract(payload,'$.return_quantity')) AS quantity
            FROM current WHERE kind='return' AND json_extract(payload,'$.status')='refunded'
            AND json_extract(payload,'$.deleted_at') IS NULL GROUP BY id;
        CREATE UNIQUE INDEX refund_id ON refunds(id);
        CREATE TABLE finance AS SELECT orders.order_created_date, orders.id AS order_id,
            json_extract(item.payload,'$.product_id') AS product_id,
            json_extract(item.payload,'$.quantity') AS sold_quantity,
            json_extract(item.payload,'$.line_amount_vnd') AS gross_sales_vnd,
            coalesce(refunds.amount,0) AS refund_amount_vnd, coalesce(refunds.quantity,0) AS returned_quantity
            FROM current item JOIN orders ON orders.id=json_extract(item.payload,'$.order_id')
            LEFT JOIN refunds ON refunds.id=item.id WHERE item.kind='order_item' AND orders.status='completed'
            AND json_extract(item.payload,'$.deleted_at') IS NULL;
    """)
    daily = database.execute("""WITH daily_finance AS (
        SELECT order_created_date, sum(gross_sales_vnd) AS gross_sales_vnd, sum(refund_amount_vnd) AS refund_amount_vnd,
            count(DISTINCT CASE WHEN returned_quantity>0 THEN order_id END) AS returned_order_count
        FROM finance GROUP BY order_created_date
    ), daily_orders AS (
        SELECT order_created_date, count(*) AS created_order_count, sum(status='completed') AS completed_order_count,
            sum(status='cancelled') AS cancelled_order_count FROM orders GROUP BY order_created_date
    )
    SELECT daily_orders.*, coalesce(returned_order_count,0) AS returned_order_count,
        coalesce(gross_sales_vnd,0) AS gross_sales_vnd, coalesce(refund_amount_vnd,0) AS refund_amount_vnd,
        coalesce(gross_sales_vnd-refund_amount_vnd,0) AS net_sales_vnd
    FROM daily_orders LEFT JOIN daily_finance USING(order_created_date) ORDER BY order_created_date""")
    daily_rows = [dict(row) for row in daily]
    totals = {field: sum(row[field] for row in daily_rows) for field in MEASURES}
    return {"dataset_id": dataset, "source_checkpoint": checkpoint, "daily": daily_rows, "totals": totals,
            "completed_lines": database.execute("SELECT count(*) FROM finance").fetchone()[0]}


def product_rows(database):
    return database.execute("""SELECT finance.order_created_date, finance.product_id,
        json_extract(product.payload,'$.category') AS category, count(DISTINCT order_id) AS completed_order_count,
        count(DISTINCT CASE WHEN returned_quantity>0 THEN order_id END) AS returned_order_count,
        sum(sold_quantity) AS sold_quantity, sum(returned_quantity) AS returned_quantity,
        sum(gross_sales_vnd) AS gross_sales_vnd, sum(refund_amount_vnd) AS refund_amount_vnd,
        sum(gross_sales_vnd-refund_amount_vnd) AS net_sales_vnd
        FROM finance JOIN current product ON product.kind='product' AND product.id=finance.product_id
        GROUP BY finance.order_created_date, finance.product_id ORDER BY finance.order_created_date, finance.product_id""")


def compare_csv(path, expected):
    with path.open(encoding="utf-8", newline="") as stream:
        for number, (actual, row) in enumerate(zip_longest(csv.DictReader(stream), expected), 1):
            if row is None or actual is None or any(actual.get(key) != str(value) for key, value in dict(row).items()):
                raise ValueError(f"Oracle differs from {path.name} at data row {number}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--checkpoint", required=True, type=int)
    parser.add_argument("--daily-csv", type=Path)
    parser.add_argument("--product-csv", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="shoplake-v2-oracle-") as directory:
        database = sqlite3.connect(Path(directory) / "oracle.sqlite")
        try:
            result = evaluate(database, args.source, args.checkpoint)
            if args.daily_csv:
                compare_csv(args.daily_csv, result["daily"])
            if args.product_csv:
                compare_csv(args.product_csv, product_rows(database))
            print(json.dumps(result, indent=2))
        finally:
            database.close()


if __name__ == "__main__":
    main()
