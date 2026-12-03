"""Disk-partitioned independent oracle; RAM follows a creation-day cohort.

SQL here only routes JSON history to tests.reference, which owns all business
rules. Global identity checks run before routing, so cross-cohort conflicts and
orphans cannot disappear. Intended for offline acceptance, never production ETL.
"""

from contextlib import closing
from datetime import datetime, timedelta, timezone
from itertools import chain
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from tests.reference import QualityError, _content, evaluate


def evaluate_on_disk(events, directory):
    with closing(sqlite3.connect(Path(directory) / "oracle.sqlite")) as db:
        db.executescript("""
            PRAGMA cache_size=-8192;
            PRAGMA temp_store=FILE;
            CREATE TABLE events(event_id TEXT PRIMARY KEY, kind TEXT, entity TEXT,
                                version INTEGER, order_id TEXT, content TEXT, body TEXT);
            CREATE TABLE cohorts(order_id TEXT PRIMARY KEY, day TEXT);
        """)
        occurrences = 0
        for raw in events:
            event = raw.model_dump(mode="json") if hasattr(raw, "model_dump") else raw
            occurrences += 1
            content = _content(event)
            previous = db.execute("SELECT content FROM events WHERE event_id=?", (event["event_id"],)).fetchone()
            if previous:
                if previous[0] != content:
                    raise QualityError("premerge", "event_content_conflict", event["event_id"])
                continue
            kind, payload = event["entity_type"], event["payload"]
            order_id = payload.get("order_id")
            db.execute("INSERT INTO events VALUES (?,?,?,?,?,?,?)", (
                event["event_id"], kind, event["entity_id"], event["source_version"],
                order_id, content, json.dumps(event, ensure_ascii=False)))
            if kind == "order":
                day = datetime.fromisoformat(payload["created_at"].replace("Z", "+00:00")).astimezone(
                    timezone(timedelta(hours=7))).date().isoformat()
                prior = db.execute("SELECT day FROM cohorts WHERE order_id=?", (order_id,)).fetchone()
                if prior and prior[0] != day:
                    raise QualityError("premerge", "immutable_fields", order_id)
                db.execute("INSERT OR IGNORE INTO cohorts VALUES (?,?)", (order_id, day))
            if occurrences % 50000 == 0:
                db.commit()
        if not occurrences:
            raise ValueError("Dataset is empty")
        db.executescript("""
            CREATE INDEX event_order ON events(order_id);
            CREATE INDEX event_identity ON events(kind,entity,version);
            CREATE INDEX cohort_day ON cohorts(day,order_id);
        """)
        conflict = db.execute("""SELECT entity FROM events GROUP BY kind,entity,version
                                 HAVING count(DISTINCT content)>1 LIMIT 1""").fetchone()
        if conflict:
            raise QualityError("premerge", "entity_version_conflict", conflict[0])
        moved = db.execute("""SELECT entity FROM events WHERE kind<>'product'
                              GROUP BY kind,entity HAVING count(DISTINCT order_id)>1 LIMIT 1""").fetchone()
        if moved:
            raise QualityError("premerge", "cross_order_history", moved[0])
        orphan = db.execute("""SELECT e.entity FROM events e LEFT JOIN cohorts c USING(order_id)
                               WHERE e.kind<>'product' AND c.order_id IS NULL LIMIT 1""").fetchone()
        if orphan:
            raise QualityError("quality", "missing_order", orphan[0])
        products = [json.loads(row[0]) for row in db.execute("SELECT body FROM events WHERE kind='product'")]
        # Also validate product-only datasets.
        evaluate(products)
        counts = dict(db.execute("SELECT kind,count(DISTINCT entity) FROM events GROUP BY kind"))
        daily, product = [], []
        for (day,) in db.execute("SELECT DISTINCT day FROM cohorts ORDER BY day"):
            rows = db.execute("""SELECT e.body FROM cohorts c JOIN events e USING(order_id)
                                  WHERE c.day=?""", (day,))
            result = evaluate(chain(products, (json.loads(row[0]) for row in rows)))
            daily.extend(result.daily)
            product.extend(result.product)
        return {"bronze_rows": occurrences,
                "unique_events": db.execute("SELECT count(*) FROM events").fetchone()[0],
                "silver_counts": {kind: counts.get(kind, 0) for kind in ("product", "order", "order_item", "return")},
                "daily": daily, "product": product}


def prepare_on_disk(directory):
    from tests.scale_acceptance import source_events
    with TemporaryDirectory(prefix="shoplake-oracle-") as work:
        result = evaluate_on_disk(source_events(directory), work)
    return {"dataset": json.loads((directory / "dataset.json").read_bytes()),
            "batches": len(list(directory.glob("*.manifest.json"))), **result}
