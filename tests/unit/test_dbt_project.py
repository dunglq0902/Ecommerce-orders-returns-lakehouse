"""Execute the project's SQL against handwritten fixture expectations.

DuckDB executes SQLGlot's Trino-to-DuckDB translation in an isolated dbt test
environment. These tests exercise real model SELECTs and quality queries; they
do not substitute for Trino MERGE, Iceberg snapshot, or catalog integration.
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")
jinja2 = pytest.importorskip("jinja2")

ROOT = Path(__file__).resolve().parents[2]
DBT = ROOT / "dbt"
METADATA = {
    "pipeline_run_id": "sql-test-run",
    "pipeline_started_at": "2026-10-20T00:00:00Z",
}
ENTITY_KEYS = {
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "returns": "return_id",
}


def _compiler_error(message):
    raise ValueError(message)


def render(path: Path, *, incremental=False, this="", metadata=None):
    macros = "\n".join(
        macro.read_text(encoding="utf-8")
        for macro in sorted((DBT / "macros").glob("*.sql"))
    )
    template = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(
        macros + "\n" + path.read_text(encoding="utf-8")
    )
    variables = METADATA if metadata is None else metadata
    return template.render(
        ref=lambda name: name,
        source=lambda namespace, name: f"{namespace}_{name}",
        config=lambda **kwargs: "",
        is_incremental=lambda: incremental,
        this=this,
        var=lambda name, default=None: variables.get(name, default),
        env_var=lambda name, default=None: default,
        execute=True,
        exceptions=SimpleNamespace(raise_compiler_error=_compiler_error),
    )


def portable_sql(sql):
    return sqlglot.transpile(sql, read="trino", write="duckdb")[0]


class SQLFixture:
    def __init__(self):
        self.db = duckdb.connect()
        self.db.execute("SET TimeZone='UTC'")
        # SQLGlot retains Trino's AT_TIMEZONE as a named function. The models
        # use its result only for local DATE extraction, which this implements.
        self.db.execute(
            "create macro at_timezone(value, zone) as timezone(zone, value)"
        )
        self.db.execute(
            "create macro from_iso8601_timestamp_nanos(value) as cast(value as timestamptz)"
        )
        self.db.execute(
            """create table bronze_events (
                batch_id varchar, source_row bigint, source_uri varchar,
                event_id varchar, entity_type varchar, entity_id varchar,
                source_version bigint, schema_version integer,
                payload_json varchar, payload_hash varchar,
                occurred_at timestamptz, received_at timestamptz,
                ingested_at timestamptz, source_system varchar,
                batch_checksum varchar
            )"""
        )
        self.batch_number = 0

    def append(self, events, batch_id=None):
        self.batch_number += 1
        batch_id = batch_id or f"test-{self.batch_number}"
        for row, event in enumerate(events, 1):
            # Event ID and delivery fields are deliberately excluded by contract.
            canonical = {key: value for key, value in event.items() if key != "event_id"}
            payload_hash = hashlib.sha256(
                json.dumps(canonical, sort_keys=True).encode()
            ).hexdigest()
            self.db.execute(
                "insert into bronze_events values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    batch_id, row, f"fixture://{batch_id}.jsonl",
                    event["event_id"], event["entity_type"], event["entity_id"],
                    event["source_version"], event["schema_version"],
                    json.dumps(event["payload"]), payload_hash, event["occurred_at"],
                    "2026-10-20T00:00:00Z", "2026-10-20T00:00:00Z",
                    "synthetic_shop", "0" * 64,
                ],
            )

    def load(self, batch):
        events = [
            json.loads(line)
            for line in (ROOT / "fixtures" / "tiny" / f"{batch}.jsonl").read_text(
                encoding="utf-8"
            ).splitlines()
        ]
        self.append(events, batch)
        return events

    def stage(self):
        for name in ["event_keys", "events", *ENTITY_KEYS]:
            self.materialize(f"staging/stg_{name}", view=True)

    def materialize(self, name, *, view=False):
        path = DBT / "models" / f"{name}.sql"
        kind = "view" if view else "table"
        self.db.execute(
            f"create or replace {kind} {path.stem} as {portable_sql(render(path))}"
        )

    def silver(self, *, incremental=False):
        for entity, key in ENTITY_KEYS.items():
            name = f"silver_{entity}"
            path = DBT / "models" / "silver" / f"{name}.sql"
            if not incremental:
                self.materialize(f"silver/{name}")
                continue
            sql = portable_sql(render(path, incremental=True, this=name))
            self.db.execute(f"create or replace temp table merge_input as {sql}")
            # Test exactly the candidate rows emitted to dbt's MERGE adapter.
            self.db.execute(
                f"delete from {name} using merge_input s where {name}.{key} = s.{key}"
            )
            self.db.execute(f"insert into {name} select * from merge_input")

    def gold(self):
        self.materialize("intermediate/int_order_line_finance", view=True)
        self.materialize("gold/gold_daily_sales")
        self.materialize("gold/gold_product_sales")

    def errors(self, group, test):
        path = DBT / "tests" / group / f"{test}.sql"
        return self.db.execute(portable_sql(render(path))).fetchall()

    def assert_gate(self, group):
        for path in sorted((DBT / "tests" / group).glob("*.sql")):
            assert self.errors(group, path.stem) == [], path.stem

    def pipeline(self, *, incremental=False):
        self.stage()
        self.assert_gate("premerge")
        self.silver(incremental=incremental)
        self.assert_gate("quality")
        self.gold()
        self.assert_gate("gold_quality")

    def daily(self):
        return self.db.execute(
            """select created_order_count, completed_order_count,
                      cancelled_order_count, returned_order_count,
                      gross_sales_vnd, refund_amount_vnd, net_sales_vnd,
                      cancelled_order_rate, returned_order_rate
               from gold_daily_sales order by order_created_date"""
        ).fetchall()


@pytest.fixture
def sql_fixture():
    fixture = SQLFixture()
    yield fixture
    fixture.db.close()


def test_tiny_progression_replay_and_late_version(sql_fixture):
    f = sql_fixture
    b01 = f.load("B01")
    f.pipeline()
    assert f.daily() == [(3, 1, 1, 0, 200000, 0, 200000, 1 / 3, 0.0)]
    f.load("B02")
    f.pipeline(incremental=True)
    assert f.daily() == [(3, 2, 1, 0, 250000, 0, 250000, 1 / 3, 0.0)]
    b03 = f.load("B03")
    f.pipeline(incremental=True)
    assert f.daily() == [(3, 2, 1, 1, 250000, 100000, 150000, 1 / 3, 0.5)]
    assert f.db.execute(
        """select product_id, gross_sales_vnd, refund_amount_vnd,
                  net_sales_vnd, returned_order_rate
           from gold_product_sales order by product_id"""
    ).fetchall() == [
        ("P1", 200000, 100000, 100000, 1.0),
        ("P2", 50000, 0, 50000, 0.0),
    ]
    f.append(b03)
    old_o2 = next(e for e in b01 if e["entity_id"] == "O2")
    f.append([old_o2])
    f.pipeline(incremental=True)
    assert f.db.execute("select count(*) from bronze_events").fetchone() == (12,)
    assert f.db.execute("select count(*) from stg_events").fetchone() == (10,)
    assert f.db.execute(
        "select status, source_version from silver_orders where order_id='O2'"
    ).fetchone() == ("completed", 2)
    assert f.daily()[0][6] == 150000
    # Rebuilding from identical history must match the incremental result.
    before = f.daily()
    f.pipeline()
    assert f.daily() == before


@pytest.mark.parametrize("different_event_id", [False, True])
def test_conflicts_remain_visible_before_dedup(sql_fixture, different_event_id):
    f = sql_fixture
    events = f.load("B01")
    f.pipeline()
    changed = copy.deepcopy(events[0])
    changed["payload"]["product_name"] = "conflicting name"
    if different_event_id:
        changed["event_id"] += "-different"
    f.append([changed])
    f.stage()
    assert f.errors("premerge", "no_entity_version_conflicts")
    assert bool(f.errors("premerge", "no_event_content_conflicts")) is not different_event_id
    assert f.db.execute(
        "select product_name from silver_products where product_id='P1'"
    ).fetchone() == ("Product P1",)


def test_equal_content_different_event_ids_has_one_state(sql_fixture):
    f = sql_fixture
    events = f.load("B01")
    duplicate = copy.deepcopy(events[0])
    duplicate["event_id"] += "-new-delivery-id"
    f.append([duplicate])
    f.pipeline()
    assert f.db.execute("select count(*) from silver_products").fetchone() == (2,)
    assert f.daily()[0][6] == 200000


def test_two_returns_do_not_multiply_gross_and_third_fails(sql_fixture):
    f = sql_fixture
    f.load("B01")
    f.load("B02")
    first = f.load("B03")[0]
    second = copy.deepcopy(first)
    second.update(event_id="return-R2-v1", entity_id="R2")
    second["payload"]["return_id"] = "R2"
    f.append([second])
    f.pipeline()
    assert f.daily()[0][3:7] == (1, 250000, 200000, 50000)
    third = copy.deepcopy(second)
    third.update(event_id="return-R3-v1", entity_id="R3")
    third["payload"]["return_id"] = "R3"
    f.append([third])
    f.stage()
    f.silver(incremental=True)
    assert f.errors("quality", "refunds_within_sale")


def test_return_tombstone_restores_net(sql_fixture):
    f = sql_fixture
    f.load("B01")
    f.load("B02")
    first = f.load("B03")[0]
    f.pipeline()
    tombstone = copy.deepcopy(first)
    tombstone.update(event_id="return-R1-v2", source_version=2)
    tombstone["payload"].update(
        deleted_at="2026-09-11T00:00:00Z",
        updated_at="2026-09-11T00:00:00Z",
    )
    tombstone["occurred_at"] = "2026-09-11T00:00:00Z"
    f.append([tombstone])
    f.pipeline(incremental=True)
    assert f.daily()[0][3:7] == (0, 250000, 0, 250000)
    assert f.db.execute(
        "select count(*) from silver_returns where deleted_at is not null"
    ).fetchone() == (1,)


def test_multiple_lines_count_one_order_and_requested_return_does_not_reduce_net(sql_fixture):
    f = sql_fixture
    events = f.load("B01")
    return_event = f.load("B03")[0]
    f.db.execute("delete from bronze_events")
    # The handwritten T054 shape: one order, two products, two lines.
    selected = [e for e in events if e["entity_id"] in {"P1", "P2", "O1", "L1", "L2"}]
    for event in selected:
        if event["entity_id"] == "L2":
            event["payload"]["order_id"] = "O1"
    f.append(selected)
    requested = copy.deepcopy(return_event)
    requested["payload"]["status"] = "requested"
    f.append([requested])
    f.pipeline()
    assert f.daily() == [(1, 1, 0, 0, 250000, 0, 250000, 0.0, 0.0)]
    refunded = copy.deepcopy(return_event)
    refunded.update(event_id="return-R1-v2", source_version=2)
    second = copy.deepcopy(return_event)
    second.update(event_id="return-R2-v1", entity_id="R2")
    second["payload"]["return_id"] = "R2"
    f.append([refunded, second])
    f.pipeline(incremental=True)
    assert f.daily() == [(1, 1, 0, 1, 250000, 200000, 50000, 0.0, 1.0)]
    assert f.db.execute(
        "select sum(completed_order_count) from gold_product_sales"
    ).fetchone() == (2,)


def test_incremental_input_excludes_equal_and_older_versions_than_target(sql_fixture):
    f = sql_fixture
    f.load("B01")
    f.pipeline()
    path = DBT / "models" / "silver" / "silver_orders.sql"
    sql = portable_sql(render(path, incremental=True, this="silver_orders"))
    assert f.db.execute(sql).fetchall() == []
    # An existing newer state must be protected even if upstream history is
    # accidentally reduced: stale rows must not become unmatched MERGE inserts.
    f.db.execute("update silver_orders set source_version=99 where order_id='O2'")
    assert f.db.execute(sql).fetchall() == []


def test_pending_day_preserves_null_return_rate_and_bangkok_date(sql_fixture):
    f = sql_fixture
    events = f.load("B01")
    f.db.execute("delete from bronze_events")
    only_pending = [e for e in events if e["entity_id"] in {"P2", "O2", "L2"}]
    for event in only_pending:
        if event["entity_id"] == "O2":
            event["payload"]["created_at"] = "2026-08-31T18:00:00Z"
    f.append(only_pending)
    f.pipeline()
    assert f.daily() == [(1, 0, 0, 0, 0, 0, 0, 0.0, None)]
    assert str(f.db.execute("select order_created_date from gold_daily_sales").fetchone()[0]) == "2026-09-01"
    assert f.db.execute("select count(*) from gold_product_sales").fetchone() == (0,)


@pytest.mark.parametrize("kind", ["created_at", "unit_price_vnd", "status"])
def test_premerge_rejects_immutable_fields_and_status_regression(sql_fixture, kind):
    f = sql_fixture
    events = f.load("B01")
    source_id = "L1" if kind == "unit_price_vnd" else "O1"
    changed = copy.deepcopy(next(e for e in events if e["entity_id"] == source_id))
    changed["event_id"] += "-v2"
    changed["source_version"] = 2
    changed["payload"][kind] = {
        "created_at": "2026-09-02T00:00:00Z",
        "unit_price_vnd": 123456,
        "status": "cancelled",
    }[kind]
    f.append([changed])
    f.stage()
    test = {
        "created_at": "immutable_order_created_at",
        "unit_price_vnd": "immutable_order_item_sale",
        "status": "valid_order_status_history",
    }[kind]
    assert f.errors("premerge", test)


def test_gold_requires_fixed_run_metadata():
    with pytest.raises(ValueError, match="Gold requires"):
        render(DBT / "models" / "gold" / "gold_daily_sales.sql", metadata={})


def test_microseconds_are_preserved_in_business_and_run_timestamps(sql_fixture):
    f = sql_fixture
    events = f.load("B01")
    f.db.execute("delete from bronze_events")
    order = next(e for e in events if e["entity_id"] == "O1")
    order["payload"]["created_at"] = "2026-09-01T00:00:00.123456Z"
    f.append(events)
    f.pipeline()
    assert f.db.execute(
        "select created_at from silver_orders where order_id='O1'"
    ).fetchone()[0].microsecond == 123456
    path = DBT / "models" / "gold" / "gold_daily_sales.sql"
    sql = render(path, metadata={
        **METADATA, "pipeline_started_at": "2026-10-20T00:00:00.654321Z",
    })
    assert f.db.execute(f"select created_at from ({portable_sql(sql)})").fetchone()[0].microsecond == 654321


@pytest.mark.parametrize("case", ["orphan", "cancelled", "wrong_order", "wrong_amount", "deleted_parent"])
def test_quality_rejects_invalid_return_or_parent(sql_fixture, case):
    f = sql_fixture
    f.load("B01")
    f.load("B02")
    first = f.load("B03")[0]
    f.db.execute("delete from bronze_events where entity_type='return'")
    bad = copy.deepcopy(first)
    if case == "orphan":
        bad["payload"]["order_item_id"] = "missing-line"
    elif case == "cancelled":
        bad["payload"].update(order_id="O3", order_item_id="L3")
    elif case == "wrong_order":
        bad["payload"]["order_id"] = "O2"
    elif case == "wrong_amount":
        bad["payload"]["refund_amount_vnd"] = 50000
    f.append([bad])
    f.stage()
    f.silver()
    if case == "deleted_parent":
        f.db.execute("update silver_orders set deleted_at=updated_at where order_id='O1'")
        assert f.errors("quality", "active_order_item_parents")
    target = "valid_return_amounts" if case == "wrong_amount" else "active_return_parents"
    assert f.errors("quality", target)


def test_narrow_event_keys_preserve_first_delivery_identity(sql_fixture):
    f = sql_fixture
    events = f.load("B01")
    f.append([events[0]], batch_id="A-redelivery")
    f.db.execute("update bronze_events set ingested_at='2026-10-21T00:00:00Z' where batch_id='A-redelivery'")
    f.stage()
    query = "select batch_id,source_row,source_uri from stg_events where event_id=?"
    assert f.db.execute(query, [events[0]["event_id"]]).fetchone() == ("B01", 1, "fixture://B01.jsonl")
    # Timestamp takes precedence over lexical batch ordering, with the payload
    # joined from that exact delivery row rather than a coincidental row number.
    f.db.execute("update bronze_events set ingested_at='2026-10-19T00:00:00Z' where batch_id='A-redelivery'")
    f.stage()
    assert f.db.execute(query, [events[0]["event_id"]]).fetchone() == ("A-redelivery", 1, "fixture://A-redelivery.jsonl")
    assert f.db.execute("select count(*) from stg_events").fetchone()[0] == len(events)
