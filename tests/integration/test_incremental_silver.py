"""Run the Silver/Gold acceptance against a local Trino Iceberg catalog.

Set SHOPLAKE_TEST_TRINO_PORT to opt in. The fixture uses unique silver_* schemas.
"""

import json
import os
import subprocess
import sys
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "fixtures"
PORT = os.environ.get("SHOPLAKE_TEST_TRINO_PORT")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not PORT, reason="set SHOPLAKE_TEST_TRINO_PORT for live Iceberg verification"),
]


def read_events(name):
    return [json.loads(line) for line in (FIXTURE / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()]


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def write_bronze_event(cursor, table, row):
    content_fields = (
        "dataset_id", "entity_id", "entity_type", "occurred_at", "operation", "payload",
        "record_type", "schema_version", "source_system", "source_version",
    )
    hash_value = sha256(canonical({key: row[key] for key in content_fields}).encode("utf-8")).hexdigest()
    cursor.execute(
        f"""
        insert into {table} values (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, cast(? as timestamp(6) with time zone), ?, ?
        )
        """,
        (
            row["dataset_id"], row["entity_type"], row["entity_id"], row["schema_version"],
            row["source_version"], row["event_id"], row["record_type"], row["operation"],
            canonical(row["payload"]), hash_value, row["occurred_at"].replace("T", " ").replace("Z", " UTC"),
            row["source_position"], row.get("snapshot_sequence"),
        ),
    ).fetchall()


@pytest.fixture
def warehouse(tmp_path):
    trino = pytest.importorskip("trino")
    catalog = os.environ.get("SHOPLAKE_TEST_TRINO_CATALOG", "lakehouse")
    prefix = f"silver_{uuid4().hex[:10]}"
    bronze_schema = f'{catalog}.{prefix}_bronze'
    transform_schema = f'{catalog}.{prefix}_transform'
    cursor = trino.dbapi.connect(
        host="127.0.0.1", port=int(PORT), user="shoplake", catalog=catalog,
    ).cursor()
    profile = (ROOT / "dbt/profiles.yml.example").read_text(encoding="utf-8")
    (tmp_path / "profiles.yml").write_text(profile, encoding="utf-8")

    def run_macro(name, *, expect_error=None, **arguments):
        proc = subprocess.run(
            [
                sys.executable, "-c", "from dbt.cli.main import cli; cli()",
                "--no-use-colors", "--log-path", str(tmp_path / "logs"), "run-operation", name,
                "--profiles-dir", str(tmp_path), "--project-dir", str(ROOT / "dbt"),
                "--target-path", str(tmp_path / "target"),
                "--args", json.dumps({"schema_prefix": prefix, **arguments}),
            ],
            env={**os.environ, "DBT_TARGET": "dev", "TRINO_HOST": "127.0.0.1",
                 "TRINO_PORT": PORT, "TRINO_CATALOG": catalog},
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8",
            timeout=150, check=False,
        )
        if expect_error:
            assert proc.returncode != 0 and expect_error in proc.stdout, proc.stdout
        else:
            assert proc.returncode == 0, proc.stdout

    cursor.execute(f"create schema {bronze_schema}").fetchall()
    try:
        cursor.execute(
            f"""
            create table {bronze_schema}.events (
                dataset_id varchar, entity_type varchar, entity_id varchar, schema_version integer,
                source_version bigint, event_id varchar, record_type varchar, operation varchar,
                payload_json varchar, payload_hash varchar, occurred_at timestamp(6) with time zone,
                source_position bigint, snapshot_sequence bigint
            ) with (format_version = 2)
            """
        ).fetchall()
        yield cursor, bronze_schema, transform_schema, run_macro
    finally:
        for schema in (transform_schema, bronze_schema):
            cursor.execute(f"drop schema if exists {schema} cascade").fetchall()
        cursor.close()


def test_snapshot_late_refund_and_retries(warehouse):
    cursor, bronze, transform, run = warehouse
    expected = json.loads((FIXTURE / "expected.json").read_text(encoding="utf-8"))
    dataset = expected["dataset_id"]
    boundary = expected["snapshot_high_watermark"]
    table = f"{bronze}.events"

    def snapshot_id():
        return cursor.execute(
            f'select snapshot_id from {bronze}."events$history" order by made_current_at desc limit 1'
        ).fetchone()[0]

    def prepare(run_key, start, end, snapshot, expect_error=None):
        run(
            "prepare_silver", dataset_id=dataset, run_key=run_key,
            w_start=start, w_end=end, bronze_snapshot_id=snapshot, expect_error=expect_error,
        )

    def apply(run_key):
        for macro in ("prepare_gold", "apply_silver", "verify_silver", "apply_gold", "verify_gold"):
            run(macro, dataset_id=dataset, run_key=run_key)

    def money():
        return cursor.execute(
            f"select gross_sales_vnd, refund_amount_vnd, net_sales_vnd from {transform}.mart_daily_sales"
        ).fetchone()

    for event in read_events("S01"):
        write_bronze_event(cursor, table, event)
    seed = snapshot_id()
    prepare("bootstrap", None, boundary, seed)
    apply("bootstrap")
    assert money() == [250000, 0, 250000]

    for event in read_events("C102"):
        write_bronze_event(cursor, table, event)
    gap_pin = snapshot_id()
    prepare("gap", boundary, 102, gap_pin, expect_error="does not cover the frozen window")
    assert money() == [250000, 0, 250000]

    for event in read_events("C101"):
        write_bronze_event(cursor, table, event)
    pin = snapshot_id()
    prepare("late", boundary, 102, pin)
    apply("late")
    assert money() == [250000, 100000, 150000]

    # Reuse the identical frozen window and durable before-group state.
    prepare("late", boundary, 102, pin)
    apply("late")
    assert money() == [250000, 100000, 150000]
    prepare("late", boundary, 102, gap_pin, expect_error="different dataset or frozen window")

    previous = deepcopy(read_events("C101")[0])
    previous["source_position"] = 103
    write_bronze_event(cursor, table, previous)
    prepare("old", 102, 103, snapshot_id())
    apply("old")
    assert money() == [250000, 100000, 150000]
    assert cursor.execute(
        f"select source_version from {transform}.silver_entities where entity_type = 'return'"
    ).fetchall() == [[2]]

    conflict = deepcopy(read_events("C102")[0])
    conflict["source_position"] = 104
    conflict["payload"]["refund_amount_vnd"] = 50000
    write_bronze_event(cursor, table, conflict)
    prepare("conflict", 103, 104, snapshot_id())
    run("apply_silver", dataset_id=dataset, run_key="conflict", expect_error="conflicting current entity version")

    over_return = deepcopy(read_events("C102")[0])
    over_return["source_position"] = 105
    over_return["source_version"] = 3
    over_return["event_id"] = "return-R1-v3"
    over_return["payload"]["refund_amount_vnd"] = 125001
    write_bronze_event(cursor, table, over_return)
    prepare("over_return", 104, 105, snapshot_id())
    run("apply_silver", dataset_id=dataset, run_key="over_return", expect_error="invalid return parent, amount or quantity")
    assert money() == [250000, 100000, 150000]
