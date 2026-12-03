"""Opt-in tests of the actual configured stack; use isolated namespaces.

SHOPLAKE_INTEGRATION=1 SHOPLAKE_ENV_FILE=.env python -m pytest tests/integration -v
These tests retain data for inspection and never reset an existing namespace.
"""

import os
from pathlib import Path
from uuid import uuid4

import pytest

from shoplake.config import load_config
from shoplake.errors import InjectedFailure
from shoplake.pipeline import Pipeline, trino_query
from shoplake.reports import summarize

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("SHOPLAKE_INTEGRATION") != "1",
                       reason="Set SHOPLAKE_INTEGRATION=1 after starting the actual services"),
]
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def live():
    config = load_config(env_file=os.environ.get("SHOPLAKE_ENV_FILE", ".env"))
    prefix = "test_live_" + uuid4().hex[:8]
    config = config.model_copy(update={"schema_prefix": prefix, "trino_schema": f"{prefix}_bronze"})
    pipeline = Pipeline(config)
    pipeline.ops.init()
    yield pipeline
    # No automatic unlocking: a failed run is evidence requiring reconciliation.
    # Tests print IDs before operations so an operator can inspect them.


def new_run():
    run_id = "integration-" + uuid4().hex
    print(f"run_id={run_id}", flush=True)
    return run_id


def tiny(number):
    return str(ROOT / f"fixtures/tiny/B0{number}.manifest.json")


def test_fixture_recovery_replay_and_independent_rebuild(live):
    from shoplake.audit import compare
    run_id = new_run()
    live.ops.begin(run_id)
    with pytest.raises(InjectedFailure):
        live.ingest([tiny(1)], run_id, "after_commit")
    live.run([tiny(1)], run_id)
    assert summarize(live.reports.latest())["net_sales_vnd"] == 200000
    live.run([tiny(2)], new_run())
    assert summarize(live.reports.latest())["net_sales_vnd"] == 250000
    run_id = new_run()
    with pytest.raises(InjectedFailure):
        live.run([tiny(3)], run_id, "after_promote")
    assert summarize(live.reports.latest())["net_sales_vnd"] == 150000
    before = live.store.require(live.config.s3_reports_bucket, live.reports.manifest_key(run_id))
    live.run([tiny(3)], run_id)
    assert live.ops.get(run_id)["status"] == "SUCCEEDED"
    assert live.store.require(live.config.s3_reports_bucket, live.reports.manifest_key(run_id)) == before
    live.run([tiny(1), tiny(2), tiny(3)], new_run())
    count = trino_query(live.config, f'SELECT count(*) AS n FROM "{live.config.schema_prefix}_bronze".events')[0]["n"]
    assert count == 10
    audit_prefix = "audit_live_" + uuid4().hex[:8]
    audit_config = live.config.model_copy(update={"schema_prefix": audit_prefix, "trino_schema": f"{audit_prefix}_bronze"})
    Pipeline(audit_config).rebuild(live.config.schema_prefix, new_run())
    assert compare(live.config, audit_prefix)["match"]


def test_persistent_silver_time_travel(live):
    from shoplake.audit import snapshots, time_travel_returns
    live.run([tiny(1), tiny(2), str(ROOT / "fixtures/snapshot_return/S01.manifest.json")], new_run())
    first = snapshots(live.config, "silver_returns")[-1]["snapshot_id"]
    live.run([str(ROOT / "fixtures/snapshot_return/S02.manifest.json")], new_run())
    second = snapshots(live.config, "silver_returns")[-1]["snapshot_id"]
    assert first != second
    assert time_travel_returns(live.config, first)["net_sales_vnd"] == 250000
    assert time_travel_returns(live.config, second)["net_sales_vnd"] == 150000


@pytest.mark.scale
@pytest.mark.skipif(os.environ.get("SHOPLAKE_SCALE_INTEGRATION") != "1",
                    reason="Set SHOPLAKE_SCALE_INTEGRATION=1 for the real 10,000-order stack run")
def test_generated_scale_against_independent_oracle(live, tmp_path):
    import json
    from time import perf_counter
    from shoplake.audit import compare
    from shoplake.contracts import validate_batch
    from shoplake.generator import generate
    from tests.reference import evaluate
    started = perf_counter()
    paths = generate(output=tmp_path / "scale")
    events = [event.model_dump(mode="json") for path in paths for event in validate_batch(path).events]
    expected = evaluate(events)
    live.run([str(path) for path in paths], new_run())
    report = live.reports.latest()
    assert summarize(report)["created_order_count"] == 10000
    for name in ("daily", "product"):
        wanted = getattr(expected, name)
        actual = report[name]
        assert len(actual) == len(wanted)
        grain = lambda row: (str(row["order_created_date"]), str(row.get("product_id", "")))
        for a, b in zip(sorted(actual, key=grain), sorted(wanted, key=grain), strict=True):
            assert grain(a) == grain(b)
            for field in b:
                if field.endswith(("_vnd", "_count", "_quantity")):
                    assert int(a[field]) == b[field]
    table = f'"{live.config.schema_prefix}_bronze".events'
    before = trino_query(live.config, f"SELECT count(*) AS n FROM {table}")[0]["n"]
    replay_id = new_run()
    live.ops.begin(replay_id)
    live.ingest([str(paths[0])], replay_id)
    assert trino_query(live.config, f"SELECT count(*) AS n FROM {table}")[0]["n"] == before
    live.transform(replay_id)
    live.publish(replay_id)
    audit_prefix = "audit_scale_" + uuid4().hex[:8]
    config = live.config.model_copy(update={"schema_prefix": audit_prefix, "trino_schema": f"{audit_prefix}_bronze"})
    Pipeline(config).rebuild(live.config.schema_prefix, new_run())
    assert compare(live.config, audit_prefix)["match"]
    print(json.dumps({"scale": "passed", "orders": 10000, "batches": len(paths),
                      "bronze_rows": before, "elapsed_seconds": round(perf_counter() - started, 3),
                      "schema_prefix": live.config.schema_prefix, "audit_prefix": audit_prefix}), flush=True)
