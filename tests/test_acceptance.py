"""Offline acceptance: independent reference rules, not a data-platform smoke."""

from copy import deepcopy
from fractions import Fraction
import json
from pathlib import Path

import pytest

from shoplake.contracts import validate_batch
from shoplake.generator import generate
from tests.reference import QualityError, evaluate


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def read(path: str):
    return validate_batch(FIXTURES / f"{path}.manifest.json").events


def tiny():
    return read("tiny/B01") + read("tiny/B02") + read("tiny/B03")


def test_tiny_all_handwritten_counts_money_and_product_grains():
    expected = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))
    events = []
    for batch_id in ["B01", "B02", "B03"]:
        events.extend(read(f"tiny/{batch_id}"))
        result = evaluate(events)
        assert len(result.daily) == 1
        assert result.daily[0]["order_created_date"] == "2026-09-01"
        for field, value in expected["tiny"][batch_id].items():
            if field == "bronze_rows":
                assert result.occurrence_count == value
            elif field.endswith("_rate"):
                assert result.daily[0][field] == pytest.approx(float(Fraction(value)), abs=1e-9)
            else:
                assert result.daily[0][field] == value
    for row in result.product:
        for field, value in expected["product_final"][row["product_id"]].items():
            assert row[field] == value


@pytest.mark.parametrize("edge", [
    "duplicate_event/B04", "old_version/B05", "same_version_same_content/SAME",
])
def test_replay_old_version_and_alias_keep_business_state(edge):
    baseline = evaluate(tiny())
    result = evaluate(tiny() + read(f"edge_cases/{edge}"))
    assert result.daily == baseline.daily
    assert result.product == baseline.product
    # A new alias can change deterministic event lineage, never business state.
    business = lambda silver: {
        kind: [{key: value for key, value in row.items() if key != "source_event_id"} for row in rows]
        for kind, rows in silver.items()
    }
    assert business(result.silver) == business(baseline.silver)


@pytest.mark.parametrize("edge,stage,rule", [
    ("event_conflict/EC", "premerge", "event_content_conflict"),
    ("version_conflict/VC", "premerge", "entity_version_conflict"),
    ("changed_order_created/CREATED", "premerge", "immutable_fields"),
    ("changed_sale_price/PRICE", "premerge", "immutable_fields"),
    ("invalid_transition/TRANSITION", "premerge", "invalid_status_transition"),
    ("orphan/ORPHAN", "quality", "item_order_fk"),
    ("refund_cancelled/CANCELLED", "quality", "refund_non_completed_order"),
    ("deleted_parent/PARENT", "quality", "item_order_fk"),
])
def test_invalid_history_or_quality_is_rejected(edge, stage, rule):
    with pytest.raises(QualityError) as caught:
        evaluate(tiny() + read(f"edge_cases/{edge}"))
    assert (caught.value.stage, caught.value.rule) == (stage, rule)


def test_higher_version_does_not_hide_historical_conflict():
    conflict = read("edge_cases/version_conflict/VC")
    correction = conflict[0].model_dump(mode="json")
    correction["event_id"] = "R1-v3"
    correction["source_version"] = 3
    correction["payload"]["refund_amount_vnd"] = 100000
    with pytest.raises(QualityError, match="entity_version_conflict"):
        evaluate(tiny() + conflict + [correction])


def test_soft_deleted_return_preserves_tombstone_and_restores_net():
    result = evaluate(tiny() + read("edge_cases/soft_delete_return/B06"))
    assert result.daily[0]["net_sales_vnd"] == 250000
    assert result.daily[0]["returned_order_count"] == 0
    assert len(result.silver["return"]) == 1
    assert result.silver["return"][0]["deleted_at"] is not None


def test_requested_then_refunded_and_rejected_transition():
    base = read("tiny/B01") + read("tiny/B02")
    requested = read("snapshot_return/S01")
    refunded = read("snapshot_return/S02")
    assert evaluate(base + requested).daily[0]["net_sales_vnd"] == 250000
    assert evaluate(base + requested + refunded).daily[0]["net_sales_vnd"] == 150000
    rejected = refunded[0].model_dump(mode="json")
    rejected["payload"]["status"] = "rejected"
    assert evaluate(base + requested + [rejected]).daily[0]["net_sales_vnd"] == 250000
    invalid = deepcopy(rejected)
    invalid["event_id"], invalid["source_version"] = "R1-rejected-v3", 3
    with pytest.raises(QualityError, match="invalid_status_transition"):
        evaluate(base + requested + refunded + [invalid])


def test_multiple_lines_returns_and_over_return():
    source = read("edge_cases/multiple_returns/MULTI")
    result = evaluate(source)
    row = result.daily[0]
    assert (row["gross_sales_vnd"], row["refund_amount_vnd"], row["net_sales_vnd"]) == (250000, 200000, 50000)
    assert row["completed_order_count"] == row["returned_order_count"] == 1
    assert row["returned_order_rate"] == 1
    assert sum(item["gross_sales_vnd"] for item in result.product) == 250000
    with pytest.raises(QualityError, match="over_return"):
        evaluate(source + read("edge_cases/over_return/OVER"))


def test_pending_cohort_and_bangkok_boundary():
    pending = evaluate(read("edge_cases/pending_only/PENDING"))
    assert pending.daily[0]["returned_order_rate"] is None
    assert pending.daily[0]["net_sales_vnd"] == 0
    assert pending.product == []
    boundary = evaluate(read("edge_cases/timezone_boundary/TZ"))
    assert [row["order_created_date"] for row in boundary.daily] == ["2026-09-01", "2026-09-02"]


def test_refund_order_must_own_line():
    wrong = read("tiny/B03")[0].model_dump(mode="json")
    wrong["payload"]["order_id"] = "O2"
    with pytest.raises(QualityError, match="return_fk"):
        evaluate(read("tiny/B01") + read("tiny/B02") + [wrong])


def test_ten_thousand_orders_reconcile_per_day_replay_and_rebuild(tmp_path):
    manifests = generate(10_000, 30, 42, tmp_path)
    batches = [validate_batch(path) for path in manifests]
    events = [event for batch in batches for event in batch.events]
    result = evaluate(events)
    assert len(result.silver["order"]) == 10_000
    assert len(result.silver["product"]) == 10
    assert len(result.daily) == 30
    assert sum(row["created_order_count"] for row in result.daily) == 10_000
    assert sum(row["completed_order_count"] for row in result.daily) == 7000
    assert sum(row["cancelled_order_count"] for row in result.daily) == 2000
    for day in result.daily:
        product = [row for row in result.product if row["order_created_date"] == day["order_created_date"]]
        for field in ["gross_sales_vnd", "refund_amount_vnd", "net_sales_vnd"]:
            assert sum(row[field] for row in product) == day[field]
        assert day["net_sales_vnd"] == day["gross_sales_vnd"] - day["refund_amount_vnd"]
        assert 0 <= day["cancelled_order_rate"] <= 1
        assert day["returned_order_rate"] is None or 0 <= day["returned_order_rate"] <= 1
    replay = evaluate(events + batches[0].events)
    reverse = evaluate(reversed(events))
    assert result.silver == replay.silver == reverse.silver
    assert result.daily == replay.daily == reverse.daily
    assert result.product == replay.product == reverse.product
    assert result.event_count == replay.event_count
