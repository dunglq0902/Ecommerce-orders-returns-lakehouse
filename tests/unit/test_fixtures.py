from datetime import datetime, timedelta, timezone
from fractions import Fraction
import json
from pathlib import Path

import pytest

from shoplake.contracts import BatchValidationError, validate_batch


FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"
BANGKOK = timezone(timedelta(hours=7))


def independent_totals(events):
    current = {}
    for event in events:
        key = (event.entity_type, event.entity_id)
        if key not in current or current[key].source_version < event.source_version:
            current[key] = event
    active = {
        key: event.payload for key, event in current.items()
        if event.payload["deleted_at"] is None
    }
    orders = {key[1]: payload for key, payload in active.items() if key[0] == "order"}
    completed = {key for key, payload in orders.items() if payload["status"] == "completed"}
    cancelled = sum(payload["status"] == "cancelled" for payload in orders.values())
    gross = sum(payload["line_amount_vnd"] for key, payload in active.items() if key[0] == "order_item" and payload["order_id"] in completed)
    refunds = [payload for key, payload in active.items() if key[0] == "return" and payload["status"] == "refunded"]
    refund_amount = sum(payload["refund_amount_vnd"] for payload in refunds)
    return_count = len({payload["order_id"] for payload in refunds})
    return {
        "created_order_count": len(orders), "completed_order_count": len(completed),
        "cancelled_order_count": cancelled, "returned_order_count": return_count,
        "gross_sales_vnd": gross, "refund_amount_vnd": refund_amount,
        "net_sales_vnd": gross - refund_amount,
        "cancelled_order_rate": Fraction(cancelled, len(orders)) if orders else None,
        "returned_order_rate": Fraction(return_count, len(completed)) if completed else None,
    }


def test_tiny_matches_hand_calculated_acceptance():
    expected = json.loads((FIXTURES / "expected.json").read_text())["tiny"]
    events = []
    for batch_id in ["B01", "B02", "B03"]:
        batch = validate_batch(FIXTURES / "tiny" / f"{batch_id}.manifest.json")
        events.extend(batch.events)
        totals = independent_totals(events)
        for field, value in expected[batch_id].items():
            if field == "bronze_rows":
                assert len(events) == value
            elif field.endswith("_rate"):
                assert totals[field] == Fraction(value)
            else:
                assert totals[field] == value
        for event in events:
            if event.entity_type == "order":
                assert datetime.fromisoformat(event.payload["created_at"]).astimezone(BANGKOK).date().isoformat() == "2026-09-01"


def test_received_days_and_late_refund():
    for batch_id, date in [("B01", "2026-09-01"), ("B02", "2026-09-02"), ("B03", "2026-09-10")]:
        batch = validate_batch(FIXTURES / "tiny" / f"{batch_id}.manifest.json")
        assert batch.manifest.received_at.astimezone(BANGKOK).date().isoformat() == date
    assert batch.manifest.received_at - batch.events[0].occurred_at >= timedelta(days=7)


def test_all_contract_valid_edge_fixtures():
    for manifest in FIXTURES.rglob("*.manifest.json"):
        if manifest.is_relative_to(FIXTURES / "v2"):
            continue  # The V2 contracts have their own fixture suite.
        if manifest.parent.name == "invalid_status":
            with pytest.raises(BatchValidationError, match="status"):
                validate_batch(manifest)
        else:
            validate_batch(manifest)


def test_multiple_returns_do_not_multiply_gross():
    batch = validate_batch(FIXTURES / "edge_cases" / "multiple_returns" / "MULTI.manifest.json")
    totals = independent_totals(batch.events)
    assert totals["gross_sales_vnd"] == 250000
    assert totals["refund_amount_vnd"] == 200000
    assert totals["net_sales_vnd"] == 50000
    assert totals["returned_order_rate"] == 1


def test_tombstone_and_requested_return_are_not_refunds():
    baseline = [
        event for batch_id in ["B01", "B02"]
        for event in validate_batch(FIXTURES / "tiny" / f"{batch_id}.manifest.json").events
    ]
    requested = validate_batch(FIXTURES / "snapshot_return" / "S01.manifest.json")
    refunded = validate_batch(FIXTURES / "snapshot_return" / "S02.manifest.json")
    assert independent_totals(baseline + requested.events)["net_sales_vnd"] == 250000
    assert independent_totals(baseline + requested.events + refunded.events)["net_sales_vnd"] == 150000
    normal_refund = validate_batch(FIXTURES / "tiny" / "B03.manifest.json")
    tombstone = validate_batch(FIXTURES / "edge_cases" / "soft_delete_return" / "B06.manifest.json")
    assert independent_totals(baseline + normal_refund.events + tombstone.events)["net_sales_vnd"] == 250000


def test_pending_only_has_null_return_rate():
    batch = validate_batch(FIXTURES / "edge_cases" / "pending_only" / "PENDING.manifest.json")
    assert independent_totals(batch.events)["returned_order_rate"] is None


def test_timezone_fixture_crosses_local_midnight():
    batch = validate_batch(FIXTURES / "edge_cases" / "timezone_boundary" / "TZ.manifest.json")
    local_days = [datetime.fromisoformat(event.payload["created_at"]).astimezone(BANGKOK).date().isoformat() for event in batch.events]
    assert local_days == ["2026-09-01", "2026-09-02"]
