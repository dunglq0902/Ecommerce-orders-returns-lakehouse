from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from hashlib import sha256

import pytest

from shoplake.contracts import validate_batch
from shoplake.generator import generate


BANGKOK = timezone(timedelta(hours=7))


def current_entities(events):
    latest = {}
    for event in events:
        key = (event.entity_type, event.entity_id)
        if key not in latest or latest[key].source_version < event.source_version:
            latest[key] = event
    return latest


def test_same_seed_byte_for_byte_and_different_seed_changes_data(tmp_path):
    first = generate(100, 30, 42, tmp_path / "a")
    second = generate(100, 30, 42, tmp_path / "b")
    assert [p.name for p in first] == [p.name for p in second]
    for a, b in zip(first, second):
        assert a.read_bytes() == b.read_bytes()
        assert a.with_suffix("").with_suffix(".jsonl").read_bytes() == b.with_suffix("").with_suffix(".jsonl").read_bytes()
    other = generate(100, 30, 43, tmp_path / "c")
    assert validate_batch(first[0]).data_bytes != validate_batch(other[0]).data_bytes
    assert generate(100, 30, 42, tmp_path / "a") == first


def test_disk_spooling_preserves_original_generator_bytes(tmp_path):
    generate(100, 30, 42, tmp_path)
    checksum = sha256()
    for path in sorted(tmp_path.iterdir(), key=lambda p: p.name.casefold()):
        checksum.update(path.name.encode())
        checksum.update(path.read_bytes())
    # Captured from generator schema v1 before introducing disk-backed sorting.
    assert checksum.hexdigest() == "3c700f9aa4e4d2a8dad5f9335d89727052948161be767f4ae0ad4734313f85a7"


def test_late_collision_leaves_earlier_missing_files_untouched(tmp_path):
    manifests = generate(100, 30, 42, tmp_path)
    manifests[0].unlink()
    manifests[-1].write_bytes(b"conflicting last manifest")
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    with pytest.raises(FileExistsError):
        generate(100, 30, 42, tmp_path)
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before


@pytest.mark.parametrize("count", [10, 100])
def test_generated_relationships_money_versions_and_delays(tmp_path, count):
    batches = [validate_batch(path) for path in generate(count, 30, 42, tmp_path)]
    events = [event for batch in batches for event in batch.events]
    latest = current_entities(events)
    assert len([key for key in latest if key[0] == "product"]) == 10
    orders = {key[1]: event.payload for key, event in latest.items() if key[0] == "order"}
    assert len(orders) == count
    assert set(payload["status"] for payload in orders.values()) == {"pending", "completed", "cancelled"}
    for order in orders.values():
        local_date = datetime.fromisoformat(order["created_at"]).astimezone(BANGKOK).date()
        assert date(2026, 9, 1) <= local_date <= date(2026, 9, 30)
    line_counts = Counter()
    lines = {}
    for (kind, key), event in latest.items():
        if kind != "order_item":
            continue
        payload = event.payload
        lines[key] = payload
        assert payload["order_id"] in orders
        assert ("product", payload["product_id"]) in latest
        assert payload["quantity"] * payload["unit_price_vnd"] == payload["line_amount_vnd"]
        assert type(payload["line_amount_vnd"]) is int
        line_counts[payload["order_id"]] += 1
    assert set(line_counts) == set(orders)
    assert all(1 <= count <= 3 for count in line_counts.values())
    refunds = Counter()
    for (kind, key), event in latest.items():
        if kind != "return":
            continue
        payload = event.payload
        line = lines[payload["order_item_id"]]
        assert line["order_id"] == payload["order_id"]
        assert orders[payload["order_id"]]["status"] == "completed"
        assert payload["refund_amount_vnd"] == payload["return_quantity"] * line["unit_price_vnd"]
        if payload["status"] == "refunded":
            refunds[payload["order_item_id"]] += payload["return_quantity"]
    assert all(quantity <= lines[key]["quantity"] for key, quantity in refunds.items())
    assert any(
        event.entity_type == "return" and event.payload["status"] == "refunded"
        and batch.manifest.received_at - event.occurred_at >= timedelta(days=7)
        for batch in batches for event in batch.events
    )
    assert current_entities(reversed(events)) == latest
    positions = {}
    old_after_new = False
    for event in events:
        key = (event.entity_type, event.entity_id)
        if positions.get(key, 0) > event.source_version:
            old_after_new = True
        positions[key] = max(positions.get(key, 0), event.source_version)
    assert old_after_new


def test_generator_supports_ten_thousand_orders(tmp_path):
    manifests = generate(10_000, 30, 42, tmp_path)
    orders = set()
    days = set()
    for path in manifests:
        for event in validate_batch(path).events:
            if event.entity_type == "order":
                orders.add(event.entity_id)
                days.add(datetime.fromisoformat(event.payload["created_at"]).astimezone(BANGKOK).date())
    assert len(orders) == 10_000
    assert len(days) == 30


@pytest.mark.parametrize("kwargs", [{"orders": 0}, {"orders": True}, {"days": 0}, {"days": 30.0}, {"seed": True}, {"start_date": "wrong"}])
def test_invalid_generator_arguments(tmp_path, kwargs):
    with pytest.raises(ValueError):
        generate(output=tmp_path, **kwargs)


def test_different_existing_source_is_not_overwritten(tmp_path):
    manifests = generate(10, 30, 42, tmp_path)
    before = manifests[0].read_bytes() + b" "
    manifests[0].write_bytes(before)
    with pytest.raises(FileExistsError):
        generate(10, 30, 42, tmp_path)
    assert manifests[0].read_bytes() == before


def test_output_directory_cannot_mix_datasets(tmp_path):
    generate(10, 30, 42, tmp_path)
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    with pytest.raises(FileExistsError, match="different dataset"):
        generate(10, 30, 43, tmp_path)
    with pytest.raises(FileExistsError, match="different dataset"):
        generate(11, 30, 42, tmp_path)
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before
