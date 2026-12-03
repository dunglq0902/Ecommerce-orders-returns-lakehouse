from collections import Counter, defaultdict
from copy import deepcopy
import json

import pytest

from shoplake.contracts import validate_batch
from shoplake.generator import generate
from tests.disk_reference import evaluate_on_disk
from tests.reference import evaluate, QualityError
from tests.scale_acceptance import prepare


def test_enterprise_reproducible_bounded_batches_and_independent_outcomes(tmp_path):
    paths = generate(2000, 30, 42, tmp_path, profile="enterprise", products=50, max_batch_rows=300)
    original = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    assert generate(2000, 30, 42, tmp_path, profile="enterprise", products=50, max_batch_rows=300) == paths
    assert original == {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    batches = [validate_batch(p) for p in paths]
    assert max(b.manifest.row_count for b in batches) <= 300
    expected = evaluate(e for b in batches for e in b.events)
    assert len(expected.silver["order"]) == 2000
    assert len(expected.silver["product"]) == 50
    assert all(r["completed_order_count"] > 0 and r["cancelled_order_count"] > 0 for r in expected.daily)
    popularity = Counter(r["product_id"] for r in expected.silver["order_item"])
    assert popularity["P01"] > popularity["P50"] * 5
    full, disk = prepare(tmp_path), prepare(tmp_path, disk=True)
    assert disk == full
    with pytest.raises(FileExistsError):
        generate(2000, 30, 42, tmp_path, profile="enterprise", products=51, max_batch_rows=300)


def test_disk_oracle_rejects_conflicts_across_days(tmp_path):
    paths = generate(20, 2, 42, tmp_path / "source")
    events = [e.model_dump(mode="json") for p in paths for e in validate_batch(p).events]
    order = next(e for e in events if e["entity_type"] == "order")
    bad = deepcopy(order)
    bad["payload"]["created_at"] = "2026-10-01T00:00:00Z"
    with pytest.raises(QualityError, match="event_content_conflict"):
        evaluate_on_disk([*events, bad], tmp_path)
