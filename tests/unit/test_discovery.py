"""Exercise replay selection against real contracts and an in-memory object store."""

from datetime import date
import json
from pathlib import Path

import pytest

from shoplake.errors import LakehouseError
from shoplake.object_store import ObjectStore
from shoplake.pipeline import Pipeline

ROOT = Path(__file__).resolve().parents[2]


class SourceStore:
    require = ObjectStore.require

    def __init__(self):
        self.objects = {}

    def get(self, bucket, key):
        return self.objects.get((bucket, key))

    def bounded_get(self, bucket, key, limit):
        data = self.require(bucket, key)
        if len(data) > limit:
            raise LakehouseError("Source object exceeds batch size limit")
        return data

    def list(self, bucket, prefix):
        return sorted(key for b, key in self.objects if b == bucket and key.startswith(prefix))

    def add(self, prefix="incoming", received_at=None):
        manifest = json.loads((ROOT / "fixtures/tiny/B01.manifest.json").read_bytes())
        if received_at:
            manifest["received_at"] = received_at
        self.objects["raw", f"{prefix}/B01/manifest.json"] = json.dumps(manifest).encode()
        self.objects["raw", f"{prefix}/B01/B01.jsonl"] = (ROOT / "fixtures/tiny/B01.jsonl").read_bytes()


@pytest.fixture
def pipeline():
    result = object.__new__(Pipeline)
    result.store = SourceStore()
    return result


def test_prefix_does_not_select_neighbor_dataset(pipeline):
    pipeline.store.add()
    pipeline.store.add("incoming_backup")
    assert pipeline.discover("s3://raw/incoming") == ["s3://raw/incoming/B01/manifest.json"]
    assert pipeline.discover("s3://raw/incoming/") == ["s3://raw/incoming/B01/manifest.json"]


def test_delivery_date_uses_utc_not_local_calendar(pipeline):
    pipeline.store.add(received_at="2026-09-02T00:30:00+07:00")
    assert len(pipeline.discover("s3://raw/incoming", date(2026, 9, 1), date(2026, 9, 1))) == 1
    assert pipeline.discover("s3://raw/incoming", date(2026, 9, 2), date(2026, 9, 2)) == []


def test_malformed_manifest_is_not_silently_ignored(pipeline):
    pipeline.store.add()
    pipeline.store.objects["raw", "incoming/broken/manifest.json"] = b'{}'
    with pytest.raises(ValueError):
        pipeline.discover("s3://raw/incoming")


def test_reversed_range_is_rejected(pipeline):
    with pytest.raises(LakehouseError, match="start-date"):
        pipeline.discover("s3://raw/incoming", date(2026, 9, 2), date(2026, 9, 1))
