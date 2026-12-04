from hashlib import sha256
import importlib
from io import BytesIO
import json
from pathlib import Path
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def drill(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "infra/scripts"))
    return importlib.import_module("v2_failover_drill")


class S3Double:
    def __init__(self, *, occupied=False, corrupt_readback=False):
        self.buckets = {"existing": {}} if occupied else {}
        self.corrupt_readback = corrupt_readback

    def list_buckets(self):
        return {"Buckets": [{"Name": name} for name in self.buckets]}

    def create_bucket(self, *, Bucket):
        self.buckets[Bucket] = {}

    def put_object(self, *, Bucket, Key, Body, IfNoneMatch, ContentType, Metadata):
        assert IfNoneMatch == "*" and Key not in self.buckets[Bucket]
        self.buckets[Bucket][Key] = (Body.read(), ContentType, Metadata)

    def get_object(self, *, Bucket, Key):
        value, _, _ = self.buckets[Bucket][Key]
        return {"Body": BytesIO(b"corrupt" if self.corrupt_readback else value)}

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return SimpleNamespace(paginate=lambda Bucket: [{"Contents": [
            {"Key": key, "Size": len(value[0]), "ETag": "test"} for key, value in self.buckets[Bucket].items()
        ]}])


def write_archive(folder):
    meta = {"sha256": "fixture"}
    objects = {"catalog.dump": b"catalog", "ops.dump": b"ops", "object-00000000.bin": b"iceberg"}
    entries = []
    for name, value in objects.items():
        (folder / name).write_bytes(value)
        entry = {"file": name, "bytes": len(value), "sha256": sha256(value).hexdigest()}
        if name.endswith(".bin"):
            entry.update(bucket="lakehouse", key="warehouse/table/data.parquet",
                         content_type="application/octet-stream", metadata=meta)
        entries.append(entry)
    (folder / "manifest.json").write_text(json.dumps({"files": entries}), encoding="utf-8")
    return (b"iceberg", "application/octet-stream", meta)


def test_restore_preserves_original_object_path_and_metadata(drill, tmp_path):
    expected = write_archive(tmp_path)
    client = S3Double()
    assert drill.restore_objects(SimpleNamespace(client=client), tmp_path) == 1
    assert client.buckets["lakehouse"]["warehouse/table/data.parquet"] == expected


def test_restore_rejects_occupied_destination_before_writing(drill, tmp_path):
    write_archive(tmp_path)
    client = S3Double(occupied=True)
    with pytest.raises(ValueError, match="empty destination"):
        drill.restore_objects(SimpleNamespace(client=client), tmp_path)
    assert list(client.buckets) == ["existing"]


def test_restore_rejects_corrupt_archive_before_creating_buckets(drill, tmp_path):
    write_archive(tmp_path)
    (tmp_path / "object-00000000.bin").write_bytes(b"corrupt")
    client = S3Double()
    with pytest.raises(ValueError, match="checksum"):
        drill.restore_objects(SimpleNamespace(client=client), tmp_path)
    assert client.buckets == {}


def test_restore_rejects_corrupt_remote_readback(drill, tmp_path):
    write_archive(tmp_path)
    with pytest.raises(ValueError, match="differs from backup bytes"):
        drill.restore_objects(SimpleNamespace(client=S3Double(corrupt_readback=True)), tmp_path)
