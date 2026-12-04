import json
from types import SimpleNamespace

import pytest

from shoplake.errors import LakehouseError
from shoplake.v2_runtime import _landing_groups


def landing(rows, payload_lengths=None, known=None):
    payload_lengths = payload_lengths or [1] * len(rows)
    manifests = {}
    objects = {}
    for index, (row_count, bytes_count) in enumerate(zip(rows, payload_lengths, strict=True)):
        batch = f"B{index}"
        filename = f"{batch}.jsonl"
        key = f"prefix/{batch}.manifest.json"
        manifests[key] = json.dumps({"batch_id": batch, "dataset_id": "test", "schema_version": 2,
                                     "file_name": filename, "row_count": row_count, "checksum": batch}).encode()
        objects[f"prefix/{filename}"] = b"x" * bytes_count
    objects.update(manifests)
    pages = [{"Contents": [{"Key": key} for key in manifests]}]
    client = SimpleNamespace(get_paginator=lambda _: SimpleNamespace(paginate=lambda **_: pages))
    store = SimpleNamespace(client=client, bounded_get=lambda _, key, limit: objects[key])
    database = SimpleNamespace(execute=lambda *_: known or [])
    return store, database, "test", "s3://bucket/prefix/"


def filenames(groups):
    return [[batch[0] for batch in group] for group in groups]


def test_landing_groups_use_total_rows_and_exclude_confirmed_batches():
    inputs = landing([3, 25_000, 13_000, 13_000, 1], known=[{"batch_id": "B0", "checksum": "B0"}])
    assert filenames(_landing_groups(*inputs, 4)) == [["B1.jsonl"], ["B2.jsonl"], ["B3.jsonl", "B4.jsonl"]]


def test_landing_group_limits_include_manifest_bytes(monkeypatch):
    monkeypatch.setattr("shoplake.v2_runtime.MAX_GROUP_BYTES", 280)
    inputs = landing([1, 1], [40, 40])
    assert filenames(_landing_groups(*inputs, 2)) == [["B0.jsonl"], ["B1.jsonl"]]


def test_invalid_manifest_row_count_is_rejected_before_ingest():
    with pytest.raises(LakehouseError, match="Invalid V2 row count"):
        list(_landing_groups(*landing([True]), 4))
