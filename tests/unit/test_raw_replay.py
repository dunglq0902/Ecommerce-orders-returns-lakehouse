import json
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

from shoplake.errors import LakehouseError
from shoplake.runtime import _landing_groups, restore_landing


@pytest.mark.parametrize("layout", ["", "v2/"])
@pytest.mark.parametrize("corrupt", [False, True])
def test_restore_landing_recreates_manifest_data_pair(corrupt, layout):
    raw_root = f"{layout}dataset_id=tiny/cdc/batch_id=C01/"
    data = b'{"event_id":"e1"}\n'
    manifest = {"dataset_id": "tiny", "batch_id": "C01", "file_name": "source.jsonl", "checksum": sha256(data).hexdigest()}
    encoded = json.dumps(manifest).encode()
    database = SimpleNamespace(execute=lambda *_: [{**manifest, "raw_manifest_uri": f"s3://raw/{raw_root}manifest.json"}])
    raw = {raw_root + "manifest.json": encoded, raw_root + "events.jsonl": b"tampered" if corrupt else data}
    writes = []
    store = SimpleNamespace(bounded_get=lambda _, key, limit: raw[key], immutable_put=lambda *args: writes.append(args))

    if corrupt:
        with pytest.raises(LakehouseError, match="Raw data checksum"):
            restore_landing(database, store, "tiny", "s3://other/tiny-replay/")
        assert writes == []
    else:
        assert restore_landing(database, store, "tiny", "s3://other/tiny-replay/") == 1
        assert writes == [
            ("other", "tiny-replay/source.jsonl", data, "application/x-ndjson"),
            ("other", "tiny-replay/C01.manifest.json", encoded, "application/json"),
        ]


def test_mixed_restore_reads_only_registered_pairs_and_replays_once():
    fixtures = Path(__file__).resolve().parents[2] / "fixtures"
    rows, raw, landing = [], {}, {}
    for batch, folder in [
        ("S01", "v2/dataset_id=shoplake-tiny/snapshot/snapshot_id=H100"),
        ("C101", "dataset_id=shoplake-tiny/cdc"),
        ("C102", "v2/dataset_id=shoplake-tiny/cdc"),
    ]:
        root = f"{folder}/batch_id={batch}/"
        encoded = (fixtures / f"{batch}.manifest.json").read_bytes()
        manifest = json.loads(encoded)
        rows.append({**manifest, "raw_manifest_uri": f"s3://raw/{root}manifest.json"})
        raw[root + "manifest.json"] = encoded
        raw[root + "events.jsonl"] = (fixtures / manifest["file_name"]).read_bytes()
    # Another copy of the same batch under the other layout must never win.
    raw["dataset_id=shoplake-tiny/cdc/batch_id=C102/manifest.json"] = b"unregistered"

    def put(bucket, key, content, _content_type):
        assert bucket == "landing"
        assert landing.setdefault(key, content) == content

    source = SimpleNamespace(execute=lambda *_: rows)
    dest = "s3://landing/replay/"
    store = SimpleNamespace(bounded_get=lambda bucket, key, _: (raw if bucket == "raw" else landing)[key],
                            immutable_put=put)
    for _ in range(2):
        assert restore_landing(source, store, "shoplake-tiny", dest) == 3
    assert len(landing) == 6
    pages = [{"Contents": [{"Key": key} for key in landing]}]
    store.client = SimpleNamespace(get_paginator=lambda _: SimpleNamespace(paginate=lambda **_: pages))
    empty = SimpleNamespace(execute=lambda *_: [])
    batches = [batch for group in _landing_groups(store, empty, "shoplake-tiny", dest, 2) for batch in group]
    assert sorted(batch[0] for batch in batches) == ["C101.jsonl", "C102.jsonl", "S01.jsonl"]
    assert sum(len(batch[1].splitlines()) for batch in batches) == 6
    assert list(_landing_groups(store, source, "shoplake-tiny", dest, 2)) == []


@pytest.mark.parametrize("key", [
    "v2/dataset_id=other/cdc/batch_id=C01/manifest.json",
    "dataset_id=tiny/cdc/batch_id=C02/manifest.json",
    "dataset_id=tiny/cdc/../cdc/batch_id=C01/manifest.json",
    "dataset_id=tiny/cdc/batch_id=C01/extra/manifest.json",
])
def test_misplaced_registered_key_is_rejected_before_reads(key):
    row = {"batch_id": "C01", "raw_manifest_uri": f"s3://raw/{key}"}
    with pytest.raises(LakehouseError, match="Raw manifest"):
        restore_landing(SimpleNamespace(execute=lambda *_: [row]), object(), "tiny", "s3://other/replay/")
