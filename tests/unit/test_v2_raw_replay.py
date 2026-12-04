from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from shoplake.errors import LakehouseError
from shoplake.v2_runtime import restore_landing


@pytest.mark.parametrize("corrupt", [False, True])
def test_restore_landing_recreates_manifest_data_pair(corrupt):
    raw_root = "v2/dataset_id=tiny/cdc/batch_id=C01/"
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
