from hashlib import sha256
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def verifier():
    spec = importlib.util.spec_from_file_location("backup_lab", ROOT / "infra/scripts/backup_lab.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.verify


def test_backup_verification_rejects_corruption_and_path_escape(tmp_path):
    entries = []
    for name in ("catalog.dump", "ops.dump", "object-00000000.bin"):
        data = name.encode()
        (tmp_path / name).write_bytes(data)
        entries.append({"file": name, "bytes": len(data), "sha256": sha256(data).hexdigest()})
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"files": entries}))
    check = verifier()
    assert check(tmp_path)["files"] == 3
    (tmp_path / "catalog.dump").write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="checksum"):
        check(tmp_path)
    (tmp_path / "catalog.dump").write_bytes(b"catalog.dump")
    entries[-1]["file"] = "../outside"
    manifest.write_text(json.dumps({"files": entries}))
    with pytest.raises(ValueError, match="escapes"):
        check(tmp_path)
