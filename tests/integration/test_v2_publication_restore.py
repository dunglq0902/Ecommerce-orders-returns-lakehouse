"""Read a selected V2 publication from a restored PostgreSQL DB and a local object backup."""

from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace

from psycopg.conninfo import conninfo_to_dict, make_conninfo
import pytest

from oracle.v2 import compare_csv, evaluate, product_rows
from shoplake.errors import LakehouseError
from shoplake.object_store import digest
from shoplake.v2_reports import read_v2_report


class RestoredReportObjects:
    def __init__(self, folder, manifest):
        self.folder = folder.resolve()
        entries = [entry for entry in manifest["files"] if "bucket" in entry]
        self.objects = {(entry["bucket"], entry["key"]): entry for entry in entries}
        if len(entries) != len(self.objects):
            raise ValueError("Backup index contains a duplicate object")

    def path(self, bucket, key):
        path = (self.folder / self.objects[bucket, key]["file"]).resolve()
        if not path.is_relative_to(self.folder):
            raise ValueError("Backup index points outside the restore folder")
        return path

    def require(self, bucket, key):
        entry = self.objects.get((bucket, key))
        if entry is None:
            raise LakehouseError("Published object is missing from the restore folder")
        data = self.path(bucket, key).read_bytes()
        if len(data) != entry["bytes"] or digest(data) != entry["sha256"]:
            raise LakehouseError("Restored object hash or size differs from the backup index")
        return data


@pytest.mark.integration
def test_restored_publication_matches_backup_and_oracle(tmp_path):
    if not os.environ.get("SHOPLAKE_TEST_RESTORE_BACKUP"):
        pytest.skip("Set SHOPLAKE_TEST_RESTORE_BACKUP to opt into the read-only restore drill")
    folder = Path(os.environ["SHOPLAKE_TEST_RESTORE_BACKUP"])
    dataset = os.environ["SHOPLAKE_TEST_RESTORE_DATASET"]
    reports_bucket = os.environ["SHOPLAKE_TEST_RESTORE_REPORTS_BUCKET"]
    dsn = os.environ["SHOPLAKE_TEST_RESTORE_DSN"]
    source = Path(os.environ["SHOPLAKE_TEST_RESTORE_SOURCE"])
    if not re.fullmatch(r"restore_[a-z0-9_]{1,56}", conninfo_to_dict(dsn).get("dbname", "")):
        pytest.fail("Restore drill requires a disposable restore_ database")
    read_dsn = make_conninfo(dsn, options="-c default_transaction_read_only=on")

    archive = json.loads((folder / "manifest.json").read_bytes())
    expected = [[checkpoint, manifest_hash] for name, checkpoint, manifest_hash in archive["v2_publications"]
                if name == dataset]
    assert len(expected) == 1
    scope = SimpleNamespace(s3_reports_bucket=reports_bucket, warehouse_id=archive["warehouse_id"],
                            schema_prefix=os.environ["SHOPLAKE_TEST_RESTORE_SCHEMA"])
    store = RestoredReportObjects(folder, archive)
    report = read_v2_report(scope, store, dataset, read_dsn)
    published = report["publication"]
    assert [published["source_checkpoint"], published["manifest_hash"]] == expected[0]

    with closing(sqlite3.connect(tmp_path / "oracle.sqlite")) as oracle:
        result = evaluate(oracle, source, published["source_checkpoint"])
        assert result["dataset_id"] == dataset
        for name, rows in (("daily", result["daily"]), ("product", product_rows(oracle))):
            path = store.path(reports_bucket, report["manifest"]["files"][name]["key"])
            compare_csv(path, rows)
