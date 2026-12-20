"""Run inside the demo dashboard pod with the independent oracle on stdin."""
import sqlite3
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from streamlit.testing.v1 import AppTest

from shoplake.config import load_config
from shoplake.object_store import ObjectStore
from shoplake.publication import read_report


def check(oracle):
    config = load_config()
    store = ObjectStore(config)
    assert config.shoplake_dataset_id == "demo-tiny"
    report = read_report(config, store, "demo-tiny", config.shoplake_read_dsn.get_secret_value())
    checkpoint = report["publication"]["source_checkpoint"]
    prefix = "landing/demo-tiny/"
    with TemporaryDirectory() as folder:
        root = Path(folder)
        for item in store.client.list_objects_v2(Bucket="raw", Prefix=prefix)["Contents"]:
            key = item["Key"]
            if key.endswith((".manifest.json", ".jsonl")) and key == prefix + Path(key).name:
                (root / Path(key).name).write_bytes(store.require("raw", key))
        db = sqlite3.connect(":memory:")
        try:
            result = oracle.evaluate(db, root, checkpoint)
            for name, rows in (("daily", result["daily"]), ("product", oracle.product_rows(db))):
                path = root / f"{name}.csv"
                key = report["manifest"]["files"][name]["key"]
                path.write_bytes(store.require(config.s3_reports_bucket, key))
                oracle.compare_csv(path, rows)
            print("Oracle matched both CSVs", checkpoint, result["totals"])
        finally:
            db.close()
    app = AppTest.from_file("dashboard/app.py").run(timeout=60)
    assert not app.exception and not app.error and len(app.dataframe) == 2
    print("Dashboard rows", [len(table.value) for table in app.dataframe])


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        Path(directory, "demo_oracle.py").write_bytes(sys.stdin.buffer.read())
        sys.path.insert(0, directory)
        import demo_oracle

        check(demo_oracle)
