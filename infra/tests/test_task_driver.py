"""KPO source validation must finish before opening a warehouse owner."""

import importlib.util
from pathlib import Path
from unittest.mock import ANY, Mock

import pytest

from shoplake.errors import LakehouseError

PATH = Path(__file__).resolve().parents[1] / "scripts/task_driver.py"
ARGS = ["--input", "s3://raw/incoming", "--start-date", "2026-09-01",
        "--end-date", "2026-09-10", "--run-id", "test-kpo"]


@pytest.fixture
def driver(monkeypatch):
    spec = importlib.util.spec_from_file_location("task_driver", PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    pipeline = Mock()
    monkeypatch.setattr(module, "load_config", lambda: object())
    monkeypatch.setattr(module, "Pipeline", lambda config: pipeline)
    return module, pipeline


def test_no_source_date_skips_without_creating_owner(driver):
    module, pipeline = driver
    pipeline.discover.return_value = []
    assert module.main(ARGS) == 99
    pipeline.ops.init.assert_not_called()
    pipeline.ops.begin.assert_not_called()
    pipeline.ingest.assert_not_called()


def test_invalid_manifest_stops_before_any_write(driver):
    module, pipeline = driver
    pipeline.discover.side_effect = LakehouseError("Manifest is invalid")
    assert module.main(ARGS) == 1
    pipeline.ops.begin.assert_not_called()
    pipeline.ingest.assert_not_called()


def test_valid_delivery_initializes_ops_and_ingests_selected_batches(driver):
    module, pipeline = driver
    locations = ["s3://raw/incoming/B01/manifest.json", "s3://raw/incoming/B02/manifest.json"]
    pipeline.discover.return_value = locations
    pipeline.ingest.return_value = [{"batch_id": "B01", "rows": 8, "snapshot_id": 1}]
    assert module.main(ARGS) == 0
    pipeline.ops.init.assert_called_once()
    pipeline.ops.begin.assert_called_once_with("test-kpo")
    pipeline.ingest.assert_called_once_with(locations, "test-kpo", None, on_batch=ANY)


def test_recovery_hook_is_forwarded_only_when_requested(driver):
    module, pipeline = driver
    locations = ["s3://raw/incoming/B01/manifest.json"]
    pipeline.discover.return_value = locations
    pipeline.ingest.return_value = []
    assert module.main(ARGS + ["--fail-at", "after_commit"]) == 0
    pipeline.ingest.assert_called_once_with(locations, "test-kpo", "after_commit", on_batch=ANY)


def test_each_commit_is_logged_during_ingestion(driver, capsys):
    module, pipeline = driver
    pipeline.discover.return_value = ["s3://raw/incoming/B01/manifest.json"]

    def ingest(*args, on_batch):
        on_batch({"batch_id": "B01", "rows": 8, "snapshot_id": 123})
        assert '"event": "batch_committed"' in capsys.readouterr().out
        raise LakehouseError("later batch failed")

    pipeline.ingest.side_effect = ingest
    assert module.main(ARGS) == 1


def test_connection_error_does_not_print_credentials(driver, capsys):
    module, pipeline = driver
    pipeline.discover.side_effect = RuntimeError("postgres://user:secret-password@host")
    assert module.main(ARGS) == 1
    assert "secret-password" not in capsys.readouterr().err
