from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock

from shoplake.cli import main
from shoplake.errors import ConflictError


def test_scheduled_retry_uses_original_utc_window(monkeypatch, capsys):
    pipeline = Mock()
    # Database sessions can return timestamptz in a non-UTC timezone. This is
    # still October 22 UTC, even if the retry is made on a much later day.
    pipeline.ops.get.return_value = {"started_at": datetime(2026, 10, 23, 1, tzinfo=timezone(timedelta(hours=7)))}
    pipeline.discover.return_value = ["s3://raw/incoming/batch/manifest.json"]
    pipeline.run.return_value = {"status": "SUCCEEDED"}
    monkeypatch.setattr("shoplake.cli.load_config", lambda **_: object())
    monkeypatch.setattr("shoplake.pipeline.Pipeline", lambda _: pipeline)
    assert main(["scheduled", "--input", "s3://raw/incoming", "--run-id", "original-job"]) == 0
    pipeline.discover.assert_called_once_with("s3://raw/incoming", date(2026, 10, 19), date(2026, 10, 21))
    pipeline.run.assert_called_once_with(pipeline.discover.return_value, "original-job")


def test_scheduled_does_not_swallow_owner_conflicts(monkeypatch, capsys):
    pipeline = Mock()
    pipeline.ops.get.side_effect = ConflictError("Run belongs to another warehouse or namespace")
    monkeypatch.setattr("shoplake.cli.load_config", lambda **_: object())
    monkeypatch.setattr("shoplake.pipeline.Pipeline", lambda _: pipeline)
    assert main(["scheduled", "--input", "s3://raw/incoming", "--run-id", "wrong-owner"]) == 1
    pipeline.discover.assert_not_called()
    pipeline.run.assert_not_called()
