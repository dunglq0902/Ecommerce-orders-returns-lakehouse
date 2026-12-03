import json

from shoplake.cli import main


def test_version_needs_no_configuration(capsys, monkeypatch):
    monkeypatch.delenv("WAREHOUSE_ID", raising=False)
    assert main(["version"]) == 0
    assert json.loads(capsys.readouterr().out)["version"] == "0.2.0"


def test_validate_tiny(capsys):
    assert main(["validate", "--manifest", "fixtures/tiny/B01.manifest.json"]) == 0
    assert json.loads(capsys.readouterr().out)["row_count"] == 8


def test_invalid_file_fails_cleanly(capsys):
    assert main(["validate", "--manifest", "fixtures/tiny/NOT_FOUND.json"]) == 1
    assert "error" in json.loads(capsys.readouterr().err)


def test_service_command_missing_settings_exits_nonzero(capsys, monkeypatch):
    monkeypatch.delenv("WAREHOUSE_ID", raising=False)
    assert main(["report"]) == 1
    assert "WAREHOUSE_ID" in capsys.readouterr().err
