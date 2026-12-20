"""History Jobs must preserve Java's inclusive CDC range and defaults."""
import json
import subprocess
import sys
from pathlib import Path

import pytest

RENDER = Path(__file__).resolve().parents[2] / "infra/scripts" / "render_source.py"


def history(*options):
    return subprocess.run(
        [sys.executable, str(RENDER), "history", "--name", "history", "--dataset", "tiny",
         "--high-watermark", "100", *options],
        text=True, capture_output=True,
    )


@pytest.mark.parametrize("options", [
    [],
    ["--from-position", "107"],
    ["--from-position", "107", "--events", "4"],
    ["--from-position", "100000000100", "--events", "1"],
])
def test_history_job_forwards_only_requested_range(options):
    result = history(*options)
    assert result.returncode == 0, result.stderr
    job = json.loads(result.stdout)
    assert job["kind"] == "Job"
    command = job["spec"]["template"]["spec"]["containers"][0]["args"]
    assert command[:2] == ["generate", "history"]
    assert command[command.index("--high-watermark") + 1] == "100"
    for flag in ("--from-position", "--events"):
        assert command.count(flag) == options.count(flag)
        if flag in options:
            assert command[command.index(flag) + 1] == options[options.index(flag) + 1]


@pytest.mark.parametrize("options", [
    ["--from-position", "0"],
    ["--from-position", "100"],
    ["--events", "0"],
    ["--events", "-1"],
    ["--from-position", "100000000100", "--events", "2"],
    ["--from-position", "9223372036854775808"],
])
def test_history_job_rejects_invalid_interval(options):
    result = history(*options)
    assert result.returncode == 2
    assert "History requires" in result.stderr
    assert not result.stdout
