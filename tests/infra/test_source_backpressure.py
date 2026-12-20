"""Check the source pod and ingestion job share an acknowledgement directory."""
import json
import subprocess
import sys
from pathlib import Path

import pytest

RENDER = Path(__file__).resolve().parents[2] / "infra/scripts" / "render_source.py"


@pytest.mark.parametrize("mode", ["producer", "continuous"])
def test_source_backpressure_arguments(mode):
    args = [sys.executable, str(RENDER), mode, "--name", "feed", "--dataset", "tiny",
            "--landing-prefix", "s3://raw/landing/tiny/", "--max-unacked-batches", "2"]
    if mode == "continuous":
        args.extend(("--from-position", "11", "--chunk-events", "12"))
    deployment = json.loads(subprocess.check_output(args))
    pod = deployment["spec"]["template"]["spec"]
    container = pod["containers"][0]
    command = container["args"]
    assert command[command.index("--max-unacked-batches") + 1] == "2"
    assert command[command.index("--ack-dir") + 1] == "/spool/tiny/acks"
    assert container["volumeMounts"][0]["mountPath"] == "/spool"
    assert pod["volumes"][0]["persistentVolumeClaim"]["claimName"] == "shoplake-source-spool"
