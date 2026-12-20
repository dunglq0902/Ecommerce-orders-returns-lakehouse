"""Sample k3d pod working sets during an acceptance run (not continuous peaks)."""
import argparse
import json
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--stop-file", type=Path, required=True)
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as target:
        for _ in range(720):
            if args.stop_file.exists():
                break
            kube = ["kubectl", "--context", "k3d-shoplake"]
            try:
                nodes = subprocess.check_output([*kube, "get", "nodes", "-o", "name"], timeout=20, text=True)
                pods = []
                for node in nodes.splitlines():
                    name = node.split("/", 1)[1]
                    command = [*kube, "get", "--raw", f"/api/v1/nodes/{name}/proxy/stats/summary"]
                    summary = json.loads(subprocess.check_output(command, timeout=20))
                    pods.extend(
                        {"name": p["podRef"]["name"], "working_set_bytes": p.get("memory", {}).get("workingSetBytes"),
                         "cpu_nanocores": p.get("cpu", {}).get("usageNanoCores")}
                        for p in summary["pods"] if p["podRef"]["namespace"] == "shoplake"
                    )
                sample = {"at": datetime.now(UTC).isoformat(), "pods": pods}
            except Exception as exc:
                # Preserve gaps in the time series and continue sampling during outages.
                sample = {"at": datetime.now(UTC).isoformat(), "error_type": type(exc).__name__}
            target.write(json.dumps(sample) + "\n")
            target.flush()
            time.sleep(15)


if __name__ == "__main__":
    main()
