"""Observe one exact DAG run and save its terminal state and task evidence."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dag-id", default="shoplake_replay")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=21600)
    args = parser.parse_args()
    command = ["kubectl", "--context", "k3d-shoplake",
               "-n", "shoplake", "exec", "statefulset/airflow-scheduler", "-c", "scheduler", "--", "airflow"]

    def query(parts):
        raw = subprocess.check_output(command + parts + ["-o", "json"], text=True, timeout=60)
        return json.loads(next(line for line in raw.splitlines() if line.startswith("[{")))

    deadline, previous = time.monotonic() + args.timeout_seconds, None
    while time.monotonic() < deadline:
        row = next(r for r in query(["dags", "list-runs", "-d", args.dag_id]) if r["run_id"] == args.run_id)
        if row["state"] != previous:
            print(json.dumps({"at": datetime.now(timezone.utc).isoformat(), "run_id": args.run_id,
                              "state": row["state"]}), flush=True)
            previous = row["state"]
        if row["state"] in {"success", "failed"}:
            tasks = query(["tasks", "states-for-dag-run", args.dag_id, args.run_id])
            if row.get("start_date") and row.get("end_date"):
                row["elapsed_seconds"] = (datetime.fromisoformat(row["end_date"]) - datetime.fromisoformat(row["start_date"])).total_seconds()
            result = {"dag": row, "tasks": tasks}
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(result, indent=2) + "\n")
            print(json.dumps(result), flush=True)
            return 0 if row["state"] == "success" else 1
        time.sleep(30)
    raise TimeoutError("DAG did not finish within the observation period")


if __name__ == "__main__":
    raise SystemExit(main())
