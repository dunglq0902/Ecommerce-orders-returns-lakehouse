"""Read every selected event payload through Trino; check storage did not restart."""
import argparse
import json
from pathlib import Path
import subprocess
from time import perf_counter

from shoplake.audit import identifier
from shoplake.config import load_config
from shoplake.pipeline import trino_query


def storage_state():
    raw = subprocess.check_output(["kubectl", "--context", "k3d-shoplake",
                                   "-n", "shoplake", "get", "pods", "-l", "app=seaweedfs", "-o", "json"])
    pods = json.loads(raw)["items"]
    assert len(pods) == 1
    pod = pods[0]
    containers = pod["status"]["containerStatuses"]
    assert all(c["ready"] for c in containers)
    return {"pod": pod["metadata"]["name"], "uid": pod["metadata"]["uid"],
            "restarts": sum(c["restartCount"] for c in containers)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--events", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    prefix = identifier(args.prefix)
    config = load_config(env_file=args.env_file)
    before, started = storage_state(), perf_counter()
    rows = trino_query(config, f'''SELECT count(*) events, sum(length(e.payload_json)) payload_characters
        FROM "{prefix}_bronze".events e JOIN "{prefix}_staging".stg_event_keys k
        ON e.event_id=k.event_id AND e.batch_id=k.batch_id AND e.source_row=k.source_row''')
    after = storage_state()
    assert rows[0]["events"] == args.events and rows[0]["payload_characters"] > 0
    assert before == after, "Storage restarted or was replaced during the read probe"
    result = {"passed": True, **rows[0], "storage": after, "elapsed_seconds": round(perf_counter() - started, 3)}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
