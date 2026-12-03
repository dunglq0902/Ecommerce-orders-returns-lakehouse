"""Write and replay the v1 tiny fixture with Java and check Iceberg from Trino."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from time import perf_counter


def snapshots(config, namespace):
    from shoplake.pipeline import trino_query

    table = f'"{config.trino_catalog}"."{namespace}"."events$snapshots"'
    query = f"SELECT snapshot_id FROM {table} ORDER BY snapshot_id"
    return [row["snapshot_id"] for row in trino_query(config, query)]


def worker(job_name):
    from shoplake.config import load_config
    from shoplake.contracts import validate_batch
    from shoplake.pipeline import trino_query

    namespace = job_name.replace("-", "_") + "_bronze"
    config = load_config().model_copy(update={"trino_schema": namespace})
    fixture = Path.cwd() / "fixtures" / "tiny"
    manifests = sorted(fixture.glob("*.manifest.json"))
    if [file.name for file in manifests] != ["B01.manifest.json", "B02.manifest.json", "B03.manifest.json"]:
        raise RuntimeError("The three frozen v1 fixture manifests must be present")
    expected = []
    for manifest in manifests:
        batch = validate_batch(manifest)
        expected.extend({
            "batch_id": batch.manifest.batch_id,
            "source_row": index,
            "event_id": event.event_id,
            "payload_json": event.payload_json,
            "payload_hash": event.payload_hash,
            "batch_checksum": batch.manifest.checksum,
        } for index, event in enumerate(batch.events, 1))

    jar = Path("/app/shoplake-cli.jar")
    command = ["java", "-Xmx384m", "-jar", str(jar), "ingest", "--namespace", namespace]
    for manifest in manifests:
        command.extend(("--manifest", str(manifest)))
    table = f'"{config.trino_catalog}"."{namespace}"."events"'
    sql = f"SELECT {', '.join(expected[0])} FROM {table} ORDER BY batch_id, source_row"
    print(json.dumps({"event": "r1_java_smoke_start", "namespace": namespace,
                      "jar_sha256": sha256(jar.read_bytes()).hexdigest(),
                      "batch_checksums": {row["batch_id"]: row["batch_checksum"] for row in expected}}),
          flush=True)
    for attempt in (1, 2):
        started = perf_counter()
        subprocess.run([*command, "--run-id", f"{job_name}-{attempt}"], check=True)
        elapsed = round(perf_counter() - started, 3)
        actual = trino_query(config, sql)
        if actual != expected:
            actual_keys = [(row["batch_id"], row["source_row"], row["event_id"]) for row in actual]
            raise RuntimeError(f"Java/Iceberg content differs from v1 canonical fixture: {actual_keys}")
        snapshot_ids = snapshots(config, namespace)
        if attempt == 1:
            original = snapshot_ids
            if len(original) != len(manifests):
                raise RuntimeError(f"Expected one snapshot per fixture batch, got {original}")
        elif snapshot_ids != original:
            raise RuntimeError("Java replay changed the Iceberg snapshots")
        print(json.dumps({"event": "r1_java_smoke_attempt_passed", "attempt": attempt,
                          "rows": len(actual), "snapshot_ids": snapshot_ids,
                          "writer_seconds": elapsed}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    if "--worker" in sys.argv[1:]:
        parser.add_argument("--worker", required=True)
        worker(parser.parse_args().worker)
        return 0
    from v2_k3d_job import add_job_options, launch_job

    add_job_options(parser)
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("timeout must be positive")
    return launch_job(args, "r1-java", __file__)


if __name__ == "__main__":
    sys.exit(main())
