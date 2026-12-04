"""Run paced V2 load against an isolated lakehouse using the real cycle command."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep

from psycopg import connect

from benchmarks.v2_publication_lag import LoadScenario, SCENARIOS, evaluate_gate, measure
from shoplake.config import load_config
from shoplake.object_store import ObjectStore, digest, s3_location
from shoplake.v2_reports import read_v2_report, trino_connection, v2_identity


SMOKE = LoadScenario(5, 10, 5, 300)


def log(event, **values):
    print(json.dumps({"event": event, **values}), flush=True)


def command(*args):
    result = subprocess.run(args, stdout=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
    output = [line for line in result.stdout.splitlines() if '"owner_token"' not in line]
    if result.returncode:
        print("\n".join(output), file=sys.stderr)
        result.check_returncode()
    if output and output[-1].startswith("{"):
        return json.loads(output[-1])
    return None


def publish(store, bucket, prefix, manifest_path):
    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes)
    filename = manifest["file_name"]
    if filename != Path(filename).name:
        raise ValueError("Generated manifest filename must be a plain filename")
    data = (manifest_path.parent / filename).read_bytes()
    if digest(data) != manifest["checksum"]:
        raise ValueError("Generated batch checksum does not match its manifest")
    store.immutable_put(bucket, prefix + filename, data, "application/x-ndjson")
    store.immutable_put(bucket, prefix + manifest_path.name, manifest_bytes, "application/json")
    return len(data)


def send_batches(store, bucket, prefix, manifests, scenario, started, stop):
    total_bytes = 0
    for batch, path in enumerate(manifests, 1):
        deadline = started + batch * scenario.batch_seconds
        if stop.wait(max(0, deadline - monotonic())):
            return total_bytes
        size = publish(store, bucket, prefix, path)
        total_bytes += size
        log("batch_landed", batch=batch, name=path.name, rows=scenario.batch_rows, bytes=size,
            elapsed_seconds=round(monotonic() - started, 3))
    return total_bytes


def verify_final(config, store, dataset, snapshot_rows, event_rows):
    dsn = config.ops_postgres_dsn.get_secret_value()
    with connect(dsn) as db:
        state = db.execute("""SELECT max_received_position, contiguous_position, applied_checkpoint, published_checkpoint
            FROM shoplake_v2.datasets WHERE dataset_id=%s""", (dataset,)).fetchone()
        if tuple(state) != (event_rows,) * 4:
            raise RuntimeError(f"Final checkpoint is not contiguous and fully published: {state}")
        counts = db.execute("""SELECT count(snapshot_sequence), count(source_position), min(source_position), max(source_position)
            FROM shoplake_v2.event_registry WHERE dataset_id=%s""", (dataset,)).fetchone()
        if tuple(counts) != (snapshot_rows, event_rows, 1, event_rows):
            raise RuntimeError(f"Registry counts or position boundaries do not match the offered workload: {counts}")
        snapshots = db.execute("""SELECT count(*) FROM shoplake_v2.commit_groups
            WHERE dataset_id=%s AND status='BRONZE_COMMITTED'""", (dataset,)).fetchone()[0]
        owners = db.execute("SELECT count(*) FROM shoplake_v2.writer_ownership WHERE warehouse_key=%s",
                            (str(config.warehouse_id),)).fetchone()[0]
        if owners != 0:
            raise RuntimeError("Writer ownership is still active after the final publication")
    report = read_v2_report(config, store, dataset, dsn)
    if report["publication"]["source_checkpoint"] != event_rows:
        raise RuntimeError("Report reader did not return the final checkpoint")
    with trino_connection(config) as trino:
        cursor = trino.cursor()
        bronze = f'"{config.trino_catalog}"."{config.schema_prefix}_bronze"."events$files"'
        cursor.execute(f"SELECT count(*), coalesce(sum(file_size_in_bytes), 0), coalesce(sum(record_count), 0) FROM {bronze}")
        files, bytes_written, bronze_rows = cursor.fetchone()
    if bronze_rows != snapshot_rows + event_rows:
        raise RuntimeError("Bronze file metadata count does not match the offered workload")
    return {"bronze_rows": bronze_rows, "bronze_files": files, "bronze_file_bytes": bytes_written,
            "bronze_commit_groups": snapshots, "daily_rows": len(report["daily"]), "product_rows": len(report["product"])}


def run_trial(args, config, source_dir):
    v2_identity(config.schema_prefix, args.dataset)
    trial = SMOKE if args.mode == "smoke" else SCENARIOS[args.mode]
    store = ObjectStore(config)
    bucket, prefix = s3_location(args.landing_prefix)
    prefix = prefix.rstrip("/") + "/"
    if store.client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1).get("Contents"):
        raise ValueError("Use an empty landing prefix for a fresh load trial")

    def runtime(*arguments):
        env_file = ("--env-file", str(args.env_file)) if args.env_file else ()
        return command(sys.executable, "-m", "shoplake.v2_runtime", *env_file, *arguments)

    def cycle(index):
        start = monotonic()
        result = runtime("cycle", "--dataset", args.dataset, "--landing-prefix", args.landing_prefix,
                         "--run-key", f"r7_load_{index:04d}", "--batch-limit", "4", "--jar", str(args.ingest_jar),
                         "--project", str(args.dbt_project), "--dbt", args.dbt)
        log("cycle", index=index, duration_seconds=round(monotonic() - start, 3), **result)
        return result

    runtime("migrate")
    with connect(config.ops_postgres_dsn.get_secret_value()) as db:
        existing = db.execute("SELECT 1 FROM shoplake_v2.datasets WHERE dataset_id=%s OR schema_prefix=%s",
                              (args.dataset, config.schema_prefix)).fetchone()
    if existing:
        raise ValueError("Use a fresh dataset ID and schema prefix for each load trial")

    source = ("java", "-Xmx96m", "-jar", str(args.source_jar), "generate")
    generated = ("--profile", args.profile, "--dataset", args.dataset, "--seed", str(args.seed), "--spool", str(source_dir))
    source_options = ("--high-watermark", "0")
    snapshot = command(*source, "snapshot", *generated, *source_options, "--batch-rows", "6000")
    snapshot_rows = snapshot["snapshot_row_count"]
    runtime("init-dataset", "--dataset", args.dataset, "--snapshot-id", snapshot["snapshot_id"],
            "--high-watermark", "0", "--snapshot-rows", str(snapshot_rows))
    for path in sorted(source_dir.glob("S*.manifest.json")):
        publish(store, bucket, prefix, path)
    for index in range(1, snapshot["batch_count"] + 1):
        result = cycle(index)
        if result["stage"] == "PUBLISHED" and result["source_checkpoint"] == 0:
            break
    else:
        raise RuntimeError("Snapshot did not publish before the timed CDC trial")

    command(*source, "history", *generated, *source_options, "--events", str(trial.event_count),
            "--batch-rows", str(trial.batch_rows))
    manifests = sorted(source_dir.glob("C*.manifest.json"))
    if len(manifests) != trial.duration_seconds // trial.batch_seconds or any(
        json.loads(path.read_bytes())["row_count"] != trial.batch_rows for path in manifests
    ):
        raise RuntimeError("Generated CDC manifests do not match the scheduled batch plan")
    wall_start = datetime.now(timezone.utc)
    started = monotonic()
    deadline = started + trial.duration_seconds + trial.drain_limit_seconds
    cycle_seconds = 5 if args.mode == "smoke" else args.cycle_seconds
    log("load_window", mode=args.mode, profile=args.profile, dataset=args.dataset, schema_prefix=config.schema_prefix,
        seed=args.seed, load_started_at=wall_start.isoformat(), duration_seconds=trial.duration_seconds,
        events_per_second=trial.events_per_second, events=trial.event_count, cadence_seconds=trial.batch_seconds,
        cycle_seconds=cycle_seconds, snapshot_rows=snapshot_rows, batch_limit=4)
    next_cycle = started + cycle_seconds
    stop = Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        sender = pool.submit(send_batches, store, bucket, prefix, manifests, trial, started, stop)
        try:
            while monotonic() < deadline:
                if sender.done():
                    sender.result()
                sleep(max(0, min(next_cycle, deadline) - monotonic()))
                if monotonic() >= deadline:
                    break
                index += 1
                result = cycle(index)
                if result.get("source_checkpoint") == trial.event_count:
                    break
                next_cycle += cycle_seconds
        finally:
            stop.set()
        source_bytes = sender.result()

    result = measure(config, args.dataset, args.landing_prefix, 1, trial.event_count)
    if args.mode != "smoke":
        verdict = evaluate_gate(result, args.mode, wall_start)
    else:
        verdict = {"smoke_passed": result["pending_events"] == 0, "mode": "smoke"}
    facts = verify_final(config, store, args.dataset, snapshot_rows, trial.event_count) if result["pending_events"] == 0 else {}
    if sys.platform == "linux":
        from resource import RUSAGE_CHILDREN, getrusage

        facts["peak_child_rss_kib"] = getrusage(RUSAGE_CHILDREN).ru_maxrss
    log("result", **result, **facts, **verdict, source_bytes=source_bytes)
    return 0 if verdict.get("passed", verdict.get("smoke_passed")) else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("smoke", *SCENARIOS), required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--landing-prefix", required=True)
    parser.add_argument("--profile", choices=("tiny", "development", "pilot", "standard"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--cycle-seconds", type=int, default=60)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--source-jar", type=Path, default=Path("/app/v2-source.jar"))
    parser.add_argument("--ingest-jar", type=Path, default=Path("/app/v2.jar"))
    parser.add_argument("--dbt-project", type=Path, default=Path("/app/dbt_v2"))
    parser.add_argument("--dbt", default="dbt")
    args = parser.parse_args()
    if args.cycle_seconds < 1:
        parser.error("--cycle-seconds must be positive")
    if args.profile is None:
        args.profile = "tiny" if args.mode == "smoke" else "development"
    with TemporaryDirectory(prefix="shoplake-v2-load-") as directory:
        return run_trial(args, load_config(env_file=args.env_file), Path(directory))


if __name__ == "__main__":
    raise SystemExit(main())
