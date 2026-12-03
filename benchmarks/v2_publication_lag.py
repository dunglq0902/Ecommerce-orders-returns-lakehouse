"""Compare landed CDC batches with their first V2 publication at or beyond their checkpoint."""

import argparse
from bisect import bisect_left
import json
import math

from psycopg import connect

from shoplake.config import load_config
from shoplake.object_store import ObjectStore, s3_location
from shoplake.v2_reports import v2_identity


def measure(config, dataset_id, landing_uri, first, last):
    v2_identity(config.schema_prefix, dataset_id)
    store = ObjectStore(config)
    bucket, prefix = s3_location(landing_uri)
    with connect(config.ops_postgres_dsn.get_secret_value()) as database:
        publications = database.execute("""SELECT p.source_checkpoint, p.published_at
            FROM shoplake_v2.publications p JOIN shoplake_v2.pipeline_runs r USING (dataset_id, run_key)
            WHERE p.dataset_id=%s AND r.schema_prefix=%s AND p.source_checkpoint >= %s
            ORDER BY p.source_checkpoint""", (dataset_id, config.schema_prefix, first)).fetchall()
    checkpoints = [position for position, _ in publications]
    windows = []
    latencies = []
    pending = 0
    latest_landing = None
    first_landing = None
    for page in store.client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix.rstrip("/") + "/"):
        for entry in page.get("Contents", []):
            if not entry["Key"].endswith(".manifest.json"):
                continue
            manifest = json.loads(store.bounded_get(bucket, entry["Key"], 65536))
            if manifest.get("dataset_id") != dataset_id or manifest.get("record_type") != "CDC":
                continue
            batch_start = manifest["first_source_position"]
            batch_end = manifest["last_source_position"]
            if batch_end < first or batch_start > last:
                continue
            if batch_start < first or batch_end > last:
                raise ValueError("Benchmark bounds must align to whole landed batches")
            if manifest["row_count"] != batch_end - batch_start + 1:
                raise ValueError("Benchmark requires one source record per batch position")
            windows.append((batch_start, batch_end))
            landed_at = entry["LastModified"]
            first_landing = landed_at if first_landing is None else min(first_landing, landed_at)
            latest_landing = landed_at if latest_landing is None else max(latest_landing, landed_at)
            index = bisect_left(checkpoints, batch_end)
            if index == len(checkpoints):
                pending += manifest["row_count"]
                continue
            lag = (publications[index][1] - landed_at).total_seconds()
            if lag < 0:
                raise ValueError("S3 and PostgreSQL times disagree or the source was overwritten")
            latencies.append((lag, manifest["row_count"]))

    next_position = first
    for beginning, end in sorted(windows):
        if beginning != next_position:
            raise ValueError("Benchmark manifests contain a gap or overlap")
        next_position = end + 1
    if next_position != last + 1:
        raise ValueError("Benchmark source range was not fully delivered")
    total_rows = last - first + 1
    p95_rank = math.ceil((total_rows - pending) * 0.95)
    accumulated = 0
    p95 = None
    for lag, count in sorted(latencies):
        accumulated += count
        if accumulated >= p95_rank:
            p95 = lag
            break
    drain = None if pending else max(0, (publications[bisect_left(checkpoints, last)][1] - latest_landing).total_seconds())
    return {"dataset_id": dataset_id, "first_position": first, "last_position": last, "event_count": total_rows,
            "pending_events": pending, "p95_landing_to_publication_seconds": p95, "drain_seconds": drain,
            "landing_window_seconds": (latest_landing - first_landing).total_seconds()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--landing-prefix", required=True)
    parser.add_argument("--first-position", required=True, type=int)
    parser.add_argument("--last-position", required=True, type=int)
    parser.add_argument("--gate", choices=("normal", "peak"))
    args = parser.parse_args()
    if not 1 <= args.first_position <= args.last_position:
        parser.error("Benchmark source positions must form a positive inclusive range")
    result = measure(load_config(env_file=args.env_file), args.dataset, args.landing_prefix,
                     args.first_position, args.last_position)
    passed = result["pending_events"] == 0
    if args.gate == "normal":
        passed = passed and result["event_count"] >= 180000 and result["p95_landing_to_publication_seconds"] < 600
    if args.gate == "peak":
        passed = passed and result["event_count"] >= 360000 and result["drain_seconds"] <= 1800
    print(json.dumps({**result, "passed": passed}, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
