"""Compare landed CDC batches with their first publication at or beyond their checkpoint."""

import argparse
import json
import math
from bisect import bisect_left
from dataclasses import dataclass
from datetime import datetime, timedelta

from psycopg import connect

from shoplake.config import load_config
from shoplake.object_store import ObjectStore, s3_location
from shoplake.publication import validate_identity


@dataclass(frozen=True)
class LoadScenario:
    events_per_second: int
    duration_seconds: int
    batch_seconds: int
    drain_limit_seconds: int = 1800

    @property
    def batch_rows(self):
        return self.events_per_second * self.batch_seconds

    @property
    def event_count(self):
        return self.events_per_second * self.duration_seconds


SCENARIOS = {
    "normal": LoadScenario(50, 3600, 30),
    "peak": LoadScenario(200, 1800, 30),
}


def publication_delays(publications, windows):
    """Weight each publication by the source positions it first covers."""
    checkpoints = [position for position, _ in publications]
    latencies = []
    pending = 0
    for beginning, end, landed_at in windows:
        index = bisect_left(checkpoints, beginning)
        while beginning <= end and index < len(checkpoints):
            covered_through = min(end, checkpoints[index])
            lag = (publications[index][1] - landed_at).total_seconds()
            if lag < 0:
                raise ValueError("S3 and PostgreSQL times disagree or the source was overwritten")
            latencies.append((lag, covered_through - beginning + 1))
            beginning = covered_through + 1
            index += 1
        pending += max(0, end - beginning + 1)
    return latencies, pending


def evaluate_gate(result, gate, load_start):
    """Require the real offered cadence as well as the publication threshold."""
    if load_start.utcoffset() is None:
        raise ValueError("Load start must include a UTC offset")
    trial = SCENARIOS[gate]
    batches = result["landed_batches"]
    offsets = [
        (datetime.fromisoformat(batch["landed_at"]) - load_start).total_seconds() - index * trial.batch_seconds
        for index, batch in enumerate(batches, 1)
    ]
    # S3 LastModified has second precision. Five seconds of late arrival
    # allows storage jitter without accepting preloaded or catch-up bursts.
    cadence_ok = (
        len(batches) == trial.duration_seconds // trial.batch_seconds
        and all(batch["row_count"] == trial.batch_rows for batch in batches)
        and all(-1 <= offset <= 5 for offset in offsets)
    )
    deadline = load_start + timedelta(seconds=trial.duration_seconds)
    final = result["last_publication_at"]
    window_drain = max(0, (datetime.fromisoformat(final) - deadline).total_seconds()) if final else None
    fully_published = result["event_count"] == trial.event_count and result["pending_events"] == 0
    if gate == "normal":
        threshold_ok = result["p95_landing_to_publication_seconds"] is not None and result["p95_landing_to_publication_seconds"] < 600
    else:
        threshold_ok = window_drain is not None and window_drain <= trial.drain_limit_seconds
    return {
        "gate": gate, "load_started_at": load_start.isoformat(), "load_ended_at": deadline.isoformat(),
        "offered_events_per_second": trial.events_per_second,
        "cadence_ok": cadence_ok, "min_landing_offset_seconds": min(offsets, default=None),
        "max_landing_offset_seconds": max(offsets, default=None), "drain_after_load_seconds": window_drain,
        "passed": cadence_ok and fully_published and threshold_ok,
    }


def measure(config, dataset_id, landing_uri, first, last):
    validate_identity(config.schema_prefix, dataset_id)
    store = ObjectStore(config)
    bucket, prefix = s3_location(landing_uri)
    with connect(config.ops_postgres_dsn.get_secret_value()) as database:
        publications = database.execute("""SELECT p.source_checkpoint, p.published_at
            FROM shoplake.publications p JOIN shoplake.pipeline_runs r USING (dataset_id, run_key)
            WHERE p.dataset_id=%s AND r.schema_prefix=%s AND p.source_checkpoint >= %s
            ORDER BY p.source_checkpoint""", (dataset_id, config.schema_prefix, first)).fetchall()
    checkpoints = [position for position, _ in publications]
    windows = []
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
            landed_at = entry["LastModified"]
            windows.append((batch_start, batch_end, landed_at))
            first_landing = landed_at if first_landing is None else min(first_landing, landed_at)
            latest_landing = landed_at if latest_landing is None else max(latest_landing, landed_at)

    next_position = first
    windows.sort()
    for beginning, end, _ in windows:
        if beginning != next_position:
            raise ValueError("Benchmark manifests contain a gap or overlap")
        next_position = end + 1
    if next_position != last + 1:
        raise ValueError("Benchmark source range was not fully delivered")
    total_rows = last - first + 1
    latencies, pending = publication_delays(publications, windows)
    p95_rank = math.ceil((total_rows - pending) * 0.95)
    accumulated = 0
    p95 = None
    for lag, count in sorted(latencies):
        accumulated += count
        if accumulated >= p95_rank:
            p95 = lag
            break
    final = None if pending else publications[bisect_left(checkpoints, last)][1]
    drain = None if final is None else max(0, (final - latest_landing).total_seconds())
    return {"dataset_id": dataset_id, "first_position": first, "last_position": last, "event_count": total_rows,
            "pending_events": pending, "p95_landing_to_publication_seconds": p95, "drain_seconds": drain,
            "last_publication_at": final.isoformat() if final else None,
            "landing_window_seconds": (latest_landing - first_landing).total_seconds(),
            "landed_batches": [{"first": start, "last": end, "row_count": end - start + 1, "landed_at": ts.isoformat()}
                               for start, end, ts in windows]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--landing-prefix", required=True)
    parser.add_argument("--first-position", required=True, type=int)
    parser.add_argument("--last-position", required=True, type=int)
    parser.add_argument("--gate", choices=("normal", "peak"))
    parser.add_argument("--load-start", type=datetime.fromisoformat, help="Load window start from the driver log, with UTC offset")
    args = parser.parse_args()
    if not 1 <= args.first_position <= args.last_position:
        parser.error("Benchmark source positions must form a positive inclusive range")
    if args.gate and (args.load_start is None or args.load_start.utcoffset() is None):
        parser.error("--gate requires --load-start with a UTC offset")
    result = measure(load_config(env_file=args.env_file), args.dataset, args.landing_prefix,
                     args.first_position, args.last_position)
    verdict = evaluate_gate(result, args.gate, args.load_start) if args.gate else {"passed": result["pending_events"] == 0}
    print(json.dumps({**result, **verdict}, indent=2))
    return 0 if verdict["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
