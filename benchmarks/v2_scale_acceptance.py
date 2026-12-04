"""Run a dedicated ShopLake profile through Bronze, Gold, publication, and the SQLite oracle."""

import argparse
import csv
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from shutil import disk_usage
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory, gettempdir
from time import perf_counter

from psycopg import connect
from psycopg.rows import dict_row

from oracle.v2 import compare_csv, evaluate, product_rows
from shoplake.config import load_config
from shoplake.object_store import ObjectStore, s3_location
from shoplake.reports import Reports, SCHEMAS
from shoplake.v2_reports import MARTS, trino_connection, v2_identity


PROFILES = {
    "tiny": (23, 10),
    "development": (51_100, 50_000),
    "pilot": (511_000, 500_000),
    "standard": (5_110_000, 5_000_000),
}
MAX_DATA_BYTES = 32 * 1024 * 1024
MAX_MANIFEST_BYTES = 64 * 1024
MIGRATIONS = Path(__file__).resolve().parents[1] / "infra/postgres/migrations"


def read_plan(source, profile):
    source = source.resolve(strict=True)
    batches = {"SNAPSHOT": [], "CDC": []}
    dataset_ids, snapshot_boundaries, files = set(), set(), set()
    for manifest in source.glob("*.manifest.json"):
        if manifest.stat().st_size > MAX_MANIFEST_BYTES:
            raise ValueError(f"Oversized manifest {manifest.name}")
        raw = manifest.read_bytes()
        header = json.loads(raw)
        file = header["file_name"]
        batch = header["batch_id"]
        if (header["schema_version"] != 2 or header["record_type"] not in batches
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", batch)
                or manifest.name != f"{batch}.manifest.json"
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*\.jsonl", file) or file in files
                or not re.fullmatch(r"[0-9a-f]{64}", header["checksum"])
                or not 1 <= header["row_count"] <= 25_000):
            raise ValueError(f"Invalid source plan at {manifest.name}")
        data_path = (source / file).resolve(strict=True)
        if not data_path.is_relative_to(source) or data_path.stat().st_size > MAX_DATA_BYTES:
            raise ValueError(f"Source file outside batch limits: {file}")
        files.add(file)
        dataset_ids.add(header["dataset_id"])
        if header["record_type"] == "SNAPSHOT":
            snapshot_boundaries.add((header["snapshot_id"], header["snapshot_high_watermark"], header["snapshot_row_count"]))
        batches[header["record_type"]].append((header, raw, data_path))
    if len(dataset_ids) != 1 or len(snapshot_boundaries) != 1:
        raise ValueError("A scale plan needs one dataset and one snapshot boundary")
    snapshot_id, watermark, snapshot_rows = snapshot_boundaries.pop()
    profile_snapshot_rows, cdc_rows = PROFILES[profile]
    if snapshot_rows != profile_snapshot_rows or watermark < 0:
        raise ValueError(f"Snapshot row count or watermark differs from profile {profile}")
    for kind, column, start, length in (
        ("SNAPSHOT", "snapshot_sequence", 1, snapshot_rows),
        ("CDC", "source_position", watermark + 1, cdc_rows),
    ):
        batches[kind].sort(key=lambda item: item[0][f"first_{column}"])
        next_position = start
        for header, _, _ in batches[kind]:
            if (header[f"first_{column}"] != next_position
                    or header[f"last_{column}"] != next_position + header["row_count"] - 1):
                raise ValueError(f"Noncontiguous {kind} manifest range at {header['batch_id']}")
            next_position += header["row_count"]
        if next_position != start + length:
            raise ValueError(f"{kind} row count differs from profile {profile}")
    return dataset_ids.pop(), snapshot_id, watermark, snapshot_rows, cdc_rows, batches


def confirmed_batches(database, dataset):
    rows = database.execute("""SELECT b.batch_id, b.checksum FROM shoplake_v2.source_batches b
        JOIN shoplake_v2.commit_groups g USING (dataset_id, commit_group_id)
        WHERE b.dataset_id = %s AND g.status = 'BRONZE_COMMITTED'""", (dataset,))
    return {row["batch_id"]: row["checksum"] for row in rows}


def stage_batches(store, landing, batches, confirmed):
    bucket, prefix = landing
    for header, manifest_bytes, data_path in batches:
        checksum = header["checksum"]
        if existing := confirmed.get(header["batch_id"]):
            if existing != checksum:
                raise ValueError(f"Confirmed batch identity differs: {header['batch_id']}")
            continue
        data = data_path.read_bytes()
        if sha256(data).hexdigest() != checksum:
            raise ValueError(f"Source checksum differs: {data_path.name}")
        store.immutable_put(bucket, prefix + header["file_name"], data, "application/x-ndjson")
        store.immutable_put(bucket, prefix + header["batch_id"] + ".manifest.json", manifest_bytes, "application/json")


def publication(database, dataset, scope):
    return database.execute("""SELECT p.*, r.bronze_snapshot_id
        FROM shoplake_v2.latest_publications p JOIN shoplake_v2.pipeline_runs r USING (dataset_id, run_key)
        WHERE p.dataset_id = %s AND p.schema_prefix = %s""", (dataset, scope)).fetchone()


def compare_report(store, config, published, oracle, expected, destination):
    reports = Reports(config, store)
    key = reports.manifest_key(published["run_key"])
    bucket = reports.bucket
    if s3_location(published["manifest_uri"]) != (bucket, key):
        raise ValueError("Publication references an unexpected manifest path")
    raw = store.bounded_get(bucket, key, MAX_MANIFEST_BYTES)
    manifest = json.loads(raw)
    pinned = {table: {"snapshot_id": published[f"{name}_snapshot_id"]} for name, table in MARTS.items()}
    identity = {
        "schema_version": 1, "data_protocol_version": 2, "warehouse_id": str(config.warehouse_id),
        "schema_prefix": config.schema_prefix, "run_id": published["run_key"], "dataset_id": expected["dataset_id"],
        "source_checkpoint": expected["source_checkpoint"], "tables": pinned,
    }
    if (sha256(raw).hexdigest() != published["manifest_hash"] or set(manifest["files"]) != set(SCHEMAS)
            or any(manifest.get(k) != v for k, v in identity.items())):
        raise ValueError("Manifest identity, checksum, or table snapshots differ from the publication")
    for name, columns in SCHEMAS.items():
        report = manifest["files"][name]
        if report["key"] != key.rsplit("/", 1)[0] + f"/{name}.csv" or report["columns"] != columns:
            raise ValueError(f"Unexpected CSV path or schema for {name}")
        body = store.client.get_object(Bucket=bucket, Key=report["key"])["Body"]
        checksum = sha256()
        path = destination / f"{name}.csv"
        try:
            with path.open("wb") as output:
                for block in iter(lambda: body.read(1024 * 1024), b""):
                    output.write(block)
                    checksum.update(block)
        finally:
            body.close()
        if checksum.hexdigest() != report["sha256"]:
            raise ValueError(f"CSV checksum differs for {name}")
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.reader(stream)
            if next(reader, None) != columns:
                raise ValueError(f"CSV header differs for {name}")
            row_count = 0
            for row_count, row in enumerate(reader, 1):
                if len(row) != len(columns):
                    raise ValueError(f"CSV row shape differs for {name} at row {row_count}")
            if row_count != report["row_count"]:
                raise ValueError(f"CSV header or row count differs for {name}")
        compare_csv(path, expected["daily"] if name == "daily" else product_rows(oracle))
    return {"manifest_sha256": published["manifest_hash"], "snapshots": pinned,
            "rows": {name: report["row_count"] for name, report in manifest["files"].items()}}


def resources(scratch, start, cpu_start):
    cpu = os.times()
    peak_path = Path("/sys/fs/cgroup/memory.peak")
    return {"elapsed_seconds": round(perf_counter() - start, 3),
            "runner_cpu_seconds": round(cpu.user + cpu.system - cpu_start.user - cpu_start.system, 3),
            "subprocess_cpu_seconds": round(cpu.children_user + cpu.children_system
                                             - cpu_start.children_user - cpu_start.children_system, 3),
            "scratch_free_bytes": disk_usage(scratch or gettempdir()).free,
            "container_peak_memory_bytes": int(peak_path.read_text()) if peak_path.is_file() else None}


def run(args, source, plan):
    start = perf_counter()
    cpu_start = os.times()
    dataset, snapshot, watermark, snapshot_rows, cdc_rows, batches = plan
    config = load_config(env_file=args.env_file)
    v2_identity(config.schema_prefix, dataset)
    bucket, prefix = s3_location(args.landing_prefix)
    if not config.schema_prefix.startswith("v2_r7_") or not prefix.startswith("v2/r7/"):
        raise ValueError("Use a dedicated v2_r7_ schema and v2/r7/ landing prefix")
    store = ObjectStore(config)
    entry = [sys.executable, "-m", "shoplake.v2_runtime"]
    if args.env_file:
        entry.extend(("--env-file", str(args.env_file)))

    def runtime(*arguments):
        subprocess.run([*entry, *arguments], check=True)

    runtime("migrate", "--directory", str(MIGRATIONS))
    runtime("init-dataset", "--dataset", dataset, "--snapshot-id", snapshot,
            "--high-watermark", str(watermark), "--snapshot-rows", str(snapshot_rows))
    with connect(config.ops_postgres_dsn.get_secret_value(), row_factory=dict_row, autocommit=True) as database:
        for kind, target in (("SNAPSHOT", watermark), ("CDC", watermark + cdc_rows)):
            stage_batches(store, (bucket, prefix.rstrip("/") + "/"), batches[kind], confirmed_batches(database, dataset))
            for cycle in range(args.max_cycles):
                before = publication(database, dataset, config.schema_prefix)
                if before is not None and before["source_checkpoint"] >= target:
                    break
                prior_count = len(confirmed_batches(database, dataset))
                run_suffix = "bootstrap" if before is None else str(before["source_checkpoint"])
                runtime("cycle", "--dataset", dataset, "--run-key", f"r7_{run_suffix}",
                        "--landing-prefix", args.landing_prefix, "--jar", str(args.jar), "--batch-limit", "4",
                        "--group-limit", str(args.group_limit), "--checkpoint-window", str(args.checkpoint_window))
                after = publication(database, dataset, config.schema_prefix)
                count = len(confirmed_batches(database, dataset))
                checkpoint = after["source_checkpoint"] if after else None
                print(json.dumps({"phase": kind, "cycle": cycle + 1, "confirmed_batches": count, "checkpoint": checkpoint}), flush=True)
                if after is not None and checkpoint >= target:
                    break
                if count == prior_count and after == before:
                    raise ValueError(f"Scale ingestion made no progress in {kind}")
            else:
                raise ValueError(f"Scale ingestion reached the cycle limit in {kind}")
            if args.through == "snapshot":
                snapshot_publication = publication(database, dataset, config.schema_prefix)
                return {"profile": args.profile, "dataset": dataset, "scope": config.schema_prefix,
                        "through": "snapshot", "snapshot_watermark": target,
                        "checkpoint": snapshot_publication["source_checkpoint"], "gate_complete": False,
                        "resources": resources(args.scratch, start, cpu_start)}

        published = publication(database, dataset, config.schema_prefix)
        if published is None or published["source_checkpoint"] != watermark + cdc_rows:
            raise ValueError("Publication is at a different source checkpoint")
        batch_count = len(confirmed_batches(database, dataset))
        registry_count = database.execute("SELECT count(*) AS count FROM shoplake_v2.event_registry WHERE dataset_id = %s",
                                          (dataset,)).fetchone()["count"]
    expected_rows = snapshot_rows + cdc_rows
    if batch_count != sum(map(len, batches.values())) or registry_count != expected_rows:
        raise ValueError("Confirmed batch or registry count differs from the source plan")
    bronze = f'"{config.trino_catalog}"."{config.schema_prefix}_bronze"'
    with trino_connection(config) as trino:
        cursor = trino.cursor()
        cursor.execute(f'SELECT count(*) FROM {bronze}."events" FOR VERSION AS OF {published["bronze_snapshot_id"]:d} WHERE dataset_id = ?',
                       (dataset,))
        bronze_count = cursor.fetchone()[0]
        cursor.execute(f'SELECT count(*), coalesce(sum(file_size_in_bytes), 0) FROM {bronze}."events$files"')
        bronze_files, bronze_bytes = cursor.fetchone()
    if bronze_count != expected_rows:
        raise ValueError("Pinned Bronze row count differs from source and registry counts")
    result = {"profile": args.profile, "dataset": dataset, "scope": config.schema_prefix,
              "checkpoint": published["source_checkpoint"], "snapshot_rows": snapshot_rows, "cdc_rows": cdc_rows,
              "confirmed_batches": batch_count, "registry_rows": registry_count, "bronze_rows": bronze_count,
              "bronze_files": bronze_files, "bronze_bytes": bronze_bytes,
              "pipeline_seconds": round(perf_counter() - start, 3), "through": args.through}
    if args.through == "cdc":
        return {**result, "gate_complete": False, "resources": resources(args.scratch, start, cpu_start)}
    with TemporaryDirectory(prefix="shoplake-r7-", dir=args.scratch) as directory:
        destination = Path(directory)
        oracle = sqlite3.connect(destination / "oracle.sqlite")
        try:
            expected = evaluate(oracle, source, published["source_checkpoint"])
            proof = compare_report(store, config, published, oracle, expected, destination)
        finally:
            oracle.close()
    return {**result, "oracle_totals": expected["totals"], "publication": proof,
            "resources": resources(args.scratch, start, cpu_start), "gate_complete": True, "passed": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="standard")
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--inspect", action="store_true", help="Check manifest shape without writing to services")
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--landing-prefix")
    parser.add_argument("--jar", default=Path("/app/v2.jar"), type=Path)
    parser.add_argument("--scratch", type=Path)
    parser.add_argument("--through", choices=("snapshot", "cdc", "verify"), default="verify")
    parser.add_argument("--max-cycles", default=500, type=int)
    parser.add_argument("--group-limit", default=8, type=int)
    parser.add_argument("--checkpoint-window", default=250_000, type=int)
    args = parser.parse_args()
    source = args.source.resolve(strict=True)
    plan = read_plan(source, args.profile)
    dataset, _, watermark, snapshot_rows, cdc_rows, batches = plan
    if args.inspect:
        result = {"profile": args.profile, "dataset": dataset, "watermark": watermark,
                  "snapshot_rows": snapshot_rows, "cdc_rows": cdc_rows, "batches": sum(map(len, batches.values())),
                  "data_bytes": sum(path.stat().st_size for phase in batches.values() for _, _, path in phase)}
    else:
        if not args.landing_prefix or args.max_cycles < 1 or args.group_limit < 1 or not 1 <= args.checkpoint_window <= 250_000:
            parser.error("Running requires an isolated landing prefix and positive catch-up limits")
        result = run(args, source, plan)
    print(json.dumps(result, indent=2), flush=True)


if __name__ == "__main__":
    main()
