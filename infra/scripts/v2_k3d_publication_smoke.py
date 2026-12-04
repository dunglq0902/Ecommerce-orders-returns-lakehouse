"""Verify a Tiny V2 publication, checkpoint gap and replay in an isolated k3d database."""

import argparse
from base64 import b64decode, b64encode
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys


METRICS = ("gross_sales_vnd", "refund_amount_vnd", "net_sales_vnd")


def run_runtime(*args):
    command = [sys.executable, "-m", "shoplake.v2_runtime", *args]
    result = subprocess.run(command, stdout=subprocess.PIPE, text=True)
    output = [line for line in result.stdout.splitlines() if '"owner_token"' not in line]
    if result.returncode:
        print("\n".join(output), flush=True)
    result.check_returncode()
    return json.loads(output[-1]) if output and output[-1].startswith("{") else None


def upload(store, location, dataset, batch, files):
    from shoplake.object_store import s3_location

    bucket, prefix = s3_location(location)
    manifest_name = f"{batch}.manifest.json"
    manifest_bytes = b64decode(files[manifest_name])
    manifest = json.loads(manifest_bytes)
    data_name = manifest["file_name"]
    data_bytes = b64decode(files[data_name])
    if manifest["dataset_id"] != dataset:
        rows = [dict(json.loads(line), dataset_id=dataset) for line in data_bytes.splitlines()]
        data_bytes = b"".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
                              for row in rows)
        manifest_bytes = json.dumps(dict(manifest, dataset_id=dataset,
                                         checksum=sha256(data_bytes).hexdigest()), indent=2).encode() + b"\n"
    object_prefix = prefix.rstrip("/") + "/"
    store.immutable_put(bucket, object_prefix + data_name, data_bytes, "application/x-ndjson")
    store.immutable_put(bucket, object_prefix + manifest_name, manifest_bytes, "application/json")


def snapshots(dsn, dataset, run):
    from psycopg import connect

    with connect(dsn) as db:
        return db.execute("""SELECT stage, w_end, daily_snapshot_id, product_snapshot_id
            FROM shoplake_v2.pipeline_runs WHERE dataset_id = %s AND run_key = %s""", (dataset, run)).fetchone()


def verify_state(config, store, dsn, dataset, expected, affected_group, publication_run, batch_count):
    from psycopg import connect
    from psycopg.rows import dict_row

    from shoplake.v2_reports import read_v2_report

    with connect(dsn, row_factory=dict_row) as db:
        state = db.execute("""SELECT max_received_position, contiguous_position, applied_checkpoint,
            published_checkpoint FROM shoplake_v2.datasets WHERE dataset_id = %s""", (dataset,)).fetchone()
        confirmed = db.execute("""SELECT count(*) AS count FROM shoplake_v2.source_batches s
            JOIN shoplake_v2.commit_groups g USING (dataset_id, commit_group_id)
            WHERE s.dataset_id = %s AND g.status = 'BRONZE_COMMITTED'""", (dataset,)).fetchone()["count"]
        assert confirmed == batch_count, confirmed
        assert db.execute("SELECT 1 FROM shoplake_v2.writer_ownership WHERE warehouse_key = %s",
                          (str(config.warehouse_id),)).fetchone() is None
    for field in ("max_received_position", "contiguous_position", "published_checkpoint"):
        assert state[field] == expected[field], state
    assert state["applied_checkpoint"] == expected["published_checkpoint"], state
    report = read_v2_report(config, store, dataset, dsn)
    publication = report["publication"]
    assert (publication["run_key"], publication["source_checkpoint"]) == (
        publication_run, expected["published_checkpoint"],
    ), publication
    for kind in ("daily", "product"):
        (row,) = report[kind]
        assert row["order_created_date"] == affected_group["order_created_date"], row
        if kind == "product":
            assert row["product_id"] == affected_group["product_id"], row
        assert {field: int(row[field]) for field in METRICS} == {field: expected[field] for field in METRICS}, row
    return publication


def verify_worker(inputs):
    from shoplake.config import load_config
    from shoplake.object_store import ObjectStore

    dataset = inputs["dataset"]
    landing = inputs["landing"]
    runs = {key: f"{inputs['run_prefix']}_{key}" for key in ("boot", "gap", "refund")}
    files = inputs["files"]
    expected = json.loads(b64decode(files["expected.json"]))
    config = load_config()
    dsn = config.ops_postgres_dsn.get_secret_value()
    store = ObjectStore(config)
    frozen_gold = None
    if inputs["resume_gold"]:
        frozen_gold = snapshots(dsn, dataset, runs["boot"])
        assert frozen_gold[:2] == ("GOLD_APPLIED", 100) and all(frozen_gold[2:]), frozen_gold
    else:
        run_runtime("migrate")
        run_runtime("init-dataset", "--dataset", dataset, "--snapshot-id", expected["snapshot_id"],
                    "--high-watermark", str(expected["snapshot_high_watermark"]), "--snapshot-rows", "4")

    def cycle(key):
        return run_runtime("cycle", "--dataset", dataset, "--landing-prefix", landing, "--batch-limit", "1",
                           "--run-key", runs[key])

    for count, (step, key) in enumerate(zip(expected["delivery_steps"], runs, strict=True), 1):
        if key != "boot" or not inputs["resume_gold"]:
            upload(store, landing, dataset, step["batch_id"], files)
        result = cycle(key)
        assert result["stage"] == ("NO_CHANGES" if key == "gap" else "PUBLISHED"), result
        publication = verify_state(config, store, dsn, dataset, step, expected["affected_group"],
                                   runs["boot" if key == "gap" else key], count)
        if key == "boot" and frozen_gold is not None:
            assert snapshots(dsn, dataset, runs["boot"]) == ("PUBLISHED", *frozen_gold[1:])
        print(json.dumps({"batch": step["batch_id"], "checkpoint": publication["source_checkpoint"],
                          "net_sales_vnd": step["net_sales_vnd"], "stage": result["stage"]}), flush=True)

    for key in ("boot", "refund"):
        assert cycle(key)["stage"] == "PUBLISHED"
        replay_publication = verify_state(config, store, dsn, dataset, expected["delivery_steps"][-1],
                                          expected["affected_group"], runs["refund"], 3)
        assert replay_publication == publication, replay_publication
    print("PASS: frozen Gold snapshots, CDC gap, late refund, immutable replay and report reader", flush=True)


def main():
    if sys.argv[1:2] == ["--worker"]:
        verify_worker(json.loads(sys.argv[3]))
        return 0

    from v2_k3d_job import add_job_options, launch_job

    parser = argparse.ArgumentParser(description=__doc__)
    add_job_options(parser)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--schema-prefix", required=True)
    parser.add_argument("--landing", required=True)
    parser.add_argument("--ops-secret", required=True)
    parser.add_argument("--run-prefix", required=True)
    parser.add_argument("--resume-gold", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"v2_[a-z0-9][a-z0-9_]{0,39}", args.schema_prefix):
        parser.error("Use an isolated v2_ schema prefix")
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", args.dataset):
        parser.error("Invalid dataset ID")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", args.run_prefix):
        parser.error("Use a valid run prefix of at most 25 characters")
    if not re.fullmatch(r"s3://[a-z0-9][a-z0-9.-]*/[^?#]+/", args.landing):
        parser.error("Use an isolated S3 landing prefix ending in a slash")
    fixture = Path(__file__).resolve().parents[2] / "fixtures" / "v2"
    files = {path.name: b64encode(path.read_bytes()).decode("ascii") for pattern in ("*.jsonl", "*.manifest.json", "expected.json")
             for path in fixture.glob(pattern)}
    environment = [{"name": "SCHEMA_PREFIX", "value": args.schema_prefix},
                   {"name": "TRINO_SCHEMA", "value": f"{args.schema_prefix}_bronze"},
                   {"name": "DBT_PROFILES_DIR", "value": "/app/dbt_v2"},
                   {"name": "OPS_POSTGRES_DSN", "valueFrom": {"secretKeyRef": {
                       "name": args.ops_secret, "key": "OPS_POSTGRES_DSN",
                   }}}]
    inputs = {"dataset": args.dataset, "landing": args.landing, "run_prefix": args.run_prefix,
              "files": files, "resume_gold": args.resume_gold}
    return launch_job(args, "v2-r5-tiny", __file__, (json.dumps(inputs),),
                      environment=environment, memory_limit="1Gi")


if __name__ == "__main__":
    sys.exit(main())
