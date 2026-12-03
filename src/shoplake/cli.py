"""Small explicit commands; help/version/generation need no service config."""

import argparse
from datetime import date
from importlib.metadata import version
import json
import logging
from pathlib import Path
import sys
from uuid import uuid4

from shoplake.config import load_config
from shoplake.errors import LakehouseError


def parser():
    result = argparse.ArgumentParser(prog="shoplake", description="Ecommerce orders and returns Iceberg lakehouse")
    result.add_argument("--env-file", type=Path, help="Explicit KEY=value settings file")
    result.add_argument("--debug", action="store_true", help="Show exception type (never credentials)")
    result.add_argument("--version", action="version", version=f"shoplake {version('shoplake')}")
    commands = result.add_subparsers(dest="command", required=True)
    commands.add_parser("version", help="Print installed package version")
    validate = commands.add_parser("validate", help="Validate manifest, checksum and every event")
    validate.add_argument("--manifest", required=True)
    generate = commands.add_parser("generate", help="Create deterministic synthetic data")
    generate.add_argument("--orders", type=int, default=10000)
    generate.add_argument("--days", type=int, default=30)
    generate.add_argument("--seed", type=int, default=42)
    generate.add_argument("--start-date", default="2026-09-01")
    generate.add_argument("--profile", choices=["regression", "enterprise"], default="regression")
    generate.add_argument("--products", type=int, default=500)
    generate.add_argument("--max-batch-rows", type=int, default=20000)
    generate.add_argument("--output", type=Path, required=True)
    upload = commands.add_parser("upload-source", help="Stage validated local manifests/JSONL for daily/replay DAGs")
    upload.add_argument("--input", type=Path, required=True)
    upload.add_argument("--prefix", default="incoming")
    for name in ("ingest", "run"):
        command = commands.add_parser(name, help="Ingest batches" if name == "ingest" else "Ingest, transform and publish")
        command.add_argument("--manifest", action="append", required=True)
        command.add_argument("--run-id", required=name == "ingest")
        command.add_argument("--fail-at", choices=["before_commit", "after_commit", "after_daily", "after_product", "before_promote", "after_promote"])
    for name in ("transform", "publish"):
        command = commands.add_parser(name)
        command.add_argument("--run-id", required=True)
        if name == "publish":
            command.add_argument("--fail-at", choices=["none", "after_daily", "after_product", "before_promote", "after_promote"])
    replay = commands.add_parser("replay", help="Replay manifests by received_at UTC date; an empty date is a no-op")
    replay.add_argument("--input", required=True)
    replay.add_argument("--start-date", type=date.fromisoformat)
    replay.add_argument("--end-date", type=date.fromisoformat)
    replay.add_argument("--run-id")
    commands.add_parser("report", help="Read and checksum-verify the published report")
    scheduled = commands.add_parser("scheduled", help="Replay a UTC delivery lookback with a stable scheduler run ID")
    scheduled.add_argument("--input", required=True)
    scheduled.add_argument("--lookback-days", type=int, choices=range(1, 32), default=3)
    scheduled.add_argument("--run-id", required=True)
    health = commands.add_parser("health", help="Check dependencies, freshness and stalled ownership")
    health.add_argument("--max-age-seconds", type=int, default=172800)
    monitor = commands.add_parser("monitor", help="Serve internal Prometheus metrics and health endpoints")
    monitor.add_argument("--port", type=int, default=9090)
    monitor.add_argument("--max-age-seconds", type=int, default=172800)
    rebuild = commands.add_parser("rebuild", help="Rebuild into a separate namespace from existing Bronze")
    rebuild.add_argument("--source-prefix", required=True)
    rebuild.add_argument("--target-prefix", default="audit")
    rebuild.add_argument("--run-id", required=True)
    compare = commands.add_parser("compare", help="Compare Silver and Gold business values in both directions")
    compare.add_argument("--other-prefix", required=True)
    snapshots = commands.add_parser("snapshots", help="List persistent Silver snapshots")
    snapshots.add_argument("--table", default="silver_returns", choices=["silver_returns", "silver_orders", "silver_order_items", "silver_products"])
    travel = commands.add_parser("time-travel", help="Recompute net using a returns snapshot and unchanged current orders/items")
    travel.add_argument("--snapshot-id", type=int, required=True)
    ops = commands.add_parser("ops", help="Run ownership/audit commands").add_subparsers(dest="operation", required=True)
    ops.add_parser("init")
    ops.add_parser("list")
    for name in ("begin", "show", "fail"):
        command = ops.add_parser(name)
        command.add_argument("--run-id", required=True)
    return result


def execute(args):
    if args.command == "version":
        return {"version": version("shoplake")}
    if args.command == "generate":
        from shoplake.generator import generate
        manifests = generate(orders=args.orders, days=args.days, seed=args.seed, output=args.output,
                             start_date=args.start_date, profile=args.profile, products=args.products,
                             max_batch_rows=args.max_batch_rows)
        return {"batches": len(manifests), "output": str(args.output.resolve())}
    if args.command == "validate" and not args.manifest.startswith("s3://"):
        from shoplake.contracts import validate_batch
        batch = validate_batch(args.manifest)
        return {"batch_id": batch.manifest.batch_id, "row_count": len(batch.events), "checksum": batch.manifest.checksum, "valid": True}
    config = load_config(env_file=args.env_file)
    if args.command in {"health", "monitor"}:
        from shoplake.monitoring import check_health, serve
        if args.max_age_seconds <= 0:
            raise LakehouseError("max-age-seconds must be positive")
        if args.command == "monitor":
            return serve(config, args.port, args.max_age_seconds)
        result = check_health(config, args.max_age_seconds)
        if not result["healthy"]:
            print(json.dumps(result, default=str))
            raise LakehouseError("Health checks failed; see the redacted check results")
        return result
    if args.command == "upload-source":
        import re
        from shoplake.batch_staging import staged_batches
        from shoplake.contracts import validate_batch
        from shoplake.object_store import ObjectStore
        if not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", args.prefix):
            raise LakehouseError("Source prefix must be slash-separated letters, digits, underscores or hyphens")
        if not args.input.is_dir():
            raise LakehouseError("Source input must be an existing manifest directory")
        paths = sorted(set(args.input.rglob("*.manifest.json")) | set(args.input.rglob("manifest.json")))
        store = ObjectStore(config)
        with staged_batches(paths, validate_batch) as batches:
            for batch in batches:
                prefix = f"{args.prefix}/{batch.manifest.batch_id}"
                store.immutable_put(config.s3_raw_bucket, f"{prefix}/{batch.manifest.file_name}",
                                    batch.data_bytes, "application/x-ndjson")
                # Manifest last makes an incomplete producer upload undiscoverable.
                store.immutable_put(config.s3_raw_bucket, f"{prefix}/manifest.json",
                                    batch.manifest_bytes, "application/json")
                del batch
        return {"batches": len(paths), "source": f"s3://{config.s3_raw_bucket}/{args.prefix}"}
    if args.command == "rebuild":
        from shoplake.audit import identifier
        identifier(args.source_prefix)
        target = identifier(args.target_prefix)
        config = config.model_copy(update={"schema_prefix": target, "trino_schema": f"{target}_bronze"})
    from shoplake.pipeline import Pipeline
    pipeline = Pipeline(config)
    if args.command == "scheduled":
        from datetime import datetime, timedelta, timezone
        today = datetime.now(timezone.utc).date()
        try:
            today = pipeline.ops.get(args.run_id)["started_at"].astimezone(timezone.utc).date()
        except LakehouseError as exc:
            if str(exc) != "Unknown run ID; begin the run first":
                raise
        locations = pipeline.discover(args.input, today - timedelta(days=args.lookback_days), today - timedelta(days=1))
        if not locations:
            return {"status": "NOOP", "manifests": 0}
        return pipeline.run(locations, args.run_id)
    if args.command == "rebuild":
        return pipeline.rebuild(args.source_prefix, args.run_id)
    if args.command in {"compare", "snapshots", "time-travel"}:
        from shoplake import audit
        if args.command == "compare":
            return audit.compare(config, audit.identifier(args.other_prefix))
        if args.command == "snapshots":
            return audit.snapshots(config, args.table)
        return audit.time_travel_returns(config, args.snapshot_id)
    if args.command == "validate":
        from shoplake.object_store import load_batch
        batch = load_batch(args.manifest, pipeline.store)
        return {"batch_id": batch.manifest.batch_id, "row_count": len(batch.events), "valid": True}
    if args.command == "ops":
        if args.operation == "init":
            pipeline.ops.init()
            return {"ops": "initialized"}
        if args.operation == "list":
            return pipeline.ops.list_runs()
        if args.operation == "begin":
            pipeline.ops.init()
            return pipeline.ops.begin(args.run_id)
        if args.operation == "show":
            return pipeline.ops.get(args.run_id)
        # Advisory lock proves no worker holds this warehouse; RUNNING remains
        # fail-closed until an operator explicitly invokes this command.
        with pipeline.ops.lock():
            if pipeline.reports.exists(args.run_id):
                raise LakehouseError("A report manifest exists; use publish to verify and finalize instead")
            pipeline.ops.finish(args.run_id, "FAILED")
        return {"run_id": args.run_id, "status": "FAILED"}
    if args.command == "ingest":
        return pipeline.ingest(args.manifest, args.run_id, args.fail_at)
    if args.command == "transform":
        return pipeline.transform(args.run_id)
    if args.command == "publish":
        return pipeline.publish(args.run_id, args.fail_at)
    if args.command == "run":
        run_id = args.run_id or config.run_id or f"manual-{uuid4().hex}"
        print(json.dumps({"run_id": run_id, "message": "Reuse this ID for automatic recovery"}), file=sys.stderr)
        return pipeline.run(args.manifest, run_id, args.fail_at)
    if args.command == "replay":
        locations = pipeline.discover(args.input, args.start_date, args.end_date)
        if not locations:
            return {"status": "NOOP", "manifests": 0}
        run_id = args.run_id or config.run_id or f"replay-{uuid4().hex}"
        print(json.dumps({"run_id": run_id}), file=sys.stderr)
        return pipeline.run(locations, run_id)
    if args.command == "report":
        from shoplake.reports import summarize
        return summarize(pipeline.reports.latest())
    raise LakehouseError("Unsupported command")


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        output = execute(args)
    except Exception as exc:
        # Connection exceptions may embed DSNs, bearer tokens or source payload.
        # Known domain errors deliberately contain no secret values.
        from shoplake.config import ConfigurationError
        from shoplake.contracts import BatchValidationError
        if isinstance(exc, (LakehouseError, ConfigurationError, BatchValidationError)):
            message = str(exc)
        else:
            message = f"{type(exc).__name__}: command failed; inspect service health and configuration"
        print(json.dumps({"error": message, "command": args.command}), file=sys.stderr)
        return 1
    print(json.dumps(output, ensure_ascii=False, default=str, sort_keys=True))
    return 0
