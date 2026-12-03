"""Small KPO entrypoint: select source manifests by received_at, then ingest."""

import argparse
import json
import sys
from datetime import date

from shoplake.config import ConfigurationError, load_config
from shoplake.contracts import BatchValidationError
from shoplake.errors import LakehouseError
from shoplake.object_store import s3_location
from shoplake.pipeline import Pipeline


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="S3 prefix of source manifests")
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--fail-at", choices=["none", "after_commit"], default="none")
    args = parser.parse_args(argv)
    try:
        s3_location(args.input)
        pipeline = Pipeline(load_config())
        locations = pipeline.discover(args.input, args.start_date, args.end_date)
        if not locations:
            print(json.dumps({"event": "no_batches", "run_id": args.run_id,
                              "start_date": str(args.start_date), "end_date": str(args.end_date)}))
            return 99
        # Manifest selection finishes here; ingest validates every selected payload
        # before any raw/Bronze write. An owner fences the subsequent operation.
        pipeline.ops.init()
        pipeline.ops.begin(args.run_id)
        fault = None if args.fail_at == "none" else args.fail_at
        def committed(batch):
            print(json.dumps({"event": "batch_committed", "run_id": args.run_id, **batch}), flush=True)
        pipeline.ingest(locations, args.run_id, fault, on_batch=committed)
        print(json.dumps({"event": "ingested", "run_id": args.run_id, "batches": len(locations)}))
        return 0
    except Exception as exc:
        message = str(exc) if isinstance(exc, (LakehouseError, ConfigurationError, BatchValidationError)) else (
            f"{type(exc).__name__}: ingestion failed; inspect service health and configuration")
        print(json.dumps({"error": message, "run_id": args.run_id}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
