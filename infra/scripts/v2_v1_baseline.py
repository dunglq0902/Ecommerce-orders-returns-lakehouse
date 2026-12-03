"""Run the frozen v1 tiny benchmark as a uniquely named k3d Job."""

from hashlib import sha256
import json
from pathlib import Path
import platform
import sys
from time import perf_counter


def measure(fn, *args):
    started = perf_counter()
    result = fn(*args)
    return result, round(perf_counter() - started, 3)


def check_equal(label, actual, expected):
    if actual != expected:
        raise RuntimeError(f"{label}: expected {expected!r}, got {actual!r}")


def worker(job_name, repetitions):
    from decimal import Decimal
    from fractions import Fraction
    from importlib.metadata import version

    from shoplake.config import load_config
    from shoplake.pipeline import Pipeline, trino_query
    from shoplake.reports import summarize

    root = Path.cwd() / "fixtures"
    expected = json.loads((root / "expected.json").read_text(encoding="utf-8"))
    manifests = sorted((root / "tiny").glob("*.manifest.json"))
    check_equal("tiny fixture batches", [file.name for file in manifests],
                ["B01.manifest.json", "B02.manifest.json", "B03.manifest.json"])
    checksums = {
        file.name: sha256(file.read_bytes()).hexdigest()
        for file in sorted((root / "tiny").iterdir()) if file.is_file()
    }
    base_config = load_config()
    print(json.dumps({"event": "v1_baseline_start", "profile": "tiny",
                      "generator_seed": None, "source_file_sha256": checksums,
                      "repetitions": repetitions, "python": platform.python_version(),
                      "shoplake": version("shoplake"), "pyiceberg": version("pyiceberg"),
                      "trino_server": trino_query(base_config, "SELECT version() AS version")[0]["version"],
                      "dbt_target": base_config.dbt_target,
                      "dbt_staging": base_config.dbt_staging_materialization}), flush=True)

    for index in range(1, repetitions + 1):
        run_id = f"{job_name}-{index}"
        prefix = run_id.replace("-", "_")
        config = base_config.model_copy(update={
            "schema_prefix": prefix, "trino_schema": f"{prefix}_bronze",
        })
        pipeline = Pipeline(config)
        print(json.dumps({"event": "v1_baseline_run_start", "run_id": run_id,
                          "schema_prefix": prefix}), flush=True)
        started = perf_counter()
        pipeline.ops.init()
        pipeline.ops.begin(run_id)
        batches, ingest = measure(pipeline.ingest, [str(file) for file in manifests], run_id)
        _, transform = measure(pipeline.transform, run_id)
        _, publish = measure(pipeline.publish, run_id)
        elapsed = round(perf_counter() - started, 3)

        report = pipeline.reports.latest()
        summary = summarize(report)
        check_equal("published run", summary["run_id"], run_id)
        check_equal("run status", pipeline.ops.get(run_id)["status"], "SUCCEEDED")
        table = f'"{config.trino_catalog}"."{prefix}_bronze"."events"'
        bronze_rows = trino_query(config, f"SELECT count(*) AS n FROM {table}")[0]["n"]
        fixture = expected["tiny"]["B03"]
        check_equal("Bronze rows", bronze_rows, fixture["bronze_rows"])
        for key, wanted in fixture.items():
            if key.endswith(("_count", "_vnd")):
                check_equal(key, summary[key], wanted)
            elif key.endswith("_rate"):
                check_equal(key, Fraction(Decimal(summary[key])).limit_denominator(), Fraction(wanted))
        product = {
            row["product_id"]: {key: int(row[key]) for key in (
                "gross_sales_vnd", "refund_amount_vnd", "net_sales_vnd",
            )}
            for row in report["product"]
        }
        check_equal("product report", product, expected["product_final"])
        print(json.dumps({"event": "v1_baseline_run_passed", "run_id": run_id,
                          "schema_prefix": prefix, "bronze_rows": bronze_rows,
                          "iceberg_snapshots": [batch["snapshot_id"] for batch in batches],
                          "net_sales_vnd": summary["net_sales_vnd"],
                          "seconds": {"ingest": ingest, "transform": transform,
                                      "publish": publish, "total": elapsed}}), flush=True)


def main():
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repetitions", type=int, default=3)
    if "--worker" in sys.argv[1:]:
        parser.add_argument("--worker", required=True)
        args = parser.parse_args()
        worker(args.worker, args.repetitions)
        return 0
    from v2_k3d_job import add_job_options, launch_job

    add_job_options(parser, default_image="shoplake-dbt:0.2.0")
    args = parser.parse_args()
    if args.repetitions < 1 or args.timeout < 1:
        parser.error("repetitions and timeout must be positive")
    return launch_job(args, "r0-tiny", __file__, ("--repetitions", str(args.repetitions)))


if __name__ == "__main__":
    sys.exit(main())
