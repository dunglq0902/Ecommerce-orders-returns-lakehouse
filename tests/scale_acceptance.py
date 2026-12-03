"""Reproducible large-data preparation and read-only runtime verification.

Run with ``python -m tests.scale_acceptance --help``. The oracle uses the
independent Python reference, never production SQL/transformation functions.
Generation and oracle preparation are separate processes to measure their RAM.
"""

import argparse
from decimal import Decimal, ROUND_HALF_EVEN
from hashlib import sha256
import json
from pathlib import Path
import sys
from time import perf_counter


def peak_memory_mib():
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)] + [
                (name, ctypes.c_size_t) for name in (
                    "PeakWorkingSetSize", "WorkingSetSize", "QuotaPeakPagedPoolUsage",
                    "QuotaPagedPoolUsage", "QuotaPeakNonPagedPoolUsage", "QuotaNonPagedPoolUsage",
                    "PagefileUsage", "PeakPagefileUsage",
                )
            ]

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
        psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        if not psapi.GetProcessMemoryInfo(kernel.GetCurrentProcess(), ctypes.byref(counters), counters.cb):
            raise ctypes.WinError(ctypes.get_last_error())
        return round(counters.PeakWorkingSetSize / 2**20, 2)
    import resource
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(value / (2**20 if sys.platform == "darwin" else 1024), 2)


def source_events(directory):
    """Independently check source hashes/counts and stream JSON into the oracle."""
    for path in sorted(directory.glob("*.manifest.json")):
        manifest = json.loads(path.read_bytes())
        data_path = (path.parent / manifest["file_name"]).resolve()
        if not data_path.is_relative_to(path.parent.resolve()):
            raise ValueError("Source path escapes dataset directory")
        checksum, count = sha256(), 0
        with data_path.open("rb") as source:
            for line in source:
                checksum.update(line)
                count += 1
                yield json.loads(line)
        assert checksum.hexdigest() == manifest["checksum"], path.name
        assert count == manifest["row_count"], path.name


def prepare(directory, disk=False):
    if disk:
        from tests.disk_reference import prepare_on_disk
        return prepare_on_disk(directory)
    from tests.reference import evaluate
    expected = evaluate(source_events(directory))
    assert expected.occurrence_count > 0, "Dataset is empty"
    return {
        "dataset": json.loads((directory / "dataset.json").read_bytes()),
        "batches": len(list(directory.glob("*.manifest.json"))),
        "bronze_rows": expected.occurrence_count, "unique_events": expected.event_count,
        "silver_counts": {kind: len(rows) for kind, rows in expected.silver.items()},
        "daily": expected.daily, "product": expected.product,
    }


def assert_reports_match(report, expected):
    for name in ("daily", "product"):
        grain = lambda row: (str(row["order_created_date"]), str(row.get("product_id", "")))
        actual, wanted = sorted(report[name], key=grain), sorted(expected[name], key=grain)
        assert len(actual) == len(wanted), name
        for a, b in zip(actual, wanted, strict=True):
            for field, value in b.items():
                if field.endswith("_rate"):
                    assert (a[field] == "\\N") == (value is None), (name, grain(a), field)
                    if value is not None:
                        # The published CSV contract fixes rates to six decimal
                        # places using half-even rounding. Compare that exact
                        # value, not the unrounded in-memory oracle float.
                        wanted_rate = Decimal(str(value)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN)
                        assert Decimal(a[field]) == wanted_rate, (name, grain(a), field)
                elif isinstance(value, int):
                    assert Decimal(a[field]) == value, (name, grain(a), field)
                else:
                    assert str(a[field]) == str(value), (name, grain(a), field)


def verify(args):
    from shoplake.audit import identifier
    from shoplake.config import load_config
    from shoplake.pipeline import Pipeline, trino_query
    from shoplake.reports import summarize
    prefix = identifier(args.prefix)
    config = load_config(env_file=args.env_file).model_copy(update={
        "schema_prefix": prefix, "trino_schema": f"{prefix}_bronze",
    })
    expected = json.loads(args.expected.read_bytes())
    pipeline = Pipeline(config)
    report = pipeline.reports.latest()
    run_id = report["manifest"]["run_id"]
    assert pipeline.ops.get(run_id)["status"] == "SUCCEEDED"
    bronze = trino_query(config, f'SELECT count(*) n FROM "{prefix}_bronze".events')[0]["n"]
    assert bronze == expected["bronze_rows"], (bronze, expected["bronze_rows"])
    tables = {"product": "products", "order": "orders", "order_item": "order_items", "return": "returns"}
    for kind, suffix in tables.items():
        count = trino_query(config, f'SELECT count(*) n FROM "{prefix}_silver".silver_{suffix}')[0]["n"]
        assert count == expected["silver_counts"][kind], kind
    assert_reports_match(report, expected)
    return {"match": True, "schema_prefix": prefix, "run_id": run_id,
            "bronze_rows": bronze, "silver_counts": expected["silver_counts"],
            "gold_rows": {name: len(report[name]) for name in ("daily", "product")},
            "summary": summarize(report)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate")
    generate.add_argument("--orders", type=int, default=100000)
    generate.add_argument("--days", type=int, default=90)
    generate.add_argument("--seed", type=int, default=42)
    generate.add_argument("--start-date", default="2026-07-01")
    generate.add_argument("--profile", choices=["regression", "enterprise"], default="regression")
    generate.add_argument("--products", type=int, default=500)
    generate.add_argument("--max-batch-rows", type=int, default=20000)
    generate.add_argument("--input", type=Path, required=True, help="Generated dataset directory")
    prepare_parser = commands.add_parser("prepare")
    prepare_parser.add_argument("--input", type=Path, required=True)
    prepare_parser.add_argument("--disk", action="store_true", help="Evaluate independent reference by cohort using SQLite")
    verify_parser = commands.add_parser("verify")
    verify_parser.add_argument("--expected", type=Path, required=True)
    verify_parser.add_argument("--env-file", type=Path, required=True)
    verify_parser.add_argument("--prefix", required=True)
    for command in (generate, prepare_parser, verify_parser):
        command.add_argument("--output", type=Path, required=True, help="Evidence JSON path")
    args = parser.parse_args()
    started = perf_counter()
    if args.command == "generate":
        from shoplake.generator import generate
        paths = generate(args.orders, args.days, args.seed, args.input, args.start_date,
                         profile=args.profile, products=args.products, max_batch_rows=args.max_batch_rows)
        manifests = [json.loads(path.read_bytes()) for path in paths]
        result = {"dataset": json.loads((args.input / "dataset.json").read_bytes()),
                  "batches": len(paths), "bronze_rows": sum(m["row_count"] for m in manifests),
                  "largest_batch_rows": max(m["row_count"] for m in manifests),
                  "source_bytes": sum(path.stat().st_size for path in args.input.glob("*.jsonl"))}
    elif args.command == "prepare":
        result = prepare(args.input, disk=args.disk)
    else:
        result = verify(args)
    result.update(elapsed_seconds=round(perf_counter() - started, 3), peak_process_memory_mib=peak_memory_mib())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k not in {"daily", "product"}}, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
