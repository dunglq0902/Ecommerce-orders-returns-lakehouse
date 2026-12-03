"""Verify real Bronze row identities and preserved commits after recovery."""
import argparse
import json
from pathlib import Path
from time import perf_counter

from shoplake.audit import identifier
from shoplake.config import load_config
from shoplake.ops import Ops
from shoplake.pipeline import trino_query


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    started = perf_counter()
    prefix = identifier(args.prefix)
    config = load_config(env_file=args.env_file).model_copy(update={"schema_prefix": prefix, "trino_schema": prefix + "_bronze"})
    before = json.loads(args.before.read_bytes())
    wanted = {}
    for path in args.input.glob("*.manifest.json"):
        m = json.loads(path.read_bytes())
        assert m["batch_id"] not in wanted
        wanted[m["batch_id"]] = m
    assert wanted
    with Ops(config).connect() as db:
        rows = db.execute("SELECT batch_id,status,snapshot_id,committed_rows,checksum FROM ops.ingestion_batches WHERE warehouse_id=%s AND schema_prefix=%s",
                          (config.warehouse_id, prefix)).fetchall()
    after = {r["batch_id"]: r for r in rows}
    assert set(after) == set(wanted)
    preserved = 0
    for old in before:
        if old["status"] == "COMMITTED":
            assert after[old["batch_id"]]["snapshot_id"] == old["snapshot_id"], old["batch_id"]
            preserved += 1
    batches = trino_query(config, f'''SELECT batch_id, count(*) n, count(DISTINCT source_row) identities,
        min(source_row) first_row, max(source_row) last_row,
        count(DISTINCT batch_checksum) checksums, min(batch_checksum) checksum
        FROM "{prefix}_bronze".events GROUP BY batch_id''')
    assert {b["batch_id"] for b in batches} == set(wanted)
    for b in batches:
        m, audit = wanted[b["batch_id"]], after[b["batch_id"]]
        assert b["n"] == b["identities"] == b["last_row"] == m["row_count"] == audit["committed_rows"]
        assert b["first_row"] == 1 and b["checksums"] == 1
        assert b["checksum"] == m["checksum"] == audit["checksum"]
        assert audit["status"] == "COMMITTED"
    snapshots = trino_query(config, f'SELECT snapshot_id FROM "{prefix}_bronze"."events$snapshots"')
    assert len(snapshots) == len(wanted)
    assert {s["snapshot_id"] for s in snapshots} == {r["snapshot_id"] for r in rows}
    result = {"passed": True, "schema_prefix": prefix, "batches": len(batches),
              "rows": sum(b["n"] for b in batches), "preserved_committed_snapshot_ids": preserved,
              "snapshots": len(snapshots), "duplicate_batch_row_identities": 0,
              "elapsed_seconds": round(perf_counter() - started, 3)}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
