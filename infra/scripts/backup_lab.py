"""Consistent offline copy of the k3d lakehouse, with checksum verification.

Holds the warehouse writer lock. Captures catalog/ops SQL dumps and all three
application buckets. Airflow history, credentials and live source producers are
outside this backup. Stop producers first. Output must be a new private folder.
"""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import re
from datetime import datetime, timezone

from shoplake.config import load_config
from shoplake.object_store import ObjectStore
from shoplake.ops import Ops
from shoplake.v2_runtime import _writer_lock


LATEST_V2 = """SELECT dataset_id, source_checkpoint, manifest_hash
    FROM shoplake_v2.latest_publications ORDER BY dataset_id"""


def inventory(store, buckets):
    result = []
    for bucket in buckets:
        for page in store.client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for item in page.get("Contents", []):
                result.append({"bucket": bucket, "key": item["Key"], "bytes": item["Size"], "etag": item["ETag"]})
    return sorted(result, key=lambda r: (r["bucket"], r["key"]))


def verify(folder):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    names = [entry["file"] for entry in manifest["files"]]
    if len(set(names)) != len(names) or not {"catalog.dump", "ops.dump"} <= set(names):
        raise ValueError("Backup manifest must contain each database dump exactly once")
    for entry in manifest["files"]:
        path = (folder / entry["file"]).resolve()
        if not path.is_relative_to(folder.resolve()):
            raise ValueError("Backup entry escapes directory")
        digest, size = sha256(), 0
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
                size += len(chunk)
        if size != entry["bytes"] or digest.hexdigest() != entry["sha256"]:
            raise ValueError("Backup checksum or size mismatch")
    return {"verified": True, "files": len(manifest["files"]), "bytes": sum(f["bytes"] for f in manifest["files"])}


def kubectl_args(kubeconfig):
    args = ["kubectl", "--context", "k3d-shoplake", "-n", "shoplake"]
    if kubeconfig:
        args.extend(["--kubeconfig", str(kubeconfig)])
    return args


def backup(config, kubeconfig, output, include_v2=False):
    store, ops = ObjectStore(config), Ops(config)
    output.mkdir(parents=True, exist_ok=False)
    buckets = [config.s3_raw_bucket, config.s3_lakehouse_bucket, config.s3_reports_bucket]
    command = [*kubectl_args(kubeconfig), "exec", "deployment/postgres", "--"]
    files = []
    with ExitStack() as locks:
        locks.enter_context(ops.lock())
        v2_publications = None
        if include_v2:
            db = locks.enter_context(ops.connect())
            warehouse = str(config.warehouse_id)
            _writer_lock(db, warehouse)
            if db.execute("SELECT 1 FROM shoplake_v2.writer_ownership WHERE warehouse_key = %s", (warehouse,)).fetchone():
                raise ValueError("Recover or stop the active V2 writer before backup")
            if db.execute("""SELECT 1 FROM shoplake_v2.pipeline_runs
                WHERE warehouse_key = %s AND stage <> 'PUBLISHED'""", (warehouse,)).fetchone():
                raise ValueError("Complete the unfinished V2 publication before backup")
            v2_publications = [list(row.values()) for row in db.execute(LATEST_V2)]
        with ops.connect() as db:
            has_v1 = db.execute("SELECT to_regclass('ops.pipeline_runs') IS NOT NULL AS ready").fetchone()["ready"]
            if (has_v1 or not include_v2) and db.execute(
                "SELECT count(*) n FROM ops.pipeline_runs WHERE status='RUNNING'"
            ).fetchone()["n"]:
                raise ValueError("Wait for every RUNNING owner to finish before backup")
            ops_database = db.info.dbname
        before = inventory(store, buckets)
        for name, database in (("catalog", "catalog"), ("ops", ops_database)):
            path = output / (name + ".dump")
            with path.open("xb") as stream:
                subprocess.run([*command, "pg_dump", "-U", "postgres", "-Fc", database], stdout=stream,
                               stderr=subprocess.PIPE, check=True)
            with path.open("rb") as stream:
                checksum = sha256()
                while chunk := stream.read(1024 * 1024):
                    checksum.update(chunk)
            files.append({"file": path.name, "database": database, "bytes": path.stat().st_size, "sha256": checksum.hexdigest()})
        for index, entry in enumerate(before):
            path = output / f"object-{index:08d}.bin"
            response = store.client.get_object(Bucket=entry["bucket"], Key=entry["key"], IfMatch=entry["etag"])
            digest, size = sha256(), 0
            try:
                with path.open("xb") as stream:
                    for chunk in response["Body"].iter_chunks(chunk_size=1024 * 1024):
                        stream.write(chunk)
                        digest.update(chunk)
                        size += len(chunk)
            finally:
                response["Body"].close()
            if size != entry["bytes"]:
                raise ValueError("Object changed during backup")
            files.append({**entry, "file": path.name, "sha256": digest.hexdigest()})
        if inventory(store, buckets) != before:
            raise ValueError("Bucket inventory changed during backup; stop external producers")
        manifest = {"created_at": datetime.now(timezone.utc).isoformat(), "warehouse_id": str(config.warehouse_id),
                    "scope": "catalog, ops and application buckets; excludes credentials and Airflow history", "files": files}
        if v2_publications is not None:
            manifest["v2_publications"] = v2_publications
        (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return verify(output)


def restore_drill(folder, kubeconfig, prefix):
    """Restore SQL dumps into NEW databases; verify every backed-up object.

    Does not repoint services or restore buckets. This is a bounded component
    recovery drill, not a claim that full infrastructure failover was tested.
    """
    if not re.fullmatch(r"restore_[a-z0-9_]{1,40}", prefix):
        raise ValueError("Use an isolated restore_ database prefix")
    result = verify(folder)
    manifest = json.loads((folder / "manifest.json").read_bytes())
    base = [*kubectl_args(kubeconfig), "exec"]
    restored = []
    for name in ("catalog", "ops"):
        database = prefix + "_" + name
        subprocess.run([*base, "deployment/postgres", "--", "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1",
                        "-c", 'CREATE DATABASE "' + database + '"'], check=True, capture_output=True)
        with (folder / (name + ".dump")).open("rb") as stream:
            subprocess.run([*base, "-i", "deployment/postgres", "--", "pg_restore", "-U", "postgres",
                            "--exit-on-error", "--no-owner", "--no-acl", "-d", database],
                           stdin=stream, check=True, capture_output=True)
        restored.append(database)
    if "v2_publications" in manifest:
        rows = subprocess.run([*base, "deployment/postgres", "--", "psql", "-U", "postgres", "-d", restored[1],
                               "-v", "ON_ERROR_STOP=1", "-At", "-c",
                               f"SELECT json_build_array(dataset_id, source_checkpoint, manifest_hash) FROM ({LATEST_V2}) published"],
                              capture_output=True, text=True, check=True).stdout.splitlines()
        if [json.loads(row) for row in rows] != manifest["v2_publications"]:
            raise ValueError("Restored V2 publication checkpoints or hashes differ")
        result["verified_v2_publications"] = len(rows)
    return {**result, "restored_databases": restored, "scope": "SQL database restore and all object checksum verification; no service failover"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["create", "verify", "restore-drill"])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, default=Path("infra/.runtime/host.env"))
    parser.add_argument("--kubeconfig", type=Path, help="Override the kubeconfig containing k3d-shoplake")
    parser.add_argument("--restore-prefix", default="restore_shoplake")
    parser.add_argument("--include-v2", action="store_true", help="Fence V2 writers and record publication pointers")
    args = parser.parse_args()
    try:
        if args.operation == "verify":
            result = verify(args.output)
        elif args.operation == "restore-drill":
            result = restore_drill(args.output, args.kubeconfig, args.restore_prefix)
        else:
            result = backup(load_config(env_file=args.env_file), args.kubeconfig, args.output, args.include_v2)
    except Exception as exc:
        print(json.dumps({"passed": False, "error_type": type(exc).__name__}))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
