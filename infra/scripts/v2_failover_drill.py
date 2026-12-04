"""Prove Tiny V2 failover by restoring a complete backup into a separate Compose stack."""

import argparse
from base64 import b64encode
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
from time import monotonic, sleep
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import bootstrap
from backup_lab import capture, inventory, verify
from shoplake.config import load_config
from shoplake.object_store import ObjectStore
from shoplake.v2_reports import MARTS, current_gold_snapshots, read_v2_report, trino_connection, v2_mart


ROOT = Path(__file__).resolve().parents[2]
DATASET = "shoplake-tiny-v2"
BUCKETS = ("raw", "lakehouse", "reports")
MONEY = "gross_sales_vnd", "refund_amount_vnd", "net_sales_vnd"


class Stack:
    def __init__(self, setup, name):
        self.name = name
        self.setup = setup
        self.command = ["docker", "compose", "--project-name", name, "--env-file",
                        str(setup / ".runtime/compose.env"), "-f", str(setup / "compose.yaml"),
                        "-f", str(setup / "ports.yaml")]

    def run(self, *args, **kwargs):
        return subprocess.run([*self.command, *args], check=True, **kwargs)

    def endpoint(self, service, port):
        result = self.run("port", service, str(port), capture_output=True, text=True).stdout.strip()
        host, _, published = result.rpartition(":")
        if host != "127.0.0.1" or not published.isdecimal():
            raise ValueError(f"Unexpected loopback port binding for {service}")
        return f"http://{host}:{published}"

    def config(self, trino=True):
        values = load_config(environ={}, env_file=self.setup / ".runtime/host.env").model_dump(by_alias=True)
        db_port = self.endpoint("postgres", 5432).rsplit(":", 1)[-1]
        dsn = urlsplit(values["OPS_POSTGRES_DSN"].get_secret_value())
        userinfo = dsn.netloc.rsplit("@", 1)[0]
        values["OPS_POSTGRES_DSN"] = urlunsplit(dsn._replace(netloc=f"{userinfo}@127.0.0.1:{db_port}"))
        values["S3_ENDPOINT_URL"] = self.endpoint("seaweedfs", 8333)
        if trino:
            values["TRINO_PORT"] = int(self.endpoint("trino", 8080).rsplit(":", 1)[-1])
        return load_config(environ=values)

    @contextmanager
    def active(self, services):
        try:
            self.run("up", "-d", "--pull", "never", "--wait", "--wait-timeout", "180", *services)
            yield self
        finally:
            self.run("stop", "--timeout", "10")


def prepare(folder):
    folder.mkdir(parents=True, exist_ok=False)
    setup = folder / "infra"
    for relative in ("compose.yaml", "postgres/init.sh", "seaweedfs/filer.toml", "trino/config.properties",
                     "trino/jvm.config", "trino/node.properties", "trino/healthcheck.sh"):
        destination = setup / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text((ROOT / "infra" / relative).read_text(encoding="utf-8"), encoding="utf-8", newline="\n")
    bindings = {"postgres": 5432, "seaweedfs": 8333, "lakekeeper": 8181, "trino": 8080}
    (setup / "ports.yaml").write_text("services:\n" + "".join(
        f'  {service}:\n    ports: !override ["127.0.0.1::{port}"]\n' for service, port in bindings.items()
    ), encoding="utf-8")
    # Generate a fresh key and S3 credentials in the private drill folder. The
    # destination reuses these because catalog records hold encrypted credentials.
    bootstrap.ROOT, bootstrap.RUNTIME = folder, setup / ".runtime"
    bootstrap.prepare()
    return setup


def wait_s3(store):
    for attempt in range(30):
        try:
            return store.client.list_buckets()["Buckets"]
        except Exception:
            if attempt == 29:
                raise
            sleep(2)


def initialize_source(source):
    wait_s3(ObjectStore(source.config(trino=False)))
    bootstrap.initialize(catalog_url=source.endpoint("lakekeeper", 8181),
                         s3_url=source.endpoint("seaweedfs", 8333), storage_endpoint="http://seaweedfs:8333")
    source.run("up", "-d", "--pull", "never", "--wait", "--wait-timeout", "180", "trino")


def publish_tiny(source, image):
    fixtures = ROOT / "fixtures/v2"
    files = {path.name: b64encode(path.read_bytes()).decode("ascii")
             for pattern in ("*.jsonl", "*.manifest.json", "expected.json") for path in fixtures.glob(pattern)}
    inputs = {"dataset": DATASET, "landing": f"s3://raw/drill/{DATASET}/", "run_prefix": "failover",
              "files": files, "resume_gold": False}
    subprocess.run(["docker", "run", "--rm", "--memory", "1g", "--network", f"{source.name}_default",
                    "--env-file", str(source.setup / ".runtime/container.env"), "--entrypoint", "python",
                    "--mount", f"type=bind,source={ROOT / 'infra/scripts'},target=/drill,readonly", image,
                    "/drill/v2_k3d_publication_smoke.py", "--worker", "--json", json.dumps(inputs)], check=True)


def snapshot_evidence(config):
    report = read_v2_report(config, ObjectStore(config), DATASET, config.ops_postgres_dsn.get_secret_value())
    publication = report["publication"]
    if (publication["run_key"], publication["source_checkpoint"]) != ("failover_refund", 102):
        raise ValueError("Unexpected restored checkpoint or run")
    pins = (publication["daily_snapshot_id"], publication["product_snapshot_id"])
    if not all(pins) or tuple(current_gold_snapshots(config)) != pins:
        raise ValueError("Publication IDs do not match the Iceberg table references")
    with trino_connection(config) as connection:
        cursor = connection.cursor()
        for (kind, table), snapshot in zip(MARTS.items(), pins, strict=True):
            records = cursor.execute(
                f"SELECT {', '.join(MONEY)} FROM {v2_mart(config, table)} FOR VERSION AS OF {snapshot:d} "
                "WHERE dataset_id = ?", [DATASET],
            ).fetchall()
            if records != [[250000, 100000, 150000]]:
                raise ValueError(f"Unexpected pinned Iceberg values for {kind}")
            if len(report[kind]) != 1 or [int(report[kind][0][name]) for name in MONEY] != records[0]:
                raise ValueError(f"Published CSV differs from pinned Iceberg data for {kind}")
        prefix = config.schema_prefix
        bronze = f'"{config.trino_catalog}"."{prefix}_bronze"'
        count, distinct = cursor.execute(f'SELECT count(*), count(DISTINCT event_id) FROM {bronze}.events').fetchone()
        bronze_ids = [row[0] for row in cursor.execute(
            f'SELECT snapshot_id FROM {bronze}."events$snapshots" ORDER BY snapshot_id',
        ).fetchall()]
        if count != 6 or distinct != 6 or len(bronze_ids) != 3:
            raise ValueError("Unexpected Bronze events or snapshots")
    return {"checkpoint": publication["source_checkpoint"], "manifest_sha256": publication["manifest_hash"],
            "daily_snapshot_id": pins[0], "product_snapshot_id": pins[1], "bronze_snapshot_ids": bronze_ids,
            "net_sales_vnd": 150000, "warehouse_id": str(config.warehouse_id)}


def restore_objects(store, folder):
    verify(folder)
    manifest = json.loads((folder / "manifest.json").read_bytes())
    entries = [entry for entry in manifest["files"] if "bucket" in entry]
    expected = {(entry["bucket"], entry["key"]): entry for entry in entries}
    if len(expected) != len(entries) or any(bucket not in BUCKETS for bucket, _ in expected):
        raise ValueError("Invalid or duplicate destination object identity")
    if wait_s3(store):
        raise ValueError("Restore requires an empty destination object store")
    for bucket in BUCKETS:
        store.client.create_bucket(Bucket=bucket)
    for (bucket, key), entry in expected.items():
        with (folder / entry["file"]).open("rb") as stream:
            store.client.put_object(Bucket=bucket, Key=key, Body=stream, IfNoneMatch="*",
                                    ContentType=entry["content_type"], Metadata=entry["metadata"])
        body = store.client.get_object(Bucket=bucket, Key=key)["Body"]
        try:
            actual = sha256()
            while block := body.read(1024 * 1024):
                actual.update(block)
        finally:
            body.close()
        if actual.hexdigest() != entry["sha256"]:
            raise ValueError("Restored object differs from backup bytes")
    actual_sizes = {(entry["bucket"], entry["key"]): entry["bytes"] for entry in inventory(store, BUCKETS)}
    if actual_sizes != {identity: entry["bytes"] for identity, entry in expected.items()}:
        raise ValueError("Restored object inventory differs from backup")
    return len(entries)


def restore_databases(target, folder):
    for db in ("catalog", "ops"):
        with (folder / f"{db}.dump").open("rb") as dump:
            target.run("exec", "-T", "postgres", "pg_restore", "-U", "postgres", "--exit-on-error", "-d", db, stdin=dump)


def drill(folder, worker_image):
    start = monotonic()
    setup = prepare(folder)
    prefix = f"shoplake-drill-{uuid4().hex[:10]}"
    source = Stack(setup, f"{prefix}-source")
    target = Stack(setup, f"{prefix}-restore")
    archive = folder / "archive"
    with source.active(("postgres", "seaweedfs", "lakekeeper")):
        initialize_source(source)
        publish_tiny(source, worker_image)
        config = source.config()
        expected = snapshot_evidence(config)
        archived = capture(config, archive, [*source.command, "exec", "-T", "postgres"])
    source_seconds = monotonic() - start
    # Source is stopped. Docker Compose provisions different networks, containers
    # and named volumes for the restore while preserving Iceberg's service aliases.
    with target.active(("postgres", "seaweedfs")):
        restored_objects = restore_objects(ObjectStore(target.config(trino=False)), archive)
        restore_databases(target, archive)
        target.run("up", "-d", "--pull", "never", "--wait", "--wait-timeout", "180", "trino")
        restored = snapshot_evidence(target.config())
        if restored != expected:
            raise ValueError("Fresh stack does not match the source snapshot and publication evidence")
    elapsed = monotonic() - start
    return {"passed": True, "source_project": source.name, "restored_project": target.name,
            "backup": archived, "restored_objects": restored_objects, "source_seconds": round(source_seconds, 3),
            "restore_seconds": round(elapsed - source_seconds, 3), "publication": restored}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="A new private folder for archive and evidence")
    parser.add_argument("--worker-image", default="shoplake-v2-worker:v2-only-check")
    args = parser.parse_args()
    folder = args.output.resolve()
    result = drill(folder, args.worker_image)
    (folder / "result.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
