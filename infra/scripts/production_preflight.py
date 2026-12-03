"""Read-only production dependency checks. Exit nonzero on any missing guarantee."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from shoplake.bronze import catalog_for
from shoplake.config import load_config
from shoplake.object_store import ObjectStore
from shoplake.ops import Ops
from shoplake.pipeline import trino_query


def check(config):
    if config.environment.lower() not in {"production", "prod"}:
        raise ValueError("Preflight requires the production configuration policy")
    results = {}

    def probe(name, operation):
        try:
            if operation() is False:
                raise ValueError("Required capability missing")
            results[name] = {"passed": True}
        except Exception as exc:
            # Exceptions from clients can contain tokens/URLs/DSNs.
            results[name] = {"passed": False, "error_type": type(exc).__name__}

    def postgres():
        with Ops(config).connect() as db:
            return db.execute("SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()").fetchone()["ssl"]

    def reject_anonymous_catalog():
        try:
            with urlopen(str(config.catalog_uri).rstrip("/") + "/v1/config", timeout=15):
                return False
        except HTTPError as exc:
            return exc.code in {401, 403}

    def reject_anonymous_trino():
        request = Request(f"https://{config.trino_host}:{config.trino_port}/v1/statement",
                          data=b"SELECT 1", headers={"X-Trino-User": "anonymous-preflight", "Content-Type": "text/plain"})
        try:
            with urlopen(request, timeout=15):
                return False
        except HTTPError as exc:
            return exc.code in {401, 403}

    store = ObjectStore(config)
    probe("postgres_tls", postgres)
    probe("trino_authenticated_query", lambda: trino_query(config, "SELECT 1 AS ok") == [{"ok": 1}])
    probe("trino_rejects_anonymous", reject_anonymous_trino)
    probe("catalog_authenticated_warehouse", lambda: catalog_for(config) is not None)
    probe("catalog_rejects_anonymous", reject_anonymous_catalog)
    for name, bucket in (("raw", config.s3_raw_bucket), ("lakehouse", config.s3_lakehouse_bucket), ("reports", config.s3_reports_bucket)):
        probe(name + "_versioning", lambda b=bucket: store.client.get_bucket_versioning(Bucket=b).get("Status") == "Enabled")
        probe(name + "_encryption", lambda b=bucket: bool(store.client.get_bucket_encryption(Bucket=b).get("ServerSideEncryptionConfiguration", {}).get("Rules")))
    return {"checked_at": datetime.now(timezone.utc).isoformat(), "passed": all(c["passed"] for c in results.values()), "checks": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = check(load_config(env_file=args.env_file))
    except Exception as exc:
        result = {"passed": False, "error_type": type(exc).__name__}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
