"""Prepare reproducible local configuration and initialize the lab catalog.

Run from any directory with the ingestion Python environment. Secrets are kept
under infra/.runtime (ignored). Existing .env files are never overwritten.
"""

from __future__ import annotations

import argparse
import json
import secrets
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
INFRA = ROOT / "infra"
RUNTIME = INFRA / ".runtime"


def read_env(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    result = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        if line.strip() and not line.lstrip().startswith("#"):
            key, sep, value = line.partition("=")
            if not sep:
                raise ValueError(f"Invalid environment line in {path.name}")
            result[key.strip()] = value.strip().strip('"').strip("'")
    return result


def write_env(path: Path, values: dict[str, str], *, exclusive: bool = False) -> None:
    # Newlines and interpolation are not allowed in generated literal env files.
    if any("\n" in value or "\r" in value or "$" in value for value in values.values()):
        raise ValueError("Use credentials without newlines or dollar interpolation")
    with path.open("x" if exclusive else "w", encoding="utf-8", newline="\n") as output:
        output.write("".join(f"{key}={value}\n" for key, value in values.items()))


def prepare() -> dict[str, str]:
    RUNTIME.mkdir(parents=True, exist_ok=True)
    existing = read_env(ROOT / ".env")
    secret_file = RUNTIME / "compose.env"
    if secret_file.exists():
        values = read_env(secret_file)
    else:
        values = {name: secrets.token_hex(24) for name in (
            "POSTGRES_PASSWORD", "CATALOG_PASSWORD", "OPS_PASSWORD",
            "AIRFLOW_PASSWORD", "LAKEKEEPER_ENCRYPTION_KEY",
            "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY",
        )}
        for name in ("S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY"):
            if existing.get(name) and not existing[name].startswith("REPLACE_"):
                values[name] = existing[name]
        dsn = existing.get("OPS_POSTGRES_DSN", "")
        if dsn and "REPLACE_" not in dsn:
            from urllib.parse import unquote
            values["OPS_PASSWORD"] = unquote(urlsplit(dsn).password or "")
        write_env(secret_file, values, exclusive=True)
    s3 = {"identities": [{"name": "shoplake",
        "credentials": [{"accessKey": values["S3_ACCESS_KEY_ID"],
                         "secretKey": values["S3_SECRET_ACCESS_KEY"]}],
        "actions": ["Admin", "Read", "Write", "List", "Tagging"]}]}
    (RUNTIME / "s3.json").write_text(json.dumps(s3, indent=2) + "\n", encoding="utf-8")
    state = RUNTIME / "warehouse.json"
    warehouse_id = json.loads(state.read_text())["warehouse-id"] if state.exists() else "00000000-0000-0000-0000-000000000000"
    render_configuration(values, warehouse_id)
    print("Prepared ignored infra/.runtime files. Credentials are not printed.")
    return values


def render_configuration(values: dict[str, str], warehouse_id: str) -> None:
    host = {
        "ENVIRONMENT": "dev", "SCHEMA_PREFIX": "dev", "WAREHOUSE_ID": warehouse_id,
        "RUN_ID": "", "S3_ENDPOINT_URL": "http://127.0.0.1:8333",
        "S3_REGION": "us-east-1", "S3_ACCESS_KEY_ID": values["S3_ACCESS_KEY_ID"],
        "S3_SECRET_ACCESS_KEY": values["S3_SECRET_ACCESS_KEY"],
        "S3_ADDRESSING_STYLE": "path", "S3_RAW_BUCKET": "raw",
        "S3_LAKEHOUSE_BUCKET": "lakehouse", "S3_REPORTS_BUCKET": "reports",
        "CATALOG_URI": "http://127.0.0.1:8181/catalog", "CATALOG_WAREHOUSE": "shoplake",
        "CATALOG_TOKEN": "", "CATALOG_CREDENTIAL": "",
        "TRINO_HOST": "127.0.0.1", "TRINO_PORT": "8080",
        "TRINO_HTTP_SCHEME": "http", "TRINO_CATALOG": "lakehouse",
        "TRINO_SCHEMA": "dev_bronze", "TRINO_USER": "shoplake",
        "OPS_POSTGRES_DSN": f"postgresql://shoplake_ops:{quote(values['OPS_PASSWORD'], safe='')}@127.0.0.1:5432/ops",
        "DBT_TARGET": "dev", "DBT_PROFILES_DIR": "dbt",
    }
    write_env(RUNTIME / "host.env", host)
    container = host | {
        "S3_ENDPOINT_URL": "http://seaweedfs:8333",
        "CATALOG_URI": "http://lakekeeper:8181/catalog", "TRINO_HOST": "trino",
        "OPS_POSTGRES_DSN": host["OPS_POSTGRES_DSN"].replace("@127.0.0.1:", "@postgres:"),
        "DBT_PROFILES_DIR": "/app/dbt",
    }
    write_env(RUNTIME / "container.env", container)
    properties = {
        "connector.name": "iceberg", "iceberg.catalog.type": "rest",
        "iceberg.rest-catalog.uri": "http://lakekeeper:8181/catalog",
        "iceberg.rest-catalog.warehouse": "shoplake",
        "iceberg.rest-catalog.security": "NONE",
        "iceberg.rest-catalog.vended-credentials-enabled": "false",
        "iceberg.rest-catalog.view-endpoints-enabled": "true",
        "iceberg.file-format": "PARQUET", "iceberg.format-version": "2",
        # PyArrow 26's dictionary reader cannot decode this encoding in Trino
        # position-delete file paths; PLAIN keeps PyIceberg reads interoperable.
        "parquet.writer.delta-length-byte-array-encoding-enabled": "false",
        "fs.s3.enabled": "true", "s3.endpoint": "http://seaweedfs:8333",
        "s3.region": "us-east-1", "s3.path-style-access": "true",
        "s3.aws-access-key": values["S3_ACCESS_KEY_ID"],
        "s3.aws-secret-key": values["S3_SECRET_ACCESS_KEY"],
    }
    (RUNTIME / "lakehouse.properties").write_text(
        "".join(f"{key}={value}\n" for key, value in properties.items()), encoding="utf-8")


def request(base: str, path: str, body: dict | None = None):
    encoded = None if body is None else json.dumps(body).encode()
    req = Request(base.rstrip("/") + path, data=encoded, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=30) as response:
        raw = response.read()
        return json.loads(raw) if raw else {}


def initialize(*, catalog_url: str, s3_url: str, storage_endpoint: str) -> None:
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError

    values = prepare()
    client = boto3.client("s3", endpoint_url=s3_url, region_name="us-east-1",
        aws_access_key_id=values["S3_ACCESS_KEY_ID"],
        aws_secret_access_key=values["S3_SECRET_ACCESS_KEY"],
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}))
    for bucket in ("raw", "lakehouse", "reports", "airflow-logs"):
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            client.create_bucket(Bucket=bucket)
    info = request(catalog_url, "/management/v1/info")
    if not info.get("bootstrapped", False):
        request(catalog_url, "/management/v1/bootstrap", {"accept-terms-of-use": True})
    warehouse_list = request(catalog_url, "/management/v1/warehouse?project-id=00000000-0000-0000-0000-000000000000")
    matches = [entry for entry in warehouse_list.get("warehouses", [])
               if entry["name"] == "shoplake"]
    if len(matches) > 1:
        raise RuntimeError("Multiple shoplake warehouses found; select one explicitly")
    if matches:
        warehouse = matches[0]
        profile = warehouse.get("storage-profile", {})
        if profile and (profile.get("bucket") != "lakehouse" or profile.get("endpoint", "").rstrip("/") != storage_endpoint.rstrip("/")):
            raise RuntimeError("Existing warehouse storage profile differs; refusing to reuse")
    else:
        warehouse = request(catalog_url, "/management/v1/warehouse", {
            "warehouse-name": "shoplake",
            "project-id": "00000000-0000-0000-0000-000000000000",
            "storage-profile": {"type": "s3", "bucket": "lakehouse",
                "key-prefix": "warehouse", "endpoint": storage_endpoint,
                "region": "us-east-1", "path-style-access": True,
                "flavor": "s3-compat", "sts-enabled": False, "remote-signing-enabled": False},
            "storage-credential": {"type": "s3", "credential-type": "access-key",
                "access-key-id": values["S3_ACCESS_KEY_ID"],
                "secret-access-key": values["S3_SECRET_ACCESS_KEY"]}})
    warehouse_id = warehouse["warehouse-id"]
    (RUNTIME / "warehouse.json").write_text(json.dumps({"warehouse-id": warehouse_id}) + "\n")
    render_configuration(values, warehouse_id)
    if not (ROOT / ".env").exists():
        write_env(ROOT / ".env", read_env(RUNTIME / "host.env"), exclusive=True)
        print("Created .env for host clients.")
    else:
        print("Preserved existing .env. New settings are in infra/.runtime/host.env.")
    print(f"Warehouse {warehouse_id}; restart Trino to load its generated catalog properties.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "initialize"])
    parser.add_argument("--catalog-url", default="http://127.0.0.1:8181")
    parser.add_argument("--s3-url", default="http://127.0.0.1:8333")
    parser.add_argument("--storage-endpoint", default="http://seaweedfs:8333")
    args = parser.parse_args()
    try:
        if args.action == "prepare":
            prepare()
        else:
            initialize(catalog_url=args.catalog_url, s3_url=args.s3_url, storage_endpoint=args.storage_endpoint)
    except HTTPError as exc:
        # Server bodies and full URLs can contain credentials; show status only.
        print(f"Bootstrap HTTP request failed (status {exc.code}). Inspect service logs.", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"Bootstrap failed ({type(exc).__name__}); no success was recorded.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
