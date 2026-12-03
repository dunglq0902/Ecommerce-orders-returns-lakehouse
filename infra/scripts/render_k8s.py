"""Render local Secret/ConfigMap objects without writing secrets to stdout."""
import base64
import json
import secrets
from urllib.parse import quote

from bootstrap import INFRA, RUNTIME, prepare, read_env


def obj(kind, name, values):
    return {"apiVersion": "v1", "kind": kind,
            "metadata": {"name": name, "namespace": "shoplake"},
            "stringData" if kind == "Secret" else "data": values}


def render():
    values = prepare()
    app = read_env(RUNTIME / "container.env")
    private_keys = {"S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY", "OPS_POSTGRES_DSN", "CATALOG_TOKEN", "CATALOG_CREDENTIAL", "TRINO_PASSWORD"}
    auth_path = RUNTIME / "airflow-auth.json"
    if not auth_path.exists():
        auth_path.write_text(json.dumps({"admin": secrets.token_urlsafe(24)}), encoding="utf-8")
    keys_path = RUNTIME / "airflow2-keys.json"
    if not keys_path.exists():
        keys_path.write_text(json.dumps({
            "fernet-key": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
            "webserver-secret-key": secrets.token_hex(32)}))
    resources = [
        obj("ConfigMap", "shoplake-config", {key: value for key, value in app.items() if key not in private_keys}),
        obj("Secret", "shoplake-secrets", {key: value for key, value in app.items() if key in private_keys}),
        obj("Secret", "platform-secrets", {key: values[key] for key in ("POSTGRES_PASSWORD", "CATALOG_PASSWORD", "OPS_PASSWORD", "AIRFLOW_PASSWORD")}),
        obj("Secret", "seaweed-config", {"s3.json": (RUNTIME / "s3.json").read_text()}),
        obj("ConfigMap", "seaweed-filer", {"filer.toml": (INFRA / "seaweedfs/filer.toml").read_text()}),
        obj("ConfigMap", "postgres-init", {"01-databases.sh": (INFRA / "postgres/init.sh").read_text()}),
        obj("Secret", "lakekeeper-secrets", {
            "LAKEKEEPER__PG_DATABASE_URL_READ": f"postgresql://shoplake_catalog:{quote(values['CATALOG_PASSWORD'], safe='')}@postgres:5432/catalog",
            "LAKEKEEPER__PG_DATABASE_URL_WRITE": f"postgresql://shoplake_catalog:{quote(values['CATALOG_PASSWORD'], safe='')}@postgres:5432/catalog",
            "LAKEKEEPER__PG_ENCRYPTION_KEY": values["LAKEKEEPER_ENCRYPTION_KEY"],
            "LAKEKEEPER__AUTHZ_BACKEND": "allowall", "RUST_LOG": "info"}),
        obj("ConfigMap", "trino-config", {path.name: path.read_text() for path in (INFRA / "trino").iterdir() if path.is_file()}),
        obj("Secret", "trino-catalog", {"lakehouse.properties": (RUNTIME / "lakehouse.properties").read_text()}),
        obj("Secret", "airflow2-metadata", {"connection": f"postgresql://shoplake_airflow:{quote(values['AIRFLOW_PASSWORD'], safe='')}@postgres:5432/airflow2"}),
        obj("Secret", "airflow2-keys", json.loads(keys_path.read_text())),
        obj("Secret", "airflow2-admin", {"password": json.loads(auth_path.read_text())["admin"]}),
        obj("Secret", "airflow-log-connection", {"connection": json.dumps({
            "conn_type": "aws", "login": values["S3_ACCESS_KEY_ID"],
            "password": values["S3_SECRET_ACCESS_KEY"], "extra": {
                "endpoint_url": app["S3_ENDPOINT_URL"], "region_name": app["S3_REGION"],
                "config_kwargs": {"s3": {"addressing_style": "path"}},
            },
        })}),
    ]
    output = RUNTIME / "k8s-config.json"
    output.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": resources}, indent=2) + "\n")
    print("Rendered infra/.runtime/k8s-config.json (contains secrets; do not commit).")


if __name__ == "__main__":
    render()
