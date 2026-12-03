"""Offline checks for deployment wiring; these do not prove running services."""
import ast
import importlib.util
import json
from pathlib import Path
import sys

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


def load_bootstrap():
    spec = importlib.util.spec_from_file_location("platform_bootstrap", ROOT / "infra/scripts/bootstrap.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_prepare_preserves_credentials_and_existing_env(tmp_path, monkeypatch):
    module = load_bootstrap()
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(module, "RUNTIME", tmp_path / "infra/.runtime")
    (tmp_path / ".env").write_text("SCHEMA_PREFIX=custom\nS3_ACCESS_KEY_ID=existing-key\nS3_SECRET_ACCESS_KEY=existing-secret\n")
    before = (tmp_path / ".env").read_bytes()
    first = module.prepare()
    second = module.prepare()
    assert first == second
    assert first["S3_ACCESS_KEY_ID"] == "existing-key"
    assert (tmp_path / ".env").read_bytes() == before
    app = module.read_env(module.RUNTIME / "container.env")
    assert app["S3_ENDPOINT_URL"] == "http://seaweedfs:8333"
    assert "@postgres:5432/ops" in app["OPS_POSTGRES_DSN"]
    assert "s3.path-style-access=true" in (module.RUNTIME / "lakehouse.properties").read_text()


def test_compose_ports_are_local_and_data_survives_down():
    compose = yaml.safe_load((ROOT / "infra/compose.yaml").read_text())
    for service in compose["services"].values():
        for port in service.get("ports", []):
            assert port.startswith("127.0.0.1:")
        assert ":latest" not in service["image"]
    assert {"postgres-data", "seaweed-data"} <= compose["volumes"].keys()
    assert compose["services"]["lakekeeper"]["depends_on"]["migrate"]["condition"] == "service_completed_successfully"


def test_kubernetes_persistence_rbac_and_pinned_images():
    resources = list(yaml.safe_load_all((ROOT / "infra/k8s/platform.yaml").read_text()))
    by_name = {(resource["kind"], resource["metadata"]["name"]): resource for resource in resources}
    for service in ("postgres", "seaweedfs", "lakekeeper", "trino"):
        workload = by_name["Deployment", service]["spec"]
        assert workload["replicas"] == 1
        pod = workload["template"]["spec"]
        for container in pod["containers"] + pod.get("initContainers", []):
            assert container["image"].rsplit(":", 1)[-1] not in {"latest", "nightly"}
            assert container["resources"]["limits"]["memory"]
    assert ("PersistentVolumeClaim", "postgres-data") in by_name
    assert ("PersistentVolumeClaim", "seaweed-data") in by_name
    logs = by_name["PersistentVolumeClaim", "airflow-logs"]["spec"]
    assert logs["accessModes"] == ["ReadWriteOnce"]
    airflow = yaml.safe_load((ROOT / "infra/airflow/values.yaml").read_text())
    assert airflow["logs"]["persistence"]["existingClaim"] == "airflow-logs"
    assert airflow["config"]["logging"]["remote_logging"] == "True"
    assert airflow["config"]["logging"]["remote_base_log_folder"] == "s3://airflow-logs/shoplake"
    assert airflow["secret"][0]["envName"] == "AIRFLOW_CONN_SHOPLAKE_LOGS"
    assert not by_name["ServiceAccount", "shoplake-task"]["automountServiceAccountToken"]
    role = by_name["Role", "shoplake-pod-operator"]
    assert "*" not in json.dumps(role["rules"])
    assert by_name["RoleBinding", "shoplake-pod-operator"]["subjects"][0]["name"] == "shoplake-airflow"


def test_dag_has_failure_fencing_and_no_premature_success():
    path = ROOT / "dags/shoplake_factory.py"
    tree = ast.parse(path.read_text())
    source = path.read_text()
    assert "ingest >> transform >> publish" in source
    assert 'pool="shoplake"' in source
    assert 'skip_on_exit_code=99' in source
    assert '"Pending", "Running", "Unknown"' in source
    assert 'arguments=["ops", "fail", "--run-id", RUN_ID]' in source
    assert "fail >> failed_run()" in source
    assert "ops succeed" not in source
    # The factory may construct Airflow objects but never connects at import time.
    top_level_calls = [node for node in tree.body if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)]
    assert not top_level_calls


def test_bootstrap_rejects_env_interpolation(tmp_path):
    module = load_bootstrap()
    with pytest.raises(ValueError):
        module.write_env(tmp_path / "unsafe.env", {"SECRET": "$(untrusted)"})


def test_initialize_reuses_actual_lakekeeper_list_response(tmp_path, monkeypatch):
    from unittest.mock import Mock
    module = load_bootstrap()
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(module, "RUNTIME", tmp_path / "infra/.runtime")
    monkeypatch.setattr("boto3.client", lambda *args, **kwargs: Mock())
    warehouse_id = "00000000-0000-4000-8000-000000000001"
    def request(base, path, body=None):
        assert body is None, "An existing warehouse must not be created again"
        if path.endswith("/info"):
            return {"bootstrapped": True}
        return {"warehouses": [{
            "name": "shoplake", "warehouse-id": warehouse_id,
            "storage-profile": {"bucket": "lakehouse", "endpoint": "http://seaweedfs:8333/"},
        }]}
    monkeypatch.setattr(module, "request", request)
    module.initialize(catalog_url="http://localhost:8181", s3_url="http://localhost:8333",
                      storage_endpoint="http://seaweedfs:8333")
    values = module.read_env(module.RUNTIME / "host.env")
    assert values["WAREHOUSE_ID"] == warehouse_id
    assert values["CATALOG_WAREHOUSE"] == "shoplake"


def test_render_log_connection_is_secret_and_auth_survives_render(tmp_path, monkeypatch, capsys):
    bootstrap = load_bootstrap()
    monkeypatch.setattr(bootstrap, "ROOT", tmp_path)
    monkeypatch.setattr(bootstrap, "RUNTIME", tmp_path / "infra/.runtime")
    monkeypatch.setitem(sys.modules, "bootstrap", bootstrap)
    spec = importlib.util.spec_from_file_location("render_k8s", ROOT / "infra/scripts/render_k8s.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "read_env", lambda path: {**bootstrap.read_env(path), "TRINO_PASSWORD": "test-only-trino-secret"})
    module.render()
    before = (bootstrap.RUNTIME / "airflow-auth.json").read_bytes()
    module.render()
    assert (bootstrap.RUNTIME / "airflow-auth.json").read_bytes() == before
    resources = json.loads((bootstrap.RUNTIME / "k8s-config.json").read_text())["items"]
    secrets = {item["metadata"]["name"]: item["stringData"] for item in resources if item["kind"] == "Secret"}
    airflow = yaml.safe_load((ROOT / "infra/airflow/values.yaml").read_text())
    assert secrets[airflow["data"]["metadataSecretName"]]["connection"].endswith("@postgres:5432/airflow2")
    assert "webserver-secret-key" in secrets[airflow["webserverSecretKeySecretName"]]
    admin_secret = airflow["createUserJob"]["extraVolumes"][0]["secret"]["secretName"]
    assert secrets[admin_secret]["password"] == json.loads(before)["admin"]
    configmap = next(item for item in resources if item["metadata"]["name"] == "shoplake-config")
    app_secret = next(item for item in resources if item["metadata"]["name"] == "shoplake-secrets")
    assert "TRINO_PASSWORD" not in configmap["data"]
    assert app_secret["stringData"]["TRINO_PASSWORD"] == "test-only-trino-secret"
    secret = next(item for item in resources if item["metadata"]["name"] == "airflow-log-connection")
    assert secret["kind"] == "Secret"
    connection = json.loads(secret["stringData"]["connection"])
    assert connection["conn_type"] == "aws"
    assert connection["extra"]["endpoint_url"] == "http://seaweedfs:8333"
    assert connection["extra"]["config_kwargs"]["s3"]["addressing_style"] == "path"
    output = capsys.readouterr().out
    assert connection["login"] not in output
    assert connection["password"] not in output
    assert "test-only-trino-secret" not in output
