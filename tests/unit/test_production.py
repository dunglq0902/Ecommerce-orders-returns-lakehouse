from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from shoplake.config import ConfigurationError, load_config
from shoplake.contracts import Manifest
from shoplake.errors import LakehouseError
from shoplake.monitoring import assess_runs, prometheus
from shoplake.object_store import ObjectStore

ROOT = Path(__file__).resolve().parents[2]


def production_env():
    from shoplake.config import _read_env_file
    return {**_read_env_file(ROOT / ".env.example"),
            "ENVIRONMENT": "production", "DBT_TARGET": "prod",
            "WAREHOUSE_ID": "00000000-0000-4000-8000-000000000001",
            "S3_ENDPOINT_URL": "https://s3.example.com", "CATALOG_URI": "https://catalog.example.com/catalog",
            "CATALOG_TOKEN": "test-only-token", "TRINO_HTTP_SCHEME": "https",
            "TRINO_PASSWORD": "test-only-password",
            "OPS_POSTGRES_DSN": "postgresql://user:test-only-password@db.example.com/ops?sslmode=verify-full"}


@pytest.mark.parametrize("key,value", [
    ("S3_ENDPOINT_URL", "http://s3.example.com"), ("CATALOG_URI", "http://catalog.example.com"),
    ("TRINO_HTTP_SCHEME", "http"), ("TRINO_PASSWORD", ""), ("CATALOG_TOKEN", ""),
    ("OPS_POSTGRES_DSN", "postgresql://user:test-only-password@db.example.com/ops?sslmode=require"),
    ("DBT_TARGET", "dev")])
def test_production_rejects_insecure_runtime_without_leaking_values(key, value):
    env = production_env()
    assert load_config(environ=env).environment == "production"
    env[key] = value
    with pytest.raises(ConfigurationError) as caught:
        load_config(environ=env)
    assert "test-only" not in str(caught.value)


def test_stale_failed_missing_and_stalled_runs_fail_health():
    now = datetime(2026, 10, 22, tzinfo=timezone.utc)
    old = {"run_id": "old", "status": "SUCCEEDED", "started_at": now-timedelta(days=4), "finished_at": now-timedelta(days=3)}
    assert not assess_runs([], now, 86400)["fresh"]
    assert not assess_runs([old], now, 86400)["fresh"]
    fresh = {**old, "finished_at": now-timedelta(hours=1)}
    stalled = {"run_id": "stalled", "status": "RUNNING", "started_at": now-timedelta(hours=5), "finished_at": None}
    state = assess_runs([fresh, stalled], now, 86400)
    assert state["fresh"] and not state["writer_not_stalled"]
    assert not assess_runs([fresh, {**stalled, "status": "FAILED"}], now, 86400)["latest_run_ok"]
    assert 'shoplake_check{schema="prod",check="fresh"} 0' in prometheus(
        {"healthy": False, "checks": {"fresh": False}, "metrics": {}}, "prod")


def test_oversized_s3_object_rejected_without_reading_body():
    store = object.__new__(ObjectStore)
    store.client = Mock()
    body = Mock()
    store.client.get_object.return_value = {"ContentLength": 100, "Body": body}
    with pytest.raises(LakehouseError, match="size limit"):
        store.bounded_get("raw", "oversize", 10)
    body.read.assert_not_called()
    body.close.assert_called_once()


def test_manifest_count_is_bounded():
    manifest = json.loads((ROOT / "fixtures/tiny/B01.manifest.json").read_bytes())
    manifest["row_count"] = 25001
    with pytest.raises(ValueError):
        Manifest.model_validate(manifest)


def test_production_dbt_requires_certificate_validation():
    yaml = pytest.importorskip("yaml")
    profile = yaml.safe_load((ROOT / "dbt/profiles.yml.example").read_text())["shoplake"]["outputs"]["prod"]
    assert profile["http_scheme"] == "https"
    assert profile["method"] == "ldap"
    assert profile["cert"] is True


def deployment_spec():
    spec = json.loads((ROOT / "infra/production/deployment.example.json").read_text())
    spec["image"] = "registry.example.com/shoplake@sha256:" + "1" * 64
    spec["settings"]["WAREHOUSE_ID"] = "00000000-0000-4000-8000-000000000001"
    return spec


def renderer():
    spec = importlib.util.spec_from_file_location("production_renderer", ROOT / "infra/scripts/production.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.render


def test_production_bundle_is_suspended_restricted_and_secret_free():
    bundle = renderer()(deployment_spec())
    cron = next(r for r in bundle["items"] if r["kind"] == "CronJob")
    assert cron["spec"]["suspend"] and cron["spec"]["concurrencyPolicy"] == "Forbid"
    pod = cron["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    assert not pod["automountServiceAccountToken"]
    assert pod["containers"][0]["securityContext"]["readOnlyRootFilesystem"]
    assert "--run-id" in pod["containers"][0]["args"]
    assert not any(r["kind"] == "Secret" for r in bundle["items"])
    assert "validation-only" not in json.dumps(bundle)


@pytest.mark.parametrize("change", ["tag", "secret", "egress", "lab", "transport"])
def test_invalid_deployments_fail_before_rendering(change):
    spec = deployment_spec()
    if change == "tag": spec["image"] = "registry.example.com/shoplake:latest"
    if change == "secret": spec["settings"]["TRINO_PASSWORD"] = "must-not-render"
    if change == "egress": spec["egress_cidrs"] = ["0.0.0.0/0"]
    if change == "lab": spec["namespace"] = "shoplake"
    if change == "transport": spec["settings"]["TRINO_HTTP_SCHEME"] = "http"
    with pytest.raises(ValueError):
        renderer()(spec)
