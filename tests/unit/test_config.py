"""Configuration contract tests; synthetic credentials and no service access."""

import json
import os
import subprocess
import sys
import traceback
from pathlib import Path
from uuid import UUID

import pytest

from shoplake.config import ConfigurationError, load_config


@pytest.fixture
def valid_env() -> dict[str, str]:
    return {
        "ENVIRONMENT": "dev",
        "SCHEMA_PREFIX": "dev",
        "WAREHOUSE_ID": "00000000-0000-4000-8000-000000000001",
        "SHOPLAKE_DATASET_ID": "",
        "S3_ENDPOINT_URL": "http://127.0.0.1:8333",
        "S3_REGION": "us-east-1",
        "S3_ACCESS_KEY_ID": "test-only-access-key",
        "S3_SECRET_ACCESS_KEY": "test-only-secret-key",
        "S3_ADDRESSING_STYLE": "path",
        "S3_RAW_BUCKET": "raw",
        "S3_LAKEHOUSE_BUCKET": "lakehouse",
        "S3_REPORTS_BUCKET": "reports",
        "CATALOG_URI": "http://127.0.0.1:8181/catalog",
        "CATALOG_TOKEN": "",
        "CATALOG_CREDENTIAL": "",
        "TRINO_HOST": "127.0.0.1",
        "TRINO_PORT": "8080",
        "TRINO_HTTP_SCHEME": "http",
        "TRINO_CATALOG": "lakehouse",
        "TRINO_SCHEMA": "dev_bronze",
        "TRINO_USER": "shoplake",
        "OPS_POSTGRES_DSN": "postgresql://test_user:test-only-db-password@127.0.0.1:5432/ops",
        "DBT_TARGET": "dev",
        "DBT_PROFILES_DIR": "dbt",
    }


def write_env(path: Path, values: dict[str, str]) -> Path:
    path.write_text("\n".join(f"{key}={value}" for key, value in values.items()), encoding="utf-8")
    return path


def test_valid_configuration_is_typed_and_silent(valid_env, capsys):
    config = load_config(environ=valid_env)

    assert config.trino_port == 8080
    assert isinstance(config.warehouse_id, UUID)
    assert config.dbt_profiles_dir == Path("dbt")
    assert config.s3_endpoint_url.host == "127.0.0.1"
    assert config.catalog_uri.path == "/catalog"
    assert config.s3_secret_access_key.get_secret_value() == valid_env["S3_SECRET_ACCESS_KEY"]
    assert config.shoplake_dataset_id is config.catalog_token is config.catalog_credential is None
    assert capsys.readouterr() == ("", "")


def test_missing_s3_endpoint_reports_field(valid_env):
    del valid_env["S3_ENDPOINT_URL"]

    with pytest.raises(ConfigurationError, match="S3_ENDPOINT_URL: required"):
        load_config(environ=valid_env)


@pytest.mark.parametrize("port", ["eighty", "8080.0", "1e3", "", "0", "65536", True, 8080.0])
def test_invalid_port_reports_field(valid_env, port):
    valid_env["TRINO_PORT"] = port

    with pytest.raises(ConfigurationError, match="TRINO_PORT: invalid type or value"):
        load_config(environ=valid_env)


@pytest.mark.parametrize("port", ["1", "65535"])
def test_port_boundaries(valid_env, port):
    valid_env["TRINO_PORT"] = port
    assert load_config(environ=valid_env).trino_port == int(port)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("S3_REGION", "   "),
        ("S3_SECRET_ACCESS_KEY", "   "),
        ("DBT_PROFILES_DIR", "   "),
        ("WAREHOUSE_ID", "not-a-uuid"),
        ("S3_ENDPOINT_URL", "file:///tmp/storage"),
        ("CATALOG_URI", "http://user:test-only-url-password@localhost/catalog"),
        ("CATALOG_URI", "http://localhost/catalog?token=test-only-query-token"),
        ("TRINO_HOST", "localhost:8080"),
        ("S3_ADDRESSING_STYLE", "virtual"),
        ("TRINO_HTTP_SCHEME", "ftp"),
        ("OPS_POSTGRES_DSN", "not-a-dsn-with-test-only-password"),
        ("OPS_POSTGRES_DSN", "postgresql://user:password@localhost"),
    ],
)
def test_invalid_required_types_and_values(valid_env, field, value):
    valid_env[field] = value

    with pytest.raises(ConfigurationError) as caught:
        load_config(environ=valid_env)

    assert field in str(caught.value)
    assert value not in str(caught.value)


def test_optional_auth_missing_or_blank_and_exclusive(valid_env):
    for field in ("SHOPLAKE_DATASET_ID", "CATALOG_TOKEN", "CATALOG_CREDENTIAL"):
        del valid_env[field]
    config = load_config(environ=valid_env)
    assert config.shoplake_dataset_id is config.catalog_token is config.catalog_credential is None

    valid_env.update(SHOPLAKE_DATASET_ID="  ", CATALOG_TOKEN="test-only-token", CATALOG_CREDENTIAL=" ")
    config = load_config(environ=valid_env)
    assert config.shoplake_dataset_id is None and config.catalog_credential is None
    assert config.catalog_token.get_secret_value() == "test-only-token"

    valid_env["CATALOG_CREDENTIAL"] = "test-client:test-only-client-secret"
    with pytest.raises(ConfigurationError, match="CATALOG_CREDENTIAL"):
        load_config(environ=valid_env)


def test_representation_masks_credentials(valid_env):
    valid_env["CATALOG_CREDENTIAL"] = "test-client:test-only-client-secret"
    config = load_config(environ=valid_env)
    rendered = repr(config) + str(config) + config.model_dump_json()

    for field in ("S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY", "CATALOG_CREDENTIAL", "OPS_POSTGRES_DSN"):
        assert valid_env[field] not in rendered
    assert "test-only-db-password" not in rendered


def test_validation_traceback_does_not_leak_input(valid_env):
    sentinel = "DO-NOT-LOG-THIS-SYNTHETIC-SECRET"
    valid_env["TRINO_PORT"] = sentinel
    valid_env["OPS_POSTGRES_DSN"] = f"invalid-dsn-{sentinel}"

    with pytest.raises(ConfigurationError) as caught:
        load_config(environ=valid_env)

    rendered = "".join(traceback.format_exception(caught.value))
    assert sentinel not in rendered
    assert "TRINO_PORT" in rendered and "OPS_POSTGRES_DSN" in rendered
    assert caught.value.__context__ is None
    assert caught.value.__cause__ is None


def test_environment_overrides_file_without_mutating_sources(valid_env, tmp_path):
    path = write_env(tmp_path / ".env", valid_env)
    overrides = {"TRINO_PORT": "8443", "SHOPLAKE_DATASET_ID": "test-dataset", "OTHER_TOOL_KEY": "ignored"}
    snapshot = overrides.copy()
    host_snapshot = dict(os.environ)

    config = load_config(env_file=path, environ=overrides)

    assert config.trino_port == 8443 and config.shoplake_dataset_id == "test-dataset"
    assert overrides == snapshot and dict(os.environ) == host_snapshot
    assert "8443" not in path.read_text(encoding="utf-8")


@pytest.mark.parametrize("field", ["CATALOG_TOKEN", "CATALOG_CREDENTIAL"])
def test_catalog_auth_from_env_file_reaches_java(valid_env, tmp_path, monkeypatch, field):
    from shoplake import runtime

    monkeypatch.delenv("CATALOG_TOKEN", raising=False)
    monkeypatch.delenv("CATALOG_CREDENTIAL", raising=False)
    valid_env[field] = "synthetic-client:synthetic-value"
    config = load_config(env_file=write_env(tmp_path / ".env", valid_env), environ={})
    forwarded = []

    def capture_auth(command, *, env, check):
        forwarded.append((env.get("CATALOG_TOKEN", ""), env.get("CATALOG_CREDENTIAL", "")))

    group = [("batch.jsonl", b"{}", b"{}")]
    monkeypatch.setattr(runtime, "ObjectStore", lambda config: None)
    monkeypatch.setattr(runtime, "_landing_groups", lambda *args: [group])
    monkeypatch.setattr(runtime.subprocess, "run", capture_auth)
    runtime._ingest_landing(config, None, "test", "s3://bucket/prefix/", "cli.jar", 1, 1, None)

    assert forwarded == [(valid_env["CATALOG_TOKEN"], valid_env["CATALOG_CREDENTIAL"])]


def test_empty_override_does_not_fall_back_to_file(valid_env, tmp_path):
    path = write_env(tmp_path / ".env", valid_env)

    with pytest.raises(ConfigurationError, match="S3_ENDPOINT_URL"):
        load_config(env_file=path, environ={"S3_ENDPOINT_URL": ""})


@pytest.mark.parametrize("file_prefix,process_prefix", [
    ("SHOPLAKE_", "SHOPLAKE_V2_"), ("SHOPLAKE_V2_", "SHOPLAKE_"),
])
def test_alias_precedence_and_empty_override(valid_env, tmp_path, file_prefix, process_prefix):
    valid_env[file_prefix + "DATASET_ID"] = "from-file"
    valid_env[file_prefix + "READ_DSN"] = "postgresql://reader@localhost/test"
    valid_env[file_prefix + "ACK_DIR"] = "from-file/acks"
    path = write_env(tmp_path / ".env", valid_env)
    file_config = load_config(env_file=path, environ={})
    assert file_config.shoplake_dataset_id == "from-file"
    assert file_config.shoplake_ack_dir == Path("from-file/acks")
    assert file_config.shoplake_read_dsn.get_secret_value() == valid_env[file_prefix + "READ_DSN"]
    config = load_config(env_file=path, environ={
        process_prefix + "DATASET_ID": "from-process",
        process_prefix + "READ_DSN": "",
        process_prefix + "ACK_DIR": "from-process/acks",
    })
    assert config.shoplake_dataset_id == "from-process"
    assert config.shoplake_ack_dir == Path("from-process/acks")
    assert config.shoplake_read_dsn is None


@pytest.mark.parametrize("suffix", ["DATASET_ID", "READ_DSN", "ACK_DIR"])
def test_alias_conflicts_are_redacted(valid_env, suffix):
    current, legacy = "SHOPLAKE_" + suffix, "SHOPLAKE_V2_" + suffix
    valid_env.update({current: "synthetic-one", legacy: "synthetic-two"})
    with pytest.raises(ConfigurationError) as caught:
        load_config(environ=valid_env)
    assert current in str(caught.value) and legacy in str(caught.value)
    assert "synthetic" not in "".join(traceback.format_exception(caught.value))


def test_matching_aliases_and_invalid_legacy_read_dsn(valid_env):
    valid_env.update(SHOPLAKE_DATASET_ID="tiny", SHOPLAKE_V2_DATASET_ID="tiny",
                     SHOPLAKE_READ_DSN="", SHOPLAKE_V2_READ_DSN="postgresql://reader@localhost/test")
    assert load_config(environ=valid_env).shoplake_read_dsn.get_secret_value() == valid_env["SHOPLAKE_V2_READ_DSN"]
    valid_env["SHOPLAKE_V2_READ_DSN"] = "synthetic-invalid-dsn"
    with pytest.raises(ConfigurationError, match="SHOPLAKE_READ_DSN") as caught:
        load_config(environ=valid_env)
    assert "synthetic" not in str(caught.value)


def test_process_environment_and_explicit_empty_mapping(valid_env, tmp_path, monkeypatch):
    for key, value in valid_env.items():
        monkeypatch.setenv(key, value)
    path = write_env(tmp_path / ".env", {**valid_env, "TRINO_PORT": "8443"})

    assert load_config().trino_port == 8080
    assert load_config(env_file=path).trino_port == 8080
    assert load_config(env_file=path, environ={}).trino_port == 8443
    with pytest.raises(ConfigurationError, match="S3_ENDPOINT_URL: required"):
        load_config(environ={})


def test_file_supports_bom_crlf_quotes_and_literal_secrets(valid_env, tmp_path):
    secret = "  literal#with=equals${NO_EXPANSION}  "
    lines = ["# full-line comment", ""]
    lines.extend(f"{key}={value}" for key, value in valid_env.items() if key != "S3_SECRET_ACCESS_KEY")
    lines.append(f'S3_SECRET_ACCESS_KEY="{secret}"')
    path = tmp_path / ".env"
    path.write_bytes(("\ufeff" + "\r\n".join(lines)).encode("utf-8"))

    assert load_config(env_file=path, environ={}).s3_secret_access_key.get_secret_value() == secret


@pytest.mark.parametrize(
    "text",
    [
        "test-only-malformed-secret-line",
        "TRINO_PORT=8080\nTRINO_PORT=test-only-duplicate-secret",
        'CATALOG_TOKEN="test-only-unclosed-secret',
    ],
)
def test_file_syntax_errors_are_redacted(text, tmp_path):
    path = tmp_path / ".env"
    path.write_text(text, encoding="utf-8")

    with pytest.raises(ConfigurationError) as caught:
        load_config(env_file=path, environ={})

    assert "ENV_FILE line" in str(caught.value)
    assert "test-only" not in "".join(traceback.format_exception(caught.value))


def test_missing_file_and_bad_encoding_are_redacted(tmp_path):
    path = tmp_path / "test-only-private-file-name"
    for payload in (None, b"\xfftest-only-invalid-encoding"):
        if payload is not None:
            path.write_bytes(payload)
        with pytest.raises(ConfigurationError, match="ENV_FILE") as caught:
            load_config(env_file=path, environ={})
        assert "test-only" not in "".join(traceback.format_exception(caught.value))


def test_import_does_not_load_config_and_local_file_is_not_auto_discovered(valid_env, tmp_path, monkeypatch):
    write_env(tmp_path / ".env", valid_env)
    monkeypatch.chdir(tmp_path)
    result = subprocess.run(
        [sys.executable, "-I", "-c", "import shoplake.config; print('imported')"],
        capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0 and result.stdout.strip() == "imported"
    assert result.stderr == ""
    with pytest.raises(ConfigurationError, match="S3_ENDPOINT_URL: required"):
        load_config(environ={})


def test_uncaught_configuration_error_exits_nonzero_without_secrets(valid_env):
    valid_env["TRINO_PORT"] = "test-only-invalid-port-secret"
    code = "import json,sys; from shoplake.config import load_config; load_config(environ=json.load(sys.stdin))"
    result = subprocess.run(
        [sys.executable, "-I", "-c", code], input=json.dumps(valid_env),
        capture_output=True, text=True, check=False,
    )
    assert result.returncode != 0 and result.stdout == ""
    assert "TRINO_PORT" in result.stderr
    assert "test-only" not in result.stderr


def test_repository_example_can_be_read_after_replacing_identity():
    path = Path(__file__).resolve().parents[2] / ".env.example"
    with pytest.raises(ConfigurationError, match="WAREHOUSE_ID"):
        load_config(env_file=path, environ={})
    config = load_config(
        env_file=path,
        environ={"WAREHOUSE_ID": "00000000-0000-4000-8000-000000000001"},
    )
    assert config.s3_raw_bucket == "raw" and config.trino_port == 8080
