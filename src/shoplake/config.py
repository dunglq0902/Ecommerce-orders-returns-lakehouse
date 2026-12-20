"""Typed application settings; no file access or connections at import time."""

import os
import re
from collections.abc import Mapping
from ipaddress import IPv6Address
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

from pydantic import (
    AnyHttpUrl,
    BaseModel,
    ConfigDict,
    Field,
    PostgresDsn,
    SecretStr,
    StringConstraints,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

NonEmpty = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Identifier = Annotated[NonEmpty, StringConstraints(pattern=r"^[a-z][a-z0-9_]*$")]


class ConfigurationError(ValueError):
    """Configuration is unusable; the message never includes input values."""


class Config(BaseModel):
    """Settings read from the application environment or an explicit file."""

    model_config = ConfigDict(
        alias_generator=str.upper,
        extra="forbid",
        frozen=True,
        hide_input_in_errors=True,
    )

    environment: NonEmpty
    schema_prefix: Identifier
    warehouse_id: UUID
    shoplake_dataset_id: NonEmpty | None = None
    shoplake_read_dsn: SecretStr | None = None
    shoplake_ack_dir: Path | None = None

    s3_endpoint_url: AnyHttpUrl
    s3_region: NonEmpty
    s3_access_key_id: SecretStr
    s3_secret_access_key: SecretStr
    s3_addressing_style: Literal["path"]
    s3_raw_bucket: NonEmpty
    s3_lakehouse_bucket: NonEmpty
    s3_reports_bucket: NonEmpty

    catalog_uri: AnyHttpUrl
    catalog_warehouse: NonEmpty = "shoplake"
    catalog_token: SecretStr | None = None
    catalog_credential: SecretStr | None = None

    trino_host: NonEmpty
    trino_port: Annotated[int, Field(strict=True, ge=1, le=65535)]
    trino_http_scheme: Literal["http", "https"]
    trino_catalog: Identifier
    trino_schema: Identifier
    trino_user: NonEmpty
    trino_password: SecretStr | None = None

    ops_postgres_dsn: SecretStr
    dbt_target: NonEmpty
    dbt_profiles_dir: Path

    @field_validator("shoplake_dataset_id", "shoplake_read_dsn", "shoplake_ack_dir",
                     "catalog_token", "catalog_credential", "trino_password", mode="before")
    @classmethod
    def blank_optional(cls, value: object) -> object:
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("s3_access_key_id", "s3_secret_access_key", "ops_postgres_dsn")
    @classmethod
    def nonblank_secret(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("s3_endpoint_url", "catalog_uri")
    @classmethod
    def endpoint_without_credentials(cls, value: AnyHttpUrl) -> AnyHttpUrl:
        if any(part is not None for part in (value.username, value.password, value.query, value.fragment)):
            raise ValueError("endpoint must not contain credentials, query or fragment")
        return value

    @field_validator("catalog_credential")
    @classmethod
    def one_catalog_auth(
        cls, value: SecretStr | None, info: ValidationInfo
    ) -> SecretStr | None:
        if value is not None and info.data.get("catalog_token") is not None:
            raise ValueError("choose CATALOG_TOKEN or CATALOG_CREDENTIAL")
        return value

    @field_validator("trino_port", mode="before")
    @classmethod
    def decimal_port(cls, value: object) -> object:
        if isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
            return int(value)
        return value

    @field_validator("trino_host")
    @classmethod
    def host_only(cls, value: str) -> str:
        if any(character in value for character in "/@?#") or any(c.isspace() for c in value):
            raise ValueError("must be a hostname or IP, without scheme or credentials")
        if ":" in value:
            # Allow IPv6 literals while rejecting host:port pairs.
            IPv6Address(value)
        return value

    @field_validator("ops_postgres_dsn", "shoplake_read_dsn")
    @classmethod
    def postgres_uri(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        try:
            parsed = TypeAdapter(PostgresDsn).validate_python(value.get_secret_value())
        except ValidationError:
            raise ValueError("must be a PostgreSQL URI") from None
        if parsed.scheme not in {"postgres", "postgresql"} or not parsed.path or parsed.path == "/":
            raise ValueError("must be a PostgreSQL URI with a database")
        return value

    @field_validator("dbt_profiles_dir", mode="before")
    @classmethod
    def nonblank_path(cls, value: object) -> object:
        if isinstance(value, str):
            if not value.strip():
                raise ValueError("must not be blank")
            return value.strip()
        return value

    @model_validator(mode="after")
    def production_transport(self):
        if self.trino_password and self.trino_http_scheme != "https":
            raise ValueError("Trino password authentication requires HTTPS")
        if self.environment.lower() in {"prod", "production"}:
            if (self.s3_endpoint_url.scheme != "https" or self.catalog_uri.scheme != "https"
                    or self.trino_http_scheme != "https"):
                raise ValueError("Production services require TLS")
            if not (self.catalog_token or self.catalog_credential) or not self.trino_password:
                raise ValueError("Production catalog and Trino require authentication")
            query = parse_qs(urlsplit(self.ops_postgres_dsn.get_secret_value()).query)
            if query.get("sslmode") != ["verify-full"]:
                raise ValueError("Production PostgreSQL requires sslmode=verify-full")
            if self.dbt_target != "prod":
                raise ValueError("Production requires the authenticated dbt target")
        return self


def _read_env_file(path: str | Path) -> dict[str, str]:
    """Read the documented literal KEY=value subset, without evaluating it."""
    try:
        content = Path(path).read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError):
        raise ConfigurationError("ENV_FILE: cannot read a UTF-8 configuration file") from None

    values: dict[str, str] = {}
    for number, raw in enumerate(content.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not separator or not re.fullmatch(r"[A-Z][A-Z0-9_]*", key):
            raise ConfigurationError(f"ENV_FILE line {number}: expected KEY=value")
        if key in values:
            raise ConfigurationError(f"ENV_FILE line {number}: duplicate key")
        if value.startswith(("'", '"')):
            if len(value) < 2 or value[-1] != value[0]:
                raise ConfigurationError(f"ENV_FILE line {number}: unmatched quotes")
            value = value[1:-1]
        values[key] = value
    return values


def _settings(source: Mapping[str, str]) -> dict[str, str]:
    """Resolve aliases independently within each layer, preserving empty overrides."""
    names = {field.alias for field in Config.model_fields.values()}
    settings = {key: source[key] for key in names if key in source}
    for suffix in ("DATASET_ID", "READ_DSN", "ACK_DIR"):
        current, legacy = f"SHOPLAKE_{suffix}", f"SHOPLAKE_V2_{suffix}"
        if legacy not in source:
            continue
        value = settings.get(current, "")
        old = source[legacy]
        if value.strip() and old.strip() and value != old:
            raise ConfigurationError(f"Conflicting settings: {current} and {legacy}")
        if not value.strip():
            settings[current] = old
    return settings


def load_config(
    *, environ: Mapping[str, str] | None = None, env_file: str | Path | None = None
) -> Config:
    """Load an explicit file, then override with environ (os.environ by default).

    Unknown environment variables are ignored. No values are logged, no network
    calls are made, and neither the supplied mapping nor os.environ is modified.
    """
    selected = _settings(_read_env_file(env_file)) if env_file is not None else {}
    selected.update(_settings(os.environ if environ is None else environ))
    try:
        return Config.model_validate(selected)
    except ValidationError as exc:
        # Never forward Pydantic's input/ctx or raw validation message: either
        # can contain a credential, even when entered in the wrong field.
        problems = []
        for error in exc.errors(include_input=False, include_context=False, include_url=False):
            name = str(error["loc"][0]) if error["loc"] else "PRODUCTION_POLICY"
            reason = "required" if error["type"] == "missing" else "invalid type or value"
            problems.append(f"{name}: {reason}")
        message = "Invalid configuration: " + "; ".join(problems)
    # Raise outside the handler so the public exception retains no raw cause.
    raise ConfigurationError(message)
