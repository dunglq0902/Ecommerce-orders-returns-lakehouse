"""Strict full-state source contracts and all-or-nothing JSONL validation.

This module opens no network connections. Historical conflicts, foreign keys,
status transitions and aggregate refund limits belong to premerge/quality checks.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator, AliasChoices, BaseModel, BeforeValidator, ConfigDict, Field,
    StrictInt, StringConstraints, ValidationError, field_serializer,
    field_validator, model_validator,
)

from shoplake.hashing import canonical_hash, canonical_json, sha256_bytes, utc_text


class BatchValidationError(ValueError):
    """A manifest or source line failed validation before ingestion."""


NonEmpty = Annotated[str, StringConstraints(strict=True, min_length=1, pattern=r"\S")]
PositiveInt = Annotated[StrictInt, Field(gt=0, le=9_223_372_036_854_775_807)]
Quantity = Annotated[StrictInt, Field(gt=0, le=2_147_483_647)]


def _timestamp_input(value: Any) -> Any:
    if not isinstance(value, (str, datetime)):
        raise ValueError("Timestamp must be an ISO-8601 string or datetime with timezone")
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("Invalid ISO-8601 timestamp") from exc
    return value


def _utc_timestamp(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must include a timezone")
    return value.astimezone(timezone.utc)


UtcTimestamp = Annotated[datetime, BeforeValidator(_timestamp_input), AfterValidator(_utc_timestamp)]


class SourceModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class EntityPayload(SourceModel):
    created_at: UtcTimestamp
    updated_at: UtcTimestamp
    deleted_at: UtcTimestamp | None
    source_system: Literal["synthetic_shop"]

    @field_serializer("created_at", "updated_at", "deleted_at")
    def serialize_time(self, value: datetime | None) -> str | None:
        return utc_text(value) if value is not None else None

    @model_validator(mode="after")
    def check_chronology(self) -> EntityPayload:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at must not precede created_at")
        if self.deleted_at is not None and not self.created_at <= self.deleted_at <= self.updated_at:
            raise ValueError("deleted_at must be between created_at and updated_at")
        return self


class Product(EntityPayload):
    product_id: NonEmpty
    product_name: NonEmpty
    category: NonEmpty
    list_price_vnd: PositiveInt


class Order(EntityPayload):
    order_id: NonEmpty
    status: Literal["pending", "completed", "cancelled"]
    completed_at: UtcTimestamp | None

    @field_serializer("completed_at")
    def serialize_completed(self, value: datetime | None) -> str | None:
        return utc_text(value) if value is not None else None

    @model_validator(mode="after")
    def check_completion(self) -> Order:
        if (self.status == "completed") != (self.completed_at is not None):
            raise ValueError("completed_at is required only for completed orders")
        if self.completed_at is not None and not self.created_at <= self.completed_at <= self.updated_at:
            raise ValueError("completed_at must be between created_at and updated_at")
        return self


class OrderItem(EntityPayload):
    order_item_id: NonEmpty
    order_id: NonEmpty
    product_id: NonEmpty
    quantity: Quantity
    unit_price_vnd: PositiveInt
    line_amount_vnd: PositiveInt

    @model_validator(mode="after")
    def check_amount(self) -> OrderItem:
        if self.line_amount_vnd != self.quantity * self.unit_price_vnd:
            raise ValueError("line_amount_vnd must equal quantity * unit_price_vnd")
        return self


class Return(EntityPayload):
    return_id: NonEmpty
    order_id: NonEmpty
    order_item_id: NonEmpty
    status: Literal["requested", "refunded", "rejected"]
    return_quantity: Quantity
    refund_amount_vnd: PositiveInt
    returned_at: UtcTimestamp

    @field_serializer("returned_at")
    def serialize_returned(self, value: datetime) -> str:
        return utc_text(value)

    @model_validator(mode="after")
    def check_return_time(self) -> Return:
        if not self.created_at <= self.returned_at <= self.updated_at:
            raise ValueError("returned_at must be between created_at and updated_at")
        return self


PAYLOAD_MODELS: dict[str, type[EntityPayload]] = {
    "product": Product, "order": Order, "order_item": OrderItem, "return": Return,
}
ENTITY_KEYS = {kind: f"{kind}_id" for kind in PAYLOAD_MODELS}


class Event(SourceModel):
    event_id: NonEmpty
    entity_type: Literal["product", "order", "order_item", "return"]
    entity_id: NonEmpty
    source_version: PositiveInt
    schema_version: StrictInt
    occurred_at: UtcTimestamp
    payload: dict[str, Any]

    @field_validator("schema_version")
    @classmethod
    def supported_schema(cls, value: int) -> int:
        if value != 1:
            raise ValueError("Only schema_version 1 is supported")
        return value

    @field_serializer("occurred_at")
    def serialize_occurred(self, value: datetime) -> str:
        return utc_text(value)

    @model_validator(mode="after")
    def full_state_payload(self) -> Event:
        parsed = PAYLOAD_MODELS[self.entity_type].model_validate(self.payload)
        payload = parsed.model_dump(mode="json")
        if payload[ENTITY_KEYS[self.entity_type]] != self.entity_id:
            raise ValueError("entity_id must match the payload primary key")
        object.__setattr__(self, "payload", payload)
        return self

    def canonical_payload(self) -> dict[str, Any]:
        """Content identity excludes event ID and all delivery metadata."""
        return {
            "entity_type": self.entity_type,
            "entity_id": self.entity_id,
            "source_version": self.source_version,
            "schema_version": self.schema_version,
            "occurred_at": utc_text(self.occurred_at),
            "payload": self.payload,
        }

    @property
    def payload_hash(self) -> str:
        return canonical_hash(self.canonical_payload())

    @property
    def payload_json(self) -> str:
        return canonical_json(self.payload)


class Manifest(SourceModel):
    batch_id: Annotated[NonEmpty, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")]
    file_name: NonEmpty
    checksum: Annotated[str, StringConstraints(strict=True, pattern=r"^[0-9a-f]{64}$")] = Field(
        validation_alias=AliasChoices("checksum", "sha256"),
    )
    row_count: Annotated[PositiveInt, Field(le=25_000)]
    received_at: UtcTimestamp
    source_system: Literal["synthetic_shop"]

    @field_validator("file_name")
    @classmethod
    def relative_file_name(cls, value: str) -> str:
        posix, windows = PurePosixPath(value), PureWindowsPath(value)
        if (
            "\\" in value or posix.is_absolute() or windows.is_absolute()
            or windows.drive or ".." in posix.parts or "." == value
            or "://" in value or "\x00" in value or not value.endswith(".jsonl")
        ):
            raise ValueError("file_name must be a relative .jsonl path without traversal")
        return value

    @field_serializer("received_at")
    def serialize_received(self, value: datetime) -> str:
        return utc_text(value)

    @property
    def sha256(self) -> str:
        return self.checksum


@dataclass(frozen=True)
class ValidatedBatch:
    manifest: Manifest
    events: list[Event]
    data_bytes: bytes
    manifest_bytes: bytes
    source_uri: str
    manifest_path: Path | None = None
    data_path: Path | None = None


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise ValueError(f"Nonstandard JSON number: {value}")


def _read_json(raw: str | bytes) -> Any:
    return json.loads(raw, object_pairs_hook=_unique_json_object, parse_constant=_reject_constant)


def parse_manifest(manifest_bytes: bytes, source: str = "manifest") -> Manifest:
    try:
        return Manifest.model_validate(_read_json(manifest_bytes.decode("utf-8")))
    except (UnicodeError, ValueError, ValidationError) as exc:
        raise BatchValidationError(f"{source}: invalid manifest: {exc}") from exc


def validate_batch_bytes(
    manifest_bytes: bytes,
    data_bytes: bytes,
    source_uri: str = "<memory>",
) -> ValidatedBatch:
    """Validate bytes downloaded by a caller; never connect to S3 implicitly."""
    if len(manifest_bytes) > 65536 or len(data_bytes) > 32 * 1024 * 1024:
        raise BatchValidationError("Batch exceeds the 64 KiB manifest / 32 MiB data limit; split upstream")
    manifest = parse_manifest(manifest_bytes)
    actual_checksum = sha256_bytes(data_bytes)
    if actual_checksum != manifest.checksum:
        raise BatchValidationError(f"{source_uri}: checksum mismatch")
    try:
        text = data_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise BatchValidationError(f"{source_uri}: source is not valid UTF-8") from exc
    # split on LF deliberately: source_row is the physical JSONL line number.
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    if not lines:
        raise BatchValidationError(f"{source_uri}: batch must contain at least one event")
    events: list[Event] = []
    event_ids: set[str] = set()
    for line_number, line in enumerate(lines, start=1):
        try:
            event = Event.model_validate(_read_json(line))
            if event.event_id in event_ids:
                raise ValueError(f"duplicate event_id: {event.event_id}")
        except (ValueError, ValidationError) as exc:
            raise BatchValidationError(f"{source_uri}: line {line_number}: {exc}") from exc
        event_ids.add(event.event_id)
        events.append(event)
    if len(events) != manifest.row_count:
        raise BatchValidationError(
            f"{source_uri}: row_count mismatch: expected {manifest.row_count}, got {len(events)}"
        )
    return ValidatedBatch(manifest, events, data_bytes, manifest_bytes, source_uri)


def validate_batch(manifest_path: str | Path) -> ValidatedBatch:
    path = Path(manifest_path).resolve()
    try:
        if path.stat().st_size > 65536:
            raise BatchValidationError("Manifest exceeds 64 KiB")
        manifest_bytes = path.read_bytes()
        manifest = parse_manifest(manifest_bytes, str(path))
        data_path = (path.parent / manifest.file_name).resolve()
        if not data_path.is_relative_to(path.parent):
            raise BatchValidationError(f"{path}: file_name resolves outside manifest directory")
        if data_path.stat().st_size > 32 * 1024 * 1024:
            raise BatchValidationError("Batch exceeds 32 MiB; split upstream")
        with data_path.open("rb") as stream:
            data_bytes = stream.read(32 * 1024 * 1024 + 1)
    except OSError as exc:
        raise BatchValidationError(f"{path}: cannot read batch: {exc}") from exc
    batch = validate_batch_bytes(manifest_bytes, data_bytes, data_path.as_uri())
    return ValidatedBatch(
        batch.manifest, batch.events, data_bytes, manifest_bytes,
        data_path.as_uri(), path, data_path,
    )
