from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from shoplake.contracts import (
    BatchValidationError, Event, Manifest, validate_batch, validate_batch_bytes,
)
from shoplake.hashing import canonical_bytes, canonical_hash, sha256_bytes


FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"


@pytest.fixture
def event_data():
    return json.loads((FIXTURES / "tiny" / "B01.jsonl").read_text(encoding="utf-8").splitlines()[5])


def batch_bytes(events):
    data = b"".join(canonical_bytes(event) + b"\n" for event in events)
    return manifest_bytes(data, len(events)), data


def manifest_bytes(data, count=1, **overrides):
    manifest = {
        "batch_id": "TEST", "file_name": "events.jsonl", "checksum": sha256_bytes(data),
        "row_count": count, "received_at": "2026-09-10T00:00:00Z",
        "source_system": "synthetic_shop", **overrides,
    }
    return canonical_bytes(manifest)


@pytest.mark.parametrize("field,value", [
    ("source_version", 0), ("source_version", -1), ("source_version", True),
    ("source_version", 1.0), ("source_version", "1"),
    ("schema_version", 2), ("schema_version", True), ("schema_version", "1"),
    ("entity_type", "customer"), ("entity_id", "wrong"), ("event_id", ""),
    ("occurred_at", "2026-09-01T12:00:00"), ("occurred_at", 1788235200),
])
def test_event_rejects_invalid_envelope(event_data, field, value):
    event_data[field] = value
    with pytest.raises(ValidationError):
        Event.model_validate(event_data)


@pytest.mark.parametrize("field,value", [
    ("quantity", 0), ("quantity", -1), ("quantity", True),
    ("quantity", 1.5), ("quantity", "2"), ("unit_price_vnd", 100000.5),
    ("unit_price_vnd", 100000.0), ("unit_price_vnd", True),
    ("line_amount_vnd", 199999), ("line_amount_vnd", 2**63),
    ("created_at", "2026-09-01T02:00:00"), ("deleted_at", "bad-time"),
    ("source_system", "other"),
])
def test_strict_full_state_payload(event_data, field, value):
    event_data["payload"][field] = value
    with pytest.raises(ValidationError):
        Event.model_validate(event_data)


def test_full_state_requires_nullable_fields_too(event_data):
    del event_data["payload"]["deleted_at"]
    with pytest.raises(ValidationError, match="deleted_at"):
        Event.model_validate(event_data)


def test_extra_payload_and_envelope_fields_rejected(event_data):
    event_data["payload"]["unexpected"] = 1
    with pytest.raises(ValidationError):
        Event.model_validate(event_data)
    del event_data["payload"]["unexpected"]
    event_data["unexpected"] = 1
    with pytest.raises(ValidationError):
        Event.model_validate(event_data)


def test_canonical_hash_ignores_key_order_event_id_and_equivalent_offsets(event_data):
    first = Event.model_validate(event_data)
    reordered = deepcopy(event_data)
    reordered["event_id"] = "alias"
    reordered["occurred_at"] = "2026-09-01T09:00:00+07:00"
    reordered["payload"] = dict(reversed(list(reordered["payload"].items())))
    reordered["payload"]["created_at"] = "2026-09-01T09:00:00.000000+07:00"
    second = Event.model_validate(reordered)
    assert first.payload_hash == second.payload_hash
    assert first.payload_json == second.payload_json
    assert first.occurred_at == datetime(2026, 9, 1, 2, tzinfo=timezone.utc)
    reordered["source_version"] = 2
    assert Event.model_validate(reordered).payload_hash != first.payload_hash


def test_hash_is_byte_sensitive_but_canonical_json_is_order_insensitive():
    assert canonical_hash({"a": 1, "b": 2}) == canonical_hash({"b": 2, "a": 1})
    assert sha256_bytes(b"abc\n") != sha256_bytes(b"abc")


def test_order_completed_timestamp_rule():
    original = validate_batch(FIXTURES / "tiny" / "B01.manifest.json").events[2].model_dump(mode="json")
    original["payload"]["completed_at"] = None
    with pytest.raises(ValidationError, match="completed_at"):
        Event.model_validate(original)
    original["payload"]["status"] = "pending"
    Event.model_validate(original)
    original["payload"]["status"] = "shipped"
    with pytest.raises(ValidationError):
        Event.model_validate(original)


@pytest.mark.parametrize("status", ["requested", "refunded", "rejected"])
def test_return_allowed_states(status):
    data = validate_batch(FIXTURES / "tiny" / "B03.manifest.json").events[0].model_dump(mode="json")
    data["payload"]["status"] = status
    assert Event.model_validate(data).payload["status"] == status


def test_duplicate_event_id_within_batch_rejected_even_identical(event_data):
    manifest, data = batch_bytes([event_data, event_data])
    with pytest.raises(BatchValidationError, match="line 2.*duplicate event_id"):
        validate_batch_bytes(manifest, data, "test.jsonl")


def test_duplicate_delivery_across_batches_is_valid():
    a = validate_batch(FIXTURES / "tiny" / "B03.manifest.json")
    b = validate_batch(FIXTURES / "edge_cases" / "duplicate_event" / "B04.manifest.json")
    assert a.events[0].payload_hash == b.events[0].payload_hash
    assert a.manifest.batch_id != b.manifest.batch_id


@pytest.mark.parametrize("data,match", [
    (b"", "at least one"), (b"\n", "line 1"), (b"{}\n\n", "line 1"),
    (b"\xff", "UTF-8"), (b'{"event_id":"a","event_id":"b"}\n', "Duplicate JSON key"),
    (b'{"value":NaN}\n', "Nonstandard JSON number"),
])
def test_bad_jsonl(data, match):
    with pytest.raises(BatchValidationError, match=match):
        validate_batch_bytes(manifest_bytes(data), data, "bad.jsonl")


def test_invalid_second_line_has_source_and_physical_line_number(event_data):
    data = canonical_bytes(event_data) + b"\nnot json\n"
    with pytest.raises(BatchValidationError, match=r"bad.jsonl: line 2"):
        validate_batch_bytes(manifest_bytes(data, count=2), data, "bad.jsonl")


def test_checksum_and_count_checked(event_data):
    manifest, data = batch_bytes([event_data])
    with pytest.raises(BatchValidationError, match="checksum mismatch"):
        validate_batch_bytes(manifest, data + b" ")
    with pytest.raises(BatchValidationError, match="row_count mismatch"):
        validate_batch_bytes(manifest_bytes(data, count=2), data)


@pytest.mark.parametrize("file_name", ["../escape.jsonl", "/root.jsonl", "C:/escape.jsonl", "a\\b.jsonl", "https://example.com/data.jsonl"])
def test_manifest_rejects_absolute_or_traversing_paths(file_name):
    with pytest.raises(ValidationError):
        Manifest.model_validate(json.loads(manifest_bytes(b"x", file_name=file_name)))


@pytest.mark.parametrize("field,value", [("row_count", 0), ("row_count", True), ("row_count", "1"), ("received_at", "2026-09-10")])
def test_manifest_types(field, value):
    with pytest.raises(ValidationError):
        Manifest.model_validate(json.loads(manifest_bytes(b"x", **{field: value})))


def test_manifest_sha256_alias():
    values = json.loads(manifest_bytes(b"x"))
    values["sha256"] = values.pop("checksum")
    model = Manifest.model_validate(values)
    assert model.checksum == model.sha256 == sha256_bytes(b"x")


def test_source_metadata_and_original_bytes_preserved():
    path = FIXTURES / "tiny" / "B01.manifest.json"
    batch = validate_batch(path)
    assert batch.manifest_path == path
    assert batch.data_path == path.with_name("B01.jsonl")
    assert batch.source_uri == batch.data_path.as_uri()
    assert batch.data_bytes == batch.data_path.read_bytes()
    assert batch.manifest_bytes == path.read_bytes()
    assert len(batch.events) == 8


def test_missing_file_is_contextual(tmp_path):
    with pytest.raises(BatchValidationError, match="cannot read batch"):
        validate_batch(tmp_path / "missing.manifest.json")
