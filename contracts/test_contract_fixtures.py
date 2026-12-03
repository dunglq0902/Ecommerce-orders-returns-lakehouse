"""Source contract regression and independent checks for the tiny example."""

from copy import deepcopy
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from referencing import Registry, Resource
import pytest

from shoplake.contracts import Event, validate_batch
from shoplake.hashing import canonical_json


ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
FIXTURE = ROOT / "fixtures/v2"
CONTENT_KEYS = {
    "entity_id", "entity_type", "occurred_at", "payload", "schema_version", "source_version",
    "dataset_id", "operation", "record_type", "source_system",
}


def read_json(path):
    return json.loads(path.read_bytes())


def read_events(path):
    return [json.loads(line) for line in path.read_bytes().split(b"\n") if line]


def schemas():
    return {
        path: read_json(path)
        for path in (CONTRACTS / "schemas").glob("*/*.schema.json")
    }


@pytest.fixture(scope="module")
def validator():
    documents = schemas()
    registry = Registry().with_resources(
        (schema["$id"], Resource.from_contents(schema))
        for schema in documents.values()
    )

    def for_document(version, name):
        path = CONTRACTS / "schemas" / version / f"{name}.schema.json"
        return Draft202012Validator(documents[path], registry=registry, format_checker=FormatChecker())

    return for_document


def test_schemas_are_valid():
    for document in schemas().values():
        Draft202012Validator.check_schema(document)


@pytest.mark.parametrize("batch_id", ["B01", "B02", "B03"])
def test_v1_contract_matches_existing_tiny_batches(validator, batch_id):
    manifest_path = ROOT / "fixtures/tiny" / f"{batch_id}.manifest.json"
    manifest = read_json(manifest_path)
    validate_batch(manifest_path)
    event_schema = validator("v1", "event")
    manifest_schema = validator("v1", "manifest")

    manifest_schema.validate(manifest)
    legacy_alias = manifest.copy()
    legacy_alias["sha256"] = legacy_alias.pop("checksum")
    manifest_schema.validate(legacy_alias)
    for event in read_events(manifest_path.parent / manifest["file_name"]):
        event_schema.validate(event)


@pytest.mark.parametrize("batch_id", ["S01", "C101", "C102"])
def test_v2_fixture_manifest_and_rows(validator, batch_id):
    manifest = read_json(FIXTURE / f"{batch_id}.manifest.json")
    validator("v2", "manifest").validate(manifest)
    path = FIXTURE / manifest["file_name"]
    assert manifest["checksum"] == sha256(path.read_bytes()).hexdigest()
    rows = read_events(path)
    assert len(rows) == manifest["row_count"]
    for row in rows:
        validator("v2", "event").validate(row)
        for field in ("dataset_id", "record_type", "source_system"):
            assert row[field] == manifest[field]
        assert row["payload"][f"{row['entity_type']}_id"] == row["entity_id"]
        assert row["payload"]["source_system"] == row["source_system"]
    if manifest["record_type"] == "SNAPSHOT":
        first = manifest["first_snapshot_sequence"]
        last = manifest["last_snapshot_sequence"]
        assert all(row["snapshot_id"] == manifest["snapshot_id"] for row in rows)
        assert [row["snapshot_sequence"] for row in rows] == list(range(first, last + 1))
        assert last == manifest["snapshot_row_count"]
    else:
        positions = [row["source_position"] for row in rows]
        assert min(positions) == manifest["first_source_position"]
        assert max(positions) == manifest["last_source_position"]


def test_v2_rejects_mixed_shape_and_bad_bounds(validator):
    snapshot = read_events(FIXTURE / "S01.jsonl")[0]
    cdc = read_events(FIXTURE / "C101.jsonl")[0]
    event_schema = validator("v2", "event")
    manifest_schema = validator("v2", "manifest")
    for invalid in (
        snapshot | {"source_position": 101},
        snapshot | {"transaction_sequence": 1},
        cdc | {"snapshot_id": "H100"},
        cdc | {"dataset_id": "../unsafe"},
        cdc | {"source_position": 9_223_372_036_854_775_808},
        cdc | {"operation": "SNAPSHOT"},
        cdc | {"occurred_at": "2026-09-02T03:00:00.1234567Z"},
    ):
        with pytest.raises(ValidationError):
            event_schema.validate(invalid)

    manifest = read_json(FIXTURE / "C101.manifest.json")
    with pytest.raises(ValidationError):
        manifest_schema.validate(manifest | {"file_name": "../other.jsonl"})
    with pytest.raises(ValidationError):
        manifest_schema.validate(manifest | {"snapshot_high_watermark": 0})


def test_canonical_vectors(validator):
    for vector in read_json(CONTRACTS / "canonical-vectors.json"):
        raw_event = vector["event"]
        version = raw_event["schema_version"]
        validator(f"v{version}", "event").validate(raw_event)
        if version == 1:
            event = Event.model_validate(raw_event)
            content = event.canonical_payload()
            assert event.payload_json == vector["payload_json"]
            assert event.payload_hash == vector["sha256"]
        else:
            content = {key: raw_event[key] for key in CONTENT_KEYS}
            assert canonical_json(raw_event["payload"]) == vector["payload_json"]
        rendered = canonical_json(content)
        assert rendered == vector["content_json"]
        assert sha256(rendered.encode("utf-8")).hexdigest() == vector["sha256"]


def complete_transactions(delivered, checkpoint):
    """Reference walk over the fixture only, independent of PostgreSQL or dbt."""
    while checkpoint + 1 in delivered:
        start = checkpoint + 1
        first = delivered[start]
        end = start + first["transaction_event_count"] - 1
        for sequence, position in enumerate(range(start, end + 1), 1):
            member = delivered.get(position)
            if (
                member is None
                or member["transaction_id"] != first["transaction_id"]
                or member["transaction_event_count"] != first["transaction_event_count"]
                or member["transaction_sequence"] != sequence
            ):
                return checkpoint
        checkpoint = end
    return checkpoint


def test_tiny_gap_and_late_refund():
    fixture = read_json(FIXTURE / "expected.json")
    high_watermark = fixture["snapshot_high_watermark"]
    received_cdc = {}
    customers, products, orders, items = read_events(FIXTURE / "S01.jsonl")
    item = items["payload"]
    assert orders["payload"]["customer_id"] == customers["entity_id"]
    assert item["product_id"] == products["entity_id"]
    assert item["order_id"] == orders["entity_id"]
    gross = item["quantity"] * item["unit_price_vnd"]
    assert gross == item["line_amount_vnd"]

    for step in fixture["delivery_steps"]:
        rows = read_events(FIXTURE / f"{step['batch_id']}.jsonl")
        received_cdc.update(
            (row["source_position"], row) for row in rows if row["record_type"] == "CDC"
        )
        contiguous = complete_transactions(received_cdc, high_watermark)
        assert max(received_cdc, default=None) == step["max_received_position"]
        assert contiguous == step["contiguous_position"] == step["published_checkpoint"]
        applied_changes = [
            row for position, row in received_cdc.items() if position <= contiguous
        ]
        current_return = max(applied_changes, key=lambda row: row["source_version"], default=None)
        refund = 0
        if current_return:
            returned = current_return["payload"]
            assert returned["order_item_id"] == items["entity_id"]
            assert returned["status"] == "refunded"
            assert datetime.fromisoformat(returned["returned_at"]) > datetime.fromisoformat(
                orders["payload"]["created_at"]
            )
            refund = returned["refund_amount_vnd"]
        assert (gross, refund, gross - refund) == (
            step["gross_sales_vnd"], step["refund_amount_vnd"], step["net_sales_vnd"],
        )

    order_date = datetime.fromisoformat(orders["payload"]["created_at"]).astimezone(
        ZoneInfo("Asia/Bangkok")
    ).date()
    assert fixture["affected_group"] == {
        "order_created_date": order_date.isoformat(),
        "product_id": item["product_id"],
    }

    # A received prefix can end inside a transaction even with no transport gap.
    first = received_cdc[101]
    assert complete_transactions({101: first}, high_watermark) == high_watermark
    conflict = deepcopy(received_cdc)
    conflict[102]["transaction_id"] = "OTHER"
    assert complete_transactions(conflict, high_watermark) == high_watermark


def test_projection_retains_v1_field_ids():
    projection = read_json(CONTRACTS / "schemas/v2/bronze-projection.json")
    fields = projection["fields"]
    assert [field["id"] for field in fields] == list(range(1, 26))
    assert [field["name"] for field in fields[:15]] == [
        "batch_id", "source_row", "source_uri", "event_id", "entity_type", "entity_id",
        "source_version", "schema_version", "payload_json", "payload_hash",
        "occurred_at", "received_at", "ingested_at", "source_system", "batch_checksum",
    ]
    assert all(field["required"] for field in fields[:15])
    assert all(not field["required"] for field in fields[15:])
