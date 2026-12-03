"""Reproduce checked-in, hand-defined fixtures; expected money is never derived."""

from copy import deepcopy
from datetime import datetime
from pathlib import Path
import json

from shoplake.generator import audit_fields, make_event, write_batch
from shoplake.hashing import canonical_bytes, sha256_bytes


ROOT = Path(__file__).resolve().parent


def at(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def product(identifier: str, price: int, category: str):
    return make_event("product", identifier, {
        **audit_fields(at("2026-08-31T00:00:00Z")), "product_id": identifier,
        "product_name": f"Product {identifier}", "category": category, "list_price_vnd": price,
    })


def order(identifier: str, status: str, created="2026-09-01T02:00:00Z", updated=None, version=1):
    created_time = at(created)
    updated_time = at(updated) if updated else created_time
    return make_event("order", identifier, {
        **audit_fields(created_time, updated_time), "order_id": identifier, "status": status,
        "completed_at": updated_time if status == "completed" else None,
    }, version)


def line(identifier: str, order_id: str, product_id: str, quantity: int, price: int):
    return make_event("order_item", identifier, {
        **audit_fields(at("2026-09-01T02:00:00Z")), "order_item_id": identifier,
        "order_id": order_id, "product_id": product_id, "quantity": quantity,
        "unit_price_vnd": price, "line_amount_vnd": quantity * price,
    })


def refund(identifier: str, order_id: str, line_id: str, *, status="refunded", version=1):
    return make_event("return", identifier, {
        **audit_fields(at("2026-09-03T02:00:00Z")), "return_id": identifier,
        "order_id": order_id, "order_item_id": line_id, "status": status,
        "return_quantity": 1, "refund_amount_vnd": 100000,
        "returned_at": at("2026-09-03T02:00:00Z"),
    }, version)


def changed(event, **fields):
    raw = event.model_dump(mode="json")
    raw.update(fields)
    return type(event).model_validate(raw)


def main() -> None:
    p1, p2 = product("P1", 100000, "A"), product("P2", 50000, "B")
    o1, o2, o3 = order("O1", "completed"), order("O2", "pending"), order("O3", "cancelled")
    l1, l2, l3 = line("L1", "O1", "P1", 2, 100000), line("L2", "O2", "P2", 1, 50000), line("L3", "O3", "P1", 1, 100000)
    final_o2 = order("O2", "completed", updated="2026-09-02T02:00:00Z", version=2)
    r1 = refund("R1", "O1", "L1")
    write_batch(ROOT / "tiny", "B01", [p1, p2, o1, o2, o3, l1, l2, l3], at("2026-09-01T15:00:00Z"))
    write_batch(ROOT / "tiny", "B02", [final_o2], at("2026-09-02T15:00:00Z"))
    write_batch(ROOT / "tiny", "B03", [r1], at("2026-09-10T15:00:00Z"))

    edges = ROOT / "edge_cases"
    receipt = at("2026-09-11T15:00:00Z")
    write_batch(edges / "duplicate_event", "B04", [r1], receipt)
    write_batch(edges / "old_version", "B05", [o2], receipt)
    tombstone_payload = {**r1.payload, "deleted_at": "2026-09-11T02:00:00Z", "updated_at": "2026-09-11T02:00:00Z"}
    write_batch(edges / "soft_delete_return", "B06", [make_event("return", "R1", tombstone_payload, 2)], receipt)
    # New event ID, identical content: one business state.
    write_batch(edges / "same_version_same_content", "SAME", [changed(r1, event_id="R1-alias")], receipt)
    conflict_payload = {**r1.payload, "refund_amount_vnd": 90000}
    write_batch(edges / "event_conflict", "EC", [changed(r1, payload=conflict_payload)], receipt)
    write_batch(edges / "version_conflict", "VC", [changed(r1, event_id="R1-conflict", payload=conflict_payload)], receipt)
    write_batch(edges / "orphan", "ORPHAN", [line("ORPHAN-L", "MISSING", "P1", 1, 100000)], receipt)
    write_batch(edges / "refund_cancelled", "CANCELLED", [refund("BAD-R", "O3", "L3")], receipt)
    changed_created = {**final_o2.payload, "created_at": "2026-09-01T03:00:00Z"}
    write_batch(edges / "changed_order_created", "CREATED", [changed(final_o2, event_id="O2-v3", source_version=3, payload=changed_created)], receipt)
    changed_price = {**l1.payload, "unit_price_vnd": 90000, "line_amount_vnd": 180000}
    write_batch(edges / "changed_sale_price", "PRICE", [changed(l1, event_id="L1-v2", source_version=2, payload=changed_price)], receipt)
    invalid_transition = order("O1", "cancelled", updated="2026-09-11T02:00:00Z", version=2)
    write_batch(edges / "invalid_transition", "TRANSITION", [invalid_transition], receipt)
    delete_order = {**o1.payload, "deleted_at": "2026-09-11T02:00:00Z", "updated_at": "2026-09-11T02:00:00Z"}
    write_batch(edges / "deleted_parent", "PARENT", [make_event("order", "O1", delete_order, 2)], receipt)
    write_batch(edges / "pending_only", "PENDING", [p1, order("PENDING", "pending"), line("PENDING-L", "PENDING", "P1", 1, 100000)], receipt)
    # Two UTC timestamps on the same date straddle Bangkok midnight.
    write_batch(edges / "timezone_boundary", "TZ", [
        order("BEFORE", "pending", created="2026-09-01T16:59:59Z"),
        order("AFTER", "pending", created="2026-09-01T17:00:00Z"),
    ], receipt)

    x = order("X", "completed")
    x1, x2 = line("X1", "X", "P1", 2, 100000), line("X2", "X", "P2", 1, 50000)
    xr1, xr2, xr3 = refund("XR1", "X", "X1"), refund("XR2", "X", "X1"), refund("XR3", "X", "X1")
    write_batch(edges / "multiple_returns", "MULTI", [p1, p2, x, x1, x2, xr1, xr2], receipt)
    write_batch(edges / "over_return", "OVER", [xr3], receipt)
    requested = refund("R1", "O1", "L1", status="requested")
    refunded_payload = {**r1.payload, "updated_at": "2026-09-04T02:00:00Z"}
    refunded = make_event("return", "R1", refunded_payload, 2)
    write_batch(ROOT / "snapshot_return", "S01", [requested], at("2026-09-03T15:00:00Z"))
    write_batch(ROOT / "snapshot_return", "S02", [refunded], at("2026-09-10T15:00:00Z"))

    # Schema-invalid source is deliberately not passed to write_batch.
    invalid = deepcopy(o1.model_dump(mode="json"))
    invalid["payload"]["status"] = "shipped"
    raw = canonical_bytes(invalid) + b"\n"
    invalid_dir = edges / "invalid_status"
    invalid_dir.mkdir(parents=True, exist_ok=True)
    (invalid_dir / "INVALID.jsonl").write_bytes(raw)
    (invalid_dir / "INVALID.manifest.json").write_bytes(canonical_bytes({
        "batch_id": "INVALID", "file_name": "INVALID.jsonl", "checksum": sha256_bytes(raw),
        "row_count": 1, "received_at": "2026-09-11T15:00:00Z", "source_system": "synthetic_shop",
    }) + b"\n")

    expected = {
        "description": "Hand-calculated acceptance values, independent from generator and SQL.",
        "order_created_date": "2026-09-01",
        "tiny": {
            "B01": {"bronze_rows": 8, "created_order_count": 3, "completed_order_count": 1, "cancelled_order_count": 1, "returned_order_count": 0, "gross_sales_vnd": 200000, "refund_amount_vnd": 0, "net_sales_vnd": 200000, "cancelled_order_rate": "1/3", "returned_order_rate": "0/1"},
            "B02": {"bronze_rows": 9, "created_order_count": 3, "completed_order_count": 2, "cancelled_order_count": 1, "returned_order_count": 0, "gross_sales_vnd": 250000, "refund_amount_vnd": 0, "net_sales_vnd": 250000, "cancelled_order_rate": "1/3", "returned_order_rate": "0/2"},
            "B03": {"bronze_rows": 10, "created_order_count": 3, "completed_order_count": 2, "cancelled_order_count": 1, "returned_order_count": 1, "gross_sales_vnd": 250000, "refund_amount_vnd": 100000, "net_sales_vnd": 150000, "cancelled_order_rate": "1/3", "returned_order_rate": "1/2"},
        },
        "product_final": {"P1": {"gross_sales_vnd": 200000, "refund_amount_vnd": 100000, "net_sales_vnd": 100000}, "P2": {"gross_sales_vnd": 50000, "refund_amount_vnd": 0, "net_sales_vnd": 50000}},
        "multiple_returns": {"gross_sales_vnd": 250000, "refund_amount_vnd": 200000, "net_sales_vnd": 50000, "completed_order_count": 1, "returned_order_count": 1},
        "soft_delete_return_net_sales_vnd": 250000,
        "snapshot_return_net_sales_vnd": [250000, 150000],
    }
    (ROOT / "expected.json").write_text(json.dumps(expected, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
