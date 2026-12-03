"""Independent test oracle for the specification's business rules.

This module uses no production transformation, SQL, or dataframe code. Passing
these tests proves expected fixture behavior, not that Iceberg/Trino are running.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from typing import Any, Iterable


BANGKOK = timezone(timedelta(hours=7))


class QualityError(ValueError):
    def __init__(self, stage: str, rule: str, entity: str):
        self.stage, self.rule, self.entity = stage, rule, entity
        super().__init__(f"{stage}: {rule}: {entity}")


@dataclass
class OracleResult:
    silver: dict[str, list[dict[str, Any]]]
    daily: list[dict[str, Any]]
    product: list[dict[str, Any]]
    occurrence_count: int
    event_count: int


def _content(event: dict[str, Any]) -> str:
    # Deliberately independent of shoplake.hashing.
    return json.dumps(
        {key: event[key] for key in (
            "entity_type", "entity_id", "source_version", "schema_version", "occurred_at", "payload",
        )},
        sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
    )


def _date(value: str) -> str:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(BANGKOK).date().isoformat()


def evaluate(events: Iterable[Any]) -> OracleResult:
    """Validate complete history, select source versions, then aggregate cohorts."""
    occurrence_count = 0
    seen_events: dict[str, str] = {}
    versions: dict[tuple[str, str, int], tuple[str, dict[str, Any]]] = {}
    for source_event in events:
        occurrence_count += 1
        event = source_event.model_dump(mode="json") if hasattr(source_event, "model_dump") else source_event
        content = _content(event)
        event_id = event["event_id"]
        if event_id in seen_events and seen_events[event_id] != content:
            raise QualityError("premerge", "event_content_conflict", event_id)
        seen_events[event_id] = content
        key = (event["entity_type"], event["entity_id"], event["source_version"])
        if key in versions:
            previous_content, previous_event = versions[key]
            if previous_content != content:
                raise QualityError("premerge", "entity_version_conflict", str(key))
            if event_id > previous_event["event_id"]:
                continue
        versions[key] = (content, event)

    histories: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for (kind, identifier, version), (_, event) in versions.items():
        histories[(kind, identifier)].append(event)
    current: dict[str, dict[str, dict[str, Any]]] = {
        "product": {}, "order": {}, "order_item": {}, "return": {},
    }
    for (kind, identifier), history in sorted(histories.items()):
        history.sort(key=lambda event: event["source_version"])
        immutable_fields = (
            ["created_at"] if kind == "order" else
            ["order_id", "product_id", "quantity", "unit_price_vnd", "line_amount_vnd"]
            if kind == "order_item" else []
        )
        first = history[0]["payload"]
        previous_status = None
        for event in history:
            payload = event["payload"]
            if any(payload[field] != first[field] for field in immutable_fields):
                raise QualityError("premerge", "immutable_fields", identifier)
            if kind in {"order", "return"}:
                status = payload["status"]
                initial = "pending" if kind == "order" else "requested"
                if previous_status not in {None, initial, status}:
                    raise QualityError("premerge", "invalid_status_transition", identifier)
                previous_status = status
        chosen = history[-1]
        current[kind][identifier] = {
            **chosen["payload"], "source_version": chosen["source_version"],
            "source_event_id": chosen["event_id"],
        }
    active = {
        kind: {identifier: payload for identifier, payload in entities.items() if payload["deleted_at"] is None}
        for kind, entities in current.items()
    }

    for identifier, line in active["order_item"].items():
        if line["order_id"] not in active["order"]:
            raise QualityError("quality", "item_order_fk", identifier)
        if line["product_id"] not in active["product"]:
            raise QualityError("quality", "item_product_fk", identifier)
        if line["quantity"] <= 0 or line["unit_price_vnd"] <= 0 or line["line_amount_vnd"] != line["quantity"] * line["unit_price_vnd"]:
            raise QualityError("quality", "line_amount", identifier)
    refund_quantity: dict[str, int] = defaultdict(int)
    refund_amount: dict[str, int] = defaultdict(int)
    returned_orders = set()
    for identifier, returned in active["return"].items():
        item = active["order_item"].get(returned["order_item_id"])
        order = active["order"].get(returned["order_id"])
        if item is None or order is None or item["order_id"] != returned["order_id"]:
            raise QualityError("quality", "return_fk", identifier)
        if returned["status"] != "refunded":
            continue
        if order["status"] != "completed":
            raise QualityError("quality", "refund_non_completed_order", identifier)
        if returned["refund_amount_vnd"] != returned["return_quantity"] * item["unit_price_vnd"]:
            raise QualityError("quality", "refund_price", identifier)
        refund_quantity[returned["order_item_id"]] += returned["return_quantity"]
        refund_amount[returned["order_item_id"]] += returned["refund_amount_vnd"]
        returned_orders.add(returned["order_id"])
    for identifier in refund_quantity:
        item = active["order_item"][identifier]
        if refund_quantity[identifier] > item["quantity"] or refund_amount[identifier] > item["line_amount_vnd"]:
            raise QualityError("quality", "over_return", identifier)

    # Count orders separately from lines: neither multiple lines nor returns
    # may multiply a cohort's order count.
    daily: dict[str, dict[str, Any]] = {}
    for order_id, order in active["order"].items():
        day = _date(order["created_at"])
        row = daily.setdefault(day, {
            "order_created_date": day, "created_order_count": 0,
            "completed_order_count": 0, "cancelled_order_count": 0,
            "returned_order_count": 0, "gross_sales_vnd": 0, "refund_amount_vnd": 0,
        })
        row["created_order_count"] += 1
        row["completed_order_count"] += int(order["status"] == "completed")
        row["cancelled_order_count"] += int(order["status"] == "cancelled")
        row["returned_order_count"] += int(order_id in returned_orders)
    product: dict[tuple[str, str], dict[str, Any]] = {}
    product_orders: dict[tuple[str, str], set[str]] = defaultdict(set)
    product_returned_orders: dict[tuple[str, str], set[str]] = defaultdict(set)
    for item_id, line in active["order_item"].items():
        order = active["order"][line["order_id"]]
        if order["status"] != "completed":
            continue
        day = _date(order["created_at"])
        daily[day]["gross_sales_vnd"] += line["line_amount_vnd"]
        daily[day]["refund_amount_vnd"] += refund_amount[item_id]
        key = (day, line["product_id"])
        row = product.setdefault(key, {
            "order_created_date": day, "product_id": line["product_id"],
            "category": active["product"][line["product_id"]]["category"],
            "sold_quantity": 0, "returned_quantity": 0,
            "gross_sales_vnd": 0, "refund_amount_vnd": 0,
        })
        row["sold_quantity"] += line["quantity"]
        row["returned_quantity"] += refund_quantity[item_id]
        row["gross_sales_vnd"] += line["line_amount_vnd"]
        row["refund_amount_vnd"] += refund_amount[item_id]
        product_orders[key].add(line["order_id"])
        if refund_quantity[item_id] > 0:
            product_returned_orders[key].add(line["order_id"])
    for row in daily.values():
        row["net_sales_vnd"] = row["gross_sales_vnd"] - row["refund_amount_vnd"]
        row["cancelled_order_rate"] = row["cancelled_order_count"] / row["created_order_count"]
        row["returned_order_rate"] = (
            row["returned_order_count"] / row["completed_order_count"]
            if row["completed_order_count"] else None
        )
    for key, row in product.items():
        row["completed_order_count"] = len(product_orders[key])
        row["returned_order_count"] = len(product_returned_orders[key])
        row["returned_order_rate"] = row["returned_order_count"] / row["completed_order_count"]
        row["net_sales_vnd"] = row["gross_sales_vnd"] - row["refund_amount_vnd"]
    return OracleResult(
        silver={kind: [entities[key] for key in sorted(entities)] for kind, entities in current.items()},
        daily=[daily[key] for key in sorted(daily)],
        product=[product[key] for key in sorted(product)],
        occurrence_count=occurrence_count, event_count=len(seen_events),
    )
