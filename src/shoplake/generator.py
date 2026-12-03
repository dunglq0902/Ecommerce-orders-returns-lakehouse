"""Seeded synthetic shop data with full-state updates and delayed delivery."""

from __future__ import annotations

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from hashlib import file_digest, sha256
from pathlib import Path
import random
from itertools import accumulate
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from typing import Any, Iterable

from shoplake.contracts import Event, Manifest
from shoplake.hashing import canonical_bytes, sha256_bytes, utc_text


BANGKOK = timezone(timedelta(hours=7))
SOURCE_SYSTEM = "synthetic_shop"


def make_event(
    entity_type: str,
    entity_id: str,
    payload: dict[str, Any],
    version: int = 1,
    *,
    event_id: str | None = None,
    occurred_at: datetime | str | None = None,
) -> Event:
    return Event.model_validate({
        "event_id": event_id or f"{entity_type}-{entity_id}-v{version}",
        "entity_type": entity_type,
        "entity_id": entity_id,
        "source_version": version,
        "schema_version": 1,
        "occurred_at": occurred_at or payload["updated_at"],
        "payload": payload,
    })


def audit_fields(created_at: datetime, updated_at: datetime | None = None) -> dict[str, Any]:
    return {
        "created_at": created_at, "updated_at": updated_at or created_at,
        "deleted_at": None, "source_system": SOURCE_SYSTEM,
    }


def _batch_bytes(
    batch_id: str, events: Iterable[Event], received_at: datetime,
) -> tuple[bytes, bytes]:
    event_list = list(events)
    if not event_list:
        raise ValueError("A batch must contain at least one event")
    if len({event.event_id for event in event_list}) != len(event_list):
        raise ValueError("A batch cannot repeat an event_id")
    data = b"".join(canonical_bytes(event.model_dump(mode="json")) + b"\n" for event in event_list)
    manifest = Manifest(
        batch_id=batch_id, file_name=f"{batch_id}.jsonl",
        checksum=sha256_bytes(data), row_count=len(event_list),
        received_at=received_at, source_system=SOURCE_SYSTEM,
    )
    return data, canonical_bytes(manifest.model_dump(mode="json")) + b"\n"


def write_batch(
    output: str | Path, batch_id: str, events: Iterable[Event], received_at: datetime,
) -> Path:
    """Write immutable fixture/generator files, accepting identical retries."""
    data, manifest = _batch_bytes(batch_id, events, received_at)
    folder = Path(output)
    paths = [(folder / f"{batch_id}.jsonl", data), (folder / f"{batch_id}.manifest.json", manifest)]
    for path, content in paths:
        if path.exists() and path.read_bytes() != content:
            raise FileExistsError(f"Refusing to replace different immutable source: {path}")
    folder.mkdir(parents=True, exist_ok=True)
    for path, content in paths:
        if not path.exists():
            path.write_bytes(content)
    return paths[-1][0]


def generate(
    orders: int = 10_000,
    days: int = 30,
    seed: int = 42,
    output: str | Path = "data/generated",
    start_date: date | str = "2026-09-01",
    *, profile: str = "regression", products: int = 500, max_batch_rows: int = 20_000,
) -> list[Path]:
    """Generate deterministic daily delivery batches; source dates never use now().

    Initial orders/items arrive together. Later deliveries include terminal
    order states, requested/refunded/rejected returns, seven-day late refunds,
    and old versions redelivered after a newer state. Return delays can extend
    the delivery interval beyond the order-creation interval.
    """
    if type(orders) is not int or orders < 1:
        raise ValueError("orders must be a positive integer")
    if type(days) is not int or not 1 <= days <= 3660:
        raise ValueError("days must be an integer between 1 and 3660")
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    if profile not in {"regression", "enterprise"}:
        raise ValueError("profile must be regression or enterprise")
    if type(products) is not int or not 1 <= products <= 100_000:
        raise ValueError("products must be between 1 and 100000")
    if type(max_batch_rows) is not int or not 100 <= max_batch_rows <= 25_000:
        raise ValueError("max_batch_rows must be between 100 and 25000")
    if isinstance(start_date, str):
        start_date = date.fromisoformat(start_date)
    if not isinstance(start_date, date) or isinstance(start_date, datetime):
        raise ValueError("start_date must be an ISO date")
    folder = Path(output)
    dataset_path = folder / "dataset.json"
    dataset = {
        "generator_schema_version": 1 if profile == "regression" else 2, "orders": orders, "days": days,
        "seed": seed, "start_date": start_date.isoformat(),
        "source_system": SOURCE_SYSTEM,
    }
    if profile == "enterprise":
        dataset.update(profile=profile, products=products, max_batch_rows=max_batch_rows)
    dataset_bytes = canonical_bytes(dataset) + b"\n"
    if dataset_path.exists() and dataset_path.read_bytes() != dataset_bytes:
        raise FileExistsError(f"Output directory belongs to a different dataset: {folder}")
    # Sort on disk instead of retaining the complete event history and every
    # serialized output batch in RAM. Nothing reaches output before all existing
    # file collisions have been checked.
    with TemporaryDirectory(prefix="shoplake-generate-") as directory:
        staging = Path(directory)
        with closing(sqlite3.connect(staging / "deliveries.sqlite")) as spool:
            spool.executescript("""
                PRAGMA cache_size = -4096;
                PRAGMA temp_store = FILE;
                CREATE TABLE deliveries (
                    receipt TEXT, occurred TEXT, kind TEXT, entity TEXT,
                    version INTEGER, event_id TEXT, content BLOB,
                    UNIQUE (receipt, event_id)
                );
                CREATE INDEX delivery_order ON deliveries
                    (receipt, occurred, kind, entity, version);
            """)
            return _generate(orders, days, seed, folder, start_date, dataset_bytes, staging, spool,
                             profile, products, max_batch_rows)


def _generate(orders, days, seed, folder, start_date, dataset_bytes, staging, spool,
              profile, product_count, max_batch_rows):
    rng = random.Random(seed)
    start = datetime.combine(start_date, datetime.min.time(), tzinfo=BANGKOK)

    def deliver(event: Event, arrival: datetime) -> None:
        spool.execute("INSERT INTO deliveries VALUES (?, ?, ?, ?, ?, ?, ?)", (
            arrival.astimezone(BANGKOK).date().isoformat(), utc_text(event.occurred_at),
            event.entity_type, event.entity_id, event.source_version, event.event_id,
            canonical_bytes(event.model_dump(mode="json")) + b"\n",
        ))

    products: list[tuple[str, int]] = []
    for index in range(product_count if profile == "enterprise" else 10):
        product_id = f"P{index + 1:02d}"
        price = rng.randint(5, 200) * 10_000
        products.append((product_id, price))
        deliver(make_event("product", product_id, {
            **audit_fields(start), "product_id": product_id,
            "product_name": f"Sản phẩm {index + 1:02d}",
            "category": f"Category-{index % (20 if profile == 'enterprise' else 3) + 1}",
            "list_price_vnd": price,
        }), start)

    # Weighted volume, independently sampled outcomes and a long-tail catalogue.
    # Explicit synthetic assumptions, not a claim about any merchant's behavior.
    day_weights = list(accumulate(
        (1.3 if (start_date + timedelta(days=d)).weekday() >= 5 else 1.0)
        * (4.0 if (start_date + timedelta(days=d)).day == (start_date + timedelta(days=d)).month else 1.0)
        * (1.0 + 0.3 * d / days) for d in range(days)))
    sku_weights = list(accumulate(1 / (rank + 1) ** 0.9 for rank in range(len(products))))
    for index in range(orders):
        order_id = f"O{index + 1:06d}"
        day = rng.choices(range(days), cum_weights=day_weights)[0] if profile == "enterprise" else index % days
        created = start + timedelta(days=day, seconds=rng.randrange(23 * 3600))
        pending_payload = {
            **audit_fields(created), "order_id": order_id,
            "status": "pending", "completed_at": None,
        }
        pending_event = make_event("order", order_id, pending_payload)
        deliver(pending_event, created)
        lines: list[tuple[str, int, int]] = []
        for line_index in range(rng.randint(1, 3)):
            product_id, price = (rng.choices(products, cum_weights=sku_weights)[0]
                                 if profile == "enterprise" else rng.choice(products))
            line_id = f"{order_id}-L{line_index + 1}"
            quantity = rng.randint(1, 4)
            lines.append((line_id, quantity, price))
            deliver(make_event("order_item", line_id, {
                **audit_fields(created), "order_item_id": line_id, "order_id": order_id,
                "product_id": product_id, "quantity": quantity,
                "unit_price_vnd": price, "line_amount_vnd": quantity * price,
            }), created)

        # The cycle guarantees both terminal transitions and pending cohorts.
        status = "completed" if index % 10 < 7 else "cancelled" if index % 10 < 9 else "pending"
        if profile == "enterprise":
            status = rng.choices(["completed", "cancelled", "pending"], weights=[82, 12, 6])[0]
        if status == "pending":
            continue
        completed = created + timedelta(hours=rng.randint(1, 48))
        final_payload = {
            **audit_fields(created, completed), "order_id": order_id,
            "status": status, "completed_at": completed if status == "completed" else None,
        }
        deliver(make_event("order", order_id, final_payload, 2), completed)
        if index % 13 == 0:
            deliver(pending_event, completed + timedelta(days=3))
        has_return = rng.random() < 0.12 if profile == "enterprise" else index % 5 == 0
        if status != "completed" or not has_return:
            continue
        line_id, quantity, price = lines[0]
        returned = completed + timedelta(days=rng.randint(1, 30 if profile == "enterprise" else 4))
        return_id = f"R{index + 1:06d}"
        return_quantity = rng.randint(1, quantity)
        return_payload = {
            **audit_fields(returned), "return_id": return_id, "order_id": order_id,
            "order_item_id": line_id, "status": "requested",
            "return_quantity": return_quantity, "refund_amount_vnd": return_quantity * price,
            "returned_at": returned,
        }
        deliver(make_event("return", return_id, return_payload), returned)
        refunded = returned + timedelta(days=1)
        final_return = {
            **return_payload, "updated_at": refunded,
            "status": ("rejected" if rng.random() < 0.08 else "refunded") if profile == "enterprise"
                      else ("rejected" if index % 11 == 5 else "refunded"),
        }
        deliver(make_event("return", return_id, final_return, 2), refunded + timedelta(days=7))

    spool.commit()
    planned: list[tuple[Path, Path]] = []
    manifests: list[Path] = []
    for (receipt_text,) in spool.execute("SELECT DISTINCT receipt FROM deliveries ORDER BY receipt"):
        receipt_date = date.fromisoformat(receipt_text)
        batch_id = f"GEN-{seed}-{receipt_date.isoformat()}"
        received = datetime.combine(receipt_date, datetime.max.time(), tzinfo=BANGKOK)
        if profile == "enterprise":
            cursor = spool.execute(
                "SELECT content FROM deliveries WHERE receipt = ? ORDER BY occurred, kind, entity, version",
                (receipt_text,))
            part = 0
            while chunk := cursor.fetchmany(max_batch_rows):
                part += 1
                part_id = f"ENT-{seed}-{receipt_text}-{part:04d}"
                staged_data = staging / f"{part_id}.jsonl"
                data = b"".join(row[0] for row in chunk)
                staged_data.write_bytes(data)
                manifest = Manifest(batch_id=part_id, file_name=staged_data.name,
                                    checksum=sha256_bytes(data), row_count=len(chunk),
                                    received_at=received, source_system=SOURCE_SYSTEM)
                staged_manifest = staging / f"{part_id}.manifest.json"
                staged_manifest.write_bytes(canonical_bytes(manifest.model_dump(mode="json")) + b"\n")
                planned.extend([(folder / staged_data.name, staged_data),
                                (folder / staged_manifest.name, staged_manifest)])
                manifests.append(folder / staged_manifest.name)
            continue
        staged_data = staging / f"{batch_id}.jsonl"
        checksum, row_count = sha256(), 0
        with staged_data.open("wb") as target:
            for (content,) in spool.execute(
                "SELECT content FROM deliveries WHERE receipt = ? ORDER BY occurred, kind, entity, version",
                (receipt_text,),
            ):
                target.write(content)
                checksum.update(content)
                row_count += 1
        manifest = Manifest(
            batch_id=batch_id, file_name=staged_data.name, checksum=checksum.hexdigest(),
            row_count=row_count, received_at=received, source_system=SOURCE_SYSTEM,
        )
        staged_manifest = staging / f"{batch_id}.manifest.json"
        staged_manifest.write_bytes(canonical_bytes(manifest.model_dump(mode="json")) + b"\n")
        data_path = folder / f"{batch_id}.jsonl"
        manifest_path = folder / f"{batch_id}.manifest.json"
        planned.extend([(data_path, staged_data), (manifest_path, staged_manifest)])
        manifests.append(manifest_path)
    unexpected = set(folder.glob("*.manifest.json")) - set(manifests)
    if unexpected:
        raise FileExistsError(f"Output directory contains unrelated batch manifests: {folder}")
    # Validate every collision before changing any output.
    def fingerprint(path):
        with path.open("rb") as stream:
            return file_digest(stream, "sha256").digest()

    for path, staged in planned:
        if path.exists() and fingerprint(path) != fingerprint(staged):
            raise FileExistsError(f"Refusing to replace different immutable source: {path}")
    folder.mkdir(parents=True, exist_ok=True)
    for path, staged in planned:
        if not path.exists():
            with path.open("xb") as target, staged.open("rb") as source:
                shutil.copyfileobj(source, target)
    dataset_path = folder / "dataset.json"
    if not dataset_path.exists():
        dataset_path.write_bytes(dataset_bytes)
    return manifests


generate_dataset = generate
