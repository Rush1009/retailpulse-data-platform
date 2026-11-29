"""Create deterministic synthetic retail source batches."""

from __future__ import annotations

import argparse
import json
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Iterable


CUSTOMER_COUNT = 500
PRODUCT_COUNT = 50
ORDER_COUNT = 1_000
CITIES = ("Pune", "Mumbai", "Bengaluru", "Hyderabad", "Chennai", "Delhi")
CATEGORIES = ("Electronics", "Home", "Fashion", "Grocery", "Beauty")
STATUSES = ("COMPLETED", "COMPLETED", "COMPLETED", "SHIPPED", "CANCELLED", "RETURNED")


def _write_jsonl(path: Path, rows: Iterable[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, separators=(",", ":"), ensure_ascii=False))
            handle.write("\n")


def _iso_timestamp(value: datetime) -> str:
    return value.replace(microsecond=0).isoformat(sep=" ")


def generate_snapshot(raw_root: Path, business_date: str) -> Path:
    """Write one repeatable source batch and return its directory."""
    batch_date = date.fromisoformat(business_date)
    seed = int(batch_date.strftime("%Y%m%d"))
    rng = random.Random(seed)
    snapshot_dir = raw_root / f"business_date={business_date}"
    snapshot_dir.mkdir(parents=True, exist_ok=True)

    customers: list[dict[str, object]] = []
    for customer_num in range(1, CUSTOMER_COUNT + 1):
        first = ("Aarav", "Diya", "Kabir", "Anaya", "Rohan", "Isha", "Arjun", "Meera")[customer_num % 8]
        last = ("Shah", "Rao", "Nair", "Gupta", "Patel", "Iyer", "Khan", "Das")[customer_num % 8]
        updated = datetime.combine(batch_date - timedelta(days=rng.randint(0, 120)), time(9, 0))
        customers.append(
            {
                "customer_id": f"C{customer_num:05d}",
                "full_name": f"{first} {last}",
                "email": f"{first.lower()}.{customer_num:05d}@example.com",
                "city": rng.choice(CITIES),
                "updated_at": _iso_timestamp(updated),
            }
        )

    # A stale duplicate exercises latest-record selection in the silver layer.
    for customer in customers[:15]:
        stale = dict(customer)
        stale["city"] = rng.choice(CITIES)
        stale["updated_at"] = _iso_timestamp(datetime.combine(batch_date - timedelta(days=365), time(9, 0)))
        customers.append(stale)

    products = [
        {
            "product_id": f"P{product_num:04d}",
            "product_name": f"{CATEGORIES[(product_num - 1) % len(CATEGORIES)]} Item {product_num:03d}",
            "category": CATEGORIES[(product_num - 1) % len(CATEGORIES)],
            "list_price": round(rng.uniform(99.0, 25_000.0), 2),
        }
        for product_num in range(1, PRODUCT_COUNT + 1)
    ]
    products.append(dict(products[0], list_price=-1.0))  # Deliberate invalid source row.

    items: list[dict[str, object]] = []
    batch_start = datetime.combine(batch_date - timedelta(days=6), time.min)
    for order_num in range(1, ORDER_COUNT + 1):
        order_id = f"O{batch_date:%Y%m%d}{order_num:05d}"
        customer_num = rng.randint(1, CUSTOMER_COUNT)
        order_ts = batch_start + timedelta(
            days=rng.randint(0, 6), hours=rng.randint(0, 23), minutes=rng.randint(0, 59)
        )
        status = rng.choice(STATUSES)
        for line_num in range(1, rng.randint(2, 4)):
            product_num = rng.randint(1, PRODUCT_COUNT)
            quantity = rng.randint(1, 5)
            if rng.random() < 0.003:
                quantity = 0  # Deliberate invalid source row.
            item_id = f"{order_id}-L{line_num:02d}"
            items.append(
                {
                    "order_item_id": item_id,
                    "order_id": order_id,
                    "customer_id": f"C{customer_num:05d}",
                    "product_id": f"P{product_num:04d}",
                    "quantity": quantity,
                    "unit_price": round(rng.uniform(99.0, 25_000.0), 2),
                    "order_ts": _iso_timestamp(order_ts),
                    "order_status": status,
                    "updated_at": _iso_timestamp(order_ts + timedelta(minutes=5)),
                }
            )

    # Include a duplicate event and an orphan reference to exercise quality handling.
    if items:
        items.append(dict(items[0]))
    items.append(
        {
            "order_item_id": f"O{batch_date:%Y%m%d}ORPHAN-L01",
            "order_id": f"O{batch_date:%Y%m%d}ORPHAN",
            "customer_id": "C99999",
            "product_id": "P0001",
            "quantity": 1,
            "unit_price": 100.0,
            "order_ts": _iso_timestamp(datetime.combine(batch_date, time(12, 0))),
            "order_status": "COMPLETED",
            "updated_at": _iso_timestamp(datetime.combine(batch_date, time(12, 5))),
        }
    )

    _write_jsonl(snapshot_dir / "customers.jsonl", customers)
    _write_jsonl(snapshot_dir / "products.jsonl", products)
    _write_jsonl(snapshot_dir / "order_items.jsonl", items)
    return snapshot_dir


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--business-date", default=date.today().isoformat())
    parser.add_argument("--raw-root", type=Path, default=Path("data/raw"))
    args = parser.parse_args()
    output_dir = generate_snapshot(args.raw_root, args.business_date)
    print(f"Generated source batch: {output_dir}")


if __name__ == "__main__":
    main()
