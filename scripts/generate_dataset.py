"""Seeded synthetic Olist Brazilian e-commerce + JSON clickstream dataset generator.

Generates multi-batch CSV tables matching the Olist schema plus a semi-structured
JSON-lines event stream (`clickstream_events.jsonl`).
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from src.config import get_settings

STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "PE"]
STATE_WEIGHTS = [0.42, 0.13, 0.12, 0.06, 0.05, 0.04, 0.05, 0.04, 0.05, 0.04]
CITIES = {
    "SP": ["sao paulo", "campinas", "santos"],
    "RJ": ["rio de janeiro", "niteroi"],
    "MG": ["belo horizonte", "uberlandia"],
    "RS": ["porto alegre", "caxias do sul"],
    "PR": ["curitiba", "londrina"],
    "SC": ["florianopolis", "joinville"],
    "BA": ["salvador", "feira de santana"],
    "DF": ["brasilia"],
    "GO": ["goiania"],
    "PE": ["recife"],
}
CATEGORIES = [
    "cama_mesa_banho",
    "beleza_saude",
    "esporte_lazer",
    "moveis_decoracao",
    "informatica_acessorios",
    "utilidades_domesticas",
    "relogios_presentes",
    "telefonia",
]
CAT_WEIGHTS = [0.16, 0.15, 0.14, 0.13, 0.12, 0.11, 0.10, 0.09]
ORDER_STATUSES = ["delivered", "shipped", "canceled", "processing", "invoiced"]
STATUS_WEIGHTS = [0.92, 0.03, 0.02, 0.02, 0.01]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]
PAYMENT_WEIGHTS = [0.74, 0.19, 0.04, 0.03]
EVENT_TYPES = ["page_view", "add_to_cart", "checkout_start", "purchase_complete"]
DEVICE_TYPES = ["mobile", "desktop", "tablet"]


def generate_batch(
    output_dir: Path,
    batch_id: str,
    batch_index: int,
    n_orders: int = 2000,
    seed: int = 42,
) -> dict[str, int]:
    """Generate one deterministic batch of Olist CSVs + JSONL clickstream events."""
    rng = np.random.default_rng(seed + batch_index * 1000)
    batch_dir = output_dir / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)

    base_date = datetime(2025, 1, 1) + timedelta(days=batch_index * 7)

    # 1. Sellers
    n_sellers = max(50, n_orders // 10)
    seller_states = rng.choice(STATES, size=n_sellers, p=STATE_WEIGHTS)
    sellers = pd.DataFrame(
        {
            "seller_id": [f"sel_{batch_index}_{i:05d}" for i in range(n_sellers)],
            "seller_zip_code_prefix": rng.integers(10000, 99999, size=n_sellers),
            "seller_city": [rng.choice(CITIES[s]) for s in seller_states],
            "seller_state": seller_states,
        }
    )

    # 2. Products
    n_products = max(100, n_orders // 5)
    products = pd.DataFrame(
        {
            "product_id": [f"prod_{batch_index}_{i:05d}" for i in range(n_products)],
            "product_category_name": rng.choice(CATEGORIES, size=n_products, p=CAT_WEIGHTS),
            "product_name_lenght": rng.integers(20, 65, size=n_products),
            "product_description_lenght": rng.integers(100, 2000, size=n_products),
            "product_photos_qty": rng.integers(1, 6, size=n_products),
            "product_weight_g": rng.integers(100, 15000, size=n_products),
            "product_length_cm": rng.integers(10, 80, size=n_products),
            "product_height_cm": rng.integers(5, 50, size=n_products),
            "product_width_cm": rng.integers(10, 60, size=n_products),
        }
    )

    # 3. Customers
    n_customers = int(n_orders * 0.9)
    cust_states = rng.choice(STATES, size=n_customers, p=STATE_WEIGHTS)
    customers = pd.DataFrame(
        {
            "customer_id": [f"cust_{batch_index}_{i:06d}" for i in range(n_customers)],
            "customer_unique_id": [f"uniq_{batch_index}_{i:06d}" for i in range(n_customers)],
            "customer_zip_code_prefix": rng.integers(10000, 99999, size=n_customers),
            "customer_city": [rng.choice(CITIES[s]) for s in cust_states],
            "customer_state": cust_states,
        }
    )

    # 4. Orders
    order_ids = [f"ord_{batch_index}_{i:06d}" for i in range(n_orders)]
    cust_choices = rng.choice(customers["customer_id"].values, size=n_orders, replace=True)
    purchase_offsets = rng.integers(0, 7 * 24 * 3600, size=n_orders)
    purchase_ts = [base_date + timedelta(seconds=int(s)) for s in purchase_offsets]
    approved_ts = [t + timedelta(minutes=int(rng.integers(5, 180))) for t in purchase_ts]
    carrier_ts = [t + timedelta(days=int(rng.integers(1, 4))) for t in approved_ts]
    delivered_ts = [t + timedelta(days=int(rng.integers(2, 12))) for t in carrier_ts]
    estimated_ts = [t + timedelta(days=15) for t in purchase_ts]

    orders = pd.DataFrame(
        {
            "order_id": order_ids,
            "customer_id": cust_choices,
            "order_status": rng.choice(ORDER_STATUSES, size=n_orders, p=STATUS_WEIGHTS),
            "order_purchase_timestamp": [t.strftime("%Y-%m-%d %H:%M:%S") for t in purchase_ts],
            "order_approved_at": [t.strftime("%Y-%m-%d %H:%M:%S") for t in approved_ts],
            "order_delivered_carrier_date": [t.strftime("%Y-%m-%d %H:%M:%S") for t in carrier_ts],
            "order_delivered_customer_date": [t.strftime("%Y-%m-%d %H:%M:%S") for t in delivered_ts],
            "order_estimated_delivery_date": [t.strftime("%Y-%m-%d %H:%M:%S") for t in estimated_ts],
        }
    )

    # 5. Order Items (1-2 items per order)
    item_rows = []
    for idx, oid in enumerate(order_ids):
        k_items = 1 if rng.random() < 0.85 else 2
        pt = purchase_ts[idx]
        for item_seq in range(1, k_items + 1):
            price = round(float(rng.lognormal(mean=4.4, sigma=0.65)), 2)
            freight = round(float(rng.uniform(8.0, 45.0)), 2)
            item_rows.append(
                {
                    "order_id": oid,
                    "order_item_id": item_seq,
                    "product_id": rng.choice(products["product_id"].values),
                    "seller_id": rng.choice(sellers["seller_id"].values),
                    "shipping_limit_date": (pt + timedelta(days=5)).strftime("%Y-%m-%d %H:%M:%S"),
                    "price": price,
                    "freight_value": freight,
                }
            )
    order_items = pd.DataFrame(item_rows)

    # 6. Payments
    order_totals = (
        order_items.assign(total=order_items["price"] + order_items["freight_value"])
        .groupby("order_id")["total"]
        .sum()
        .to_dict()
    )
    payments = pd.DataFrame(
        {
            "order_id": order_ids,
            "payment_sequential": 1,
            "payment_type": rng.choice(PAYMENT_TYPES, size=n_orders, p=PAYMENT_WEIGHTS),
            "payment_installments": rng.integers(1, 11, size=n_orders),
            "payment_value": [round(float(order_totals[oid]), 2) for oid in order_ids],
        }
    )

    # 7. Order Reviews
    reviews = pd.DataFrame(
        {
            "review_id": [f"rev_{batch_index}_{i:06d}" for i in range(n_orders)],
            "order_id": order_ids,
            "review_score": rng.choice([1, 2, 3, 4, 5], size=n_orders, p=[0.08, 0.04, 0.09, 0.21, 0.58]),
            "review_creation_date": [t.strftime("%Y-%m-%d %H:%M:%S") for t in delivered_ts],
            "review_answer_timestamp": [
                (t + timedelta(hours=int(rng.integers(1, 72)))).strftime("%Y-%m-%d %H:%M:%S")
                for t in delivered_ts
            ],
        }
    )

    # Save CSVs
    tables = {
        "olist_orders_dataset.csv": orders,
        "olist_order_items_dataset.csv": order_items,
        "olist_customers_dataset.csv": customers,
        "olist_products_dataset.csv": products,
        "olist_order_payments_dataset.csv": payments,
        "olist_sellers_dataset.csv": sellers,
        "olist_order_reviews_dataset.csv": reviews,
    }
    counts: dict[str, int] = {}
    for fname, df in tables.items():
        df.to_csv(batch_dir / fname, index=False)
        counts[fname] = len(df)

    # 8. Semi-structured JSONL clickstream events
    n_events = n_orders * 2
    events_path = batch_dir / "clickstream_events.jsonl"
    with events_path.open("w", encoding="utf-8") as f:
        for i in range(n_events):
            oid = order_ids[i % n_orders]
            cid = cust_choices[i % n_orders]
            ev = {
                "event_id": f"evt_{batch_index}_{i:07d}",
                "event_ts": (purchase_ts[i % n_orders] - timedelta(minutes=int(rng.integers(1, 60)))).strftime(
                    "%Y-%m-%d %H:%M:%S"
                ),
                "customer_id": str(cid),
                "order_id": str(oid),
                "event_type": str(rng.choice(EVENT_TYPES, p=[0.45, 0.25, 0.15, 0.15])),
                "device_type": str(rng.choice(DEVICE_TYPES, p=[0.62, 0.33, 0.05])),
                "session_duration_sec": int(rng.integers(15, 1800)),
                "page_category": str(rng.choice(CATEGORIES, p=CAT_WEIGHTS)),
                "metadata": {
                    "app_version": str(rng.choice(["3.1.0", "3.1.1", "3.2.0"])),
                    "referrer": str(rng.choice(["direct", "search", "social", "email"])),
                },
            }
            f.write(json.dumps(ev) + "\n")
    counts["clickstream_events.jsonl"] = n_events
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate seeded Olist + JSONL batches.")
    parser.add_argument("--batches", type=int, default=6, help="Number of batches to generate")
    parser.add_argument("--orders-per-batch", type=int, default=2000, help="Orders per batch")
    args = parser.parse_args()

    settings = get_settings()
    raw_dir = settings.data_dir / "raw"
    scaled_orders = max(200, int(args.orders_per_batch * settings.sample_scale))

    for idx in range(1, args.batches + 1):
        batch_id = f"batch_{idx:03d}"
        counts = generate_batch(
            output_dir=raw_dir,
            batch_id=batch_id,
            batch_index=idx,
            n_orders=scaled_orders,
            seed=settings.random_seed,
        )
        print(f"Generated {batch_id}: {counts}")


if __name__ == "__main__":
    main()
