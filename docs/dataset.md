# Dataset Documentation (`docs/dataset.md`)

## 1. Overview & Provenance

This project uses the **Olist Brazilian E-Commerce** multi-table relational schema as its primary structured source, augmented with a **semi-structured JSON-lines clickstream event source** (`clickstream_events.jsonl`) to demonstrate multi-source ingestion.

- **Primary Schema**: Olist Brazilian E-Commerce Public Dataset (Kaggle, CC BY-NC-SA 4.0) `[VERIFY]`.
- **Reproducible Local Generator**: Because Kaggle CLI requires user authentication tokens, `scripts/generate_dataset.py` provides a **deterministic, seeded synthetic Olist-compatible generator** (`RANDOM_SEED=42`). It preserves the exact table names, primary/foreign key relationships, realistic log-normal price distributions, Brazilian state/category skew, and nested JSON metadata.
- **Sizing**: Controlled by `SAMPLE_SCALE` in `.env` (default `1.0`). Generates 6 batches (`batch_001`–`batch_005` as clean historical baselines + `batch_006` as the active/target batch), ~2,000 orders per batch (~25 MB total on disk, well below the 2 GB laptop limit).

## 2. Schema Summary

| Source File | Format | Primary Key | Foreign Keys | Approx Rows / Batch (`scale=1.0`) |
| :--- | :--- | :--- | :--- | :--- |
| `olist_orders_dataset.csv` | CSV | `order_id` | `customer_id` | 2,000 |
| `olist_order_items_dataset.csv` | CSV | `(order_id, order_item_id)` | `order_id`, `product_id`, `seller_id` | ~2,300 |
| `olist_customers_dataset.csv` | CSV | `customer_id` | — | 1,800 |
| `olist_products_dataset.csv` | CSV | `product_id` | — | 400 |
| `olist_order_payments_dataset.csv` | CSV | `(order_id, payment_sequential)` | `order_id` | 2,000 |
| `olist_sellers_dataset.csv` | CSV | `seller_id` | — | 200 |
| `olist_order_reviews_dataset.csv` | CSV | `review_id` | `order_id` | 2,000 |
| `clickstream_events.jsonl` | JSONL | `event_id` | `customer_id`, `order_id` | 4,000 |

## 3. Using Real Kaggle Data (Optional)

If you have Kaggle API credentials (`~/.kaggle/kaggle.json`), you may download the original Olist CSVs into `data/raw/kaggle/` using:
```bash
kaggle datasets download -d olistbr/brazilian-ecommerce -p data/raw/kaggle --unzip
```
