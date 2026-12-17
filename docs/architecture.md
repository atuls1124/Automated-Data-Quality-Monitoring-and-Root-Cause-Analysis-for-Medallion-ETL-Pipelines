# System Architecture (`docs/architecture.md`)

## 1. High-Level Overview

The system implements a **three-layer Medallion ETL architecture** (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) paired with a **non-intrusive Monitoring & Root Cause Analysis (RCA) Layer**. The ETL transformations remain decoupled from quality evaluation: the monitoring layer inspects persisted layer outputs, run logs, and lineage graphs after each stage or run.

```mermaid
flowchart LR
    subgraph Sources["Raw Data Sources"]
        CSV["Olist Multi-Table CSVs"]
        JSON["Semi-Structured Event/Log JSON"]
    end

    subgraph Medallion["Medallion ETL Pipeline (PySpark Local Mode)"]
        B["Bronze Layer<br/>Raw + source_file, ingest_ts, run_id"]
        S["Silver Layer<br/>Dedup, Type Cast, Null Handling"]
        Q["Quarantine Table<br/>Rejected / Malformed Rows"]
        G["Gold Layer<br/>Star Schema: Fact + Dimensions"]
        B --> S
        S --> Q
        S --> G
    end

    subgraph Monitor["Non-Intrusive Monitoring & RCA Layer"]
        R["Rule Engine<br/>(YAML Checks)"]
        ST["Statistical & Drift Engine<br/>(Z-score, IQR, IForest, PSI, KS)"]
        LIN["Lineage Tracker<br/>(job -> file -> table -> col)"]
        RCA["Root Cause Engine<br/>(Drill-down & Ranking)"]
        R --> RCA
        ST --> RCA
        LIN --> RCA
    end

    subgraph Store["Metadata & Incident Store (SQLite / PostgreSQL)"]
        DB[("pipeline_run_log<br/>dq_results<br/>dq_metrics_history<br/>lineage<br/>incidents")]
    end

    CSV --> B
    JSON --> B
    B -.-> Monitor
    S -.-> Monitor
    G -.-> Monitor
    Monitor --> DB
    RCA --> INC["Incident Reports<br/>(Markdown + JSON)"]
```

## 2. Medallion Layers

1. **Bronze Layer (Raw Ingestion)**
   - Ingests multi-table CSVs (Olist e-commerce schema: orders, order_items, customers, products, payments, sellers, reviews) and semi-structured JSON event logs (`clickstream_events.jsonl`).
   - Preserves raw payloads unchanged and appends audit metadata columns: `source_file`, `ingest_ts`, and `run_id`.
   - **Idempotency**: Tracked by `(batch_id, table_name)` in `pipeline_run_log`; re-running an already-committed batch skips or overwrites the partition deterministically without creating duplicates.

2. **Silver Layer (Conformed & Cleansed)**
   - Performs deterministic deduplication on primary keys, explicit type casting (timestamps, decimals, integers), and null/range sanitization.
   - Records failing critical structural constraints (e.g., unparseable keys, negative prices, malformed JSON) are routed to a **Quarantine** table with `rejection_reason` and `run_id` rather than silently dropped.

3. **Gold Layer (Analytical Star Schema)**
   - Materializes a star schema optimized for analytical queries:
     - **Fact Table**: `fact_order_items` (partitioned by `order_purchase_month`, indexed/ordered by `order_id`, `product_id`, `customer_id`).
     - **Dimension Tables**: `dim_customers`, `dim_products`, `dim_sellers`, `dim_dates`, plus aggregated `agg_daily_events` from the JSON event stream.

## 3. Non-Intrusive Monitoring Layer

1. **Rule Checks (`configs/dq_rules.yaml`)**
   - **Completeness**: Non-null rate thresholds per critical column.
   - **Uniqueness**: Primary key duplicate rate $= 0$.
   - **Range**: Numeric bounds (e.g., `price >= 0`, `payment_value >= 0`).
   - **Referential Integrity**: Foreign key match rate between `order_items` $\rightarrow$ `orders`, `orders` $\rightarrow$ `customers`, etc.
   - **Schema Drift**: Expected column set vs observed schema (detects dropped/renamed columns).
   - **Freshness**: Maximum age of `ingest_ts` / `order_purchase_timestamp`.
   - **Source-vs-Target Reconciliation**: Row count and sum conservation across Bronze $\rightarrow$ Silver (+ Quarantine) $\rightarrow$ Gold.

2. **Statistical & Drift Checks**
   - Computes per-run profile metrics (`row_count`, `null_rate`, `mean`, `std`, `distinct_count`, `category_distribution`) stored in `dq_metrics_history`.
   - **Univariate Temporal Anomaly**: Rolling Z-score and Interquartile Range (IQR) against historical baseline runs.
   - **Multivariate Anomaly**: `IsolationForest` over standardized table-level metric vectors.
   - **Distribution Drift**: Population Stability Index (PSI) for categorical/binned numeric columns and two-sample Kolmogorov-Smirnov (KS) test for continuous columns against the reference baseline.

3. **Lineage Metadata (`lineage` table)**
   - Records directed edges per `run_id`: `job_name` $\rightarrow$ `input_file` $\rightarrow$ `target_table` $\rightarrow$ `columns_json`.
   - Enables backward traversal from any Gold/Silver anomaly to its exact upstream Bronze table, source file, and column.

4. **Root Cause Engine**
   - Triggered whenever any rule or statistical check alerts.
   - Performs **lineage-aware drill-down**:
     1. Traces failing downstream tables/columns back to upstream tables and `source_file`s.
     2. Evaluates per-column, per-partition, and per-source-file anomaly scores.
     3. Maps failure signatures (e.g., `schema_drift` + missing col $\rightarrow$ `column_dropped`; `uniqueness_fail` + row count surge $\rightarrow$ `duplicate_load`) to the **8-class Fault Taxonomy**.
     4. Ranks candidate root causes `(table, column, fault_type, confidence)` and emits structured **Incident Reports** in Markdown and JSON.

## 4. Metadata Store Schema

| Table | Purpose | Key Columns |
| :--- | :--- | :--- |
| `pipeline_run_log` | Stage checkpointing, idempotency, resume state, runtime | `run_id`, `batch_id`, `stage`, `status`, `started_at`, `ended_at`, `duration_sec`, `row_count` |
| `dq_results` | Individual rule & statistical check outcomes per run | `id`, `run_id`, `layer`, `table_name`, `column_name`, `check_name`, `check_type`, `status`, `metric_value`, `threshold` |
| `dq_metrics_history` | Historical time-series of column/table profiles | `id`, `run_id`, `layer`, `table_name`, `column_name`, `metric_name`, `metric_value`, `recorded_at` |
| `lineage` | Directed lineage edges per run | `id`, `run_id`, `job_name`, `source_entity`, `target_entity`, `columns_json`, `edge_type` |
| `incidents` | Ranked RCA incidents & taxonomy mappings | `incident_id`, `run_id`, `top_cause_table`, `top_cause_column`, `predicted_fault_type`, `ranked_causes_json`, `report_path` |
