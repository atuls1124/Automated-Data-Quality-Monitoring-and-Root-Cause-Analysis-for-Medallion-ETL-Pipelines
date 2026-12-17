# Automated Data Quality Monitoring and Root Cause Analysis for Medallion ETL Pipelines: Statistical Detection, Lineage-Based Diagnosis, and Evaluation under Controlled Fault Injection

**M.Tech (Information Technology) Project Report**

---

## Abstract

Silent data quality (DQ) failures in multi-hop Medallion (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) Extract-Transform-Load (ETL) pipelines evade conventional execution-level error handling, propagating corrupted or drifted records into downstream analytical star schemas. Existing open-source validation frameworks focus primarily on declarative single-table rules and lack automated cross-layer root-cause diagnosis. We present a non-intrusive, lineage-aware DQ monitoring and Root Cause Analysis (RCA) framework built on PySpark. Our system decouples quality observation from ETL transformations and integrates: (1) YAML-configured declarative rules (completeness, uniqueness, range, referential integrity, schema drift, freshness, and cross-layer reconciliation), (2) univariate, multivariate, and distributional statistical detectors (rolling Z-score, IQR, Isolation Forest, Population Stability Index, and two-sample Kolmogorov-Smirnov test), and (3) run-level lineage graphs (`job -> input_file -> table -> column`) that trace downstream anomalies back to their originating Bronze/raw entities and rank candidate root causes across an 8-class fault taxonomy. Evaluated across **220 controlled fault-injection experiments** (8 fault types $\times$ 3 severities $\times$ 8 repeats plus 28 clean runs) on a multi-table Olist e-commerce and JSONL clickstream pipeline, our full system (B4) achieves **$F_1 = 0.9733$** with **0.0% false-positive rate**, outperforming Great Expectations (B1, $F_1 = 0.6087$) and rules-only monitoring (B2, $F_1 = 0.7200$). Lineage-aware RCA improves Top-1 root-cause accuracy from **78.65%** (B3, no lineage) to **86.98%** (B4, Top-3: **94.79%**), a statistically significant gain (exact McNemar's test $p = 3.1 \times 10^{-5}$), while incurring only **6.94% $\pm$ 3.90%** pipeline runtime overhead.

---

## I. Introduction

Enterprise data platforms increasingly adopt the **Medallion architecture**—progressing from raw immutable **Bronze** ingestion, through conformed and quarantined **Silver** cleansing, to **Gold** dimensional star schemas. While orchestration engines reliably detect *hard failures* (e.g., missing directories, JVM out-of-memory errors, or schema parse exceptions), **silent data quality failures**—such as gradual numeric scale drift, subtle category skew, partial null spikes, duplicate batch loads, or orphaned foreign keys—frequently complete without raising pipeline exceptions.

Silent DQ failures create two compounding operational bottlenecks:
1. **Late Detection**: Static schema and null checks fail to catch in-range distributional shifts (`value_drift`, `category_distribution_shift`), delaying discovery until downstream BI dashboards or ML models degrade.
2. **Manual Root Cause Analysis**: When a Gold-layer reconciliation or business-metric alert fires, data engineers must manually trace backward across Spark jobs, Silver transformations, Bronze partitions, and raw source files to isolate the offending table, column, and fault mechanism.

To address these challenges, we investigate three research questions:
- **RQ1 (Detection Effectiveness)**: How accurately can a hybrid monitoring layer combining declarative rules and statistical drift detectors identify controlled injected faults across Medallion layers?
- **RQ2 (Lineage-Aware Diagnosis)**: Does automated lineage-aware drill-down significantly improve Top-1 and Top-3 root-cause identification accuracy over rule and statistical checks alone?
- **RQ3 (System Overhead)**: What is the runtime and storage overhead introduced by a non-intrusive monitoring and lineage-capture layer?

Our central hypothesis ($H_1$) is that unifying YAML rules, rolling statistical drift detection, and fine-grained run-level lineage yields higher detection $F_1$ and Top-1 RCA accuracy than either rules or statistics alone, while keeping pipeline runtime overhead below 15%.

---

## II. Related Work

Several open-source frameworks address automated data validation, though they differ in paradigm, statistical depth, and lineage integration:

- **Great Expectations (GX)** `[VERIFY]`: Provides a rich library of declarative column and table *Expectations*. However, GX validates individual datasets in isolation; it does not natively maintain cross-layer Medallion lineage graphs or rank upstream root causes when downstream tables fail.
- **Soda (SodaCL)** `[VERIFY]`: Offers human-readable YAML checks and time-series metric anomaly detection across SQL/Spark engines `[VERIFY]`, but lacks an integrated fault-taxonomy classifier and automated multi-hop RCA ranking.
- **Amazon Deequ / PyDeequ** `[VERIFY]`: Computes Spark-native constraint metrics and supports basic anomaly strategies (`RelativeRateOfChange`) `[VERIFY]`, but embeds validation tightly inside Spark application code and provides no lineage-based incident drill-down.

In contrast, our framework implements a **non-intrusive observer** that leaves PySpark ETL code free of validation assertions, combines 7 rule families with 5 statistical/drift detectors, and couples alerts to a run-level lineage store for automated fault-taxonomy ranking.

---

## III. Methodology

### A. Medallion ETL Pipeline & Reliability Guarantees

The ETL pipeline (`src/etl/medallion.py`) processes two heterogeneous sources: 7 relational CSV tables following the Olist Brazilian e-commerce schema (`orders`, `order_items`, `customers`, `products`, `payments`, `sellers`, `reviews`) and a semi-structured JSON-lines clickstream (`clickstream_events.jsonl`).

1. **Bronze Layer**: Ingests raw CSV and flattened JSONL payloads unchanged, appending `source_file`, `ingest_ts`, and `run_id` audit columns.
2. **Silver Layer & Quarantine**: Performs primary-key deduplication, explicit type casting, and null/negative-value filtering. Invalid records are routed to a dedicated `quarantine` Parquet table with `source_table`, `rejection_reason`, and `run_id` rather than silently dropped.
3. **Gold Layer**: Materializes a star schema comprising `fact_order_items` (partitioned by `order_purchase_month`), `dim_customers`, `dim_products`, `dim_sellers`, `dim_dates`, and `agg_daily_events`.

**Idempotency and Crash-Resume**: `src/etl/scheduler.py` logs stage transitions (`RUNNING`, `COMPLETED`, `FAILED`) in `pipeline_run_log`. Re-running a completed `batch_id` skips completed stages without duplicating records; after a mid-pipeline crash, execution resumes from the last incomplete stage (verified via `tests/test_etl.py`).

### B. Non-Intrusive Monitoring Layer

The monitoring layer inspects persisted Parquet outputs and metadata tables post-stage:

1. **Declarative Rule Engine (`src/monitoring/rules.py`)**: Configured via `configs/dq_rules.yaml`, evaluating:
   - *Completeness* (non-null/non-empty rates), *Uniqueness* (composite PK duplicate rate), *Range* (numeric min/max bounds), *Schema Drift* (required column set difference), *Freshness* (table presence and minimum row thresholds), *Referential Integrity* (cross-table Silver FK match rates), and *Reconciliation* (Silver-to-Gold row conservation).
2. **Statistical & Drift Engine (`src/monitoring/statistical.py`)**: Extracts per-run metrics (`row_count`, `null_rate`, `mean`, `std`, `p99`, `distinct_count`, `cat_entropy`) into `dq_metrics_history` and runs:
   - *Rolling Z-score* ($|x - \mu| / \max(\sigma, \epsilon) > 3.5$) and *IQR* ($k = 3.0$, 5% relative spread floor $\epsilon$) against historical clean runs.
   - *Isolation Forest* (`contamination=0.01`, `decision_function < -0.05`) over standardized per-table metric vectors.
   - *Population Stability Index (PSI)* ($\text{PSI} > 0.20$) on categorical columns and *two-sample Kolmogorov-Smirnov (KS) test* ($p < 0.01$ and $D \ge 0.05$) on continuous numeric columns against a reference baseline batch.

### C. Lineage Tracking & Root Cause Analysis Engine

During each run, the pipeline records directed edges in `lineage` (`file_to_bronze`, `bronze_to_silver`, `silver_to_gold`). On any `FAIL` alert, `RootCauseEngine` (`src/monitoring/rca.py`):
1. Traverses the reverse lineage graph from failing Gold/Silver entities back to their originating Bronze table and `raw:<filename>`.
2. Maps failing check signatures to the **8-class Fault Taxonomy** (`column_dropped`, `late_missing_file`, `null_spike`, `duplicate_load`, `referential_break`, `category_distribution_shift`, `outlier_injection`, `value_drift`).
3. Aggregates weighted evidence scores per `(table_name, column_name, fault_type)`, ranks candidates, persists an `Incident` row, and emits Markdown and JSON incident reports.

---

## IV. Experimental Setup

### A. Environment & Dataset

Experiments were executed on a Windows 11 workstation (15.86 GB RAM, 8 logical cores, Python 3.11.9, OpenJDK 21, PySpark 3.5.10 `local[4]`, SQLite metadata store; see `docs/ENV.md`). Six deterministic batches (`batch_001`–`batch_006`, 2,000 orders and 4,000 clickstream events per batch) were generated using `scripts/generate_dataset.py` (`RANDOM_SEED=42`). Batches 1–5 serve as the clean historical baseline; `batch_006` is the perturbation target.

### B. Controlled Fault Injection & Baselines

`faults/injector.py` injects 8 fault classes at 3 severities (`1%`, `5%`, `20%` of rows) across 8 random seeds (192 faulted runs) plus 28 clean runs (**220 total experiments**), saving results incrementally to `results/experiments.csv`. We compare four systems:
- **B1**: Great Expectations (`great_expectations==0.18.21`) single-table expectations.
- **B2**: Custom YAML `RuleEngine` only.
- **B3**: `RuleEngine` + `StatisticalEngine` + `RootCauseEngine` *without* lineage (`use_lineage=False`).
- **B4**: Full proposed system with lineage-aware RCA (`use_lineage=True`).

We additionally run 4 ablation variants (removing Rules, Z-score/IQR, PSI/KS Drift, or Isolation Forest) and a 10-trial paired overhead benchmark (`results/overhead.csv`).

---

## V. Results

### A. Fault Detection Performance (RQ1)

| Baseline | Precision | Recall | $F_1$ | FPR | Mean TTD (s) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **B1 (Great Expectations)** | 1.0000 | 0.4375 | 0.6087 | 0.0000 | 6.796 $\pm$ 1.308 |
| **B2 (YAML Rules Only)** | 1.0000 | 0.5625 | 0.7200 | 0.0000 | 6.822 $\pm$ 1.305 |
| **B3 (Rules + Statistical)** | 1.0000 | 0.9479 | **0.9733** | 0.0000 | 8.001 $\pm$ 1.312 |
| **B4 (Full + Lineage RCA)** | 1.0000 | 0.9479 | **0.9733** | 0.0000 | 8.003 $\pm$ 1.312 |

B1 and B2 achieve 0.0% FPR but miss distributional faults (`value_drift`, `category_distribution_shift`, and subtle `outlier_injection`), yielding $F_1 = 0.6087$ and $0.7200$, respectively. Adding the statistical and drift engine (B3/B4) raises recall from `0.5625` to `0.9479` ($F_1 = 0.9733$) while maintaining **0.0% FPR** across all 28 clean runs.

### B. Root Cause Analysis & Significance Testing (RQ2)

| System | Top-1 Accuracy (Mean $\pm$ Std) | 95% CI | Top-3 Accuracy (Mean $\pm$ Std) | 95% CI |
| :--- | :---: | :---: | :---: | :---: |
| **B3 (No Lineage)** | 0.7865 $\pm$ 0.4109 | [0.7280, 0.8449] | 0.8646 $\pm$ 0.3431 | [0.8157, 0.9134] |
| **B4 (With Lineage)** | **0.8698 $\pm$ 0.3374** | [0.8218, 0.9178] | **0.9479 $\pm$ 0.2228** | [0.9162, 0.9796] |

An exact **McNemar's test** comparing B3 vs. B4 on Top-1 RCA across the 192 faulted runs yields `b3_wrong_b4_right = 16`, `b3_right_b4_wrong = 0`, **$p = 3.1 \times 10^{-5}$**, confirming that lineage-aware propagation significantly improves root-cause identification—most notably on `referential_break` (0.0000 $\rightarrow$ 0.6667 Top-1).

### C. Ablation Study

| Variant | Precision | Recall | $F_1$ | $\Delta F_1$ |
| :--- | :---: | :---: | :---: | :---: |
| **Full B4** | 1.0000 | 0.9479 | **0.9733** | — |
| **No Rules** | 1.0000 | 0.6562 | 0.7925 | -0.1808 |
| **No Z-score / IQR** | 1.0000 | 0.8646 | 0.9274 | -0.0459 |
| **No Drift (PSI / KS)** | 1.0000 | 0.8698 | 0.9304 | -0.0429 |
| **No Isolation Forest** | 1.0000 | 0.9479 | 0.9733 | 0.0000 |

### D. Runtime & Storage Overhead (RQ3)

Across 10 paired trials, pipeline execution without monitoring averaged **6.5675 $\pm$ 0.2407 s**, while full monitoring + lineage averaged **7.0182 $\pm$ 0.2404 s**, representing a **6.94% $\pm$ 3.90%** runtime overhead (95% CI: `[4.14%, 9.73%]`), well within the `<15%` hypothesis bound. Storage overhead was **+5.59%** (`0.9400 MB` $\rightarrow$ `0.9925 MB` per batch).

---

## VI. Discussion & Threats to Validity

Our results confirm Hypothesis $H_1$: combining declarative rules, statistical drift checks, and lineage-aware RCA achieves $F_1 = 0.9733$ and 86.98% Top-1 RCA accuracy with 6.94% runtime overhead. Honest limitations include:
1. **1% Severity Boundary**: `referential_break` at 1% severity (`0.99` match rate) sits at the `min_match_rate: 0.99` threshold, accounting for 8 of the 10 false negatives.
2. **Value Drift vs. Outlier Confusion**: At low `value_drift` severities, `std` spikes occasionally caused `outlier_injection` to outrank `value_drift` in Top-1 RCA (Top-1 `0.2917`, Top-3 `0.9167`).
3. **Isolation Forest Redundancy**: With only 5 historical batches and a conservative `-0.05` score threshold, Isolation Forest added no unique detections beyond Z-score/IQR and PSI/KS.
4. **Stationarity & Local Scale**: Synthetic batches are stationary; real seasonal traffic requires seasonal baseline windows, and cluster-scale Spark I/O was not benchmarked.

---

## VII. Conclusion

We designed, implemented, and empirically evaluated a non-intrusive, lineage-aware DQ monitoring and RCA framework for PySpark Medallion pipelines. Across 220 controlled experiments, the hybrid system significantly outperformed Great Expectations and rules-only baselines in detection $F_1$ (`0.9733`) and outperformed non-lineage RCA in Top-1 accuracy (`86.98%`, $p = 3.1 \times 10^{-5}$) at `6.94%` runtime overhead.

---

## References

1. Project Repository Artifacts: `docs/problem_statement.md`, `docs/architecture.md`, `docs/evaluation.md`, `results/summary_metrics.json`.
2. Great Expectations Documentation (`great_expectations==0.18.21`) `[VERIFY]`.
3. Apache Spark 3.5.10 Documentation (`pyspark==3.5.10`) `[VERIFY]`.
4. Olist Brazilian E-Commerce Public Dataset Schema (Kaggle) `[VERIFY]`.
5. Soda Core / SodaCL & Amazon Deequ architectural comparisons `[VERIFY]`.
