# Automated Data Quality Monitoring & Root Cause Analysis for Medallion ETL Pipelines
## M.Tech (IT) Project Presentation (10 Slides)

---

### Slide 1: Title & Motivation
- **Title**: Automated Data Quality Monitoring and Root Cause Analysis for Medallion ETL Pipelines: Statistical Detection, Lineage-Based Diagnosis, and Evaluation under Controlled Fault Injection
- **Problem**: Silent data quality failures pass through ETL pipelines without raising execution errors, leading to late detection and manual root-cause debugging.

---

### Slide 2: Research Questions & Hypothesis
- **RQ1**: How accurately can rule-based + statistical checks detect controlled injected faults?
- **RQ2**: Does lineage-aware drill-down improve root-cause identification over checks alone?
- **RQ3**: What is the runtime and storage overhead of the monitoring layer?
- **Hypothesis ($H_1$)**: Combining YAML rules, statistical drift detection, and run-level lineage yields higher detection $F_1$ and Top-1 RCA accuracy than either alone, with $<15\%$ runtime overhead.

---

### Slide 3: Related Work & Positioning
- **Great Expectations (GX)**: Strong declarative column expectations; lacks native cross-layer lineage RCA.
- **Soda (SodaCL)**: Declarative YAML checks; lacks automated fault-taxonomy ranking.
- **Amazon Deequ**: Spark-native constraints; tightly coupled to Spark code, no lineage RCA.
- **Proposed System**: Non-intrusive observer combining YAML rules + 5 statistical/drift detectors + lineage graph RCA.

---

### Slide 4: System Architecture
- **Bronze**: Raw CSV (Olist) + JSONL (Clickstream) + `source_file`, `ingest_ts`, `run_id`.
- **Silver**: Dedup, type casting, null/range sanitization, **Quarantine** table for rejected rows.
- **Gold**: Star Schema (`fact_order_items` partitioned by month, `dim_*`, `agg_daily_events`).
- **Monitoring & RCA**: Decoupled observer writing to `pipeline_run_log`, `dq_results`, `dq_metrics_history`, `lineage`, `incidents`.

---

### Slide 5: Reliability & Engineering Rigor
- **Idempotency**: Deterministic overwrites + `pipeline_run_log` stage-skipping on reruns.
- **Crash-Resume**: Stage-level checkpointing resumes from the last incomplete stage (`tests/test_etl.py`).
- **Windows Local Mode**: Python 3.11 `.venv`, OpenJDK 21, `HADOOP_HOME` `winutils`, SQLite + Python scheduler fallback (with Docker/Airflow/PostgreSQL configs included).

---

### Slide 6: Controlled Fault Injection Taxonomy (8 Classes)
1. `column_dropped` (schema drift)
2. `null_spike` (completeness)
3. `duplicate_load` (uniqueness)
4. `late_missing_file` (freshness)
5. `value_drift` (numeric scale shift)
6. `outlier_injection` (extreme values)
7. `referential_break` (orphan FKs)
8. `category_distribution_shift` (categorical skew)
- Tested at **1%, 5%, 20% severities** + clean runs (**220 total experiments**).

---

### Slide 7: Detection & Statistical Methods
- **YAML Rules**: Completeness, uniqueness, range, FK integrity, schema drift, freshness, reconciliation.
- **Statistical & Drift**:
  - Rolling Z-score & IQR (univariate temporal)
  - Isolation Forest (multivariate table-level)
  - Population Stability Index (PSI) for categorical drift
  - Two-sample Kolmogorov-Smirnov (KS) test for continuous drift

---

### Slide 8: Lineage-Aware Root Cause Analysis (RCA)
- Captures `job -> input_file -> table -> column` edges per `run_id`.
- Traces downstream Gold/Silver symptoms backward to originating Bronze/raw entities.
- Maps check signatures to the 8-class fault taxonomy and emits ranked **Markdown + JSON** incident reports.

---

### Slide 9: Experimental Results & Ablation
- **Baselines**: B1 (Great Expectations), B2 (YAML Rules), B3 (Rules + Statistical), B4 (Full + Lineage RCA).
- **Findings**: See `results/summary_metrics.json` and `results/plots/` (baseline comparison, fault $\times$ severity heatmap, McNemar's test B3 vs B4, runtime/storage overhead).

---

### Slide 10: Limitations, Future Work & Demo
- **Limitations**: Single-node local Spark; rolling baselines assume stationarity across recent batches; configured target columns.
- **Future Work**: Seasonal baseline modeling, Spark cluster + Airflow deployment, optional LLM incident explainer.
- **Live Demo**: `.\scripts\demo.ps1` + Streamlit dashboard.
