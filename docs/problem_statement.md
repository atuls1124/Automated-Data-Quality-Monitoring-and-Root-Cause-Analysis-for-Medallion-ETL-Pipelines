# Research Problem Statement

## 1. Problem Context & Motivation

Modern analytical data platforms rely on multi-hop **Medallion ETL pipelines** (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) to ingest heterogeneous raw sources, cleanse and conform records, and materialize dimensional star schemas for downstream Business Intelligence (BI) and Machine Learning (ML) workloads. While pipeline orchestration tools reliably catch *hard failures* (e.g., syntax errors, out-of-memory crashes, missing input paths), **silent data quality (DQ) failures**—such as gradual value drift, partial null spikes, subtle referential integrity breaks, duplicate batch loads, or category distribution shifts—frequently propagate through all layers without raising execution exceptions.

When silent DQ failures occur in production:
1. **Detection is delayed**: Anomalies are often discovered days or weeks later by downstream consumers rather than at ingestion or transformation time.
2. **Diagnosis is manual and slow**: Even when a threshold-based alert fires (e.g., a Gold fact table row-count drop), engineers must manually inspect upstream Bronze/Silver tables, partition logs, and source files to isolate the root cause.
3. **Rule-only systems are brittle**: Static declarative rules fail to capture distributional drift or multivariate anomalies, while purely statistical detectors lack semantic context and lineage to pinpoint *where* and *why* a fault originated.

## 2. Research Questions

This work investigates three formal research questions:

- **RQ1 (Detection Effectiveness)**: How accurately (in terms of Precision, Recall, $F_1$-score, False Positive Rate, and Time-to-Detection) can a hybrid monitoring layer combining declarative rule checks and multivariate/univariate statistical drift detectors identify controlled injected faults across Medallion layers?
- **RQ2 (Lineage-Aware Root Cause Analysis)**: Does automated lineage-aware drill-down (tracing `job` $\rightarrow$ `input_file` $\rightarrow$ `table` $\rightarrow$ `column` $\rightarrow$ `partition`) significantly improve Root Cause Analysis (RCA) Top-1 and Top-3 accuracy over rule and statistical checks alone?
- **RQ3 (System Overhead)**: What is the runtime latency and storage overhead introduced by a non-intrusive monitoring and lineage-capture layer on a local-mode PySpark Medallion pipeline?

## 3. Research Hypothesis

> **Hypothesis ($H_1$)**: Combining declarative rule checks, rolling statistical drift detection (Z-score, IQR, Isolation Forest, PSI, KS-test), and fine-grained run-level lineage metadata yields statistically significantly higher fault detection $F_1$-score and Top-1 root-cause identification accuracy than rule-only or rule+statistical baselines, while incurring **$< 15\%$ pipeline runtime overhead**.

## 4. Related Work & Positioning

Existing open-source data quality frameworks address validation and profiling from different angles, but typically treat **detection** and **cross-layer root-cause diagnosis** as separate concerns:

| System / Framework | Primary Paradigm | Statistical & Drift Detection | Cross-Layer Lineage RCA | Medallion Non-Intrusiveness | Key Limitation Addressed by This Work |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Great Expectations (GX)** `[VERIFY]` | Declarative Expectations (Python/JSON/YAML) | Basic column-level quantiles/bounds; limited multivariate drift out-of-the-box | None natively (requires external catalog like OpenLineage/DataHub) | Requires checkpoint/validator wrapping around dataframes | Reports *what* expectation failed, not *which* upstream file/partition caused a downstream Gold failure |
| **Soda (SodaCL)** `[VERIFY]` | YAML-based SodaCL checks & anomaly metrics | Built-in anomaly detection on time-series metrics (paid/cloud features for advanced) `[VERIFY]` | Limited to table/column check scope without automated fault taxonomy mapping | SQL/Spark engine connectors | Lacks automated fault-taxonomy classification and multi-hop drill-down ranking |
| **Amazon Deequ / PyDeequ** `[VERIFY]` | Constraint verification & metrics computation on Spark | Analyzer-based metrics + basic anomaly detection strategies (`RelativeRateOfChange`, etc.) `[VERIFY]` | None natively | Tightly coupled to Spark `VerificationSuite` code | Strong Spark scalability, but no built-in lineage-based RCA engine or incident ranking |
| **This System (Proposed)** | Hybrid YAML Rules + Statistical Drift + Lineage Graph | Rolling Z-score, IQR, Isolation Forest, PSI, two-sample KS-test | Built-in run-level lineage (`job -> file -> table -> col`) + ranked RCA + taxonomy mapping | Decoupled observer module reading run metadata & layer outputs | Unifies detection, drift analysis, and automated root-cause ranking under controlled fault evaluation |

*Note: External framework feature descriptions marked `[VERIFY]` reflect general architectural knowledge and should be cross-checked against current vendor documentation before final publication.*
