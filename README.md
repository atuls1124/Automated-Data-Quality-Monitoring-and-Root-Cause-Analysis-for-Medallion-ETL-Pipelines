# Automated Data Quality Monitoring and Root Cause Analysis for Medallion ETL Pipelines

> **M.Tech (IT) Research & Engineering Project** — Statistical Detection, Lineage-Based Diagnosis, and Evaluation under Controlled Fault Injection.

## Abstract

Silent data quality (DQ) failures in multi-hop Medallion (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) ETL pipelines often evade execution-level error handling, propagating corrupted records into downstream analytics. This project implements a non-intrusive, lineage-aware DQ monitoring and Root Cause Analysis (RCA) framework on PySpark. It combines declarative YAML rule checks, univariate/multivariate statistical drift detection (rolling Z-score, IQR, Isolation Forest, PSI, Kolmogorov-Smirnov test), and run-level lineage graphs (`job -> input_file -> table -> column`) to detect faults early and rank candidate root causes across an 8-class fault taxonomy.

## Architecture

See [docs/architecture.md](docs/architecture.md) for the full architecture and metadata schema.

## Dashboard Preview

![Streamlit Monitoring & RCA Dashboard](docs/assets/dashboard_demo.png)

## Quickstart (<= 5 Commands)

```powershell
# 1. Verify environment & dependencies
.\scripts\check_env.ps1

# 2. Generate / download Olist + JSON event dataset
.\.venv\Scripts\python.exe scripts\generate_dataset.py

# 3. Run the end-to-end fault injection + detection + RCA demo
.\scripts\demo.ps1

# 4. Run full test suite
.\.venv\Scripts\pytest.exe

# 5. Launch Streamlit monitoring dashboard
.\.venv\Scripts\streamlit.exe run src\dashboard\app.py
```

## Evaluation Results

Measured across **220 controlled experiments** (192 faulted across 8 fault types $\times$ 3 severities + 28 clean runs) and 10 paired overhead trials (`results/summary_metrics.json`):

| Baseline | Precision | Recall | $F_1$ | FPR | RCA Top-1 | RCA Top-3 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **B1 (Great Expectations)** | 1.000 | 0.438 | 0.609 | 0.000 | — | — |
| **B2 (YAML Rules Only)** | 1.000 | 0.563 | 0.720 | 0.000 | — | — |
| **B3 (Rules + Statistical)** | 1.000 | 0.948 | 0.973 | 0.000 | 78.65% | 86.46% |
| **B4 (Full + Lineage RCA)** | 1.000 | 0.948 | **0.973** | 0.000 | **86.98%** | **94.79%** |

- **Statistical Significance (B3 vs B4 Top-1 RCA)**: Exact McNemar's test $p = 3.1 \times 10^{-5}$.
- **Runtime Overhead**: **6.94% $\pm$ 3.90%** (95% CI: `[4.14%, 9.73%]`), well below the `< 15%` hypothesis threshold.

## Design Decisions & Limitations

- See [docs/DECISIONS.md](docs/DECISIONS.md) for architectural trade-offs (SQLite/Python scheduler fallback on Windows without Docker, non-intrusive observer pattern, seeded synthetic Olist fallback).
- See [docs/evaluation.md](docs/evaluation.md) for limitations and threats to validity.
