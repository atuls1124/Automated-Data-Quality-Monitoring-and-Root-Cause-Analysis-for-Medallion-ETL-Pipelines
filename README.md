# Automated Data Quality Monitoring and Root Cause Analysis for Medallion ETL Pipelines

> **M.Tech (IT) Research & Engineering Project** — Statistical Detection, Lineage-Based Diagnosis, and Evaluation under Controlled Fault Injection.

## Abstract

Silent data quality (DQ) failures in multi-hop Medallion (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) ETL pipelines often evade execution-level error handling, propagating corrupted records into downstream analytics. This project implements a non-intrusive, lineage-aware DQ monitoring and Root Cause Analysis (RCA) framework on PySpark. It combines declarative YAML rule checks, univariate/multivariate statistical drift detection (rolling Z-score, IQR, Isolation Forest, PSI, Kolmogorov-Smirnov test), and run-level lineage graphs (`job -> input_file -> table -> column`) to detect faults early and rank candidate root causes across an 8-class fault taxonomy.

## Architecture

See [docs/architecture.md](docs/architecture.md) for the full architecture and metadata schema.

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

*(Populated automatically from `results/` after running `scripts/run_experiments.py`)*

## Design Decisions & Limitations

- See [docs/DECISIONS.md](docs/DECISIONS.md) for architectural trade-offs (SQLite/Python scheduler fallback on Windows without Docker, non-intrusive observer pattern, seeded synthetic Olist fallback).
- See [docs/evaluation.md](docs/evaluation.md) for limitations and threats to validity.
