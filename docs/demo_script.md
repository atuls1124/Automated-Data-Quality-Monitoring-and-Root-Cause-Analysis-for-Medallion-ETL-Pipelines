# 3-Minute Live Demo Script (`docs/demo_script.md`)

**Total Time**: ~3 minutes | **Command**: `.\scripts\demo.ps1` (or `make demo`)

---

## 0:00 – 0:45 | Problem & Architecture Setup
- **Say**: "Modern Medallion ETL pipelines (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) fail loudly on syntax or infrastructure crashes, but **silent data quality failures**—like gradual value drift, partial null spikes, or broken foreign keys—pass through undetected and are diagnosed manually."
- **Show**: `docs/architecture.md` diagram — highlight the **non-intrusive Monitoring & RCA Layer** sitting beside PySpark Bronze/Silver/Gold + Quarantine.

## 0:45 – 1:45 | Live Fault Injection, Detection & Lineage RCA
- **Run**:
  ```powershell
  .\scripts\demo.ps1
  ```
- **Narrate what happens live**:
  1. Ensures 5 clean historical batches (`batch_001`–`batch_005`) are profiled in `dq_metrics_history`.
  2. Injects a controlled **`value_drift`** fault (20% severity) into `olist_order_items_dataset.csv` (`order_items.price`).
  3. Executes the PySpark Medallion ETL (`bronze -> silver -> gold`), capturing run-level lineage edges (`file_to_bronze`, `bronze_to_silver`, `silver_to_gold`).
  4. Runs the non-intrusive YAML Rule Engine + Statistical Engine (Z-score, IQR, Isolation Forest, PSI, KS-test).
  5. Triggers `RootCauseEngine`, which traces the failing checks back through the lineage graph to `order_items.price` (`olist_order_items_dataset.csv`) and generates a Markdown + JSON incident report in `incidents/`.

## 1:45 – 2:30 | Streamlit Dashboard Drill-Down
- **Run**:
  ```powershell
  .\.venv\Scripts\streamlit.exe run src\dashboard\app.py
  ```
- **Show**:
  - **Quality Trends & Runs**: Overall check pass rate and batch-over-batch trend.
  - **Incidents & Lineage Drill-Down**: Select the newly generated incident, inspect the ranked candidate causes, lineage path, and Markdown incident report.
  - **Evaluation Benchmarks**: 220-experiment comparison across Great Expectations (B1), YAML Rules (B2), Rules+Stats (B3), and Full System with Lineage RCA (B4).

## 2:30 – 3:00 | Wrap-Up & Key Takeaway
- **Say**: "By combining declarative rules, statistical drift detection, and run-level lineage, we achieve higher detection $F_1$ and Top-1 root-cause accuracy than rules or statistics alone, while keeping runtime overhead low and preserving full crash-resume idempotency."
