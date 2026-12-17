# Resume Bullets (Grounded in Measured Results)

- Architected a non-intrusive **Data Quality Monitoring & Root Cause Analysis (RCA)** framework for **PySpark Medallion (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) ETL** pipelines with idempotent stage checkpointing, Quarantine routing, and SQLite/PostgreSQL metadata persistence.
- Engineered a hybrid detection engine combining **YAML declarative rules**, **rolling Z-score/IQR**, **Isolation Forest**, **PSI**, and **two-sample KS-tests**, improving fault-detection **$F_1$ from 0.609 (Great Expectations) and 0.720 (rules-only) to 0.973** with **0.0% false-positive rate** across **220 controlled fault-injection experiments** (8 fault classes, 1%–20% severities).
- Built a **lineage-aware RCA engine** tracing `job -> input_file -> table -> column`, boosting **Top-1 RCA accuracy from 78.65% to 86.98%** (**Top-3: 94.79%**, McNemar's test **$p = 3.1 \times 10^{-5}$**) while keeping pipeline runtime overhead at **6.94% $\pm$ 3.90%**.
