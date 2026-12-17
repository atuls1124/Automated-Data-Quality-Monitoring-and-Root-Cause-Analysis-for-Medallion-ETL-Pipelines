# M.Tech Viva Voce Q&A (`docs/VIVA_QA.md`)

25 likely viva questions covering research framing, architectural trade-offs, statistical methods, reliability, and limitations.

1. **Why did you choose a Medallion (Bronze/Silver/Gold) architecture instead of a single-stage ETL?**
   Medallion separates raw immutable ingestion (Bronze), conformed cleansing with Quarantine (Silver), and analytical star schemas (Gold). This mirrors enterprise lakehouses and lets us study how silent faults propagate across hops.
2. **What makes your monitoring layer "non-intrusive"?**
   The Spark transformation functions (`src/etl/medallion.py`) contain zero `assert` statements or inline DQ checks. The monitoring modules inspect persisted Parquet outputs and metadata logs post-stage, enabling independent toggling and clean A/B overhead benchmarking.
3. **Why use PySpark in local mode instead of pure Pandas?**
   PySpark provides partitioned Parquet I/O, distributed-ready schema enforcement, and realistic JVM/Spark execution semantics, while `local[4]` keeps experiments reproducible on a single 16 GB Windows laptop.
4. **Why did you fall back to SQLite and a Python scheduler locally?**
   Docker and PostgreSQL were not installed on the target Windows 11 machine (`docs/ENV.md`). SQLAlchemy abstracts the metadata store so the exact same code runs on SQLite locally and PostgreSQL in `docker/docker-compose.yml`.
5. **How do you guarantee idempotency on pipeline reruns?**
   `src/etl/scheduler.py` checks `pipeline_run_log` for `(batch_id, stage)` with `status == 'COMPLETED'` and skips completed stages. When `force=True`, Parquet writes use deterministic `overwrite` per `batch_id` partition.
6. **How does crash-resume work?**
   Each stage (`bronze`, `silver`, `gold`) records `RUNNING` $\rightarrow$ `COMPLETED` or `FAILED` in `pipeline_run_log`. After a crash, rerunning `run_pipeline(batch_id)` skips completed stages and resumes from the failed stage (verified in `tests/test_etl.py`).
7. **Why route invalid Silver rows to a Quarantine table instead of dropping them?**
   Dropping rows silently causes unexplained Bronze-to-Gold reconciliation gaps. Quarantine preserves malformed payloads with `rejection_reason` and `run_id` for auditability and replay.
8. **Why include both Olist CSVs and a JSONL clickstream source?**
   Real pipelines ingest heterogeneous formats. Combining relational CSVs with nested JSONL (`clickstream_events.jsonl`) tests schema flattening, multi-source lineage, and cross-format DQ checks.
9. **Why use a synthetic Olist-compatible generator instead of downloading directly from Kaggle?**
   Kaggle CLI requires user API credentials. A seeded generator (`scripts/generate_dataset.py`, `RANDOM_SEED=42`) guarantees zero-auth, 100% reproducible multi-batch execution out of the box.
10. **What are the 8 fault types in your taxonomy, and why those 8?**
    `column_dropped`, `null_spike`, `duplicate_load`, `late_missing_file`, `value_drift`, `outlier_injection`, `referential_break`, and `category_distribution_shift`. They span schema, completeness, uniqueness, timeliness, numeric distribution, relational integrity, and categorical drift.
11. **Why test at 1%, 5%, and 20% severities?**
    20% represents obvious outages; 5% represents moderate degradation; 1% tests sensitivity to subtle silent faults near the noise floor.
12. **Why do you need statistical checks if you already have YAML rule checks?**
    Static rules catch structural violations (nulls, duplicates, out-of-range, missing columns) but miss *in-range* distributional shifts (`value_drift`, `category_distribution_shift`) where every row individually satisfies schema and range constraints.
13. **Explain the difference between PSI and the two-sample KS test in your system.**
    PSI measures discrete/categorical distribution divergence (`sum((q - p) * ln(q / p))`) and is ideal for `customer_state` or `payment_type`. The KS test is non-parametric over continuous empirical CDFs (`price`, `payment_value`).
14. **Why add a practical significance guard (`ks_stat >= 0.05`) to the KS test?**
    With large sample sizes ($N > 2000$), tiny, benign sampling fluctuations can yield $p < 0.01$. Requiring `ks_stat >= 0.05` prevents false positives on clean runs.
15. **What role does Isolation Forest play alongside Z-score and IQR?**
    Z-score and IQR are univariate per-metric detectors. Isolation Forest operates on the standardized vector of all table/column metrics simultaneously, capturing multivariate anomalies across correlated metrics.
16. **Why include Great Expectations (B1) as a baseline?**
    Great Expectations is the industry-standard open-source declarative DQ tool. Comparing against it quantifies the value of cross-table FK/reconciliation rules (B2), statistical drift (B3), and lineage RCA (B4).
17. **How does lineage-aware RCA (B4) improve over B3 (no lineage)?**
    Without lineage, downstream Gold failures (e.g., `fact_order_items` reconciliation) compete directly with upstream Bronze/Silver signals. Lineage propagation traces Gold/Silver symptoms back to the originating Bronze table and raw `source_file`.
18. **How do you measure RCA accuracy?**
    Using Top-1 and Top-3 accuracy against the `FaultGroundTruth` `(table_name, fault_type)` (and `(table_name, column_name)`), checking whether the true root cause is ranked #1 or within the top 3 candidates.
19. **Which statistical significance test did you use for B3 vs B4, and why?**
    Exact **McNemar's binomial test**, because B3 and B4 are evaluated on the exact same paired 192 faulted experiments with binary (correct/incorrect) RCA outcomes.
20. **How did you ensure the 220-experiment runner is reliable?**
    `scripts/run_experiments.py` flushes each experiment row immediately to `results/experiments.csv` and skips already-recorded `experiment_id`s on restart, making it fully resumable.
21. **What is the storage overhead of the monitoring layer?**
    Only compact summary metrics, check results, lineage edges, and incident JSON/Markdown files are stored in `dq_monitor.db` and `incidents/`—no duplicate copies of raw data are kept by the monitor.
22. **What happens if a fault is injected in a column not covered by `dq_rules.yaml`?**
    If the column is tracked in `StatisticalEngine` (`NUMERIC_TARGETS` / `CATEGORICAL_TARGETS`), statistical drift still flags it; otherwise, it would be missed—a known limitation of configured target scopes.
23. **Could `category_distribution_shift` or `value_drift` trigger false positives under seasonal business changes?**
    Yes. Rolling baselines assume stationarity across recent batches; seasonal spikes (e.g., Black Friday) would require seasonal-aware baselines or human-in-the-loop threshold tuning.
24. **How would this scale to 100 GB+ in production?**
    Replace local SQLite with PostgreSQL (`docker/docker-compose.yml`), swap `pd.read_parquet` in `RuleEngine`/`StatisticalEngine` with Spark SQL aggregations, and run on a Spark cluster with Airflow orchestration (`docker/dags/medallion_dq_dag.py`).
25. **Why did you skip (or make optional) the LLM assistant layer?**
    Per project scope, the LLM layer is optional and requires an external API key in `.env`. Without a key, skipping it keeps the core research evaluation 100% deterministic, offline-reproducible, and zero-cost.
