# Key Architectural & Engineering Decisions (`docs/DECISIONS.md`)

This log records key technical decisions and trade-offs made during implementation so they can be defended in code reviews and the M.Tech viva.

| ID | Decision | Alternatives Considered | Rationale |
| :--- | :--- | :--- | :--- |
| **D1** | **SQLite locally + SQLAlchemy abstraction for PostgreSQL** | Requiring local PostgreSQL install or Docker | Docker and PostgreSQL are not installed on the target Windows 11 laptop. SQLAlchemy allows identical ORM/SQL queries against SQLite locally and PostgreSQL in `docker/docker-compose.yml` without code changes. |
| **D2** | **Parquet + Delta-compatible layout on Windows** | Mandatory Delta Lake / Hive Metastore | On Windows without cluster/winutils, Delta Lake's native Hadoop filesystem locking can be fragile. We test Delta Lake first and support clean Parquet fallback with explicit `run_id` partitioning and idempotent overwrite/checkpointing. |
| **D3** | **Lightweight Python Scheduler + Airflow DAG** | Airflow-only orchestration | Airflow cannot run natively on Windows without Docker/WSL2 containers. A Python scheduler (`src/etl/scheduler.py`) with `pipeline_run_log` checkpointing provides deterministic local execution and crash-resume, while `docker/dags/` provides the production Airflow DAG. |
| **D4** | **Non-intrusive Monitoring Layer** | Embedding `assert` / GX checks inside Spark transform functions | Decoupling monitoring from ETL code ensures zero impact on transformation logic, enables clean A/B overhead benchmarking (with vs without monitoring), and mirrors production observability architectures. |
| **D5** | **Synthetic Olist-compatible + JSON Event Generator (seeded)** | Requiring manual Kaggle API credentials | Kaggle CLI requires user authentication tokens. Providing a deterministic, seeded Olist-schema generator (plus a Kaggle download script if credentials exist) guarantees 100% reproducibility out of the box. |
| **D6** | **Incremental CSV checkpointing in Experiment Runner** | In-memory aggregation of 200+ runs | Running 200+ Spark/ETL fault-injection experiments takes several minutes; writing each experiment row immediately to `results/experiments.csv` and skipping completed `experiment_id`s on restart guarantees crash safety. |
