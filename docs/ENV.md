# Environment Detection & Configuration (`docs/ENV.md`)

Auto-detected on **Windows 11** workstation (single-node local mode, no cluster).

## 1. Hardware & OS

| Component | Detected Value |
| :--- | :--- |
| **OS** | Microsoft Windows 11 Home Single Language |
| **RAM** | 15.86 GB |
| **CPU** | 8 logical processors |
| **Free Disk (C:)** | ~98.55 GB (`105,821,483,008` bytes) |

## 2. Software & Runtimes

| Tool | Detected Status | Notes |
| :--- | :--- | :--- |
| **Python 3.11** | `Python 3.11.9` (`py -3.11`) | Isolated in `.venv/` (system default `python` is 3.13.14) |
| **Java** | `OpenJDK 21.0.13.0.2` (Microsoft Build) | `JAVA_HOME=C:\Program Files\Microsoft\jdk-21.0.13.21-hotspot\` |
| **Git** | `git 2.52.0.windows.1` | Initialized in workspace |
| **Docker** | Not installed | Fallback path activated (see Section 3) |
| **PostgreSQL (`psql`)** | Not installed locally | Fallback to SQLite locally; PostgreSQL config provided in `docker/` |
| **WSL2** | Available (Default Version: 2) | Not required for local Windows execution |
| **GNU Make** | Not installed | PowerShell scripts (`scripts/*.ps1`) provided alongside `Makefile` |
| **`HADOOP_HOME`** | Unset initially | Configured via Spark local-mode settings / `winutils` if needed |

## 3. Architectural Fallbacks Used

Because **Docker** and local **PostgreSQL** are not installed on the target laptop:
1. **Metadata Store**: Defaults to **SQLite** (`metadata/dq_monitor.db`) via SQLAlchemy, with full **PostgreSQL** compatibility preserved in `docker/docker-compose.yml` and `.env.example`.
2. **Orchestration**: Uses a **lightweight Python scheduler** (`src/etl/scheduler.py`) with stage-level checkpointing and resume in `pipeline_run_log`. An Airflow DAG (`docker/dags/medallion_dq_dag.py`) and `docker/docker-compose.yml` are included for containerized deployment.
3. **Storage Format**: PySpark local mode (`local[4]`, `4g` driver memory) with **Delta Lake** (or Parquet fallback if native Hadoop/Delta issues arise on Windows).
4. **Dataset Sizing**: Given 15.86 GB RAM, `SAMPLE_SCALE=1.0` keeps the total dataset well under 2 GB (~50–150 MB), allowing 200+ fault-injection experiments to run reliably in local mode.

## 4. Verification

Run the environment check at any time:
```powershell
.\scripts\check_env.ps1
```
Or on Linux/WSL/CI:
```bash
make check-env
```
