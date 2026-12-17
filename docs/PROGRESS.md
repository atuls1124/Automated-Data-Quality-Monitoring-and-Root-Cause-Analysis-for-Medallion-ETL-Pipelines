# Project Progress Tracker (`docs/PROGRESS.md`)

## Current Status: Phase P3 (Rule Checks + GE Baseline) — Starting

### Completed
- **Phase P1**: Environment detection (`docs/ENV.md`), problem statement (`docs/problem_statement.md`), architecture (`docs/architecture.md`), decisions (`docs/DECISIONS.md`), venv + `requirements.lock`, `check_env.ps1` PASSED.
- **Phase P2**: Seeded Olist + JSONL generator (`scripts/generate_dataset.py`, `docs/dataset.md`), SQLAlchemy metadata DB (`src/metadata/db.py`), PySpark Medallion Bronze/Silver/Gold + Quarantine (`src/etl/medallion.py`), idempotent checkpoint-resumable scheduler (`src/etl/scheduler.py`), `tests/test_etl.py` PASSED.

### In Progress
- **Phase P3**: YAML-driven Rule Engine (`configs/dq_rules.yaml`, `src/monitoring/rules.py`) + Great Expectations Baseline B1 (`src/monitoring/ge_baseline.py`).

### Next Steps
- Phase P4: Fault Injector (`faults/injector.py`) with 8+ fault types and ground truth.
- Phase P5: Statistical & Drift Engine (Z-score, IQR, Isolation Forest, PSI, KS-test).
