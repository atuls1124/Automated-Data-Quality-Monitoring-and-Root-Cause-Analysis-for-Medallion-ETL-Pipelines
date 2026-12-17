# Project Progress Tracker (`docs/PROGRESS.md`)

## Current Status: Phase P2 (Dataset + Medallion ETL + Idempotency + Resume) — Starting

### Completed
- **Phase P1**: Environment detection (`docs/ENV.md`), research problem statement (`docs/problem_statement.md`), architecture (`docs/architecture.md`), design decisions (`docs/DECISIONS.md`), Python 3.11 `.venv`, `requirements.lock`, `scripts/check_env.ps1` (PASSED), `Makefile`, CI workflow.

### In Progress
- **Phase P2**: Dataset generator (`scripts/generate_dataset.py`, `docs/dataset.md`), Metadata DB (`pipeline_run_log`, `dq_results`, `dq_metrics_history`, `lineage`, `incidents`), Medallion Bronze/Silver/Gold + Quarantine ETL with idempotency & checkpoint-resume.

### Next Steps
- Phase P3: Rule checks (`configs/dq_rules.yaml`, `src/monitoring/rules.py`, Great Expectations baseline).
- Phase P4: Fault injector (`faults/injector.py`) with 8+ fault types and ground truth.
