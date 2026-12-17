# Project Progress Tracker (`docs/PROGRESS.md`)

## Current Status: Phase P5 (Statistical & Drift Engine) — Starting

### Completed
- **Phase P1**: Environment detection, problem statement, architecture, decisions, venv + `requirements.lock`, `check_env.ps1` PASSED.
- **Phase P2**: Dataset generator, metadata DB, Medallion ETL with idempotency & crash-resume, `tests/test_etl.py` PASSED.
- **Phase P3**: YAML RuleEngine + GE Baseline B1, `tests/test_rules.py` PASSED.
- **Phase P4**: Controlled Fault Injector (`faults/injector.py`) with 8-class taxonomy, `tests/test_injector.py` (9/9) PASSED.

### In Progress
- **Phase P5**: Statistical & Drift Engine (`src/monitoring/statistical.py`: rolling Z-score, IQR, Isolation Forest, PSI, KS-test).

### Next Steps
- Phase P6: Lineage-aware Root Cause Analysis Engine (`src/monitoring/rca.py`).
- Phase P7: 200+ Evaluation Experiments, ablations, significance tests, plots.
