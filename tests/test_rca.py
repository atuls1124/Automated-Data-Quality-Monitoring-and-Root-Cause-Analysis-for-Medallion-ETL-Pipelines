"""Tests for Lineage-aware RootCauseEngine and Incident Report generation."""

from __future__ import annotations

from pathlib import Path

import pytest

from faults.injector import inject_fault
from scripts.generate_dataset import generate_batch
from src.etl.scheduler import run_pipeline
from src.etl.spark_session import get_spark_session
from src.monitoring.rca import RootCauseEngine
from src.monitoring.rules import RuleEngine
from src.monitoring.statistical import StatisticalEngine


@pytest.fixture(scope="module")
def spark():
    sess = get_spark_session("test_rca")
    yield sess
    sess.stop()


def test_rca_pinpoints_injected_fault_with_lineage(tmp_path: Path, spark) -> None:
    db_url = f"sqlite:///{(tmp_path / 'rca_meta.db').as_posix()}"
    raw_dir = tmp_path / "raw"
    generate_batch(raw_dir, "b_ref", batch_index=1, n_orders=120, seed=42)
    run_pipeline("b_ref", data_dir=tmp_path, db_url=db_url, spark=spark)

    # Inject referential_break into order_items.product_id
    gt = inject_fault(
        raw_dir / "b_ref",
        raw_dir / "b_fk",
        fault_type="referential_break",
        severity=0.20,
        seed=99,
        target_table="order_items",
        target_column="product_id",
    )
    res = run_pipeline("b_fk", data_dir=tmp_path, db_url=db_url, spark=spark, record_lineage=True)
    run_id = str(res["run_id"])

    rule_res = RuleEngine(db_url=db_url).run("b_fk", run_id, data_dir=tmp_path, persist=True)
    stat_engine = StatisticalEngine(db_url=db_url)
    metrics = stat_engine.extract_metrics("b_fk", run_id, data_dir=tmp_path, persist=True)
    stat_res = stat_engine.detect("b_fk", run_id, metrics, data_dir=tmp_path, baseline_batch_id="b_ref")

    rca = RootCauseEngine(db_url=db_url, incidents_dir=tmp_path / "incidents")
    incident = rca.analyze(run_id, "b_fk", rule_res + stat_res, use_lineage=True, persist=True)

    assert incident is not None
    assert incident.top_cause_table == gt.table_name
    assert incident.top_cause_column == gt.column_name
    assert incident.predicted_fault_type == gt.fault_type
    assert incident.report_path is not None
    assert Path(incident.report_path).exists()
    assert Path(incident.report_path).with_suffix(".json").exists()
