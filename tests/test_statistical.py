"""Tests for StatisticalEngine (Z-score, IQR, Isolation Forest, PSI, KS-test)."""

from __future__ import annotations

from pathlib import Path

import pytest

from faults.injector import inject_fault
from scripts.generate_dataset import generate_batch
from src.etl.scheduler import run_pipeline
from src.etl.spark_session import get_spark_session
from src.monitoring.statistical import StatisticalEngine


@pytest.fixture(scope="module")
def spark():
    sess = get_spark_session("test_statistical")
    yield sess
    sess.stop()


def test_statistical_detects_value_drift_and_category_shift(tmp_path: Path, spark) -> None:
    db_url = f"sqlite:///{(tmp_path / 'stat_meta.db').as_posix()}"
    raw_dir = tmp_path / "raw"
    stat = StatisticalEngine(db_url=db_url)

    # Build 4 clean historical batches
    for idx in range(1, 5):
        bid = f"batch_{idx:03d}"
        generate_batch(raw_dir, bid, batch_index=idx, n_orders=200, seed=42)
        run_pipeline(bid, data_dir=tmp_path, db_url=db_url, spark=spark)
        m = stat.extract_metrics(bid, f"run_{bid}", data_dir=tmp_path, persist=True)
        assert len(m) > 10

    # Test 1: Value drift on order_items.price (20% severity -> 2.0x scale)
    inject_fault(
        raw_dir / "batch_001",
        raw_dir / "batch_drift",
        fault_type="value_drift",
        severity=0.20,
        seed=7,
        target_table="order_items",
        target_column="price",
    )
    run_pipeline("batch_drift", data_dir=tmp_path, db_url=db_url, spark=spark)
    m_drift = stat.extract_metrics("batch_drift", "run_drift", data_dir=tmp_path, persist=False)
    res_drift = stat.detect(
        "batch_drift", "run_drift", m_drift, data_dir=tmp_path, baseline_batch_id="batch_001", persist=True
    )
    failed_drift = {(r.table_name, r.column_name, r.check_name) for r in res_drift if r.status == "FAIL"}
    assert any(t == "order_items" and c == "price" for t, c, _ in failed_drift)

    # Test 2: Category distribution shift on customers.customer_state
    inject_fault(
        raw_dir / "batch_001",
        raw_dir / "batch_cat",
        fault_type="category_distribution_shift",
        severity=0.20,
        seed=8,
        target_table="customers",
        target_column="customer_state",
    )
    run_pipeline("batch_cat", data_dir=tmp_path, db_url=db_url, spark=spark)
    m_cat = stat.extract_metrics("batch_cat", "run_cat", data_dir=tmp_path, persist=False)
    res_cat = stat.detect(
        "batch_cat", "run_cat", m_cat, data_dir=tmp_path, baseline_batch_id="batch_001", persist=True
    )
    failed_cat = {(r.table_name, r.column_name, r.check_name) for r in res_cat if r.status == "FAIL"}
    assert ("customers", "customer_state", "psi_customer_state") in failed_cat
