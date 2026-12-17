"""Tests for Medallion ETL, idempotency, and checkpoint-resume."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.generate_dataset import generate_batch
from src.etl.scheduler import SimulatedCrashError, run_pipeline
from src.etl.spark_session import get_spark_session


@pytest.fixture(scope="module")
def spark():
    sess = get_spark_session("test_medallion_etl")
    yield sess
    sess.stop()


def test_medallion_idempotency_and_crash_resume(tmp_path: Path, spark) -> None:
    db_path = tmp_path / "test_meta.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    raw_dir = tmp_path / "raw"
    generate_batch(raw_dir, "batch_t1", batch_index=1, n_orders=50, seed=42)

    # 1. Simulate crash after bronze
    with pytest.raises(SimulatedCrashError):
        run_pipeline(
            batch_id="batch_t1",
            data_dir=tmp_path,
            db_url=db_url,
            spark=spark,
            simulate_crash_after_stage="bronze",
        )

    # 2. Resume: bronze should be skipped, silver and gold should run
    res_resume = run_pipeline(
        batch_id="batch_t1",
        data_dir=tmp_path,
        db_url=db_url,
        spark=spark,
    )
    assert res_resume["skipped_stages"] == ["bronze"]
    assert set(res_resume["stage_timings"].keys()) == {"silver", "gold"}

    # 3. Verify Gold outputs exist
    fact_df = spark.read.parquet(str(tmp_path / "gold" / "batch_t1" / "fact_order_items"))
    assert fact_df.count() >= 50

    # 4. Idempotent rerun: all 3 stages skipped
    res_idem = run_pipeline(
        batch_id="batch_t1",
        data_dir=tmp_path,
        db_url=db_url,
        spark=spark,
    )
    assert res_idem["skipped_stages"] == ["bronze", "silver", "gold"]
    assert res_idem["stage_timings"] == {}
