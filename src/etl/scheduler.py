"""Idempotent, checkpoint-resumable Python scheduler for Medallion ETL."""

from __future__ import annotations

import logging
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from src.config import get_settings
from src.etl.medallion import run_bronze, run_gold, run_silver
from src.etl.spark_session import get_spark_session
from src.metadata.db import PipelineRunLog, get_session

logger = logging.getLogger(__name__)

STAGES = ("bronze", "silver", "gold")


class SimulatedCrashError(RuntimeError):
    """Raised intentionally in tests to verify checkpoint-resume behavior."""


def _is_stage_completed(db_url: str | None, batch_id: str, stage: str) -> bool:
    with get_session(db_url) as session:
        row = (
            session.query(PipelineRunLog)
            .filter(
                PipelineRunLog.batch_id == batch_id,
                PipelineRunLog.stage == stage,
                PipelineRunLog.status == "COMPLETED",
            )
            .first()
        )
        return row is not None


def _log_stage_start(db_url: str | None, run_id: str, batch_id: str, stage: str) -> int:
    with get_session(db_url) as session:
        entry = PipelineRunLog(
            run_id=run_id,
            batch_id=batch_id,
            stage=stage,
            status="RUNNING",
            started_at=datetime.now(UTC),
        )
        session.add(entry)
        session.commit()
        return entry.id


def _log_stage_end(
    db_url: str | None,
    log_id: int,
    status: str,
    duration_sec: float,
    row_count: int | None = None,
    error_message: str | None = None,
) -> None:
    with get_session(db_url) as session:
        entry = session.get(PipelineRunLog, log_id)
        if entry is not None:
            entry.status = status
            entry.ended_at = datetime.now(UTC)
            entry.duration_sec = duration_sec
            entry.row_count = row_count
            entry.error_message = error_message
            session.commit()


def run_pipeline(
    batch_id: str,
    raw_batch_dir: Path | None = None,
    data_dir: Path | None = None,
    run_id: str | None = None,
    force: bool = False,
    record_lineage: bool = True,
    db_url: str | None = None,
    spark: SparkSession | None = None,
    simulate_crash_after_stage: str | None = None,
) -> dict[str, object]:
    """Execute Bronze -> Silver -> Gold with idempotency and stage checkpoint-resume."""
    settings = get_settings()
    base_data = data_dir or settings.data_dir
    raw_dir = raw_batch_dir or (base_data / "raw" / batch_id)
    bronze_dir = base_data / "bronze" / batch_id
    silver_dir = base_data / "silver" / batch_id
    gold_dir = base_data / "gold" / batch_id
    effective_run_id = run_id or f"run_{batch_id}_{uuid.uuid4().hex[:8]}"

    own_spark = spark is None
    spark_sess = spark or get_spark_session()
    stage_timings: dict[str, float] = {}
    skipped_stages: list[str] = []

    try:
        for stage in STAGES:
            if not force and _is_stage_completed(db_url, batch_id, stage):
                logger.info("Skipping already-completed stage '%s' for batch '%s'", stage, batch_id)
                skipped_stages.append(stage)
                continue

            log_id = _log_stage_start(db_url, effective_run_id, batch_id, stage)
            t0 = time.perf_counter()
            try:
                if stage == "bronze":
                    rows = run_bronze(
                        spark_sess, raw_dir, bronze_dir, batch_id, effective_run_id, record_lineage, db_url
                    )
                elif stage == "silver":
                    rows = run_silver(
                        spark_sess, bronze_dir, silver_dir, batch_id, effective_run_id, record_lineage, db_url
                    )
                else:
                    rows = run_gold(
                        spark_sess, silver_dir, gold_dir, batch_id, effective_run_id, record_lineage, db_url
                    )
                elapsed = time.perf_counter() - t0
                stage_timings[stage] = elapsed
                _log_stage_end(db_url, log_id, "COMPLETED", elapsed, row_count=rows)
            except Exception as exc:
                elapsed = time.perf_counter() - t0
                _log_stage_end(db_url, log_id, "FAILED", elapsed, error_message=str(exc))
                raise

            if simulate_crash_after_stage == stage:
                raise SimulatedCrashError(f"Simulated crash after stage '{stage}'")

        return {
            "run_id": effective_run_id,
            "batch_id": batch_id,
            "stage_timings": stage_timings,
            "skipped_stages": skipped_stages,
        }
    finally:
        if own_spark:
            spark_sess.stop()
