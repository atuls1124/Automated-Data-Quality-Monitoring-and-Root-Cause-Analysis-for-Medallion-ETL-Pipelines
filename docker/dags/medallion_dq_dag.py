"""Airflow DAG for containerized Medallion ETL + DQ Monitoring + RCA."""

from __future__ import annotations

from datetime import datetime

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Allow importing/linting locally without Airflow installed
    DAG = None
    PythonOperator = None


def _run_medallion_and_dq(**context) -> None:
    from src.etl.scheduler import run_pipeline
    from src.monitoring.rca import RootCauseEngine
    from src.monitoring.rules import RuleEngine
    from src.monitoring.statistical import StatisticalEngine

    batch_id = context.get("params", {}).get("batch_id", "batch_006")
    res = run_pipeline(batch_id=batch_id, record_lineage=True)
    run_id = str(res["run_id"])
    rule_res = RuleEngine().run(batch_id, run_id, persist=True)
    stat = StatisticalEngine()
    metrics = stat.extract_metrics(batch_id, run_id, persist=True)
    stat_res = stat.detect(batch_id, run_id, metrics, baseline_batch_id="batch_001", persist=True)
    RootCauseEngine().analyze(run_id, batch_id, rule_res + stat_res, use_lineage=True, persist=True)


if DAG is not None:
    with DAG(
        dag_id="medallion_dq_rca_pipeline",
        start_date=datetime(2025, 1, 1),
        schedule_interval="@daily",
        catchup=False,
        tags=["medallion", "dq", "rca"],
    ) as dag:
        run_task = PythonOperator(
            task_id="run_medallion_dq_rca",
            python_callable=_run_medallion_and_dq,
        )
