"""One-command end-to-end demo: injects one fault, runs Medallion ETL, detects & diagnoses root cause."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from faults.injector import inject_fault
from src.config import get_settings
from src.etl.scheduler import run_pipeline
from src.etl.spark_session import get_spark_session
from src.metadata.db import DQMetricsHistory, get_session
from src.monitoring.rca import RootCauseEngine
from src.monitoring.rules import RuleEngine
from src.monitoring.statistical import StatisticalEngine


def main() -> None:
    settings = get_settings()
    spark = get_spark_session("medallion_dq_demo")

    try:
        stat = StatisticalEngine()
        with get_session() as sess:
            has_hist = sess.query(DQMetricsHistory).count() > 0

        if not has_hist:
            print("[1/4] Seeding clean historical baseline (batch_001..batch_005)...")
            for idx in range(1, 6):
                bid = f"batch_{idx:03d}"
                res = run_pipeline(bid, spark=spark, record_lineage=True)
                stat.extract_metrics(bid, str(res["run_id"]), persist=True)
        else:
            print("[1/4] Clean historical baseline already present in metadata DB.")

        demo_batch = "batch_demo_fault"
        raw_target = settings.data_dir / "raw" / demo_batch
        for sub in ("raw", "bronze", "silver", "gold"):
            shutil.rmtree(settings.data_dir / sub / demo_batch, ignore_errors=True)

        print("[2/4] Injecting controlled fault: value_drift (20% severity) on order_items.price...")
        gt = inject_fault(
            clean_batch_dir=settings.data_dir / "raw" / "batch_006",
            target_batch_dir=raw_target,
            fault_type="value_drift",
            severity=0.20,
            seed=42,
            target_table="order_items",
            target_column="price",
        )
        print(f"      Ground Truth: {gt.to_dict()}")

        print("[3/4] Running PySpark Medallion ETL (Bronze -> Silver -> Gold)...")
        etl_res = run_pipeline(demo_batch, raw_batch_dir=raw_target, spark=spark, force=True, record_lineage=True)
        run_id = str(etl_res["run_id"])

        print("[4/4] Running Non-Intrusive Monitoring & Lineage-Aware RCA...")
        rule_res = RuleEngine().run(demo_batch, run_id, persist=True)
        metrics = stat.extract_metrics(demo_batch, run_id, persist=True)
        stat_res = stat.detect(demo_batch, run_id, metrics, baseline_batch_id="batch_001", persist=True)

        all_res = rule_res + stat_res
        failures = [r for r in all_res if r.status == "FAIL"]
        print(f"\nDetected {len(failures)} failing checks out of {len(all_res)} total checks:")
        for f in failures[:8]:
            print(f"  - [{f.layer}.{f.table_name}.{f.column_name or '*'}] {f.check_name}: {f.details}")

        incident = RootCauseEngine().analyze(run_id, demo_batch, all_res, use_lineage=True, persist=True)
        if incident:
            ranked = json.loads(incident.ranked_causes_json)
            print("\n=== ROOT CAUSE ANALYSIS RESULT ===")
            print(f"Incident ID        : {incident.incident_id}")
            print(f"Predicted Fault    : {incident.predicted_fault_type} (confidence: {incident.confidence:.2f})")
            print(f"Top Cause Location : {incident.top_cause_table}.{incident.top_cause_column or '*'}")
            if ranked and ranked[0].get("lineage_path"):
                print(f"Lineage Path       : {' -> '.join(ranked[0]['lineage_path'])}")
            print(f"Incident Report    : {Path(incident.report_path)}")
        else:
            print("No incident generated.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
