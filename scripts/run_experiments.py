"""Resumable evaluation runner: 220 fault-injection experiments + overhead benchmark.

Saves each experiment row incrementally to results/experiments.csv so crashes or
interruptions resume cleanly without repeating completed experiments.
"""

from __future__ import annotations

import argparse
import csv
import json
import shutil
import time
from pathlib import Path

from faults.injector import FAULT_TYPES, FaultGroundTruth, inject_fault
from src.config import get_settings
from src.etl.scheduler import run_pipeline
from src.etl.spark_session import get_spark_session
from src.metadata.db import DQResult, Incident, get_session
from src.monitoring.ge_baseline import GreatExpectationsBaseline
from src.monitoring.rca import RootCauseEngine
from src.monitoring.rules import RuleEngine
from src.monitoring.statistical import StatisticalEngine

SEVERITIES = (0.01, 0.05, 0.20)
REPEATS_PER_CELL = 8  # 8 fault types * 3 severities * 8 repeats = 192
CLEAN_RUNS = 28       # 192 + 28 = 220 total experiments


def _dir_size_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    total = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return total / (1024.0 * 1024.0)


def _score_rca(incident: Incident | None, gt: FaultGroundTruth) -> tuple[int, int, int]:
    """Return (top1_hit, top3_hit, top1_table_col_hit)."""
    if gt.fault_type == "clean":
        return (1, 1, 1) if incident is None else (0, 0, 0)
    if incident is None:
        return (0, 0, 0)

    top1_hit = int(incident.top_cause_table == gt.table_name and incident.predicted_fault_type == gt.fault_type)
    top1_tc = int(incident.top_cause_table == gt.table_name and incident.top_cause_column == gt.column_name)

    ranked = json.loads(incident.ranked_causes_json)
    top3_hit = int(
        any(c["table_name"] == gt.table_name and c["fault_type"] == gt.fault_type for c in ranked[:3])
    )
    return top1_hit, top3_hit, top1_tc


def _has_fail(results: list[DQResult]) -> int:
    return int(any(r.status == "FAIL" for r in results))


def _seed_clean_history(spark, settings, exp_data_dir: Path, db_url: str) -> None:
    """Ensure batch_001..batch_005 clean history exists in exp_data_dir and db_url."""
    stat = StatisticalEngine(db_url=db_url)
    with get_session(db_url) as sess:
        from src.metadata.db import DQMetricsHistory

        existing_hist = sess.query(DQMetricsHistory).count()
    if existing_hist > 0 and (exp_data_dir / "bronze" / "batch_001").exists():
        return

    for idx in range(1, 6):
        bid = f"batch_{idx:03d}"
        raw_src = settings.data_dir / "raw" / bid
        res = run_pipeline(
            batch_id=bid,
            raw_batch_dir=raw_src,
            data_dir=exp_data_dir,
            db_url=db_url,
            spark=spark,
            record_lineage=True,
        )
        stat.extract_metrics(bid, str(res["run_id"]), data_dir=exp_data_dir, persist=True)


def build_experiment_plan() -> list[dict[str, object]]:
    """Construct the deterministic 220-experiment matrix."""
    plan: list[dict[str, object]] = []
    exp_idx = 0
    for f_type in FAULT_TYPES:
        for sev in SEVERITIES:
            for rep in range(REPEATS_PER_CELL):
                exp_idx += 1
                plan.append(
                    {
                        "experiment_id": f"exp_{exp_idx:03d}_{f_type}_{int(sev*100)}_{rep}",
                        "fault_type": f_type,
                        "severity": sev,
                        "seed": 1000 + exp_idx * 17,
                    }
                )
    for rep in range(CLEAN_RUNS):
        exp_idx += 1
        plan.append(
            {
                "experiment_id": f"exp_{exp_idx:03d}_clean_0_{rep}",
                "fault_type": "clean",
                "severity": 0.0,
                "seed": 5000 + rep * 23,
            }
        )
    return plan


def run_overhead_benchmark(spark, settings, out_csv: Path, trials: int = 10) -> None:
    """Measure runtime and storage overhead with vs without monitoring."""
    if out_csv.exists():
        with out_csv.open("r", encoding="utf-8") as f:
            if sum(1 for _ in f) > trials:
                print(f"Overhead benchmark already complete at {out_csv}")
                return

    oh_dir = settings.data_dir / "overhead_bench"
    if oh_dir.exists():
        shutil.rmtree(oh_dir)
    oh_dir.mkdir(parents=True, exist_ok=True)
    oh_db = oh_dir / "oh_meta.db"
    oh_db_url = f"sqlite:///{oh_db.as_posix()}"

    # Seed 3 history batches for statistical checks
    stat = StatisticalEngine(db_url=oh_db_url)
    for idx in range(1, 4):
        bid = f"batch_{idx:03d}"
        res = run_pipeline(
            bid, raw_batch_dir=settings.data_dir / "raw" / bid,
            data_dir=oh_dir, db_url=oh_db_url, spark=spark, record_lineage=True,
        )
        stat.extract_metrics(bid, str(res["run_id"]), data_dir=oh_dir, persist=True)

    rows: list[dict[str, object]] = []
    for t in range(1, trials + 1):
        bid_no_mon = f"oh_nomon_{t}"
        t0 = time.perf_counter()
        run_pipeline(
            bid_no_mon, raw_batch_dir=settings.data_dir / "raw" / "batch_006",
            data_dir=oh_dir, db_url=oh_db_url, spark=spark, force=True, record_lineage=False,
        )
        rt_no_mon = time.perf_counter() - t0
        stor_no_mon = (
            _dir_size_mb(oh_dir / "bronze" / bid_no_mon)
            + _dir_size_mb(oh_dir / "silver" / bid_no_mon)
            + _dir_size_mb(oh_dir / "gold" / bid_no_mon)
        )

        bid_mon = f"oh_mon_{t}"
        t1 = time.perf_counter()
        res = run_pipeline(
            bid_mon, raw_batch_dir=settings.data_dir / "raw" / "batch_006",
            data_dir=oh_dir, db_url=oh_db_url, spark=spark, force=True, record_lineage=True,
        )
        run_id = str(res["run_id"])
        r_res = RuleEngine(db_url=oh_db_url).run(bid_mon, run_id, data_dir=oh_dir, persist=True)
        m = stat.extract_metrics(bid_mon, run_id, data_dir=oh_dir, persist=False)
        s_res = stat.detect(bid_mon, run_id, m, data_dir=oh_dir, baseline_batch_id="batch_001", persist=True)
        RootCauseEngine(db_url=oh_db_url, incidents_dir=oh_dir / "incidents").analyze(
            run_id, bid_mon, r_res + s_res, use_lineage=True, persist=True, write_reports=False
        )
        rt_mon = time.perf_counter() - t1
        stor_mon = (
            _dir_size_mb(oh_dir / "bronze" / bid_mon)
            + _dir_size_mb(oh_dir / "silver" / bid_mon)
            + _dir_size_mb(oh_dir / "gold" / bid_mon)
            + (oh_db.stat().st_size / (1024.0 * 1024.0) if oh_db.exists() else 0.0) / (t + 3)
        )

        rows.append(
            {
                "trial": t,
                "runtime_no_monitor_sec": round(rt_no_mon, 4),
                "runtime_with_monitor_sec": round(rt_mon, 4),
                "runtime_overhead_pct": round(((rt_mon - rt_no_mon) / max(rt_no_mon, 1e-6)) * 100.0, 2),
                "storage_no_monitor_mb": round(stor_no_mon, 4),
                "storage_with_monitor_mb": round(stor_mon, 4),
            }
        )

    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    shutil.rmtree(oh_dir, ignore_errors=True)
    print(f"Overhead benchmark saved to {out_csv}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run 220 resumable fault-injection experiments.")
    parser.add_argument("--limit", type=int, default=0, help="Optional limit on number of experiments")
    args = parser.parse_args()

    settings = get_settings()
    exp_csv = settings.results_dir / "experiments.csv"
    oh_csv = settings.results_dir / "overhead.csv"

    exp_data_dir = settings.data_dir / "exp_scratch"
    exp_data_dir.mkdir(parents=True, exist_ok=True)
    db_path = settings.project_root / "metadata" / "exp_baseline.db"
    db_url = f"sqlite:///{db_path.as_posix()}"

    completed_ids: set[str] = set()
    if exp_csv.exists():
        with exp_csv.open("r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                completed_ids.add(row["experiment_id"])

    plan = build_experiment_plan()
    if args.limit > 0:
        plan = plan[: args.limit]

    fieldnames = [
        "experiment_id", "seed", "fault_type", "severity", "gt_table", "gt_column", "gt_source_file",
        "etl_runtime_sec", "monitor_runtime_sec",
        "b1_detected", "b1_ttd_sec",
        "b2_detected", "b2_ttd_sec",
        "b3_detected", "b3_ttd_sec", "b3_top1", "b3_top3", "b3_top1_tc",
        "b4_detected", "b4_ttd_sec", "b4_top1", "b4_top3", "b4_top1_tc",
        "abl_no_rules_det", "abl_no_drift_det", "abl_no_iforest_det", "abl_no_zscore_iqr_det",
    ]

    write_header = not exp_csv.exists()
    spark = get_spark_session("eval_experiments")
    try:
        _seed_clean_history(spark, settings, exp_data_dir, db_url)

        rule_engine = RuleEngine(db_url=db_url)
        ge_baseline = GreatExpectationsBaseline()
        stat_engine = StatisticalEngine(db_url=db_url)
        rca_engine = RootCauseEngine(db_url=db_url, incidents_dir=exp_data_dir / "incidents")

        clean_batch_src = settings.data_dir / "raw" / "batch_006"

        with exp_csv.open("a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            if write_header:
                writer.writeheader()
                f.flush()

            for item in plan:
                exp_id = str(item["experiment_id"])
                if exp_id in completed_ids:
                    continue

                raw_target = exp_data_dir / "raw" / exp_id
                gt = inject_fault(
                    clean_batch_dir=clean_batch_src,
                    target_batch_dir=raw_target,
                    fault_type=str(item["fault_type"]),
                    severity=float(item["severity"]),
                    seed=int(item["seed"]),
                )

                t_etl0 = time.perf_counter()
                etl_res = run_pipeline(
                    batch_id=exp_id,
                    raw_batch_dir=raw_target,
                    data_dir=exp_data_dir,
                    db_url=db_url,
                    spark=spark,
                    force=True,
                    record_lineage=True,
                )
                etl_sec = time.perf_counter() - t_etl0
                run_id = str(etl_res["run_id"])

                # B1: Great Expectations
                t_b1 = time.perf_counter()
                b1_res = ge_baseline.run(exp_id, run_id, data_dir=exp_data_dir)
                b1_sec = time.perf_counter() - t_b1
                b1_det = _has_fail(b1_res)

                # B2: Own YAML rules
                t_b2 = time.perf_counter()
                b2_res = rule_engine.run(exp_id, run_id, data_dir=exp_data_dir, persist=False)
                b2_sec = time.perf_counter() - t_b2
                b2_det = _has_fail(b2_res)

                # Statistical checks (full)
                t_stat = time.perf_counter()
                metrics = stat_engine.extract_metrics(exp_id, run_id, data_dir=exp_data_dir, persist=False)
                stat_res = stat_engine.detect(
                    exp_id, run_id, metrics, data_dir=exp_data_dir, baseline_batch_id="batch_001", persist=False
                )
                stat_sec = time.perf_counter() - t_stat

                all_res = b2_res + stat_res

                # B3: Rules + Statistical (RCA without lineage)
                inc_b3 = rca_engine.analyze(
                    run_id, exp_id, all_res, use_lineage=False, persist=False, write_reports=False
                )
                b3_top1, b3_top3, b3_top1_tc = _score_rca(inc_b3, gt)

                # B4: Full System (Rules + Statistical + Lineage RCA)
                t_rca = time.perf_counter()
                inc_b4 = rca_engine.analyze(
                    run_id, exp_id, all_res, use_lineage=True, persist=False, write_reports=False
                )
                rca_sec = time.perf_counter() - t_rca
                b4_top1, b4_top3, b4_top1_tc = _score_rca(inc_b4, gt)

                b3_det = _has_fail(all_res)
                b4_det = b3_det
                mon_sec = b2_sec + stat_sec + rca_sec

                # Ablations
                abl_no_rules = _has_fail(stat_res)
                stat_no_drift = stat_engine.detect(
                    exp_id, run_id, metrics, data_dir=exp_data_dir, baseline_batch_id="batch_001",
                    persist=False, use_drift=False,
                )
                abl_no_drift = _has_fail(b2_res + stat_no_drift)

                stat_no_if = stat_engine.detect(
                    exp_id, run_id, metrics, data_dir=exp_data_dir, baseline_batch_id="batch_001",
                    persist=False, use_iforest=False,
                )
                abl_no_if = _has_fail(b2_res + stat_no_if)

                stat_no_ziqr = stat_engine.detect(
                    exp_id, run_id, metrics, data_dir=exp_data_dir, baseline_batch_id="batch_001",
                    persist=False, use_zscore=False, use_iqr=False,
                )
                abl_no_ziqr = _has_fail(b2_res + stat_no_ziqr)

                row = {
                    "experiment_id": exp_id,
                    "seed": gt.seed,
                    "fault_type": gt.fault_type,
                    "severity": gt.severity,
                    "gt_table": gt.table_name,
                    "gt_column": gt.column_name or "",
                    "gt_source_file": gt.source_file,
                    "etl_runtime_sec": round(etl_sec, 4),
                    "monitor_runtime_sec": round(mon_sec, 4),
                    "b1_detected": b1_det,
                    "b1_ttd_sec": round(etl_sec + b1_sec, 4),
                    "b2_detected": b2_det,
                    "b2_ttd_sec": round(etl_sec + b2_sec, 4),
                    "b3_detected": b3_det,
                    "b3_ttd_sec": round(etl_sec + b2_sec + stat_sec, 4),
                    "b3_top1": b3_top1,
                    "b3_top3": b3_top3,
                    "b3_top1_tc": b3_top1_tc,
                    "b4_detected": b4_det,
                    "b4_ttd_sec": round(etl_sec + mon_sec, 4),
                    "b4_top1": b4_top1,
                    "b4_top3": b4_top3,
                    "b4_top1_tc": b4_top1_tc,
                    "abl_no_rules_det": abl_no_rules,
                    "abl_no_drift_det": abl_no_drift,
                    "abl_no_iforest_det": abl_no_if,
                    "abl_no_zscore_iqr_det": abl_no_ziqr,
                }
                writer.writerow(row)
                f.flush()

                # Clean per-experiment Parquet/raw scratch to keep disk usage minimal
                for sub in ("raw", "bronze", "silver", "gold"):
                    shutil.rmtree(exp_data_dir / sub / exp_id, ignore_errors=True)

                print(
                    f"[{exp_id}] fault={gt.fault_type} sev={gt.severity} | "
                    f"det(B1/B2/B4)={b1_det}/{b2_det}/{b4_det} | "
                    f"RCA_top1(B3/B4)={b3_top1}/{b4_top1}"
                )

        run_overhead_benchmark(spark, settings, oh_csv, trials=10)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
