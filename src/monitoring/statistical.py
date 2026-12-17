"""Statistical & Distribution Drift Engine (Z-score, IQR, Isolation Forest, PSI, KS-test)."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from scipy.stats import ks_2samp
from sklearn.ensemble import IsolationForest

from src.config import get_settings
from src.metadata.db import DQMetricsHistory, DQResult, get_session
from src.monitoring.rules import load_parquet_table

NUMERIC_TARGETS: dict[str, list[str]] = {
    "order_items": ["price", "freight_value"],
    "payments": ["payment_value"],
    "products": ["product_weight_g"],
    "reviews": ["review_score"],
    "clickstream_events": ["session_duration_sec"],
}

CATEGORICAL_TARGETS: dict[str, list[str]] = {
    "orders": ["order_status"],
    "customers": ["customer_state"],
    "products": ["product_category_name"],
    "payments": ["payment_type"],
    "clickstream_events": ["event_type", "device_type"],
}


def compute_psi(expected: pd.Series, actual: pd.Series, eps: float = 1e-4) -> float:
    """Compute Population Stability Index (PSI) for two categorical series."""
    exp_dist = expected.dropna().astype(str).value_counts(normalize=True)
    act_dist = actual.dropna().astype(str).value_counts(normalize=True)
    all_cats = set(exp_dist.index) | set(act_dist.index)
    if not all_cats:
        return 0.0
    psi = 0.0
    for cat in all_cats:
        p = max(float(exp_dist.get(cat, 0.0)), eps)
        q = max(float(act_dist.get(cat, 0.0)), eps)
        psi += (q - p) * np.log(q / p)
    return float(psi)


class StatisticalEngine:
    """Extracts per-run metrics and detects univariate, multivariate, and distributional anomalies."""

    def __init__(self, rules_path: Path | None = None, db_url: str | None = None) -> None:
        settings = get_settings()
        self.rules_path = rules_path or settings.dq_rules_path
        self.db_url = db_url
        with self.rules_path.open("r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)
        st = cfg.get("statistical_thresholds", {})
        self.zscore_threshold = float(st.get("zscore_threshold", 3.0))
        self.iqr_multiplier = float(st.get("iqr_multiplier", 1.5))
        self.psi_threshold = float(st.get("psi_threshold", 0.20))
        self.ks_alpha = float(st.get("ks_alpha", 0.01))
        self.iforest_contamination = float(st.get("iforest_contamination", 0.05))

    def extract_metrics(
        self,
        batch_id: str,
        run_id: str,
        data_dir: Path | None = None,
        layer: str = "bronze",
        persist: bool = True,
    ) -> list[DQMetricsHistory]:
        """Compute table- and column-level profile metrics for a batch."""
        base_data = data_dir or get_settings().data_dir
        metrics: list[DQMetricsHistory] = []
        all_tables = sorted(set(NUMERIC_TARGETS) | set(CATEGORICAL_TARGETS))

        for tbl in all_tables:
            df = load_parquet_table(base_data, layer, batch_id, tbl)
            if df is None:
                metrics.append(
                    DQMetricsHistory(
                        run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                        column_name=None, metric_name="row_count", metric_value=0.0,
                    )
                )
                continue

            metrics.append(
                DQMetricsHistory(
                    run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                    column_name=None, metric_name="row_count", metric_value=float(len(df)),
                )
            )

            for col in NUMERIC_TARGETS.get(tbl, []):
                if col not in df.columns:
                    continue
                s = pd.to_numeric(df[col], errors="coerce")
                null_rate = float(s.isna().mean()) if len(s) > 0 else 0.0
                valid = s.dropna()
                metrics.extend(
                    [
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="null_rate", metric_value=null_rate,
                        ),
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="mean",
                            metric_value=float(valid.mean()) if len(valid) > 0 else 0.0,
                        ),
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="std",
                            metric_value=float(valid.std(ddof=0)) if len(valid) > 1 else 0.0,
                        ),
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="p99",
                            metric_value=float(np.percentile(valid, 99)) if len(valid) > 0 else 0.0,
                        ),
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="distinct_count",
                            metric_value=float(valid.nunique()),
                        ),
                    ]
                )

            for col in CATEGORICAL_TARGETS.get(tbl, []):
                if col not in df.columns:
                    continue
                null_rate = float(df[col].isna().mean()) if len(df) > 0 else 0.0
                dist = df[col].dropna().astype(str).value_counts(normalize=True).head(15).to_dict()
                metrics.extend(
                    [
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="null_rate", metric_value=null_rate,
                        ),
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="distinct_count",
                            metric_value=float(df[col].nunique(dropna=True)),
                        ),
                        DQMetricsHistory(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl,
                            column_name=col, metric_name="cat_entropy",
                            metric_value=float(-sum(p * np.log2(p) for p in dist.values() if p > 0)),
                            extra_json=json.dumps(dist),
                        ),
                    ]
                )

        if persist and metrics:
            with get_session(self.db_url) as session:
                session.add_all(metrics)
                session.commit()
        return metrics

    def _load_history_map(self, exclude_run_id: str) -> dict[tuple[str, str | None, str], list[float]]:
        hist: dict[tuple[str, str | None, str], list[float]] = {}
        with get_session(self.db_url) as session:
            rows = (
                session.query(DQMetricsHistory)
                .filter(DQMetricsHistory.run_id != exclude_run_id)
                .all()
            )
            for r in rows:
                key = (r.table_name, r.column_name, r.metric_name)
                hist.setdefault(key, []).append(float(r.metric_value))
        return hist

    def detect(
        self,
        batch_id: str,
        run_id: str,
        current_metrics: list[DQMetricsHistory],
        data_dir: Path | None = None,
        baseline_batch_id: str = "batch_001",
        layer: str = "bronze",
        persist: bool = True,
        use_zscore: bool = True,
        use_iqr: bool = True,
        use_iforest: bool = True,
        use_drift: bool = True,
    ) -> list[DQResult]:
        """Run Z-score, IQR, Isolation Forest, PSI, and KS-test against historical baselines."""
        base_data = data_dir or get_settings().data_dir
        hist_map = self._load_history_map(exclude_run_id=run_id)
        results: list[DQResult] = []

        # 1. Univariate Z-score and IQR on historical metrics
        for m in current_metrics:
            key = (m.table_name, m.column_name, m.metric_name)
            vals = hist_map.get(key, [])
            if len(vals) < 3:
                continue
            arr = np.array(vals, dtype=float)
            mu = float(np.mean(arr))
            sd = float(np.std(arr, ddof=0))
            floor_eps = max(abs(mu) * 0.05, 1e-4)
            eff_sd = max(sd, floor_eps)

            if use_zscore:
                z = abs(m.metric_value - mu) / eff_sd
                results.append(
                    DQResult(
                        run_id=run_id, batch_id=batch_id, layer=layer,
                        table_name=m.table_name, column_name=m.column_name,
                        check_name=f"zscore_{m.metric_name}", check_type="statistical",
                        status="FAIL" if z > self.zscore_threshold else "PASS",
                        metric_value=round(float(z), 4), threshold=self.zscore_threshold,
                        details=f"val={m.metric_value:.4f}, hist_mean={mu:.4f}, hist_std={sd:.4f}, z={z:.2f}",
                    )
                )

            if use_iqr:
                q1, q3 = float(np.percentile(arr, 25)), float(np.percentile(arr, 75))
                iqr = max(q3 - q1, floor_eps)
                lo = q1 - self.iqr_multiplier * iqr
                hi = q3 + self.iqr_multiplier * iqr
                is_out = (m.metric_value < lo) or (m.metric_value > hi)
                results.append(
                    DQResult(
                        run_id=run_id, batch_id=batch_id, layer=layer,
                        table_name=m.table_name, column_name=m.column_name,
                        check_name=f"iqr_{m.metric_name}", check_type="statistical",
                        status="FAIL" if is_out else "PASS",
                        metric_value=round(float(m.metric_value), 4), threshold=round(hi, 4),
                        details=f"val={m.metric_value:.4f}, bounds=[{lo:.4f}, {hi:.4f}]",
                    )
                )

        # 2. Multivariate Isolation Forest per table
        if use_iforest:
            with get_session(self.db_url) as session:
                all_hist = session.query(DQMetricsHistory).filter(DQMetricsHistory.run_id != run_id).all()
            by_tbl_run: dict[str, dict[str, dict[str, float]]] = {}
            for r in all_hist:
                feat = f"{r.column_name or '_'}:{r.metric_name}"
                by_tbl_run.setdefault(r.table_name, {}).setdefault(r.run_id, {})[feat] = float(r.metric_value)

            curr_by_tbl: dict[str, dict[str, float]] = {}
            for m in current_metrics:
                feat = f"{m.column_name or '_'}:{m.metric_name}"
                curr_by_tbl.setdefault(m.table_name, {})[feat] = float(m.metric_value)

            for tbl, curr_vec in curr_by_tbl.items():
                hist_runs = by_tbl_run.get(tbl, {})
                if len(hist_runs) < 4:
                    continue
                feats = sorted(curr_vec.keys())
                X_hist = np.array([[run_map.get(f, 0.0) for f in feats] for run_map in hist_runs.values()])
                X_curr = np.array([[curr_vec.get(f, 0.0) for f in feats]])
                clf = IsolationForest(contamination=self.iforest_contamination, random_state=42)
                clf.fit(X_hist)
                pred = int(clf.predict(X_curr)[0])
                score = float(clf.decision_function(X_curr)[0])
                is_anom = (pred == -1) and (score < -0.05)
                results.append(
                    DQResult(
                        run_id=run_id, batch_id=batch_id, layer=layer,
                        table_name=tbl, column_name=None,
                        check_name="iforest_table_anomaly", check_type="statistical",
                        status="FAIL" if is_anom else "PASS",
                        metric_value=round(score, 4), threshold=-0.05,
                        details=f"IsolationForest pred={pred}, score={score:.4f}",
                    )
                )

        # 3. Distribution Drift: PSI (categorical) and KS-test (continuous)
        if use_drift and (base_data / layer / baseline_batch_id).exists():
            for tbl, cols in CATEGORICAL_TARGETS.items():
                ref_df = load_parquet_table(base_data, layer, baseline_batch_id, tbl)
                cur_df = load_parquet_table(base_data, layer, batch_id, tbl)
                if ref_df is None or cur_df is None:
                    continue
                for col in cols:
                    if col in ref_df.columns and col in cur_df.columns:
                        psi = compute_psi(ref_df[col], cur_df[col])
                        results.append(
                            DQResult(
                                run_id=run_id, batch_id=batch_id, layer=layer,
                                table_name=tbl, column_name=col,
                                check_name=f"psi_{col}", check_type="statistical",
                                status="FAIL" if psi > self.psi_threshold else "PASS",
                                metric_value=round(psi, 4), threshold=self.psi_threshold,
                                details=f"PSI={psi:.4f} (threshold={self.psi_threshold})",
                            )
                        )

            for tbl, cols in NUMERIC_TARGETS.items():
                ref_df = load_parquet_table(base_data, layer, baseline_batch_id, tbl)
                cur_df = load_parquet_table(base_data, layer, batch_id, tbl)
                if ref_df is None or cur_df is None:
                    continue
                for col in cols:
                    if col in ref_df.columns and col in cur_df.columns:
                        s_ref = pd.to_numeric(ref_df[col], errors="coerce").dropna()
                        s_cur = pd.to_numeric(cur_df[col], errors="coerce").dropna()
                        if len(s_ref) < 20 or len(s_cur) < 20:
                            continue
                        ks_stat, p_val = ks_2samp(s_ref, s_cur)
                        is_drift = (p_val < self.ks_alpha) and (ks_stat >= 0.05)
                        results.append(
                            DQResult(
                                run_id=run_id, batch_id=batch_id, layer=layer,
                                table_name=tbl, column_name=col,
                                check_name=f"ks_{col}", check_type="statistical",
                                status="FAIL" if is_drift else "PASS",
                                metric_value=round(float(ks_stat), 4), threshold=self.ks_alpha,
                                details=f"KS stat={ks_stat:.4f}, p={p_val:.4e}",
                            )
                        )

        if persist and results:
            with get_session(self.db_url) as session:
                session.add_all(results)
                session.commit()

        return results
