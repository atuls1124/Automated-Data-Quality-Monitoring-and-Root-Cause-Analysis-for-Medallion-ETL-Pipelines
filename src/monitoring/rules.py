"""YAML-driven declarative Rule Engine for Medallion ETL monitoring."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from src.config import get_settings
from src.metadata.db import DQResult, get_session


def load_parquet_table(data_dir: Path, layer: str, batch_id: str, table_name: str) -> pd.DataFrame | None:
    """Load a Parquet table (single or partitioned) into a Pandas DataFrame."""
    path = data_dir / layer / batch_id / table_name
    if not path.exists():
        return None
    try:
        return pd.read_parquet(path)
    except Exception:
        return None


class RuleEngine:
    """Evaluates completeness, uniqueness, range, schema drift, freshness, FK, and reconciliation rules."""

    def __init__(self, rules_path: Path | None = None, db_url: str | None = None) -> None:
        settings = get_settings()
        self.rules_path = rules_path or settings.dq_rules_path
        self.db_url = db_url
        with self.rules_path.open("r", encoding="utf-8") as f:
            self.config: dict[str, Any] = yaml.safe_load(f)

    def _make_result(
        self,
        run_id: str,
        batch_id: str,
        layer: str,
        table_name: str,
        column_name: str | None,
        check_name: str,
        status: str,
        metric_value: float | None,
        threshold: float | None,
        details: str,
    ) -> DQResult:
        return DQResult(
            run_id=run_id,
            batch_id=batch_id,
            layer=layer,
            table_name=table_name,
            column_name=column_name,
            check_name=check_name,
            check_type="rule",
            status=status,
            metric_value=metric_value,
            threshold=threshold,
            details=details,
        )

    def run(
        self,
        batch_id: str,
        run_id: str,
        data_dir: Path | None = None,
        persist: bool = True,
    ) -> list[DQResult]:
        """Run all configured YAML rules for a batch and optionally persist to metadata DB."""
        base_data = data_dir or get_settings().data_dir
        results: list[DQResult] = []
        table_cache: dict[tuple[str, str], pd.DataFrame | None] = {}

        def get_df(layer: str, tbl: str) -> pd.DataFrame | None:
            key = (layer, tbl)
            if key not in table_cache:
                table_cache[key] = load_parquet_table(base_data, layer, batch_id, tbl)
            return table_cache[key]

        # 1. Per-table checks (freshness, schema_drift, completeness, uniqueness, range)
        for tbl_name, spec in self.config.get("tables", {}).items():
            layer = spec.get("layer", "bronze")
            df = get_df(layer, tbl_name)

            # Freshness / table presence
            min_rows = float(spec.get("freshness", {}).get("min_rows", 1))
            if df is None:
                results.append(
                    self._make_result(
                        run_id, batch_id, layer, tbl_name, None,
                        "freshness_table_present", "FAIL", 0.0, min_rows,
                        f"Table {layer}.{tbl_name} is missing (late/missing file)",
                    )
                )
                continue

            row_cnt = float(len(df))
            results.append(
                self._make_result(
                    run_id, batch_id, layer, tbl_name, None,
                    "freshness_min_rows", "PASS" if row_cnt >= min_rows else "FAIL",
                    row_cnt, min_rows, f"Row count={int(row_cnt)}",
                )
            )

            # Schema drift
            req_cols = set(spec.get("required_columns", []))
            observed_cols = set(df.columns)
            missing_cols = sorted(req_cols - observed_cols)
            results.append(
                self._make_result(
                    run_id, batch_id, layer, tbl_name,
                    missing_cols[0] if missing_cols else None,
                    "schema_drift",
                    "FAIL" if missing_cols else "PASS",
                    float(len(missing_cols)),
                    0.0,
                    f"Missing columns: {missing_cols}" if missing_cols else "All required columns present",
                )
            )

            # Completeness
            for col, min_rate in spec.get("completeness", {}).items():
                if col not in df.columns:
                    continue
                non_null_rate = float(df[col].notna().mean()) if len(df) > 0 else 0.0
                # Also treat empty strings in CSVs as null
                if df[col].dtype == object:
                    non_empty = df[col].dropna().astype(str).str.strip().ne("").sum()
                    non_null_rate = float(non_empty / len(df)) if len(df) > 0 else 0.0
                results.append(
                    self._make_result(
                        run_id, batch_id, layer, tbl_name, col,
                        f"completeness_{col}",
                        "PASS" if non_null_rate >= float(min_rate) else "FAIL",
                        round(non_null_rate, 6), float(min_rate),
                        f"Non-null rate={non_null_rate:.4f} (threshold={min_rate})",
                    )
                )

            # Uniqueness
            for pk_spec in spec.get("uniqueness", []):
                pk_cols = [c.strip() for c in pk_spec.split(",")]
                if not all(c in df.columns for c in pk_cols) or len(df) == 0:
                    continue
                dup_count = int(df.duplicated(subset=pk_cols).sum())
                dup_rate = float(dup_count / len(df))
                results.append(
                    self._make_result(
                        run_id, batch_id, layer, tbl_name, pk_cols[0],
                        f"uniqueness_{'_'.join(pk_cols)}",
                        "PASS" if dup_count == 0 else "FAIL",
                        round(dup_rate, 6), 0.0,
                        f"Duplicate rows={dup_count} ({dup_rate:.4%})",
                    )
                )

            # Range checks
            for col, bounds in spec.get("range", {}).items():
                if col not in df.columns or len(df) == 0:
                    continue
                numeric_vals = pd.to_numeric(df[col], errors="coerce").dropna()
                if len(numeric_vals) == 0:
                    continue
                min_v = float(bounds.get("min", float("-inf")))
                max_v = float(bounds.get("max", float("inf")))
                out_of_range = int(((numeric_vals < min_v) | (numeric_vals > max_v)).sum())
                oor_rate = float(out_of_range / len(numeric_vals))
                results.append(
                    self._make_result(
                        run_id, batch_id, layer, tbl_name, col,
                        f"range_{col}",
                        "PASS" if oor_rate <= 0.005 else "FAIL",
                        round(oor_rate, 6), 0.005,
                        f"Out-of-range={out_of_range} ({oor_rate:.4%}) outside [{min_v}, {max_v}]",
                    )
                )

        # 2. Referential Integrity
        for fk in self.config.get("referential_integrity", []):
            c_df = get_df(fk["child_layer"], fk["child_table"])
            p_df = get_df(fk["parent_layer"], fk["parent_table"])
            if c_df is None or p_df is None:
                continue
            c_col, p_col = fk["child_column"], fk["parent_column"]
            if c_col not in c_df.columns or p_col not in p_df.columns or len(c_df) == 0:
                continue
            parent_keys = set(p_df[p_col].dropna().astype(str))
            child_vals = c_df[c_col].dropna().astype(str)
            match_rate = float(child_vals.isin(parent_keys).mean()) if len(child_vals) > 0 else 0.0
            min_match = float(fk["min_match_rate"])
            results.append(
                self._make_result(
                    run_id, batch_id, fk["child_layer"], fk["child_table"], c_col,
                    fk["name"],
                    "PASS" if match_rate >= min_match else "FAIL",
                    round(match_rate, 6), min_match,
                    f"FK match rate={match_rate:.4f} against {fk['parent_table']}.{p_col}",
                )
            )

        # 3. Source-vs-Target Reconciliation
        for rec in self.config.get("reconciliation", []):
            s_df = get_df(rec["source_layer"], rec["source_table"])
            t_df = get_df(rec["target_layer"], rec["target_table"])
            if s_df is None or t_df is None or len(s_df) == 0:
                continue
            loss_rate = max(0.0, (len(s_df) - len(t_df)) / len(s_df))
            max_loss = float(rec["max_row_loss_rate"])
            results.append(
                self._make_result(
                    run_id, batch_id, rec["target_layer"], rec["target_table"], None,
                    rec["name"],
                    "PASS" if loss_rate <= max_loss else "FAIL",
                    round(loss_rate, 6), max_loss,
                    f"Row loss rate={loss_rate:.4%} ({len(s_df)} -> {len(t_df)})",
                )
            )

        if persist and results:
            with get_session(self.db_url) as session:
                session.add_all(results)
                session.commit()

        return results
