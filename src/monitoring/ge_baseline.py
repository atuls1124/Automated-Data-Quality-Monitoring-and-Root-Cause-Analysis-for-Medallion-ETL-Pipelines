"""Baseline B1: Great Expectations column-level validation baseline."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import great_expectations as gx
import pandas as pd
import yaml

from src.config import get_settings
from src.metadata.db import DQResult
from src.monitoring.rules import load_parquet_table


class GreatExpectationsBaseline:
    """Runs Great Expectations single-table expectations as Baseline B1."""

    def __init__(self, rules_path: Path | None = None) -> None:
        self.rules_path = rules_path or get_settings().dq_rules_path
        with self.rules_path.open("r", encoding="utf-8") as f:
            self.config: dict[str, Any] = yaml.safe_load(f)

    def run(self, batch_id: str, run_id: str, data_dir: Path | None = None) -> list[DQResult]:
        """Evaluate basic GX expectations on Bronze tables."""
        base_data = data_dir or get_settings().data_dir
        results: list[DQResult] = []

        for tbl_name, spec in self.config.get("tables", {}).items():
            layer = spec.get("layer", "bronze")
            df = load_parquet_table(base_data, layer, batch_id, tbl_name)
            if df is None:
                results.append(
                    DQResult(
                        run_id=run_id,
                        batch_id=batch_id,
                        layer=layer,
                        table_name=tbl_name,
                        column_name=None,
                        check_name="ge_table_exists",
                        check_type="ge_baseline",
                        status="FAIL",
                        metric_value=0.0,
                        threshold=1.0,
                        details=f"Missing table {tbl_name}",
                    )
                )
                continue

            ge_df = gx.from_pandas(df)

            # Completeness expectations
            for col, min_rate in spec.get("completeness", {}).items():
                if col not in df.columns:
                    results.append(
                        DQResult(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl_name,
                            column_name=col, check_name=f"ge_col_exists_{col}",
                            check_type="ge_baseline", status="FAIL", metric_value=0.0, threshold=1.0,
                            details=f"Missing column {col}",
                        )
                    )
                    continue
                res = ge_df.expect_column_values_to_not_be_null(col, mostly=float(min_rate))
                results.append(
                    DQResult(
                        run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl_name,
                        column_name=col, check_name=f"ge_not_null_{col}",
                        check_type="ge_baseline",
                        status="PASS" if res["success"] else "FAIL",
                        metric_value=1.0 if res["success"] else 0.0,
                        threshold=float(min_rate),
                        details=str(res.get("result", {})),
                    )
                )

            # Uniqueness expectations (single-column PKs)
            for pk_spec in spec.get("uniqueness", []):
                pk_cols = [c.strip() for c in pk_spec.split(",")]
                if len(pk_cols) == 1 and pk_cols[0] in df.columns:
                    col = pk_cols[0]
                    res = ge_df.expect_column_values_to_be_unique(col)
                    results.append(
                        DQResult(
                            run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl_name,
                            column_name=col, check_name=f"ge_unique_{col}",
                            check_type="ge_baseline",
                            status="PASS" if res["success"] else "FAIL",
                            metric_value=1.0 if res["success"] else 0.0,
                            threshold=1.0,
                            details=str(res.get("result", {})),
                        )
                    )

            # Range expectations
            for col, bounds in spec.get("range", {}).items():
                if col not in df.columns:
                    continue
                ge_df[col] = pd.to_numeric(df[col], errors="coerce")
                res = ge_df.expect_column_values_to_be_between(
                    col,
                    min_value=float(bounds.get("min", float("-inf"))),
                    max_value=float(bounds.get("max", float("inf"))),
                    mostly=0.995,
                )
                results.append(
                    DQResult(
                        run_id=run_id, batch_id=batch_id, layer=layer, table_name=tbl_name,
                        column_name=col, check_name=f"ge_between_{col}",
                        check_type="ge_baseline",
                        status="PASS" if res["success"] else "FAIL",
                        metric_value=1.0 if res["success"] else 0.0,
                        threshold=0.995,
                        details=str(res.get("result", {})),
                    )
                )

        return results
