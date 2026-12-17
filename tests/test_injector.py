"""Tests for controlled Fault Injector across all 8 fault types + clean."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from faults.injector import FAULT_TYPES, inject_fault
from scripts.generate_dataset import generate_batch


@pytest.mark.parametrize("fault_type", [*FAULT_TYPES, "clean"])
def test_inject_all_fault_types(tmp_path: Path, fault_type: str) -> None:
    clean_dir = tmp_path / "clean_batch"
    generate_batch(tmp_path, "clean_batch", batch_index=1, n_orders=100, seed=42)

    target_dir = tmp_path / f"fault_{fault_type}"
    gt = inject_fault(clean_dir, target_dir, fault_type=fault_type, severity=0.05, seed=101)
    assert gt.fault_type == fault_type

    if fault_type == "late_missing_file":
        assert not (target_dir / gt.source_file).exists()
    elif fault_type == "column_dropped":
        if gt.source_file.endswith(".csv"):
            df = pd.read_csv(target_dir / gt.source_file)
            assert gt.column_name not in df.columns
    elif fault_type == "duplicate_load":
        if gt.source_file.endswith(".csv"):
            df_clean = pd.read_csv(clean_dir / gt.source_file)
            df_fault = pd.read_csv(target_dir / gt.source_file)
            assert len(df_fault) > len(df_clean)
    elif fault_type == "null_spike":
        if gt.source_file.endswith(".csv"):
            df_fault = pd.read_csv(target_dir / gt.source_file)
            assert df_fault[gt.column_name].isna().sum() >= 4
