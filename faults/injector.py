"""Controlled Fault Injector with 8-class taxonomy and ground-truth labeling."""

from __future__ import annotations

import json
import shutil
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from src.etl.medallion import RAW_TABLE_MAP

FAULT_TYPES: tuple[str, ...] = (
    "column_dropped",
    "null_spike",
    "duplicate_load",
    "late_missing_file",
    "value_drift",
    "outlier_injection",
    "referential_break",
    "category_distribution_shift",
)

# Valid (table, column) targets per fault type for realistic multi-table injection
FAULT_TARGETS: dict[str, list[tuple[str, str | None]]] = {
    "column_dropped": [
        ("order_items", "price"),
        ("products", "product_category_name"),
        ("payments", "payment_value"),
        ("clickstream_events", "event_type"),
    ],
    "null_spike": [
        ("order_items", "price"),
        ("orders", "order_status"),
        ("customers", "customer_state"),
        ("clickstream_events", "device_type"),
    ],
    "duplicate_load": [
        ("orders", None),
        ("order_items", None),
        ("payments", None),
        ("clickstream_events", None),
    ],
    "late_missing_file": [
        ("payments", None),
        ("reviews", None),
        ("clickstream_events", None),
    ],
    "value_drift": [
        ("order_items", "price"),
        ("order_items", "freight_value"),
        ("payments", "payment_value"),
        ("clickstream_events", "session_duration_sec"),
    ],
    "outlier_injection": [
        ("order_items", "price"),
        ("order_items", "freight_value"),
        ("payments", "payment_value"),
        ("clickstream_events", "session_duration_sec"),
    ],
    "referential_break": [
        ("order_items", "product_id"),
        ("orders", "customer_id"),
        ("payments", "order_id"),
    ],
    "category_distribution_shift": [
        ("customers", "customer_state"),
        ("products", "product_category_name"),
        ("payments", "payment_type"),
        ("clickstream_events", "device_type"),
    ],
}


@dataclass(frozen=True)
class FaultGroundTruth:
    """Ground-truth label for a controlled fault-injection experiment."""

    fault_type: str
    severity: float
    table_name: str
    column_name: str | None
    source_file: str
    seed: int

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def _read_raw(path: Path, fmt: str) -> pd.DataFrame:
    if fmt == "csv":
        return pd.read_csv(path)
    with path.open("r", encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]
    return pd.DataFrame(records)


def _write_raw(df: pd.DataFrame, path: Path, fmt: str) -> None:
    if fmt == "csv":
        df.to_csv(path, index=False)
    else:
        with path.open("w", encoding="utf-8") as f:
            for rec in df.to_dict(orient="records"):
                f.write(json.dumps(rec) + "\n")


def inject_fault(
    clean_batch_dir: Path,
    target_batch_dir: Path,
    fault_type: str,
    severity: float = 0.05,
    seed: int = 42,
    target_table: str | None = None,
    target_column: str | None = None,
) -> FaultGroundTruth:
    """Copy a clean raw batch and inject a controlled fault, returning ground truth."""
    if target_batch_dir.exists():
        shutil.rmtree(target_batch_dir)
    shutil.copytree(clean_batch_dir, target_batch_dir)

    if fault_type == "clean":
        return FaultGroundTruth(
            fault_type="clean",
            severity=0.0,
            table_name="none",
            column_name=None,
            source_file="none",
            seed=seed,
        )

    if fault_type not in FAULT_TYPES:
        raise ValueError(f"Unknown fault_type '{fault_type}'. Expected one of {FAULT_TYPES} or 'clean'.")

    rng = np.random.default_rng(seed)
    candidates = FAULT_TARGETS[fault_type]
    if target_table is not None:
        tbl, col = target_table, target_column
    else:
        tbl, col = candidates[int(rng.integers(0, len(candidates)))]

    filename, fmt = RAW_TABLE_MAP[tbl]
    file_path = target_batch_dir / filename

    if fault_type == "late_missing_file":
        if file_path.exists():
            file_path.unlink()
        return FaultGroundTruth(
            fault_type=fault_type,
            severity=1.0,
            table_name=tbl,
            column_name=None,
            source_file=filename,
            seed=seed,
        )

    df = _read_raw(file_path, fmt)
    n_rows = len(df)
    k = max(1, int(round(n_rows * severity)))
    idx = rng.choice(n_rows, size=min(k, n_rows), replace=False)

    if fault_type == "column_dropped":
        assert col is not None
        df = df.drop(columns=[col])
    elif fault_type == "null_spike":
        assert col is not None
        df.loc[idx, col] = None
    elif fault_type == "duplicate_load":
        dup_rows = df.iloc[idx].copy()
        df = pd.concat([df, dup_rows], ignore_index=True)
    elif fault_type == "value_drift":
        assert col is not None
        scale = 1.0 + 5.0 * severity  # 1%->1.05x, 5%->1.25x, 20%->2.0x
        df[col] = pd.to_numeric(df[col], errors="coerce") * scale
    elif fault_type == "outlier_injection":
        assert col is not None
        vals = pd.to_numeric(df[col], errors="coerce")
        hi = float(vals.max()) if vals.notna().any() else 100.0
        df.loc[idx, col] = hi * 25.0 + 9999.0
    elif fault_type == "referential_break":
        assert col is not None
        df.loc[idx, col] = [f"orphan_{i:06d}" for i in range(len(idx))]
    elif fault_type == "category_distribution_shift":
        assert col is not None
        shift_frac = min(0.85, severity * 4.0)  # 1%->4%, 5%->20%, 20%->80%
        k_shift = max(1, int(round(n_rows * shift_frac)))
        shift_idx = rng.choice(n_rows, size=min(k_shift, n_rows), replace=False)
        df.loc[shift_idx, col] = f"shifted_cat_{col}"

    _write_raw(df, file_path, fmt)
    return FaultGroundTruth(
        fault_type=fault_type,
        severity=severity,
        table_name=tbl,
        column_name=col,
        source_file=filename,
        seed=seed,
    )
