# Experimental Evaluation (`docs/evaluation.md`)

All metrics below are computed directly from the 220 controlled experiments executed in this workspace (`results/experiments.csv`, `results/overhead.csv`, `results/summary_metrics.json`).

## 1. Experimental Setup

- **Dataset**: Seeded Olist multi-table CSVs (7 tables) + semi-structured JSONL clickstream (`clickstream_events.jsonl`), `batch_001`–`batch_005` as clean historical baselines, `batch_006` as the evaluation source.
- **Matrix**: 8 fault types $\times$ 3 severities (`1%`, `5%`, `20%`) $\times$ 8 repeats = **192 faulted runs** + **28 clean runs** = **220 total experiments**.
- **Baselines**:
  - **B1**: Great Expectations (`great_expectations==0.18.21`) single-table column rules.
  - **B2**: Custom YAML Rule Engine (`RuleEngine`: completeness, uniqueness, range, FK, schema drift, freshness, reconciliation).
  - **B3**: Rules + Statistical & Drift Engine (Z-score, IQR, Isolation Forest, PSI, KS-test) *without* lineage RCA.
  - **B4**: Full System (Rules + Statistical & Drift + Lineage-Aware `RootCauseEngine`).

## 2. Detection Performance (RQ1)

| System / Baseline | TP | FP | FN | TN | Precision | Recall | $F_1$ | FPR | Mean TTD (s) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **B1 (Great Expectations)** | 84 | 0 | 108 | 28 | 1.0000 | 0.4375 | 0.6087 | 0.0000 | 6.796 $\pm$ 1.308 |
| **B2 (YAML Rules Only)** | 108 | 0 | 84 | 28 | 1.0000 | 0.5625 | 0.7200 | 0.0000 | 6.822 $\pm$ 1.305 |
| **B3 (Rules + Statistical)** | 182 | 0 | 10 | 28 | 1.0000 | 0.9479 | **0.9733** | 0.0000 | 8.001 $\pm$ 1.312 |
| **B4 (Full + Lineage RCA)** | 182 | 0 | 10 | 28 | 1.0000 | 0.9479 | **0.9733** | 0.0000 | 8.003 $\pm$ 1.312 |

### Per-Fault Recall & RCA Breakdown

| Fault Type | $N$ | B1 Recall | B2 Recall | B4 Recall | B3 Top-1 RCA | B4 Top-1 RCA | B4 Top-3 RCA |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `category_distribution_shift` | 24 | 0.0000 | 0.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| `column_dropped` | 24 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| `duplicate_load` | 24 | 0.6667 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| `late_missing_file` | 24 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| `null_spike` | 24 | 0.6250 | 0.6250 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| `outlier_injection` | 24 | 0.2083 | 0.2083 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| `referential_break` | 24 | 0.0000 | 0.6667 | 0.6667 | 0.0000 | 0.6667 | 0.6667 |
| `value_drift` | 24 | 0.0000 | 0.0000 | 0.9167 | 0.2917 | 0.2917 | 0.9167 |

## 3. Root Cause Analysis & Significance Test (RQ2)

| System | Top-1 Accuracy (Mean $\pm$ Std) | Top-1 95% CI | Top-3 Accuracy (Mean $\pm$ Std) | Top-3 95% CI |
| :--- | :---: | :---: | :---: | :---: |
| **B3 (No Lineage)** | 0.7865 $\pm$ 0.4109 | [0.7280, 0.8449] | 0.8646 $\pm$ 0.3431 | [0.8157, 0.9134] |
| **B4 (With Lineage)** | **0.8698 $\pm$ 0.3374** | [0.8218, 0.9178] | **0.9479 $\pm$ 0.2228** | [0.9162, 0.9796] |

- **Exact McNemar's Test (B3 vs B4 Top-1 RCA)**: `b3_wrong_b4_right = 16`, `b3_right_b4_wrong = 0`, **$p = 3.1 \times 10^{-5}$** ($p < 0.001$). Lineage propagation yields a statistically significant improvement in Top-1 root-cause identification, notably resolving Silver/Gold referential-integrity symptoms back to their Bronze source tables.

## 4. Ablation Study

| Variant | Precision | Recall | $F_1$ | $\Delta F_1$ vs Full B4 |
| :--- | :---: | :---: | :---: | :---: |
| **Full B4** | 1.0000 | 0.9479 | **0.9733** | — |
| **No Rules** | 1.0000 | 0.6562 | 0.7925 | -0.1808 |
| **No Z-score / IQR** | 1.0000 | 0.8646 | 0.9274 | -0.0459 |
| **No Drift (PSI / KS)** | 1.0000 | 0.8698 | 0.9304 | -0.0429 |
| **No Isolation Forest** | 1.0000 | 0.9479 | 0.9733 | 0.0000 |

## 5. Runtime & Storage Overhead (RQ3)

Measured over 10 paired trials (`results/overhead.csv`):
- **ETL Runtime (No Monitoring)**: `6.5675 ± 0.2407 s` (95% CI: `[6.3953, 6.7396] s`)
- **ETL + Full Monitoring + Lineage**: `7.0182 ± 0.2404 s` (95% CI: `[6.8463, 7.1902] s`)
- **Runtime Overhead**: **`6.94% ± 3.90%`** (95% CI: `[4.14%, 9.73%]`) — well below the `< 15%` target.
- **Storage Overhead**: `0.9400 MB/batch` $\rightarrow$ `0.9925 MB/batch` (`+5.59%`).

## 6. Visualizations

- `results/plots/baseline_comparison.png`
- `results/plots/f1_heatmap.png`
- `results/plots/pr_curves.png`
- `results/plots/overhead_chart.png`

## 7. Limitations & Threats to Validity

1. **Internal Validity**: Synthetic Olist-compatible batches exhibit stationary distributions across `batch_001`–`batch_006`; real-world seasonal shifts (e.g., holiday sales) could increase statistical FPR unless seasonal baselines are modeled.
2. **Construct Validity**: On `value_drift` at 1% severity (`1.05x` scale), `outlier_injection` heuristics (`std`/`p99`) sometimes outranked `value_drift` (`mean`/`ks`) in Top-1 RCA (Top-1 `0.2917`, Top-3 `0.9167`). Similarly, `referential_break` at 1% severity fell within the `0.99` FK match threshold (`min_match_rate: 0.99`).
3. **External Validity**: Experiments ran in PySpark `local[4]` mode on a single 16 GB Windows 11 workstation with 2,000-order batches; cluster-scale network shuffle and multi-terabyte Parquet I/O profiles are not directly measured here.
4. **Isolation Forest Redundancy**: With 5 historical baseline batches and a conservative `-0.05` score threshold to maintain `0.0` FPR, `No_IForest` achieved identical $F_1$ to Full B4. Longer historical windows ($N \ge 30$ runs) would better leverage multivariate Isolation Forest.
