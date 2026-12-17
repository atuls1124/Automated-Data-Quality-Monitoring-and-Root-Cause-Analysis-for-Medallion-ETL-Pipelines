"""Statistical analysis, significance testing (B3 vs B4), and publication plots."""

from __future__ import annotations

import json

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from scipy.stats import binomtest, t

from src.config import get_settings


def _clf_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    tp = int(((y_true == 1) & (y_pred == 1)).sum())
    fp = int(((y_true == 0) & (y_pred == 1)).sum())
    fn = int(((y_true == 1) & (y_pred == 0)).sum())
    tn = int(((y_true == 0) & (y_pred == 0)).sum())
    prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    rec = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
    fpr = fp / (fp + tn) if (fp + tn) > 0 else 0.0
    return {
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": round(prec, 4),
        "recall": round(rec, 4),
        "f1": round(f1, 4),
        "fpr": round(fpr, 4),
    }


def _mean_std_ci(vals: np.ndarray, confidence: float = 0.95) -> dict[str, float]:
    n = len(vals)
    if n == 0:
        return {"mean": 0.0, "std": 0.0, "ci_low": 0.0, "ci_high": 0.0}
    mu = float(np.mean(vals))
    sd = float(np.std(vals, ddof=1)) if n > 1 else 0.0
    se = sd / np.sqrt(n) if n > 1 else 0.0
    h = float(se * t.ppf((1 + confidence) / 2.0, df=max(n - 1, 1))) if n > 1 else 0.0
    return {
        "mean": round(mu, 4),
        "std": round(sd, 4),
        "ci_low": round(mu - h, 4),
        "ci_high": round(mu + h, 4),
    }


def _mcnemar_test(a: np.ndarray, b: np.ndarray) -> dict[str, float | int]:
    """Exact McNemar binomial test comparing two binary outcome vectors a (B3) and b (B4)."""
    n01 = int(((a == 0) & (b == 1)).sum())  # B3 wrong, B4 right
    n10 = int(((a == 1) & (b == 0)).sum())  # B3 right, B4 wrong
    n = n01 + n10
    p_val = float(binomtest(min(n01, n10), n=n, p=0.5).pvalue) if n > 0 else 1.0
    return {"b3_wrong_b4_right": n01, "b3_right_b4_wrong": n10, "p_value": round(p_val, 6)}


def main() -> None:
    settings = get_settings()
    exp_csv = settings.results_dir / "experiments.csv"
    oh_csv = settings.results_dir / "overhead.csv"
    plots_dir = settings.results_dir / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(exp_csv)
    df["is_fault"] = (df["fault_type"] != "clean").astype(int)
    fault_df = df[df["is_fault"] == 1].copy()

    # 1. Baseline Detection Metrics
    baselines = {}
    for code, col in [("B1_GE", "b1_detected"), ("B2_Rules", "b2_detected"),
                      ("B3_Rules_Stat", "b3_detected"), ("B4_Full", "b4_detected")]:
        m = _clf_metrics(df["is_fault"].to_numpy(), df[col].to_numpy())
        ttd_col = col.replace("_detected", "_ttd_sec")
        m["ttd_mean_sec"] = round(float(fault_df[ttd_col].mean()), 3)
        m["ttd_std_sec"] = round(float(fault_df[ttd_col].std(ddof=1)), 3)
        baselines[code] = m

    # 2. RCA Top-1 and Top-3 (B3 vs B4) + McNemar Significance Test
    rca_b3_top1 = _mean_std_ci(fault_df["b3_top1"].to_numpy())
    rca_b3_top3 = _mean_std_ci(fault_df["b3_top3"].to_numpy())
    rca_b4_top1 = _mean_std_ci(fault_df["b4_top1"].to_numpy())
    rca_b4_top3 = _mean_std_ci(fault_df["b4_top3"].to_numpy())
    mcnemar_rca = _mcnemar_test(fault_df["b3_top1"].to_numpy(), fault_df["b4_top1"].to_numpy())

    # 3. Ablation Detection F1
    ablations = {}
    for abl_name, col in [
        ("Full_B4", "b4_detected"),
        ("No_Rules", "abl_no_rules_det"),
        ("No_Drift_PSI_KS", "abl_no_drift_det"),
        ("No_IForest", "abl_no_iforest_det"),
        ("No_ZScore_IQR", "abl_no_zscore_iqr_det"),
    ]:
        ablations[abl_name] = _clf_metrics(df["is_fault"].to_numpy(), df[col].to_numpy())

    # 4. Per-fault & per-severity breakdown for B4
    per_fault = {}
    for ft, grp in fault_df.groupby("fault_type"):
        per_fault[str(ft)] = {
            "count": int(len(grp)),
            "b1_recall": round(float(grp["b1_detected"].mean()), 4),
            "b2_recall": round(float(grp["b2_detected"].mean()), 4),
            "b4_recall": round(float(grp["b4_detected"].mean()), 4),
            "b3_top1": round(float(grp["b3_top1"].mean()), 4),
            "b4_top1": round(float(grp["b4_top1"].mean()), 4),
            "b4_top3": round(float(grp["b4_top3"].mean()), 4),
        }

    # 5. Overhead summary
    oh_df = pd.read_csv(oh_csv)
    overhead_summary = {
        "trials": int(len(oh_df)),
        "runtime_no_monitor_sec": _mean_std_ci(oh_df["runtime_no_monitor_sec"].to_numpy()),
        "runtime_with_monitor_sec": _mean_std_ci(oh_df["runtime_with_monitor_sec"].to_numpy()),
        "runtime_overhead_pct": _mean_std_ci(oh_df["runtime_overhead_pct"].to_numpy()),
        "storage_no_monitor_mb": _mean_std_ci(oh_df["storage_no_monitor_mb"].to_numpy()),
        "storage_with_monitor_mb": _mean_std_ci(oh_df["storage_with_monitor_mb"].to_numpy()),
    }

    summary = {
        "total_experiments": int(len(df)),
        "fault_experiments": int(len(fault_df)),
        "clean_experiments": int((df["is_fault"] == 0).sum()),
        "baselines": baselines,
        "rca": {
            "B3_top1": rca_b3_top1,
            "B3_top3": rca_b3_top3,
            "B4_top1": rca_b4_top1,
            "B4_top3": rca_b4_top3,
            "mcnemar_b3_vs_b4_top1": mcnemar_rca,
        },
        "ablations": ablations,
        "per_fault": per_fault,
        "overhead": overhead_summary,
    }
    (settings.results_dir / "summary_metrics.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    # --- PLOTS ---
    sns.set_theme(style="whitegrid")

    # Plot 1: F1 / Recall Heatmap (Fault Type x Severity) for B4
    hm_data = fault_df.pivot_table(index="fault_type", columns="severity", values="b4_detected", aggfunc="mean")
    plt.figure(figsize=(8, 5))
    sns.heatmap(hm_data, annot=True, fmt=".2f", cmap="YlGnBu", vmin=0.0, vmax=1.0)
    plt.title("B4 Full System Detection Recall (Fault Type x Severity)")
    plt.xlabel("Injected Fault Severity")
    plt.ylabel("Fault Type")
    plt.tight_layout()
    plt.savefig(plots_dir / "f1_heatmap.png", dpi=150)
    plt.close()

    # Plot 2: Baseline Comparison (Precision, Recall, F1, Top-1 RCA)
    comp_rows = [
        {"Baseline": "B1 (GE)", "Metric": "Precision", "Score": baselines["B1_GE"]["precision"]},
        {"Baseline": "B1 (GE)", "Metric": "Recall", "Score": baselines["B1_GE"]["recall"]},
        {"Baseline": "B1 (GE)", "Metric": "F1", "Score": baselines["B1_GE"]["f1"]},
        {"Baseline": "B2 (Rules)", "Metric": "Precision", "Score": baselines["B2_Rules"]["precision"]},
        {"Baseline": "B2 (Rules)", "Metric": "Recall", "Score": baselines["B2_Rules"]["recall"]},
        {"Baseline": "B2 (Rules)", "Metric": "F1", "Score": baselines["B2_Rules"]["f1"]},
        {"Baseline": "B3 (Rules+Stat)", "Metric": "Precision", "Score": baselines["B3_Rules_Stat"]["precision"]},
        {"Baseline": "B3 (Rules+Stat)", "Metric": "Recall", "Score": baselines["B3_Rules_Stat"]["recall"]},
        {"Baseline": "B3 (Rules+Stat)", "Metric": "F1", "Score": baselines["B3_Rules_Stat"]["f1"]},
        {"Baseline": "B3 (Rules+Stat)", "Metric": "RCA Top-1", "Score": rca_b3_top1["mean"]},
        {"Baseline": "B4 (Full+Lineage)", "Metric": "Precision", "Score": baselines["B4_Full"]["precision"]},
        {"Baseline": "B4 (Full+Lineage)", "Metric": "Recall", "Score": baselines["B4_Full"]["recall"]},
        {"Baseline": "B4 (Full+Lineage)", "Metric": "F1", "Score": baselines["B4_Full"]["f1"]},
        {"Baseline": "B4 (Full+Lineage)", "Metric": "RCA Top-1", "Score": rca_b4_top1["mean"]},
    ]
    comp_df = pd.DataFrame(comp_rows)
    plt.figure(figsize=(9, 5))
    sns.barplot(data=comp_df, x="Baseline", y="Score", hue="Metric")
    plt.ylim(0, 1.08)
    plt.title("Baseline Comparison: Detection & Root-Cause Accuracy")
    plt.tight_layout()
    plt.savefig(plots_dir / "baseline_comparison.png", dpi=150)
    plt.close()

    # Plot 3: Precision-Recall Scatter / Operating Points across Baselines
    plt.figure(figsize=(6, 5))
    for code, label in [
        ("B1_GE", "B1: Great Expectations"),
        ("B2_Rules", "B2: YAML Rules Only"),
        ("B3_Rules_Stat", "B3: Rules + Statistical"),
        ("B4_Full", "B4: Full + Lineage RCA"),
    ]:
        r = baselines[code]["recall"]
        p = baselines[code]["precision"]
        plt.scatter([r], [p], s=140, label=f"{label} (F1={baselines[code]['f1']:.3f})")
    plt.xlim(0.0, 1.05)
    plt.ylim(0.0, 1.05)
    plt.xlabel("Recall")
    plt.ylabel("Precision")
    plt.title("Precision-Recall Operating Points by Baseline")
    plt.legend(loc="lower left", fontsize=8)
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig(plots_dir / "pr_curves.png", dpi=150)
    plt.close()

    # Plot 4: Overhead Bar Chart (Runtime & Storage)
    fig, axes = plt.subplots(1, 2, figsize=(9, 4))
    rt_vals = [
        overhead_summary["runtime_no_monitor_sec"]["mean"],
        overhead_summary["runtime_with_monitor_sec"]["mean"],
    ]
    rt_err = [
        overhead_summary["runtime_no_monitor_sec"]["std"],
        overhead_summary["runtime_with_monitor_sec"]["std"],
    ]
    axes[0].bar(["No Monitoring", "Full Monitoring"], rt_vals, yerr=rt_err, capsize=5, color=["#4c72b0", "#dd8452"])
    axes[0].set_ylabel("Runtime (seconds)")
    axes[0].set_title(f"Runtime Overhead ({overhead_summary['runtime_overhead_pct']['mean']:.1f}%)")

    st_vals = [
        overhead_summary["storage_no_monitor_mb"]["mean"],
        overhead_summary["storage_with_monitor_mb"]["mean"],
    ]
    axes[1].bar(["No Monitoring", "Full Monitoring"], st_vals, color=["#4c72b0", "#55a868"])
    axes[1].set_ylabel("Storage (MB / batch)")
    axes[1].set_title("Storage Footprint")

    plt.tight_layout()
    plt.savefig(plots_dir / "overhead_chart.png", dpi=150)
    plt.close()

    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
