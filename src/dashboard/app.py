"""Streamlit Monitoring & Root Cause Analysis Dashboard."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from src.config import get_settings
from src.metadata.db import DQResult, Incident, LineageEdge, PipelineRunLog, get_session

st.set_page_config(
    page_title="Medallion DQ & RCA Monitor",
    page_icon="🔍",
    layout="wide",
)

settings = get_settings()

st.title("Medallion ETL Data Quality & Root Cause Analysis")
st.caption("Non-intrusive statistical detection, lineage-based diagnosis, and controlled evaluation")

tab_overview, tab_incidents, tab_eval = st.tabs(
    ["Quality Trends & Runs", "Incidents & Lineage Drill-Down", "Evaluation Benchmarks"]
)

with get_session() as sess:
    runs = sess.query(PipelineRunLog).order_by(PipelineRunLog.id.desc()).limit(100).all()
    dq_rows = sess.query(DQResult).order_by(DQResult.id.desc()).limit(1000).all()
    incidents = sess.query(Incident).order_by(Incident.created_at.desc()).limit(50).all()
    lineage_rows = sess.query(LineageEdge).order_by(LineageEdge.id.desc()).limit(200).all()

with tab_overview:
    if not dq_rows:
        st.info("No monitoring runs recorded yet. Run `.\\scripts\\demo.ps1` to populate.")
    else:
        df_dq = pd.DataFrame(
            [
                {
                    "run_id": r.run_id,
                    "batch_id": r.batch_id,
                    "layer": r.layer,
                    "table_name": r.table_name,
                    "column_name": r.column_name or "*",
                    "check_name": r.check_name,
                    "check_type": r.check_type,
                    "status": r.status,
                    "metric_value": r.metric_value,
                    "recorded_at": r.recorded_at,
                }
                for r in dq_rows
            ]
        )
        pass_rate = (df_dq["status"] == "PASS").mean() * 100.0
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Overall Check Pass Rate", f"{pass_rate:.1f}%")
        col2.metric("Total Checks Executed", len(df_dq))
        col3.metric("Open Incidents", sum(1 for i in incidents if i.status == "OPEN"))
        col4.metric("Pipeline Stage Logs", len(runs))

        trend = (
            df_dq.groupby(["batch_id", "check_type"], as_index=False)
            .apply(lambda g: pd.Series({"pass_rate": (g["status"] == "PASS").mean() * 100.0}))
            .reset_index(drop=True)
        )
        fig = px.line(
            trend, x="batch_id", y="pass_rate", color="check_type", markers=True,
            title="Quality Score Trend by Batch & Check Type (%)",
        )
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Recent Failing Checks")
        st.dataframe(df_dq[df_dq["status"] == "FAIL"].head(50), use_container_width=True)

with tab_incidents:
    if not incidents:
        st.info("No incidents generated yet.")
    else:
        inc_options = {f"{i.incident_id} | {i.batch_id} | {i.predicted_fault_type}": i for i in incidents}
        sel_label = st.selectbox("Select Incident to Drill Down", list(inc_options.keys()))
        inc = inc_options[sel_label]

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Severity", inc.severity)
        c2.metric("Predicted Fault", inc.predicted_fault_type)
        c3.metric("Top Table.Column", f"{inc.top_cause_table}.{inc.top_cause_column or '*'}")
        c4.metric("Confidence", f"{inc.confidence:.2f}")

        ranked = json.loads(inc.ranked_causes_json)
        st.subheader("Ranked Candidate Root Causes")
        st.dataframe(pd.DataFrame(ranked), use_container_width=True)

        if inc.report_path and Path(inc.report_path).exists():
            with st.expander("View Generated Markdown Incident Report", expanded=True):
                st.markdown(Path(inc.report_path).read_text(encoding="utf-8"))

        st.subheader("Run Lineage Edges")
        lin_df = pd.DataFrame(
            [
                {
                    "job_name": e.job_name,
                    "source_entity": e.source_entity,
                    "target_entity": e.target_entity,
                    "edge_type": e.edge_type,
                }
                for e in lineage_rows
                if e.run_id == inc.run_id
            ]
        )
        st.dataframe(lin_df, use_container_width=True)

with tab_eval:
    summary_path = settings.results_dir / "summary_metrics.json"
    if not summary_path.exists():
        st.info("Run `scripts/run_experiments.py` and `scripts/analyze_results.py` to populate evaluation results.")
    else:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        st.subheader(f"Experimental Evaluation ({summary['total_experiments']} Runs)")
        st.json(summary["baselines"])
        st.subheader("RCA Accuracy (B3 vs B4) & McNemar Test")
        st.json(summary["rca"])

        plots_dir = settings.results_dir / "plots"
        if plots_dir.exists():
            cols = st.columns(2)
            for idx, img_name in enumerate(
                ["baseline_comparison.png", "f1_heatmap.png", "pr_curves.png", "overhead_chart.png"]
            ):
                p = plots_dir / img_name
                if p.exists():
                    cols[idx % 2].image(str(p), caption=img_name, use_container_width=True)
