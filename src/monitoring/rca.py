"""Lineage-aware Root Cause Analysis (RCA) Engine and Incident Report Generator."""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

from src.config import get_settings
from src.etl.medallion import RAW_TABLE_MAP
from src.metadata.db import DQResult, Incident, LineageEdge, get_session


@dataclass
class CandidateCause:
    """A ranked root-cause hypothesis."""

    table_name: str
    column_name: str | None
    fault_type: str
    source_file: str
    score: float
    confidence: float
    lineage_path: list[str]
    evidence: list[str]

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def _classify_check_to_fault(check_name: str, check_type: str, details: str | None) -> tuple[str, float]:
    """Map a failing check signature to the 8-class fault taxonomy and weight."""
    c = check_name.lower()
    d = (details or "").lower()
    if c == "schema_drift":
        return "column_dropped", 10.0
    if c == "freshness_table_present" or "is missing" in d:
        return "late_missing_file", 10.0
    if "row_count" in c and "val=0.0000" in d:
        return "late_missing_file", 9.0
    if c.startswith("completeness_") or "null_rate" in c:
        return "null_spike", 8.5
    if c.startswith("uniqueness_") or "row_count" in c:
        return "duplicate_load", 8.5
    if c.startswith("fk_"):
        return "referential_break", 9.0
    if c.startswith("psi_") or "cat_entropy" in c:
        return "category_distribution_shift", 8.5
    if c.startswith("range_") or "p99" in c or "std" in c:
        return "outlier_injection", 8.0
    if c.startswith("ks_") or "mean" in c:
        return "value_drift", 7.5
    if c == "iforest_table_anomaly":
        return "value_drift", 3.0
    if c.startswith("recon_"):
        return "late_missing_file", 3.0
    return "value_drift", 2.0


class RootCauseEngine:
    """Correlates DQ alerts with run-level lineage to rank root causes and emit incident reports."""

    def __init__(self, db_url: str | None = None, incidents_dir: Path | None = None) -> None:
        settings = get_settings()
        self.db_url = db_url
        self.incidents_dir = incidents_dir or settings.incidents_dir
        self.incidents_dir.mkdir(parents=True, exist_ok=True)

    def _load_reverse_lineage(self, run_id: str) -> dict[str, list[str]]:
        """Build child_entity -> [parent_entity, ...] from the lineage table."""
        rev: dict[str, list[str]] = {}
        with get_session(self.db_url) as session:
            edges = session.query(LineageEdge).filter(LineageEdge.run_id == run_id).all()
            for e in edges:
                rev.setdefault(e.target_entity, []).append(e.source_entity)
        return rev

    def _trace_to_raw(self, entity: str, rev_lineage: dict[str, list[str]]) -> list[str]:
        """Trace a table/entity backwards through lineage to its raw source file."""
        visited: list[str] = [entity]
        curr = entity
        for _ in range(5):
            parents = rev_lineage.get(curr, [])
            if not parents:
                break
            curr = parents[0]
            visited.append(curr)
        return list(reversed(visited))

    def analyze(
        self,
        run_id: str,
        batch_id: str,
        dq_results: list[DQResult],
        use_lineage: bool = True,
        persist: bool = True,
        write_reports: bool = True,
    ) -> Incident | None:
        """Diagnose failing DQ checks, rank candidate causes, and generate an Incident."""
        failures = [r for r in dq_results if r.status == "FAIL"]
        if not failures:
            return None

        rev_lineage = self._load_reverse_lineage(run_id) if use_lineage else {}

        # Aggregate scores by (table_name, column_name, fault_type)
        buckets: dict[tuple[str, str | None, str], dict[str, object]] = {}

        for f in failures:
            fault_type, base_w = _classify_check_to_fault(f.check_name, f.check_type, f.details)
            tbl = f.table_name
            col = f.column_name

            # With lineage, downstream Gold/Silver symptoms propagate credit upstream to Bronze/raw
            lineage_path: list[str] = []
            if use_lineage:
                entity = f"{f.layer}.{tbl}"
                lineage_path = self._trace_to_raw(entity, rev_lineage)
                # Prefer upstream Bronze table if this is a Gold reconciliation failure
                if f.layer == "gold" and len(lineage_path) >= 2:
                    for node in lineage_path:
                        if node.startswith("bronze."):
                            tbl = node.split(".", 1)[1]
                            base_w *= 0.6  # symptom weight
                            break
                # Boost checks that trace directly to a raw source file
                if any(n.startswith("raw:") for n in lineage_path) or tbl in RAW_TABLE_MAP:
                    base_w *= 1.25
            else:
                # Without lineage, non-bronze alerts cannot resolve to raw source files
                if f.layer != "bronze":
                    tbl = f"{f.layer}.{tbl}"
                    base_w *= 1.1

            key = (tbl, col, fault_type)
            if key not in buckets:
                src_file = RAW_TABLE_MAP[tbl][0] if tbl in RAW_TABLE_MAP else "unknown"
                buckets[key] = {
                    "table_name": tbl,
                    "column_name": col,
                    "fault_type": fault_type,
                    "source_file": src_file,
                    "score": 0.0,
                    "lineage_path": lineage_path,
                    "evidence": [],
                }
            buckets[key]["score"] = float(buckets[key]["score"]) + base_w
            ev_list: list[str] = buckets[key]["evidence"]  # type: ignore[assignment]
            ev_list.append(f"[{f.layer}.{f.table_name}.{f.column_name or '*'}] {f.check_name}: {f.details}")

        # Also boost (table, col) if multiple checks point to the same (table, column)
        total_score = sum(float(b["score"]) for b in buckets.values()) or 1.0
        candidates: list[CandidateCause] = []
        for b in buckets.values():
            sc = float(b["score"])
            candidates.append(
                CandidateCause(
                    table_name=str(b["table_name"]),
                    column_name=b["column_name"],  # type: ignore[arg-type]
                    fault_type=str(b["fault_type"]),
                    source_file=str(b["source_file"]),
                    score=round(sc, 3),
                    confidence=round(min(0.99, sc / total_score), 3),
                    lineage_path=list(b["lineage_path"]),  # type: ignore[arg-type]
                    evidence=list(b["evidence"]),  # type: ignore[arg-type]
                )
            )

        candidates.sort(key=lambda c: c.score, reverse=True)
        top = candidates[0]
        incident_id = f"inc_{batch_id}_{uuid.uuid4().hex[:8]}"
        severity = "CRITICAL" if len(failures) >= 5 else ("HIGH" if len(failures) >= 2 else "MEDIUM")

        report_md_path = self.incidents_dir / f"{incident_id}.md"
        report_json_path = self.incidents_dir / f"{incident_id}.json"

        if write_reports:
            self._write_reports(incident_id, run_id, batch_id, severity, candidates, report_md_path, report_json_path)

        incident = Incident(
            incident_id=incident_id,
            run_id=run_id,
            batch_id=batch_id,
            severity=severity,
            top_cause_table=top.table_name,
            top_cause_column=top.column_name,
            predicted_fault_type=top.fault_type,
            confidence=top.confidence,
            ranked_causes_json=json.dumps([c.to_dict() for c in candidates[:5]]),
            report_path=str(report_md_path) if write_reports else None,
            status="OPEN",
            created_at=datetime.now(UTC),
        )

        if persist:
            with get_session(self.db_url) as session:
                session.add(incident)
                session.commit()

        return incident

    def _write_reports(
        self,
        incident_id: str,
        run_id: str,
        batch_id: str,
        severity: str,
        candidates: list[CandidateCause],
        md_path: Path,
        json_path: Path,
    ) -> None:
        payload = {
            "incident_id": incident_id,
            "run_id": run_id,
            "batch_id": batch_id,
            "severity": severity,
            "generated_at": datetime.now(UTC).isoformat(),
            "ranked_causes": [c.to_dict() for c in candidates[:5]],
        }
        json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

        lines = [
            f"# Incident Report: `{incident_id}`",
            "",
            f"- **Batch ID**: `{batch_id}`",
            f"- **Run ID**: `{run_id}`",
            f"- **Severity**: **{severity}**",
            f"- **Top Root Cause**: `{candidates[0].table_name}.{candidates[0].column_name or '*'}` "
            f"(`{candidates[0].fault_type}`, confidence `{candidates[0].confidence:.2f}`)",
            "",
            "## Ranked Candidate Root Causes",
            "",
        ]
        for idx, c in enumerate(candidates[:5], start=1):
            lines.append(
                f"### {idx}. `{c.table_name}.{c.column_name or '*'}` — `{c.fault_type}` "
                f"(Score: {c.score}, Confidence: {c.confidence:.2f})"
            )
            lines.append(f"- **Source File**: `{c.source_file}`")
            if c.lineage_path:
                lines.append(f"- **Lineage Path**: `{' -> '.join(c.lineage_path)}`")
            lines.append("- **Evidence**:")
            for ev in c.evidence[:5]:
                lines.append(f"  - {ev}")
            lines.append("")

        md_path.write_text("\n".join(lines), encoding="utf-8")
