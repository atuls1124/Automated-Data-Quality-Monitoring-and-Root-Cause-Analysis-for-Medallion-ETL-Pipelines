"""SQLAlchemy models and database helpers for pipeline metadata, DQ, lineage, and incidents."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
    Column,
    DateTime,
    Float,
    Integer,
    String,
    Text,
    create_engine,
)
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from src.config import get_settings


class Base(DeclarativeBase):
    """Declarative base for metadata ORM models."""


class PipelineRunLog(Base):
    """Tracks stage-level execution, checkpointing, idempotency, and runtime."""

    __tablename__ = "pipeline_run_log"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(String(64), nullable=False, index=True)
    batch_id = Column(String(64), nullable=False, index=True)
    stage = Column(String(32), nullable=False, index=True)  # bronze | silver | gold | monitor
    status = Column(String(24), nullable=False)  # RUNNING | COMPLETED | FAILED
    started_at = Column(DateTime, nullable=False, default=lambda: datetime.now(UTC))
    ended_at = Column(DateTime, nullable=True)
    duration_sec = Column(Float, nullable=True)
    row_count = Column(Integer, nullable=True)
    error_message = Column(Text, nullable=True)


class DQResult(Base):
    """Stores individual rule and statistical check results per run."""

    __tablename__ = "dq_results"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(String(64), nullable=False, index=True)
    batch_id = Column(String(64), nullable=False, index=True)
    layer = Column(String(24), nullable=False)
    table_name = Column(String(64), nullable=False, index=True)
    column_name = Column(String(64), nullable=True)
    check_name = Column(String(128), nullable=False)
    check_type = Column(String(32), nullable=False)  # rule | statistical | ge_baseline
    status = Column(String(16), nullable=False)  # PASS | FAIL | WARN
    metric_value = Column(Float, nullable=True)
    threshold = Column(Float, nullable=True)
    details = Column(Text, nullable=True)
    recorded_at = Column(DateTime, nullable=False, default=lambda: datetime.now(UTC))


class DQMetricsHistory(Base):
    """Time-series of column and table profile metrics across runs."""

    __tablename__ = "dq_metrics_history"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(String(64), nullable=False, index=True)
    batch_id = Column(String(64), nullable=False, index=True)
    layer = Column(String(24), nullable=False)
    table_name = Column(String(64), nullable=False, index=True)
    column_name = Column(String(64), nullable=True)
    metric_name = Column(String(64), nullable=False, index=True)
    metric_value = Column(Float, nullable=False)
    extra_json = Column(Text, nullable=True)
    recorded_at = Column(DateTime, nullable=False, default=lambda: datetime.now(UTC))


class LineageEdge(Base):
    """Directed lineage edges: job -> input_file -> table -> columns per run."""

    __tablename__ = "lineage"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(String(64), nullable=False, index=True)
    batch_id = Column(String(64), nullable=False, index=True)
    job_name = Column(String(64), nullable=False)
    source_entity = Column(String(256), nullable=False, index=True)
    target_entity = Column(String(256), nullable=False, index=True)
    columns_json = Column(Text, nullable=True)
    edge_type = Column(String(32), nullable=False)  # file_to_bronze | bronze_to_silver | silver_to_gold
    recorded_at = Column(DateTime, nullable=False, default=lambda: datetime.now(UTC))


class Incident(Base):
    """Root cause analysis incidents generated on DQ alerts."""

    __tablename__ = "incidents"

    incident_id = Column(String(64), primary_key=True)
    run_id = Column(String(64), nullable=False, index=True)
    batch_id = Column(String(64), nullable=False, index=True)
    severity = Column(String(16), nullable=False)  # LOW | MEDIUM | HIGH | CRITICAL
    top_cause_table = Column(String(64), nullable=False)
    top_cause_column = Column(String(64), nullable=True)
    predicted_fault_type = Column(String(64), nullable=False)
    confidence = Column(Float, nullable=False)
    ranked_causes_json = Column(Text, nullable=False)
    report_path = Column(String(512), nullable=True)
    status = Column(String(24), nullable=False, default="OPEN")
    created_at = Column(DateTime, nullable=False, default=lambda: datetime.now(UTC))


_ENGINE_CACHE: dict[str, Engine] = {}


def get_engine(db_url: str | None = None) -> Engine:
    """Create or return a cached SQLAlchemy engine and ensure tables exist."""
    url = db_url or get_settings().metadata_db_url
    if url not in _ENGINE_CACHE:
        connect_args: dict[str, Any] = {}
        if url.startswith("sqlite"):
            connect_args["check_same_thread"] = False
        engine = create_engine(url, connect_args=connect_args, future=True)
        Base.metadata.create_all(engine)
        _ENGINE_CACHE[url] = engine
    return _ENGINE_CACHE[url]


def get_session(db_url: str | None = None) -> Session:
    """Return a new SQLAlchemy Session."""
    engine = get_engine(db_url)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    return factory()
