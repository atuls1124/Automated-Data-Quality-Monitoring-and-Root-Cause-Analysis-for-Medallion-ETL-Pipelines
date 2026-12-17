"""Central configuration management for the Medallion DQ & RCA framework."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class Settings:
    """Application settings loaded from environment variables with safe defaults."""

    project_root: Path = PROJECT_ROOT
    metadata_db_url: str = os.getenv(
        "METADATA_DB_URL",
        f"sqlite:///{(PROJECT_ROOT / 'metadata' / 'dq_monitor.db').as_posix()}",
    )
    data_dir: Path = PROJECT_ROOT / os.getenv("DATA_DIR", "data")
    sample_scale: float = float(os.getenv("SAMPLE_SCALE", "1.0"))
    random_seed: int = int(os.getenv("RANDOM_SEED", "42"))
    spark_master: str = os.getenv("SPARK_MASTER", "local[4]")
    spark_driver_memory: str = os.getenv("SPARK_DRIVER_MEMORY", "4g")
    dq_rules_path: Path = PROJECT_ROOT / "configs" / "dq_rules.yaml"
    incidents_dir: Path = PROJECT_ROOT / "incidents"
    results_dir: Path = PROJECT_ROOT / "results"
    openai_api_key: str = os.getenv("OPENAI_API_KEY", "")
    gemini_api_key: str = os.getenv("GEMINI_API_KEY", "")


def get_settings() -> Settings:
    """Return a Settings instance and ensure core directories exist."""
    settings = Settings()
    (settings.project_root / "metadata").mkdir(parents=True, exist_ok=True)
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    settings.incidents_dir.mkdir(parents=True, exist_ok=True)
    settings.results_dir.mkdir(parents=True, exist_ok=True)
    return settings
