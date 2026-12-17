"""PySpark local-mode session factory with Windows HADOOP_HOME and Python binding."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from src.config import get_settings


def get_spark_session(app_name: str = "medallion_dq_rca") -> SparkSession:
    """Create or retrieve a configured local-mode SparkSession."""
    settings = get_settings()

    # Ensure Spark workers use the exact same Python 3.11 interpreter as the driver
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.master(settings.spark_master)
        .appName(app_name)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(settings.project_root / "spark-warehouse"))
    )

    if os.name == "nt":
        hadoop_dir = Path(os.environ.get("HADOOP_HOME") or (settings.project_root / ".hadoop"))
        if hadoop_dir.exists():
            os.environ["HADOOP_HOME"] = str(hadoop_dir)
            bin_dir = str(hadoop_dir / "bin")
            if bin_dir not in os.environ.get("PATH", ""):
                os.environ["PATH"] = f"{bin_dir};{os.environ.get('PATH', '')}"
            builder = builder.config("spark.hadoop.hadoop.home.dir", str(hadoop_dir))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
