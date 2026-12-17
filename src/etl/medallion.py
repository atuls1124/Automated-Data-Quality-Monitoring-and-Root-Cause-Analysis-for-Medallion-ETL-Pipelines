"""PySpark Medallion ETL transformations: Bronze -> Silver (+ Quarantine) -> Gold."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType

from src.metadata.db import LineageEdge, get_session

logger = logging.getLogger(__name__)

RAW_TABLE_MAP: dict[str, tuple[str, str]] = {
    "orders": ("olist_orders_dataset.csv", "csv"),
    "order_items": ("olist_order_items_dataset.csv", "csv"),
    "customers": ("olist_customers_dataset.csv", "csv"),
    "products": ("olist_products_dataset.csv", "csv"),
    "payments": ("olist_order_payments_dataset.csv", "csv"),
    "sellers": ("olist_sellers_dataset.csv", "csv"),
    "reviews": ("olist_order_reviews_dataset.csv", "csv"),
    "clickstream_events": ("clickstream_events.jsonl", "json"),
}

PRIMARY_KEYS: dict[str, list[str]] = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "payments": ["order_id", "payment_sequential"],
    "sellers": ["seller_id"],
    "reviews": ["review_id"],
    "clickstream_events": ["event_id"],
}


def _record_lineage(
    db_url: str | None,
    run_id: str,
    batch_id: str,
    job_name: str,
    source_entity: str,
    target_entity: str,
    columns: list[str],
    edge_type: str,
) -> None:
    """Persist a directed lineage edge to the metadata store."""
    with get_session(db_url) as session:
        session.add(
            LineageEdge(
                run_id=run_id,
                batch_id=batch_id,
                job_name=job_name,
                source_entity=source_entity,
                target_entity=target_entity,
                columns_json=json.dumps(columns),
                edge_type=edge_type,
            )
        )
        session.commit()


def run_bronze(
    spark: SparkSession,
    raw_batch_dir: Path,
    bronze_batch_dir: Path,
    batch_id: str,
    run_id: str,
    record_lineage: bool = True,
    db_url: str | None = None,
) -> int:
    """Ingest raw CSV and JSONL files unchanged with audit metadata columns."""
    bronze_batch_dir.mkdir(parents=True, exist_ok=True)
    ingest_ts = datetime.now(UTC).isoformat()
    total_rows = 0

    for table_name, (filename, fmt) in RAW_TABLE_MAP.items():
        src_path = raw_batch_dir / filename
        if not src_path.exists():
            logger.warning("Missing source file for %s: %s", table_name, src_path)
            continue

        if fmt == "csv":
            df = spark.read.option("header", "true").option("inferSchema", "false").csv(str(src_path))
        else:
            df = spark.read.json(str(src_path))
            # Flatten nested metadata struct if present for uniform tabular storage
            if "metadata" in df.columns:
                df = (
                    df.withColumn("app_version", F.col("metadata.app_version"))
                    .withColumn("referrer", F.col("metadata.referrer"))
                    .drop("metadata")
                )

        df_bronze = (
            df.withColumn("source_file", F.lit(filename))
            .withColumn("ingest_ts", F.lit(ingest_ts))
            .withColumn("run_id", F.lit(run_id))
        )

        out_path = bronze_batch_dir / table_name
        df_bronze.write.mode("overwrite").parquet(str(out_path))
        row_cnt = df_bronze.count()
        total_rows += row_cnt

        if record_lineage:
            _record_lineage(
                db_url=db_url,
                run_id=run_id,
                batch_id=batch_id,
                job_name="bronze_ingest",
                source_entity=f"raw:{filename}",
                target_entity=f"bronze.{table_name}",
                columns=df_bronze.columns,
                edge_type="file_to_bronze",
            )

    return total_rows


def _cast_if_present(df: DataFrame, col_types: dict[str, object]) -> DataFrame:
    for col_name, dtype in col_types.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(dtype))
    return df


def run_silver(
    spark: SparkSession,
    bronze_batch_dir: Path,
    silver_batch_dir: Path,
    batch_id: str,
    run_id: str,
    record_lineage: bool = True,
    db_url: str | None = None,
) -> int:
    """Cleanse, deduplicate, type-cast Bronze tables and route invalid rows to quarantine."""
    silver_batch_dir.mkdir(parents=True, exist_ok=True)
    quarantine_frames: list[DataFrame] = []
    total_rows = 0

    cast_specs: dict[str, dict[str, object]] = {
        "orders": {"order_purchase_timestamp": TimestampType(), "order_approved_at": TimestampType()},
        "order_items": {
            "order_item_id": IntegerType(),
            "price": DoubleType(),
            "freight_value": DoubleType(),
        },
        "products": {
            "product_weight_g": DoubleType(),
            "product_photos_qty": IntegerType(),
        },
        "payments": {
            "payment_sequential": IntegerType(),
            "payment_installments": IntegerType(),
            "payment_value": DoubleType(),
        },
        "reviews": {"review_score": IntegerType()},
        "clickstream_events": {"session_duration_sec": IntegerType()},
    }

    for table_name in RAW_TABLE_MAP:
        in_path = bronze_batch_dir / table_name
        if not in_path.exists():
            logger.warning("Bronze table missing for Silver: %s", table_name)
            continue

        df = spark.read.parquet(str(in_path))
        if table_name in cast_specs:
            df = _cast_if_present(df, cast_specs[table_name])

        pk_cols = [c for c in PRIMARY_KEYS.get(table_name, []) if c in df.columns]

        # Identify invalid rows (null PKs or negative monetary values)
        invalid_cond = F.lit(False)
        for pk in pk_cols:
            invalid_cond = invalid_cond | F.col(pk).isNull()
        if table_name == "order_items" and "price" in df.columns:
            invalid_cond = invalid_cond | (F.col("price") < 0)
        if table_name == "payments" and "payment_value" in df.columns:
            invalid_cond = invalid_cond | (F.col("payment_value") < 0)

        bad_df = df.filter(invalid_cond)
        if bad_df.head(1):
            q_df = bad_df.select(
                F.lit(table_name).alias("source_table"),
                F.lit("null_pk_or_negative_value").alias("rejection_reason"),
                F.lit(run_id).alias("run_id"),
                F.to_json(F.struct(*df.columns)).alias("raw_payload"),
            )
            quarantine_frames.append(q_df)

        clean_df = df.filter(~invalid_cond)
        if pk_cols:
            clean_df = clean_df.dropDuplicates(pk_cols)

        out_path = silver_batch_dir / table_name
        clean_df.write.mode("overwrite").parquet(str(out_path))
        total_rows += clean_df.count()

        if record_lineage:
            _record_lineage(
                db_url=db_url,
                run_id=run_id,
                batch_id=batch_id,
                job_name="silver_transform",
                source_entity=f"bronze.{table_name}",
                target_entity=f"silver.{table_name}",
                columns=clean_df.columns,
                edge_type="bronze_to_silver",
            )

    if quarantine_frames:
        q_all = quarantine_frames[0]
        for extra_q in quarantine_frames[1:]:
            q_all = q_all.unionByName(extra_q)
        q_all.write.mode("overwrite").parquet(str(silver_batch_dir / "quarantine"))

    return total_rows


def run_gold(
    spark: SparkSession,
    silver_batch_dir: Path,
    gold_batch_dir: Path,
    batch_id: str,
    run_id: str,
    record_lineage: bool = True,
    db_url: str | None = None,
) -> int:
    """Materialize Star Schema (fact_order_items + dimensions + agg_daily_events) in Gold."""
    gold_batch_dir.mkdir(parents=True, exist_ok=True)
    total_rows = 0

    def _read_silver(name: str) -> DataFrame | None:
        p = silver_batch_dir / name
        return spark.read.parquet(str(p)) if p.exists() else None

    # Dimensions
    for dim_name, silver_name in [
        ("dim_customers", "customers"),
        ("dim_products", "products"),
        ("dim_sellers", "sellers"),
    ]:
        df_s = _read_silver(silver_name)
        if df_s is not None:
            df_s.write.mode("overwrite").parquet(str(gold_batch_dir / dim_name))
            total_rows += df_s.count()
            if record_lineage:
                _record_lineage(
                    db_url=db_url,
                    run_id=run_id,
                    batch_id=batch_id,
                    job_name="gold_star_schema",
                    source_entity=f"silver.{silver_name}",
                    target_entity=f"gold.{dim_name}",
                    columns=df_s.columns,
                    edge_type="silver_to_gold",
                )

    orders_df = _read_silver("orders")
    items_df = _read_silver("order_items")
    payments_df = _read_silver("payments")

    # dim_dates
    if orders_df is not None and "order_purchase_timestamp" in orders_df.columns:
        dim_dates = (
            orders_df.select(F.to_date("order_purchase_timestamp").alias("date_key"))
            .dropna()
            .distinct()
            .withColumn("year", F.year("date_key"))
            .withColumn("month", F.month("date_key"))
            .withColumn("day", F.dayofmonth("date_key"))
        )
        dim_dates.write.mode("overwrite").parquet(str(gold_batch_dir / "dim_dates"))
        total_rows += dim_dates.count()

    # fact_order_items (partitioned by order_purchase_month)
    if orders_df is not None and items_df is not None:
        ord_cols = [c for c in ["order_id", "customer_id", "order_status", "order_purchase_timestamp"] if c in orders_df.columns]
        fact = items_df.join(orders_df.select(*ord_cols), on="order_id", how="left")

        if payments_df is not None and "payment_value" in payments_df.columns:
            pay_agg = payments_df.groupBy("order_id").agg(F.sum("payment_value").alias("total_payment_value"))
            fact = fact.join(pay_agg, on="order_id", how="left")

        if "order_purchase_timestamp" in fact.columns:
            fact = fact.withColumn(
                "order_purchase_month",
                F.coalesce(F.date_format("order_purchase_timestamp", "yyyy-MM"), F.lit("unknown")),
            )
        else:
            fact = fact.withColumn("order_purchase_month", F.lit("unknown"))

        fact.write.mode("overwrite").partitionBy("order_purchase_month").parquet(
            str(gold_batch_dir / "fact_order_items")
        )
        total_rows += fact.count()

        if record_lineage:
            for src_tbl in ["orders", "order_items", "payments"]:
                if (silver_batch_dir / src_tbl).exists():
                    _record_lineage(
                        db_url=db_url,
                        run_id=run_id,
                        batch_id=batch_id,
                        job_name="gold_star_schema",
                        source_entity=f"silver.{src_tbl}",
                        target_entity="gold.fact_order_items",
                        columns=fact.columns,
                        edge_type="silver_to_gold",
                    )

    # agg_daily_events from semi-structured JSONL stream
    events_df = _read_silver("clickstream_events")
    if events_df is not None and "event_ts" in events_df.columns:
        grp_cols = ["event_date"] + [c for c in ("event_type", "device_type") if c in events_df.columns]
        agg_exprs = [F.count("*").alias("event_count")]
        if "session_duration_sec" in events_df.columns:
            agg_exprs.append(F.avg("session_duration_sec").alias("avg_session_sec"))
        agg_events = (
            events_df.withColumn("event_date", F.to_date("event_ts"))
            .groupBy(*grp_cols)
            .agg(*agg_exprs)
        )
        agg_events.write.mode("overwrite").parquet(str(gold_batch_dir / "agg_daily_events"))
        total_rows += agg_events.count()
        if record_lineage:
            _record_lineage(
                db_url=db_url,
                run_id=run_id,
                batch_id=batch_id,
                job_name="gold_star_schema",
                source_entity="silver.clickstream_events",
                target_entity="gold.agg_daily_events",
                columns=agg_events.columns,
                edge_type="silver_to_gold",
            )

    return total_rows
