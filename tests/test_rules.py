"""Tests for YAML RuleEngine and Great Expectations Baseline B1."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from scripts.generate_dataset import generate_batch
from src.etl.scheduler import run_pipeline
from src.etl.spark_session import get_spark_session
from src.monitoring.ge_baseline import GreatExpectationsBaseline
from src.monitoring.rules import RuleEngine


@pytest.fixture(scope="module")
def spark():
    sess = get_spark_session("test_rules")
    yield sess
    sess.stop()


def test_rule_engine_and_ge_baseline_clean_vs_corrupted(tmp_path: Path, spark) -> None:
    db_url = f"sqlite:///{(tmp_path / 'meta.db').as_posix()}"
    raw_dir = tmp_path / "raw"
    generate_batch(raw_dir, "b_clean", batch_index=1, n_orders=120, seed=42)
    run_pipeline("b_clean", data_dir=tmp_path, db_url=db_url, spark=spark)

    rule_engine = RuleEngine(db_url=db_url)
    clean_res = rule_engine.run("b_clean", "run_clean", data_dir=tmp_path, persist=True)
    assert len(clean_res) > 15
    assert all(r.status == "PASS" for r in clean_res), [
        (r.check_name, r.details) for r in clean_res if r.status != "PASS"
    ]

    ge = GreatExpectationsBaseline()
    ge_clean = ge.run("b_clean", "run_clean", data_dir=tmp_path)
    assert len(ge_clean) > 10
    assert all(r.status == "PASS" for r in ge_clean)

    # Corrupt a batch: inject 10% nulls into order_items.price and drop product_category_name
    generate_batch(raw_dir, "b_bad", batch_index=2, n_orders=120, seed=43)
    items_path = raw_dir / "b_bad" / "olist_order_items_dataset.csv"
    df_items = pd.read_csv(items_path)
    df_items.loc[:15, "price"] = None
    df_items.to_csv(items_path, index=False)

    prod_path = raw_dir / "b_bad" / "olist_products_dataset.csv"
    df_prod = pd.read_csv(prod_path).drop(columns=["product_category_name"])
    df_prod.to_csv(prod_path, index=False)

    run_pipeline("b_bad", data_dir=tmp_path, db_url=db_url, spark=spark)
    bad_res = rule_engine.run("b_bad", "run_bad", data_dir=tmp_path, persist=True)
    failed_names = {r.check_name for r in bad_res if r.status == "FAIL"}
    assert "completeness_price" in failed_names
    assert "schema_drift" in failed_names

    ge_bad = ge.run("b_bad", "run_bad", data_dir=tmp_path)
    assert any(r.status == "FAIL" for r in ge_bad)
