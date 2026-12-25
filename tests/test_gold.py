"""Integration tests for Gold star-schema models, KPI calculations, and rerun idempotency."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import load_config
from lakehouse.layers.gold import _calendar_bounds
from lakehouse.pipeline import run_lakehouse_pipeline
from lakehouse.sources.mock_api import MockSupplierApiServer


@pytest.mark.spark
def test_gold_star_schema_and_kpi_accuracy(
    spark: SparkSession,
    repo_root: Path,
    tmp_path: Path,
) -> None:
    cfg = load_config(repo_root / "configs" / "pipelines.json")
    cfg.lakehouse.storage_root = str(tmp_path / "lake")

    fixture = repo_root / "data" / "sample" / "mock_api" / "supplier_compliance.json"
    with MockSupplierApiServer.from_json_file(fixture, inject_transient_faults=False) as server:
        report = run_lakehouse_pipeline(
            spark,
            cfg,
            base_dir=repo_root,
            api_url_overrides={"supplier_compliance_api": server.url},
            optimize_gold=True,
        )

    assert report.gold_result is not None
    gold_counts = {m.model_name: m.row_count for m in report.gold_result.models}
    assert gold_counts["dim_date"] == 365
    assert gold_counts["dim_plant"] == 6
    assert gold_counts["dim_supplier"] == 14  # 16 raw - 1 dup - 1 invalid SUP-9999
    assert gold_counts["fact_shipments"] == 22  # 22 valid unique shipments across batch 1 + batch 2
    assert gold_counts["fact_plant_emissions"] == 19  # 19 valid unique readings across batch 1 + batch 2

    # Verify KPI rollups reconcile exactly with fact table sums.
    fact_ship = spark.read.format("delta").load(cfg.lakehouse.table_path("gold", "fact_shipments", repo_root))
    kpi_ship = spark.read.format("delta").load(cfg.lakehouse.table_path("gold", "kpi_supply_chain_monthly", repo_root))
    fact_vol = round(fact_ship.agg({"quantity_mt": "sum"}).first()[0], 2)
    kpi_vol = round(kpi_ship.agg({"total_volume_mt": "sum"}).first()[0], 2)
    assert fact_vol == kpi_vol

    fact_em = spark.read.format("delta").load(cfg.lakehouse.table_path("gold", "fact_plant_emissions", repo_root))
    kpi_em = spark.read.format("delta").load(cfg.lakehouse.table_path("gold", "kpi_plant_sustainability_quarterly", repo_root))
    fact_co2 = round(fact_em.agg({"total_co2e_mt": "sum"}).first()[0], 2)
    kpi_co2 = round(kpi_em.agg({"total_co2e_mt": "sum"}).first()[0], 2)
    assert abs(fact_co2 - kpi_co2) < 0.05

    # Re-running Gold alone is idempotent.
    report2 = run_lakehouse_pipeline(spark, cfg, base_dir=repo_root, layers=("gold",), optimize_gold=False)
    assert {m.model_name: m.row_count for m in report2.gold_result.models} == gold_counts


@pytest.mark.spark
def test_calendar_covers_every_silver_date(spark: SparkSession) -> None:
    spark.sql("SELECT DATE'2026-12-30' AS ship_date, 'x' AS id UNION ALL SELECT DATE'2027-01-02', 'y'").createOrReplaceTempView("cal_a")
    spark.sql("SELECT CAST(NULL AS DATE) AS reading_date").createOrReplaceTempView("cal_b")
    assert _calendar_bounds(spark, ["cal_a", "cal_b"]) == ("2026-01-01", "2027-12-31")
