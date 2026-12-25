"""Integration tests for Gold star-schema models, report calculations, and rerun idempotency."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from lakehouse.config import load_config
from lakehouse.layers.gold import _calendar_bounds
from lakehouse.pipeline import run_lakehouse_pipeline
from lakehouse.sources.mock_api import MockVerifierApiServer


@pytest.mark.spark
def test_gold_models_and_reports_reconcile(
    spark: SparkSession,
    repo_root: Path,
    tmp_path: Path,
) -> None:
    cfg = load_config(repo_root / "configs" / "pipelines.json")
    cfg.lakehouse.storage_root = str(tmp_path / "lake")

    fixture = repo_root / "data" / "sample" / "mock_api" / "verifications.json"
    with MockVerifierApiServer.from_json_file(fixture, inject_transient_faults=False) as server:
        report = run_lakehouse_pipeline(
            spark,
            cfg,
            base_dir=repo_root,
            api_url_overrides={"verifications": server.url},
            optimize_gold=True,
        )

    assert report.gold_result is not None
    gold_counts = {m.model_name: m.row_count for m in report.gold_result.models}
    assert gold_counts["dim_date"] == 365
    assert gold_counts["dim_vessel"] == 6
    assert gold_counts["fact_voyages"] == 20  # Client A 10 + Client B 10, after dedup and rejects

    def gold(name: str) -> DataFrame:
        return spark.read.format("delta").load(cfg.lakehouse.table_path("gold", name, repo_root))

    fact = gold("fact_voyages").cache()
    # Two file formats, one table: ships share voyage number 001 but stay separate rows.
    assert {r["source_name"]: r["count"] for r in fact.groupBy("source_name").count().collect()} == {
        "client_a_voyages": 10,
        "client_b_voyages": 10,
    }
    assert fact.filter("voyage_no = '001'").count() == 7

    # CO2 is fuel times the IMO factors: 498.0 t HFO and 14.5 t MGO.
    alder = fact.filter("vessel_name = 'MV Alder' AND voyage_no = '001'").first()
    assert alder["reported_co2_t"] == pytest.approx(498.0 * 3.114 + 14.5 * 3.206, abs=0.05)

    # Reports reconcile with the fact table; the quarterly one leaves out only the unregistered ship.
    total = fact.agg({"reported_co2_t": "sum"}).first()[0]
    unregistered = fact.filter("vessel_name = 'Not in register'").first()["reported_co2_t"]
    assert gold("report_client_monthly").agg({"reported_co2_t": "sum"}).first()[0] == pytest.approx(total, abs=0.1)
    quarterly = gold("report_vessel_quarterly").agg({"reported_co2_t": "sum"}).first()[0]
    assert quarterly == pytest.approx(total - unregistered, abs=0.1)

    reasons = {(r["imo_number"], r["voyage_no"]): r["reason"] for r in gold("report_voyages_to_review").collect()}
    assert reasons[("9900179", "001")] == "Vessel is not in the register"
    assert reasons[("9900155", "002")] == "Verifier rejected the report"
    assert reasons[("9900167", "002")].startswith("Reported CO2 differs")
    assert reasons[("9900117", "003")] == "Verification is pending"
    assert reasons[("9900143", "003")] == "No verification received"
    assert ("9900117", "001") not in reasons

    # Re-running Gold alone is idempotent.
    report2 = run_lakehouse_pipeline(spark, cfg, base_dir=repo_root, layers=("gold",), optimize_gold=False)
    assert {m.model_name: m.row_count for m in report2.gold_result.models} == gold_counts


@pytest.mark.spark
def test_calendar_covers_every_silver_date(spark: SparkSession) -> None:
    spark.sql("SELECT DATE'2026-12-30' AS departure_date, 'x' AS id UNION ALL SELECT DATE'2027-01-02', 'y'").createOrReplaceTempView("cal_a")
    spark.sql("SELECT CAST(NULL AS DATE) AS arrival_date").createOrReplaceTempView("cal_b")
    assert _calendar_bounds(spark, ["cal_a", "cal_b"]) == ("2026-01-01", "2027-12-31")
