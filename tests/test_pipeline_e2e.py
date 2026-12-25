"""Full two-batch end-to-end Lakehouse test covering Time Travel, _delta_log, retries, and audit tables."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import load_config
from lakehouse.maintenance import (
    get_table_history,
    inspect_delta_log,
    read_time_travel,
    vacuum_table,
)
from lakehouse.pipeline import run_lakehouse_pipeline
from lakehouse.sources.mock_api import MockSupplierApiServer


@pytest.mark.spark
def test_e2e_two_batch_incremental_time_travel_and_audit(
    spark: SparkSession,
    repo_root: Path,
    tmp_path: Path,
) -> None:
    cfg = load_config(repo_root / "configs" / "pipelines.json")
    cfg.lakehouse.storage_root = str(tmp_path / "lake")

    staging = tmp_path / "staging"
    for name, fname in (
        ("plants_ref", "batch_01_plants.csv"),
        ("plant_shipments", "batch_01_shipments.csv"),
        ("plant_telemetry", "batch_01_telemetry.jsonl"),
    ):
        dst = staging / name
        dst.mkdir(parents=True)
        shutil.copy2(repo_root / "data" / "sample" / name / fname, dst / fname)
        p = cfg.get_pipeline(name)
        p.source = p.source.model_copy(update={"path": str(dst)})

    fixture = repo_root / "data" / "sample" / "mock_api" / "supplier_compliance.json"
    with MockSupplierApiServer.from_json_file(fixture, inject_transient_faults=True) as server:
        # Phase 1: Initial load (batch 01 + paginated REST API with 429/503 retries)
        r1 = run_lakehouse_pipeline(
            spark,
            cfg,
            base_dir=repo_root,
            api_url_overrides={"supplier_compliance_api": server.url},
            optimize_gold=False,
        )
        api_bronze = next(b for b in r1.bronze_results if b.pipeline_name == "supplier_compliance_api")
        assert api_bronze.api_pages_fetched == 4
        assert api_bronze.api_retries == 2
        assert api_bronze.records_written == 16

        ship_s1 = next(s for s in r1.silver_results if s.pipeline_name == "plant_shipments")
        assert ship_s1.records_valid == 16
        assert ship_s1.records_deduplicated == 2
        assert ship_s1.records_quarantined == 4

        # Phase 2: Incremental load (batch 02 — late upserts + new evolved columns)
        shutil.copy2(
            repo_root / "data" / "sample" / "plant_shipments" / "batch_02_shipments.csv",
            staging / "plant_shipments" / "batch_02_shipments.csv",
        )
        shutil.copy2(
            repo_root / "data" / "sample" / "plant_telemetry" / "batch_02_telemetry.jsonl",
            staging / "plant_telemetry" / "batch_02_telemetry.jsonl",
        )
        r2 = run_lakehouse_pipeline(
            spark,
            cfg,
            base_dir=repo_root,
            api_url_overrides={"supplier_compliance_api": server.url},
        )

    ship_s2 = next(s for s in r2.silver_results if s.pipeline_name == "plant_shipments")
    assert set(ship_s2.evolved_columns) == {"carrier_scac", "temp_controlled"}
    assert ship_s2.records_quarantined == 1  # SHP-9004 year 2099 freshness failure

    tel_s2 = next(s for s in r2.silver_results if s.pipeline_name == "plant_telemetry")
    assert tel_s2.evolved_columns == ["water_intensity_m3_per_mt"]
    assert tel_s2.records_quarantined == 1  # TEL-9004 zero production_output_mt

    # Verify Time Travel on silver/plant_shipments (version 0 vs version 1)
    ship_path = cfg.lakehouse.table_path("silver", "plant_shipments", repo_root)
    v0 = read_time_travel(spark, ship_path, version=0)
    v1 = read_time_travel(spark, ship_path, version=1)
    assert v0.count() == 16
    assert "carrier_scac" not in v0.columns
    assert v1.count() == 22  # 16 + 6 new (2 were late updates to SHP-1003 & SHP-1008)
    assert "carrier_scac" in v1.columns
    assert v0.filter("shipment_id = 'SHP-1003'").first()["delivery_status"] == "IN_TRANSIT"
    assert v1.filter("shipment_id = 'SHP-1003'").first()["delivery_status"] == "DELIVERED"

    # Verify Delta transaction log, history, and vacuum
    history = get_table_history(spark, ship_path)
    assert len(history) >= 2
    assert history[0]["operation"] == "MERGE"
    log_info = inspect_delta_log(ship_path)
    assert log_info["num_commits"] >= 2
    assert log_info["commits"][0]["commit"] == "00000000000000000000.json"
    vacuum_table(spark, ship_path, retention_hours=0.0)

    # Verify ops audit and DQ summary Delta tables were populated
    audit_df = spark.read.format("delta").load(cfg.lakehouse.table_path("ops", "pipeline_run_audit", repo_root))
    dq_df = spark.read.format("delta").load(cfg.lakehouse.table_path("ops", "dq_metrics_summary", repo_root))
    assert audit_df.count() >= 14
    assert dq_df.filter("pipeline_name = 'plant_shipments'").count() == 2
