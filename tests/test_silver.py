"""Integration tests for Silver layer MERGE idempotency, window dedup, schema evolution, and DQ quarantine."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import DQRuleConfig, FileSourceConfig, LakehouseSettings, PipelineConfig
from lakehouse.layers.bronze import run_bronze_pipeline
from lakehouse.layers.silver import _apply_column_map, run_silver_pipeline
from lakehouse.state import StateStore


@pytest.mark.spark
def test_silver_dedup_merge_schema_evolution_and_quarantine(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    src_dir = tmp_path / "src_json"
    src_dir.mkdir()
    batch1 = [
        # Duplicate PK: newer timestamp (val=15.0) must win
        {"id": "R1", "val": 10.0, "updated_at": "2026-01-01T01:00:00Z", "meta": {"src": "SYS_A"}},
        {"id": "R1", "val": 15.0, "updated_at": "2026-01-01T03:00:00Z", "meta": {"src": "SYS_A"}},
        {"id": "R2", "val": 20.0, "updated_at": "2026-01-01T02:00:00Z", "meta": {"src": "SYS_B"}},
        # Bad row: negative value -> quarantine
        {"id": "R3", "val": -5.0, "updated_at": "2026-01-01T02:00:00Z", "meta": {"src": "SYS_B"}},
        # Bad row: null PK -> preserved past dedup and quarantined by DQ
        {"id": None, "val": 9.0, "updated_at": "2026-01-01T02:00:00Z", "meta": {"src": "SYS_B"}},
    ]
    (src_dir / "b1.jsonl").write_text("\n".join(json.dumps(x) for x in batch1), encoding="utf-8")

    settings = LakehouseSettings(name="test_silver", storage_root=str(tmp_path / "lake"))
    pipeline = PipelineConfig(
        name="readings",
        source_type="batch_json",
        source=FileSourceConfig(path=str(src_dir), pattern="*.jsonl"),
        bronze_table="readings",
        silver_table="readings",
        primary_keys=["id"],
        watermark_column="updated_at",
        column_map={"meta_src": "meta.src"},
        schema_casts={"val": "double", "updated_at": "timestamp"},
        schema_evolution=True,
        dq_rules=[
            DQRuleConfig(name="id_not_null", type="not_null", column="id"),
            DQRuleConfig(name="val_positive", type="range", column="val", min=0.0, max=1000.0),
        ],
    )
    state = StateStore(spark, settings)

    run_bronze_pipeline(spark, pipeline, settings, state, run_id="run1")
    s1 = run_silver_pipeline(spark, pipeline, settings, state, run_id="run1")
    assert s1.records_read == 5
    assert s1.records_deduplicated == 1
    assert s1.records_valid == 2
    assert s1.records_quarantined == 2
    assert s1.pass_rate_pct == 50.0

    silver_df1 = spark.read.format("delta").load(s1.table_path)
    assert "meta_src" in silver_df1.columns
    assert "meta" not in silver_df1.columns
    assert silver_df1.count() == 2
    assert silver_df1.filter("id = 'R1'").first()["val"] == 15.0

    # Full refresh replay of identical Bronze data must stay strictly idempotent (still 2 rows).
    s_replay = run_silver_pipeline(spark, pipeline, settings, state, run_id="run_replay", full_refresh=True)
    assert s_replay.records_valid == 2
    assert spark.read.format("delta").load(s1.table_path).count() == 2

    # Incremental no-op when no new Bronze rows have arrived.
    s_noop = run_silver_pipeline(spark, pipeline, settings, state, run_id="run_noop")
    assert s_noop.skipped

    # Batch 2 updates R2, adds R4, and introduces a brand-new column `unit`.
    batch2 = [
        {"id": "R2", "val": 25.5, "unit": "MWH", "updated_at": "2026-01-02T05:00:00Z", "meta": {"src": "SYS_B"}},
        {"id": "R4", "val": 40.0, "unit": "MWH", "updated_at": "2026-01-02T06:00:00Z", "meta": {"src": "SYS_C"}},
    ]
    (src_dir / "b2.jsonl").write_text("\n".join(json.dumps(x) for x in batch2), encoding="utf-8")
    run_bronze_pipeline(spark, pipeline, settings, state, run_id="run2")
    s2 = run_silver_pipeline(spark, pipeline, settings, state, run_id="run2")
    assert s2.evolved_columns == ["unit"]
    assert s2.records_valid == 2

    silver_df2 = spark.read.format("delta").load(s2.table_path)
    assert silver_df2.count() == 3
    rows_by_id = {r["id"]: r.asDict() for r in silver_df2.collect()}
    assert rows_by_id["R1"]["unit"] is None
    assert rows_by_id["R2"]["val"] == 25.5
    assert rows_by_id["R2"]["unit"] == "MWH"
    assert rows_by_id["R4"]["val"] == 40.0

    # Batch 3 delivers an older version of R2 late: the newer row must survive.
    late = {"id": "R2", "val": 1.0, "unit": "MWH", "updated_at": "2026-01-01T00:00:00Z", "meta": {"src": "SYS_B"}}
    (src_dir / "b3.jsonl").write_text(json.dumps(late), encoding="utf-8")
    run_bronze_pipeline(spark, pipeline, settings, state, run_id="run3")
    s3 = run_silver_pipeline(spark, pipeline, settings, state, run_id="run3")
    assert s3.records_read == 1
    silver_df3 = spark.read.format("delta").load(s3.table_path)
    assert silver_df3.count() == 3
    assert silver_df3.filter("id = 'R2'").first()["val"] == 25.5

    # Quarantine table captured both R3 and null-PK row.
    q_df = spark.read.format("delta").load(s1.quarantine_path)
    assert q_df.filter("id = 'R3'").count() >= 1
    assert q_df.filter("id IS NULL").count() >= 1


@pytest.mark.spark
def test_column_map_renames_nested_and_case_only(spark: SparkSession) -> None:
    df = spark.sql("SELECT 1 AS ImoNo, named_struct('HFO', 2.5, 'MGO', 0.5) AS Fuel, 'x' AS STATUS, 'keep' AS other")
    out = _apply_column_map(
        df, {"imo_number": "ImoNo", "hfo_t": "Fuel.HFO", "mgo_t": "Fuel.MGO", "status": "STATUS", "absent": "NotSent"}
    )
    assert set(out.columns) == {"imo_number", "hfo_t", "mgo_t", "status", "other"}
    row = out.first()
    assert (row["imo_number"], float(row["hfo_t"]), float(row["mgo_t"]), row["status"]) == (1, 2.5, 0.5, "x")
