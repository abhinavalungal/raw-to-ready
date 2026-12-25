"""Integration tests for Bronze layer ingestion, idempotency, metadata columns, and schema evolution."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import FileSourceConfig, LakehouseSettings, PipelineConfig
from lakehouse.layers.bronze import _records_to_dataframe, run_bronze_pipeline
from lakehouse.state import StateStore


def _crash(*_: object, **__: object) -> None:
    raise RuntimeError("simulated crash")


@pytest.mark.spark
def test_bronze_csv_ingestion_idempotency_and_schema_evolution(
    spark: SparkSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src_dir = tmp_path / "src_csv"
    src_dir.mkdir()
    (src_dir / "batch_01.csv").write_text(
        "id,name,updated_at\n1,Alpha,2026-01-01T00:00:00Z\n2,Beta,2026-01-01T01:00:00Z\n",
        encoding="utf-8",
    )

    settings = LakehouseSettings(name="test_bronze", storage_root=str(tmp_path / "lake"))
    pipeline = PipelineConfig(
        name="items",
        source_type="batch_csv",
        source=FileSourceConfig(path=str(src_dir), pattern="*.csv", options={"header": "true", "inferSchema": "false"}),
        bronze_table="items",
        silver_table="items",
        primary_keys=["id"],
        schema_evolution=True,
    )
    state = StateStore(spark, settings)

    r1 = run_bronze_pipeline(spark, pipeline, settings, state, run_id="run1")
    assert not r1.skipped
    assert r1.records_written == 2
    assert r1.files_ingested == ["batch_01.csv"]

    df1 = spark.read.format("delta").load(r1.table_path)
    for meta_col in ("_ingested_at", "_source_file", "_batch_id", "_pipeline_name"):
        assert meta_col in df1.columns
    assert df1.count() == 2

    # Re-running with no new files is a clean no-op in Bronze.
    r_repeat = run_bronze_pipeline(spark, pipeline, settings, state, run_id="run2")
    assert r_repeat.skipped
    assert r_repeat.records_written == 0
    assert spark.read.format("delta").load(r1.table_path).count() == 2

    # Adding batch_02 with an extra column evolves the Bronze Delta schema.
    (src_dir / "batch_02.csv").write_text(
        "id,name,updated_at,region\n3,Gamma,2026-01-02T00:00:00Z,EMEA\n",
        encoding="utf-8",
    )
    r2 = run_bronze_pipeline(spark, pipeline, settings, state, run_id="run3")
    assert not r2.skipped
    assert r2.records_written == 1
    assert r2.files_ingested == ["batch_02.csv"]

    df2 = spark.read.format("delta").load(r2.table_path)
    assert "region" in df2.columns
    assert df2.count() == 3
    assert df2.filter("id = '1'").first()["region"] is None
    assert df2.filter("id = '3'").first()["region"] == "EMEA"

    # Crash after the Delta append but before the ledger write: the rerun must not duplicate rows.
    (src_dir / "batch_03.csv").write_text("id,name,updated_at\n4,Delta,2026-01-03T00:00:00Z\n", encoding="utf-8")
    with monkeypatch.context() as m:
        m.setattr(state, "record_ingested_files", _crash)
        with pytest.raises(RuntimeError, match="simulated crash"):
            run_bronze_pipeline(spark, pipeline, settings, state, run_id="run4")
    assert spark.read.format("delta").load(r1.table_path).count() == 4
    run_bronze_pipeline(spark, pipeline, settings, state, run_id="run5")
    assert spark.read.format("delta").load(r1.table_path).count() == 4
    assert "batch_03.csv" in state.get_ingested_files("items")


@pytest.mark.spark
def test_api_records_parse_mixed_numbers_and_missing_keys(spark: SparkSession) -> None:
    records = [{"id": "A", "score": 1, "note": None}, {"id": "B", "score": 2.5, "ok": True}]
    rows = {r["id"]: r for r in _records_to_dataframe(spark, records).collect()}
    assert rows["A"]["score"] == 1.0
    assert rows["B"]["score"] == 2.5
    assert rows["A"]["ok"] is None
    assert rows["B"]["ok"] is True
