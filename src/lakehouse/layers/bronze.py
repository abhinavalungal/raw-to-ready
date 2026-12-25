"""Bronze layer: raw ingestion from batch CSV/JSON files and paginated REST APIs into Delta Lake."""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import (
    FileSourceConfig,
    LakehouseSettings,
    PipelineConfig,
    RestApiSourceConfig,
)
from lakehouse.sources.rest_api import RestApiExtractor
from lakehouse.state import StateStore

logger = logging.getLogger(__name__)


@dataclass
class BronzeResult:
    pipeline_name: str
    table_path: str
    batch_id: str
    source_type: str
    records_read: int
    records_written: int
    files_ingested: list[str]
    api_pages_fetched: int = 0
    api_retries: int = 0
    skipped: bool = False
    duration_seconds: float = 0.0


def _resolve_source_dir(path_str: str, base_dir: Path | None) -> Path:
    path = Path(path_str)
    if not path.is_absolute() and base_dir is not None:
        path = (base_dir / path).resolve()
    return path


def _append_bronze_delta(
    df: DataFrame,
    table_path: str,
    pipeline: PipelineConfig,
    settings: LakehouseSettings,
    source_file: str | None = None,
) -> None:
    merge_schema = pipeline.schema_evolution or settings.delta_options.merge_schema
    writer = (
        df.write.format("delta")
        .mode("append")
        .option("mergeSchema", str(merge_schema).lower())
    )
    if source_file is not None:
        # Delta skips a repeated (txnAppId, txnVersion), so a file appended just before a crash
        # (and therefore missing from the ledger) is not appended twice on rerun.
        writer = writer.option("txnAppId", f"{pipeline.name}:{source_file}").option("txnVersion", 1)
    if pipeline.partition_columns:
        present = [c for c in pipeline.partition_columns if c in df.columns]
        if present:
            writer = writer.partitionBy(*present)
    writer.save(table_path)


def _records_to_dataframe(spark: SparkSession, records: list[dict[str, Any]]) -> DataFrame:
    """Parse API records with Spark's JSON type inference, without temp files executors could not read."""
    payload = json.dumps(records, default=str)
    schema = spark.range(1).select(F.schema_of_json(F.lit(payload))).first()[0]
    return spark.createDataFrame([(payload,)], "payload string").select(F.inline(F.from_json("payload", schema)))


def _ingest_file_source(
    spark: SparkSession,
    pipeline: PipelineConfig,
    settings: LakehouseSettings,
    state: StateStore,
    *,
    run_id: str,
    batch_id: str,
    base_dir: Path | None,
    ingested_ts: datetime,
) -> BronzeResult:
    start = time.perf_counter()
    assert isinstance(pipeline.source, FileSourceConfig)
    source_dir = _resolve_source_dir(pipeline.source.path, base_dir)
    if not source_dir.exists():
        raise FileNotFoundError(
            f"Source directory for pipeline '{pipeline.name}' not found: {source_dir}"
        )

    all_files = sorted(p for p in source_dir.glob(pipeline.source.pattern) if p.is_file())
    already_ingested = state.get_ingested_files(pipeline.name)
    pending_files = [p for p in all_files if p.name not in already_ingested]

    table_path = settings.table_path("bronze", pipeline.bronze_table, base_dir)
    if not pending_files:
        duration = time.perf_counter() - start
        logger.info("[Bronze:%s] No new files to ingest (already loaded: %d).", pipeline.name, len(already_ingested))
        state.record_audit(
            run_id=run_id,
            pipeline_name=pipeline.name,
            layer="bronze",
            status="SKIPPED",
            batch_id=batch_id,
            records_read=0,
            records_written=0,
            duration_seconds=duration,
            details={"reason": "no_new_files", "tracked_files": len(already_ingested)},
        )
        return BronzeResult(
            pipeline_name=pipeline.name,
            table_path=table_path,
            batch_id=batch_id,
            source_type=pipeline.source_type,
            records_read=0,
            records_written=0,
            files_ingested=[],
            skipped=True,
            duration_seconds=round(duration, 3),
        )

    total_written = 0
    file_counts: dict[str, int] = {}

    for file_path in pending_files:
        reader = spark.read
        for key, value in pipeline.source.options.items():
            reader = reader.option(key, value)

        spark_path = str(file_path)
        if spark_path.startswith("/Workspace/"):
            # Databricks resolves bare paths to DBFS; workspace files need an explicit scheme.
            spark_path = f"file:{spark_path}"

        if pipeline.source_type == "batch_csv":
            raw_df = reader.csv(spark_path)
        elif pipeline.source_type == "batch_json":
            raw_df = reader.json(spark_path)
        else:
            raise ValueError(f"Unsupported file source_type: {pipeline.source_type!r}")

        enriched_df = (
            raw_df.withColumn("_ingested_at", F.lit(ingested_ts).cast("timestamp"))
            .withColumn("_source_file", F.lit(file_path.name))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_pipeline_name", F.lit(pipeline.name))
        )

        row_count = enriched_df.count()
        _append_bronze_delta(enriched_df, table_path, pipeline, settings, source_file=file_path.name)
        total_written += row_count
        file_counts[file_path.name] = row_count
        logger.info(
            "[Bronze:%s] Ingested %d rows from %s -> %s",
            pipeline.name,
            row_count,
            file_path.name,
            table_path,
        )

    state.record_ingested_files(pipeline.name, batch_id, file_counts)
    state.set_watermark(pipeline.name, "bronze", batch_id, ingested_ts, batch_id)
    duration = time.perf_counter() - start
    state.record_audit(
        run_id=run_id,
        pipeline_name=pipeline.name,
        layer="bronze",
        status="SUCCESS",
        batch_id=batch_id,
        records_read=total_written,
        records_written=total_written,
        duration_seconds=duration,
        details={"files_ingested": list(file_counts.keys()), "table_path": table_path},
    )
    return BronzeResult(
        pipeline_name=pipeline.name,
        table_path=table_path,
        batch_id=batch_id,
        source_type=pipeline.source_type,
        records_read=total_written,
        records_written=total_written,
        files_ingested=list(file_counts.keys()),
        duration_seconds=round(duration, 3),
    )


def _ingest_rest_api_source(
    spark: SparkSession,
    pipeline: PipelineConfig,
    settings: LakehouseSettings,
    state: StateStore,
    *,
    run_id: str,
    batch_id: str,
    base_dir: Path | None,
    ingested_ts: datetime,
    api_url_override: str | None = None,
) -> BronzeResult:
    start = time.perf_counter()
    assert isinstance(pipeline.source, RestApiSourceConfig)
    source_cfg = (
        pipeline.source.model_copy(update={"url": api_url_override})
        if api_url_override
        else pipeline.source
    )
    extractor = RestApiExtractor(source_cfg)
    fetch_result = extractor.fetch_all()
    table_path = settings.table_path("bronze", pipeline.bronze_table, base_dir)

    if not fetch_result.records:
        duration = time.perf_counter() - start
        state.record_audit(
            run_id=run_id,
            pipeline_name=pipeline.name,
            layer="bronze",
            status="SKIPPED",
            batch_id=batch_id,
            records_read=0,
            records_written=0,
            duration_seconds=duration,
            details={"reason": "empty_api_response", "pages": fetch_result.pages_fetched},
        )
        return BronzeResult(
            pipeline_name=pipeline.name,
            table_path=table_path,
            batch_id=batch_id,
            source_type=pipeline.source_type,
            records_read=0,
            records_written=0,
            files_ingested=[],
            api_pages_fetched=fetch_result.pages_fetched,
            api_retries=fetch_result.retries_performed,
            skipped=True,
            duration_seconds=round(duration, 3),
        )

    enriched_df = (
        _records_to_dataframe(spark, fetch_result.records)
        .withColumn("_ingested_at", F.lit(ingested_ts).cast("timestamp"))
        .withColumn("_source_file", F.lit(fetch_result.endpoint_url))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_pipeline_name", F.lit(pipeline.name))
    )

    row_count = enriched_df.count()
    _append_bronze_delta(enriched_df, table_path, pipeline, settings)
    state.set_watermark(pipeline.name, "bronze", batch_id, ingested_ts, batch_id)
    duration = time.perf_counter() - start
    logger.info(
        "[Bronze:%s] Ingested %d API records (%d pages, %d retries) -> %s",
        pipeline.name,
        row_count,
        fetch_result.pages_fetched,
        fetch_result.retries_performed,
        table_path,
    )
    state.record_audit(
        run_id=run_id,
        pipeline_name=pipeline.name,
        layer="bronze",
        status="SUCCESS",
        batch_id=batch_id,
        records_read=row_count,
        records_written=row_count,
        duration_seconds=duration,
        details={
            "endpoint_url": fetch_result.endpoint_url,
            "pages_fetched": fetch_result.pages_fetched,
            "requests_made": fetch_result.requests_made,
            "retries_performed": fetch_result.retries_performed,
            "status_history": fetch_result.status_history,
        },
    )
    return BronzeResult(
        pipeline_name=pipeline.name,
        table_path=table_path,
        batch_id=batch_id,
        source_type=pipeline.source_type,
        records_read=row_count,
        records_written=row_count,
        files_ingested=[fetch_result.endpoint_url],
        api_pages_fetched=fetch_result.pages_fetched,
        api_retries=fetch_result.retries_performed,
        duration_seconds=round(duration, 3),
    )


def run_bronze_pipeline(
    spark: SparkSession,
    pipeline: PipelineConfig,
    settings: LakehouseSettings,
    state: StateStore,
    *,
    run_id: str,
    batch_id: str | None = None,
    base_dir: Path | None = None,
    api_url_override: str | None = None,
) -> BronzeResult:
    """Ingest a single configured pipeline into the Bronze Delta Lake table."""
    effective_batch_id = batch_id or f"{pipeline.name}_{uuid.uuid4().hex[:8]}"
    ingested_ts = datetime.now(timezone.utc).replace(tzinfo=None)

    if pipeline.source_type in ("batch_csv", "batch_json"):
        return _ingest_file_source(
            spark,
            pipeline,
            settings,
            state,
            run_id=run_id,
            batch_id=effective_batch_id,
            base_dir=base_dir,
            ingested_ts=ingested_ts,
        )
    if pipeline.source_type == "rest_api":
        return _ingest_rest_api_source(
            spark,
            pipeline,
            settings,
            state,
            run_id=run_id,
            batch_id=effective_batch_id,
            base_dir=base_dir,
            ingested_ts=ingested_ts,
            api_url_override=api_url_override,
        )
    raise ValueError(f"Unsupported source_type: {pipeline.source_type!r}")
