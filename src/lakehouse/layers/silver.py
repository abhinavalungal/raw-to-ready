"""Silver layer: incremental loading, column mapping, schema evolution, window dedup, DQ quarantine, and Delta MERGE."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.config import LakehouseSettings, PipelineConfig
from lakehouse.quality.validator import validate_dataframe
from lakehouse.state import StateStore

logger = logging.getLogger(__name__)


@dataclass
class SilverResult:
    pipeline_name: str
    table_path: str
    quarantine_path: str
    batch_id: str
    records_read: int
    records_deduplicated: int
    records_valid: int
    records_quarantined: int
    pass_rate_pct: float
    failed_rule_counts: dict[str, int] = field(default_factory=dict)
    evolved_columns: list[str] = field(default_factory=list)
    watermark_value: str | None = None
    skipped: bool = False
    duration_seconds: float = 0.0


def _apply_column_map(df: DataFrame, column_map: dict[str, str]) -> DataFrame:
    """Copy each source column (or nested field) to its shared name, then drop the originals."""
    parent_roots: set[str] = set()
    for target_col, source_path in column_map.items():
        root = source_path.split(".")[0]
        if root in df.columns:
            df = df.withColumn(target_col, F.col(source_path))
            # Spark column names ignore case, so mapping `IMO` to `imo` renames in place.
            if root.lower() != target_col.lower():
                parent_roots.add(root)
    for root in sorted(parent_roots):
        if root in df.columns:
            df = df.drop(root)
    return df


def _deduplicate_by_primary_key(
    df: DataFrame,
    primary_keys: list[str],
    watermark_column: str,
) -> tuple[DataFrame, int]:
    """Keep only the latest record per primary key using Spark window functions.

    Rows with NULL/blank primary keys are kept untouched so the DQ engine can quarantine them.
    """
    pk_valid = F.lit(True)
    for pk in primary_keys:
        if pk in df.columns:
            pk_valid = pk_valid & F.col(pk).isNotNull() & (F.trim(F.col(pk).cast("string")) != "")
        else:
            return df, 0

    null_pk_df = df.filter(~pk_valid)
    non_null_df = df.filter(pk_valid)

    order_cols = []
    if watermark_column in non_null_df.columns:
        order_cols.append(F.to_timestamp(F.col(watermark_column)).desc_nulls_last())
    if "_ingested_at" in non_null_df.columns:
        order_cols.append(F.col("_ingested_at").desc_nulls_last())
    if not order_cols:
        return df, 0

    before_count = non_null_df.count()
    window = Window.partitionBy(*[F.col(pk) for pk in primary_keys]).orderBy(*order_cols)
    deduped_df = non_null_df.withColumn("__rn", F.row_number().over(window)).filter(F.col("__rn") == 1).drop("__rn")
    after_count = deduped_df.count()
    return deduped_df.unionByName(null_pk_df), max(0, before_count - after_count)


def _apply_schema_casts(df: DataFrame, schema_casts: dict[str, str]) -> DataFrame:
    for col_name, target_type in schema_casts.items():
        if col_name in df.columns:
            norm = target_type.lower()
            if norm == "timestamp":
                df = df.withColumn(col_name, F.to_timestamp(F.col(col_name)))
            elif norm == "date":
                df = df.withColumn(col_name, F.to_date(F.col(col_name)))
            else:
                df = df.withColumn(col_name, F.col(col_name).cast(norm))
    return df


def _merge_into_silver(
    spark: SparkSession,
    df: DataFrame,
    silver_path: str,
    pipeline: PipelineConfig,
    settings: LakehouseSettings,
) -> list[str]:
    """Upsert DataFrame into Silver Delta table with optional schema evolution."""
    auto_merge = pipeline.schema_evolution or settings.delta_options.auto_merge
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", str(auto_merge).lower())

    if not DeltaTable.isDeltaTable(spark, silver_path):
        writer = df.write.format("delta").mode("overwrite")
        if pipeline.partition_columns:
            present = [c for c in pipeline.partition_columns if c in df.columns]
            if present:
                writer = writer.partitionBy(*present)
        writer.save(silver_path)
        return []

    target = DeltaTable.forPath(spark, silver_path)
    existing_cols = set(target.toDF().columns)
    incoming_cols = list(df.columns)
    evolved_cols = [c for c in incoming_cols if c not in existing_cols]

    if evolved_cols and not auto_merge:
        raise ValueError(
            f"Schema evolution disabled for '{pipeline.name}', unexpected columns: {evolved_cols}"
        )

    merge_condition = " AND ".join(f"t.`{pk}` = s.`{pk}`" for pk in pipeline.primary_keys)
    # A late-arriving older record must not overwrite a newer row; `>=` keeps replays idempotent.
    wm = pipeline.watermark_column
    update_condition = None
    if wm in existing_cols and wm in incoming_cols:
        t_ts, s_ts = f"to_timestamp(t.`{wm}`)", f"to_timestamp(s.`{wm}`)"
        update_condition = f"{t_ts} IS NULL OR {s_ts} >= {t_ts}"
    (
        target.alias("t")
        .merge(df.alias("s"), merge_condition)
        .whenMatchedUpdateAll(condition=update_condition)
        .whenNotMatchedInsertAll()
        .execute()
    )
    return evolved_cols


def run_silver_pipeline(
    spark: SparkSession,
    pipeline: PipelineConfig,
    settings: LakehouseSettings,
    state: StateStore,
    *,
    run_id: str,
    batch_id: str | None = None,
    base_dir: Path | None = None,
    full_refresh: bool = False,
) -> SilverResult:
    """Process incremental Bronze rows into deduplicated, DQ-validated Silver Delta table."""
    start = time.perf_counter()
    bronze_path = settings.table_path("bronze", pipeline.bronze_table, base_dir)
    silver_path = settings.table_path("silver", pipeline.silver_table, base_dir)
    # Named after the source, not the table: sources sharing a table keep their own raw column types.
    quarantine_path = settings.table_path("silver", f"{pipeline.name}_quarantine", base_dir)
    effective_batch_id = batch_id or f"silver_{pipeline.name}_{uuid.uuid4().hex[:8]}"

    if not DeltaTable.isDeltaTable(spark, bronze_path):
        raise FileNotFoundError(
            f"Bronze Delta table not found for pipeline '{pipeline.name}': {bronze_path}"
        )

    bronze_df = spark.read.format("delta").load(bronze_path)
    prev_wm = None if full_refresh else state.get_watermark(pipeline.name, "silver")
    if prev_wm and prev_wm.get("last_ingested_at") is not None:
        bronze_df = bronze_df.filter(F.col("_ingested_at") > F.lit(prev_wm["last_ingested_at"]))

    records_read = bronze_df.count()
    if records_read == 0:
        duration = time.perf_counter() - start
        logger.info("[Silver:%s] No incremental Bronze records since last watermark.", pipeline.name)
        state.record_audit(
            run_id=run_id,
            pipeline_name=pipeline.name,
            layer="silver",
            status="SKIPPED",
            batch_id=effective_batch_id,
            records_read=0,
            records_written=0,
            duration_seconds=duration,
            details={"reason": "no_incremental_rows"},
        )
        return SilverResult(
            pipeline_name=pipeline.name,
            table_path=silver_path,
            quarantine_path=quarantine_path,
            batch_id=effective_batch_id,
            records_read=0,
            records_deduplicated=0,
            records_valid=0,
            records_quarantined=0,
            pass_rate_pct=100.0,
            watermark_value=prev_wm.get("watermark_value") if prev_wm else None,
            skipped=True,
            duration_seconds=round(duration, 3),
        )

    mapped_df = _apply_column_map(bronze_df, pipeline.column_map)

    # Track the batch max ingestion timestamp for incremental cursor advancement.
    wm_agg = mapped_df.agg(
        F.max("_ingested_at").alias("max_ingested_at"),
        F.max(pipeline.watermark_column).alias("max_wm")
        if pipeline.watermark_column in mapped_df.columns
        else F.lit(None).alias("max_wm"),
    ).first()
    max_ingested_at = wm_agg["max_ingested_at"]
    max_wm_val = str(wm_agg["max_wm"]) if wm_agg["max_wm"] is not None else None

    dedup_count = 0
    working_df = mapped_df
    if pipeline.deduplicate_before_dq:
        working_df, dedup_count = _deduplicate_by_primary_key(
            working_df,
            pipeline.primary_keys,
            pipeline.watermark_column,
        )

    dq_result = validate_dataframe(working_df, pipeline.dq_rules, batch_id=effective_batch_id)

    valid_df = _apply_schema_casts(dq_result.valid_df, pipeline.schema_casts).withColumn(
        "_silver_updated_at",
        F.current_timestamp(),
    )

    evolved_cols: list[str] = []
    if dq_result.valid_records > 0:
        if not pipeline.deduplicate_before_dq:
            # Ensure PK uniqueness prior to Delta MERGE when dedup was deferred.
            valid_df, extra_dedup = _deduplicate_by_primary_key(
                valid_df,
                pipeline.primary_keys,
                pipeline.watermark_column,
            )
            dedup_count += extra_dedup
        evolved_cols = _merge_into_silver(spark, valid_df, silver_path, pipeline, settings)

    if dq_result.quarantined_records > 0:
        (
            dq_result.quarantine_df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(quarantine_path)
        )

    state.set_watermark(
        pipeline.name,
        "silver",
        max_wm_val,
        max_ingested_at,
        effective_batch_id,
    )
    state.record_dq_summary(
        run_id=run_id,
        pipeline_name=pipeline.name,
        layer="silver",
        batch_id=effective_batch_id,
        total_records=dq_result.total_records,
        valid_records=dq_result.valid_records,
        quarantined_records=dq_result.quarantined_records,
        pass_rate_pct=dq_result.pass_rate_pct,
        failed_rule_counts=dq_result.failed_rule_counts,
    )

    duration = time.perf_counter() - start
    logger.info(
        "[Silver:%s] read=%d dedup=%d valid=%d quarantined=%d pass_rate=%.2f%% evolved=%s",
        pipeline.name,
        records_read,
        dedup_count,
        dq_result.valid_records,
        dq_result.quarantined_records,
        dq_result.pass_rate_pct,
        evolved_cols,
    )
    state.record_audit(
        run_id=run_id,
        pipeline_name=pipeline.name,
        layer="silver",
        status="SUCCESS",
        batch_id=effective_batch_id,
        records_read=records_read,
        records_written=dq_result.valid_records,
        records_quarantined=dq_result.quarantined_records,
        records_deduplicated=dedup_count,
        duration_seconds=duration,
        details={
            "pass_rate_pct": dq_result.pass_rate_pct,
            "failed_rules": dq_result.failed_rule_counts,
            "evolved_columns": evolved_cols,
            "watermark_value": max_wm_val,
        },
    )
    return SilverResult(
        pipeline_name=pipeline.name,
        table_path=silver_path,
        quarantine_path=quarantine_path,
        batch_id=effective_batch_id,
        records_read=records_read,
        records_deduplicated=dedup_count,
        records_valid=dq_result.valid_records,
        records_quarantined=dq_result.quarantined_records,
        pass_rate_pct=dq_result.pass_rate_pct,
        failed_rule_counts=dq_result.failed_rule_counts,
        evolved_columns=evolved_cols,
        watermark_value=max_wm_val,
        duration_seconds=round(duration, 3),
    )
