"""Gold layer: reusable SQL star-schema analytical models, dim_date, KPIs, and Delta optimization hooks."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType

from lakehouse.config import GoldModelConfig, LakehouseConfig
from lakehouse.maintenance import optimize_table
from lakehouse.state import StateStore

logger = logging.getLogger(__name__)


@dataclass
class GoldModelResult:
    model_name: str
    table_path: str
    row_count: int
    optimized: bool
    duration_seconds: float


@dataclass
class GoldRunResult:
    models: list[GoldModelResult] = field(default_factory=list)
    total_duration_seconds: float = 0.0


def _calendar_bounds(spark: SparkSession, silver_views: list[str]) -> tuple[str, str]:
    """Return whole calendar years covering every date in Silver, so no fact row misses `dim_date`."""
    years: list[int] = []
    for view in silver_views:
        df = spark.table(view)
        cols = [f.name for f in df.schema.fields if isinstance(f.dataType, DateType)]
        if cols:
            aggs = [F.year(fn(c)) for c in cols for fn in (F.min, F.max)]
            years += [y for y in df.agg(*aggs).first() if y is not None]
    years = years or [date.today().year]
    return f"{min(years):04d}-01-01", f"{max(years):04d}-12-31"


def build_dim_date(
    spark: SparkSession,
    gold_path: str,
    start_date: str,
    end_date: str,
) -> int:
    """Generate a reusable calendar dimension table (`dim_date`) in Delta format."""
    date_df = (
        spark.sql(f"SELECT explode(sequence(DATE'{start_date}', DATE'{end_date}', INTERVAL 1 DAY)) AS full_date")
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("year_month", F.date_format("full_date", "yyyy-MM"))
        .withColumn("week_of_year", F.weekofyear("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
        .withColumn("fiscal_quarter", F.concat(F.year("full_date"), F.lit("-Q"), F.quarter("full_date")))
        .select(
            "date_key",
            "full_date",
            "year",
            "quarter",
            "month",
            "month_name",
            "year_month",
            "week_of_year",
            "day_of_week",
            "is_weekend",
            "fiscal_quarter",
        )
    )
    count = date_df.count()
    date_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_path)
    date_df.createOrReplaceTempView("dim_date")
    return count


def _register_silver_views(
    spark: SparkSession,
    config: LakehouseConfig,
    base_dir: Path | None,
) -> list[str]:
    registered: list[str] = []
    for pipeline in config.pipelines:
        if not pipeline.enabled:
            continue
        silver_path = config.lakehouse.table_path("silver", pipeline.silver_table, base_dir)
        if DeltaTable.isDeltaTable(spark, silver_path):
            view_name = f"silver_{pipeline.silver_table}"
            spark.read.format("delta").load(silver_path).createOrReplaceTempView(view_name)
            registered.append(view_name)
    return registered


def _resolve_sql_file(sql_file: str, base_dir: Path | None) -> Path:
    path = Path(sql_file)
    if not path.is_absolute() and base_dir is not None:
        path = (base_dir / path).resolve()
    if not path.exists():
        raise FileNotFoundError(f"Gold SQL model file not found: {path}")
    return path


def _write_gold_model(
    spark: SparkSession,
    model: GoldModelConfig,
    gold_path: str,
    sql_path: Path,
    optimize: bool,
) -> GoldModelResult:
    start = time.perf_counter()
    query = sql_path.read_text(encoding="utf-8").strip().rstrip(";")
    df = spark.sql(query)
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if model.partition_columns:
        present = [c for c in model.partition_columns if c in df.columns]
        if present:
            writer = writer.partitionBy(*present)
    writer.save(gold_path)

    persisted_df = spark.read.format("delta").load(gold_path)
    persisted_df.createOrReplaceTempView(model.name)
    row_count = persisted_df.count()

    optimized = False
    if optimize:
        zorder_cols = [c for c in model.zorder_columns if c in persisted_df.columns]
        optimize_table(spark, gold_path, zorder_columns=zorder_cols)
        optimized = True

    duration = time.perf_counter() - start
    logger.info("[Gold:%s] Built %d rows (optimized=%s) -> %s", model.name, row_count, optimized, gold_path)
    return GoldModelResult(
        model_name=model.name,
        table_path=gold_path,
        row_count=row_count,
        optimized=optimized,
        duration_seconds=round(duration, 3),
    )


def run_gold_layer(
    spark: SparkSession,
    config: LakehouseConfig,
    state: StateStore,
    *,
    run_id: str,
    base_dir: Path | None = None,
    optimize: bool | None = None,
) -> GoldRunResult:
    """Execute dim_date and all configured SQL star-schema Gold models."""
    overall_start = time.perf_counter()
    should_optimize = (
        config.lakehouse.delta_options.optimize_on_gold if optimize is None else optimize
    )
    silver_views = _register_silver_views(spark, config, base_dir)

    results: list[GoldModelResult] = []
    audit_entries: list[dict] = []
    batch_id = f"gold_{uuid.uuid4().hex[:8]}"

    dim_date_start = time.perf_counter()
    dim_date_path = config.lakehouse.table_path("gold", "dim_date", base_dir)
    dim_date_count = build_dim_date(spark, dim_date_path, *_calendar_bounds(spark, silver_views))
    if should_optimize:
        optimize_table(spark, dim_date_path, zorder_columns=["date_key"])
    dim_date_result = GoldModelResult(
        model_name="dim_date",
        table_path=dim_date_path,
        row_count=dim_date_count,
        optimized=should_optimize,
        duration_seconds=round(time.perf_counter() - dim_date_start, 3),
    )
    results.append(dim_date_result)
    audit_entries.append(
        {
            "run_id": run_id,
            "pipeline_name": "dim_date",
            "layer": "gold",
            "status": "SUCCESS",
            "batch_id": batch_id,
            "records_read": dim_date_count,
            "records_written": dim_date_count,
            "duration_seconds": dim_date_result.duration_seconds,
            "details": {"optimized": should_optimize, "table_path": dim_date_path},
        }
    )

    for model in config.gold_models:
        sql_path = _resolve_sql_file(model.sql_file, base_dir)
        gold_path = config.lakehouse.table_path("gold", model.name, base_dir)
        model_result = _write_gold_model(spark, model, gold_path, sql_path, should_optimize)
        results.append(model_result)
        audit_entries.append(
            {
                "run_id": run_id,
                "pipeline_name": model.name,
                "layer": "gold",
                "status": "SUCCESS",
                "batch_id": batch_id,
                "records_read": model_result.row_count,
                "records_written": model_result.row_count,
                "duration_seconds": model_result.duration_seconds,
                "details": {"sql_file": model.sql_file, "optimized": model_result.optimized},
            }
        )

    state.record_audit_batch(audit_entries)

    return GoldRunResult(
        models=results,
        total_duration_seconds=round(time.perf_counter() - overall_start, 3),
    )
