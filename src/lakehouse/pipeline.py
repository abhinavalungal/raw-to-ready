"""End-to-end orchestrator for the Configuration-Driven Medallion Lakehouse Pipeline."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse.config import LakehouseConfig
from lakehouse.layers.bronze import BronzeResult, run_bronze_pipeline
from lakehouse.layers.gold import GoldRunResult, run_gold_layer
from lakehouse.layers.silver import SilverResult, run_silver_pipeline
from lakehouse.state import StateStore

logger = logging.getLogger(__name__)


@dataclass
class PipelineRunReport:
    run_id: str
    bronze_results: list[BronzeResult] = field(default_factory=list)
    silver_results: list[SilverResult] = field(default_factory=list)
    gold_result: GoldRunResult | None = None
    total_duration_seconds: float = 0.0


def run_lakehouse_pipeline(
    spark: SparkSession,
    config: LakehouseConfig,
    *,
    base_dir: Path | None = None,
    pipeline_names: list[str] | None = None,
    layers: tuple[str, ...] = ("bronze", "silver", "gold"),
    api_url_overrides: dict[str, str] | None = None,
    optimize_gold: bool | None = None,
    full_refresh_silver: bool = False,
) -> PipelineRunReport:
    """Run selected pipelines across Bronze, Silver, and Gold layers with Delta audit logging."""
    start = time.perf_counter()
    run_id = f"run_{uuid.uuid4().hex[:10]}"
    state = StateStore(spark, config.lakehouse, base_dir=base_dir)
    overrides = api_url_overrides or {}

    if pipeline_names:
        selected = [config.get_pipeline(name) for name in pipeline_names]
    else:
        selected = [p for p in config.pipelines if p.enabled]

    report = PipelineRunReport(run_id=run_id)
    logger.info("Starting Lakehouse run_id=%s pipelines=%s layers=%s", run_id, [p.name for p in selected], layers)

    if "bronze" in layers:
        for pipeline in selected:
            res = run_bronze_pipeline(
                spark,
                pipeline,
                config.lakehouse,
                state,
                run_id=run_id,
                base_dir=base_dir,
                api_url_override=overrides.get(pipeline.name),
            )
            report.bronze_results.append(res)

    if "silver" in layers:
        for pipeline in selected:
            res = run_silver_pipeline(
                spark,
                pipeline,
                config.lakehouse,
                state,
                run_id=run_id,
                base_dir=base_dir,
                full_refresh=full_refresh_silver,
            )
            report.silver_results.append(res)

    if "gold" in layers:
        report.gold_result = run_gold_layer(
            spark,
            config,
            state,
            run_id=run_id,
            base_dir=base_dir,
            optimize=optimize_gold,
        )

    report.total_duration_seconds = round(time.perf_counter() - start, 3)
    logger.info("Completed Lakehouse run_id=%s in %.2fs", run_id, report.total_duration_seconds)
    return report
