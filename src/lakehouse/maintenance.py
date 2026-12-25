"""Delta Lake maintenance & observability utilities: OPTIMIZE, ZORDER, VACUUM, History, and Time Travel."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)


def optimize_table(
    spark: SparkSession,
    table_path: str,
    zorder_columns: list[str] | None = None,
) -> dict[str, Any]:
    """Run Delta OPTIMIZE (bin-packing compaction) with optional Z-ORDER multi-dimensional clustering."""
    delta_table = DeltaTable.forPath(spark, table_path)
    if zorder_columns:
        logger.info("Running OPTIMIZE ZORDER BY (%s) on %s", ", ".join(zorder_columns), table_path)
        metrics_df = delta_table.optimize().executeZOrderBy(*zorder_columns)
    else:
        logger.info("Running OPTIMIZE on %s", table_path)
        metrics_df = delta_table.optimize().executeCompaction()
    row = metrics_df.first()
    return row.asDict(recursive=True) if row else {}


def vacuum_table(
    spark: SparkSession,
    table_path: str,
    retention_hours: float = 168.0,
) -> None:
    """Remove obsolete data files older than `retention_hours` from a Delta table."""
    logger.info("Running VACUUM (retention=%.1fh) on %s", retention_hours, table_path)
    DeltaTable.forPath(spark, table_path).vacuum(retentionHours=retention_hours)


def get_table_history(
    spark: SparkSession,
    table_path: str,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Return Delta transaction log history (`DESCRIBE HISTORY`) as plain dicts."""
    history_df = (
        DeltaTable.forPath(spark, table_path)
        .history(limit)
        .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
    )
    return [row.asDict(recursive=True) for row in history_df.collect()]


def read_time_travel(
    spark: SparkSession,
    table_path: str,
    *,
    version: int | None = None,
    timestamp: str | None = None,
) -> DataFrame:
    """Read a historical snapshot of a Delta table via Time Travel."""
    if (version is None) == (timestamp is None):
        raise ValueError("Provide exactly one of 'version' or 'timestamp'.")
    reader = spark.read.format("delta")
    if version is not None:
        return reader.option("versionAsOf", int(version)).load(table_path)
    return reader.option("timestampAsOf", str(timestamp)).load(table_path)


def inspect_delta_log(table_path: str | Path) -> dict[str, Any]:
    """Inspect raw `_delta_log` JSON commit files directly from disk."""
    log_dir = Path(table_path) / "_delta_log"
    if not log_dir.exists():
        raise FileNotFoundError(f"_delta_log directory not found at: {log_dir}")
    commits = sorted(log_dir.glob("*.json"))
    summary: list[dict[str, Any]] = []
    for commit_file in commits:
        actions: list[str] = []
        schema_fields: list[str] | None = None
        for line in commit_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            entry = json.loads(line)
            for key in entry:
                actions.append(key)
            if "metaData" in entry and entry["metaData"].get("schemaString"):
                parsed_schema = json.loads(entry["metaData"]["schemaString"])
                schema_fields = [f["name"] for f in parsed_schema.get("fields", [])]
        summary.append(
            {
                "commit": commit_file.name,
                "action_counts": {k: actions.count(k) for k in sorted(set(actions))},
                "schema_fields": schema_fields,
            }
        )
    return {
        "table_path": str(table_path),
        "num_commits": len(commits),
        "commits": summary,
    }
