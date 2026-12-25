"""Delta-backed operational state: watermarks, ingested file ledger, run audit, and DQ metrics."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lakehouse.config import LakehouseSettings

WATERMARK_SCHEMA = StructType(
    [
        StructField("pipeline_name", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("watermark_value", StringType(), True),
        StructField("last_ingested_at", TimestampType(), True),
        StructField("last_batch_id", StringType(), True),
        StructField("updated_at", TimestampType(), False),
    ]
)

INGESTED_FILES_SCHEMA = StructType(
    [
        StructField("pipeline_name", StringType(), False),
        StructField("source_file", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("record_count", LongType(), False),
        StructField("ingested_at", TimestampType(), False),
    ]
)

AUDIT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("pipeline_name", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("status", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("records_read", LongType(), False),
        StructField("records_written", LongType(), False),
        StructField("records_quarantined", LongType(), False),
        StructField("records_deduplicated", LongType(), False),
        StructField("duration_seconds", DoubleType(), False),
        StructField("details_json", StringType(), True),
        StructField("recorded_at", TimestampType(), False),
    ]
)

DQ_SUMMARY_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("pipeline_name", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("total_records", LongType(), False),
        StructField("valid_records", LongType(), False),
        StructField("quarantined_records", LongType(), False),
        StructField("pass_rate_pct", DoubleType(), False),
        StructField("failed_rules_json", StringType(), False),
        StructField("evaluated_at", TimestampType(), False),
    ]
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class StateStore:
    """Persists operational metadata tables in Delta Lake under the `ops/` layer."""

    def __init__(
        self,
        spark: SparkSession,
        settings: LakehouseSettings,
        base_dir: Path | None = None,
    ) -> None:
        self.spark = spark
        self.settings = settings
        self.base_dir = base_dir
        self.watermarks_path = settings.table_path("ops", "pipeline_watermarks", base_dir)
        self.ingested_files_path = settings.table_path("ops", "pipeline_ingested_files", base_dir)
        self.audit_path = settings.table_path("ops", "pipeline_run_audit", base_dir)
        self.dq_summary_path = settings.table_path("ops", "dq_metrics_summary", base_dir)

    def _exists(self, path: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, path)

    def get_ingested_files(self, pipeline_name: str) -> set[str]:
        if not self._exists(self.ingested_files_path):
            return set()
        rows = (
            self.spark.read.format("delta")
            .load(self.ingested_files_path)
            .filter(F.col("pipeline_name") == pipeline_name)
            .select("source_file")
            .distinct()
            .collect()
        )
        return {row["source_file"] for row in rows}

    def record_ingested_files(
        self,
        pipeline_name: str,
        batch_id: str,
        file_counts: dict[str, int],
    ) -> None:
        if not file_counts:
            return
        now = _utc_now()
        rows = [
            (pipeline_name, source_file, batch_id, int(count), now)
            for source_file, count in file_counts.items()
        ]
        df = self.spark.createDataFrame(rows, schema=INGESTED_FILES_SCHEMA)
        if not self._exists(self.ingested_files_path):
            df.write.format("delta").mode("overwrite").save(self.ingested_files_path)
            return
        target = DeltaTable.forPath(self.spark, self.ingested_files_path)
        (
            target.alias("t")
            .merge(
                df.alias("s"),
                "t.pipeline_name = s.pipeline_name AND t.source_file = s.source_file",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def get_watermark(self, pipeline_name: str, layer: str) -> dict[str, Any] | None:
        if not self._exists(self.watermarks_path):
            return None
        row = (
            self.spark.read.format("delta")
            .load(self.watermarks_path)
            .filter((F.col("pipeline_name") == pipeline_name) & (F.col("layer") == layer))
            .first()
        )
        if row is None:
            return None
        return row.asDict()

    def set_watermark(
        self,
        pipeline_name: str,
        layer: str,
        watermark_value: str | None,
        last_ingested_at: datetime | None,
        batch_id: str,
    ) -> None:
        now = _utc_now()
        df = self.spark.createDataFrame(
            [(pipeline_name, layer, watermark_value, last_ingested_at, batch_id, now)],
            schema=WATERMARK_SCHEMA,
        )
        if not self._exists(self.watermarks_path):
            df.write.format("delta").mode("overwrite").save(self.watermarks_path)
            return
        target = DeltaTable.forPath(self.spark, self.watermarks_path)
        (
            target.alias("t")
            .merge(
                df.alias("s"),
                "t.pipeline_name = s.pipeline_name AND t.layer = s.layer",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def record_audit_batch(self, entries: list[dict[str, Any]]) -> None:
        if not entries:
            return
        now = _utc_now()
        rows = [
            (
                entry["run_id"],
                entry["pipeline_name"],
                entry["layer"],
                entry["status"],
                entry["batch_id"],
                int(entry["records_read"]),
                int(entry["records_written"]),
                int(entry.get("records_quarantined", 0)),
                int(entry.get("records_deduplicated", 0)),
                float(round(entry.get("duration_seconds", 0.0), 3)),
                json.dumps(entry.get("details") or {}, sort_keys=True, default=str),
                now,
            )
            for entry in entries
        ]
        df = self.spark.createDataFrame(rows, schema=AUDIT_SCHEMA)
        df.write.format("delta").mode("append").save(self.audit_path)

    def record_audit(
        self,
        *,
        run_id: str,
        pipeline_name: str,
        layer: str,
        status: str,
        batch_id: str,
        records_read: int,
        records_written: int,
        records_quarantined: int = 0,
        records_deduplicated: int = 0,
        duration_seconds: float = 0.0,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.record_audit_batch(
            [
                {
                    "run_id": run_id,
                    "pipeline_name": pipeline_name,
                    "layer": layer,
                    "status": status,
                    "batch_id": batch_id,
                    "records_read": records_read,
                    "records_written": records_written,
                    "records_quarantined": records_quarantined,
                    "records_deduplicated": records_deduplicated,
                    "duration_seconds": duration_seconds,
                    "details": details,
                }
            ]
        )

    def record_dq_summary(
        self,
        *,
        run_id: str,
        pipeline_name: str,
        layer: str,
        batch_id: str,
        total_records: int,
        valid_records: int,
        quarantined_records: int,
        pass_rate_pct: float,
        failed_rule_counts: dict[str, int],
    ) -> None:
        df = self.spark.createDataFrame(
            [
                (
                    run_id,
                    pipeline_name,
                    layer,
                    batch_id,
                    int(total_records),
                    int(valid_records),
                    int(quarantined_records),
                    float(round(pass_rate_pct, 2)),
                    json.dumps(failed_rule_counts, sort_keys=True),
                    _utc_now(),
                )
            ],
            schema=DQ_SUMMARY_SCHEMA,
        )
        df.write.format("delta").mode("append").save(self.dq_summary_path)
