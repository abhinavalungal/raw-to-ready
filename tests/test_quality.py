"""PySpark integration tests for the config-driven Data Quality Validation Engine."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import DQRuleConfig
from lakehouse.quality.validator import validate_dataframe


@pytest.mark.spark
def test_all_dq_rule_types_and_multi_error_quarantine(spark: SparkSession) -> None:
    rows = [
        ("S1", "TRK-1", "2026-01-10", "10.5", "OK", "2026-01-10T10:00:00Z"),
        ("", "TRK-2", "2026-01-11", "20.0", "OK", "2026-01-11T10:00:00Z"),  # blank PK
        ("S3", "TRK-DUP", "bad-date", "-5.0", "INVALID", "2099-01-01T00:00:00Z"),  # 4 errors + dup
        ("S4", "TRK-DUP", "2026-01-12", "15.0", "DELAYED", "2026-01-12T10:00:00Z"),  # dup tracking
    ]
    df = spark.createDataFrame(
        rows,
        ["id", "tracking", "ship_date", "qty", "status", "updated_at"],
    )
    rules = [
        DQRuleConfig(name="id_not_null", type="not_null", column="id"),
        DQRuleConfig(name="tracking_unique", type="unique", columns=["tracking"]),
        DQRuleConfig(name="ship_date_type", type="type_check", column="ship_date", target_type="date"),
        DQRuleConfig(name="qty_range", type="range", column="qty", min=0.1, max=100.0),
        DQRuleConfig(name="status_allowed", type="allowed_values", column="status", values=["OK", "DELAYED"]),
        DQRuleConfig(name="tracking_regex", type="regex", column="tracking", pattern="^TRK-[A-Z0-9]+$"),
        DQRuleConfig(name="updated_not_future", type="freshness", column="updated_at", max_future_hours=24),
    ]

    result = validate_dataframe(df, rules, batch_id="batch_test_01")
    assert result.total_records == 4
    assert result.valid_records == 1
    assert result.quarantined_records == 3
    assert result.pass_rate_pct == 25.0
    assert result.failed_rule_counts == {
        "id_not_null": 1,
        "tracking_unique": 2,
        "ship_date_type": 1,
        "qty_range": 1,
        "status_allowed": 1,
        "updated_not_future": 1,
    }

    valid_ids = [r["id"] for r in result.valid_df.collect()]
    assert valid_ids == ["S1"]

    s3_row = result.quarantine_df.filter("id = 'S3'").first()
    assert set(s3_row["_dq_failed_rules"]) == {
        "tracking_unique",
        "ship_date_type",
        "qty_range",
        "status_allowed",
        "updated_not_future",
    }
    assert s3_row["_batch_id"] == "batch_test_01"
    assert s3_row["_quarantined_at"] is not None


@pytest.mark.spark
def test_validate_dataframe_without_rules(spark: SparkSession) -> None:
    df = spark.createDataFrame([("1",), ("2",)], ["id"])
    res = validate_dataframe(df, [])
    assert res.total_records == 2
    assert res.valid_records == 2
    assert res.quarantined_records == 0
    assert res.pass_rate_pct == 100.0
