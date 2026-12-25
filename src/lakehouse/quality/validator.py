"""Automated Data Quality Validation Engine with quarantine routing and summary metrics."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.config import DQRuleConfig


@dataclass
class DQValidationResult:
    valid_df: DataFrame
    quarantine_df: DataFrame
    total_records: int
    valid_records: int
    quarantined_records: int
    pass_rate_pct: float
    failed_rule_counts: dict[str, int]


def _is_blank_or_null(col_name: str, treat_blank_as_null: bool) -> Column:
    col = F.col(col_name)
    if treat_blank_as_null:
        return col.isNull() | (F.trim(col.cast("string")) == "")
    return col.isNull()


def _build_failure_condition(df: DataFrame, rule: DQRuleConfig) -> tuple[DataFrame, Column]:
    """Return (df_with_optional_helper_col, boolean_condition_where_TRUE_means_FAILURE)."""
    if rule.type == "unique":
        cols = rule.columns or []
        missing = [c for c in cols if c not in df.columns]
        if missing:
            return df, F.lit(True)
        non_null_cond = F.lit(True)
        for c in cols:
            non_null_cond = non_null_cond & F.col(c).isNotNull()
        helper_col = f"__dq_cnt_{rule.name}"
        w = Window.partitionBy(*[F.col(c) for c in cols])
        df = df.withColumn(helper_col, F.count(F.lit(1)).over(w))
        return df, non_null_cond & (F.col(helper_col) > 1)

    col_name = rule.column
    assert col_name is not None
    if col_name not in df.columns:
        return df, F.lit(True)

    col = F.col(col_name)

    if rule.type == "not_null":
        return df, _is_blank_or_null(col_name, rule.treat_blank_as_null)

    if rule.type == "range":
        num_col = col.cast("double")
        fail = F.when(col.isNull(), F.lit(False)).when(num_col.isNull(), F.lit(True))
        bounds_fail = F.lit(False)
        if rule.min is not None:
            bounds_fail = bounds_fail | (num_col < F.lit(float(rule.min)))
        if rule.max is not None:
            bounds_fail = bounds_fail | (num_col > F.lit(float(rule.max)))
        return df, fail.otherwise(bounds_fail)

    if rule.type == "regex":
        assert rule.pattern is not None
        str_col = col.cast("string")
        return df, col.isNotNull() & (F.trim(str_col) != "") & (~str_col.rlike(rule.pattern))

    if rule.type == "allowed_values":
        assert rule.values is not None
        return df, col.isNotNull() & (~col.isin(*rule.values))

    if rule.type == "type_check":
        assert rule.target_type is not None
        trimmed = F.trim(col.cast("string"))
        casted = col.cast(rule.target_type.lower())
        return df, col.isNotNull() & (trimmed != "") & casted.isNull()

    if rule.type == "freshness":
        ts = F.to_timestamp(col)
        cond = F.lit(False)
        if rule.max_future_hours is not None:
            seconds = int(round(rule.max_future_hours * 3600))
            max_allowed = F.expr(f"current_timestamp() + INTERVAL {seconds} SECONDS")
            cond = cond | (ts > max_allowed)
        if rule.max_age_days is not None:
            seconds = int(round(rule.max_age_days * 86400))
            min_allowed = F.expr(f"current_timestamp() - INTERVAL {seconds} SECONDS")
            cond = cond | (ts < min_allowed)
        return df, col.isNotNull() & (ts.isNull() | cond)

    raise ValueError(f"Unsupported DQ rule type: {rule.type!r}")


def validate_dataframe(
    df: DataFrame,
    rules: list[DQRuleConfig],
    *,
    batch_id: str | None = None,
) -> DQValidationResult:
    """Evaluate all configured DQ rules, splitting rows into valid and quarantined DataFrames."""
    original_cols = list(df.columns)
    if not rules:
        total = df.count()
        empty_q = (
            df.limit(0)
            .withColumn("_dq_failed_rules", F.array().cast("array<string>"))
            .withColumn("_dq_errors", F.lit(None).cast("string"))
            .withColumn("_quarantined_at", F.current_timestamp())
        )
        return DQValidationResult(
            valid_df=df,
            quarantine_df=empty_q,
            total_records=total,
            valid_records=total,
            quarantined_records=0,
            pass_rate_pct=100.0 if total > 0 else 100.0,
            failed_rule_counts={},
        )

    working_df = df
    flag_cols: list[str] = []
    helper_cols: list[str] = []
    rule_error_exprs: list[Column] = []

    for rule in rules:
        before_cols = set(working_df.columns)
        working_df, fail_cond = _build_failure_condition(working_df, rule)
        added = [c for c in working_df.columns if c not in before_cols]
        helper_cols.extend(added)

        flag_col = f"__dq_fail_{rule.name}"
        flag_cols.append(flag_col)
        working_df = working_df.withColumn(flag_col, F.coalesce(fail_cond, F.lit(False)))
        rule_error_exprs.append(
            F.when(F.col(flag_col), F.lit(rule.name)).otherwise(F.lit(None).cast("string"))
        )

    working_df = working_df.withColumn(
        "_dq_failed_rules",
        F.filter(F.array(*rule_error_exprs), lambda x: x.isNotNull()),
    )
    working_df = working_df.withColumn("_dq_errors", F.concat_ws("; ", F.col("_dq_failed_rules")))

    agg_exprs: list[Column] = [
        F.count(F.lit(1)).alias("__total"),
        F.sum(F.when(F.size("_dq_failed_rules") == 0, 1).otherwise(0)).alias("__valid"),
        *[
            F.sum(F.when(F.col(fc), 1).otherwise(0)).alias(f"__cnt_{idx}")
            for idx, fc in enumerate(flag_cols)
        ],
    ]
    stats_row: dict[str, Any] = working_df.agg(*agg_exprs).first().asDict()
    total_records = int(stats_row["__total"] or 0)
    valid_records = int(stats_row["__valid"] or 0)
    quarantined_records = total_records - valid_records
    pass_rate_pct = (valid_records / total_records * 100.0) if total_records > 0 else 100.0

    failed_rule_counts = {
        rule.name: int(stats_row[f"__cnt_{idx}"] or 0)
        for idx, rule in enumerate(rules)
        if int(stats_row[f"__cnt_{idx}"] or 0) > 0
    }

    drop_cols = flag_cols + helper_cols
    valid_df = (
        working_df.filter(F.size("_dq_failed_rules") == 0)
        .select(*original_cols)
    )
    quarantine_df = (
        working_df.filter(F.size("_dq_failed_rules") > 0)
        .drop(*drop_cols)
        .withColumn("_quarantined_at", F.current_timestamp())
    )
    if batch_id and "_batch_id" not in quarantine_df.columns:
        quarantine_df = quarantine_df.withColumn("_batch_id", F.lit(batch_id))

    return DQValidationResult(
        valid_df=valid_df,
        quarantine_df=quarantine_df,
        total_records=total_records,
        valid_records=valid_records,
        quarantined_records=quarantined_records,
        pass_rate_pct=round(pass_rate_pct, 2),
        failed_rule_counts=failed_rule_counts,
    )
