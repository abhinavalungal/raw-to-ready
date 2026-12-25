# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Layer Transformation (Incremental MERGE + DQ Quarantine)
# MAGIC Performs watermark-driven incremental reads from Bronze, column mapping per source,
# MAGIC Spark window deduplication, automated Data Quality checks with quarantine routing,
# MAGIC schema evolution (`autoMerge`), and Delta Lake `MERGE INTO` upserts.

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text("config_path", "configs/pipelines.json", "Config JSON Path")
dbutils.widgets.text("repo_root", "..", "Repository Root Path")
dbutils.widgets.text("pipelines", "", "Optional comma-separated pipelines")
dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"], "Full Refresh Silver")

repo_root = Path(dbutils.widgets.get("repo_root")).resolve()
config_path = repo_root / dbutils.widgets.get("config_path")
pipeline_filter = [p.strip() for p in dbutils.widgets.get("pipelines").split(",") if p.strip()] or None
full_refresh = dbutils.widgets.get("full_refresh").lower() == "true"

src_dir = str(repo_root / "src")
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

# COMMAND ----------

from lakehouse.config import load_config
from lakehouse.pipeline import run_lakehouse_pipeline

config = load_config(config_path)
report = run_lakehouse_pipeline(
    spark,
    config,
    base_dir=repo_root,
    pipeline_names=pipeline_filter,
    layers=("silver",),
    full_refresh_silver=full_refresh,
)

for r in report.silver_results:
    print(
        f"[SILVER] {r.pipeline_name}: valid={r.records_valid}, dedup={r.records_deduplicated}, "
        f"quarantined={r.records_quarantined}, pass_rate={r.pass_rate_pct:.2f}%, evolved={r.evolved_columns}"
    )
