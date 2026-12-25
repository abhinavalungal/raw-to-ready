# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Delta Lake Maintenance & History
# MAGIC Runs scheduled `OPTIMIZE`, `ZORDER BY`, and `VACUUM` across Silver tables
# MAGIC and prints how many recent commits `DESCRIBE HISTORY` returns.

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text("config_path", "configs/pipelines.json", "Config JSON Path")
dbutils.widgets.text("repo_root", "..", "Repository Root Path")
dbutils.widgets.text("vacuum_retention_hours", "168", "VACUUM retention hours")

repo_root = Path(dbutils.widgets.get("repo_root")).resolve()
config_path = repo_root / dbutils.widgets.get("config_path")
retention_hours = float(dbutils.widgets.get("vacuum_retention_hours"))

src_dir = str(repo_root / "src")
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

# COMMAND ----------

from lakehouse.config import load_config
from lakehouse.maintenance import get_table_history, optimize_table, vacuum_table

config = load_config(config_path)

# Several sources can share one Silver table; maintain each table once.
for pipeline in {p.silver_table: p for p in config.pipelines if p.enabled}.values():
    silver_path = config.lakehouse.table_path("silver", pipeline.silver_table, repo_root)
    optimize_table(spark, silver_path, zorder_columns=pipeline.zorder_columns)
    vacuum_table(spark, silver_path, retention_hours=retention_hours)
    history = get_table_history(spark, silver_path, limit=5)
    print(f"[MAINTENANCE] {pipeline.silver_table}: {len(history)} recent commits")
