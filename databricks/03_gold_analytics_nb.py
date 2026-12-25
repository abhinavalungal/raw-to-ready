# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Layer Analytical Models (Star Schema + KPIs)
# MAGIC Executes reusable SQL models from `sql/gold/` to materialize `dim_date`, `dim_plant`,
# MAGIC `dim_supplier`, `fact_shipments`, `fact_plant_emissions`, and executive KPI tables
# MAGIC with Delta `OPTIMIZE` / `ZORDER BY` hooks.

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text("config_path", "configs/pipelines.json", "Config JSON Path")
dbutils.widgets.text("repo_root", "..", "Repository Root Path")
dbutils.widgets.dropdown("optimize_gold", "true", ["true", "false"], "Optimize Gold Tables")

repo_root = Path(dbutils.widgets.get("repo_root")).resolve()
config_path = repo_root / dbutils.widgets.get("config_path")
optimize_gold = dbutils.widgets.get("optimize_gold").lower() == "true"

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
    layers=("gold",),
    optimize_gold=optimize_gold,
)

for m in report.gold_result.models:
    print(f"[GOLD] {m.model_name}: rows={m.row_count}, optimized={m.optimized}")
