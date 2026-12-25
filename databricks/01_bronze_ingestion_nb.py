# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Layer Ingestion (Metadata-Driven)
# MAGIC Reads `configs/pipelines.json` and ingests batch CSV/JSON files plus paginated REST API feeds
# MAGIC into append-only Delta Lake Bronze tables with ingestion audit metadata.

# COMMAND ----------

import sys
from contextlib import nullcontext
from pathlib import Path

dbutils.widgets.text("config_path", "configs/pipelines.json", "Config JSON Path")
dbutils.widgets.text("repo_root", "..", "Repository Root Path")
dbutils.widgets.text("pipelines", "", "Optional comma-separated pipelines")
dbutils.widgets.dropdown("use_mock_api", "false", ["false", "true"], "Serve sample supplier data from a mock API")

repo_root = Path(dbutils.widgets.get("repo_root")).resolve()
config_path = repo_root / dbutils.widgets.get("config_path")
pipeline_filter = [p.strip() for p in dbutils.widgets.get("pipelines").split(",") if p.strip()] or None

use_mock_api = dbutils.widgets.get("use_mock_api").lower() == "true"

src_dir = str(repo_root / "src")
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

# COMMAND ----------

from lakehouse.config import load_config
from lakehouse.pipeline import run_lakehouse_pipeline
from lakehouse.sources.mock_api import MockSupplierApiServer

config = load_config(config_path)
fixture = repo_root / "data" / "sample" / "mock_api" / "supplier_compliance.json"

# Without the mock, set SUPPLIER_API_URL (and SUPPLIER_API_TOKEN if needed) on the cluster.
with MockSupplierApiServer.from_json_file(fixture) if use_mock_api else nullcontext() as mock_api:
    report = run_lakehouse_pipeline(
        spark,
        config,
        base_dir=repo_root,
        pipeline_names=pipeline_filter,
        layers=("bronze",),
        api_url_overrides={"supplier_compliance_api": mock_api.url} if mock_api else None,
    )

for r in report.bronze_results:
    print(f"[BRONZE] {r.pipeline_name}: written={r.records_written}, skipped={r.skipped}, table={r.table_path}")

dbutils.jobs.taskValues.set(key="run_id", value=report.run_id)
