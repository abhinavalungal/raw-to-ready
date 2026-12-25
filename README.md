# RawToReady

**Raw supply chain data in, ready-to-use reports out.** RawToReady collects shipment, factory and supplier data, sets bad records aside with the reason, and turns the rest into two reports for each plant:

- **Monthly:** deliveries, delays, freight cost and supplier ratings.
- **Quarterly:** energy use, production and emissions.

It runs on the sample data included in this repository.

[![Python 3.10–3.13](https://img.shields.io/badge/Python-3.10%E2%80%933.13-blue.svg)](https://www.python.org/)
[![PySpark 3.5](https://img.shields.io/badge/PySpark-3.5-orange.svg)](https://spark.apache.org/)
[![Delta Lake 3.3](https://img.shields.io/badge/Delta%20Lake-3.3-00ADD4.svg)](https://delta.io/)
[![Databricks notebooks and job](https://img.shields.io/badge/Databricks-Notebooks%20%26%20Job-FF3621.svg)](databricks/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Under the hood it is a configuration-driven **Medallion Architecture (Bronze → Silver → Gold)** pipeline built with **PySpark**, **Delta Lake**, **Spark SQL**, and **Python REST APIs**. It runs **locally** (Windows/Linux/macOS), and the same code ships with **Databricks** notebooks and a multi-task job definition. The Databricks path has been checked against the documentation but not yet run on a live workspace.

Every source—batch CSV, semi-structured JSONL, and paginated REST APIs—is onboarded declaratively via [`configs/pipelines.json`](configs/pipelines.json) with primary keys, watermarks, schema casting/flattening, schema evolution flags, and Data Quality expectations.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Multi-Source Ingestion"]
        S1["Batch CSV<br/>(plants_ref, plant_shipments)"]
        S2["Semi-Structured JSONL<br/>(plant_telemetry)"]
        S3["Paginated REST API<br/>(supplier_compliance_api<br/>+ 429/503 retries)"]
    end

    CFG["configs/pipelines.json<br/>(Pydantic-Validated Metadata)"]

    subgraph Bronze["Bronze Layer (Raw Delta Tables)"]
        B1["Append-only raw tables<br/>+ _ingested_at, _source_file,<br/>_batch_id, _pipeline_name<br/>+ mergeSchema + file ledger"]
    end

    subgraph Silver["Silver Layer (Cleansed & Conformed Delta)"]
        V1["Incremental watermark read<br/>+ JSON struct flattening<br/>+ Spark Window Dedup"]
        DQ["Automated DQ Engine<br/>(not_null, unique, range, regex,<br/>allowed_values, type_check, freshness)"]
        Q1["Quarantine Delta Tables<br/>(*_quarantine + _dq_errors)"]
        M1["Delta MERGE INTO (Upserts)<br/>+ Schema Evolution (autoMerge)"]
    end

    subgraph Gold["Gold Layer (Star Schema & KPIs)"]
        G1["Dimensions<br/>dim_date, dim_plant, dim_supplier"]
        G2["Facts<br/>fact_shipments, fact_plant_emissions"]
        G3["Executive KPIs (SQL)<br/>kpi_supply_chain_monthly<br/>kpi_plant_sustainability_quarterly"]
        OPT["Delta OPTIMIZE & ZORDER BY"]
    end

    subgraph Ops["Operational Observability (ops/ Delta)"]
        O1["pipeline_watermarks<br/>pipeline_ingested_files<br/>pipeline_run_audit<br/>dq_metrics_summary"]
    end

    S1 --> B1
    S2 --> B1
    S3 --> B1
    CFG -.-> B1
    CFG -.-> V1
    CFG -.-> DQ
    CFG -.-> G1
    B1 --> V1 --> DQ
    DQ -- "Valid Rows" --> M1
    DQ -- "Failed Rows" --> Q1
    M1 --> G1 & G2 --> G3 --> OPT
    B1 -.-> O1
    M1 -.-> O1
    DQ -.-> O1
    G3 -.-> O1
```

---

## Core Engineering Capabilities

| Capability | Implementation | Key Files |
| :--- | :--- | :--- |
| **Metadata-Driven Onboarding** | Declarative JSON config validated with Pydantic v2, `${ENV_VAR:-default}` interpolation, identifier safety checks, and duplicate/rule validation | [`configs/pipelines.json`](configs/pipelines.json), [`src/lakehouse/config.py`](src/lakehouse/config.py) |
| **Multi-Source Bronze Ingestion** | Batch CSV/JSONL readers + file-level ingestion ledger and idempotent Delta appends (reruns and crash retries never load a file twice) + `mergeSchema` + ingestion audit metadata (`_ingested_at`, `_source_file`, `_batch_id`, `_pipeline_name`) | [`src/lakehouse/layers/bronze.py`](src/lakehouse/layers/bronze.py) |
| **Resilient REST API Extractor** | Page & cursor pagination, Bearer / API-Key env auth, `Retry-After` handling on HTTP `429`, exponential backoff on `5xx`/timeouts, plus a local mock server for deterministic testing | [`src/lakehouse/sources/rest_api.py`](src/lakehouse/sources/rest_api.py), [`src/lakehouse/sources/mock_api.py`](src/lakehouse/sources/mock_api.py) |
| **Incremental Silver + MERGE** | Watermark-filtered Bronze reads, nested JSON flattening, Spark `ROW_NUMBER()` window deduplication, `autoMerge` schema evolution, and idempotent `DeltaTable.merge()` upserts that ignore late-arriving older versions | [`src/lakehouse/layers/silver.py`](src/lakehouse/layers/silver.py) |
| **Automated Data Quality & Quarantine** | 7 rule types (`not_null`, `unique`, `range`, `regex`, `allowed_values`, `type_check`, `freshness`), multi-error tagging (`_dq_failed_rules`, `_dq_errors`), quarantine Delta tables, and `ops/dq_metrics_summary` | [`src/lakehouse/quality/validator.py`](src/lakehouse/quality/validator.py), [`src/lakehouse/state.py`](src/lakehouse/state.py) |
| **Reusable SQL Gold Star Schema** | Pure Spark SQL models (`dim_plant`, `dim_supplier`, `fact_shipments`, `fact_plant_emissions`, `kpi_supply_chain_monthly`, `kpi_plant_sustainability_quarterly`) + generated `dim_date` (spans every year present in Silver) + `OPTIMIZE ZORDER BY` hooks | [`sql/gold/`](sql/gold/), [`src/lakehouse/layers/gold.py`](src/lakehouse/layers/gold.py) |
| **Delta Maintenance & Time Travel** | Programmatic `OPTIMIZE`, `ZORDER BY`, `VACUUM`, `DESCRIBE HISTORY`, `versionAsOf` / `timestampAsOf` Time Travel, and raw `_delta_log` inspection | [`src/lakehouse/maintenance.py`](src/lakehouse/maintenance.py) |
| **Databricks Artifacts & CI** | `# Databricks notebook source` notebooks (`01`–`04`), multi-task `job_workflow.json` DAG, 28-test pytest suite, and GitHub Actions CI (`ruff` + `pytest` on Java 17 + Python 3.11) | [`databricks/`](databricks/), [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |

---

## Onboarding a New Source (Zero Python Boilerplate)

Adding a new data source requires only appending a JSON entry to [`configs/pipelines.json`](configs/pipelines.json):

```json
{
  "name": "inventory_snapshots",
  "source_type": "batch_csv",
  "source": {
    "path": "data/sample/inventory_snapshots",
    "pattern": "*.csv",
    "options": { "header": "true", "inferSchema": "false" }
  },
  "bronze_table": "inventory_snapshots",
  "silver_table": "inventory_snapshots",
  "primary_keys": ["warehouse_id", "sku_code"],
  "watermark_column": "updated_at",
  "schema_evolution": true,
  "schema_casts": { "on_hand_mt": "double", "updated_at": "timestamp" },
  "dq_rules": [
    { "name": "warehouse_not_null", "type": "not_null", "column": "warehouse_id" },
    { "name": "on_hand_non_negative", "type": "range", "column": "on_hand_mt", "min": 0.0 }
  ]
}
```

---

## Quickstart

### Prerequisites

- **Python 3.10–3.13** (recommended: **Python 3.11** for PySpark 3.5 compatibility)
- **Java 17 (JDK 17)** — e.g. Eclipse Temurin 17
  - *Windows note:* No `winutils.exe` or `HADOOP_HOME` is required. On Windows without `HADOOP_HOME`, [`src/lakehouse/spark.py`](src/lakehouse/spark.py) automatically configures pure-Java **`BareLocalFileSystem`** (`com.globalmentor:hadoop-bare-naked-local-fs:0.1.0`) + **`LocalLogStore`** and auto-detects a portable JDK at `~/.jdks/temurin-17`.

### 1. Install Locally

```bash
# Using uv (recommended) or python -m venv
uv venv --python 3.11 .venv

# Activate:
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux / macOS:      source .venv/bin/activate

pip install -e ".[dev]"
```

### 2. Run the End-to-End Two-Batch Demo

Runs **Phase 1** (`batch_01` CSV/JSONL + built-in paginated REST API with simulated `429`/`503` retries) followed by **Phase 2** (`batch_02` incremental late upserts + new evolved columns `carrier_scac`, `temp_controlled`, `water_intensity_m3_per_mt`) and **Phase 3** (Delta Time Travel `v0` vs `v1` + `_delta_log` inspection):

```bash
lakehouse demo --clean
```

### 3. Run Individual Layers or Pipelines

```bash
# Run all configured pipelines end-to-end with the built-in mock REST API
lakehouse run --use-mock-api

# Run only Bronze + Silver for a single pipeline
lakehouse run --layers bronze,silver --pipelines plant_shipments

# Inspect Delta transaction log commits & history
lakehouse inspect silver plant_shipments
lakehouse history silver plant_shipments --limit 10
```

### 4. Deploy to Databricks

> Not yet run on a live workspace. The settings below follow the Databricks documentation.

1. In [`databricks/job_workflow.json`](databricks/job_workflow.json), check these values:
   - `git_source.git_url`: points at this repository; change it if you work from a fork (the job checks out the `main` branch).
   - `LAKEHOUSE_STORAGE_ROOT`: a cloud path the cluster can write to, e.g. `abfss://lakehouse@<account>.dfs.core.windows.net/medallion`. Git-sourced jobs cannot write inside the repository folder.
   - `node_type_id`: `Standard_DS3_v2` is an Azure type; change it on AWS or GCP.
2. Create the job: `databricks jobs create --json @databricks/job_workflow.json`.
3. The 4-task DAG executes:
   `01_bronze_ingestion_nb` → `02_silver_transformation_nb` → `03_gold_analytics_nb` → `04_delta_maintenance_nb`.
4. The job serves the sample supplier data from the built-in mock API. For a real API, set the `use_mock_api` job parameter to `false` and set `SUPPLIER_API_URL` (and `SUPPLIER_API_TOKEN`) on the cluster.

The job uses Databricks Runtime 16.4 LTS, which includes Pydantic 2; 15.4 LTS ships Pydantic 1 and will not work without an extra library.

---

## Verified Two-Batch Pipeline Run Summary

Observed from local PySpark `3.5.10` + Delta Lake `3.3.3` execution across the 4 configured pipelines:

```text
Phase 1 — Initial Batch Load (batch_01 + Paginated REST API with 429/503 retries)
  [Bronze]
    plants_ref                OK   read=6   written=6   files=1
    supplier_compliance_api   OK   read=16  written=16  pages=4  retries=2  (recovered HTTP 429 & 503)
    plant_shipments           OK   read=22  written=22  files=1
    plant_telemetry           OK   read=17  written=17  files=1
  [Silver]
    plants_ref                OK   read=6   dedup=0  valid=6   quarantine=0  pass=100.00%
    supplier_compliance_api   OK   read=16  dedup=1  valid=14  quarantine=1  pass=93.33%
    plant_shipments           OK   read=22  dedup=2  valid=16  quarantine=4  pass=80.00%
    plant_telemetry           OK   read=17  dedup=1  valid=13  quarantine=3  pass=81.25%

Phase 2 — Incremental Batch Arrival (batch_02 — late upserts + schema evolution)
  [Bronze]
    plants_ref                SKIPPED (no new files; 1 already tracked in ops/pipeline_ingested_files)
    supplier_compliance_api   OK   read=16  written=16  pages=4  retries=0
    plant_shipments           OK   read=10  written=10  files=1  (mergeSchema added carrier_scac, temp_controlled)
    plant_telemetry           OK   read=8   written=8   files=1  (mergeSchema added water_intensity_m3_per_mt)
  [Silver]
    plants_ref                SKIPPED (no incremental Bronze rows since watermark)
    supplier_compliance_api   OK   read=16  dedup=1  valid=14  quarantine=1  pass=93.33% (idempotent MERGE)
    plant_shipments           OK   read=10  dedup=1  valid=8   quarantine=1  pass=88.89% evolved=['carrier_scac', 'temp_controlled']
    plant_telemetry           OK   read=8   dedup=0  valid=7   quarantine=1  pass=87.50% evolved=['water_intensity_m3_per_mt']

Phase 3 — Gold Star Schema & KPIs (Delta OPTIMIZE ZORDER BY)
    dim_date                             365 rows  (OPTIMIZED, ZORDER BY date_key)
    dim_plant                              6 rows  (OPTIMIZED, ZORDER BY plant_id)
    dim_supplier                          14 rows  (OPTIMIZED, ZORDER BY supplier_id)
    fact_shipments                        22 rows  (OPTIMIZED, ZORDER BY plant_id, ship_date_key)
    fact_plant_emissions                  19 rows  (OPTIMIZED, ZORDER BY plant_id, reading_date_key)
    kpi_supply_chain_monthly              18 rows  (OPTIMIZED, ZORDER BY year_month, region)
    kpi_plant_sustainability_quarterly     6 rows  (OPTIMIZED, ZORDER BY fiscal_quarter, region)

Delta Time Travel Check (silver/plant_shipments):
    versionAsOf=0 -> 16 rows, SHP-1003 delivery_status='IN_TRANSIT', no carrier_scac column
    versionAsOf=1 -> 22 rows, SHP-1003 delivery_status='DELIVERED',  evolved=['carrier_scac', 'temp_controlled']
```

Sample live Gold KPI output (`gold/kpi_plant_sustainability_quarterly`):

```text
+--------------+-------------+---------+--------------------------+--------------+-------------------+----------------+--------------------+--------------------+-------------+-------------------------------+---------------------------+-----------------------+
|fiscal_quarter|region       |plant_id |plant_name                |total_readings|total_production_mt|total_energy_mwh|total_scope1_co2e_mt|total_scope2_co2e_mt|total_co2e_mt|emissions_intensity_co2e_per_mt|energy_intensity_mwh_per_mt|calibrated_readings_pct|
+--------------+-------------+---------+--------------------------+--------------+-------------------+----------------+--------------------+--------------------+-------------+-------------------------------+---------------------------+-----------------------+
|2026-Q1       |APAC         |PLT-AP-01|East China Polymers Site  |3             |7405.0             |9140.8          |3746.5              |2681.7              |6428.2       |0.8681                         |1.2344                     |100.00                 |
|2026-Q1       |APAC         |PLT-AP-02|West India Packaging Hub  |3             |2185.0             |2453.5          |778.4               |686.9               |1465.3       |0.6706                         |1.1229                     |100.00                 |
|2026-Q1       |EMEA         |PLT-EU-01|Benelux Olefins Complex   |3             |9080.0             |11345.5         |4141.4              |1815.3              |5956.7       |0.656                          |1.2495                     |100.00                 |
|2026-Q1       |EMEA         |PLT-EU-02|North Sea Coatings Plant  |3             |2645.0             |2843.5          |625.1               |540.3               |1165.4       |0.4406                         |1.075                      |100.00                 |
|2026-Q1       |North America|PLT-NA-01|Gulf Coast Integrated Site|4             |11380.0            |14285.5         |5377.6              |2896.1              |8273.7       |0.727                          |1.2553                     |100.00                 |
|2026-Q1       |North America|PLT-NA-02|Great Lakes Specialty Hub |3             |3935.0             |4245.7          |1183.3              |891.1               |2074.4       |0.5272                         |1.079                      |100.00                 |
+--------------+-------------+---------+--------------------------+--------------+-------------------+----------------+--------------------+--------------------+-------------+-------------------------------+---------------------------+-----------------------+
```

---

## Testing & CI/CD

Run linting and the full test suite (28 tests, 8 of which run against a real local PySpark + Delta Lake session):

```bash
ruff check src tests
pytest -v --cov=lakehouse --cov-report=term-missing
```

| Test Module | What It Verifies |
| :--- | :--- |
| [`tests/test_config.py`](tests/test_config.py) | JSON loading, `${VAR:-default}` expansion, duplicate pipeline rejection, all 7 DQ rule schema constraints, SQL identifier safety |
| [`tests/test_rest_api.py`](tests/test_rest_api.py) | Page & cursor pagination, Bearer auth, `Retry-After` on `429`, exponential backoff on `503`/timeouts, retry exhaustion, live `MockSupplierApiServer` fault recovery |
| [`tests/test_quality.py`](tests/test_quality.py) | All 7 DQ rule types, multi-rule failure tagging on a single row, quarantine metadata columns, pass-rate math |
| [`tests/test_bronze.py`](tests/test_bronze.py) | Batch CSV ingestion, metadata enrichment, file-ledger idempotency on reruns, no duplicates after a crash mid-load, Bronze `mergeSchema`, API record parsing |
| [`tests/test_silver.py`](tests/test_silver.py) | Window deduplication (latest watermark wins, null PK preserved for DQ), JSON flattening, `MERGE INTO` upserts, full-refresh idempotency, late older records ignored, `autoMerge` schema evolution, quarantine routing |
| [`tests/test_gold.py`](tests/test_gold.py) | Star-schema dims/facts, SQL KPI reconciliation against fact totals, `OPTIMIZE ZORDER BY`, rerun idempotency, calendar range across years |
| [`tests/test_pipeline_e2e.py`](tests/test_pipeline_e2e.py) | Full 2-batch incremental E2E across all 4 pipelines + REST API retries + Time Travel (`v0` vs `v1`) + `_delta_log` inspection + `VACUUM` + `ops/` audit & DQ summary tables |
| [`tests/test_databricks_artifacts.py`](tests/test_databricks_artifacts.py) | Static checks only: `databricks/job_workflow.json` DAG dependencies and Git source, `# Databricks notebook source` headers, and Gold SQL files |

GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs `ruff`, config/workflow validation, and the complete `pytest` suite with coverage on every push and pull request using Python 3.11 + Temurin JDK 17.

---

## Project Structure

```text
raw-to-ready/
├── .github/workflows/ci.yml              # CI pipeline: ruff + config check + pytest (Java 17)
├── configs/pipelines.json                # Declarative metadata for all 4 pipelines & 6 Gold SQL models
├── data/sample/                          # Batch 1 & Batch 2 CSV/JSONL files + Mock REST API fixture
├── databricks/
│   ├── 01_bronze_ingestion_nb.py         # Databricks notebook entrypoints (# Databricks notebook source)
│   ├── 02_silver_transformation_nb.py
│   ├── 03_gold_analytics_nb.py
│   ├── 04_delta_maintenance_nb.py
│   └── job_workflow.json                 # Databricks Multi-Task Job DAG
├── sql/gold/                             # Reusable Spark SQL star-schema & KPI models
├── src/lakehouse/
│   ├── cli.py                            # CLI: run, demo, inspect, history
│   ├── config.py                         # Pydantic v2 config schema & env expansion
│   ├── spark.py                          # Databricks / local Delta SparkSession builder
│   ├── state.py                          # Delta-backed watermarks, file ledger, audit & DQ summary
│   ├── maintenance.py                    # OPTIMIZE, ZORDER, VACUUM, DESCRIBE HISTORY, Time Travel
│   ├── pipeline.py                       # End-to-end orchestrator
│   ├── sources/                          # Paginated REST API extractor + local mock server
│   ├── quality/                          # Config-driven PySpark DQ Validation Engine
│   └── layers/                           # Bronze, Silver, Gold processors
└── tests/                                # 28 unit & real PySpark/Delta Lake integration tests
```

---

## Design Notes: Delta Lake Internals

1. **How `_delta_log` delivers ACID transactions on object storage:**
   Every write (`WRITE`, `MERGE`, `OPTIMIZE`) atomically writes an ordered JSON commit file (`_delta_log/00000000000000000000.json`, `00000000000000000001.json`, …) recording `add` / `remove` Parquet file actions, `metaData` schema changes, and `commitInfo`. Every 10 commits, Delta writes a Parquet checkpoint so readers reconstruct table state without replaying every JSON file. Optimistic concurrency control prevents corrupt partial writes.
2. **Why Bronze file-ledger + Silver window dedup + `MERGE INTO` guarantees idempotency:**
   - **Bronze** is an immutable raw arrival log. Tracking ingested files in `ops/pipeline_ingested_files` prevents duplicate file loads on reruns while keeping full raw replayability. Each file append also carries a Delta transaction ID (`txnAppId`/`txnVersion`), so a crash between the append and the ledger write cannot duplicate rows. Reloading a file on purpose therefore means giving it a new name. API pulls have no file identity, so each run appends a new raw snapshot and Silver deduplicates it.
   - **Silver** filters incrementally by `_ingested_at > last_watermark` (so a bad source timestamp like `2099-01-01` cannot stall the cursor), deduplicates within each batch via `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY <watermark> DESC, _ingested_at DESC)`, and executes a `DeltaTable.merge()` that updates a matched key only when the incoming watermark is the same or newer. Replaying a batch creates no duplicate rows, and an older record arriving late cannot overwrite a newer one. Because a bogus future timestamp would then block later updates, every source has an `updated_at_not_future` rule that quarantines it.
3. **How Schema Evolution (`mergeSchema` & `autoMerge`) works safely:**
   When `batch_02_shipments.csv` introduces `carrier_scac` and `temp_controlled`, Bronze appends with `.option("mergeSchema", "true")` and Silver merges with `spark.databricks.delta.schema.autoMerge.enabled=true`. Delta records the updated schema in a `_delta_log` `metaData` action and returns `NULL` for those columns on historical rows—no table rewrite needed. Pipelines can disable `schema_evolution: false` per source to enforce strict contracts.
4. **Why Quarantine Beats Pipeline Failure for Data Quality:**
   Hard-failing a nightly pipeline over 1 malformed row stalls every downstream dashboard. Instead, [`validate_dataframe()`](src/lakehouse/quality/validator.py) evaluates all rules in a single pass, tags each failing row with `_dq_failed_rules` (array) and `_dq_errors`, routes bad records to `<silver_table>_quarantine`, logs pass-rate metrics to `ops/dq_metrics_summary`, and lets clean records flow to Silver and Gold.
5. **Time Travel, `OPTIMIZE ZORDER BY`, and `VACUUM`:**
   Because Delta never overwrites existing Parquet files in-place during `MERGE`, reading `.option("versionAsOf", 0)` reconstructs the exact pre-merge snapshot (great for auditing, rollbacks, and ML reproducibility). Periodically running `OPTIMIZE ... ZORDER BY` compacts small files and co-locates filter columns for Parquet min/max data skipping, while `VACUUM` cleans up files older than the retention window (default 168h / 7 days) so active readers and recent Time Travel queries remain intact.

---

## License

MIT — see [LICENSE](LICENSE).
