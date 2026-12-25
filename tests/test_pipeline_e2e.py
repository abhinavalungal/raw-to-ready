"""Full two-batch end-to-end Lakehouse test covering Time Travel, _delta_log, retries, and audit tables."""

from __future__ import annotations

import shutil
from collections import Counter
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import load_config
from lakehouse.dashboard import collect_dashboard_data, render_dashboard
from lakehouse.maintenance import (
    get_table_history,
    inspect_delta_log,
    read_time_travel,
    vacuum_table,
)
from lakehouse.pipeline import run_lakehouse_pipeline
from lakehouse.sources.mock_api import MockVerifierApiServer


@pytest.mark.spark
def test_e2e_two_batch_incremental_time_travel_and_audit(
    spark: SparkSession,
    repo_root: Path,
    tmp_path: Path,
) -> None:
    cfg = load_config(repo_root / "configs" / "pipelines.json")
    cfg.lakehouse.storage_root = str(tmp_path / "lake")

    staging = tmp_path / "staging"
    for name, fname in (
        ("vessels", "batch_01_vessels.csv"),
        ("client_a_voyages", "batch_01_voyages.csv"),
        ("client_b_voyages", "batch_01_voyages.jsonl"),
    ):
        dst = staging / name
        dst.mkdir(parents=True)
        shutil.copy2(repo_root / "data" / "sample" / name / fname, dst / fname)
        p = cfg.get_pipeline(name)
        p.source = p.source.model_copy(update={"path": str(dst)})

    fixture = repo_root / "data" / "sample" / "mock_api" / "verifications.json"
    with MockVerifierApiServer.from_json_file(fixture, inject_transient_faults=True) as server:
        # Phase 1: Initial load (batch 01 + paginated REST API with 429/503 retries)
        r1 = run_lakehouse_pipeline(
            spark,
            cfg,
            base_dir=repo_root,
            api_url_overrides={"verifications": server.url},
            optimize_gold=False,
        )
        api_bronze = next(b for b in r1.bronze_results if b.pipeline_name == "verifications")
        assert api_bronze.api_pages_fetched == 4
        assert api_bronze.api_retries == 2
        assert api_bronze.records_written == 16

        s1 = {s.pipeline_name: s for s in r1.silver_results}
        a1, b1 = s1["client_a_voyages"], s1["client_b_voyages"]
        assert (a1.records_valid, a1.records_deduplicated, a1.records_quarantined) == (7, 2, 4)
        assert (b1.records_valid, b1.records_deduplicated, b1.records_quarantined) == (7, 1, 2)
        assert b1.watermark_value == "2026-02-27T08:00:00Z"  # read from Client B's own LastModified column

        review_path = cfg.lakehouse.table_path("gold", "report_voyages_to_review", repo_root)
        slipped_decimal = "imo_number = '9900129' AND voyage_no = '002'"
        assert spark.read.format("delta").load(review_path).filter(slipped_decimal).count() == 1

        # Phase 2: Incremental load (batch 02 — corrections + new evolved columns)
        for name, fname in (
            ("client_a_voyages", "batch_02_voyages.csv"),
            ("client_b_voyages", "batch_02_voyages.jsonl"),
        ):
            shutil.copy2(repo_root / "data" / "sample" / name / fname, staging / name / fname)
        r2 = run_lakehouse_pipeline(
            spark,
            cfg,
            base_dir=repo_root,
            api_url_overrides={"verifications": server.url},
        )

    s2 = {s.pipeline_name: s for s in r2.silver_results}
    assert s2["client_a_voyages"].evolved_columns == ["shore_power_mwh"]
    assert s2["client_a_voyages"].records_quarantined == 1  # voyage 904 is dated 2099
    assert s2["client_b_voyages"].evolved_columns == ["wind_assist_hours"]
    assert s2["client_b_voyages"].records_quarantined == 1  # no voyage number

    # Each client's merge is one version of silver/voyages: 0 and 1 from batch 1, 2 and 3 from batch 2.
    voyages_path = cfg.lakehouse.table_path("silver", "voyages", repo_root)
    before = read_time_travel(spark, voyages_path, version=1)
    after = read_time_travel(spark, voyages_path, version=3)
    assert before.count() == 14
    assert after.count() == 20  # 6 new voyages; the other rows were corrections or an outdated version
    assert {"shore_power_mwh", "wind_assist_hours"} == set(after.columns) - set(before.columns)

    # The corrected decimal point replaces the old figure and clears the voyage from the review list.
    assert before.filter(slipped_decimal).first()["hfo_t"] == 524.0
    assert after.filter(slipped_decimal).first()["hfo_t"] == 52.4
    assert spark.read.format("delta").load(review_path).filter(slipped_decimal).count() == 0

    # An older version that arrived late did not replace the completed voyage.
    late = after.filter("imo_number = '9900131' AND voyage_no = '003'").first()
    assert (late["voyage_status"], late["hfo_t"]) == ("COMPLETED", 35.9)

    # Verify Delta transaction log, history, and vacuum
    history = get_table_history(spark, voyages_path)
    assert len(history) >= 2
    assert history[0]["operation"] == "MERGE"
    log_info = inspect_delta_log(voyages_path)
    assert log_info["num_commits"] >= 2
    assert log_info["commits"][0]["commit"] == "00000000000000000000.json"
    vacuum_table(spark, voyages_path, retention_hours=0.0)

    # Verify ops audit and DQ summary Delta tables were populated
    audit_df = spark.read.format("delta").load(cfg.lakehouse.table_path("ops", "pipeline_run_audit", repo_root))
    dq_df = spark.read.format("delta").load(cfg.lakehouse.table_path("ops", "dq_metrics_summary", repo_root))
    assert audit_df.count() >= 14
    assert dq_df.filter("pipeline_name = 'client_a_voyages'").count() == 2

    # The dashboard counts every row once and agrees with the reports.
    page = collect_dashboard_data(spark, cfg, repo_root)
    totals = {k: sum(s[k] for s in page["sources"]) for k in ("read", "accepted", "repeats", "rejected")}
    assert totals == {"read": 72, "accepted": 57, "repeats": 5, "rejected": 10}
    assert page["loads"] == 2
    assert page["rows_in"] == {"voyages": 20, "verifications": 14, "vessels": 6}
    assert Counter(v["status"] for v in page["voyages"]) == {"ok": 11, "wait": 6, "bad": 3}
    fact = spark.read.format("delta").load(cfg.lakehouse.table_path("gold", "fact_voyages", repo_root))
    assert sum(v["reported_co2_t"] for v in page["voyages"]) == pytest.approx(fact.agg({"reported_co2_t": "sum"}).first()[0])
    client_b = next(s for s in page["sources"] if s["label"] == "Client B")
    assert {"name": "Route.From", "value": "Ras Tanura", "shared": "departure_port"} in client_b["fields"]
    assert client_b["new_columns"] == ["wind_assist_hours"]
    assert "Ras Tanura" in render_dashboard(page)
