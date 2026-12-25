"""Static checks ensuring Databricks workflows, notebooks, and Gold SQL files stay valid."""

from __future__ import annotations

import json
from pathlib import Path

from lakehouse.config import load_config


def test_databricks_job_workflow_and_notebooks(repo_root: Path) -> None:
    workflow_path = repo_root / "databricks" / "job_workflow.json"
    workflow = json.loads(workflow_path.read_text(encoding="utf-8"))
    tasks = workflow["tasks"]
    task_keys = {t["task_key"] for t in tasks}
    assert task_keys == {
        "bronze_ingestion",
        "silver_transformation",
        "gold_analytics",
        "delta_maintenance",
    }

    # Relative notebook paths are only valid with git_source, and notebooks start inside databricks/.
    assert workflow["git_source"]["git_url"]
    assert {p["name"]: p["default"] for p in workflow["parameters"]}["repo_root"] == ".."

    for task in tasks:
        for dep in task.get("depends_on", []):
            assert dep["task_key"] in task_keys
        nb_rel = task["notebook_task"]["notebook_path"] + ".py"
        nb_path = repo_root / nb_rel
        assert nb_path.exists(), f"Missing Databricks notebook: {nb_path}"
        first_line = nb_path.read_text(encoding="utf-8").splitlines()[0]
        assert first_line == "# Databricks notebook source"


def test_all_gold_sql_files_exist(repo_root: Path) -> None:
    cfg = load_config(repo_root / "configs" / "pipelines.json")
    for model in cfg.gold_models:
        sql_path = repo_root / model.sql_file
        assert sql_path.exists(), f"Missing Gold SQL file: {sql_path}"
        content = sql_path.read_text(encoding="utf-8").strip()
        assert "SELECT" in content.upper()
