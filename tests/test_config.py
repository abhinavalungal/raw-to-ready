"""Unit tests for JSON pipeline configuration loading and Pydantic validation."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from lakehouse.config import DQRuleConfig, expand_env_vars, load_config


def test_load_default_pipelines_config(repo_root: Path) -> None:
    cfg = load_config(repo_root / "configs" / "pipelines.json")
    assert cfg.lakehouse.name == "maritime_emissions"
    assert len(cfg.pipelines) == 4
    names = {p.name for p in cfg.pipelines}
    assert names == {
        "vessels",
        "client_a_voyages",
        "client_b_voyages",
        "verifications",
    }
    assert len(cfg.gold_models) == 5
    # Both clients feed one table and are held to the same checks.
    a, b = cfg.get_pipeline("client_a_voyages"), cfg.get_pipeline("client_b_voyages")
    assert (a.silver_table, a.primary_keys, a.dq_rules) == (b.silver_table, b.primary_keys, b.dq_rules)
    api_cfg = cfg.get_pipeline("verifications")
    assert api_cfg.source_type == "rest_api"


def test_expand_env_vars_default_and_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TEST_API_ENDPOINT", raising=False)
    assert expand_env_vars("${TEST_API_ENDPOINT:-http://localhost:9000}") == "http://localhost:9000"

    monkeypatch.setenv("TEST_API_ENDPOINT", "https://api.example.com")
    assert expand_env_vars("${TEST_API_ENDPOINT:-http://localhost:9000}") == "https://api.example.com"

    monkeypatch.delenv("MISSING_REQUIRED_VAR", raising=False)
    with pytest.raises(ValueError, match="MISSING_REQUIRED_VAR"):
        expand_env_vars("${MISSING_REQUIRED_VAR}")


def test_config_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_config(tmp_path / "does_not_exist.json")


def test_duplicate_pipeline_names_rejected(tmp_path: Path) -> None:
    bad_cfg = {
        "lakehouse": {"name": "test_lh"},
        "pipelines": [
            {
                "name": "dup_pipe",
                "source_type": "batch_csv",
                "source": {"path": "data/a"},
                "bronze_table": "a",
                "silver_table": "a",
                "primary_keys": ["id"],
            },
            {
                "name": "dup_pipe",
                "source_type": "batch_csv",
                "source": {"path": "data/b"},
                "bronze_table": "b",
                "silver_table": "b",
                "primary_keys": ["id"],
            },
        ],
    }
    cfg_file = tmp_path / "bad.json"
    cfg_file.write_text(json.dumps(bad_cfg), encoding="utf-8")
    with pytest.raises(ValidationError, match="Duplicate pipeline names"):
        load_config(cfg_file)


@pytest.mark.parametrize(
    "rule_payload,match_msg",
    [
        ({"name": "r1", "type": "range", "column": "qty"}, "requires 'min' and/or 'max'"),
        ({"name": "r2", "type": "range", "column": "qty", "min": 10, "max": 2}, "min > max"),
        ({"name": "r3", "type": "regex", "column": "code"}, "requires 'pattern'"),
        ({"name": "r4", "type": "allowed_values", "column": "status", "values": []}, "non-empty 'values'"),
        ({"name": "r5", "type": "type_check", "column": "dt", "target_type": "invalid_type"}, "invalid target_type"),
        ({"name": "r6", "type": "freshness", "column": "ts"}, "max_future_hours"),
        ({"name": "r7", "type": "unique"}, "requires 'column' or 'columns'"),
        ({"name": "r8", "type": "not_null"}, "requires 'column'"),
    ],
)
def test_invalid_dq_rules_rejected(rule_payload: dict, match_msg: str) -> None:
    with pytest.raises(ValidationError, match=match_msg):
        DQRuleConfig.model_validate(rule_payload)


def test_invalid_table_identifier_and_api_url(tmp_path: Path) -> None:
    bad_cfg = {
        "lakehouse": {"name": "test_lh"},
        "pipelines": [
            {
                "name": "bad-name;drop",
                "source_type": "rest_api",
                "source": {"url": "ftp://invalid.example.com"},
                "bronze_table": "tbl",
                "silver_table": "tbl",
                "primary_keys": ["id"],
            }
        ],
    }
    cfg_file = tmp_path / "bad_ident.json"
    cfg_file.write_text(json.dumps(bad_cfg), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_config(cfg_file)
