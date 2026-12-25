"""Pydantic configuration models and JSON loader for metadata-driven pipelines."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")
_IDENT_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

ALLOWED_CAST_TYPES = {
    "string",
    "int",
    "bigint",
    "long",
    "double",
    "float",
    "boolean",
    "date",
    "timestamp",
}


def expand_env_vars(value: Any) -> Any:
    """Recursively expand `${VAR:-default}` placeholders in JSON structures."""
    if isinstance(value, str):
        def _replace(match: re.Match[str]) -> str:
            var_name, default = match.group(1), match.group(2)
            env_val = os.environ.get(var_name)
            if env_val is not None and env_val != "":
                return env_val
            if default is not None:
                return default
            raise ValueError(f"Required environment variable '{var_name}' is not set.")

        return _ENV_PATTERN.sub(_replace, value)
    if isinstance(value, dict):
        return {k: expand_env_vars(v) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env_vars(item) for item in value]
    return value


class DeltaOptions(BaseModel):
    merge_schema: bool = True
    auto_merge: bool = True
    optimize_on_gold: bool = True
    vacuum_retention_hours: int = Field(default=168, ge=0)


class LakehouseSettings(BaseModel):
    name: str = Field(min_length=1)
    version: str = "1.0.0"
    storage_root: str = "data/lakehouse"
    bronze_subdir: str = "bronze"
    silver_subdir: str = "silver"
    gold_subdir: str = "gold"
    ops_subdir: str = "ops"
    catalog: str | None = None
    schemas: dict[str, str] = Field(
        default_factory=lambda: {
            "bronze": "bronze",
            "silver": "silver",
            "gold": "gold",
            "ops": "ops",
        }
    )
    delta_options: DeltaOptions = Field(default_factory=DeltaOptions)

    def resolve_root(self, base_dir: Path | None = None) -> Path:
        root = Path(self.storage_root)
        if not root.is_absolute() and base_dir is not None:
            root = (base_dir / root).resolve()
        return root

    def table_path(self, layer: str, table_name: str, base_dir: Path | None = None) -> str:
        subdir_map = {
            "bronze": self.bronze_subdir,
            "silver": self.silver_subdir,
            "gold": self.gold_subdir,
            "ops": self.ops_subdir,
        }
        if layer not in subdir_map:
            raise ValueError(f"Unknown lakehouse layer: {layer!r}")
        if self.storage_root.startswith(("dbfs:/", "abfss://", "s3://", "s3a://", "gs://")):
            return f"{self.storage_root.rstrip('/')}/{subdir_map[layer]}/{table_name}"
        return str(self.resolve_root(base_dir) / subdir_map[layer] / table_name)

    def qualified_table_name(self, layer: str, table_name: str) -> str | None:
        if not self.catalog:
            return None
        schema = self.schemas.get(layer, layer)
        return f"{self.catalog}.{schema}.{table_name}"


class DQRuleConfig(BaseModel):
    name: str = Field(min_length=1)
    type: Literal[
        "not_null",
        "unique",
        "range",
        "regex",
        "allowed_values",
        "type_check",
        "freshness",
    ]
    column: str | None = None
    columns: list[str] | None = None
    min: float | None = None
    max: float | None = None
    pattern: str | None = None
    values: list[Any] | None = None
    target_type: str | None = None
    max_future_hours: float | None = None
    max_age_days: float | None = None
    treat_blank_as_null: bool = True

    @model_validator(mode="after")
    def validate_rule_params(self) -> DQRuleConfig:
        if self.type == "unique":
            cols = self.columns or ([self.column] if self.column else [])
            if not cols:
                raise ValueError(f"DQ rule '{self.name}' (unique) requires 'column' or 'columns'.")
            self.columns = cols
        elif not self.column:
            raise ValueError(f"DQ rule '{self.name}' ({self.type}) requires 'column'.")

        if self.type == "range":
            if self.min is None and self.max is None:
                raise ValueError(f"DQ rule '{self.name}' (range) requires 'min' and/or 'max'.")
            if self.min is not None and self.max is not None and self.min > self.max:
                raise ValueError(f"DQ rule '{self.name}' (range) has min > max.")
        elif self.type == "regex":
            if not self.pattern:
                raise ValueError(f"DQ rule '{self.name}' (regex) requires 'pattern'.")
            re.compile(self.pattern)
        elif self.type == "allowed_values":
            if not self.values:
                raise ValueError(f"DQ rule '{self.name}' (allowed_values) requires non-empty 'values'.")
        elif self.type == "type_check":
            if not self.target_type or self.target_type.lower() not in ALLOWED_CAST_TYPES:
                raise ValueError(
                    f"DQ rule '{self.name}' (type_check) has invalid target_type={self.target_type!r}."
                )
        elif self.type == "freshness" and self.max_future_hours is None and self.max_age_days is None:
            raise ValueError(
                f"DQ rule '{self.name}' (freshness) requires 'max_future_hours' and/or 'max_age_days'."
            )
        return self


class PaginationConfig(BaseModel):
    strategy: Literal["page", "cursor", "none"] = "page"
    page_param: str = "page"
    page_size_param: str = "page_size"
    cursor_param: str = "cursor"
    page_size: int = Field(default=50, ge=1, le=10000)
    start_page: int = Field(default=1, ge=0)
    has_more_key: str = "has_more"
    next_cursor_key: str = "next_cursor"
    max_pages: int = Field(default=100, ge=1)


class RetryConfig(BaseModel):
    max_retries: int = Field(default=3, ge=0, le=10)
    backoff_factor: float = Field(default=0.5, ge=0.0)
    timeout_seconds: float = Field(default=30.0, gt=0.0)
    retry_statuses: list[int] = Field(default_factory=lambda: [429, 500, 502, 503, 504])


class AuthConfig(BaseModel):
    type: Literal["none", "bearer", "bearer_optional", "api_key"] = "none"
    token_env: str | None = None
    header_name: str = "X-API-Key"


class FileSourceConfig(BaseModel):
    path: str = Field(min_length=1)
    pattern: str = "*"
    options: dict[str, str] = Field(default_factory=dict)


class RestApiSourceConfig(BaseModel):
    url: str = Field(min_length=1)
    method: Literal["GET", "POST"] = "GET"
    records_key: str | None = "data"
    headers: dict[str, str] = Field(default_factory=dict)
    query_params: dict[str, Any] = Field(default_factory=dict)
    auth: AuthConfig = Field(default_factory=AuthConfig)
    pagination: PaginationConfig = Field(default_factory=PaginationConfig)
    retry: RetryConfig = Field(default_factory=RetryConfig)

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")):
            raise ValueError(f"REST API source URL must start with http:// or https://, got {value!r}")
        return value


class PipelineConfig(BaseModel):
    name: str = Field(min_length=1)
    description: str = ""
    enabled: bool = True
    source_type: Literal["batch_csv", "batch_json", "rest_api"]
    source: FileSourceConfig | RestApiSourceConfig
    bronze_table: str
    silver_table: str
    primary_keys: list[str] = Field(min_length=1)
    watermark_column: str = "updated_at"
    partition_columns: list[str] = Field(default_factory=list)
    zorder_columns: list[str] = Field(default_factory=list)
    schema_evolution: bool = True
    # Shared column name -> the source's own name; use dots to reach nested fields.
    column_map: dict[str, str] = Field(default_factory=dict)
    schema_casts: dict[str, str] = Field(default_factory=dict)
    deduplicate_before_dq: bool = True
    dq_rules: list[DQRuleConfig] = Field(default_factory=list)

    @field_validator("name", "bronze_table", "silver_table")
    @classmethod
    def validate_identifier(cls, value: str) -> str:
        if not _IDENT_PATTERN.match(value):
            raise ValueError(f"Invalid SQL/table identifier: {value!r}")
        return value

    @model_validator(mode="before")
    @classmethod
    def parse_source_by_type(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        source_type = data.get("source_type")
        source = data.get("source")
        if isinstance(source, dict):
            updated = dict(data)
            if source_type in ("batch_csv", "batch_json"):
                updated["source"] = FileSourceConfig.model_validate(source)
            elif source_type == "rest_api":
                updated["source"] = RestApiSourceConfig.model_validate(source)
            return updated
        return data

    @model_validator(mode="after")
    def validate_pipeline(self) -> PipelineConfig:
        if self.source_type == "rest_api" and not isinstance(self.source, RestApiSourceConfig):
            raise ValueError(f"Pipeline '{self.name}' with source_type='rest_api' needs RestApiSourceConfig.")
        if self.source_type in ("batch_csv", "batch_json") and not isinstance(self.source, FileSourceConfig):
            raise ValueError(f"Pipeline '{self.name}' with source_type='{self.source_type}' needs FileSourceConfig.")
        for col, target_type in self.schema_casts.items():
            if target_type.lower() not in ALLOWED_CAST_TYPES:
                raise ValueError(f"Pipeline '{self.name}' schema_casts[{col!r}] has invalid type {target_type!r}.")
        dq_names = [r.name for r in self.dq_rules]
        if len(dq_names) != len(set(dq_names)):
            raise ValueError(f"Pipeline '{self.name}' contains duplicate DQ rule names.")
        return self


class GoldModelConfig(BaseModel):
    name: str
    sql_file: str
    zorder_columns: list[str] = Field(default_factory=list)
    partition_columns: list[str] = Field(default_factory=list)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if not _IDENT_PATTERN.match(value):
            raise ValueError(f"Invalid Gold model identifier: {value!r}")
        return value


class LakehouseConfig(BaseModel):
    lakehouse: LakehouseSettings
    pipelines: list[PipelineConfig] = Field(min_length=1)
    gold_models: list[GoldModelConfig] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_uniqueness(self) -> LakehouseConfig:
        names = [p.name for p in self.pipelines]
        if len(names) != len(set(names)):
            raise ValueError("Duplicate pipeline names detected in configuration.")
        gold_names = [g.name for g in self.gold_models]
        if len(gold_names) != len(set(gold_names)):
            raise ValueError("Duplicate gold model names detected in configuration.")
        return self

    def get_pipeline(self, name: str) -> PipelineConfig:
        for pipeline in self.pipelines:
            if pipeline.name == name:
                return pipeline
        raise KeyError(f"Pipeline '{name}' not found. Available: {[p.name for p in self.pipelines]}")


def load_config(config_path: str | Path = "configs/pipelines.json") -> LakehouseConfig:
    """Load, expand env vars, and validate the JSON pipeline configuration."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    raw_data = json.loads(path.read_text(encoding="utf-8"))
    expanded = expand_env_vars(raw_data)
    return LakehouseConfig.model_validate(expanded)
