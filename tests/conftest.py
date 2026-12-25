"""Shared pytest fixtures for real PySpark + Delta Lake integration tests."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.spark import build_spark_session

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = build_spark_session(
        app_name="MedallionLakehouseTests",
        master="local[2]",
        auto_merge_schema=True,
        shuffle_partitions=2,
    )
    yield session
    session.stop()
