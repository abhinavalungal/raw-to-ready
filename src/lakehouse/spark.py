"""SparkSession builder supporting local Delta Lake, Windows BareLocalFileSystem, and Databricks."""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

BARE_FS_PACKAGE = "com.globalmentor:hadoop-bare-naked-local-fs:0.1.0"
BARE_FS_CLASS = "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem"
DELTA_LOCAL_LOG_STORE = "org.apache.spark.sql.delta.storage.LocalLogStore"

# Maven Central coordinates cached locally on Windows so SparkSubmit never calls winutils chmod via addFile().
_WINDOWS_REQUIRED_JARS = (
    (
        "io.delta_delta-spark_2.12-3.3.3.jar",
        "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.3.3/delta-spark_2.12-3.3.3.jar",
    ),
    (
        "io.delta_delta-storage-3.3.3.jar",
        "https://repo1.maven.org/maven2/io/delta/delta-storage/3.3.3/delta-storage-3.3.3.jar",
    ),
    (
        "org.antlr_antlr4-runtime-4.9.3.jar",
        "https://repo1.maven.org/maven2/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar",
    ),
    (
        "com.globalmentor_hadoop-bare-naked-local-fs-0.1.0.jar",
        "https://repo1.maven.org/maven2/com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/hadoop-bare-naked-local-fs-0.1.0.jar",
    ),
)


def is_databricks_runtime() -> bool:
    """Return True when executing inside a Databricks cluster/runtime."""
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _configure_local_java_and_python() -> None:
    """Ensure PySpark picks up the active venv interpreter and portable JDK 17 if present."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    if os.name == "nt" and not os.environ.get("JAVA_TOOL_OPTIONS"):
        # Use the OS-managed Windows root certificate store for JVM TLS verification.
        os.environ["JAVA_TOOL_OPTIONS"] = "-Djavax.net.ssl.trustStoreType=Windows-ROOT"

    if not os.environ.get("JAVA_HOME"):
        candidate_jdks = [
            Path.home() / ".jdks" / "temurin-17",
            Path.home() / ".jdks" / "jdk-17",
        ]
        for jdk in candidate_jdks:
            java_bin = jdk / "bin" / ("java.exe" if os.name == "nt" else "java")
            if java_bin.exists():
                os.environ["JAVA_HOME"] = str(jdk)
                os.environ["PATH"] = f"{jdk / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}"
                logger.info("Auto-detected local JDK at %s", jdk)
                break


def _should_use_bare_fs() -> bool:
    mode = os.environ.get("LAKEHOUSE_USE_BARE_FS", "auto").strip().lower()
    if mode in ("1", "true", "yes"):
        return True
    if mode in ("0", "false", "no"):
        return False
    # Auto: enable only on Windows when no HADOOP_HOME / winutils installation is configured.
    return os.name == "nt" and not os.environ.get("HADOOP_HOME")


def _ensure_windows_local_jars() -> list[Path]:
    """Ensure Delta Lake and BareLocalFileSystem JARs exist locally for classpath loading."""
    import requests

    jars_dir = Path(os.environ.get("LAKEHOUSE_JARS_DIR", str(Path.home() / ".ivy2" / "jars")))
    jars_dir.mkdir(parents=True, exist_ok=True)
    resolved: list[Path] = []
    for filename, url in _WINDOWS_REQUIRED_JARS:
        target = jars_dir / filename
        if not target.exists():
            logger.info("Downloading Maven JAR %s -> %s", filename, target)
            with requests.get(url, stream=True, timeout=60) as resp:
                resp.raise_for_status()
                with target.open("wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1024 * 256):
                        if chunk:
                            fh.write(chunk)
        resolved.append(target)
    return resolved


def build_spark_session(
    app_name: str = "ConfigurationDrivenMedallionLakehouse",
    master: str = "local[*]",
    auto_merge_schema: bool = True,
    shuffle_partitions: int = 4,
) -> SparkSession:
    """Return an active Databricks SparkSession or create a local Delta-enabled SparkSession."""
    if is_databricks_runtime():
        active = SparkSession.getActiveSession()
        if active is not None:
            active.conf.set(
                "spark.databricks.delta.schema.autoMerge.enabled",
                str(auto_merge_schema).lower(),
            )
            return active

    _configure_local_java_and_python()

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.databricks.delta.schema.autoMerge.enabled",
            str(auto_merge_schema).lower(),
        )
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", str(shuffle_partitions))
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if _should_use_bare_fs():
        logger.info("Windows without HADOOP_HOME detected; using BareLocalFileSystem + LocalLogStore.")
        jar_paths = _ensure_windows_local_jars()
        classpath = os.pathsep.join(str(p) for p in jar_paths)
        builder = (
            builder.config("spark.driver.extraClassPath", classpath)
            .config("spark.executor.extraClassPath", classpath)
            .config("spark.delta.logStore.class", DELTA_LOCAL_LOG_STORE)
            .config("spark.databricks.delta.writeChecksumFile.enabled", "false")
            .config("spark.hadoop.fs.file.impl", BARE_FS_CLASS)
            .config("spark.hadoop.fs.AbstractFileSystem.file.impl", "org.apache.hadoop.fs.local.LocalFs")
        )
        spark = builder.getOrCreate()
    else:
        spark = configure_spark_with_delta_pip(builder).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark
