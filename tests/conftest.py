"""Shared pytest fixtures for unit tests.

Provides a local SparkSession with Delta Lake extensions enabled so tests can
run without a Databricks cluster.
"""

import shutil

import pytest
from pyspark.sql import SparkSession


def _java_available() -> bool:
    """Return True if a functional JVM is reachable (required for PySpark).

    macOS ships a /usr/bin/java stub that exits non-zero and prints an install
    prompt — we must actually try to run it to distinguish stub from real JVM.
    """
    import subprocess

    if shutil.which("java") is None:
        return False
    try:
        result = subprocess.run(
            ["java", "-version"],
            capture_output=True,
            timeout=5,
        )
        return result.returncode == 0
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        return False


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Local SparkSession with Delta Lake support for unit tests.

    Scoped to the test session so the JVM is started only once, keeping the
    full test suite fast. Skipped automatically when Java is not installed.
    """
    if not _java_available():
        pytest.skip("Java not found — PySpark tests require a JVM. Install Java to run these tests.")

    session = (
        SparkSession.builder.master("local[2]")
        .appName("unit-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Disable noisy Delta Lake background threads in tests.
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()
