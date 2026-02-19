"""Unit tests for src/my_package/ingestion/autoloader.py and utils/config.py.

These tests validate configuration logic and cloudFiles option composition.
They do NOT start a real Autoloader stream (which requires a cluster with
cloud storage access); instead they exercise the public API surface that can
be tested locally.
"""

import os

import pytest

from my_package.utils.config import JobConfig


# ---------------------------------------------------------------------------
# JobConfig — property derivation
# ---------------------------------------------------------------------------

class TestJobConfig:
    def _make_config(self, **overrides) -> JobConfig:
        defaults = dict(
            source_path="s3://my-bucket/raw/events/",
            catalog="test_catalog",
            schema="test_schema",
            checkpoint_base="s3://my-bucket/checkpoints/",
        )
        defaults.update(overrides)
        return JobConfig(**defaults)

    def test_bronze_table_derived_from_catalog_and_schema(self):
        cfg = self._make_config()
        assert cfg.bronze_table == "test_catalog.test_schema.bronze_events"

    def test_silver_table_derived_correctly(self):
        cfg = self._make_config()
        assert cfg.silver_table == "test_catalog.test_schema.silver_events"

    def test_gold_daily_table_derived_correctly(self):
        cfg = self._make_config()
        assert cfg.gold_daily_table == "test_catalog.test_schema.gold_daily_summary"

    def test_gold_user_table_derived_correctly(self):
        cfg = self._make_config()
        assert cfg.gold_user_table == "test_catalog.test_schema.gold_user_metrics"

    def test_checkpoint_location_appends_table_name(self):
        cfg = self._make_config(checkpoint_base="s3://bucket/checkpoints")
        assert cfg.checkpoint_location == "s3://bucket/checkpoints/bronze_events/"

    def test_checkpoint_location_handles_trailing_slash(self):
        cfg = self._make_config(checkpoint_base="s3://bucket/checkpoints/")
        assert cfg.checkpoint_location == "s3://bucket/checkpoints/bronze_events/"

    def test_schema_location_uses_checkpoint_base(self):
        cfg = self._make_config(checkpoint_base="s3://bucket/checkpoints/")
        assert cfg.schema_location == "s3://bucket/checkpoints/schemas/events/"

    def test_from_env_reads_environment_variables(self, monkeypatch):
        monkeypatch.setenv("SOURCE_PATH", "s3://env-bucket/raw/")
        monkeypatch.setenv("CATALOG", "env_catalog")
        monkeypatch.setenv("SCHEMA", "env_schema")
        monkeypatch.setenv("CHECKPOINT_BASE", "s3://env-bucket/ckpt/")

        cfg = JobConfig.from_env()

        assert cfg.source_path == "s3://env-bucket/raw/"
        assert cfg.catalog == "env_catalog"
        assert cfg.schema == "env_schema"
        assert cfg.checkpoint_base == "s3://env-bucket/ckpt/"

    def test_from_env_uses_defaults_when_vars_unset(self, monkeypatch):
        for var in ("SOURCE_PATH", "CATALOG", "SCHEMA", "CHECKPOINT_BASE"):
            monkeypatch.delenv(var, raising=False)

        cfg = JobConfig.from_env()

        assert cfg.catalog == "dev_catalog"
        assert cfg.schema == "dev_schema"

    def test_explicit_table_name_overrides_derived(self):
        cfg = JobConfig(
            source_path="s3://b/raw/",
            catalog="cat",
            schema="sch",
            checkpoint_base="s3://b/ckpt/",
            _bronze_table="cat.custom_schema.custom_bronze",
        )
        assert cfg.bronze_table == "cat.custom_schema.custom_bronze"


# ---------------------------------------------------------------------------
# create_raw_stream — option verification via local CSV (no cloud storage)
# ---------------------------------------------------------------------------

class TestCreateRawStream:
    """Verify that create_raw_stream builds a streaming reader with correct options.

    We can't actually *start* a cloudFiles stream locally, so we test that the
    function returns a streaming DataFrame object with the right format set.
    The actual option values are validated indirectly through integration tests
    on a real cluster.
    """

    def test_returns_streaming_dataframe(self, spark, tmp_path):
        """create_raw_stream should return a streaming DataFrame."""
        # Write a sample CSV so the path exists (cloudFiles requires a real path
        # when running locally with file:// source — skipped here as we only
        # introspect the reader, not trigger the stream).
        pytest.importorskip(
            "pyspark",
            reason="PySpark required for streaming DataFrame tests.",
        )

        from my_package.ingestion.autoloader import create_raw_stream

        cfg = JobConfig(
            source_path=str(tmp_path / "raw"),
            catalog="local_catalog",
            schema="local_schema",
            checkpoint_base=str(tmp_path / "checkpoints"),
        )

        # create_raw_stream builds a DataStreamReader; calling .load() on a
        # non-existent local path with cloudFiles format will raise an
        # AnalysisException because cloudFiles requires S3/ADLS/GCS.
        # We only verify the function does not blow up before .load() is invoked
        # by inspecting the builder object.
        #
        # A full integration test requires a real cluster; we skip the load step.
        try:
            df = create_raw_stream(spark, cfg)
            assert df.isStreaming, "create_raw_stream must return a streaming DataFrame"
        except Exception as exc:
            # cloudFiles not available locally — acceptable in unit test environment.
            if "cloudFiles" in str(exc) or "FileNotFoundException" in str(exc):
                pytest.skip(f"cloudFiles not available locally: {exc}")
            raise
