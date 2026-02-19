"""Unit tests for src/my_package/transformations/transforms.py.

All tests use a local SparkSession (provided by conftest.py) and
`spark.createDataFrame` — no cluster or Delta tables required.
"""

from datetime import datetime

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from my_package.transformations.transforms import (
    build_daily_summary,
    build_user_metrics,
    cast_and_clean,
    deduplicate_events,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_raw_df(spark: SparkSession, rows: list[dict]):
    """Create a raw bronze-like DataFrame from a list of dicts."""
    schema = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("amount", StringType(), True),
            StructField("event_ts", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("email", StringType(), True),
            StructField("_rescued_data", StringType(), True),
            StructField("_ingested_at", TimestampType(), True),
        ]
    )
    return spark.createDataFrame([Row(**r) for r in rows], schema=schema)


# ---------------------------------------------------------------------------
# cast_and_clean
# ---------------------------------------------------------------------------

class TestCastAndClean:
    def test_types_are_cast_correctly(self, spark):
        raw = _make_raw_df(
            spark,
            [
                {
                    "event_id": "1",
                    "user_id": "42",
                    "amount": "9.99",
                    "event_ts": "2024-01-15 10:00:00",
                    "event_type": "purchase",
                    "email": "user@example.com",
                    "_rescued_data": None,
                    "_ingested_at": datetime(2024, 1, 15, 10, 0, 0),
                }
            ],
        )
        result = cast_and_clean(raw)
        row = result.collect()[0]

        assert isinstance(row["event_id"], int), "event_id should be LongType"
        assert row["event_id"] == 1
        assert isinstance(row["user_id"], int)
        assert row["user_id"] == 42
        assert isinstance(row["amount"], float)
        assert abs(row["amount"] - 9.99) < 1e-9

    def test_email_is_replaced_with_hash(self, spark):
        raw = _make_raw_df(
            spark,
            [
                {
                    "event_id": "2",
                    "user_id": "7",
                    "amount": "0.0",
                    "event_ts": "2024-01-15 11:00:00",
                    "event_type": "view",
                    "email": "secret@example.com",
                    "_rescued_data": None,
                    "_ingested_at": datetime(2024, 1, 15, 11, 0, 0),
                }
            ],
        )
        result = cast_and_clean(raw)
        columns = result.columns

        assert "email" not in columns, "PII column 'email' must be removed"
        assert "email_hash" in columns, "email_hash column must be present"
        # Hash must be a 64-char hex string (SHA-256).
        email_hash = result.collect()[0]["email_hash"]
        assert len(email_hash) == 64

    def test_rescued_data_column_is_dropped(self, spark):
        raw = _make_raw_df(
            spark,
            [
                {
                    "event_id": "3",
                    "user_id": "1",
                    "amount": "1.0",
                    "event_ts": "2024-01-15 12:00:00",
                    "event_type": "click",
                    "email": "a@b.com",
                    "_rescued_data": '{"extra_col": "value"}',
                    "_ingested_at": datetime(2024, 1, 15, 12, 0, 0),
                }
            ],
        )
        result = cast_and_clean(raw)
        assert "_rescued_data" not in result.columns


# ---------------------------------------------------------------------------
# deduplicate_events
# ---------------------------------------------------------------------------

class TestDeduplicateEvents:
    def _make_silver_df(self, spark: SparkSession, rows: list[dict]):
        schema = StructType(
            [
                StructField("event_id", LongType(), True),
                StructField("user_id", LongType(), True),
                StructField("amount", DoubleType(), True),
                StructField("event_ts", TimestampType(), True),
                StructField("event_type", StringType(), True),
                StructField("_ingested_at", TimestampType(), True),
            ]
        )
        return spark.createDataFrame([Row(**r) for r in rows], schema=schema)

    def test_duplicate_events_are_removed(self, spark):
        ts_old = datetime(2024, 1, 15, 9, 0, 0)
        ts_new = datetime(2024, 1, 15, 10, 0, 0)
        df = self._make_silver_df(
            spark,
            [
                {
                    "event_id": 1,
                    "user_id": 10,
                    "amount": 5.0,
                    "event_ts": datetime(2024, 1, 15, 8, 0, 0),
                    "event_type": "purchase",
                    "_ingested_at": ts_old,
                },
                {
                    "event_id": 1,
                    "user_id": 10,
                    "amount": 5.0,
                    "event_ts": datetime(2024, 1, 15, 8, 0, 0),
                    "event_type": "purchase",
                    "_ingested_at": ts_new,  # later ingestion should win
                },
            ],
        )
        result = deduplicate_events(df)
        assert result.count() == 1

    def test_latest_ingestion_is_kept(self, spark):
        ts_old = datetime(2024, 1, 15, 9, 0, 0)
        ts_new = datetime(2024, 1, 15, 10, 0, 0)
        df = self._make_silver_df(
            spark,
            [
                {
                    "event_id": 2,
                    "user_id": 20,
                    "amount": 1.0,
                    "event_ts": datetime(2024, 1, 15, 8, 0, 0),
                    "event_type": "click",
                    "_ingested_at": ts_old,
                },
                {
                    "event_id": 2,
                    "user_id": 20,
                    "amount": 99.0,  # corrected amount in the later ingestion
                    "event_ts": datetime(2024, 1, 15, 8, 0, 0),
                    "event_type": "click",
                    "_ingested_at": ts_new,
                },
            ],
        )
        result = deduplicate_events(df)
        assert result.collect()[0]["amount"] == 99.0

    def test_unique_events_are_not_dropped(self, spark):
        df = self._make_silver_df(
            spark,
            [
                {
                    "event_id": 10,
                    "user_id": 1,
                    "amount": 0.0,
                    "event_ts": datetime(2024, 1, 15),
                    "event_type": "view",
                    "_ingested_at": datetime(2024, 1, 15, 10),
                },
                {
                    "event_id": 11,
                    "user_id": 1,
                    "amount": 10.0,
                    "event_ts": datetime(2024, 1, 15),
                    "event_type": "purchase",
                    "_ingested_at": datetime(2024, 1, 15, 10),
                },
            ],
        )
        result = deduplicate_events(df)
        assert result.count() == 2


# ---------------------------------------------------------------------------
# build_daily_summary
# ---------------------------------------------------------------------------

class TestBuildDailySummary:
    def _make_silver_df(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("user_id", LongType(), True),
                StructField("amount", DoubleType(), True),
                StructField("event_ts", TimestampType(), True),
                StructField("event_type", StringType(), True),
            ]
        )
        rows = [
            Row(user_id=1, amount=10.0, event_ts=datetime(2024, 1, 15, 8), event_type="purchase"),
            Row(user_id=2, amount=5.0, event_ts=datetime(2024, 1, 15, 9), event_type="purchase"),
            Row(user_id=1, amount=0.0, event_ts=datetime(2024, 1, 15, 10), event_type="view"),
            Row(user_id=3, amount=20.0, event_ts=datetime(2024, 1, 16, 8), event_type="purchase"),
        ]
        return spark.createDataFrame(rows, schema=schema)

    def test_groups_by_date_and_event_type(self, spark):
        df = self._make_silver_df(spark)
        result = build_daily_summary(df)
        # 2024-01-15 has two event types; 2024-01-16 has one.
        assert result.count() == 3

    def test_revenue_is_summed_correctly(self, spark):
        df = self._make_silver_df(spark)
        result = build_daily_summary(df)
        purchase_on_jan15 = (
            result.filter(
                (F.col("event_date").cast("string") == "2024-01-15")
                & (F.col("event_type") == "purchase")
            )
            .collect()[0]
        )
        assert purchase_on_jan15["total_revenue"] == pytest.approx(15.0)
        assert purchase_on_jan15["event_count"] == 2
        assert purchase_on_jan15["unique_users"] == 2

    def test_unique_users_counted_per_day(self, spark):
        df = self._make_silver_df(spark)
        result = build_daily_summary(df)
        view_row = (
            result.filter(
                (F.col("event_date").cast("string") == "2024-01-15")
                & (F.col("event_type") == "view")
            )
            .collect()[0]
        )
        assert view_row["unique_users"] == 1
