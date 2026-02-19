"""Pure PySpark transform functions and data quality validation.

All functions are pure (no side-effects beyond the returned DataFrame) to make
unit testing straightforward without a live cluster.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

from pyspark.sql import Window, functions as F
from pyspark.sql.types import DoubleType, LongType, TimestampType


# ---------------------------------------------------------------------------
# Silver-layer transforms
# ---------------------------------------------------------------------------

def cast_and_clean(df: "DataFrame") -> "DataFrame":
    """Cast raw string columns to proper types and mask PII.

    - Casts event_id and user_id to LongType.
    - Casts amount to DoubleType.
    - Casts event_ts to TimestampType.
    - Replaces the email column with a SHA-256 hash (email_hash).
    - Drops the _rescued_data metadata column.

    Args:
        df: Bronze-layer DataFrame with raw string columns.

    Returns:
        Cleaned DataFrame ready for silver storage.
    """
    return (
        df.withColumn("event_id", F.col("event_id").cast(LongType()))
        .withColumn("user_id", F.col("user_id").cast(LongType()))
        .withColumn("amount", F.col("amount").cast(DoubleType()))
        .withColumn("event_ts", F.col("event_ts").cast(TimestampType()))
        .withColumn("email_hash", F.sha2(F.col("email"), 256))
        .drop("email", "_rescued_data")
    )


def deduplicate_events(df: "DataFrame") -> "DataFrame":
    """Remove duplicate event records, keeping the most recently ingested row.

    Uses a Window function partitioned by event_id, ordered by _ingested_at
    descending, so only the latest copy of each event survives.

    Args:
        df: DataFrame that may contain duplicate event_id values.

    Returns:
        DataFrame with exactly one row per event_id.
    """
    window = Window.partitionBy("event_id").orderBy(F.col("_ingested_at").desc())
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


# ---------------------------------------------------------------------------
# Gold-layer aggregations
# ---------------------------------------------------------------------------

def build_daily_summary(df: "DataFrame") -> "DataFrame":
    """Aggregate silver events into daily per-event-type summary metrics.

    Args:
        df: Silver-layer DataFrame with event_ts, event_type, amount, user_id.

    Returns:
        Aggregated DataFrame with one row per (event_date, event_type).
    """
    return (
        df.withColumn("event_date", F.to_date(F.col("event_ts")))
        .groupBy("event_date", "event_type")
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount").alias("total_revenue"),
            F.countDistinct("user_id").alias("unique_users"),
            F.avg("amount").alias("avg_amount"),
        )
        .orderBy("event_date", "event_type")
    )


def build_user_metrics(df: "DataFrame") -> "DataFrame":
    """Compute lifetime per-user engagement and revenue metrics.

    Args:
        df: Silver-layer DataFrame.

    Returns:
        One row per user_id with lifetime aggregates.
    """
    return (
        df.groupBy("user_id")
        .agg(
            F.count("*").alias("total_events"),
            F.sum("amount").alias("lifetime_revenue"),
            F.min("event_ts").alias("first_seen_at"),
            F.max("event_ts").alias("last_seen_at"),
            F.countDistinct(F.to_date(F.col("event_ts"))).alias("active_days"),
        )
    )


# ---------------------------------------------------------------------------
# Data quality validation
# ---------------------------------------------------------------------------

def run_dq_validation(catalog: str, schema: str) -> None:
    """Read gold tables and assert basic data quality invariants.

    Raises:
        AssertionError: If any DQ check fails.
        RuntimeError: If a gold table is unexpectedly empty.
    """
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()

    daily_table = f"{catalog}.{schema}.gold_daily_registrations"
    sub_table = f"{catalog}.{schema}.gold_subscription_metrics"

    daily_df = spark.table(daily_table)
    sub_df = spark.table(sub_table)

    # 1. Tables must not be empty.
    daily_count = daily_df.count()
    sub_count = sub_df.count()

    if daily_count == 0:
        raise RuntimeError(f"DQ FAIL: {daily_table} is empty.")
    if sub_count == 0:
        raise RuntimeError(f"DQ FAIL: {sub_table} is empty.")

    # 2. User counts must be non-negative.
    negative_users = daily_df.filter(F.col("user_count") < 0).count()
    assert negative_users == 0, (
        f"DQ FAIL: {daily_table} has {negative_users} rows with negative user_count."
    )

    # 3. Fraud count must be non-negative.
    negative_fraud = sub_df.filter(F.col("fraud_count") < 0).count()
    assert negative_fraud == 0, (
        f"DQ FAIL: {sub_table} has {negative_fraud} rows with negative fraud_count."
    )

    print(
        f"DQ checks passed. daily_registrations rows: {daily_count}, "
        f"subscription_metrics rows: {sub_count}."
    )
