# Databricks notebook source
"""
Delta Live Tables medallion pipeline: bronze -> silver -> gold.

Source: user profile CSV files from S3.
DLT manages checkpointing internally for streaming sources.
Configuration is injected via the pipeline's `configuration` map in dlt_pipeline.yml.
"""

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, LongType, TimestampType

# Configuration values injected by DLT from the pipeline resource definition.
S3_BUCKET = spark.conf.get("s3_bucket")  # noqa: F821 — `spark` provided by DLT runtime
CATALOG = spark.conf.get("catalog")  # noqa: F821
SCHEMA = spark.conf.get("schema")  # noqa: F821
SOURCE_PATH = spark.conf.get("source_path")  # noqa: F821
SCHEMA_LOCATION = f"s3://{S3_BUCKET}/schemas/users/"


# ---------------------------------------------------------------------------
# Bronze — raw ingestion via Autoloader (cloudFiles)
# ---------------------------------------------------------------------------

@dlt.table(
    name="bronze_users",
    comment="Raw user profile records ingested from S3 CSV files via Autoloader.",
    table_properties={"quality": "bronze"},
)
def bronze_users():
    return (
        spark.readStream  # noqa: F821
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.pathGlobFilter", "*.csv")
        .option("header", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .load(SOURCE_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# ---------------------------------------------------------------------------
# Silver — cleansed, typed, and PII-masked records
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver_users",
    comment="Cleansed user profiles. PII masked; passwords dropped; duplicates removed.",
    table_properties={"quality": "silver"},
)
@dlt.expect("valid_user_id", "u_id IS NOT NULL")
@dlt.expect_or_drop("valid_gender", "u_gender IN ('m', 'f')")
@dlt.expect_or_drop("not_deleted", "u_deleted = false OR u_deleted IS NULL")
@dlt.expect("not_fraud", "u_fraud_confirmed = false OR u_fraud_confirmed IS NULL")
def silver_users():
    return (
        dlt.read_stream("bronze_users")
        # Cast identifiers and numeric fields
        .withColumn("u_id", F.col("u_id").cast(LongType()))
        .withColumn("u_abo_type_id", F.col("u_abo_type_id").cast(IntegerType()))
        .withColumn("u_state_id", F.col("u_state_id").cast(IntegerType()))
        .withColumn("u_premium_type_id", F.col("u_premium_type_id").cast(IntegerType()))
        .withColumn("u_appdomain_id", F.col("u_appdomain_id").cast(IntegerType()))
        .withColumn("u_user_cohort", F.col("u_user_cohort").cast(IntegerType()))
        # Cast timestamps
        .withColumn("u_created", F.col("u_created").cast(TimestampType()))
        .withColumn("u_last_login", F.col("u_last_login").cast(TimestampType()))
        .withColumn("u_last_modified", F.col("u_last_modified").cast(TimestampType()))
        # Cast booleans
        .withColumn("u_deleted", F.col("u_deleted").cast(BooleanType()))
        .withColumn("u_fraud_confirmed", F.col("u_fraud_confirmed").cast(BooleanType()))
        .withColumn("u_verified", F.col("u_verified").cast(BooleanType()))
        .withColumn("u_testuser", F.col("u_testuser").cast(BooleanType()))
        # Cast geo fields
        .withColumn("latitude", F.col("latitude").cast(DoubleType()))
        .withColumn("longitude", F.col("longitude").cast(DoubleType()))
        # Mask PII: hash email, drop passwords and real name
        .withColumn("u_email_hash", F.sha2(F.col("u_email"), 256))
        .drop("u_email", "u_password", "u_password_2", "u_name", "makepoint", "_rescued_data")
        # Dedup: keep latest ingestion per user
        .dropDuplicates(["u_id"])
    )


# ---------------------------------------------------------------------------
# Gold — aggregated metrics (batch reads from silver)
# ---------------------------------------------------------------------------

@dlt.table(
    name="gold_daily_registrations",
    comment="Daily user registration counts by country and gender.",
    table_properties={"quality": "gold"},
)
def gold_daily_registrations():
    return (
        dlt.read("silver_users")
        .withColumn("registration_date", F.to_date(F.col("u_created")))
        .groupBy("registration_date", "country", "u_gender")
        .agg(
            F.count("*").alias("user_count"),
            F.countDistinct("u_id").alias("unique_users"),
        )
        .orderBy("registration_date", "country", "u_gender")
    )


@dlt.table(
    name="gold_subscription_metrics",
    comment="User counts by subscription type, premium type, and country.",
    table_properties={"quality": "gold"},
)
def gold_subscription_metrics():
    return (
        dlt.read("silver_users")
        .groupBy("u_abo_type_id", "u_premium_type_id", "country")
        .agg(
            F.count("*").alias("user_count"),
            F.sum(F.col("u_fraud_confirmed").cast(IntegerType())).alias("fraud_count"),
            F.sum(F.col("u_deleted").cast(IntegerType())).alias("deleted_count"),
            F.countDistinct("u_id").alias("unique_users"),
        )
    )
