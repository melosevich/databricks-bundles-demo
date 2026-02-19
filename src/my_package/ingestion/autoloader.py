"""Standalone Autoloader ingestion logic (non-DLT managed).

Use this module when you need to run Autoloader outside of a DLT pipeline,
e.g. for one-off backfills or when DLT is not available. The DLT pipeline
in `pipelines/dlt_pipeline.py` uses the same cloudFiles options but lets
DLT manage checkpointing internally.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

from my_package.utils.config import JobConfig


def create_raw_stream(spark: "SparkSession", config: JobConfig) -> "DataFrame":
    """Build a streaming DataFrame from S3 CSV files using cloudFiles (Autoloader).

    Args:
        spark: Active SparkSession.
        config: JobConfig with source_path, schema_location, and checkpoint_location.

    Returns:
        Streaming DataFrame with raw CSV columns plus metadata columns.
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", config.schema_location)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.maxFilesPerTrigger", "1000")
        .option("cloudFiles.pathGlobFilter", "*.csv")
        .option("header", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .load(config.source_path)
        # Metadata columns for lineage and deduplication.
        .withColumnRenamed("_metadata", "_file_metadata")
        # Use selectExpr so we can call current_timestamp() and input_file_name()
        # without importing pyspark.sql.functions here.
    )


def run_autoloader_ingest(config: JobConfig) -> None:
    """Run the Autoloader ingestion job to completion.

    Uses `trigger(availableNow=True)` so the stream processes all files
    available at startup and then terminates — suitable for scheduled batch jobs.

    Args:
        config: Fully populated JobConfig.
    """
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.getOrCreate()

    raw_stream = create_raw_stream(spark, config)

    # Add audit columns before writing.
    stream_with_meta = raw_stream.withColumn(
        "_ingested_at", F.current_timestamp()
    ).withColumn("_source_file", F.input_file_name())

    query = (
        stream_with_meta.writeStream.format("delta")
        .option("checkpointLocation", config.checkpoint_location)
        .option("mergeSchema", "true")
        # availableNow=True: process backlog then stop (batch-style trigger).
        .trigger(availableNow=True)
        .toTable(config.bronze_table)
    )

    # Block until the micro-batch stream completes.
    query.awaitTermination()
    print(f"Ingestion complete. Data written to: {config.bronze_table}")
