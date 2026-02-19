# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer Report — User Profiles
# MAGIC
# MAGIC Queries the gold-layer tables produced by the DLT medallion pipeline.
# MAGIC Runs as the `gold_report_notebook` task in `etl_job.yml` after DLT completes.

# COMMAND ----------

# MAGIC %md ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_catalog")  # noqa: F821
dbutils.widgets.text("schema", "dev_schema")  # noqa: F821

CATALOG = dbutils.widgets.get("catalog")  # noqa: F821
SCHEMA = dbutils.widgets.get("schema")  # noqa: F821

print(f"Reporting against: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md ## Daily Registrations

# COMMAND ----------

daily_regs = spark.table(f"{CATALOG}.{SCHEMA}.gold_daily_registrations")  # noqa: F821

display(  # noqa: F821
    daily_regs
    .orderBy("registration_date", ascending=False)
    .limit(30)
)

# COMMAND ----------

# MAGIC %md ## Subscription Breakdown

# COMMAND ----------

sub_metrics = spark.table(f"{CATALOG}.{SCHEMA}.gold_subscription_metrics")  # noqa: F821

display(  # noqa: F821
    sub_metrics
    .orderBy("user_count", ascending=False)
    .limit(20)
)

# COMMAND ----------

# MAGIC %md ## Registrations by Country (last 30 days)

# COMMAND ----------

from pyspark.sql import functions as F

country_trend = (
    daily_regs
    .filter(F.col("registration_date") >= F.date_sub(F.current_date(), 30))
    .groupBy("country")
    .agg(F.sum("user_count").alias("total_users"))
    .orderBy("total_users", ascending=False)
)

display(country_trend)  # noqa: F821

# COMMAND ----------

# MAGIC %md ## Freshness Check

# COMMAND ----------

from datetime import date, timedelta

max_date = daily_regs.agg(F.max("registration_date")).collect()[0][0]
yesterday = date.today() - timedelta(days=1)

assert max_date is not None, "gold_daily_registrations is empty — pipeline may not have run."
print(f"Latest registration date in gold: {max_date}")
