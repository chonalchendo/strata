# Databricks notebook source
"""Databricks notebook: Auto Loader for streaming event ingestion.

Use this in a Databricks notebook or as a job task.
Reads from an S3 landing zone using cloudFiles (Auto Loader) and writes
to the ecommerce_{env}.landing.events_raw Delta table.

Prerequisites:
    - An external location granting access to the S3 landing bucket.
    - A Unity Catalog schema: ecommerce_{env}.landing
    - Databricks Runtime 13.3 LTS or later.

Configuration:
    Set the widgets below (or pass as job parameters) before running.
"""

# COMMAND ----------

# -- Widget parameters (edit these or set via job config) ----------------

dbutils.widgets.text("env", "dev", "Environment (dev / prd)")
dbutils.widgets.text("bucket", "", "S3 landing bucket name")

env = dbutils.widgets.get("env")
bucket = dbutils.widgets.get("bucket")

catalog = f"ecommerce_{env}"
target_table = f"{catalog}.landing.events_raw"
checkpoint = f"/Volumes/{catalog}/landing/_checkpoints/events_autoloader"
landing_path = f"s3://{bucket}/ecommerce/{env}/events.csv"

print(f"Source:     {landing_path}")
print(f"Target:     {target_table}")
print(f"Checkpoint: {checkpoint}")

# COMMAND ----------

# -- Schema hints --------------------------------------------------------
# Auto Loader infers schema automatically, but explicit hints improve
# reliability for the first load and guard against upstream drift.

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

events_schema = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("product_id", StringType(), nullable=True),
        StructField("category", StringType(), nullable=True),
        StructField("price", DoubleType(), nullable=True),
        StructField("quantity", DoubleType(), nullable=True),
        StructField("session_id", StringType(), nullable=True),
        StructField("event_timestamp", TimestampType(), nullable=False),
    ]
)

# COMMAND ----------

# -- Auto Loader stream --------------------------------------------------

stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", checkpoint)
    .option("header", "true")
    .schema(events_schema)
    .load(landing_path)
)

# COMMAND ----------

# -- Write to Delta table ------------------------------------------------

query = (
    stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)  # Process all available files, then stop.
    .toTable(target_table)
)

query.awaitTermination()
print(f"Auto Loader finished. Data written to {target_table}.")
