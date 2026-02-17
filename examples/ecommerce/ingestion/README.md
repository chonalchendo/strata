# Ingestion Scripts

Two ingestion paths are provided depending on your Databricks tier.

## Primary Path (Free Edition)

Uses **managed volumes** -- no external cloud storage required.

1. **Upload CSVs to a managed volume:**

   ```bash
   # Requires: pip install databricks-sdk
   # Set DATABRICKS_HOST and DATABRICKS_TOKEN env vars
   python ingestion/upload_to_volumes.py --env dev
   ```

2. **Load into landing tables:**

   Open `ingestion/load_from_volumes.sql` in a Databricks SQL Warehouse,
   replace `{env}` with your environment name (e.g. `dev`), and run.

## Advanced Path (Paid / Trial)

Uses an **S3 landing zone** with optional Auto Loader for streaming ingestion.

1. **Upload CSVs to S3:**

   ```bash
   # Requires: pip install boto3
   # AWS credentials must be configured (env vars, profile, or IAM role)
   python ingestion/advanced/upload_to_s3.py --bucket my-landing-bucket --env dev
   ```

2. **Streaming events (Auto Loader):**

   Run `ingestion/advanced/autoloader_events.py` as a Databricks notebook or job
   task. It uses Structured Streaming with `cloudFiles` to continuously ingest
   new event CSVs from S3.

3. **Batch snapshots (users, products):**

   Open `ingestion/advanced/copy_into_snapshots.sql` in a SQL Warehouse,
   replace `{bucket}` and `{env}`, and run.
