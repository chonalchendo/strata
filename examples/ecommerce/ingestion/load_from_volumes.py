"""Load seed data from managed volumes into landing tables.

Executes COPY INTO statements via the Databricks SDK Statement Execution API
to load CSVs from managed volumes into landing tables.

Usage:
    python ingestion/load_from_volumes.py [--env dev]

Environment variables:
    DATABRICKS_HOST       Workspace URL
    DATABRICKS_TOKEN      Personal access token
    DATABRICKS_HTTP_PATH  SQL Warehouse path (e.g. /sql/1.0/warehouses/abc123)
"""

from __future__ import annotations

import argparse
import os
import sys

TABLES = [
    (
        "events_raw",
        "events.csv",
        """
        event_id STRING, user_id STRING, product_id STRING, session_id STRING,
        event_type STRING, event_ts STRING, amount STRING, device STRING,
        page_dwell_seconds STRING
        """,
    ),
    (
        "users_raw",
        "users.csv",
        """
        user_id STRING, signup_date STRING, country STRING,
        age_group STRING, account_type STRING
        """,
    ),
    (
        "products_raw",
        "products.csv",
        """
        product_id STRING, category STRING, price STRING,
        brand STRING, created_at STRING
        """,
    ),
]


def _warehouse_id_from_http_path(http_path: str) -> str:
    return http_path.rstrip("/").rsplit("/", 1)[-1]


def main() -> None:
    parser = argparse.ArgumentParser(description="Load volumes into landing tables")
    parser.add_argument("--env", default="dev", help="Environment name (default: dev)")
    args = parser.parse_args()

    host = os.environ.get("DATABRICKS_HOST", "")
    token = os.environ.get("DATABRICKS_TOKEN", "")
    http_path = os.environ.get("DATABRICKS_HTTP_PATH", "")

    if not host or not token or not http_path:
        print("Missing required environment variables:")
        if not host:
            print("  DATABRICKS_HOST")
        if not token:
            print("  DATABRICKS_TOKEN")
        if not http_path:
            print("  DATABRICKS_HTTP_PATH")
        sys.exit(1)

    warehouse_id = _warehouse_id_from_http_path(http_path)
    catalog = f"ecommerce_{args.env}"

    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient(host=host, token=token)
    print(f"Connected to {host}")
    print(f"Loading into catalog: {catalog}\n")

    for table_name, csv_file, schema in TABLES:
        volume_path = f"/Volumes/{catalog}/landing/seed/{csv_file}"
        full_table = f"{catalog}.landing.{table_name}"

        print(f"  Creating {full_table}")
        create_stmt = f"CREATE TABLE IF NOT EXISTS {full_table} ({schema}) USING DELTA"
        result = client.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=create_stmt,
            wait_timeout="50s",
        )
        if result.status and result.status.error:
            print(f"    FAILED to create table: {result.status.error.message}")
            sys.exit(1)

        print(f"  Loading {csv_file} -> {full_table}")
        statement = f"""
            COPY INTO {full_table}
            FROM '{volume_path}'
            FILEFORMAT = CSV
            FORMAT_OPTIONS ('header' = 'true')
        """
        result = client.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement,
            wait_timeout="50s",
        )
        if result.status and result.status.error:
            print(f"    FAILED: {result.status.error.message}")
            sys.exit(1)
        print(f"    OK")

    print(f"\nAll landing tables loaded in {catalog}.landing")


if __name__ == "__main__":
    main()
