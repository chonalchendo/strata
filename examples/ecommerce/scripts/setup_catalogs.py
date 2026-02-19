"""Create Unity Catalog catalogs and schemas via the Databricks SDK.

Databricks Free Edition does not support catalog creation via the REST API
(used by Terraform), but SQL-based creation works.  This script uses the
Databricks SDK Statement Execution API to run CREATE CATALOG/SCHEMA statements
through the SQL Warehouse.

Prerequisites:
    pip install databricks-sdk

Usage:
    python scripts/setup_catalogs.py [--env dev]

Environment variables:
    DATABRICKS_HOST       Workspace URL (e.g. adb-123456789.azuredatabricks.net)
    DATABRICKS_TOKEN      Personal access token
    DATABRICKS_HTTP_PATH  SQL Warehouse path (e.g. /sql/1.0/warehouses/abc123)
"""

from __future__ import annotations

import argparse
import os
import sys

CATALOGS = {
    "ecommerce_{env}": ["landing", "staging", "gold"],
    "features_{env}": ["tables", "datasets", "registry"],
}


def _warehouse_id_from_http_path(http_path: str) -> str:
    """Extract warehouse ID from HTTP path like /sql/1.0/warehouses/abc123."""
    return http_path.rstrip("/").rsplit("/", 1)[-1]


def main() -> None:
    parser = argparse.ArgumentParser(description="Create Databricks catalogs")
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

    print("Connecting to Databricks...")
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient(
        host=host,
        token=token,
    )
    print(f"Connected to {host}")

    def run_sql(statement: str) -> None:
        """Execute a SQL statement via the warehouse."""
        result = client.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement,
            wait_timeout="30s",
        )
        if result.status and result.status.error:
            raise RuntimeError(
                f"SQL failed: {result.status.error.message}"
            )

    for catalog_template, schemas in CATALOGS.items():
        catalog = catalog_template.format(env=args.env)

        print(f"\nCreating catalog: {catalog}")
        try:
            run_sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
            print(f"  Catalog ready: {catalog}")
        except Exception as e:
            print(f"  Failed to create catalog: {e}")
            sys.exit(1)

        for schema in schemas:
            print(f"  Creating schema: {catalog}.{schema}")
            try:
                run_sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
                print(f"    Schema ready: {catalog}.{schema}")
            except Exception as e:
                print(f"    Failed to create schema: {e}")
                sys.exit(1)

    print("\n" + "=" * 60)
    print("All catalogs and schemas created successfully!")
    print("=" * 60)


if __name__ == "__main__":
    main()
