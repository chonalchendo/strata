"""Upload seed CSV data to Databricks managed volumes.

This is the primary ingestion path for Databricks Free Edition users.
Uploads data/*.csv files to /Volumes/{catalog}/landing/seed/.

Usage:
    python ingestion/upload_to_volumes.py [--env dev]

Requires:
    pip install databricks-sdk

Environment variables:
    DATABRICKS_HOST  - Workspace URL (e.g. https://dbc-abc123.cloud.databricks.com)
    DATABRICKS_TOKEN - Personal access token
"""

import argparse
import io
import pathlib
import sys

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SEED_FILES = ["events.csv", "users.csv", "products.csv"]
DATA_DIR = pathlib.Path(__file__).resolve().parent.parent / "data"


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Upload seed CSVs to Databricks managed volumes.",
    )
    parser.add_argument(
        "--env",
        default="dev",
        help="Target environment name (default: dev). Used to build catalog name ecommerce_{env}.",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    catalog = f"ecommerce_{args.env}"
    volume_root = f"/Volumes/{catalog}/landing/seed"

    # ------------------------------------------------------------------
    # Late-import so missing SDK gives a clear error before any work
    # ------------------------------------------------------------------
    try:
        from databricks.sdk import WorkspaceClient  # noqa: WPS433
    except ImportError:
        print(
            "ERROR: databricks-sdk is required.\n"
            "Install it with:  pip install databricks-sdk",
            file=sys.stderr,
        )
        sys.exit(1)

    w = WorkspaceClient()
    print(f"Connected to workspace: {w.config.host}")
    print(f"Target volume path:     {volume_root}")
    print()

    for filename in SEED_FILES:
        local_path = DATA_DIR / filename
        if not local_path.exists():
            print(f"  SKIP  {filename}  (not found at {local_path})")
            continue

        remote_path = f"{volume_root}/{filename}"
        content = local_path.read_bytes()
        w.files.upload(remote_path, io.BytesIO(content), overwrite=True)
        print(f"  OK    {filename}  -> {remote_path}  ({len(content):,} bytes)")

    print()
    print("Upload complete. Next step: run load_from_volumes.sql in a SQL warehouse.")


if __name__ == "__main__":
    main()
