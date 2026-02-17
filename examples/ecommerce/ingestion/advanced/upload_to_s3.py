"""Upload seed CSV data to S3 landing zone.

Advanced path for Databricks paid/trial users with external locations.
Uploads data/*.csv files to s3://{bucket}/ecommerce/{env}/.

Usage:
    python ingestion/advanced/upload_to_s3.py --bucket my-bucket [--env dev]

Requires:
    pip install boto3

AWS credentials must be configured via environment variables, an AWS
profile, or an IAM role attached to the compute environment.
"""

import argparse
import pathlib
import sys

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SEED_FILES = ["events.csv", "users.csv", "products.csv"]
DATA_DIR = pathlib.Path(__file__).resolve().parent.parent.parent / "data"


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Upload seed CSVs to an S3 landing zone.",
    )
    parser.add_argument(
        "--bucket",
        required=True,
        help="S3 bucket name (e.g. my-landing-bucket).",
    )
    parser.add_argument(
        "--env",
        default="dev",
        help="Target environment name (default: dev). Used as S3 key prefix.",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    prefix = f"ecommerce/{args.env}"

    # ------------------------------------------------------------------
    # Late-import so missing SDK gives a clear error before any work
    # ------------------------------------------------------------------
    try:
        import boto3  # noqa: WPS433
    except ImportError:
        print(
            "ERROR: boto3 is required.\n"
            "Install it with:  pip install boto3",
            file=sys.stderr,
        )
        sys.exit(1)

    s3 = boto3.client("s3")
    print(f"Target: s3://{args.bucket}/{prefix}/")
    print()

    for filename in SEED_FILES:
        local_path = DATA_DIR / filename
        if not local_path.exists():
            print(f"  SKIP  {filename}  (not found at {local_path})")
            continue

        key = f"{prefix}/{filename}"
        size = local_path.stat().st_size
        s3.upload_file(str(local_path), args.bucket, key)
        print(f"  OK    {filename}  -> s3://{args.bucket}/{key}  ({size:,} bytes)")

    print()
    print("Upload complete. Next step:")
    print("  - Streaming events:  run advanced/autoloader_events.py as a notebook")
    print("  - Batch snapshots:   run advanced/copy_into_snapshots.sql in SQL Warehouse")


if __name__ == "__main__":
    main()
