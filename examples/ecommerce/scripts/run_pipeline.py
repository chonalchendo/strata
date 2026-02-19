"""End-to-end pipeline for the e-commerce recommendations example.

Databricks-oriented pipeline that orchestrates:
    1. Generate synthetic data (for seeding)
    2. Sync definitions to registry (strata up)
    3. Build feature tables (strata build)
    4. Run quality checks (strata quality)
    5. Publish online features (strata publish)
    6. Read training features via SDK

Usage:
    python scripts/run_pipeline.py [--env dev]
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

EXAMPLE_DIR = Path(__file__).parent.parent
STRATA_DIR = EXAMPLE_DIR / "strata"


def _run(cmd: list[str], cwd: Path = EXAMPLE_DIR) -> None:
    """Run a subprocess command, printing output and failing on error."""
    print(f"\n>>> {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=cwd, capture_output=False)
    if result.returncode != 0:
        print(f"Command failed with exit code {result.returncode}")
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run e-commerce pipeline")
    parser.add_argument(
        "--env", default="dev", help="Target environment profile"
    )
    args = parser.parse_args()
    env = args.env

    print("=" * 60)
    print(f"E-commerce Recommendations Pipeline (env={env})")
    print("=" * 60)

    # 1. Generate data
    print("\n[1/6] Generating synthetic data...")
    _run([sys.executable, "data/generate_data.py"])

    # 2. Sync definitions
    print("\n[2/6] Syncing definitions to registry...")
    _run(["strata", "up", "--yes", "--env", env], cwd=STRATA_DIR)

    # 3. Build feature tables
    print("\n[3/6] Building feature tables...")
    _run(["strata", "build", "--env", env], cwd=STRATA_DIR)

    # 4. Quality checks
    print("\n[4/6] Running quality checks...")
    _run(["strata", "quality", "user_features", "--env", env], cwd=STRATA_DIR)

    # 5. Publish online features
    print("\n[5/6] Publishing to online store...")
    _run(["strata", "publish", "--env", env], cwd=STRATA_DIR)

    # 6. SDK access
    print("\n[6/6] Reading features via SDK...")
    import strata as st

    project = st.connect(config_path=STRATA_DIR / "strata.yaml", env=env)
    ds = project.get_dataset("recommendations")
    features = ds.read_features(start="2025-01-01", end="2026-12-31")
    print(f"  Training features: {features.num_rows} rows, {features.num_columns} cols")
    print(f"  Columns: {features.column_names[:5]}...")

    print("\n" + "=" * 60)
    print("Pipeline complete!")
    print("=" * 60)


if __name__ == "__main__":
    main()
