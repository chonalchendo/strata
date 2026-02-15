#!/usr/bin/env python3
"""End-to-end pipeline runner for the ccfraud example.

Orchestrates the full workflow across the feature store and fraud detection project:
    1. Generate data   -- create synthetic CSV files (writes to feature-store/data/)
    2. strata up       -- sync definitions to registry (run from feature-store/)
    3. strata build    -- materialize feature tables (run from feature-store/)
    4. train           -- train XGBoost fraud model (runs here, reads from feature store)
    5. strata publish  -- sync online=True tables to online store (run from feature-store/)
    6. Summary         -- print results and streaming instructions

Run from the fraud-detection/ directory:
    python scripts/run_pipeline.py
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path


def run_cmd(args: list[str], description: str, cwd: Path | None = None) -> None:
    """Run a CLI command with output and error handling."""
    print(f"\n{'='*60}")
    print(f"  {description}")
    if cwd:
        print(f"  (cwd: {cwd})")
    print(f"{'='*60}\n")

    result = subprocess.run(
        args,
        capture_output=False,
        text=True,
        cwd=cwd,
    )

    if result.returncode != 0:
        print(f"\nWARNING: '{' '.join(args)}' exited with code {result.returncode}")
        print("Continuing pipeline execution...")


def main() -> None:
    """Run the full ccfraud pipeline."""
    fraud_detection_root = Path(__file__).parent.parent
    feature_store_root = fraud_detection_root.parent / "feature-store"

    strata_yaml = feature_store_root / "strata.yaml"
    if not strata_yaml.exists():
        print(f"Error: strata.yaml not found at {strata_yaml}")
        print("Ensure the feature-store/ directory exists alongside fraud-detection/.")
        sys.exit(1)

    # Step 1: Generate synthetic data (writes to feature-store/data/)
    run_cmd(
        [sys.executable, str(fraud_detection_root / "scripts" / "generate_data.py")],
        "Step 1: Generating synthetic data",
    )

    # Step 2: Sync definitions to registry (run from feature-store/)
    run_cmd(
        [sys.executable, "-m", "strata", "up", "--yes"],
        "Step 2: Syncing definitions to registry (strata up)",
        cwd=feature_store_root,
    )

    # Step 3: Build/materialize feature tables (run from feature-store/)
    run_cmd(
        [sys.executable, "-m", "strata", "build"],
        "Step 3: Materializing feature tables (strata build)",
        cwd=feature_store_root,
    )

    # Step 4: Train model (reads from feature store via st.connect())
    print(f"\n{'='*60}")
    print("  Step 4: Training fraud detection model")
    print(f"{'='*60}\n")

    import fraud_detection.training as training

    train_metrics = training.train(
        start="2024-01-01",
        end="2024-08-01",
        model_dir=str(fraud_detection_root / "models"),
    )
    print(f"Training complete. Metrics: {train_metrics}")

    # Step 5: Publish online=True tables to online store (run from feature-store/)
    run_cmd(
        [sys.executable, "-m", "strata", "publish"],
        "Step 5: Publishing to online store (strata publish)",
        cwd=feature_store_root,
    )

    # Summary
    print(f"\n{'='*60}")
    print("  Pipeline Complete")
    print(f"{'='*60}")
    print(f"  Precision: {train_metrics['precision']:.3f}")
    print(f"  Recall:    {train_metrics['recall']:.3f}")
    print(f"  F1:        {train_metrics['f1']:.3f}")
    print(f"  AUC:       {train_metrics['auc']:.3f}")
    print(f"{'='*60}")
    print()
    fd = "examples/ccfraud/fraud-detection"
    print("To start the streaming inference pipeline (from the repo root):")
    print()
    print("  # 1. Start Kafka + Kafka UI (requires Docker)")
    print(f"  docker compose -f {fd}/docker-compose.yaml up -d")
    print("  # Kafka UI: http://localhost:8080")
    print()
    print("  # 2. Start the prediction service (Terminal 1)")
    print(f"  uv run --directory {fd} python -m fraud_detection.streaming.prediction_service")
    print()
    print("  # 3. Start the transaction producer (Terminal 2)")
    print(f"  uv run --directory {fd} python -m fraud_detection.streaming.producer --tps 5")
    print()
    print("  # 4. View the dashboard (Terminal 3)")
    print(f"  uv run --directory {fd} streamlit run src/fraud_detection/app/frontend.py")
    print()


if __name__ == "__main__":
    main()
