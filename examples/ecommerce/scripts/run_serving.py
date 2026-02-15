"""Online serving demo for the e-commerce recommendations example.

Demonstrates looking up features for individual users via the online store.
Run after the pipeline (run_pipeline.py) to ensure data is published.
"""

from __future__ import annotations

from pathlib import Path

import strata as st

EXAMPLE_DIR = Path(__file__).parent.parent


def main() -> None:
    print("=" * 60)
    print("E-commerce Online Serving Demo")
    print("=" * 60)

    project = st.connect(config_path=EXAMPLE_DIR / "strata.yaml")
    ds = project.get_dataset("recommendations")

    # Look up features for sample users
    sample_user_ids = ["user_001", "user_010", "user_050"]

    for user_id in sample_user_ids:
        print(f"\n--- Lookup: user_id={user_id} ---")
        result = ds.lookup_features({"user_id": user_id})
        if result.num_rows == 0:
            print("  No features found (user may not be in online store)")
        else:
            for col in result.column_names:
                val = result.column(col)[0].as_py()
                print(f"  {col}: {val}")

    print("\n" + "=" * 60)
    print("Serving demo complete!")
    print("=" * 60)


if __name__ == "__main__":
    main()
