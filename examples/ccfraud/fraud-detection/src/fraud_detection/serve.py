import strata as st
from pathlib import Path
from rich import print
import polars as pl

FEATURE_STORE_CONFIG = Path(__file__).parent.parent.parent.parent / "feature-store" / "strata.yaml"

def main() -> None:
    project = st.connect(config_path=FEATURE_STORE_CONFIG)
    ds = project.get_dataset("fraud_detection")
    features = ds.read_features(start="2024-01-01", end="2024-08-01")
    features_pl = pl.from_arrow(features)
    print(features_pl)


if __name__ == "__main__":
    main()
