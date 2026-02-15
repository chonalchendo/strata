# Credit Card Fraud Detection Example

End-to-end fraud detection demonstrating the **feature-store + consumer project** pattern. The feature store defines and materializes features; the consumer project trains models and serves predictions.

## Project Structure

This example mirrors how a real organisation would use Strata -- the feature store lives in its own directory (or repo), and consumer projects connect to it via `st.connect()`.

```
ccfraud/
  feature-store/             <-- The Strata feature store (shared infrastructure)
    src/features/
      entities.py            Entity definitions (Merchant, Bank, Account, Card)
      sources/               Data registration (WHERE data lives + schemas)
        transactions.py      BatchSource + Schema + SourceTable
        merchants.py         BatchSource + Schema + SourceTable
        accounts.py          BatchSource + Schema + SourceTable
        cards.py             BatchSource + Schema + SourceTable
      tables/                Feature engineering (WHAT gets computed)
        transaction_features.py  FeatureTable + windowed aggregates (online=True)
        merchant_features.py     FeatureTable + merchant aggregates (online=True)
      datasets/              Feature groupings (HOW consumers access features)
        fraud_detection.py   Dataset: 8 transaction features + is_fraud label
    strata.yaml              Feature store configuration (environments, backends)
    pyproject.toml           Dependencies: strata only

  fraud-detection/           <-- Consumer ML project
    src/fraud_detection/
      training.py            XGBoost training via ds.read_features()
      streaming/
        producer.py          Synthetic transactions -> Kafka
        prediction_service.py Kafka -> ds.lookup_features() -> predictions
        consumer.py          Thread-safe Kafka consumer for dashboard
        config.py            Kafka config helpers
      app/
        frontend.py          Streamlit real-time dashboard
    scripts/
      generate_data.py       Generate synthetic CSV data
      run_pipeline.py        End-to-end orchestrator
    docker-compose.yaml      Kafka (KRaft mode)
    pyproject.toml           Dependencies: strata, xgboost, sklearn, kafka, streamlit
```

## Key Pattern: Feature Store as Infrastructure

The feature store owns feature definitions. Consumer projects are just clients:

```python
# In fraud-detection/src/fraud_detection/training.py
import strata as st

# Connect to the feature store (reads strata.yaml for registry/backend config)
project = st.connect(config_path="../feature-store/strata.yaml")

# Load a dataset -- reads from the registry, not Python file discovery
ds = project.get_dataset("fraud_detection")

# Read features with point-in-time correctness
df = ds.read_features(start="2024-01-01", end="2024-08-01").to_pandas()

# Everything below is pure ML -- Strata has no opinion
model = xgb.XGBClassifier(...)
model.fit(df.drop(columns=["is_fraud"]), df["is_fraud"])
```

## In a Real Organisation (uv Workspace)

```
my-org/
  libs/
    feature-store/           <-- This example's feature-store/
      src/features/
      strata.yaml
    mlplatform/              <-- Shared ML tooling
  projects/
    fraud-detection/         <-- This example's fraud-detection/
      src/fraud_detection/
    churn-prediction/        <-- Another consumer project
      src/churn_prediction/
  pyproject.toml             <-- uv workspace root
```

## Architecture

```
[Feature Store]
  strata up       -> Sync definitions to registry
  strata build    -> Materialize feature tables (Delta Lake via DuckDB)
  strata publish  -> Sync online=True tables to SQLite online store

[Consumer: Training Pipeline]
  st.connect()    -> Connect to feature store registry/backend
  ds.read_features(start, end) -> PIT-correct training data
  model.fit()     -> Train XGBoost classifier

[Consumer: Streaming Inference]
  Kafka "ccfraud.transactions"
    -> prediction_service.py
    -> ds.lookup_features({"cc_num": "..."})  (online store)
    -> model.predict()
    -> Kafka "ccfraud.predictions"
    -> Streamlit dashboard
```

## Data Model

```
merchants (merchant_id PK)
  |
banks (bank_id PK)
  |
accounts (account_id PK, bank_id FK)
  |
cards (cc_num PK, account_id FK)
  |
transactions (t_id PK, cc_num FK, merchant_id FK)
```

## Setup

This example is part of the strata **uv workspace**. Install all dependencies from the **repository root**:

```bash
# From the repo root (where the top-level pyproject.toml lives)
uv sync --all-packages
```

This installs strata, the feature-store project, and the fraud-detection project into a shared virtual environment. All commands below use `uv run` with `--directory` to target the correct workspace member — you can run them from anywhere in the repo.

## Quick Start

```bash
# All commands run from the repo root.
# --directory tells uv which workspace member to use.

# 1. Run the full pipeline (generates data, builds features, trains model)
uv run --directory examples/ccfraud/fraud-detection python scripts/run_pipeline.py

# 2. Start Kafka and Kafka UI (streaming only)
docker compose -f examples/ccfraud/fraud-detection/docker-compose.yaml up -d
# Kafka UI available at http://localhost:8080

# 3. Start streaming inference (3 terminals)
uv run --directory examples/ccfraud/fraud-detection python -m fraud_detection.streaming.prediction_service    # Terminal 1
uv run --directory examples/ccfraud/fraud-detection python -m fraud_detection.streaming.producer --tps 5      # Terminal 2
uv run --directory examples/ccfraud/fraud-detection streamlit run src/fraud_detection/app/frontend.py         # Terminal 3
```

Or run individual steps:

```bash
# Generate data (writes to feature-store/data/)
uv run --directory examples/ccfraud/fraud-detection python scripts/generate_data.py

# Feature store operations
uv run --directory examples/ccfraud/feature-store python -m strata up --yes
uv run --directory examples/ccfraud/feature-store python -m strata build
uv run --directory examples/ccfraud/feature-store python -m strata publish

# Train model
uv run --directory examples/ccfraud/fraud-detection python -c "from fraud_detection.training import train; train()"
```

## Features

| Feature | Window | Type |
|---------|--------|------|
| `txn_count_10m` | 10 min | count |
| `txn_amount_sum_10m` | 10 min | sum |
| `txn_count_1h` | 1 hour | count |
| `txn_amount_sum_1h` | 1 hour | sum |
| `txn_count_1d` | 1 day | count |
| `txn_amount_sum_1d` | 1 day | sum |
| `txn_count_7d` | 7 days | count |
| `txn_amount_sum_7d` | 7 days | sum |
| **Label**: `is_fraud` | -- | avg |

## Prerequisites

- Python 3.14+
- uv (for dependency management)
- Docker (for Kafka, streaming only)
