# E-commerce Recommendations Example

Multi-entity feature store demonstrating backend portability, complex DAG dependencies, and online serving.

## Feature DAG

```
events (source)
  +-- user_features
  |     +-- user_product_features (diamond node)
  +-- product_features
  +-- session_features
```

## Quick Start

```bash
# Generate synthetic data
python data/generate_data.py

# Sync definitions, build, publish
strata up --yes
strata build
strata publish

# Run full pipeline
python scripts/run_pipeline.py
```

## Multi-Environment

```bash
strata build                 # dev (local DuckDB)
strata build --env team      # team (MotherDuck + S3)
strata build --env prod      # prod (Databricks)
```

## Feature Tables

| Table | Entity | Features | Online |
|-------|--------|----------|--------|
| user_features | user | purchases_30d, spend_30d, views_7d, avg_dwell_7d | Yes |
| product_features | product | view_count_7d, purchase_count_30d, unique_buyers_30d, avg_amount_30d | Yes |
| session_features | session | event_count, dwell_seconds, products_viewed | No |
| user_product_features | user | purchase_frequency, avg_spend | Yes |

## Data

Generated with `data/generate_data.py` (stdlib only):
- ~200 users, ~50 products, ~5000 events
- Realistic session grouping and purchase funnel
