# E-commerce Recommendations: Production Databricks Example

Production-grade reference architecture showing Strata alongside Terraform, dbt, and CI/CD on Databricks.

## Architecture

```
                    Terraform
                       |
                       v
           +---------------------+
           | Databricks Workspace|
           |                     |
           | ecommerce_{env}     |    features_{env}
           | (dbt-owned)         |    (Strata-owned)
           |                     |
           | landing -> staging  |    store (feature tables)
           |            -> gold -+--> sources (registered)
           +---------------------+
                  |          |
               dbt build   strata build
                  |          |
              CSV/Volumes  Ibis -> SQL -> Delta
```

**Data flow:**

1. **Terraform** provisions catalogs, schemas, warehouse, and volumes
2. **Ingestion** loads seed CSVs into `ecommerce_{env}.landing` (via managed volumes or S3)
3. **dbt** transforms landing -> staging -> gold (medallion architecture)
4. **Strata** reads gold tables as sources, builds feature tables into `features_{env}.tables`
5. **Strata publish** syncs online features to the online store

**Catalog separation:**
- `ecommerce_{env}` -- dbt-owned, contains raw/staging/gold data
- `features_{env}` -- Strata-owned, contains materialized feature tables

The `--env` flag selects which environment profile to use: `--env dev` uses the `dev` environment (`features_dev` catalog), `--env prd` uses `prd` (`features_prd`).

## Prerequisites

- **Databricks account** (Free Edition works for most steps)
- **Python 3.11+**
- **Terraform >= 1.5** (for infrastructure provisioning)
- **dbt-databricks** (`pip install dbt-databricks`)

## Quick Start (Free Edition)

### 1. Create Databricks Account

Sign up at [databricks.com](https://www.databricks.com/) for Free Edition (Community Edition also works for basic exploration).

### 2. Get Connection Details

From your Databricks workspace:
- **Host**: workspace URL (e.g., `adb-123456789.azuredatabricks.net`)
- **HTTP Path**: SQL Warehouses -> your warehouse -> Connection Details
- **Token**: Settings -> User Settings -> Developer -> Access Tokens -> Generate

### 3. Set Environment Variables

```bash
export DATABRICKS_HOST="adb-123456789.azuredatabricks.net"
export DATABRICKS_TOKEN="dapi_your_token_here"
export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/abc123"
```

### 4. Provision Infrastructure

```bash
cd terraform
terraform init
terraform apply -var-file=environments/dev.tfvars
cd ..
```

This creates:
- `ecommerce_dev` catalog with `landing`, `staging`, `gold` schemas
- `features_dev` catalog with `tables`, `datasets`, `registry` schemas
- SQL Warehouse (2X-Small)
- Managed volume for data ingestion

### 5. Upload Seed Data

```bash
# Generate synthetic data (if not already present)
python data/generate_data.py

# Upload to managed volumes
python ingestion/upload_to_volumes.py --env dev
```

Then load into landing tables (run in Databricks SQL editor or via CLI):
```bash
# Or execute the SQL file via Databricks CLI
databricks sql execute --file ingestion/load_from_volumes.sql
```

### 6. Run dbt

```bash
cd dbt
export DATABRICKS_CATALOG=ecommerce_dev
dbt deps
dbt build
cd ..
```

### 7. Run Strata

```bash
cd strata

# Sync definitions to registry
strata up --yes --env dev

# Build feature tables
strata build --env dev

# Check quality
strata quality --env dev

# Publish to online store
strata publish --env dev
```

## Quick Start (Free Trial / Paid)

For users with S3 external location support:

### Additional Setup

1. **Enable S3 landing zone** in Terraform:
   ```bash
   terraform apply -var-file=environments/dev.tfvars \
     -var="enable_s3_landing=true" \
     -var="s3_bucket_name=my-landing-bucket"
   ```

2. **Upload data to S3:**
   ```bash
   python ingestion/advanced/upload_to_s3.py --bucket my-landing-bucket --env dev
   ```

3. **Load via Auto Loader** (for streaming events) or **COPY INTO** (for batch snapshots):
   - Events: Run `ingestion/advanced/autoloader_events.py` as a Databricks notebook
   - Users/Products: Run `ingestion/advanced/copy_into_snapshots.sql` in SQL editor

4. Continue with dbt and Strata steps from the Free Edition guide above.

## Environment Management

This example uses **explicit environments** in `strata.yaml`, matching the pattern used by dbt `profiles.yml`. Each environment has its own full configuration:

```yaml
# strata.yaml
environments:
  dev:
    backend:
      kind: databricks
      catalog: features_dev       # explicit catalog per environment
      ...
  prd:
    backend:
      kind: databricks
      catalog: features_prd
      ...
```

| Command | Environment | Catalog |
|---------|-------------|---------|
| `strata build --env dev` | dev | `features_dev` |
| `strata build --env prd` | prd | `features_prd` |
| `strata build` (no flag) | dev (default) | `features_dev` |

Source tables reference a base catalog name (e.g. `catalog="ecommerce"`), which is resolved at runtime using the `--env` flag (e.g. `ecommerce` becomes `ecommerce_dev` when `--env dev` is used).

## Project Structure

```
examples/ecommerce/
+-- pyproject.toml                 # Python project metadata
+-- data/
|   +-- generate_data.py           # Synthetic data generator
|   +-- *.csv                      # Generated seed data
+-- strata/
|   +-- strata.yaml                # Strata configuration (Databricks backend)
|   +-- features/
|       +-- entities.py            # Entity definitions (user, product, session)
|       +-- sources/               # DatabricksSourceConfig pointing to dbt gold tables
|       +-- tables/                # Feature table definitions (backend-agnostic)
|       +-- datasets/              # Dataset definitions
+-- terraform/
|   +-- main.tf                    # Provider + module calls
|   +-- variables.tf               # Input variables
|   +-- outputs.tf                 # Output values
|   +-- environments/
|   |   +-- dev.tfvars             # Dev settings (small warehouse)
|   |   +-- prd.tfvars             # Production settings
|   +-- modules/
|       +-- catalogs/              # Unity Catalog + schemas + grants
|       +-- warehouse/             # SQL Warehouse
|       +-- volumes/               # Managed volumes (Free Edition)
|       +-- storage/               # S3 landing zone (advanced)
+-- dbt/
|   +-- dbt_project.yml            # dbt project config
|   +-- profiles.yml               # Connection profile
|   +-- models/
|   |   +-- staging/               # Views: type casting, dedup
|   |   +-- marts/                 # Tables: fct_events, dim_users, dim_products
|   +-- macros/
|       +-- generate_schema_name.sql
+-- ingestion/
|   +-- upload_to_volumes.py       # Upload CSVs to managed volumes
|   +-- load_from_volumes.sql      # COPY INTO from volumes
|   +-- advanced/                  # S3 path (paid/trial)
|       +-- upload_to_s3.py
|       +-- autoloader_events.py
|       +-- copy_into_snapshots.sql
+-- scripts/
|   +-- run_pipeline.py            # End-to-end orchestration
|   +-- run_serving.py             # Online serving demo
+-- .github/workflows/
    +-- terraform.yml              # Infra: plan on PR, apply on merge
    +-- data-pipeline.yml          # Daily: dbt + strata build + publish
    +-- pr-validation.yml          # PR: dbt compile + strata validate
```

## CI/CD

Three GitHub Actions workflows automate the pipeline:

### `terraform.yml`
- **On PR** (terraform/ changes): runs `terraform plan`
- **On merge to main**: runs `terraform apply` against production

### `data-pipeline.yml`
- **Scheduled daily** at 6 AM UTC (and manual trigger)
- Steps: `dbt build` -> `strata up` -> `strata build` -> `strata quality` -> `strata publish`
- Uses `--env` from workflow inputs

### `pr-validation.yml`
- **On PR** (features/ or dbt/ changes): runs `dbt compile`, `strata validate`, `strata compile`
- Catches definition errors before merge

## Feature Tables

| Table | Entity | Features | Schedule | Online |
|-------|--------|----------|----------|--------|
| user_features | user | purchases_30d, spend_30d, views_7d, avg_dwell_7d | daily | Yes |
| product_features | product | view_count_7d, purchase_count_30d, purchase_events_30d, avg_amount_30d | daily | Yes |
| session_features | session | event_count, dwell_seconds, product_view_count | hourly | No |
| user_product_features | user | purchase_frequency, avg_spend | daily | Yes |

## Seed Data

Generated with `data/generate_data.py` (stdlib only, no dependencies):
- ~200 users with demographics
- ~50 products with categories and pricing
- ~5000 events with realistic session grouping and purchase funnel
