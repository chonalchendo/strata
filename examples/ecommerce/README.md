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

The same feature definitions run on any backend — only `strata.yaml` changes.

```bash
strata build                 # dev (local DuckDB)
strata build --env team      # team (MotherDuck + S3)
strata build --env prod      # prod (Databricks)
```

### Dev (Local DuckDB)

Works out of the box. No credentials needed.

### MotherDuck Setup

1. **Create a token** at [motherduck.com](https://app.motherduck.com) → Settings → Create token (Read/Write).

2. **Set environment variables:**

   ```bash
   export MOTHERDUCK_TOKEN="<your_token>"
   export STRATA_S3_BUCKET="my-team-bucket"  # only if using S3 storage
   ```

3. **Uncomment the `team` environment** in `strata.yaml` (lines 27-45). The key fields:

   ```yaml
   team:
     backend:
       kind: motherduck
       token: ${MOTHERDUCK_TOKEN}     # resolved from env by OmegaConf
       database: ecommerce            # MotherDuck database name
       path: .strata/team/lakehouse
       catalog: ecommerce
       format: delta
     storage:                         # optional — omit for local-only storage
       kind: s3
       bucket: ${STRATA_S3_BUCKET}
       prefix: ecommerce/team
   ```

4. **Run the pipeline:**

   ```bash
   python data/generate_data.py
   strata --env team up --yes
   strata --env team build
   strata --env team publish
   ```

   Sources (CSV files) are read locally. MotherDuck provides the compute layer.
   Feature tables are written to S3 if `storage:` is configured, otherwise to the local `path:`.

### Databricks Setup

1. **Prerequisites:**
   - A Databricks workspace with Unity Catalog enabled
   - A running SQL Warehouse (create via SQL Warehouses → Create SQL Warehouse)
   - A catalog and schema for source data (e.g., `ecommerce.raw`)

2. **Get connection details** from your workspace:
   - **Host:** workspace URL (e.g., `adb-123456789.azuredatabricks.net`)
   - **HTTP Path:** SQL Warehouse → Connection Details (e.g., `/sql/1.0/warehouses/abc123`)
   - **Token:** Settings → User Settings → Access Tokens → Generate new token

3. **Set environment variables:**

   ```bash
   export DATABRICKS_HOST="adb-123456789.azuredatabricks.net"
   export DATABRICKS_TOKEN="dapi_your_token"
   export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/abc123"
   ```

4. **Uncomment the `prod` environment** in `strata.yaml` (lines 47-61). The key fields:

   ```yaml
   prod:
     backend:
       kind: databricks
       host: ${DATABRICKS_HOST}
       token: ${DATABRICKS_TOKEN}
       http_path: ${DATABRICKS_HTTP_PATH}
       catalog: ecommerce
       schema_name: features
   ```

5. **Load source data into Unity Catalog.** Databricks reads from catalog tables, not local files.
   Upload the CSVs to your workspace (or a cloud bucket) and create tables:

   ```sql
   CREATE TABLE ecommerce.raw.users AS SELECT * FROM csv.`/path/to/users.csv`;
   CREATE TABLE ecommerce.raw.products AS SELECT * FROM csv.`/path/to/products.csv`;
   CREATE TABLE ecommerce.raw.events AS SELECT * FROM csv.`/path/to/events.csv`;
   ```

6. **Update source configs** to use `DatabricksSourceConfig` instead of `LocalSourceConfig`.
   For example, in `src/features/sources/events.py`:

   ```python
   events_source = st.BatchSource(
       name="Browsing and purchase events",
       description="User browsing, cart, purchase, and return events",
       config=st.DatabricksSourceConfig(
           catalog="ecommerce",
           schema_name="raw",
           table="events",
       ),
       timestamp_field="event_ts",
   )
   ```

7. **Run the pipeline:**

   ```bash
   strata --env prod up --yes
   strata --env prod build
   strata --env prod publish
   ```

   Feature tables materialize as `ecommerce.features.<table_name>` in Unity Catalog.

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
