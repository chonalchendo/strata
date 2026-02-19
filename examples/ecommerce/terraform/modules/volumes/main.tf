terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

# ---------------------------------------------------------------------------
# Managed Volume for seed data ingestion
#
# On Databricks Free Edition there is no cloud storage access, so we use a
# Unity Catalog managed volume as the ingestion path.  Upload CSV/Parquet
# seed files here, then register them as Strata source tables.
# ---------------------------------------------------------------------------

resource "databricks_volume" "seed" {
  name         = "seed"
  catalog_name = var.catalog_name
  schema_name  = "landing"
  volume_type  = "MANAGED"
  comment      = "Seed data for ecommerce feature pipeline (${var.env})"
}
