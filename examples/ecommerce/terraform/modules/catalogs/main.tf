# ---------------------------------------------------------------------------
# Unity Catalog: catalogs and schemas
#
# Two catalogs isolate concerns:
#   ecommerce_<env>  — raw/staged/gold layers for source data
#   features_<env>   — materialized feature tables managed by Strata
# ---------------------------------------------------------------------------

# Fetch the identity of the caller so we can grant ALL_PRIVILEGES.
data "databricks_current_user" "me" {}

# --- Ecommerce catalog -------------------------------------------------------

resource "databricks_catalog" "ecommerce" {
  name    = "ecommerce_${var.env}"
  comment = "Raw, staged, and gold ecommerce data (${var.env})"
}

resource "databricks_grants" "ecommerce" {
  catalog = databricks_catalog.ecommerce.name

  grant {
    principal  = data.databricks_current_user.me.user_name
    privileges = ["ALL_PRIVILEGES"]
  }
}

resource "databricks_schema" "landing" {
  catalog_name = databricks_catalog.ecommerce.name
  name         = "landing"
  comment      = "Raw ingested data before any transformation"
}

resource "databricks_schema" "staging" {
  catalog_name = databricks_catalog.ecommerce.name
  name         = "staging"
  comment      = "Cleaned and conformed data"
}

resource "databricks_schema" "gold" {
  catalog_name = databricks_catalog.ecommerce.name
  name         = "gold"
  comment      = "Business-level aggregates and curated tables"
}

# --- Features catalog ---------------------------------------------------------

resource "databricks_catalog" "features" {
  name    = "features_${var.env}"
  comment = "Materialized feature tables managed by Strata (${var.env})"
}

resource "databricks_grants" "features" {
  catalog = databricks_catalog.features.name

  grant {
    principal  = data.databricks_current_user.me.user_name
    privileges = ["ALL_PRIVILEGES"]
  }
}

resource "databricks_schema" "store" {
  catalog_name = databricks_catalog.features.name
  name         = "store"
  comment      = "Strata feature store output tables"
}

resource "databricks_schema" "sources" {
  catalog_name = databricks_catalog.features.name
  name         = "sources"
  comment      = "Registered source tables for Strata"
}
