# ---------------------------------------------------------------------------
# Ecommerce Feature Store — Databricks Reference Architecture
#
# Provisions Unity Catalog schemas, grants, and a managed volume for data
# ingestion.  Catalogs must be created manually in the Databricks UI first
# (Free Edition does not support catalog creation via the API).
# ---------------------------------------------------------------------------

provider "databricks" {
  # Reads DATABRICKS_HOST and DATABRICKS_TOKEN from environment variables.
}

# --- Unity Catalog: schemas + grants ----------------------------------------

module "catalogs" {
  source = "./modules/catalogs"
  env    = var.env
}

# --- Managed Volume (seed data ingestion) -----------------------------------

module "volumes" {
  source       = "./modules/volumes"
  env          = var.env
  catalog_name = module.catalogs.ecommerce_catalog
}
