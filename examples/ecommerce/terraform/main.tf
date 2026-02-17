# ---------------------------------------------------------------------------
# Ecommerce Feature Store — Databricks Reference Architecture
#
# Provisions Unity Catalog objects, a SQL Warehouse, and (optionally) an S3
# landing zone.  For Databricks Free Edition the volumes module provides a
# managed volume for data ingestion — no cloud storage setup required.
# ---------------------------------------------------------------------------

provider "databricks" {
  host  = var.databricks_host
  token = var.databricks_token
}

# Only configure AWS when the S3 landing zone is enabled.
provider "aws" {
  region = var.aws_region
}

# --- Unity Catalog: catalogs + schemas ----------------------------------------

module "catalogs" {
  source = "./modules/catalogs"
  env    = var.env
}

# --- SQL Warehouse ------------------------------------------------------------

module "warehouse" {
  source         = "./modules/warehouse"
  env            = var.env
  warehouse_size = var.warehouse_size
}

# --- Managed Volume (Free Edition ingestion path) -----------------------------

module "volumes" {
  source       = "./modules/volumes"
  env          = var.env
  catalog_name = module.catalogs.ecommerce_catalog
}

# --- S3 Landing Zone (advanced, optional) -------------------------------------

module "storage" {
  source = "./modules/storage"
  count  = var.enable_s3_landing ? 1 : 0

  env            = var.env
  s3_bucket_name = var.s3_bucket_name
  aws_region     = var.aws_region
}
