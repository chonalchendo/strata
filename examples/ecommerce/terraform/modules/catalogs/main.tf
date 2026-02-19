terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

# ---------------------------------------------------------------------------
# Unity Catalog: grants
#
# Catalogs and schemas are created by scripts/setup_catalogs.py (the REST API
# used by Terraform does not support catalog creation on Free Edition).
# This module manages grants on the pre-existing catalogs.
# ---------------------------------------------------------------------------

locals {
  ecommerce_catalog = "ecommerce_${var.env}"
  features_catalog  = "features_${var.env}"
}

data "databricks_current_user" "me" {}

resource "databricks_grants" "ecommerce" {
  catalog = local.ecommerce_catalog

  grant {
    principal  = data.databricks_current_user.me.user_name
    privileges = ["ALL_PRIVILEGES"]
  }
}

resource "databricks_grants" "features" {
  catalog = local.features_catalog

  grant {
    principal  = data.databricks_current_user.me.user_name
    privileges = ["ALL_PRIVILEGES"]
  }
}
