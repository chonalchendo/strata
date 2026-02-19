terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

# ---------------------------------------------------------------------------
# Databricks SQL Warehouse
#
# A cost-optimized warehouse sized for feature engineering workloads.
# auto_stop_mins = 10 keeps costs low during iterative development.
# ---------------------------------------------------------------------------

resource "databricks_sql_endpoint" "this" {
  name                      = "strata-ecommerce-${var.env}"
  cluster_size              = var.warehouse_size
  auto_stop_mins            = 10
  enable_serverless_compute = false
  spot_instance_policy      = "COST_OPTIMIZED"

  tags {
    custom_tags {
      key   = "project"
      value = "strata-ecommerce"
    }
    custom_tags {
      key   = "env"
      value = var.env
    }
  }
}
