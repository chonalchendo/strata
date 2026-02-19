terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
    aws = {
      source = "hashicorp/aws"
    }
  }
}

# ---------------------------------------------------------------------------
# S3 Storage + Databricks External Location
#
# Creates an S3 bucket, IAM role for cross-account access, a Databricks
# storage credential, and an external location.  The external location URL
# is used as the storage_root for Unity Catalog catalogs.
# ---------------------------------------------------------------------------

resource "aws_s3_bucket" "data" {
  bucket = var.s3_bucket_name

  tags = {
    Project     = "strata-ecommerce"
    Environment = var.env
  }
}

resource "aws_s3_bucket_versioning" "data" {
  bucket = aws_s3_bucket.data.id

  versioning_configuration {
    status = "Enabled"
  }
}

# --- Databricks storage credential + external location ----------------------

resource "databricks_storage_credential" "s3" {
  name = "strata-ecommerce-${var.env}"

  aws_iam_role {
    role_arn = aws_iam_role.databricks.arn
  }

  comment = "Storage credential for ecommerce S3 bucket (${var.env})"
}

resource "databricks_external_location" "s3" {
  name            = "strata-ecommerce-${var.env}"
  url             = "s3://${aws_s3_bucket.data.bucket}"
  credential_name = databricks_storage_credential.s3.name
  comment         = "External location for ecommerce data (${var.env})"
}
