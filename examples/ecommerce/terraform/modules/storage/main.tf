# ---------------------------------------------------------------------------
# S3 Landing Zone (Advanced)
#
# For teams with AWS access this module provisions:
#   1. An S3 bucket with versioning for raw data landing
#   2. A Databricks storage credential backed by an IAM role
#   3. An external location so Databricks can read from the bucket
#
# This is NOT required for Databricks Free Edition -- use the managed
# volume (volumes module) instead.
# ---------------------------------------------------------------------------

resource "aws_s3_bucket" "landing" {
  bucket = var.s3_bucket_name

  tags = {
    Project     = "strata-ecommerce"
    Environment = var.env
  }
}

resource "aws_s3_bucket_versioning" "landing" {
  bucket = aws_s3_bucket.landing.id

  versioning_configuration {
    status = "Enabled"
  }
}

# --- Databricks external location ---------------------------------------------

resource "databricks_storage_credential" "landing" {
  name = "strata-ecommerce-landing-${var.env}"

  aws_iam_role {
    role_arn = aws_iam_role.databricks_landing.arn
  }

  comment = "Storage credential for ecommerce landing zone (${var.env})"
}

resource "databricks_external_location" "landing" {
  name            = "strata-ecommerce-landing-${var.env}"
  url             = "s3://${aws_s3_bucket.landing.bucket}/"
  credential_name = databricks_storage_credential.landing.name
  comment         = "External location for ecommerce raw data landing (${var.env})"
}
