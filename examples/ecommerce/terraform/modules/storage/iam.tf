# ---------------------------------------------------------------------------
# IAM Role for Databricks to access the S3 landing bucket
#
# The trust policy allows the Databricks control plane to assume this role.
# The permission policy grants the minimum S3 actions needed for reading
# and writing landing data.
# ---------------------------------------------------------------------------

data "aws_caller_identity" "current" {}

resource "aws_iam_role" "databricks_landing" {
  name = "strata-ecommerce-databricks-landing-${var.env}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          # The Databricks control plane assumes this role.
          # Replace with your Databricks account ID if using a dedicated
          # deployment (non-shared control plane).
          AWS = "arn:aws:iam::${var.databricks_account_id}:root"
        }
        Action = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "sts:ExternalId" = var.databricks_account_id
          }
        }
      }
    ]
  })

  tags = {
    Project     = "strata-ecommerce"
    Environment = var.env
  }
}

resource "aws_iam_role_policy" "databricks_landing_s3" {
  name = "strata-ecommerce-s3-access-${var.env}"
  role = aws_iam_role.databricks_landing.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket",
          "s3:GetBucketLocation",
        ]
        Resource = [
          "arn:aws:s3:::${var.s3_bucket_name}",
          "arn:aws:s3:::${var.s3_bucket_name}/*",
        ]
      }
    ]
  })
}
