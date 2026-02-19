# ---------------------------------------------------------------------------
# IAM Role for Databricks cross-account S3 access
#
# The trust policy allows the Databricks control plane to assume this role.
# You need your Databricks account ID (found in Account Console → Settings).
# ---------------------------------------------------------------------------

resource "aws_iam_role" "databricks" {
  name = "strata-ecommerce-databricks-${var.env}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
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

resource "aws_iam_role_policy" "s3_access" {
  name = "strata-ecommerce-s3-access-${var.env}"
  role = aws_iam_role.databricks.id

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
