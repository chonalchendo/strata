variable "env" {
  description = "Environment name"
  type        = string
}

variable "s3_bucket_name" {
  description = "S3 bucket name for the landing zone"
  type        = string
}

variable "aws_region" {
  description = "AWS region for S3 resources"
  type        = string
  default     = "us-east-1"
}

variable "databricks_account_id" {
  description = "Databricks account ID (for IAM trust policy)"
  type        = string
  default     = ""
}
