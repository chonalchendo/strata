variable "env" {
  description = "Environment name, used as suffix for catalogs and resource names"
  type        = string
  default     = "dev"
}

variable "databricks_host" {
  description = "Databricks workspace URL (e.g. https://dbc-xxxxx.cloud.databricks.com)"
  type        = string
}

variable "databricks_token" {
  description = "Databricks personal access token"
  type        = string
  sensitive   = true
}

variable "warehouse_size" {
  description = "SQL Warehouse T-shirt size"
  type        = string
  default     = "2X-Small"
}

variable "enable_s3_landing" {
  description = "Whether to provision an S3 landing zone (advanced; not needed for Free Edition)"
  type        = bool
  default     = false
}

variable "s3_bucket_name" {
  description = "S3 bucket name for the landing zone (only used when enable_s3_landing = true)"
  type        = string
  default     = ""
}

variable "aws_region" {
  description = "AWS region for S3 resources"
  type        = string
  default     = "us-east-1"
}
