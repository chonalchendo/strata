output "bucket_name" {
  description = "S3 bucket name"
  value       = aws_s3_bucket.data.bucket
}

output "bucket_url" {
  description = "S3 bucket URL (s3://...)"
  value       = "s3://${aws_s3_bucket.data.bucket}"
}

output "external_location_url" {
  description = "Databricks external location URL"
  value       = databricks_external_location.s3.url
}
