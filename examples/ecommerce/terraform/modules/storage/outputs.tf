output "bucket_name" {
  description = "S3 bucket name for the landing zone"
  value       = aws_s3_bucket.landing.bucket
}

output "external_location_url" {
  description = "Databricks external location URL (s3://...)"
  value       = databricks_external_location.landing.url
}
