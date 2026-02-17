output "volume_path" {
  description = "Volume path for uploading seed data (use in Databricks CLI or UI)"
  value       = "/Volumes/${var.catalog_name}/landing/${databricks_volume.seed.name}"
}
