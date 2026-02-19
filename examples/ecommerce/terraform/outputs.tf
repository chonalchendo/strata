output "ecommerce_catalog" {
  description = "Unity Catalog name for raw / staged ecommerce data"
  value       = module.catalogs.ecommerce_catalog
}

output "features_catalog" {
  description = "Unity Catalog name for materialized feature tables"
  value       = module.catalogs.features_catalog
}

output "volume_path" {
  description = "Managed volume path for seed data ingestion"
  value       = module.volumes.volume_path
}
