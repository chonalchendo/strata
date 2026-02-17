output "ecommerce_catalog" {
  description = "Name of the ecommerce catalog"
  value       = databricks_catalog.ecommerce.name
}

output "features_catalog" {
  description = "Name of the features catalog"
  value       = databricks_catalog.features.name
}
