output "http_path" {
  description = "HTTP path for ODBC/JDBC connections to the SQL Warehouse"
  value       = databricks_sql_endpoint.this.odbc_params[0].path
}

output "id" {
  description = "SQL Warehouse ID"
  value       = databricks_sql_endpoint.this.id
}
