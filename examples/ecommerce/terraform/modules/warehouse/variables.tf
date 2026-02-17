variable "env" {
  description = "Environment name"
  type        = string
}

variable "warehouse_size" {
  description = "SQL Warehouse T-shirt size (e.g. 2X-Small, X-Small, Small, Medium)"
  type        = string
  default     = "2X-Small"
}
