variable "minio_endpoint" {
  description = "Adresse de MinIO vue depuis la machine hôte"
  type        = string
  default     = "localhost:9000"
}

variable "minio_user" {
  type    = string
  default = "minioadmin"
}

variable "minio_password" {
  type      = string
  default   = "minioadmin"
  sensitive = true
}

variable "bucket_name" {
  type    = string
  default = "lakehouse"
}
