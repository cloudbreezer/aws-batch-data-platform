variable "environment" {
  description = "Environment name (staging or production)"
  type        = string
}

variable "region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "bucket_name" {
  description = "S3 bucket name for this environment (raw and curated stored as prefixes)"
  type        = string
}

variable "raw_prefix" {
  description = "Prefix for raw extracted data within the bucket"
  type        = string
  default     = "raw/"
}

variable "curated_prefix" {
  description = "Prefix for curated Parquet data within the bucket"
  type        = string
  default     = "curated/"
}

variable "glue_database_name" {
  description = "Glue Data Catalog database name"
  type        = string
}

variable "athena_workgroup_name" {
  description = "Athena workgroup name"
  type        = string
}

variable "enforce_workgroup_configuration" {
  description = "Whether Athena overrides client-side query result and CTAS settings"
  type        = bool
  default     = true
}

variable "tags" {
  description = "Tags to apply to all resources"
  type        = map(string)
  default     = {}
}