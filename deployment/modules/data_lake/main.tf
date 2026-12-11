# S3 bucket for this environment (raw and curated stored as prefixes)
resource "aws_s3_bucket" "data_lake" {
  bucket = var.bucket_name

  tags = merge(
    var.tags,
    {
      Name        = var.bucket_name
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  )
}

resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Glue Data Catalog database
resource "aws_glue_catalog_database" "default" {
  name         = var.glue_database_name
  description  = "Glue database for ${var.environment} ELT pipeline"
  location_uri = "s3://${var.bucket_name}/${var.curated_prefix}"

  tags = merge(
    var.tags,
    {
      Name        = var.glue_database_name
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  )
}

# Athena workgroup for querying curated data
resource "aws_athena_workgroup" "default" {
  name        = var.athena_workgroup_name
  description = "Athena workgroup for ${var.environment} ELT pipeline"

  configuration {
    enforce_workgroup_configuration    = var.enforce_workgroup_configuration
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${var.bucket_name}/${var.curated_prefix}athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  tags = merge(
    var.tags,
    {
      Name        = var.athena_workgroup_name
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  )
}