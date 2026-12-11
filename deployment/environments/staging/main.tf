terraform {
  required_version = ">= 1.5.0"

  backend "s3" {
    bucket       = "rj-batch-platform-terraform-state"
    key          = "staging/terraform.tfstate"
    region       = "us-east-1"
    use_lockfile = true
    encrypt      = true
  }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
}

module "data_lake" {
  source = "../../modules/data_lake"

  environment           = "staging"
  region                = var.region
  bucket_name           = var.bucket_name
  glue_database_name    = var.glue_database_name
  athena_workgroup_name = var.athena_workgroup_name
  # dbt CTAS models specify their own external_location under the dbt/ S3 prefix.
  enforce_workgroup_configuration = false
  tags                            = var.tags
}