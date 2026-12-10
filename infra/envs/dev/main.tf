terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Bucket created by infra/bootstrap. S3 native locking (no DynamoDB table).
  backend "s3" {
    bucket       = "bluesky-rt-tfstate-165289615316"
    key          = "envs/dev/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region              = var.aws_region
  allowed_account_ids = [var.account_id]

  default_tags {
    tags = {
      project = "bluesky-rt"
      env     = "dev"
    }
  }
}

# ---------------------------------------------------------------------------
# Base layer (persistent, no hourly cost)
# ---------------------------------------------------------------------------

module "budgets" {
  source = "../../modules/budgets"

  alert_email                  = var.alert_email
  account_limit_usd            = var.account_budget_limit_usd
  activate_cost_allocation_tag = var.activate_cost_allocation_tag
}

# ---------------------------------------------------------------------------
# Streaming layer (ephemeral, billed per hour). Off by default:
#   terraform apply -var streaming_enabled=true    # start of a work session
#   terraform apply -var streaming_enabled=false   # end of the session
# ---------------------------------------------------------------------------

module "streaming" {
  source = "../../modules/streaming"
  count  = var.streaming_enabled ? 1 : 0
}
