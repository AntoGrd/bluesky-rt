# Ephemeral layer, billed per hour: switched on for work sessions only
# (`streaming_enabled = true`), switched off afterwards. Later phases add Firehose,
# the Lambda event source mapping and the Fargate service here.
#
# Cost of this module today: 1 provisioned shard = 0.015 $/h (~0.36 $/day) + PUT units.

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

variable "name_prefix" {
  type    = string
  default = "bluesky-rt"
}

variable "shard_count" {
  description = "Number of provisioned shards. Increasing it requires explicit approval."
  type        = number
  default     = 1

  validation {
    condition     = var.shard_count >= 1 && var.shard_count <= 2
    error_message = "Budget guardrail: 1 or 2 shards only."
  }
}

variable "retention_hours" {
  description = "24 h is the minimum and the cheapest (no extended retention fee)."
  type        = number
  default     = 24
}

resource "aws_kinesis_stream" "events" {
  name             = "${var.name_prefix}-events"
  shard_count      = var.shard_count
  retention_period = var.retention_hours

  # PROVISIONED only: on-demand modes are forbidden by the budget rules.
  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis" # AWS managed key: no KMS key fee

  shard_level_metrics = [] # enhanced shard metrics are billed: off by default
}

output "stream_name" {
  value = aws_kinesis_stream.events.name
}

output "stream_arn" {
  value = aws_kinesis_stream.events.arn
}
