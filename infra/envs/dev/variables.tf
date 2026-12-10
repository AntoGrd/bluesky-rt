variable "aws_region" {
  description = "Project region."
  type        = string
  default     = "us-east-1"
}

variable "account_id" {
  description = "Only AWS account this stack may touch (guard against the wrong profile)."
  type        = string
  default     = "165289615316"
}

variable "alert_email" {
  description = "Budget alert recipient. Set it in terraform.auto.tfvars (ignored by Git)."
  type        = string
  sensitive   = true
}

variable "account_budget_limit_usd" {
  description = "Monthly limit of the account-wide budget (bluesky-rt + air-quality-ml)."
  type        = number
  default     = 30
}

variable "activate_cost_allocation_tag" {
  description = "Activate the `project` cost allocation tag (second apply, once the tag is known to Billing)."
  type        = bool
  default     = false
}

variable "streaming_enabled" {
  description = "Create the hourly-billed streaming resources (Kinesis...). Off outside work sessions."
  type        = bool
  default     = false
}
