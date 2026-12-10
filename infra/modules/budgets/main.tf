# Cost guardrails: one budget filtered on the project tag, one on the whole account.
# Credits are EXCLUDED (include_credit = false): otherwise the net cost stays at 0 $
# while credits remain and the alerts never fire.

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

variable "alert_email" {
  description = "Recipient of the budget alerts."
  type        = string
  sensitive   = true
}

variable "project_tag_value" {
  description = "Value of the `project` tag to filter on."
  type        = string
  default     = "bluesky-rt"
}

variable "project_limit_usd" {
  description = "Monthly limit of the project budget."
  type        = number
  default     = 50
}

variable "project_alert_thresholds_usd" {
  description = "Absolute amounts (USD of actual cost) that trigger a project alert."
  type        = list(number)
  default     = [20, 50]
}

variable "account_limit_usd" {
  description = "Monthly limit of the account-wide budget (all projects, all regions)."
  type        = number
  default     = 30
}

variable "account_alert_thresholds_percent" {
  description = "Percentages of the account limit that trigger an alert."
  type        = list(number)
  default     = [50, 80, 100]
}

variable "activate_cost_allocation_tag" {
  description = <<-EOT
    Activate the `project` cost allocation tag. Billing only knows a tag once tagged
    resources exist (up to 24 h): enable this on a second apply.
  EOT
  type        = bool
  default     = false
}

locals {
  # Credits and refunds excluded, everything else included.
  cost_types = {
    include_credit             = false
    include_refund             = false
    include_discount           = true
    include_other_subscription = true
    include_recurring          = true
    include_subscription       = true
    include_support            = true
    include_tax                = true
    include_upfront            = true
    use_amortized              = false
    use_blended                = false
  }
}

resource "aws_ce_cost_allocation_tag" "project" {
  count = var.activate_cost_allocation_tag ? 1 : 0

  tag_key = "project"
  status  = "Active"
}

resource "aws_budgets_budget" "project" {
  name         = "bluesky-rt-project"
  budget_type  = "COST"
  limit_amount = tostring(var.project_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = [format("user:project$%s", var.project_tag_value)]
  }

  cost_types {
    include_credit             = local.cost_types.include_credit
    include_refund             = local.cost_types.include_refund
    include_discount           = local.cost_types.include_discount
    include_other_subscription = local.cost_types.include_other_subscription
    include_recurring          = local.cost_types.include_recurring
    include_subscription       = local.cost_types.include_subscription
    include_support            = local.cost_types.include_support
    include_tax                = local.cost_types.include_tax
    include_upfront            = local.cost_types.include_upfront
    use_amortized              = local.cost_types.use_amortized
    use_blended                = local.cost_types.use_blended
  }

  dynamic "notification" {
    for_each = var.project_alert_thresholds_usd
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "ABSOLUTE_VALUE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.alert_email]
    }
  }
}

resource "aws_budgets_budget" "account" {
  name         = "account-total-excluding-credits"
  budget_type  = "COST"
  limit_amount = tostring(var.account_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_types {
    include_credit             = local.cost_types.include_credit
    include_refund             = local.cost_types.include_refund
    include_discount           = local.cost_types.include_discount
    include_other_subscription = local.cost_types.include_other_subscription
    include_recurring          = local.cost_types.include_recurring
    include_subscription       = local.cost_types.include_subscription
    include_support            = local.cost_types.include_support
    include_tax                = local.cost_types.include_tax
    include_upfront            = local.cost_types.include_upfront
    use_amortized              = local.cost_types.use_amortized
    use_blended                = local.cost_types.use_blended
  }

  dynamic "notification" {
    for_each = var.account_alert_thresholds_percent
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.alert_email]
    }
  }

  # Early warning: the forecast for the month will exceed the limit.
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.alert_email]
  }
}
