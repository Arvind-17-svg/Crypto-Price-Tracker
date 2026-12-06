# Cost alerts. Applied FIRST (before anything that costs money) and destroyed LAST
# (keep it until the final bill has settled). Separate state from infra/main for that reason.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}

provider "aws" {
  region = "us-east-1" # Budgets and Cost Explorer are global APIs served from us-east-1 (the pipeline uses us-east-2)
  default_tags {
    tags = { project = "complaints-platform" }
  }
}

variable "alert_email" {
  description = "Where cost alerts go. Comes from TF_VAR_alert_email in .env."
  type        = string
}

variable "create_anomaly_monitor" {
  description = "Set to false if the account already has a services anomaly monitor (only one is allowed)."
  type        = bool
  default     = true
}

# Monthly budget. Credits and refunds are excluded so they can't hide real usage.
# MONTHLY because AWS documents exactly when it resets; `make cost` tracks the running total.
# infra/main's kill switch refers to this budget by name.
resource "aws_budgets_budget" "monthly" {
  name         = "complaints-platform-monthly"
  budget_type  = "COST"
  limit_amount = "20"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_types {
    include_credit = false
    include_refund = false
  }

  # Emails at $5, $10, $15 actual spend.
  dynamic "notification" {
    for_each = [5, 10, 15]
    content {
      notification_type          = "ACTUAL"
      threshold                  = notification.value
      threshold_type             = "ABSOLUTE_VALUE"
      comparison_operator        = "GREATER_THAN"
      subscriber_email_addresses = [var.alert_email]
    }
  }

  # Email when the month is forecast to pass $20.
  notification {
    notification_type          = "FORECASTED"
    threshold                  = 20
    threshold_type             = "ABSOLUTE_VALUE"
    comparison_operator        = "GREATER_THAN"
    subscriber_email_addresses = [var.alert_email]
  }
}

# Cost Anomaly Detection (free): emails when a service's daily spend spikes by $1 or more.
resource "aws_ce_anomaly_monitor" "services" {
  count             = var.create_anomaly_monitor ? 1 : 0
  name              = "complaints-platform-services"
  monitor_type      = "DIMENSIONAL"
  monitor_dimension = "SERVICE"
}

resource "aws_ce_anomaly_subscription" "email" {
  count            = var.create_anomaly_monitor ? 1 : 0
  name             = "complaints-platform-anomaly-email"
  frequency        = "DAILY"
  monitor_arn_list = [aws_ce_anomaly_monitor.services[0].arn]

  subscriber {
    type    = "EMAIL"
    address = var.alert_email
  }

  threshold_expression {
    dimension {
      key           = "ANOMALY_TOTAL_IMPACT_ABSOLUTE"
      match_options = ["GREATER_THAN_OR_EQUAL"]
      values        = ["1"]
    }
  }
}
