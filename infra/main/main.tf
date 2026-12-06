# Everything except the budget. Files: main.tf (setup), storage.tf, lambda.tf, kill_switch.tf.
# Settings come from config/pipeline.yaml, the same file the Python code reads.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.4" }
  }
}

locals {
  cfg     = yamldecode(file("${path.module}/../../config/pipeline.yaml"))
  project = local.cfg.project
}

provider "aws" {
  region = local.cfg.region
  default_tags {
    tags = { project = local.project }
  }
}

variable "alert_email" {
  description = "Where kill-switch emails go. Comes from TF_VAR_alert_email in .env."
  type        = string
}

variable "lambda_reserved_concurrency" {
  description = "Max copies of a Lambda running at once. Use -1 if apply fails because the account limit is 10."
  type        = number
  default     = 1
}

data "aws_caller_identity" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
}
