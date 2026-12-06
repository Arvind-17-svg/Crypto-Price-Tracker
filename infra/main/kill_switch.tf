# Kill switch: when ACTUAL monthly spend passes $18, AWS Budgets attaches a deny-all policy to the
# pipeline roles and the CLI user, so nothing can keep spending. Your university console login is
# not affected. To undo: Budgets console -> the action -> "Reverse action".

locals {
  blocked_roles = [aws_iam_role.ingest.name, aws_iam_role.glue.name] # add every new pipeline role here
  blocked_users = ["Complaint-DataPlatform"]                         # CLI user (created by hand, outside Terraform)
}

resource "aws_iam_policy" "deny_all" {
  name = "${local.project}-budget-deny-all"
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Deny", Action = "*", Resource = "*" }]
  })
}

# The role AWS Budgets uses to attach that policy, and nothing else.
resource "aws_iam_role" "budgets_action" {
  name = "${local.project}-budgets-action"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "budgets.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "budgets_action" {
  name = "attach-deny-policy"
  role = aws_iam_role.budgets_action.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:AttachUserPolicy", "iam:DetachUserPolicy"]
      Resource = concat(
        [for r in local.blocked_roles : "arn:aws:iam::${local.account_id}:role/${r}"],
        [for u in local.blocked_users : "arn:aws:iam::${local.account_id}:user/${u}"],
      )
      Condition = { ArnEquals = { "iam:PolicyARN" = aws_iam_policy.deny_all.arn } }
    }]
  })
}

resource "aws_budgets_budget_action" "kill_switch" {
  budget_name        = "complaints-platform-monthly" # created in infra/bootstrap
  action_type        = "APPLY_IAM_POLICY"
  approval_model     = "AUTOMATIC"
  notification_type  = "ACTUAL"
  execution_role_arn = aws_iam_role.budgets_action.arn

  action_threshold {
    action_threshold_type  = "ABSOLUTE_VALUE"
    action_threshold_value = 18
  }

  definition {
    iam_action_definition {
      policy_arn = aws_iam_policy.deny_all.arn
      roles      = local.blocked_roles
      users      = local.blocked_users
    }
  }

  subscriber {
    subscription_type = "EMAIL"
    address           = var.alert_email
  }

  depends_on = [aws_iam_role_policy.budgets_action]
}
