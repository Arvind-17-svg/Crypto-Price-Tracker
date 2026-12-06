# Ingest Lambda: downloads NHTSA's complaints file and writes one received date to bronze.
# The code needs only Python's standard library and boto3, so the zip is just src/.

locals {
  ingest_name   = "${local.project}-ingest"
  bronze_prefix = local.cfg.lake.bronze_prefix

  # Must match pipeline_yaml_to_env() in src/common/config.py (a test checks this).
  ingest_env = {
    LAKE_BUCKET         = aws_s3_bucket.lake.bucket
    NHTSA_BASE_URL      = local.cfg.source.base_url
    PRODUCT_TYPES       = join(",", local.cfg.source.product_types)
    DROP_FIELDS         = join(",", local.cfg.source.drop_fields)
    INGEST_LAG_DAYS     = tostring(local.cfg.ingest.lag_days)
    MAX_RECORDS_PER_RUN = tostring(local.cfg.ingest.max_records_per_run)
    MAX_TOTAL_RECORDS   = tostring(local.cfg.ingest.max_total_records)
    BRONZE_PREFIX       = local.bronze_prefix
  }
}

# ---- Permissions: an IAM role the Lambda runs as -------------------------------------------------
# Trust policy = WHO may use the role (only Lambda). Permissions = WHAT it may do (logs + bronze files).

resource "aws_iam_role" "ingest" {
  name                  = local.ingest_name
  force_detach_policies = true # so destroy works even after the kill switch attached its policy

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "ingest" {
  name = "ingest"
  role = aws_iam_role.ingest.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.ingest.arn}:*"
      },
      {
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = aws_s3_bucket.lake.arn
        Condition = { StringLike = { "s3:prefix" = "${local.bronze_prefix}*" } }
      },
      {
        # Get: read other days' manifests (total cap). Delete: a rerun clears the day's folder first.
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${aws_s3_bucket.lake.arn}/${local.bronze_prefix}*"
      },
    ]
  })
}

# ---- Logs (created here with 14-day retention; Lambda's own default is "never expire") -------------

resource "aws_cloudwatch_log_group" "ingest" {
  name              = "/aws/lambda/${local.ingest_name}"
  retention_in_days = 14
}

# ---- The function --------------------------------------------------------------------------------

data "archive_file" "src" {
  type        = "zip"
  source_dir  = "${path.module}/../../src"
  output_path = "${path.module}/build/src.zip"
  excludes    = ["**/__pycache__/**", "**/*.egg-info/**"]
}

resource "aws_lambda_function" "ingest" {
  function_name    = local.ingest_name
  role             = aws_iam_role.ingest.arn
  runtime          = "python3.12"
  architectures    = ["arm64"] # Graviton: about 20% cheaper than x86
  handler          = "ingest.handler.lambda_handler"
  filename         = data.archive_file.src.output_path
  source_code_hash = data.archive_file.src.output_base64sha256

  memory_size                    = local.cfg.ingest.lambda_memory_mb
  timeout                        = local.cfg.ingest.lambda_timeout_seconds
  reserved_concurrent_executions = var.lambda_reserved_concurrency

  environment {
    variables = local.ingest_env
  }

  logging_config {
    log_format = "Text" # our code already writes JSON lines
    log_group  = aws_cloudwatch_log_group.ingest.name
  }
}

output "ingest_function_name" {
  value = aws_lambda_function.ingest.function_name
}
