# Silver: a Glue (PySpark) job reads one bronze day and MERGEs it into the complaints_silver Iceberg
# table. The table itself is created by the job (CREATE TABLE IF NOT EXISTS), not by Terraform.
#
# Glue Data Catalog = AWS's Hive-style metastore: databases and tables (schema + S3 location) that
# Glue, Athena and Spark all share. Iceberg keeps its own metadata files in S3; the catalog entry
# just points at the current metadata file.

locals {
  glue_name      = "${local.project}-silver"
  silver         = local.cfg.silver
  components_key = local.cfg.lake.components_key
  glue_script    = "artifacts/glue/glue_job.py"
  glue_libs      = "artifacts/glue/src.zip"
  # Glue 5.0+ ignores the old continuous-log arguments; logs go to /aws-glue/jobs/error unless a
  # custom prefix is set. With the prefix, the first run (2026-12-02) created <prefix>/error and
  # <prefix>/output itself, with no retention. They're imported below and given 14-day retention.
  glue_log_prefix = "/aws-glue/jobs/${local.glue_name}"
}

resource "aws_cloudwatch_log_group" "glue" {
  for_each          = toset(["error", "output"])
  name              = "${local.glue_log_prefix}/${each.key}"
  retention_in_days = 14
}

import {
  for_each = toset(["error", "output"])
  to       = aws_cloudwatch_log_group.glue[each.key]
  id       = "${local.glue_log_prefix}/${each.key}"
}

resource "aws_glue_catalog_database" "lake" {
  name        = local.silver.database
  description = "complaints-platform silver and gold tables (Iceberg)"
}

# ---- Code and config the job reads from S3 -------------------------------------------------------

resource "aws_s3_object" "glue_script" {
  bucket      = aws_s3_bucket.lake.bucket
  key         = local.glue_script
  source      = "${path.module}/../../src/transform/glue_job.py"
  source_hash = filemd5("${path.module}/../../src/transform/glue_job.py")
}

resource "aws_s3_object" "glue_libs" { # the same src/ zip the Lambda uses (common/, ingest/, transform/)
  bucket      = aws_s3_bucket.lake.bucket
  key         = local.glue_libs
  source      = data.archive_file.src.output_path
  source_hash = data.archive_file.src.output_md5
}

resource "aws_s3_object" "components" { # config/components.yaml as JSON, so the job needs no YAML library
  bucket       = aws_s3_bucket.lake.bucket
  key          = local.components_key
  content      = jsonencode(yamldecode(file("${path.module}/../../config/components.yaml")))
  content_type = "application/json"
}

# ---- Permissions ---------------------------------------------------------------------------------

resource "aws_iam_role" "glue" {
  name                  = local.glue_name
  force_detach_policies = true

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "glue" {
  name = "silver"
  role = aws_iam_role.glue.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = aws_s3_bucket.lake.arn
        Condition = { StringLike = { "s3:prefix" = ["${local.bronze_prefix}*", "${local.silver.location_prefix}*", "artifacts/*"] } }
      },
      {
        Sid      = "ReadInputs"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = ["${aws_s3_bucket.lake.arn}/${local.bronze_prefix}*", "${aws_s3_bucket.lake.arn}/artifacts/*"]
      },
      {
        Sid      = "WriteSilver" # Iceberg data + metadata files
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = "${aws_s3_bucket.lake.arn}/${local.silver.location_prefix}*"
      },
      {
        Sid    = "Catalog"
        Effect = "Allow"
        Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable"]
        Resource = [
          "arn:aws:glue:${local.cfg.region}:${local.account_id}:catalog",
          aws_glue_catalog_database.lake.arn,
          "arn:aws:glue:${local.cfg.region}:${local.account_id}:table/${local.silver.database}/*",
        ]
      },
      {
        Sid      = "Logs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:${local.cfg.region}:${local.account_id}:log-group:${local.glue_log_prefix}*"
      },
    ]
  })
}

# ---- The job -------------------------------------------------------------------------------------

resource "aws_glue_job" "silver" {
  name              = local.glue_name
  role_arn          = aws_iam_role.glue.arn
  glue_version      = local.silver.glue_version
  worker_type       = "G.1X"
  number_of_workers = local.silver.workers
  execution_class   = "FLEX" # spare capacity: cheaper, may start a little later
  timeout           = local.silver.timeout_minutes
  max_retries       = 0

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  # DATE_RECEIVED has no default on purpose: every run must pass it (make run-silver DATE=...).
  default_arguments = {
    "--job-language"           = "python"
    "--datalake-formats"       = "iceberg"
    "--extra-py-files"         = "s3://${aws_s3_bucket.lake.bucket}/${aws_s3_object.glue_libs.key}"
    "--job-bookmark-option"    = "job-bookmark-disable" # we pass the day explicitly instead
    "--custom-logGroup-prefix" = local.glue_log_prefix
    "--LAKE_BUCKET"            = aws_s3_bucket.lake.bucket
    "--BRONZE_PREFIX"          = local.bronze_prefix
    "--DATABASE"               = aws_glue_catalog_database.lake.name
    "--TABLE"                  = local.silver.table
    "--LOCATION_PREFIX"        = local.silver.location_prefix
    "--COMPONENTS_KEY"         = aws_s3_object.components.key
  }

  depends_on = [aws_iam_role_policy.glue]
}

# ---- Athena: a workgroup with a hard per-query scan limit ------------------------------------------

resource "aws_athena_workgroup" "lake" {
  name          = local.project
  force_destroy = true # lets destroy remove it even with query history

  configuration {
    enforce_workgroup_configuration    = true               # clients can't override these settings
    bytes_scanned_cutoff_per_query     = 1024 * 1024 * 1024 # 1 GB: a query scanning more is cancelled
    publish_cloudwatch_metrics_enabled = false

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/" # expires after 7 days
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

output "glue_job_name" {
  value = aws_glue_job.silver.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}
