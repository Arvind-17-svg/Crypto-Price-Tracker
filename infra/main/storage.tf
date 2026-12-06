# The data lake: one private bucket, separated by prefix (bronze/, silver/, gold/, batch/, ...).
# Versioning stays off: Iceberg keeps its own history, and versioning would keep paid copies of
# every overwritten file.

resource "aws_s3_bucket" "lake" {
  bucket        = "${local.project}-${local.account_id}-${local.cfg.region}" # bucket names are global
  force_destroy = true                                                       # destroy works even if not empty
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Free S3-managed encryption (KMS keys would cost $1/month each).
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Temporary data deletes itself.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  dynamic "rule" {
    for_each = { "batch/" = 30, "staging/" = 30, "athena-results/" = 7 }
    content {
      id     = "expire-${trimsuffix(rule.key, "/")}"
      status = "Enabled"
      filter {
        prefix = rule.key
      }
      expiration {
        days = rule.value
      }
    }
  }

  # Unfinished multipart uploads are invisible but still billed.
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}
