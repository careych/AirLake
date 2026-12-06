# The live path writes immutable observation and projection objects and swaps
# the current pointer with If-Match; versioning keeps every replaced pointer.
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.this["lake"].id
  versioning_configuration {
    status = "Enabled"
  }
}
