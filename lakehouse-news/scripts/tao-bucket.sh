#!/bin/sh
# Tạo bucket trên RustFS nếu chưa có (chạy một lần lúc khởi động)
set -e
URL="http://rustfs:9000/${S3_BUCKET}"
SIGN="--aws-sigv4 aws:amz:us-east-1:s3 --user ${S3_ACCESS_KEY}:${S3_SECRET_KEY}"
code=$(curl -s -o /dev/null -w '%{http_code}' $SIGN -I "$URL")
if [ "$code" = "200" ]; then echo "Bucket ${S3_BUCKET} đã có"; exit 0; fi
curl -sf $SIGN -X PUT "$URL" && echo "Đã tạo bucket ${S3_BUCKET}"
