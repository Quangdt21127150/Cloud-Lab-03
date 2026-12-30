#!/usr/bin/env bash
# Dọn tài nguyên sau khi demo: tắt các cluster Lab03 còn chạy và (tuỳ chọn) xoá bucket.
#   BUCKET=lab03-spark-<mssv> REGION=ap-southeast-1 bash aws/cleanup_emr.sh            # chỉ tắt cluster
#   BUCKET=lab03-spark-<mssv> REGION=ap-southeast-1 DELETE_BUCKET=1 bash aws/cleanup_emr.sh
set -euo pipefail
: "${BUCKET:?Hãy đặt BUCKET}"
export AWS_DEFAULT_REGION="${REGION:-ap-southeast-1}" AWS_PAGER=""

IDS=$(aws emr list-clusters --active --query "Clusters[?starts_with(Name,'Lab03-HCMUS')].Id" --output text)
if [[ -n "$IDS" ]]; then
  echo "Terminate: $IDS"; aws emr terminate-clusters --cluster-ids $IDS
else
  echo "Không còn cluster Lab03 nào đang chạy."
fi

if [[ "${DELETE_BUCKET:-0}" == "1" ]]; then
  echo "Xoá s3://$BUCKET"; aws s3 rb "s3://$BUCKET" --force
fi
