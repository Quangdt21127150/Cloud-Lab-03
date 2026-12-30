#!/usr/bin/env bash
# =====================================================================================
# Lab 03 - Phần 4: chạy chương trình đếm "HCMUS" trên Amazon EMR (Spark on YARN).
#
# Script làm trọn vòng đời (chi phí ước tính ~0,2-0,4 USD cho một lần chạy ~15-20 phút):
#   1. Tạo S3 bucket, upload code + dữ liệu parquet
#   2. Tạo EMR cluster 1 Primary + 2 Core (m5.xlarge) kèm 2 Spark step, tự tắt khi xong
#        step 1: kiểm thử trên tests/sample.parquet (đáp án biết trước: HCMUS = 5 lần / 3 bài)
#        step 2: đếm trên toàn bộ datasets/*.parquet (Simple Wikipedia)
#   3. Chờ cluster chạy xong & tự terminate, tải log stdout của step và kết quả về outputs/emr/
#
# Yêu cầu: AWS CLI v2 đã `aws configure` (hoặc chạy trong AWS CloudShell), quyền EMR/S3/IAM.
# Cách chạy (từ thư mục gốc Lab03, Git Bash hoặc CloudShell):
#   BUCKET=lab03-spark-<mssv> REGION=ap-southeast-1 bash aws/run_emr.sh
# Biến tuỳ chọn: RELEASE_LABEL (mặc định: emr-7.x mới nhất), INSTANCE_TYPE (m5.xlarge),
#                CORE_COUNT (2), SKIP_UPLOAD=1 (đã upload dữ liệu trước đó)
# =====================================================================================
set -euo pipefail

: "${BUCKET:?Hãy đặt BUCKET, ví dụ BUCKET=lab03-spark-<mssv>}"
REGION="${REGION:-ap-southeast-1}"
INSTANCE_TYPE="${INSTANCE_TYPE:-m5.xlarge}"
CORE_COUNT="${CORE_COUNT:-2}"
RUN_ID="run-$(date +%Y%m%d-%H%M%S)"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/outputs/emr/$RUN_ID"
export AWS_DEFAULT_REGION="$REGION" AWS_PAGER=""
mkdir -p "$OUT"
log() { printf '\n[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

log "Tài khoản AWS đang dùng:"
aws sts get-caller-identity --query '{Account:Account,Arn:Arn}' --output table

# ---------------------------------------------------------------- phiên bản EMR
if [[ -z "${RELEASE_LABEL:-}" ]]; then
  RELEASE_LABEL=$(aws emr list-release-labels --filters Prefix=emr-7 \
                  --query 'ReleaseLabels[0]' --output text)
fi
log "EMR release: $RELEASE_LABEL  |  ${INSTANCE_TYPE}: 1 primary + ${CORE_COUNT} core  |  region $REGION"

# ---------------------------------------------------------------- S3 + upload
if ! aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  log "Tạo bucket s3://$BUCKET"
  if [[ "$REGION" == "us-east-1" ]]; then
    aws s3api create-bucket --bucket "$BUCKET"
  else
    aws s3api create-bucket --bucket "$BUCKET" --create-bucket-configuration LocationConstraint="$REGION"
  fi
  aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
fi

log "Upload code"
aws s3 cp "$ROOT/src/hcmus_count.py" "s3://$BUCKET/code/hcmus_count.py"
if [[ "${SKIP_UPLOAD:-0}" != "1" ]]; then
  log "Upload dữ liệu (chỉ các file parquet, ~161 MB)"
  aws s3 cp "$ROOT/datasets/" "s3://$BUCKET/datasets/" --recursive --exclude "*" --include "*.parquet"
  aws s3 cp "$ROOT/tests/sample.parquet" "s3://$BUCKET/tests/sample.parquet"
fi
aws s3 ls "s3://$BUCKET/datasets/" --human-readable

# ---------------------------------------------------------------- IAM roles mặc định
aws iam get-role --role-name EMR_DefaultRole >/dev/null 2>&1 || aws emr create-default-roles >/dev/null
aws iam get-role --role-name EMR_EC2_DefaultRole >/dev/null 2>&1 || aws emr create-default-roles >/dev/null

# ---------------------------------------------------------------- steps
cat > "$OUT/steps.json" <<EOF
[
  {
    "Type": "Spark", "Name": "1-sample-test", "ActionOnFailure": "CONTINUE",
    "Args": ["--deploy-mode", "client",
             "s3://$BUCKET/code/hcmus_count.py",
             "--input", "s3://$BUCKET/tests/sample.parquet",
             "--output", "s3://$BUCKET/output/$RUN_ID/sample",
             "--phrases", "HCMUS"]
  },
  {
    "Type": "Spark", "Name": "2-hcmus-wikipedia", "ActionOnFailure": "CONTINUE",
    "Args": ["--deploy-mode", "client",
             "--conf", "spark.sql.shuffle.partitions=16",
             "s3://$BUCKET/code/hcmus_count.py",
             "--input", "s3://$BUCKET/datasets/",
             "--output", "s3://$BUCKET/output/$RUN_ID/wikipedia"]
  }
]
EOF

# ---------------------------------------------------------------- tạo cluster
log "Tạo EMR cluster (tự terminate sau khi chạy xong các step)"
CLUSTER_ID=$(aws emr create-cluster \
  --name "Lab03-HCMUS-$RUN_ID" \
  --release-label "$RELEASE_LABEL" \
  --applications Name=Spark \
  --instance-groups \
      InstanceGroupType=MASTER,InstanceCount=1,InstanceType="$INSTANCE_TYPE" \
      InstanceGroupType=CORE,InstanceCount="$CORE_COUNT",InstanceType="$INSTANCE_TYPE" \
  --use-default-roles \
  --log-uri "s3://$BUCKET/logs/" \
  --steps "file://$OUT/steps.json" \
  --auto-terminate \
  --tags Project=Lab03 \
  --query ClusterId --output text)
echo "$CLUSTER_ID" > "$OUT/cluster_id.txt"
log "Cluster: $CLUSTER_ID  (Console: https://$REGION.console.aws.amazon.com/emr/home?region=$REGION#/clusterDetails/$CLUSTER_ID)"

# theo dõi trạng thái cho đến khi cluster kết thúc
while true; do
  STATE=$(aws emr describe-cluster --cluster-id "$CLUSTER_ID" --query Cluster.Status.State --output text)
  STEPS=$(aws emr list-steps --cluster-id "$CLUSTER_ID" --query 'Steps[].[Name,Status.State]' --output text | tr '\t\n' ': ')
  printf '[%s] cluster=%-22s steps: %s\n' "$(date +%H:%M:%S)" "$STATE" "$STEPS"
  [[ "$STATE" == TERMINATED* ]] && break
  sleep 30
done

aws emr describe-cluster --cluster-id "$CLUSTER_ID" > "$OUT/describe_cluster.json"
aws emr list-steps --cluster-id "$CLUSTER_ID" > "$OUT/list_steps.json"
aws emr list-instances --cluster-id "$CLUSTER_ID" \
  --query 'Instances[].{Id:Ec2InstanceId,Type:InstanceType,Group:InstanceGroupId,PrivateDns:PrivateDnsName,State:Status.State}' \
  --output table | tee "$OUT/instances.txt"

# ---------------------------------------------------------------- log + kết quả
log "Tải log stdout của các step và kết quả"
for SID in $(aws emr list-steps --cluster-id "$CLUSTER_ID" --query 'Steps[].Id' --output text); do
  NAME=$(aws emr describe-step --cluster-id "$CLUSTER_ID" --step-id "$SID" --query Step.Name --output text)
  for f in stdout stderr; do
    # log của step được đẩy lên S3 sau vài phút; thử lại tối đa ~5 phút
    for _ in $(seq 1 10); do
      if aws s3 cp "s3://$BUCKET/logs/$CLUSTER_ID/steps/$SID/$f.gz" "$OUT/${NAME}_$f.gz" >/dev/null 2>&1; then
        gzip -df "$OUT/${NAME}_$f.gz"; break
      fi
      sleep 30
    done
  done
  echo "===================== $NAME ($SID) ====================="
  grep -v '^SUMMARY_JSON' "$OUT/${NAME}_stdout" 2>/dev/null || echo "(chưa có stdout)"
done
aws s3 cp "s3://$BUCKET/output/$RUN_ID/" "$OUT/output/" --recursive >/dev/null || true
log "Xong. Kết quả & log ở: $OUT"
