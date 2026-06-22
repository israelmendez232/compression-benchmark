#!/usr/bin/env bash
set -euo pipefail

log() { echo "[$(date '+%H:%M:%S')] $*"; }
err() { echo "[ERROR] $*" >&2; exit 1; }
hr()  { echo "-----------------------------------------------------------"; }

usage() {
  cat <<EOF
Usage: $(basename "$0") -b BUCKET -r ROLE [options]

Required:
  -b, --bucket  BUCKET   S3 bucket name

Options:
  -r, --role    ROLE     IAM role name or ARN (created automatically if omitted)
  -g, --region  REGION   AWS region           (default: us-east-1)
  -h, --help             Show this help
EOF
  exit 0
}

# ---------------------------------------------------------------------------
# Args
# ---------------------------------------------------------------------------
S3_BUCKET=""
IAM_ROLE=""
AWS_REGION="us-east-1"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -b|--bucket) S3_BUCKET="$2"; shift 2 ;;
    -r|--role)   IAM_ROLE="$2";  shift 2 ;;
    -g|--region) AWS_REGION="$2"; shift 2 ;;
    -h|--help)   usage ;;
    *) err "Unknown argument: $1. Run with --help." ;;
  esac
done

[[ -z "$S3_BUCKET" ]] && err "--bucket is required."

SCRIPT_PREFIX="glue/scripts"
COMPRESSION_JOB="compression-benchmark"
COMPRESSION_KEY="${SCRIPT_PREFIX}/compression_job.py"
METRICS_KEY="${SCRIPT_PREFIX}/metrics.py"
CREATED_ROLE_NAME="BenchmarkGlueRole"
GLUE_TRUST_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'

# Resolve or create the IAM role
if [[ -z "$IAM_ROLE" ]]; then
  log "No role specified — creating IAM role: ${CREATED_ROLE_NAME}"
  if ! aws iam get-role --role-name "$CREATED_ROLE_NAME" &>/dev/null; then
    aws iam create-role \
      --role-name "$CREATED_ROLE_NAME" \
      --assume-role-policy-document "$GLUE_TRUST_POLICY" \
      --description "Execution role for data compression benchmark Glue jobs" \
      --region "$AWS_REGION" > /dev/null
    aws iam attach-role-policy --role-name "$CREATED_ROLE_NAME" \
      --policy-arn "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
    aws iam attach-role-policy --role-name "$CREATED_ROLE_NAME" \
      --policy-arn "arn:aws:iam::aws:policy/AmazonS3FullAccess"
    log "Role created."
  else
    log "Role already exists — reusing it."
  fi
  IAM_ROLE=$(aws iam get-role --role-name "$CREATED_ROLE_NAME" \
               --query "Role.Arn" --output text)
elif [[ "$IAM_ROLE" != arn:* ]]; then
  log "Resolving IAM role ARN for: $IAM_ROLE"
  IAM_ROLE=$(aws iam get-role --role-name "$IAM_ROLE" \
               --query "Role.Arn" --output text --region "$AWS_REGION")
fi

hr
log "Deploying compression Glue job"
log "  Bucket : s3://${S3_BUCKET}/${SCRIPT_PREFIX}/"
log "  Role   : ${IAM_ROLE}"
log "  Region : ${AWS_REGION}"

# ---------------------------------------------------------------------------
# Upload scripts
# ---------------------------------------------------------------------------
hr
log "Uploading glue/compression_job.py ..."
aws s3 cp glue/compression_job.py \
  "s3://${S3_BUCKET}/${COMPRESSION_KEY}" \
  --region "$AWS_REGION"

log "Uploading runner/metrics.py ..."
aws s3 cp runner/metrics.py \
  "s3://${S3_BUCKET}/${METRICS_KEY}" \
  --region "$AWS_REGION"

log "Scripts uploaded."

# ---------------------------------------------------------------------------
# Helper: create or update a Glue job
# ---------------------------------------------------------------------------
deploy_job() {
  local job_name="$1"
  local script_key="$2"

  local default_args
  default_args=$(cat <<JSON
{
  "--extra-py-files": "s3://${S3_BUCKET}/${METRICS_KEY}",
  "--enable-metrics": "",
  "--enable-continuous-cloudwatch-log": "true"
}
JSON
)

  local job_update
  job_update=$(cat <<JSON
{
  "Role": "${IAM_ROLE}",
  "Command": {
    "Name": "glueetl",
    "ScriptLocation": "s3://${S3_BUCKET}/${script_key}",
    "PythonVersion": "3"
  },
  "GlueVersion": "4.0",
  "NumberOfWorkers": 2,
  "WorkerType": "G.1X",
  "DefaultArguments": {
    "--extra-py-files": "s3://${S3_BUCKET}/${METRICS_KEY}",
    "--enable-metrics": "",
    "--enable-continuous-cloudwatch-log": "true"
  }
}
JSON
)

  if aws glue get-job --job-name "$job_name" --region "$AWS_REGION" &>/dev/null; then
    log "Updating existing Glue job: ${job_name}"
    aws glue update-job \
      --job-name "$job_name" \
      --region "$AWS_REGION" \
      --job-update "$job_update"
  else
    log "Creating Glue job: ${job_name}"
    aws glue create-job \
      --name "$job_name" \
      --role "$IAM_ROLE" \
      --region "$AWS_REGION" \
      --command "Name=glueetl,ScriptLocation=s3://${S3_BUCKET}/${script_key},PythonVersion=3" \
      --glue-version "4.0" \
      --number-of-workers 2 \
      --worker-type "G.1X" \
      --default-arguments "$default_args"
  fi
}

# ---------------------------------------------------------------------------
# Create or update both Glue jobs
# ---------------------------------------------------------------------------
hr
deploy_job "$COMPRESSION_JOB" "$COMPRESSION_KEY"

hr
log "Done. Run the benchmark:"
log ""
log "  aws glue start-job-run --job-name ${COMPRESSION_JOB} \\"
log "    --region ${AWS_REGION} \\"
log "    --arguments '{\"--s3_bucket\":\"${S3_BUCKET}\",\"--dataset\":\"<your-dataset>\"}'"
log ""
log "Watch status:"
log "  aws glue get-job-runs --job-name ${COMPRESSION_JOB} --region ${AWS_REGION}"
