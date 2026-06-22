#!/usr/bin/env bash
set -euo pipefail

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
log()  { echo "[$(date '+%H:%M:%S')] $*"; }
err()  { echo "[ERROR] $*" >&2; exit 1; }
hr()   { echo "-----------------------------------------------------------"; }

check_cmd() {
  command -v "$1" &>/dev/null || err "'$1' not found. $2"
}

usage() {
  cat <<EOF
Usage: $(basename "$0") -b BUCKET -d DATASET [options]

Required:
  -b, --bucket   BUCKET     S3 bucket name (e.g. my-data-lake)
  -d, --dataset  DATASET    Kaggle dataset slug (e.g. owner/dataset-name)

Options:
  -p, --prefix   PREFIX     S3 key prefix              (default: raw/<dataset-name>)
  -r, --region   REGION     AWS region                 (default: us-east-1)
  -t, --tmp-dir  DIR        Local temp directory       (default: /tmp/kaggle_download)
  -k, --keep-local          Skip cleanup of local files after upload
  -h, --help                Show this help message

Examples:
  $(basename "$0") -b my-bucket -d ealtman2019/ibm-transactions-for-anti-money-laundering-aml
  $(basename "$0") -b my-bucket -d ealtman2019/ibm-transactions-for-anti-money-laundering-aml -r us-west-2 -p raw/aml
  $(basename "$0") --bucket my-bucket --dataset owner/some-other-dataset --keep-local
EOF
  exit 0
}

# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------
S3_BUCKET=""
KAGGLE_DATASET=""
S3_PREFIX=""
AWS_REGION="us-east-1"
TMP_DIR="/tmp/kaggle_download"
KEEP_LOCAL=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    -b|--bucket)   S3_BUCKET="$2";       shift 2 ;;
    -d|--dataset)  KAGGLE_DATASET="$2";  shift 2 ;;
    -p|--prefix)   S3_PREFIX="$2";       shift 2 ;;
    -r|--region)   AWS_REGION="$2";      shift 2 ;;
    -t|--tmp-dir)  TMP_DIR="$2";         shift 2 ;;
    -k|--keep-local) KEEP_LOCAL=true;    shift   ;;
    -h|--help)     usage ;;
    *) err "Unknown argument: $1. Run with --help for usage." ;;
  esac
done

[[ -z "$S3_BUCKET" ]]      && err "--bucket is required. Run with --help for usage."
[[ -z "$KAGGLE_DATASET" ]] && err "--dataset is required. Run with --help for usage."

# Derive a sensible default prefix from the dataset slug (take the part after the /)
DATASET_NAME="${KAGGLE_DATASET##*/}"
S3_PREFIX="${S3_PREFIX:-raw/${DATASET_NAME}}"

# ---------------------------------------------------------------------------
# Pre-flight checks
# ---------------------------------------------------------------------------
hr
log "Checking prerequisites..."

check_cmd uv      "Install with: curl -Lsf https://astral.sh/uv/install.sh | sh"
check_cmd aws     "Install with: brew install awscli"
check_cmd unzip   "Install with: brew install unzip"

if [[ -z "${KAGGLE_USERNAME:-}" || -z "${KAGGLE_KEY:-}" ]]; then
  log "Warning: KAGGLE_USERNAME or KAGGLE_KEY not set — kaggle will attempt to use ~/.kaggle/kaggle.json"
fi

log "Verifying AWS credentials..."
aws sts get-caller-identity --region "$AWS_REGION" > /dev/null \
  || err "AWS credentials not configured. Run 'aws configure' or set AWS_PROFILE."

log "Verifying S3 bucket access: s3://${S3_BUCKET}/"
aws s3 ls "s3://${S3_BUCKET}" --region "$AWS_REGION" > /dev/null \
  || err "Cannot access s3://${S3_BUCKET}. Check bucket name and IAM permissions."

hr
log "Configuration:"
log "  Kaggle dataset : ${KAGGLE_DATASET}"
log "  S3 destination : s3://${S3_BUCKET}/${S3_PREFIX}/"
log "  AWS region     : ${AWS_REGION}"
log "  Local temp dir : ${TMP_DIR}"
log "  Keep local     : ${KEEP_LOCAL}"

# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------
hr
log "Downloading dataset from Kaggle..."
log "  (kaggle will show a progress bar below)"

mkdir -p "$TMP_DIR"

# Trap Ctrl-C so partial zips are removed before exit
cleanup_partial() {
  echo ""
  log "Interrupted — removing any partial download from ${TMP_DIR}..."
  find "$TMP_DIR" -maxdepth 1 -name "*.zip" -delete
  exit 130
}
trap cleanup_partial INT

uv run kaggle datasets download \
  --dataset "$KAGGLE_DATASET" \
  --path "$TMP_DIR"

trap - INT  # restore default SIGINT handling after download completes

ZIPFILE=$(find "$TMP_DIR" -maxdepth 1 -name "*.zip" | head -1)
[[ -z "$ZIPFILE" ]] && err "No zip file found after kaggle download."

log "Downloaded: $(basename "$ZIPFILE") ($(du -sh "$ZIPFILE" | cut -f1))"

log "Verifying zip integrity..."
unzip -t "$ZIPFILE" > /dev/null \
  || err "Zip file is corrupt or incomplete. Delete ${ZIPFILE} and re-run."
log "Zip OK."

# ---------------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------------
hr
log "Extracting..."

EXTRACT_DIR="${TMP_DIR}/extracted"
mkdir -p "$EXTRACT_DIR"

unzip -q "$ZIPFILE" -d "$EXTRACT_DIR"
rm "$ZIPFILE"

log "Files extracted:"
find "$EXTRACT_DIR" -type f | sort | while read -r f; do
  printf "  %-60s %s\n" "$(basename "$f")" "$(du -sh "$f" | cut -f1)"
done

# ---------------------------------------------------------------------------
# Upload to S3
# ---------------------------------------------------------------------------
hr
log "Uploading to s3://${S3_BUCKET}/${S3_PREFIX}/"

aws s3 cp "$EXTRACT_DIR/" "s3://${S3_BUCKET}/${S3_PREFIX}/" \
  --recursive \
  --region "$AWS_REGION" \
  --no-progress

log "Upload complete. Verifying..."
aws s3 ls "s3://${S3_BUCKET}/${S3_PREFIX}/" --region "$AWS_REGION" --human-readable

# ---------------------------------------------------------------------------
# Cleanup
# ---------------------------------------------------------------------------
hr
if [[ "$KEEP_LOCAL" == true ]]; then
  log "Files retained at: ${TMP_DIR}"
else
  log "Cleaning up local files..."
  rm -rf "$TMP_DIR"
  log "Local files removed."
fi

hr
log "Done."
log ""
log "Next steps:"
log "  1. Crawl the raw CSVs with Glue:"
log "       s3://${S3_BUCKET}/${S3_PREFIX}/"
log "  2. Convert to Parquet via Glue ETL:"
log "       s3://${S3_BUCKET}/${S3_PREFIX}/ -> s3://${S3_BUCKET}/processed/${DATASET_NAME}/format=parquet/"
log "  3. Run the compression benchmark:"
log "       uv run python benchmarks.py --dataset ${DATASET_NAME}"
