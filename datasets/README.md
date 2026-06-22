# Dataset Download Script

`download_aml.sh` downloads any Kaggle dataset, extracts it, and uploads the raw files to S3. It was built for the IBM AML dataset but works with any Kaggle slug.

---

## Prerequisites

### 1. Kaggle CLI + credentials

```bash
uv add kaggle
```

Go to kaggle.com → your profile → **Settings** → **API** → **Create New Token**. This downloads a `kaggle.json` file that looks like:

```json
{"username":"your_kaggle_username","key":"the_long_token_string"}
```

Both values are required. Export them in your terminal session:

```bash
export KAGGLE_USERNAME=your_kaggle_username
export KAGGLE_KEY=the_long_token_string
```

Add those two lines to your `~/.zshrc` to avoid re-exporting every session. Verify they are set before running the script:

```bash
echo "USERNAME: $KAGGLE_USERNAME"
echo "KEY: $KAGGLE_KEY"
```

If either is empty the download will fail.

### 2. AWS CLI + credentials

```bash
brew install awscli
```

Then authenticate. If your account uses SSO (recommended):

```bash
aws sso login --profile my-profile
export AWS_PROFILE=my-profile
```

Or export keys directly for a non-SSO IAM user:

```bash
export AWS_ACCESS_KEY_ID=your_key
export AWS_SECRET_ACCESS_KEY=your_secret
export AWS_DEFAULT_REGION=us-east-1
```

### 3. unzip

```bash
brew install unzip
```

---

## Parameters

| Flag | Short | Required | Default | Description |
|------|-------|----------|---------|-------------|
| `--bucket` | `-b` | Yes | — | S3 bucket name |
| `--dataset` | `-d` | Yes | — | Kaggle dataset slug (`owner/dataset-name`) |
| `--prefix` | `-p` | No | `raw/<dataset-name>` | S3 key prefix |
| `--region` | `-r` | No | `us-east-1` | AWS region |
| `--tmp-dir` | `-t` | No | `/tmp/kaggle_download` | Local temp directory |
| `--keep-local` | `-k` | No | false | Skip deletion of local files after upload |
| `--help` | `-h` | No | — | Print usage and exit |

---

## Usage

### IBM AML dataset (compression benchmark)

```bash
./datasets/download_aml.sh \
  --bucket my-data-lake \
  --dataset ealtman2019/ibm-transactions-for-anti-money-laundering-aml
```

Uploads to: `s3://my-data-lake/raw/ibm-transactions-for-anti-money-laundering-aml/`

### Custom S3 prefix and region

```bash
./datasets/download_aml.sh \
  --bucket my-data-lake \
  --dataset ealtman2019/ibm-transactions-for-anti-money-laundering-aml \
  --prefix raw/aml \
  --region us-west-2
```

### Keep local files after upload (useful for debugging)

```bash
./datasets/download_aml.sh \
  --bucket my-data-lake \
  --dataset ealtman2019/ibm-transactions-for-anti-money-laundering-aml \
  --keep-local
```

### Using a named AWS profile

```bash
AWS_PROFILE=my-profile ./datasets/download_aml.sh \
  --bucket my-data-lake \
  --dataset ealtman2019/ibm-transactions-for-anti-money-laundering-aml
```

---

## What the script does

```
1. Pre-flight   — checks kaggle, aws, unzip are installed
                — validates Kaggle credentials exist
                — runs sts get-caller-identity to verify AWS auth
                — runs s3 ls to verify bucket access
                — prints configuration summary before doing anything destructive

2. Download     — kaggle datasets download → /tmp/kaggle_download/<name>.zip

3. Extract      — unzip to /tmp/kaggle_download/extracted/
                — prints each file name and size

4. Upload       — aws s3 cp --recursive to s3://<bucket>/<prefix>/
                — runs s3 ls after upload to confirm

5. Cleanup      — removes /tmp/kaggle_download/ (skip with --keep-local)

6. Next steps   — prints the Glue crawler path, ETL job paths,
                  and benchmark commands for this dataset
```

---

## S3 layout after upload

```
s3://my-data-lake/
└── raw/
    └── ibm-transactions-for-anti-money-laundering-aml/
        ├── HI-Small_Trans.csv
        ├── HI-Medium_Trans.csv
        └── HI-Large_Trans.csv
```

After uploading, run a Glue crawler on each prefix to register the tables in the Glue Data Catalog before running ETL jobs or Athena queries.

---

## Troubleshooting

**`401 Unauthorized` from Kaggle**
Check that `KAGGLE_USERNAME` and `KAGGLE_KEY` are exported in the current session (`echo $KAGGLE_USERNAME`). If empty, re-export them or add them to your shell profile.

**`403 Forbidden` from Kaggle**
The dataset requires accepting its terms of use. Visit the dataset page on kaggle.com, scroll to the bottom, and click **I Agree**. Then re-run the script.

**`NoCredentialError` from AWS**
Run `aws sts get-caller-identity` manually to confirm your credentials. If using SSO, run `aws sso login --profile my-profile` first.

**`AccessDenied` on S3**
The IAM role or user needs at minimum `s3:ListBucket` and `s3:PutObject` on the target bucket. Check your bucket policy and IAM permissions.

**Download is slow**
If running locally, consider launching a t3.medium EC2 spot instance in the same region as your S3 bucket. Download and upload stay on the AWS backbone — typically 10× faster and no egress charges.
