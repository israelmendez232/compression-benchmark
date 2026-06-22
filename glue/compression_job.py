"""
Glue 4.0 Spark job — CSV/Parquet → Parquet compression benchmark.

Reads raw source files from S3, writes Parquet with every supported codec and
level combination, records size and throughput metrics per run, and writes a
CSV report to s3://<bucket>/reports/compression/<dataset>.csv.

Codecs tested (Spark Parquet on AWS Glue 4.0 / Spark 3.3):
  none    — uncompressed baseline
  snappy  — no level API
  gzip    — levels 1-9 via spark.hadoop.io.compression.codec.zlib.level
  lz4     — levels 1-14 via spark.hadoop.io.compression.codec.lz4.level
  lzo     — lzo1b levels 1-9 via spark.hadoop.io.compression.codec.lzo.compression.level
  zstd    — levels 1-22 via spark.sql.parquet.compression.codec.zstd.level

Job arguments (passed via --arguments in aws glue start-job-run):
  --s3_bucket         S3 bucket name (required)
  --dataset           Dataset identifier, e.g. ibm-transactions-... (required)
  --s3_input_prefix   S3 prefix of raw files (optional, default: raw/<dataset>)
  --source_format     Force source format: 'csv' or 'parquet' (optional, default: auto-detect)
"""

import re
import sys
import time
import traceback

import boto3
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from metrics import detect_source_format, estimate_glue_cost, get_s3_folder_size_mb, write_csv_to_s3
from pyspark.context import SparkContext

# ---------------------------------------------------------------------------
# Codec → level list.  None = no level param; use codec default.
# This dict is the single source of truth — edit here to add/remove codecs.
# ---------------------------------------------------------------------------
CODEC_LEVELS = {
    "none":   [None],
    "snappy": [None],
    "gzip":   list(range(1, 10)),    # levels 1-9
    "lz4":    list(range(1, 15)),    # levels 1-14
    "lzo":    list(range(1, 10)),    # lzo1b levels 1-9
    "zstd":   list(range(1, 23)),    # levels 1-22
}


def _clean_column_names(df):
    """Strip BOM, control characters, and whitespace from column names."""
    cleaned = [
        re.sub(r"\W+", "_", col.encode("ascii", errors="ignore").decode("ascii").strip()).strip("_") or f"col_{i}"
        for i, col in enumerate(df.columns)
    ]
    if cleaned == list(df.columns):
        return df
    print(f"[benchmark] Sanitised {sum(a != b for a, b in zip(cleaned, df.columns))} column name(s)")
    return df.toDF(*cleaned)


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------
args = getResolvedOptions(sys.argv, ["s3_bucket", "dataset"])
BUCKET  = args["s3_bucket"]
DATASET = args["dataset"]

# Optional args: parse manually so missing args don't raise
_prefix_flags = [a.split("=", 1)[1] for a in sys.argv if a.startswith("--s3_input_prefix=")]
INPUT_PREFIX = _prefix_flags[0] if _prefix_flags else f"raw/{DATASET}"

_fmt_flags = [a.split("=", 1)[1] for a in sys.argv if a.startswith("--source_format=")]
SOURCE_FORMAT_OVERRIDE = _fmt_flags[0].lower() if _fmt_flags else None

sc    = SparkContext()
gc    = GlueContext(sc)
spark = gc.spark_session
s3    = boto3.client("s3")

print(f"[benchmark] bucket={BUCKET}  dataset={DATASET}  input={INPUT_PREFIX}")

# ---------------------------------------------------------------------------
# Read source CSV once and cache before any timing
# ---------------------------------------------------------------------------
input_path = f"s3://{BUCKET}/{INPUT_PREFIX}/"
if SOURCE_FORMAT_OVERRIDE:
    source_fmt = SOURCE_FORMAT_OVERRIDE
    print(f"[benchmark] Source format (override): {source_fmt}  path: {input_path}")
else:
    source_fmt = detect_source_format(s3, BUCKET, INPUT_PREFIX)
    print(f"[benchmark] Detected source format: {source_fmt}  path: {input_path}")

if source_fmt == "parquet":
    df = spark.read.parquet(input_path)
else:
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )
df = _clean_column_names(df)
df.cache()
row_count = df.count()   # materialise cache; do NOT count again inside the loop

original_size_mb = get_s3_folder_size_mb(s3, BUCKET, INPUT_PREFIX)
print(f"[benchmark] Rows: {row_count:,}   Size: {original_size_mb:.2f} MB")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _set_level(codec: str, level) -> None:
    if level is None:
        return
    if codec == "zstd":
        spark.conf.set("spark.sql.parquet.compression.codec.zstd.level", str(level))
    elif codec == "gzip":
        spark.conf.set("spark.hadoop.io.compression.codec.zlib.level", str(level))
    elif codec == "lz4":
        spark.conf.set("spark.hadoop.io.compression.codec.lz4.level", str(level))
    elif codec == "lzo":
        spark.conf.set("spark.hadoop.io.compression.codec.lzo.compression.level", str(level))


def _out_prefix(codec: str, level) -> str:
    suffix = f"_l{level}" if level is not None else ""
    return f"processed/{DATASET}/codec={codec}{suffix}"


def _label(codec: str, level) -> str:
    return f"{codec}_l{level}" if level is not None else codec


# ---------------------------------------------------------------------------
# Benchmark loop
# ---------------------------------------------------------------------------
report_rows = []

for codec, levels in CODEC_LEVELS.items():
    for level in levels:
        label  = _label(codec, level)
        prefix = _out_prefix(codec, level)
        path   = f"s3://{BUCKET}/{prefix}/"

        print(f"[benchmark] {label} ...")
        _set_level(codec, level)

        try:
            # write — compress
            t0 = time.time()
            df.write.mode("overwrite").option("compression", codec).parquet(path)
            compress_ms = (time.time() - t0) * 1000

            compressed_mb = get_s3_folder_size_mb(s3, BUCKET, prefix)

            # read back — decompress (count forces full column scan)
            t0 = time.time()
            spark.read.parquet(path).count()
            decompress_ms = (time.time() - t0) * 1000

            ratio     = round(original_size_mb / compressed_mb, 4) if compressed_mb > 0 else 0
            space_pct = round((1 - 1 / ratio) * 100, 2)           if ratio > 1 else 0
            c_speed   = round(original_size_mb / (compress_ms   / 1000), 2) if compress_ms   > 0 else 0
            d_speed   = round(original_size_mb / (decompress_ms / 1000), 2) if decompress_ms > 0 else 0

            report_rows.append({
                "algorithm":            codec,
                "level":                str(level) if level is not None else "—",
                "dataset":              DATASET,
                "status":               "ok",
                "error":                "",
                "original_size_mb":     round(original_size_mb, 3),
                "compressed_size_mb":   round(compressed_mb, 3),
                "compression_ratio":    ratio,
                "space_saving_pct":     space_pct,
                "compress_speed_mbs":   c_speed,
                "decompress_speed_mbs": d_speed,
                "compress_time_ms":     round(compress_ms),
                "decompress_time_ms":   round(decompress_ms),
                "compress_cost_usd":    estimate_glue_cost(compress_ms),
                "decompress_cost_usd":  estimate_glue_cost(decompress_ms),
                "runs":                 1,
            })

            print(
                f"[benchmark]   ratio={ratio:.3f}  "
                f"compress={compress_ms:.0f}ms  decompress={decompress_ms:.0f}ms  "
                f"saved={space_pct:.1f}%"
            )

        except Exception as exc:
            print(f"[benchmark] FAILED {label}: {exc}")
            traceback.print_exc()
            report_rows.append({
                "algorithm":            codec,
                "level":                str(level) if level is not None else "—",
                "dataset":              DATASET,
                "status":               "failed",
                "error":                str(exc),
                "original_size_mb":     round(original_size_mb, 3),
                "compressed_size_mb":   0,
                "compression_ratio":    0,
                "space_saving_pct":     0,
                "compress_speed_mbs":   0,
                "decompress_speed_mbs": 0,
                "compress_time_ms":     0,
                "decompress_time_ms":   0,
                "compress_cost_usd":    0,
                "decompress_cost_usd":  0,
                "runs":                 0,
            })

# ---------------------------------------------------------------------------
# Write CSV report to S3
# ---------------------------------------------------------------------------
report_key = f"reports/compression/{DATASET}.csv"
write_csv_to_s3(report_rows, s3, BUCKET, report_key)
print(f"\n[benchmark] Report → s3://{BUCKET}/{report_key}")

# ---------------------------------------------------------------------------
# Summary table printed to Glue logs / CloudWatch
# ---------------------------------------------------------------------------
col_w = [12, 6, 8, 8, 13, 14, 13, 10]
header = (
    f"{'algorithm':<{col_w[0]}} {'level':>{col_w[1]}} {'status':>{col_w[2]}} "
    f"{'ratio':>{col_w[3]}} {'compress_ms':>{col_w[4]}} {'decompress_ms':>{col_w[5]}} "
    f"{'c_speed_mbs':>{col_w[6]}} {'space_pct':>{col_w[7]}}"
)
sep = "=" * len(header)
print(f"\n{sep}\n{header}\n{'-' * len(header)}")
for r in report_rows:
    if r["status"] == "failed":
        error_short = r["error"][:60] + "..." if len(r["error"]) > 60 else r["error"]
        print(f"{r['algorithm']:<{col_w[0]}} {str(r['level']):>{col_w[1]}} {'FAILED':>{col_w[2]}}  {error_short}")
    else:
        print(
            f"{r['algorithm']:<{col_w[0]}} {str(r['level']):>{col_w[1]}} {'ok':>{col_w[2]}} "
            f"{r['compression_ratio']:>{col_w[3]}.3f} "
            f"{r['compress_time_ms']:>{col_w[4]},} "
            f"{r['decompress_time_ms']:>{col_w[5]},} "
            f"{r['compress_speed_mbs']:>{col_w[6]}.1f} "
            f"{r['space_saving_pct']:>{col_w[7]}.1f}"
        )
print(sep)
