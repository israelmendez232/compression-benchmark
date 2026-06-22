# Benchmark: Data Compression for Data Lake Files

A reproducible benchmark suite for evaluating compression algorithms on data lake file formats (Parquet, ORC, Avro, CSV, JSON). The benchmark runs as an **AWS Glue job** — no local dataset downloads required. Results are flat CSVs written directly to S3.

- **Compression phase** (`glue/compression_job.py`) — reads raw files from S3, runs each codec in-process, records ratio, speed, and cost metrics → `s3://<bucket>/reports/compression/`

---

## Quick Start

### 1. Install local tooling

```bash
curl -Lsf https://astral.sh/uv/install.sh | sh
uv sync
```

### 2. Download datasets to S3

```bash
./datasets/download_aml.sh \
  --bucket my-bucket \
  --dataset ealtman2019/ibm-transactions-for-anti-money-laundering-aml
```

### 3. Deploy Glue jobs

```bash
./glue/deploy.sh --bucket my-bucket --region us-east-1
```

This uploads job scripts and native wheels to S3 and creates/updates the Glue jobs.

### 4. Run the benchmark

```bash
aws glue start-job-run --job-name compression-benchmark \
  --arguments '{"--s3_bucket":"my-bucket","--dataset":"ibm-transactions-for-anti-money-laundering-aml"}'
```

### 5. Pull results locally

```bash
aws s3 cp s3://my-bucket/reports/compression/ reports/compression/ --recursive
```

---

## Datasets

| Dataset | Why |
|---------|-----|
| IBM AML transactions | Large CSV with mixed numeric and string columns — representative of real data lake workloads |

See `datasets/README.md` for download instructions.

---

## Algorithms

56 total benchmark runs across all codecs and levels.

| Algorithm | Levels | Runs | Level config key | Notes |
|-----------|--------|------|-----------------|-------|
| **none**   | —    | 1  | —                                                         | Uncompressed baseline |
| **Snappy** | —    | 1  | —                                                         | No level API; Spark default |
| **GZIP**   | 1–9  | 9  | `spark.hadoop.io.compression.codec.zlib.level`            | zlib-backed |
| **LZ4**    | 1–14 | 14 | `spark.hadoop.io.compression.codec.lz4.level`             | Extreme decompress speed |
| **LZO**    | 1–9  | 9  | `spark.hadoop.io.compression.codec.lzo.compression.level` | lzo1b variant |
| **ZSTD**   | 1–22 | 22 | `spark.sql.parquet.compression.codec.zstd.level`          | Best ratio-to-speed trade-off |

All codecs run inside the Glue Spark job — if a codec or level fails (unsupported JAR, missing native lib), that row is written to the report with `status=failed` and the error message, and the job continues.

---

## Output CSV Schemas

### Compression (`s3://<bucket>/reports/compression/`)

| Column | Unit | Description |
|--------|------|-------------|
| `algorithm` | — | Codec name |
| `level` | — | Compression level, or `—` |
| `dataset` | — | Dataset identifier |
| `status` | — | `ok` or `failed` |
| `error` | — | Exception message if `status=failed`, otherwise empty |
| `original_size_mb` | MB | Uncompressed size |
| `compressed_size_mb` | MB | Compressed size |
| `compression_ratio` | × | `original / compressed` — higher = better storage |
| `space_saving_pct` | % | `(1 − 1/ratio) × 100` |
| `compress_speed_mbs` | MB/s | Throughput during compression |
| `decompress_speed_mbs` | MB/s | Throughput during decompression |
| `compress_time_ms` | ms | Wall-clock compression time |
| `decompress_time_ms` | ms | Wall-clock decompression time |
| `compress_cost_usd` | USD | Estimated Glue cost for the write pass (G.1X × 2 workers, $0.44/DPU-hr) |
| `decompress_cost_usd` | USD | Estimated Glue cost for the read pass |
| `runs` | — | Repetitions used (currently 1 per codec/level) |

