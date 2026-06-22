# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Purpose

Benchmark suite for data lake compression performance. The benchmark runs as an **AWS Glue job** — reads raw files from S3, runs codec comparisons in-process, and writes results back to S3. This avoids downloading large datasets locally and keeps all benchmark runs in a reproducible, consistent environment.

**Compression phase** — Glue Spark job reads files from S3, compresses/decompresses with each codec, records metrics. Results written to `s3://<bucket>/reports/compression/`.

## Algorithms Under Test

| Algorithm | Library | Notes |
|-----------|---------|-------|
| none      | —       | Uncompressed baseline |
| GZIP      | `zlib` (stdlib) | No extra packaging needed |
| Snappy    | `python-snappy` | Requires native wheel for Glue |
| LZ4       | `lz4` | Requires native wheel for Glue |
| LZO       | `python-lzo` | Requires native wheel for Glue |
| ZSTD      | `zstandard` | Installable via `--additional-python-modules` |

Native libraries (Snappy, LZ4, LZO) must be pre-built as manylinux wheels and uploaded to S3 before deploying Glue jobs — see `glue/README.md`.

## Architecture

```
benchmark-data-compression/
├── codecs/                    # Codec protocol + one module per algorithm
├── datasets/                  # Kaggle download script → S3
├── glue/                      # Glue job scripts and deployment helpers
│   ├── compression_job.py     # Spark job — runs compression benchmarks
│   └── deploy.sh              # Uploads scripts + wheels to S3, creates/updates Glue jobs
├── runner/                    # Shared benchmark logic (timing harness, CSV writer)
│   ├── harness.py             # Iterates datasets × codecs, computes metrics
│   └── s3_writer.py           # Writes result rows directly to S3
├── reports/                   # Local mirror only — canonical results live in S3
│   └── compression/
└── benchmarks.py              # Local CLI entry point for development only
```

**Codec protocol** (`codecs/base.py`): every codec must implement:
- `compress(data: bytes) -> bytes`
- `decompress(data: bytes) -> bytes`
- `name: str` and optional `level: int`

**Glue Spark job** (`glue/compression_job.py`): reads each dataset file from S3, runs the timing harness across all codecs, writes one CSV row per `(algorithm, level, dataset)` to `s3://<bucket>/reports/compression/`.

**Compression CSV schema** — written to `s3://<bucket>/reports/compression/`:

| Column | Description |
|--------|-------------|
| `algorithm` | Codec name |
| `level` | Compression level, or `—` |
| `dataset` | Dataset identifier |
| `original_size_mb` | Uncompressed size in MB |
| `compressed_size_mb` | Compressed size in MB |
| `compression_ratio` | `original / compressed` |
| `space_saving_pct` | `(1 - 1/ratio) × 100` |
| `compress_speed_mbs` | MB/s during compression |
| `decompress_speed_mbs` | MB/s during decompression |
| `compress_time_ms` | Median wall-clock compression time (ms) |
| `decompress_time_ms` | Median wall-clock decompression time (ms) |
| `compress_cpu_pct` | CPU utilisation during compression |
| `runs` | Number of repetitions used to compute the median |

## Package Management (UV)

```bash
# Install uv
curl -Lsf https://astral.sh/uv/install.sh | sh

# Create venv and install all deps (including kaggle, codec libs)
uv sync

# Add a dependency
uv add <package>
```

`uv` is for local development. Glue jobs declare dependencies via `--additional-python-modules` and pre-built wheels in S3 — not via `pyproject.toml`.

## Commands

### Local development

```bash
# Run compression benchmark locally (small sample, for development)
uv run python benchmarks.py --local

# Run a single codec locally
uv run python benchmarks.py --local --codec zstd

# Run tests
uv run pytest tests/
uv run pytest tests/test_codecs.py -v
```

### Glue deployment and execution

```bash
# Package native wheels and upload scripts to S3, create/update Glue jobs
./glue/deploy.sh --bucket my-bucket --region us-east-1

# Trigger the compression benchmark Glue job
aws glue start-job-run --job-name compression-benchmark \
  --arguments '{"--s3_bucket":"my-bucket","--dataset":"aml"}'

# Watch job status
aws glue get-job-run --job-name compression-benchmark --run-id <run-id>
```

## Key Design Decisions

- **Glue over local execution**: benchmarks run in Glue so they operate on the actual S3 data without downloading it locally. Environment is consistent and reproducible across runs.
- **Native wheels**: Snappy, LZ4, and LZO require pre-built manylinux wheels because Glue workers run Amazon Linux and cannot compile C extensions at runtime.
- **Repetitions**: 5× locally (median reported); 3× in Glue (cost consideration).
- **Level variants**: ZSTD, GZIP, LZ4, and LZO tested at multiple levels as separate rows; single-level codecs emit `—`.
