import csv
import io


def detect_source_format(s3_client, bucket: str, prefix: str) -> str:
    """Return 'parquet' or 'csv' by inspecting file extensions, then magic bytes."""
    paginator = s3_client.get_paginator("list_objects_v2")
    first_key = None
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, PaginationConfig={"MaxItems": 200}):
        for obj in page.get("Contents", []):
            key = obj["Key"].lower()
            if key.endswith(".parquet") or key.endswith(".snappy.parquet"):
                return "parquet"
            if key.endswith(".csv") or key.endswith(".csv.gz") or key.endswith(".csv.bz2"):
                return "csv"
            if first_key is None and obj["Size"] >= 4:
                first_key = obj["Key"]
    # Extension-based detection failed — inspect the first 4 bytes (Parquet magic = b"PAR1")
    if first_key:
        resp = s3_client.get_object(Bucket=bucket, Key=first_key, Range="bytes=0-3")
        if resp["Body"].read() == b"PAR1":
            return "parquet"
    return "csv"


def get_s3_folder_size_mb(s3_client, bucket: str, prefix: str) -> float:
    """Sum ContentLength of all objects under prefix and return size in MB."""
    paginator = s3_client.get_paginator("list_objects_v2")
    total_bytes = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            total_bytes += obj["Size"]
    return total_bytes / (1024 * 1024)


def estimate_glue_cost(duration_ms: float, num_workers: int = 2) -> float:
    """Estimate Glue Spark cost for a timed operation.
    G.1X worker = 1 DPU; on-demand rate = $0.44 / DPU-hr.
    """
    dpu_hours = (duration_ms / 3_600_000) * num_workers * 1.0
    return round(dpu_hours * 0.44, 6)


def write_csv_to_s3(rows: list, s3_client, bucket: str, key: str) -> None:
    """Write a list of dicts as CSV to s3://bucket/key."""
    if not rows:
        return
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=buf.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )
