"""S3 storage layer: works against MinIO locally and real AWS S3 in the cloud.

Only this module knows about boto3/pyarrow, so the rest of the app (and the
tests) stay free of those heavy dependencies.
"""

import io
import json
import logging

import boto3
from botocore.client import Config

from .config import settings
from .paths import object_key

log = logging.getLogger(__name__)


def _client():
    # endpoint_url empty -> use AWS's default endpoints (real S3); otherwise
    # talk to whatever it points at (MinIO locally).
    endpoint = settings.s3_endpoint_url or None
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
        config=Config(signature_version="s3v4"),
    )


def ensure_bucket() -> None:
    """Create the target bucket if it does not exist (safe to call repeatedly)."""
    s3 = _client()
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    if settings.s3_bucket not in existing:
        s3.create_bucket(Bucket=settings.s3_bucket)
        log.info("Created bucket '%s'", settings.s3_bucket)


def _to_parquet_bytes(records: list[dict]) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.Table.from_pylist(records)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def _to_json_bytes(records: list[dict]) -> bytes:
    # newline-delimited JSON — also readable by Spark (spark.read.json)
    return ("\n".join(json.dumps(r) for r in records) + "\n").encode("utf-8")


def write_partition(date_str: str, records: list[dict]) -> str:
    """Write one batch of records for a single day as one object. Returns the key."""
    if settings.sink_format == "parquet":
        body, ext = _to_parquet_bytes(records), "parquet"
    else:
        body, ext = _to_json_bytes(records), "json"

    key = object_key(settings.s3_entity, date_str, ext)
    _client().put_object(Bucket=settings.s3_bucket, Key=key, Body=body)
    log.info("Wrote %d records -> s3://%s/%s", len(records), settings.s3_bucket, key)
    return key
