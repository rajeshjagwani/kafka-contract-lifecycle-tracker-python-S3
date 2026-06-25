"""Pure helpers for the data-lake object layout — no external dependencies, so
they are trivially unit-testable without boto3, pyarrow, or a network.

Layout (classic Hive-style date partitioning, the same shape you'd see on HDFS):

    <entity>/dt=YYYY-MM-DD/part-<uuid>.<ext>

e.g. transactions/dt=2026-06-25/part-1a2b3c.parquet
"""

import uuid


def partition_prefix(entity: str, date_str: str) -> str:
    """Folder (key prefix) for one entity + one calendar day."""
    return f"{entity}/dt={date_str}"


def object_key(entity: str, date_str: str, ext: str) -> str:
    """Full S3 object key for a new part file in that partition."""
    part = uuid.uuid4().hex[:12]
    return f"{partition_prefix(entity, date_str)}/part-{part}.{ext}"
