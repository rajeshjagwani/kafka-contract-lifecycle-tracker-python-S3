"""Central configuration, overridable via environment variables."""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # --- Kafka ---
    bootstrap_servers: str = "localhost:9092"
    contract_events_topic: str = "contract-events"
    consumer_group_id: str = "contract-lifecycle-tracker"   # live projection consumer

    # --- S3 sink ---
    # Separate consumer group, so the sink and the live projection independently
    # receive every event (two consumer groups).
    sink_group_id: str = "contract-events-s3-sink"

    # Where to write. For local MinIO, keep the endpoint URL set. For real AWS
    # S3, set S3_ENDPOINT_URL="" (empty) and provide real credentials/region.
    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_region: str = "us-east-1"
    s3_bucket: str = "contracts-lake"

    # Lake layout: object prefix that events are written under
    s3_entity: str = "contract-events"

    # File format: "parquet" (Spark/Hadoop-native) or "json" (no pyarrow needed)
    sink_format: str = "parquet"

    # Micro-batching: flush when the buffer hits this many records OR this many
    # seconds have passed since the last flush, whichever comes first.
    sink_batch_size: int = 50
    sink_flush_seconds: float = 10.0


settings = Settings()
