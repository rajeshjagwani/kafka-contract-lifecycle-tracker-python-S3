"""Creates the Kafka topic on startup so you don't have to make it by hand.

3 partitions, replication 1 (single broker). Safe to call repeatedly.
"""

import logging

from confluent_kafka.admin import AdminClient, NewTopic

from .config import settings

log = logging.getLogger(__name__)


def ensure_topic() -> None:
    admin = AdminClient({"bootstrap.servers": settings.bootstrap_servers})
    topic = NewTopic(settings.contract_events_topic, num_partitions=3, replication_factor=1)

    for name, future in admin.create_topics([topic]).items():
        try:
            future.result()
            log.info("Created topic '%s'", name)
        except Exception as exc:  # already exists, or broker not ready
            log.info("Topic '%s' not created (%s)", name, exc)
