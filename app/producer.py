"""Kafka producer: appends contract events to the topic.

We send with a KEY (the contract_id) so Kafka routes every event for the same
contract to the same partition — preserving order. Order matters: REVIEWED must
come after DRAFTED for the rebuilt history to make sense.
"""

import logging

from confluent_kafka import Producer

from .config import settings
from .models import ContractEvent

log = logging.getLogger(__name__)


class ContractEventProducer:
    def __init__(self) -> None:
        self._producer = Producer({"bootstrap.servers": settings.bootstrap_servers})

    def publish(self, event: ContractEvent) -> None:
        log.info("Publishing -> %s is now %s", event.contract_id, event.status.name)
        self._producer.produce(
            topic=settings.contract_events_topic,
            key=event.contract_id,                 # message key
            value=event.model_dump_json(),         # message value (JSON)
        )
        self._producer.flush()
