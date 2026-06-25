"""Kafka consumer: folds contract events into an in-memory projection.

Mirrors the Java project's ContractEventConsumer. We keep, per contract:
  - the full ordered history of events (the source of truth)
  - the latest status, derived by replaying that history
This is a tiny, readable example of event sourcing. The consumer runs on a
background thread (confluent-kafka's poll loop is blocking).
"""

import logging
import threading

from confluent_kafka import Consumer

from .config import settings
from .models import ContractEvent, ContractStatus

log = logging.getLogger(__name__)


class ContractEventConsumer:
    def __init__(self) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "group.id": settings.consumer_group_id,
                # Replay history from the start the first time this group runs
                "auto.offset.reset": "earliest",
            }
        )
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="contract-consumer", daemon=True)

        # contract_id -> ordered list of every event seen
        self.audit_trail: dict[str, list[ContractEvent]] = {}
        # contract_id -> current (latest) status
        self.current_status: dict[str, ContractStatus] = {}

    def start(self) -> None:
        self._consumer.subscribe([settings.contract_events_topic])
        self._thread.start()

    def _run(self) -> None:
        try:
            while not self._stop.is_set():
                msg = self._consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    log.error("Consumer error: %s", msg.error())
                    continue
                self._apply(ContractEvent.model_validate_json(msg.value()))
        finally:
            self._consumer.close()

    def _apply(self, event: ContractEvent) -> None:
        previous = self.current_status.get(event.contract_id)

        self.audit_trail.setdefault(event.contract_id, []).append(event)
        self.current_status[event.contract_id] = event.status

        # A transition is "unusual" if it moves backwards in the lifecycle.
        if previous is not None and event.status < previous:
            log.warning(
                "Unusual transition for %s: %s -> %s",
                event.contract_id, previous.name, event.status.name,
            )

        log.info(
            "Audit [%s] %s -> %s%s",
            event.contract_id,
            "(new)" if previous is None else previous.name,
            event.status.name,
            "" if event.note is None else f"  ({event.note})",
        )

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5.0)
