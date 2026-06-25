"""Kafka -> S3 sink: micro-batches contract events and writes them to the lake.

The S3 sink addition. Runs as its own consumer group (separate from the live
event-sourcing projection), reads contract events, buffers them, and flushes to
S3 as date-partitioned Parquet (or JSON) when the buffer fills or a timer
elapses — the classic streaming-to-datalake pattern (Kafka -> object store -> Spark).

The immutable contract-event log is a natural fit for an append-only lake: the
files in S3 become the durable system of record for the entire contract history.
"""

import logging
import threading
import time

from confluent_kafka import Consumer

from .config import settings
from .models import ContractEvent
from . import storage

log = logging.getLogger(__name__)


class S3SinkConsumer:
    def __init__(self) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "group.id": settings.sink_group_id,
                "auto.offset.reset": "earliest",
                # Commit offsets only after a successful S3 write, so a crash
                # re-delivers an un-flushed batch instead of losing it.
                "enable.auto.commit": False,
            }
        )
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="s3-sink", daemon=True)
        self._buffer: list[dict] = []
        self._last_flush = time.monotonic()

    def start(self) -> None:
        storage.ensure_bucket()
        self._consumer.subscribe([settings.contract_events_topic])
        self._thread.start()

    def _run(self) -> None:
        try:
            while not self._stop.is_set():
                msg = self._consumer.poll(timeout=1.0)
                if msg is not None and not msg.error():
                    self._buffer.append(self._to_record(ContractEvent.model_validate_json(msg.value())))

                due_by_size = len(self._buffer) >= settings.sink_batch_size
                due_by_time = (time.monotonic() - self._last_flush) >= settings.sink_flush_seconds
                if self._buffer and (due_by_size or due_by_time):
                    self._flush()
        finally:
            if self._buffer:
                self._flush()
            self._consumer.close()

    @staticmethod
    def _to_record(e: ContractEvent) -> dict:
        # Normalize to lake-friendly types (status name, ISO timestamp) and
        # carry the partition date alongside the row.
        return {
            "contract_id": e.contract_id,
            "status": e.status.name,
            "actor": e.actor,
            "note": e.note,
            "timestamp": e.timestamp.isoformat(),
            "dt": e.timestamp.date().isoformat(),
        }

    def _flush(self) -> None:
        by_date: dict[str, list[dict]] = {}
        for rec in self._buffer:
            by_date.setdefault(rec["dt"], []).append(rec)

        for date_str, records in by_date.items():
            storage.write_partition(date_str, records)

        self._consumer.commit(asynchronous=False)
        self._buffer.clear()
        self._last_flush = time.monotonic()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10.0)
