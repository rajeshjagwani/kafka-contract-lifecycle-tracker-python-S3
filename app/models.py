"""Contract lifecycle event model.

Mirrors the Java project's ContractStatus enum + ContractEvent class. We never
overwrite a contract's state; we append a new event each time it changes. The
full history of events IS the source of truth ("event sourcing").
"""

from datetime import datetime, timezone
from enum import IntEnum

from pydantic import BaseModel, Field


class ContractStatus(IntEnum):
    """Lifecycle stages, in natural order: DRAFTED -> REVIEWED -> SIGNED -> EXPIRED.

    Using IntEnum lets us cheaply detect a "backwards" transition by comparing
    values, while still serializing to the readable name in JSON.
    """

    DRAFTED = 0
    REVIEWED = 1
    SIGNED = 2
    EXPIRED = 3


def _now() -> datetime:
    return datetime.now(timezone.utc)


class ContractEvent(BaseModel):
    # Identifies the contract, e.g. "CTR-2025-0007". Used as the Kafka message
    # KEY so every event for one contract lands on the same partition, in order.
    contract_id: str

    # The new stage this event moves the contract into
    status: ContractStatus

    # Who triggered the change, e.g. "legal.team"
    actor: str = "unknown"

    # Optional free-text note, e.g. "Redlines accepted by client"
    note: str | None = None

    # When the event occurred
    timestamp: datetime = Field(default_factory=_now)
