"""Broker-free unit tests for the contract event model and ordering logic."""

from app.models import ContractEvent, ContractStatus


def test_event_json_round_trip():
    event = ContractEvent(contract_id="CTR-1", status=ContractStatus.DRAFTED, actor="legal")
    restored = ContractEvent.model_validate_json(event.model_dump_json())
    assert restored.contract_id == "CTR-1"
    assert restored.status is ContractStatus.DRAFTED
    assert restored.actor == "legal"


def test_lifecycle_ordering():
    # The enum order encodes the expected lifecycle, so a "backwards" move
    # (e.g. SIGNED -> REVIEWED) is detectable by comparing values.
    assert ContractStatus.DRAFTED < ContractStatus.REVIEWED < ContractStatus.SIGNED
    assert ContractStatus.REVIEWED < ContractStatus.SIGNED  # forward = normal
    assert ContractStatus.REVIEWED < ContractStatus.EXPIRED
