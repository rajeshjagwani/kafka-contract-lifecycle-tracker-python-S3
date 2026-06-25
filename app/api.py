"""REST routes for the contract lifecycle demo.

Mirrors the Java project's ContractController.
    POST /api/contracts/{id}/events   -> append a lifecycle event
    GET  /api/contracts/{id}          -> current status (derived from events)
    GET  /api/contracts/{id}/history  -> full ordered audit trail

Writes go through Kafka (producer); reads come from the consumer's in-memory
projection, so there is a brief lag while the event is consumed.
"""

from fastapi import APIRouter, HTTPException, Request, status

from .models import ContractEvent

router = APIRouter(prefix="/api/contracts", tags=["contracts"])


@router.post("/{contract_id}/events", status_code=status.HTTP_202_ACCEPTED)
def append_event(contract_id: str, body: ContractEvent, request: Request) -> ContractEvent:
    # Force the path id onto the event so URL and payload can't disagree
    event = body.model_copy(update={"contract_id": contract_id})
    request.app.state.producer.publish(event)
    return event


@router.get("/{contract_id}")
def get_status(contract_id: str, request: Request) -> dict:
    current = request.app.state.consumer.current_status.get(contract_id)
    if current is None:
        raise HTTPException(status_code=404, detail="contract not seen yet")
    return {"contract_id": contract_id, "status": current.name}


@router.get("/{contract_id}/history")
def get_history(contract_id: str, request: Request) -> list[ContractEvent]:
    history = request.app.state.consumer.audit_trail.get(contract_id)
    if not history:
        raise HTTPException(status_code=404, detail="contract not seen yet")
    return history
