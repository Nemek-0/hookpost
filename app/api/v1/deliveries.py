from uuid import UUID

from fastapi import APIRouter, HTTPException, status

from app.api.deps import SessionDep

router = APIRouter(prefix="/deliveries", tags=["deliveries"])


@router.get("")
async def list_deliveries(session: SessionDep) -> list[dict[str, str]]:
    """TODO: фильтры по status/endpoint_id + cursor-пагинация."""
    raise HTTPException(status.HTTP_501_NOT_IMPLEMENTED, "not implemented yet")


@router.post("/{delivery_id}/replay", status_code=status.HTTP_202_ACCEPTED)
async def replay_delivery(delivery_id: UUID, session: SessionDep) -> dict[str, str]:
    """TODO: вернуть доставку в pending, сбросить attempts, next_attempt_at = now()."""
    raise HTTPException(status.HTTP_501_NOT_IMPLEMENTED, "not implemented yet")
