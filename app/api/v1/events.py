from fastapi import APIRouter, HTTPException, status

from app.api.deps import SessionDep
from app.schemas.event import EventIn

router = APIRouter(prefix="/events", tags=["events"])


@router.post("", status_code=status.HTTP_202_ACCEPTED)
async def create_event(payload: EventIn, session: SessionDep) -> dict[str, str]:
    """TODO:
    1. Разрешить тенанта по API-ключу.
    2. Найти активные endpoints под payload.type.
    3. В ОДНОЙ транзакции: INSERT event (ON CONFLICT по idempotency_key) + deliveries.
    4. При конфликте идемпотентности вернуть существующее событие (200, а не 202).
    """
    raise HTTPException(status.HTTP_501_NOT_IMPLEMENTED, "not implemented yet")
