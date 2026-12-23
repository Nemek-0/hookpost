from fastapi import APIRouter, HTTPException, status

from app.api.deps import SessionDep
from app.schemas.endpoint import EndpointIn

router = APIRouter(prefix="/endpoints", tags=["endpoints"])


@router.get("")
async def list_endpoints(session: SessionDep) -> list[dict[str, str]]:
    raise HTTPException(status.HTTP_501_NOT_IMPLEMENTED, "not implemented yet")


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_endpoint(payload: EndpointIn, session: SessionDep) -> dict[str, str]:
    """TODO: создать endpoint, сгенерировать secret, вернуть его ОДИН раз."""
    raise HTTPException(status.HTTP_501_NOT_IMPLEMENTED, "not implemented yet")
