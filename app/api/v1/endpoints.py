from uuid import UUID

from fastapi import APIRouter, HTTPException, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import SessionDep, TenantDep
from app.core.config import settings
from app.core.security import generate_endpoint_secret
from app.models.endpoint import Endpoint
from app.schemas.endpoint import EndpointCreated, EndpointIn, EndpointOut, SecretOut
from app.services.ssrf import UnsafeURLError, assert_public_url

router = APIRouter(prefix="/endpoints", tags=["endpoints"])


@router.get("", response_model=list[EndpointOut])
async def list_endpoints(session: SessionDep, tenant: TenantDep) -> list[EndpointOut]:
    endpoints = await session.scalars(
        select(Endpoint).where(Endpoint.tenant_id == tenant.id).order_by(Endpoint.created_at)
    )
    return [EndpointOut.model_validate(endpoint) for endpoint in endpoints.all()]


@router.post("", status_code=status.HTTP_201_CREATED, response_model=EndpointCreated)
async def create_endpoint(
    payload: EndpointIn, session: SessionDep, tenant: TenantDep
) -> EndpointCreated:
    url = str(payload.url)
    try:
        await assert_public_url(url, allow_private=settings.allow_private_endpoints)
    except UnsafeURLError as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, str(exc)) from exc

    endpoint = Endpoint(
        tenant_id=tenant.id,
        url=url,
        description=payload.description,
        event_types=payload.event_types,
        secret=generate_endpoint_secret(),
    )
    session.add(endpoint)
    await session.commit()
    await session.refresh(endpoint)
    return EndpointCreated.model_validate(endpoint)


@router.delete("/{endpoint_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_endpoint(endpoint_id: UUID, session: SessionDep, tenant: TenantDep) -> Response:
    endpoint = await _get_owned_endpoint(session, tenant.id, endpoint_id)
    await session.delete(endpoint)
    await session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/{endpoint_id}/rotate-secret", response_model=SecretOut)
async def rotate_endpoint_secret(
    endpoint_id: UUID, session: SessionDep, tenant: TenantDep
) -> SecretOut:
    endpoint = await _get_owned_endpoint(session, tenant.id, endpoint_id)
    endpoint.secret = generate_endpoint_secret()
    await session.commit()
    return SecretOut(secret=endpoint.secret)


async def _get_owned_endpoint(
    session: AsyncSession, tenant_id: UUID, endpoint_id: UUID
) -> Endpoint:
    endpoint = await session.scalar(
        select(Endpoint).where(Endpoint.id == endpoint_id, Endpoint.tenant_id == tenant_id)
    )
    if endpoint is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Endpoint not found")
    return endpoint
