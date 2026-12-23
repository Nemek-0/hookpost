from typing import Annotated

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import API_KEY_PREFIX, hash_api_key
from app.db.session import get_session
from app.models.tenant import Tenant

SessionDep = Annotated[AsyncSession, Depends(get_session)]

_bearer = HTTPBearer(auto_error=False, description="API-ключ: `Authorization: Bearer hp_...`")


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or missing API key",
        headers={"WWW-Authenticate": "Bearer"},
    )


async def get_current_tenant(
    session: SessionDep,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> Tenant:
    if credentials is None or not credentials.credentials.startswith(API_KEY_PREFIX):
        raise _unauthorized()

    tenant = await session.scalar(
        select(Tenant).where(Tenant.api_key_hash == hash_api_key(credentials.credentials))
    )
    if tenant is None or not tenant.is_active:
        raise _unauthorized()
    return tenant


TenantDep = Annotated[Tenant, Depends(get_current_tenant)]
