from typing import Annotated

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.redis import get_redis
from app.core.security import API_KEY_PREFIX, hash_api_key
from app.db.session import get_session
from app.models.tenant import Tenant
from app.services.rate_limit import RateLimiter, events_bucket_key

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


def get_rate_limiter() -> RateLimiter:
    """Фабрика зависимости: в тестах подменяется на лимитер с тестовым Redis."""
    return RateLimiter(get_redis())


async def enforce_event_rate_limit(
    tenant: TenantDep,
    limiter: Annotated[RateLimiter, Depends(get_rate_limiter)],
) -> None:
    """Token bucket на тенанта для POST /v1/events: 429 + Retry-After при превышении."""
    result = await limiter.consume(events_bucket_key(tenant.id))
    if not result.allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded",
            headers={"Retry-After": str(result.retry_after_seconds)},
        )
