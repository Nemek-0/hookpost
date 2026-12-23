import secrets
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool
from testcontainers.community.postgres import PostgresContainer

from app.core.security import hash_api_key
from app.db.session import get_session
from app.main import app
from app.models.tenant import Tenant

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[str]:
    """Реальная Postgres в контейнере — как в проде, не sqlite."""
    with PostgresContainer(
        "postgres:16-alpine",
        username="hookpost",
        password="hookpost",
        dbname="hookpost",
        driver="asyncpg",
    ) as pg:
        yield pg.get_connection_url()


@pytest.fixture(scope="session", autouse=True)
def _migrated_db(postgres_url: str) -> None:
    """Накатываем схему настоящими миграциями Alembic — заодно проверяем их."""
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(PROJECT_ROOT / "migrations"))
    config.set_main_option("sqlalchemy.url", postgres_url)
    command.upgrade(config, "head")


@pytest_asyncio.fixture
async def db_engine(postgres_url: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(postgres_url, poolclass=NullPool)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def session_factory(
    db_engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_engine, expire_on_commit=False)


@pytest_asyncio.fixture
async def client(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncClient]:
    async def override_get_session() -> AsyncIterator[AsyncSession]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_session] = override_get_session
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        yield ac
    app.dependency_overrides.clear()


@dataclass(slots=True)
class TenantCtx:
    id: UUID
    api_key: str
    headers: dict[str, str]


async def _create_tenant(session_factory: async_sessionmaker[AsyncSession]) -> TenantCtx:
    api_key = f"hp_{secrets.token_hex(24)}"
    async with session_factory() as session:
        tenant = Tenant(name="Test tenant", api_key_hash=hash_api_key(api_key))
        session.add(tenant)
        await session.commit()
        await session.refresh(tenant)
    return TenantCtx(
        id=tenant.id,
        api_key=api_key,
        headers={"Authorization": f"Bearer {api_key}"},
    )


@pytest_asyncio.fixture
async def tenant(session_factory: async_sessionmaker[AsyncSession]) -> TenantCtx:
    return await _create_tenant(session_factory)


@pytest_asyncio.fixture
async def other_tenant(session_factory: async_sessionmaker[AsyncSession]) -> TenantCtx:
    return await _create_tenant(session_factory)
