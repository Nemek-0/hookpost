"""Фоновая чистка: удаление старых записей delivery_attempts (retention)."""

from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.models.delivery import DeliveryAttempt

log = structlog.get_logger(__name__)


async def purge_expired_attempts(
    session_factory: async_sessionmaker[AsyncSession],
) -> int:
    """Удалить попытки старше delivery_attempt_retention_days. Возвращает число удалённых."""
    cutoff = datetime.now(UTC) - timedelta(days=settings.delivery_attempt_retention_days)
    async with session_factory() as session:
        result = await session.execute(
            delete(DeliveryAttempt)
            .where(DeliveryAttempt.created_at < cutoff)
            .returning(DeliveryAttempt.id)
        )
        await session.commit()

    deleted = len(result.all())
    if deleted:
        log.info("worker.attempts_purged", deleted=deleted, cutoff=cutoff.isoformat())
    return deleted
