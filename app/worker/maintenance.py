"""Фоновая чистка: удаление старых записей delivery_attempts (retention)."""

import structlog
from sqlalchemy import delete, func
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.models.delivery import DeliveryAttempt

log = structlog.get_logger(__name__)


async def purge_expired_attempts(
    session_factory: async_sessionmaker[AsyncSession],
) -> int:
    """Удалить попытки старше delivery_attempt_retention_days. Возвращает число удалённых."""
    days = settings.delivery_attempt_retention_days
    if days <= 0:
        return 0

    async with session_factory() as session:
        # cutoff считается по часам БД — тем же, что проставляют created_at попыток;
        # индекс ix_delivery_attempts_created_at делает это range-сканом, не seq scan.
        result = await session.execute(
            delete(DeliveryAttempt)
            .where(DeliveryAttempt.created_at < func.now() - func.make_interval(0, 0, 0, days))
            .returning(DeliveryAttempt.id)
        )
        await session.commit()

    deleted = len(result.all())
    if deleted:
        log.info("worker.attempts_purged", deleted=deleted, retention_days=days)
    return deleted
