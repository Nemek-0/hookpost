"""Очередь на Postgres: захват готовых доставок и восстановление зависших.

Ключевая идея (ADR 0001): воркер не держит долгую транзакцию на время HTTP-запроса.
Захват — короткая транзакция с `FOR UPDATE SKIP LOCKED`: несколько воркеров
разбирают очередь параллельно без дублей, а строка получает lease (`locked_until`),
пока идёт доставка. Упавший воркер оставляет строку в delivering, и после
истечения lease её подбирает recovery.
"""

from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

import structlog
from sqlalchemy import and_, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.metrics import DELIVERIES_TOTAL
from app.models.delivery import Delivery, DeliveryStatus
from app.models.endpoint import Endpoint
from app.models.event import Event

log = structlog.get_logger(__name__)

LEASE_EXPIRED_ERROR = "delivery lease expired"


@dataclass(slots=True)
class ClaimedDelivery:
    """Всё, что нужно для одной попытки доставки, уже выгружено из БД."""

    delivery_id: UUID
    event: Event
    endpoint: Endpoint
    attempt: int


async def recover_stale_deliveries(session: AsyncSession) -> int:
    """Вернуть в очередь доставки с истёкшим lease.

    Попытка уже учтена при захвате, поэтому:
    - если попытки исчерпаны -> failed (DLQ);
    - иначе -> retrying и next_attempt_at = now() (доставляем сразу после рестарта).
    """
    stale = and_(
        Delivery.status == DeliveryStatus.delivering,
        Delivery.locked_until < func.now(),
    )

    exhausted = (
        await session.execute(
            update(Delivery)
            .where(stale, Delivery.attempts >= settings.delivery_max_attempts)
            .values(
                status=DeliveryStatus.failed,
                locked_until=None,
                last_error=LEASE_EXPIRED_ERROR,
            )
            .returning(Delivery.id)
            .execution_options(synchronize_session=False)
        )
    ).all()
    requeued = (
        await session.execute(
            update(Delivery)
            .where(stale, Delivery.attempts < settings.delivery_max_attempts)
            .values(
                status=DeliveryStatus.retrying,
                locked_until=None,
                next_attempt_at=func.now(),
                last_error=LEASE_EXPIRED_ERROR,
            )
            .returning(Delivery.id)
            .execution_options(synchronize_session=False)
        )
    ).all()
    if exhausted:
        # доставки, которые так и не были доставлены до истечения попыток, ушли в DLQ
        DELIVERIES_TOTAL.labels(status=DeliveryStatus.failed.value).inc(len(exhausted))
    return len(exhausted) + len(requeued)


async def claim_batch(session: AsyncSession) -> list[ClaimedDelivery]:
    """Атомарно захватить пачку готовых доставок (pending/retrying с наступившим next_attempt_at).

    UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED LIMIT batch)
    одним запросом: подзапрос блокирует только свободные строки, внешний UPDATE
    переводит их в delivering и выдаёт lease.

    attempts увеличивается уже на захвате: если воркер упадёт посреди отправки,
    попытка не потеряется, и после истечения lease доставка не будет ретраиться
    бесконечно (после delivery_max_attempts уйдёт в failed).
    """
    due_ids = (
        select(Delivery.id)
        .where(
            Delivery.status.in_((DeliveryStatus.pending, DeliveryStatus.retrying)),
            Delivery.next_attempt_at <= func.now(),
        )
        .order_by(Delivery.next_attempt_at)
        .limit(settings.delivery_batch_size)
        .with_for_update(skip_locked=True)
    )
    stmt = (
        update(Delivery)
        .where(Delivery.id.in_(due_ids))
        .values(
            status=DeliveryStatus.delivering,
            attempts=Delivery.attempts + 1,
            locked_until=func.now() + timedelta(seconds=settings.delivery_lock_timeout),
        )
        .returning(Delivery.id, Delivery.event_id, Delivery.endpoint_id, Delivery.attempts)
        .execution_options(synchronize_session=False)
    )
    rows = (await session.execute(stmt)).all()
    if not rows:
        return []

    event_ids = {row.event_id for row in rows}
    endpoint_ids = {row.endpoint_id for row in rows}
    events = {
        event.id: event
        for event in (await session.scalars(select(Event).where(Event.id.in_(event_ids)))).all()
    }
    endpoints = {
        endpoint.id: endpoint
        for endpoint in (
            await session.scalars(select(Endpoint).where(Endpoint.id.in_(endpoint_ids)))
        ).all()
    }

    claimed: list[ClaimedDelivery] = []
    for row in rows:
        event = events.get(row.event_id)
        endpoint = endpoints.get(row.endpoint_id)
        if event is None or endpoint is None:  # pragma: no cover - FK CASCADE не даст
            log.warning(
                "queue.claim_orphan_delivery",
                delivery_id=str(row.id),
                event_id=str(row.event_id),
                endpoint_id=str(row.endpoint_id),
            )
            continue
        claimed.append(
            ClaimedDelivery(
                delivery_id=row.id,
                event=event,
                endpoint=endpoint,
                attempt=row.attempts,
            )
        )
    return claimed
