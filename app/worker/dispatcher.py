"""Параллельная отправка пачки доставок и запись результата попытки."""

import asyncio
from collections.abc import Sequence
from typing import Any, cast
from uuid import UUID

import httpx
import structlog
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.metrics import (
    DELIVERIES_TOTAL,
    DELIVERY_ATTEMPT_DURATION_SECONDS,
    DELIVERY_ATTEMPTS_TOTAL,
)
from app.models.delivery import Delivery, DeliveryAttempt, DeliveryStatus
from app.services.backoff import next_delay
from app.services.delivery import DeliveryResult, deliver
from app.worker.queue import ClaimedDelivery

log = structlog.get_logger(__name__)


async def record_result(
    session_factory: async_sessionmaker[AsyncSession],
    delivery_id: UUID,
    result: DeliveryResult,
) -> DeliveryStatus | None:
    """Записать DeliveryAttempt и новое состояние Delivery в одной транзакции.

    Строка доставки перечитывается под FOR UPDATE: если за время HTTP-запроса её
    переиграли вручную (replay сбросил status в pending) или удалили, результат
    устаревшей попытки не затирает новое состояние.
    """
    async with session_factory() as session:
        delivery = await session.scalar(
            select(Delivery).where(Delivery.id == delivery_id).with_for_update()
        )
        if delivery is None:
            log.info("delivery.result_skipped", delivery_id=str(delivery_id), reason="deleted")
            return None
        if delivery.status is not DeliveryStatus.delivering:
            log.info(
                "delivery.result_skipped",
                delivery_id=str(delivery_id),
                reason="not_delivering",
                status=delivery.status.value,
            )
            return None

        delivery.response_status = result.status_code
        delivery.locked_until = None
        retry_delay_s: float | None = None

        if result.ok:
            delivery.status = DeliveryStatus.succeeded
            delivery.last_error = None
        elif not result.retryable or delivery.attempts >= settings.delivery_max_attempts:
            delivery.status = DeliveryStatus.failed
            delivery.last_error = result.error
        else:
            delivery.status = DeliveryStatus.retrying
            delivery.last_error = result.error
            retry_delay_s = next_delay(delivery.attempts)
            # Время считает БД — как и claim/lease/recovery (func.now() в queue.py и
            # maintenance.py): часы воркеров и Postgres могут расходиться, а
            # next_attempt_at сравнивается именно с func.now() в claim_batch.
            delivery.next_attempt_at = cast(
                Any,
                func.now() + func.make_interval(0, 0, 0, 0, 0, 0, retry_delay_s),
            )

        session.add(
            DeliveryAttempt(
                delivery_id=delivery.id,
                attempt_no=delivery.attempts,
                status_code=result.status_code,
                error=result.error,
                duration_ms=result.duration_ms,
            )
        )
        await session.commit()

        # Метрики — после успешного commit: откатившаяся транзакция счётчик не увеличивает,
        # а падение процесса между commit и inc теряет один инкремент (счётчики в памяти
        # и так сбрасываются при рестарте — это дешевле, чем транзакционный outbox).
        attempt_result = (
            "succeeded"
            if result.ok
            else ("retrying" if delivery.status is DeliveryStatus.retrying else "failed")
        )
        DELIVERY_ATTEMPTS_TOTAL.labels(result=attempt_result).inc()
        if result.duration_ms is not None:
            DELIVERY_ATTEMPT_DURATION_SECONDS.observe(result.duration_ms / 1000)
        if delivery.status in (DeliveryStatus.succeeded, DeliveryStatus.failed):
            DELIVERIES_TOTAL.labels(status=delivery.status.value).inc()

        log.info(
            "delivery.attempt_recorded",
            delivery_id=str(delivery.id),
            attempt=delivery.attempts,
            status=delivery.status.value,
            http_status=result.status_code,
            duration_ms=result.duration_ms,
            retry_in_s=round(retry_delay_s, 1) if retry_delay_s is not None else None,
        )
        return delivery.status


async def process_delivery(
    item: ClaimedDelivery,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    client: httpx.AsyncClient,
) -> None:
    result = await deliver(
        client,
        item.event,
        item.endpoint,
        attempt=item.attempt,
        allow_private=settings.allow_private_endpoints,
        max_response_bytes=settings.delivery_max_response_bytes,
    )
    await record_result(session_factory, item.delivery_id, result)


async def dispatch_batch(
    items: Sequence[ClaimedDelivery],
    *,
    session_factory: async_sessionmaker[AsyncSession],
    client: httpx.AsyncClient,
) -> None:
    """Доставить пачку параллельно, не больше delivery_max_concurrency одновременно."""
    if not items:
        return

    semaphore = asyncio.Semaphore(settings.delivery_max_concurrency)

    async def run_one(item: ClaimedDelivery) -> None:
        async with semaphore:
            try:
                await process_delivery(item, session_factory=session_factory, client=client)
            except Exception:
                # БД/сеть моргнули при записи результата: строка останется delivering
                # и вернётся в очередь после истечения lease — at-least-once не страдает.
                log.exception(
                    "delivery.processing_failed",
                    delivery_id=str(item.delivery_id),
                    event_id=str(item.event.id),
                )

    async with asyncio.TaskGroup() as tg:
        for item in items:
            tg.create_task(run_one(item))
