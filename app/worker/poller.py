"""Цикл воркера: recovery → захват пачки → параллельная доставка + метрики/cleanup."""

import asyncio
import signal
import time
from collections.abc import Callable
from contextlib import suppress

import httpx
import structlog
from prometheus_client import start_http_server
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.logging import configure_logging
from app.core.metrics import DELIVERIES_QUEUE_SIZE
from app.db.session import SessionLocal, engine
from app.models.delivery import Delivery, DeliveryStatus
from app.services.delivery import create_http_client
from app.worker.dispatcher import dispatch_batch
from app.worker.maintenance import purge_expired_attempts
from app.worker.queue import claim_batch, recover_stale_deliveries

log = structlog.get_logger(__name__)


async def refresh_queue_metrics(session_factory: async_sessionmaker[AsyncSession]) -> int:
    """Обновить gauge hookpost_deliveries_queue_size (pending + retrying)."""
    async with session_factory() as session:
        pending = (
            await session.scalar(
                select(func.count())
                .select_from(Delivery)
                .where(Delivery.status.in_((DeliveryStatus.pending, DeliveryStatus.retrying)))
            )
            or 0
        )
    DELIVERIES_QUEUE_SIZE.set(pending)
    return pending


async def run_once(
    session_factory: async_sessionmaker[AsyncSession],
    client: httpx.AsyncClient,
) -> int:
    """Один цикл: восстановить зависшие, захватить пачку, доставить. Вернёт размер пачки."""
    async with session_factory() as session:
        recovered = await recover_stale_deliveries(session)
        claimed = await claim_batch(session)
        await session.commit()

    if recovered:
        log.warning("worker.stale_recovered", count=recovered)
    try:
        if not claimed:
            return 0
        await dispatch_batch(claimed, session_factory=session_factory, client=client)
        return len(claimed)
    finally:
        await refresh_queue_metrics(session_factory)


async def run_poller(
    session_factory: async_sessionmaker[AsyncSession] = SessionLocal,
    *,
    stop_event: asyncio.Event | None = None,
    client_factory: Callable[[], httpx.AsyncClient] = create_http_client,
) -> None:
    """Бесконечный цикл воркера до stop_event (SIGINT/SIGTERM)."""
    stop = stop_event or asyncio.Event()
    log.info(
        "worker.started",
        batch_size=settings.delivery_batch_size,
        poll_interval=settings.delivery_poll_interval,
        max_concurrency=settings.delivery_max_concurrency,
        max_attempts=settings.delivery_max_attempts,
        attempt_retention_days=settings.delivery_attempt_retention_days,
    )

    async with client_factory() as client:
        await purge_expired_attempts(session_factory)
        last_cleanup = time.monotonic()
        while not stop.is_set():
            processed = await run_once(session_factory, client)
            if time.monotonic() - last_cleanup >= settings.delivery_cleanup_interval_seconds:
                await purge_expired_attempts(session_factory)
                last_cleanup = time.monotonic()
            if processed:
                continue  # пачка была непустой — сразу смотрим следующую, без паузы
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.delivery_poll_interval)

    log.info("worker.stopped")


async def _amain() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # Windows: add_signal_handler не поддерживается, Ctrl+C ловит main() как KeyboardInterrupt
        with suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    try:
        await run_poller(stop_event=stop)
    finally:
        await engine.dispose()


def start_metrics_server(port: int, host: str = "127.0.0.1") -> bool:
    """Поднять /metrics воркера на отдельном порту (метрики доставок — в его процессе)."""
    if port <= 0:
        return False
    start_http_server(port, addr=host)
    log.info("worker.metrics_started", host=host, port=port)
    return True


def main() -> None:
    configure_logging()
    start_metrics_server(settings.worker_metrics_port, settings.worker_metrics_host)
    try:
        asyncio.run(_amain())
    except KeyboardInterrupt:
        log.info("worker.interrupted")


if __name__ == "__main__":
    main()
