"""Цикл воркера: recovery → захват пачки → параллельная доставка."""

import asyncio
import signal
from collections.abc import Callable
from contextlib import suppress

import httpx
import structlog
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import settings
from app.core.logging import configure_logging
from app.db.session import SessionLocal, engine
from app.services.delivery import create_http_client
from app.worker.dispatcher import dispatch_batch
from app.worker.queue import claim_batch, recover_stale_deliveries

log = structlog.get_logger(__name__)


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
    if not claimed:
        return 0

    await dispatch_batch(claimed, session_factory=session_factory, client=client)
    return len(claimed)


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
    )

    async with client_factory() as client:
        while not stop.is_set():
            processed = await run_once(session_factory, client)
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


def main() -> None:
    configure_logging()
    try:
        asyncio.run(_amain())
    except KeyboardInterrupt:
        log.info("worker.interrupted")


if __name__ == "__main__":
    main()
