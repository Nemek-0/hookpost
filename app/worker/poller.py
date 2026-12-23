import asyncio

import structlog

from app.core.config import settings
from app.core.logging import configure_logging

log = structlog.get_logger(__name__)


async def run_poller() -> None:
    """TODO: цикл выборки готовых доставок.

    На каждой итерации:
        SELECT id FROM deliveries
        WHERE status IN ('pending', 'retrying') AND next_attempt_at <= now()
        ORDER BY next_attempt_at
        LIMIT :batch
        FOR UPDATE SKIP LOCKED;
    Помечаем status='delivering', locked_until=now()+timeout, отдаём в dispatcher.
    """
    log.info(
        "poller.started",
        batch_size=settings.delivery_batch_size,
        poll_interval=settings.delivery_poll_interval,
    )
    # stub: реальный poller будет ждать события/таймер (asyncio.Event), а не sleep
    while True:  # noqa: ASYNC110
        await asyncio.sleep(settings.delivery_poll_interval)


def main() -> None:
    configure_logging()
    try:
        asyncio.run(run_poller())
    except KeyboardInterrupt:
        log.info("poller.stopped")


if __name__ == "__main__":
    main()
