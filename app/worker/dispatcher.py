"""Параллельная отправка пачки доставок с ограничением конкурентности.

TODO: asyncio.Semaphore(settings.delivery_max_concurrency),
asyncio.TaskGroup, обработка CancelledError, graceful shutdown.
"""


async def dispatch_batch() -> None:
    raise NotImplementedError("dispatch_batch() ещё не реализован")
