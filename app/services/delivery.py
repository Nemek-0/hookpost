"""Доставка одного вебхука: подпись, POST, разбор результата.

TODO:
- общий httpx.AsyncClient с лимитами (max_connections, timeouts из settings);
- follow_redirects=False, чтение не более delivery_max_response_bytes;
- классификация результата: 2xx -> succeeded, 4xx -> failed (кроме 408/429),
  5xx/таймаут/сеть -> retrying с backoff;
- запись DeliveryAttempt и обновление Delivery в одной транзакции.
"""

from dataclasses import dataclass

from app.models.delivery import Delivery
from app.models.endpoint import Endpoint
from app.models.event import Event


@dataclass(slots=True)
class DeliveryResult:
    ok: bool
    status_code: int | None = None
    error: str | None = None
    duration_ms: int | None = None
    retryable: bool = True


async def deliver(event: Event, endpoint: Endpoint, delivery: Delivery) -> DeliveryResult:
    raise NotImplementedError("deliver() ещё не реализован")
