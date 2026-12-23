"""Доставка одного вебхука: подпись, POST, классификация результата.

Здесь нет обращений к БД: функция возвращает DeliveryResult, а запись попытки
и обновление статуса делает dispatcher.
"""

import json
import time
from dataclasses import dataclass

import httpx

from app.core.config import settings
from app.models.endpoint import Endpoint
from app.models.event import Event
from app.services.signing import sign
from app.services.ssrf import UnsafeURLError, assert_public_url

USER_AGENT = "Hookpost/0.1"
MAX_ERROR_CHARS = 500
MAX_SNIPPET_CHARS = 200


@dataclass(slots=True)
class DeliveryResult:
    ok: bool
    status_code: int | None = None
    error: str | None = None
    duration_ms: int | None = None
    retryable: bool = True


def create_http_client() -> httpx.AsyncClient:
    """Общий на воркер клиент: таймауты, лимиты соединений, без редиректов (SSRF)."""
    return httpx.AsyncClient(
        timeout=httpx.Timeout(
            settings.delivery_total_timeout,
            connect=settings.delivery_connect_timeout,
        ),
        limits=httpx.Limits(
            max_connections=settings.delivery_max_concurrency,
            max_keepalive_connections=settings.delivery_max_concurrency,
        ),
        follow_redirects=False,
    )


def build_payload(event: Event) -> bytes:
    """Тело вебхука: компактный JSON, стабильный между ретраями (подпись не «плывёт»)."""
    return json.dumps(
        {
            "id": str(event.id),
            "type": event.type,
            "created_at": event.created_at.isoformat(),
            "data": event.payload,
        },
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    ).encode("utf-8")


def build_headers(event: Event, endpoint: Endpoint, attempt: int, body: bytes) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "User-Agent": USER_AGENT,
        "X-Event-Id": str(event.id),
        "X-Event-Type": event.type,
        "X-Attempt": str(attempt),
        "X-Signature": sign(endpoint.secret, body),
    }


def _clip(text: str, limit: int = MAX_ERROR_CHARS) -> str:
    return text if len(text) <= limit else text[: limit - 3] + "..."


async def _read_limited(response: httpx.Response, limit: int) -> bytes:
    """Читать тело ответа не больше limit байт (враждебный получатель не съест память)."""
    if limit <= 0:
        return b""
    if response.is_stream_consumed:
        # Ответ уже прочитан транспортом (например, MockTransport в тестах)
        return response.content[:limit]
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_raw():
        piece = chunk[: limit - total]
        chunks.append(piece)
        total += len(piece)
        if total >= limit:
            break
    return b"".join(chunks)


async def deliver(
    client: httpx.AsyncClient,
    event: Event,
    endpoint: Endpoint,
    *,
    attempt: int,
    allow_private: bool,
    max_response_bytes: int,
) -> DeliveryResult:
    """Одна попытка доставки. Исключения наружу не выпускаем — всё в DeliveryResult."""
    started = time.perf_counter()

    def elapsed_ms() -> int:
        return int((time.perf_counter() - started) * 1000)

    # SSRF-проверка перед каждой попыткой: DNS мог смениться с момента регистрации endpoint
    try:
        await assert_public_url(endpoint.url, allow_private=allow_private)
    except UnsafeURLError as exc:
        return DeliveryResult(
            ok=False,
            error=_clip(f"unsafe url: {exc}"),
            duration_ms=elapsed_ms(),
            retryable=False,
        )

    body = build_payload(event)
    headers = build_headers(event, endpoint, attempt, body)

    try:
        async with client.stream("POST", endpoint.url, content=body, headers=headers) as response:
            status_code = response.status_code
            raw = await _read_limited(response, max_response_bytes)
    except httpx.TimeoutException as exc:
        return DeliveryResult(
            ok=False,
            error=f"timeout: {type(exc).__name__}",
            duration_ms=elapsed_ms(),
            retryable=True,
        )
    except httpx.HTTPError as exc:
        return DeliveryResult(
            ok=False,
            error=_clip(f"network error: {type(exc).__name__}: {exc}"),
            duration_ms=elapsed_ms(),
            retryable=True,
        )

    duration_ms = elapsed_ms()

    if 200 <= status_code < 300:
        return DeliveryResult(
            ok=True,
            status_code=status_code,
            duration_ms=duration_ms,
            retryable=False,
        )

    # 408/429 и 5xx — временные (ретраим), прочие 4xx и 3xx (редиректы не следуем) — нет
    retryable = status_code in (408, 429) or status_code >= 500
    snippet = " ".join(raw.decode("utf-8", errors="replace").split())[:MAX_SNIPPET_CHARS]
    error = f"HTTP {status_code}: {snippet}" if snippet else f"HTTP {status_code}"
    return DeliveryResult(
        ok=False,
        status_code=status_code,
        error=_clip(error),
        duration_ms=duration_ms,
        retryable=retryable,
    )
