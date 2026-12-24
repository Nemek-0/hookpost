"""Доставка одного вебхука: подпись, POST, классификация результата.

Здесь нет обращений к БД: функция возвращает DeliveryResult, а запись попытки
и обновление статуса делает dispatcher.
"""

import json
import time
from dataclasses import dataclass
from typing import Any

import httpcore
import httpx

from app.core.config import settings
from app.models.endpoint import Endpoint
from app.models.event import Event
from app.services.signing import sign
from app.services.ssrf import UnsafeURLError, assert_public_url, resolve_public_addresses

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


class PinnedNetworkBackend(httpcore.AsyncNetworkBackend):
    """Резолвит хост в момент TCP-коннекта, проверяет все IP и подключается к проверенному.

    Закрывает DNS rebinding (TOCTOU): между проверкой URL и HTTP-запросом httpx больше
    не резолвит имя сам — соединение открывается на IP из только что проверенного
    DNS-ответа. Если DNS вернул приватный адрес на этом шаге, коннект не состоится.
    """

    def __init__(self, *, allow_private: bool) -> None:
        self._allow_private = allow_private
        self._inner = httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109 - сигнатура httpcore.AsyncNetworkBackend
        local_address: str | None = None,
        socket_options: Any = None,
    ) -> Any:
        if self._allow_private:
            # dev-режим: пиннинг не нужен, доверяем системному резолверу
            return await self._inner.connect_tcp(
                host,
                port,
                timeout=timeout,
                local_address=local_address,
                socket_options=socket_options,
            )

        addresses = await resolve_public_addresses(host, port)
        last_error: Exception | None = None
        for address in addresses:
            try:
                return await self._inner.connect_tcp(
                    address,
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last_error = exc
        assert last_error is not None  # addresses не пуст — resolve гарантирует
        raise last_error

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109 - сигнатура httpcore.AsyncNetworkBackend
        socket_options: Any = None,
    ) -> Any:
        raise httpcore.UnsupportedProtocol("unix sockets are not allowed for webhook delivery")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class PinnedHTTPTransport(httpx.AsyncHTTPTransport):
    """httpx-транспорт без прокси из окружения и с пиннингом проверенных IP."""

    def __init__(self, *, allow_private: bool, limits: httpx.Limits) -> None:
        # trust_env=False: HTTP_PROXY/HTTPS_PROXY не должны уводить доставку мимо проверки
        super().__init__(limits=limits, trust_env=False, retries=0)
        pool = self._pool
        if not isinstance(pool, httpcore.AsyncConnectionPool):  # pragma: no cover
            raise RuntimeError("pinned transport requires a plain httpcore connection pool")
        # httpcore 1.x не отдаёт network_backend параметром в httpx-транспорт, поэтому
        # подменяем его в уже созданном пуле (сам пул, TLS-контекст и keep-alive не трогаем).
        pool._network_backend = PinnedNetworkBackend(allow_private=allow_private)


def create_http_client(*, allow_private: bool | None = None) -> httpx.AsyncClient:
    """Общий на воркер клиент: таймауты, лимиты соединений, без редиректов (SSRF).

    allow_private по умолчанию берётся из settings.allow_private_endpoints: в локальной
    разработке разрешаем приватные адреса, в остальных случаях — пиннинг публичных IP.
    """
    private = settings.allow_private_endpoints if allow_private is None else allow_private
    limits = httpx.Limits(
        max_connections=settings.delivery_max_concurrency,
        max_keepalive_connections=settings.delivery_max_concurrency,
    )
    return httpx.AsyncClient(
        transport=PinnedHTTPTransport(allow_private=private, limits=limits),
        timeout=httpx.Timeout(
            settings.delivery_total_timeout,
            connect=settings.delivery_connect_timeout,
        ),
        follow_redirects=False,
        trust_env=False,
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
    except UnsafeURLError as exc:
        # DNS перерезолвился уже на коннекте и вернул приватный адрес — permanent failure
        return DeliveryResult(
            ok=False,
            error=_clip(f"unsafe url: {exc}"),
            duration_ms=elapsed_ms(),
            retryable=False,
        )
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
