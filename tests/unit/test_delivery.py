import json
import socket
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import httpcore
import httpx
import pytest

from app.models.endpoint import Endpoint
from app.models.event import Event
from app.services.delivery import (
    DeliveryResult,
    build_payload,
    create_http_client,
    deliver,
)
from app.services.signing import verify

SECRET = "whsec_unit_test_secret"
EVENT_ID = UUID("11111111-1111-1111-1111-111111111111")
RECEIVER_URL = "http://receiver.test/hook"
Handler = Callable[[httpx.Request], httpx.Response]


def _event() -> Event:
    return Event(
        id=EVENT_ID,
        type="invoice.paid",
        payload={"amount": 100, "currency": "USD"},
        created_at=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
    )


def _endpoint(url: str = RECEIVER_URL) -> Endpoint:
    return Endpoint(id=uuid4(), url=url, secret=SECRET)


async def _deliver(
    handler: Handler,
    *,
    endpoint: Endpoint | None = None,
    attempt: int = 1,
    allow_private: bool = True,
    max_response_bytes: int = 1024,
) -> DeliveryResult:
    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        return await deliver(
            client,
            _event(),
            endpoint or _endpoint(),
            attempt=attempt,
            allow_private=allow_private,
            max_response_bytes=max_response_bytes,
        )


def test_payload_is_stable_json_with_event_id_type_and_data() -> None:
    first = build_payload(_event())
    second = build_payload(_event())

    assert first == second
    assert json.loads(first) == {
        "id": str(EVENT_ID),
        "type": "invoice.paid",
        "created_at": "2026-01-02T03:04:05+00:00",
        "data": {"amount": 100, "currency": "USD"},
    }


async def test_signed_request_contains_expected_headers_and_body() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"ok": True})

    result = await _deliver(handler, attempt=3)

    assert result.ok is True
    assert result.status_code == 200
    assert result.error is None
    assert result.retryable is False
    assert result.duration_ms is not None
    assert result.duration_ms >= 0

    assert len(captured) == 1
    request = captured[0]
    assert request.method == "POST"
    assert str(request.url) == RECEIVER_URL
    assert request.headers["content-type"] == "application/json"
    assert request.headers["user-agent"] == "Hookpost/0.1"
    assert request.headers["x-event-id"] == str(EVENT_ID)
    assert request.headers["x-event-type"] == "invoice.paid"
    assert request.headers["x-attempt"] == "3"
    assert verify(SECRET, request.content, request.headers["x-signature"])
    assert json.loads(request.content)["data"] == {"amount": 100, "currency": "USD"}


@pytest.mark.parametrize("status_code", [200, 201, 202, 204])
async def test_2xx_is_success(status_code: int) -> None:
    result = await _deliver(lambda request: httpx.Response(status_code))

    assert result.ok is True
    assert result.status_code == status_code
    assert result.error is None


@pytest.mark.parametrize("status_code", [408, 429, 500, 502, 503, 504])
async def test_5xx_and_408_429_are_retryable(status_code: int) -> None:
    result = await _deliver(lambda request: httpx.Response(status_code, text="upstream trouble"))

    assert result.ok is False
    assert result.status_code == status_code
    assert result.retryable is True
    assert result.error == f"HTTP {status_code}: upstream trouble"


@pytest.mark.parametrize("status_code", [301, 302, 400, 401, 403, 404, 410, 422])
async def test_other_statuses_are_permanent_failures(status_code: int) -> None:
    result = await _deliver(lambda request: httpx.Response(status_code))

    assert result.ok is False
    assert result.status_code == status_code
    assert result.retryable is False
    assert result.error == f"HTTP {status_code}"


async def test_error_snippet_is_collapsed_and_bounded() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="  boom \n\t happened  " + "x" * 1000)

    result = await _deliver(handler)

    assert result.error is not None
    assert result.error.startswith("HTTP 500: boom happened ")
    # тело читается не больше delivery_max_response_bytes (1024) и сниппет режется до 200
    assert result.error == "HTTP 500: boom happened " + "x" * (200 - len("boom happened "))


async def test_long_network_error_message_is_clipped() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("x" * 5000, request=request)

    result = await _deliver(handler)

    assert result.error is not None
    assert len(result.error) == 500
    assert result.error.endswith("...")


async def test_timeout_is_retryable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow receiver", request=request)

    result = await _deliver(handler)

    assert result.ok is False
    assert result.status_code is None
    assert result.retryable is True
    assert result.error == "timeout: ReadTimeout"


async def test_network_error_is_retryable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    result = await _deliver(handler)

    assert result.ok is False
    assert result.status_code is None
    assert result.retryable is True
    assert result.error is not None
    assert result.error.startswith("network error: ConnectError")


class _CountingStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks
        self.consumed = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            self.consumed += 1
            yield chunk


async def test_response_body_read_is_limited_by_max_response_bytes() -> None:
    stream = _CountingStream([b"a" * 60] * 10)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, stream=stream)

    result = await _deliver(handler, max_response_bytes=100)

    assert result.retryable is True
    assert result.error == "HTTP 500: " + "a" * 100
    assert stream.consumed == 2  # третий чанк уже не читаем


async def test_ssrf_private_address_is_permanent_failure_without_request() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200)

    result = await _deliver(
        handler,
        endpoint=_endpoint("http://127.0.0.1:9000/hook"),
        allow_private=False,
    )

    assert calls == []
    assert result.ok is False
    assert result.status_code is None
    assert result.retryable is False
    assert result.error is not None
    assert result.error.startswith("unsafe url:")
    assert "127.0.0.1" in result.error


async def test_non_http_scheme_rejected_even_when_private_allowed() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("request must not be sent")

    result = await _deliver(handler, endpoint=_endpoint("file:///etc/passwd"))

    assert result.ok is False
    assert result.retryable is False
    assert result.error is not None
    assert "unsupported scheme" in result.error


class _RecordingBackend:
    """Заглушка сетевого backend'а: запоминает host и сразу роняет коннект."""

    def __init__(self) -> None:
        self.hosts: list[str] = []

    async def connect_tcp(self, host: str, port: int, **kwargs: Any) -> httpcore.AsyncNetworkStream:
        self.hosts.append(host)
        raise httpcore.ConnectError("stop before real socket")

    async def connect_unix_socket(self, *args: Any, **kwargs: Any) -> Any:
        raise httpcore.UnsupportedProtocol("no unix sockets")

    async def sleep(self, seconds: float) -> None:
        return None


def _fake_resolver(ip: str, calls: list[tuple[str, int]]) -> Callable[..., list[tuple[Any, ...]]]:
    def fake(host: str, port: int, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        calls.append((host, port))
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port))]

    return fake


def _swap_inner_backend(http_client: httpx.AsyncClient, inner: Any) -> None:
    transport = http_client._transport
    pool = transport._pool  # type: ignore[attr-defined]
    pool._network_backend._inner = inner


async def test_tcp_connects_to_validated_ip_not_to_hostname(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, int]] = []
    monkeypatch.setattr(socket, "getaddrinfo", _fake_resolver("93.184.216.34", calls))
    recording = _RecordingBackend()

    async with create_http_client(allow_private=False) as http_client:
        _swap_inner_backend(http_client, recording)
        result = await deliver(
            http_client,
            _event(),
            _endpoint("http://receiver.test/hook"),
            attempt=1,
            allow_private=False,
            max_response_bytes=1024,
        )

    assert result.ok is False
    assert result.retryable is True
    assert result.error is not None
    assert result.error.startswith("network error: ConnectError")
    # TCP пошёл на проверенный IP, а не на имя (имя резолвилось бы ещё раз внутри anyio)
    assert recording.hosts == ["93.184.216.34"]
    # pre-check + резолв непосредственно перед коннектом
    assert calls == [("receiver.test", 80), ("receiver.test", 80)]


async def test_dns_rebinding_on_connect_is_rejected_without_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, int]] = []

    def fake(host: str, port: int, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        calls.append((host, port))
        # первый ответ (pre-check) публичный, второй (момент коннекта) — loopback
        ip = "93.184.216.34" if len(calls) == 1 else "127.0.0.1"
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake)
    recording = _RecordingBackend()

    async with create_http_client(allow_private=False) as http_client:
        _swap_inner_backend(http_client, recording)
        result = await deliver(
            http_client,
            _event(),
            _endpoint("http://rebind.test/hook"),
            attempt=1,
            allow_private=False,
            max_response_bytes=1024,
        )

    assert len(calls) == 2
    # до TCP не дошло: перерезолв на коннекте отверг приватный адрес
    assert recording.hosts == []
    assert result.ok is False
    assert result.retryable is False
    assert result.error is not None
    assert result.error.startswith("unsafe url:")
    assert "127.0.0.1" in result.error


async def test_allow_private_bypasses_pinning_for_local_dev() -> None:
    recording = _RecordingBackend()

    async with create_http_client(allow_private=True) as http_client:
        _swap_inner_backend(http_client, recording)
        result = await deliver(
            http_client,
            _event(),
            _endpoint("http://localhost:9000/hook"),
            attempt=1,
            allow_private=True,
            max_response_bytes=1024,
        )

    assert recording.hosts == ["localhost"]
    assert result.ok is False
    assert result.retryable is True
