import json
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from uuid import UUID, uuid4

import httpx
import pytest

from app.models.endpoint import Endpoint
from app.models.event import Event
from app.services.delivery import DeliveryResult, build_payload, deliver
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
