import asyncio
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import httpx
import pytest
import pytest_asyncio
import uvicorn
from httpx import AsyncClient
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import sink.main as sink_module
from app.core.config import settings
from app.models.delivery import Delivery, DeliveryAttempt, DeliveryStatus
from app.models.endpoint import Endpoint
from app.models.event import Event
from app.services.delivery import create_http_client
from app.services.signing import verify
from app.worker.poller import run_once, run_poller
from app.worker.queue import claim_batch
from tests.integration.conftest import TenantCtx

ResponseSpec = httpx.Response | Exception | Callable[[httpx.Request], httpx.Response]


class FakeReceiver:
    """httpx.MockTransport-обработчик: отдаёт заранее заданные ответы/исключения."""

    def __init__(self, *responses: ResponseSpec) -> None:
        self._responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not self._responses:
            return httpx.Response(200, json={"ok": True})
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        if callable(item):
            return item(request)
        return item

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self))


@pytest_asyncio.fixture(autouse=True)
async def _clean_delivery_tables(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[None]:
    """Очередь должна быть пустой до каждого теста: воркер забирает доставки всех тенантов."""
    async with session_factory() as session:
        await session.execute(delete(DeliveryAttempt))
        await session.execute(delete(Delivery))
        await session.execute(delete(Event))
        await session.execute(delete(Endpoint))
        await session.commit()
    yield


async def _create_endpoint(
    client: AsyncClient,
    headers: dict[str, str],
    url: str = "http://localhost:9000/hook",
) -> dict[str, Any]:
    resp = await client.post("/v1/endpoints", headers=headers, json={"url": url})
    assert resp.status_code == 201, resp.text
    return dict(resp.json())


async def _create_event(
    client: AsyncClient,
    headers: dict[str, str],
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    resp = await client.post(
        "/v1/events",
        headers=headers,
        json={"type": "order.created", "payload": payload or {"order_id": 7}},
    )
    assert resp.status_code == 202, resp.text
    return dict(resp.json())


async def _only_delivery(
    session_factory: async_sessionmaker[AsyncSession], event_id: str
) -> Delivery:
    async with session_factory() as session:
        rows = list(
            (
                await session.scalars(select(Delivery).where(Delivery.event_id == UUID(event_id)))
            ).all()
        )
    assert len(rows) == 1
    return rows[0]


async def _get_delivery(
    session_factory: async_sessionmaker[AsyncSession], delivery_id: UUID
) -> Delivery:
    async with session_factory() as session:
        delivery = await session.scalar(select(Delivery).where(Delivery.id == delivery_id))
    assert delivery is not None
    return delivery


async def _attempts(
    session_factory: async_sessionmaker[AsyncSession], delivery_id: UUID
) -> list[DeliveryAttempt]:
    async with session_factory() as session:
        return list(
            (
                await session.scalars(
                    select(DeliveryAttempt)
                    .where(DeliveryAttempt.delivery_id == delivery_id)
                    .order_by(DeliveryAttempt.created_at, DeliveryAttempt.attempt_no)
                )
            ).all()
        )


async def _make_due(session_factory: async_sessionmaker[AsyncSession], delivery_id: UUID) -> None:
    async with session_factory() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == delivery_id)
            .values(next_attempt_at=datetime.now(UTC) - timedelta(seconds=1))
        )
        await session.commit()


async def test_successful_delivery_records_attempt_with_valid_signature(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    endpoint = await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers, payload={"order_id": 7, "total": 500})
    receiver = FakeReceiver()

    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1

    assert len(receiver.requests) == 1
    request = receiver.requests[0]
    assert request.headers["x-event-id"] == event["id"]
    assert request.headers["x-event-type"] == "order.created"
    assert request.headers["x-attempt"] == "1"
    assert verify(endpoint["secret"], request.content, request.headers["x-signature"])
    payload = httpx.Response(200, content=request.content).json()
    assert payload["id"] == event["id"]
    assert payload["type"] == "order.created"
    assert datetime.fromisoformat(payload["created_at"]) == datetime.fromisoformat(
        event["created_at"]
    )
    assert payload["data"] == {"order_id": 7, "total": 500}

    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.succeeded
    assert delivery.attempts == 1
    assert delivery.response_status == 200
    assert delivery.last_error is None
    assert delivery.locked_until is None

    attempts = await _attempts(session_factory, delivery.id)
    assert [(a.attempt_no, a.status_code, a.error) for a in attempts] == [(1, 200, None)]
    assert attempts[0].duration_ms is not None
    assert attempts[0].duration_ms >= 0

    # больше доставлять нечего
    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 0
    assert len(receiver.requests) == 1


async def test_retryable_failure_backs_off_then_succeeds(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    receiver = FakeReceiver(httpx.Response(500, text="boom"))

    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1

        delivery = await _only_delivery(session_factory, event["id"])
        assert delivery.status is DeliveryStatus.retrying
        assert delivery.attempts == 1
        assert delivery.response_status == 500
        assert delivery.last_error == "HTTP 500: boom"
        assert delivery.locked_until is None
        assert delivery.next_attempt_at > datetime.now(UTC) + timedelta(seconds=30)

        attempts = await _attempts(session_factory, delivery.id)
        assert [(a.attempt_no, a.status_code, a.error) for a in attempts] == [
            (1, 500, "HTTP 500: boom")
        ]

        # до наступления next_attempt_at повторно не берём
        assert await run_once(session_factory, worker_client) == 0
        assert len(receiver.requests) == 1

        await _make_due(session_factory, delivery.id)
        assert await run_once(session_factory, worker_client) == 1

    assert [request.headers["x-attempt"] for request in receiver.requests] == ["1", "2"]

    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.succeeded
    assert delivery.attempts == 2
    assert delivery.response_status == 200
    assert delivery.last_error is None

    attempts = await _attempts(session_factory, delivery.id)
    assert [(a.attempt_no, a.status_code) for a in attempts] == [(1, 500), (2, 200)]


async def test_permanent_4xx_fails_without_retry(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    receiver = FakeReceiver(httpx.Response(400, text="bad request"))

    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1
        assert await run_once(session_factory, worker_client) == 0

    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.failed
    assert delivery.attempts == 1
    assert delivery.response_status == 400
    assert delivery.last_error == "HTTP 400: bad request"
    assert len(receiver.requests) == 1


async def test_exhausted_attempts_move_delivery_to_dlq(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "delivery_max_attempts", 2)
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    receiver = FakeReceiver(httpx.Response(503, text="down"), httpx.Response(503, text="down"))

    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1
        delivery = await _only_delivery(session_factory, event["id"])
        assert delivery.status is DeliveryStatus.retrying

        await _make_due(session_factory, delivery.id)
        assert await run_once(session_factory, worker_client) == 1

        delivery = await _only_delivery(session_factory, event["id"])
        assert delivery.status is DeliveryStatus.failed
        assert delivery.attempts == 2
        assert delivery.last_error == "HTTP 503: down"

        # failed (DLQ) воркер сам не трогает — только через replay
        await _make_due(session_factory, delivery.id)
        assert await run_once(session_factory, worker_client) == 0

    attempts = await _attempts(session_factory, delivery.id)
    assert [(a.attempt_no, a.status_code) for a in attempts] == [(1, 503), (2, 503)]


async def test_network_error_is_retried(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    receiver = FakeReceiver(httpx.ConnectError("connection refused"))

    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1
        delivery = await _only_delivery(session_factory, event["id"])
        assert delivery.status is DeliveryStatus.retrying
        assert delivery.response_status is None
        assert delivery.last_error is not None
        assert delivery.last_error.startswith("network error: ConnectError")

        await _make_due(session_factory, delivery.id)
        assert await run_once(session_factory, worker_client) == 1

    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.succeeded
    assert delivery.attempts == 2


async def test_unsafe_url_at_delivery_time_fails_without_request(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    endpoint = await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)

    # DNS/адрес endpoint'а мог измениться уже после регистрации — проверяем перед отправкой
    async with session_factory() as session:
        await session.execute(
            update(Endpoint)
            .where(Endpoint.id == UUID(endpoint["id"]))
            .values(url="http://127.0.0.1:9000/hook")
        )
        await session.commit()
    monkeypatch.setattr(settings, "allow_private_endpoints", False)

    receiver = FakeReceiver()
    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1

    assert receiver.requests == []
    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.failed
    assert delivery.attempts == 1
    assert delivery.response_status is None
    assert delivery.last_error is not None
    assert delivery.last_error.startswith("unsafe url:")
    assert "127.0.0.1" in delivery.last_error


async def test_delivery_after_worker_crash_is_recovered_once_lease_expires(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    delivery_id = (await _only_delivery(session_factory, event["id"])).id

    # Воркер захватил доставку и «упал» до отправки/записи результата
    async with session_factory() as session:
        claimed = await claim_batch(session)
        await session.commit()
    assert [item.delivery_id for item in claimed] == [delivery_id]

    delivery = await _get_delivery(session_factory, delivery_id)
    assert delivery.status is DeliveryStatus.delivering
    assert delivery.attempts == 1
    assert delivery.locked_until is not None

    receiver = FakeReceiver()
    async with receiver.client() as worker_client:
        # lease ещё жив — другой воркер строку не трогает
        assert await run_once(session_factory, worker_client) == 0
        assert (await _get_delivery(session_factory, delivery_id)).status is (
            DeliveryStatus.delivering
        )

        # lease истёк (как после рестарта упавшего воркера) -> recovery -> доставка
        async with session_factory() as session:
            await session.execute(
                update(Delivery)
                .where(Delivery.id == delivery_id)
                .values(locked_until=datetime.now(UTC) - timedelta(seconds=1))
            )
            await session.commit()

        assert await run_once(session_factory, worker_client) == 1

    assert len(receiver.requests) == 1
    assert receiver.requests[0].headers["x-attempt"] == "2"

    delivery = await _get_delivery(session_factory, delivery_id)
    assert delivery.status is DeliveryStatus.succeeded
    assert delivery.attempts == 2
    assert delivery.response_status == 200
    # попытка №1 оборвалась вместе с воркером, записана только успешная №2
    attempts = await _attempts(session_factory, delivery_id)
    assert [(a.attempt_no, a.status_code) for a in attempts] == [(2, 200)]


async def test_stale_delivery_with_exhausted_attempts_goes_to_dlq(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    delivery_id = (await _only_delivery(session_factory, event["id"])).id

    async with session_factory() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == delivery_id)
            .values(
                status=DeliveryStatus.delivering,
                attempts=settings.delivery_max_attempts,
                locked_until=datetime.now(UTC) - timedelta(seconds=1),
            )
        )
        await session.commit()

    receiver = FakeReceiver()
    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 0

    assert receiver.requests == []
    delivery = await _get_delivery(session_factory, delivery_id)
    assert delivery.status is DeliveryStatus.failed
    assert delivery.attempts == settings.delivery_max_attempts
    assert delivery.last_error == "delivery lease expired"
    assert delivery.locked_until is None


async def test_replayed_failed_delivery_is_delivered_again(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    receiver = FakeReceiver(httpx.Response(400, text="bad request"))

    async with receiver.client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1
        delivery = await _only_delivery(session_factory, event["id"])
        assert delivery.status is DeliveryStatus.failed

        replay = await client.post(f"/v1/deliveries/{delivery.id}/replay", headers=tenant.headers)
        assert replay.status_code == 202, replay.text
        assert replay.json()["status"] == "pending"
        assert replay.json()["attempts"] == 0

        assert await run_once(session_factory, worker_client) == 1

    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.succeeded
    assert delivery.attempts == 1
    assert delivery.response_status == 200

    assert [request.headers["x-attempt"] for request in receiver.requests] == ["1", "1"]
    attempts = await _attempts(session_factory, delivery.id)
    assert [(a.attempt_no, a.status_code) for a in attempts] == [(1, 400), (1, 200)]


async def test_run_poller_loop_delivers_and_stops_gracefully(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "delivery_poll_interval", 0.05)
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    receiver = FakeReceiver()

    stop = asyncio.Event()
    task = asyncio.create_task(
        run_poller(session_factory, stop_event=stop, client_factory=receiver.client)
    )
    try:
        deadline = time.monotonic() + 5
        while True:
            delivery = await _only_delivery(session_factory, event["id"])
            if delivery.status is DeliveryStatus.succeeded:
                break
            assert time.monotonic() < deadline, "poller did not deliver in time"
            await asyncio.sleep(0.02)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=5)

    assert task.done() and task.exception() is None
    assert len(receiver.requests) == 1


@pytest.fixture
def sink_url() -> Iterator[str]:
    """Настоящий uvicorn-сервер с sink на случайном свободном порту."""
    config = uvicorn.Config(sink_module.app, host="127.0.0.1", port=0, log_level="warning")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        assert time.monotonic() < deadline, "sink server did not start"
        time.sleep(0.02)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=5)


async def test_real_http_delivery_to_uvicorn_sink(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    sink_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sink_module._attempts.clear()
    sink_module._delivered.clear()
    monkeypatch.setattr(sink_module, "FAIL_FIRST", 0)

    await _create_endpoint(client, tenant.headers, url=f"{sink_url}/hook")
    event = await _create_event(client, tenant.headers, payload={"order_id": 42})

    async with create_http_client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1

    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.succeeded
    assert delivery.attempts == 1
    assert delivery.response_status == 200
    assert delivery.locked_until is None

    async with httpx.AsyncClient() as raw_client:
        received = (await raw_client.get(f"{sink_url}/received")).json()
    assert received["delivered"][event["id"]] == 1
    assert received["attempts"][event["id"]] == 1


async def test_real_http_retry_after_sink_500(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    sink_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sink_module._attempts.clear()
    sink_module._delivered.clear()
    monkeypatch.setattr(sink_module, "FAIL_FIRST", 1)  # первый запрос к event_id получит 500

    await _create_endpoint(client, tenant.headers, url=f"{sink_url}/hook")
    event = await _create_event(client, tenant.headers, payload={"order_id": 43})

    async with create_http_client() as worker_client:
        assert await run_once(session_factory, worker_client) == 1
        delivery = await _only_delivery(session_factory, event["id"])
        assert delivery.status is DeliveryStatus.retrying
        assert delivery.response_status == 500
        assert delivery.last_error is not None
        assert "injected failure" in delivery.last_error

        await _make_due(session_factory, delivery.id)
        assert await run_once(session_factory, worker_client) == 1

    delivery = await _only_delivery(session_factory, event["id"])
    assert delivery.status is DeliveryStatus.succeeded
    assert delivery.attempts == 2
    assert delivery.response_status == 200

    attempts = await _attempts(session_factory, delivery.id)
    assert [(a.attempt_no, a.status_code) for a in attempts] == [(1, 500), (2, 200)]

    async with httpx.AsyncClient() as raw_client:
        received = (await raw_client.get(f"{sink_url}/received")).json()
    assert received["attempts"][event["id"]] == 2
    assert received["delivered"][event["id"]] == 1
