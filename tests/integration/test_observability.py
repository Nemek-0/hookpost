import re
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from httpx import AsyncClient
from prometheus_client import REGISTRY, generate_latest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import settings
from app.models.delivery import Delivery, DeliveryAttempt, DeliveryStatus
from app.worker.maintenance import purge_expired_attempts
from app.worker.poller import refresh_queue_metrics, run_once
from tests.integration.conftest import TenantCtx

HEX32 = re.compile(r"^[0-9a-f]{32}$")


async def test_request_id_header_is_propagated_or_generated(
    client: AsyncClient, tenant: TenantCtx
) -> None:
    passed = await client.get("/health", headers={"X-Request-ID": "req-abc-123"})
    assert passed.status_code == 200
    assert passed.headers["x-request-id"] == "req-abc-123"

    generated = await client.get("/health")
    assert HEX32.match(generated.headers["x-request-id"])

    # слишком длинный идентификатор не пробрасываем, а генерируем новый
    too_long = await client.get("/health", headers={"X-Request-ID": "x" * 65})
    assert HEX32.match(too_long.headers["x-request-id"])
    assert too_long.headers["x-request-id"] != "x" * 65

    # заголовок есть и на прикладных ответах (включая ошибки)
    unauth = await client.get("/v1/endpoints")
    assert unauth.status_code == 401
    assert "x-request-id" in unauth.headers

    with_id = await client.get("/v1/endpoints", headers=tenant.headers)
    assert with_id.status_code == 200
    assert HEX32.match(with_id.headers["x-request-id"])

    # пустой заголовок — как будто его нет
    empty = await client.get("/health", headers={"X-Request-ID": "   "})
    assert HEX32.match(empty.headers["x-request-id"])


async def test_metrics_endpoint_exposes_http_metrics(
    client: AsyncClient, tenant: TenantCtx
) -> None:
    await client.get("/v1/stats", headers=tenant.headers)
    resp = await client.get("/metrics")
    assert resp.status_code == 200
    assert "text/plain" in resp.headers["content-type"]
    body = resp.text
    assert "http_requests_total" in body
    assert "http_request_duration_seconds" in body


def _sample(name: str, labels: dict[str, str] | None = None) -> float:
    # у Counter с метками дочерний sample появляется только после первого inc
    value = REGISTRY.get_sample_value(name, labels or {})
    return 0.0 if value is None else value


async def test_worker_updates_delivery_metrics(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ep = await client.post(
        "/v1/endpoints", headers=tenant.headers, json={"url": "http://localhost:9000/hook"}
    )
    assert ep.status_code == 201
    ok_event = await client.post(
        "/v1/events", headers=tenant.headers, json={"type": "metrics.test", "payload": {}}
    )
    fail_event = await client.post(
        "/v1/events", headers=tenant.headers, json={"type": "metrics.test", "payload": {}}
    )
    assert ok_event.status_code == 202
    assert fail_event.status_code == 202
    ok_event_id = ok_event.json()["id"]
    fail_event_id = fail_event.json()["id"]

    # в очереди 2 pending-доставки
    assert await refresh_queue_metrics(session_factory) == 2
    assert _sample("hookpost_deliveries_queue_size") == 2.0

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200 if request.headers["x-event-id"] == ok_event_id else 400)

    before_succeeded = _sample("hookpost_deliveries_total", {"status": "succeeded"})
    before_failed = _sample("hookpost_deliveries_total", {"status": "failed"})
    before_succeeded_attempts = _sample("hookpost_delivery_attempts_total", {"result": "succeeded"})
    before_failed_attempts = _sample("hookpost_delivery_attempts_total", {"result": "failed"})
    before_duration = _sample("hookpost_delivery_attempt_duration_seconds_count")

    # 400 — постоянная ошибка (failed сразу); max_attempts не влияет
    monkeypatch.setattr(settings, "delivery_max_attempts", 8)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        processed = await run_once(session_factory, http_client)
    assert processed == 2

    assert _sample("hookpost_deliveries_total", {"status": "succeeded"}) == before_succeeded + 1
    assert _sample("hookpost_deliveries_total", {"status": "failed"}) == before_failed + 1
    assert _sample("hookpost_delivery_attempts_total", {"result": "succeeded"}) == (
        before_succeeded_attempts + 1
    )
    assert _sample("hookpost_delivery_attempts_total", {"result": "failed"}) == (
        before_failed_attempts + 1
    )
    assert _sample("hookpost_delivery_attempt_duration_seconds_count") == before_duration + 2
    assert _sample("hookpost_deliveries_queue_size") == 0.0

    async with session_factory() as session:
        statuses = {
            str(d.event_id): d.status for d in (await session.scalars(select(Delivery))).all()
        }
    assert statuses == {
        ok_event_id: DeliveryStatus.succeeded,
        fail_event_id: DeliveryStatus.failed,
    }

    # метрики доставок отдаёт /metrics воркера (тот же реестр процесса воркера)
    rendered = generate_latest(REGISTRY).decode()
    assert 'hookpost_deliveries_total{status="succeeded"}' in rendered
    assert 'hookpost_deliveries_total{status="failed"}' in rendered
    assert 'hookpost_delivery_attempts_total{result="succeeded"}' in rendered
    assert 'hookpost_delivery_attempts_total{result="failed"}' in rendered
    assert "hookpost_delivery_attempt_duration_seconds_bucket" in rendered
    assert "hookpost_deliveries_queue_size " in rendered


async def test_purge_expired_attempts_respects_retention(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resp = await client.post(
        "/v1/endpoints", headers=tenant.headers, json={"url": "http://localhost:9000/hook"}
    )
    assert resp.status_code == 201
    ev = await client.post(
        "/v1/events", headers=tenant.headers, json={"type": "cleanup.test", "payload": {}}
    )
    assert ev.status_code == 202

    async with session_factory() as session:
        delivery = await session.scalar(select(Delivery))
        assert delivery is not None
        old_attempt = DeliveryAttempt(
            delivery_id=delivery.id,
            attempt_no=1,
            status_code=500,
            duration_ms=10,
            created_at=datetime.now(UTC) - timedelta(days=31),
        )
        fresh_attempt = DeliveryAttempt(
            delivery_id=delivery.id,
            attempt_no=2,
            status_code=200,
            duration_ms=10,
            created_at=datetime.now(UTC) - timedelta(days=1),
        )
        session.add_all([old_attempt, fresh_attempt])
        await session.commit()
        old_id, fresh_id = old_attempt.id, fresh_attempt.id

    monkeypatch.setattr(settings, "delivery_attempt_retention_days", 30)
    deleted = await purge_expired_attempts(session_factory)
    assert deleted == 1

    async with session_factory() as session:
        remaining = set((await session.scalars(select(DeliveryAttempt.id))).all())
    assert fresh_id in remaining
    assert old_id not in remaining

    # повторный запуск ничего не удаляет
    assert await purge_expired_attempts(session_factory) == 0


async def test_purge_uses_configured_retention_days(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resp = await client.post(
        "/v1/endpoints", headers=tenant.headers, json={"url": "http://localhost:9000/hook"}
    )
    assert resp.status_code == 201
    ev = await client.post(
        "/v1/events", headers=tenant.headers, json={"type": "cleanup.test", "payload": {}}
    )
    assert ev.status_code == 202

    async with session_factory() as session:
        delivery = await session.scalar(select(Delivery))
        assert delivery is not None
        session.add(
            DeliveryAttempt(
                delivery_id=delivery.id,
                attempt_no=1,
                status_code=200,
                duration_ms=5,
                created_at=datetime.now(UTC) - timedelta(days=2),
            )
        )
        await session.commit()

    monkeypatch.setattr(settings, "delivery_attempt_retention_days", 1)
    assert await purge_expired_attempts(session_factory) == 1


async def test_keyset_and_retention_indexes_exist(db_engine: AsyncEngine) -> None:
    async with db_engine.connect() as conn:
        names = set(
            (
                await conn.execute(
                    text(
                        "SELECT indexname FROM pg_indexes "
                        "WHERE tablename IN ('deliveries', 'delivery_attempts')"
                    )
                )
            )
            .scalars()
            .all()
        )
    # ключ keyset-пагинации /v1/deliveries и /v1/dlq + индекс под retention-чистку попыток
    assert "ix_deliveries_created_at_id" in names
    assert "ix_delivery_attempts_created_at" in names
