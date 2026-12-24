from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from httpx import AsyncClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.delivery import Delivery, DeliveryAttempt, DeliveryStatus
from tests.integration.conftest import TenantCtx


async def _create_endpoint(client: AsyncClient, headers: dict[str, str]) -> dict[str, Any]:
    resp = await client.post(
        "/v1/endpoints", headers=headers, json={"url": "http://localhost:9000/hook"}
    )
    assert resp.status_code == 201, resp.text
    return dict(resp.json())


async def _create_event_and_delivery(
    client: AsyncClient, headers: dict[str, str]
) -> tuple[dict[str, Any], dict[str, Any]]:
    resp = await client.post(
        "/v1/events", headers=headers, json={"type": "order.created", "payload": {"n": 1}}
    )
    assert resp.status_code == 202, resp.text
    event = dict(resp.json())
    detail = await client.get(f"/v1/events/{event['id']}", headers=headers)
    assert detail.status_code == 200, detail.text
    deliveries = detail.json()["deliveries"]
    assert len(deliveries) == 1
    return event, deliveries[0]


async def test_stats_empty(client: AsyncClient, tenant: TenantCtx) -> None:
    resp = await client.get("/v1/stats", headers=tenant.headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["events"] == 0
    assert body["deliveries"] == 0
    assert body["succeeded"] == 0
    assert body["failed"] == 0
    assert body["in_flight"] == 0
    assert body["success_rate"] is None
    assert body["attempts"] == 0
    assert body["p95_attempt_ms"] is None
    since = datetime.fromisoformat(body["since"])
    until = datetime.fromisoformat(body["until"])
    assert until - since == timedelta(hours=24)
    assert since.tzinfo is not None
    assert until.tzinfo is not None


async def test_stats_requires_auth(client: AsyncClient) -> None:
    assert (await client.get("/v1/stats")).status_code == 401


async def test_stats_counts_statuses_attempts_and_p95(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    deliveries: list[dict[str, Any]] = []
    for _ in range(5):
        _, delivery = await _create_event_and_delivery(client, tenant.headers)
        deliveries.append(delivery)

    statuses = [
        DeliveryStatus.succeeded,
        DeliveryStatus.failed,
        DeliveryStatus.retrying,
        DeliveryStatus.delivering,
        DeliveryStatus.pending,
    ]
    async with session_factory() as session:
        for delivery, status in zip(deliveries, statuses, strict=True):
            await session.execute(
                update(Delivery).where(Delivery.id == UUID(delivery["id"])).values(status=status)
            )
        for i in range(1, 11):
            session.add(
                DeliveryAttempt(
                    delivery_id=UUID(deliveries[0]["id"]),
                    attempt_no=i,
                    status_code=200,
                    duration_ms=i * 10,
                )
            )
        await session.commit()

    resp = await client.get("/v1/stats", headers=tenant.headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["events"] == 5
    assert body["deliveries"] == 5
    assert body["succeeded"] == 1
    assert body["failed"] == 1
    assert body["in_flight"] == 3
    assert body["success_rate"] == 0.5
    assert body["attempts"] == 10
    # percentile_cont(0.95) на 10..100 = 90 + 0.55 * 10
    assert body["p95_attempt_ms"] == 95.5


async def test_stats_tenant_scoped_and_time_window(
    client: AsyncClient,
    tenant: TenantCtx,
    other_tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    for ctx in (tenant, other_tenant):
        await _create_endpoint(client, ctx.headers)
        _, delivery = await _create_event_and_delivery(client, ctx.headers)
        async with session_factory() as session:
            await session.execute(
                update(Delivery)
                .where(Delivery.id == UUID(delivery["id"]))
                .values(status=DeliveryStatus.succeeded)
            )
            session.add(
                DeliveryAttempt(
                    delivery_id=UUID(delivery["id"]),
                    attempt_no=1,
                    status_code=200,
                    duration_ms=42,
                )
            )
            await session.commit()

    mine = (await client.get("/v1/stats", headers=tenant.headers)).json()
    assert mine["events"] == 1
    assert mine["deliveries"] == 1
    assert mine["succeeded"] == 1
    assert mine["failed"] == 0
    assert mine["in_flight"] == 0
    assert mine["success_rate"] == 1.0
    assert mine["attempts"] == 1
    assert mine["p95_attempt_ms"] == 42.0

    # окно в прошлом — пусто
    old = await client.get(
        "/v1/stats",
        headers=tenant.headers,
        params={"since": "2020-01-01T00:00:00", "until": "2020-01-02T00:00:00"},
    )
    assert old.status_code == 200
    old_body = old.json()
    assert old_body["events"] == 0
    assert old_body["deliveries"] == 0
    assert old_body["attempts"] == 0
    assert old_body["success_rate"] is None
    assert old_body["p95_attempt_ms"] is None

    # since/until без таймзоны трактуются как UTC и участвуют в сравнении
    now = datetime.now(UTC)
    window = await client.get(
        "/v1/stats",
        headers=tenant.headers,
        params={
            "since": (now - timedelta(hours=1)).replace(tzinfo=None).isoformat(),
            "until": (now + timedelta(hours=1)).replace(tzinfo=None).isoformat(),
        },
    )
    assert window.status_code == 200
    assert window.json()["events"] == 1

    # until задан, since по умолчанию = until - 24h
    only_until = await client.get(
        "/v1/stats",
        headers=tenant.headers,
        params={"until": (now + timedelta(hours=1)).isoformat()},
    )
    assert only_until.status_code == 200
    body = only_until.json()
    assert body["events"] == 1
    assert datetime.fromisoformat(body["until"]) - datetime.fromisoformat(body["since"]) == (
        timedelta(hours=24)
    )


async def test_stats_rejects_inverted_window(client: AsyncClient, tenant: TenantCtx) -> None:
    resp = await client.get(
        "/v1/stats",
        headers=tenant.headers,
        params={"since": "2026-01-02T00:00:00Z", "until": "2026-01-01T00:00:00Z"},
    )
    assert resp.status_code == 422
    assert resp.json()["detail"] == "since must be earlier than until"

    same = await client.get(
        "/v1/stats",
        headers=tenant.headers,
        params={"since": "2026-01-01T00:00:00Z", "until": "2026-01-01T00:00:00Z"},
    )
    assert same.status_code == 422
