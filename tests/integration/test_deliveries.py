from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from httpx import AsyncClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.delivery import Delivery, DeliveryStatus
from tests.integration.conftest import TenantCtx


async def _create_endpoint(
    client: AsyncClient, headers: dict[str, str], **payload: Any
) -> dict[str, Any]:
    resp = await client.post(
        "/v1/endpoints", headers=headers, json={"url": "http://localhost:9000/hook", **payload}
    )
    assert resp.status_code == 201, resp.text
    return dict(resp.json())


async def _create_event(
    client: AsyncClient, headers: dict[str, str], event_type: str = "order.created"
) -> dict[str, Any]:
    resp = await client.post(
        "/v1/events", headers=headers, json={"type": event_type, "payload": {}}
    )
    assert resp.status_code == 202, resp.text
    return dict(resp.json())


async def _deliveries_of_event(
    client: AsyncClient, headers: dict[str, str], event_id: str
) -> list[dict[str, Any]]:
    resp = await client.get(f"/v1/events/{event_id}", headers=headers)
    assert resp.status_code == 200
    return list(resp.json()["deliveries"])


async def test_list_deliveries_is_scoped_to_tenant(
    client: AsyncClient, tenant: TenantCtx, other_tenant: TenantCtx
) -> None:
    endpoint = await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)

    # у чужого тенанта свои доставки — они не должны попасть в выдачу
    await _create_endpoint(client, other_tenant.headers)
    await _create_event(client, other_tenant.headers)

    resp = await client.get("/v1/deliveries", headers=tenant.headers)
    assert resp.status_code == 200
    body = resp.json()
    items = body["items"]
    assert len(items) == 1
    assert items[0]["event_id"] == event["id"]
    assert items[0]["endpoint_id"] == endpoint["id"]
    assert items[0]["status"] == "pending"
    assert items[0]["attempts"] == 0
    assert items[0]["last_error"] is None
    assert body["next_cursor"] is None


async def test_list_deliveries_filters_by_status_endpoint_and_event(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    ep1 = await _create_endpoint(client, tenant.headers)
    ep2 = await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)

    items = (await client.get("/v1/deliveries", headers=tenant.headers)).json()["items"]
    assert len(items) == 2
    target = next(item for item in items if item["endpoint_id"] == ep1["id"])

    async with session_factory() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == UUID(target["id"]))
            .values(
                status=DeliveryStatus.failed,
                attempts=8,
                response_status=500,
                last_error="boom",
            )
        )
        await session.commit()

    failed = await client.get("/v1/deliveries", headers=tenant.headers, params={"status": "failed"})
    assert failed.status_code == 200
    failed_items = failed.json()["items"]
    assert [item["id"] for item in failed_items] == [target["id"]]
    assert failed_items[0]["attempts"] == 8
    assert failed_items[0]["response_status"] == 500

    by_endpoint = await client.get(
        "/v1/deliveries", headers=tenant.headers, params={"endpoint_id": ep2["id"]}
    )
    assert [item["endpoint_id"] for item in by_endpoint.json()["items"]] == [ep2["id"]]

    by_event = await client.get(
        "/v1/deliveries", headers=tenant.headers, params={"event_id": event["id"]}
    )
    assert len(by_event.json()["items"]) == 2

    bad_status = await client.get(
        "/v1/deliveries", headers=tenant.headers, params={"status": "nope"}
    )
    assert bad_status.status_code == 422


async def test_list_deliveries_cursor_pagination(client: AsyncClient, tenant: TenantCtx) -> None:
    await _create_endpoint(client, tenant.headers)
    for _ in range(3):
        await _create_event(client, tenant.headers)

    seen: list[str] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"limit": 1}
        if cursor is not None:
            params["cursor"] = cursor
        resp = await client.get("/v1/deliveries", headers=tenant.headers, params=params)
        assert resp.status_code == 200
        body = resp.json()
        assert len(body["items"]) == 1
        seen.extend(item["id"] for item in body["items"])
        pages += 1
        cursor = body["next_cursor"]
        if cursor is None:
            break
        assert pages < 10

    assert pages == 3
    assert len(seen) == 3
    assert len(set(seen)) == 3


async def test_list_deliveries_invalid_cursor_is_422(
    client: AsyncClient, tenant: TenantCtx
) -> None:
    resp = await client.get(
        "/v1/deliveries", headers=tenant.headers, params={"cursor": "not-a-cursor"}
    )
    assert resp.status_code == 422
    assert resp.json()["detail"] == "Invalid cursor"


async def test_replay_resets_failed_delivery(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    delivery = (await _deliveries_of_event(client, tenant.headers, event["id"]))[0]

    async with session_factory() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == UUID(delivery["id"]))
            .values(
                status=DeliveryStatus.failed,
                attempts=8,
                response_status=500,
                last_error="upstream 500",
                locked_until=datetime.now(UTC) - timedelta(seconds=1),
            )
        )
        await session.commit()

    resp = await client.post(f"/v1/deliveries/{delivery['id']}/replay", headers=tenant.headers)
    assert resp.status_code == 202, resp.text
    body = resp.json()
    assert body["id"] == delivery["id"]
    assert body["status"] == "pending"
    assert body["attempts"] == 0
    assert body["last_error"] is None
    assert body["response_status"] is None

    refreshed = (await _deliveries_of_event(client, tenant.headers, event["id"]))[0]
    assert refreshed["status"] == "pending"
    assert refreshed["attempts"] == 0


async def test_replay_is_tenant_scoped_and_404_for_unknown(
    client: AsyncClient, tenant: TenantCtx, other_tenant: TenantCtx
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    delivery_id = (await _deliveries_of_event(client, tenant.headers, event["id"]))[0]["id"]

    foreign = await client.post(
        f"/v1/deliveries/{delivery_id}/replay", headers=other_tenant.headers
    )
    assert foreign.status_code == 404

    unknown = await client.post(
        "/v1/deliveries/00000000-0000-0000-0000-000000000000/replay",
        headers=tenant.headers,
    )
    assert unknown.status_code == 404
