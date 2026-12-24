from typing import Any
from uuid import UUID

from httpx import AsyncClient
from sqlalchemy import select, update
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


async def _create_event(client: AsyncClient, headers: dict[str, str]) -> dict[str, Any]:
    resp = await client.post(
        "/v1/events", headers=headers, json={"type": "order.created", "payload": {}}
    )
    assert resp.status_code == 202, resp.text
    return dict(resp.json())


async def _deliveries_of_event(
    client: AsyncClient, headers: dict[str, str], event_id: str
) -> list[dict[str, Any]]:
    resp = await client.get(f"/v1/events/{event_id}", headers=headers)
    assert resp.status_code == 200
    return list(resp.json()["deliveries"])


async def _fail(session_factory: async_sessionmaker[AsyncSession], delivery_id: UUID) -> None:
    async with session_factory() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == delivery_id)
            .values(
                status=DeliveryStatus.failed,
                attempts=8,
                response_status=500,
                last_error="upstream 500",
            )
        )
        await session.commit()


async def _delivery_id_by_endpoint(
    client: AsyncClient, headers: dict[str, str], event_id: str, endpoint_id: str
) -> UUID:
    for item in await _deliveries_of_event(client, headers, event_id):
        if item["endpoint_id"] == endpoint_id:
            return UUID(item["id"])
    raise AssertionError("delivery not found")


async def test_dlq_lists_only_failed_and_is_tenant_scoped(
    client: AsyncClient,
    tenant: TenantCtx,
    other_tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _create_endpoint(client, tenant.headers)
    event = await _create_event(client, tenant.headers)
    event2 = await _create_event(client, tenant.headers)
    failed = (await _deliveries_of_event(client, tenant.headers, event["id"]))[0]
    await _fail(session_factory, UUID(failed["id"]))

    dlq = await client.get("/v1/dlq", headers=tenant.headers)
    assert dlq.status_code == 200
    body = dlq.json()
    assert [item["id"] for item in body["items"]] == [failed["id"]]
    assert body["items"][0]["status"] == "failed"
    assert body["items"][0]["attempts"] == 8
    assert body["items"][0]["last_error"] == "upstream 500"
    assert body["next_cursor"] is None

    # pending-доставка в DLQ не попадает
    assert await _deliveries_of_event(client, tenant.headers, event2["id"])
    all_failed = await client.get(
        "/v1/deliveries", headers=tenant.headers, params={"status": "failed"}
    )
    assert [item["id"] for item in all_failed.json()["items"]] == [failed["id"]]

    assert (await client.get("/v1/dlq", headers=tenant.headers)).status_code == 200
    foreign = await client.get("/v1/dlq", headers=other_tenant.headers)
    assert foreign.status_code == 200
    assert foreign.json()["items"] == []

    unauth = await client.get("/v1/dlq")
    assert unauth.status_code == 401

    # replay убирает доставку из DLQ
    replay = await client.post(f"/v1/deliveries/{failed['id']}/replay", headers=tenant.headers)
    assert replay.status_code == 202
    after = await client.get("/v1/dlq", headers=tenant.headers)
    assert after.json()["items"] == []


async def test_dlq_filters_and_pagination(
    client: AsyncClient,
    tenant: TenantCtx,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    ep1 = await _create_endpoint(client, tenant.headers)
    ep2 = await _create_endpoint(client, tenant.headers)
    ev1 = await _create_event(client, tenant.headers)
    ev2 = await _create_event(client, tenant.headers)

    failed_ids: list[str] = []
    for event, endpoint in ((ev1, ep1), (ev1, ep2), (ev2, ep1)):
        delivery_id = await _delivery_id_by_endpoint(
            client, tenant.headers, event["id"], endpoint["id"]
        )
        await _fail(session_factory, delivery_id)
        failed_ids.append(str(delivery_id))

    async with session_factory() as session:
        failed_count = len(
            list(
                (
                    await session.scalars(
                        select(Delivery).where(Delivery.status == DeliveryStatus.failed)
                    )
                ).all()
            )
        )
    assert failed_count == 3

    by_ep1 = await client.get("/v1/dlq", headers=tenant.headers, params={"endpoint_id": ep1["id"]})
    assert {item["id"] for item in by_ep1.json()["items"]} == {failed_ids[0], failed_ids[2]}

    by_ep2 = await client.get("/v1/dlq", headers=tenant.headers, params={"endpoint_id": ep2["id"]})
    assert [item["id"] for item in by_ep2.json()["items"]] == [failed_ids[1]]

    by_event = await client.get("/v1/dlq", headers=tenant.headers, params={"event_id": ev1["id"]})
    assert {item["id"] for item in by_event.json()["items"]} == {failed_ids[0], failed_ids[1]}

    both = await client.get(
        "/v1/dlq",
        headers=tenant.headers,
        params={"event_id": ev2["id"], "endpoint_id": ep1["id"]},
    )
    assert [item["id"] for item in both.json()["items"]] == [failed_ids[2]]

    # keyset-пагинация по курсору
    seen: list[str] = []
    cursor: str | None = None
    for _ in range(5):
        params: dict[str, Any] = {"limit": 1}
        if cursor is not None:
            params["cursor"] = cursor
        resp = await client.get("/v1/dlq", headers=tenant.headers, params=params)
        assert resp.status_code == 200
        body = resp.json()
        assert len(body["items"]) == 1
        seen.append(body["items"][0]["id"])
        cursor = body["next_cursor"]
        if cursor is None:
            break
    assert sorted(seen) == sorted(failed_ids)
    assert len(set(seen)) == 3

    bad_cursor = await client.get("/v1/dlq", headers=tenant.headers, params={"cursor": "garbage"})
    assert bad_cursor.status_code == 422
    assert bad_cursor.json()["detail"] == "Invalid cursor"
