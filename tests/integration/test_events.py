from typing import Any

from httpx import AsyncClient

from tests.integration.conftest import TenantCtx


async def _create_endpoint(
    client: AsyncClient, headers: dict[str, str], **payload: Any
) -> dict[str, Any]:
    body = {"url": "http://localhost:9000/hook", **payload}
    resp = await client.post("/v1/endpoints", headers=headers, json=body)
    assert resp.status_code == 201, resp.text
    return dict(resp.json())


async def test_create_event_fans_out_to_matching_endpoints(
    client: AsyncClient, tenant: TenantCtx
) -> None:
    ep_all = await _create_endpoint(client, tenant.headers)
    await _create_endpoint(client, tenant.headers, event_types=["invoice.paid"])
    await _create_endpoint(client, tenant.headers, event_types=["user.created"])

    resp = await client.post(
        "/v1/events",
        headers=tenant.headers,
        json={"type": "invoice.paid", "payload": {"id": "inv_1", "amount": 100}},
    )
    assert resp.status_code == 202, resp.text
    body = resp.json()
    assert body["type"] == "invoice.paid"
    assert body["delivery_count"] == 2

    detail = await client.get(f"/v1/events/{body['id']}", headers=tenant.headers)
    assert detail.status_code == 200
    deliveries = detail.json()["deliveries"]
    assert len(deliveries) == 2
    assert {delivery["status"] for delivery in deliveries} == {"pending"}
    assert {delivery["endpoint_id"] for delivery in deliveries} >= {ep_all["id"]}


async def test_event_without_matching_endpoints_is_accepted(
    client: AsyncClient, tenant: TenantCtx
) -> None:
    resp = await client.post(
        "/v1/events",
        headers=tenant.headers,
        json={"type": "invoice.paid", "payload": {}},
    )
    assert resp.status_code == 202
    assert resp.json()["delivery_count"] == 0


async def test_idempotency_key_returns_existing_event(
    client: AsyncClient, tenant: TenantCtx
) -> None:
    await _create_endpoint(client, tenant.headers)
    headers = {**tenant.headers, "Idempotency-Key": "order-42"}
    body = {"type": "order.created", "payload": {"order_id": 42}}

    first = await client.post("/v1/events", headers=headers, json=body)
    second = await client.post("/v1/events", headers=headers, json=body)

    assert first.status_code == 202
    assert second.status_code == 200
    assert first.json()["id"] == second.json()["id"]
    # доставки не задублировались: повтор вернул тот же delivery_count
    assert second.json()["delivery_count"] == 1

    detail = await client.get(f"/v1/events/{first.json()['id']}", headers=tenant.headers)
    assert len(detail.json()["deliveries"]) == 1


async def test_same_idempotency_key_in_different_tenants_is_independent(
    client: AsyncClient, tenant: TenantCtx, other_tenant: TenantCtx
) -> None:
    body = {"type": "order.created", "payload": {}}
    headers_a = {**tenant.headers, "Idempotency-Key": "same-key"}
    headers_b = {**other_tenant.headers, "Idempotency-Key": "same-key"}

    first = await client.post("/v1/events", headers=headers_a, json=body)
    second = await client.post("/v1/events", headers=headers_b, json=body)

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["id"] != second.json()["id"]


async def test_get_event_from_other_tenant_is_404(
    client: AsyncClient, tenant: TenantCtx, other_tenant: TenantCtx
) -> None:
    created = (
        await client.post(
            "/v1/events",
            headers=tenant.headers,
            json={"type": "order.created", "payload": {}},
        )
    ).json()

    resp = await client.get(f"/v1/events/{created['id']}", headers=other_tenant.headers)
    assert resp.status_code == 404


async def test_events_require_auth(client: AsyncClient) -> None:
    resp = await client.post("/v1/events", json={"type": "x", "payload": {}})
    assert resp.status_code == 401


async def test_event_validation_error(client: AsyncClient, tenant: TenantCtx) -> None:
    resp = await client.post("/v1/events", headers=tenant.headers, json={"payload": {}})
    assert resp.status_code == 422
