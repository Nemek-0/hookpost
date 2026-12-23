from httpx import AsyncClient

from tests.integration.conftest import TenantCtx


async def test_endpoints_require_auth(client: AsyncClient) -> None:
    resp = await client.get("/v1/endpoints")
    assert resp.status_code == 401
    assert resp.headers["www-authenticate"] == "Bearer"


async def test_invalid_api_key_rejected(client: AsyncClient) -> None:
    resp = await client.get("/v1/endpoints", headers={"Authorization": "Bearer hp_wrong"})
    assert resp.status_code == 401


async def test_create_endpoint_returns_secret_once(client: AsyncClient, tenant: TenantCtx) -> None:
    resp = await client.post(
        "/v1/endpoints",
        headers=tenant.headers,
        json={
            "url": "http://localhost:9000/hook",
            "description": "sink",
            "event_types": ["invoice.paid"],
        },
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["secret"].startswith("whsec_")
    assert body["event_types"] == ["invoice.paid"]
    assert body["is_active"] is True

    listed = await client.get("/v1/endpoints", headers=tenant.headers)
    assert listed.status_code == 200
    items = listed.json()
    assert [item["id"] for item in items] == [body["id"]]
    assert "secret" not in items[0]


async def test_rotate_secret_changes_secret(client: AsyncClient, tenant: TenantCtx) -> None:
    created = (
        await client.post(
            "/v1/endpoints",
            headers=tenant.headers,
            json={"url": "http://localhost:9000/hook"},
        )
    ).json()

    rotated = await client.post(
        f"/v1/endpoints/{created['id']}/rotate-secret", headers=tenant.headers
    )
    assert rotated.status_code == 200
    assert rotated.json()["secret"].startswith("whsec_")
    assert rotated.json()["secret"] != created["secret"]


async def test_delete_endpoint(client: AsyncClient, tenant: TenantCtx) -> None:
    created = (
        await client.post(
            "/v1/endpoints",
            headers=tenant.headers,
            json={"url": "http://localhost:9000/hook"},
        )
    ).json()

    assert (
        await client.delete(f"/v1/endpoints/{created['id']}", headers=tenant.headers)
    ).status_code == 204
    assert (
        await client.delete(f"/v1/endpoints/{created['id']}", headers=tenant.headers)
    ).status_code == 404
    assert (await client.get("/v1/endpoints", headers=tenant.headers)).json() == []


async def test_endpoint_of_other_tenant_is_404(
    client: AsyncClient,
    tenant: TenantCtx,
    other_tenant: TenantCtx,
) -> None:
    created = (
        await client.post(
            "/v1/endpoints",
            headers=tenant.headers,
            json={"url": "http://localhost:9000/hook"},
        )
    ).json()

    resp = await client.delete(f"/v1/endpoints/{created['id']}", headers=other_tenant.headers)
    assert resp.status_code == 404
