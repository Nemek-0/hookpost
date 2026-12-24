from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import settings
from app.main import create_app
from tests.integration.conftest import TenantCtx


async def test_event_body_over_content_length_limit_returns_413(
    client: AsyncClient,
    tenant: TenantCtx,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "max_request_body_bytes", 512)
    big_event = {"type": "order.created", "payload": {"blob": "x" * 2000}}

    resp = await client.post("/v1/events", headers=tenant.headers, json=big_event)

    assert resp.status_code == 413
    assert resp.json() == {"detail": "Request body too large"}
    assert "x-request-id" in resp.headers

    # событие не создано и доставок нет
    stats = await client.get("/v1/stats", headers=tenant.headers)
    assert stats.json()["events"] == 0

    # тело в пределах лимита проходит
    small = await client.post(
        "/v1/events",
        headers=tenant.headers,
        json={"type": "order.created", "payload": {"n": 1}},
    )
    assert small.status_code == 202


async def test_chunked_body_without_content_length_is_counted_and_limited(
    client: AsyncClient,
    tenant: TenantCtx,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "max_request_body_bytes", 256)

    async def chunks() -> AsyncIterator[bytes]:
        yield b'{"type":"order.created","payload":{"blob":"'
        for _ in range(10):
            yield b"x" * 100
        yield b'"}}'

    resp = await client.post(
        "/v1/events",
        headers={**tenant.headers, "Content-Type": "application/json"},
        content=chunks(),
    )

    assert resp.status_code == 413
    assert resp.json() == {"detail": "Request body too large"}
    assert "x-request-id" in resp.headers
    stats = await client.get("/v1/stats", headers=tenant.headers)
    assert stats.json()["events"] == 0


async def test_body_limit_can_be_disabled(
    client: AsyncClient,
    tenant: TenantCtx,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "max_request_body_bytes", 0)
    resp = await client.post(
        "/v1/events",
        headers=tenant.headers,
        json={"type": "order.created", "payload": {"blob": "x" * 2000}},
    )
    assert resp.status_code == 202


async def test_docs_can_be_disabled_for_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "docs_enabled", False)
    app = create_app()
    assert app.docs_url is None
    assert app.redoc_url is None
    assert app.openapi_url is None

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        assert (await ac.get("/docs")).status_code == 404
        assert (await ac.get("/redoc")).status_code == 404
        assert (await ac.get("/openapi.json")).status_code == 404
        assert (await ac.get("/health")).status_code == 200
