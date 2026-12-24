import pytest
from httpx import AsyncClient

from app.core.config import settings
from tests.integration.conftest import TenantCtx


async def test_rate_limit_returns_429_with_retry_after_and_no_event_created(
    client: AsyncClient,
    tenant: TenantCtx,
    other_tenant: TenantCtx,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "rate_limit_events_per_second", 1.0)
    monkeypatch.setattr(settings, "rate_limit_events_burst", 2)
    body = {"type": "order.created", "payload": {}}

    first = await client.post("/v1/events", headers=tenant.headers, json=body)
    second = await client.post("/v1/events", headers=tenant.headers, json=body)
    third = await client.post("/v1/events", headers=tenant.headers, json=body)

    assert first.status_code == 202
    assert second.status_code == 202
    assert third.status_code == 429
    assert third.json()["detail"] == "Rate limit exceeded"
    assert third.headers["retry-after"] == "1"

    # 429 не создал событие — проверим через статистику
    stats = await client.get("/v1/stats", headers=tenant.headers)
    assert stats.status_code == 200
    assert stats.json()["events"] == 2

    # bucket на тенанта: соседний тенант не исчерпан
    other = await client.post(
        "/v1/events",
        headers=other_tenant.headers,
        json=body,
        # другой Idempotency-Key не нужен: у тенантов свои события
    )
    assert other.status_code == 202


async def test_rate_limit_zero_disables_limit(
    client: AsyncClient, tenant: TenantCtx, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "rate_limit_events_per_second", 0.0)
    monkeypatch.setattr(settings, "rate_limit_events_burst", 1)

    for _ in range(5):
        resp = await client.post(
            "/v1/events", headers=tenant.headers, json={"type": "order.created", "payload": {}}
        )
        assert resp.status_code == 202
