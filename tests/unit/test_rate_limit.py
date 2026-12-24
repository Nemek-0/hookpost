from typing import Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from app.core.config import settings
from app.services.rate_limit import RateLimiter, events_bucket_key


class BrokenRedis:
    async def eval(self, *args: Any, **kwargs: Any) -> Any:
        raise RedisConnectionError("redis is down")


class FakeRedis:
    """Минимальная заглушка eval: возвращает заранее заданный ответ Lua-скрипта."""

    def __init__(self, reply: list[int]) -> None:
        self.reply = reply
        self.calls: list[tuple[Any, ...]] = []

    async def eval(self, *args: Any, **kwargs: Any) -> list[int]:
        self.calls.append(args)
        return self.reply


async def test_fail_open_when_redis_unavailable() -> None:
    limiter = RateLimiter(BrokenRedis())  # type: ignore[arg-type]
    result = await limiter.consume(events_bucket_key("tenant-1"))
    assert result.allowed is True
    assert result.retry_after_seconds == 0


async def test_disabled_when_rate_or_burst_non_positive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeRedis([0, 5000])
    limiter = RateLimiter(fake)  # type: ignore[arg-type]

    monkeypatch.setattr(settings, "rate_limit_events_per_second", 0.0)
    monkeypatch.setattr(settings, "rate_limit_events_burst", 10)
    assert (await limiter.consume("k")).allowed is True

    monkeypatch.setattr(settings, "rate_limit_events_per_second", 5.0)
    monkeypatch.setattr(settings, "rate_limit_events_burst", 0)
    assert (await limiter.consume("k")).allowed is True

    # при выключенном лимите Redis вообще не дёргаем
    assert fake.calls == []


async def test_denied_rounds_retry_after_up_to_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "rate_limit_events_per_second", 2.0)
    monkeypatch.setattr(settings, "rate_limit_events_burst", 5)
    fake = FakeRedis([0, 1200])
    limiter = RateLimiter(fake)  # type: ignore[arg-type]

    result = await limiter.consume("hookpost:rl:events:t1", cost=1)
    assert result.allowed is False
    assert result.retry_after_seconds == 2
    # скрипт, numkeys, ключ, rate, capacity, cost переданы в eval
    assert fake.calls[0][1:] == (1, "hookpost:rl:events:t1", 2.0, 5, 1)

    # меньше миллисекунды до следующего токена — всё равно минимум 1 секунда
    fake.reply = [0, 1]
    tiny = await limiter.consume("hookpost:rl:events:t1")
    assert tiny.allowed is False
    assert tiny.retry_after_seconds == 1


async def test_allowed_passes_through(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rate_limit_events_per_second", 2.0)
    monkeypatch.setattr(settings, "rate_limit_events_burst", 5)
    limiter = RateLimiter(FakeRedis([1, 0]))  # type: ignore[arg-type]
    result = await limiter.consume("k")
    assert result.allowed is True
    assert result.retry_after_seconds == 0
