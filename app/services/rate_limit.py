"""Rate limiting: token bucket на Redis, один bucket на тенанта.

Атомарный Lua-скрипт читает/пишет состояние (tokens, ts) и берёт время из Redis TIME —
часы API-инстансов могут расходиться, а Redis один на всех. При недоступности Redis
лимитер работает fail-open (приём событий важнее), факт пишется в лог.
"""

import math
from dataclasses import dataclass

import structlog
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import settings

log = structlog.get_logger(__name__)

EVENTS_BUCKET_PREFIX = "hookpost:rl:events:"

# KEYS[1] = bucket key; ARGV = rate (tokens/sec), capacity, cost
_TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now_ms
end

local elapsed = math.max(0, now_ms - ts)
tokens = math.min(capacity, tokens + elapsed * rate / 1000.0)

local allowed = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
end

local retry_after_ms = 0
if allowed == 0 then
  retry_after_ms = math.ceil((cost - tokens) / rate * 1000.0)
end

local ttl_ms = math.ceil(capacity / rate * 1000.0) + 1000
redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(now_ms))
redis.call('PEXPIRE', key, ttl_ms)

return {allowed, retry_after_ms}
"""


@dataclass(slots=True)
class RateLimitResult:
    allowed: bool
    retry_after_seconds: int


def events_bucket_key(tenant_id: object) -> str:
    return f"{EVENTS_BUCKET_PREFIX}{tenant_id}"


class RateLimiter:
    def __init__(self, redis: Redis) -> None:
        self._redis = redis

    async def consume(self, key: str, *, cost: int = 1) -> RateLimitResult:
        """Попробовать списать cost токенов. Настройки читаются на каждый вызов."""
        rate = settings.rate_limit_events_per_second
        capacity = settings.rate_limit_events_burst
        if rate <= 0 or capacity <= 0:
            return RateLimitResult(allowed=True, retry_after_seconds=0)

        try:
            raw = await self._redis.eval(_TOKEN_BUCKET_LUA, 1, key, rate, capacity, cost)
        except RedisError as exc:
            log.warning("rate_limit.unavailable", error=type(exc).__name__)
            return RateLimitResult(allowed=True, retry_after_seconds=0)

        allowed = bool(int(raw[0]))
        retry_after_seconds = 0
        if not allowed:
            retry_after_ms = int(raw[1])
            retry_after_seconds = max(1, math.ceil(retry_after_ms / 1000))
        return RateLimitResult(allowed=allowed, retry_after_seconds=retry_after_seconds)
