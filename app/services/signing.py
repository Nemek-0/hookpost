"""HMAC-подписи исходящих вебхуков.

Формат заголовка (как у Stripe):
    X-Signature: t=<unix_ts>,v1=<hex hmac_sha256(secret, "{t}.{body}")>

t внутри подписи защищает от replay: получатель отбрасывает запросы старше tolerance.
"""

import hashlib
import hmac
import time

DEFAULT_TOLERANCE_SECONDS = 300


def sign(secret: str, body: bytes, *, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    digest = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def verify(
    secret: str,
    body: bytes,
    header: str,
    *,
    tolerance: int = DEFAULT_TOLERANCE_SECONDS,
    now: int | None = None,
) -> bool:
    try:
        parts = dict(item.split("=", 1) for item in header.split(","))
        ts = int(parts["t"])
        provided = parts["v1"]
    except (ValueError, KeyError):
        return False

    current = int(time.time()) if now is None else now
    if abs(current - ts) > tolerance:
        return False

    expected = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, provided)
