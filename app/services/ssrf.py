"""Защита от SSRF: не даём доставлять вебхуки на внутреннюю сеть.

Правила:
- только http/https;
- хост должен резолвиться в публичные адреса: private / loopback / link-local / CGNAT
  (100.64/10) / reserved / multicast / IPv4-mapped private запрещены (ip.is_global);
- публичными должны быть ВСЕ адреса из DNS-ответа;
- редиректы не следуем (httpx follow_redirects=False), иначе проверка обходится;
- при доставке адрес пиннится: TCP-соединение идёт на проверенный IP (см.
  delivery._PinnedNetworkBackend), поэтому DNS rebinding между проверкой и коннектом
  не проходит.
"""

import asyncio
import ipaddress
import socket
from urllib.parse import urlparse

ALLOWED_SCHEMES = frozenset({"http", "https"})


class UnsafeURLError(ValueError):
    """URL указывает на недопустимый адрес."""


def is_public_ip(value: str) -> bool:
    ip = ipaddress.ip_address(value)
    # is_global в Python 3.12 строже набора флагов: не пропускает CGNAT (100.64/10),
    # IPv4-mapped private (::ffff:127.0.0.1), benchmark/documentation-сети.
    # Multicast (224.0.0.0/4) и reserved (например NAT64 64:ff9b::/96) в 3.12 ещё могут
    # числиться global, поэтому исключаем их явно.
    return ip.is_global and not ip.is_multicast and not ip.is_reserved


def parse_url(url: str) -> tuple[str, str, int]:
    """Вернуть (схема, хост, порт) URL или бросить UnsafeURLError."""
    parsed = urlparse(url)
    if parsed.scheme not in ALLOWED_SCHEMES:
        raise UnsafeURLError(f"unsupported scheme: {parsed.scheme!r}")
    if not parsed.hostname:
        raise UnsafeURLError("missing host")
    try:
        port = parsed.port
    except ValueError as exc:
        raise UnsafeURLError(f"invalid port: {exc}") from exc
    default_port = 443 if parsed.scheme == "https" else 80
    return parsed.scheme, parsed.hostname, port or default_port


async def resolve_public_addresses(host: str, port: int) -> list[str]:
    """Резолвит хост и проверяет, что ВСЕ полученные адреса публичные.

    Возвращает уникальные IP в порядке ответа DNS — именно к ним можно подключаться.
    """
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError) as exc:
        raise UnsafeURLError(f"host did not resolve: {host}") from exc

    addresses = list(dict.fromkeys(str(info[4][0]) for info in infos))
    if not addresses:
        raise UnsafeURLError("host did not resolve")
    for address in addresses:
        try:
            public = is_public_ip(address)
        except ValueError as exc:
            raise UnsafeURLError(f"invalid address: {address}") from exc
        if not public:
            raise UnsafeURLError(f"host resolves to non-public address: {address}")
    return addresses


async def assert_public_url(url: str, *, allow_private: bool = False) -> None:
    """Проверить URL до попытки доставки (схема, хост, публичность всех IP)."""
    _, host, port = parse_url(url)
    if allow_private:
        return
    await resolve_public_addresses(host, port)
