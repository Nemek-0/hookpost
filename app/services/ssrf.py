"""Защита от SSRF: не даём доставлять вебхуки на внутреннюю сеть.

Правила:
- только http/https;
- хост должен резолвиться в публичные адреса;
- private / loopback / link-local / reserved / multicast запрещены;
- редиректы не следуем (httpx follow_redirects=False), иначе проверка обходится.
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
    return not (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


async def assert_public_url(url: str, *, allow_private: bool = False) -> None:
    parsed = urlparse(url)
    if parsed.scheme not in ALLOWED_SCHEMES:
        raise UnsafeURLError(f"unsupported scheme: {parsed.scheme!r}")
    if not parsed.hostname:
        raise UnsafeURLError("missing host")
    if allow_private:
        return

    infos = await asyncio.to_thread(socket.getaddrinfo, parsed.hostname, None)
    addresses = {str(info[4][0]) for info in infos}
    if not addresses:
        raise UnsafeURLError("host did not resolve")

    for address in addresses:
        if not is_public_ip(address):
            raise UnsafeURLError(f"host resolves to non-public address: {address}")
