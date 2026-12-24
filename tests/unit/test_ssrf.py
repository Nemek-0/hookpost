import socket
from collections.abc import Callable
from typing import Any

import pytest

from app.services.ssrf import (
    UnsafeURLError,
    assert_public_url,
    is_public_ip,
    parse_url,
    resolve_public_addresses,
)


@pytest.mark.parametrize(
    "ip",
    [
        "127.0.0.1",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "::1",
        "0.0.0.0",
        # CGNAT (RFC 6598): is_private=False, но не публичный
        "100.64.0.1",
        "100.127.255.254",
        # IPv4-mapped IPv6
        "::ffff:127.0.0.1",
        "::ffff:10.0.0.1",
        "::ffff:192.168.1.1",
        # NAT64 well-known prefix (reserved) и 6to4 на loopback
        "64:ff9b::127.0.0.1",
        "2002:7f00:1::",
        # multicast / reserved / benchmark / documentation / unique local / link-local
        "224.0.0.1",
        "239.255.255.250",
        "240.0.0.1",
        "255.255.255.255",
        "198.18.0.1",
        "192.0.2.1",
        "198.51.100.1",
        "203.0.113.1",
        "fc00::1",
        "fe80::1",
        "::",
    ],
)
def test_non_public_addresses_rejected(ip: str) -> None:
    assert not is_public_ip(ip)


@pytest.mark.parametrize(
    "ip",
    ["8.8.8.8", "1.1.1.1", "93.184.216.34", "2606:4700:4700::1111", "::ffff:8.8.8.8"],
)
def test_public_addresses_allowed(ip: str) -> None:
    assert is_public_ip(ip)


def _fake_getaddrinfo(*addresses: str) -> Callable[..., list[tuple[Any, ...]]]:
    def fake(host: str, port: int, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        return [
            (
                socket.AF_INET6 if ":" in address else socket.AF_INET,
                socket.SOCK_STREAM,
                6,
                "",
                (address, port),
            )
            for address in addresses
        ]

    return fake


async def test_loopback_url_rejected() -> None:
    with pytest.raises(UnsafeURLError):
        await assert_public_url("http://127.0.0.1:9000/hook")


async def test_non_http_scheme_rejected() -> None:
    with pytest.raises(UnsafeURLError):
        await assert_public_url("file:///etc/passwd")


async def test_non_http_scheme_rejected_even_when_private_allowed() -> None:
    with pytest.raises(UnsafeURLError, match="unsupported scheme"):
        await assert_public_url("file:///etc/passwd", allow_private=True)


def test_parse_url_default_ports_and_invalid_port() -> None:
    assert parse_url("https://example.com/hook") == ("https", "example.com", 443)
    assert parse_url("http://example.com/hook") == ("http", "example.com", 80)
    assert parse_url("http://example.com:8443/hook") == ("http", "example.com", 8443)
    with pytest.raises(UnsafeURLError, match="invalid port"):
        parse_url("http://example.com:99999/hook")
    with pytest.raises(UnsafeURLError, match="missing host"):
        parse_url("http:///hook")


async def test_resolve_public_addresses_returns_unique_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        _fake_getaddrinfo("93.184.216.34", "93.184.216.34", "2606:4700:4700::1111"),
    )
    assert await resolve_public_addresses("example.com", 443) == [
        "93.184.216.34",
        "2606:4700:4700::1111",
    ]


async def test_resolve_rejects_when_any_address_is_private(monkeypatch: pytest.MonkeyPatch) -> None:
    # смешанный ответ DNS (публичный + приватный) — отвергаем целиком
    monkeypatch.setattr(socket, "getaddrinfo", _fake_getaddrinfo("93.184.216.34", "10.0.0.5"))
    with pytest.raises(UnsafeURLError, match=r"10\.0\.0\.5"):
        await resolve_public_addresses("mixed.test", 443)


async def test_resolve_rejects_cgnat_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(socket, "getaddrinfo", _fake_getaddrinfo("100.64.0.1"))
    with pytest.raises(UnsafeURLError, match=r"100\.64\.0\.1"):
        await resolve_public_addresses("cgnat.test", 443)


async def test_resolve_rejects_empty_and_failed_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(socket, "getaddrinfo", _fake_getaddrinfo())
    with pytest.raises(UnsafeURLError, match="did not resolve"):
        await resolve_public_addresses("empty.test", 443)

    def fail(*args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        raise socket.gaierror("name or service not known")

    monkeypatch.setattr(socket, "getaddrinfo", fail)
    with pytest.raises(UnsafeURLError, match="did not resolve"):
        await resolve_public_addresses("nxdomain.test", 443)


async def test_assert_public_url_skips_dns_when_private_allowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        raise AssertionError("DNS must not be resolved when private endpoints are allowed")

    monkeypatch.setattr(socket, "getaddrinfo", fail)
    await assert_public_url("http://localhost:9000/hook", allow_private=True)
