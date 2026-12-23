import pytest

from app.services.ssrf import UnsafeURLError, assert_public_url, is_public_ip


@pytest.mark.parametrize(
    "ip",
    ["127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "169.254.1.1", "::1", "0.0.0.0"],
)
def test_private_addresses_rejected(ip: str) -> None:
    assert not is_public_ip(ip)


@pytest.mark.parametrize("ip", ["8.8.8.8", "1.1.1.1"])
def test_public_addresses_allowed(ip: str) -> None:
    assert is_public_ip(ip)


async def test_loopback_url_rejected() -> None:
    with pytest.raises(UnsafeURLError):
        await assert_public_url("http://127.0.0.1:9000/hook")


async def test_non_http_scheme_rejected() -> None:
    with pytest.raises(UnsafeURLError):
        await assert_public_url("file:///etc/passwd")
