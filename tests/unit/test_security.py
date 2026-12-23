from app.core.security import (
    generate_api_key,
    generate_endpoint_secret,
    hash_api_key,
)


def test_api_key_is_random_and_prefixed() -> None:
    key = generate_api_key()
    assert key.startswith("hp_")
    assert len(key) == len("hp_") + 48
    assert key != generate_api_key()


def test_api_key_hash_is_deterministic_and_does_not_contain_key() -> None:
    key = generate_api_key()
    assert hash_api_key(key) == hash_api_key(key)
    assert hash_api_key(key) != hash_api_key(generate_api_key())
    assert key not in hash_api_key(key)


def test_endpoint_secret_is_random_and_prefixed() -> None:
    secret = generate_endpoint_secret()
    assert secret.startswith("whsec_")
    assert secret != generate_endpoint_secret()
