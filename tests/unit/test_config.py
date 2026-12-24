import pytest
from pydantic import ValidationError

from app.core.config import DEFAULT_API_KEY_PEPPER, Settings


def _settings(**overrides: object) -> Settings:
    # _env_file=None: не читаем локальный .env, только переданные значения
    return Settings(_env_file=None, **overrides)  # type: ignore[arg-type]


def test_defaults_are_consistent() -> None:
    settings = _settings()
    assert settings.delivery_batch_size == settings.delivery_max_concurrency == 50
    assert settings.delivery_lock_timeout > settings.delivery_total_timeout
    assert settings.docs_enabled is True
    assert settings.max_request_body_bytes == 1024 * 1024
    assert settings.worker_metrics_host == "127.0.0.1"
    assert settings.worker_metrics_port == 9100


def test_batch_size_above_concurrency_is_rejected() -> None:
    with pytest.raises(
        ValidationError, match="delivery_batch_size must be <= delivery_max_concurrency"
    ):
        _settings(delivery_batch_size=51, delivery_max_concurrency=50)

    # равенство допустимо: хвост пачки стартует максимум через один тайм-аут запроса
    ok = _settings(delivery_batch_size=50, delivery_max_concurrency=50)
    assert ok.delivery_batch_size == 50


def test_lock_timeout_must_exceed_total_timeout() -> None:
    with pytest.raises(ValidationError, match="delivery_lock_timeout must be greater"):
        _settings(delivery_lock_timeout=10.0, delivery_total_timeout=10.0)
    with pytest.raises(ValidationError, match="delivery_lock_timeout must be greater"):
        _settings(delivery_lock_timeout=5.0, delivery_total_timeout=10.0)


def test_non_positive_batch_or_concurrency_is_rejected() -> None:
    with pytest.raises(ValidationError, match="delivery_batch_size must be >= 1"):
        _settings(delivery_batch_size=0)
    with pytest.raises(ValidationError, match="delivery_max_concurrency must be >= 1"):
        _settings(delivery_max_concurrency=0)


def test_production_requires_non_default_api_key_pepper() -> None:
    with pytest.raises(ValidationError, match="API_KEY_PEPPER"):
        _settings(environment="production")

    ok = _settings(environment="production", api_key_pepper="real-secret-pepper")
    assert ok.api_key_pepper == "real-secret-pepper"

    # в не-production дефолт разрешён (локальная разработка и тесты)
    assert _settings(environment="local").api_key_pepper == DEFAULT_API_KEY_PEPPER
