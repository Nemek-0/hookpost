from functools import lru_cache

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_API_KEY_PEPPER = "change-me-in-production"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Hookpost"
    environment: str = "local"
    debug: bool = False
    db_echo: bool = False
    log_level: str = "INFO"
    # Swagger/Redoc/OpenAPI; в проде выключаем (DOCS_ENABLED=false) или закрываем прокси
    docs_enabled: bool = True

    database_url: str = "postgresql+asyncpg://hookpost:hookpost@localhost:5432/hookpost"
    redis_url: str = "redis://localhost:6379/0"

    # Секрет для хэширования API-ключей (HMAC-SHA256), не хранить в репозитории
    api_key_pepper: str = DEFAULT_API_KEY_PEPPER
    # Разрешать доставку на приватные адреса (localhost и т.п.)
    # — только для локальной разработки и тестов
    allow_private_endpoints: bool = False

    # Максимальный размер тела HTTP-запроса, байт (413 при превышении); <= 0 — не проверять
    max_request_body_bytes: int = 1024 * 1024

    # Параметры доставки
    delivery_connect_timeout: float = 3.0
    delivery_total_timeout: float = 10.0
    delivery_max_attempts: int = 8
    delivery_batch_size: int = 50
    delivery_poll_interval: float = 1.0
    delivery_max_concurrency: int = 50
    delivery_max_response_bytes: int = 64 * 1024
    # Lease на доставку в статусе delivering: если воркер упал, через это время
    # строка вернётся в очередь. Должен быть заметно больше delivery_total_timeout.
    delivery_lock_timeout: float = 120.0
    # Retention: попытки старше N дней чистит воркер (раз в delivery_cleanup_interval_seconds);
    # <= 0 — не чистить
    delivery_attempt_retention_days: int = 30
    delivery_cleanup_interval_seconds: float = 3600.0

    # Rate limiting приёма событий на тенанта (token bucket в Redis); <= 0 — выключить
    rate_limit_events_per_second: float = 20.0
    rate_limit_events_burst: int = 40

    # HTTP-порт /metrics у воркера (0 — не поднимать сервер метрик).
    # Метрики доставок живут в процессе воркера, поэтому Prometheus скрейпит и его.
    worker_metrics_port: int = 9100
    # Слушаем только loopback: в docker/prod переопределяется на 0.0.0.0 и закрывается сетью
    worker_metrics_host: str = "127.0.0.1"

    @model_validator(mode="after")
    def _validate_consistency(self) -> "Settings":
        if self.environment == "production" and self.api_key_pepper == DEFAULT_API_KEY_PEPPER:
            raise ValueError("API_KEY_PEPPER must be set to a non-default value in production")
        if self.delivery_batch_size < 1:
            raise ValueError("delivery_batch_size must be >= 1")
        if self.delivery_max_concurrency < 1:
            raise ValueError("delivery_max_concurrency must be >= 1")
        if self.delivery_batch_size > self.delivery_max_concurrency:
            # Иначе хвост пачки ждёт семафор дольше, чем живёт lease, и его заберёт другой воркер
            raise ValueError(
                "delivery_batch_size must be <= delivery_max_concurrency "
                "(tail of a batch must not wait for semaphore longer than the delivery lease)"
            )
        if self.delivery_lock_timeout <= self.delivery_total_timeout:
            raise ValueError("delivery_lock_timeout must be greater than delivery_total_timeout")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
