from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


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

    database_url: str = "postgresql+asyncpg://hookpost:hookpost@localhost:5432/hookpost"
    redis_url: str = "redis://localhost:6379/0"

    # Секрет для хэширования API-ключей (HMAC-SHA256), не хранить в репозитории
    api_key_pepper: str = "change-me-in-production"
    # Разрешать доставку на приватные адреса (localhost и т.п.)
    # — только для локальной разработки и тестов
    allow_private_endpoints: bool = False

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


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
