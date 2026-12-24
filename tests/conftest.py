"""Общие фикстуры.

Интеграционные тесты поднимают Postgres через testcontainers:
    @pytest.fixture(scope="session")
    def postgres() -> PostgresContainer: ...
и подменяют settings.database_url на его DSN.
"""

import os

# Значения по умолчанию для тестов: не читаем реальный .env
os.environ.setdefault("ENVIRONMENT", "test")
os.environ.setdefault(
    "DATABASE_URL", "postgresql+asyncpg://hookpost:hookpost@localhost:5432/hookpost"
)
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("ALLOW_PRIVATE_ENDPOINTS", "true")
