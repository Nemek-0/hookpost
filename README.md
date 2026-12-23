# Hookpost

Надёжная доставка вебхуков: at-least-once, HMAC-подписи, ретраи с экспоненциальным backoff,
dead-letter queue и replay.

> **Статус:** скелет. Модели, миграции и API — в работе; доставка пока не реализована.

## Зачем

Клиент отправляет событие одним `POST /v1/events`, Hookpost находит его endpoints и доставляет
событие с гарантией at-least-once: ретраи, подпись, лог попыток и возможность переиграть доставку.

## Стек

- Python 3.12, FastAPI, Pydantic v2
- SQLAlchemy 2.0 (async) + asyncpg, Alembic
- PostgreSQL как очередь (`FOR UPDATE SKIP LOCKED`), Redis — для rate limiting
- httpx, structlog, Prometheus
- uv, ruff, mypy, pytest + testcontainers

## Архитектура

```mermaid
flowchart LR
    C[Client] -->|POST /v1/events| API[FastAPI]
    API -->|одна транзакция| DB[(Postgres)]
    W[Worker] -->|SKIP LOCKED| DB
    W -->|POST + HMAC| E[Client endpoint]
    E -->|2xx| W
```

Подробности решений — в [docs/adr](docs/adr).

## Структура

```
app/
  main.py               # create_app, lifespan, /metrics
  api/
    deps.py             # SessionDep, (TODO: TenantDep)
    v1/                 # events, endpoints, deliveries, health
  core/                 # config, logging, security
  db/                   # Base, engine, session
  models/               # Tenant, Endpoint, Event, Delivery, DeliveryAttempt
  schemas/              # Pydantic-схемы запросов/ответов
  services/             # signing, backoff, ssrf, delivery
  worker/               # poller, dispatcher (python -m app.worker)
alembic/                # миграции
tests/                  # unit + integration
sink/                   # фейковый получатель для e2e и демо
docs/adr/               # архитектурные решения
```

## Быстрый старт

```bash
cp .env.example .env
uv sync
docker compose up -d db redis
uv run alembic upgrade head
uv run uvicorn app.main:app --reload
```

Проверка:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/ready
open http://localhost:8000/docs
```

Всё в Docker (api + worker + db + redis + sink):

```bash
docker compose up --build
```

## Команды

| Что | Как |
|---|---|
| Зависимости | `uv sync` |
| Линтер | `uv run ruff check .` |
| Форматирование | `uv run ruff format .` |
| Типы | `uv run mypy app` |
| Тесты | `uv run pytest` |
| Миграция | `uv run alembic revision --autogenerate -m "..."` |
| Применить миграции | `uv run alembic upgrade head` |
| Воркер | `uv run python -m app.worker` |

## Roadmap

- [x] Каркас: конфиг, БД, модели, миграции
- [x] HMAC-подписи и верификация (+ тесты)
- [x] Расписание backoff (+ тесты)
- [x] SSRF-защита (+ тесты)
- [ ] Auth по API-ключу (tenants)
- [ ] `POST /v1/events` с идемпотентностью
- [ ] Poller + dispatcher с `SKIP LOCKED`
- [ ] DLQ и replay
- [ ] Дашборд доставок
- [ ] CI (ruff + mypy + pytest) и деплой
- [ ] Нагрузочный тест (Locust) и цифры в README
